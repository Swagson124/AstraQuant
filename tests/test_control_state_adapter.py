"""Real-SQLite tests for ControlStateAdapter (Phase 7D).

ControlStateAdapter.get_active_control_state reads every currently-active
(``deactivated_at IS NULL``) control_epochs row over one caller-owned
connection and canonicalizes it into ControlStateEvidence. It writes
nothing -- no production writer for control_epochs exists yet (Phase 7D
records this precisely as a carry-forward), so, precedented by
tests/test_admission_schema.py's own direct control_epochs fixture
insert, these tests seed rows directly through real production schema.
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime

import pytest

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.control_state_adapter import ControlStateAdapter, ControlStateAdapterError
from tradebot.risk.control_state import ControlStateEvidence

EVALUATED_AT = datetime(2026, 8, 2, 12, 0, tzinfo=UTC)


def _conn(tmp_path):
    conn = open_connection(tmp_path / "journal.sqlite3")
    init_schema(conn)
    return conn


def _insert_epoch(
    conn,
    *,
    control_epoch_id,
    control_type,
    activated_at,
    deactivated_at=None,
    activated_by=None,
):
    conn.execute(
        "INSERT INTO control_epochs "
        "(control_epoch_id, control_type, activated_at, deactivated_at, activated_by) "
        "VALUES (?, ?, ?, ?, ?)",
        (control_epoch_id, control_type, activated_at, deactivated_at, activated_by),
    )
    conn.commit()


def test_no_rows_yields_empty_evidence(tmp_path):
    conn = _conn(tmp_path)
    evidence = ControlStateAdapter(conn).get_active_control_state(evaluated_at=EVALUATED_AT)
    assert isinstance(evidence, ControlStateEvidence)
    assert evidence.active_epochs == ()
    assert evidence.evaluated_at == EVALUATED_AT
    conn.close()


def test_reads_one_active_epoch(tmp_path):
    conn = _conn(tmp_path)
    _insert_epoch(
        conn,
        control_epoch_id="ce-1",
        control_type="kill_switch",
        activated_at="2026-08-02T11:00:00+00:00",
        activated_by="mark",
    )
    evidence = ControlStateAdapter(conn).get_active_control_state(evaluated_at=EVALUATED_AT)
    assert len(evidence.active_epochs) == 1
    epoch = evidence.active_epochs[0]
    assert epoch.control_epoch_id == "ce-1"
    assert epoch.control_type == "kill_switch"
    assert epoch.activated_at == datetime(2026, 8, 2, 11, 0, tzinfo=UTC)
    assert epoch.activated_by == "mark"
    conn.close()


def test_deactivated_epoch_is_excluded(tmp_path):
    conn = _conn(tmp_path)
    _insert_epoch(
        conn,
        control_epoch_id="ce-1",
        control_type="kill_switch",
        activated_at="2026-08-02T11:00:00+00:00",
        deactivated_at="2026-08-02T11:30:00+00:00",
    )
    evidence = ControlStateAdapter(conn).get_active_control_state(evaluated_at=EVALUATED_AT)
    assert evidence.active_epochs == ()
    conn.close()


def test_reads_multiple_active_epochs_of_different_types(tmp_path):
    conn = _conn(tmp_path)
    _insert_epoch(
        conn,
        control_epoch_id="ce-1",
        control_type="daily_loss_breach",
        activated_at="2026-08-02T09:00:00+00:00",
    )
    _insert_epoch(
        conn,
        control_epoch_id="ce-2",
        control_type="drawdown_breach",
        activated_at="2026-08-02T10:00:00+00:00",
    )
    evidence = ControlStateAdapter(conn).get_active_control_state(evaluated_at=EVALUATED_AT)
    assert {epoch.control_type for epoch in evidence.active_epochs} == {
        "daily_loss_breach",
        "drawdown_breach",
    }
    conn.close()


def test_null_activated_by_round_trips_as_none(tmp_path):
    conn = _conn(tmp_path)
    _insert_epoch(
        conn,
        control_epoch_id="ce-1",
        control_type="kill_switch",
        activated_at="2026-08-02T11:00:00+00:00",
        activated_by=None,
    )
    evidence = ControlStateAdapter(conn).get_active_control_state(evaluated_at=EVALUATED_AT)
    assert evidence.active_epochs[0].activated_by is None
    conn.close()


def test_unparseable_activated_at_raises_integrity_error(tmp_path):
    conn = _conn(tmp_path)
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at) "
        "VALUES ('ce-1', 'kill_switch', 'not-a-timestamp')"
    )
    conn.commit()
    with pytest.raises(ControlStateAdapterError):
        ControlStateAdapter(conn).get_active_control_state(evaluated_at=EVALUATED_AT)
    conn.close()


def test_non_utc_activated_at_raises_integrity_error(tmp_path):
    conn = _conn(tmp_path)
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at) "
        "VALUES ('ce-1', 'kill_switch', '2026-08-02T11:00:00')"
    )
    conn.commit()
    with pytest.raises(ControlStateAdapterError):
        ControlStateAdapter(conn).get_active_control_state(evaluated_at=EVALUATED_AT)
    conn.close()


def test_control_epochs_check_constraint_rejects_unsupported_control_type(tmp_path):
    """control_epochs' own CHECK constraint is the schema-level authority
    for control_type -- this regression proves it still rejects an
    unsupported value, which is what makes
    tests/test_control_state.py::test_epoch_rejects_unsupported_control_type
    (the adapter-independent evaluator-side defense) a genuine second,
    independent layer rather than dead code. Asserts the exact
    sqlite3.IntegrityError type, not merely some Exception, so a change
    that weakened the CHECK constraint into a non-constraint failure could
    never pass silently."""
    conn = _conn(tmp_path)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at) "
            "VALUES ('ce-1', 'not_a_real_type', '2026-08-02T11:00:00+00:00')"
        )
    conn.close()


# --- caller-owned-connection structural/behavioral guarantees ---
#
# ControlStateAdapter must issue exactly one SELECT and zero writes, never
# touch the caller connection's transaction/commit state, always leave the
# caller connection usable afterward (success or failure), and always
# close its own cursor -- even when a fault happens mid-read. Mirrors
# tests/test_signal_envelope_adapter.py's own fault-injection pattern for
# the same caller-owned-connection contract.


class _StatementRecordingConnection:
    """Fake caller-owned connection that proxies `execute()` to a real
    connection while recording every SQL statement and refusing any other
    connection-level access, so a passing test proves
    `get_active_control_state` issues exactly one read and never opens,
    closes, or transacts the caller connection."""

    def __init__(self, real_conn: sqlite3.Connection) -> None:
        self._real_conn = real_conn
        self.executed_statements: list[str] = []

    def execute(self, sql: str, parameters: tuple = ()):
        self.executed_statements.append(sql)
        return self._real_conn.execute(sql, parameters)

    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"unexpected caller connection access: {name!r}")


class _FaultInjectingCursor:
    """Wraps a real cursor and can raise `sqlite3.Error` at exactly one of
    description access, `fetchall()`, or `close()`, while always recording
    whether `close()` was actually invoked."""

    def __init__(self, real_cursor: sqlite3.Cursor, fault_at: str | None) -> None:
        self._real_cursor = real_cursor
        self._fault_at = fault_at
        self.close_called = False

    @property
    def description(self):
        if self._fault_at == "description":
            raise sqlite3.OperationalError("injected description fault")
        return self._real_cursor.description

    def fetchall(self):
        if self._fault_at == "fetchall":
            raise sqlite3.OperationalError("injected fetchall fault")
        return self._real_cursor.fetchall()

    def close(self) -> None:
        self.close_called = True
        if self._fault_at == "close":
            raise sqlite3.OperationalError("injected close fault")
        self._real_cursor.close()


class _FaultInjectingConnection:
    """Wraps a real connection and can raise `sqlite3.Error` from
    `execute()` itself, or hand back a `_FaultInjectingCursor` that injects
    a fault at exactly one later stage."""

    def __init__(self, real_conn: sqlite3.Connection, fault_at: str | None) -> None:
        self._real_conn = real_conn
        self._fault_at = fault_at
        self.last_cursor: _FaultInjectingCursor | None = None

    def execute(self, sql: str, parameters: tuple = ()):
        if self._fault_at == "execute":
            raise sqlite3.OperationalError("injected execute fault")
        real_cursor = self._real_conn.execute(sql, parameters)
        self.last_cursor = _FaultInjectingCursor(real_cursor, self._fault_at)
        return self.last_cursor


class _DoubleFaultCursor:
    """Wraps a real cursor and raises at both `fetchall()` and `close()`,
    to prove the primary read-body error takes precedence over a secondary
    close-time error rather than the close error masking it."""

    def __init__(self, real_cursor: sqlite3.Cursor) -> None:
        self._real_cursor = real_cursor
        self.close_called = False

    @property
    def description(self):
        return self._real_cursor.description

    def fetchall(self):
        raise sqlite3.OperationalError("injected fetchall fault")

    def close(self) -> None:
        self.close_called = True
        raise sqlite3.OperationalError("injected close fault")


class _DoubleFaultConnection:
    def __init__(self, real_conn: sqlite3.Connection) -> None:
        self._real_conn = real_conn
        self.last_cursor: _DoubleFaultCursor | None = None

    def execute(self, sql: str, parameters: tuple = ()):
        real_cursor = self._real_conn.execute(sql, parameters)
        self.last_cursor = _DoubleFaultCursor(real_cursor)
        return self.last_cursor


def test_get_active_control_state_issues_exactly_one_select_and_no_writes(tmp_path):
    conn = _conn(tmp_path)
    _insert_epoch(
        conn,
        control_epoch_id="ce-1",
        control_type="kill_switch",
        activated_at="2026-08-02T11:00:00+00:00",
    )
    before_changes = conn.total_changes
    before_transaction = conn.in_transaction
    fake_conn = _StatementRecordingConnection(conn)

    evidence = ControlStateAdapter(fake_conn).get_active_control_state(evaluated_at=EVALUATED_AT)

    assert len(evidence.active_epochs) == 1
    assert len(fake_conn.executed_statements) == 1
    normalized = " ".join(fake_conn.executed_statements[0].split()).upper()
    assert normalized.startswith("SELECT ")
    assert "SELECT *" not in normalized
    assert "FROM CONTROL_EPOCHS" in normalized
    for forbidden in (
        "INSERT",
        "UPDATE",
        "DELETE",
        "REPLACE",
        "PRAGMA",
        "BEGIN",
        "SAVEPOINT",
        "COMMIT",
        "ROLLBACK",
    ):
        assert forbidden not in normalized
    assert conn.total_changes == before_changes
    assert conn.in_transaction is before_transaction
    conn.close()


def test_cursor_closes_on_success(tmp_path):
    conn = _conn(tmp_path)
    fault_conn = _FaultInjectingConnection(conn, fault_at=None)

    evidence = ControlStateAdapter(fault_conn).get_active_control_state(evaluated_at=EVALUATED_AT)

    assert evidence.active_epochs == ()
    assert fault_conn.last_cursor is not None
    assert fault_conn.last_cursor.close_called is True
    conn.close()


def test_cursor_closes_before_a_validation_failure_is_raised(tmp_path):
    conn = _conn(tmp_path)
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at) "
        "VALUES ('ce-1', 'kill_switch', 'not-a-timestamp')"
    )
    conn.commit()
    fault_conn = _FaultInjectingConnection(conn, fault_at=None)

    with pytest.raises(ControlStateAdapterError):
        ControlStateAdapter(fault_conn).get_active_control_state(evaluated_at=EVALUATED_AT)

    assert fault_conn.last_cursor is not None
    assert fault_conn.last_cursor.close_called is True
    conn.close()


@pytest.mark.parametrize("fault_at", ["execute", "description", "fetchall", "close"])
def test_sqlite_error_at_each_read_stage_is_contained_and_leaves_caller_connection_usable(
    tmp_path, fault_at
):
    conn = _conn(tmp_path)
    before_changes = conn.total_changes
    before_transaction = conn.in_transaction
    fault_conn = _FaultInjectingConnection(conn, fault_at)

    with pytest.raises(ControlStateAdapterError) as excinfo:
        ControlStateAdapter(fault_conn).get_active_control_state(evaluated_at=EVALUATED_AT)

    assert isinstance(excinfo.value.__cause__, sqlite3.Error)
    if fault_at != "execute":
        assert fault_conn.last_cursor is not None
        assert fault_conn.last_cursor.close_called is True
    assert conn.total_changes == before_changes
    assert conn.in_transaction is before_transaction
    conn.execute("SELECT 1")
    conn.close()


def test_caller_connection_remains_usable_after_a_successful_read(tmp_path):
    conn = _conn(tmp_path)
    before_changes = conn.total_changes
    before_transaction = conn.in_transaction

    ControlStateAdapter(conn).get_active_control_state(evaluated_at=EVALUATED_AT)

    assert conn.total_changes == before_changes
    assert conn.in_transaction is before_transaction
    conn.execute("SELECT 1")
    _insert_epoch(
        conn,
        control_epoch_id="ce-after",
        control_type="kill_switch",
        activated_at="2026-08-02T11:00:00+00:00",
    )
    conn.close()


def test_read_body_error_takes_precedence_over_secondary_close_error(tmp_path):
    """When both the read body (`fetchall`) and the cursor `close()` fail,
    the raised error must be caused by the primary body failure, not
    masked by the secondary close failure -- matching
    execution.control_state_adapter's own `primary_error` precedence."""
    conn = _conn(tmp_path)
    fault_conn = _DoubleFaultConnection(conn)

    with pytest.raises(ControlStateAdapterError) as excinfo:
        ControlStateAdapter(fault_conn).get_active_control_state(evaluated_at=EVALUATED_AT)

    assert isinstance(excinfo.value.__cause__, sqlite3.OperationalError)
    assert "fetchall fault" in str(excinfo.value.__cause__)
    assert fault_conn.last_cursor is not None
    assert fault_conn.last_cursor.close_called is True
    conn.close()
