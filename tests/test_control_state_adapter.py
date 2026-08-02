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
    independent layer rather than dead code."""
    conn = _conn(tmp_path)
    with pytest.raises(Exception):
        conn.execute(
            "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at) "
            "VALUES ('ce-1', 'not_a_real_type', '2026-08-02T11:00:00+00:00')"
        )
    conn.close()
