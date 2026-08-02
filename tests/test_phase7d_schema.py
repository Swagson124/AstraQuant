"""Tests for tradebot.execution.admission.phase7d_schema: the Phase 7D
migration that adds `daily_baseline_events`/`high_water_mark_events`/
`control_epoch_causation_evidence` and widens `trigger_integrity_holds`/
`operator_actions`'s CHECK constraints, on top of `schema.init_schema` +
`phase7b_schema.migrate_phase7b_schema`."""

from __future__ import annotations

import sqlite3
import subprocess
import sys
import textwrap

import pytest

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission import phase7d_schema as p
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.schema import init_schema


def _table_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
    return {r["name"] for r in rows}


def _trigger_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'trigger'").fetchall()
    return {r["name"] for r in rows}


@pytest.fixture
def conn(tmp_path) -> sqlite3.Connection:
    c = open_connection(tmp_path / "phase7d.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    result = p.migrate_phase7d_schema(c)
    assert result == "APPLIED"
    yield c
    c.close()


# ---------------------------------------------------------------------------
# Prerequisite ordering
# ---------------------------------------------------------------------------


def test_fresh_installation_returns_applied(tmp_path):
    c = open_connection(tmp_path / "fresh.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    assert p.migrate_phase7d_schema(c) == "APPLIED"
    c.close()


def test_repeat_invocation_is_noop(conn):
    assert p.migrate_phase7d_schema(conn) == "NOOP"


def test_raises_without_base_schema():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys = ON")
    with pytest.raises(p.Phase7DSchemaPrerequisiteError):
        p.migrate_phase7d_schema(c)
    c.close()


def test_raises_without_phase7b_migration(tmp_path):
    c = open_connection(tmp_path / "no_7b.sqlite3")
    init_schema(c)
    c.commit()
    with pytest.raises(p.Phase7DSchemaPrerequisiteError):
        p.migrate_phase7d_schema(c)
    c.close()


def test_checksum_drift_against_existing_ledger_row_fails_closed(tmp_path):
    c = open_connection(tmp_path / "drift.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    p.migrate_phase7d_schema(c)
    c.execute(
        "UPDATE schema_migrations SET migration_checksum = 'tampered' WHERE migration_version = ?",
        (p.MIGRATION_VERSION,),
    )
    c.commit()
    with pytest.raises(p.Phase7DMigrationDriftError):
        p.migrate_phase7d_schema(c)
    c.close()


# ---------------------------------------------------------------------------
# New tables, indexes, triggers
# ---------------------------------------------------------------------------


def test_all_new_tables_created(conn):
    assert p.EXPECTED_NEW_TABLES <= _table_names(conn)


def test_all_new_triggers_created(conn):
    assert p.EXPECTED_ACTIVE_TRIGGERS <= _trigger_names(conn)


def test_widened_trigger_integrity_holds_accepts_control_liquidation_mandate(conn):
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES ('t1', 'trg1', 'daily_loss_breach', '2026-01-01T00:00:00+00:00')"
    )
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, trigger_key, reason, detail_json, created_at, state) "
        "VALUES ('h1', 'CONTROL_LIQUIDATION_MANDATE', 'trg1', "
        "'control_epoch_mandated_liquidation', '{}', 1700000000000000, 'ACTIVE')"
    )
    row = conn.execute("SELECT * FROM trigger_integrity_holds WHERE hold_id = 'h1'").fetchone()
    assert row["hold_type"] == "CONTROL_LIQUIDATION_MANDATE"


def test_widened_trigger_integrity_holds_rejects_null_trigger_key_for_control_mandate(conn):
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO trigger_integrity_holds "
            "(hold_id, hold_type, trigger_key, reason, detail_json, created_at, state) "
            "VALUES ('h2', 'CONTROL_LIQUIDATION_MANDATE', NULL, "
            "'control_epoch_mandated_liquidation', '{}', 1700000000000000, 'ACTIVE')"
        )


def test_pre_existing_migration_anomaly_hold_still_valid_after_widening(conn):
    """A hold minted by phase7b's own migration under the OLD narrow CHECK
    must still be valid under the widened CHECK -- the rebuild must never
    silently narrow or lose an existing legitimate shape."""
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, reason, detail_json, created_at, state) "
        "VALUES ('h3', 'MIGRATION_ANOMALY', 'trigger_relationship_unresolvable', "
        "'{}', 1700000000000000, 'ACTIVE')"
    )
    row = conn.execute("SELECT * FROM trigger_integrity_holds WHERE hold_id = 'h3'").fetchone()
    assert row["hold_type"] == "MIGRATION_ANOMALY"


def test_widened_operator_actions_accepts_acknowledge_daily_loss_reset(conn):
    conn.execute(
        "INSERT INTO operator_actions "
        "(operator_action_id, action_type, target_table, target_id, justification, "
        "operator, performed_at) VALUES "
        "('o1', 'ACKNOWLEDGE_DAILY_LOSS_RESET', 'control_epochs', 'c1', 'x', 'mark', "
        "'2026-01-01T00:00:00+00:00')"
    )
    row = conn.execute("SELECT * FROM operator_actions WHERE operator_action_id = 'o1'").fetchone()
    assert row["action_type"] == "ACKNOWLEDGE_DAILY_LOSS_RESET"


def test_operator_actions_rejects_unknown_action_type(conn):
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO operator_actions "
            "(operator_action_id, action_type, target_table, target_id, justification, "
            "operator, performed_at) VALUES "
            "('o2', 'NOT_A_REAL_ACTION', 'control_epochs', 'c1', 'x', 'mark', "
            "'2026-01-01T00:00:00+00:00')"
        )


def test_daily_baseline_events_applied_order_must_be_sequential(conn):
    conn.execute(
        "INSERT INTO daily_baseline_events "
        "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
        "account_snapshot_identity, basis, recorded_at) VALUES "
        "('e1', 1, '2026-08-02', 1000000, 4, 'snap', 'SESSION_ROLLOVER', "
        "'2026-08-02T00:00:00+00:00')"
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO daily_baseline_events "
            "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
            "account_snapshot_identity, basis, recorded_at) VALUES "
            "('e2', 3, '2026-08-03', 1000000, 4, 'snap', 'SESSION_ROLLOVER', "
            "'2026-08-03T00:00:00+00:00')"
        )


def test_high_water_mark_events_new_high_must_exceed_prior(conn):
    conn.execute(
        "INSERT INTO high_water_mark_events "
        "(event_id, applied_order, high_water_mark_equity, money_scale, "
        "account_snapshot_identity, basis, recorded_at) VALUES "
        "('h1', 1, 1000000, 4, 'snap', 'INITIALIZE', '2026-08-02T00:00:00+00:00')"
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO high_water_mark_events "
            "(event_id, applied_order, high_water_mark_equity, money_scale, "
            "account_snapshot_identity, basis, recorded_at) VALUES "
            "('h2', 2, 900000, 4, 'snap', 'NEW_EQUITY_HIGH', '2026-08-02T01:00:00+00:00')"
        )


def test_high_water_mark_events_activity_adjustment_may_lower_value(conn):
    """A withdrawal legitimately lowers the anchor -- the monotonic trigger
    only fires for NEW_EQUITY_HIGH, never ACCOUNT_ACTIVITY_ADJUSTMENT."""
    conn.execute(
        "INSERT INTO account_activity_applications "
        "(activity_id, applied_at, baseline_adjustment, high_water_adjustment, money_scale) "
        "VALUES ('act1', '2026-08-02T00:00:00+00:00', -100000, -100000, 4)"
    )
    conn.execute(
        "INSERT INTO high_water_mark_events "
        "(event_id, applied_order, high_water_mark_equity, money_scale, "
        "account_snapshot_identity, basis, recorded_at) VALUES "
        "('h1', 1, 1000000, 4, 'snap', 'INITIALIZE', '2026-08-02T00:00:00+00:00')"
    )
    conn.execute(
        "INSERT INTO high_water_mark_events "
        "(event_id, applied_order, high_water_mark_equity, money_scale, "
        "account_snapshot_identity, basis, source_activity_id, recorded_at) VALUES "
        "('h2', 2, 900000, 4, 'snap', 'ACCOUNT_ACTIVITY_ADJUSTMENT', 'act1', "
        "'2026-08-02T01:00:00+00:00')"
    )
    row = conn.execute("SELECT * FROM high_water_mark_events WHERE event_id = 'h2'").fetchone()
    assert row["high_water_mark_equity"] == 900000


# ---------------------------------------------------------------------------
# Fingerprint determinism
# ---------------------------------------------------------------------------


def test_fingerprint_is_deterministic_and_stable_across_calls(conn):
    first = p.compute_owned_schema_fingerprint(conn)
    second = p.compute_owned_schema_fingerprint(conn)
    assert first == second


def test_fingerprint_changes_if_an_owned_trigger_is_mutated(conn):
    before = p.compute_owned_schema_fingerprint(conn)
    conn.execute("DROP TRIGGER trg_daily_baseline_events_sequential")
    conn.execute(
        "CREATE TRIGGER trg_daily_baseline_events_sequential "
        "BEFORE INSERT ON daily_baseline_events BEGIN SELECT 1; END"
    )
    after = p.compute_owned_schema_fingerprint(conn)
    assert before != after


def test_fingerprint_unaffected_by_unrelated_future_table(conn):
    before = p.compute_owned_schema_fingerprint(conn)
    conn.execute("CREATE TABLE some_unrelated_future_table (id TEXT PRIMARY KEY)")
    after = p.compute_owned_schema_fingerprint(conn)
    assert before == after


def test_migration_ledger_row_matches_module_checksum(conn):
    row = conn.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version = ?",
        (p.MIGRATION_VERSION,),
    ).fetchone()
    assert row["migration_checksum"] == p.MIGRATION_CHECKSUM


# ---------------------------------------------------------------------------
# Injected-failure rollback (atomic across every migration phase)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "fail_at",
    ["new_tables", "triggers", "trigger_integrity_holds", "operator_actions", "ledger_row"],
)
def test_injected_failure_rolls_back_completely(tmp_path, fail_at):
    c = open_connection(tmp_path / f"fail_{fail_at}.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)

    pre_tables = _table_names(c)
    pre_fk_violations = c.execute("PRAGMA foreign_key_check").fetchall()

    with pytest.raises(p.InjectedPhase7DMigrationFailure):
        p.migrate_phase7d_schema(c, fail_at=fail_at)

    assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1

    post_tables = _table_names(c)
    assert post_tables == pre_tables, "rollback must leave no new Phase 7D table behind"
    assert not (p.EXPECTED_NEW_TABLES & post_tables)

    post_fk_violations = c.execute("PRAGMA foreign_key_check").fetchall()
    assert post_fk_violations == pre_fk_violations

    installed_triggers = _trigger_names(c)
    assert not (p.EXPECTED_ACTIVE_TRIGGERS & installed_triggers)

    ledger_row = c.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version = ?",
        (p.MIGRATION_VERSION,),
    ).fetchone()
    assert ledger_row is None

    # A subsequent clean call must still succeed.
    result = p.migrate_phase7d_schema(c)
    assert result == "APPLIED"
    c.close()


def test_foreign_keys_pragma_restored_on_success_path(tmp_path):
    c = open_connection(tmp_path / "fk_restore.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    p.migrate_phase7d_schema(c)
    assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    c.close()


def test_restart_recovery_reads_back_identical_fingerprint(tmp_path):
    """Simulates a process restart: closing and reopening the connection
    against the same on-disk database must see byte-identical schema."""
    db_path = tmp_path / "restart.sqlite3"
    c1 = open_connection(db_path)
    init_schema(c1)
    c1.commit()
    migrate_phase7b_schema(c1)
    p.migrate_phase7d_schema(c1)
    fingerprint_before = p.compute_owned_schema_fingerprint(c1)
    c1.close()

    c2 = open_connection(db_path)
    assert p.migrate_phase7d_schema(c2) == "NOOP"
    fingerprint_after = p.compute_owned_schema_fingerprint(c2)
    assert fingerprint_after == fingerprint_before
    c2.close()


# ---------------------------------------------------------------------------
# Corruption
# ---------------------------------------------------------------------------


def test_missing_hold_type_column_is_detected_before_widening(tmp_path):
    """A trigger_integrity_holds table present but shaped unexpectedly
    (missing hold_type entirely) must fail closed, not silently widen a
    column that isn't there."""
    c = open_connection(tmp_path / "corrupt.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    c.execute("PRAGMA foreign_keys = OFF")
    c.execute("DROP TABLE trigger_integrity_holds")
    c.execute("CREATE TABLE trigger_integrity_holds (hold_id TEXT PRIMARY KEY)")
    c.execute("PRAGMA foreign_keys = ON")
    with pytest.raises(p.Phase7DSchemaPrerequisiteError):
        p.migrate_phase7d_schema(c)
    c.close()


# ---------------------------------------------------------------------------
# python -O parity
# ---------------------------------------------------------------------------

_OPTIMIZED_SUBPROCESS_SCRIPT = textwrap.dedent("""
    import sys
    from tradebot.core.sqlite_util import open_connection
    from tradebot.execution.admission.schema import init_schema
    from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
    from tradebot.execution.admission import phase7d_schema as p
    import pathlib, tempfile

    d = tempfile.mkdtemp()
    conn = open_connection(pathlib.Path(d) / "opt.sqlite3")
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    result = p.migrate_phase7d_schema(conn)
    if result != "APPLIED":
        print(f"FAIL: expected APPLIED, got {result!r}", file=sys.stderr)
        sys.exit(2)
    if p.migrate_phase7d_schema(conn) != "NOOP":
        print("FAIL: repeat invocation was not NOOP", file=sys.stderr)
        sys.exit(3)
    conn.close()
    print("OK")
    sys.exit(0)
    """)


def test_migration_is_optimization_safe_under_python_dash_o(tmp_path):
    script_path = tmp_path / "phase7d_optimized_regression.py"
    script_path.write_text(_OPTIMIZED_SUBPROCESS_SCRIPT, encoding="utf-8")

    result = subprocess.run(
        [sys.executable, "-O", str(script_path)],
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, (
        "optimized (-O) subprocess regression failed "
        f"(exit code {result.returncode}):\n"
        f"--- stdout ---\n{result.stdout}\n"
        f"--- stderr ---\n{result.stderr}"
    )
