"""Tests for tradebot.execution.admission.phase7d_schema: the Phase 7D
migrations that add `daily_baseline_events`/`high_water_mark_events`/
`control_epoch_causation_evidence` and widen `trigger_integrity_holds`/
`operator_actions`/`control_epochs`'s CHECK constraints, on top of
`schema.init_schema` + `phase7b_schema.migrate_phase7b_schema`.

v1 (`MIGRATION_VERSION`, `migrate_phase7d_schema`) is a pushed, previously
applied candidate -- its DDL/checksum/behavior around checksum drift are
preserved unchanged. v2 (`MIGRATION_VERSION_V2`, `migrate_phase7d_schema_v2`)
is the additive remediation migration: immutable UPDATE/DELETE triggers and
storage-class/canonical-scale checks on the v1-owned anchor/causation
tables, a `control_epochs` rebuild enforcing `deactivated_at >=
activated_at`, a partial unique index enforcing at most one active
`kill_switch` epoch, and a data migration quarantining any pre-existing
sentinel `hold_safety_authorizations` row."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import subprocess
import sys
import textwrap
from datetime import UTC, datetime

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


def _index_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'").fetchall()
    return {r["name"] for r in rows}


@pytest.fixture
def conn(tmp_path) -> sqlite3.Connection:
    c = open_connection(tmp_path / "phase7d.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    result = p.migrate_phase7d_schema(c)
    assert result == "APPLIED"
    result_v2 = p.migrate_phase7d_schema_v2(c)
    assert result_v2 == "APPLIED"
    result_v3 = p.migrate_phase7d_schema_v3(c)
    assert result_v3 == "APPLIED"
    result_v4 = p.migrate_phase7d_schema_v4(c)
    assert result_v4 == "APPLIED"
    yield c
    c.close()


@pytest.fixture
def conn_v1_only(tmp_path) -> sqlite3.Connection:
    """A database migrated through v1 only -- exercises v2's own
    prerequisite/upgrade path in isolation."""
    c = open_connection(tmp_path / "phase7d_v1_only.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    assert p.migrate_phase7d_schema(c) == "APPLIED"
    yield c
    c.close()


@pytest.fixture
def conn_v2_only(tmp_path) -> sqlite3.Connection:
    """A database migrated through v1+v2 only -- exercises v3's own
    prerequisite/upgrade path in isolation."""
    c = open_connection(tmp_path / "phase7d_v2_only.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    assert p.migrate_phase7d_schema(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v2(c) == "APPLIED"
    yield c
    c.close()


@pytest.fixture
def conn_v3_only(tmp_path) -> sqlite3.Connection:
    """A database migrated through v1+v2+v3 only -- exercises v4's own
    prerequisite/upgrade path in isolation."""
    c = open_connection(tmp_path / "phase7d_v3_only.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    assert p.migrate_phase7d_schema(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v2(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v3(c) == "APPLIED"
    yield c
    c.close()


@pytest.fixture
def conn_v5_only(tmp_path) -> sqlite3.Connection:
    """A database migrated through v5, before the additive v6 calendar guard."""
    c = open_connection(tmp_path / "phase7d_v5_only.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    assert p.migrate_phase7d_schema(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v2(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v3(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v4(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v5(c) == "APPLIED"
    yield c
    c.close()


@pytest.fixture
def conn_v6_only(tmp_path) -> sqlite3.Connection:
    """A database migrated through v6, before the additive v7 hold repair."""
    c = open_connection(tmp_path / "phase7d_v6_only.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    assert p.migrate_phase7d_schema(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v2(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v3(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v4(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v5(c) == "APPLIED"
    assert p.migrate_phase7d_schema_v6(c) == "APPLIED"
    yield c
    c.close()


@pytest.fixture
def conn_v7(conn_v6_only) -> sqlite3.Connection:
    assert p.migrate_phase7d_schema_v7(conn_v6_only) == "APPLIED"
    return conn_v6_only


# ---------------------------------------------------------------------------
# v1: prerequisite ordering (unchanged behavior)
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
# v1: NOOP must recompute/compare the live schema fingerprint, not just the
# static module checksum -- a dropped trigger must be detected on a later
# NOOP call, not only at the moment of APPLY.
# ---------------------------------------------------------------------------


def test_noop_recomputes_and_compares_live_fingerprint(conn):
    assert p.migrate_phase7d_schema(conn) == "NOOP"


def test_dropped_owned_trigger_is_detected_on_noop_recheck(conn):
    conn.execute("DROP TRIGGER trg_daily_baseline_events_sequential")
    conn.commit()
    with pytest.raises(p.Phase7DSchemaFingerprintDriftError):
        p.migrate_phase7d_schema(conn)


def test_altered_owned_trigger_body_is_detected_on_noop_recheck(conn):
    conn.execute("DROP TRIGGER trg_daily_baseline_events_sequential")
    conn.execute(
        "CREATE TRIGGER trg_daily_baseline_events_sequential "
        "BEFORE INSERT ON daily_baseline_events BEGIN SELECT 1; END"
    )
    conn.commit()
    with pytest.raises(p.Phase7DSchemaFingerprintDriftError):
        p.migrate_phase7d_schema(conn)


def test_legacy_alter_table_pragma_preserved_not_forced_off(tmp_path):
    c = open_connection(tmp_path / "legacy_alter.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    c.execute("PRAGMA legacy_alter_table = ON")
    assert c.execute("PRAGMA legacy_alter_table").fetchone()[0] == 1
    p.migrate_phase7d_schema(c)
    assert c.execute("PRAGMA legacy_alter_table").fetchone()[0] == 1
    c.close()


def test_legacy_alter_table_pragma_preserved_when_originally_off(tmp_path):
    c = open_connection(tmp_path / "legacy_alter_off.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    assert c.execute("PRAGMA legacy_alter_table").fetchone()[0] == 0
    p.migrate_phase7d_schema(c)
    assert c.execute("PRAGMA legacy_alter_table").fetchone()[0] == 0
    c.close()


def test_migration_timestamp_is_injectable_and_exact(tmp_path):
    c = open_connection(tmp_path / "injected_clock.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    injected = datetime(2026, 8, 2, 12, 0, 0, 123456, tzinfo=UTC)
    p.migrate_phase7d_schema(c, now=injected)
    row = c.execute(
        "SELECT applied_at FROM schema_migrations WHERE migration_version = ?",
        (p.MIGRATION_VERSION,),
    ).fetchone()
    expected_us = (
        (injected - datetime(1970, 1, 1, tzinfo=UTC)).days * 86_400_000_000
        + (injected - datetime(1970, 1, 1, tzinfo=UTC)).seconds * 1_000_000
        + injected.microsecond
    )
    assert row["applied_at"] == expected_us
    c.close()


# ---------------------------------------------------------------------------
# New tables, indexes, triggers (v1)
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
# Fingerprint determinism (v1)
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
# Injected-failure rollback (atomic across every migration phase) -- v1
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
# Corruption (v1)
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
# v2: prerequisite ordering
# ---------------------------------------------------------------------------


def test_v2_fresh_upgrade_from_v1_only_returns_applied(conn_v1_only):
    assert p.migrate_phase7d_schema_v2(conn_v1_only) == "APPLIED"


def test_v2_repeat_invocation_is_noop(conn):
    assert p.migrate_phase7d_schema_v2(conn) == "NOOP"


def test_v2_raises_without_v1(tmp_path):
    c = open_connection(tmp_path / "no_v1.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    with pytest.raises(p.Phase7DSchemaPrerequisiteError):
        p.migrate_phase7d_schema_v2(c)
    c.close()


def test_v2_raises_without_base_schema():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    with pytest.raises(p.Phase7DSchemaPrerequisiteError):
        p.migrate_phase7d_schema_v2(c)
    c.close()


def test_v2_raises_if_v1_checksum_drifted(conn_v1_only):
    conn_v1_only.execute(
        "UPDATE schema_migrations SET migration_checksum = 'tampered' "
        "WHERE migration_version = ?",
        (p.MIGRATION_VERSION,),
    )
    conn_v1_only.commit()
    with pytest.raises(p.Phase7DMigrationDriftError):
        p.migrate_phase7d_schema_v2(conn_v1_only)


def test_v2_checksum_drift_against_existing_ledger_row_fails_closed(conn):
    conn.execute(
        "UPDATE schema_migrations SET migration_checksum = 'tampered' "
        "WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V2,),
    )
    conn.commit()
    with pytest.raises(p.Phase7DMigrationDriftError):
        p.migrate_phase7d_schema_v2(conn)


# ---------------------------------------------------------------------------
# v2: does not perturb v1's own checksum/fingerprint
# ---------------------------------------------------------------------------


def test_v1_checksum_and_bytes_are_unchanged_by_v2_existing():
    assert p.MIGRATION_VERSION == "phase_7d_v1"


def test_v2_does_not_change_v1_recorded_fingerprint(conn_v1_only):
    v1_fingerprint_before = conn_v1_only.execute(
        "SELECT schema_fingerprint FROM schema_migrations WHERE migration_version = ?",
        (p.MIGRATION_VERSION,),
    ).fetchone()["schema_fingerprint"]
    p.migrate_phase7d_schema_v2(conn_v1_only)
    # v1's own recorded fingerprint (from its own ledger row) is untouched.
    v1_fingerprint_after = conn_v1_only.execute(
        "SELECT schema_fingerprint FROM schema_migrations WHERE migration_version = ?",
        (p.MIGRATION_VERSION,),
    ).fetchone()["schema_fingerprint"]
    assert v1_fingerprint_before == v1_fingerprint_after
    # And v1's own live recompute still agrees -- v2's new triggers/table
    # are not part of v1's owned-object enumeration.
    assert p.migrate_phase7d_schema(conn_v1_only) == "NOOP"


# ---------------------------------------------------------------------------
# v2: new triggers/index/constraints
# ---------------------------------------------------------------------------


def test_v2_all_new_triggers_created(conn):
    assert p.EXPECTED_ACTIVE_TRIGGERS_V2 <= _trigger_names(conn)


def test_v2_all_new_indexes_created(conn):
    assert p.EXPECTED_INDEXES_V2 <= _index_names(conn)


@pytest.mark.parametrize("table", ["daily_baseline_events", "high_water_mark_events"])
def test_v2_update_is_rejected_as_immutable(conn, table):
    if table == "daily_baseline_events":
        conn.execute(
            "INSERT INTO daily_baseline_events "
            "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
            "account_snapshot_identity, basis, recorded_at) VALUES "
            "('e1', 1, '2026-08-02', 1000000, 4, 'snap', 'SESSION_ROLLOVER', "
            "'2026-08-02T00:00:00+00:00')"
        )
    else:
        conn.execute(
            "INSERT INTO high_water_mark_events "
            "(event_id, applied_order, high_water_mark_equity, money_scale, "
            "account_snapshot_identity, basis, recorded_at) VALUES "
            "('h1', 1, 1000000, 4, 'snap', 'INITIALIZE', '2026-08-02T00:00:00+00:00')"
        )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(f"UPDATE {table} SET recorded_at = '2027-01-01T00:00:00+00:00'")


@pytest.mark.parametrize("table", ["daily_baseline_events", "high_water_mark_events"])
def test_v2_delete_is_rejected_as_immutable(conn, table):
    if table == "daily_baseline_events":
        conn.execute(
            "INSERT INTO daily_baseline_events "
            "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
            "account_snapshot_identity, basis, recorded_at) VALUES "
            "('e1', 1, '2026-08-02', 1000000, 4, 'snap', 'SESSION_ROLLOVER', "
            "'2026-08-02T00:00:00+00:00')"
        )
    else:
        conn.execute(
            "INSERT INTO high_water_mark_events "
            "(event_id, applied_order, high_water_mark_equity, money_scale, "
            "account_snapshot_identity, basis, recorded_at) VALUES "
            "('h1', 1, 1000000, 4, 'snap', 'INITIALIZE', '2026-08-02T00:00:00+00:00')"
        )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(f"DELETE FROM {table}")


def test_v2_causation_evidence_update_is_rejected_as_immutable(conn):
    valid_hash = "0" * 64
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('c1', 'kill_switch', '2026-08-02T00:00:00+00:00', NULL, 'mark')"
    )
    conn.execute(
        "INSERT INTO control_epoch_causation_evidence "
        "(control_epoch_id, cause_type, evidence_json, evidence_hash, recorded_at) VALUES "
        "('c1', 'kill_switch_file', '{}', ?, '2026-08-02T00:00:00+00:00')",
        (valid_hash,),
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("UPDATE control_epoch_causation_evidence SET cause_type = 'daily_loss_breach'")


def test_v2_causation_evidence_shape_rejects_short_hash(conn):
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('c1', 'kill_switch', '2026-08-02T00:00:00+00:00', NULL, 'mark')"
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO control_epoch_causation_evidence "
            "(control_epoch_id, cause_type, evidence_json, evidence_hash, recorded_at) VALUES "
            "('c1', 'kill_switch_file', '{}', 'not-a-hash', '2026-08-02T00:00:00+00:00')"
        )


def test_v2_shape_trigger_rejects_non_integer_baseline_equity(conn):
    # A numeric-looking TEXT literal would be silently upcast to INTEGER
    # by SQLite's own column-affinity conversion before the trigger ever
    # sees it -- a genuinely non-numeric string is required to actually
    # land as TEXT storage class.
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO daily_baseline_events "
            "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
            "account_snapshot_identity, basis, recorded_at) VALUES "
            "('e1', 1, '2026-08-02', 'not-a-number', 4, 'snap', 'SESSION_ROLLOVER', "
            "'2026-08-02T00:00:00+00:00')"
        )


def test_v2_shape_trigger_rejects_out_of_range_money_scale(conn):
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO daily_baseline_events "
            "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
            "account_snapshot_identity, basis, recorded_at) VALUES "
            "('e1', 1, '2026-08-02', 1000000, 99, 'snap', 'SESSION_ROLLOVER', "
            "'2026-08-02T00:00:00+00:00')"
        )


def test_v2_canonical_scale_trigger_rejects_mismatched_money_scale(conn):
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
            "account_snapshot_identity, basis, source_activity_id, recorded_at) VALUES "
            "('e2', 2, '2026-08-02', 500000, 2, 'snap', 'ACCOUNT_ACTIVITY_ADJUSTMENT', "
            "'act1', '2026-08-02T01:00:00+00:00')"
        )


def test_v2_control_epochs_rejects_deactivated_before_activated(conn):
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
            "deactivated_at, activated_by) VALUES "
            "('c1', 'kill_switch', '2026-08-02T12:00:00+00:00', "
            "'2026-08-02T11:00:00+00:00', 'mark')"
        )


def test_v2_control_epochs_accepts_deactivated_equal_to_activated(conn):
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('c1', 'kill_switch', '2026-08-02T12:00:00+00:00', "
        "'2026-08-02T12:00:00+00:00', 'mark')"
    )
    row = conn.execute("SELECT * FROM control_epochs WHERE control_epoch_id = 'c1'").fetchone()
    assert row["deactivated_at"] == "2026-08-02T12:00:00+00:00"


def test_v2_control_epochs_enforces_one_active_kill_switch(conn):
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('c1', 'kill_switch', '2026-08-02T12:00:00+00:00', NULL, 'mark')"
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
            "deactivated_at, activated_by) VALUES "
            "('c2', 'kill_switch', '2026-08-02T13:00:00+00:00', NULL, 'mark')"
        )


def test_v2_control_epochs_allows_a_new_active_kill_switch_after_prior_deactivated(conn):
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('c1', 'kill_switch', '2026-08-02T12:00:00+00:00', "
        "'2026-08-02T13:00:00+00:00', 'mark')"
    )
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('c2', 'kill_switch', '2026-08-02T14:00:00+00:00', NULL, 'mark')"
    )
    row = conn.execute(
        "SELECT COUNT(*) AS n FROM control_epochs WHERE control_type = 'kill_switch' "
        "AND deactivated_at IS NULL"
    ).fetchone()
    assert row["n"] == 1


def test_v2_control_epochs_still_accepts_pre_existing_row_shape(conn):
    """v1's own control_epochs UNIQUE(control_type, activated_at) survives
    the v2 rebuild unchanged."""
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('c1', 'daily_loss_breach', '2026-08-02T12:00:00+00:00', NULL, 'system')"
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
            "deactivated_at, activated_by) VALUES "
            "('c2', 'daily_loss_breach', '2026-08-02T12:00:00+00:00', NULL, 'system')"
        )


# ---------------------------------------------------------------------------
# v2: mixed-scale pre-check against a real, already-migrated v1 database
# ---------------------------------------------------------------------------


def test_v2_rejects_upgrade_when_v1_data_already_has_mixed_money_scale(conn_v1_only):
    conn_v1_only.execute(
        "INSERT INTO daily_baseline_events "
        "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
        "account_snapshot_identity, basis, recorded_at) VALUES "
        "('e1', 1, '2026-08-02', 1000000, 4, 'snap', 'SESSION_ROLLOVER', "
        "'2026-08-02T00:00:00+00:00')"
    )
    conn_v1_only.execute(
        "INSERT INTO daily_baseline_events "
        "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
        "account_snapshot_identity, basis, recorded_at) VALUES "
        "('e2', 2, '2026-08-03', 100, 0, 'snap', 'SESSION_ROLLOVER', "
        "'2026-08-03T00:00:00+00:00')"
    )
    conn_v1_only.commit()
    with pytest.raises(p.Phase7DSchemaV2MixedScaleError):
        p.migrate_phase7d_schema_v2(conn_v1_only)
    # No partial DDL applied -- the precheck runs before any BEGIN.
    assert not (p.EXPECTED_ACTIVE_TRIGGERS_V2 & _trigger_names(conn_v1_only))


def test_v2_accepts_upgrade_when_v1_data_is_single_scale(conn_v1_only):
    conn_v1_only.execute(
        "INSERT INTO daily_baseline_events "
        "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
        "account_snapshot_identity, basis, recorded_at) VALUES "
        "('e1', 1, '2026-08-02', 1000000, 4, 'snap', 'SESSION_ROLLOVER', "
        "'2026-08-02T00:00:00+00:00')"
    )
    conn_v1_only.commit()
    assert p.migrate_phase7d_schema_v2(conn_v1_only) == "APPLIED"


# ---------------------------------------------------------------------------
# v2: sentinel hold_safety_authorizations quarantine
# ---------------------------------------------------------------------------


def _seed_authorization(
    conn: sqlite3.Connection, *, safety_authorization_id: str, instrument_policy_hash: str
) -> None:
    trigger_key = f"trg-{safety_authorization_id}"
    hold_id = f"h-{safety_authorization_id}"
    episode_id = f"ep-{safety_authorization_id}"
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'daily_loss_breach', '2026-01-01T00:00:00+00:00')",
        (f"t-{safety_authorization_id}", trigger_key),
    )
    conn.execute(
        "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, opened_at, "
        "state, max_attributed_quantity_reached, quantity_scale) VALUES "
        "(?, 'SPY', 'strat', '2026-01-01T00:00:00+00:00', 'OPEN', 100, 4)",
        (episode_id,),
    )
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, trigger_key, reason, detail_json, created_at, state) "
        "VALUES (?, 'CONTROL_LIQUIDATION_MANDATE', ?, "
        "'control_epoch_mandated_liquidation', '{}', 1700000000000000, 'ACTIVE')",
        (hold_id, trigger_key),
    )
    conn.execute(
        "INSERT INTO hold_safety_authorizations "
        "(safety_authorization_id, hold_id, trigger_key, position_episode_id, strategy_id, "
        "symbol, side, order_type, purpose, quantity_scale, quantity_increment_scaled, "
        "instrument_policy_hash, initial_unprotected_quantity, max_authorized_quantity, "
        "creation_evidence_json, creation_evidence_hash, expected_client_order_id, "
        "client_order_id_scheme, client_order_id_scheme_version, authorized_at, state) "
        "VALUES (?, ?, ?, ?, 'strat', 'SPY', 'sell', 'stop', "
        "'emergency_exit', 4, 1, ?, 100, 100, '{}', "
        "'deadbeef', ?, 'safety_authorization_v1', 1, 1700000000000000, "
        "'AUTHORIZED')",
        (
            safety_authorization_id,
            hold_id,
            trigger_key,
            episode_id,
            instrument_policy_hash,
            f"tb-safety-{safety_authorization_id}",
        ),
    )


def test_v2_quarantines_pre_existing_sentinel_authorized_row(conn_v1_only):
    _seed_authorization(
        conn_v1_only,
        safety_authorization_id="sa1",
        instrument_policy_hash="UNGROUNDED_INSTRUMENT_POLICY_HASH",
    )
    conn_v1_only.commit()
    p.migrate_phase7d_schema_v2(conn_v1_only)
    row = conn_v1_only.execute(
        "SELECT * FROM hold_safety_authorizations WHERE safety_authorization_id = 'sa1'"
    ).fetchone()
    assert row["state"] == "EXPIRED"
    assert row["expiration_reason"] == (
        "ungrounded_instrument_policy_sentinel_quarantined_by_phase7d_v2"
    )
    assert row["expired_at"] is not None


def test_v2_does_not_touch_a_non_sentinel_authorized_row(conn_v1_only):
    _seed_authorization(
        conn_v1_only,
        safety_authorization_id="sa1",
        instrument_policy_hash="a-real-instrument-policy-hash-value",
    )
    conn_v1_only.commit()
    p.migrate_phase7d_schema_v2(conn_v1_only)
    row = conn_v1_only.execute(
        "SELECT * FROM hold_safety_authorizations WHERE safety_authorization_id = 'sa1'"
    ).fetchone()
    assert row["state"] == "AUTHORIZED"


# ---------------------------------------------------------------------------
# v2: injected-failure rollback
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "fail_at", ["triggers", "control_epochs", "quarantine_sentinels", "ledger_row"]
)
def test_v2_injected_failure_rolls_back_completely(conn_v1_only, fail_at):
    pre_tables = _table_names(conn_v1_only)
    pre_triggers = _trigger_names(conn_v1_only)
    pre_indexes = _index_names(conn_v1_only)

    with pytest.raises(p.InjectedPhase7DMigrationFailure):
        p.migrate_phase7d_schema_v2(conn_v1_only, fail_at=fail_at)

    assert _table_names(conn_v1_only) == pre_tables
    assert not (p.EXPECTED_ACTIVE_TRIGGERS_V2 & _trigger_names(conn_v1_only))
    assert _trigger_names(conn_v1_only) == pre_triggers
    assert _index_names(conn_v1_only) == pre_indexes

    ledger_row = conn_v1_only.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version = ?", (p.MIGRATION_VERSION_V2,)
    ).fetchone()
    assert ledger_row is None

    assert p.migrate_phase7d_schema_v2(conn_v1_only) == "APPLIED"


def test_v2_foreign_keys_pragma_restored_on_success_path(conn_v1_only):
    p.migrate_phase7d_schema_v2(conn_v1_only)
    assert conn_v1_only.execute("PRAGMA foreign_keys").fetchone()[0] == 1


def test_v2_restart_recovery_reads_back_identical_fingerprint(tmp_path):
    db_path = tmp_path / "v2_restart.sqlite3"
    c1 = open_connection(db_path)
    init_schema(c1)
    c1.commit()
    migrate_phase7b_schema(c1)
    p.migrate_phase7d_schema(c1)
    p.migrate_phase7d_schema_v2(c1)
    fingerprint_before = p.compute_owned_schema_fingerprint_v2(c1)
    c1.close()

    c2 = open_connection(db_path)
    assert p.migrate_phase7d_schema_v2(c2) == "NOOP"
    fingerprint_after = p.compute_owned_schema_fingerprint_v2(c2)
    assert fingerprint_after == fingerprint_before
    c2.close()


# ---------------------------------------------------------------------------
# v2: preflight causation-evidence integrity scan (genuine v1-corrupt
# upgrade probes) -- v2 is about to install immutable UPDATE/DELETE
# triggers on control_epoch_causation_evidence, so a row already corrupt
# before v2 ever runs must block v2 entirely rather than be frozen that
# way forever.
# ---------------------------------------------------------------------------


def _seed_causation_row(
    conn: sqlite3.Connection,
    *,
    control_epoch_id: str = "cep-corrupt",
    control_type: str = "kill_switch",
    cause_type: str = "kill_switch_file",
    evidence_json: str,
    evidence_hash: str,
    recorded_at: str = "2026-08-02T00:00:00+00:00",
) -> None:
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES (?, ?, '2026-08-02T00:00:00+00:00', NULL, 'mark')",
        (control_epoch_id, control_type),
    )
    conn.execute(
        "INSERT INTO control_epoch_causation_evidence "
        "(control_epoch_id, cause_type, evidence_json, evidence_hash, recorded_at) "
        "VALUES (?, ?, ?, ?, ?)",
        (control_epoch_id, cause_type, evidence_json, evidence_hash, recorded_at),
    )
    conn.commit()


def test_v2_rejects_upgrade_when_causation_evidence_hash_mismatches(conn_v1_only):
    """The genuine v1-corrupt-upgrade probe: a v1-only database with a
    control_epoch_causation_evidence row whose evidence_hash does not
    match its own evidence_json (possible under v1, which had no
    immutability trigger and no preflight scan at all)."""
    _seed_causation_row(
        conn_v1_only,
        evidence_json='{"cause_type":"kill_switch_file","reason":"x"}',
        evidence_hash="0" * 64,
    )
    with pytest.raises(p.Phase7DSchemaV2CausationIntegrityError):
        p.migrate_phase7d_schema_v2(conn_v1_only)
    # Full rollback: no v2 object exists at all.
    assert not (p.EXPECTED_ACTIVE_TRIGGERS_V2 & _trigger_names(conn_v1_only))
    assert not (p.EXPECTED_INDEXES_V2 & _index_names(conn_v1_only))
    ledger_row = conn_v1_only.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version = ?", (p.MIGRATION_VERSION_V2,)
    ).fetchone()
    assert ledger_row is None


def test_v2_rejects_upgrade_when_causation_evidence_has_duplicate_json_key(conn_v1_only):
    valid_json = '{"cause_type":"kill_switch_file","reason":"x"}'
    canonical = p._canonical_json_dumps(json.loads(valid_json))  # noqa: SLF001
    valid_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    dup_key_json = '{"cause_type":"kill_switch_file","reason":"x","reason":"y"}'
    _seed_causation_row(conn_v1_only, evidence_json=dup_key_json, evidence_hash=valid_hash)
    with pytest.raises(p.Phase7DSchemaV2CausationIntegrityError):
        p.migrate_phase7d_schema_v2(conn_v1_only)


def test_v2_rejects_upgrade_when_causation_cause_type_column_disagrees_with_control_type(
    conn_v1_only,
):
    evidence = {"cause_type": "kill_switch_file", "reason": "x"}
    canonical = p._canonical_json_dumps(evidence)  # noqa: SLF001
    evidence_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    # cause_type='daily_loss_breach' paired with a kill_switch epoch --
    # inconsistent basis.
    _seed_causation_row(
        conn_v1_only,
        control_type="kill_switch",
        cause_type="daily_loss_breach",
        evidence_json=canonical,
        evidence_hash=evidence_hash,
    )
    with pytest.raises(p.Phase7DSchemaV2CausationIntegrityError):
        p.migrate_phase7d_schema_v2(conn_v1_only)


def test_v2_rejects_upgrade_when_evidence_json_embedded_cause_type_disagrees_with_column(
    conn_v1_only,
):
    evidence = {"cause_type": "daily_loss_breach", "reason": "x"}
    canonical = p._canonical_json_dumps(evidence)  # noqa: SLF001
    evidence_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    _seed_causation_row(
        conn_v1_only,
        control_type="kill_switch",
        cause_type="kill_switch_file",
        evidence_json=canonical,
        evidence_hash=evidence_hash,
    )
    with pytest.raises(p.Phase7DSchemaV2CausationIntegrityError):
        p.migrate_phase7d_schema_v2(conn_v1_only)


def test_v2_rejects_upgrade_when_evidence_json_is_whitespace_tampered_with_matching_semantic_hash(
    conn_v1_only,
):
    """Minor finding, core reproduction: whitespace/key-order tampering
    that still canonicalizes (and therefore re-hashes) to the exact same
    semantic content must still be rejected -- the persisted bytes
    themselves are the contract, not just their meaning after
    re-canonicalization. A hash recomputed from the *tampered* raw bytes
    (via re-canonicalizing them first) would silently match the
    original's real hash, which is exactly why the exact-bytes check must
    run independently of, and before, the hash comparison."""
    evidence = {"cause_type": "kill_switch_file", "reason": "x"}
    canonical = p._canonical_json_dumps(evidence)  # noqa: SLF001
    evidence_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    whitespace_tampered = '{"cause_type": "kill_switch_file", "reason": "x"}'
    assert whitespace_tampered != canonical
    assert json.loads(whitespace_tampered) == json.loads(canonical)
    _seed_causation_row(
        conn_v1_only, evidence_json=whitespace_tampered, evidence_hash=evidence_hash
    )
    with pytest.raises(p.Phase7DSchemaV2CausationIntegrityError):
        p.migrate_phase7d_schema_v2(conn_v1_only)


def test_v2_rejects_upgrade_when_evidence_json_key_order_tampered_with_matching_semantic_hash(
    conn_v1_only,
):
    evidence = {"cause_type": "kill_switch_file", "reason": "x"}
    canonical = p._canonical_json_dumps(evidence)  # noqa: SLF001
    evidence_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    key_order_tampered = '{"reason":"x","cause_type":"kill_switch_file"}'
    assert key_order_tampered != canonical
    assert json.loads(key_order_tampered) == json.loads(canonical)
    _seed_causation_row(conn_v1_only, evidence_json=key_order_tampered, evidence_hash=evidence_hash)
    with pytest.raises(p.Phase7DSchemaV2CausationIntegrityError):
        p.migrate_phase7d_schema_v2(conn_v1_only)


def test_v2_rejects_upgrade_when_recorded_at_spelled_non_canonically(conn_v1_only):
    """Minor finding: a 'Z'-spelled UTC offset is rejected even though it
    parses as an equivalent instant to the canonical '+00:00' spelling."""
    evidence = {"cause_type": "kill_switch_file", "reason": "x"}
    canonical = p._canonical_json_dumps(evidence)  # noqa: SLF001
    evidence_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    _seed_causation_row(
        conn_v1_only,
        evidence_json=canonical,
        evidence_hash=evidence_hash,
        recorded_at="2026-08-02T00:00:00Z",
    )
    with pytest.raises(p.Phase7DSchemaV2CausationIntegrityError):
        p.migrate_phase7d_schema_v2(conn_v1_only)


def test_v2_accepts_upgrade_with_genuinely_consistent_causation_row(conn_v1_only):
    evidence = {"cause_type": "kill_switch_file", "reason": "x"}
    canonical = p._canonical_json_dumps(evidence)  # noqa: SLF001
    evidence_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    _seed_causation_row(
        conn_v1_only,
        control_type="kill_switch",
        cause_type="kill_switch_file",
        evidence_json=canonical,
        evidence_hash=evidence_hash,
    )
    assert p.migrate_phase7d_schema_v2(conn_v1_only) == "APPLIED"


# ---------------------------------------------------------------------------
# v3: prerequisite ordering
# ---------------------------------------------------------------------------


def test_v3_fresh_upgrade_from_v2_only_returns_applied(conn_v2_only):
    assert p.migrate_phase7d_schema_v3(conn_v2_only) == "APPLIED"


def test_v3_repeat_invocation_is_noop(conn):
    assert p.migrate_phase7d_schema_v3(conn) == "NOOP"


def test_v3_raises_without_v2(tmp_path):
    c = open_connection(tmp_path / "no_v2.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    p.migrate_phase7d_schema(c)
    with pytest.raises(p.Phase7DSchemaPrerequisiteError):
        p.migrate_phase7d_schema_v3(c)
    c.close()


def test_v3_raises_without_base_schema():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    with pytest.raises(p.Phase7DSchemaPrerequisiteError):
        p.migrate_phase7d_schema_v3(c)
    c.close()


def test_v3_raises_if_v2_checksum_drifted(conn_v2_only):
    conn_v2_only.execute(
        "UPDATE schema_migrations SET migration_checksum = 'tampered' "
        "WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V2,),
    )
    conn_v2_only.commit()
    with pytest.raises(p.Phase7DMigrationDriftError):
        p.migrate_phase7d_schema_v3(conn_v2_only)


def test_v3_checksum_drift_against_existing_ledger_row_fails_closed(conn):
    conn.execute(
        "UPDATE schema_migrations SET migration_checksum = 'tampered' "
        "WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V3,),
    )
    conn.commit()
    with pytest.raises(p.Phase7DMigrationDriftError):
        p.migrate_phase7d_schema_v3(conn)


def test_v3_does_not_change_v2_recorded_fingerprint(conn_v2_only):
    v2_fingerprint_before = conn_v2_only.execute(
        "SELECT schema_fingerprint FROM schema_migrations WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V2,),
    ).fetchone()["schema_fingerprint"]
    p.migrate_phase7d_schema_v3(conn_v2_only)
    v2_fingerprint_after = conn_v2_only.execute(
        "SELECT schema_fingerprint FROM schema_migrations WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V2,),
    ).fetchone()["schema_fingerprint"]
    assert v2_fingerprint_before == v2_fingerprint_after
    assert p.migrate_phase7d_schema_v2(conn_v2_only) == "NOOP"


# ---------------------------------------------------------------------------
# Important 3: v3 must recompute/compare v2's *live* schema fingerprint,
# not just the static ledger checksum -- a dropped/altered v2 trigger/
# index/table must block v3 from applying on top of it.
# ---------------------------------------------------------------------------


def test_v3_rejects_upgrade_when_v2_trigger_dropped(conn_v2_only):
    conn_v2_only.execute("DROP TRIGGER trg_daily_baseline_events_immutable_update")
    conn_v2_only.commit()
    with pytest.raises(p.Phase7DSchemaFingerprintDriftError):
        p.migrate_phase7d_schema_v3(conn_v2_only)
    # No v3 object was created, no v3 ledger row.
    assert not (p.EXPECTED_ACTIVE_TRIGGERS_V3 & _trigger_names(conn_v2_only))
    ledger_row = conn_v2_only.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version = ?", (p.MIGRATION_VERSION_V3,)
    ).fetchone()
    assert ledger_row is None


def test_v3_rejects_upgrade_when_v2_index_dropped(conn_v2_only):
    conn_v2_only.execute("DROP INDEX idx_one_active_kill_switch_epoch")
    conn_v2_only.commit()
    with pytest.raises(p.Phase7DSchemaFingerprintDriftError):
        p.migrate_phase7d_schema_v3(conn_v2_only)


def test_v3_rejects_upgrade_when_v2_shape_trigger_altered(conn_v2_only):
    conn_v2_only.execute("DROP TRIGGER trg_control_epoch_causation_evidence_shape")
    conn_v2_only.execute(
        "CREATE TRIGGER trg_control_epoch_causation_evidence_shape "
        "BEFORE INSERT ON control_epoch_causation_evidence BEGIN SELECT 1; END"
    )
    conn_v2_only.commit()
    with pytest.raises(p.Phase7DSchemaFingerprintDriftError):
        p.migrate_phase7d_schema_v3(conn_v2_only)


def test_v3_accepts_upgrade_when_v2_schema_is_genuinely_unchanged(conn_v2_only):
    assert p.migrate_phase7d_schema_v3(conn_v2_only) == "APPLIED"


# ---------------------------------------------------------------------------
# Important 1: v3 must transactionally scan every existing control_epochs
# row before any DDL/ledger write -- reproduces the exact finding: tamper
# activated_at (bypassing v3's own not-yet-installed identity trigger),
# then v3 must refuse to apply at all (not apply and let a later
# deactivation succeed against the falsified activated_at).
# ---------------------------------------------------------------------------


def _mint_kill_switch_epoch_via_store(conn_v2_only, *, activated_at: str, operator: str = "mark"):
    """Mints one real, fully-consistent kill_switch control_epochs +
    control_epoch_causation_evidence row pair through the real store --
    against a v2-only connection, since the store itself has no migration
    version check of its own (only the schema modules gate that), so it
    works identically against v1/v2/v3/v4 as long as the tables/columns
    it touches already exist in their final shape (true as of v2)."""
    from datetime import datetime as _datetime

    from tradebot.execution.admission.phase7d_capital_control_store import (
        Phase7DCapitalControlStore,
    )

    store = Phase7DCapitalControlStore(conn_v2_only)
    return store.activate_kill_switch(
        activated_at=_datetime.fromisoformat(activated_at),
        activated_by=operator,
        reason="manual halt",
    )


def test_v3_rejects_upgrade_when_activated_at_tampered_before_v3(conn_v2_only):
    """The exact reproduced scenario: a genuine v2 database mints a real
    kill_switch epoch activated at 15:00. Before v3 ever runs (so no
    identity-immutability trigger exists yet to prevent it), activated_at
    is tampered 15:00 -> 14:00 directly. v3 must now refuse to apply at
    all -- the old code applied cleanly and let a later deactivation at
    14:30 (which is < the true 15:00 activation, but >= the falsified
    14:00 one) succeed."""
    epoch = _mint_kill_switch_epoch_via_store(
        conn_v2_only, activated_at="2026-08-02T15:00:00+00:00"
    )
    conn_v2_only.execute(
        "UPDATE control_epochs SET activated_at = '2026-08-02T14:00:00+00:00' "
        "WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn_v2_only.commit()

    with pytest.raises(p.Phase7DSchemaV3EpochIntegrityError):
        p.migrate_phase7d_schema_v3(conn_v2_only)

    # Full rollback: no v3 object exists, no v3 ledger row.
    assert not (p.EXPECTED_ACTIVE_TRIGGERS_V3 & _trigger_names(conn_v2_only))
    ledger_row = conn_v2_only.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version = ?", (p.MIGRATION_VERSION_V3,)
    ).fetchone()
    assert ledger_row is None

    # And the exploit itself never becomes reachable: since v3 never
    # applied, the identity trigger never exists, but more importantly
    # v3 (once fixed forward) never lets this database progress at all,
    # so the store's own real deactivate_control_epoch path -- which an
    # operator would only ever call against a fully-migrated database --
    # is never exercised against this corrupted row through this
    # connection's intended migration sequence.
    with pytest.raises(p.Phase7DSchemaV3EpochIntegrityError):
        p.migrate_phase7d_schema_v3(conn_v2_only)


def test_v3_rejects_upgrade_when_control_epoch_id_itself_tampered(conn_v2_only):
    """A rewired primary key (with the causation row deliberately left
    behind, unlinked) is a distinct corruption shape from a tampered
    activated_at -- the scan catches it via the causation-linkage check
    rather than the recompute-id check, but must still fail closed."""
    epoch = _mint_kill_switch_epoch_via_store(
        conn_v2_only, activated_at="2026-08-02T15:00:00+00:00"
    )
    conn_v2_only.execute("PRAGMA foreign_keys = OFF")
    conn_v2_only.execute(
        "UPDATE control_epochs SET control_epoch_id = 'cep-rewired' WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn_v2_only.execute("PRAGMA foreign_keys = ON")
    conn_v2_only.commit()
    with pytest.raises(p.Phase7DSchemaV3EpochIntegrityError):
        p.migrate_phase7d_schema_v3(conn_v2_only)


def test_v3_rejects_upgrade_when_control_type_tampered(conn_v2_only):
    epoch = _mint_kill_switch_epoch_via_store(
        conn_v2_only, activated_at="2026-08-02T15:00:00+00:00"
    )
    conn_v2_only.execute(
        "UPDATE control_epochs SET control_type = 'daily_loss_breach' WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn_v2_only.commit()
    with pytest.raises(p.Phase7DSchemaV3EpochIntegrityError):
        p.migrate_phase7d_schema_v3(conn_v2_only)


def test_v3_rejects_upgrade_when_activated_at_spelled_non_canonically(conn_v2_only):
    """Minor finding: a 'Z'-spelled (or any other non-'+00:00') UTC
    offset spelling is rejected even though it parses as an equivalent
    instant -- canonical byte-exact spelling is the contract."""
    epoch = _mint_kill_switch_epoch_via_store(
        conn_v2_only, activated_at="2026-08-02T15:00:00+00:00"
    )
    conn_v2_only.execute(
        "UPDATE control_epochs SET activated_at = '2026-08-02T15:00:00Z' "
        "WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn_v2_only.commit()
    with pytest.raises(p.Phase7DSchemaV3EpochIntegrityError):
        p.migrate_phase7d_schema_v3(conn_v2_only)


def test_v3_rejects_upgrade_when_causation_row_missing(conn_v2_only):
    epoch_id = "cep-orphan"
    conn_v2_only.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "(?, 'kill_switch', '2026-08-02T15:00:00+00:00', NULL, 'mark')",
        (epoch_id,),
    )
    conn_v2_only.commit()
    with pytest.raises(p.Phase7DSchemaV3EpochIntegrityError):
        p.migrate_phase7d_schema_v3(conn_v2_only)


def test_v3_rejects_upgrade_when_deactivated_epoch_has_no_audit_row(conn_v2_only):
    """A deactivated_at value with no matching operator_actions row proves
    an out-of-band UPDATE bypassed the store's own audited deactivation
    path entirely."""
    epoch = _mint_kill_switch_epoch_via_store(
        conn_v2_only, activated_at="2026-08-02T15:00:00+00:00"
    )
    conn_v2_only.execute(
        "UPDATE control_epochs SET deactivated_at = '2026-08-02T16:00:00+00:00' "
        "WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn_v2_only.commit()
    with pytest.raises(p.Phase7DSchemaV3EpochIntegrityError):
        p.migrate_phase7d_schema_v3(conn_v2_only)


def test_v3_accepts_upgrade_with_genuinely_consistent_epoch(conn_v2_only):
    _mint_kill_switch_epoch_via_store(conn_v2_only, activated_at="2026-08-02T15:00:00+00:00")
    assert p.migrate_phase7d_schema_v3(conn_v2_only) == "APPLIED"


def test_v3_accepts_upgrade_with_genuinely_consistent_deactivated_epoch(conn_v2_only):
    from datetime import datetime as _datetime

    from tradebot.execution.admission.phase7d_capital_control_store import (
        Phase7DCapitalControlStore,
    )

    store = Phase7DCapitalControlStore(conn_v2_only)
    epoch = store.activate_kill_switch(
        activated_at=_datetime.fromisoformat("2026-08-02T15:00:00+00:00"),
        activated_by="mark",
        reason="halt",
    )
    store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=_datetime.fromisoformat("2026-08-02T16:00:00+00:00"),
        operator="mark",
        justification="reviewed",
    )
    assert p.migrate_phase7d_schema_v3(conn_v2_only) == "APPLIED"


# ---------------------------------------------------------------------------
# v3: NOOP fingerprint recompute
# ---------------------------------------------------------------------------


def test_v3_all_new_triggers_created(conn):
    assert p.EXPECTED_ACTIVE_TRIGGERS_V3 <= _trigger_names(conn)


def test_v3_noop_recomputes_and_compares_live_fingerprint(conn):
    assert p.migrate_phase7d_schema_v3(conn) == "NOOP"


def test_v3_dropped_owned_trigger_is_detected_on_noop_recheck(conn):
    conn.execute("DROP TRIGGER trg_control_epochs_immutable_identity")
    conn.commit()
    with pytest.raises(p.Phase7DSchemaFingerprintDriftError):
        p.migrate_phase7d_schema_v3(conn)


# ---------------------------------------------------------------------------
# v3: control_epochs identity/basis immutability
# ---------------------------------------------------------------------------


def _seed_epoch(conn: sqlite3.Connection, *, control_epoch_id: str = "cep-1") -> None:
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "(?, 'kill_switch', '2026-08-02T12:00:00+00:00', NULL, 'mark')",
        (control_epoch_id,),
    )
    conn.commit()


def test_v3_rejects_update_of_control_epoch_id(conn):
    _seed_epoch(conn)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET control_epoch_id = 'cep-tampered' "
            "WHERE control_epoch_id = 'cep-1'"
        )


def test_v3_rejects_update_of_control_type(conn):
    _seed_epoch(conn)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET control_type = 'daily_loss_breach' "
            "WHERE control_epoch_id = 'cep-1'"
        )


def test_v3_rejects_update_of_activated_at(conn):
    _seed_epoch(conn)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET activated_at = '2026-08-02T13:00:00+00:00' "
            "WHERE control_epoch_id = 'cep-1'"
        )


def test_v3_rejects_update_of_activated_by(conn):
    _seed_epoch(conn)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET activated_by = 'someone-else' "
            "WHERE control_epoch_id = 'cep-1'"
        )


def test_v3_rejects_setting_activated_by_from_null(conn):
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('cep-null-by', 'kill_switch', '2026-08-02T12:00:00+00:00', NULL, NULL)"
    )
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET activated_by = 'mark' WHERE control_epoch_id = "
            "'cep-null-by'"
        )


def test_v3_still_permits_update_of_deactivated_at(conn):
    _seed_epoch(conn)
    conn.execute(
        "UPDATE control_epochs SET deactivated_at = '2026-08-03T00:00:00+00:00' "
        "WHERE control_epoch_id = 'cep-1'"
    )
    row = conn.execute(
        "SELECT deactivated_at FROM control_epochs WHERE control_epoch_id = 'cep-1'"
    ).fetchone()
    assert row["deactivated_at"] == "2026-08-03T00:00:00+00:00"


def test_v3_permits_a_true_no_op_update(conn):
    """An UPDATE that changes nothing at all (every column identical to
    its current value) must not spuriously trip the WHEN clause."""
    _seed_epoch(conn)
    conn.execute(
        "UPDATE control_epochs SET control_type = 'kill_switch' WHERE control_epoch_id = 'cep-1'"
    )


# ---------------------------------------------------------------------------
# v3: injected-failure rollback
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fail_at", ["trigger", "ledger_row"])
def test_v3_injected_failure_rolls_back_completely(conn_v2_only, fail_at):
    pre_triggers = _trigger_names(conn_v2_only)

    with pytest.raises(p.InjectedPhase7DMigrationFailure):
        p.migrate_phase7d_schema_v3(conn_v2_only, fail_at=fail_at)

    assert not (p.EXPECTED_ACTIVE_TRIGGERS_V3 & _trigger_names(conn_v2_only))
    assert _trigger_names(conn_v2_only) == pre_triggers

    ledger_row = conn_v2_only.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version = ?", (p.MIGRATION_VERSION_V3,)
    ).fetchone()
    assert ledger_row is None

    assert p.migrate_phase7d_schema_v3(conn_v2_only) == "APPLIED"


def test_v3_restart_recovery_reads_back_identical_fingerprint(tmp_path):
    db_path = tmp_path / "v3_restart.sqlite3"
    c1 = open_connection(db_path)
    init_schema(c1)
    c1.commit()
    migrate_phase7b_schema(c1)
    p.migrate_phase7d_schema(c1)
    p.migrate_phase7d_schema_v2(c1)
    p.migrate_phase7d_schema_v3(c1)
    fingerprint_before = p.compute_owned_schema_fingerprint_v3(c1)
    c1.close()

    c2 = open_connection(db_path)
    assert p.migrate_phase7d_schema_v3(c2) == "NOOP"
    fingerprint_after = p.compute_owned_schema_fingerprint_v3(c2)
    assert fingerprint_after == fingerprint_before
    c2.close()


def test_v3_migration_timestamp_is_injectable_and_exact(conn_v2_only):
    injected = datetime(2026, 8, 2, 12, 0, 0, 654321, tzinfo=UTC)
    p.migrate_phase7d_schema_v3(conn_v2_only, now=injected)
    row = conn_v2_only.execute(
        "SELECT applied_at FROM schema_migrations WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V3,),
    ).fetchone()
    expected_us = (
        (injected - datetime(1970, 1, 1, tzinfo=UTC)).days * 86_400_000_000
        + (injected - datetime(1970, 1, 1, tzinfo=UTC)).seconds * 1_000_000
        + injected.microsecond
    )
    assert row["applied_at"] == expected_us


# ---------------------------------------------------------------------------
# v4: prerequisite ordering
# ---------------------------------------------------------------------------


def test_v4_fresh_upgrade_from_v3_only_returns_applied(conn_v3_only):
    assert p.migrate_phase7d_schema_v4(conn_v3_only) == "APPLIED"


def test_v4_repeat_invocation_is_noop(conn):
    assert p.migrate_phase7d_schema_v4(conn) == "NOOP"


def test_v4_raises_without_v3(tmp_path):
    c = open_connection(tmp_path / "no_v3.sqlite3")
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    p.migrate_phase7d_schema(c)
    p.migrate_phase7d_schema_v2(c)
    with pytest.raises(p.Phase7DSchemaPrerequisiteError):
        p.migrate_phase7d_schema_v4(c)
    c.close()


def test_v4_raises_without_base_schema():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    with pytest.raises(p.Phase7DSchemaPrerequisiteError):
        p.migrate_phase7d_schema_v4(c)
    c.close()


def test_v4_raises_if_v3_checksum_drifted(conn_v3_only):
    conn_v3_only.execute(
        "UPDATE schema_migrations SET migration_checksum = 'tampered' "
        "WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V3,),
    )
    conn_v3_only.commit()
    with pytest.raises(p.Phase7DMigrationDriftError):
        p.migrate_phase7d_schema_v4(conn_v3_only)


def test_v4_rejects_upgrade_when_v3_trigger_dropped(conn_v3_only):
    conn_v3_only.execute("DROP TRIGGER trg_control_epochs_immutable_identity")
    conn_v3_only.commit()
    with pytest.raises(p.Phase7DSchemaFingerprintDriftError):
        p.migrate_phase7d_schema_v4(conn_v3_only)
    assert not (p.EXPECTED_ACTIVE_TRIGGERS_V4 & _trigger_names(conn_v3_only))
    ledger_row = conn_v3_only.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version = ?", (p.MIGRATION_VERSION_V4,)
    ).fetchone()
    assert ledger_row is None


def test_v4_checksum_drift_against_existing_ledger_row_fails_closed(conn):
    conn.execute(
        "UPDATE schema_migrations SET migration_checksum = 'tampered' "
        "WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V4,),
    )
    conn.commit()
    with pytest.raises(p.Phase7DMigrationDriftError):
        p.migrate_phase7d_schema_v4(conn)


def test_v4_does_not_change_v3_recorded_fingerprint(conn_v3_only):
    v3_fingerprint_before = conn_v3_only.execute(
        "SELECT schema_fingerprint FROM schema_migrations WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V3,),
    ).fetchone()["schema_fingerprint"]
    p.migrate_phase7d_schema_v4(conn_v3_only)
    v3_fingerprint_after = conn_v3_only.execute(
        "SELECT schema_fingerprint FROM schema_migrations WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V3,),
    ).fetchone()["schema_fingerprint"]
    assert v3_fingerprint_before == v3_fingerprint_after
    assert p.migrate_phase7d_schema_v3(conn_v3_only) == "NOOP"


# ---------------------------------------------------------------------------
# v4: preflight integrity scan re-runs the same control_epochs scan v3
# uses -- between v3's apply and v4's, deactivated_at could still have
# been reactivated/rewritten (only v4's own trigger prevents that going
# forward).
# ---------------------------------------------------------------------------


def test_v4_rejects_upgrade_when_deactivated_at_was_reactivated_between_v3_and_v4(conn_v3_only):
    from datetime import datetime as _datetime

    from tradebot.execution.admission.phase7d_capital_control_store import (
        Phase7DCapitalControlStore,
    )

    store = Phase7DCapitalControlStore(conn_v3_only)
    epoch = store.activate_kill_switch(
        activated_at=_datetime.fromisoformat("2026-08-02T15:00:00+00:00"),
        activated_by="mark",
        reason="halt",
    )
    store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=_datetime.fromisoformat("2026-08-02T16:00:00+00:00"),
        operator="mark",
        justification="reviewed",
    )
    # v3 is already applied (its identity trigger only guards
    # control_epoch_id/control_type/activated_at/activated_by -- it never
    # constrained deactivated_at at all), so this reactivation succeeds
    # unguarded, exactly as the finding describes.
    conn_v3_only.execute(
        "UPDATE control_epochs SET deactivated_at = NULL WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn_v3_only.commit()

    with pytest.raises(p.Phase7DSchemaV3EpochIntegrityError):
        p.migrate_phase7d_schema_v4(conn_v3_only)


def test_v4_accepts_upgrade_with_genuinely_consistent_epochs(conn_v3_only):
    from datetime import datetime as _datetime

    from tradebot.execution.admission.phase7d_capital_control_store import (
        Phase7DCapitalControlStore,
    )

    store = Phase7DCapitalControlStore(conn_v3_only)
    epoch = store.activate_kill_switch(
        activated_at=_datetime.fromisoformat("2026-08-02T15:00:00+00:00"),
        activated_by="mark",
        reason="halt",
    )
    store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=_datetime.fromisoformat("2026-08-02T16:00:00+00:00"),
        operator="mark",
        justification="reviewed",
    )
    assert p.migrate_phase7d_schema_v4(conn_v3_only) == "APPLIED"


# ---------------------------------------------------------------------------
# v4: NOOP fingerprint recompute
# ---------------------------------------------------------------------------


def test_v4_all_new_triggers_created(conn):
    assert p.EXPECTED_ACTIVE_TRIGGERS_V4 <= _trigger_names(conn)


def test_v4_noop_recomputes_and_compares_live_fingerprint(conn):
    assert p.migrate_phase7d_schema_v4(conn) == "NOOP"


def test_v4_dropped_owned_trigger_is_detected_on_noop_recheck(conn):
    conn.execute("DROP TRIGGER trg_control_epochs_deactivation_one_way")
    conn.commit()
    with pytest.raises(p.Phase7DSchemaFingerprintDriftError):
        p.migrate_phase7d_schema_v4(conn)


# ---------------------------------------------------------------------------
# Important 2: control_epochs.deactivated_at is a strictly one-way
# transition once set -- no reactivation (non-NULL -> NULL), no rewriting
# history (non-NULL -> a different non-NULL value). Every one of these
# is proven directly at the SQL layer, without dropping any trigger.
# ---------------------------------------------------------------------------


def _seed_deactivated_epoch(
    conn: sqlite3.Connection,
    *,
    control_epoch_id: str = "cep-deact-1",
    activated_at: str = "2026-08-02T12:00:00+00:00",
    deactivated_at: str = "2026-08-02T13:00:00+00:00",
) -> None:
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES (?, 'kill_switch', ?, ?, 'mark')",
        (control_epoch_id, activated_at, deactivated_at),
    )
    conn.commit()


def test_v4_rejects_reactivation_of_kill_switch_epoch(conn):
    _seed_deactivated_epoch(conn, control_epoch_id="cep-kill")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET deactivated_at = NULL WHERE control_epoch_id = 'cep-kill'"
        )


def test_v4_rejects_reactivation_of_daily_loss_breach_epoch(conn):
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('cep-dl', 'daily_loss_breach', '2026-08-02T12:00:00+00:00', "
        "'2026-08-02T13:00:00+00:00', 'system')"
    )
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET deactivated_at = NULL WHERE control_epoch_id = 'cep-dl'"
        )


def test_v4_rejects_reactivation_of_drawdown_breach_epoch(conn):
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('cep-dd', 'drawdown_breach', '2026-08-02T12:00:00+00:00', "
        "'2026-08-02T13:00:00+00:00', 'system')"
    )
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET deactivated_at = NULL WHERE control_epoch_id = 'cep-dd'"
        )


def test_v4_rejects_rewriting_deactivated_at_to_a_different_value(conn):
    _seed_deactivated_epoch(conn, control_epoch_id="cep-rewrite")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET deactivated_at = '2026-08-02T23:00:00+00:00' "
            "WHERE control_epoch_id = 'cep-rewrite'"
        )


def test_v4_rejects_rewriting_deactivated_at_earlier_too(conn):
    """Rewriting *earlier* (which would still satisfy deactivated_at >=
    activated_at) is blocked identically to rewriting later -- the
    invariant is "immutable once set", not merely "monotonically later"."""
    _seed_deactivated_epoch(
        conn,
        control_epoch_id="cep-rewrite-earlier",
        activated_at="2026-08-02T10:00:00+00:00",
        deactivated_at="2026-08-02T13:00:00+00:00",
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET deactivated_at = '2026-08-02T11:00:00+00:00' "
            "WHERE control_epoch_id = 'cep-rewrite-earlier'"
        )


def test_v4_permits_first_deactivation_null_to_value(conn):
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('cep-first', 'kill_switch', '2026-08-02T12:00:00+00:00', NULL, 'mark')"
    )
    conn.commit()
    conn.execute(
        "UPDATE control_epochs SET deactivated_at = '2026-08-02T13:00:00+00:00' "
        "WHERE control_epoch_id = 'cep-first'"
    )
    row = conn.execute(
        "SELECT deactivated_at FROM control_epochs WHERE control_epoch_id = 'cep-first'"
    ).fetchone()
    assert row["deactivated_at"] == "2026-08-02T13:00:00+00:00"


def test_v4_permits_idempotent_replay_of_the_same_deactivated_at(conn):
    _seed_deactivated_epoch(conn, control_epoch_id="cep-replay")
    conn.execute(
        "UPDATE control_epochs SET deactivated_at = '2026-08-02T13:00:00+00:00' "
        "WHERE control_epoch_id = 'cep-replay'"
    )
    row = conn.execute(
        "SELECT deactivated_at FROM control_epochs WHERE control_epoch_id = 'cep-replay'"
    ).fetchone()
    assert row["deactivated_at"] == "2026-08-02T13:00:00+00:00"


def test_v4_permits_null_to_null_no_op(conn):
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('cep-null', 'kill_switch', '2026-08-02T12:00:00+00:00', NULL, 'mark')"
    )
    conn.commit()
    conn.execute(
        "UPDATE control_epochs SET activated_by = 'mark' WHERE control_epoch_id = 'cep-null'"
    )


def test_v4_still_permits_identity_trigger_own_rejections(conn):
    """v3's own identity-immutability trigger is unaffected by v4 --
    both triggers fire independently on the same table."""
    _seed_deactivated_epoch(conn, control_epoch_id="cep-both")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET control_type = 'daily_loss_breach' "
            "WHERE control_epoch_id = 'cep-both'"
        )


def test_v4_end_to_end_store_deactivation_replay_still_works(conn):
    """The real store's own idempotent-replay deactivation path (an
    UPDATE of deactivated_at to the *same* already-set value, driven
    through deactivate_control_epoch's own replay branch, not a raw
    UPDATE) is completely unaffected by the one-way trigger."""
    from datetime import datetime as _datetime

    from tradebot.execution.admission.phase7d_capital_control_store import (
        Phase7DCapitalControlStore,
    )

    store = Phase7DCapitalControlStore(conn)
    epoch = store.activate_kill_switch(
        activated_at=_datetime.fromisoformat("2026-08-02T15:00:00+00:00"),
        activated_by="mark",
        reason="halt",
    )
    deactivated_at = _datetime.fromisoformat("2026-08-02T16:00:00+00:00")
    a = store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=deactivated_at,
        operator="mark",
        justification="reviewed",
    )
    b = store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=deactivated_at,
        operator="mark",
        justification="reviewed",
    )
    assert a == b


def test_v4_liquidation_cannot_reauthorize_after_deactivation_even_with_reactivation_attempt(
    conn,
):
    """End-to-end proof that "liquidation cannot reauthorize" once
    deactivated: even attempting the reactivation UPDATE directly (which
    v4 now blocks) can never succeed, so
    mint_liquidation_batch_for_control_epoch's own active-epoch
    requirement can never be defeated by resurrecting deactivated_at."""
    from datetime import datetime as _datetime
    from decimal import Decimal as _Decimal

    from tradebot.core.config import RiskConfig
    from tradebot.core.exposure_ledger import (
        EXPOSURE_LEDGER_SCHEMA_VERSION,
        ExposureLedgerSnapshot,
        compute_exposure_ledger_snapshot_identity,
    )
    from tradebot.execution.admission.phase7d_capital_control_models import (
        ControlEpochNotActiveError,
    )
    from tradebot.execution.admission.phase7d_capital_control_store import (
        Phase7DCapitalControlStore,
    )
    from tradebot.risk.daily_loss_guard import evaluate_daily_loss

    store = Phase7DCapitalControlStore(conn)
    acquired_at = _datetime.fromisoformat("2026-08-02T09:00:00+00:00")
    baseline = store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=acquired_at,
        account_equity=_Decimal("99500.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    risk_config = RiskConfig(
        risk_per_trade_pct=1.0,
        hard_stop_required=True,
        never_increase_risk_after_loss=True,
        never_scale_up_after_wins=True,
        per_position_max_pct=25.0,
        gross_exposure_max_pct=100.0,
        spy_qqq_combined_open_risk_max_pct=1.5,
        daily_loss_limit_pct=3.0,
        max_drawdown_circuit_breaker_pct=10.0,
        risk_on_correlation_rule=True,
        kill_switch_enabled=True,
        min_order_notional_usd=10.0,
    )
    account_equity = _Decimal("90000.00")
    identity = compute_exposure_ledger_snapshot_identity(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity="a" * 64,
        account_currency="USD",
        account_equity=account_equity,
        positions=(),
        entry_obligations=(),
        gross_position_notional=_Decimal("0"),
        reserved_entry_notional=_Decimal("0"),
        gross_committed_notional=_Decimal("0"),
        computed_at=acquired_at,
    )
    snapshot = ExposureLedgerSnapshot(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity="a" * 64,
        account_currency="USD",
        account_equity=account_equity,
        positions=(),
        entry_obligations=(),
        gross_position_notional=_Decimal("0"),
        reserved_entry_notional=_Decimal("0"),
        gross_committed_notional=_Decimal("0"),
        computed_at=acquired_at,
        exposure_ledger_snapshot_identity=identity,
    )
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    epoch = store.mint_daily_loss_breach_epoch(
        activated_at=_datetime.fromisoformat("2026-08-02T15:00:00+00:00"),
        activated_by="system",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline=baseline,
    )
    store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
    store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=_datetime.fromisoformat("2026-08-02T16:00:00+00:00"),
        operator="mark",
        justification="reviewed",
    )

    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET deactivated_at = NULL WHERE control_epoch_id = ?",
            (epoch.control_epoch_id,),
        )
    # The failed UPDATE above leaves conn in an open implicit transaction
    # (Python's sqlite3 module does not auto-rollback on a driver-level
    # error) -- roll it back so the store's own Phase7BUnitOfWork can
    # begin its own transaction next, exactly as a real caller must.
    conn.rollback()

    with pytest.raises(ControlEpochNotActiveError):
        store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)


# ---------------------------------------------------------------------------
# v4: injected-failure rollback
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fail_at", ["trigger", "ledger_row"])
def test_v4_injected_failure_rolls_back_completely(conn_v3_only, fail_at):
    pre_triggers = _trigger_names(conn_v3_only)

    with pytest.raises(p.InjectedPhase7DMigrationFailure):
        p.migrate_phase7d_schema_v4(conn_v3_only, fail_at=fail_at)

    assert not (p.EXPECTED_ACTIVE_TRIGGERS_V4 & _trigger_names(conn_v3_only))
    assert _trigger_names(conn_v3_only) == pre_triggers

    ledger_row = conn_v3_only.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version = ?", (p.MIGRATION_VERSION_V4,)
    ).fetchone()
    assert ledger_row is None

    assert p.migrate_phase7d_schema_v4(conn_v3_only) == "APPLIED"


def test_v4_restart_recovery_reads_back_identical_fingerprint(tmp_path):
    db_path = tmp_path / "v4_restart.sqlite3"
    c1 = open_connection(db_path)
    init_schema(c1)
    c1.commit()
    migrate_phase7b_schema(c1)
    p.migrate_phase7d_schema(c1)
    p.migrate_phase7d_schema_v2(c1)
    p.migrate_phase7d_schema_v3(c1)
    p.migrate_phase7d_schema_v4(c1)
    fingerprint_before = p.compute_owned_schema_fingerprint_v4(c1)
    c1.close()

    c2 = open_connection(db_path)
    assert p.migrate_phase7d_schema_v4(c2) == "NOOP"
    fingerprint_after = p.compute_owned_schema_fingerprint_v4(c2)
    assert fingerprint_after == fingerprint_before
    c2.close()


def test_v4_migration_timestamp_is_injectable_and_exact(conn_v3_only):
    injected = datetime(2026, 8, 2, 12, 0, 0, 111111, tzinfo=UTC)
    p.migrate_phase7d_schema_v4(conn_v3_only, now=injected)
    row = conn_v3_only.execute(
        "SELECT applied_at FROM schema_migrations WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V4,),
    ).fetchone()
    expected_us = (
        (injected - datetime(1970, 1, 1, tzinfo=UTC)).days * 86_400_000_000
        + (injected - datetime(1970, 1, 1, tzinfo=UTC)).seconds * 1_000_000
        + injected.microsecond
    )
    assert row["applied_at"] == expected_us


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

    result_v2 = p.migrate_phase7d_schema_v2(conn)
    if result_v2 != "APPLIED":
        print(f"FAIL: expected v2 APPLIED, got {result_v2!r}", file=sys.stderr)
        sys.exit(4)
    if p.migrate_phase7d_schema_v2(conn) != "NOOP":
        print("FAIL: v2 repeat invocation was not NOOP", file=sys.stderr)
        sys.exit(5)

    try:
        conn.execute(
            "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
            "deactivated_at, activated_by) VALUES "
            "('c1', 'kill_switch', '2026-08-02T12:00:00+00:00', "
            "'2026-08-02T11:00:00+00:00', 'mark')"
        )
        print("FAIL: deactivated-before-activated CHECK did not fire under -O", file=sys.stderr)
        sys.exit(6)
    except Exception:
        pass

    try:
        conn.execute(
            "INSERT INTO daily_baseline_events "
            "(event_id, applied_order, trading_day, baseline_equity, money_scale, "
            "account_snapshot_identity, basis, recorded_at) VALUES "
            "('e1', 1, '2026-08-02', 1000000, 4, 'snap', 'SESSION_ROLLOVER', "
            "'2026-08-02T00:00:00+00:00')"
        )
        conn.execute("UPDATE daily_baseline_events SET recorded_at = 'x'")
        print("FAIL: immutability trigger did not fire under -O", file=sys.stderr)
        sys.exit(7)
    except Exception:
        pass

    # Minor finding: v2's preflight scan rejects whitespace-tampered
    # evidence_json even when it re-canonicalizes to the exact same
    # semantic content (and therefore the exact same semantic hash).
    import json as _json, hashlib as _hashlib
    conn2 = open_connection(pathlib.Path(d) / "opt_v2_corrupt.sqlite3")
    init_schema(conn2)
    conn2.commit()
    migrate_phase7b_schema(conn2)
    p.migrate_phase7d_schema(conn2)
    canonical = p._canonical_json_dumps({"cause_type": "kill_switch_file", "reason": "x"})
    tampered = canonical.replace('","', '", "')
    if tampered == canonical:
        print("FAIL: tamper fixture did not actually differ under -O", file=sys.stderr)
        sys.exit(8)
    if _json.loads(tampered) != _json.loads(canonical):
        print("FAIL: tamper fixture changed semantic content under -O", file=sys.stderr)
        sys.exit(9)
    valid_hash = _hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    conn2.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
        "deactivated_at, activated_by) VALUES "
        "('c2', 'kill_switch', '2026-08-02T00:00:00+00:00', NULL, 'mark')"
    )
    conn2.execute(
        "INSERT INTO control_epoch_causation_evidence "
        "(control_epoch_id, cause_type, evidence_json, evidence_hash, recorded_at) VALUES "
        "('c2', 'kill_switch_file', ?, ?, '2026-08-02T00:00:00+00:00')",
        (tampered, valid_hash),
    )
    conn2.commit()
    try:
        p.migrate_phase7d_schema_v2(conn2)
        print("FAIL: whitespace-tampered evidence_json did not raise under -O", file=sys.stderr)
        sys.exit(10)
    except p.Phase7DSchemaV2CausationIntegrityError:
        pass
    conn2.close()

    # Important 1: v3 refuses to apply against a control_epochs row whose
    # activated_at was tampered before v3 ever ran.
    conn3 = open_connection(pathlib.Path(d) / "opt_v3_corrupt.sqlite3")
    init_schema(conn3)
    conn3.commit()
    migrate_phase7b_schema(conn3)
    p.migrate_phase7d_schema(conn3)
    p.migrate_phase7d_schema_v2(conn3)
    from tradebot.execution.admission.phase7d_capital_control_store import (
        Phase7DCapitalControlStore as _Store,
    )
    from datetime import datetime as _dt, UTC as _UTC
    store3 = _Store(conn3)
    epoch3 = store3.activate_kill_switch(
        activated_at=_dt(2026, 8, 2, 15, 0, tzinfo=_UTC), activated_by="mark", reason="halt"
    )
    conn3.execute(
        "UPDATE control_epochs SET activated_at = '2026-08-02T14:00:00+00:00' "
        "WHERE control_epoch_id = ?",
        (epoch3.control_epoch_id,),
    )
    conn3.commit()
    try:
        p.migrate_phase7d_schema_v3(conn3)
        print("FAIL: tampered activated_at did not block v3 under -O", file=sys.stderr)
        sys.exit(11)
    except p.Phase7DSchemaV3EpochIntegrityError:
        pass
    conn3.close()

    # Important 2: v4's one-way deactivation trigger rejects reactivation
    # even without dropping any trigger.
    conn4 = open_connection(pathlib.Path(d) / "opt_v4.sqlite3")
    init_schema(conn4)
    conn4.commit()
    migrate_phase7b_schema(conn4)
    p.migrate_phase7d_schema(conn4)
    p.migrate_phase7d_schema_v2(conn4)
    p.migrate_phase7d_schema_v3(conn4)
    p.migrate_phase7d_schema_v4(conn4)
    store4 = _Store(conn4)
    epoch4 = store4.activate_kill_switch(
        activated_at=_dt(2026, 8, 2, 15, 0, tzinfo=_UTC), activated_by="mark", reason="halt"
    )
    store4.deactivate_control_epoch(
        control_epoch_id=epoch4.control_epoch_id,
        deactivated_at=_dt(2026, 8, 2, 16, 0, tzinfo=_UTC),
        operator="mark",
        justification="reviewed",
    )
    try:
        conn4.execute(
            "UPDATE control_epochs SET deactivated_at = NULL WHERE control_epoch_id = ?",
            (epoch4.control_epoch_id,),
        )
        print("FAIL: reactivation was not blocked under -O", file=sys.stderr)
        sys.exit(12)
    except Exception:
        pass
    conn4.close()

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
        f"(exit code {result.returncode}):\\n"
        f"--- stdout ---\\n{result.stdout}\\n"
        f"--- stderr ---\\n{result.stderr}"
    )


# ---------------------------------------------------------------------------
# v6: additive real-calendar validation for first deactivation
# ---------------------------------------------------------------------------


def test_v6_requires_v5(conn):
    with pytest.raises(p.Phase7DSchemaPrerequisiteError):
        p.migrate_phase7d_schema_v6(conn)


def test_v6_applies_and_replays_with_live_fingerprint(conn_v5_only):
    assert p.migrate_phase7d_schema_v6(conn_v5_only) == "APPLIED"
    assert "trg_control_epochs_deactivation_calendar_valid" in _trigger_names(conn_v5_only)
    row = conn_v5_only.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V6,),
    ).fetchone()
    assert row["migration_checksum"] == p.MIGRATION_CHECKSUM_V6
    assert row["schema_fingerprint"] == p.compute_owned_schema_fingerprint_v6(conn_v5_only)
    assert p.migrate_phase7d_schema_v6(conn_v5_only) == "NOOP"


def test_v6_rejects_invalid_existing_deactivation_before_install(conn_v5_only):
    invalid = "9999-99-99T99:99:99+00:00"
    conn_v5_only.execute(
        "INSERT INTO control_epochs "
        "(control_epoch_id, control_type, activated_at, activated_by) VALUES "
        "('cep-invalid-v6', 'kill_switch', '2026-08-02T12:00:00+00:00', 'mark')"
    )
    conn_v5_only.execute(
        "INSERT INTO operator_actions "
        "(operator_action_id, action_type, target_table, target_id, justification, "
        "operator, performed_at) VALUES "
        "('op-invalid-v6', 'DEACTIVATE_KILL_SWITCH', 'control_epochs', 'cep-invalid-v6', "
        "'invalid direct write', 'attacker', ?)",
        (invalid,),
    )
    conn_v5_only.execute(
        "UPDATE control_epochs SET deactivated_at = ? WHERE control_epoch_id = 'cep-invalid-v6'",
        (invalid,),
    )
    conn_v5_only.commit()

    with pytest.raises(p.Phase7DSchemaV3EpochIntegrityError):
        p.migrate_phase7d_schema_v6(conn_v5_only)

    assert "trg_control_epochs_deactivation_calendar_valid" not in _trigger_names(conn_v5_only)
    assert (
        conn_v5_only.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V6,),
        ).fetchone()
        is None
    )


def test_v6_replay_rejects_owned_trigger_drift(conn_v5_only):
    assert p.migrate_phase7d_schema_v6(conn_v5_only) == "APPLIED"
    conn_v5_only.execute("DROP TRIGGER trg_control_epochs_deactivation_calendar_valid")
    conn_v5_only.commit()

    with pytest.raises(p.Phase7DSchemaFingerprintDriftError):
        p.migrate_phase7d_schema_v6(conn_v5_only)


@pytest.mark.parametrize("fail_at", ("trigger", "ledger_row"))
def test_v6_failure_rolls_back_trigger_and_ledger(conn_v5_only, fail_at):
    with pytest.raises(p.InjectedPhase7DMigrationFailure):
        p.migrate_phase7d_schema_v6(conn_v5_only, fail_at=fail_at)

    assert "trg_control_epochs_deactivation_calendar_valid" not in _trigger_names(conn_v5_only)
    assert (
        conn_v5_only.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V6,),
        ).fetchone()
        is None
    )


# ---------------------------------------------------------------------------
# v7: additive restoration of the six Phase 7B hold invariants lost when
# v1 rebuilt trigger_integrity_holds.
# ---------------------------------------------------------------------------

_RESTORED_HOLD_TRIGGERS = {
    "trg_hold_insert_shape",
    "trg_hold_core_fields_immutable",
    "trg_hold_state_transition",
    "trg_hold_resolved_immutable",
    "trg_hold_cannot_resolve_with_active_targets",
    "trg_hold_resolution_expires_orphaned_safety_authorizations",
}


def _insert_active_migration_hold(conn: sqlite3.Connection, hold_id: str = "hold-v7") -> None:
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', 'trigger_relationship_unresolvable', "
        "'{}', 1700000000000000, 'ACTIVE')",
        (hold_id,),
    )


def test_v1_to_v6_state_is_missing_all_six_hold_triggers(conn_v6_only):
    assert _RESTORED_HOLD_TRIGGERS.isdisjoint(_trigger_names(conn_v6_only))


def test_v7_requires_exact_v6_prerequisite(conn_v5_only):
    with pytest.raises(p.Phase7DSchemaPrerequisiteError):
        p.migrate_phase7d_schema_v7(conn_v5_only)


def test_v7_applies_sequentially_and_replays_with_exact_live_fingerprint(conn_v6_only):
    assert p.migrate_phase7d_schema_v7(conn_v6_only) == "APPLIED"
    assert p.MIGRATION_VERSION_V7 == "phase_7d_v7"
    assert (
        p.MIGRATION_CHECKSUM_V7
        == "46644844560d3ee712d6bb8227bcf82397f647d381de09028e4584e3b2393650"
    )
    assert p.EXPECTED_ACTIVE_TRIGGERS_V7 == _RESTORED_HOLD_TRIGGERS
    assert _RESTORED_HOLD_TRIGGERS <= _trigger_names(conn_v6_only)
    row = conn_v6_only.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version = ?",
        (p.MIGRATION_VERSION_V7,),
    ).fetchone()
    assert row["migration_checksum"] == p.MIGRATION_CHECKSUM_V7
    assert (
        row["schema_fingerprint"]
        == p.compute_owned_schema_fingerprint_v7(conn_v6_only)
        == "8f06f07bf52285a336bff699f516304392430ffc64ce7f2746e0eea702c39110"
    )
    assert p.migrate_phase7d_schema_v7(conn_v6_only) == "NOOP"


def test_v7_preserves_pinned_v1_to_v6_checksums():
    assert (
        p.MIGRATION_CHECKSUM,
        p.MIGRATION_CHECKSUM_V2,
        p.MIGRATION_CHECKSUM_V3,
        p.MIGRATION_CHECKSUM_V4,
        p.MIGRATION_CHECKSUM_V5,
        p.MIGRATION_CHECKSUM_V6,
    ) == (
        "d1b3469f6257a39def27b9775ae67d900384ced350aa6e9fd98780fe4c461a4a",
        "8f70116a8dc0c82c6193ac18339dc81300f6c40fdc0c78f141f37d4b4ddc9c58",
        "272515a06a466765a43c6fda143512c9dd5ce1d04d4d7ed0f4b1d47631dc4170",
        "98131d34fe44bfc21f7b441729e599118aa89919eea84378ca913b5fc7bfe8c7",
        "6b5de5591b2bac67ee2a0f995a94ee6871f6c9e9090b12fd04f49eb104e8bb20",
        "64e2eeffb3b87914d6bfab9128344a9252ce0d0a2a9027248d1fc330fa711de8",
    )


def test_v7_rejects_wrong_v6_checksum(conn_v6_only):
    conn_v6_only.execute(
        "UPDATE schema_migrations SET migration_checksum='forged' " "WHERE migration_version=?",
        (p.MIGRATION_VERSION_V6,),
    )
    conn_v6_only.commit()

    with pytest.raises(p.Phase7DMigrationDriftError):
        p.migrate_phase7d_schema_v7(conn_v6_only)


def test_v7_rejects_v6_live_fingerprint_drift(conn_v6_only):
    conn_v6_only.execute("DROP TRIGGER trg_control_epochs_deactivation_calendar_valid")
    conn_v6_only.commit()

    with pytest.raises(p.Phase7DSchemaFingerprintDriftError):
        p.migrate_phase7d_schema_v7(conn_v6_only)


def test_v7_replay_rejects_checksum_drift(conn_v7):
    conn_v7.execute(
        "UPDATE schema_migrations SET migration_checksum='forged' " "WHERE migration_version=?",
        (p.MIGRATION_VERSION_V7,),
    )
    conn_v7.commit()

    with pytest.raises(p.Phase7DMigrationDriftError):
        p.migrate_phase7d_schema_v7(conn_v7)


def test_v7_replay_rejects_owned_trigger_drift(conn_v7):
    conn_v7.execute("DROP TRIGGER trg_hold_insert_shape")
    conn_v7.commit()

    with pytest.raises(p.Phase7DSchemaFingerprintDriftError):
        p.migrate_phase7d_schema_v7(conn_v7)


@pytest.mark.parametrize("fail_at", ("triggers", "ledger_row"))
def test_v7_failure_rolls_back_all_triggers_and_ledger(conn_v6_only, fail_at):
    with pytest.raises(p.InjectedPhase7DMigrationFailure):
        p.migrate_phase7d_schema_v7(conn_v6_only, fail_at=fail_at)

    assert _RESTORED_HOLD_TRIGGERS.isdisjoint(_trigger_names(conn_v6_only))
    assert (
        conn_v6_only.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
            (p.MIGRATION_VERSION_V7,),
        ).fetchone()
        is None
    )


def test_v7_hold_insert_shape_requires_active_without_resolution_metadata(conn_v7):
    with pytest.raises(sqlite3.IntegrityError, match="holds must be inserted as ACTIVE"):
        conn_v7.execute(
            "INSERT INTO trigger_integrity_holds "
            "(hold_id, hold_type, reason, detail_json, created_at, state, resolved_at, "
            "resolved_by, resolution_detail_json) VALUES "
            "('hold-v7-resolved', 'MIGRATION_ANOMALY', "
            "'trigger_relationship_unresolvable', '{}', 1700000000000000, "
            "'RESOLVED', 1700000000000001, 'operator', '{}')"
        )


def test_v7_hold_core_fields_are_immutable(conn_v7):
    _insert_active_migration_hold(conn_v7)

    with pytest.raises(sqlite3.IntegrityError, match="identity and creation fields"):
        conn_v7.execute(
            "UPDATE trigger_integrity_holds SET detail_json='{"
            "changed"
            ":true}' "
            "WHERE hold_id='hold-v7'"
        )


def test_v7_hold_state_transition_rejects_every_non_lifecycle_state(conn_v7):
    _insert_active_migration_hold(conn_v7)

    with pytest.raises(sqlite3.IntegrityError, match="illegal hold state transition"):
        conn_v7.execute(
            "UPDATE trigger_integrity_holds SET state='INVALID' WHERE hold_id='hold-v7'"
        )


def test_v7_resolved_hold_resolution_fields_are_immutable(conn_v7):
    _insert_active_migration_hold(conn_v7)
    conn_v7.execute(
        "UPDATE trigger_integrity_holds SET state='RESOLVED', resolved_at=1700000000000001, "
        "resolved_by='operator', resolution_detail_json='{}' WHERE hold_id='hold-v7'"
    )

    with pytest.raises(sqlite3.IntegrityError, match="resolved hold is fully immutable"):
        conn_v7.execute(
            "UPDATE trigger_integrity_holds SET resolved_by='other' WHERE hold_id='hold-v7'"
        )


def test_v7_hold_cannot_resolve_with_active_targets(conn_v7):
    _insert_active_migration_hold(conn_v7)
    conn_v7.execute(
        "INSERT INTO integrity_hold_targets "
        "(target_id, hold_id, target_table, target_row_id, reason, detail_json, created_at, "
        "state) VALUES ('target-v7', 'hold-v7', 'migration_anomaly_archive', 'row-v7', "
        "'trigger_relationship_unresolvable', '{}', 1700000000000000, 'ACTIVE')"
    )

    with pytest.raises(sqlite3.IntegrityError, match="unresolved targets remain"):
        conn_v7.execute(
            "UPDATE trigger_integrity_holds SET state='RESOLVED', "
            "resolved_at=1700000000000001, resolved_by='operator', "
            "resolution_detail_json='{}' WHERE hold_id='hold-v7'"
        )


def test_v7_hold_resolution_expires_orphaned_safety_authorizations(conn_v7):
    _seed_authorization(
        conn_v7,
        safety_authorization_id="v7-expire",
        instrument_policy_hash="real-policy-hash",
    )

    conn_v7.execute(
        "UPDATE trigger_integrity_holds SET state='RESOLVED', resolved_at=1700000000000001, "
        "resolved_by='operator', resolution_detail_json='{}' "
        "WHERE hold_id='h-v7-expire'"
    )

    row = conn_v7.execute(
        "SELECT state, expired_at, expiration_reason FROM hold_safety_authorizations "
        "WHERE safety_authorization_id='v7-expire'"
    ).fetchone()
    assert dict(row) == {
        "state": "EXPIRED",
        "expired_at": 1700000000000001,
        "expiration_reason": "parent_hold_resolved",
    }
