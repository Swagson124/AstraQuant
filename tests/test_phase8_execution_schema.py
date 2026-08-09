"""Phase 8 event-time execution schema successor tests."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission import phase7d_schema
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.phase8_execution_schema import (
    MIGRATION_CHECKSUM,
    MIGRATION_VERSION,
    InjectedPhase8ExecutionMigrationFailure,
    Phase8ExecutionSchemaDriftError,
    migrate_phase8_execution_schema,
)
from tradebot.execution.admission.schema import init_schema


def _migrated_connection(tmp_path):
    conn = open_connection(tmp_path / "phase8.sqlite3")
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    phase7d_schema.migrate_phase7d_schema(conn)
    phase7d_schema.migrate_phase7d_schema_v2(conn)
    phase7d_schema.migrate_phase7d_schema_v3(conn)
    phase7d_schema.migrate_phase7d_schema_v4(conn)
    phase7d_schema.migrate_phase7d_schema_v5(conn)
    phase7d_schema.migrate_phase7d_schema_v6(conn)
    phase7d_schema.migrate_phase7d_schema_v7(conn)
    migrate_phase7b_schema(conn)
    return conn


def test_migration_replaces_wall_clock_guard_and_is_idempotent(tmp_path):
    conn = _migrated_connection(tmp_path)
    try:
        assert (
            migrate_phase8_execution_schema(conn, now=datetime(2026, 8, 9, tzinfo=UTC)) == "APPLIED"
        )
        assert migrate_phase8_execution_schema(conn) == "NOOP_ALREADY_APPLIED"
        row = conn.execute(
            "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
            (MIGRATION_VERSION,),
        ).fetchone()
        trigger = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' "
            "AND name='trg_close_reservation_claimed_at_not_materially_skewed'"
        ).fetchone()["sql"]
        assert row["migration_checksum"] == MIGRATION_CHECKSUM
        assert "strftime('%s','now')" not in trigger
        assert "NEW.created_at" in trigger
        assert "NEW.expires_at" in trigger
        migrate_phase7b_schema(conn)
    finally:
        conn.close()


def test_noop_detects_replaced_trigger_drift(tmp_path):
    conn = _migrated_connection(tmp_path)
    try:
        migrate_phase8_execution_schema(conn)
        conn.execute("DROP TRIGGER trg_close_reservation_claimed_at_not_materially_skewed")
        with pytest.raises(Phase8ExecutionSchemaDriftError):
            migrate_phase8_execution_schema(conn)
    finally:
        conn.close()


@pytest.mark.parametrize("fail_at", ["after_trigger", "after_ledger"])
def test_migration_failure_rolls_back_trigger_and_ledger(tmp_path, fail_at):
    conn = _migrated_connection(tmp_path)
    try:
        before = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' "
            "AND name='trg_close_reservation_claimed_at_not_materially_skewed'"
        ).fetchone()["sql"]
        with pytest.raises(InjectedPhase8ExecutionMigrationFailure):
            migrate_phase8_execution_schema(conn, fail_at=fail_at)
        after = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' "
            "AND name='trg_close_reservation_claimed_at_not_materially_skewed'"
        ).fetchone()["sql"]
        ledger = conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?", (MIGRATION_VERSION,)
        ).fetchone()
        assert after == before
        assert ledger is None
    finally:
        conn.close()
