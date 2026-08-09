"""Phase 8 event-time execution schema successor tests."""

from __future__ import annotations

import sqlite3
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


def _epoch_microseconds(value: datetime) -> int:
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _seed_isolated_claim_boundary(conn, *, created_at: datetime, expires_at: datetime) -> None:
    target = "trg_close_reservation_claimed_at_not_materially_skewed"
    names = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='close_reservations'"
    ).fetchall()
    for row in names:
        if row["name"] != target:
            conn.execute(f'DROP TRIGGER "{row["name"]}"')
    conn.commit()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
        "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
        "created_at, expires_at, expected_client_order_id, client_order_id_scheme, "
        "client_order_id_scheme_version, identity_source_type, identity_source_id) "
        "VALUES ('cr-boundary', 'trg-boundary', 'pe-boundary', 'strategy_exit', "
        "'strategy', 'SPY', 0, 2, 1, 1, 1, 'RESERVED', ?, ?, 'order-boundary', "
        "'strategy_signal_v1', 1, 'trigger_signal_envelope', 'trg-boundary')",
        (created_at.isoformat(), expires_at.isoformat()),
    )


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


@pytest.mark.parametrize(
    "claimed_at,should_allow",
    [
        (datetime(2026, 8, 9, 12, 0, 0, 899999, tzinfo=UTC), False),
        (datetime(2026, 8, 9, 12, 0, 0, 900000, tzinfo=UTC), True),
        (datetime(2026, 8, 9, 12, 0, 1, 99999, tzinfo=UTC), True),
        (datetime(2026, 8, 9, 12, 0, 1, 100000, tzinfo=UTC), False),
        (datetime(2026, 8, 9, 12, 0, 1, 900000, tzinfo=UTC), False),
    ],
)
def test_claim_trigger_enforces_exact_microsecond_interval(tmp_path, claimed_at, should_allow):
    conn = _migrated_connection(tmp_path)
    try:
        migrate_phase8_execution_schema(conn)
        _seed_isolated_claim_boundary(
            conn,
            created_at=datetime(2026, 8, 9, 12, 0, 0, 900000, tzinfo=UTC),
            expires_at=datetime(2026, 8, 9, 12, 0, 1, 100000, tzinfo=UTC),
        )
        update = (
            "UPDATE close_reservations SET claimed_client_order_id=expected_client_order_id, "
            "claimed_at=?, state='CLAIMED' WHERE close_reservation_id='cr-boundary'"
        )
        if should_allow:
            conn.execute(update, (_epoch_microseconds(claimed_at),))
            assert (
                conn.execute(
                    "SELECT state FROM close_reservations WHERE close_reservation_id='cr-boundary'"
                ).fetchone()["state"]
                == "CLAIMED"
            )
        else:
            with pytest.raises(sqlite3.IntegrityError, match="event-time interval"):
                conn.execute(update, (_epoch_microseconds(claimed_at),))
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
