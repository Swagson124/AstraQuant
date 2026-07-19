"""Tests for tradebot.execution.admission.schema: all 22 Phase 7 tables
create cleanly, FKs are enforced, and constraints match the architecture
review's exact state vocabularies (items 4, 8, 13)."""

import sqlite3

import pytest

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.schema import init_schema

_EXPECTED_TABLES = {
    "orders",
    "fills",
    "process_starts",
    "control_epochs",
    "liquidation_batches",
    "position_episodes",
    "triggers",
    "liquidation_batch_members",
    "risk_decisions",
    "risk_decision_evaluation_log",
    "entry_reservations",
    "contingent_protective_authorizations",
    "close_reservations",
    "protective_stops",
    "oto_expected_children",
    "oto_children",
    "execution_plans",
    "execution_plan_steps",
    "cancellation_intents",
    "risk_last_trade_outcome",
    "equity_adjustments",
    "account_activity_cursor",
    "account_activity_applications",
    "operator_actions",
}


def _conn(tmp_path) -> sqlite3.Connection:
    conn = open_connection(tmp_path / "test.sqlite3")
    init_schema(conn)
    conn.commit()
    return conn


def test_all_expected_tables_are_created(tmp_path):
    conn = _conn(tmp_path)
    try:
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()
        table_names = {row["name"] for row in rows}
        assert _EXPECTED_TABLES <= table_names
    finally:
        conn.close()


def test_schema_creation_is_idempotent(tmp_path):
    conn = _conn(tmp_path)
    try:
        # Calling init_schema again must not raise (CREATE TABLE IF NOT EXISTS).
        init_schema(conn)
        conn.commit()
    finally:
        conn.close()


def test_pragma_foreign_key_check_is_clean_on_an_empty_schema(tmp_path):
    """Every declared FOREIGN KEY must reference a real, existing table/
    column — this catches typos in REFERENCES clauses that CREATE TABLE
    alone would not."""
    conn = _conn(tmp_path)
    try:
        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        assert violations == []
    finally:
        conn.close()


def test_reopening_the_same_db_path_reuses_existing_tables(tmp_path):
    db_path = tmp_path / "test.sqlite3"
    first = open_connection(db_path)
    init_schema(first)
    first.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at) "
        "VALUES ('ce1', 'kill_switch', '2026-07-19T00:00:00+00:00')"
    )
    first.commit()
    first.close()

    second = open_connection(db_path)
    init_schema(second)
    row = second.execute(
        "SELECT control_epoch_id FROM control_epochs WHERE control_epoch_id = 'ce1'"
    ).fetchone()
    assert row is not None
    second.close()


# --- Phase 7A audit amendment, item 3: account_activity_applications
# money_scale migration must be safe for every database this system can
# encounter — a fresh database, a Phase 6 database, and a database
# initialized by the original Phase 7A schema (commit c845b30). ---


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}


def test_fresh_database_already_has_money_scale_column(tmp_path):
    conn = _conn(tmp_path)
    try:
        assert "money_scale" in _columns(conn, "account_activity_applications")
    finally:
        conn.close()


def test_migration_adds_money_scale_to_a_legacy_c845b30_style_table(tmp_path):
    """Simulates a database created by the original Phase 7A schema,
    before account_activity_applications.money_scale existed: creates the
    table under the old definition, inserts a row under it, then runs
    init_schema and confirms the column is added and the pre-existing row
    is backfilled to the established money scale (4) rather than left
    NULL or dropped."""
    conn = open_connection(tmp_path / "legacy.sqlite3")
    try:
        conn.execute("""
            CREATE TABLE account_activity_applications (
                activity_id TEXT PRIMARY KEY,
                applied_at TEXT NOT NULL,
                baseline_adjustment INTEGER NOT NULL,
                high_water_adjustment INTEGER NOT NULL
            )
            """)
        conn.execute(
            "INSERT INTO account_activity_applications "
            "(activity_id, applied_at, baseline_adjustment, high_water_adjustment) "
            "VALUES ('act-legacy', '2026-07-19T00:00:00+00:00', 500000, 500000)"
        )
        conn.commit()

        init_schema(conn)
        conn.commit()

        assert "money_scale" in _columns(conn, "account_activity_applications")
        legacy_row = conn.execute(
            "SELECT money_scale FROM account_activity_applications "
            "WHERE activity_id = 'act-legacy'"
        ).fetchone()
        assert legacy_row["money_scale"] == 4

        # A new row written after migration carries its own real scale,
        # independent of the backfilled legacy row's assumed scale.
        conn.execute(
            "INSERT INTO account_activity_applications "
            "(activity_id, applied_at, baseline_adjustment, high_water_adjustment, "
            "money_scale) VALUES ('act-new', '2026-07-19T01:00:00+00:00', 200, 200, 2)"
        )
        conn.commit()
        new_row = conn.execute(
            "SELECT money_scale FROM account_activity_applications WHERE activity_id = 'act-new'"
        ).fetchone()
        assert new_row["money_scale"] == 2
        # Both rows remain independently interpretable after reload.
        assert legacy_row["money_scale"] != new_row["money_scale"]
    finally:
        conn.close()


def test_migration_is_a_noop_on_a_phase6_database_with_only_journal_tables(tmp_path):
    """A Phase 6 database predates the admission schema entirely — no
    account_activity_applications table exists at all yet. PRAGMA
    table_info on a nonexistent table returns no rows, so this must be a
    safe no-op, not an error."""
    from tradebot.execution.journal import OrderJournal

    db_path = tmp_path / "phase6.sqlite3"
    OrderJournal(db_path=db_path)  # Phase 4 schema only: orders/fills

    conn = open_connection(db_path)
    try:
        init_schema(conn)
        conn.commit()
        assert "money_scale" in _columns(conn, "account_activity_applications")
    finally:
        conn.close()


def test_migration_is_idempotent_when_init_schema_runs_repeatedly(tmp_path):
    """AdmissionStore calls init_schema() on every unit-of-work — the
    migration (and its ALTER TABLE) must never raise on a database that
    already has the column, including one migrated by an earlier call in
    the same process."""
    conn = _conn(tmp_path)
    try:
        init_schema(conn)
        init_schema(conn)
        conn.commit()
        assert "money_scale" in _columns(conn, "account_activity_applications")
    finally:
        conn.close()


# --- FK enforcement across the admission/journal boundary ---


def test_entry_reservation_claimed_client_order_id_must_reference_a_real_order(tmp_path):
    conn = _conn(tmp_path)
    try:
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES ('t1', 'trg-1', 'strategy_signal', '2026-07-19T00:00:00+00:00')"
        )
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY constraint failed"):
            conn.execute("""
                INSERT INTO entry_reservations (
                    entry_reservation_id, trigger_key, strategy_id, symbol,
                    quantity_scale, price_scale, money_scale, original_quantity,
                    remaining_quantity, max_limit_price, original_notional,
                    original_risk_amount, state, claimed_client_order_id,
                    created_at, expires_at
                ) VALUES (
                    'er1', 'trg-1', 'spy_mean_reversion', 'SPY',
                    6, 2, 4, 100, 100, 25000, 2500000, 20000, 'CLAIMED',
                    'tb-does-not-exist-in-orders-table',
                    '2026-07-19T00:00:00+00:00', '2026-07-19T20:00:00+00:00'
                )
                """)
    finally:
        conn.close()


# --- constraint vocabularies match the architecture review exactly ---


def test_contingent_authorization_state_check_matches_review_transition_table(tmp_path):
    conn = _conn(tmp_path)
    try:
        for state in (
            "PENDING_ENTRY",
            "CLAIMED",
            "PARTIALLY_ACTIVE",
            "FULLY_ACTIVE",
            "CONVERTED",
            "RELEASED",
            "TERMINAL",
        ):
            conn.execute(
                """
                INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at)
                VALUES (?, ?, 'strategy_signal', '2026-07-19T00:00:00+00:00')
                """,
                (f"t-{state}", f"trg-{state}"),
            )
            conn.execute(
                """
                INSERT INTO entry_reservations (
                    entry_reservation_id, trigger_key, strategy_id, symbol,
                    quantity_scale, price_scale, money_scale, original_quantity,
                    remaining_quantity, max_limit_price, original_notional,
                    original_risk_amount, state, created_at, expires_at
                ) VALUES (?, ?, 'spy_mean_reversion', 'SPY', 6, 2, 4, 100, 100,
                          25000, 2500000, 20000, 'RESERVED',
                          '2026-07-19T00:00:00+00:00', '2026-07-19T20:00:00+00:00')
                """,
                (f"er-{state}", f"trg-{state}"),
            )
            conn.execute(
                """
                INSERT INTO contingent_protective_authorizations (
                    contingent_authorization_id, entry_reservation_id, symbol,
                    strategy_id, quantity_scale, authorized_quantity, state,
                    created_at, updated_at
                ) VALUES (?, ?, 'SPY', 'spy_mean_reversion', 6, 100, ?,
                          '2026-07-19T00:00:00+00:00', '2026-07-19T00:00:00+00:00')
                """,
                (f"cpa-{state}", f"er-{state}", state),
            )
        conn.commit()
    finally:
        conn.close()


def test_contingent_authorization_rejects_an_unlisted_state(tmp_path):
    conn = _conn(tmp_path)
    try:
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES ('t1', 'trg-1', 'strategy_signal', '2026-07-19T00:00:00+00:00')"
        )
        conn.execute("""
            INSERT INTO entry_reservations (
                entry_reservation_id, trigger_key, strategy_id, symbol,
                quantity_scale, price_scale, money_scale, original_quantity,
                remaining_quantity, max_limit_price, original_notional,
                original_risk_amount, state, created_at, expires_at
            ) VALUES ('er1', 'trg-1', 'spy_mean_reversion', 'SPY', 6, 2, 4, 100, 100,
                      25000, 2500000, 20000, 'RESERVED',
                      '2026-07-19T00:00:00+00:00', '2026-07-19T20:00:00+00:00')
            """)
        with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
            conn.execute("""
                INSERT INTO contingent_protective_authorizations (
                    contingent_authorization_id, entry_reservation_id, symbol,
                    strategy_id, quantity_scale, authorized_quantity, state,
                    created_at, updated_at
                ) VALUES ('cpa1', 'er1', 'SPY', 'spy_mean_reversion', 6, 100,
                          'NOT_A_REAL_STATE',
                          '2026-07-19T00:00:00+00:00', '2026-07-19T00:00:00+00:00')
                """)
    finally:
        conn.close()


def test_contingent_authorization_activated_plus_released_cannot_exceed_authorized(tmp_path):
    conn = _conn(tmp_path)
    try:
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES ('t1', 'trg-1', 'strategy_signal', '2026-07-19T00:00:00+00:00')"
        )
        conn.execute("""
            INSERT INTO entry_reservations (
                entry_reservation_id, trigger_key, strategy_id, symbol,
                quantity_scale, price_scale, money_scale, original_quantity,
                remaining_quantity, max_limit_price, original_notional,
                original_risk_amount, state, created_at, expires_at
            ) VALUES ('er1', 'trg-1', 'spy_mean_reversion', 'SPY', 6, 2, 4, 100, 100,
                      25000, 2500000, 20000, 'RESERVED',
                      '2026-07-19T00:00:00+00:00', '2026-07-19T20:00:00+00:00')
            """)
        with pytest.raises(sqlite3.IntegrityError, match="CHECK constraint failed"):
            conn.execute("""
                INSERT INTO contingent_protective_authorizations (
                    contingent_authorization_id, entry_reservation_id, symbol,
                    strategy_id, quantity_scale, authorized_quantity,
                    activated_quantity, released_quantity, state,
                    created_at, updated_at
                ) VALUES ('cpa1', 'er1', 'SPY', 'spy_mean_reversion', 6, 100,
                          60, 60, 'CLAIMED',
                          '2026-07-19T00:00:00+00:00', '2026-07-19T00:00:00+00:00')
                """)
    finally:
        conn.close()


def test_oto_children_requires_non_null_child_client_order_id(tmp_path):
    """Presence of a row = resolved; the schema must not allow an
    unresolved placeholder row (NOT NULL, not nullable)."""
    conn = _conn(tmp_path)
    try:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("""
                INSERT INTO oto_children (
                    expected_child_spec_id, child_client_order_id, resolved_at
                ) VALUES ('ecs1', NULL, '2026-07-19T00:00:00+00:00')
                """)
    finally:
        conn.close()
