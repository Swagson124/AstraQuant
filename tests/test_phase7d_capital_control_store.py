"""Tests for tradebot.execution.admission.phase7d_capital_control_store:
the write-side authority for durable daily-loss/drawdown capital-control
evidence (Phase 7D).

Follows tests/test_control_state_adapter.py's own precedent: no
production writer exists yet for position_episodes/orders (Phase 7A/7B
concerns outside this slice), so simultaneous-open-episode fixtures are
seeded directly through real schema."""

from __future__ import annotations

import sqlite3
import subprocess
import sys
import textwrap
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.phase7d_capital_control_models import (
    AccountActivityAdjustmentConflictError,
    CapitalControlInputError,
    CapitalControlPersistenceInvariantError,
    ControlEpochConflictError,
    ControlEpochNotFoundError,
    DailyBaselineConflictError,
    DailyBaselineNotInitializedError,
    HighWaterMarkNotInitializedError,
    UnsupportedControlTypeForLiquidationError,
)
from tradebot.execution.admission.phase7d_capital_control_store import (
    Phase7DCapitalControlStore,
)
from tradebot.execution.admission.phase7d_schema import migrate_phase7d_schema
from tradebot.execution.admission.schema import init_schema


def _prepared_conn(db_path) -> sqlite3.Connection:
    conn = open_connection(db_path)
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    migrate_phase7d_schema(conn)
    return conn


@pytest.fixture
def conn(tmp_path) -> sqlite3.Connection:
    c = _prepared_conn(tmp_path / "store.sqlite3")
    yield c
    c.close()


@pytest.fixture
def store(conn) -> Phase7DCapitalControlStore:
    return Phase7DCapitalControlStore(conn)


def _seed_activity(conn, activity_id, *, applied_at="2026-08-02T12:00:00+00:00"):
    conn.execute(
        "INSERT INTO account_activity_applications "
        "(activity_id, applied_at, baseline_adjustment, high_water_adjustment, money_scale) "
        "VALUES (?, ?, 0, 0, 4)",
        (activity_id, applied_at),
    )
    conn.commit()


def _seed_open_episode(conn, episode_id, *, symbol="SPY", strategy_id="strat", max_qty=100):
    conn.execute(
        "INSERT INTO position_episodes "
        "(position_episode_id, symbol, strategy_id, opened_at, state, "
        "max_attributed_quantity_reached, quantity_scale) "
        "VALUES (?, ?, ?, '2026-08-01T00:00:00+00:00', 'OPEN', ?, 4)",
        (episode_id, symbol, strategy_id, max_qty),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Daily baseline: init/roll, replay, conflict, rollover
# ---------------------------------------------------------------------------


def test_initialize_daily_baseline_success(store):
    rec = store.initialize_or_roll_daily_baseline(
        trading_day="2026-08-02",
        account_equity=Decimal("100000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    assert rec.trading_day == "2026-08-02"
    assert rec.baseline_equity == Decimal("100000.0000")
    assert rec.basis == "SESSION_ROLLOVER"
    assert rec.applied_order == 1


def test_initialize_daily_baseline_is_idempotent_replay(store):
    a = store.initialize_or_roll_daily_baseline(
        trading_day="2026-08-02",
        account_equity=Decimal("100000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    b = store.initialize_or_roll_daily_baseline(
        trading_day="2026-08-02",
        account_equity=Decimal("100000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    assert a == b


def test_initialize_daily_baseline_conflicting_equity_raises(store):
    store.initialize_or_roll_daily_baseline(
        trading_day="2026-08-02",
        account_equity=Decimal("100000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    with pytest.raises(DailyBaselineConflictError):
        store.initialize_or_roll_daily_baseline(
            trading_day="2026-08-02",
            account_equity=Decimal("999.00"),
            money_scale=4,
            account_snapshot_identity="snap1",
        )


def test_initialize_daily_baseline_conflicting_snapshot_identity_raises(store):
    store.initialize_or_roll_daily_baseline(
        trading_day="2026-08-02",
        account_equity=Decimal("100000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    with pytest.raises(DailyBaselineConflictError):
        store.initialize_or_roll_daily_baseline(
            trading_day="2026-08-02",
            account_equity=Decimal("100000.00"),
            money_scale=4,
            account_snapshot_identity="snap-different",
        )


def test_daily_rollover_to_a_new_day_is_a_distinct_row(store):
    day1 = store.initialize_or_roll_daily_baseline(
        trading_day="2026-08-02",
        account_equity=Decimal("100000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    day2 = store.initialize_or_roll_daily_baseline(
        trading_day="2026-08-03",
        account_equity=Decimal("97000.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )
    assert day1.event_id != day2.event_id
    assert day2.applied_order == day1.applied_order + 1
    assert store.get_current_daily_baseline() == day2


def test_get_current_daily_baseline_is_none_before_initialization(store):
    assert store.get_current_daily_baseline() is None


def test_daily_baseline_rejects_non_finite_equity(store):
    with pytest.raises(CapitalControlInputError):
        store.initialize_or_roll_daily_baseline(
            trading_day="2026-08-02",
            account_equity=Decimal("NaN"),
            money_scale=4,
            account_snapshot_identity="snap1",
        )


def test_daily_baseline_rejects_empty_trading_day(store):
    with pytest.raises(CapitalControlInputError):
        store.initialize_or_roll_daily_baseline(
            trading_day="",
            account_equity=Decimal("100000.00"),
            money_scale=4,
            account_snapshot_identity="snap1",
        )


# ---------------------------------------------------------------------------
# High-water mark: init, advance, no-op, replay
# ---------------------------------------------------------------------------


def test_advance_high_water_mark_initializes_on_first_call(store):
    rec = store.advance_high_water_mark(
        account_equity=Decimal("100000.00"), money_scale=4, account_snapshot_identity="snap1"
    )
    assert rec.basis == "INITIALIZE"
    assert rec.high_water_mark_equity == Decimal("100000.0000")


def test_advance_high_water_mark_advances_on_new_high(store):
    store.advance_high_water_mark(
        account_equity=Decimal("100000.00"), money_scale=4, account_snapshot_identity="snap1"
    )
    advanced = store.advance_high_water_mark(
        account_equity=Decimal("105000.00"), money_scale=4, account_snapshot_identity="snap1"
    )
    assert advanced.basis == "NEW_EQUITY_HIGH"
    assert advanced.high_water_mark_equity == Decimal("105000.0000")


def test_advance_high_water_mark_is_a_no_op_when_not_a_new_high(store):
    initial = store.advance_high_water_mark(
        account_equity=Decimal("100000.00"), money_scale=4, account_snapshot_identity="snap1"
    )
    same = store.advance_high_water_mark(
        account_equity=Decimal("90000.00"), money_scale=4, account_snapshot_identity="snap1"
    )
    assert same == initial


def test_advance_high_water_mark_no_op_on_exact_repeat(store):
    a = store.advance_high_water_mark(
        account_equity=Decimal("100000.00"), money_scale=4, account_snapshot_identity="snap1"
    )
    b = store.advance_high_water_mark(
        account_equity=Decimal("100000.00"), money_scale=4, account_snapshot_identity="snap1"
    )
    assert a == b


def test_get_current_high_water_mark_is_none_before_initialization(store):
    assert store.get_current_high_water_mark() is None


# ---------------------------------------------------------------------------
# Account-activity adjustment: deposits/withdrawals, replay, conflict
# ---------------------------------------------------------------------------


def test_activity_adjustment_requires_baseline_initialized_first(conn, store):
    _seed_activity(conn, "act1")
    with pytest.raises(DailyBaselineNotInitializedError):
        store.apply_account_activity_adjustment(
            activity_id="act1",
            baseline_delta=Decimal("500.00"),
            high_water_delta=Decimal("500.00"),
            money_scale=4,
            account_snapshot_identity="snap1",
        )


def test_activity_adjustment_requires_high_water_mark_initialized(conn, store):
    store.initialize_or_roll_daily_baseline(
        trading_day="2026-08-02",
        account_equity=Decimal("100000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    _seed_activity(conn, "act1")
    with pytest.raises(HighWaterMarkNotInitializedError):
        store.apply_account_activity_adjustment(
            activity_id="act1",
            baseline_delta=Decimal("500.00"),
            high_water_delta=Decimal("500.00"),
            money_scale=4,
            account_snapshot_identity="snap1",
        )


def _init_both_anchors(conn, store, equity=Decimal("100000.00")):
    store.initialize_or_roll_daily_baseline(
        trading_day="2026-08-02",
        account_equity=equity,
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    store.advance_high_water_mark(
        account_equity=equity, money_scale=4, account_snapshot_identity="snap1"
    )


def test_deposit_raises_both_anchors(conn, store):
    _init_both_anchors(conn, store)
    _seed_activity(conn, "deposit1")
    result = store.apply_account_activity_adjustment(
        activity_id="deposit1",
        baseline_delta=Decimal("1000.00"),
        high_water_delta=Decimal("1000.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )
    assert result.daily_baseline.baseline_equity == Decimal("101000.0000")
    assert result.high_water_mark.high_water_mark_equity == Decimal("101000.0000")
    assert result.daily_baseline.basis == "ACCOUNT_ACTIVITY_ADJUSTMENT"
    assert result.daily_baseline.source_activity_id == "deposit1"


def test_withdrawal_lowers_both_anchors_never_treated_as_pnl(conn, store):
    _init_both_anchors(conn, store)
    _seed_activity(conn, "withdrawal1")
    result = store.apply_account_activity_adjustment(
        activity_id="withdrawal1",
        baseline_delta=Decimal("-2000.00"),
        high_water_delta=Decimal("-2000.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )
    assert result.daily_baseline.baseline_equity == Decimal("98000.0000")
    assert result.high_water_mark.high_water_mark_equity == Decimal("98000.0000")


def test_activity_adjustment_is_idempotent_replay(conn, store):
    _init_both_anchors(conn, store)
    _seed_activity(conn, "act1")
    a = store.apply_account_activity_adjustment(
        activity_id="act1",
        baseline_delta=Decimal("-500.00"),
        high_water_delta=Decimal("-500.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )
    b = store.apply_account_activity_adjustment(
        activity_id="act1",
        baseline_delta=Decimal("-500.00"),
        high_water_delta=Decimal("-500.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )
    assert a == b


def test_activity_adjustment_conflicting_replay_raises(conn, store):
    _init_both_anchors(conn, store)
    _seed_activity(conn, "act1")
    store.apply_account_activity_adjustment(
        activity_id="act1",
        baseline_delta=Decimal("-500.00"),
        high_water_delta=Decimal("-500.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )
    with pytest.raises(AccountActivityAdjustmentConflictError):
        store.apply_account_activity_adjustment(
            activity_id="act1",
            baseline_delta=Decimal("-999.00"),
            high_water_delta=Decimal("-500.00"),
            money_scale=4,
            account_snapshot_identity="snap2",
        )


def test_activity_adjustment_unknown_activity_id_is_rejected_by_foreign_key(conn, store):
    _init_both_anchors(conn, store)
    with pytest.raises(sqlite3.IntegrityError):
        store.apply_account_activity_adjustment(
            activity_id="never-recorded",
            baseline_delta=Decimal("-500.00"),
            high_water_delta=Decimal("-500.00"),
            money_scale=4,
            account_snapshot_identity="snap2",
        )


# ---------------------------------------------------------------------------
# Control epochs: mint, replay, conflict, deactivate
# ---------------------------------------------------------------------------

ACTIVATED_AT = datetime(2026, 8, 2, 15, 0, tzinfo=UTC)


def test_mint_daily_loss_breach_epoch_success(store):
    epoch = store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="breach detail",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    assert epoch.control_type == "daily_loss_breach"
    assert epoch.deactivated_at is None


def test_mint_daily_loss_breach_epoch_is_idempotent_replay(store):
    a = store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="breach detail",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    b = store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="breach detail",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    assert a == b


def test_mint_daily_loss_breach_epoch_conflicting_activated_by_raises(store):
    store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="breach detail",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    with pytest.raises(ControlEpochConflictError):
        store.mint_daily_loss_breach_epoch(
            activated_at=ACTIVATED_AT,
            activated_by="someone-else",
            daily_loss_result_detail="breach detail",
            daily_baseline_equity=Decimal("99500.00"),
            account_equity=Decimal("90000.00"),
        )


def test_mint_drawdown_breach_epoch_success(store):
    epoch = store.mint_drawdown_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:drawdown_guard",
        drawdown_result_detail="drawdown breach detail",
        high_water_mark_equity=Decimal("120000.00"),
        account_equity=Decimal("100000.00"),
    )
    assert epoch.control_type == "drawdown_breach"


def test_mint_drawdown_breach_epoch_and_daily_loss_epoch_at_same_instant_are_distinct(store):
    """Different control_type namespaces the identity -- must never collide
    even at the identical activated_at."""
    daily = store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="x",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    drawdown = store.mint_drawdown_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:drawdown_guard",
        drawdown_result_detail="y",
        high_water_mark_equity=Decimal("120000.00"),
        account_equity=Decimal("100000.00"),
    )
    assert daily.control_epoch_id != drawdown.control_epoch_id


def test_activate_kill_switch_success(store):
    epoch = store.activate_kill_switch(
        activated_at=ACTIVATED_AT, activated_by="mark", reason="manual halt"
    )
    assert epoch.control_type == "kill_switch"
    assert epoch.activated_by == "mark"


def test_deactivate_control_epoch_success(store):
    epoch = store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="x",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    deactivated_at = datetime(2026, 8, 3, 0, 0, tzinfo=UTC)
    result = store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=deactivated_at,
        operator="mark",
        justification="reviewed",
    )
    assert result.deactivated_at == deactivated_at


def test_deactivate_control_epoch_writes_correct_operator_action_type(conn, store):
    epoch = store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="x",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=datetime(2026, 8, 3, 0, 0, tzinfo=UTC),
        operator="mark",
        justification="reviewed",
    )
    row = conn.execute(
        "SELECT action_type FROM operator_actions WHERE target_id = ?", (epoch.control_epoch_id,)
    ).fetchone()
    assert row["action_type"] == "ACKNOWLEDGE_DAILY_LOSS_RESET"


def test_deactivate_control_epoch_is_idempotent_replay(store):
    epoch = store.activate_kill_switch(
        activated_at=ACTIVATED_AT, activated_by="mark", reason="halt"
    )
    deactivated_at = datetime(2026, 8, 3, 0, 0, tzinfo=UTC)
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


def test_deactivate_control_epoch_conflicting_time_raises(store):
    epoch = store.activate_kill_switch(
        activated_at=ACTIVATED_AT, activated_by="mark", reason="halt"
    )
    store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=datetime(2026, 8, 3, 0, 0, tzinfo=UTC),
        operator="mark",
        justification="reviewed",
    )
    with pytest.raises(ControlEpochConflictError):
        store.deactivate_control_epoch(
            control_epoch_id=epoch.control_epoch_id,
            deactivated_at=datetime(2026, 8, 3, 1, 0, tzinfo=UTC),
            operator="mark",
            justification="reviewed again",
        )


def test_deactivate_unknown_control_epoch_raises_not_found(store):
    with pytest.raises(ControlEpochNotFoundError):
        store.deactivate_control_epoch(
            control_epoch_id="does-not-exist",
            deactivated_at=ACTIVATED_AT,
            operator="mark",
            justification="x",
        )


# ---------------------------------------------------------------------------
# Liquidation batch prerequisites: simultaneous obligations, replay, rollback
# ---------------------------------------------------------------------------


def test_mint_liquidation_batch_for_kill_switch_is_rejected(store):
    epoch = store.activate_kill_switch(
        activated_at=ACTIVATED_AT, activated_by="mark", reason="halt"
    )
    with pytest.raises(UnsupportedControlTypeForLiquidationError):
        store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)


def test_mint_liquidation_batch_unknown_control_epoch_raises_not_found(store):
    with pytest.raises(ControlEpochNotFoundError):
        store.mint_liquidation_batch_for_control_epoch(control_epoch_id="does-not-exist")


def test_mint_liquidation_batch_with_no_open_episodes_yields_empty_members(store):
    epoch = store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="x",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    batch = store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
    assert batch.state == "OPEN"
    assert batch.members == ()


def test_mint_liquidation_batch_covers_simultaneous_obligations(conn, store):
    """Multiple open episodes reconciled under one breach must each get
    their own distinct trigger/hold/authorization -- no cross-episode
    collision or dropped member."""
    _seed_open_episode(conn, "ep-spy", symbol="SPY", strategy_id="strat_a", max_qty=100)
    _seed_open_episode(conn, "ep-qqq", symbol="QQQ", strategy_id="strat_b", max_qty=50)
    epoch = store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="x",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    batch = store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)

    assert len(batch.members) == 2
    episode_ids = {m.position_episode_id for m in batch.members}
    assert episode_ids == {"ep-spy", "ep-qqq"}
    trigger_keys = {m.trigger_key for m in batch.members}
    hold_ids = {m.hold_id for m in batch.members}
    safety_ids = {m.safety_authorization_id for m in batch.members}
    assert len(trigger_keys) == 2
    assert len(hold_ids) == 2
    assert len(safety_ids) == 2

    auth_rows = conn.execute(
        "SELECT * FROM hold_safety_authorizations WHERE position_episode_id IN (?, ?)",
        ("ep-spy", "ep-qqq"),
    ).fetchall()
    assert len(auth_rows) == 2
    for row in auth_rows:
        assert row["state"] == "AUTHORIZED"
        assert row["side"] == "sell"
        assert row["purpose"] == "emergency_exit"


def test_mint_liquidation_batch_is_idempotent_replay(conn, store):
    _seed_open_episode(conn, "ep-spy")
    epoch = store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="x",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    a = store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
    b = store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
    assert a == b
    count = conn.execute("SELECT COUNT(*) AS n FROM liquidation_batches").fetchone()["n"]
    assert count == 1


def test_mint_liquidation_batch_rolls_back_completely_on_invariant_violation(conn, store):
    """A zero-quantity OPEN episode is an invariant violation this store
    refuses to paper over -- and the whole mint (including the already-
    inserted liquidation_batches row) must roll back, not partially
    commit."""
    conn.execute(
        "INSERT INTO position_episodes "
        "(position_episode_id, symbol, strategy_id, opened_at, state, "
        "max_attributed_quantity_reached, quantity_scale) "
        "VALUES ('ep-bad', 'SPY', 'strat', '2026-08-01T00:00:00+00:00', 'OPEN', 0, 4)"
    )
    conn.commit()
    epoch = store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="x",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    with pytest.raises(CapitalControlPersistenceInvariantError):
        store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)

    assert conn.execute("SELECT COUNT(*) AS n FROM liquidation_batches").fetchone()["n"] == 0
    assert conn.execute("SELECT COUNT(*) AS n FROM triggers").fetchone()["n"] == 0
    assert conn.execute("SELECT COUNT(*) AS n FROM trigger_integrity_holds").fetchone()["n"] == 0
    assert conn.execute("SELECT COUNT(*) AS n FROM hold_safety_authorizations").fetchone()["n"] == 0

    # The connection must remain usable after rollback.
    epoch2 = store.mint_drawdown_breach_epoch(
        activated_at=datetime(2026, 8, 2, 16, 0, tzinfo=UTC),
        activated_by="system:drawdown_guard",
        drawdown_result_detail="y",
        high_water_mark_equity=Decimal("120000.00"),
        account_equity=Decimal("100000.00"),
    )
    assert epoch2.control_type == "drawdown_breach"


# ---------------------------------------------------------------------------
# Corruption: a tampered persisted row must fail closed on read
# ---------------------------------------------------------------------------


def test_corrupted_recorded_at_is_detected_on_read(conn, store):
    store.initialize_or_roll_daily_baseline(
        trading_day="2026-08-02",
        account_equity=Decimal("100000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    conn.execute("UPDATE daily_baseline_events SET recorded_at = 'not-a-timestamp'")
    conn.commit()
    with pytest.raises(CapitalControlPersistenceInvariantError):
        store.get_current_daily_baseline()


# ---------------------------------------------------------------------------
# Restart recovery: a fresh connection/store must see identical anchors
# and control epochs after a simulated process restart.
# ---------------------------------------------------------------------------


def test_restart_recovers_identical_anchors_and_epochs(tmp_path):
    db_path = tmp_path / "restart.sqlite3"
    conn1 = _prepared_conn(db_path)
    store1 = Phase7DCapitalControlStore(conn1)
    store1.initialize_or_roll_daily_baseline(
        trading_day="2026-08-02",
        account_equity=Decimal("100000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    store1.advance_high_water_mark(
        account_equity=Decimal("100000.00"), money_scale=4, account_snapshot_identity="snap1"
    )
    epoch = store1.activate_kill_switch(
        activated_at=ACTIVATED_AT, activated_by="mark", reason="halt"
    )
    conn1.close()

    conn2 = open_connection(db_path)
    store2 = Phase7DCapitalControlStore(conn2)
    baseline = store2.get_current_daily_baseline()
    hwm = store2.get_current_high_water_mark()
    active = store2.get_active_kill_switch_epoch()
    assert baseline.baseline_equity == Decimal("100000.0000")
    assert hwm.high_water_mark_equity == Decimal("100000.0000")
    assert active.control_epoch_id == epoch.control_epoch_id
    conn2.close()


def test_breach_epoch_restart_replay_resolves_to_same_epoch(tmp_path):
    db_path = tmp_path / "breach_restart.sqlite3"
    conn1 = _prepared_conn(db_path)
    store1 = Phase7DCapitalControlStore(conn1)
    epoch1 = store1.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="x",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    conn1.close()

    conn2 = open_connection(db_path)
    store2 = Phase7DCapitalControlStore(conn2)
    epoch2 = store2.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        daily_loss_result_detail="x",
        daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    assert epoch1 == epoch2
    conn2.close()


# ---------------------------------------------------------------------------
# SQLite error / cursor precedence: a genuine mid-transaction integrity
# error must roll back via the reused Phase7BUnitOfWork, restoring
# PRAGMA foreign_keys and leaving the connection usable afterward.
# ---------------------------------------------------------------------------


def test_genuine_sqlite_error_rolls_back_and_leaves_connection_usable(conn, store):
    store.activate_kill_switch(activated_at=ACTIVATED_AT, activated_by="mark", reason="halt")
    pre_count = conn.execute("SELECT COUNT(*) AS n FROM control_epochs").fetchone()["n"]

    # Force a genuine sqlite3.IntegrityError deep inside a transaction by
    # directly duplicating a primary key the store itself would never
    # duplicate -- proving the surrounding Phase7BUnitOfWork rolls back a
    # real driver-level fault, not just an application-level one.
    # (conn.total_changes is cumulative across executed statements, even
    # rolled-back ones, so row-count-after-rollback is the correct check.)
    with pytest.raises(sqlite3.IntegrityError):
        with store._uow.transaction() as txn_conn:  # noqa: SLF001
            txn_conn.execute(
                "INSERT INTO control_epochs "
                "(control_epoch_id, control_type, activated_at, activated_by) "
                "VALUES ('dup', 'kill_switch', '2026-08-02T20:00:00+00:00', 'mark')"
            )
            txn_conn.execute(
                "INSERT INTO control_epochs "
                "(control_epoch_id, control_type, activated_at, activated_by) "
                "VALUES ('dup', 'kill_switch', '2026-08-02T21:00:00+00:00', 'mark')"
            )

    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    post_count = conn.execute("SELECT COUNT(*) AS n FROM control_epochs").fetchone()["n"]
    assert post_count == pre_count
    assert (
        conn.execute("SELECT 1 FROM control_epochs WHERE control_epoch_id = 'dup'").fetchone()
        is None
    )

    # The connection must remain usable for a subsequent real operation.
    epoch = store.mint_drawdown_breach_epoch(
        activated_at=datetime(2026, 8, 2, 22, 0, tzinfo=UTC),
        activated_by="system:drawdown_guard",
        drawdown_result_detail="y",
        high_water_mark_equity=Decimal("120000.00"),
        account_equity=Decimal("100000.00"),
    )
    assert epoch.control_type == "drawdown_breach"


# ---------------------------------------------------------------------------
# python -O parity
# ---------------------------------------------------------------------------

_OPTIMIZED_SUBPROCESS_SCRIPT = textwrap.dedent("""
    import sys, pathlib, tempfile
    from decimal import Decimal
    from datetime import UTC, datetime
    from tradebot.core.sqlite_util import open_connection
    from tradebot.execution.admission.schema import init_schema
    from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
    from tradebot.execution.admission.phase7d_schema import migrate_phase7d_schema
    from tradebot.execution.admission.phase7d_capital_control_store import (
        Phase7DCapitalControlStore,
    )

    d = tempfile.mkdtemp()
    conn = open_connection(pathlib.Path(d) / "opt.sqlite3")
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    migrate_phase7d_schema(conn)
    store = Phase7DCapitalControlStore(conn)

    store.initialize_or_roll_daily_baseline(
        trading_day="2026-08-02", account_equity=Decimal("100000.00"),
        money_scale=4, account_snapshot_identity="snap1",
    )
    store.advance_high_water_mark(
        account_equity=Decimal("100000.00"), money_scale=4, account_snapshot_identity="snap1",
    )
    epoch = store.mint_daily_loss_breach_epoch(
        activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC), activated_by="system",
        daily_loss_result_detail="x", daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    replay = store.mint_daily_loss_breach_epoch(
        activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC), activated_by="system",
        daily_loss_result_detail="x", daily_baseline_equity=Decimal("99500.00"),
        account_equity=Decimal("90000.00"),
    )
    if epoch != replay:
        print("FAIL: replay mismatch under -O", file=sys.stderr)
        sys.exit(2)
    conn.close()
    print("OK")
    sys.exit(0)
    """)


def test_store_is_optimization_safe_under_python_dash_o(tmp_path):
    script_path = tmp_path / "phase7d_store_optimized_regression.py"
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
