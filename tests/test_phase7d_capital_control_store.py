"""Tests for tradebot.execution.admission.phase7d_capital_control_store:
the write-side authority for durable daily-loss/drawdown capital-control
evidence (Phase 7D)."""

from __future__ import annotations

import decimal
import inspect
import json
import sqlite3
import subprocess
import sys
import textwrap
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import (
    EXPOSURE_LEDGER_SCHEMA_VERSION,
    ExposureLedgerSnapshot,
    compute_exposure_ledger_snapshot_identity,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.phase7d_capital_control_models import (
    AccountActivityAdjustmentConflictError,
    AccountActivityNotFoundError,
    BreachEvidenceMismatchError,
    CapitalControlInputError,
    CapitalControlPersistenceInvariantError,
    ControlEpochConflictError,
    ControlEpochInvalidTimeRangeError,
    ControlEpochNotActiveError,
    ControlEpochNotFoundError,
    DailyBaselineConflictError,
    DailyBaselineNotInitializedError,
    HighWaterMarkNotInitializedError,
    StaleControlCommandError,
    UnsupportedControlTypeForLiquidationError,
)
from tradebot.execution.admission.phase7d_capital_control_store import (
    Phase7DCapitalControlStore,
)
from tradebot.execution.admission.phase7d_schema import (
    migrate_phase7d_schema,
    migrate_phase7d_schema_v2,
    migrate_phase7d_schema_v3,
    migrate_phase7d_schema_v4,
    migrate_phase7d_schema_v5,
    migrate_phase7d_schema_v6,
)
from tradebot.execution.admission.schema import init_schema
from tradebot.risk.daily_loss_guard import evaluate_daily_loss
from tradebot.risk.drawdown_guard import evaluate_drawdown


def _prepared_conn(db_path) -> sqlite3.Connection:
    conn = open_connection(db_path)
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    migrate_phase7d_schema(conn)
    migrate_phase7d_schema_v2(conn)
    migrate_phase7d_schema_v3(conn)
    migrate_phase7d_schema_v4(conn)
    migrate_phase7d_schema_v5(conn)
    migrate_phase7d_schema_v6(conn)
    return conn


@pytest.fixture
def conn(tmp_path) -> sqlite3.Connection:
    c = _prepared_conn(tmp_path / "store.sqlite3")
    yield c
    c.close()


@pytest.fixture
def store(conn) -> Phase7DCapitalControlStore:
    return Phase7DCapitalControlStore(conn)


def _seed_activity(
    conn,
    activity_id,
    *,
    baseline=1000000,
    hwm=1000000,
    scale=4,
    applied_at="2026-08-02T12:00:00+00:00",
):
    conn.execute(
        "INSERT INTO account_activity_applications "
        "(activity_id, applied_at, baseline_adjustment, high_water_adjustment, money_scale) "
        "VALUES (?, ?, ?, ?, ?)",
        (activity_id, applied_at, baseline, hwm, scale),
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
# Risk-evaluator fixtures (shared with tests/test_daily_loss_guard.py's
# own convention, duplicated locally since that module is test-only).
# ---------------------------------------------------------------------------


def _risk_config(**overrides: object) -> RiskConfig:
    values: dict[str, object] = {
        "risk_per_trade_pct": 1.0,
        "hard_stop_required": True,
        "never_increase_risk_after_loss": True,
        "never_scale_up_after_wins": True,
        "per_position_max_pct": 25.0,
        "gross_exposure_max_pct": 100.0,
        "spy_qqq_combined_open_risk_max_pct": 1.5,
        "daily_loss_limit_pct": 3.0,
        "max_drawdown_circuit_breaker_pct": 10.0,
        "risk_on_correlation_rule": True,
        "kill_switch_enabled": True,
        "min_order_notional_usd": 10.0,
    }
    values.update(overrides)
    return RiskConfig(**values)


def _snapshot(
    *,
    account_currency: str = "USD",
    account_equity: Decimal = Decimal("90000.00"),
    computed_at: datetime,
) -> ExposureLedgerSnapshot:
    identity = compute_exposure_ledger_snapshot_identity(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity="a" * 64,
        account_currency=account_currency,
        account_equity=account_equity,
        positions=(),
        entry_obligations=(),
        gross_position_notional=Decimal("0"),
        reserved_entry_notional=Decimal("0"),
        gross_committed_notional=Decimal("0"),
        computed_at=computed_at,
    )
    return ExposureLedgerSnapshot(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity="a" * 64,
        account_currency=account_currency,
        account_equity=account_equity,
        positions=(),
        entry_obligations=(),
        gross_position_notional=Decimal("0"),
        reserved_entry_notional=Decimal("0"),
        gross_committed_notional=Decimal("0"),
        computed_at=computed_at,
        exposure_ledger_snapshot_identity=identity,
    )


ACTIVATED_AT = datetime(2026, 8, 2, 15, 0, tzinfo=UTC)
SNAPSHOT_ACQUIRED_AT = datetime(2026, 8, 2, 9, 0, tzinfo=UTC)


def _init_baseline(
    store, *, snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT, equity=Decimal("100000.00")
):
    return store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=snapshot_acquired_at,
        account_equity=equity,
        money_scale=4,
        account_snapshot_identity="snap1",
    )


def _init_hwm(store, *, snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT, equity=Decimal("100000.00")):
    return store.advance_high_water_mark(
        snapshot_acquired_at=snapshot_acquired_at,
        account_equity=equity,
        money_scale=4,
        account_snapshot_identity="snap1",
    )


def _breached_daily_loss(store, *, account_equity=Decimal("90000.00"), activated_at=ACTIVATED_AT):
    baseline = _init_baseline(store, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=account_equity, computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    assert result.is_breached
    return store.mint_daily_loss_breach_epoch(
        activated_at=activated_at,
        activated_by="system:daily_loss_guard",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline=baseline,
    )


def _breached_drawdown(store, *, account_equity=Decimal("100000.00"), activated_at=ACTIVATED_AT):
    hwm = _init_hwm(store, equity=Decimal("120000.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=account_equity, computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_drawdown(
        snapshot=snapshot,
        risk_config=risk_config,
        high_water_mark_equity=hwm.high_water_mark_equity,
    )
    assert result.is_breached
    return store.mint_drawdown_breach_epoch(
        activated_at=activated_at,
        activated_by="system:drawdown_guard",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        high_water_mark=hwm,
    )


# ---------------------------------------------------------------------------
# Daily baseline: init/roll, replay, conflict, rollover
# ---------------------------------------------------------------------------


def test_initialize_daily_baseline_success(store):
    rec = _init_baseline(store, equity=Decimal("100000.00"))
    assert rec.trading_day == "2026-08-02"
    assert rec.baseline_equity == Decimal("100000.0000")
    assert rec.basis == "SESSION_ROLLOVER"
    assert rec.applied_order == 1


def test_initialize_daily_baseline_is_idempotent_replay(store):
    a = _init_baseline(store)
    b = _init_baseline(store)
    assert a == b


def test_initialize_daily_baseline_conflicting_equity_raises(store):
    _init_baseline(store)
    with pytest.raises(DailyBaselineConflictError):
        _init_baseline(store, equity=Decimal("999.00"))


def test_initialize_daily_baseline_conflicting_snapshot_identity_raises(store):
    _init_baseline(store)
    with pytest.raises(DailyBaselineConflictError):
        store.initialize_or_roll_daily_baseline(
            snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT,
            account_equity=Decimal("100000.00"),
            money_scale=4,
            account_snapshot_identity="snap-different",
        )


def test_daily_rollover_to_a_new_day_is_a_distinct_row(store):
    day1 = _init_baseline(store, equity=Decimal("100000.00"))
    day2 = store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=datetime(2026, 8, 3, 9, 0, tzinfo=UTC),
        account_equity=Decimal("97000.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )
    assert day1.event_id != day2.event_id
    assert day2.trading_day == "2026-08-03"
    assert day2.applied_order == day1.applied_order + 1
    assert store.get_current_daily_baseline() == day2


def test_daily_rollover_trading_day_derived_from_snapshot_acquired_at(store):
    rec = store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=datetime(2026, 8, 2, 23, 59, tzinfo=UTC),
        account_equity=Decimal("100000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    assert rec.trading_day == "2026-08-02"


def test_daily_rollover_backward_trading_day_is_rejected(store):
    store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=datetime(2026, 8, 3, 9, 0, tzinfo=UTC),
        account_equity=Decimal("100000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    with pytest.raises(CapitalControlInputError):
        store.initialize_or_roll_daily_baseline(
            snapshot_acquired_at=datetime(2026, 8, 2, 9, 0, tzinfo=UTC),
            account_equity=Decimal("99000.00"),
            money_scale=4,
            account_snapshot_identity="snap2",
        )


def test_daily_rollover_deactivates_only_active_daily_loss_epoch(store):
    epoch = _breached_daily_loss(store, activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC))
    new_day = datetime(2026, 8, 3, 9, 0, tzinfo=UTC)
    store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=new_day,
        account_equity=Decimal("97000.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )
    deactivated = store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=new_day,
        operator="SYSTEM_SESSION_ROLLOVER",
        justification="new trading-day baseline rollover for 2026-08-03",
    )
    assert deactivated.deactivated_at == new_day


def test_daily_rollover_never_deactivates_drawdown_or_kill_switch_epochs(store):
    drawdown_epoch = _breached_drawdown(store, activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC))
    kill_epoch = store.activate_kill_switch(
        activated_at=datetime(2026, 8, 2, 16, 0, tzinfo=UTC), activated_by="mark", reason="halt"
    )
    _init_baseline(store, equity=Decimal("100000.00"))
    store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=datetime(2026, 8, 3, 9, 0, tzinfo=UTC),
        account_equity=Decimal("97000.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )
    assert store.get_active_kill_switch_epoch().control_epoch_id == kill_epoch.control_epoch_id
    # drawdown_breach must still be active (deactivated_at is None)
    row = store._uow.conn.execute(  # noqa: SLF001
        "SELECT deactivated_at FROM control_epochs WHERE control_epoch_id = ?",
        (drawdown_epoch.control_epoch_id,),
    ).fetchone()
    assert row["deactivated_at"] is None


def test_daily_rollover_deactivates_all_active_daily_loss_epochs(store):
    """CRITICAL regression: two independent daily_loss_breach evaluations
    can each mint their own distinct epoch (different activated_at) while
    both remain active, since nothing deactivates an older one when a
    newer one mints. A rollover that only closed the single most recent
    active epoch (ORDER BY activated_at DESC LIMIT 1) would silently
    leave the older one active across the session boundary."""
    epoch_a = _breached_daily_loss(store, activated_at=datetime(2026, 8, 2, 14, 0, tzinfo=UTC))
    epoch_b = _breached_daily_loss(
        store,
        account_equity=Decimal("85000.00"),
        activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC),
    )
    assert epoch_a.control_epoch_id != epoch_b.control_epoch_id

    active_before = store._uow.conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS n FROM control_epochs WHERE control_type = 'daily_loss_breach' "
        "AND deactivated_at IS NULL"
    ).fetchone()["n"]
    assert active_before == 2

    new_day = datetime(2026, 8, 3, 9, 0, tzinfo=UTC)
    store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=new_day,
        account_equity=Decimal("97000.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )

    active_after = store._uow.conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS n FROM control_epochs WHERE control_type = 'daily_loss_breach' "
        "AND deactivated_at IS NULL"
    ).fetchone()["n"]
    assert active_after == 0

    for epoch in (epoch_a, epoch_b):
        row = store._uow.conn.execute(  # noqa: SLF001
            "SELECT deactivated_at FROM control_epochs WHERE control_epoch_id = ?",
            (epoch.control_epoch_id,),
        ).fetchone()
        assert row["deactivated_at"] == new_day.isoformat()
        # Each deactivation has its own complete audit causation row.
        action_row = store._uow.conn.execute(  # noqa: SLF001
            "SELECT operator, justification, action_type FROM operator_actions "
            "WHERE target_table = 'control_epochs' AND target_id = ?",
            (epoch.control_epoch_id,),
        ).fetchone()
        assert action_row["operator"] == "SYSTEM_SESSION_ROLLOVER"
        assert action_row["action_type"] == "ACKNOWLEDGE_DAILY_LOSS_RESET"


def test_daily_rollover_deactivates_all_but_leaves_drawdown_and_kill_switch_active(store):
    epoch_a = _breached_daily_loss(store, activated_at=datetime(2026, 8, 2, 14, 0, tzinfo=UTC))
    epoch_b = _breached_daily_loss(
        store,
        account_equity=Decimal("85000.00"),
        activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC),
    )
    drawdown_epoch = _breached_drawdown(store, activated_at=datetime(2026, 8, 2, 16, 0, tzinfo=UTC))
    kill_epoch = store.activate_kill_switch(
        activated_at=datetime(2026, 8, 2, 17, 0, tzinfo=UTC), activated_by="mark", reason="halt"
    )

    store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=datetime(2026, 8, 3, 9, 0, tzinfo=UTC),
        account_equity=Decimal("97000.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )

    for epoch in (epoch_a, epoch_b):
        row = store._uow.conn.execute(  # noqa: SLF001
            "SELECT deactivated_at FROM control_epochs WHERE control_epoch_id = ?",
            (epoch.control_epoch_id,),
        ).fetchone()
        assert row["deactivated_at"] is not None
    assert store.get_active_kill_switch_epoch().control_epoch_id == kill_epoch.control_epoch_id
    drawdown_row = store._uow.conn.execute(  # noqa: SLF001
        "SELECT deactivated_at FROM control_epochs WHERE control_epoch_id = ?",
        (drawdown_epoch.control_epoch_id,),
    ).fetchone()
    assert drawdown_row["deactivated_at"] is None


def test_daily_rollover_replay_does_not_redeactivate(store):
    _breached_daily_loss(store, activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC))
    new_day = datetime(2026, 8, 3, 9, 0, tzinfo=UTC)
    store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=new_day,
        account_equity=Decimal("97000.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )
    # Replay of the same day's rollover is a pure no-op -- must not raise
    # re-deactivating an already-deactivated epoch with a mismatched time.
    again = store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=new_day,
        account_equity=Decimal("97000.00"),
        money_scale=4,
        account_snapshot_identity="snap2",
    )
    assert again.trading_day == "2026-08-03"


def test_get_current_daily_baseline_is_none_before_initialization(store):
    assert store.get_current_daily_baseline() is None


def test_daily_baseline_rejects_non_finite_equity(store):
    with pytest.raises(CapitalControlInputError):
        store.initialize_or_roll_daily_baseline(
            snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT,
            account_equity=Decimal("NaN"),
            money_scale=4,
            account_snapshot_identity="snap1",
        )


def test_daily_baseline_rejects_naive_snapshot_acquired_at(store):
    with pytest.raises(CapitalControlInputError):
        store.initialize_or_roll_daily_baseline(
            snapshot_acquired_at=datetime(2026, 8, 2, 9, 0),
            account_equity=Decimal("100000.00"),
            money_scale=4,
            account_snapshot_identity="snap1",
        )


# ---------------------------------------------------------------------------
# High-water mark: init, advance, no-op, replay, canonical scale
# ---------------------------------------------------------------------------


def test_advance_high_water_mark_initializes_on_first_call(store):
    rec = _init_hwm(store, equity=Decimal("100000.00"))
    assert rec.basis == "INITIALIZE"
    assert rec.high_water_mark_equity == Decimal("100000.0000")


def test_advance_high_water_mark_advances_on_new_high(store):
    _init_hwm(store, equity=Decimal("100000.00"))
    advanced = store.advance_high_water_mark(
        snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT,
        account_equity=Decimal("105000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    assert advanced.basis == "NEW_EQUITY_HIGH"
    assert advanced.high_water_mark_equity == Decimal("105000.0000")


def test_advance_high_water_mark_is_a_no_op_when_not_a_new_high(store):
    initial = _init_hwm(store, equity=Decimal("100000.00"))
    same = store.advance_high_water_mark(
        snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT,
        account_equity=Decimal("90000.00"),
        money_scale=4,
        account_snapshot_identity="snap1",
    )
    assert same == initial


def test_advance_high_water_mark_no_op_on_exact_repeat(store):
    a = _init_hwm(store, equity=Decimal("100000.00"))
    b = _init_hwm(store, equity=Decimal("100000.00"))
    assert a == b


def test_get_current_high_water_mark_is_none_before_initialization(store):
    assert store.get_current_high_water_mark() is None


def test_hwm_mixed_scale_new_high_recognized_correctly(store):
    """$100.00 (scale 2) established, then $101 (scale 0) presented --
    a genuine new high, recognized correctly despite the differing
    caller-supplied money_scale."""
    store.advance_high_water_mark(
        snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT,
        account_equity=Decimal("100.00"),
        money_scale=2,
        account_snapshot_identity="snap1",
    )
    advanced = store.advance_high_water_mark(
        snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT,
        account_equity=Decimal("101"),
        money_scale=0,
        account_snapshot_identity="snap1",
    )
    assert advanced.basis == "NEW_EQUITY_HIGH"
    assert advanced.high_water_mark_equity == Decimal("101.00")
    assert advanced.money_scale == 2


def test_hwm_mixed_scale_reverse_comparison_is_correctly_not_a_new_high(store):
    """The reverse pairing: $101 (scale 0) established first, then
    $100.00 (scale 2) presented -- correctly recognized as NOT a new
    high."""
    store.advance_high_water_mark(
        snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT,
        account_equity=Decimal("101"),
        money_scale=0,
        account_snapshot_identity="snap1",
    )
    same = store.advance_high_water_mark(
        snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT,
        account_equity=Decimal("100.00"),
        money_scale=2,
        account_snapshot_identity="snap1",
    )
    assert same.high_water_mark_equity == Decimal("101")
    assert same.basis == "INITIALIZE"


def test_hwm_rejects_naive_snapshot_acquired_at(store):
    with pytest.raises(CapitalControlInputError):
        store.advance_high_water_mark(
            snapshot_acquired_at=datetime(2026, 8, 2, 9, 0),
            account_equity=Decimal("100000.00"),
            money_scale=4,
            account_snapshot_identity="snap1",
        )


# ---------------------------------------------------------------------------
# Account-activity adjustment: deposits/withdrawals, replay, conflict,
# corruption, hostile Decimal context, mixed scale
# ---------------------------------------------------------------------------


def test_activity_adjustment_requires_baseline_initialized_first(conn, store):
    _seed_activity(conn, "act1")
    with pytest.raises(DailyBaselineNotInitializedError):
        store.apply_account_activity_adjustment(
            activity_id="act1", account_snapshot_identity="snap1"
        )


def test_activity_adjustment_requires_high_water_mark_initialized(conn, store):
    _init_baseline(store)
    _seed_activity(conn, "act1")
    with pytest.raises(HighWaterMarkNotInitializedError):
        store.apply_account_activity_adjustment(
            activity_id="act1", account_snapshot_identity="snap1"
        )


def _init_both_anchors(conn, store, equity=Decimal("100000.00")):
    _init_baseline(store, equity=equity)
    _init_hwm(store, equity=equity)


def test_deposit_raises_both_anchors(conn, store):
    _init_both_anchors(conn, store)
    _seed_activity(conn, "deposit1", baseline=10000000, hwm=10000000)
    result = store.apply_account_activity_adjustment(
        activity_id="deposit1", account_snapshot_identity="snap2"
    )
    assert result.daily_baseline.baseline_equity == Decimal("101000.0000")
    assert result.high_water_mark.high_water_mark_equity == Decimal("101000.0000")
    assert result.daily_baseline.basis == "ACCOUNT_ACTIVITY_ADJUSTMENT"
    assert result.daily_baseline.source_activity_id == "deposit1"


def test_withdrawal_lowers_both_anchors_never_treated_as_pnl(conn, store):
    _init_both_anchors(conn, store)
    _seed_activity(conn, "withdrawal1", baseline=-20000000, hwm=-20000000)
    result = store.apply_account_activity_adjustment(
        activity_id="withdrawal1", account_snapshot_identity="snap2"
    )
    assert result.daily_baseline.baseline_equity == Decimal("98000.0000")
    assert result.high_water_mark.high_water_mark_equity == Decimal("98000.0000")


def test_activity_adjustment_is_idempotent_replay(conn, store):
    _init_both_anchors(conn, store)
    _seed_activity(conn, "act1", baseline=-5000000, hwm=-5000000)
    a = store.apply_account_activity_adjustment(
        activity_id="act1", account_snapshot_identity="snap2"
    )
    b = store.apply_account_activity_adjustment(
        activity_id="act1", account_snapshot_identity="snap2"
    )
    assert a == b


def test_activity_adjustment_conflicting_replay_snapshot_identity_raises(conn, store):
    _init_both_anchors(conn, store)
    _seed_activity(conn, "act1", baseline=-5000000, hwm=-5000000)
    store.apply_account_activity_adjustment(activity_id="act1", account_snapshot_identity="snap2")
    with pytest.raises(AccountActivityAdjustmentConflictError):
        store.apply_account_activity_adjustment(
            activity_id="act1", account_snapshot_identity="snap-different"
        )


def test_activity_adjustment_unknown_activity_id_is_rejected_fail_closed(conn, store):
    _init_both_anchors(conn, store)
    with pytest.raises(AccountActivityNotFoundError):
        store.apply_account_activity_adjustment(
            activity_id="never-recorded", account_snapshot_identity="snap2"
        )


def test_activity_adjustment_ignores_caller_supplied_amount_entirely(conn, store):
    """CRITICAL regression: apply_account_activity_adjustment has no
    amount parameters at all -- there is no caller-supplied value that
    could disagree with the persisted account_activity_applications row,
    by construction."""
    sig = inspect.signature(store.apply_account_activity_adjustment)
    assert set(sig.parameters) == {"activity_id", "account_snapshot_identity"}


def test_activity_adjustment_corrupted_baseline_adjustment_storage_class_fails_closed(conn, store):
    _init_both_anchors(conn, store)
    conn.execute(
        "INSERT INTO account_activity_applications "
        "(activity_id, applied_at, baseline_adjustment, high_water_adjustment, money_scale) "
        "VALUES ('bad1', '2026-08-02T12:00:00+00:00', 'not-an-integer', 0, 4)"
    )
    conn.commit()
    with pytest.raises(CapitalControlPersistenceInvariantError):
        store.apply_account_activity_adjustment(
            activity_id="bad1", account_snapshot_identity="snap2"
        )


def test_activity_adjustment_corrupted_money_scale_storage_class_fails_closed(conn, store):
    _init_both_anchors(conn, store)
    conn.execute(
        "INSERT INTO account_activity_applications "
        "(activity_id, applied_at, baseline_adjustment, high_water_adjustment, money_scale) "
        "VALUES ('bad2', '2026-08-02T12:00:00+00:00', 0, 0, 'not-an-integer')"
    )
    conn.commit()
    with pytest.raises(CapitalControlPersistenceInvariantError):
        store.apply_account_activity_adjustment(
            activity_id="bad2", account_snapshot_identity="snap2"
        )


def test_activity_adjustment_sign_is_exact_for_large_deposit_and_withdrawal(conn, store):
    _init_both_anchors(conn, store, equity=Decimal("100000.00"))
    _seed_activity(conn, "big_deposit", baseline=999999990000, hwm=999999990000)
    result = store.apply_account_activity_adjustment(
        activity_id="big_deposit", account_snapshot_identity="snap2"
    )
    assert result.daily_baseline.baseline_equity == Decimal("100000.00") + Decimal("99999999.0000")


def test_activity_adjustment_rescales_a_differing_activity_money_scale(conn, store):
    """The activity row was recorded at money_scale=2 (a different broker
    era/precision) while the anchor series' own canonical scale is 4 --
    the delta must be exactly rescaled, not misapplied or rejected."""
    _init_both_anchors(conn, store, equity=Decimal("100000.00"))
    _seed_activity(conn, "act_scale2", baseline=100000, hwm=100000, scale=2)
    result = store.apply_account_activity_adjustment(
        activity_id="act_scale2", account_snapshot_identity="snap2"
    )
    assert result.daily_baseline.baseline_equity == Decimal("101000.0000")
    assert result.daily_baseline.money_scale == 4


def test_activity_adjustment_rejects_lossy_downscale_rescale(conn, store):
    """The anchor series' canonical scale (established at money_scale=0)
    is coarser than the activity's own recorded scale, and the delta does
    not divide evenly -- must fail closed rather than silently truncate
    money."""
    store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT,
        account_equity=Decimal("100000"),
        money_scale=0,
        account_snapshot_identity="snap1",
    )
    store.advance_high_water_mark(
        snapshot_acquired_at=SNAPSHOT_ACQUIRED_AT,
        account_equity=Decimal("100000"),
        money_scale=0,
        account_snapshot_identity="snap1",
    )
    # 12345 at scale 4 = 1.2345 -- cannot be represented exactly at scale 0.
    _seed_activity(conn, "lossy", baseline=12345, hwm=12345, scale=4)
    with pytest.raises(CapitalControlPersistenceInvariantError):
        store.apply_account_activity_adjustment(
            activity_id="lossy", account_snapshot_identity="snap2"
        )


def test_activity_adjustment_deposit_withdrawal_never_touches_control_epochs(conn, store):
    """Deposits/withdrawals must never be conflated with realized/
    unrealized P&L -- applying one must never itself mint or touch a
    control_epochs row."""
    _init_both_anchors(conn, store)
    _seed_activity(conn, "deposit1", baseline=10000000, hwm=10000000)
    store.apply_account_activity_adjustment(
        activity_id="deposit1", account_snapshot_identity="snap2"
    )
    assert conn.execute("SELECT COUNT(*) AS n FROM control_epochs").fetchone()["n"] == 0


def test_activity_adjustment_is_unaffected_by_hostile_ambient_decimal_context(conn, store):
    """Every arithmetic step is exact integer (rescale-then-add), never a
    Decimal operation -- a hostile low-precision, aggressive-rounding,
    fully-trapped ambient Decimal context must never change the result or
    raise."""
    _init_both_anchors(conn, store, equity=Decimal("100000.00"))
    _seed_activity(conn, "act1", baseline=-5001234, hwm=-5001234)

    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = decimal.ROUND_DOWN
        for trap in decimal.getcontext().traps:
            ctx.traps[trap] = True
        result = store.apply_account_activity_adjustment(
            activity_id="act1", account_snapshot_identity="snap2"
        )
    assert result.daily_baseline.baseline_equity == Decimal("100000.00") - Decimal("500.1234")


def test_activity_adjustment_rollback_leaves_connection_usable(conn, store):
    _init_both_anchors(conn, store)
    _seed_activity(conn, "act1", baseline=-5000000, hwm=-5000000)
    store.apply_account_activity_adjustment(activity_id="act1", account_snapshot_identity="snap2")
    pre_count = conn.execute("SELECT COUNT(*) AS n FROM daily_baseline_events").fetchone()["n"]

    with pytest.raises(AccountActivityAdjustmentConflictError):
        store.apply_account_activity_adjustment(
            activity_id="act1", account_snapshot_identity="different-snapshot"
        )

    post_count = conn.execute("SELECT COUNT(*) AS n FROM daily_baseline_events").fetchone()["n"]
    assert post_count == pre_count
    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1

    _seed_activity(conn, "act2", baseline=1000000, hwm=1000000)
    result = store.apply_account_activity_adjustment(
        activity_id="act2", account_snapshot_identity="snap3"
    )
    assert result.daily_baseline.source_activity_id == "act2"


# ---------------------------------------------------------------------------
# Control epochs: self-verifying breach evidence
# ---------------------------------------------------------------------------


def test_mint_daily_loss_breach_epoch_success(store):
    epoch = _breached_daily_loss(store)
    assert epoch.control_type == "daily_loss_breach"
    assert epoch.deactivated_at is None


def test_mint_daily_loss_breach_epoch_is_idempotent_replay(store):
    baseline = _init_baseline(store, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("90000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    kwargs = dict(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline=baseline,
    )
    a = store.mint_daily_loss_breach_epoch(**kwargs)
    b = store.mint_daily_loss_breach_epoch(**kwargs)
    assert a == b


def test_mint_daily_loss_breach_epoch_replay_detects_tampered_evidence_json(conn, store):
    """CRITICAL regression: a replay must never trust the persisted
    evidence_hash column at face value -- it recomputes the canonical
    hash from the persisted evidence_json and compares. Simulates
    out-of-band tampering (e.g. direct file edit) by dropping the v2
    immutability trigger for this one write, exactly like
    test_corrupted_recorded_at_is_detected_on_read's own precedent."""
    baseline = _init_baseline(store, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("90000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    kwargs = dict(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline=baseline,
    )
    epoch = store.mint_daily_loss_breach_epoch(**kwargs)

    conn.execute("DROP TRIGGER trg_control_epoch_causation_evidence_immutable_update")
    conn.execute(
        "UPDATE control_epoch_causation_evidence SET evidence_json = "
        '\'{"cause_type":"daily_loss_breach","tampered":true}\' '
        "WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn.commit()

    with pytest.raises(CapitalControlPersistenceInvariantError):
        store.mint_daily_loss_breach_epoch(**kwargs)


def test_mint_daily_loss_breach_epoch_replay_detects_duplicate_key_evidence_json(conn, store):
    baseline = _init_baseline(store, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("90000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    kwargs = dict(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline=baseline,
    )
    epoch = store.mint_daily_loss_breach_epoch(**kwargs)

    conn.execute("DROP TRIGGER trg_control_epoch_causation_evidence_immutable_update")
    conn.execute(
        "UPDATE control_epoch_causation_evidence SET evidence_json = "
        '\'{"cause_type":"daily_loss_breach","cause_type":"drawdown_breach"}\' '
        "WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn.commit()

    with pytest.raises(CapitalControlPersistenceInvariantError):
        store.mint_daily_loss_breach_epoch(**kwargs)


def test_mint_daily_loss_breach_epoch_replay_detects_whitespace_tampered_evidence_json(conn, store):
    """Minor finding, store/replay path: whitespace tampering that still
    canonicalizes (and therefore re-hashes) to the exact same semantic
    content as the original must still be rejected -- the persisted
    bytes themselves are the contract, not merely their meaning after
    re-canonicalization."""
    baseline = _init_baseline(store, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("90000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    kwargs = dict(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline=baseline,
    )
    epoch = store.mint_daily_loss_breach_epoch(**kwargs)

    original_json = conn.execute(
        "SELECT evidence_json FROM control_epoch_causation_evidence WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    ).fetchone()["evidence_json"]
    whitespace_tampered = original_json.replace('","', '", "')
    assert whitespace_tampered != original_json
    assert json.loads(whitespace_tampered) == json.loads(original_json)

    conn.execute("DROP TRIGGER trg_control_epoch_causation_evidence_immutable_update")
    conn.execute(
        "UPDATE control_epoch_causation_evidence SET evidence_json = ? "
        "WHERE control_epoch_id = ?",
        (whitespace_tampered, epoch.control_epoch_id),
    )
    conn.commit()

    with pytest.raises(CapitalControlPersistenceInvariantError):
        store.mint_daily_loss_breach_epoch(**kwargs)


def test_mint_daily_loss_breach_epoch_replay_detects_activated_at_spelled_non_canonically(
    conn, store
):
    """Minor finding, store/replay path: a 'Z'-spelled UTC offset is
    rejected even though it parses as an equivalent instant to the
    canonical '+00:00' spelling this store always writes."""
    baseline = _init_baseline(store, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("90000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    kwargs = dict(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline=baseline,
    )
    epoch = store.mint_daily_loss_breach_epoch(**kwargs)

    conn.execute("DROP TRIGGER trg_control_epochs_immutable_identity")
    conn.execute(
        "UPDATE control_epochs SET activated_at = '2026-08-02T15:00:00Z' "
        "WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn.commit()

    with pytest.raises(CapitalControlPersistenceInvariantError):
        store.mint_daily_loss_breach_epoch(**kwargs)


def test_mint_daily_loss_breach_epoch_replay_detects_tampered_activated_at(conn, store):
    """CRITICAL regression: a replay recomputes the deterministic
    control_epoch_id from the row's own persisted (control_type,
    activated_at) basis -- an out-of-band UPDATE of activated_at that
    bypasses the v3 identity-immutability trigger is detected as
    corruption on the next replay, not silently trusted."""
    baseline = _init_baseline(store, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("90000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    kwargs = dict(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline=baseline,
    )
    epoch = store.mint_daily_loss_breach_epoch(**kwargs)

    # Tampered strictly earlier than the original activated_at (never
    # later), so the unrelated _reject_stale_activation check does not
    # itself fire first for a different reason -- this test isolates the
    # recompute-id corruption detector specifically.
    conn.execute("DROP TRIGGER trg_control_epochs_immutable_identity")
    conn.execute(
        "UPDATE control_epochs SET activated_at = '2026-08-02T12:00:00+00:00' "
        "WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn.commit()

    with pytest.raises(CapitalControlPersistenceInvariantError):
        store.mint_daily_loss_breach_epoch(**kwargs)


def test_mint_daily_loss_breach_epoch_conflicting_activated_by_raises(store):
    baseline = _init_baseline(store, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("90000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    store.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline=baseline,
    )
    with pytest.raises(ControlEpochConflictError):
        store.mint_daily_loss_breach_epoch(
            activated_at=ACTIVATED_AT,
            activated_by="someone-else",
            result=result,
            snapshot=snapshot,
            risk_config=risk_config,
            daily_baseline=baseline,
        )


def test_mint_daily_loss_breach_epoch_rejects_non_breached_result(store):
    baseline = _init_baseline(store, equity=Decimal("100000.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("99000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    assert not result.is_breached
    with pytest.raises(BreachEvidenceMismatchError):
        store.mint_daily_loss_breach_epoch(
            activated_at=ACTIVATED_AT,
            activated_by="system:daily_loss_guard",
            result=result,
            snapshot=snapshot,
            risk_config=risk_config,
            daily_baseline=baseline,
        )


def test_mint_daily_loss_breach_epoch_rejects_spoofed_result(store):
    """A caller-fabricated DailyLossResult (correct is_breached, but not
    the one this store's own recomputation produces) must never mint."""
    from tradebot.risk.daily_loss_guard import DailyLossResult

    baseline = _init_baseline(store, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("90000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    spoofed = DailyLossResult(
        is_breached=True, blocks_new_entries=True, requires_liquidation=True, detail="fabricated"
    )
    with pytest.raises(BreachEvidenceMismatchError):
        store.mint_daily_loss_breach_epoch(
            activated_at=ACTIVATED_AT,
            activated_by="system:daily_loss_guard",
            result=spoofed,
            snapshot=snapshot,
            risk_config=risk_config,
            daily_baseline=baseline,
        )


def test_mint_daily_loss_breach_epoch_rejects_stale_anchor_record(store):
    """A DailyBaselineRecord not matching what's actually persisted for
    its own event_id (stale in-memory copy, or fabricated) must never
    mint."""
    baseline = _init_baseline(store, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("90000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    tampered = baseline.model_copy(update={"baseline_equity": Decimal("50000.0000")})
    with pytest.raises(BreachEvidenceMismatchError):
        # Recomputation itself will disagree with `result` since the
        # tampered baseline_equity produces a different breach decision --
        # but even if it happened to agree, _verify_anchor_row_matches
        # would still catch a genuinely stale record. Both paths are
        # covered together here; a dedicated persistence-invariant case
        # follows below.
        store.mint_daily_loss_breach_epoch(
            activated_at=ACTIVATED_AT,
            activated_by="system:daily_loss_guard",
            result=result,
            snapshot=snapshot,
            risk_config=risk_config,
            daily_baseline=tampered,
        )


def test_mint_daily_loss_breach_epoch_rejects_activation_before_snapshot(store):
    baseline = _init_baseline(store, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("90000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    with pytest.raises(BreachEvidenceMismatchError):
        store.mint_daily_loss_breach_epoch(
            activated_at=SNAPSHOT_ACQUIRED_AT - decimal_delta_one_hour(),
            activated_by="system:daily_loss_guard",
            result=result,
            snapshot=snapshot,
            risk_config=risk_config,
            daily_baseline=baseline,
        )


def decimal_delta_one_hour():
    from datetime import timedelta

    return timedelta(hours=1)


def test_mint_daily_loss_breach_epoch_rejects_stale_activation_vs_prior_epoch(store):
    _breached_daily_loss(store, activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC))
    baseline = store.get_current_daily_baseline()
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("80000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    with pytest.raises(StaleControlCommandError):
        store.mint_daily_loss_breach_epoch(
            activated_at=datetime(2026, 8, 2, 14, 0, tzinfo=UTC),
            activated_by="system:daily_loss_guard",
            result=result,
            snapshot=snapshot,
            risk_config=risk_config,
            daily_baseline=baseline,
        )


def test_mint_drawdown_breach_epoch_success(store):
    epoch = _breached_drawdown(store)
    assert epoch.control_type == "drawdown_breach"


def test_mint_drawdown_breach_epoch_rejects_non_breached_result(store):
    hwm = _init_hwm(store, equity=Decimal("100000.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("99000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_drawdown(
        snapshot=snapshot,
        risk_config=risk_config,
        high_water_mark_equity=hwm.high_water_mark_equity,
    )
    assert not result.is_breached
    with pytest.raises(BreachEvidenceMismatchError):
        store.mint_drawdown_breach_epoch(
            activated_at=ACTIVATED_AT,
            activated_by="system:drawdown_guard",
            result=result,
            snapshot=snapshot,
            risk_config=risk_config,
            high_water_mark=hwm,
        )


def test_mint_drawdown_breach_epoch_and_daily_loss_epoch_at_same_instant_are_distinct(store):
    """Different control_type namespaces the identity -- must never
    collide even at the identical activated_at."""
    daily = _breached_daily_loss(store, activated_at=ACTIVATED_AT)
    drawdown = _breached_drawdown(store, activated_at=ACTIVATED_AT)
    assert daily.control_epoch_id != drawdown.control_epoch_id


def test_activate_kill_switch_success(store):
    epoch = store.activate_kill_switch(
        activated_at=ACTIVATED_AT, activated_by="mark", reason="manual halt"
    )
    assert epoch.control_type == "kill_switch"
    assert epoch.activated_by == "mark"


def test_activate_kill_switch_rejects_stale_out_of_order_activation(store):
    store.activate_kill_switch(
        activated_at=datetime(2026, 8, 2, 16, 0, tzinfo=UTC), activated_by="mark", reason="x"
    )
    with pytest.raises(StaleControlCommandError):
        store.activate_kill_switch(
            activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC), activated_by="mark", reason="y"
        )


def test_activate_kill_switch_enforces_one_active_epoch_at_schema_level(store):
    store.activate_kill_switch(activated_at=ACTIVATED_AT, activated_by="mark", reason="halt")
    with pytest.raises(sqlite3.IntegrityError):
        store._uow.conn.execute(  # noqa: SLF001
            "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at, "
            "deactivated_at, activated_by) VALUES "
            "('rogue', 'kill_switch', '2026-08-02T16:00:00+00:00', NULL, 'mark')"
        )


def test_deactivate_control_epoch_success(store):
    epoch = _breached_daily_loss(store)
    deactivated_at = datetime(2026, 8, 3, 0, 0, tzinfo=UTC)
    result = store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=deactivated_at,
        operator="mark",
        justification="reviewed",
    )
    assert result.deactivated_at == deactivated_at


def test_deactivate_control_epoch_writes_correct_operator_action_type(conn, store):
    epoch = _breached_daily_loss(store)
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


@pytest.mark.parametrize(
    "invalid_deactivated_at",
    (
        "9999-99-99T99:99:99+00:00",
        "2026-02-30T13:00:00+00:00",
        "2026-08-02T24:00:00+00:00",
        "0000-08-02T13:00:00+00:00",
    ),
)
def test_first_deactivation_rejects_audited_but_invalid_calendar_timestamp(
    conn, store, invalid_deactivated_at
):
    epoch = store.activate_kill_switch(
        activated_at=ACTIVATED_AT, activated_by="mark", reason="halt"
    )
    conn.execute(
        "INSERT INTO operator_actions "
        "(operator_action_id, action_type, target_table, target_id, justification, "
        "operator, performed_at) VALUES "
        "('op-invalid-deactivation', 'DEACTIVATE_KILL_SWITCH', 'control_epochs', ?, "
        "'invalid direct write', 'attacker', ?)",
        (epoch.control_epoch_id, invalid_deactivated_at),
    )

    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE control_epochs SET deactivated_at = ? WHERE control_epoch_id = ?",
            (invalid_deactivated_at, epoch.control_epoch_id),
        )

    assert store.get_active_kill_switch_epoch() == epoch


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


def test_deactivate_control_epoch_conflicting_operator_on_exact_time_replay_raises(store):
    epoch = store.activate_kill_switch(
        activated_at=ACTIVATED_AT, activated_by="mark", reason="halt"
    )
    deactivated_at = datetime(2026, 8, 3, 0, 0, tzinfo=UTC)
    store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=deactivated_at,
        operator="mark",
        justification="reviewed",
    )
    with pytest.raises(ControlEpochConflictError):
        store.deactivate_control_epoch(
            control_epoch_id=epoch.control_epoch_id,
            deactivated_at=deactivated_at,
            operator="someone-else",
            justification="reviewed",
        )


def test_deactivate_control_epoch_rejects_time_before_activation(store):
    epoch = store.activate_kill_switch(
        activated_at=ACTIVATED_AT, activated_by="mark", reason="halt"
    )
    with pytest.raises(ControlEpochInvalidTimeRangeError):
        store.deactivate_control_epoch(
            control_epoch_id=epoch.control_epoch_id,
            deactivated_at=ACTIVATED_AT - decimal_delta_one_hour(),
            operator="mark",
            justification="x",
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
# Kill-switch atomic deactivation (no select-then-deactivate TOCTOU)
# ---------------------------------------------------------------------------


def test_deactivate_active_kill_switch_success(store):
    store.activate_kill_switch(activated_at=ACTIVATED_AT, activated_by="mark", reason="halt")
    deactivated_at = datetime(2026, 8, 3, 0, 0, tzinfo=UTC)
    result = store.deactivate_active_kill_switch(
        deactivated_at=deactivated_at, operator="mark", justification="reviewed"
    )
    assert result.deactivated_at == deactivated_at
    assert store.get_active_kill_switch_epoch() is None


def test_deactivate_active_kill_switch_no_op_when_never_activated(store):
    assert (
        store.deactivate_active_kill_switch(
            deactivated_at=ACTIVATED_AT, operator="mark", justification="x"
        )
        is None
    )


def test_deactivate_active_kill_switch_is_idempotent_replay(store):
    store.activate_kill_switch(activated_at=ACTIVATED_AT, activated_by="mark", reason="halt")
    deactivated_at = datetime(2026, 8, 3, 0, 0, tzinfo=UTC)
    a = store.deactivate_active_kill_switch(
        deactivated_at=deactivated_at, operator="mark", justification="reviewed"
    )
    b = store.deactivate_active_kill_switch(
        deactivated_at=deactivated_at, operator="mark", justification="reviewed"
    )
    assert a == b


def test_deactivate_active_kill_switch_is_one_atomic_transaction(conn, store):
    """Proves the fix is structural, not just behavioral: exactly one
    Phase7BUnitOfWork transaction (one BEGIN/COMMIT) is used for the
    entire select-and-deactivate, never two."""
    store.activate_kill_switch(activated_at=ACTIVATED_AT, activated_by="mark", reason="halt")

    statements: list[str] = []
    conn.set_trace_callback(statements.append)
    try:
        store.deactivate_active_kill_switch(
            deactivated_at=datetime(2026, 8, 3, 0, 0, tzinfo=UTC),
            operator="mark",
            justification="reviewed",
        )
    finally:
        conn.set_trace_callback(None)
    begin_count = sum(1 for s in statements if s.strip() == "BEGIN IMMEDIATE")
    assert begin_count == 1


# ---------------------------------------------------------------------------
# Liquidation batch: mandate-only mint, active-epoch requirement, replay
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


def test_mint_liquidation_batch_mints_only_the_mandate(conn, store):
    _seed_open_episode(conn, "ep-spy", symbol="SPY", strategy_id="strat_a", max_qty=100)
    epoch = _breached_daily_loss(store)
    batch = store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
    assert batch.state == "OPEN"
    assert batch.control_epoch_id == epoch.control_epoch_id
    # No per-episode prerequisite chain is minted by this store.
    non_control_trigger_count = conn.execute(
        "SELECT COUNT(*) AS n FROM triggers WHERE trigger_type NOT IN "
        "('daily_loss_breach', 'drawdown_breach', 'kill_switch')"
    ).fetchone()["n"]
    assert non_control_trigger_count == 0
    hsa_row = conn.execute("SELECT COUNT(*) AS n FROM hold_safety_authorizations").fetchone()
    assert hsa_row["n"] == 0
    member_row = conn.execute("SELECT COUNT(*) AS n FROM liquidation_batch_members").fetchone()
    assert member_row["n"] == 0


def test_mint_liquidation_batch_is_idempotent_replay(conn, store):
    epoch = _breached_daily_loss(store)
    a = store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
    b = store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
    assert a == b
    count = conn.execute("SELECT COUNT(*) AS n FROM liquidation_batches").fetchone()["n"]
    assert count == 1


def test_mint_liquidation_batch_requires_active_epoch(store):
    epoch = _breached_daily_loss(store)
    store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=datetime(2026, 8, 3, 0, 0, tzinfo=UTC),
        operator="mark",
        justification="reviewed",
    )
    with pytest.raises(ControlEpochNotActiveError):
        store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)


def test_mint_liquidation_batch_replay_rejects_after_epoch_deactivated(store):
    """CRITICAL regression: mint_liquidation_batch_for_control_epoch must
    never hand back an existing OPEN, dispatch-looking mandate for a
    since-deactivated epoch -- the active-epoch check applies identically
    to a genuinely new mint and to a replay of an already-existing batch.
    Only get_liquidation_batch_for_control_epoch (a separate, pure
    historical read) may still return it."""
    epoch = _breached_daily_loss(store)
    original = store.mint_liquidation_batch_for_control_epoch(
        control_epoch_id=epoch.control_epoch_id
    )
    store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=datetime(2026, 8, 3, 0, 0, tzinfo=UTC),
        operator="mark",
        justification="reviewed",
    )
    with pytest.raises(ControlEpochNotActiveError):
        store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)

    # The historical read remains available and unaffected.
    historical = store.get_liquidation_batch_for_control_epoch(
        control_epoch_id=epoch.control_epoch_id
    )
    assert historical == original


def test_get_liquidation_batch_for_control_epoch_returns_none_before_any_mint(store):
    epoch = _breached_daily_loss(store)
    assert (
        store.get_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
        is None
    )


def test_get_liquidation_batch_for_control_epoch_returns_none_for_unknown_epoch(store):
    assert store.get_liquidation_batch_for_control_epoch(control_epoch_id="does-not-exist") is None


def test_get_liquidation_batch_for_control_epoch_never_mints(conn, store):
    epoch = _breached_daily_loss(store)
    store.get_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
    count = conn.execute("SELECT COUNT(*) AS n FROM liquidation_batches").fetchone()["n"]
    assert count == 0


def test_mint_liquidation_batch_clock_is_injectable(conn):
    fixed = datetime(2026, 8, 2, 18, 30, tzinfo=UTC)
    store = Phase7DCapitalControlStore(conn, clock=lambda: fixed)
    epoch = _breached_daily_loss(store)
    batch = store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
    assert batch.created_at == fixed


# ---------------------------------------------------------------------------
# Corruption: a tampered persisted row must fail closed on read
# ---------------------------------------------------------------------------


def test_corrupted_recorded_at_is_detected_on_read(conn, store):
    _init_baseline(store)
    # The v2 immutability trigger blocks UPDATE through the normal write
    # path -- simulate out-of-band corruption (e.g. direct file
    # tampering) by temporarily dropping it for this one write.
    conn.execute("DROP TRIGGER trg_daily_baseline_events_immutable_update")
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
    _init_baseline(store1)
    _init_hwm(store1)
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
    baseline = _init_baseline(store1, equity=Decimal("99500.00"))
    risk_config = _risk_config()
    snapshot = _snapshot(account_equity=Decimal("90000.00"), computed_at=SNAPSHOT_ACQUIRED_AT)
    result = evaluate_daily_loss(
        snapshot=snapshot, risk_config=risk_config, daily_baseline_equity=baseline.baseline_equity
    )
    epoch1 = store1.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline=baseline,
    )
    conn1.close()

    conn2 = open_connection(db_path)
    store2 = Phase7DCapitalControlStore(conn2)
    baseline2 = store2.get_current_daily_baseline()
    epoch2 = store2.mint_daily_loss_breach_epoch(
        activated_at=ACTIVATED_AT,
        activated_by="system:daily_loss_guard",
        result=result,
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline=baseline2,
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

    with pytest.raises(sqlite3.IntegrityError):
        with store._uow.transaction() as txn_conn:  # noqa: SLF001
            txn_conn.execute(
                "INSERT INTO control_epochs "
                "(control_epoch_id, control_type, activated_at, activated_by) "
                "VALUES ('dup', 'daily_loss_breach', '2026-08-02T20:00:00+00:00', 'mark')"
            )
            txn_conn.execute(
                "INSERT INTO control_epochs "
                "(control_epoch_id, control_type, activated_at, activated_by) "
                "VALUES ('dup', 'daily_loss_breach', '2026-08-02T21:00:00+00:00', 'mark')"
            )

    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    post_count = conn.execute("SELECT COUNT(*) AS n FROM control_epochs").fetchone()["n"]
    assert post_count == pre_count
    assert (
        conn.execute("SELECT 1 FROM control_epochs WHERE control_epoch_id = 'dup'").fetchone()
        is None
    )

    # The connection must remain usable for a subsequent real operation.
    epoch = _breached_drawdown(store, activated_at=datetime(2026, 8, 2, 22, 0, tzinfo=UTC))
    assert epoch.control_type == "drawdown_breach"


# ---------------------------------------------------------------------------
# python -O parity
# ---------------------------------------------------------------------------

_OPTIMIZED_SUBPROCESS_SCRIPT = textwrap.dedent("""
    import sys, pathlib, tempfile, decimal
    from decimal import Decimal
    from datetime import UTC, datetime
    from tradebot.core.config import RiskConfig
    from tradebot.core.exposure_ledger import (
        EXPOSURE_LEDGER_SCHEMA_VERSION, ExposureLedgerSnapshot,
        compute_exposure_ledger_snapshot_identity,
    )
    from tradebot.core.sqlite_util import open_connection
    from tradebot.execution.admission.schema import init_schema
    from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
    from tradebot.execution.admission.phase7d_schema import (
        migrate_phase7d_schema, migrate_phase7d_schema_v2, migrate_phase7d_schema_v3,
        migrate_phase7d_schema_v4, migrate_phase7d_schema_v5,
        migrate_phase7d_schema_v6,
    )
    from tradebot.execution.admission.phase7d_capital_control_store import (
        Phase7DCapitalControlStore,
    )
    from tradebot.execution.admission.phase7d_capital_control_models import (
        AccountActivityNotFoundError, BreachEvidenceMismatchError,
    )
    from tradebot.risk.daily_loss_guard import evaluate_daily_loss

    def risk_config():
        return RiskConfig(
            risk_per_trade_pct=1.0, hard_stop_required=True,
            never_increase_risk_after_loss=True, never_scale_up_after_wins=True,
            per_position_max_pct=25.0, gross_exposure_max_pct=100.0,
            spy_qqq_combined_open_risk_max_pct=1.5, daily_loss_limit_pct=3.0,
            max_drawdown_circuit_breaker_pct=10.0, risk_on_correlation_rule=True,
            kill_switch_enabled=True, min_order_notional_usd=10.0,
        )

    def snapshot(equity, computed_at):
        identity = compute_exposure_ledger_snapshot_identity(
            schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION, account_snapshot_identity="a" * 64,
            account_currency="USD", account_equity=equity, positions=(), entry_obligations=(),
            gross_position_notional=Decimal("0"), reserved_entry_notional=Decimal("0"),
            gross_committed_notional=Decimal("0"), computed_at=computed_at,
        )
        return ExposureLedgerSnapshot(
            schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION, account_snapshot_identity="a" * 64,
            account_currency="USD", account_equity=equity, positions=(), entry_obligations=(),
            gross_position_notional=Decimal("0"), reserved_entry_notional=Decimal("0"),
            gross_committed_notional=Decimal("0"), computed_at=computed_at,
            exposure_ledger_snapshot_identity=identity,
        )

    d = tempfile.mkdtemp()
    conn = open_connection(pathlib.Path(d) / "opt.sqlite3")
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    migrate_phase7d_schema(conn)
    migrate_phase7d_schema_v2(conn)
    migrate_phase7d_schema_v3(conn)
    migrate_phase7d_schema_v4(conn)
    migrate_phase7d_schema_v5(conn)
    migrate_phase7d_schema_v6(conn)
    store = Phase7DCapitalControlStore(conn)

    acquired_at = datetime(2026, 8, 2, 9, 0, tzinfo=UTC)
    baseline = store.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=acquired_at, account_equity=Decimal("99500.00"),
        money_scale=4, account_snapshot_identity="snap1",
    )
    store.advance_high_water_mark(
        snapshot_acquired_at=acquired_at, account_equity=Decimal("100000.00"),
        money_scale=4, account_snapshot_identity="snap1",
    )
    cfg = risk_config()
    snap = snapshot(Decimal("90000.00"), acquired_at)
    result = evaluate_daily_loss(
        snapshot=snap, risk_config=cfg, daily_baseline_equity=baseline.baseline_equity,
    )
    if not result.is_breached:
        print("FAIL: expected a breach under -O", file=sys.stderr)
        sys.exit(2)

    epoch = store.mint_daily_loss_breach_epoch(
        activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC), activated_by="system",
        result=result, snapshot=snap, risk_config=cfg, daily_baseline=baseline,
    )
    replay = store.mint_daily_loss_breach_epoch(
        activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC), activated_by="system",
        result=result, snapshot=snap, risk_config=cfg, daily_baseline=baseline,
    )
    if epoch != replay:
        print("FAIL: replay mismatch under -O", file=sys.stderr)
        sys.exit(3)

    try:
        store.apply_account_activity_adjustment(
            activity_id="never-recorded", account_snapshot_identity="snap2"
        )
        print("FAIL: unknown activity_id did not raise under -O", file=sys.stderr)
        sys.exit(4)
    except AccountActivityNotFoundError:
        pass

    from tradebot.risk.daily_loss_guard import DailyLossResult
    spoofed = DailyLossResult(
        is_breached=True, blocks_new_entries=True, requires_liquidation=True, detail="x"
    )
    try:
        store.mint_daily_loss_breach_epoch(
            activated_at=datetime(2026, 8, 2, 16, 0, tzinfo=UTC), activated_by="system",
            result=spoofed, snapshot=snap, risk_config=cfg, daily_baseline=baseline,
        )
        print("FAIL: spoofed result did not raise under -O", file=sys.stderr)
        sys.exit(5)
    except BreachEvidenceMismatchError:
        pass

    from tradebot.execution.admission.phase7d_capital_control_models import (
        CapitalControlPersistenceInvariantError, ControlEpochNotActiveError,
    )

    replay_kwargs = dict(
        activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC), activated_by="system",
        result=result, snapshot=snap, risk_config=cfg, daily_baseline=baseline,
    )

    # Tampered evidence_json (out-of-band, immutability trigger dropped
    # first) must be detected as corruption on the next replay, not
    # silently trusted -- normal/-O parity for the recompute-hash check.
    conn.execute("DROP TRIGGER trg_control_epoch_causation_evidence_immutable_update")
    conn.execute(
        "UPDATE control_epoch_causation_evidence SET evidence_json = "
        "'{\\"cause_type\\":\\"daily_loss_breach\\",\\"tampered\\":true}' "
        "WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn.commit()
    try:
        store.mint_daily_loss_breach_epoch(**replay_kwargs)
        print("FAIL: tampered evidence_json did not raise under -O", file=sys.stderr)
        sys.exit(6)
    except CapitalControlPersistenceInvariantError:
        pass

    # Minor finding: whitespace-only tampering of evidence_json that
    # still canonicalizes to the exact same semantic content (and
    # therefore the exact same semantic hash) must still be rejected --
    # exact persisted bytes are the contract.
    import json as _json
    original_json = conn.execute(
        "SELECT evidence_json FROM control_epoch_causation_evidence WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    ).fetchone()[0]
    whitespace_tampered = original_json.replace('","', '", "')
    if whitespace_tampered == original_json:
        print("FAIL: whitespace tamper fixture did not differ under -O", file=sys.stderr)
        sys.exit(14)
    if _json.loads(whitespace_tampered) != _json.loads(original_json):
        print("FAIL: whitespace tamper changed semantic content under -O", file=sys.stderr)
        sys.exit(15)
    conn.execute(
        "UPDATE control_epoch_causation_evidence SET evidence_json = ? "
        "WHERE control_epoch_id = ?",
        (whitespace_tampered, epoch.control_epoch_id),
    )
    conn.commit()
    try:
        store.mint_daily_loss_breach_epoch(**replay_kwargs)
        print("FAIL: whitespace-tampered evidence_json did not raise under -O", file=sys.stderr)
        sys.exit(16)
    except CapitalControlPersistenceInvariantError:
        pass
    conn.execute(
        "UPDATE control_epoch_causation_evidence SET evidence_json = ? "
        "WHERE control_epoch_id = ?",
        (original_json, epoch.control_epoch_id),
    )
    conn.commit()

    # Minor finding: a 'Z'-spelled UTC offset on activated_at is rejected
    # even though it parses as an equivalent instant.
    conn.execute("DROP TRIGGER trg_control_epochs_immutable_identity")
    conn.execute(
        "UPDATE control_epochs SET activated_at = '2026-08-02T15:00:00Z' "
        "WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn.commit()
    try:
        store.mint_daily_loss_breach_epoch(**replay_kwargs)
        print("FAIL: Z-spelled activated_at did not raise under -O", file=sys.stderr)
        sys.exit(17)
    except CapitalControlPersistenceInvariantError:
        pass
    conn.execute(
        "UPDATE control_epochs SET activated_at = '2026-08-02T15:00:00+00:00' "
        "WHERE control_epoch_id = ?",
        (epoch.control_epoch_id,),
    )
    conn.commit()

    # Two independent daily_loss_breach epochs, both active -- a rollover
    # must deactivate all of them, not just the most recent.
    conn2 = open_connection(pathlib.Path(d) / "opt2.sqlite3")
    init_schema(conn2)
    conn2.commit()
    migrate_phase7b_schema(conn2)
    migrate_phase7d_schema(conn2)
    migrate_phase7d_schema_v2(conn2)
    migrate_phase7d_schema_v3(conn2)
    migrate_phase7d_schema_v4(conn2)
    migrate_phase7d_schema_v5(conn2)
    migrate_phase7d_schema_v6(conn2)
    store2 = Phase7DCapitalControlStore(conn2)
    baseline2 = store2.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=acquired_at, account_equity=Decimal("99500.00"),
        money_scale=4, account_snapshot_identity="snap1",
    )
    result_a = evaluate_daily_loss(
        snapshot=snapshot(Decimal("90000.00"), acquired_at), risk_config=cfg,
        daily_baseline_equity=baseline2.baseline_equity,
    )
    store2.mint_daily_loss_breach_epoch(
        activated_at=datetime(2026, 8, 2, 14, 0, tzinfo=UTC), activated_by="system",
        result=result_a, snapshot=snapshot(Decimal("90000.00"), acquired_at), risk_config=cfg,
        daily_baseline=baseline2,
    )
    result_b = evaluate_daily_loss(
        snapshot=snapshot(Decimal("85000.00"), acquired_at), risk_config=cfg,
        daily_baseline_equity=baseline2.baseline_equity,
    )
    store2.mint_daily_loss_breach_epoch(
        activated_at=datetime(2026, 8, 2, 15, 0, tzinfo=UTC), activated_by="system",
        result=result_b, snapshot=snapshot(Decimal("85000.00"), acquired_at), risk_config=cfg,
        daily_baseline=baseline2,
    )
    store2.initialize_or_roll_daily_baseline(
        snapshot_acquired_at=datetime(2026, 8, 3, 9, 0, tzinfo=UTC),
        account_equity=Decimal("97000.00"), money_scale=4, account_snapshot_identity="snap2",
    )
    active_count = conn2.execute(
        "SELECT COUNT(*) AS n FROM control_epochs WHERE control_type = 'daily_loss_breach' "
        "AND deactivated_at IS NULL"
    ).fetchone()[0]
    if active_count != 0:
        msg = f"FAIL: {active_count} daily_loss_breach epochs still active under -O"
        print(msg, file=sys.stderr)
        sys.exit(7)
    conn2.close()

    # mint_liquidation_batch_for_control_epoch must always require the
    # target epoch active, including a replay of an already-existing
    # batch.
    batch = store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
    store.deactivate_control_epoch(
        control_epoch_id=epoch.control_epoch_id,
        deactivated_at=datetime(2026, 8, 3, 0, 0, tzinfo=UTC),
        operator="mark", justification="reviewed",
    )
    try:
        store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
        msg = "FAIL: liquidation batch replay after deactivation did not raise under -O"
        print(msg, file=sys.stderr)
        sys.exit(8)
    except ControlEpochNotActiveError:
        pass
    historical = store.get_liquidation_batch_for_control_epoch(
        control_epoch_id=epoch.control_epoch_id
    )
    if historical != batch:
        print("FAIL: historical read disagreed with the original mint under -O", file=sys.stderr)
        sys.exit(9)

    # Important 2: reactivation (deactivated_at non-NULL -> NULL) must be
    # blocked at the schema layer, without dropping any trigger, and
    # liquidation must never reauthorize as a result.
    try:
        conn.execute(
            "UPDATE control_epochs SET deactivated_at = NULL WHERE control_epoch_id = ?",
            (epoch.control_epoch_id,),
        )
        print("FAIL: reactivation was not blocked under -O", file=sys.stderr)
        sys.exit(18)
    except Exception:
        pass
    conn.rollback()
    try:
        store.mint_liquidation_batch_for_control_epoch(control_epoch_id=epoch.control_epoch_id)
        msg = "FAIL: liquidation batch reauthorized after failed reactivation attempt under -O"
        print(msg, file=sys.stderr)
        sys.exit(19)
    except ControlEpochNotActiveError:
        pass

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
        f"(exit code {result.returncode}):\\n"
        f"--- stdout ---\\n{result.stdout}\\n"
        f"--- stderr ---\\n{result.stderr}"
    )
