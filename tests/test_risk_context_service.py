"""Tests for tradebot.execution.admission.risk_context_service: the final
trusted admission/runtime composition. Real SQLite, real adapters/stores, a
fake broker -- no network, no paper/live action."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.identity import build_trigger_key_for_signal
from tradebot.core.models import (
    AccountInfo,
    Bar,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    Signal,
    SignalAction,
    TimeInForce,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore
from tradebot.execution.admission.risk_context_service import (
    MissingStopDistanceProvenanceError,
    RiskContextService,
    RiskContextServiceAlreadyBootstrappedError,
    RiskContextServiceInputError,
    RiskContextServiceNotBootstrappedError,
)
from tradebot.execution.journal import OrderJournal

TIMEFRAME = Timeframe(amount=4, unit=TimeframeUnit.HOUR, anchor=AnchorMode.SESSION_OPEN)
BAR_END = datetime(2026, 7, 20, 16, 0, tzinfo=UTC)
BAR_START = BAR_END - timedelta(hours=4)


def _account(**overrides) -> AccountInfo:
    defaults = dict(
        account_id="acct-1",
        is_active=True,
        is_trading_blocked=False,
        currency="USD",
        cash=100_000.0,
        equity=100_000.0,
        buying_power=100_000.0,
    )
    defaults.update(overrides)
    return AccountInfo(**defaults)


class _FakeBroker(BrokerInterface):
    def __init__(self, positions: list[Position] | None = None) -> None:
        self._reading = (_account(), positions or [], [])

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:
        return self._reading[0]

    def get_positions(self) -> list[Position]:
        return list(self._reading[1])

    def submit_order(self, order: Order) -> Order:
        raise AssertionError("must never submit orders")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("must never cancel orders")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def list_open_orders(self) -> list[Order]:
        return list(self._reading[2])

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


def _bar() -> Bar:
    return Bar(
        symbol="GLD",
        timeframe=TIMEFRAME,
        start=BAR_START,
        end=BAR_END,
        open=180.0,
        high=182.0,
        low=179.0,
        close=181.0,
        volume=10_000.0,
        is_partial=False,
    )


def _signal(**overrides) -> Signal:
    defaults = dict(
        strategy_id="gld_trend_following",
        symbol="GLD",
        timeframe=TIMEFRAME,
        action=SignalAction.ENTER_LONG,
        decision_time=BAR_END,
        reason="test",
    )
    defaults.update(overrides)
    return Signal(**defaults)


def _initialize_anchors(
    db_path: Path, *, daily_baseline_equity: Decimal = Decimal("100000")
) -> None:
    conn = open_connection(db_path)
    try:
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.phase7d_schema import (
            migrate_phase7d_schema,
            migrate_phase7d_schema_v2,
            migrate_phase7d_schema_v3,
            migrate_phase7d_schema_v4,
            migrate_phase7d_schema_v5,
            migrate_phase7d_schema_v6,
        )
        from tradebot.execution.admission.schema import init_schema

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
        store.initialize_or_roll_daily_baseline(
            snapshot_acquired_at=BAR_END - timedelta(hours=1),
            account_equity=daily_baseline_equity,
            money_scale=2,
            account_snapshot_identity="seed",
        )
        store.advance_high_water_mark(
            snapshot_acquired_at=BAR_END - timedelta(hours=1),
            account_equity=Decimal("100000"),
            money_scale=2,
            account_snapshot_identity="seed",
        )
    finally:
        conn.close()


def _seed_local_filled_position(
    db_path: Path, *, symbol: str, quantity: float, price: float
) -> None:
    """Journal a FILLED buy order for `symbol` so `risk.account_exclusivity`
    reconciles it against a matching broker-reported position -- without
    this, a real broker-held position the local journal never explains is
    (correctly) an account-exclusivity violation, not the SPY/QQQ
    stop-distance-provenance gap a test wants to isolate."""
    journal = OrderJournal(db_path=db_path)
    journal.record_order(
        Order(
            client_order_id=f"seed-{symbol.lower()}-1",
            symbol=symbol,
            side=OrderSide.BUY,
            quantity=quantity,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            status=OrderStatus.FILLED,
            filled_quantity=quantity,
            filled_avg_price=price,
        ),
        canonical_identity=f"test-seed-{symbol.lower()}-position",
        strategy_id="test-seed",
    )


@pytest.fixture(autouse=True)
def _reset_service():
    RiskContextService.reset_for_testing()
    yield
    RiskContextService.reset_for_testing()


class TestBootstrapContract:
    def test_instance_before_bootstrap_raises(self):
        with pytest.raises(RiskContextServiceNotBootstrappedError):
            RiskContextService.instance()

    def test_bootstrap_then_instance_returns_same_object(self, tmp_path):
        service = RiskContextService.bootstrap(db_path=tmp_path / "j.sqlite3", broker=_FakeBroker())
        assert RiskContextService.instance() is service

    def test_double_bootstrap_raises(self, tmp_path):
        RiskContextService.bootstrap(db_path=tmp_path / "j.sqlite3", broker=_FakeBroker())
        with pytest.raises(RiskContextServiceAlreadyBootstrappedError):
            RiskContextService.bootstrap(db_path=tmp_path / "j2.sqlite3", broker=_FakeBroker())

    def test_reset_then_bootstrap_again_succeeds(self, tmp_path):
        RiskContextService.bootstrap(db_path=tmp_path / "j.sqlite3", broker=_FakeBroker())
        RiskContextService.reset_for_testing()
        RiskContextService.bootstrap(db_path=tmp_path / "j2.sqlite3", broker=_FakeBroker())


class TestEvaluateAndAdmitEntry:
    def test_rejects_non_enter_long_action(self, tmp_path):
        service = RiskContextService.bootstrap(db_path=tmp_path / "j.sqlite3", broker=_FakeBroker())
        with pytest.raises(RiskContextServiceInputError):
            service.evaluate_and_admit_entry(
                signal=_signal(action=SignalAction.EXIT_LONG),
                source_bar=_bar(),
                atr=Decimal("1.5"),
                economic_expiry_at=BAR_END + timedelta(hours=1),
                entry_reservation_expires_at=BAR_END + timedelta(days=1),
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )

    def test_rejects_when_daily_baseline_not_initialized(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(db_path=db_path, broker=_FakeBroker())
        with pytest.raises(RiskContextServiceInputError, match="baseline"):
            service.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                atr=Decimal("1.5"),
                economic_expiry_at=BAR_END + timedelta(hours=1),
                entry_reservation_expires_at=BAR_END + timedelta(days=1),
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )

    def test_happy_path_admits_a_real_gld_entry(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(db_path=db_path, broker=_FakeBroker())
        verdict = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            atr=Decimal("3.0"),
            economic_expiry_at=BAR_END + timedelta(hours=1),
            entry_reservation_expires_at=BAR_END + timedelta(days=1),
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "ADMITTED"
        assert verdict.entry_reservation_id is not None
        assert verdict.contingent_authorization_id is not None
        assert verdict.candidate_symbol == "GLD"
        assert len(verdict.verdict_hash) == 64

    def test_replay_of_same_trigger_key_returns_same_verdict(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(db_path=db_path, broker=_FakeBroker())
        kwargs = dict(
            signal=_signal(),
            source_bar=_bar(),
            atr=Decimal("3.0"),
            economic_expiry_at=BAR_END + timedelta(hours=1),
            entry_reservation_expires_at=BAR_END + timedelta(days=1),
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        first = service.evaluate_and_admit_entry(**kwargs)
        second = service.evaluate_and_admit_entry(**kwargs)
        assert first.verdict_hash == second.verdict_hash
        assert first.entry_reservation_id == second.entry_reservation_id

    def test_replay_of_a_rejected_verdict_returns_same_verdict_without_reevaluating(self, tmp_path):
        """A crash/retry replay of a trigger already rejected (here, a
        daily-loss breach) must return the one already-persisted verdict
        -- never re-claim a second attempt or re-mint a second control
        epoch/liquidation batch for the same trigger_key."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path, daily_baseline_equity=Decimal("200000"))
        service = RiskContextService.bootstrap(db_path=db_path, broker=_FakeBroker())
        signal = _signal()
        kwargs = dict(
            signal=signal,
            source_bar=_bar(),
            atr=Decimal("3.0"),
            economic_expiry_at=BAR_END + timedelta(hours=1),
            entry_reservation_expires_at=BAR_END + timedelta(days=1),
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        first = service.evaluate_and_admit_entry(**kwargs)
        assert first.outcome == "REJECTED"
        assert first.rejection_reason is not None
        assert first.control_epoch_id is not None
        assert first.liquidation_batch_id is not None

        second = service.evaluate_and_admit_entry(**kwargs)
        assert second.verdict_hash == first.verdict_hash
        assert second.control_epoch_id == first.control_epoch_id
        assert second.liquidation_batch_id == first.liquidation_batch_id

        trigger_key = build_trigger_key_for_signal(
            signal.strategy_id, signal.symbol, signal.action.value, signal.decision_time
        )
        conn = open_connection(db_path)
        try:
            attempt_count = conn.execute(
                "SELECT COUNT(*) FROM risk_evaluation_attempts WHERE trigger_key = ?",
                (trigger_key,),
            ).fetchone()[0]
            verdict_count = conn.execute(
                "SELECT COUNT(*) FROM admission_verdicts WHERE trigger_key = ?",
                (trigger_key,),
            ).fetchone()[0]
        finally:
            conn.close()
        assert attempt_count == 1
        assert verdict_count == 1

    def test_rejects_when_existing_spy_position_lacks_stop_distance_provenance(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        _seed_local_filled_position(db_path, symbol="SPY", quantity=10.0, price=450.0)
        broker = _FakeBroker(
            positions=[
                Position(symbol="SPY", quantity=10.0, avg_entry_price=450.0, current_price=451.0)
            ]
        )
        service = RiskContextService.bootstrap(db_path=db_path, broker=broker)
        with pytest.raises(MissingStopDistanceProvenanceError):
            service.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                atr=Decimal("3.0"),
                economic_expiry_at=BAR_END + timedelta(hours=1),
                entry_reservation_expires_at=BAR_END + timedelta(days=1),
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )
