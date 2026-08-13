"""All-five-strategy end-to-end proof (Phase 8 Task 9, plan Task 9 packet A).

Drives SPY, QQQ, BTC/USD, GLD, and USO's real committed-YAML strategy
classes -- `tests/backtest/fixtures.py`'s already-established deterministic
corpus, instantiated directly from `config/strategies/*.yaml` exactly like
that module already does (never flipping the committed `enabled: false`
flag; Gate A has not passed) -- through the *one* shared production path:
`EventDrivenEngine` -> `AdmissionExecutionGateway` -> real
`RiskContextService`/Phase 7 admission -> `SimulatedExecutionHandler` ->
`ExecutionLifecycleStore` -> `PortfolioLedger`. No mocked risk/execution
primitive and no test-only production path anywhere in this trace: the only
doubles are a read-only `BrokerInterface`/ATR-evidence source, exactly the
same category of double every other Phase 8 real-admission test in this
repository already uses (`tests/test_engine.py`, `tests/backtest/
test_all_five_entry_protection_e2e.py`).

This lane proves the full path is real and correct end to end -- it does not
prove byte-identical determinism across runs/output directories (that is
`tests/backtest/test_determinism_e2e.py`'s own separate Task 9 scope, not
this file's).
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from tests.backtest import fixtures as fx
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.costs import CommissionSchedule, CompositeCostModel
from tradebot.backtest.execution import SimulatedExecutionHandler
from tradebot.backtest.metrics import compute_metrics
from tradebot.backtest.models import BacktestResult
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.engine import EngineRunSummary, EventDrivenEngine
from tradebot.core.identity import build_atr_evidence_identity, build_atr_evidence_stable_identity
from tradebot.core.models import AccountInfo, Order, Position, SignalAction
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore
from tradebot.execution.admission.risk_context_service import (
    PRICE_SCALE,
    QUANTITY_SCALE,
    RiskContextService,
)
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.admission_gateway import AdmissionExecutionGateway

ACCOUNT_EQUITY = Decimal("100000")
CAPITAL_ANCHOR_ACQUIRED_AT = datetime(2025, 1, 1, tzinfo=UTC)
"""Strictly before every fixture stream's own earliest historical bar (GLD's
2026-01-05) -- `RiskContextService` never checks daily-baseline/high-water-
mark staleness against `evaluated_at` (unlike ATR evidence, which does; see
`_ReplayAtrProvider`), so one anchor pair, seeded once, correctly serves
every admission across all five streams' own widely separated historical
dates -- exactly the single-seed shape `run_backtest`'s own Task 9 capital-
anchor seam now uses."""

_ATR_VALUE = Decimal("3.00")
"""Fixed evidence for the RiskContextService's own protective-stop sizing --
mirrors `tests/backtest/test_all_five_entry_protection_e2e.py`'s own
`_AtrProvider` exactly (same value, same rationale): large enough that the
resulting risk-sized position notional stays within `per_position_max_pct`
for every symbol's fixture price magnitude (~100), independent of the real
Wilder ATR fixtures.py's own tight signal-timing bars would otherwise
replay to (deliberately unrealistic for position-sizing, since that lane's
own purpose is signal-level determinism only -- see its module docstring).
This is evidence-double input, never a production shortcut: the same
category of double `_LocalAtrEvidenceSource`/`_Broker` already establish."""


class _Broker(BrokerInterface):
    """Read-only, fixed broker evidence -- mirrors `tests/test_engine.py`'s
    own `_Broker` exactly."""

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise AssertionError("health_check is outside this component path")

    def get_account(self) -> AccountInfo:
        return AccountInfo(
            account_id="all-strategies-e2e-account",
            is_active=True,
            is_trading_blocked=False,
            currency="USD",
            cash=float(ACCOUNT_EQUITY),
            equity=float(ACCOUNT_EQUITY),
            buying_power=float(ACCOUNT_EQUITY),
        )

    def get_positions(self) -> list[Position]:
        return []

    def list_open_orders(self) -> list[Order]:
        return []

    def submit_order(self, order: Order) -> Order:  # pragma: no cover - forbidden
        raise AssertionError("RiskContextService must not submit to a broker")

    def cancel_order(self, client_order_id: str) -> Order:  # pragma: no cover - forbidden
        raise AssertionError("RiskContextService must not cancel a broker order")

    def get_order(self, client_order_id: str):  # pragma: no cover - forbidden
        raise AssertionError("RiskContextService must not query individual broker orders")

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - forbidden
        raise AssertionError("RiskContextService must not query nested broker orders")

    def query_order_history(self, query):  # pragma: no cover - forbidden
        raise AssertionError("RiskContextService must not query broker history")


class _FixedAtrProvider:
    """Supplies `_ATR_VALUE` for any symbol/period, `acquired_at` pinned to
    the exact requested `decision_time` -- trivially satisfies
    `require_atr_evidence_authoritative`'s own not-from-the-future/not-stale
    bounds for every one of the five streams' own widely separated
    historical decision times."""

    def get_atr_evidence(
        self, *, symbol, timeframe, decision_time, bar_identity, atr_period
    ) -> AtrEvidence:
        identity = build_atr_evidence_identity(
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=_ATR_VALUE,
            atr_scale=2,
            source_identity="all-strategies-e2e-atr",
            source_version="v1",
            acquired_at=decision_time,
        )
        return AtrEvidence(
            schema_version=ATR_EVIDENCE_SCHEMA_VERSION,
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=_ATR_VALUE,
            atr_scale=2,
            source_identity="all-strategies-e2e-atr",
            source_version="v1",
            acquired_at=decision_time,
            evidence_identity=identity,
            stable_identity=build_atr_evidence_stable_identity(
                symbol=symbol,
                timeframe=timeframe,
                decision_time=decision_time,
                bar_identity=bar_identity,
                atr_period=atr_period,
                atr_value=_ATR_VALUE,
                atr_scale=2,
                source_identity="all-strategies-e2e-atr",
                source_version="v1",
            ),
        )


def _seed_real_capital_anchors(service: RiskContextService, db_path) -> None:
    """The exact two Phase 7D anchors `evaluate_and_admit_entry` requires --
    mirrors `tests/test_engine.py`'s own `_seed_real_capital_anchors` test
    helper, now also a real seam in `tradebot.backtest.runner.run_backtest`
    (Task 9)."""
    conn = open_connection(db_path)
    try:
        service._ensure_schema(conn)  # noqa: SLF001 - service owns migration-chain authority
        store = Phase7DCapitalControlStore(conn, clock=lambda: CAPITAL_ANCHOR_ACQUIRED_AT)
        store.initialize_or_roll_daily_baseline(
            snapshot_acquired_at=CAPITAL_ANCHOR_ACQUIRED_AT,
            account_equity=ACCOUNT_EQUITY,
            money_scale=2,
            account_snapshot_identity="all-strategies-e2e-anchor",
        )
        store.advance_high_water_mark(
            snapshot_acquired_at=CAPITAL_ANCHOR_ACQUIRED_AT,
            account_equity=ACCOUNT_EQUITY,
            money_scale=2,
            account_snapshot_identity="all-strategies-e2e-anchor",
        )
    finally:
        conn.close()


class _ReplayClock:
    """Mutable clock tracking the most recently yielded bar's own `end`
    (mirrors `tradebot.backtest.runner._ReplayClock`, the identical Task 9
    production fix). `RiskContextService.evaluate_and_admit_entry` requires
    its own broker evidence be timestamped no more than `risk.
    broker_snapshot_authority.MAX_BROKER_SNAPSHOT_AGE` (30s) before
    `evaluated_at` (always the triggering bar's own `bar.end`, set by
    `core.engine`). A single fixed clock value can only ever satisfy that
    bound for bars within 30 seconds of it -- this corpus spans five
    real, widely separated historical dates (2026-01 through 2026-06), so
    the clock must track the replay's own current bar time."""

    def __init__(self, initial: datetime) -> None:
        self._current = initial

    def advance(self, at: datetime) -> None:
        self._current = at

    def __call__(self) -> datetime:
        return self._current


class _ReplayClockFeed:
    """Wraps any `next_bar()` feed, advancing `clock` to each yielded
    bar's own `end` strictly before returning it -- so `RiskContextService`'s
    broker-evidence timestamp always matches the bar the engine is about to
    dispatch that same bar's own signals for (mirrors `tradebot.backtest.
    runner._ObservingFeed`'s identical ordering guarantee)."""

    def __init__(self, inner, clock: _ReplayClock) -> None:
        self._inner = inner
        self._clock = clock

    def next_bar(self):
        bar = self._inner.next_bar()
        if bar is not None:
            self._clock.advance(bar.end)
        return bar


def _all_streams_for_engine() -> tuple[fx.FixtureStream, ...]:
    return (
        fx.spy_mean_reversion_stream(),
        fx.qqq_mean_reversion_stream(),
        fx.btc_momentum_breakout_stream(),
        fx.gld_trend_following_stream(),
        fx.uso_trend_following_stream(),
    )


_SANCTIONED_EXIT_OUTCOMES = frozenset({"HANDOFF_CONFIRMED", "ALREADY_RESOLVED"})
"""Both are real, non-error terminal outcomes of a real EXIT_LONG route()
call (`execution.admission_gateway` module docstring): HANDOFF_CONFIRMED is
a strategy-driven protective replacement while the protective stop is still
live; ALREADY_RESOLVED means the protective stop itself already filled
(a real, honest possibility for momentum breakout/trend following's own
wide ATR-trailing-stop exit range) before the strategy's own EXIT_LONG
signal was even dispatched -- advance() always runs before that bar's own
strategy dispatch. Neither is a rejection, an ambiguity, or a bypass."""


@pytest.fixture(autouse=True)
def _reset_risk_context_service():
    yield
    RiskContextService._reset_for_testing()


def test_all_five_strategies_traverse_the_shared_engine_gateway_admission_path(tmp_path):
    streams = _all_streams_for_engine()
    strategies = tuple(stream.new_strategy() for stream in streams)

    db_path = tmp_path / "risk_context.sqlite3"
    RiskContextService._reset_for_testing()
    replay_clock = _ReplayClock(CAPITAL_ANCHOR_ACQUIRED_AT)
    service = RiskContextService.bootstrap(
        db_path=db_path,
        broker=_Broker(),
        atr_provider=_FixedAtrProvider(),
        clock=replay_clock,
    )
    _seed_real_capital_anchors(service, db_path)

    admission_store = AdmissionStore(db_path=db_path, clock=lambda: CAPITAL_ANCHOR_ACQUIRED_AT)

    def strategy_resolver(client_order_id: str) -> str:
        return admission_store.resolve_strategy_id_for_client_order_id(client_order_id)

    config = BacktestConfig(starting_cash=ACCOUNT_EQUITY)
    ledger = PortfolioLedger(config)
    # Zero-cost model -- mirrors every other real-admission-path test in this
    # repository (tests/test_engine.py, tests/backtest/
    # test_all_five_entry_protection_e2e.py, tests/backtest/test_execution.py,
    # tests/test_admission_execution_gateway.py,
    # tests/test_protective_exit_handoff.py all use the identical
    # `cost_models=()`): a non-zero slippage/commission cost model can adjust
    # a fill price away from an exact `price_scale`-quantized value, which
    # `ExecutionLifecycleStore` correctly rejects as non-exact -- a real,
    # separately-owned cost-model/scale interaction already covered by
    # `tests/backtest/test_costs.py`, never this lane's own proof concern
    # (real admission/lifecycle/portfolio wiring correctness).
    cost_model = CompositeCostModel(
        cost_models=(),
        commission_schedule=CommissionSchedule(
            per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
        ),
    )
    quantity_scales = {stream.symbol: QUANTITY_SCALE for stream in streams}
    price_scales = {stream.symbol: PRICE_SCALE for stream in streams}
    handler = SimulatedExecutionHandler(
        ledger, cost_model, strategy_resolver, quantity_scales, price_scales
    )
    gateway = AdmissionExecutionGateway(risk_context_service=service, handler=handler)

    feed = _ReplayClockFeed(fx.merged_feed(streams), replay_clock)
    engine = EventDrivenEngine(feed, strategies, gateway)
    summary = engine.run()

    assert isinstance(summary, EngineRunSummary)
    assert summary.bars_processed == sum(len(stream.bars) for stream in streams)

    for stream in streams:
        route_events = [
            event
            for event in summary.events
            if event.kind == "route" and event.strategy_id == stream.name
        ]
        assert [event.route_receipt.signal_action for event in route_events] == [
            SignalAction.ENTER_LONG,
            SignalAction.EXIT_LONG,
        ], f"{stream.name}: expected exactly one ENTER_LONG then one EXIT_LONG route"

        enter_receipt, exit_receipt = (event.route_receipt for event in route_events)
        assert enter_receipt.outcome == "ADMITTED", f"{stream.name}: {enter_receipt}"
        assert enter_receipt.parent_client_order_id is not None
        assert (
            exit_receipt.outcome in _SANCTIONED_EXIT_OUTCOMES
        ), f"{stream.name}: unexpected exit outcome {exit_receipt}"

        parent_id = enter_receipt.parent_client_order_id
        child_id = f"{parent_id}-oto-stop"
        parent = handler.get_order(parent_id)
        child = handler.get_order(child_id)
        assert parent is not None, f"{stream.name}: parent order must exist after admission"
        assert child is not None, f"{stream.name}: protective child order must exist"
        assert parent.symbol == child.symbol == stream.symbol
        assert admission_store.resolve_strategy_id_for_client_order_id(parent_id) == stream.name

        if stream.symbol == "BTC/USD":
            assert child.order_type.value == "stop_limit", stream.symbol
            assert child.time_in_force.value == "gtc", stream.symbol
            assert child.limit_price is not None
            assert child.limit_price < child.stop_price
        else:
            assert child.order_type.value == "stop", stream.symbol
            assert child.time_in_force.value == "day", stream.symbol
            assert child.limit_price is None

    # --- shared portfolio/lifecycle/metrics path (SimulatedExecutionHandler
    # -> ExecutionLifecycleStore, already exercised by advance() above --
    # -> PortfolioLedger -> compute_metrics) ---
    assert len(handler.execution_results) >= len(streams)  # at least every entry fill
    result = BacktestResult(
        config=config,
        equity_curve=handler.equity_curve,
        execution_results=handler.execution_results,
        round_trip_trades=ledger.round_trip_trades,
    )
    metrics = compute_metrics(result)
    assert metrics.trades.trade_count == len(result.round_trip_trades)
    assert metrics.trades.trade_count >= 1  # at least one symbol's exit fully closed the round trip
