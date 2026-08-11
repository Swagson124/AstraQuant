"""Tests for tradebot.core.engine.EventDrivenEngine (Phase 8 Task 6): the
one shared synchronous event loop for backtest, paper, and live composition
alike -- no mode flag. Real RiskContextService, real SimulatedExecutionHandler,
real AdmissionExecutionGateway -- no mocked DB, no broker/network/paper/live
access, mirroring tests/test_admission_execution_gateway.py's own established
real-fixture convention (Task 5D)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch

import pytest
from pydantic import BaseModel

from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.costs import CommissionSchedule, CompositeCostModel
from tradebot.backtest.execution import SimulatedExecutionHandler
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_settings, load_strategy_configs
from tradebot.core.engine import (
    EngineConstructionError,
    EngineRunSummary,
    EventDrivenEngine,
    NonMonotonicBarError,
    SignalSourceMismatchError,
)
from tradebot.core.identity import (
    build_atr_evidence_identity,
    build_atr_evidence_stable_identity,
)
from tradebot.core.models import (
    AccountInfo,
    Bar,
    Order,
    Position,
    Signal,
    SignalAction,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission.execution_lifecycle_store import ExecutionLifecycleStore
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore
from tradebot.execution.admission.risk_context_service import RiskContextService
from tradebot.execution.admission_gateway import AdmissionExecutionGateway
from tradebot.strategies.base import Strategy

# See tests/test_admission_execution_gateway.py's own identical comment: pinned
# safely before real "now" so admission's own claim always satisfies
# ProtectiveExitHandoffStore's chronology bound regardless of when this test
# actually runs.
EVALUATED_AT = datetime.now(UTC) - timedelta(days=2)


class _Broker(BrokerInterface):
    """Read-only, fixed broker evidence -- mirrors
    test_admission_execution_gateway.py's own _Broker."""

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise AssertionError("health_check is outside this component path")

    def get_account(self) -> AccountInfo:
        return AccountInfo(
            account_id="engine-test-account",
            is_active=True,
            is_trading_blocked=False,
            currency="USD",
            cash=100_000.0,
            equity=100_000.0,
            buying_power=100_000.0,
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


class _AtrProvider:
    def get_atr_evidence(self, *, symbol, timeframe, decision_time, bar_identity, atr_period):
        atr_value = Decimal("3.00")
        identity = build_atr_evidence_identity(
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=atr_value,
            atr_scale=2,
            source_identity="engine-test-atr",
            source_version="v1",
            acquired_at=EVALUATED_AT,
        )
        return AtrEvidence(
            schema_version=ATR_EVIDENCE_SCHEMA_VERSION,
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=atr_value,
            atr_scale=2,
            source_identity="engine-test-atr",
            source_version="v1",
            acquired_at=EVALUATED_AT,
            evidence_identity=identity,
            stable_identity=build_atr_evidence_stable_identity(
                symbol=symbol,
                timeframe=timeframe,
                decision_time=decision_time,
                bar_identity=bar_identity,
                atr_period=atr_period,
                atr_value=atr_value,
                atr_scale=2,
                source_identity="engine-test-atr",
                source_version="v1",
            ),
        )


def _seed_real_capital_anchors(
    service: RiskContextService, db_path, *, daily_baseline_equity: Decimal = Decimal("100000")
) -> None:
    conn = open_connection(db_path)
    try:
        service._ensure_schema(conn)  # noqa: SLF001 - service owns migration-chain authority
        store = Phase7DCapitalControlStore(conn, clock=lambda: EVALUATED_AT)
        store.initialize_or_roll_daily_baseline(
            snapshot_acquired_at=EVALUATED_AT,
            account_equity=daily_baseline_equity,
            money_scale=2,
            account_snapshot_identity="engine-test-anchor",
        )
        store.advance_high_water_mark(
            snapshot_acquired_at=EVALUATED_AT,
            account_equity=Decimal("100000"),
            money_scale=2,
            account_snapshot_identity="engine-test-anchor",
        )
    finally:
        conn.close()


def _spy_strategy_config_and_timeframe():
    configs = {config.symbol: config for config in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    strategy = configs["SPY"]
    market_types = {
        item.symbol: item.market_type for item in load_settings(DEFAULT_CONFIG_DIR).symbols
    }
    timeframe = Timeframe.from_config(strategy.timeframe, market_types["SPY"])
    return strategy, timeframe


def _spy_bar(
    *, symbol: str = "SPY", timeframe: Timeframe, start: datetime, end: datetime, price: float
) -> Bar:
    return Bar(
        symbol=symbol,
        timeframe=timeframe,
        start=start,
        end=end,
        open=price,
        high=price + 1.0,
        low=price - 1.0,
        close=price,
        volume=10_000.0,
        is_partial=False,
    )


def _spy_signal(
    strategy_name: str,
    symbol: str,
    timeframe: Timeframe,
    decision_time: datetime,
    action: SignalAction,
) -> Signal:
    return Signal(
        strategy_id=strategy_name,
        symbol=symbol,
        timeframe=timeframe,
        action=action,
        decision_time=decision_time,
        reason="engine test",
    )


def _build_env(tmp_path, db_name: str, strategy_name: str):
    db_path = tmp_path / f"{db_name}.sqlite3"
    RiskContextService._reset_for_testing()
    service = RiskContextService.bootstrap(
        db_path=db_path, broker=_Broker(), atr_provider=_AtrProvider(), clock=lambda: EVALUATED_AT
    )
    _seed_real_capital_anchors(service, db_path)

    ledger = PortfolioLedger(BacktestConfig(starting_cash=Decimal("100000")))
    cost_model = CompositeCostModel(
        cost_models=(),
        commission_schedule=CommissionSchedule(
            per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
        ),
    )
    handler = SimulatedExecutionHandler(
        ledger,
        cost_model,
        lambda client_order_id: strategy_name,
        {"SPY": 8, "QQQ": 8},
        {"SPY": 2, "QQQ": 2},
    )
    gateway = AdmissionExecutionGateway(risk_context_service=service, handler=handler)
    return service, handler, gateway


def _discover_entry_limit_price(tmp_path, strategy_name: str, timeframe: Timeframe) -> float:
    """Runs one throwaway real ENTER_LONG admission directly through the
    gateway (never through the engine under test) purely to observe the
    deterministic risk-sized limit price real fixed inputs (fixed ATR,
    fixed bar price, fixed config) always produce -- so a full engine round
    trip test can build its fill/exit bars with a price known in advance to
    actually trigger the fill, mirroring
    test_admission_execution_gateway.py's own _admit_and_get_fill_setup,
    which instead discovers this price *after* an imperative gateway.route()
    call it fully controls -- not available to a test driving the whole
    sequence through one opaque engine.run() call."""
    _service, handler, gateway = _build_env(tmp_path, "probe", strategy_name)
    entry_bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    gateway.advance(entry_bar)
    signal = _spy_signal(strategy_name, "SPY", timeframe, EVALUATED_AT, SignalAction.ENTER_LONG)
    receipt = gateway.route(
        signal=signal, source_bar=entry_bar, evaluated_at=EVALUATED_AT, ownership_token="probe"
    )
    assert receipt.outcome == "ADMITTED"
    price = handler.get_order(receipt.parent_client_order_id).limit_price
    RiskContextService._reset_for_testing()
    return price


class _EmptyParameters(BaseModel):
    pass


class _ScriptedStrategy(Strategy):
    """A minimal concrete Strategy: returns whatever Signal list is
    pre-registered for an incoming bar's own `.end`, after routing every bar
    through the real `Strategy._advance()` gate first (never bypassing it) --
    exactly like a real strategy would. Records every bar it was actually
    dispatched, in order, so tests can prove routing/dispatch-ordering
    directly."""

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        timeframe: Timeframe,
        parameters: BaseModel,
        signals_by_bar_end: dict[datetime, list[Signal]],
    ) -> None:
        super().__init__(strategy_id, symbol, timeframe, parameters)
        self._signals_by_bar_end = signals_by_bar_end
        self.bars_seen: list[Bar] = []

    def on_bar(self, bar: Bar) -> list[Signal]:
        accepted = self._advance(bar)
        self.bars_seen.append(bar)
        if not accepted:
            return []
        return list(self._signals_by_bar_end.get(bar.end, ()))


class _ListDataFeed:
    """Plays back a fixed, pre-sorted list of bars -- the simplest possible
    `next_bar()` implementation, matching `HistoricalDataFeed`'s own shape.
    `call_count` proves exactly how many times the engine actually pulled
    from this feed (idempotent-exhaustion / crash-stops-pulling proofs).

    Deliberately a plain duck-typed object, never a `tradebot.data.feed.
    DataFeed` subclass: `EventDrivenEngine` itself only requires a callable
    `next_bar()` (see its own construction guard) precisely so it never has
    to import `tradebot.data.feed` -- which, in this repository's current
    Windows/Python 3.14 test environment, transitively imports
    `tradebot.core.calendar`, which fails at import time with a pre-existing,
    already-documented, Phase-8-unrelated `tzdata`/`zoneinfo` environment gap
    (`tests/backtest/test_feed.py` itself already fails to collect for the
    identical reason on this machine). Using a real `DataFeed`/
    `MergedDataFeed` here would make this entire test module uncollectable
    in that same environment for a reason wholly unrelated to what Task 6
    itself proves (symbol/timeframe routing and ordering, not merge-feed
    correctness -- already covered by Task 1's own test_feed.py)."""

    def __init__(self, bars: list[Bar]) -> None:
        self._bars = list(bars)
        self._index = 0
        self.call_count = 0

    def next_bar(self) -> Bar | None:
        self.call_count += 1
        if self._index >= len(self._bars):
            return None
        bar = self._bars[self._index]
        self._index += 1
        return bar


@pytest.fixture(autouse=True)
def _reset_risk_context_service():
    yield
    RiskContextService._reset_for_testing()


# ---------------------------------------------------------------------------
# Construction guards
# ---------------------------------------------------------------------------


def test_construction_rejects_duplicate_strategy_ids(tmp_path):
    strategy_cfg, timeframe = _spy_strategy_config_and_timeframe()
    _service, _handler, gateway = _build_env(tmp_path, "dup", strategy_cfg.name)
    strategy_a = _ScriptedStrategy(strategy_cfg.name, "SPY", timeframe, _EmptyParameters(), {})
    strategy_b = _ScriptedStrategy(strategy_cfg.name, "SPY", timeframe, _EmptyParameters(), {})
    feed = _ListDataFeed([])

    with pytest.raises(EngineConstructionError):
        EventDrivenEngine(feed, (strategy_a, strategy_b), gateway)


def test_construction_rejects_a_non_strategy_instance(tmp_path):
    strategy_cfg, _timeframe = _spy_strategy_config_and_timeframe()
    _service, _handler, gateway = _build_env(tmp_path, "notstrat", strategy_cfg.name)
    feed = _ListDataFeed([])

    with pytest.raises(EngineConstructionError):
        EventDrivenEngine(feed, (object(),), gateway)


def test_construction_rejects_a_non_gateway():
    feed = _ListDataFeed([])

    with pytest.raises(EngineConstructionError):
        EventDrivenEngine(feed, (), object())


def test_construction_rejects_a_feed_without_next_bar(tmp_path):
    strategy_cfg, _timeframe = _spy_strategy_config_and_timeframe()
    _service, _handler, gateway = _build_env(tmp_path, "nofeed", strategy_cfg.name)

    with pytest.raises(EngineConstructionError):
        EventDrivenEngine(object(), (), gateway)


# ---------------------------------------------------------------------------
# Non-monotonic bar / signal-source-mismatch rejection
# ---------------------------------------------------------------------------


def test_run_rejects_a_non_monotonic_bar_and_never_dispatches_it(tmp_path):
    strategy_cfg, timeframe = _spy_strategy_config_and_timeframe()
    _service, _handler, gateway = _build_env(tmp_path, "nonmono", strategy_cfg.name)
    strategy = _ScriptedStrategy(strategy_cfg.name, "SPY", timeframe, _EmptyParameters(), {})

    bar1 = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    backward_bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - (2 * timeframe.nominal_duration),
        end=EVALUATED_AT - timeframe.nominal_duration,
        price=100.0,
    )
    feed = _ListDataFeed([bar1, backward_bar])
    engine = EventDrivenEngine(feed, (strategy,), gateway)

    with pytest.raises(NonMonotonicBarError):
        engine.run()

    assert strategy.bars_seen == [bar1]


def test_run_rejects_a_signal_whose_symbol_does_not_match_its_source_bar(tmp_path):
    strategy_cfg, timeframe = _spy_strategy_config_and_timeframe()
    _service, _handler, gateway = _build_env(tmp_path, "mismatch", strategy_cfg.name)
    bar1 = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    mismatched_signal = _spy_signal(
        strategy_cfg.name, "QQQ", timeframe, EVALUATED_AT, SignalAction.ENTER_LONG
    )
    strategy = _ScriptedStrategy(
        strategy_cfg.name,
        "SPY",
        timeframe,
        _EmptyParameters(),
        {bar1.end: [mismatched_signal]},
    )
    feed = _ListDataFeed([bar1])
    engine = EventDrivenEngine(feed, (strategy,), gateway)

    with patch.object(gateway, "route") as mock_route:
        with pytest.raises(SignalSourceMismatchError):
            engine.run()
        mock_route.assert_not_called()


def test_run_rejects_a_signal_whose_decision_time_does_not_match_bar_end(tmp_path):
    strategy_cfg, timeframe = _spy_strategy_config_and_timeframe()
    _service, _handler, gateway = _build_env(tmp_path, "baddecision", strategy_cfg.name)
    bar1 = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    wrong_time_signal = _spy_signal(
        strategy_cfg.name,
        "SPY",
        timeframe,
        EVALUATED_AT - timeframe.nominal_duration,
        SignalAction.ENTER_LONG,
    )
    strategy = _ScriptedStrategy(
        strategy_cfg.name,
        "SPY",
        timeframe,
        _EmptyParameters(),
        {bar1.end: [wrong_time_signal]},
    )
    feed = _ListDataFeed([bar1])
    engine = EventDrivenEngine(feed, (strategy,), gateway)

    with patch.object(gateway, "route") as mock_route:
        with pytest.raises(SignalSourceMismatchError):
            engine.run()
        mock_route.assert_not_called()


def test_run_rejects_a_signal_whose_strategy_id_does_not_match_the_dispatching_strategy(tmp_path):
    strategy_cfg, timeframe = _spy_strategy_config_and_timeframe()
    _service, _handler, gateway = _build_env(tmp_path, "badstratid", strategy_cfg.name)
    bar1 = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    wrong_id_signal = _spy_signal(
        "someone-else", "SPY", timeframe, EVALUATED_AT, SignalAction.ENTER_LONG
    )
    strategy = _ScriptedStrategy(
        strategy_cfg.name,
        "SPY",
        timeframe,
        _EmptyParameters(),
        {bar1.end: [wrong_id_signal]},
    )
    feed = _ListDataFeed([bar1])
    engine = EventDrivenEngine(feed, (strategy,), gateway)

    with patch.object(gateway, "route") as mock_route:
        with pytest.raises(SignalSourceMismatchError):
            engine.run()
        mock_route.assert_not_called()


# ---------------------------------------------------------------------------
# Symbol/timeframe routing
# ---------------------------------------------------------------------------


def test_run_routes_bars_only_to_the_matching_symbol_timeframe_strategy(tmp_path):
    strategy_cfg, timeframe = _spy_strategy_config_and_timeframe()
    _service, _handler, gateway = _build_env(tmp_path, "routing", strategy_cfg.name)
    other_timeframe = Timeframe(
        amount=30, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN
    )
    assert other_timeframe != timeframe

    spy_5m_strategy = _ScriptedStrategy("spy-5m", "SPY", timeframe, _EmptyParameters(), {})
    qqq_strategy = _ScriptedStrategy("qqq-same-tf", "QQQ", timeframe, _EmptyParameters(), {})
    spy_other_tf_strategy = _ScriptedStrategy(
        "spy-other-tf", "SPY", other_timeframe, _EmptyParameters(), {}
    )

    # SimulatedExecutionHandler tracks its own bar clock per *symbol* only
    # (not per (symbol, timeframe)) -- two SPY bars of different timeframes
    # must still carry strictly increasing `end` values when fed through the
    # one shared gateway/handler, exactly like two same-timeframe SPY bars
    # would. QQQ's own end values are independent and may freely tie with
    # SPY's.
    step = timeframe.nominal_duration
    spy_bar_1 = _spy_bar(
        symbol="SPY",
        timeframe=timeframe,
        start=EVALUATED_AT - step,
        end=EVALUATED_AT,
        price=100.0,
    )
    spy_bar_2 = _spy_bar(
        symbol="SPY",
        timeframe=timeframe,
        start=EVALUATED_AT,
        end=EVALUATED_AT + step,
        price=100.0,
    )
    qqq_bar_1 = _spy_bar(
        symbol="QQQ",
        timeframe=timeframe,
        start=EVALUATED_AT - step,
        end=EVALUATED_AT,
        price=200.0,
    )
    qqq_bar_2 = _spy_bar(
        symbol="QQQ",
        timeframe=timeframe,
        start=EVALUATED_AT,
        end=EVALUATED_AT + step,
        price=200.0,
    )
    other_tf_start = EVALUATED_AT + (2 * step)
    spy_other_tf_bar_1 = _spy_bar(
        symbol="SPY",
        timeframe=other_timeframe,
        start=other_tf_start,
        end=other_tf_start + other_timeframe.nominal_duration,
        price=100.0,
    )
    spy_other_tf_bar_2 = _spy_bar(
        symbol="SPY",
        timeframe=other_timeframe,
        start=spy_other_tf_bar_1.end,
        end=spy_other_tf_bar_1.end + other_timeframe.nominal_duration,
        price=100.0,
    )

    # Manually pre-merged into one (end, symbol, timeframe)-ordered stream --
    # never the real MergedDataFeed here (see _ListDataFeed's own docstring
    # for why) -- Task 1's own test_feed.py already proves merge-ordering
    # correctness; this test proves only symbol/timeframe routing.
    merged_bars = sorted(
        [
            spy_bar_1,
            spy_bar_2,
            qqq_bar_1,
            qqq_bar_2,
            spy_other_tf_bar_1,
            spy_other_tf_bar_2,
        ],
        key=lambda bar: (bar.end, bar.symbol, bar.timeframe.unit.value, bar.timeframe.amount),
    )
    feed = _ListDataFeed(merged_bars)
    engine = EventDrivenEngine(
        feed, (spy_5m_strategy, qqq_strategy, spy_other_tf_strategy), gateway
    )

    summary = engine.run()

    assert summary.bars_processed == 6
    assert spy_5m_strategy.bars_seen == [spy_bar_1, spy_bar_2]
    assert qqq_strategy.bars_seen == [qqq_bar_1, qqq_bar_2]
    assert spy_other_tf_strategy.bars_seen == [spy_other_tf_bar_1, spy_other_tf_bar_2]


# ---------------------------------------------------------------------------
# Full round trip: advance-before-dispatch, durable-fill-before-dispatch,
# next-bar fill timing.
# ---------------------------------------------------------------------------


def _build_round_trip_bars(timeframe: Timeframe, entry_limit_price: float):
    entry_bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    fill_start = datetime.now(UTC) + timedelta(days=2)
    fill_end = fill_start + timeframe.nominal_duration
    fill_bar = _spy_bar(
        timeframe=timeframe, start=fill_start, end=fill_end, price=entry_limit_price
    )
    exit_bar_end = fill_end + timeframe.nominal_duration
    exit_bar = _spy_bar(
        timeframe=timeframe, start=fill_end, end=exit_bar_end, price=entry_limit_price
    )
    return entry_bar, fill_bar, exit_bar


def _run_round_trip(tmp_path, db_name, strategy_cfg, timeframe, bars):
    entry_bar, fill_bar, exit_bar = bars
    enter_signal = _spy_signal(
        strategy_cfg.name, "SPY", timeframe, entry_bar.end, SignalAction.ENTER_LONG
    )
    exit_signal = _spy_signal(
        strategy_cfg.name, "SPY", timeframe, exit_bar.end, SignalAction.EXIT_LONG
    )
    strategy = _ScriptedStrategy(
        strategy_cfg.name,
        "SPY",
        timeframe,
        _EmptyParameters(),
        {entry_bar.end: [enter_signal], exit_bar.end: [exit_signal]},
    )
    _service, handler, gateway = _build_env(tmp_path, db_name, strategy_cfg.name)
    feed = _ListDataFeed([entry_bar, fill_bar, exit_bar])
    engine = EventDrivenEngine(feed, (strategy,), gateway)
    summary = engine.run()
    return summary, handler


def test_engine_full_round_trip_advance_before_dispatch_and_next_bar_fill_timing(tmp_path):
    strategy_cfg, timeframe = _spy_strategy_config_and_timeframe()
    entry_limit_price = _discover_entry_limit_price(tmp_path, strategy_cfg.name, timeframe)
    bars = _build_round_trip_bars(timeframe, entry_limit_price)
    entry_bar, fill_bar, exit_bar = bars

    summary, handler = _run_round_trip(tmp_path, "roundtrip", strategy_cfg, timeframe, bars)

    assert isinstance(summary, EngineRunSummary)
    assert summary.bars_processed == 3

    advance_events = [event for event in summary.events if event.kind == "advance"]
    route_events = [event for event in summary.events if event.kind == "route"]
    assert [event.bar_end for event in advance_events] == [
        entry_bar.end,
        fill_bar.end,
        exit_bar.end,
    ]
    # Next-bar fill timing: nothing fills on the same bar an order is
    # submitted -- entry_bar's own advance() (which runs *before* the
    # ENTER_LONG signal is even routed) sees nothing; the fill only
    # appears starting with the very next bar's advance().
    assert advance_events[0].advance_receipt.lifecycle_receipt is None
    assert advance_events[1].advance_receipt.lifecycle_receipt is not None
    # exit_bar's own advance() (protective stop untouched at this price)
    # reports no change of its own -- the exit itself happens via route().
    assert advance_events[2].advance_receipt.lifecycle_receipt is None

    assert [event.route_receipt.outcome for event in route_events] == [
        "ADMITTED",
        "HANDOFF_CONFIRMED",
    ]

    # Advance-before-dispatch, per bar: within entry_bar's own events, the
    # advance() event strictly precedes the route() event.
    entry_bar_events = [event for event in summary.events if event.bar_end == entry_bar.end]
    assert [event.kind for event in entry_bar_events] == ["advance", "route"]
    exit_bar_events = [event for event in summary.events if event.bar_end == exit_bar.end]
    assert [event.kind for event in exit_bar_events] == ["advance", "route"]

    # Durable fill acknowledgement before strategy dispatch: exit_bar's own
    # EXIT_LONG route() only succeeds with HANDOFF_CONFIRMED (a real live
    # protective-stop target found and replaced) because fill_bar's advance()
    # already durably materialized that protective stop *before* exit_bar was
    # ever dispatched to the strategy -- if the fill/materialization had not
    # already landed, this route() call would have failed closed instead
    # (ProtectiveExitHandoffStateError / no live target), not returned
    # HANDOFF_CONFIRMED.
    assert handler.list_open_orders() != []  # the replacement MARKET sell, still open
    sequence_numbers = [event.sequence for event in summary.events]
    assert sequence_numbers == sorted(sequence_numbers)
    assert len(set(sequence_numbers)) == len(sequence_numbers)


def test_two_gateway_handler_compositions_produce_identical_ordering(tmp_path):
    strategy_cfg, timeframe = _spy_strategy_config_and_timeframe()
    entry_limit_price = _discover_entry_limit_price(tmp_path, strategy_cfg.name, timeframe)
    bars = _build_round_trip_bars(timeframe, entry_limit_price)

    summary_a, _handler_a = _run_round_trip(
        tmp_path, "composition-a", strategy_cfg, timeframe, bars
    )
    summary_b, _handler_b = _run_round_trip(
        tmp_path, "composition-b", strategy_cfg, timeframe, bars
    )

    def _trace(summary: EngineRunSummary):
        return [
            (
                event.kind,
                event.bar_end,
                event.symbol,
                event.strategy_id,
                event.route_receipt.outcome if event.route_receipt is not None else None,
                event.route_receipt.signal_action if event.route_receipt is not None else None,
            )
            for event in summary.events
        ]

    assert summary_a.bars_processed == summary_b.bars_processed == 3
    assert _trace(summary_a) == _trace(summary_b)


# ---------------------------------------------------------------------------
# Idempotent exhaustion
# ---------------------------------------------------------------------------


def test_run_called_again_after_exhaustion_is_a_safe_deterministic_no_op(tmp_path):
    strategy_cfg, timeframe = _spy_strategy_config_and_timeframe()
    _service, _handler, gateway = _build_env(tmp_path, "idem", strategy_cfg.name)
    bar1 = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    bar2 = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT,
        end=EVALUATED_AT + timeframe.nominal_duration,
        price=100.0,
    )
    strategy = _ScriptedStrategy(strategy_cfg.name, "SPY", timeframe, _EmptyParameters(), {})
    feed = _ListDataFeed([bar1, bar2])
    engine = EventDrivenEngine(feed, (strategy,), gateway)

    first_summary = engine.run()
    assert first_summary.bars_processed == 2
    assert feed.call_count == 3  # bar1, bar2, then the exhausting None
    assert strategy.bars_seen == [bar1, bar2]

    second_summary = engine.run()

    assert second_summary == first_summary
    assert feed.call_count == 4  # exactly one more (exhausted) pull, never a bar re-pulled
    assert strategy.bars_seen == [bar1, bar2]  # never dispatched again


# ---------------------------------------------------------------------------
# Fail-closed crash test: no later event runs after a real admission/
# accounting error (never a sanctioned REJECTED/ALREADY_RESOLVED outcome).
# ---------------------------------------------------------------------------


def test_run_stops_immediately_after_an_advance_accounting_error_and_never_runs_a_later_event(
    tmp_path,
):
    strategy_cfg, timeframe = _spy_strategy_config_and_timeframe()
    entry_limit_price = _discover_entry_limit_price(tmp_path, strategy_cfg.name, timeframe)
    _service, _handler, gateway = _build_env(tmp_path, "crash", strategy_cfg.name)

    entry_bar, fill_bar, later_bar = _build_round_trip_bars(timeframe, entry_limit_price)
    enter_signal = _spy_signal(
        strategy_cfg.name, "SPY", timeframe, entry_bar.end, SignalAction.ENTER_LONG
    )
    later_signal = _spy_signal(
        strategy_cfg.name, "SPY", timeframe, later_bar.end, SignalAction.EXIT_LONG
    )
    strategy = _ScriptedStrategy(
        strategy_cfg.name,
        "SPY",
        timeframe,
        _EmptyParameters(),
        {entry_bar.end: [enter_signal], later_bar.end: [later_signal]},
    )
    feed = _ListDataFeed([entry_bar, fill_bar, later_bar])
    engine = EventDrivenEngine(feed, (strategy,), gateway)

    with patch.object(
        ExecutionLifecycleStore, "ingest_execution_batch", side_effect=RuntimeError("boom")
    ):
        with pytest.raises(RuntimeError):
            engine.run()

    # fill_bar is the first bar whose advance() actually has a changed order
    # to ingest (the just-admitted parent order fills there) -- that is
    # exactly where the injected failure fires, so later_bar must never have
    # been pulled from the feed or dispatched to the strategy at all, and
    # entry_bar's own admission (a real, already-committed ADMITTED outcome,
    # not part of the failing batch) must not be un-done or re-attempted.
    assert strategy.bars_seen == [entry_bar]
    assert feed.call_count == 2  # entry_bar, fill_bar -- later_bar never pulled
    assert "SPY" in gateway._pending_batches  # noqa: SLF001 - proves the failed batch was captured


def test_run_stops_after_an_advance_error_never_returns_a_summary(tmp_path):
    """A crash mid-run must never produce a partial/incomplete
    `EngineRunSummary` -- `run()` only ever returns a summary after its own
    loop completes cleanly."""
    strategy_cfg, timeframe = _spy_strategy_config_and_timeframe()
    entry_limit_price = _discover_entry_limit_price(tmp_path, strategy_cfg.name, timeframe)
    _service, _handler, gateway = _build_env(tmp_path, "crash2", strategy_cfg.name)
    entry_bar, fill_bar, _later_bar = _build_round_trip_bars(timeframe, entry_limit_price)
    enter_signal = _spy_signal(
        strategy_cfg.name, "SPY", timeframe, entry_bar.end, SignalAction.ENTER_LONG
    )
    strategy = _ScriptedStrategy(
        strategy_cfg.name, "SPY", timeframe, _EmptyParameters(), {entry_bar.end: [enter_signal]}
    )
    feed = _ListDataFeed([entry_bar, fill_bar])
    engine = EventDrivenEngine(feed, (strategy,), gateway)

    with patch.object(
        ExecutionLifecycleStore, "ingest_execution_batch", side_effect=RuntimeError("boom")
    ):
        try:
            result = engine.run()
        except RuntimeError:
            result = "raised"

    assert result == "raised"
