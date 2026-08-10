"""Phase 5 integration test — proves the done-when criterion: a
registered dummy strategy, built from typed configuration through the
real registry, receives bars through DataFeed, and emits Signals only
after the reconciliation startup gate succeeds.

Every piece is reused exactly as built in earlier Phase 5 steps: Signal
(step 1), Strategy + registry (steps 2-3), DataFeed (step 4),
Reconciler.run_or_raise() (step 5). _run_pipeline() below is a narrowly
scoped test harness matching the one intended usage pattern (gate first,
then drain the feed through the strategy) — not a reusable production
entry point and not a general orchestration engine; that's Phase 8/10's
job, deliberately not started here.
"""

from __future__ import annotations

import importlib
import inspect
import sys
from datetime import UTC, date, datetime, timedelta

import pytest
import yaml

from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.config import MeanReversionParameters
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
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.data.feed import DataFeed, HistoricalDataFeed
from tradebot.execution.journal import OrderJournal
from tradebot.execution.order_manager import OrderManager
from tradebot.execution.reconciliation import (
    Reconciler,
    ReconciliationError,
    ReconciliationFailedError,
)
from tradebot.strategies import base as strategy_base
from tradebot.strategies.base import Strategy, build_strategies_from_config, register_strategy

ONE_MIN_CALENDAR = Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)

_MEAN_REVERSION_PARAMS = {
    "moving_average_period": 20,
    "entry_threshold_sigma": 1.5,
    "exit_target": "mean",
}

_BUILTIN_STRATEGY_MODULES = (
    "tradebot.strategies.mean_reversion",
    "tradebot.strategies.momentum_breakout",
    "tradebot.strategies.trend_following",
)


# --- Dummy strategy: test-only, never added to src/tradebot/strategies/ ---


class _DummyIntegrationStrategy(Strategy):
    """Emits ENTER_LONG whenever a *full* bar closes above its open —
    an arbitrary toy rule with no relation to any SPEC.md strategy, that
    exists only to exercise the Phase 5 framework end to end. Not
    production trading logic.

    Illustrates PROJECT.md §10 Option B directly: full_bars_seen is the
    simplest possible stand-in for "indicator state" (Phase 6 builds the
    real EMA/ATR). A partial bar is still delivered to on_bar() —
    recorded in bars_seen and partial_bars_seen for visibility — but
    never contributes to full_bars_seen or to a signal decision.
    """

    def __init__(self, strategy_id, symbol, timeframe, parameters):
        super().__init__(strategy_id, symbol, timeframe, parameters)
        self.bars_seen: list[Bar] = []
        self.full_bars_seen = 0
        self.partial_bars_seen = 0

    def on_bar(self, bar: Bar) -> list[Signal]:
        self.bars_seen.append(bar)
        if bar.is_partial:
            self.partial_bars_seen += 1
            return []
        self.full_bars_seen += 1
        if bar.close <= bar.open:
            return []
        return [
            Signal(
                strategy_id=self.strategy_id,
                symbol=self.symbol,
                timeframe=self.timeframe,
                action=SignalAction.ENTER_LONG,
                decision_time=bar.end,
                reason="dummy: close > open",
            )
        ]


@pytest.fixture
def clean_registry():
    """Isolates registry mutations to one test — see
    tests/test_strategy_base.py's identical fixture and rationale. Starts
    from an empty registry (not the live one) so a dummy registered under
    a real strategy_type string (e.g. "mean_reversion") never collides
    with an actual production strategy module registered at import time."""
    original_registry = dict(strategy_base._STRATEGY_REGISTRY)
    original_modules = {name: sys.modules.get(name) for name in _BUILTIN_STRATEGY_MODULES}
    for name in _BUILTIN_STRATEGY_MODULES:
        importlib.import_module(name)
    strategy_base._STRATEGY_REGISTRY.clear()
    yield strategy_base._STRATEGY_REGISTRY
    strategy_base._STRATEGY_REGISTRY.clear()
    strategy_base._STRATEGY_REGISTRY.update(original_registry)
    for name in _BUILTIN_STRATEGY_MODULES:
        sys.modules.pop(name, None)
        if original_modules[name] is not None:
            sys.modules[name] = original_modules[name]


# --- Fake broker (mirrors tests/test_reconciliation.py's _FakeBroker,
# redefined locally rather than cross-imported, matching this codebase's
# established test convention) ---


class _FakeBroker(BrokerInterface):
    def __init__(self):
        self._orders: dict[str, Order] = {}
        self._positions: dict[str, Position] = {}
        self.submit_calls: list[Order] = []
        self.cancel_calls: list[str] = []
        self.raise_on_read: Exception | None = None

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:  # pragma: no cover - unused
        raise NotImplementedError

    def get_positions(self) -> list[Position]:
        if self.raise_on_read is not None:
            raise self.raise_on_read
        return list(self._positions.values())

    def submit_order(self, order: Order) -> Order:
        self.submit_calls.append(order)
        raise AssertionError("must never submit orders")

    def cancel_order(self, client_order_id: str) -> Order:
        self.cancel_calls.append(client_order_id)
        raise AssertionError("must never cancel orders")

    def get_order(self, client_order_id: str) -> Order | None:
        if self.raise_on_read is not None:
            raise self.raise_on_read
        return self._orders.get(client_order_id)

    def list_open_orders(self) -> list[Order]:
        if self.raise_on_read is not None:
            raise self.raise_on_read
        return [o for o in self._orders.values() if not o.status.is_terminal]

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError

    def set_order(self, order: Order) -> None:
        self._orders[order.client_order_id] = order


def _order(**overrides) -> Order:
    defaults = dict(
        client_order_id="tb-abc123",
        symbol="BTC/USD",
        side=OrderSide.BUY,
        quantity=1.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.GTC,
        status=OrderStatus.SUBMITTED,
        broker_order_id="broker-1",
    )
    defaults.update(overrides)
    return Order(**defaults)


def _journal_order(journal, order, strategy_id="dummy_integration_strategy", canonical="c"):
    journal.record_order(order, canonical_identity=canonical, strategy_id=strategy_id)


def _setup_reconciler(tmp_path):
    broker = _FakeBroker()
    journal = OrderJournal(db_path=tmp_path / "journal.sqlite3")
    order_manager = OrderManager(broker=broker, journal=journal)
    reconciler = Reconciler(broker=broker, journal=journal, order_manager=order_manager)
    return reconciler, broker, journal


# --- Fake historical client (mirrors tests/test_data_feed.py's) ---


class _FakeHistoricalClient:
    def __init__(self, raw_bars: list[Bar]):
        self._raw_bars = raw_bars

    def fetch_raw_bars(self, symbol, market_type, start, end, calendar=None):
        return self._raw_bars


def _raw_bar(start: datetime, open_: float, close: float) -> Bar:
    return Bar(
        symbol="BTC/USD",
        timeframe=ONE_MIN_CALENDAR,
        start=start,
        end=start + timedelta(minutes=1),
        open=open_,
        high=max(open_, close) + 1,
        low=min(open_, close) - 1,
        close=close,
        volume=10.0,
    )


class _CountingHistoricalDataFeed(HistoricalDataFeed):
    """Subclasses the real HistoricalDataFeed (reuse, not reimplementation)
    purely to add an observable next_bar() call counter for the gating
    tests below."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.next_bar_calls = 0

    def next_bar(self) -> Bar | None:
        self.next_bar_calls += 1
        return super().next_bar()


def _feed(raw_bars: list[Bar]) -> _CountingHistoricalDataFeed:
    client = _FakeHistoricalClient(raw_bars)
    return _CountingHistoricalDataFeed(
        symbol="BTC/USD",
        market_type="crypto",
        timeframe=ONE_MIN_CALENDAR,
        historical_client=client,
        start=date(2026, 6, 15),
        end=date(2026, 6, 15),
    )


# --- Config directory (mirrors tests/test_strategy_base.py's) ---


def _write_config_dir(tmp_path):
    (tmp_path / "settings.yaml").write_text(
        yaml.safe_dump(
            {
                "environment": "paper",
                "timezone": "UTC",
                "symbols": [{"symbol": "BTC/USD", "market_type": "crypto"}],
                "data": {"provider": "alpaca", "feed_tier": "iex"},
                "logging": {"level": "INFO", "format": "json"},
                "execution": {"crypto_protective_stop_limit_buffer_bps": 50},
            }
        ),
        encoding="utf-8",
    )
    strategies_dir = tmp_path / "strategies"
    strategies_dir.mkdir()
    (strategies_dir / "dummy.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "dummy_integration_strategy",
                "symbol": "BTC/USD",
                "strategy_type": "mean_reversion",
                "timeframe": "1min",
                "enabled": True,
                "parameters": _MEAN_REVERSION_PARAMS,
            }
        ),
        encoding="utf-8",
    )
    return tmp_path


def _build_dummy_strategy(tmp_path) -> _DummyIntegrationStrategy:
    register_strategy("mean_reversion")(_DummyIntegrationStrategy)
    config_dir = _write_config_dir(tmp_path)
    strategies = build_strategies_from_config(config_dir)
    assert len(strategies) == 1
    return strategies[0]


# --- The harness: the one intended usage pattern, nothing more ---


def _run_pipeline(reconciler: Reconciler, feed: DataFeed, strategy: Strategy) -> list[Signal]:
    reconciler.run_or_raise()
    signals: list[Signal] = []
    while (bar := feed.next_bar()) is not None:
        signals.extend(strategy.on_bar(bar))
    return signals


# --- Construction through the real registry + typed config ---


def test_dummy_strategy_is_built_from_configuration_via_real_registry(tmp_path, clean_registry):
    strategy = _build_dummy_strategy(tmp_path)

    assert isinstance(strategy, _DummyIntegrationStrategy)
    assert strategy.strategy_id == "dummy_integration_strategy"
    assert strategy.symbol == "BTC/USD"
    assert strategy.timeframe == ONE_MIN_CALENDAR


def test_dummy_strategy_parameters_are_the_typed_model_not_a_dict(tmp_path, clean_registry):
    strategy = _build_dummy_strategy(tmp_path)

    assert isinstance(strategy.parameters, MeanReversionParameters)
    assert not isinstance(strategy.parameters, dict)
    assert strategy.parameters.moving_average_period == 20
    assert strategy.parameters.entry_threshold_sigma == 1.5


# --- Gate blocks everything downstream ---


def test_discrepancy_prevents_all_feed_and_strategy_activity(tmp_path, clean_registry):
    strategy = _build_dummy_strategy(tmp_path)
    reconciler, broker, journal = _setup_reconciler(tmp_path)
    _journal_order(journal, _order(status=OrderStatus.SUBMITTED))
    # Broker has no record at all -> ORDER_MISSING_AT_BROKER.
    feed = _feed([_raw_bar(datetime(2026, 6, 15, 10, 0, tzinfo=UTC), 1.0, 2.0)])

    with pytest.raises(ReconciliationFailedError):
        _run_pipeline(reconciler, feed, strategy)

    assert feed.next_bar_calls == 0
    assert strategy.bars_seen == []
    assert strategy.full_bars_seen == 0


def test_broker_exception_prevents_activity_and_stays_diagnostically_intact(
    tmp_path, clean_registry
):
    strategy = _build_dummy_strategy(tmp_path)
    reconciler, broker, journal = _setup_reconciler(tmp_path)
    broker.raise_on_read = RuntimeError("connection reset")
    feed = _feed([_raw_bar(datetime(2026, 6, 15, 10, 0, tzinfo=UTC), 1.0, 2.0)])

    with pytest.raises(ReconciliationError) as exc_info:
        _run_pipeline(reconciler, feed, strategy)

    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert feed.next_bar_calls == 0
    assert strategy.bars_seen == []


def test_malformed_reconciliation_result_prevents_all_activity(
    tmp_path, clean_registry, monkeypatch
):
    """Integration-level companion to test_reconciliation.py's unit-level
    malformed-result tests: proves the full pipeline, not just
    run_or_raise() in isolation, never lets feed/strategy activity happen
    off the back of a malformed reconciliation result."""
    strategy = _build_dummy_strategy(tmp_path)
    reconciler, broker, journal = _setup_reconciler(tmp_path)
    monkeypatch.setattr(reconciler, "run", lambda: False)
    feed = _feed([_raw_bar(datetime(2026, 6, 15, 10, 0, tzinfo=UTC), 1.0, 2.0)])

    with pytest.raises(ReconciliationError):
        _run_pipeline(reconciler, feed, strategy)

    assert feed.next_bar_calls == 0
    assert strategy.bars_seen == []


# --- Clean gate: bars flow through in order, Signals are valid, feed terminates cleanly ---


def test_bars_reach_strategy_in_order_and_emit_valid_signals_after_gate_passes(
    tmp_path, clean_registry
):
    strategy = _build_dummy_strategy(tmp_path)
    reconciler, broker, journal = _setup_reconciler(tmp_path)  # fully clean state

    raw = [
        _raw_bar(datetime(2026, 6, 15, 10, 0, tzinfo=UTC), open_=1.0, close=2.0),  # up -> signal
        _raw_bar(datetime(2026, 6, 15, 10, 1, tzinfo=UTC), open_=5.0, close=3.0),  # down -> none
        _raw_bar(datetime(2026, 6, 15, 10, 2, tzinfo=UTC), open_=1.0, close=4.0),  # up -> signal
    ]
    feed = _feed(raw)

    signals = _run_pipeline(reconciler, feed, strategy)

    # Deterministic order.
    assert [b.start for b in strategy.bars_seen] == [r.start for r in raw]
    assert strategy.full_bars_seen == 3

    # Valid Signals, only from the "up" bars, correctly attributed.
    assert len(signals) == 2
    assert all(isinstance(s, Signal) for s in signals)
    assert all(s.strategy_id == "dummy_integration_strategy" for s in signals)
    assert all(s.action == SignalAction.ENTER_LONG for s in signals)
    assert [s.decision_time for s in signals] == [raw[0].end, raw[2].end]

    # Immutable.
    with pytest.raises(Exception):
        signals[0].action = SignalAction.EXIT_LONG

    # HistoricalDataFeed exhaustion is clean and idempotent — processing
    # terminated (the while loop above returned) without hanging or
    # raising, and asking again keeps returning None, not resurrecting
    # stale state.
    assert feed.next_bar() is None
    # 3 real bars + the loop's own exhaustion check + this explicit re-check.
    assert feed.next_bar_calls == len(raw) + 2


# --- Isolation: the dummy strategy cannot reach forbidden components ---


def test_dummy_strategy_source_references_nothing_outside_the_allowed_boundary():
    """Direct, targeted proof for this specific class — complements (does
    not replace) the package-wide scan in test_architecture_boundaries.py,
    which never sees this class since it deliberately lives in tests/,
    not src/tradebot/strategies/."""
    source = inspect.getsource(_DummyIntegrationStrategy)
    forbidden = [
        "brokers",
        "execution",
        "portfolio",
        "risk",
        "journal",
        "OrderManager",
        "order_manager",
        "BrokerInterface",
        "Reconciler",
    ]
    offenders = [name for name in forbidden if name in source]
    assert offenders == [], f"Dummy strategy references forbidden concepts: {offenders}"


# --- Partial-session bar policy (PROJECT.md §10 Option B) ---


def test_partial_bars_are_delivered_but_excluded_from_indicator_state():
    """Documents Option B at the architecture level, using the dummy's
    full_bars_seen counter as the simplest possible stand-in for
    "indicator state" — no real indicator framework exists yet (Phase 6),
    and this test does not build one."""
    strategy = _DummyIntegrationStrategy(
        strategy_id="x",
        symbol="BTC/USD",
        timeframe=ONE_MIN_CALENDAR,
        parameters=MeanReversionParameters(**_MEAN_REVERSION_PARAMS),
    )
    full_bar = _raw_bar(datetime(2026, 6, 15, 10, 0, tzinfo=UTC), 1.0, 2.0)
    partial_bar = _raw_bar(datetime(2026, 6, 15, 10, 1, tzinfo=UTC), 3.0, 4.0).model_copy(
        update={"is_partial": True}
    )

    strategy.on_bar(full_bar)
    assert strategy.full_bars_seen == 1
    assert strategy.partial_bars_seen == 0

    strategy.on_bar(partial_bar)
    assert strategy.full_bars_seen == 1  # unchanged — Option B
    assert strategy.partial_bars_seen == 1  # but delivered, visible for logging
    assert strategy.bars_seen == [full_bar, partial_bar]
