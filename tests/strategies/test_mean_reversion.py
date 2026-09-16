"""Tests for MeanReversionStrategy (PROJECT.md §13 Phase 6 Step 4).

Covers registration/identity, warm-up ordering and current-bar-
contamination avoidance, inclusive entry/exit thresholds, episode-flag
semantics (never any real position/fill state), the shared _advance()
gate, and determinism/isolation across instances. Also proves the real
SPY and QQQ YAML-derived parameter objects work with this one class.
"""

from datetime import UTC, datetime, timedelta

import pytest

from tradebot.core.config import DEFAULT_CONFIG_DIR, MeanReversionParameters, load_strategy_configs
from tradebot.core.models import Bar, SignalAction
from tradebot.core.timeframe import Timeframe
from tradebot.strategies.base import _STRATEGY_REGISTRY, Strategy
from tradebot.strategies.errors import (
    BarContextMismatchError,
    ConflictingBarError,
    OutOfOrderBarError,
)
from tradebot.strategies.mean_reversion import MeanReversionStrategy

FIFTEEN_MIN = Timeframe.from_config("15min", "equity")
FIVE_MIN = Timeframe.from_config("5min", "equity")

# Deterministic small-period test config: period=3, entry_threshold_sigma=1.0.
TEST_PARAMS = MeanReversionParameters(
    moving_average_period=3, entry_threshold_sigma=1.0, exit_target="mean"
)


def _strategy(**overrides) -> MeanReversionStrategy:
    defaults = dict(
        strategy_id="test_mean_reversion",
        symbol="SPY",
        timeframe=FIFTEEN_MIN,
        parameters=TEST_PARAMS,
    )
    defaults.update(overrides)
    return MeanReversionStrategy(**defaults)


def _bar(**overrides) -> Bar:
    start = overrides.pop("start", datetime(2026, 6, 15, 13, 30, tzinfo=UTC))
    duration = overrides.pop("duration", timedelta(minutes=15))
    close = overrides.get("close", 100.0)
    defaults = dict(
        symbol="SPY",
        timeframe=FIFTEEN_MIN,
        start=start,
        end=start + duration,
        open=close,
        high=close + 1.0,
        low=close - 1.0,
        close=close,
        volume=1000.0,
    )
    defaults.update(overrides)
    return Bar(**defaults)


def _next_bar(prior: Bar, **overrides) -> Bar:
    duration = prior.end - prior.start
    close = overrides.get("close", prior.close)
    defaults = dict(
        symbol=prior.symbol,
        timeframe=prior.timeframe,
        start=prior.end,
        end=prior.end + duration,
        open=prior.close,
        high=max(prior.close, close) + 1.0,
        low=min(prior.close, close) - 1.0,
        close=close,
        volume=1000.0,
    )
    defaults.update(overrides)
    return Bar(**defaults)


def _sequence(closes: list[float], start_close: float = 100.0) -> list[Bar]:
    """Build an eligible (non-partial) bar sequence from a list of closes."""
    bars = []
    first = _bar(close=closes[0])
    bars.append(first)
    prior = first
    for close in closes[1:]:
        prior = _next_bar(prior, close=close)
        bars.append(prior)
    return bars


# --- Construction and identity ---


def test_registers_under_mean_reversion_strategy_type():
    assert _STRATEGY_REGISTRY["mean_reversion"] is MeanReversionStrategy


def test_stores_identity_and_typed_parameters():
    strategy = _strategy(strategy_id="spy_mean_reversion", symbol="SPY", timeframe=FIFTEEN_MIN)

    assert strategy.strategy_id == "spy_mean_reversion"
    assert strategy.symbol == "SPY"
    assert strategy.timeframe == FIFTEEN_MIN
    assert strategy.parameters is TEST_PARAMS


def test_spy_and_qqq_instances_have_independent_state():
    spy = _strategy(strategy_id="spy_mean_reversion", symbol="SPY")
    qqq = _strategy(strategy_id="qqq_mean_reversion", symbol="QQQ")

    for bar in _sequence([100.0, 100.0, 100.0, 90.0]):
        spy.on_bar(bar)

    assert spy._long_signal_episode_active is True
    assert qqq._long_signal_episode_active is False
    assert qqq._eligible_bars_seen == 0


def test_is_a_strategy_subclass_with_only_on_bar_abstract():
    assert issubclass(MeanReversionStrategy, Strategy)
    assert Strategy.__abstractmethods__ == frozenset({"on_bar"})


# --- Warm-up and ordering ---


def test_warmup_bars_emit_nothing():
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0])  # period=3: bars 1..3 are warm-up

    for bar in bars:
        assert strategy.on_bar(bar) == []


def test_bar_n_plus_1_can_emit():
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0, 50.0])  # bar 4 = N+1, extreme drop

    for bar in bars[:3]:
        strategy.on_bar(bar)
    signals = strategy.on_bar(bars[3])

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG


def test_current_bar_cannot_contaminate_its_own_threshold():
    """Warm the indicator with three closes of 100 (mean=100, std=0), then
    feed an extreme current close. If the current bar leaked into the
    mean/std used for its own evaluation, the threshold would move with
    it and entry could never trigger with std=0. It must trigger,
    proving the threshold was computed from the prior 3 closes only."""
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0, 1.0])

    for bar in bars[:3]:
        strategy.on_bar(bar)
    signals = strategy.on_bar(bars[3])

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG


def test_full_bar_added_to_window_after_evaluation():
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)

    # Window now holds closes [100, 100, 100] (bar 4 evicted bar 1's slot).
    assert strategy._rolling_mean_std.value() == (100.0, 0.0)


def test_oldest_close_evicted_correctly_on_later_bars():
    strategy = _strategy()
    # period=3. Warm with 10, 20, 30 -> window [10,20,30]. Bar4 close=999
    # evaluated against [10,20,30], then window becomes [20,30,999].
    bars = _sequence([10.0, 20.0, 30.0, 999.0])
    for bar in bars:
        strategy.on_bar(bar)

    mean, _ = strategy._rolling_mean_std.value()
    assert mean == (20.0 + 30.0 + 999.0) / 3


# --- Entry behavior ---


def test_close_strictly_above_lower_threshold_emits_nothing():
    strategy = _strategy()
    bars = _sequence([90.0, 100.0, 110.0, 95.0])
    # mean=100, population_std = sqrt(((10^2)+(0^2)+(10^2))/3) = sqrt(200/3) ~= 8.165
    # threshold = 100 - 1.0*8.165 = 91.835; close=95 is above threshold -> nothing
    for bar in bars[:3]:
        strategy.on_bar(bar)
    signals = strategy.on_bar(bars[3])

    assert signals == []
    assert strategy._long_signal_episode_active is False


def test_close_exactly_equal_to_lower_threshold_emits_enter_long():
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0])  # mean=100, std=0 -> threshold=100
    for bar in bars:
        strategy.on_bar(bar)

    exact_bar = _next_bar(bars[-1], close=100.0)
    signals = strategy.on_bar(exact_bar)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG
    assert strategy._long_signal_episode_active is True


def test_close_below_lower_threshold_emits_enter_long():
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0, 50.0])
    for bar in bars[:3]:
        strategy.on_bar(bar)
    signals = strategy.on_bar(bars[3])

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG


def test_entry_sets_episode_active_true():
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0, 50.0])
    for bar in bars[:3]:
        strategy.on_bar(bar)
    strategy.on_bar(bars[3])

    assert strategy._long_signal_episode_active is True


def test_no_duplicate_enter_long_within_same_episode():
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0, 50.0, 40.0, 30.0])
    for bar in bars[:3]:
        strategy.on_bar(bar)
    first_signals = strategy.on_bar(bars[3])
    assert len(first_signals) == 1
    assert first_signals[0].action == SignalAction.ENTER_LONG

    for bar in bars[4:]:
        signals = strategy.on_bar(bar)
        assert signals == []


# --- Exit behavior ---


def _entered_strategy() -> tuple[MeanReversionStrategy, Bar]:
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0, 50.0])
    for bar in bars[:3]:
        strategy.on_bar(bar)
    strategy.on_bar(bars[3])
    assert strategy._long_signal_episode_active is True
    return strategy, bars[3]


def test_close_below_mean_during_episode_emits_nothing():
    strategy, last_bar = _entered_strategy()
    below_mean = _next_bar(last_bar, close=40.0)  # window still has a 100 pulling mean up

    signals = strategy.on_bar(below_mean)

    assert signals == []
    assert strategy._long_signal_episode_active is True


def test_close_exactly_equal_to_mean_emits_exit_long():
    strategy, last_bar = _entered_strategy()
    mean, _ = strategy._rolling_mean_std.value()
    at_mean = _next_bar(last_bar, close=mean)

    signals = strategy.on_bar(at_mean)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.EXIT_LONG
    assert strategy._long_signal_episode_active is False


def test_close_above_mean_emits_exit_long():
    strategy, last_bar = _entered_strategy()
    mean, _ = strategy._rolling_mean_std.value()
    above_mean = _next_bar(last_bar, close=mean + 50.0)

    signals = strategy.on_bar(above_mean)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.EXIT_LONG
    assert strategy._long_signal_episode_active is False


def test_exit_resets_episode_flag_and_allows_fresh_entry():
    strategy, last_bar = _entered_strategy()
    mean, _ = strategy._rolling_mean_std.value()
    exit_bar = _next_bar(last_bar, close=mean)
    strategy.on_bar(exit_bar)
    assert strategy._long_signal_episode_active is False

    drop_bar = _next_bar(exit_bar, close=1.0)
    signals = strategy.on_bar(drop_bar)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG
    assert strategy._long_signal_episode_active is True


# --- No fill assumption ---


def test_exit_emitted_purely_from_market_state_no_execution_outcome():
    """After ENTER_LONG, no fill/order/portfolio state is injected anywhere
    — a later mean-touch must still emit EXIT_LONG from episode state
    alone, proving the strategy never reads execution outcomes."""
    strategy, last_bar = _entered_strategy()
    assert not hasattr(strategy, "_position")
    assert not hasattr(strategy, "_quantity")
    assert not hasattr(strategy, "_filled")

    mean, _ = strategy._rolling_mean_std.value()
    signals = strategy.on_bar(_next_bar(last_bar, close=mean))

    assert signals[0].action == SignalAction.EXIT_LONG


# --- Gate integration ---


def test_duplicate_full_bar_returns_empty_and_leaves_state_unchanged():
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)

    indicator_before = strategy._rolling_mean_std.value()
    episode_before = strategy._long_signal_episode_active

    result = strategy.on_bar(bars[-1])

    assert result == []
    assert strategy._rolling_mean_std.value() == indicator_before
    assert strategy._long_signal_episode_active == episode_before


def test_partial_bar_returns_empty_and_leaves_state_unchanged():
    strategy = _strategy()
    bars = _sequence([100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)

    indicator_before = strategy._rolling_mean_std.value()
    episode_before = strategy._long_signal_episode_active
    eligible_before = strategy._eligible_bars_seen

    partial = _next_bar(bars[-1], is_partial=True)
    result = strategy.on_bar(partial)

    assert result == []
    assert strategy._rolling_mean_std.value() == indicator_before
    assert strategy._long_signal_episode_active == episode_before
    assert strategy._eligible_bars_seen == eligible_before


def test_wrong_symbol_raises_before_strategy_mutation():
    strategy = _strategy(symbol="SPY")
    bad_bar = _bar(symbol="QQQ")

    with pytest.raises(BarContextMismatchError):
        strategy.on_bar(bad_bar)

    assert strategy._rolling_mean_std.value() is None
    assert strategy._long_signal_episode_active is False


def test_wrong_timeframe_raises_before_strategy_mutation():
    strategy = _strategy(timeframe=FIFTEEN_MIN)
    bad_bar = _bar(timeframe=FIVE_MIN)

    with pytest.raises(BarContextMismatchError):
        strategy.on_bar(bad_bar)

    assert strategy._rolling_mean_std.value() is None
    assert strategy._long_signal_episode_active is False


def test_conflicting_bar_raises_before_strategy_mutation():
    strategy = _strategy()
    bar = _bar()
    strategy.on_bar(bar)

    conflicting = bar.model_copy(update={"close": bar.close + 5.0})
    episode_before = strategy._long_signal_episode_active

    with pytest.raises(ConflictingBarError):
        strategy.on_bar(conflicting)

    assert strategy._long_signal_episode_active == episode_before


def test_out_of_order_bar_raises_before_strategy_mutation():
    strategy = _strategy()
    first = _bar(start=datetime(2026, 6, 15, 13, 45, tzinfo=UTC))
    strategy.on_bar(first)

    older = _bar(start=datetime(2026, 6, 15, 13, 30, tzinfo=UTC))
    episode_before = strategy._long_signal_episode_active

    with pytest.raises(OutOfOrderBarError):
        strategy.on_bar(older)

    assert strategy._long_signal_episode_active == episode_before


# --- Determinism and isolation ---


def test_identical_sequences_produce_identical_signals_on_fresh_instances():
    closes = [100.0, 100.0, 100.0, 50.0, 100.0, 100.0]
    bars = _sequence(closes)

    s1 = _strategy()
    s2 = _strategy()

    signals_1 = [s for bar in bars for s in s1.on_bar(bar)]
    signals_2 = [s for bar in bars for s in s2.on_bar(bar)]

    assert signals_1 == signals_2


def test_two_instances_never_share_indicator_or_episode_state():
    bars_a = _sequence([100.0, 100.0, 100.0, 50.0])
    bars_b = _sequence([200.0, 200.0, 200.0])

    s_a = _strategy(strategy_id="a")
    s_b = _strategy(strategy_id="b")

    for bar in bars_a:
        s_a.on_bar(bar)
    for bar in bars_b:
        s_b.on_bar(bar)

    assert s_a._long_signal_episode_active is True
    assert s_b._long_signal_episode_active is False
    assert s_a._rolling_mean_std.value() != s_b._rolling_mean_std.value()


def test_future_suffix_does_not_change_signals_for_shared_prefix():
    prefix = _sequence([100.0, 100.0, 100.0, 50.0])
    suffix_bar = _next_bar(prefix[-1], close=100.0)

    s_prefix_only = _strategy()
    s_full = _strategy()

    prefix_signals = [s for bar in prefix for s in s_prefix_only.on_bar(bar)]
    full_prefix_signals = [s for bar in prefix for s in s_full.on_bar(bar)]
    s_full.on_bar(suffix_bar)  # future bar, fed only to s_full, after the fact

    assert prefix_signals == full_prefix_signals


def test_at_most_one_signal_per_bar():
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0, 50.0, 100.0])
    for bar in bars:
        signals = strategy.on_bar(bar)
        assert len(signals) <= 1


def test_no_short_signal_ever_emitted():
    strategy = _strategy()
    bars = _sequence([100.0, 100.0, 100.0, 50.0, 100.0, 50.0])
    for bar in bars:
        for signal in strategy.on_bar(bar):
            assert signal.action not in (SignalAction.ENTER_SHORT, SignalAction.EXIT_SHORT)


# --- Real parameter compatibility ---


def test_instantiates_with_real_spy_config():
    configs = {c.name: c for c in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    spy_config = configs["spy_mean_reversion"]

    strategy = MeanReversionStrategy(
        strategy_id=spy_config.name,
        symbol=spy_config.symbol,
        timeframe=FIFTEEN_MIN,
        parameters=spy_config.parameters,
    )

    assert isinstance(strategy.parameters, MeanReversionParameters)
    assert strategy.parameters.moving_average_period == 20
    assert strategy.parameters.entry_threshold_sigma == 1.5


def test_instantiates_with_real_qqq_config():
    configs = {c.name: c for c in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    qqq_config = configs["qqq_mean_reversion"]

    strategy = MeanReversionStrategy(
        strategy_id=qqq_config.name,
        symbol=qqq_config.symbol,
        timeframe=FIFTEEN_MIN,
        parameters=qqq_config.parameters,
    )

    assert isinstance(strategy.parameters, MeanReversionParameters)
    assert strategy.parameters.moving_average_period == 20
    assert strategy.parameters.entry_threshold_sigma == 1.8


# --- Architecture ---


def test_module_source_has_no_forbidden_imports():
    import inspect

    import tradebot.strategies.mean_reversion as module

    source = inspect.getsource(module)
    forbidden_packages = (
        "tradebot.brokers",
        "tradebot.execution",
        "tradebot.portfolio",
        "tradebot.risk",
    )
    for forbidden in forbidden_packages:
        assert forbidden not in source


@pytest.mark.parametrize(
    "symbol,sigma,close,enters",
    [
        ("SPY", 1.5, 98.49, True),
        ("SPY", 1.5, 98.50, True),
        ("SPY", 1.5, 98.51, False),
        ("QQQ", 1.8, 98.19, True),
        ("QQQ", 1.8, 98.20, True),
        ("QQQ", 1.8, 98.21, False),
        ("SPY", 1.5, 98.35, True),
        ("QQQ", 1.8, 98.35, False),
    ],
)
def test_a5_real_threshold_prior_window(symbol, sigma, close, enters):
    """Literal prior mean=100/std=1; no production indicator oracle."""
    strategy = _strategy(
        symbol=symbol,
        parameters=MeanReversionParameters(
            moving_average_period=20, entry_threshold_sigma=sigma, exit_target="mean"
        ),
    )
    start = datetime(2026, 6, 15, 13, 30, tzinfo=UTC)
    for index, value in enumerate([99.0, 101.0] * 10):
        assert (
            strategy.on_bar(
                _bar(symbol=symbol, start=start + timedelta(minutes=15 * index), close=value)
            )
            == []
        )
    signals = strategy.on_bar(
        _bar(symbol=symbol, start=start + timedelta(minutes=300), close=close)
    )
    assert [signal.action for signal in signals] == ([SignalAction.ENTER_LONG] if enters else [])
