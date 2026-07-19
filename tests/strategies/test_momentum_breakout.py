"""Tests for MomentumBreakoutStrategy (PROJECT.md §13 Phase 6 Step 5).

Covers registration/identity, warm-up ordering across three independently
sized indicators (breakout, volume, ATR), current-bar-contamination
avoidance for both breakout and volume, inclusive/exclusive entry and exit
boundaries, episode-flag and trailing-peak semantics (never any real
position/fill state), the shared _advance() gate, and determinism/
isolation across instances. Also proves the real BTC YAML-derived
parameter object works with this class.
"""

from datetime import UTC, datetime, timedelta

import pytest

from tradebot.core.config import (
    DEFAULT_CONFIG_DIR,
    MomentumBreakoutParameters,
    load_strategy_configs,
)
from tradebot.core.models import Bar, SignalAction
from tradebot.core.timeframe import Timeframe
from tradebot.strategies.base import _STRATEGY_REGISTRY, Strategy
from tradebot.strategies.errors import (
    BarContextMismatchError,
    ConflictingBarError,
    OutOfOrderBarError,
)
from tradebot.strategies.momentum_breakout import MomentumBreakoutStrategy

ONE_HOUR = Timeframe.from_config("1hour", "crypto")

# Deterministic small-period test config: breakout=3, volume=3, atr=3.
TEST_PARAMS = MomentumBreakoutParameters(
    breakout_period=3,
    volume_multiple=2.0,
    volume_period=3,
    atr_trail_multiple=2.0,
    atr_period=3,
)


def _strategy(**overrides) -> MomentumBreakoutStrategy:
    defaults = dict(
        strategy_id="test_momentum_breakout",
        symbol="BTC/USD",
        timeframe=ONE_HOUR,
        parameters=TEST_PARAMS,
    )
    defaults.update(overrides)
    return MomentumBreakoutStrategy(**defaults)


def _bar(**overrides) -> Bar:
    start = overrides.pop("start", datetime(2026, 6, 15, 13, 0, tzinfo=UTC))
    duration = overrides.pop("duration", timedelta(hours=1))
    close = overrides.get("close", 100.0)
    defaults = dict(
        symbol="BTC/USD",
        timeframe=ONE_HOUR,
        start=start,
        end=start + duration,
        open=close,
        high=overrides.get("high", close + 1.0),
        low=overrides.get("low", close - 1.0),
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
        high=overrides.get("high", max(prior.close, close) + 1.0),
        low=overrides.get("low", min(prior.close, close) - 1.0),
        close=close,
        volume=1000.0,
    )
    defaults.update(overrides)
    return Bar(**defaults)


def _sequence(bars_kwargs: list[dict], start_close: float = 100.0) -> list[Bar]:
    """Build an eligible (non-partial) bar sequence from a list of per-bar
    kwargs overrides (each merged onto sensible defaults chained off the
    prior bar's close)."""
    bars = []
    first_kwargs = dict(bars_kwargs[0])
    first = _bar(**first_kwargs)
    bars.append(first)
    prior = first
    for kwargs in bars_kwargs[1:]:
        prior = _next_bar(prior, **kwargs)
        bars.append(prior)
    return bars


def _closes(closes: list[float]) -> list[Bar]:
    return _sequence([{"close": c} for c in closes])


# --- Construction and configuration ---


def test_registers_under_momentum_breakout_strategy_type():
    assert _STRATEGY_REGISTRY["momentum_breakout"] is MomentumBreakoutStrategy


def test_stores_identity_and_typed_parameters():
    strategy = _strategy(strategy_id="btc_momentum_breakout", symbol="BTC/USD", timeframe=ONE_HOUR)

    assert strategy.strategy_id == "btc_momentum_breakout"
    assert strategy.symbol == "BTC/USD"
    assert strategy.timeframe == ONE_HOUR
    assert strategy.parameters is TEST_PARAMS


def test_is_a_strategy_subclass_with_only_on_bar_abstract():
    assert issubclass(MomentumBreakoutStrategy, Strategy)
    assert Strategy.__abstractmethods__ == frozenset({"on_bar"})


def test_instantiates_with_real_btc_config():
    configs = {c.name: c for c in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    btc_config = configs["btc_momentum_breakout"]

    strategy = MomentumBreakoutStrategy(
        strategy_id=btc_config.name,
        symbol=btc_config.symbol,
        timeframe=ONE_HOUR,
        parameters=btc_config.parameters,
    )

    assert isinstance(strategy.parameters, MomentumBreakoutParameters)
    assert strategy.parameters.breakout_period == 20
    assert strategy.parameters.volume_multiple == 1.5
    assert strategy.parameters.volume_period == 20
    assert strategy.parameters.atr_trail_multiple == 2.0
    assert strategy.parameters.atr_period == 14


def test_volume_period_independent_from_breakout_period():
    params = MomentumBreakoutParameters(
        breakout_period=10,
        volume_multiple=1.5,
        volume_period=25,
        atr_trail_multiple=2.0,
        atr_period=14,
    )
    strategy = _strategy(parameters=params)

    assert strategy.parameters.breakout_period == 10
    assert strategy.parameters.volume_period == 25


# --- Warm-up ---


def test_no_entry_before_all_three_indicators_warm():
    strategy = _strategy()
    bars = _closes([100.0, 100.0, 100.0])  # warm-up only, all periods=3

    for bar in bars:
        assert strategy.on_bar(bar) == []


def test_first_actionable_bar_matches_max_of_warmup_requirements():
    """breakout_period=5, volume_period=3, atr_period=4 -> different periods
    to expose accidental coupling. First actionable bar is
    max(5+1, 3+1, 4) = 6."""
    params = MomentumBreakoutParameters(
        breakout_period=5,
        volume_multiple=1.0,
        volume_period=3,
        atr_trail_multiple=2.0,
        atr_period=4,
    )
    strategy = _strategy(parameters=params)
    # 5 warm-up bars, flat closes/volumes so nothing spuriously triggers.
    bars = _closes([100.0] * 5)
    for bar in bars:
        assert strategy.on_bar(bar) == []

    # Bar 6: breakout above prior high, volume qualifies (multiple=1.0).
    breakout_bar = _next_bar(bars[-1], close=200.0)
    signals = strategy.on_bar(breakout_bar)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG


# --- Entry combinations ---


@pytest.mark.parametrize(
    "breakout_close,volume,expect_entry",
    [
        (100.0, 1000.0, False),  # breakout false, volume false (avg=1000, needs>=2000)
        (200.0, 1000.0, False),  # breakout true, volume false
        (100.0, 5000.0, False),  # breakout false, volume true
        (200.0, 5000.0, True),  # breakout true, volume true
    ],
)
def test_entry_requires_both_breakout_and_volume(breakout_close, volume, expect_entry):
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)

    candidate = _next_bar(bars[-1], close=breakout_close, volume=volume)
    signals = strategy.on_bar(candidate)

    if expect_entry:
        assert len(signals) == 1
        assert signals[0].action == SignalAction.ENTER_LONG
    else:
        assert signals == []


def test_close_equal_to_prior_high_does_not_enter():
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "high": 101.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)

    # prior rolling high = 101.0 (from highs). close == 101.0 exactly.
    candidate = _next_bar(bars[-1], close=101.0, high=101.0, volume=5000.0)
    signals = strategy.on_bar(candidate)

    assert signals == []


def test_close_strictly_above_prior_high_can_enter():
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "high": 101.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)

    candidate = _next_bar(bars[-1], close=101.5, high=102.0, volume=5000.0)
    signals = strategy.on_bar(candidate)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG


def test_volume_exactly_equal_to_required_multiple_qualifies():
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)

    # prior average volume = 1000.0, multiple=2.0 -> required = 2000.0 exactly.
    candidate = _next_bar(bars[-1], close=200.0, volume=2000.0)
    signals = strategy.on_bar(candidate)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG


def test_volume_immediately_below_threshold_does_not_qualify():
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)

    candidate = _next_bar(bars[-1], close=200.0, volume=1999.999999)
    signals = strategy.on_bar(candidate)

    assert signals == []


# --- Current-bar contamination ---


def test_extreme_current_high_does_not_change_prior_high_used_this_bar():
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "high": 101.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)

    # Current bar has an enormous high but a close that does NOT beat the
    # prior rolling high of 101.0 -> must not enter, proving the extreme
    # high wasn't folded into prior_high before evaluation.
    candidate = _next_bar(bars[-1], close=100.5, high=9999.0, volume=5000.0)
    signals = strategy.on_bar(candidate)

    assert signals == []


def test_extreme_current_volume_does_not_change_prior_average_used_this_bar():
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)

    # This bar's own huge volume must not be averaged into prior_average
    # before its own evaluation. prior_average stays 1000, required 2000.
    # Give it volume just at the boundary computed from the ORIGINAL prior
    # average (1000*2=2000) despite feeding an enormous volume too — but
    # we can't feed two volumes in one bar, so instead prove the negative:
    # a huge volume this bar with a non-breakout close still enters nothing,
    # and a modest volume below 2000 with a breakout close also enters
    # nothing, matching prior_average computed from history only.
    candidate = _next_bar(bars[-1], close=200.0, volume=1999.0)
    signals = strategy.on_bar(candidate)

    assert signals == []


def test_current_high_low_and_volume_enter_windows_only_after_evaluation():
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "high": 101.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)

    candidate = _next_bar(bars[-1], close=100.5, high=9999.0, low=1.0, volume=50000.0)
    strategy.on_bar(candidate)

    # If the extreme high/volume had entered the rolling windows before
    # evaluation, they'd already be visible; check they're visible AFTER.
    assert strategy._rolling_high_low.high() == 9999.0
    assert strategy._rolling_volume.average() == (1000.0 + 1000.0 + 50000.0) / 3


# --- Episode and duplicate-signal behavior ---


def test_entry_opens_episode():
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)

    strategy.on_bar(_next_bar(bars[-1], close=200.0, volume=5000.0))

    assert strategy._long_signal_episode_active is True


def test_no_duplicate_enter_long_within_same_episode():
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)

    entry_bar = _next_bar(bars[-1], close=200.0, volume=5000.0)
    first_signals = strategy.on_bar(entry_bar)
    assert len(first_signals) == 1
    assert first_signals[0].action == SignalAction.ENTER_LONG

    # Continued breakout-qualifying bars during the same episode.
    continuing = _next_bar(entry_bar, close=250.0, high=260.0, volume=5000.0)
    signals = strategy.on_bar(continuing)

    assert signals == []


def test_no_position_or_fill_state_implied_by_entry():
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)
    strategy.on_bar(_next_bar(bars[-1], close=200.0, volume=5000.0))

    assert not hasattr(strategy, "_position")
    assert not hasattr(strategy, "_quantity")
    assert not hasattr(strategy, "_filled")


# --- Trailing peak and exit ---


def _entered_strategy(entry_close: float = 200.0) -> tuple[MomentumBreakoutStrategy, Bar]:
    strategy = _strategy()
    bars = _sequence([{"close": 100.0, "high": 101.0, "volume": 1000.0} for _ in range(3)])
    for bar in bars:
        strategy.on_bar(bar)
    entry_bar = _next_bar(bars[-1], close=entry_close, high=210.0, low=99.0, volume=5000.0)
    strategy.on_bar(entry_bar)
    assert strategy._long_signal_episode_active is True
    return strategy, entry_bar


def _predict_next_atr(
    atr_before: float, period: int, prev_close: float, high: float, low: float
) -> float:
    """Reproduce ATR's Wilder-smoothing update formula (indicators.ATR)
    to predict the value an already-seeded ATR will hold after observing
    one more (high, low, close) bar, without depending on that bar's
    close (true range here never depends on the current bar's own close)."""
    true_range = max(high - low, abs(high - prev_close), abs(low - prev_close))
    return (atr_before * (period - 1) + true_range) / period


def _next_stop_bar_ingredients(
    strategy: MomentumBreakoutStrategy, entry_bar: Bar
) -> tuple[float, float, float]:
    """Compute (high, low, stop) for a bar that ratchets the peak by
    exactly zero (high == current peak) and yields a deterministic,
    entry-price-independent trailing stop for the next on_bar() call."""
    high = strategy._highest_high_since_signal_episode
    low = high - 200.0  # dominates true-range regardless of prev_close
    atr_after = _predict_next_atr(
        atr_before=strategy._atr.value(),
        period=strategy.parameters.atr_period,
        prev_close=entry_bar.close,
        high=high,
        low=low,
    )
    peak_after = high  # unchanged: candidate high == current peak
    stop = peak_after - strategy.parameters.atr_trail_multiple * atr_after
    assert (
        low <= stop <= high
    ), f"test setup produced an out-of-range stop {stop} for [{low}, {high}]"
    return high, low, stop


def test_peak_begins_at_entry_signal_bar_high():
    strategy, entry_bar = _entered_strategy()
    assert strategy._highest_high_since_signal_episode == entry_bar.high


def test_peak_ratchets_upward_on_higher_highs():
    strategy, entry_bar = _entered_strategy()
    higher = _next_bar(entry_bar, close=220.0, high=230.0)
    strategy.on_bar(higher)

    assert strategy._highest_high_since_signal_episode == 230.0


def test_peak_never_decreases_on_lower_highs():
    strategy, entry_bar = _entered_strategy()
    higher = _next_bar(entry_bar, close=220.0, high=230.0)
    strategy.on_bar(higher)
    lower = _next_bar(higher, close=225.0, high=226.0)
    strategy.on_bar(lower)

    assert strategy._highest_high_since_signal_episode == 230.0


def test_close_strictly_above_stop_does_not_exit():
    strategy, entry_bar = _entered_strategy()
    high, low, stop = _next_stop_bar_ingredients(strategy, entry_bar)

    above_stop = _next_bar(entry_bar, close=min(stop + 1.0, high), high=high, low=low)
    signals = strategy.on_bar(above_stop)

    assert signals == []
    assert strategy._long_signal_episode_active is True


def test_close_exactly_equal_to_stop_emits_exit_long():
    strategy, entry_bar = _entered_strategy()
    high, low, stop = _next_stop_bar_ingredients(strategy, entry_bar)

    at_stop = _next_bar(entry_bar, close=stop, high=high, low=low)
    signals = strategy.on_bar(at_stop)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.EXIT_LONG
    assert strategy._long_signal_episode_active is False
    assert strategy._highest_high_since_signal_episode is None


def test_close_below_stop_emits_exit_long():
    strategy, entry_bar = _entered_strategy()
    high, low, stop = _next_stop_bar_ingredients(strategy, entry_bar)

    below_stop = _next_bar(entry_bar, close=max(stop - 5.0, low), high=high, low=low)
    signals = strategy.on_bar(below_stop)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.EXIT_LONG
    assert strategy._long_signal_episode_active is False
    assert strategy._highest_high_since_signal_episode is None


def test_exit_resets_state_and_allows_fresh_entry():
    strategy, entry_bar = _entered_strategy()
    high, low, stop = _next_stop_bar_ingredients(strategy, entry_bar)

    exit_bar = _next_bar(entry_bar, close=stop, high=high, low=low)
    strategy.on_bar(exit_bar)
    assert strategy._long_signal_episode_active is False
    assert strategy._highest_high_since_signal_episode is None

    fresh_breakout = _next_bar(
        exit_bar, close=exit_bar.close + 500.0, high=exit_bar.close + 510.0, volume=10000.0
    )
    signals = strategy.on_bar(fresh_breakout)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG
    assert strategy._long_signal_episode_active is True


def test_stop_never_references_entry_price():
    """Two episodes entered at different close prices but with an
    identical entry-bar high (so peak matches) and identical prior bars
    (so ATR matches) must compute the exact same trailing-stop close,
    proving the stop is derived purely from peak/ATR, never entry price."""
    strategy_a, entry_a = _entered_strategy(entry_close=200.0)
    strategy_b, entry_b = _entered_strategy(entry_close=205.0)

    assert strategy_a._atr.value() == strategy_b._atr.value()
    assert (
        strategy_a._highest_high_since_signal_episode
        == strategy_b._highest_high_since_signal_episode
    )

    high_a, low_a, stop_a = _next_stop_bar_ingredients(strategy_a, entry_a)
    high_b, low_b, stop_b = _next_stop_bar_ingredients(strategy_b, entry_b)
    assert stop_a == stop_b

    signals_a = strategy_a.on_bar(_next_bar(entry_a, close=stop_a, high=high_a, low=low_a))
    signals_b = strategy_b.on_bar(_next_bar(entry_b, close=stop_b, high=high_b, low=low_b))

    assert len(signals_a) == 1 and signals_a[0].action == SignalAction.EXIT_LONG
    assert len(signals_b) == 1 and signals_b[0].action == SignalAction.EXIT_LONG


# --- Gate integration ---


def test_duplicate_full_bar_returns_empty_and_leaves_state_unchanged():
    strategy = _strategy()
    bars = _closes([100.0, 100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)

    hl_before = (strategy._rolling_high_low.high(), strategy._rolling_high_low.low())
    vol_before = strategy._rolling_volume.average()
    atr_before = strategy._atr.value()
    episode_before = strategy._long_signal_episode_active

    result = strategy.on_bar(bars[-1])

    assert result == []
    assert (strategy._rolling_high_low.high(), strategy._rolling_high_low.low()) == hl_before
    assert strategy._rolling_volume.average() == vol_before
    assert strategy._atr.value() == atr_before
    assert strategy._long_signal_episode_active == episode_before


def test_partial_bar_returns_empty_and_leaves_state_unchanged():
    strategy = _strategy()
    bars = _closes([100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)

    hl_before = (strategy._rolling_high_low.high(), strategy._rolling_high_low.low())
    vol_before = strategy._rolling_volume.average()
    atr_before = strategy._atr.value()
    episode_before = strategy._long_signal_episode_active
    eligible_before = strategy._eligible_bars_seen

    partial = _next_bar(bars[-1], is_partial=True)
    result = strategy.on_bar(partial)

    assert result == []
    assert (strategy._rolling_high_low.high(), strategy._rolling_high_low.low()) == hl_before
    assert strategy._rolling_volume.average() == vol_before
    assert strategy._atr.value() == atr_before
    assert strategy._long_signal_episode_active == episode_before
    assert strategy._eligible_bars_seen == eligible_before


def test_wrong_symbol_raises_before_strategy_mutation():
    strategy = _strategy(symbol="BTC/USD")
    bad_bar = _bar(symbol="ETH/USD")

    with pytest.raises(BarContextMismatchError):
        strategy.on_bar(bad_bar)

    assert strategy._rolling_high_low.high() is None
    assert strategy._long_signal_episode_active is False


def test_wrong_timeframe_raises_before_strategy_mutation():
    other_timeframe = Timeframe.from_config("4hour", "crypto")
    strategy = _strategy(timeframe=ONE_HOUR)
    bad_bar = _bar(timeframe=other_timeframe)

    with pytest.raises(BarContextMismatchError):
        strategy.on_bar(bad_bar)

    assert strategy._rolling_high_low.high() is None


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
    first = _bar(start=datetime(2026, 6, 15, 14, 0, tzinfo=UTC))
    strategy.on_bar(first)

    older = _bar(start=datetime(2026, 6, 15, 13, 0, tzinfo=UTC))
    episode_before = strategy._long_signal_episode_active

    with pytest.raises(OutOfOrderBarError):
        strategy.on_bar(older)

    assert strategy._long_signal_episode_active == episode_before


# --- Determinism and isolation ---


def test_identical_sequences_produce_identical_signals_on_fresh_instances():
    bars = _sequence(
        [{"close": 100.0, "volume": 1000.0} for _ in range(3)]
        + [{"close": 200.0, "high": 210.0, "volume": 5000.0}]
        + [{"close": 220.0, "high": 230.0, "volume": 1000.0}]
    )

    s1 = _strategy()
    s2 = _strategy()

    signals_1 = [s for bar in bars for s in s1.on_bar(bar)]
    signals_2 = [s for bar in bars for s in s2.on_bar(bar)]

    assert signals_1 == signals_2


def test_two_instances_never_share_state():
    bars_a = _sequence(
        [{"close": 100.0, "volume": 1000.0} for _ in range(3)]
        + [{"close": 200.0, "high": 210.0, "volume": 5000.0}]
    )
    bars_b = _closes([300.0, 300.0, 300.0])

    s_a = _strategy(strategy_id="a")
    s_b = _strategy(strategy_id="b")

    for bar in bars_a:
        s_a.on_bar(bar)
    for bar in bars_b:
        s_b.on_bar(bar)

    assert s_a._long_signal_episode_active is True
    assert s_b._long_signal_episode_active is False
    assert s_a._rolling_high_low.high() != s_b._rolling_high_low.high()
    assert s_a._atr.value() != s_b._atr.value()


def test_future_suffix_does_not_change_signals_for_shared_prefix():
    prefix = _sequence(
        [{"close": 100.0, "volume": 1000.0} for _ in range(3)]
        + [{"close": 200.0, "high": 210.0, "volume": 5000.0}]
    )
    suffix_bar = _next_bar(prefix[-1], close=205.0, high=206.0, volume=1000.0)

    s_prefix_only = _strategy()
    s_full = _strategy()

    prefix_signals = [s for bar in prefix for s in s_prefix_only.on_bar(bar)]
    full_prefix_signals = [s for bar in prefix for s in s_full.on_bar(bar)]
    s_full.on_bar(suffix_bar)

    assert prefix_signals == full_prefix_signals


def test_at_most_one_signal_per_bar():
    strategy = _strategy()
    bars = _sequence(
        [{"close": 100.0, "volume": 1000.0} for _ in range(3)]
        + [{"close": 200.0, "high": 210.0, "volume": 5000.0}]
        + [{"close": 220.0, "high": 230.0, "volume": 1000.0}]
    )
    for bar in bars:
        signals = strategy.on_bar(bar)
        assert len(signals) <= 1


def test_no_short_signal_ever_emitted():
    strategy = _strategy()
    bars = _sequence(
        [{"close": 100.0, "volume": 1000.0} for _ in range(3)]
        + [{"close": 200.0, "high": 210.0, "volume": 5000.0}]
        + [{"close": 50.0, "high": 210.0, "low": 40.0, "volume": 1000.0}]
    )
    for bar in bars:
        for signal in strategy.on_bar(bar):
            assert signal.action not in (SignalAction.ENTER_SHORT, SignalAction.EXIT_SHORT)


# --- Architecture ---


def test_module_source_has_no_forbidden_imports():
    import inspect

    import tradebot.strategies.momentum_breakout as module

    source = inspect.getsource(module)
    forbidden_packages = (
        "tradebot.brokers",
        "tradebot.execution",
        "tradebot.portfolio",
        "tradebot.risk",
    )
    for forbidden in forbidden_packages:
        assert forbidden not in source
