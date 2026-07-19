"""Tests for TrendFollowingStrategy (PROJECT.md §13 Phase 6 Step 6).

Covers registration/identity, warm-up ordering across fast EMA / slow EMA /
ATR (independently sized to expose accidental coupling), current-bar-
inclusive EMA/ATR evidence, strict entry-boundary conditions, episode-flag
and trailing-peak semantics (never any real position/fill state), the ATR
trailing exit (and proof that EMA changes alone never trigger it), the
shared _advance() gate, and determinism/isolation across instances. Also
proves the real GLD and USO YAML-derived parameter objects work with this
class independently.
"""

from datetime import UTC, datetime, timedelta

import pytest

from tradebot.core.config import (
    DEFAULT_CONFIG_DIR,
    TrendFollowingParameters,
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
from tradebot.strategies.trend_following import TrendFollowingStrategy

ONE_HOUR = Timeframe.from_config("1hour", "equity")

# Deterministic small-period test config: fast=2, slow=3, atr=3.
TEST_PARAMS = TrendFollowingParameters(
    fast_ema_period=2,
    slow_ema_period=3,
    atr_trail_multiple=2.0,
    atr_period=3,
)


def _strategy(**overrides) -> TrendFollowingStrategy:
    defaults = dict(
        strategy_id="test_trend_following",
        symbol="GLD",
        timeframe=ONE_HOUR,
        parameters=TEST_PARAMS,
    )
    defaults.update(overrides)
    return TrendFollowingStrategy(**defaults)


def _bar(**overrides) -> Bar:
    start = overrides.pop("start", datetime(2026, 6, 15, 13, 0, tzinfo=UTC))
    duration = overrides.pop("duration", timedelta(hours=1))
    close = overrides.get("close", 100.0)
    defaults = dict(
        symbol="GLD",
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
    high = overrides.get("high", max(prior.close, close) + 1.0)
    low = overrides.get("low", min(prior.close, close) - 1.0)
    open_ = overrides.get("open", min(max(prior.close, low), high))
    defaults = dict(
        symbol=prior.symbol,
        timeframe=prior.timeframe,
        start=prior.end,
        end=prior.end + duration,
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=1000.0,
    )
    defaults.update(overrides)
    return Bar(**defaults)


def _sequence(bars_kwargs: list[dict]) -> list[Bar]:
    bars = []
    first = _bar(**dict(bars_kwargs[0]))
    bars.append(first)
    prior = first
    for kwargs in bars_kwargs[1:]:
        prior = _next_bar(prior, **kwargs)
        bars.append(prior)
    return bars


def _closes(closes: list[float]) -> list[Bar]:
    return _sequence([{"close": c} for c in closes])


# --- Construction and configuration ---


def test_registers_under_trend_following_strategy_type():
    assert _STRATEGY_REGISTRY["trend_following"] is TrendFollowingStrategy


def test_stores_identity_and_typed_parameters():
    strategy = _strategy(strategy_id="gld_trend_following", symbol="GLD", timeframe=ONE_HOUR)

    assert strategy.strategy_id == "gld_trend_following"
    assert strategy.symbol == "GLD"
    assert strategy.timeframe == ONE_HOUR
    assert strategy.parameters is TEST_PARAMS


def test_is_a_strategy_subclass_with_only_on_bar_abstract():
    assert issubclass(TrendFollowingStrategy, Strategy)
    assert Strategy.__abstractmethods__ == frozenset({"on_bar"})


def test_instantiates_with_real_gld_config():
    configs = {c.name: c for c in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    gld_config = configs["gld_trend_following"]

    strategy = TrendFollowingStrategy(
        strategy_id=gld_config.name,
        symbol=gld_config.symbol,
        timeframe=ONE_HOUR,
        parameters=gld_config.parameters,
    )

    assert isinstance(strategy.parameters, TrendFollowingParameters)
    assert strategy.parameters.fast_ema_period == 50
    assert strategy.parameters.slow_ema_period == 200
    assert strategy.parameters.atr_trail_multiple == 3.0
    assert strategy.parameters.atr_period == 14


def test_instantiates_with_real_uso_config():
    configs = {c.name: c for c in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    uso_config = configs["uso_trend_following"]

    strategy = TrendFollowingStrategy(
        strategy_id=uso_config.name,
        symbol=uso_config.symbol,
        timeframe=ONE_HOUR,
        parameters=uso_config.parameters,
    )

    assert isinstance(strategy.parameters, TrendFollowingParameters)
    assert strategy.parameters.fast_ema_period == 50
    assert strategy.parameters.slow_ema_period == 200
    assert strategy.parameters.atr_trail_multiple == 3.0
    assert strategy.parameters.atr_period == 14


def test_gld_and_uso_instances_are_independent():
    configs = {c.name: c for c in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    gld_config = configs["gld_trend_following"]
    uso_config = configs["uso_trend_following"]

    gld = TrendFollowingStrategy(
        strategy_id=gld_config.name,
        symbol=gld_config.symbol,
        timeframe=ONE_HOUR,
        parameters=gld_config.parameters,
    )
    uso = TrendFollowingStrategy(
        strategy_id=uso_config.name,
        symbol=uso_config.symbol,
        timeframe=ONE_HOUR,
        parameters=uso_config.parameters,
    )

    assert gld.parameters is not uso.parameters
    assert gld._fast_ema is not uso._fast_ema
    assert gld._slow_ema is not uso._slow_ema
    assert gld._atr is not uso._atr


# --- Warm-up ---


def test_no_entry_before_slow_ema_and_atr_are_both_defined():
    strategy = _strategy()
    bars = _closes([100.0, 100.0])  # slow_ema_period=3, atr_period=3: not yet warm

    for bar in bars:
        assert strategy.on_bar(bar) == []


def test_first_actionable_bar_matches_max_of_slow_ema_and_atr_periods():
    """fast=2, slow=5, atr=4 -> different periods to expose accidental
    coupling. First actionable bar is max(5, 4) = 5."""
    params = TrendFollowingParameters(
        fast_ema_period=2,
        slow_ema_period=5,
        atr_trail_multiple=2.0,
        atr_period=4,
    )
    strategy = _strategy(parameters=params)
    bars = _closes([100.0, 101.0, 102.0, 103.0])  # 4 warm-up bars
    for bar in bars:
        assert strategy.on_bar(bar) == []

    # Bar 5: rising trend, close above both EMAs.
    trending_bar = _next_bar(bars[-1], close=120.0, high=121.0, low=119.0)
    signals = strategy.on_bar(trending_bar)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG


def test_partial_bar_does_not_advance_warmup():
    strategy = _strategy()
    bars = _closes([100.0])
    strategy.on_bar(bars[0])

    partial = _next_bar(bars[-1], is_partial=True)
    strategy.on_bar(partial)
    assert strategy._eligible_bars_seen == 1
    assert strategy._slow_ema.value() is None


def test_duplicate_bar_does_not_advance_warmup():
    strategy = _strategy()
    bars = _closes([100.0])
    strategy.on_bar(bars[0])

    duplicate = bars[0]
    strategy.on_bar(duplicate)
    assert strategy._eligible_bars_seen == 1
    assert strategy._slow_ema.value() is None


# --- Entry conditions ---


def test_fast_ema_not_above_slow_ema_does_not_enter():
    strategy = _strategy()
    # Flat closes -> fast_ema == slow_ema once both are seeded.
    bars = _closes([100.0, 100.0, 100.0])
    for bar in bars:
        signals = strategy.on_bar(bar)
        assert signals == []
    assert strategy._long_signal_episode_active is False


def test_close_at_or_below_fast_ema_does_not_enter_even_if_fast_above_slow():
    """EMA.update()'s formula makes close land on the same side of the
    post-update EMA as it does relative to the pre-update EMA value
    (new = alpha*close + (1-alpha)*prior, so close - new and close - prior
    share sign since alpha in (0, 1)). Directly seed the indicators to a
    prior state with fast > slow already established (without ever routing
    through on_bar, so no premature entry can fire), then feed the single
    real evaluation bar through on_bar with a close chosen strictly between
    prior_slow and prior_fast — guaranteeing close <= new fast_ema and
    close > new slow_ema on the one bar that actually gets evaluated."""
    strategy = _strategy()

    strategy._fast_ema.update(100.0)
    strategy._fast_ema.update(100.0)  # seeded: fast prior = 100.0
    strategy._fast_ema.update(140.0)  # continuing: prior_fast = 126.666...

    strategy._slow_ema.update(100.0)
    strategy._slow_ema.update(100.0)
    strategy._slow_ema.update(100.0)  # seeded: prior = 100.0
    strategy._slow_ema.update(140.0)  # continuing: prior_slow = 120.0

    strategy._atr.update(101.0, 99.0, 100.0)
    strategy._atr.update(101.0, 99.0, 100.0)
    strategy._atr.update(101.0, 99.0, 100.0)  # seeded: atr defined

    prior_fast = strategy._fast_ema.value()
    prior_slow = strategy._slow_ema.value()
    assert prior_fast > prior_slow  # fast already above slow going in

    # close chosen strictly between prior_slow (120.0) and prior_fast (126.67).
    candidate = _bar(close=123.0, high=124.0, low=122.0)
    signals = strategy.on_bar(candidate)

    new_fast = strategy._fast_ema.value()
    new_slow = strategy._slow_ema.value()
    assert new_fast > new_slow  # condition 1 holds
    assert candidate.close <= new_fast  # condition 2 (the one under test) fails
    assert candidate.close > new_slow  # condition 3 would independently hold

    assert signals == []
    assert strategy._long_signal_episode_active is False


def test_all_three_strict_conditions_true_enters():
    strategy = _strategy()
    bars = _closes([100.0, 100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)

    trending = _next_bar(bars[-1], close=150.0, high=151.0, low=149.0)
    signals = strategy.on_bar(trending)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG
    fast = strategy._fast_ema.value()
    slow = strategy._slow_ema.value()
    assert fast > slow
    assert trending.close > fast
    assert trending.close > slow


# --- Boundary behavior ---


def test_fast_ema_equal_slow_ema_does_not_enter():
    strategy = _strategy()
    bars = _closes([100.0, 100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)
    assert strategy._fast_ema.value() == strategy._slow_ema.value()
    assert strategy._long_signal_episode_active is False


# --- Current-bar-inclusive indicators ---


def test_entry_decision_uses_ema_values_after_incorporating_current_close():
    strategy = _strategy()
    bars = _closes([100.0, 100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)

    fast_before = strategy._fast_ema.value()
    slow_before = strategy._slow_ema.value()

    trending = _next_bar(bars[-1], close=150.0, high=151.0, low=149.0)
    strategy.on_bar(trending)

    assert strategy._fast_ema.value() != fast_before
    assert strategy._slow_ema.value() != slow_before


def test_atr_value_used_for_trailing_stop_includes_current_bar_true_range():
    strategy, entry_bar = _entered_strategy()
    atr_at_entry = strategy._atr.value()

    # Feed a bar with an enormous true range; the stop computed for THIS
    # bar's evaluation must reflect the updated (post-this-bar) ATR value.
    wide_bar = _next_bar(
        entry_bar,
        close=entry_bar.close + 1.0,
        high=entry_bar.high + 500.0,
        low=entry_bar.low - 500.0,
    )
    strategy.on_bar(wide_bar)

    assert strategy._atr.value() != atr_at_entry


def test_sma_seeding_boundary_honored_through_strategy():
    strategy = _strategy()  # fast=2, slow=3, atr=3
    bars = _closes([100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)
        # Before the 3rd bar, slow EMA and ATR must still be unseeded.
        assert strategy._slow_ema.value() is None
        assert strategy._atr.value() is None

    third = _next_bar(bars[-1], close=100.0)
    strategy.on_bar(third)
    assert strategy._slow_ema.value() is not None
    assert strategy._atr.value() is not None


# --- Episode behavior ---


def _entered_strategy(entry_close: float = 150.0) -> tuple[TrendFollowingStrategy, Bar]:
    strategy = _strategy()
    bars = _closes([100.0, 100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)
    # high/low fixed regardless of entry_close so peak and ATR are
    # reproducible across differing hypothetical entry prices.
    entry_bar = _next_bar(bars[-1], close=entry_close, high=210.0, low=90.0)
    strategy.on_bar(entry_bar)
    assert strategy._long_signal_episode_active is True
    return strategy, entry_bar


def test_entry_opens_episode():
    strategy, _ = _entered_strategy()
    assert strategy._long_signal_episode_active is True


def test_continued_bullish_regime_does_not_emit_repeated_enter_long():
    strategy, entry_bar = _entered_strategy()

    continuing = _next_bar(entry_bar, close=160.0, high=165.0, low=155.0)
    signals = strategy.on_bar(continuing)

    assert signals == []


def test_no_position_or_fill_state_implied_by_entry():
    strategy, _ = _entered_strategy()
    assert not hasattr(strategy, "_position")
    assert not hasattr(strategy, "_quantity")
    assert not hasattr(strategy, "_filled")


# --- Trailing peak and ATR exit ---


def _predict_next_atr(
    atr_before: float, period: int, prev_close: float, high: float, low: float
) -> float:
    true_range = max(high - low, abs(high - prev_close), abs(low - prev_close))
    return (atr_before * (period - 1) + true_range) / period


def _next_stop_bar_ingredients(
    strategy: TrendFollowingStrategy, prior_bar: Bar
) -> tuple[float, float, float]:
    high = strategy._highest_high_since_signal_episode
    low = high - 200.0
    atr_after = _predict_next_atr(
        atr_before=strategy._atr.value(),
        period=strategy.parameters.atr_period,
        prev_close=prior_bar.close,
        high=high,
        low=low,
    )
    peak_after = high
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

    fresh_trend = _next_bar(
        exit_bar,
        close=exit_bar.close + 500.0,
        high=exit_bar.close + 510.0,
        low=exit_bar.close - 10.0,
    )
    signals = strategy.on_bar(fresh_trend)

    assert len(signals) == 1
    assert signals[0].action == SignalAction.ENTER_LONG
    assert strategy._long_signal_episode_active is True


def test_stop_never_references_entry_price():
    strategy_a, entry_a = _entered_strategy(entry_close=150.0)
    strategy_b, entry_b = _entered_strategy(entry_close=155.0)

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


# --- No EMA exit ---


def test_episode_remains_active_when_fast_ema_falls_below_slow_ema_but_stop_not_breached():
    strategy, entry_bar = _entered_strategy()
    high, low, stop = _next_stop_bar_ingredients(strategy, entry_bar)

    # Close just above the stop, but low enough to potentially drag EMAs
    # down; regardless of EMA ordering, ATR-stop-not-breached means no exit.
    candidate = _next_bar(entry_bar, close=min(stop + 1.0, high), high=high, low=low)
    signals = strategy.on_bar(candidate)

    assert signals == []
    assert strategy._long_signal_episode_active is True


def test_episode_remains_active_when_close_falls_below_emas_but_stop_not_breached():
    strategy, entry_bar = _entered_strategy()
    high, low, stop = _next_stop_bar_ingredients(strategy, entry_bar)

    candidate = _next_bar(entry_bar, close=min(stop + 0.5, high), high=high, low=low)
    signals = strategy.on_bar(candidate)

    assert signals == []
    assert strategy._long_signal_episode_active is True


# --- Gate integration ---


def test_duplicate_full_bar_returns_empty_and_leaves_state_unchanged():
    strategy = _strategy()
    bars = _closes([100.0, 100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)

    fast_before = strategy._fast_ema.value()
    slow_before = strategy._slow_ema.value()
    atr_before = strategy._atr.value()
    episode_before = strategy._long_signal_episode_active
    peak_before = strategy._highest_high_since_signal_episode

    result = strategy.on_bar(bars[-1])

    assert result == []
    assert strategy._fast_ema.value() == fast_before
    assert strategy._slow_ema.value() == slow_before
    assert strategy._atr.value() == atr_before
    assert strategy._long_signal_episode_active == episode_before
    assert strategy._highest_high_since_signal_episode == peak_before


def test_partial_bar_returns_empty_and_leaves_state_unchanged():
    strategy = _strategy()
    bars = _closes([100.0, 100.0])
    for bar in bars:
        strategy.on_bar(bar)

    fast_before = strategy._fast_ema.value()
    slow_before = strategy._slow_ema.value()
    atr_before = strategy._atr.value()
    episode_before = strategy._long_signal_episode_active
    eligible_before = strategy._eligible_bars_seen

    partial = _next_bar(bars[-1], is_partial=True)
    result = strategy.on_bar(partial)

    assert result == []
    assert strategy._fast_ema.value() == fast_before
    assert strategy._slow_ema.value() == slow_before
    assert strategy._atr.value() == atr_before
    assert strategy._long_signal_episode_active == episode_before
    assert strategy._eligible_bars_seen == eligible_before


def test_wrong_symbol_raises_before_strategy_mutation():
    strategy = _strategy(symbol="GLD")
    bad_bar = _bar(symbol="USO")

    with pytest.raises(BarContextMismatchError):
        strategy.on_bar(bad_bar)

    assert strategy._fast_ema.value() is None
    assert strategy._long_signal_episode_active is False


def test_wrong_timeframe_raises_before_strategy_mutation():
    other_timeframe = Timeframe.from_config("4hour", "equity")
    strategy = _strategy(timeframe=ONE_HOUR)
    bad_bar = _bar(timeframe=other_timeframe)

    with pytest.raises(BarContextMismatchError):
        strategy.on_bar(bad_bar)

    assert strategy._fast_ema.value() is None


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
        [{"close": 100.0} for _ in range(3)]
        + [{"close": 150.0, "high": 155.0, "low": 145.0}]
        + [{"close": 160.0, "high": 165.0, "low": 155.0}]
    )

    s1 = _strategy()
    s2 = _strategy()

    signals_1 = [s for bar in bars for s in s1.on_bar(bar)]
    signals_2 = [s for bar in bars for s in s2.on_bar(bar)]

    assert signals_1 == signals_2


def test_two_instances_never_share_state():
    bars_a = _sequence(
        [{"close": 100.0} for _ in range(3)] + [{"close": 150.0, "high": 155.0, "low": 145.0}]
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
    assert s_a._fast_ema.value() != s_b._fast_ema.value()
    assert s_a._atr.value() != s_b._atr.value()


def test_gld_and_uso_never_share_state():
    configs = {c.name: c for c in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    gld_config = configs["gld_trend_following"]
    uso_config = configs["uso_trend_following"]

    gld = TrendFollowingStrategy(
        strategy_id=gld_config.name,
        symbol=gld_config.symbol,
        timeframe=ONE_HOUR,
        parameters=gld_config.parameters,
    )
    uso = TrendFollowingStrategy(
        strategy_id=uso_config.name,
        symbol=uso_config.symbol,
        timeframe=ONE_HOUR,
        parameters=uso_config.parameters,
    )

    gld_bars = _sequence([{"symbol": "GLD", "close": 100.0 + i} for i in range(3)])
    uso_bars = _sequence([{"symbol": "USO", "close": 50.0 - i} for i in range(3)])

    for bar in gld_bars:
        gld.on_bar(bar)
    for bar in uso_bars:
        uso.on_bar(bar)

    assert gld._fast_ema is not uso._fast_ema
    assert gld._slow_ema is not uso._slow_ema
    assert gld._atr is not uso._atr
    assert gld._eligible_bars_seen == 3
    assert uso._eligible_bars_seen == 3
    assert gld._last_bar.symbol == "GLD"
    assert uso._last_bar.symbol == "USO"


def test_future_suffix_does_not_change_signals_for_shared_prefix():
    prefix = _sequence(
        [{"close": 100.0} for _ in range(3)] + [{"close": 150.0, "high": 155.0, "low": 145.0}]
    )
    suffix_bar = _next_bar(prefix[-1], close=152.0, high=153.0, low=151.0)

    s_prefix_only = _strategy()
    s_full = _strategy()

    prefix_signals = [s for bar in prefix for s in s_prefix_only.on_bar(bar)]
    full_prefix_signals = [s for bar in prefix for s in s_full.on_bar(bar)]
    s_full.on_bar(suffix_bar)

    assert prefix_signals == full_prefix_signals


def test_at_most_one_signal_per_bar():
    strategy = _strategy()
    bars = _sequence(
        [{"close": 100.0} for _ in range(3)]
        + [{"close": 150.0, "high": 155.0, "low": 145.0}]
        + [{"close": 160.0, "high": 165.0, "low": 155.0}]
    )
    for bar in bars:
        signals = strategy.on_bar(bar)
        assert len(signals) <= 1


def test_no_short_signal_ever_emitted():
    strategy = _strategy()
    bars = _sequence(
        [{"close": 100.0} for _ in range(3)]
        + [{"close": 150.0, "high": 155.0, "low": 145.0}]
        + [{"close": 50.0, "high": 155.0, "low": 40.0}]
    )
    for bar in bars:
        for signal in strategy.on_bar(bar):
            assert signal.action not in (SignalAction.ENTER_SHORT, SignalAction.EXIT_SHORT)


# --- Architecture ---


def test_module_source_has_no_forbidden_imports():
    import inspect

    import tradebot.strategies.trend_following as module

    source = inspect.getsource(module)
    forbidden_packages = (
        "tradebot.brokers",
        "tradebot.execution",
        "tradebot.portfolio",
        "tradebot.risk",
    )
    for forbidden in forbidden_packages:
        assert forbidden not in source
