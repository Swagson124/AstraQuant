"""Contract tests for the Phase 8 deterministic all-five fixture corpus
(tests/backtest/fixtures.py).

Proves, for SPY, QQQ, BTC/USD, GLD, and USO, using the real committed
config/strategies/*.yaml parameter values and the real production
aggregation/session-anchoring/calendar-anchoring/strategy code paths: each
production strategy emits exactly one ENTER_LONG and one EXIT_LONG at fixed
canonical UTC bars; real session anchoring (GLD/USO 4h) and real calendar
anchoring (BTC 1h) hold; validate_bar_series and MergedDataFeed's stable
merge order are exercised, including hostile ordering/duplicate/gap cases;
and a canonical input-bar digest proves the corpus is byte-deterministic
across independent builds. This lane stops before risk/admission/orders/
fills — no risk DTOs, reservations, verdicts, DB rows, orders, or fills are
constructed anywhere in this file.
"""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from tests.backtest import fixtures as fx
from tradebot.backtest.feed import MergedDataFeed
from tradebot.core.models import SignalAction
from tradebot.core.timeframe import AnchorMode
from tradebot.data.feed import DataFeed
from tradebot.data.validation import validate_bar_series

ALL_STREAM_BUILDERS = {
    "spy_mean_reversion": fx.spy_mean_reversion_stream,
    "qqq_mean_reversion": fx.qqq_mean_reversion_stream,
    "btc_momentum_breakout": fx.btc_momentum_breakout_stream,
    "gld_trend_following": fx.gld_trend_following_stream,
    "uso_trend_following": fx.uso_trend_following_stream,
}


# --- Exactly one ENTER_LONG and one EXIT_LONG at fixed canonical UTC bars ---


@pytest.mark.parametrize("name", list(ALL_STREAM_BUILDERS))
def test_stream_emits_exactly_one_enter_and_one_exit(name):
    stream = ALL_STREAM_BUILDERS[name]()
    signals = fx.run_strategy(stream)

    assert [s.action for s in signals] == [SignalAction.ENTER_LONG, SignalAction.EXIT_LONG]


@pytest.mark.parametrize("name", list(ALL_STREAM_BUILDERS))
def test_stream_enter_and_exit_land_on_fixed_canonical_utc_bars(name):
    stream = ALL_STREAM_BUILDERS[name]()
    signals = fx.run_strategy(stream)

    enter_signal, exit_signal = signals
    assert enter_signal.decision_time == stream.enter_at
    assert exit_signal.decision_time == stream.exit_at
    for decision_time in (stream.enter_at, stream.exit_at):
        assert decision_time.tzinfo is not None
        assert decision_time.utcoffset().total_seconds() == 0


@pytest.mark.parametrize("name", list(ALL_STREAM_BUILDERS))
def test_stream_signals_are_for_the_configured_strategy_and_symbol(name):
    stream = ALL_STREAM_BUILDERS[name]()
    signals = fx.run_strategy(stream)

    for signal in signals:
        assert signal.strategy_id == name
        assert signal.symbol == stream.symbol
        assert signal.timeframe == stream.timeframe


def test_spy_enter_at_pinned_literal():
    stream = fx.spy_mean_reversion_stream()
    assert stream.enter_at == datetime(2026, 6, 15, 18, 45, tzinfo=UTC)
    assert stream.exit_at == datetime(2026, 6, 15, 19, 0, tzinfo=UTC)


def test_qqq_enter_at_pinned_literal():
    stream = fx.qqq_mean_reversion_stream()
    assert stream.enter_at == datetime(2026, 6, 16, 18, 45, tzinfo=UTC)
    assert stream.exit_at == datetime(2026, 6, 16, 19, 0, tzinfo=UTC)


def test_btc_enter_at_pinned_literal():
    stream = fx.btc_momentum_breakout_stream()
    assert stream.enter_at == datetime(2026, 3, 2, 21, 0, tzinfo=UTC)
    assert stream.exit_at == datetime(2026, 3, 2, 22, 0, tzinfo=UTC)


# --- Real committed YAML parameter values ---


def test_spy_uses_real_yaml_parameters():
    params = fx.spy_mean_reversion_stream().config.parameters
    assert (params.moving_average_period, params.entry_threshold_sigma) == (20, 1.5)


def test_qqq_uses_real_yaml_parameters():
    params = fx.qqq_mean_reversion_stream().config.parameters
    assert (params.moving_average_period, params.entry_threshold_sigma) == (20, 1.8)


def test_btc_uses_real_yaml_parameters():
    params = fx.btc_momentum_breakout_stream().config.parameters
    assert (params.breakout_period, params.volume_multiple, params.volume_period) == (20, 1.5, 20)
    assert (params.atr_trail_multiple, params.atr_period) == (2.0, 14)


def test_gld_uses_real_yaml_parameters():
    params = fx.gld_trend_following_stream().config.parameters
    assert (params.fast_ema_period, params.slow_ema_period) == (50, 200)
    assert (params.atr_trail_multiple, params.atr_period) == (3.0, 14)


def test_uso_uses_real_yaml_parameters():
    params = fx.uso_trend_following_stream().config.parameters
    assert (params.fast_ema_period, params.slow_ema_period) == (50, 200)
    assert (params.atr_trail_multiple, params.atr_period) == (3.0, 14)


@pytest.mark.parametrize("name", list(ALL_STREAM_BUILDERS))
def test_stream_config_committed_yaml_is_disabled_but_strategy_still_runs(name):
    """Gate A has not passed: every real strategy YAML is `enabled: false`.
    The fixture lane instantiates the real registered class directly from
    the real config parameters without ever flipping that flag — proving
    the committed disabled state was never touched to make this pass."""
    stream = ALL_STREAM_BUILDERS[name]()
    assert stream.config.enabled is False
    assert fx.run_strategy(stream)  # still produces real signals


# --- Real aggregation / session and calendar anchoring ---


def test_btc_stream_is_calendar_anchored_no_session_dependency():
    stream = fx.btc_momentum_breakout_stream()
    assert stream.timeframe.anchor == AnchorMode.CALENDAR
    assert all(not bar.is_partial for bar in stream.bars)


@pytest.mark.parametrize("name", ["gld_trend_following", "uso_trend_following"])
def test_trend_following_stream_is_session_anchored_with_a_real_partial_bar(name):
    stream = ALL_STREAM_BUILDERS[name]()
    assert stream.timeframe.anchor == AnchorMode.SESSION_OPEN

    partials = [bar for bar in stream.bars if bar.is_partial]
    assert len(partials) == 1
    assert partials[0].end - partials[0].start < stream.timeframe.nominal_duration


def test_trend_following_partial_bar_does_not_perturb_strategy_state():
    stream = fx.gld_trend_following_stream()
    strategy = stream.new_strategy()
    signals: list = []
    for bar in stream.bars:
        before = (
            strategy._fast_ema.value(),
            strategy._slow_ema.value(),
            strategy._long_signal_episode_active,
        )
        emitted = strategy.on_bar(bar)
        signals.extend(emitted)
        if bar.is_partial:
            assert emitted == []
            after = (
                strategy._fast_ema.value(),
                strategy._slow_ema.value(),
                strategy._long_signal_episode_active,
            )
            assert after == before

    assert [s.action for s in signals] == [SignalAction.ENTER_LONG, SignalAction.EXIT_LONG]


@pytest.mark.parametrize("name", ["spy_mean_reversion", "qqq_mean_reversion"])
def test_mean_reversion_stream_has_no_partial_bars(name):
    stream = ALL_STREAM_BUILDERS[name]()
    assert all(not bar.is_partial for bar in stream.bars)


@pytest.mark.parametrize("name", list(ALL_STREAM_BUILDERS))
def test_stream_bars_are_stably_ordered_by_start(name):
    stream = ALL_STREAM_BUILDERS[name]()
    starts = [bar.start for bar in stream.bars]
    assert starts == sorted(starts)


# --- validate_bar_series ---


@pytest.mark.parametrize(
    "name", ["spy_mean_reversion", "qqq_mean_reversion", "btc_momentum_breakout"]
)
def test_validate_bar_series_is_clean_for_single_session_streams(name):
    stream = ALL_STREAM_BUILDERS[name]()
    assert validate_bar_series(list(stream.bars)) == []


@pytest.mark.parametrize("name", ["gld_trend_following", "uso_trend_following"])
def test_validate_bar_series_flags_only_expected_overnight_gaps_for_multi_session_streams(name):
    """PROJECT.md/validation.py's own documented contract: bars is expected
    to be one contiguous run, so concatenating many real trading sessions
    is *expected* to surface each overnight/weekend boundary as a "Gap
    detected" warning — never a spurious duplicate or out-of-order finding.
    """
    stream = ALL_STREAM_BUILDERS[name]()
    warnings = validate_bar_series(list(stream.bars))

    assert warnings
    assert all(w.startswith("Gap detected between ") for w in warnings)


@pytest.mark.parametrize("name", list(ALL_STREAM_BUILDERS))
def test_validate_bar_series_is_clean_per_real_trading_session(name):
    """Validated per the module's own recommended usage (one session at a
    time) rather than concatenated, every stream is entirely clean."""
    stream = ALL_STREAM_BUILDERS[name]()
    by_date: dict[date, list] = {}
    for bar in stream.bars:
        by_date.setdefault(bar.start.date(), []).append(bar)

    for session_bars in by_date.values():
        assert validate_bar_series(session_bars) == []


# --- Hostile ordering / duplicate / gap cases ---


def test_validate_bar_series_flags_injected_duplicate():
    clean = list(fx.spy_mean_reversion_stream().bars)
    hostile = fx.with_duplicate_bar(clean, index=0)

    warnings = validate_bar_series(hostile)

    assert any("Duplicate bar start timestamp" in w for w in warnings)


def test_validate_bar_series_flags_injected_gap():
    clean = list(fx.spy_mean_reversion_stream().bars)
    hostile = fx.with_missing_bar(clean, index=5)

    warnings = validate_bar_series(hostile)

    assert any(w.startswith("Gap detected between ") for w in warnings)


def test_validate_bar_series_flags_injected_out_of_order():
    clean = list(fx.spy_mean_reversion_stream().bars)
    hostile = fx.with_swapped_adjacent_bars(clean, index=5)

    warnings = validate_bar_series(hostile)

    assert any(w.startswith("Out-of-order bars: ") for w in warnings)


def test_aggregate_is_deterministic_regardless_of_raw_bar_input_order():
    """Real aggregation must not depend on raw-bar arrival order — a
    hostile shuffle of the raw corpus must aggregate to the identical
    output (aggregate.py sorts within each window bucket internally)."""
    stream = fx.btc_momentum_breakout_stream()
    from tradebot.data.aggregation import aggregate

    forward = aggregate(list(stream.raw_bars), stream.symbol, stream.timeframe)
    reversed_input = aggregate(list(reversed(stream.raw_bars)), stream.symbol, stream.timeframe)

    assert forward == reversed_input == list(stream.bars)


def test_merged_data_feed_rejects_a_child_moving_backward_on_real_fixture_bars():
    clean = list(fx.spy_mean_reversion_stream().bars)
    hostile = fx.with_swapped_adjacent_bars(clean, index=len(clean) - 2)

    class _OneShotFeed(DataFeed):
        def __init__(self, bars):
            self._bars = list(bars)
            self._index = 0

        def next_bar(self):
            if self._index >= len(self._bars):
                return None
            bar = self._bars[self._index]
            self._index += 1
            return bar

    merged = MergedDataFeed((_OneShotFeed(hostile),))
    for _ in range(len(hostile) - 1):
        merged.next_bar()
    with pytest.raises(ValueError):
        merged.next_bar()


# --- MergedDataFeed stable merged ordering across all five streams ---


def test_merged_feed_drains_every_bar_from_every_stream():
    streams = fx.all_streams()
    total_expected = sum(len(s.bars) for s in streams)

    drained = fx.drain(fx.merged_feed(streams))

    assert len(drained) == total_expected


def test_merged_feed_ordering_is_stable_regardless_of_registration_order():
    streams = fx.all_streams()

    forward = fx.drain(fx.merged_feed(streams))
    backward = fx.drain(fx.merged_feed(tuple(reversed(streams))))

    forward_keys = [
        (b.end, b.symbol, b.timeframe.anchor.value, b.timeframe.unit.value, b.timeframe.amount)
        for b in forward
    ]
    backward_keys = [
        (b.end, b.symbol, b.timeframe.anchor.value, b.timeframe.unit.value, b.timeframe.amount)
        for b in backward
    ]
    assert forward_keys == backward_keys


def test_merged_feed_output_is_non_decreasing_by_end_timestamp():
    drained = fx.drain(fx.merged_feed(fx.all_streams()))
    ends = [bar.end for bar in drained]
    assert ends == sorted(ends)


# --- Canonical input-bar digest: determinism proof ---


@pytest.mark.parametrize("name", list(ALL_STREAM_BUILDERS))
def test_canonical_digest_is_reproducible_across_independent_builds(name):
    first = ALL_STREAM_BUILDERS[name]()
    rebuilt = {
        "spy_mean_reversion": lambda: fx._build_mean_reversion_stream(
            "spy_mean_reversion", "SPY", date(2026, 6, 15)
        ),
        "qqq_mean_reversion": lambda: fx._build_mean_reversion_stream(
            "qqq_mean_reversion", "QQQ", date(2026, 6, 16)
        ),
        "btc_momentum_breakout": fx._build_momentum_breakout_stream,
        "gld_trend_following": lambda: fx._build_trend_following_stream(
            "gld_trend_following", "GLD", date(2026, 1, 5)
        ),
        "uso_trend_following": lambda: fx._build_trend_following_stream(
            "uso_trend_following", "USO", date(2026, 6, 1)
        ),
    }[name]()

    assert fx.canonical_digest(first.raw_bars) == fx.canonical_digest(rebuilt.raw_bars)
    assert fx.canonical_digest(first.bars) == fx.canonical_digest(rebuilt.bars)


def test_canonical_digest_changes_when_a_bar_value_changes():
    bars = list(fx.spy_mean_reversion_stream().bars)
    mutated = list(bars)
    mutated[0] = mutated[0].model_copy(update={"close": mutated[0].close + 1.0})

    assert fx.canonical_digest(bars) != fx.canonical_digest(mutated)


def test_canonical_digest_of_full_merged_corpus_is_reproducible():
    first_digest = fx.canonical_digest(fx.drain(fx.merged_feed(fx.all_streams())))
    second_digest = fx.canonical_digest(fx.drain(fx.merged_feed(fx.all_streams())))

    assert first_digest == second_digest
