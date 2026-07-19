"""Tests for Strategy._advance(): the shared bar-validation/gating gate
every concrete strategy calls first inside on_bar() (PROJECT.md §13.2).

Covers context validation (BarContextMismatchError), duplicate/conflict/
out-of-order detection against the immediately-previous accepted bar
(ConflictingBarError/OutOfOrderBarError), partial-vs-eligible bar
accounting, and the "no mutation before an exception" contract that
Phase 6's fail-stop operating model depends on.
"""

from datetime import UTC, datetime

import pytest
from pydantic import BaseModel

from tradebot.core.models import Bar, Signal
from tradebot.core.timeframe import Timeframe
from tradebot.strategies.base import Strategy
from tradebot.strategies.errors import (
    BarContextMismatchError,
    ConflictingBarError,
    OutOfOrderBarError,
    StrategyInputError,
)

FIFTEEN_MIN = Timeframe.from_config("15min", "equity")
FIVE_MIN = Timeframe.from_config("5min", "equity")


class _GateParameters(BaseModel):
    pass


class _GateTestStrategy(Strategy):
    """Minimal test-only Strategy exposing _advance() directly — no
    concrete indicator/entry logic, since this step only gates."""

    def on_bar(self, bar: Bar) -> list[Signal]:
        self._advance(bar)
        return []


def _strategy(**overrides) -> _GateTestStrategy:
    defaults = dict(
        strategy_id="gate_test",
        symbol="SPY",
        timeframe=FIFTEEN_MIN,
        parameters=_GateParameters(),
    )
    defaults.update(overrides)
    return _GateTestStrategy(**defaults)


def _bar(**overrides) -> Bar:
    defaults = dict(
        symbol="SPY",
        timeframe=FIFTEEN_MIN,
        start=datetime(2026, 6, 15, 13, 30, tzinfo=UTC),
        end=datetime(2026, 6, 15, 13, 45, tzinfo=UTC),
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
    )
    defaults.update(overrides)
    return Bar(**defaults)


def _next_bar(prior: Bar, **overrides) -> Bar:
    """A bar immediately following `prior`, same symbol/timeframe, unless
    overridden."""
    duration = prior.end - prior.start
    defaults = dict(
        symbol=prior.symbol,
        timeframe=prior.timeframe,
        start=prior.end,
        end=prior.end + duration,
        open=prior.close,
        high=prior.close + 1.0,
        low=prior.close - 1.0,
        close=prior.close + 0.5,
        volume=1000.0,
    )
    defaults.update(overrides)
    return Bar(**defaults)


# --- Error hierarchy ---


def test_specific_errors_derive_from_strategy_input_error():
    assert issubclass(BarContextMismatchError, StrategyInputError)
    assert issubclass(ConflictingBarError, StrategyInputError)
    assert issubclass(OutOfOrderBarError, StrategyInputError)


# --- Context validation ---


def test_wrong_symbol_on_first_bar_raises_context_mismatch():
    strategy = _strategy(symbol="SPY")
    bad_bar = _bar(symbol="QQQ")

    with pytest.raises(BarContextMismatchError):
        strategy._advance(bad_bar)

    assert strategy._last_bar is None
    assert strategy._eligible_bars_seen == 0


def test_wrong_timeframe_on_first_bar_raises_context_mismatch():
    strategy = _strategy(timeframe=FIFTEEN_MIN)
    bad_bar = _bar(timeframe=FIVE_MIN)

    with pytest.raises(BarContextMismatchError):
        strategy._advance(bad_bar)

    assert strategy._last_bar is None
    assert strategy._eligible_bars_seen == 0


def test_context_mismatch_on_later_bar_raises_before_mutation():
    strategy = _strategy()
    first = _bar()
    strategy._advance(first)

    bad_bar = _next_bar(first, symbol="QQQ")
    with pytest.raises(BarContextMismatchError):
        strategy._advance(bad_bar)

    assert strategy._last_bar == first
    assert strategy._eligible_bars_seen == 1


# --- First-bar acceptance ---


def test_first_valid_full_bar_is_accepted_and_increments_eligible_count():
    strategy = _strategy()
    bar = _bar(is_partial=False)

    result = strategy._advance(bar)

    assert result is True
    assert strategy._last_bar == bar
    assert strategy._eligible_bars_seen == 1


def test_first_valid_partial_bar_updates_last_bar_only():
    strategy = _strategy()
    bar = _bar(is_partial=True)

    result = strategy._advance(bar)

    assert result is False
    assert strategy._last_bar == bar
    assert strategy._eligible_bars_seen == 0


# --- Idempotent duplicates ---


def test_repeated_identical_full_bar_is_idempotent_no_op():
    strategy = _strategy()
    bar = _bar(is_partial=False)
    strategy._advance(bar)

    result = strategy._advance(bar)

    assert result is False
    assert strategy._last_bar == bar
    assert strategy._eligible_bars_seen == 1


def test_repeated_identical_partial_bar_is_idempotent_no_op():
    strategy = _strategy()
    bar = _bar(is_partial=True)
    strategy._advance(bar)

    result = strategy._advance(bar)

    assert result is False
    assert strategy._last_bar == bar
    assert strategy._eligible_bars_seen == 0


# --- Conflicts ---


def test_same_interval_changed_ohlcv_raises_conflicting_bar_error():
    strategy = _strategy()
    bar = _bar()
    strategy._advance(bar)

    conflicting = bar.model_copy(update={"close": bar.close + 5.0})
    with pytest.raises(ConflictingBarError):
        strategy._advance(conflicting)

    assert strategy._last_bar == bar
    assert strategy._eligible_bars_seen == 1


def test_same_interval_changed_is_partial_raises_conflicting_bar_error():
    strategy = _strategy()
    bar = _bar(is_partial=False)
    strategy._advance(bar)

    conflicting = bar.model_copy(update={"is_partial": True})
    with pytest.raises(ConflictingBarError):
        strategy._advance(conflicting)

    assert strategy._last_bar == bar
    assert strategy._eligible_bars_seen == 1


# --- Out of order ---


def test_older_bar_raises_out_of_order_error():
    strategy = _strategy()
    first = _bar(
        start=datetime(2026, 6, 15, 13, 45, tzinfo=UTC),
        end=datetime(2026, 6, 15, 14, 0, tzinfo=UTC),
    )
    strategy._advance(first)

    older = _bar(
        start=datetime(2026, 6, 15, 13, 30, tzinfo=UTC),
        end=datetime(2026, 6, 15, 13, 45, tzinfo=UTC),
    )
    with pytest.raises(OutOfOrderBarError):
        strategy._advance(older)

    assert strategy._last_bar == first
    assert strategy._eligible_bars_seen == 1


def test_overlapping_nonidentical_bar_raises_out_of_order_error():
    strategy = _strategy()
    first = _bar(
        start=datetime(2026, 6, 15, 13, 30, tzinfo=UTC),
        end=datetime(2026, 6, 15, 13, 45, tzinfo=UTC),
    )
    strategy._advance(first)

    overlapping = _bar(
        start=datetime(2026, 6, 15, 13, 35, tzinfo=UTC),
        end=datetime(2026, 6, 15, 13, 50, tzinfo=UTC),
    )
    with pytest.raises(OutOfOrderBarError):
        strategy._advance(overlapping)

    assert strategy._last_bar == first
    assert strategy._eligible_bars_seen == 1


# --- Forward gaps ---


def test_forward_gap_is_accepted():
    strategy = _strategy()
    first = _bar(
        start=datetime(2026, 6, 15, 13, 30, tzinfo=UTC),
        end=datetime(2026, 6, 15, 13, 45, tzinfo=UTC),
    )
    strategy._advance(first)

    gapped = _bar(
        start=datetime(2026, 6, 15, 15, 0, tzinfo=UTC),
        end=datetime(2026, 6, 15, 15, 15, tzinfo=UTC),
    )
    result = strategy._advance(gapped)

    assert result is True
    assert strategy._last_bar == gapped
    assert strategy._eligible_bars_seen == 2


# --- Instance isolation ---


def test_two_strategy_instances_have_independent_gate_state():
    strategy_a = _strategy(strategy_id="a")
    strategy_b = _strategy(strategy_id="b")

    bar = _bar()
    strategy_a._advance(bar)

    assert strategy_a._last_bar == bar
    assert strategy_a._eligible_bars_seen == 1
    assert strategy_b._last_bar is None
    assert strategy_b._eligible_bars_seen == 0


def test_ascending_identical_sequences_produce_identical_results_across_fresh_instances():
    first = _bar(is_partial=False)
    second = _next_bar(first, is_partial=False)
    third = _next_bar(second, is_partial=True)
    sequence = [first, second, third]

    strategy_1 = _strategy()
    strategy_2 = _strategy()

    results_1 = [strategy_1._advance(bar) for bar in sequence]
    results_2 = [strategy_2._advance(bar) for bar in sequence]

    assert results_1 == results_2 == [True, True, False]
    assert strategy_1._last_bar == strategy_2._last_bar == third
    assert strategy_1._eligible_bars_seen == strategy_2._eligible_bars_seen == 2


# --- Abstract interface unaffected ---


def test_on_bar_remains_the_only_abstract_method():
    assert Strategy.__abstractmethods__ == frozenset({"on_bar"})
