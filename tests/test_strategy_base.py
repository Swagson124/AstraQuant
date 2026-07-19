"""Tests for tradebot.strategies.base.Strategy: the abstract base every
concrete strategy subclasses (D2). on_bar() must remain the only abstract
method — see test_on_bar_is_the_only_abstract_method."""

from datetime import UTC, datetime

import pytest
from pydantic import BaseModel

from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.core.timeframe import Timeframe
from tradebot.strategies.base import Strategy

FIFTEEN_MIN = Timeframe.from_config("15min", "equity")


class _DummyParameters(BaseModel):
    threshold: float = 1.0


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


class _ConcreteStrategy(Strategy):
    """Minimal working Strategy for testing the base class's own
    behavior — not a real trading strategy."""

    def on_bar(self, bar: Bar) -> list[Signal]:
        return [
            Signal(
                strategy_id=self.strategy_id,
                symbol=self.symbol,
                timeframe=self.timeframe,
                action=SignalAction.ENTER_LONG,
                decision_time=bar.end,
            )
        ]


def _strategy(**overrides) -> _ConcreteStrategy:
    defaults = dict(
        strategy_id="test_strategy",
        symbol="SPY",
        timeframe=FIFTEEN_MIN,
        parameters=_DummyParameters(),
    )
    defaults.update(overrides)
    return _ConcreteStrategy(**defaults)


# --- Abstractness ---


def test_strategy_cannot_be_instantiated_directly():
    with pytest.raises(TypeError):
        Strategy(
            strategy_id="x", symbol="SPY", timeframe=FIFTEEN_MIN, parameters=_DummyParameters()
        )


def test_on_bar_is_the_only_abstract_method():
    """The explicit constraint this step requires: on_bar() must remain
    the only abstract strategy interface — a regression here means
    someone added a second required override."""
    assert Strategy.__abstractmethods__ == frozenset({"on_bar"})


def test_concrete_strategy_without_on_bar_cannot_be_instantiated():
    class _MissingOnBar(Strategy):
        pass

    with pytest.raises(TypeError):
        _MissingOnBar(
            strategy_id="x", symbol="SPY", timeframe=FIFTEEN_MIN, parameters=_DummyParameters()
        )


# --- Construction ---


def test_concrete_strategy_stores_identity_and_parameters():
    strategy = _strategy()
    assert strategy.strategy_id == "test_strategy"
    assert strategy.symbol == "SPY"
    assert strategy.timeframe == FIFTEEN_MIN
    assert strategy.parameters.threshold == 1.0


# --- on_bar ---


def test_on_bar_returns_a_list_of_signals():
    strategy = _strategy()
    signals = strategy.on_bar(_bar())
    assert len(signals) == 1
    assert isinstance(signals[0], Signal)
    assert signals[0].strategy_id == "test_strategy"
    assert signals[0].symbol == "SPY"
    assert signals[0].action == SignalAction.ENTER_LONG


def test_on_bar_can_return_no_signals():
    class _SilentStrategy(Strategy):
        def on_bar(self, bar: Bar) -> list[Signal]:
            return []

    strategy = _SilentStrategy(
        strategy_id="silent", symbol="SPY", timeframe=FIFTEEN_MIN, parameters=_DummyParameters()
    )
    assert strategy.on_bar(_bar()) == []
