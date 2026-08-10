"""Tests for tradebot.strategies.base.Strategy: the abstract base every
concrete strategy subclasses (D2). on_bar() must remain the only abstract
method — see test_on_bar_is_the_only_abstract_method.

Also tests the registration-based strategy registry: no if/elif chain
anywhere selects a strategy class — config/strategies/*.yaml's
strategy_type is looked up in a dict populated purely by the
@register_strategy decorator.
"""

import importlib
import sys
from datetime import UTC, datetime

import pytest
import yaml
from pydantic import BaseModel

import tradebot.strategies.base as strategy_base
from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.core.timeframe import Timeframe
from tradebot.strategies.base import (
    Strategy,
    build_strategies_from_config,
    register_strategy,
)

FIFTEEN_MIN = Timeframe.from_config("15min", "equity")

_BUILTIN_STRATEGY_MODULES = (
    "tradebot.strategies.mean_reversion",
    "tradebot.strategies.momentum_breakout",
    "tradebot.strategies.trend_following",
)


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


# --- Registry ---


@pytest.fixture
def clean_registry():
    """Isolates registry mutations to one test — _STRATEGY_REGISTRY is
    module-level state Phase 6's real strategy files will also register
    into; a test registering a dummy class under a real strategy_type
    string must never leak into another test or a later real import."""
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


def _write_config_dir(tmp_path, strategy_entries: list[dict]):
    """Writes a full config/ directory (settings.yaml + strategies/*.yaml)
    under tmp_path — build_strategies_from_config() needs both, since
    symbol -> market_type only lives in settings.yaml (Timeframe.from_config
    requires it) and is deliberately never duplicated into strategy YAML."""
    (tmp_path / "settings.yaml").write_text(
        yaml.safe_dump(
            {
                "environment": "paper",
                "timezone": "UTC",
                "symbols": [{"symbol": "SPY", "market_type": "equity"}],
                "data": {"provider": "alpaca", "feed_tier": "iex"},
                "logging": {"level": "INFO", "format": "json"},
                "execution": {"crypto_protective_stop_limit_buffer_bps": 50},
            }
        ),
        encoding="utf-8",
    )
    strategies_dir = tmp_path / "strategies"
    strategies_dir.mkdir()
    for i, entry in enumerate(strategy_entries):
        (strategies_dir / f"strategy_{i}.yaml").write_text(yaml.safe_dump(entry), encoding="utf-8")
    return tmp_path


_MEAN_REVERSION_PARAMS = {
    "moving_average_period": 20,
    "entry_threshold_sigma": 1.5,
    "exit_target": "mean",
}


def test_register_strategy_adds_to_registry_and_returns_class_unchanged(clean_registry):
    @register_strategy("mean_reversion")
    class _RegisteredDummy(Strategy):
        def on_bar(self, bar: Bar) -> list[Signal]:
            return []

    assert clean_registry["mean_reversion"] is _RegisteredDummy


def test_register_strategy_rejects_duplicate_registration(clean_registry):
    """The safeguard this test proves has teeth: registering a second
    class under a strategy_type that's already taken must fail loudly,
    not silently overwrite the first registration."""

    @register_strategy("mean_reversion")
    class _First(Strategy):
        def on_bar(self, bar: Bar) -> list[Signal]:
            return []

    with pytest.raises(ValueError, match="already registered"):

        @register_strategy("mean_reversion")
        class _Second(Strategy):
            def on_bar(self, bar: Bar) -> list[Signal]:
                return []


def test_build_strategies_from_config_uses_registered_class(tmp_path, clean_registry):
    @register_strategy("mean_reversion")
    class _RegisteredDummy(Strategy):
        def on_bar(self, bar: Bar) -> list[Signal]:
            return []

    config_dir = _write_config_dir(
        tmp_path,
        [
            {
                "name": "dummy_registry_test",
                "symbol": "SPY",
                "strategy_type": "mean_reversion",
                "timeframe": "15min",
                "enabled": True,
                "parameters": _MEAN_REVERSION_PARAMS,
            }
        ],
    )

    strategies = build_strategies_from_config(config_dir)

    assert len(strategies) == 1
    strategy = strategies[0]
    assert isinstance(strategy, _RegisteredDummy)
    assert strategy.strategy_id == "dummy_registry_test"
    assert strategy.symbol == "SPY"
    assert strategy.timeframe == FIFTEEN_MIN
    assert strategy.parameters.moving_average_period == 20


def test_build_strategies_from_config_skips_disabled_strategies(tmp_path, clean_registry):
    @register_strategy("mean_reversion")
    class _RegisteredDummy(Strategy):
        def on_bar(self, bar: Bar) -> list[Signal]:
            return []

    config_dir = _write_config_dir(
        tmp_path,
        [
            {
                "name": "enabled_one",
                "symbol": "SPY",
                "strategy_type": "mean_reversion",
                "timeframe": "15min",
                "enabled": True,
                "parameters": _MEAN_REVERSION_PARAMS,
            },
            {
                "name": "disabled_one",
                "symbol": "SPY",
                "strategy_type": "mean_reversion",
                "timeframe": "15min",
                "enabled": False,
                "parameters": _MEAN_REVERSION_PARAMS,
            },
        ],
    )

    strategies = build_strategies_from_config(config_dir)

    assert [s.strategy_id for s in strategies] == ["enabled_one"]


def test_build_strategies_from_config_raises_for_unregistered_strategy_type(
    tmp_path, clean_registry
):
    """No class registered for "mean_reversion" in this isolated registry
    — must fail with a clear, actionable error, not skip silently or
    raise an opaque KeyError."""
    config_dir = _write_config_dir(
        tmp_path,
        [
            {
                "name": "orphaned",
                "symbol": "SPY",
                "strategy_type": "mean_reversion",
                "timeframe": "15min",
                "enabled": True,
                "parameters": _MEAN_REVERSION_PARAMS,
            }
        ],
    )

    with pytest.raises(ValueError, match="No strategy class registered"):
        build_strategies_from_config(config_dir)


def test_real_config_directory_currently_yields_no_strategies(clean_registry):
    """All 5 real config/strategies/*.yaml files are enabled: false today
    (none validated yet, Gate A pending) — build_strategies_from_config()
    against the real config/ directory must return an empty list, not
    error, regardless of what is or isn't registered."""
    assert build_strategies_from_config() == []
