"""Strategy: the abstract base every trading strategy subclasses (D2).

Strategies emit Signals only — never a sized Order, never a broker call,
never portfolio state. on_bar() is the sole abstract method a concrete
strategy must implement; nothing else may become required, so adding a
strategy is always exactly "subclass Strategy, implement on_bar(),
register it" (CLAUDE.md D2/D3) — never a wider interface to satisfy.

Isolation is structural, not conventional: this module (and everything
else under strategies/) may depend on core.models, core.timeframe, and
core.config — never on brokers/, execution/, portfolio/, or risk/.
tests/test_architecture_boundaries.py scans every file in this package
for exactly those four imports; a strategy that tried to size a position
or call a broker directly would have nowhere to import that logic from.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path

from pydantic import BaseModel

from tradebot.core.config import DEFAULT_CONFIG_DIR, load_settings, load_strategy_configs
from tradebot.core.models import Bar, Signal
from tradebot.core.timeframe import Timeframe
from tradebot.strategies.errors import (
    BarContextMismatchError,
    ConflictingBarError,
    OutOfOrderBarError,
)


class Strategy(ABC):
    """A single strategy's decision logic for one (symbol, timeframe).

    Constructed from a strategy's identity and its own validated
    parameters — never global state, never a reference to a broker,
    journal, or risk component.
    """

    def __init__(
        self,
        strategy_id: str,
        symbol: str,
        timeframe: Timeframe,
        parameters: BaseModel,
    ) -> None:
        self.strategy_id = strategy_id
        self.symbol = symbol
        self.timeframe = timeframe
        self.parameters = parameters
        self._last_bar: Bar | None = None
        self._eligible_bars_seen: int = 0

    def _advance(self, bar: Bar) -> bool:
        """Shared bar validation/gating gate (PROJECT.md §13.2), called
        first inside every concrete on_bar(). Returns True only for a
        newly-accepted, non-partial bar (i.e. a bar concrete strategy
        logic should process); False for an identical duplicate or an
        accepted partial bar. Raises before any state mutation on a
        context mismatch, a conflicting same-interval bar, or an
        out-of-order bar.
        """
        if bar.symbol != self.symbol or bar.timeframe != self.timeframe:
            raise BarContextMismatchError(self.strategy_id, self.symbol, self.timeframe, bar)

        last_bar = self._last_bar
        if last_bar is not None:
            same_interval = bar.start == last_bar.start and bar.end == last_bar.end
            if same_interval:
                if bar == last_bar:
                    return False
                raise ConflictingBarError(self.strategy_id, last_bar, bar)
            if bar.start < last_bar.end:
                raise OutOfOrderBarError(self.strategy_id, last_bar, bar)

        self._last_bar = bar
        if bar.is_partial:
            return False
        self._eligible_bars_seen += 1
        return True

    @abstractmethod
    def on_bar(self, bar: Bar) -> list[Signal]:
        """Process one new, fully-closed bar for this strategy's own
        symbol/timeframe and return zero or more Signals describing a
        decision to enter or exit a position.

        Never returns, computes, or references a quantity, price, order,
        or broker call — see core.models.Signal's docstring for why
        that's structural, not a convention. The only abstract method on
        this class; a concrete strategy must never require another
        override to be usable.
        """
        raise NotImplementedError


_STRATEGY_REGISTRY: dict[str, type[Strategy]] = {}


def register_strategy(strategy_type: str):
    """Class decorator: register a concrete Strategy subclass against a
    strategy_type string — config/strategies/*.yaml's strategy_type field
    is the only thing that ever selects which class runs. No if/elif
    chain exists anywhere that hardcodes strategy selection; adding a new
    strategy type means adding a new decorated file, nothing else.
    """

    def _decorator(strategy_cls: type[Strategy]) -> type[Strategy]:
        if strategy_type in _STRATEGY_REGISTRY:
            raise ValueError(
                f"strategy_type {strategy_type!r} is already registered to "
                f"{_STRATEGY_REGISTRY[strategy_type].__name__} — cannot also "
                f"register {strategy_cls.__name__} under the same type"
            )
        _STRATEGY_REGISTRY[strategy_type] = strategy_cls
        return strategy_cls

    return _decorator


def build_strategies_from_config(config_dir: Path = DEFAULT_CONFIG_DIR) -> list[Strategy]:
    """Instantiate every *enabled* strategy declared in
    config/strategies/*.yaml, dispatched to its registered class purely
    by strategy_type — this function contains no strategy-specific logic
    of its own. Disabled strategies (Gate A not yet passed) are skipped,
    not instantiated inert.

    symbol -> market_type (needed to resolve a real Timeframe, since
    equity/crypto anchor differently — core.timeframe) lives only in
    settings.yaml, deliberately never duplicated into strategy YAML.
    """
    from tradebot.strategies.registry_bootstrap import bootstrap_strategy_registry

    bootstrap_strategy_registry()

    settings = load_settings(config_dir)
    market_type_by_symbol = {s.symbol: s.market_type for s in settings.symbols}

    strategies: list[Strategy] = []
    for config in load_strategy_configs(config_dir):
        if not config.enabled:
            continue

        strategy_cls = _STRATEGY_REGISTRY.get(config.strategy_type)
        if strategy_cls is None:
            raise ValueError(
                f"No strategy class registered for strategy_type "
                f"{config.strategy_type!r} (from {config.name!r}) — register one "
                f"with @register_strategy({config.strategy_type!r})"
            )

        market_type = market_type_by_symbol.get(config.symbol)
        if market_type is None:
            raise ValueError(
                f"Strategy {config.name!r} trades {config.symbol!r}, which has no "
                "market_type entry in config/settings.yaml's symbols list"
            )

        timeframe = Timeframe.from_config(config.timeframe, market_type)
        strategies.append(
            strategy_cls(
                strategy_id=config.name,
                symbol=config.symbol,
                timeframe=timeframe,
                parameters=config.parameters,
            )
        )

    return strategies
