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

from pydantic import BaseModel

from tradebot.core.models import Bar, Signal
from tradebot.core.timeframe import Timeframe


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
