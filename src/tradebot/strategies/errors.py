"""Exceptions raised by Strategy._advance()'s bar-validation/gating gate
(PROJECT.md §13.2).

All three specific errors derive from StrategyInputError so a caller can
catch broadly ("any bad input to a strategy") or narrowly (a specific
failure mode) as needed. Per the fail-stop contract (PROJECT.md §13.9),
none of these are recoverable within a single strategy-processing run —
raising one always happens before any state mutation.
"""

from __future__ import annotations

from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe


class StrategyInputError(Exception):
    """Base class for all bar-input validation failures raised by
    Strategy._advance()."""


class BarContextMismatchError(StrategyInputError):
    """Raised when a bar's symbol or timeframe doesn't match the strategy
    instance's own (symbol, timeframe) identity — including the very
    first bar an instance ever sees."""

    def __init__(
        self, strategy_id: str, expected_symbol: str, expected_timeframe: Timeframe, bar: Bar
    ) -> None:
        self.strategy_id = strategy_id
        self.expected_symbol = expected_symbol
        self.expected_timeframe = expected_timeframe
        self.bar_symbol = bar.symbol
        self.bar_timeframe = bar.timeframe
        super().__init__(
            f"strategy {strategy_id!r} expects symbol={expected_symbol!r} "
            f"timeframe={expected_timeframe!r}, but received a bar with "
            f"symbol={bar.symbol!r} timeframe={bar.timeframe!r}"
        )


class ConflictingBarError(StrategyInputError):
    """Raised when a new bar shares its predecessor's (start, end)
    interval but differs in at least one other field (OHLCV, is_partial,
    etc.) — an interval must never be reported two different ways."""

    def __init__(self, strategy_id: str, last_bar: Bar, bar: Bar) -> None:
        self.strategy_id = strategy_id
        self.last_bar = last_bar
        self.bar = bar
        super().__init__(
            f"strategy {strategy_id!r} received a bar for interval "
            f"[{bar.start.isoformat()}, {bar.end.isoformat()}) that conflicts "
            f"with the previously accepted bar for the same interval: "
            f"previous={last_bar!r} new={bar!r}"
        )


class OutOfOrderBarError(StrategyInputError):
    """Raised when a new, non-identical bar starts before the previously
    accepted bar's end — an older or overlapping interval arriving after
    a later one has already been accepted."""

    def __init__(self, strategy_id: str, last_bar: Bar, bar: Bar) -> None:
        self.strategy_id = strategy_id
        self.last_bar = last_bar
        self.bar = bar
        super().__init__(
            f"strategy {strategy_id!r} received bar interval "
            f"[{bar.start.isoformat()}, {bar.end.isoformat()}) which starts "
            f"before the previously accepted bar's end "
            f"({last_bar.end.isoformat()}): previous interval "
            f"[{last_bar.start.isoformat()}, {last_bar.end.isoformat()})"
        )
