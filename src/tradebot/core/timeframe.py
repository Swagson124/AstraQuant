"""Canonical timeframe definitions shared by backtest and live.

A Timeframe is amount + unit + anchor, not a fixed set of instrument-specific
presets. `unit` and `anchor` are closed enums (legitimately fixed categories),
but the combination is parametrized so a new instrument gets a new timeframe
purely through config (e.g. "30min" in its strategies/*.yaml) — never by
adding a case to this file.

Anchor is derived from the symbol's market_type (see core.config.SymbolConfig),
not from the symbol's identity, so onboarding a new equity or crypto
instrument never requires touching this module:

- SESSION_OPEN: boundaries start at the exchange's session open for that date
  (from MarketCalendar) and repeat every `amount` `unit` until session close.
  The final bar of the session is a partial bar if the remaining session time
  is shorter than the nominal duration (e.g. a 6.5h session split into 4h
  bars yields one full 4h bar and one partial 2.5h bar) — this is expected,
  documented behavior, never silently dropped. Used for equities (SPY, QQQ,
  GLD, USO).
- CALENDAR: boundaries are wall-clock, anchored to UTC midnight, with no
  session concept — every bar has the nominal duration, never partial. Used
  for 24/7 instruments (BTC/USD).
"""

from __future__ import annotations

import re
from datetime import timedelta
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict

_CONFIG_STR_PATTERN = re.compile(r"^(?P<amount>\d+)(?P<unit>min|hour)$")


class TimeframeUnit(StrEnum):
    """The base unit a Timeframe's `amount` counts in."""

    MINUTE = "minute"
    HOUR = "hour"


class AnchorMode(StrEnum):
    """How a Timeframe's bar boundaries are anchored in time."""

    SESSION_OPEN = "session_open"
    CALENDAR = "calendar"


_UNIT_DURATIONS = {
    TimeframeUnit.MINUTE: timedelta(minutes=1),
    TimeframeUnit.HOUR: timedelta(hours=1),
}

_MARKET_TYPE_ANCHOR = {
    "equity": AnchorMode.SESSION_OPEN,
    "crypto": AnchorMode.CALENDAR,
}


class Timeframe(BaseModel):
    """An immutable amount+unit+anchor bar definition."""

    model_config = ConfigDict(frozen=True)

    amount: int
    unit: TimeframeUnit
    anchor: AnchorMode

    @property
    def nominal_duration(self) -> timedelta:
        """The bar's duration when not truncated by a session boundary."""
        return _UNIT_DURATIONS[self.unit] * self.amount

    @classmethod
    def parse_config_str(cls, value: str) -> tuple[int, TimeframeUnit]:
        """Parse an unambiguous config string like "15min" or "4hour".

        Only the exact suffixes "min" and "hour" are accepted (no "m"/"h"/"hr"
        synonyms) so the same string can never be read two ways.
        """
        match = _CONFIG_STR_PATTERN.match(value.strip().lower())
        if match is None:
            raise ValueError(
                f"Invalid timeframe string {value!r}: expected e.g. '15min' or '4hour'"
            )
        amount = int(match.group("amount"))
        if amount <= 0:
            raise ValueError(f"Timeframe amount must be positive, got {amount}")
        unit = TimeframeUnit.MINUTE if match.group("unit") == "min" else TimeframeUnit.HOUR
        return amount, unit

    @classmethod
    def from_config(cls, value: str, market_type: Literal["equity", "crypto"]) -> Timeframe:
        """Build a Timeframe from a config string and the symbol's market_type.

        This is the intended entry point for new instruments: declare a
        timeframe string in strategies/*.yaml and a market_type in
        settings.yaml — anchor is derived here, generically, every time.
        """
        amount, unit = cls.parse_config_str(value)
        return cls(amount=amount, unit=unit, anchor=_MARKET_TYPE_ANCHOR[market_type])
