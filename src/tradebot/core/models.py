"""Core domain models.

Only Bar exists so far — Signal/Order/Fill/Position are added in the phases
that need them (strategies, execution, portfolio), not preemptively.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.core.timeframe import Timeframe


class Bar(BaseModel):
    """A single OHLCV bar for one symbol and timeframe.

    start/end are always timezone-aware UTC (CLAUDE.md rule #6). is_partial
    marks a bar shorter than its timeframe's nominal_duration — this is
    expected at the end of a session-anchored equity session (see
    Timeframe's SESSION_OPEN docstring), and must never be dropped or
    treated as an error by anything that consumes bars.
    """

    model_config = ConfigDict(frozen=True)

    symbol: str
    timeframe: Timeframe
    start: datetime
    end: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    is_partial: bool = False

    @model_validator(mode="after")
    def _validate(self) -> Bar:
        for field_name, value in (("start", self.start), ("end", self.end)):
            if value.tzinfo is None or value.utcoffset() != timedelta(0):
                raise ValueError(f"Bar.{field_name} must be timezone-aware UTC, got {value!r}")
        if self.end <= self.start:
            raise ValueError(f"Bar.end ({self.end}) must be after Bar.start ({self.start})")
        if self.high < max(self.open, self.close, self.low):
            raise ValueError(f"Bar.high ({self.high}) must be >= open/close/low")
        if self.low > min(self.open, self.close, self.high):
            raise ValueError(f"Bar.low ({self.low}) must be <= open/close/high")
        if self.volume < 0:
            raise ValueError(f"Bar.volume must be >= 0, got {self.volume}")
        return self
