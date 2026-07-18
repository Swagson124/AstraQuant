"""Poll for newly-closed bars — no websocket streaming, by design.

The shortest strategy timeframe is 15 minutes, so reliability matters more
than latency here: this module computes each timeframe's next bar-close
boundary using the same MarketCalendar/Timeframe logic backtest uses,
waits past it with a small buffer (provider processing lag), then fetches
the raw bars covering the window and aggregates them with the exact same
aggregate() function backtest calls — never a parallel live-only
aggregation path. Only fully-closed bars are ever returned, never a
partial/in-progress one.

Self-healing: each poll requests a slightly wider lookback than one bar's
width and dedupes against what this instance has already emitted, so a
missed or delayed poll (network blip, process restart) backfills on the
next successful one rather than needing a separate backfill mechanism.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Literal

from tradebot.core.calendar import MarketCalendar
from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe
from tradebot.data.aggregation import aggregate
from tradebot.data.alpaca_historical import AlpacaHistoricalClient

POLL_BUFFER_SECONDS = 10


def next_boundary(
    timeframe: Timeframe,
    after: datetime,
    calendar: MarketCalendar | None = None,
) -> datetime:
    """Return the next bar-close boundary for `timeframe` strictly after `after`."""
    if timeframe.anchor == AnchorMode.CALENDAR:
        return _next_calendar_boundary(timeframe, after)
    if calendar is None:
        raise ValueError("calendar is required for SESSION_OPEN timeframes")
    return _next_session_boundary(timeframe, after, calendar)


def _next_calendar_boundary(timeframe: Timeframe, after: datetime) -> datetime:
    nominal_seconds = timeframe.nominal_duration.total_seconds()
    next_index = int(after.timestamp() // nominal_seconds) + 1
    return datetime.fromtimestamp(next_index * nominal_seconds, tz=UTC)


def _next_session_boundary(
    timeframe: Timeframe, after: datetime, calendar: MarketCalendar
) -> datetime:
    nominal = timeframe.nominal_duration
    d = after.date()
    for _ in range(14):  # look ahead up to two weeks for the next trading day
        session = calendar.session_for_date(d)
        if session is not None and after < session.close:
            k = 1
            boundary = min(session.open + nominal, session.close)
            while boundary <= after:
                k += 1
                boundary = min(session.open + k * nominal, session.close)
            return boundary
        d += timedelta(days=1)
    raise ValueError(f"No trading session found within 14 days after {after.isoformat()}")


class LivePoller:
    """Polls one (symbol, timeframe) pair for newly-closed bars."""

    def __init__(
        self,
        symbol: str,
        market_type: Literal["equity", "crypto"],
        timeframe: Timeframe,
        historical_client: AlpacaHistoricalClient,
        calendar: MarketCalendar | None = None,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._symbol = symbol
        self._market_type = market_type
        self._timeframe = timeframe
        self._historical_client = historical_client
        self._calendar = calendar
        self._now = now
        self._sleep = sleep
        self._emitted_ends: set[datetime] = set()

    def wait_and_poll(self) -> list[Bar]:
        """Sleep until the next bar-close boundary, then poll_once()."""
        boundary = next_boundary(self._timeframe, self._now(), self._calendar)
        wait_seconds = (boundary - self._now()).total_seconds() + POLL_BUFFER_SECONDS
        if wait_seconds > 0:
            self._sleep(wait_seconds)
        return self.poll_once()

    def poll_once(self) -> list[Bar]:
        """Fetch+aggregate whatever newly-closed bar(s) exist right now.

        Returns bars in chronological order (oldest first) — there may be
        more than one if a previous poll was missed. Never returns a bar
        this instance has already returned, and never a bar still in
        progress (end > now).
        """
        now = self._now()
        lookback_start = (now - 2 * self._timeframe.nominal_duration).date()
        session_dates = [
            lookback_start + timedelta(days=i)
            for i in range((now.date() - lookback_start).days + 1)
        ]

        raw = self._historical_client.fetch_raw_bars(
            self._symbol, self._market_type, lookback_start, now.date(), calendar=self._calendar
        )
        bars = aggregate(
            raw,
            self._symbol,
            self._timeframe,
            calendar=self._calendar,
            session_dates=session_dates,
        )

        new_bars = sorted(
            (b for b in bars if b.end <= now and b.end not in self._emitted_ends),
            key=lambda b: b.end,
        )
        for b in new_bars:
            self._emitted_ends.add(b.end)
        return new_bars
