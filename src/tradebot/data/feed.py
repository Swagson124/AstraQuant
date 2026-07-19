"""DataFeed: the single abstraction backtest replay and live polling both
implement (D1) — nothing downstream (a Strategy, the eventual engine) can
tell which mode produced a given Bar.

HistoricalDataFeed and LiveDataFeed are thin adapters over already-tested
Phase 3 code (AlpacaHistoricalClient, aggregate(), LivePoller) — neither
reimplements fetching, aggregation, or polling; they only adapt those
existing call shapes onto next_bar()'s one-bar-at-a-time contract.

The None-on-exhaustion asymmetry is deliberate, not an oversight:
historical replay is finite and terminates; a live feed isn't and
doesn't. A backtest loop is `while (bar := feed.next_bar()) is not None`;
a live loop is `while True`. Forcing symmetry would mean either falsely
claiming live trading ends, or making backtests block pointlessly.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections import deque
from datetime import date, timedelta
from typing import TYPE_CHECKING, Literal

from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe
from tradebot.data.aggregation import aggregate

if TYPE_CHECKING:
    from tradebot.core.calendar import MarketCalendar
    from tradebot.data.alpaca_historical import AlpacaHistoricalClient
    from tradebot.data.live_poller import LivePoller


class DataFeed(ABC):
    """Yields fully-closed bars for one (symbol, timeframe) pair, one at a
    time, in chronological order."""

    @abstractmethod
    def next_bar(self) -> Bar | None:
        """Return the next bar, or None once historical replay is
        exhausted. A live feed never returns None — it blocks (via
        whatever pacing its implementation uses) until a real bar exists.
        """
        raise NotImplementedError


class HistoricalDataFeed(DataFeed):
    """Replays [start, end] as fully-aggregated bars, pre-fetched once at
    construction — never returns a bar still in progress, since the whole
    range is already closed history by definition."""

    def __init__(
        self,
        symbol: str,
        market_type: Literal["equity", "crypto"],
        timeframe: Timeframe,
        historical_client: AlpacaHistoricalClient,
        start: date,
        end: date,
        calendar: MarketCalendar | None = None,
    ) -> None:
        self.symbol = symbol
        self.timeframe = timeframe
        raw_bars = historical_client.fetch_raw_bars(
            symbol, market_type, start, end, calendar=calendar
        )
        session_dates = (
            [start + timedelta(days=i) for i in range((end - start).days + 1)]
            if timeframe.anchor == AnchorMode.SESSION_OPEN
            else None
        )
        bars = aggregate(
            raw_bars, symbol, timeframe, calendar=calendar, session_dates=session_dates
        )
        self._bars = sorted(bars, key=lambda b: b.start)
        self._index = 0

    def next_bar(self) -> Bar | None:
        if self._index >= len(self._bars):
            return None
        bar = self._bars[self._index]
        self._index += 1
        return bar


class LiveDataFeed(DataFeed):
    """Wraps a LivePoller, flattening its possibly-multi-bar
    wait_and_poll() results (missed-poll backfill) into one bar per
    next_bar() call.

    Strict division of responsibility with LivePoller, deliberately not
    duplicated here: LivePoller owns all polling cadence and waiting — it
    computes the next bar-close boundary and sleeps until past it
    (data/live_poller.py's next_boundary()/wait_and_poll()). LiveDataFeed
    owns only buffering and one-bar-at-a-time delivery on top of whatever
    wait_and_poll() returns. This class contains no sleep, no time
    arithmetic, and no boundary computation of its own — if it ever
    needs any of those, that is a sign the responsibility split has been
    violated, not a reason to add them here.
    """

    def __init__(self, poller: LivePoller) -> None:
        self._poller = poller
        self._buffer: deque[Bar] = deque()

    def next_bar(self) -> Bar:
        while not self._buffer:
            self._buffer.extend(self._poller.wait_and_poll())
        return self._buffer.popleft()
