"""MergedDataFeed: merges multiple child DataFeeds into the single,
deterministically ordered stream the event engine consumes — the same
DataFeed abstraction backtest, paper, and live all implement (D1), so
nothing downstream can tell a merged replay from a single live feed.

Total order is (bar.end, symbol, timeframe) per docs/superpowers/specs/
2026-08-08-phase-8-backtesting-design.md's "Events and ordering": at a
given end timestamp, bars are delivered in that stable order, never in
child-registration order or arrival order.
"""

from __future__ import annotations

from datetime import datetime

from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe
from tradebot.data.feed import DataFeed


def _sort_key(bar: Bar) -> tuple[datetime, str, str, str, int]:
    timeframe: Timeframe = bar.timeframe
    return (bar.end, bar.symbol, timeframe.anchor.value, timeframe.unit.value, timeframe.amount)


class MergedDataFeed(DataFeed):
    """Merges `feeds` into one chronological stream ordered by
    (bar.end, symbol, timeframe), buffering at most one Bar per child at a
    time — never a child's full history — so streaming memory stays O(len
    (feeds)) regardless of how much history each child holds.

    Each child feed must itself be non-decreasing in bar.end; a child that
    ever moves backward is rejected immediately (ValueError) rather than
    silently reordered or dropped, since that would mean either its own
    upstream data or aggregation is broken. Equal successive ends from the
    same child are not a monotonicity violation.

    A child that returns None is marked exhausted and never polled again;
    next_bar() returns None once every child is exhausted, and keeps
    returning None on every subsequent call (idempotent exhaustion,
    mirroring DataFeed's own historical-replay contract).
    """

    def __init__(self, feeds: tuple[DataFeed, ...]) -> None:
        if type(feeds) is not tuple:
            raise TypeError(f"MergedDataFeed.feeds must be a tuple, got {type(feeds).__name__}")
        for index, feed in enumerate(feeds):
            if not isinstance(feed, DataFeed):
                raise TypeError(
                    f"MergedDataFeed.feeds[{index}] must be a DataFeed, got {type(feed).__name__}"
                )
        self._feeds = feeds
        self._buffers: list[Bar | None] = [None] * len(feeds)
        self._exhausted: list[bool] = [False] * len(feeds)
        self._last_ends: list[datetime | None] = [None] * len(feeds)

    def next_bar(self) -> Bar | None:
        self._fill_buffers()
        index = self._select_next_index()
        if index is None:
            return None
        bar = self._buffers[index]
        self._buffers[index] = None
        return bar

    def _fill_buffers(self) -> None:
        for index, feed in enumerate(self._feeds):
            if self._buffers[index] is not None or self._exhausted[index]:
                continue
            bar = feed.next_bar()
            if bar is None:
                self._exhausted[index] = True
                continue
            last_end = self._last_ends[index]
            if last_end is not None and bar.end < last_end:
                raise ValueError(
                    f"MergedDataFeed: child feed {index} moved backward: "
                    f"bar.end {bar.end!r} < previous end {last_end!r}"
                )
            self._last_ends[index] = bar.end
            self._buffers[index] = bar

    def _select_next_index(self) -> int | None:
        best_index: int | None = None
        best_key = None
        keys_seen: set[tuple[datetime, str, str, str, int]] = set()
        for index, bar in enumerate(self._buffers):
            if bar is None:
                continue
            key = _sort_key(bar)
            if key in keys_seen:
                raise ValueError(
                    "MergedDataFeed: duplicate canonical bar key across child feeds: " f"{key!r}"
                )
            keys_seen.add(key)
            if best_key is None or key < best_key:
                best_key = key
                best_index = index
        return best_index
