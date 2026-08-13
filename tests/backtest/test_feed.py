"""Tests for tradebot.backtest.feed.MergedDataFeed: deterministic,
streaming, chronological merge of multiple child DataFeeds.
"""

from datetime import UTC, datetime, timedelta

import pytest

from tradebot.backtest.feed import MergedDataFeed
from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.data.feed import DataFeed

ONE_MIN = Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)
FIVE_MIN = Timeframe(amount=5, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)


def _bar(symbol: str, end: datetime, timeframe: Timeframe = ONE_MIN, close: float = 100.0) -> Bar:
    return Bar(
        symbol=symbol,
        timeframe=timeframe,
        start=end - timeframe.nominal_duration,
        end=end,
        open=close,
        high=close + 1,
        low=close - 1,
        close=close,
        volume=10.0,
    )


class _ListFeed(DataFeed):
    """A fake DataFeed replaying a fixed list of bars, tracking how many
    times next_bar() was actually called (to prove streaming: no eager
    full-history buffering)."""

    def __init__(self, bars: list[Bar]):
        self._bars = list(bars)
        self._index = 0
        self.call_count = 0

    def next_bar(self) -> Bar | None:
        self.call_count += 1
        if self._index >= len(self._bars):
            return None
        bar = self._bars[self._index]
        self._index += 1
        return bar


T0 = datetime(2026, 6, 15, 14, 0, tzinfo=UTC)


def test_merged_data_feed_is_a_data_feed():
    assert isinstance(MergedDataFeed(()), DataFeed)


def test_merged_data_feed_empty_feeds_returns_none():
    feed = MergedDataFeed(())
    assert feed.next_bar() is None
    assert feed.next_bar() is None


def test_merged_data_feed_rejects_non_tuple_feeds():
    with pytest.raises(TypeError):
        MergedDataFeed([_ListFeed([])])


def test_merged_data_feed_rejects_non_datafeed_element():
    with pytest.raises(TypeError):
        MergedDataFeed(("not a feed",))


def test_merged_data_feed_single_child_replays_in_order():
    bars = [
        _bar("SPY", T0),
        _bar("SPY", T0 + timedelta(minutes=1)),
        _bar("SPY", T0 + timedelta(minutes=2)),
    ]
    feed = MergedDataFeed((_ListFeed(bars),))

    result = [feed.next_bar() for _ in range(3)]

    assert [b.end for b in result] == [b.end for b in bars]
    assert feed.next_bar() is None


def test_merged_data_feed_merges_two_children_by_end_ascending():
    spy_feed = _ListFeed([_bar("SPY", T0), _bar("SPY", T0 + timedelta(minutes=2))])
    qqq_feed = _ListFeed(
        [_bar("QQQ", T0 + timedelta(minutes=1)), _bar("QQQ", T0 + timedelta(minutes=3))]
    )
    feed = MergedDataFeed((spy_feed, qqq_feed))

    result = [feed.next_bar() for _ in range(4)]

    assert [(b.symbol, b.end) for b in result] == [
        ("SPY", T0),
        ("QQQ", T0 + timedelta(minutes=1)),
        ("SPY", T0 + timedelta(minutes=2)),
        ("QQQ", T0 + timedelta(minutes=3)),
    ]
    assert feed.next_bar() is None


def test_merged_data_feed_breaks_ties_at_equal_end_by_symbol_ascending():
    feed_a = _ListFeed([_bar("MSFT", T0)])
    feed_b = _ListFeed([_bar("AAPL", T0)])
    feed = MergedDataFeed((feed_a, feed_b))

    first = feed.next_bar()
    second = feed.next_bar()

    assert (first.symbol, second.symbol) == ("AAPL", "MSFT")


def test_merged_data_feed_ordering_is_deterministic_regardless_of_child_order():
    spy_bar = _bar("SPY", T0)
    qqq_bar = _bar("QQQ", T0)

    forward = MergedDataFeed((_ListFeed([spy_bar]), _ListFeed([qqq_bar])))
    reversed_ = MergedDataFeed((_ListFeed([qqq_bar]), _ListFeed([spy_bar])))

    forward_order = [forward.next_bar().symbol, forward.next_bar().symbol]
    reversed_order = [reversed_.next_bar().symbol, reversed_.next_bar().symbol]

    assert forward_order == reversed_order == ["QQQ", "SPY"]


@pytest.mark.parametrize("reverse", (False, True))
def test_merged_data_feed_rejects_equal_canonical_keys_across_children(reverse):
    first = _bar("SPY", T0)
    second = first.model_copy(update={"close": first.close + 1, "high": first.high + 1})
    children = [_ListFeed([first]), _ListFeed([second])]
    if reverse:
        children.reverse()

    feed = MergedDataFeed(tuple(children))

    with pytest.raises(ValueError, match="duplicate canonical bar key"):
        feed.next_bar()


def test_merged_data_feed_buffers_at_most_one_bar_per_child():
    bars = [_bar("SPY", T0 + timedelta(minutes=i)) for i in range(5)]
    child = _ListFeed(bars)
    feed = MergedDataFeed((child,))

    feed.next_bar()
    assert child.call_count == 1  # only pulled exactly the one bar delivered so far

    feed.next_bar()
    assert child.call_count == 2


def test_merged_data_feed_stops_polling_an_exhausted_child():
    child = _ListFeed([_bar("SPY", T0)])
    feed = MergedDataFeed((child,))

    feed.next_bar()
    assert feed.next_bar() is None
    calls_after_first_none = child.call_count
    assert feed.next_bar() is None
    assert feed.next_bar() is None
    assert child.call_count == calls_after_first_none  # exhaustion is remembered, not re-polled


def test_merged_data_feed_exhaustion_is_idempotent():
    feed = MergedDataFeed((_ListFeed([_bar("SPY", T0)]),))
    feed.next_bar()
    assert feed.next_bar() is None
    assert feed.next_bar() is None
    assert feed.next_bar() is None


def test_merged_data_feed_one_exhausted_child_does_not_block_the_other():
    spy_feed = _ListFeed([_bar("SPY", T0)])
    qqq_feed = _ListFeed(
        [_bar("QQQ", T0 + timedelta(minutes=1)), _bar("QQQ", T0 + timedelta(minutes=2))]
    )
    feed = MergedDataFeed((spy_feed, qqq_feed))

    result = [feed.next_bar() for _ in range(3)]

    assert [(b.symbol, b.end) for b in result] == [
        ("SPY", T0),
        ("QQQ", T0 + timedelta(minutes=1)),
        ("QQQ", T0 + timedelta(minutes=2)),
    ]
    assert feed.next_bar() is None


def test_merged_data_feed_rejects_child_moving_backward():
    child = _ListFeed(
        [_bar("SPY", T0 + timedelta(minutes=2)), _bar("SPY", T0 + timedelta(minutes=1))]
    )
    feed = MergedDataFeed((child,))

    feed.next_bar()
    with pytest.raises(ValueError):
        feed.next_bar()


def test_merged_data_feed_allows_child_repeating_the_same_end():
    """Backward is rejected; an equal end (e.g. two same-instant bars from
    one child in an unusual feed) is not itself a monotonicity violation."""
    child = _ListFeed([_bar("SPY", T0), _bar("SPY", T0)])
    feed = MergedDataFeed((child,))

    first = feed.next_bar()
    second = feed.next_bar()

    assert first.end == second.end == T0
