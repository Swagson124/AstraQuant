"""Tests for tradebot.data.feed: DataFeed, HistoricalDataFeed, LiveDataFeed.

HistoricalDataFeed and LiveDataFeed are thin adapters over the real,
already-tested aggregate() function and LivePoller — these tests exercise
that real wiring (a fake historical client feeding real aggregation logic;
a fake poller exercising the real buffering logic), not a fully mocked
pipeline, so the adapter's own behavior is what's actually being proven.
"""

from datetime import UTC, date, datetime

import pytest

from tradebot.core.calendar import MarketCalendar, Session
from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.data.feed import DataFeed, HistoricalDataFeed, LiveDataFeed

ONE_MIN_CALENDAR = Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)
FIFTEEN_MIN_EQUITY = Timeframe.from_config("15min", "equity")


def _raw_bar(start: datetime, close: float = 100.0) -> Bar:
    from datetime import timedelta

    return Bar(
        symbol="BTC/USD",
        timeframe=Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR),
        start=start,
        end=start + timedelta(minutes=1),
        open=close,
        high=close + 1,
        low=close - 1,
        close=close,
        volume=10.0,
    )


class _FakeHistoricalClient:
    """Duck-typed to AlpacaHistoricalClient's public fetch_raw_bars() —
    the only method HistoricalDataFeed depends on."""

    def __init__(self, raw_bars: list[Bar]):
        self._raw_bars = raw_bars
        self.calls: list[tuple] = []

    def fetch_raw_bars(self, symbol, market_type, start, end, calendar=None):
        self.calls.append((symbol, market_type, start, end))
        return self._raw_bars


class _FixedCalendarBackend:
    def __init__(self, sessions: dict):
        self._sessions = sessions

    def get_sessions(self, start, end):
        return {d: s for d, s in self._sessions.items() if start <= d <= end}


# --- DataFeed: abstractness ---


def test_data_feed_cannot_be_instantiated_directly():
    with pytest.raises(TypeError):
        DataFeed()


def test_next_bar_is_the_only_abstract_method():
    assert DataFeed.__abstractmethods__ == frozenset({"next_bar"})


# --- HistoricalDataFeed ---


def test_historical_data_feed_replays_bars_in_chronological_order():
    raw = [
        _raw_bar(datetime(2026, 6, 15, 10, 0, tzinfo=UTC), close=100.0),
        _raw_bar(datetime(2026, 6, 15, 10, 1, tzinfo=UTC), close=101.0),
        _raw_bar(datetime(2026, 6, 15, 10, 2, tzinfo=UTC), close=102.0),
    ]
    client = _FakeHistoricalClient(raw)
    feed = HistoricalDataFeed(
        symbol="BTC/USD",
        market_type="crypto",
        timeframe=ONE_MIN_CALENDAR,
        historical_client=client,
        start=date(2026, 6, 15),
        end=date(2026, 6, 15),
    )

    first = feed.next_bar()
    second = feed.next_bar()
    third = feed.next_bar()

    assert [b.close for b in (first, second, third)] == [100.0, 101.0, 102.0]
    assert first.start < second.start < third.start


def test_historical_data_feed_returns_none_when_exhausted():
    client = _FakeHistoricalClient([_raw_bar(datetime(2026, 6, 15, 10, 0, tzinfo=UTC))])
    feed = HistoricalDataFeed(
        symbol="BTC/USD",
        market_type="crypto",
        timeframe=ONE_MIN_CALENDAR,
        historical_client=client,
        start=date(2026, 6, 15),
        end=date(2026, 6, 15),
    )

    assert feed.next_bar() is not None
    assert feed.next_bar() is None


def test_historical_data_feed_exhaustion_is_idempotent():
    """None isn't a one-shot signal — every call after exhaustion must
    keep returning None, not raise or resurrect stale state."""
    client = _FakeHistoricalClient([_raw_bar(datetime(2026, 6, 15, 10, 0, tzinfo=UTC))])
    feed = HistoricalDataFeed(
        symbol="BTC/USD",
        market_type="crypto",
        timeframe=ONE_MIN_CALENDAR,
        historical_client=client,
        start=date(2026, 6, 15),
        end=date(2026, 6, 15),
    )
    feed.next_bar()
    assert feed.next_bar() is None
    assert feed.next_bar() is None
    assert feed.next_bar() is None


def test_historical_data_feed_returns_none_with_no_data_at_all():
    client = _FakeHistoricalClient([])
    feed = HistoricalDataFeed(
        symbol="BTC/USD",
        market_type="crypto",
        timeframe=ONE_MIN_CALENDAR,
        historical_client=client,
        start=date(2026, 6, 15),
        end=date(2026, 6, 15),
    )
    assert feed.next_bar() is None


def test_historical_data_feed_session_anchored_equity_uses_calendar():
    """Real aggregate()'s SESSION_OPEN path, not the simpler CALENDAR one
    — proves HistoricalDataFeed wires the calendar/session_dates through
    correctly for equities, exactly as backtest aggregation already does."""
    session = Session(
        open=datetime(2026, 6, 15, 13, 30, tzinfo=UTC),
        close=datetime(2026, 6, 15, 14, 0, tzinfo=UTC),
    )
    calendar = MarketCalendar(_FixedCalendarBackend({date(2026, 6, 15): session}))
    raw = [
        Bar(
            symbol="SPY",
            timeframe=Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR),
            start=datetime(2026, 6, 15, 13, 30, tzinfo=UTC),
            end=datetime(2026, 6, 15, 13, 31, tzinfo=UTC),
            open=450.0,
            high=451.0,
            low=449.0,
            close=450.5,
            volume=100.0,
        ),
        Bar(
            symbol="SPY",
            timeframe=Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR),
            start=datetime(2026, 6, 15, 13, 45, tzinfo=UTC),
            end=datetime(2026, 6, 15, 13, 46, tzinfo=UTC),
            open=451.0,
            high=452.0,
            low=450.0,
            close=451.5,
            volume=100.0,
        ),
    ]
    client = _FakeHistoricalClient(raw)
    feed = HistoricalDataFeed(
        symbol="SPY",
        market_type="equity",
        timeframe=FIFTEEN_MIN_EQUITY,
        historical_client=client,
        start=date(2026, 6, 15),
        end=date(2026, 6, 15),
        calendar=calendar,
    )

    first = feed.next_bar()
    second = feed.next_bar()

    assert first.start == datetime(2026, 6, 15, 13, 30, tzinfo=UTC)
    assert second.start == datetime(2026, 6, 15, 13, 45, tzinfo=UTC)
    assert feed.next_bar() is None


def test_historical_data_feed_session_open_without_calendar_raises():
    with pytest.raises(ValueError, match="calendar"):
        HistoricalDataFeed(
            symbol="SPY",
            market_type="equity",
            timeframe=FIFTEEN_MIN_EQUITY,
            historical_client=_FakeHistoricalClient([]),
            start=date(2026, 6, 15),
            end=date(2026, 6, 15),
            calendar=None,
        )


# --- LiveDataFeed ---


class _FakePoller:
    """Replays a scripted sequence of wait_and_poll() return values —
    LiveDataFeed depends only on this one method."""

    def __init__(self, sequence: list[list[Bar]]):
        self._sequence = list(sequence)
        self.call_count = 0

    def wait_and_poll(self) -> list[Bar]:
        self.call_count += 1
        return self._sequence.pop(0)


def test_live_data_feed_yields_a_multi_bar_poll_one_at_a_time():
    bars = [
        _raw_bar(datetime(2026, 6, 15, 10, 0, tzinfo=UTC), close=1.0),
        _raw_bar(datetime(2026, 6, 15, 10, 1, tzinfo=UTC), close=2.0),
        _raw_bar(datetime(2026, 6, 15, 10, 2, tzinfo=UTC), close=3.0),
    ]
    poller = _FakePoller([bars])
    feed = LiveDataFeed(poller)

    result = [feed.next_bar() for _ in range(3)]

    assert [b.close for b in result] == [1.0, 2.0, 3.0]
    assert poller.call_count == 1  # buffer drained before polling again


def test_live_data_feed_polls_again_once_buffer_drains():
    bar1 = _raw_bar(datetime(2026, 6, 15, 10, 0, tzinfo=UTC), close=1.0)
    bar2 = _raw_bar(datetime(2026, 6, 15, 10, 1, tzinfo=UTC), close=2.0)
    poller = _FakePoller([[bar1], [bar2]])
    feed = LiveDataFeed(poller)

    first = feed.next_bar()
    second = feed.next_bar()

    assert first.close == 1.0
    assert second.close == 2.0
    assert poller.call_count == 2


def test_live_data_feed_never_returns_none_retrying_through_empty_polls():
    """The safeguard proven by intentional failure: two consecutive empty
    polls (a real, documented LivePoller possibility — a boundary passed
    but no new bar available yet) must not make next_bar() return None or
    raise; it must keep polling until a real bar exists."""
    bar = _raw_bar(datetime(2026, 6, 15, 10, 0, tzinfo=UTC), close=42.0)
    poller = _FakePoller([[], [], [bar]])
    feed = LiveDataFeed(poller)

    result = feed.next_bar()

    assert result is not None
    assert result.close == 42.0
    assert poller.call_count == 3
