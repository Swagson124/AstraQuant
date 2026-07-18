"""Tests for tradebot.data.live_poller: boundary computation and polling."""

from datetime import UTC, date, datetime, timedelta

import pytest

from tradebot.core.calendar import MarketCalendar, Session
from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe
from tradebot.data.aggregation import RAW_MINUTE
from tradebot.data.live_poller import LivePoller, next_boundary

ONE_HOUR_CRYPTO = Timeframe.from_config("1hour", "crypto")
FIFTEEN_MIN = Timeframe.from_config("15min", "equity")

MONDAY = date(2026, 6, 15)
TUESDAY = date(2026, 6, 16)
SESSION = Session(
    open=datetime(2026, 6, 15, 13, 30, tzinfo=UTC),
    close=datetime(2026, 6, 15, 20, 0, tzinfo=UTC),
)
NEXT_SESSION = Session(
    open=datetime(2026, 6, 16, 13, 30, tzinfo=UTC),
    close=datetime(2026, 6, 16, 20, 0, tzinfo=UTC),
)


class _FixedCalendarBackend:
    def __init__(self, sessions: dict):
        self._sessions = sessions

    def get_sessions(self, start, end):
        return {d: s for d, s in self._sessions.items() if start <= d <= end}


def _calendar(tmp_path) -> MarketCalendar:
    return MarketCalendar(
        _FixedCalendarBackend({MONDAY: SESSION, TUESDAY: NEXT_SESSION}), cache_dir=tmp_path
    )


class _FakeHistoricalClient:
    def __init__(self, bars: list[Bar]):
        self._bars = bars
        self.calls = []

    def fetch_raw_bars(self, symbol, market_type, start, end, calendar=None):
        self.calls.append((symbol, market_type, start, end))
        return [b for b in self._bars if start <= b.start.date() <= end]


def _minute_bars(start: datetime, count: int):
    return [
        Bar(
            symbol="SPY",
            timeframe=RAW_MINUTE,
            start=start + timedelta(minutes=i),
            end=start + timedelta(minutes=i + 1),
            open=100.0,
            high=100.5,
            low=99.5,
            close=100.2,
            volume=100.0,
        )
        for i in range(count)
    ]


# --- next_boundary: CALENDAR anchor ---


def test_next_calendar_boundary_mid_hour():
    after = datetime(2026, 6, 15, 10, 20, tzinfo=UTC)
    assert next_boundary(ONE_HOUR_CRYPTO, after) == datetime(2026, 6, 15, 11, 0, tzinfo=UTC)


def test_next_calendar_boundary_exactly_on_boundary():
    after = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    assert next_boundary(ONE_HOUR_CRYPTO, after) == datetime(2026, 6, 15, 11, 0, tzinfo=UTC)


# --- next_boundary: SESSION_OPEN anchor ---


def test_next_session_boundary_before_open(tmp_path):
    after = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)  # before 13:30 open
    boundary = next_boundary(FIFTEEN_MIN, after, calendar=_calendar(tmp_path))
    assert boundary == datetime(2026, 6, 15, 13, 45, tzinfo=UTC)  # first 15min window's close


def test_next_session_boundary_mid_session(tmp_path):
    after = datetime(2026, 6, 15, 13, 40, tzinfo=UTC)  # 10 min into first window
    boundary = next_boundary(FIFTEEN_MIN, after, calendar=_calendar(tmp_path))
    assert boundary == datetime(2026, 6, 15, 13, 45, tzinfo=UTC)


def test_next_session_boundary_after_close_rolls_to_next_day(tmp_path):
    after = datetime(2026, 6, 15, 21, 0, tzinfo=UTC)  # after 20:00 close
    boundary = next_boundary(FIFTEEN_MIN, after, calendar=_calendar(tmp_path))
    assert boundary == datetime(2026, 6, 16, 13, 45, tzinfo=UTC)


def test_session_boundary_without_calendar_raises():
    with pytest.raises(ValueError, match="calendar is required"):
        next_boundary(FIFTEEN_MIN, datetime(2026, 6, 15, 13, 40, tzinfo=UTC))


# --- LivePoller.poll_once ---


def test_poll_once_returns_newly_closed_bar(tmp_path):
    raw = _minute_bars(SESSION.open, 15)  # exactly one 15min window's worth
    client = _FakeHistoricalClient(raw)
    poller = LivePoller(
        "SPY",
        "equity",
        FIFTEEN_MIN,
        client,
        calendar=_calendar(tmp_path),
        now=lambda: datetime(2026, 6, 15, 13, 46, tzinfo=UTC),
    )

    bars = poller.poll_once()

    assert len(bars) == 1
    assert bars[0].end == datetime(2026, 6, 15, 13, 45, tzinfo=UTC)


def test_poll_once_never_returns_a_bar_still_in_progress(tmp_path):
    raw = _minute_bars(SESSION.open, 15)
    client = _FakeHistoricalClient(raw)
    poller = LivePoller(
        "SPY",
        "equity",
        FIFTEEN_MIN,
        client,
        calendar=_calendar(tmp_path),
        now=lambda: datetime(2026, 6, 15, 13, 40, tzinfo=UTC),  # window hasn't closed yet
    )

    assert poller.poll_once() == []


def test_poll_once_does_not_redeliver_already_emitted_bars(tmp_path):
    raw = _minute_bars(SESSION.open, 30)  # two 15min windows
    client = _FakeHistoricalClient(raw)
    poller = LivePoller(
        "SPY",
        "equity",
        FIFTEEN_MIN,
        client,
        calendar=_calendar(tmp_path),
        now=lambda: datetime(2026, 6, 15, 14, 1, tzinfo=UTC),
    )

    first = poller.poll_once()
    second = poller.poll_once()

    assert len(first) == 2  # caught up on both closed windows
    assert second == []  # nothing new since


def test_wait_and_poll_sleeps_past_the_boundary_then_polls(tmp_path):
    raw = _minute_bars(SESSION.open, 15)
    client = _FakeHistoricalClient(raw)
    sleeps = []
    clock = {"now": datetime(2026, 6, 15, 13, 44, tzinfo=UTC)}  # 1 min before window closes

    def fake_sleep(seconds):
        sleeps.append(seconds)
        clock["now"] += timedelta(seconds=seconds)

    poller = LivePoller(
        "SPY",
        "equity",
        FIFTEEN_MIN,
        client,
        calendar=_calendar(tmp_path),
        now=lambda: clock["now"],
        sleep=fake_sleep,
    )

    bars = poller.wait_and_poll()

    assert len(sleeps) == 1
    assert sleeps[0] == pytest.approx(60 + 10, abs=1)  # 1 min to boundary + 10s buffer
    assert len(bars) == 1
