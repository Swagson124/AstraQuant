"""Tests for tradebot.core.calendar: DST correctness, holidays, caching."""

import json
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from tradebot.core.calendar import AlpacaCalendarBackend, MarketCalendar, Session


class FakeCalendarBackend:
    """A CalendarBackend that serves fixed sessions and counts calls."""

    def __init__(self, sessions_by_year: dict[int, dict[date, Session]]):
        self._sessions_by_year = sessions_by_year
        self.call_count = 0

    def get_sessions(self, start: date, end: date) -> dict[date, Session]:
        self.call_count += 1
        year_sessions = self._sessions_by_year.get(start.year, {})
        return {d: s for d, s in year_sessions.items() if start <= d <= end}


def _utc_session(open_hour_min: tuple[int, int], close_hour_min: tuple[int, int], on: date):
    return Session(
        open=datetime(on.year, on.month, on.day, *open_hour_min, tzinfo=UTC),
        close=datetime(on.year, on.month, on.day, *close_hour_min, tzinfo=UTC),
    )


# --- AlpacaCalendarBackend: ET -> UTC conversion, the core DST logic ---


@dataclass
class _FakeCalendarDay:
    date: date
    open: datetime  # naive, exchange-local, matching alpaca-py's Calendar model
    close: datetime


class _FakeTradingClient:
    def __init__(self, days: list[_FakeCalendarDay]):
        self._days = days

    def get_calendar(self, filters):
        return self._days


def test_alpaca_backend_converts_pre_dst_session_to_utc():
    # Friday 2026-03-06 (EST, UTC-5): 09:30-16:00 ET -> 14:30-21:00 UTC.
    day = _FakeCalendarDay(
        date=date(2026, 3, 6),
        open=datetime(2026, 3, 6, 9, 30),
        close=datetime(2026, 3, 6, 16, 0),
    )
    backend = AlpacaCalendarBackend(trading_client=_FakeTradingClient([day]))
    sessions = backend.get_sessions(date(2026, 3, 6), date(2026, 3, 6))
    session = sessions[date(2026, 3, 6)]
    assert session.open == datetime(2026, 3, 6, 14, 30, tzinfo=UTC)
    assert session.close == datetime(2026, 3, 6, 21, 0, tzinfo=UTC)


def test_alpaca_backend_converts_post_dst_session_to_utc():
    # Monday 2026-03-09 (EDT, UTC-4, after spring-forward): 09:30-16:00 ET -> 13:30-20:00 UTC.
    day = _FakeCalendarDay(
        date=date(2026, 3, 9),
        open=datetime(2026, 3, 9, 9, 30),
        close=datetime(2026, 3, 9, 16, 0),
    )
    backend = AlpacaCalendarBackend(trading_client=_FakeTradingClient([day]))
    sessions = backend.get_sessions(date(2026, 3, 9), date(2026, 3, 9))
    session = sessions[date(2026, 3, 9)]
    assert session.open == datetime(2026, 3, 9, 13, 30, tzinfo=UTC)
    assert session.close == datetime(2026, 3, 9, 20, 0, tzinfo=UTC)


def test_dst_spring_forward_shifts_utc_offset_by_one_hour_not_the_et_wall_clock():
    pre = _FakeCalendarDay(
        date(2026, 3, 6), datetime(2026, 3, 6, 9, 30), datetime(2026, 3, 6, 16, 0)
    )
    post = _FakeCalendarDay(
        date(2026, 3, 9), datetime(2026, 3, 9, 9, 30), datetime(2026, 3, 9, 16, 0)
    )
    backend = AlpacaCalendarBackend(trading_client=_FakeTradingClient([pre, post]))
    sessions = backend.get_sessions(date(2026, 3, 6), date(2026, 3, 9))

    pre_open_utc = sessions[date(2026, 3, 6)].open
    post_open_utc = sessions[date(2026, 3, 9)].open
    # Same ET wall-clock time (09:30), but a 1-hour UTC offset shift across the transition.
    assert (post_open_utc.hour * 60 + post_open_utc.minute) - (
        pre_open_utc.hour * 60 + pre_open_utc.minute
    ) == -60


def test_dst_fall_back_shifts_utc_offset_by_one_hour():
    # Friday 2026-10-30 (EDT, UTC-4) vs Monday 2026-11-02 (EST, UTC-5, after fall-back).
    pre = _FakeCalendarDay(
        date(2026, 10, 30), datetime(2026, 10, 30, 9, 30), datetime(2026, 10, 30, 16, 0)
    )
    post = _FakeCalendarDay(
        date(2026, 11, 2), datetime(2026, 11, 2, 9, 30), datetime(2026, 11, 2, 16, 0)
    )
    backend = AlpacaCalendarBackend(trading_client=_FakeTradingClient([pre, post]))
    sessions = backend.get_sessions(date(2026, 10, 30), date(2026, 11, 2))

    assert sessions[date(2026, 10, 30)].open == datetime(2026, 10, 30, 13, 30, tzinfo=UTC)
    assert sessions[date(2026, 11, 2)].open == datetime(2026, 11, 2, 14, 30, tzinfo=UTC)


def test_early_close_session_is_returned_as_is():
    # A half day: session close at 13:00 ET instead of 16:00.
    day = _FakeCalendarDay(
        date=date(2026, 11, 27),
        open=datetime(2026, 11, 27, 9, 30),
        close=datetime(2026, 11, 27, 13, 0),
    )
    backend = AlpacaCalendarBackend(trading_client=_FakeTradingClient([day]))
    session = backend.get_sessions(date(2026, 11, 27), date(2026, 11, 27))[date(2026, 11, 27)]
    assert session.close == datetime(2026, 11, 27, 18, 0, tzinfo=UTC)  # 13:00 EST -> 18:00 UTC


# --- MarketCalendar: session lookup, holidays, caching ---


def test_session_for_date_returns_session(tmp_path):
    backend = FakeCalendarBackend(
        {2026: {date(2026, 3, 9): _utc_session((13, 30), (20, 0), date(2026, 3, 9))}}
    )
    calendar = MarketCalendar(backend, cache_dir=tmp_path)
    session = calendar.session_for_date(date(2026, 3, 9))
    assert session is not None
    assert session.open.hour == 13


def test_session_for_date_returns_none_on_closed_day(tmp_path):
    # 2026-12-25 (Christmas) simply absent from the backend's data.
    backend = FakeCalendarBackend(
        {2026: {date(2026, 3, 9): _utc_session((13, 30), (20, 0), date(2026, 3, 9))}}
    )
    calendar = MarketCalendar(backend, cache_dir=tmp_path)
    assert calendar.session_for_date(date(2026, 12, 25)) is None


def test_repeated_lookups_in_same_year_hit_backend_once(tmp_path):
    backend = FakeCalendarBackend(
        {
            2026: {
                date(2026, 3, 9): _utc_session((13, 30), (20, 0), date(2026, 3, 9)),
                date(2026, 3, 10): _utc_session((13, 30), (20, 0), date(2026, 3, 10)),
            }
        }
    )
    calendar = MarketCalendar(backend, cache_dir=tmp_path)
    calendar.session_for_date(date(2026, 3, 9))
    calendar.session_for_date(date(2026, 3, 10))
    assert backend.call_count == 1


def test_disk_cache_avoids_backend_call_on_fresh_instance(tmp_path):
    backend = FakeCalendarBackend(
        {2026: {date(2026, 3, 9): _utc_session((13, 30), (20, 0), date(2026, 3, 9))}}
    )
    MarketCalendar(backend, cache_dir=tmp_path).session_for_date(date(2026, 3, 9))
    assert backend.call_count == 1

    # A fresh MarketCalendar pointed at the same cache dir should read from disk.
    fresh_calendar = MarketCalendar(backend, cache_dir=tmp_path)
    session = fresh_calendar.session_for_date(date(2026, 3, 9))
    assert session is not None
    assert backend.call_count == 1  # unchanged: no new backend call


def test_disk_cache_bytes_are_independent_of_backend_insertion_order(tmp_path):
    first = date(2026, 3, 9)
    second = date(2026, 3, 10)
    sessions = {
        first: _utc_session((13, 30), (20, 0), first),
        second: _utc_session((13, 30), (20, 0), second),
    }
    forward = FakeCalendarBackend({2026: sessions})
    reverse = FakeCalendarBackend({2026: dict(reversed(tuple(sessions.items())))})

    MarketCalendar(forward, cache_dir=tmp_path / "forward").session_for_date(first)
    MarketCalendar(reverse, cache_dir=tmp_path / "reverse").session_for_date(first)

    assert (tmp_path / "forward" / "2026.json").read_bytes() == (
        tmp_path / "reverse" / "2026.json"
    ).read_bytes()


def test_stale_cache_triggers_backend_refetch(tmp_path):
    backend = FakeCalendarBackend(
        {2026: {date(2026, 3, 9): _utc_session((13, 30), (20, 0), date(2026, 3, 9))}}
    )
    MarketCalendar(backend, cache_dir=tmp_path, cache_ttl=timedelta(days=7)).session_for_date(
        date(2026, 3, 9)
    )
    assert backend.call_count == 1

    cache_file = tmp_path / "2026.json"
    old_time = (datetime.now(UTC) - timedelta(days=8)).timestamp()
    import os

    os.utime(cache_file, (old_time, old_time))

    fresh_calendar = MarketCalendar(backend, cache_dir=tmp_path, cache_ttl=timedelta(days=7))
    fresh_calendar.session_for_date(date(2026, 3, 9))
    assert backend.call_count == 2  # cache considered stale, refetched


def test_corrupt_cache_file_falls_back_to_backend(tmp_path):
    backend = FakeCalendarBackend(
        {2026: {date(2026, 3, 9): _utc_session((13, 30), (20, 0), date(2026, 3, 9))}}
    )
    cache_file = tmp_path / "2026.json"
    cache_file.write_text("{not valid json", encoding="utf-8")

    calendar = MarketCalendar(backend, cache_dir=tmp_path)
    session = calendar.session_for_date(date(2026, 3, 9))
    assert session is not None
    assert backend.call_count == 1

    # And the cache file should now be repaired with valid JSON.
    assert json.loads(cache_file.read_text(encoding="utf-8"))
