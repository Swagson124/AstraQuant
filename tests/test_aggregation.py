"""Tests for tradebot.data.aggregation: session filtering, 4h alignment,
missing-bar tolerance, and identical backtest/live aggregation behavior."""

from datetime import UTC, date, datetime, timedelta

import pytest

from tradebot.core.calendar import MarketCalendar, Session
from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe
from tradebot.data.aggregation import RAW_MINUTE, aggregate

FOUR_HOUR = Timeframe.from_config("4hour", "equity")
FIFTEEN_MIN = Timeframe.from_config("15min", "equity")
ONE_HOUR_CRYPTO = Timeframe.from_config("1hour", "crypto")


class _FixedCalendarBackend:
    def __init__(self, sessions: dict[date, Session]):
        self._sessions = sessions

    def get_sessions(self, start, end):
        return {d: s for d, s in self._sessions.items() if start <= d <= end}


def _raw_minute_bars(symbol: str, start: datetime, count: int, base_price: float = 100.0):
    bars = []
    for i in range(count):
        price = base_price + i * 0.01
        bars.append(
            Bar(
                symbol=symbol,
                timeframe=RAW_MINUTE,
                start=start + timedelta(minutes=i),
                end=start + timedelta(minutes=i + 1),
                open=price,
                high=price + 0.02,
                low=price - 0.02,
                close=price + 0.01,
                volume=100.0,
            )
        )
    return bars


# Monday 2026-06-15, EDT (UTC-4): session 09:30-16:00 ET -> 13:30-20:00 UTC, full 6.5h (390min).
FULL_SESSION_DATE = date(2026, 6, 15)
FULL_SESSION = Session(
    open=datetime(2026, 6, 15, 13, 30, tzinfo=UTC),
    close=datetime(2026, 6, 15, 20, 0, tzinfo=UTC),
)

# Friday 2026-11-27 (day after Thanksgiving), EST (UTC-5): early close 13:00 ET -> 18:00 UTC.
EARLY_CLOSE_DATE = date(2026, 11, 27)
EARLY_CLOSE_SESSION = Session(
    open=datetime(2026, 11, 27, 14, 30, tzinfo=UTC),
    close=datetime(2026, 11, 27, 18, 0, tzinfo=UTC),
)


# --- Session-anchored: RTH filtering ---


def test_extended_hours_bars_are_excluded_from_aggregation(tmp_path):
    calendar = MarketCalendar(
        _FixedCalendarBackend({FULL_SESSION_DATE: FULL_SESSION}), cache_dir=tmp_path
    )
    rth_bars = _raw_minute_bars("SPY", FULL_SESSION.open, 390)
    premarket_bars = _raw_minute_bars(
        "SPY", FULL_SESSION.open - timedelta(minutes=5), 5, base_price=999.0
    )
    afterhours_bars = _raw_minute_bars("SPY", FULL_SESSION.close, 5, base_price=999.0)
    raw = premarket_bars + rth_bars + afterhours_bars

    result = aggregate(
        raw, "SPY", FIFTEEN_MIN, calendar=calendar, session_dates=[FULL_SESSION_DATE]
    )

    assert result[0].start == FULL_SESSION.open
    assert result[-1].end == FULL_SESSION.close
    assert all(b.open < 999.0 and b.close < 999.0 for b in result)


# --- 4-hour candle alignment ---


def test_four_hour_bars_full_session_yields_one_full_and_one_partial(tmp_path):
    calendar = MarketCalendar(
        _FixedCalendarBackend({FULL_SESSION_DATE: FULL_SESSION}), cache_dir=tmp_path
    )
    raw = _raw_minute_bars("GLD", FULL_SESSION.open, 390)

    result = aggregate(raw, "GLD", FOUR_HOUR, calendar=calendar, session_dates=[FULL_SESSION_DATE])

    assert len(result) == 2
    assert result[0].start == datetime(2026, 6, 15, 13, 30, tzinfo=UTC)
    assert result[0].end == datetime(2026, 6, 15, 17, 30, tzinfo=UTC)
    assert result[0].is_partial is False
    assert result[1].start == datetime(2026, 6, 15, 17, 30, tzinfo=UTC)
    assert result[1].end == datetime(2026, 6, 15, 20, 0, tzinfo=UTC)
    assert result[1].is_partial is True


def test_four_hour_bars_early_close_yields_one_partial_bar(tmp_path):
    calendar = MarketCalendar(
        _FixedCalendarBackend({EARLY_CLOSE_DATE: EARLY_CLOSE_SESSION}), cache_dir=tmp_path
    )
    raw = _raw_minute_bars("GLD", EARLY_CLOSE_SESSION.open, 210)

    result = aggregate(raw, "GLD", FOUR_HOUR, calendar=calendar, session_dates=[EARLY_CLOSE_DATE])

    assert len(result) == 1
    assert result[0].start == EARLY_CLOSE_SESSION.open
    assert result[0].end == EARLY_CLOSE_SESSION.close
    assert result[0].is_partial is True


def test_fifteen_min_bars_full_session_has_no_partial_and_correct_count(tmp_path):
    calendar = MarketCalendar(
        _FixedCalendarBackend({FULL_SESSION_DATE: FULL_SESSION}), cache_dir=tmp_path
    )
    raw = _raw_minute_bars("SPY", FULL_SESSION.open, 390)

    result = aggregate(
        raw, "SPY", FIFTEEN_MIN, calendar=calendar, session_dates=[FULL_SESSION_DATE]
    )

    assert len(result) == 26
    assert all(b.is_partial is False for b in result)


def test_fifteen_min_bars_early_close_has_no_partial_and_correct_count(tmp_path):
    calendar = MarketCalendar(
        _FixedCalendarBackend({EARLY_CLOSE_DATE: EARLY_CLOSE_SESSION}), cache_dir=tmp_path
    )
    raw = _raw_minute_bars("SPY", EARLY_CLOSE_SESSION.open, 210)

    result = aggregate(raw, "SPY", FIFTEEN_MIN, calendar=calendar, session_dates=[EARLY_CLOSE_DATE])

    assert len(result) == 14
    assert all(b.is_partial is False for b in result)


# --- Missing bars / gaps ---


def test_gap_in_raw_bars_is_tolerated_not_crashed(tmp_path):
    calendar = MarketCalendar(
        _FixedCalendarBackend({FULL_SESSION_DATE: FULL_SESSION}), cache_dir=tmp_path
    )
    raw = _raw_minute_bars("SPY", FULL_SESSION.open, 390)
    # Remove an entire 15-min window's worth of bars (minutes 60-74, i.e. the 5th 15min window).
    raw_with_gap = [b for b in raw if not (60 <= (b.start - FULL_SESSION.open).seconds // 60 < 75)]

    result = aggregate(
        raw_with_gap, "SPY", FIFTEEN_MIN, calendar=calendar, session_dates=[FULL_SESSION_DATE]
    )

    # One 15-min window produced no bar at all rather than an empty/zero one.
    assert len(result) == 25


def test_partial_gap_in_window_still_produces_best_effort_bar(tmp_path):
    calendar = MarketCalendar(
        _FixedCalendarBackend({FULL_SESSION_DATE: FULL_SESSION}), cache_dir=tmp_path
    )
    raw = _raw_minute_bars("SPY", FULL_SESSION.open, 390)
    # Remove only some minutes (65-69) from within the 5th window (60-74) — window still has data.
    raw_partial = [b for b in raw if not (65 <= (b.start - FULL_SESSION.open).seconds // 60 < 70)]

    result = aggregate(
        raw_partial, "SPY", FIFTEEN_MIN, calendar=calendar, session_dates=[FULL_SESSION_DATE]
    )

    assert len(result) == 26  # window still produced a bar from the remaining minutes


# --- Calendar-anchored (crypto) ---


def test_calendar_anchored_hour_bars_no_calendar_needed():
    start = datetime(2026, 6, 15, 0, 0, tzinfo=UTC)
    raw = _raw_minute_bars("BTC/USD", start, 180)

    result = aggregate(raw, "BTC/USD", ONE_HOUR_CRYPTO)

    assert len(result) == 3
    assert result[0].start == datetime(2026, 6, 15, 0, 0, tzinfo=UTC)
    assert result[0].end == datetime(2026, 6, 15, 1, 0, tzinfo=UTC)
    assert result[2].end == datetime(2026, 6, 15, 3, 0, tzinfo=UTC)
    assert all(b.is_partial is False for b in result)


def test_session_open_without_calendar_raises():
    raw = _raw_minute_bars("SPY", FULL_SESSION.open, 5)
    with pytest.raises(ValueError, match="calendar and session_dates"):
        aggregate(raw, "SPY", FIFTEEN_MIN)


# --- Identical backtest (bulk) vs live (per-day) aggregation ---

SECOND_SESSION_DATE = date(2026, 6, 16)  # Tuesday, same DST regime, no transition in between
SECOND_SESSION = Session(
    open=datetime(2026, 6, 16, 13, 30, tzinfo=UTC),
    close=datetime(2026, 6, 16, 20, 0, tzinfo=UTC),
)


def test_bulk_and_per_day_aggregation_produce_identical_bars(tmp_path):
    calendar = MarketCalendar(
        _FixedCalendarBackend(
            {FULL_SESSION_DATE: FULL_SESSION, SECOND_SESSION_DATE: SECOND_SESSION}
        ),
        cache_dir=tmp_path,
    )
    raw_day1 = _raw_minute_bars("GLD", FULL_SESSION.open, 390)
    raw_day2 = _raw_minute_bars("GLD", SECOND_SESSION.open, 390, base_price=200.0)
    all_raw = raw_day1 + raw_day2

    # "Backtest": one bulk call across both days.
    bulk_result = aggregate(
        all_raw,
        "GLD",
        FOUR_HOUR,
        calendar=calendar,
        session_dates=[FULL_SESSION_DATE, SECOND_SESSION_DATE],
    )

    # "Live": the poller calls aggregate() once per day, as each session closes.
    live_result = aggregate(
        raw_day1, "GLD", FOUR_HOUR, calendar=calendar, session_dates=[FULL_SESSION_DATE]
    ) + aggregate(
        raw_day2, "GLD", FOUR_HOUR, calendar=calendar, session_dates=[SECOND_SESSION_DATE]
    )

    assert bulk_result == live_result
    assert len(bulk_result) == 4  # 2 bars/day x 2 days
