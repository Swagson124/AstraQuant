"""Tests for tradebot.data.validation.validate_bar_series."""

from datetime import UTC, datetime, timedelta

from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe
from tradebot.data.validation import validate_bar_series

FIFTEEN_MIN = Timeframe.from_config("15min", "equity")
FOUR_HOUR = Timeframe.from_config("4hour", "equity")


def _bar(start: datetime, timeframe=FIFTEEN_MIN, symbol="SPY", minutes=15):
    return Bar(
        symbol=symbol,
        timeframe=timeframe,
        start=start,
        end=start + timedelta(minutes=minutes),
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
    )


BASE = datetime(2026, 6, 15, 13, 30, tzinfo=UTC)


def test_empty_series_has_no_warnings():
    assert validate_bar_series([]) == []


def test_single_bar_has_no_warnings():
    assert validate_bar_series([_bar(BASE)]) == []


def test_clean_contiguous_series_has_no_warnings():
    bars = [_bar(BASE + timedelta(minutes=15 * i)) for i in range(4)]
    assert validate_bar_series(bars) == []


def test_duplicate_start_timestamp_is_flagged():
    bars = [_bar(BASE), _bar(BASE)]
    warnings = validate_bar_series(bars)
    assert any("Duplicate" in w for w in warnings)


def test_out_of_order_bars_are_flagged():
    bars = [_bar(BASE + timedelta(minutes=15)), _bar(BASE)]
    warnings = validate_bar_series(bars)
    assert any("Out-of-order" in w for w in warnings)


def test_gap_between_bars_is_flagged():
    bars = [_bar(BASE), _bar(BASE + timedelta(minutes=45))]  # missing the 13:45 bar
    warnings = validate_bar_series(bars)
    assert any("Gap detected" in w for w in warnings)


def test_mixed_symbols_are_flagged():
    bars = [_bar(BASE, symbol="SPY"), _bar(BASE + timedelta(minutes=15), symbol="QQQ")]
    warnings = validate_bar_series(bars)
    assert any("Mixed symbols" in w for w in warnings)


def test_mixed_timeframes_are_flagged():
    bars = [
        _bar(BASE, timeframe=FIFTEEN_MIN),
        _bar(BASE + timedelta(minutes=15), timeframe=FOUR_HOUR),
    ]
    warnings = validate_bar_series(bars)
    assert any("Mixed timeframes" in w for w in warnings)
