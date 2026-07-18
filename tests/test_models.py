"""Tests for tradebot.core.models.Bar: UTC discipline, OHLC sanity, partial bars."""

from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe

FIFTEEN_MIN = Timeframe.from_config("15min", "equity")


def _bar(**overrides):
    defaults = dict(
        symbol="SPY",
        timeframe=FIFTEEN_MIN,
        start=datetime(2026, 3, 9, 14, 30, tzinfo=UTC),
        end=datetime(2026, 3, 9, 14, 45, tzinfo=UTC),
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
        is_partial=False,
    )
    defaults.update(overrides)
    return Bar(**defaults)


def test_valid_bar_constructs():
    bar = _bar()
    assert bar.symbol == "SPY"
    assert bar.is_partial is False


def test_partial_bar_is_preserved_not_dropped():
    # Shorter than the timeframe's nominal 15min duration, e.g. the last bar
    # of a session that closed early — still a valid, retained Bar.
    bar = _bar(end=datetime(2026, 3, 9, 14, 40, tzinfo=UTC), is_partial=True)
    assert bar.is_partial is True


def test_rejects_naive_start():
    with pytest.raises(ValidationError, match="timezone-aware UTC"):
        _bar(start=datetime(2026, 3, 9, 14, 30))


def test_rejects_non_utc_timezone():
    eastern = timezone(timedelta(hours=-5))
    with pytest.raises(ValidationError, match="timezone-aware UTC"):
        _bar(start=datetime(2026, 3, 9, 9, 30, tzinfo=eastern))


def test_rejects_end_before_start():
    with pytest.raises(ValidationError, match="must be after"):
        _bar(
            start=datetime(2026, 3, 9, 14, 45, tzinfo=UTC),
            end=datetime(2026, 3, 9, 14, 30, tzinfo=UTC),
        )


def test_rejects_high_below_open_close_low():
    with pytest.raises(ValidationError, match="high"):
        _bar(high=90.0)


def test_rejects_low_above_open_close_high():
    with pytest.raises(ValidationError, match="low"):
        _bar(low=200.0)


def test_rejects_negative_volume():
    with pytest.raises(ValidationError, match="volume"):
        _bar(volume=-1.0)


def test_bar_is_immutable():
    bar = _bar()
    with pytest.raises(Exception):
        bar.close = 999.0
