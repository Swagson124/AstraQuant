"""Tests for tradebot.core.timeframe: parsing, anchoring, extensibility."""

from datetime import timedelta

import pytest

from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit


def test_parse_config_str_minutes():
    amount, unit = Timeframe.parse_config_str("15min")
    assert amount == 15
    assert unit == TimeframeUnit.MINUTE


def test_parse_config_str_hours():
    amount, unit = Timeframe.parse_config_str("4hour")
    assert amount == 4
    assert unit == TimeframeUnit.HOUR


@pytest.mark.parametrize("bad_value", ["15m", "1h", "4hr", "15 min", "-5min", "0min", "min15"])
def test_parse_config_str_rejects_ambiguous_or_invalid_strings(bad_value):
    with pytest.raises(ValueError):
        Timeframe.parse_config_str(bad_value)


def test_from_config_derives_session_anchor_for_equity():
    tf = Timeframe.from_config("15min", "equity")
    assert tf.amount == 15
    assert tf.unit == TimeframeUnit.MINUTE
    assert tf.anchor == AnchorMode.SESSION_OPEN


def test_from_config_derives_calendar_anchor_for_crypto():
    tf = Timeframe.from_config("1hour", "crypto")
    assert tf.amount == 1
    assert tf.unit == TimeframeUnit.HOUR
    assert tf.anchor == AnchorMode.CALENDAR


def test_from_config_supports_shapes_beyond_the_current_five_instruments():
    """A future instrument can use any amount/unit with no code change."""
    thirty_min_equity = Timeframe.from_config("30min", "equity")
    assert thirty_min_equity.anchor == AnchorMode.SESSION_OPEN
    assert thirty_min_equity.nominal_duration == timedelta(minutes=30)

    six_hour_crypto = Timeframe.from_config("6hour", "crypto")
    assert six_hour_crypto.anchor == AnchorMode.CALENDAR
    assert six_hour_crypto.nominal_duration == timedelta(hours=6)


def test_nominal_duration():
    assert Timeframe.from_config("15min", "equity").nominal_duration == timedelta(minutes=15)
    assert Timeframe.from_config("4hour", "equity").nominal_duration == timedelta(hours=4)


def test_timeframe_is_immutable_and_hashable():
    tf = Timeframe.from_config("15min", "equity")
    with pytest.raises(Exception):
        tf.amount = 30
    # Hashable => usable as a dict/set key, e.g. for per-(symbol, timeframe) caches.
    assert {tf: "value"}[tf] == "value"


def test_equal_timeframes_compare_equal():
    a = Timeframe.from_config("4hour", "equity")
    b = Timeframe(amount=4, unit=TimeframeUnit.HOUR, anchor=AnchorMode.SESSION_OPEN)
    assert a == b
