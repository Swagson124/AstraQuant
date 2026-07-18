"""Roll raw 1-minute bars up into session- or calendar-anchored Bars.

This is the one aggregation code path used by both backtest (bulk, many
session_dates at once) and live (the poller calls it with session_dates=
[today] after every newly-closed window). Neither caller has its own
aggregation logic — that's what makes their output identical by
construction rather than by convention.

Two independent algorithms, selected by the target Timeframe's anchor:

- SESSION_OPEN (equities: SPY, QQQ, GLD, USO): raw bars are first filtered to
  each date's [session.open, session.close) from MarketCalendar — this is
  the regular-trading-hours filter Alpaca's API does not provide (PROJECT.md
  §11). Windows are [open + N*duration, min(open + (N+1)*duration, close))
  for N=0,1,... — the final window of a session is a genuine partial bar
  whenever the session doesn't divide evenly by the timeframe (e.g. a 6.5h
  session split into 4h bars: one full 4h bar, one partial 2.5h bar). This is
  expected, not an error, and is_partial=True preserves it rather than
  dropping it.
- CALENDAR (crypto: BTC/USD): windows are UTC-midnight-anchored, fixed
  width, never partial — there is no session concept.

A window with zero raw bars in it is simply not emitted (not a zero/empty
Bar) — that is a data gap, and flagging gaps is validation.py's job, not
this module's.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from datetime import UTC, date, datetime

from tradebot.core.calendar import MarketCalendar
from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit

RAW_MINUTE = Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)
"""The granularity raw bars are fetched at: wall-clock 1-minute, unfiltered
(may include extended-hours trades). Distinct from a hypothetical "1min
SESSION_OPEN" target, which would mean session-filtered minute bars — a
valid aggregation output, not an input shape."""


def aggregate(
    raw_bars: list[Bar],
    symbol: str,
    target_timeframe: Timeframe,
    calendar: MarketCalendar | None = None,
    session_dates: Iterable[date] | None = None,
) -> list[Bar]:
    """Aggregate raw bars into `target_timeframe` bars for `symbol`.

    calendar and session_dates are required when target_timeframe.anchor is
    SESSION_OPEN, and ignored otherwise.
    """
    if target_timeframe.anchor == AnchorMode.SESSION_OPEN:
        if calendar is None or session_dates is None:
            raise ValueError("calendar and session_dates are required for SESSION_OPEN timeframes")
        return _aggregate_session_anchored(
            raw_bars, symbol, target_timeframe, calendar, session_dates
        )
    return _aggregate_calendar_anchored(raw_bars, symbol, target_timeframe)


def _aggregate_session_anchored(
    raw_bars: list[Bar],
    symbol: str,
    target_timeframe: Timeframe,
    calendar: MarketCalendar,
    session_dates: Iterable[date],
) -> list[Bar]:
    nominal = target_timeframe.nominal_duration
    output: list[Bar] = []

    for d in session_dates:
        session = calendar.session_for_date(d)
        if session is None:
            continue  # market closed that day — no bars, not an error

        session_bars = [b for b in raw_bars if session.open <= b.start < session.close]

        window_start = session.open
        while window_start < session.close:
            window_end = min(window_start + nominal, session.close)
            bucket = [b for b in session_bars if window_start <= b.start < window_end]
            if bucket:
                is_partial = (window_end - window_start) < nominal
                output.append(
                    _merge_bucket(
                        bucket, symbol, target_timeframe, window_start, window_end, is_partial
                    )
                )
            window_start = window_end

    return output


def _aggregate_calendar_anchored(
    raw_bars: list[Bar],
    symbol: str,
    target_timeframe: Timeframe,
) -> list[Bar]:
    nominal = target_timeframe.nominal_duration
    nominal_seconds = nominal.total_seconds()

    buckets: dict[int, list[Bar]] = defaultdict(list)
    for b in raw_bars:
        bucket_index = int(b.start.timestamp() // nominal_seconds)
        buckets[bucket_index].append(b)

    output = []
    for bucket_index in sorted(buckets):
        window_start = datetime.fromtimestamp(bucket_index * nominal_seconds, tz=UTC)
        window_end = window_start + nominal
        output.append(
            _merge_bucket(
                buckets[bucket_index], symbol, target_timeframe, window_start, window_end, False
            )
        )

    return output


def _merge_bucket(
    bucket: list[Bar],
    symbol: str,
    timeframe: Timeframe,
    window_start: datetime,
    window_end: datetime,
    is_partial: bool,
) -> Bar:
    ordered = sorted(bucket, key=lambda b: b.start)
    return Bar(
        symbol=symbol,
        timeframe=timeframe,
        start=window_start,
        end=window_end,
        open=ordered[0].open,
        high=max(b.high for b in ordered),
        low=min(b.low for b in ordered),
        close=ordered[-1].close,
        volume=sum(b.volume for b in ordered),
        is_partial=is_partial,
    )
