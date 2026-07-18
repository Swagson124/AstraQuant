"""Tests for tradebot.data.alpaca_historical.AlpacaHistoricalClient.

Uses fake stock/crypto clients (duck-typed to alpaca-py's BarSet/Bar shape)
and the real alpaca.common.exceptions.APIError for retry/backoff tests, so
retry behavior is verified against Alpaca's actual exception contract.
"""

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import pytest
from alpaca.common.exceptions import APIError

from tradebot.core.calendar import MarketCalendar, Session
from tradebot.data.alpaca_historical import AlpacaFetchError, AlpacaHistoricalClient
from tradebot.data.cache import BarCache


@dataclass
class _FakeAlpacaBar:
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float


class _FakeBarSet:
    def __init__(self, data: dict):
        self.data = data


class _FakeMarketDataClient:
    """Replays a scripted sequence of return values / exceptions per call."""

    def __init__(self, sequence):
        self._sequence = list(sequence)
        self.requests = []

    def _next(self, request):
        self.requests.append(request)
        result = self._sequence.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    def get_stock_bars(self, request):
        return self._next(request)

    def get_crypto_bars(self, request):
        return self._next(request)


class _FixedCalendarBackend:
    def __init__(self, sessions: dict):
        self._sessions = sessions

    def get_sessions(self, start, end):
        return {d: s for d, s in self._sessions.items() if start <= d <= end}


def _api_error(status_code: int) -> APIError:
    http_error = SimpleNamespace(response=SimpleNamespace(status_code=status_code))
    return APIError('{"code": 1, "message": "error"}', http_error=http_error)


def _bar_set_for(symbol: str, day: date, count: int, base_price: float = 100.0) -> _FakeBarSet:
    start = datetime(day.year, day.month, day.day, 13, 30, tzinfo=UTC)
    bars = [
        _FakeAlpacaBar(
            timestamp=start + timedelta(minutes=i),
            open=base_price,
            high=base_price + 1,
            low=base_price - 1,
            close=base_price + 0.5,
            volume=1000.0,
        )
        for i in range(count)
    ]
    return _FakeBarSet({symbol: bars})


# --- _missing_dates ---


def test_missing_dates_crypto_counts_every_day():
    missing = AlpacaHistoricalClient._missing_dates(
        date(2026, 6, 1), date(2026, 6, 3), set(), "crypto", None
    )
    assert missing == {date(2026, 6, 1), date(2026, 6, 2), date(2026, 6, 3)}


def test_missing_dates_equity_skips_weekend_with_calendar(tmp_path):
    # 2026-06-01 is a Monday; 06-06/06-07 is a weekend (absent from the calendar).
    weekday_sessions = {
        date(2026, 6, 1): Session(
            datetime(2026, 6, 1, 13, 30, tzinfo=UTC), datetime(2026, 6, 1, 20, 0, tzinfo=UTC)
        ),
        date(2026, 6, 2): Session(
            datetime(2026, 6, 2, 13, 30, tzinfo=UTC), datetime(2026, 6, 2, 20, 0, tzinfo=UTC)
        ),
    }
    calendar = MarketCalendar(_FixedCalendarBackend(weekday_sessions), cache_dir=tmp_path)

    missing = AlpacaHistoricalClient._missing_dates(
        date(2026, 6, 1), date(2026, 6, 2), set(), "equity", calendar
    )
    assert missing == {date(2026, 6, 1), date(2026, 6, 2)}


def test_missing_dates_excludes_already_cached_dates():
    missing = AlpacaHistoricalClient._missing_dates(
        date(2026, 6, 1), date(2026, 6, 2), {date(2026, 6, 1)}, "crypto", None
    )
    assert missing == {date(2026, 6, 2)}


# --- fetch_raw_bars: cache interaction ---


def test_cache_miss_fetches_and_caches(tmp_path):
    stock_client = _FakeMarketDataClient([_bar_set_for("SPY", date(2026, 6, 1), 5)])
    client = AlpacaHistoricalClient(stock_client=stock_client, cache=BarCache(cache_dir=tmp_path))

    result = client.fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))

    assert len(result) == 5
    assert len(stock_client.requests) == 1


def test_request_end_is_end_of_day_not_a_bare_date(tmp_path):
    """Regression test for a live-verified bug (PROJECT.md §11): Alpaca treats
    a bare `end` date as midnight UTC (exclusive), silently dropping that
    date's data. The request sent to Alpaca must carry an end-of-day datetime."""
    stock_client = _FakeMarketDataClient([_bar_set_for("SPY", date(2026, 6, 1), 1)])
    client = AlpacaHistoricalClient(stock_client=stock_client, cache=BarCache(cache_dir=tmp_path))

    client.fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))

    sent_end = stock_client.requests[0].end
    assert isinstance(sent_end, datetime)
    assert (sent_end.hour, sent_end.minute, sent_end.second) == (23, 59, 59)
    assert sent_end.date() == date(2026, 6, 1)


def test_request_defaults_to_all_adjustment(tmp_path):
    """Regression test (PROJECT.md §10/§11): Alpaca's raw equity bars are
    unadjusted; USO's 2020 1:8 reverse split breaks unadjusted 200-EMA trend
    backtests. Equity requests must carry an adjustment mode."""
    stock_client = _FakeMarketDataClient([_bar_set_for("SPY", date(2026, 6, 1), 1)])
    client = AlpacaHistoricalClient(stock_client=stock_client, cache=BarCache(cache_dir=tmp_path))

    client.fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))

    assert stock_client.requests[0].adjustment == "all"


def test_request_adjustment_is_configurable(tmp_path):
    stock_client = _FakeMarketDataClient([_bar_set_for("SPY", date(2026, 6, 1), 1)])
    client = AlpacaHistoricalClient(
        stock_client=stock_client, cache=BarCache(cache_dir=tmp_path), adjustment="raw"
    )

    client.fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))

    assert stock_client.requests[0].adjustment == "raw"


def test_second_call_for_same_range_hits_cache_not_alpaca(tmp_path):
    stock_client = _FakeMarketDataClient([_bar_set_for("SPY", date(2026, 6, 1), 5)])
    client = AlpacaHistoricalClient(stock_client=stock_client, cache=BarCache(cache_dir=tmp_path))

    client.fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))
    client.fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))

    assert len(stock_client.requests) == 1  # second call served entirely from cache


def test_crypto_fetch_does_not_require_calendar(tmp_path):
    stock_client = _FakeMarketDataClient([_bar_set_for("BTC/USD", date(2026, 6, 1), 3)])
    client = AlpacaHistoricalClient(crypto_client=stock_client, cache=BarCache(cache_dir=tmp_path))

    result = client.fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))
    assert len(result) == 3


# --- Retry / backoff ---


def test_retries_on_429_then_succeeds(tmp_path):
    stock_client = _FakeMarketDataClient(
        [_api_error(429), _bar_set_for("SPY", date(2026, 6, 1), 2)]
    )
    sleeps = []
    client = AlpacaHistoricalClient(
        stock_client=stock_client,
        cache=BarCache(cache_dir=tmp_path),
        sleep=sleeps.append,
    )

    result = client.fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))

    assert len(result) == 2
    assert len(sleeps) == 1
    assert sleeps[0] > 0


def test_non_retryable_error_raises_immediately(tmp_path):
    stock_client = _FakeMarketDataClient([_api_error(400)])
    sleeps = []
    client = AlpacaHistoricalClient(
        stock_client=stock_client,
        cache=BarCache(cache_dir=tmp_path),
        sleep=sleeps.append,
    )

    with pytest.raises(AlpacaFetchError):
        client.fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))

    assert sleeps == []


def test_exhausting_retries_raises_alpaca_fetch_error(tmp_path):
    stock_client = _FakeMarketDataClient([_api_error(429) for _ in range(4)])
    sleeps = []
    client = AlpacaHistoricalClient(
        stock_client=stock_client,
        cache=BarCache(cache_dir=tmp_path),
        sleep=sleeps.append,
        max_retries=3,
    )

    with pytest.raises(AlpacaFetchError):
        client.fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))

    assert len(sleeps) == 3  # retried 3 times, then raised on the 4th failure
