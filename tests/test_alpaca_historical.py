"""Tests for tradebot.data.alpaca_historical.AlpacaHistoricalClient.

Uses fake stock/crypto clients (duck-typed to alpaca-py's BarSet/Bar shape)
and the real alpaca.common.exceptions.APIError for retry/backoff tests, so
retry behavior is verified against Alpaca's actual exception contract.
"""

import socket
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import pandas as pd
import pytest
from alpaca.common.exceptions import APIError

from tradebot.core.calendar import MarketCalendar, Session
from tradebot.data.alpaca_historical import (
    ALPACA_CRYPTO_LOCS,
    AlpacaFetchError,
    AlpacaHistoricalClient,
    _CryptoLocFeed,
)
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
        self.crypto_feeds = []

    def _next(self, request):
        self.requests.append(request)
        result = self._sequence.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    def get_stock_bars(self, request):
        return self._next(request)

    def get_crypto_bars(self, request, feed=None):
        self.crypto_feeds.append(feed)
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


def _crypto_day_bar_set(day: date, *, count: int = 1_440, base_price: float = 100.0) -> _FakeBarSet:
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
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
    return _FakeBarSet({"BTC/USD": bars})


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


def test_warm_us_cache_cannot_satisfy_an_eu_1_request(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    us_client = _FakeMarketDataClient(
        [_bar_set_for("BTC/USD", date(2026, 6, 1), 1, base_price=100.0)]
    )
    AlpacaHistoricalClient(crypto_client=us_client, cache=cache, crypto_loc="us").fetch_raw_bars(
        "BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1)
    )

    eu_client = _FakeMarketDataClient(
        [_bar_set_for("BTC/USD", date(2026, 6, 1), 1, base_price=200.0)]
    )
    result = AlpacaHistoricalClient(
        crypto_client=eu_client, cache=cache, crypto_loc="eu-1"
    ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))

    assert len(eu_client.requests) == 1
    assert result[0].close == 200.5


def test_warm_iex_raw_cache_cannot_satisfy_a_sip_all_request(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    iex_client = _FakeMarketDataClient([_bar_set_for("SPY", date(2026, 6, 1), 1, base_price=100.0)])
    AlpacaHistoricalClient(
        stock_client=iex_client, cache=cache, feed="iex", adjustment="raw"
    ).fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))

    sip_client = _FakeMarketDataClient([_bar_set_for("SPY", date(2026, 6, 1), 1, base_price=200.0)])
    result = AlpacaHistoricalClient(
        stock_client=sip_client, cache=cache, feed="sip", adjustment="all"
    ).fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))

    assert len(sip_client.requests) == 1
    assert result[0].close == 200.5


def test_strict_crypto_fetch_refetches_and_heals_an_incomplete_cached_day(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    partial_client = _FakeMarketDataClient([_crypto_day_bar_set(date(2026, 6, 1), count=1)])
    AlpacaHistoricalClient(crypto_client=partial_client, cache=cache).fetch_raw_bars(
        "BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1)
    )

    complete_client = _FakeMarketDataClient([_crypto_day_bar_set(date(2026, 6, 1))])
    result = AlpacaHistoricalClient(
        crypto_client=complete_client, cache=cache, require_complete_dates=True
    ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))

    assert len(complete_client.requests) == 1
    assert len(result) == 1_440


def test_strict_incomplete_provider_result_is_not_marked_complete_and_retry_can_heal(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    incomplete_client = _FakeMarketDataClient([_crypto_day_bar_set(date(2026, 6, 1), count=1)])
    with pytest.raises(AlpacaFetchError, match="incomplete raw-minute coverage"):
        AlpacaHistoricalClient(
            crypto_client=incomplete_client, cache=cache, require_complete_dates=True
        ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))

    complete_client = _FakeMarketDataClient([_crypto_day_bar_set(date(2026, 6, 1))])
    result = AlpacaHistoricalClient(
        crypto_client=complete_client, cache=cache, require_complete_dates=True
    ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))

    assert len(complete_client.requests) == 1
    assert len(result) == 1_440


def test_strict_empty_provider_result_fails_closed(tmp_path):
    empty_client = _FakeMarketDataClient([_FakeBarSet({"BTC/USD": []})])

    with pytest.raises(AlpacaFetchError, match="incomplete raw-minute coverage"):
        AlpacaHistoricalClient(
            crypto_client=empty_client,
            cache=BarCache(cache_dir=tmp_path),
            require_complete_dates=True,
        ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))


@pytest.mark.parametrize("defect", ["duplicate", "foreign-date", "off-minute"])
def test_strict_provider_response_rejects_noncanonical_timestamps(tmp_path, defect):
    bar_set = _crypto_day_bar_set(date(2026, 6, 1))
    bars = bar_set.data["BTC/USD"]
    if defect == "duplicate":
        bars.append(bars[0])
    elif defect == "foreign-date":
        bars.append(
            _FakeAlpacaBar(
                timestamp=datetime(2026, 5, 31, 23, 59, tzinfo=UTC),
                open=100.0,
                high=101.0,
                low=99.0,
                close=100.5,
                volume=1000.0,
            )
        )
    else:
        bars.append(
            _FakeAlpacaBar(
                timestamp=datetime(2026, 6, 1, 12, 0, 30, tzinfo=UTC),
                open=100.0,
                high=101.0,
                low=99.0,
                close=100.5,
                volume=1000.0,
            )
        )

    with pytest.raises(AlpacaFetchError, match="noncanonical raw-minute response"):
        AlpacaHistoricalClient(
            crypto_client=_FakeMarketDataClient([bar_set]),
            cache=BarCache(cache_dir=tmp_path),
            require_complete_dates=True,
        ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))


def test_strict_equity_response_rejects_an_off_session_bar(tmp_path):
    day = date(2026, 6, 1)
    session = Session(
        open=datetime(2026, 6, 1, 13, 30, tzinfo=UTC),
        close=datetime(2026, 6, 1, 20, 0, tzinfo=UTC),
    )
    calendar = MarketCalendar(
        _FixedCalendarBackend({day: session}), cache_dir=tmp_path / "calendar"
    )
    bar_set = _bar_set_for("SPY", day, 390)
    bar_set.data["SPY"].append(
        _FakeAlpacaBar(
            timestamp=datetime(2026, 6, 1, 13, 0, tzinfo=UTC),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.5,
            volume=1000.0,
        )
    )

    with pytest.raises(AlpacaFetchError, match="noncanonical raw-minute response"):
        AlpacaHistoricalClient(
            stock_client=_FakeMarketDataClient([bar_set]),
            cache=BarCache(cache_dir=tmp_path / "bars"),
            feed="sip",
            adjustment="all",
            require_complete_dates=True,
        ).fetch_raw_bars("SPY", "equity", day, day, calendar=calendar)


def test_strict_fetch_heals_a_noncanonical_cached_row(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    complete = _crypto_day_bar_set(date(2026, 6, 1))
    AlpacaHistoricalClient(
        crypto_client=_FakeMarketDataClient([complete]),
        cache=cache,
        require_complete_dates=True,
    ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))
    off_minute = AlpacaHistoricalClient._to_bar(
        "BTC/USD",
        _FakeAlpacaBar(
            timestamp=datetime(2026, 6, 1, 12, 0, 30, tzinfo=UTC),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.5,
            volume=1000.0,
        ),
    )
    cache.write(
        "BTC/USD",
        2026,
        [off_minute],
        namespace="alpaca-crypto-us-none-complete-v1",
    )
    provider = _FakeMarketDataClient([_crypto_day_bar_set(date(2026, 6, 1))])

    result = AlpacaHistoricalClient(
        crypto_client=provider, cache=cache, require_complete_dates=True
    ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))

    assert len(provider.requests) == 1
    assert len(result) == 1_440
    assert all(bar.start.second == 0 for bar in result)


def test_strict_fetch_never_reuses_duplicate_cached_timestamps(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    AlpacaHistoricalClient(
        crypto_client=_FakeMarketDataClient([_crypto_day_bar_set(date(2026, 6, 1))]),
        cache=cache,
        require_complete_dates=True,
    ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))
    cache_path = tmp_path / "alpaca-crypto-us-none-complete-v1" / "BTC_USD" / "2026.parquet"
    frame = pd.read_parquet(cache_path)
    pd.concat([frame, frame.iloc[[0]]], ignore_index=True).to_parquet(cache_path, index=False)
    provider = _FakeMarketDataClient([_crypto_day_bar_set(date(2026, 6, 1))])

    result = AlpacaHistoricalClient(
        crypto_client=provider, cache=cache, require_complete_dates=True
    ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))

    assert len(provider.requests) == 1
    assert len(result) == 1_440
    assert len({bar.start for bar in result}) == 1_440


def test_strict_fetch_heals_a_semantically_invalid_parquet_row(tmp_path):
    cache = BarCache(cache_dir=tmp_path)
    AlpacaHistoricalClient(
        crypto_client=_FakeMarketDataClient([_crypto_day_bar_set(date(2026, 6, 1))]),
        cache=cache,
        require_complete_dates=True,
    ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))
    cache_path = tmp_path / "alpaca-crypto-us-none-complete-v1" / "BTC_USD" / "2026.parquet"
    frame = pd.read_parquet(cache_path)
    frame.loc[0, "open"] = float("nan")
    frame.to_parquet(cache_path, index=False)
    provider = _FakeMarketDataClient([_crypto_day_bar_set(date(2026, 6, 1))])

    result = AlpacaHistoricalClient(
        crypto_client=provider, cache=cache, require_complete_dates=True
    ).fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))

    assert len(provider.requests) == 1
    assert len(result) == 1_440


def test_crypto_fetch_does_not_require_calendar(tmp_path):
    stock_client = _FakeMarketDataClient([_bar_set_for("BTC/USD", date(2026, 6, 1), 3)])
    client = AlpacaHistoricalClient(crypto_client=stock_client, cache=BarCache(cache_dir=tmp_path))

    result = client.fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))
    assert len(result) == 3


def test_crypto_fetch_defaults_to_the_us_loc(tmp_path):
    crypto_client = _FakeMarketDataClient([_bar_set_for("BTC/USD", date(2026, 6, 1), 1)])
    client = AlpacaHistoricalClient(crypto_client=crypto_client, cache=BarCache(cache_dir=tmp_path))

    client.fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))

    assert len(crypto_client.crypto_feeds) == 1
    assert crypto_client.crypto_feeds[0].value == "us"


@pytest.mark.parametrize("loc", sorted(ALPACA_CRYPTO_LOCS))
def test_crypto_fetch_requests_the_exact_configured_loc(tmp_path, loc):
    crypto_client = _FakeMarketDataClient([_bar_set_for("BTC/USD", date(2026, 6, 1), 1)])
    client = AlpacaHistoricalClient(
        crypto_client=crypto_client, cache=BarCache(cache_dir=tmp_path), crypto_loc=loc
    )

    client.fetch_raw_bars("BTC/USD", "crypto", date(2026, 6, 1), date(2026, 6, 1))

    assert len(crypto_client.crypto_feeds) == 1
    assert crypto_client.crypto_feeds[0].value == loc


def test_real_sdk_routes_every_allowed_loc_to_its_literal_no_network_path(monkeypatch):
    from alpaca.data.historical.crypto import CryptoHistoricalDataClient
    from alpaca.data.requests import CryptoBarsRequest
    from alpaca.data.timeframe import TimeFrame

    def _deny_socket(*_args, **_kwargs):
        raise AssertionError("real network access is forbidden in tests")

    monkeypatch.setattr(socket, "socket", _deny_socket)
    monkeypatch.setattr(socket, "create_connection", _deny_socket)
    client = CryptoHistoricalDataClient("test-key", "test-secret", raw_data=True)
    paths: list[str] = []

    def _record_marketdata(*, path, params, page_limit=10_000, page_size=None, no_sub_key=False):
        paths.append(path)
        return {"BTC/USD": []}

    monkeypatch.setattr(client, "_get_marketdata", _record_marketdata)
    request = CryptoBarsRequest(
        symbol_or_symbols="BTC/USD",
        timeframe=TimeFrame.Minute,
        start=date(2026, 6, 1),
        end=datetime(2026, 6, 1, 23, 59, 59, tzinfo=UTC),
    )
    for loc in sorted(ALPACA_CRYPTO_LOCS):
        client.get_crypto_bars(request, feed=_CryptoLocFeed(loc))

    assert paths == [f"/crypto/{loc}/bars" for loc in sorted(ALPACA_CRYPTO_LOCS)]


def test_crypto_loc_rejects_an_unsupported_venue(tmp_path):
    with pytest.raises(ValueError, match="crypto_loc"):
        AlpacaHistoricalClient(cache=BarCache(cache_dir=tmp_path), crypto_loc="mars-1")


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [({"feed": "sip-all"}, "feed"), ({"adjustment": "all-raw"}, "adjustment")],
)
def test_runtime_rejects_hostile_cache_namespace_aliases(tmp_path, kwargs, field):
    with pytest.raises(ValueError, match=field):
        AlpacaHistoricalClient(cache=BarCache(cache_dir=tmp_path), **kwargs)


@pytest.mark.parametrize("market_type", ["", "Crypto", "forex"])
def test_fetch_runtime_rejects_unsupported_market_type_before_cache_or_provider_use(
    tmp_path, market_type
):
    client = AlpacaHistoricalClient(
        stock_client=_FakeMarketDataClient([]),
        crypto_client=_FakeMarketDataClient([]),
        cache=BarCache(cache_dir=tmp_path),
    )

    with pytest.raises(ValueError, match="market_type"):
        client.fetch_raw_bars("SPY", market_type, date(2026, 6, 1), date(2026, 6, 1))


def test_equity_fetch_is_unaffected_by_crypto_loc(tmp_path):
    """Regression guard: adding crypto venue support must never change the
    equity request path (feed/adjustment stay equity-only concepts)."""
    stock_client = _FakeMarketDataClient([_bar_set_for("SPY", date(2026, 6, 1), 1)])
    client = AlpacaHistoricalClient(
        stock_client=stock_client, cache=BarCache(cache_dir=tmp_path), crypto_loc="eu-1"
    )

    client.fetch_raw_bars("SPY", "equity", date(2026, 6, 1), date(2026, 6, 1))

    assert stock_client.requests[0].adjustment == "all"
    assert stock_client.requests[0].feed == "iex"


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
