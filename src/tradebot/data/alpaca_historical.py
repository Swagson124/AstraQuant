"""Historical bar client: fetches raw 1-minute bars from Alpaca, cached locally.

Always requests the finest granularity (1-minute), regardless of the
symbol's eventual target timeframe — Alpaca's native multi-hour bars are
wall-clock anchored and include extended-hours trades by default, with no
server-side regular-trading-hours filter (verified against Alpaca's
docs/forum — PROJECT.md §11). Session-anchored 15min/4h bars are always
built by aggregation.py from this same raw 1-minute data, in both backtest
and live, never requested directly from Alpaca.

Pagination: verified against alpaca-py's own source
(RESTClient._get_marketdata) that the SDK already loops over
next_page_token internally and returns the fully combined result — this
client does not re-implement pagination.

Rate-limit backoff: alpaca-py has its own fixed-delay retry-on-429, but no
exponential backoff/jitter and no logging hook. This client adds its own
outer exponential-backoff-with-jitter retry around each call, logs every
retry via core.logging_config, and raises AlpacaFetchError after
exhausting retries.

Verified empirically against the live paper API 2026-07 (PROJECT.md §11).
That verification found two things this client corrects for:
1. Alpaca's bars endpoint treats a bare `end` date as midnight UTC of that
   date — an exclusive upper bound, contradicting the documented "inclusive
   end of the interval" — which silently dropped the entire end date's
   data. `_request_raw_bars` converts `end` to the last microsecond of that
   UTC day before requesting.
2. Alpaca's raw equity bars are unadjusted for splits/dividends by default.
   USO's 2020 1:8 reverse split makes unadjusted history unusable for
   200-EMA trend backtests, so equity requests always pass an `adjustment`
   mode (default "all" = split+dividend adjusted, config-driven via
   settings.yaml's data.adjustment). Crypto has no adjustment concept.
"""

from __future__ import annotations

import os
import random
import time
from datetime import UTC, date, datetime, timedelta
from typing import Literal

from tradebot.core.calendar import MarketCalendar
from tradebot.core.logging_config import get_logger
from tradebot.core.models import Bar
from tradebot.data.aggregation import RAW_MINUTE
from tradebot.data.cache import BarCache

logger = get_logger("data.alpaca_historical")

MAX_RETRIES = 5
BASE_BACKOFF_SECONDS = 1.0
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class AlpacaFetchError(Exception):
    """Raised when fetching bars from Alpaca fails after exhausting retries."""


class AlpacaHistoricalClient:
    """Fetches and caches raw 1-minute bars for one symbol at a time."""

    def __init__(
        self,
        stock_client: object | None = None,
        crypto_client: object | None = None,
        cache: BarCache | None = None,
        feed: Literal["iex", "sip"] = "iex",
        adjustment: Literal["raw", "split", "dividend", "all"] = "all",
        sleep=time.sleep,
        max_retries: int = MAX_RETRIES,
    ) -> None:
        self._stock_client = stock_client
        self._crypto_client = crypto_client
        self._cache = cache if cache is not None else BarCache()
        self._feed = feed
        self._adjustment = adjustment
        self._sleep = sleep
        self._max_retries = max_retries

    def fetch_raw_bars(
        self,
        symbol: str,
        market_type: Literal["equity", "crypto"],
        start: date,
        end: date,
        calendar: MarketCalendar | None = None,
    ) -> list[Bar]:
        """Return raw 1-minute bars for `symbol` covering [start, end].

        Serves from the local cache first; only the sub-range missing from
        cache is requested from Alpaca. For equities, pass `calendar` so
        weekends/holidays aren't repeatedly re-requested as "missing" (they
        will never have bars, cached or not).
        """
        all_bars: list[Bar] = []

        for year in range(start.year, end.year + 1):
            year_start = max(start, date(year, 1, 1))
            year_end = min(end, date(year, 12, 31))
            cached = self._cache.read(symbol, year)
            cached_dates = {b.start.date() for b in cached}

            missing = self._missing_dates(year_start, year_end, cached_dates, market_type, calendar)
            if missing:
                fetched = self._fetch_from_alpaca(symbol, market_type, min(missing), max(missing))
                if fetched:
                    self._cache.write(symbol, year, fetched)
                    cached = self._cache.read(symbol, year)

            all_bars.extend(b for b in cached if year_start <= b.start.date() <= year_end)

        return sorted(all_bars, key=lambda b: b.start)

    @staticmethod
    def _missing_dates(
        start: date,
        end: date,
        cached_dates: set,
        market_type: Literal["equity", "crypto"],
        calendar: MarketCalendar | None,
    ) -> set:
        missing = set()
        d = start
        while d <= end:
            if d not in cached_dates:
                is_tradeable_day = (
                    market_type == "crypto"
                    or calendar is None
                    or calendar.session_for_date(d) is not None
                )
                if is_tradeable_day:
                    missing.add(d)
            d += timedelta(days=1)
        return missing

    def _fetch_from_alpaca(
        self, symbol: str, market_type: Literal["equity", "crypto"], start: date, end: date
    ) -> list[Bar]:
        from alpaca.common.exceptions import APIError

        attempt = 0
        while True:
            try:
                return self._request_raw_bars(symbol, market_type, start, end)
            except APIError as exc:
                status_code = exc.status_code
                if status_code not in RETRYABLE_STATUS_CODES or attempt >= self._max_retries:
                    raise AlpacaFetchError(
                        f"Failed to fetch {symbol} bars for [{start}, {end}] "
                        f"after {attempt} retries: {exc}"
                    ) from exc
                backoff = BASE_BACKOFF_SECONDS * (2**attempt) + random.uniform(0, 1)
                logger.warning(
                    "Alpaca fetch failed, retrying",
                    extra={
                        "symbol": symbol,
                        "attempt": attempt + 1,
                        "status_code": status_code,
                        "backoff_seconds": round(backoff, 2),
                    },
                )
                self._sleep(backoff)
                attempt += 1

    def _request_raw_bars(
        self, symbol: str, market_type: Literal["equity", "crypto"], start: date, end: date
    ) -> list[Bar]:
        from alpaca.data.requests import CryptoBarsRequest, StockBarsRequest
        from alpaca.data.timeframe import TimeFrame

        # A bare `end` date is treated as midnight UTC of that date (exclusive),
        # dropping the whole end date's data — verified empirically against the
        # live API (PROJECT.md §11). The last microsecond of that UTC day makes
        # `end` genuinely inclusive.
        end_inclusive = datetime(end.year, end.month, end.day, 23, 59, 59, 999999, tzinfo=UTC)

        if market_type == "equity":
            client = self._stock_client or self._build_stock_client()
            request = StockBarsRequest(
                symbol_or_symbols=symbol,
                timeframe=TimeFrame.Minute,
                start=start,
                end=end_inclusive,
                feed=self._feed,
                adjustment=self._adjustment,
            )
            bar_set = client.get_stock_bars(request)
        else:
            client = self._crypto_client or self._build_crypto_client()
            request = CryptoBarsRequest(
                symbol_or_symbols=symbol,
                timeframe=TimeFrame.Minute,
                start=start,
                end=end_inclusive,
            )
            bar_set = client.get_crypto_bars(request)

        return [self._to_bar(symbol, raw) for raw in bar_set.data.get(symbol, [])]

    @staticmethod
    def _to_bar(symbol: str, raw) -> Bar:
        ts = raw.timestamp
        ts = ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)
        return Bar(
            symbol=symbol,
            timeframe=RAW_MINUTE,
            start=ts,
            end=ts + timedelta(minutes=1),
            open=raw.open,
            high=raw.high,
            low=raw.low,
            close=raw.close,
            volume=raw.volume,
        )

    def _build_stock_client(self):
        from alpaca.data.historical import StockHistoricalDataClient

        self._stock_client = StockHistoricalDataClient(
            api_key=os.environ["ALPACA_API_KEY"],
            secret_key=os.environ["ALPACA_SECRET_KEY"],
        )
        return self._stock_client

    def _build_crypto_client(self):
        from alpaca.data.historical import CryptoHistoricalDataClient

        self._crypto_client = CryptoHistoricalDataClient(
            api_key=os.environ["ALPACA_API_KEY"],
            secret_key=os.environ["ALPACA_SECRET_KEY"],
        )
        return self._crypto_client
