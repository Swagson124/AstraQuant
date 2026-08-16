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
from dataclasses import dataclass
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

ALPACA_CRYPTO_LOCS = frozenset({"us", "us-1", "eu-1", "us-2", "bs-1"})
"""Every Alpaca crypto venue/loc this client can request -- matches the
exact set Phase 9's dataset authority requires
(`tradebot.backtest.validation_models.ALPACA_CRYPTO_LOCS`), duplicated here
rather than imported so the data layer never depends on the backtest
layer."""
ALPACA_EQUITY_FEEDS = ("iex", "sip")
ALPACA_ADJUSTMENTS = ("raw", "split", "dividend", "all")


@dataclass(frozen=True)
class _CryptoLocFeed:
    """Duck-typed stand-in for alpaca-py's `CryptoFeed` enum.
    `CryptoHistoricalDataClient.get_crypto_bars` only ever reads `feed.value`
    to build its request path (`/crypto/{feed.value}/bars`) -- the installed
    SDK's `CryptoFeed` enum defines only `US`, so any object exposing the
    exact requested loc string via `.value` drives the real, documented
    per-loc endpoint honestly, rather than silently falling back to
    `CryptoFeed`'s own default and asserting an unverified venue."""

    value: str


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
        crypto_loc: str = "us",
        require_complete_dates: bool = False,
        sleep=time.sleep,
        max_retries: int = MAX_RETRIES,
    ) -> None:
        if feed not in ALPACA_EQUITY_FEEDS:
            raise ValueError(f"feed must be one of {ALPACA_EQUITY_FEEDS!r}, got {feed!r}")
        if adjustment not in ALPACA_ADJUSTMENTS:
            raise ValueError(
                f"adjustment must be one of {ALPACA_ADJUSTMENTS!r}, got {adjustment!r}"
            )
        if crypto_loc not in ALPACA_CRYPTO_LOCS:
            raise ValueError(
                f"crypto_loc must be one of {tuple(sorted(ALPACA_CRYPTO_LOCS))!r}, "
                f"got {crypto_loc!r}"
            )
        self._stock_client = stock_client
        self._crypto_client = crypto_client
        self._cache = cache if cache is not None else BarCache()
        self._feed = feed
        self._adjustment = adjustment
        self._crypto_loc = crypto_loc
        self._require_complete_dates = require_complete_dates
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
        if market_type not in ("equity", "crypto"):
            raise ValueError(
                "market_type must be exactly 'equity' or 'crypto', " f"got {market_type!r}"
            )
        all_bars: list[Bar] = []
        if self._require_complete_dates and market_type == "equity" and calendar is None:
            raise ValueError("strict equity history requires a market calendar")
        namespace = self._cache_namespace(market_type)

        for year in range(start.year, end.year + 1):
            year_start = max(start, date(year, 1, 1))
            year_end = min(end, date(year, 12, 31))
            cached = self._cache.read(symbol, year, namespace=namespace)
            cached_dates = self._complete_cached_dates(
                cached, market_type=market_type, calendar=calendar
            )

            missing = self._missing_dates(year_start, year_end, cached_dates, market_type, calendar)
            if missing:
                fetch_start = min(missing)
                fetch_end = max(missing)
                fetched = self._fetch_from_alpaca(symbol, market_type, fetch_start, fetch_end)
                if self._require_complete_dates:
                    self._validate_strict_response(
                        symbol,
                        fetched,
                        start=fetch_start,
                        end=fetch_end,
                        market_type=market_type,
                        calendar=calendar,
                    )
                    replacement = [
                        bar for bar in cached if not fetch_start <= bar.start.date() <= fetch_end
                    ]
                    replacement.extend(fetched)
                    complete_after_fetch = self._complete_cached_dates(
                        replacement, market_type=market_type, calendar=calendar
                    )
                    incomplete = sorted(missing - complete_after_fetch)
                    if incomplete:
                        raise AlpacaFetchError(
                            f"incomplete raw-minute coverage for {symbol}: "
                            f"{', '.join(day.isoformat() for day in incomplete)}"
                        )
                    self._cache.replace(symbol, year, replacement, namespace=namespace)
                    cached = self._cache.read(symbol, year, namespace=namespace)
                elif fetched:
                    self._cache.write(symbol, year, fetched, namespace=namespace)
                    cached = self._cache.read(symbol, year, namespace=namespace)

            all_bars.extend(b for b in cached if year_start <= b.start.date() <= year_end)

        return sorted(all_bars, key=lambda b: b.start)

    def _cache_namespace(self, market_type: Literal["equity", "crypto"]) -> str:
        strict_suffix = "-complete-v1" if self._require_complete_dates else ""
        if market_type == "crypto":
            return f"alpaca-crypto-{self._crypto_loc}-none{strict_suffix}"
        return f"alpaca-equity-{self._feed}-{self._adjustment}{strict_suffix}"

    @staticmethod
    def _expected_starts_for_date(
        day: date,
        *,
        market_type: Literal["equity", "crypto"],
        calendar: MarketCalendar | None,
    ) -> set[datetime]:
        if market_type == "crypto":
            expected_start = datetime(day.year, day.month, day.day, tzinfo=UTC)
            expected_count = 24 * 60
        else:
            if calendar is None:
                return set()
            session = calendar.session_for_date(day)
            if session is None:
                return set()
            expected_start = session.open
            expected_count = int((session.close - session.open) / timedelta(minutes=1))
        return {expected_start + timedelta(minutes=offset) for offset in range(expected_count)}

    def _validate_strict_response(
        self,
        symbol: str,
        bars: list[Bar],
        *,
        start: date,
        end: date,
        market_type: Literal["equity", "crypto"],
        calendar: MarketCalendar | None,
    ) -> None:
        starts = [bar.start for bar in bars]
        expected: set[datetime] = set()
        day = start
        while day <= end:
            expected.update(
                self._expected_starts_for_date(day, market_type=market_type, calendar=calendar)
            )
            day += timedelta(days=1)
        actual = set(starts)
        if len(starts) != len(actual) or not actual.issubset(expected):
            raise AlpacaFetchError(
                f"noncanonical raw-minute response for {symbol} over [{start}, {end}]: "
                "timestamps must exactly match the authoritative minute domain"
            )
        if actual != expected:
            raise AlpacaFetchError(
                f"incomplete raw-minute coverage for {symbol} over [{start}, {end}]"
            )

    def _complete_cached_dates(
        self,
        bars: list[Bar],
        *,
        market_type: Literal["equity", "crypto"],
        calendar: MarketCalendar | None,
    ) -> set[date]:
        bars_by_date: dict[date, list[datetime]] = {}
        for bar in bars:
            bars_by_date.setdefault(bar.start.date(), []).append(bar.start)
        if not self._require_complete_dates:
            return set(bars_by_date)

        complete: set[date] = set()
        for day, start_list in bars_by_date.items():
            starts = set(start_list)
            expected = self._expected_starts_for_date(
                day, market_type=market_type, calendar=calendar
            )
            if expected and len(start_list) == len(starts) and starts == expected:
                complete.add(day)
        return complete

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
            bar_set = client.get_crypto_bars(request, feed=_CryptoLocFeed(self._crypto_loc))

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
