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

import hashlib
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
class SparseCoveragePolicy:
    """Explicit, versioned per-day minute-coverage requirements for sparse
    (`allow_sparse_*_minutes=True`) raw-minute acquisition. A day is only
    ever treated as cache-complete/provider-complete when it clears BOTH:
    - `min_coverage_ratio`: the fraction of that day's expected minutes that
      must actually be present (rejects near-empty days -- one minute out of
      a 1,440-minute crypto day or a 390-minute equity session is nowhere
      close to either policy's floor).
    - `max_contiguous_gap_minutes`: the longest single run of missing
      minutes tolerated within that day (rejects a day that clears the
      ratio floor only because its absence is one enormous outage).

    `token` is hash-bound into the cache namespace (`_cache_namespace`) so a
    future threshold change can never silently reuse bars cached under a
    looser or stricter policy -- it always earns a fresh cache namespace,
    and any incompatible previously-cached data is simply never read under
    the new token.

    `confirmation_protocol_id` identifies the exact sparse-day acceptance
    protocol (currently: two independent, byte-identical retrievals via
    `_confirm_sparse_days` before a sparse day is ever cached complete) and
    is hash-bound into `token` alongside the thresholds. A future change to
    that protocol -- or any cache written before it existed, back when a
    single qualifying fetch was accepted as complete -- must never be
    silently read as complete under today's stronger guarantee; bumping
    this field (or `policy_id`) always earns a fresh cache namespace.
    """

    policy_id: str
    min_coverage_ratio: float
    max_contiguous_gap_minutes: int
    confirmation_protocol_id: str = "two-independent-retrievals-v1"

    def __post_init__(self) -> None:
        if not 0.0 < self.min_coverage_ratio <= 1.0:
            raise ValueError("min_coverage_ratio must be in (0.0, 1.0]")
        if self.max_contiguous_gap_minutes < 1:
            raise ValueError("max_contiguous_gap_minutes must be >= 1")
        if not self.confirmation_protocol_id.strip():
            raise ValueError("confirmation_protocol_id must be non-blank")

    @property
    def token(self) -> str:
        payload = (
            f"{self.policy_id}|{self.min_coverage_ratio}|{self.max_contiguous_gap_minutes}"
            f"|{self.confirmation_protocol_id}"
        )
        digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:12]
        return f"{self.policy_id}-{digest}"


# Authorized frozen cache profiling of the actual acquired equity dataset
# (reports/phase9/task8_acquisition_evidence.json coverage) found USO's
# 2024-06-24 session at 343/390 raw minutes = 87.9487% coverage with a
# 3-minute max contiguous gap -- the single lowest observed equity session.
# No observed equity session fell below 85%; every other session measured
# is >=98.7179%. 85% per-day coverage with a <=30-minute contiguous ceiling
# accepts that genuine observed session with headroom while still failing
# closed on any day that is meaningfully incomplete.
#
# policy_id is versioned "-v3" (not "-v2") specifically to bump the cache
# namespace again: any sparse-day cache written under the prior 90% floor
# (v2) or the pre-confirmation-protocol floor (v1) must never be silently
# reused as if it already satisfied today's 85% evidence-based floor --
# the version bump orphans both older namespaces.
EQUITY_SPARSE_COVERAGE_POLICY = SparseCoveragePolicy(
    policy_id="equity-sparse-v3",
    min_coverage_ratio=0.85,
    max_contiguous_gap_minutes=30,
)

# Per-day profiling of the complete frozen BTC/USD "us"-venue raw-minute
# cache (reports/phase9/task8_acquisition_evidence.json) found the minimum
# single-day coverage across the entire history is 331/1440 = 22.9861% on
# 2025-04-19, the worst single contiguous gap is 465 minutes on 2021-06-22,
# and 190 separate days across the history are genuinely below the prior
# 60% floor. These are legitimate provider-side gaps in the frozen crypto
# history, not acquisition defects -- a 60% floor was failing closed on real
# history it should accept. 20% per-day coverage accepts every observed day
# with headroom while still failing closed on a near-empty day (a single
# 1-minute stub is ~0.07% coverage). The 480-minute (8-hour) contiguous
# ceiling is unchanged and still accepts the worst observed 465-minute gap
# with headroom.
#
# policy_id is versioned "-v3" (not "-v2") specifically to bump the cache
# namespace again: any sparse-day cache written under the prior 60% floor
# (v2) or the pre-confirmation-protocol floor (v1) must never be silently
# reused as if it already satisfied today's 20% evidence-based floor -- the
# version bump orphans both older namespaces.
#
# See EQUITY_SPARSE_COVERAGE_POLICY above for why policy_id is versioned.
CRYPTO_SPARSE_COVERAGE_POLICY = SparseCoveragePolicy(
    policy_id="crypto-sparse-v3",
    min_coverage_ratio=0.20,
    max_contiguous_gap_minutes=480,
)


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
        equity_regular_session_only: bool = False,
        allow_sparse_equity_minutes: bool = False,
        allow_sparse_crypto_minutes: bool = False,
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
        self._equity_regular_session_only = equity_regular_session_only
        self._allow_sparse_equity_minutes = allow_sparse_equity_minutes
        self._allow_sparse_crypto_minutes = allow_sparse_crypto_minutes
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
        if (
            (self._require_complete_dates or self._equity_regular_session_only)
            and market_type == "equity"
            and calendar is None
        ):
            raise ValueError("strict or regular-session equity history requires a market calendar")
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
                if self._equity_regular_session_only and market_type == "equity":
                    fetched = self._filter_equity_regular_session(
                        fetched, start=fetch_start, end=fetch_end, calendar=calendar
                    )
                if self._require_complete_dates:
                    sparse_days = self._validate_strict_response(
                        symbol,
                        fetched,
                        start=fetch_start,
                        end=fetch_end,
                        market_type=market_type,
                        calendar=calendar,
                    )
                    if sparse_days:
                        self._confirm_sparse_days(
                            symbol, market_type, fetched, sparse_days, calendar=calendar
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
            sparse_suffix = (
                f"-sparse-{CRYPTO_SPARSE_COVERAGE_POLICY.token}"
                if self._allow_sparse_crypto_minutes
                else ""
            )
            return f"alpaca-crypto-{self._crypto_loc}-none{sparse_suffix}{strict_suffix}"
        session_suffix = "-rth" if self._equity_regular_session_only else ""
        sparse_suffix = (
            f"-sparse-{EQUITY_SPARSE_COVERAGE_POLICY.token}"
            if self._allow_sparse_equity_minutes
            else ""
        )
        return (
            f"alpaca-equity-{self._feed}-{self._adjustment}"
            f"{session_suffix}{sparse_suffix}{strict_suffix}"
        )

    @staticmethod
    def _filter_equity_regular_session(
        bars: list[Bar],
        *,
        start: date,
        end: date,
        calendar: MarketCalendar | None,
    ) -> list[Bar]:
        if calendar is None:
            raise ValueError("regular-session equity history requires a market calendar")
        filtered: list[Bar] = []
        for bar in bars:
            bar_date = bar.start.date()
            if not start <= bar_date <= end:
                filtered.append(bar)
                continue
            session = calendar.session_for_date(bar_date)
            if session is not None and session.open <= bar.start < session.close:
                filtered.append(bar)
        return filtered

    def _allows_sparse_minutes(self, market_type: Literal["equity", "crypto"]) -> bool:
        if market_type == "crypto":
            return self._allow_sparse_crypto_minutes
        return self._allow_sparse_equity_minutes

    @staticmethod
    def _sparse_policy(market_type: Literal["equity", "crypto"]) -> SparseCoveragePolicy:
        return (
            CRYPTO_SPARSE_COVERAGE_POLICY
            if market_type == "crypto"
            else EQUITY_SPARSE_COVERAGE_POLICY
        )

    @staticmethod
    def _max_contiguous_gap_minutes(expected_sorted: list[datetime], present: set[datetime]) -> int:
        longest = 0
        current = 0
        for moment in expected_sorted:
            if moment in present:
                current = 0
            else:
                current += 1
                longest = max(longest, current)
        return longest

    @classmethod
    def _day_meets_sparse_policy(
        cls,
        actual_for_day: set[datetime],
        expected_for_day: set[datetime],
        policy: SparseCoveragePolicy,
    ) -> bool:
        if not actual_for_day or not expected_for_day:
            return False
        if not actual_for_day.issubset(expected_for_day):
            return False
        coverage_ratio = len(actual_for_day) / len(expected_for_day)
        if coverage_ratio < policy.min_coverage_ratio:
            return False
        gap = cls._max_contiguous_gap_minutes(sorted(expected_for_day), actual_for_day)
        return gap <= policy.max_contiguous_gap_minutes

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
    ) -> frozenset[date]:
        """Validate `bars` covers every expected day in `[start, end]`,
        returning the subset of days that only qualified via the sparse
        coverage policy (not an exact dense match) -- those days still need
        a second, independent confirmation fetch (`_confirm_sparse_days`)
        before they can ever be cached as complete."""
        starts = [bar.start for bar in bars]
        expected_by_date: dict[date, set[datetime]] = {}
        day = start
        while day <= end:
            expected_by_date[day] = self._expected_starts_for_date(
                day, market_type=market_type, calendar=calendar
            )
            day += timedelta(days=1)
        expected: set[datetime] = (
            set().union(*expected_by_date.values()) if expected_by_date else set()
        )
        actual = set(starts)
        if len(starts) != len(actual) or not actual.issubset(expected):
            raise AlpacaFetchError(
                f"noncanonical raw-minute response for {symbol} over [{start}, {end}]: "
                "timestamps must exactly match the authoritative minute domain"
            )
        allow_sparse = self._allows_sparse_minutes(market_type)
        policy = self._sparse_policy(market_type) if allow_sparse else None
        sparse_days: set[date] = set()
        for day, expected_for_day in expected_by_date.items():
            if not expected_for_day:
                continue
            actual_for_day = {moment for moment in actual if moment.date() == day}
            if actual_for_day == expected_for_day:
                continue  # dense/exact match -- no confirmation required
            if allow_sparse and self._day_meets_sparse_policy(
                actual_for_day, expected_for_day, policy
            ):
                sparse_days.add(day)
                continue
            raise AlpacaFetchError(
                f"incomplete raw-minute coverage for {symbol} on {day.isoformat()} "
                f"over [{start}, {end}]"
            )
        return frozenset(sparse_days)

    @staticmethod
    def _bar_signature(bar: Bar) -> tuple:
        return (bar.start, bar.open, bar.high, bar.low, bar.close, bar.volume)

    def _canonical_day_signature(
        self,
        symbol: str,
        day: date,
        bars: list[Bar],
        *,
        market_type: Literal["equity", "crypto"],
        calendar: MarketCalendar | None,
    ) -> tuple[tuple, ...]:
        """A sorted, duplicate-preserving canonical signature of `bars` for
        exactly `day` -- never a `set`, which would silently collapse a
        genuine duplicate timestamp into a single entry and hide it from
        the equality check in `_confirm_sparse_days`. Every timestamp must
        also be authoritative (one of `day`'s exact expected minute starts):
        a response containing an off-domain timestamp is refused here
        rather than left to coincidentally match or mismatch the other
        retrieval's signature."""
        day_bars = [bar for bar in bars if bar.start.date() == day]
        starts = [bar.start for bar in day_bars]
        if len(starts) != len(set(starts)):
            raise AlpacaFetchError(
                f"duplicate raw-minute timestamp in sparse-coverage retrieval for {symbol} "
                f"on {day.isoformat()}"
            )
        expected = self._expected_starts_for_date(day, market_type=market_type, calendar=calendar)
        if any(start not in expected for start in starts):
            raise AlpacaFetchError(
                f"non-authoritative raw-minute timestamp in sparse-coverage retrieval for "
                f"{symbol} on {day.isoformat()}: timestamps must exactly match the "
                "authoritative minute domain"
            )
        return tuple(sorted(self._bar_signature(bar) for bar in day_bars))

    def _confirm_sparse_days(
        self,
        symbol: str,
        market_type: Literal["equity", "crypto"],
        fetched: list[Bar],
        sparse_days: frozenset[date],
        *,
        calendar: MarketCalendar | None,
    ) -> None:
        """Require a second, independent fetch of each sparse-qualifying day
        to return byte-for-byte identical bars before that day is ever
        treated as cache-complete. A sparse response is, by construction,
        genuinely incomplete -- accepting it as complete from a single
        provider response risks caching a transient outage as permanent
        history. Two identical canonical retrievals is the fail-closed bar;
        a differing second retrieval raises and nothing from this fetch is
        cached. Both retrievals' signatures are sorted canonical sequences
        (never `set`s) so a duplicated or non-authoritative timestamp is
        rejected outright instead of silently surviving an
        order/count-blind comparison."""
        first_by_day: dict[date, tuple[tuple, ...]] = {
            day: self._canonical_day_signature(
                symbol, day, fetched, market_type=market_type, calendar=calendar
            )
            for day in sparse_days
        }
        for day in sorted(sparse_days):
            confirmation = self._fetch_from_alpaca(symbol, market_type, day, day)
            if self._equity_regular_session_only and market_type == "equity":
                confirmation = self._filter_equity_regular_session(
                    confirmation, start=day, end=day, calendar=calendar
                )
            confirmation_signature = self._canonical_day_signature(
                symbol, day, confirmation, market_type=market_type, calendar=calendar
            )
            if confirmation_signature != first_by_day.get(day, ()):
                raise AlpacaFetchError(
                    f"differing sparse-coverage confirmation for {symbol} on {day.isoformat()}: "
                    "two identical canonical retrievals are required before a sparse day can "
                    "be cached complete"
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
        allow_sparse = self._allows_sparse_minutes(market_type)
        policy = self._sparse_policy(market_type) if allow_sparse else None
        for day, start_list in bars_by_date.items():
            starts = set(start_list)
            if len(start_list) != len(starts):
                continue  # duplicate cached timestamps -- never complete
            expected = self._expected_starts_for_date(
                day, market_type=market_type, calendar=calendar
            )
            if not expected:
                continue
            if allow_sparse:
                has_valid_coverage = self._day_meets_sparse_policy(starts, expected, policy)
            else:
                has_valid_coverage = starts == expected
            if has_valid_coverage:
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
