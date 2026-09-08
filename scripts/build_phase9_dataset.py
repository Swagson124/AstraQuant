"""Phase 9 Task 8 (Step 1/2): thin, explicit-input historical dataset
builder CLI.

    python scripts/build_phase9_dataset.py \
        --output-root <local directory that becomes phase9-dataset/'s parent> \
        --end <exclusive UTC calendar-month boundary, e.g. 2026-08-01T00:00:00Z> \
        --btc-loc <one of us|us-1|eu-1|us-2|bs-1> \
        [--start 2021-01-04T00:00:00Z] \
        [--bar-cache-dir <local raw-bar cache directory>]

Composes only already-implemented, already-tested pieces: fetches raw
1-minute equity and crypto bars through
`tradebot.data.alpaca_historical.AlpacaHistoricalClient.fetch_raw_bars`,
aggregates them through the one production
`tradebot.data.aggregation.aggregate` path, resolves equity sessions through
`tradebot.core.calendar.MarketCalendar`/`AlpacaCalendarBackend`, and freezes
the result through `tradebot.backtest.dataset.build_dataset_manifest`/
`verify_dataset_manifest` -- never a bespoke fetch/aggregate/verify path of
its own. Every input is an explicit local flag; a URL-shaped, UNC,
symlink/reparse, or otherwise non-local value for any path is refused before
it is ever opened. Real Alpaca credentials (`ALPACA_API_KEY`/
`ALPACA_SECRET_KEY`, read from the environment only -- never `.env`
directly, never printed/logged) are validated present and non-blank before
any provider client or network object is constructed; no `ALPACA_BASE_URL`
is required (the market-data/calendar clients used here never need one).
Only read-only market-data/calendar endpoints are ever called
(`StockHistoricalDataClient.get_stock_bars`,
`CryptoHistoricalDataClient.get_crypto_bars`, `TradingClient.get_calendar`)
-- never an order/position/account-mutation call, never anything from
`tradebot.execution`/`tradebot.brokers`. No paper/live flag exists; Gate A,
paper trading, and live trading remain unauthorized regardless of this
script's outcome.

BTC/USD venue provenance: `--btc-loc` is bound to `AlpacaHistoricalClient`'s
own `crypto_loc` parameter, which now passes a duck-typed `_CryptoLocFeed`
(exposing the exact requested loc via `.value`) into
`CryptoHistoricalDataClient.get_crypto_bars`'s `feed=` argument -- the real
`/crypto/{loc}/bars` path for that exact venue, never an unconfirmed
library-internal default. `DatasetFileMetadata.feed_or_venue` for BTC/USD is
therefore the venue this run genuinely requested, not an assumption.

`main`/`run_build` accept optional `stock_client`/`crypto_client`/
`trading_client`/`calendar_backend`/`bar_cache` keyword overrides purely as a test
seam -- the real CLI entrypoint (`__main__`) never passes them, so a real
run always constructs real Alpaca clients from validated environment
credentials. Tests must always supply fakes for every one of them (or an
explicit `calendar_backend=`) before calling `run_build`/`main`; nothing in this
module's own test suite may reach live client construction.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from tradebot.backtest import dataset as _dataset
from tradebot.backtest.artifacts import _atomic_write, _canonical_json_bytes
from tradebot.backtest.dataset import (
    DatasetFileMetadata,
    DatasetIntegrityError,
    DatasetMetadata,
    SyntheticGapRecord,
    _checked_file,
    _checked_root,
    _is_reparse_point,
    _is_unc_path,
    build_dataset_manifest,
    timeframe_token,
    verify_dataset_manifest,
)
from tradebot.backtest.validation_models import ALPACA_CRYPTO_LOCS, DatasetManifest
from tradebot.core.calendar import AlpacaCalendarBackend, MarketCalendar
from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe
from tradebot.data.aggregation import aggregate
from tradebot.data.alpaca_historical import AlpacaFetchError, AlpacaHistoricalClient
from tradebot.data.cache import DEFAULT_CACHE_DIR, BarCache

__all__ = [
    "BuildPhase9DatasetError",
    "CredentialsMissingError",
    "InvalidInputError",
    "ManifestConflictError",
    "main",
    "run_build",
]

_URL_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]+://")
_CANONICAL_ANCHOR = datetime(2021, 1, 4, tzinfo=UTC)
_CANONICAL_ANCHOR_TEXT = "2021-01-04T00:00:00Z"
_EQUITY_FEED = "sip"
_EQUITY_ADJUSTMENT = "all"
_BTC_ADJUSTMENT = "none"
_BTC_TIMEFRAME_CONFIG = "1hour"
_EQUITY_SYMBOL_TIMEFRAMES: tuple[tuple[str, str], ...] = (
    ("SPY", "15min"),
    ("QQQ", "15min"),
    ("GLD", "4hour"),
    ("USO", "4hour"),
)
_RAW_MINUTE_TOKEN = "1minute"
_GAP_DISPOSITION_CARRY_FORWARD = "carry_forward_previous_close"
_GAP_FILL_METHOD_ZERO_VOLUME_FLAT = "zero_volume_flat_ohlc"

# The exact, closed inventory of genuine BTC/USD raw-data provider outages
# Task 8's evidentiary acquisition run observed (reports/phase9/
# task8_acquisition_evidence.json): five runs, 14 total hours, longest 7
# contiguous hours. A rebuild's carry-forward filling is bound to precisely
# this inventory -- any added, shifted, leading, trailing, missing, or excess
# gap fails closed rather than silently fabricating unverified history.
# Sourced from `tradebot.backtest.dataset` rather than redefined here, so
# this build-time gate and that module's independent manifest-verification
# gate can never drift apart.
_AUTHORIZED_BTC_GAP_WINDOWS = _dataset.AUTHORIZED_BTC_GAP_WINDOWS
_BTC_GAP_POLICY_ID = _dataset.BTC_GAP_POLICY_ID
_BTC_GAP_POLICY_HASH = _dataset.BTC_GAP_POLICY_HASH


class BuildPhase9DatasetError(Exception):
    """Base class for every refusal this CLI raises deliberately -- never a
    bare/unexpected exception, always caught by `main` and printed as one
    clean stderr line."""


class InvalidInputError(BuildPhase9DatasetError):
    """A CLI input is missing, non-local, URL-shaped, or structurally
    invalid -- refused before any filesystem or network access beyond a
    local path stat."""


class CredentialsMissingError(BuildPhase9DatasetError):
    """`ALPACA_API_KEY`/`ALPACA_SECRET_KEY` are absent or blank -- refused
    before any provider client is constructed."""


class ManifestConflictError(BuildPhase9DatasetError):
    """An existing `dataset_manifest.json` at the target output root has
    different bytes than the one this run just produced -- refused rather
    than silently overwriting an immutable published manifest."""


@dataclass(frozen=True)
class _ParsedArgs:
    output_root: Path
    start: datetime
    end: datetime
    btc_loc: str
    bar_cache_dir: Path | None


def _reject_url(value: str, label: str) -> str:
    if "://" in value or _URL_PATTERN.match(value):
        raise InvalidInputError(f"{label} must be a local filesystem path, never a URL: {value!r}")
    return value


def _local_dir_path(value: str, label: str) -> Path:
    path = _local_path(value, label)
    if not path.is_dir():
        raise InvalidInputError(f"{label} does not exist or is not a directory: {path}")
    return path


def _local_path(value: str, label: str) -> Path:
    _reject_url(value, label)
    path = Path(value)
    if _is_unc_path(path):
        raise InvalidInputError(f"{label} must be a local non-UNC path: {value!r}")

    absolute = path.absolute()
    current = absolute
    while True:
        if current.exists() or current.is_symlink():
            if current.is_symlink() or _is_reparse_point(current):
                raise InvalidInputError(
                    f"{label} path and ancestors must be non-symlink and non-reparse: {current}"
                )
        if current.parent == current:
            break
        current = current.parent
    return path


def _parse_utc_datetime(value: str, label: str) -> datetime:
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise InvalidInputError(
            f"{label} must be an ISO-8601 UTC datetime, got {value!r}: {exc}"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise InvalidInputError(f"{label} must be timezone-aware UTC, got {value!r}")
    return parsed.astimezone(UTC)


def _validate_start(value: str) -> datetime:
    start = _parse_utc_datetime(value, "--start")
    if start != _CANONICAL_ANCHOR:
        raise InvalidInputError(
            f"--start is frozen to the canonical anchor {_CANONICAL_ANCHOR_TEXT}, got {value!r}"
        )
    return start


def _is_utc_month_boundary(moment: datetime) -> bool:
    return (
        moment.day == 1
        and moment.hour == 0
        and moment.minute == 0
        and moment.second == 0
        and moment.microsecond == 0
    )


def _validate_end(value: str, start: datetime) -> datetime:
    end = _parse_utc_datetime(value, "--end")
    if not _is_utc_month_boundary(end):
        raise InvalidInputError(
            f"--end must be an exact UTC calendar-month boundary, got {value!r}"
        )
    if end <= start:
        raise InvalidInputError(f"--end ({value!r}) must be strictly after --start")
    return end


def _require_credentials(env: Mapping[str, str]) -> tuple[str, str]:
    api_key = env.get("ALPACA_API_KEY", "")
    secret_key = env.get("ALPACA_SECRET_KEY", "")
    if not api_key.strip() or not secret_key.strip():
        raise CredentialsMissingError(
            "ALPACA_API_KEY and ALPACA_SECRET_KEY must both be set and non-blank in the "
            "environment before any Alpaca client is constructed."
        )
    return api_key, secret_key


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Fetch, aggregate, and freeze the Phase 9 all-five historical dataset from "
            "local, explicit inputs only. Read-only Alpaca market-data/calendar access; "
            "never a paper/live/order path."
        )
    )
    parser.add_argument(
        "--output-root",
        required=True,
        help="Local directory that becomes the parent of the published phase9-dataset/ "
        "directory and dataset_manifest.json. Must already exist.",
    )
    parser.add_argument(
        "--end",
        required=True,
        help="Exclusive UTC calendar-month boundary the dataset is built through, e.g. "
        "2026-08-01T00:00:00Z (the start of the month after the last complete one).",
    )
    parser.add_argument(
        "--btc-loc",
        required=True,
        choices=sorted(ALPACA_CRYPTO_LOCS),
        help="Exact Alpaca crypto venue/loc BTC/USD is fetched from and attributed to.",
    )
    parser.add_argument(
        "--start",
        default=_CANONICAL_ANCHOR_TEXT,
        help=f"Frozen canonical anchor; must equal {_CANONICAL_ANCHOR_TEXT} (its own default).",
    )
    parser.add_argument(
        "--bar-cache-dir",
        default=None,
        help="Local raw 1-minute bar cache directory (default: the production "
        "data/cache/bars directory).",
    )
    return parser


def _parse_args(argv: Sequence[str] | None) -> _ParsedArgs:
    namespace = _build_parser().parse_args(argv)
    output_root = _local_dir_path(namespace.output_root, "--output-root")
    start = _validate_start(namespace.start)
    end = _validate_end(namespace.end, start)
    bar_cache_dir = (
        _local_path(namespace.bar_cache_dir, "--bar-cache-dir") if namespace.bar_cache_dir else None
    )
    return _ParsedArgs(
        output_root=output_root,
        start=start,
        end=end,
        btc_loc=namespace.btc_loc,
        bar_cache_dir=bar_cache_dir,
    )


def _required_calendar_years(start: datetime, end: datetime) -> tuple[int, ...]:
    last_included_year = (end - timedelta(microseconds=1)).year
    return tuple(range(start.year, last_included_year + 1))


def _dates_in_range(start_date: date, end_date_inclusive: date) -> list[date]:
    days: list[date] = []
    current = start_date
    while current <= end_date_inclusive:
        days.append(current)
        current += timedelta(days=1)
    return days


def _fetch_equity_bars(
    client: AlpacaHistoricalClient,
    calendar: MarketCalendar,
    symbol: str,
    timeframe: Timeframe,
    start: datetime,
    end_exclusive: datetime,
) -> tuple[Bar, ...]:
    start_date = start.date()
    end_date_inclusive = (end_exclusive - timedelta(microseconds=1)).date()
    raw_bars = client.fetch_raw_bars(
        symbol, "equity", start_date, end_date_inclusive, calendar=calendar
    )
    session_dates = _dates_in_range(start_date, end_date_inclusive)
    aggregated = aggregate(
        raw_bars, symbol, timeframe, calendar=calendar, session_dates=session_dates
    )
    return tuple(sorted(aggregated, key=lambda bar: bar.start))


def _fetch_btc_bars(
    client: AlpacaHistoricalClient,
    timeframe: Timeframe,
    start: datetime,
    end_exclusive: datetime,
) -> tuple[Bar, ...]:
    start_date = start.date()
    end_date_inclusive = (end_exclusive - timedelta(microseconds=1)).date()
    raw_bars = client.fetch_raw_bars("BTC/USD", "crypto", start_date, end_date_inclusive)
    aggregated = aggregate(raw_bars, "BTC/USD", timeframe)
    return tuple(sorted(aggregated, key=lambda bar: bar.start))


def _fill_calendar_gaps(
    bars: Sequence[Bar],
    *,
    symbol: str,
    timeframe: Timeframe,
    start: datetime,
    end_exclusive: datetime,
    raw_timeframe: str,
    policy_id: str,
    policy_hash: str,
) -> tuple[tuple[Bar, ...], tuple[SyntheticGapRecord, ...]]:
    """Fill absent calendar buckets with disclosed zero-volume bars.

    Purely mechanical: carries the previous close forward and records one
    structured `SyntheticGapRecord` per contiguous run of filled buckets.
    This function has no knowledge of which gaps are authorized -- callers
    that must bound the result to a known-good inventory (BTC/USD's real
    acquisition history) do so separately, e.g. via
    `_require_authorized_btc_gap_inventory`.
    """
    if timeframe.anchor is not AnchorMode.CALENDAR:
        raise BuildPhase9DatasetError("calendar gap filling requires a calendar-anchored timeframe")
    ordered = tuple(sorted(bars, key=lambda bar: bar.start))
    by_start = {bar.start: bar for bar in ordered}
    if len(by_start) != len(ordered):
        raise BuildPhase9DatasetError(f"cannot fill duplicate {symbol} target buckets")
    if any(moment < start or moment >= end_exclusive for moment in by_start):
        raise BuildPhase9DatasetError(f"cannot fill out-of-range {symbol} target buckets")

    target_token = timeframe_token(timeframe)
    output: list[Bar] = []
    records: list[SyntheticGapRecord] = []
    previous_close: float | None = None
    gap_start: datetime | None = None
    gap_count = 0

    def _record(gap_end: datetime) -> SyntheticGapRecord:
        return SyntheticGapRecord(
            source="alpaca",
            symbol=symbol,
            start=gap_start,
            end=gap_end,
            raw_timeframe=raw_timeframe,
            target_timeframe=target_token,
            missing_count=gap_count,
            disposition=_GAP_DISPOSITION_CARRY_FORWARD,
            fill_method=_GAP_FILL_METHOD_ZERO_VOLUME_FLAT,
            policy_id=policy_id,
            policy_hash=policy_hash,
        )

    moment = start
    while moment < end_exclusive:
        bar = by_start.get(moment)
        if bar is None:
            if previous_close is None:
                raise BuildPhase9DatasetError(
                    f"cannot fill initial {symbol} bucket at {moment.isoformat()} without a price"
                )
            if gap_start is None:
                gap_start = moment
            gap_count += 1
            bar = Bar(
                symbol=symbol,
                timeframe=timeframe,
                start=moment,
                end=moment + timeframe.nominal_duration,
                open=previous_close,
                high=previous_close,
                low=previous_close,
                close=previous_close,
                volume=0.0,
            )
        elif gap_start is not None:
            records.append(_record(moment))
            gap_start = None
            gap_count = 0
        output.append(bar)
        previous_close = bar.close
        moment += timeframe.nominal_duration
    if gap_start is not None:
        records.append(_record(end_exclusive))
    return tuple(output), tuple(records)


def _require_authorized_btc_gap_inventory(
    records: Sequence[SyntheticGapRecord],
    *,
    start: datetime,
    end_exclusive: datetime,
) -> None:
    """Bind BTC/USD continuity filling to exactly the authorized Task 8
    windows (`_dataset.required_btc_gap_windows`) that overlap the
    requested `[start, end_exclusive)` range -- never the full fixed
    five-window inventory regardless of what was actually requested. A
    range with no intersecting authorized window legitimately requires zero
    records; the full canonical Task 8 range (2021-01-04 through exclusive
    2026-08-01) requires the complete five-window/14-hour/7-hour-max
    inventory; any range that DOES intersect one or more authorized windows
    must reproduce every one of them exactly -- none missing, none reused,
    none foreign to this request -- and every record's policy_id/
    policy_hash must match the exact versioned Task 8 policy this builder
    uses. A partial reproduction of what the requested range requires is
    never accepted, including an empty one."""
    required_windows = _dataset.required_btc_gap_windows(start, end_exclusive)
    seen_windows: dict[tuple[datetime, datetime], SyntheticGapRecord] = {}
    for record in records:
        window = (record.start, record.end)
        if window not in required_windows:
            if window in _AUTHORIZED_BTC_GAP_WINDOWS:
                raise BuildPhase9DatasetError(
                    f"BTC/USD carry-forward window {record.start.isoformat()}/"
                    f"{record.end.isoformat()} is outside the requested "
                    f"[{start.isoformat()}, {end_exclusive.isoformat()}) range"
                )
            raise BuildPhase9DatasetError(
                f"BTC/USD carry-forward window {record.start.isoformat()}/"
                f"{record.end.isoformat()} is not part of the authorized Task 8 gap inventory"
            )
        if window in seen_windows:
            raise BuildPhase9DatasetError(
                f"BTC/USD carry-forward window {record.start.isoformat()}/"
                f"{record.end.isoformat()} is authorized only once"
            )
        if record.policy_id != _BTC_GAP_POLICY_ID or record.policy_hash != _BTC_GAP_POLICY_HASH:
            raise BuildPhase9DatasetError(
                f"BTC/USD carry-forward window {record.start.isoformat()}/"
                f"{record.end.isoformat()} does not carry the versioned Task 8 gap policy "
                f"id/hash this builder uses"
            )
        seen_windows[window] = record
    missing = required_windows - set(seen_windows)
    if missing:
        raise BuildPhase9DatasetError(
            f"BTC/USD carry-forward inventory is missing {len(missing)} of the "
            f"{len(required_windows)} authorized Task 8 gap windows required for "
            f"[{start.isoformat()}, {end_exclusive.isoformat()}) -- a reproduction over this "
            "range must be the exact required inventory, not a subset"
        )
    if not required_windows:
        return
    total_hours = sum(record.missing_count for record in records)
    expected_total_hours = sum(
        int((window_end - window_start) / timedelta(hours=1))
        for window_start, window_end in required_windows
    )
    if total_hours != expected_total_hours:
        raise BuildPhase9DatasetError(
            f"BTC/USD carry-forward totals {total_hours} hours, the authorized Task 8 gap "
            f"inventory for [{start.isoformat()}, {end_exclusive.isoformat()}) requires "
            f"exactly {expected_total_hours}"
        )
    max_contiguous = max((record.missing_count for record in records), default=0)
    expected_max_contiguous = max(
        (
            int((window_end - window_start) / timedelta(hours=1))
            for window_start, window_end in required_windows
        ),
        default=0,
    )
    if max_contiguous != expected_max_contiguous:
        raise BuildPhase9DatasetError(
            f"BTC/USD carry-forward has a {max_contiguous}-hour max contiguous run, the "
            f"authorized Task 8 gap inventory for [{start.isoformat()}, "
            f"{end_exclusive.isoformat()}) requires exactly {expected_max_contiguous}"
        )


def _write_bar_jsonl(path: Path, bars: Sequence[Bar]) -> None:
    lines = [json.dumps(bar.model_dump(mode="json"), sort_keys=True) for bar in bars]
    body = ("\n".join(lines) + "\n") if lines else ""
    path.write_text(body, encoding="utf-8")


def _publish_dataset(
    output_root: Path,
    paths: tuple[Path, ...],
    metadata: DatasetMetadata,
) -> DatasetManifest:
    """Build, verify, and durably record the frozen all-five dataset
    manifest: `build_dataset_manifest` validates and transactionally
    publishes `output_root/phase9-dataset/`; `verify_dataset_manifest`
    re-reads it from disk as a defensive check; `dataset_manifest.json` is
    then written atomically and idempotently -- an identical rerun reuses
    the exact same bytes, a divergent one is refused rather than silently
    overwritten."""
    checked_output_root = _checked_root(output_root)
    manifest_path = output_root / "dataset_manifest.json"
    if manifest_path.exists() or manifest_path.is_symlink():
        _checked_file(checked_output_root, manifest_path)

    manifest = build_dataset_manifest(paths, metadata)
    verify_dataset_manifest(manifest)
    payload = _canonical_json_bytes(manifest.model_dump(mode="json"))
    if manifest_path.exists() or manifest_path.is_symlink():
        checked_manifest, _ = _checked_file(checked_output_root, manifest_path)
        if checked_manifest.read_bytes() != payload:
            raise ManifestConflictError(
                f"{manifest_path} already exists with different content; refusing to "
                "overwrite an immutable dataset manifest with a divergent rerun."
            )
    else:
        _atomic_write(manifest_path, payload)
        _checked_file(checked_output_root, manifest_path)
    return manifest


def run_build(
    parsed: _ParsedArgs,
    *,
    env: Mapping[str, str],
    stock_client: object | None = None,
    crypto_client: object | None = None,
    trading_client: object | None = None,
    calendar_backend: object | None = None,
    bar_cache: BarCache | None = None,
) -> DatasetManifest:
    """Fetch, aggregate, and publish the frozen all-five Phase 9 dataset.

    `stock_client`/`crypto_client`/`trading_client`/`calendar_backend`/
    `bar_cache` are a test-only injection seam -- the real CLI entrypoint
    never passes them, so a real invocation always builds real Alpaca
    clients from validated environment credentials after every other check
    below. `calendar_backend` (a `tradebot.core.calendar.CalendarBackend`)
    is used to build this run's own `MarketCalendar`, always rooted at this
    run's own scratch directory (never an externally-owned cache directory)
    so every frozen calendar-cache file this call produces is guaranteed
    contained under `output_root`, matching `build_dataset_manifest`'s own
    containment requirement.
    """
    api_key, secret_key = _require_credentials(env)
    output_root = _checked_root(parsed.output_root)
    requested_bar_cache_dir = (
        parsed.bar_cache_dir if parsed.bar_cache_dir is not None else DEFAULT_CACHE_DIR
    )
    validated_bar_cache_dir = _local_path(str(requested_bar_cache_dir), "--bar-cache-dir")
    scratch_root = Path(tempfile.mkdtemp(prefix=".build-phase9-dataset-", dir=output_root))
    try:
        cache = bar_cache
        if cache is None:
            cache = BarCache(cache_dir=validated_bar_cache_dir)

        active_backend = calendar_backend
        if active_backend is None:
            active_trading_client = trading_client
            if active_trading_client is None:
                from alpaca.trading.client import TradingClient

                active_trading_client = TradingClient(api_key, secret_key, paper=True)
            active_backend = AlpacaCalendarBackend(trading_client=active_trading_client)
        active_calendar = MarketCalendar(active_backend, cache_dir=scratch_root / "calendar")
        for year in _required_calendar_years(parsed.start, parsed.end):
            active_calendar.session_for_date(date(year, 7, 1))

        active_stock_client = stock_client
        if active_stock_client is None:
            from alpaca.data.historical import StockHistoricalDataClient

            active_stock_client = StockHistoricalDataClient(api_key, secret_key)
        active_crypto_client = crypto_client
        if active_crypto_client is None:
            from alpaca.data.historical import CryptoHistoricalDataClient

            active_crypto_client = CryptoHistoricalDataClient(api_key, secret_key)

        historical_client = AlpacaHistoricalClient(
            stock_client=active_stock_client,
            crypto_client=active_crypto_client,
            cache=cache,
            feed=_EQUITY_FEED,
            adjustment=_EQUITY_ADJUSTMENT,
            crypto_loc=parsed.btc_loc,
            require_complete_dates=True,
            equity_regular_session_only=True,
            allow_sparse_equity_minutes=True,
            allow_sparse_crypto_minutes=True,
        )

        series_dir = scratch_root / "series"
        series_dir.mkdir()
        paths: list[Path] = []
        files: list[DatasetFileMetadata] = []
        for symbol, timeframe_config in _EQUITY_SYMBOL_TIMEFRAMES:
            timeframe = Timeframe.from_config(timeframe_config, "equity")
            bars = _fetch_equity_bars(
                historical_client, active_calendar, symbol, timeframe, parsed.start, parsed.end
            )
            file_path = series_dir / f"{symbol.lower()}.jsonl"
            _write_bar_jsonl(file_path, bars)
            paths.append(file_path)
            files.append(
                DatasetFileMetadata(
                    source="alpaca",
                    feed_or_venue=_EQUITY_FEED,
                    adjustment=_EQUITY_ADJUSTMENT,
                    symbol=symbol,
                    timeframe=timeframe,
                    aggregation_policy="exclude_partial",
                )
            )

        btc_timeframe = Timeframe.from_config(_BTC_TIMEFRAME_CONFIG, "crypto")
        btc_bars = _fetch_btc_bars(historical_client, btc_timeframe, parsed.start, parsed.end)
        btc_bars, btc_gap_records = _fill_calendar_gaps(
            btc_bars,
            symbol="BTC/USD",
            timeframe=btc_timeframe,
            start=parsed.start,
            end_exclusive=parsed.end,
            raw_timeframe=_RAW_MINUTE_TOKEN,
            policy_id=_BTC_GAP_POLICY_ID,
            policy_hash=_BTC_GAP_POLICY_HASH,
        )
        _require_authorized_btc_gap_inventory(
            btc_gap_records, start=parsed.start, end_exclusive=parsed.end
        )
        btc_gap_summary = tuple(sorted(record.to_canonical_string() for record in btc_gap_records))
        btc_path = series_dir / "btc_usd.jsonl"
        _write_bar_jsonl(btc_path, btc_bars)
        paths.append(btc_path)
        files.append(
            DatasetFileMetadata(
                source="alpaca",
                feed_or_venue=parsed.btc_loc,
                adjustment=_BTC_ADJUSTMENT,
                symbol="BTC/USD",
                timeframe=btc_timeframe,
                gap_summary=btc_gap_summary,
                aggregation_policy="exclude_partial",
            )
        )

        calendar_paths = tuple(sorted((scratch_root / "calendar").glob("*.json")))
        metadata = DatasetMetadata(
            local_root=output_root, calendar_paths=calendar_paths, files=tuple(files)
        )
        return _publish_dataset(output_root, tuple(paths), metadata)
    finally:
        shutil.rmtree(scratch_root, ignore_errors=True)


def _summarize(manifest: DatasetManifest, output_root: Path) -> dict:
    return {
        "dataset_manifest_path": str(output_root / "dataset_manifest.json"),
        "creation_boundary": manifest.creation_boundary.isoformat(),
        "files": [
            {
                "symbol": f.symbol,
                "timeframe": f"{f.timeframe.amount}{f.timeframe.unit.value}",
                "feed_or_venue": f.feed_or_venue,
                "row_count": f.row_count,
                "first_bar": f.first_bar.isoformat(),
                "last_bar": f.last_bar.isoformat(),
                "content_sha256": f.content_sha256,
                "gap_summary": list(f.gap_summary),
            }
            for f in manifest.files
        ],
    }


def main(
    argv: Sequence[str] | None = None,
    *,
    stock_client: object | None = None,
    crypto_client: object | None = None,
    trading_client: object | None = None,
    calendar_backend: object | None = None,
    bar_cache: BarCache | None = None,
) -> int:
    """The real CLI entrypoint never passes the client/backend keywords --
    they exist only so tests can drive this exact function with fakes
    instead of real Alpaca clients."""
    try:
        parsed = _parse_args(argv)
        manifest = run_build(
            parsed,
            env=os.environ,
            stock_client=stock_client,
            crypto_client=crypto_client,
            trading_client=trading_client,
            calendar_backend=calendar_backend,
            bar_cache=bar_cache,
        )
    except (BuildPhase9DatasetError, DatasetIntegrityError, AlpacaFetchError) as exc:
        print(f"build_phase9_dataset refused: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(_summarize(manifest, parsed.output_root), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
