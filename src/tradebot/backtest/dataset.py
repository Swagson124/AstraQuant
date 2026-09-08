"""Phase 9 Task 4: frozen local historical-dataset authority.

`build_dataset_manifest` reads explicitly named local UTF-8 JSONL bar files
into a `DatasetManifest` (validation_models.DatasetManifest): each file's
authoritative provenance (source, feed/venue, adjustment, symbol, timeframe,
aggregation policy) is caller-supplied `DatasetFileMetadata`, since it can
never be inferred from raw OHLCV numbers alone -- only structural properties
(row count, first/last bar, content hash) are recomputed directly from file
bytes, through ordinary `Bar` validation (never a bespoke parser that could
silently diverge from what the rest of the codebase treats as a valid bar).

`verify_dataset_manifest` re-reads every file from disk and fails closed
(`DatasetIntegrityError`) on any drift from what the manifest records:
checksum mismatch, row-count drift, bad ordering, duplicate timestamps, a
non-UTC timestamp, or a declared symbol that no longer matches the file's
rows -- so a manifest can never be trusted from its recorded fields alone;
every check re-derives the truth from the file's current bytes.

Pure module: no broker SDK, no `os.environ`/`os.getenv`, no network, no
SQLite -- its only I/O is one byte snapshot plus local containment/type
checks on caller-supplied paths.

Equity files are checked against explicitly supplied, frozen, production-
schema exchange-calendar cache files. Those cache bytes, years, and session
bounds are hash-bound into canonical manifest evidence; no backend or
network fallback exists. BTC/USD remains calendar-independent.

Only after every source snapshot passes in-memory validation, the complete
set is written beneath a contained staging directory and atomically promoted
as one immutable ``phase9-dataset`` directory. Its canonical
``series/<identity>.jsonl`` and ``calendar/<year>.json`` children become the
manifest's local root. Consequently canonical manifest JSON can be reloaded,
rebound to that promoted root, and verified without retaining source
filenames. Late validation/publish failures never expose a partial canonical
set, while an identical pre-existing complete set is safely reused.
Session-final short GLD/USO bars remain in those snapshots with
``is_partial=True``: ``exclude_partial`` is the downstream strategy-
indicator policy, not permission to delete bars needed by marks/gateways.
"""

from __future__ import annotations

import hashlib
import json
import stat
import tempfile
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path, PosixPath, WindowsPath
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.backtest.validation_models import (
    ALPACA_CRYPTO_LOCS,
    CalendarFileEvidence,
    DatasetFileEvidence,
    DatasetManifest,
    _canonical_calendar_file_path,
    _canonical_dataset_file_path,
    _revalidate_dataset_manifest,
)
from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe

__all__ = [
    "AUTHORIZED_BTC_GAP_WINDOWS",
    "BTC_GAP_POLICY_HASH",
    "BTC_GAP_POLICY_ID",
    "DatasetFileMetadata",
    "DatasetIntegrityError",
    "DatasetMetadata",
    "SyntheticGapRecord",
    "build_dataset_manifest",
    "required_btc_gap_windows",
    "timeframe_token",
    "verify_dataset_manifest",
]


class DatasetIntegrityError(Exception):
    """Raised when a dataset file's current, freshly re-read bytes violate
    a structural requirement (valid JSON/Bar, UTC timestamps, canonical
    ascending order, no duplicate bar starts, declared-symbol match) or no
    longer match what a DatasetManifest previously recorded (checksum, row
    count, first/last bar) -- always before any candidate execution ever
    reads this file."""


def timeframe_token(timeframe: Timeframe) -> str:
    """A short deterministic string identity for a `Timeframe`, e.g. "1hour"
    -- used inside `SyntheticGapRecord`'s canonical serialization, never as
    a `Timeframe.from_config` input (it drops `anchor`)."""
    return f"{timeframe.amount}{timeframe.unit.value}"


_SYNTHETIC_GAP_RECORD_PREFIX = "synthetic-gap-v1:"

_CANONICAL_GAP_DISPOSITION = "carry_forward_previous_close"
_CANONICAL_GAP_FILL_METHOD = "zero_volume_flat_ohlc"
_CANONICAL_RAW_MINUTE_TIMEFRAME = "1minute"

# The exact, closed inventory of genuine BTC/USD raw-data provider outages
# Task 8's evidentiary acquisition run observed (reports/phase9/
# task8_acquisition_evidence.json): five runs, 14 total hours, longest 7
# contiguous hours. This is the single source of truth for that inventory --
# scripts/build_phase9_dataset.py imports these three names from here rather
# than keeping its own copy, so the build-time acquisition gate and this
# module's manifest-verification gate can never drift apart.
AUTHORIZED_BTC_GAP_WINDOWS: tuple[tuple[datetime, datetime], ...] = (
    (datetime(2021, 1, 11, 6, tzinfo=UTC), datetime(2021, 1, 11, 9, tzinfo=UTC)),
    (datetime(2021, 6, 22, 2, tzinfo=UTC), datetime(2021, 6, 22, 9, tzinfo=UTC)),
    (datetime(2024, 6, 19, 14, tzinfo=UTC), datetime(2024, 6, 19, 16, tzinfo=UTC)),
    (datetime(2025, 6, 28, 12, tzinfo=UTC), datetime(2025, 6, 28, 13, tzinfo=UTC)),
    (datetime(2026, 3, 12, 17, tzinfo=UTC), datetime(2026, 3, 12, 18, tzinfo=UTC)),
)
BTC_GAP_POLICY_ID = "phase9-btc-gap-inventory-v1"
BTC_GAP_POLICY_HASH = hashlib.sha256(
    "|".join(
        f"{window_start.isoformat()}/{window_end.isoformat()}"
        for window_start, window_end in AUTHORIZED_BTC_GAP_WINDOWS
    ).encode("utf-8")
).hexdigest()[:16]


def required_btc_gap_windows(
    start: datetime, end_exclusive: datetime
) -> frozenset[tuple[datetime, datetime]]:
    """The subset of `AUTHORIZED_BTC_GAP_WINDOWS` that overlaps
    `[start, end_exclusive)` -- the exact BTC/USD carry-forward inventory a
    build or verification over that interval is bound to. Single source of
    truth for both `scripts/build_phase9_dataset.py`'s build-time gate and
    this module's manifest-verification gate, so the two can never drift
    apart. An interval with no overlapping authorized window correctly
    yields an empty result."""
    return frozenset(
        window
        for window in AUTHORIZED_BTC_GAP_WINDOWS
        if window[0] < end_exclusive and window[1] > start
    )


@dataclass(frozen=True)
class SyntheticGapRecord:
    """An immutable, structured description of one contiguous run of
    provider-absent target-timeframe buckets that acquisition filled with
    carried-forward, zero-volume, flat-previous-close bars -- replacing a
    caller-declared free-text `gap_summary` string. `to_canonical_string`/
    `from_canonical_string` are the only bridge to `DatasetFileEvidence.
    gap_summary` (still `tuple[str, ...]` at that layer): the string is a
    deterministic JSON encoding, never hand-formatted, so two records with
    identical fields always serialize identically and a round trip through
    `from_canonical_string` fails closed on anything that doesn't losslessly
    reproduce its own input (extra/missing/renamed keys, reordered fields,
    incidental whitespace).
    """

    source: str
    symbol: str
    start: datetime
    end: datetime
    raw_timeframe: str
    target_timeframe: str
    missing_count: int
    disposition: str
    fill_method: str
    policy_id: str
    policy_hash: str

    def __post_init__(self) -> None:
        if not self.source.strip() or not self.symbol.strip():
            raise ValueError("SyntheticGapRecord.source/symbol must be non-blank")
        for label, moment in (("start", self.start), ("end", self.end)):
            if moment.tzinfo is None or moment.utcoffset() != timedelta(0):
                raise ValueError(f"SyntheticGapRecord.{label} must be timezone-aware UTC")
        if self.end <= self.start:
            raise ValueError("SyntheticGapRecord.end must be strictly after start")
        if self.missing_count <= 0:
            raise ValueError("SyntheticGapRecord.missing_count must be positive")
        if not self.raw_timeframe.strip() or not self.target_timeframe.strip():
            raise ValueError("SyntheticGapRecord.raw_timeframe/target_timeframe must be non-blank")
        if not self.disposition.strip() or not self.fill_method.strip():
            raise ValueError("SyntheticGapRecord.disposition/fill_method must be non-blank")
        if not self.policy_id.strip() or not self.policy_hash.strip():
            raise ValueError("SyntheticGapRecord.policy_id/policy_hash must be non-blank")

    def to_canonical_string(self) -> str:
        payload = {
            "source": self.source,
            "symbol": self.symbol,
            "start": self.start.astimezone(UTC).isoformat(),
            "end": self.end.astimezone(UTC).isoformat(),
            "raw_timeframe": self.raw_timeframe,
            "target_timeframe": self.target_timeframe,
            "missing_count": self.missing_count,
            "disposition": self.disposition,
            "fill_method": self.fill_method,
            "policy_id": self.policy_id,
            "policy_hash": self.policy_hash,
        }
        return _SYNTHETIC_GAP_RECORD_PREFIX + json.dumps(
            payload, sort_keys=True, separators=(",", ":")
        )

    @classmethod
    def from_canonical_string(cls, value: str) -> SyntheticGapRecord:
        if not value.startswith(_SYNTHETIC_GAP_RECORD_PREFIX):
            raise DatasetIntegrityError(f"unrecognized gap_summary record: {value!r}")
        try:
            payload = json.loads(value[len(_SYNTHETIC_GAP_RECORD_PREFIX) :])
            if not isinstance(payload, dict):
                raise ValueError("gap record payload must be a JSON object")
            record = cls(
                source=payload["source"],
                symbol=payload["symbol"],
                start=datetime.fromisoformat(payload["start"]),
                end=datetime.fromisoformat(payload["end"]),
                raw_timeframe=payload["raw_timeframe"],
                target_timeframe=payload["target_timeframe"],
                missing_count=payload["missing_count"],
                disposition=payload["disposition"],
                fill_method=payload["fill_method"],
                policy_id=payload["policy_id"],
                policy_hash=payload["policy_hash"],
            )
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise DatasetIntegrityError(f"malformed gap_summary record: {value!r}: {exc}") from exc
        if record.to_canonical_string() != value:
            raise DatasetIntegrityError(
                f"non-canonical gap_summary record serialization: {value!r}"
            )
        return record


class DatasetFileMetadata(BaseModel):
    """Caller-declared, not-recomputable provenance for one dataset file
    (design doc, "Historical-data authority") -- paired with its `Path` by
    position in `build_dataset_manifest`'s `paths`/`metadata.files` tuples.
    For BTC/USD, ``feed_or_venue`` is the exact Alpaca ``loc`` observed by
    acquisition; this layer validates but never selects it."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source: str
    feed_or_venue: str
    adjustment: str
    symbol: str
    timeframe: Timeframe
    gap_summary: tuple[str, ...] = ()
    aggregation_policy: str

    @model_validator(mode="after")
    def _validate(self) -> DatasetFileMetadata:
        expected = _PRIMARY_POLICY.get(self.symbol)
        if expected is None:
            raise ValueError(f"unsupported Phase 9 primary symbol {self.symbol!r}")
        expected_feed, expected_adjustment, expected_timeframe = expected
        if self.source != "alpaca":
            raise ValueError(f"{self.symbol}: source must be 'alpaca', got {self.source!r}")
        if self.symbol == "BTC/USD" and self.feed_or_venue not in ALPACA_CRYPTO_LOCS:
            raise ValueError(
                "BTC/USD: feed_or_venue must be one exact allowed Alpaca loc "
                f"{tuple(sorted(ALPACA_CRYPTO_LOCS))!r}, got {self.feed_or_venue!r}"
            )
        if self.symbol != "BTC/USD" and self.feed_or_venue != expected_feed:
            raise ValueError(
                f"{self.symbol}: feed_or_venue must be {expected_feed!r}, "
                f"got {self.feed_or_venue!r}"
            )
        if self.adjustment != expected_adjustment:
            raise ValueError(
                f"{self.symbol}: adjustment must be {expected_adjustment!r}, "
                f"got {self.adjustment!r}"
            )
        if self.timeframe != expected_timeframe:
            raise ValueError(
                f"{self.symbol}: timeframe must be {expected_timeframe!r}, got {self.timeframe!r}"
            )
        if (
            any(not item.strip() for item in self.gap_summary)
            or tuple(sorted(set(self.gap_summary))) != self.gap_summary
        ):
            raise ValueError("gap_summary must contain sorted unique non-blank strings")
        if self.aggregation_policy != "exclude_partial":
            raise ValueError(
                f"{self.symbol}: aggregation_policy must be 'exclude_partial', "
                f"got {self.aggregation_policy!r}"
            )
        return self


class DatasetMetadata(BaseModel):
    """`files[i]` describes `paths[i]` in a `build_dataset_manifest` call."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    local_root: Path
    calendar_paths: tuple[Path, ...] = ()
    files: tuple[DatasetFileMetadata, ...]


_PRIMARY_POLICY = {
    "SPY": ("sip", "all", Timeframe.from_config("15min", "equity")),
    "QQQ": ("sip", "all", Timeframe.from_config("15min", "equity")),
    "BTC/USD": (None, "none", Timeframe.from_config("1hour", "crypto")),
    "GLD": ("sip", "all", Timeframe.from_config("4hour", "equity")),
    "USO": ("sip", "all", Timeframe.from_config("4hour", "equity")),
}
_EASTERN = ZoneInfo("America/New_York")
_CONCRETE_PATH_TYPES = (PosixPath, WindowsPath)
_USO_EARLIEST = datetime(2021, 1, 4, tzinfo=UTC)
_CANONICAL_ANCHOR = _USO_EARLIEST
_PRIMARY_SYMBOLS = ("BTC/USD", "GLD", "QQQ", "SPY", "USO")
_CANONICAL_DATASET_DIR_NAME = "phase9-dataset"


def _exact_model_fields(value: object, expected_type: type[BaseModel]) -> dict[str, object]:
    if type(value) is not expected_type:
        raise ValueError(f"expected exact {expected_type.__name__}, got {type(value).__name__}")
    fields = vars(value)
    if set(fields) != set(expected_type.model_fields):
        raise ValueError(f"{expected_type.__name__} has an invalid field shape")
    return {name: getattr(value, name) for name in expected_type.model_fields}


def _revalidate_metadata(value: object) -> DatasetMetadata:
    fields = _exact_model_fields(value, DatasetMetadata)
    calendar_paths = fields["calendar_paths"]
    if type(calendar_paths) is not tuple or any(
        type(path) not in _CONCRETE_PATH_TYPES for path in calendar_paths
    ):
        raise ValueError("DatasetMetadata.calendar_paths must be an exact tuple of concrete Paths")
    files = fields["files"]
    if type(files) is not tuple:
        raise ValueError(
            f"DatasetMetadata.files must be an exact tuple, got {type(files).__name__}"
        )
    rebuilt_files = []
    for item in files:
        item_fields = _exact_model_fields(item, DatasetFileMetadata)
        timeframe = item_fields["timeframe"]
        item_fields["timeframe"] = _exact_model_fields(timeframe, Timeframe)
        rebuilt_files.append(DatasetFileMetadata.model_validate(item_fields))
    fields["files"] = tuple(rebuilt_files)
    return DatasetMetadata.model_validate(fields)


def _is_reparse_point(path: Path) -> bool:
    attributes = getattr(path.lstat(), "st_file_attributes", 0)
    return bool(attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0))


def _is_unc_path(path: Path) -> bool:
    return str(path).startswith("\\\\")


def _reject_unsafe_ancestor_chain(path: Path, *, stop: Path | None = None) -> None:
    current = path
    while True:
        if _is_unc_path(current) or current.is_symlink() or _is_reparse_point(current):
            raise DatasetIntegrityError(
                f"local path ancestor must be non-UNC and non-reparse, got {current}"
            )
        if current == stop or current.parent == current:
            return
        current = current.parent


def _checked_root(root: Path) -> Path:
    if type(root) not in _CONCRETE_PATH_TYPES:
        raise DatasetIntegrityError(f"local_root must be a concrete Path, got {root!r}")
    absolute = root.absolute()
    if _is_unc_path(absolute):
        raise DatasetIntegrityError(f"local_root must be local, got {root}")
    _reject_unsafe_ancestor_chain(absolute)
    resolved = absolute.resolve(strict=True)
    if _is_unc_path(resolved):
        raise DatasetIntegrityError(f"local_root resolved to UNC path {resolved}")
    _reject_unsafe_ancestor_chain(resolved)
    if not resolved.is_dir():
        raise DatasetIntegrityError(f"local_root is not a directory: {root}")
    return resolved


def _checked_file(root: Path, path: Path) -> tuple[Path, str]:
    if type(path) not in _CONCRETE_PATH_TYPES or _is_unc_path(path):
        raise DatasetIntegrityError(f"dataset path must be a local concrete Path, got {path!r}")
    candidate = path if path.is_absolute() else root / path
    try:
        relative = candidate.relative_to(root)
    except ValueError as exc:
        raise DatasetIntegrityError(f"dataset path escapes local_root: {path}") from exc
    _reject_unsafe_ancestor_chain(candidate, stop=root)
    resolved = candidate.resolve(strict=True)
    if _is_unc_path(resolved):
        raise DatasetIntegrityError(f"dataset path resolved to UNC path: {path}")
    try:
        resolved.relative_to(root)
    except ValueError as exc:
        raise DatasetIntegrityError(f"dataset path resolves outside local_root: {path}") from exc
    _reject_unsafe_ancestor_chain(resolved, stop=root)
    if not stat.S_ISREG(resolved.stat().st_mode):
        raise DatasetIntegrityError(f"dataset path is not a regular file: {path}")
    return resolved, relative.as_posix()


def _validate_canonical_relative_path(relative_path: str) -> Path:
    relative = Path(relative_path)
    if (
        relative.is_absolute()
        or len(relative.parts) != 2
        or relative.parts[0] not in {"series", "calendar"}
        or relative.name in {"", ".", ".."}
    ):
        raise DatasetIntegrityError(f"invalid canonical evidence path {relative_path!r}")
    return relative


def _cleanup_staging_directory(stage: Path, relative_paths: tuple[str, ...]) -> None:
    """Remove only the exact staging files/directories this module created."""
    for relative_path in relative_paths:
        path = stage / _validate_canonical_relative_path(relative_path)
        try:
            path.unlink()
        except FileNotFoundError:
            pass
    for directory_name in ("series", "calendar"):
        directory = stage / directory_name
        try:
            directory.rmdir()
        except FileNotFoundError:
            pass
    try:
        stage.rmdir()
    except FileNotFoundError:
        pass


def _stage_canonical_evidence_set(root: Path, payloads: dict[str, bytes]) -> Path:
    relative_paths = tuple(sorted(payloads))
    for relative_path in relative_paths:
        _validate_canonical_relative_path(relative_path)
    stage = Path(tempfile.mkdtemp(prefix=".phase9-stage-", dir=root))
    checked_stage = _checked_root(stage)
    complete = False
    try:
        for directory_name in sorted({Path(path).parts[0] for path in relative_paths}):
            directory = checked_stage / directory_name
            directory.mkdir()
            _checked_root(directory)
        for relative_path in relative_paths:
            target = checked_stage / _validate_canonical_relative_path(relative_path)
            with target.open("xb") as handle:
                written = handle.write(payloads[relative_path])
                if written != len(payloads[relative_path]):
                    raise DatasetIntegrityError(
                        f"short staging write for canonical evidence {relative_path}"
                    )
            checked_target, _relative = _checked_file(checked_stage, target)
            if checked_target.read_bytes() != payloads[relative_path]:
                raise DatasetIntegrityError(
                    f"staged canonical evidence bytes drifted for {relative_path}"
                )
        complete = True
        return checked_stage
    finally:
        if not complete:
            _cleanup_staging_directory(checked_stage, relative_paths)


def _existing_canonical_set_matches(published_root: Path, payloads: dict[str, bytes]) -> bool:
    checked_root = _checked_root(published_root)
    expected_paths = tuple(sorted(payloads))
    expected_directories = {Path(path).parts[0] for path in expected_paths}
    actual_directories = {path.name for path in checked_root.iterdir()}
    if actual_directories != expected_directories:
        return False
    actual_paths: list[str] = []
    for directory_name in sorted(expected_directories):
        directory = _checked_root(checked_root / directory_name)
        if directory.parent != checked_root:
            raise DatasetIntegrityError("canonical evidence directory escaped published root")
        for path in directory.iterdir():
            checked_path, relative_path = _checked_file(checked_root, path)
            actual_paths.append(relative_path)
            expected = payloads.get(relative_path)
            if expected is None or checked_path.read_bytes() != expected:
                return False
    return tuple(sorted(actual_paths)) == expected_paths


def _publish_canonical_evidence_set(root: Path, payloads: dict[str, bytes]) -> Path:
    """Stage a complete evidence set, then atomically promote one directory."""
    if not payloads:
        raise DatasetIntegrityError("canonical evidence set must not be empty")
    relative_paths = tuple(sorted(payloads))
    stage = _stage_canonical_evidence_set(root, payloads)
    published_root = root / _CANONICAL_DATASET_DIR_NAME
    try:
        try:
            stage.rename(published_root)
        except OSError as exc:
            if not published_root.exists():
                raise DatasetIntegrityError(
                    "atomic canonical evidence directory promotion failed"
                ) from exc
            if not _existing_canonical_set_matches(published_root, payloads):
                raise DatasetIntegrityError(
                    "canonical evidence set is immutable and already has different content"
                ) from exc
        return _checked_root(published_root)
    finally:
        if stage.exists():
            _cleanup_staging_directory(stage, relative_paths)


def _parse_frozen_calendar(
    data: bytes, path: Path
) -> tuple[int, dict[date, tuple[datetime, datetime]]]:
    try:
        decoded = data.decode("utf-8")
        payload = json.loads(decoded)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DatasetIntegrityError(f"{path}: invalid frozen calendar JSON: {exc}") from exc
    if not isinstance(payload, dict) or not payload:
        raise DatasetIntegrityError(f"{path}: frozen calendar must be a non-empty JSON object")
    sessions: dict[date, tuple[datetime, datetime]] = {}
    years: set[int] = set()
    for raw_date, raw_session in payload.items():
        if type(raw_date) is not str or not isinstance(raw_session, dict):
            raise DatasetIntegrityError(f"{path}: invalid frozen calendar entry {raw_date!r}")
        if set(raw_session) != {"open", "close"}:
            raise DatasetIntegrityError(
                f"{path}: calendar session {raw_date!r} must contain exactly open/close"
            )
        try:
            session_date = date.fromisoformat(raw_date)
            session_open = datetime.fromisoformat(raw_session["open"])
            session_close = datetime.fromisoformat(raw_session["close"])
        except (TypeError, ValueError) as exc:
            raise DatasetIntegrityError(
                f"{path}: invalid calendar session {raw_date!r}: {exc}"
            ) from exc
        for name, moment in (("open", session_open), ("close", session_close)):
            if moment.tzinfo is None or moment.utcoffset() != timedelta(0):
                raise DatasetIntegrityError(
                    f"{path}: session {raw_date} {name} must be timezone-aware UTC"
                )
        if session_open.date() != session_date or session_close <= session_open:
            raise DatasetIntegrityError(f"{path}: incoherent calendar session {raw_date!r}")
        sessions[session_date] = (session_open, session_close)
        years.add(session_date.year)
    if len(years) != 1:
        raise DatasetIntegrityError(
            f"{path}: each frozen calendar file must contain exactly one year, got {years!r}"
        )
    return next(iter(years)), dict(sorted(sessions.items()))


def _load_frozen_calendars(
    root: Path, paths: tuple[Path, ...], *, require_canonical_paths: bool
) -> tuple[
    tuple[CalendarFileEvidence, ...],
    dict[date, tuple[datetime, datetime]],
    tuple[tuple[str, bytes], ...],
]:
    evidences: list[CalendarFileEvidence] = []
    all_sessions: dict[date, tuple[datetime, datetime]] = {}
    payloads: list[tuple[str, bytes]] = []
    for calendar_path in paths:
        checked_path, relative_path = _checked_file(root, calendar_path)
        data = checked_path.read_bytes()
        year, sessions = _parse_frozen_calendar(data, checked_path)
        if any(session_date in all_sessions for session_date in sessions):
            raise DatasetIntegrityError(f"duplicate calendar year/session in {checked_path}")
        all_sessions.update(sessions)
        dates = tuple(sessions)
        evidence = CalendarFileEvidence(
            path=relative_path,
            year=year,
            content_sha256=hashlib.sha256(data).hexdigest(),
            session_count=len(sessions),
            first_session_date=dates[0],
            last_session_date=dates[-1],
        )
        canonical_path = _canonical_calendar_file_path(year)
        if require_canonical_paths and relative_path != canonical_path:
            raise DatasetIntegrityError(
                f"calendar evidence must use canonical local path {canonical_path!r}, "
                f"got {relative_path!r}"
            )
        evidences.append(
            CalendarFileEvidence.model_validate(
                evidence.model_dump(mode="python") | {"path": canonical_path}
            )
        )
        payloads.append((canonical_path, data))
    ordered = tuple(sorted(evidences, key=lambda item: item.year))
    if len({item.year for item in ordered}) != len(ordered):
        raise DatasetIntegrityError("frozen calendar paths must contain unique years")
    return ordered, dict(sorted(all_sessions.items())), tuple(sorted(payloads))


def _parse_bars(data: bytes, path: Path, symbol: str, timeframe: Timeframe) -> tuple[Bar, ...]:
    """Read `path` as UTF-8 JSONL, one flat OHLCV row per non-blank line,
    into canonically ordered, duplicate-free `Bar`s for `symbol`/
    `timeframe` -- through ordinary `Bar` validation, which itself rejects
    a non-UTC or otherwise malformed timestamp. Raises
    `DatasetIntegrityError` (never a bare parser exception) for any
    malformed line, a row whose own declared symbol disagrees with
    `symbol`, an out-of-order bar, a duplicate bar start, or an empty
    file."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise DatasetIntegrityError(f"{path}: invalid UTF-8: {exc}") from exc
    bars: list[Bar] = []
    previous_start: datetime | None = None
    for line_number, raw_line in enumerate(text.splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped:
            continue
        try:
            row = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise DatasetIntegrityError(f"{path}:{line_number}: invalid JSON: {exc}") from exc
        if not isinstance(row, dict):
            raise DatasetIntegrityError(
                f"{path}:{line_number}: expected a JSON object, got {row!r}"
            )
        if "symbol" not in row or "timeframe" not in row:
            raise DatasetIntegrityError(
                f"{path}:{line_number}: bar must explicitly contain symbol and timeframe"
            )
        row_symbol = row["symbol"]
        if row_symbol != symbol:
            raise DatasetIntegrityError(
                f"{path}:{line_number}: bar symbol {row_symbol!r} does not match declared "
                f"symbol {symbol!r}"
            )
        try:
            bar = Bar.model_validate(row)
        except Exception as exc:
            raise DatasetIntegrityError(f"{path}:{line_number}: invalid bar: {exc}") from exc
        if bar.timeframe != timeframe:
            raise DatasetIntegrityError(
                f"{path}:{line_number}: bar timeframe {bar.timeframe!r} does not match "
                f"declared timeframe {timeframe!r}"
            )
        duration = bar.end - bar.start
        if bar.is_partial and not (
            timeframe.anchor is AnchorMode.SESSION_OPEN
            and timedelta(0) < duration < timeframe.nominal_duration
        ):
            raise DatasetIntegrityError(
                f"{path}:{line_number}: partial bar must be a shorter positive "
                "session-anchored equity interval"
            )
        if not bar.is_partial and duration != timeframe.nominal_duration:
            raise DatasetIntegrityError(
                f"{path}:{line_number}: bar interval does not equal {timeframe.nominal_duration}"
            )
        _validate_anchor(path, line_number, bar)
        if previous_start is not None:
            if bar.start == previous_start:
                raise DatasetIntegrityError(
                    f"{path}:{line_number}: duplicate bar start {bar.start!r}"
                )
            if bar.start < previous_start:
                raise DatasetIntegrityError(
                    f"{path}:{line_number}: bars must be sorted ascending by start, got "
                    f"{bar.start!r} after {previous_start!r}"
                )
        previous_start = bar.start
        if bars:
            previous = bars[-1]
            if bar.start < previous.end:
                raise DatasetIntegrityError(
                    f"{path}:{line_number}: bar overlaps previous interval ending {previous.end!r}"
                )
            if timeframe.anchor is AnchorMode.CALENDAR and bar.start != previous.end:
                raise DatasetIntegrityError(
                    f"{path}:{line_number}: gap between {previous.end!r} and {bar.start!r}"
                )
            if (
                timeframe.anchor is AnchorMode.SESSION_OPEN
                and bar.start.astimezone(_EASTERN).date()
                == previous.start.astimezone(_EASTERN).date()
                and bar.start != previous.end
            ):
                raise DatasetIntegrityError(
                    f"{path}:{line_number}: intraday gap between {previous.end!r} and {bar.start!r}"
                )
        bars.append(bar)
    if not bars:
        raise DatasetIntegrityError(f"{path}: contains no bars")
    return tuple(bars)


def _validate_anchor(path: Path, line_number: int, bar: Bar) -> None:
    if bar.timeframe.anchor is AnchorMode.CALENDAR:
        midnight = bar.start.replace(hour=0, minute=0, second=0, microsecond=0)
        if (bar.start - midnight) % bar.timeframe.nominal_duration:
            raise DatasetIntegrityError(
                f"{path}:{line_number}: calendar bar is not UTC-midnight anchored"
            )
        return
    local_start = bar.start.astimezone(_EASTERN)
    local_end = bar.end.astimezone(_EASTERN)
    session_open = datetime.combine(local_start.date(), time(9, 30), tzinfo=_EASTERN)
    session_close = datetime.combine(local_start.date(), time(16, 0), tzinfo=_EASTERN)
    offset = local_start - session_open
    if offset < timedelta(0) or offset % bar.timeframe.nominal_duration:
        raise DatasetIntegrityError(
            f"{path}:{line_number}: equity bar is not session-open anchored"
        )
    if local_end > session_close:
        raise DatasetIntegrityError(f"{path}:{line_number}: equity bar extends past session close")


def _build_file_evidence(
    path: Path, relative_path: str, data: bytes, file_metadata: DatasetFileMetadata
) -> tuple[DatasetFileEvidence, tuple[Bar, ...]]:
    bars = _parse_bars(data, path, file_metadata.symbol, file_metadata.timeframe)
    if file_metadata.symbol == "USO" and bars[0].start < _USO_EARLIEST:
        raise DatasetIntegrityError(
            f"{path}: USO history must begin no earlier than {_USO_EARLIEST.isoformat()}"
        )
    return (
        DatasetFileEvidence(
            path=relative_path,
            source=file_metadata.source,
            feed_or_venue=file_metadata.feed_or_venue,
            adjustment=file_metadata.adjustment,
            symbol=file_metadata.symbol,
            timeframe=file_metadata.timeframe,
            first_bar=bars[0].start,
            last_bar=bars[-1].end,
            row_count=len(bars),
            content_sha256=hashlib.sha256(data).hexdigest(),
            gap_summary=file_metadata.gap_summary,
            aggregation_policy=file_metadata.aggregation_policy,
        ),
        bars,
    )


def _is_equity_symbol(symbol: str) -> bool:
    return symbol != "BTC/USD"


def _is_utc_month_boundary(moment: datetime) -> bool:
    return (
        moment.day == 1
        and moment.hour == 0
        and moment.minute == 0
        and moment.second == 0
        and moment.microsecond == 0
    )


def _required_calendar_years(cutoff: datetime) -> tuple[int, ...]:
    last_included = cutoff - timedelta(microseconds=1)
    return tuple(range(_CANONICAL_ANCHOR.year, last_included.year + 1))


def _require_complete_calendar_evidence(
    calendar_files: tuple[CalendarFileEvidence, ...], cutoff: datetime
) -> None:
    expected_years = _required_calendar_years(cutoff)
    actual_years = tuple(item.year for item in calendar_files)
    if actual_years != expected_years:
        raise DatasetIntegrityError(
            f"frozen calendar years must be exactly {expected_years!r}, got {actual_years!r}"
        )
    for evidence in calendar_files:
        if evidence.first_session_date.month != 1 or evidence.last_session_date.month != 12:
            raise DatasetIntegrityError(
                f"frozen calendar {evidence.year} must cover the full calendar year"
            )


def _expected_session_bars(
    timeframe: Timeframe,
    sessions: dict[date, tuple[datetime, datetime]],
    *,
    start: datetime,
    cutoff: datetime,
) -> tuple[tuple[datetime, datetime, bool], ...]:
    expected: list[tuple[datetime, datetime, bool]] = []
    for session_open, session_close in sessions.values():
        if session_open < start or session_open >= cutoff:
            continue
        bar_start = session_open
        while bar_start + timeframe.nominal_duration <= session_close:
            expected.append((bar_start, bar_start + timeframe.nominal_duration, False))
            bar_start += timeframe.nominal_duration
        if bar_start < session_close:
            expected.append((bar_start, session_close, True))
    return tuple(expected)


def _validate_equity_bars_against_calendar(
    symbol: str,
    timeframe: Timeframe,
    bars: tuple[Bar, ...],
    sessions: dict[date, tuple[datetime, datetime]],
    *,
    complete_cutoff: datetime | None,
) -> None:
    actual = tuple((bar.start, bar.end, bar.is_partial) for bar in bars)
    if complete_cutoff is None:
        expected = _expected_session_bars(
            timeframe,
            sessions,
            start=bars[0].start.replace(hour=0, minute=0, second=0, microsecond=0),
            cutoff=(bars[-1].start + timedelta(days=1)).replace(
                hour=0, minute=0, second=0, microsecond=0
            ),
        )
    else:
        expected = _expected_session_bars(
            timeframe,
            sessions,
            start=_CANONICAL_ANCHOR,
            cutoff=complete_cutoff,
        )
    if actual != expected:
        raise DatasetIntegrityError(
            f"{symbol}: bars do not exactly match frozen exchange sessions and "
            "the canonical session aggregation"
        )


def _require_primary_evidence_policy(evidence: DatasetFileEvidence) -> None:
    expected = _PRIMARY_POLICY.get(evidence.symbol)
    if expected is None:
        raise DatasetIntegrityError(f"unsupported Phase 9 primary symbol {evidence.symbol!r}")
    feed, adjustment, timeframe = expected
    if (
        evidence.source != "alpaca"
        or evidence.adjustment != adjustment
        or evidence.timeframe != timeframe
        or evidence.aggregation_policy != "exclude_partial"
    ):
        raise DatasetIntegrityError(
            f"{evidence.symbol}: manifest provenance does not match the primary data policy"
        )
    if evidence.symbol == "BTC/USD":
        if evidence.feed_or_venue not in ALPACA_CRYPTO_LOCS:
            raise DatasetIntegrityError(
                "BTC/USD manifest provenance must bind one exact allowed Alpaca loc"
            )
    elif evidence.feed_or_venue != feed:
        raise DatasetIntegrityError(
            f"{evidence.symbol}: manifest provenance does not match the primary data policy"
        )
    if evidence.symbol == "USO" and evidence.first_bar < _USO_EARLIEST:
        raise DatasetIntegrityError(
            f"USO history must begin no earlier than {_USO_EARLIEST.isoformat()}"
        )


def build_dataset_manifest(paths: tuple[Path, ...], metadata: DatasetMetadata) -> DatasetManifest:
    """Build a frozen `DatasetManifest` from `paths`, one file per
    `metadata.files` entry at the same index. `creation_boundary` is
    derived, never caller-supplied. For the authoritative all-five dataset,
    it is BTC/USD's exact UTC month-boundary `last_bar`; partial structural
    builds use the latest recorded `last_bar`. Output file order is
    the canonical `(symbol, first_bar)` order regardless of `paths`'
    order, matching `DatasetManifest`'s own sort invariant."""
    canonical_metadata = _revalidate_metadata(metadata)
    root = _checked_root(canonical_metadata.local_root)
    if len(paths) != len(canonical_metadata.files):
        raise ValueError(
            f"paths ({len(paths)}) and metadata.files "
            f"({len(canonical_metadata.files)}) must have the same length"
        )
    has_equity = any(_is_equity_symbol(item.symbol) for item in canonical_metadata.files)
    if has_equity and not canonical_metadata.calendar_paths:
        raise DatasetIntegrityError("equity datasets require frozen local calendar-cache files")
    calendar_files, sessions, calendar_payloads = _load_frozen_calendars(
        root,
        canonical_metadata.calendar_paths,
        require_canonical_paths=False,
    )
    canonical_payloads = dict(calendar_payloads)
    file_evidences: list[DatasetFileEvidence] = []
    bars_by_symbol: dict[str, tuple[Bar, ...]] = {}
    for path, file_metadata in zip(paths, canonical_metadata.files, strict=True):
        checked_path, relative_path = _checked_file(root, path)
        data = checked_path.read_bytes()
        evidence, bars = _build_file_evidence(checked_path, relative_path, data, file_metadata)
        canonical_path = _canonical_dataset_file_path(
            evidence.symbol, evidence.timeframe, evidence.feed_or_venue
        )
        canonical_evidence = DatasetFileEvidence.model_validate(
            evidence.model_dump(mode="python") | {"path": canonical_path}
        )
        if canonical_path in canonical_payloads:
            raise DatasetIntegrityError(f"duplicate canonical evidence path {canonical_path!r}")
        canonical_payloads[canonical_path] = data
        file_evidences.append(canonical_evidence)
        bars_by_symbol[file_metadata.symbol] = bars
    ordered = tuple(
        sorted(
            file_evidences,
            key=lambda evidence: (
                evidence.symbol,
                evidence.timeframe.amount,
                evidence.timeframe.unit.value,
                evidence.timeframe.anchor.value,
                evidence.first_bar,
            ),
        )
    )
    symbols = tuple(evidence.symbol for evidence in ordered)
    complete_cutoff: datetime | None = None
    if symbols == _PRIMARY_SYMBOLS:
        btc_evidence = next(item for item in ordered if item.symbol == "BTC/USD")
        creation_boundary = btc_evidence.last_bar
        if not _is_utc_month_boundary(creation_boundary):
            raise DatasetIntegrityError(
                "all-five BTC history must end at an exact UTC calendar-month boundary"
            )
        _require_complete_calendar_evidence(calendar_files, creation_boundary)
        complete_cutoff = creation_boundary
        if bars_by_symbol["BTC/USD"][0].start != _CANONICAL_ANCHOR:
            raise DatasetIntegrityError(
                "BTC/USD history must begin at the canonical 2021-01-04 UTC anchor"
            )
    else:
        creation_boundary = max(evidence.last_bar for evidence in ordered)

    for evidence in ordered:
        _require_primary_evidence_policy(evidence)
        if _is_equity_symbol(evidence.symbol):
            _validate_equity_bars_against_calendar(
                evidence.symbol,
                evidence.timeframe,
                bars_by_symbol[evidence.symbol],
                sessions,
                complete_cutoff=complete_cutoff,
            )
    validated_manifest = DatasetManifest(
        schema_version=1,
        creation_boundary=creation_boundary,
        local_root=root,
        calendar_files=calendar_files,
        files=ordered,
    )
    published_root = _publish_canonical_evidence_set(root, canonical_payloads)
    return validated_manifest.model_copy(update={"local_root": published_root})


_LEGACY_GAP_SUMMARY_PREFIX = "carry_forward_zero_volume:"


def _parse_legacy_gap_summary_string(value: str) -> tuple[datetime, datetime, int] | None:
    """Parse the pre-`SyntheticGapRecord` free-text gap_summary format this
    codebase used to emit (`carry_forward_zero_volume:<start>/<end>:<count>`)
    -- still present in the already-frozen Task 8 dataset manifest on disk.
    Returns `None` for anything that isn't this exact legacy shape (the
    caller then tries the current `SyntheticGapRecord` format instead)."""
    if not value.startswith(_LEGACY_GAP_SUMMARY_PREFIX):
        return None
    body = value[len(_LEGACY_GAP_SUMMARY_PREFIX) :]
    try:
        span, count_text = body.rsplit(":", 1)
        start_text, end_text = span.split("/", 1)
        start = datetime.fromisoformat(start_text)
        end = datetime.fromisoformat(end_text)
        count = int(count_text)
    except (ValueError, IndexError):
        return None
    return start, end, count


def _btc_gap_windows_from_gap_summary(
    gap_summary: tuple[str, ...],
) -> frozenset[tuple[datetime, datetime]]:
    """Independently re-derive the (start, end) window declared by each
    `gap_summary` entry (current `SyntheticGapRecord` string or legacy
    free-text string) -- never trusted as a bare count, always parsed
    fresh. Used by `verify_dataset_manifest` to bind BTC/USD's declared
    inventory to exactly the authorized windows its own recorded
    `[first_bar, creation_boundary)` interval requires
    (`required_btc_gap_windows`), independently of
    `_verify_synthetic_gap_correspondence`'s per-record structural checks."""
    windows: set[tuple[datetime, datetime]] = set()
    for item in gap_summary:
        legacy = _parse_legacy_gap_summary_string(item)
        if legacy is not None:
            gap_start, gap_end, _count = legacy
        else:
            record = SyntheticGapRecord.from_canonical_string(item)
            gap_start, gap_end = record.start, record.end
        windows.add((gap_start, gap_end))
    return frozenset(windows)


def _verify_synthetic_gap_correspondence(
    evidence: DatasetFileEvidence, bars: tuple[Bar, ...]
) -> None:
    """Independently prove that `evidence.gap_summary` corresponds exactly
    to `bars` -- never trust the declared strings alone. Every declared gap
    (current `SyntheticGapRecord` strings, or the legacy free-text strings
    already frozen into the existing Task 8 dataset manifest) must resolve
    to real, present, zero-volume, flat-previous-close bars at its exact
    declared timestamps and count, must not overlap or duplicate another
    declared range, and (current-format records) must carry the exact
    canonical raw_timeframe/disposition/fill_method -- plus, for BTC/USD,
    the exact versioned policy_id/policy_hash and one of the five exact
    Task 8 authorized gap windows (legacy strings are held to the same
    authorized-window inventory). Conversely, for BTC/USD, any bar whose
    timestamp falls inside one of the five known-authorized gap windows and
    whose own shape matches the carry-forward fill signature (flat,
    zero-volume, equal to the previous bar's close) must be declared --
    never inferred from OHLC shape alone outside that exact, hash-bound
    timestamp inventory, so a genuine flat zero-volume bar elsewhere is
    always allowed."""
    by_start = {bar.start: bar for bar in bars}
    step = evidence.timeframe.nominal_duration
    declared_synthetic_starts: set[datetime] = set()
    declared_windows: list[tuple[datetime, datetime]] = []
    for item in evidence.gap_summary:
        legacy = _parse_legacy_gap_summary_string(item)
        record: SyntheticGapRecord | None = None
        if legacy is not None:
            gap_start, gap_end, missing_count = legacy
            if (gap_start, gap_end) not in AUTHORIZED_BTC_GAP_WINDOWS:
                raise DatasetIntegrityError(
                    f"{evidence.path}: legacy gap_summary window {gap_start.isoformat()}/"
                    f"{gap_end.isoformat()} is not part of the five authorized Task 8 "
                    "BTC/USD gap windows"
                )
        else:
            record = SyntheticGapRecord.from_canonical_string(item)
            if record.symbol != evidence.symbol or record.source != evidence.source:
                raise DatasetIntegrityError(
                    f"{evidence.path}: gap_summary record does not match this file's "
                    "symbol/source"
                )
            if record.target_timeframe != timeframe_token(evidence.timeframe):
                raise DatasetIntegrityError(
                    f"{evidence.path}: gap_summary record target_timeframe does not match "
                    "this file"
                )
            if record.raw_timeframe != _CANONICAL_RAW_MINUTE_TIMEFRAME:
                raise DatasetIntegrityError(
                    f"{evidence.path}: gap_summary record raw_timeframe must be "
                    f"{_CANONICAL_RAW_MINUTE_TIMEFRAME!r}, got {record.raw_timeframe!r}"
                )
            if record.disposition != _CANONICAL_GAP_DISPOSITION:
                raise DatasetIntegrityError(
                    f"{evidence.path}: gap_summary record disposition must be "
                    f"{_CANONICAL_GAP_DISPOSITION!r}, got {record.disposition!r}"
                )
            if record.fill_method != _CANONICAL_GAP_FILL_METHOD:
                raise DatasetIntegrityError(
                    f"{evidence.path}: gap_summary record fill_method must be "
                    f"{_CANONICAL_GAP_FILL_METHOD!r}, got {record.fill_method!r}"
                )
            gap_start, gap_end, missing_count = record.start, record.end, record.missing_count

        for seen_start, seen_end in declared_windows:
            if gap_start < seen_end and seen_start < gap_end:
                raise DatasetIntegrityError(
                    f"{evidence.path}: gap_summary window {gap_start.isoformat()}/"
                    f"{gap_end.isoformat()} overlaps a previously declared window"
                )
        declared_windows.append((gap_start, gap_end))

        if gap_start + step * missing_count != gap_end:
            raise DatasetIntegrityError(
                f"{evidence.path}: gap_summary entry start/end/count are inconsistent"
            )
        previous_bar = by_start.get(gap_start - step)
        if previous_bar is None:
            raise DatasetIntegrityError(
                f"{evidence.path}: gap_summary entry at {gap_start.isoformat()} has no "
                "preceding real bar to carry forward from"
            )
        previous_close = previous_bar.close
        for offset in range(missing_count):
            synthetic_start = gap_start + step * offset
            bar = by_start.get(synthetic_start)
            if bar is None:
                raise DatasetIntegrityError(
                    f"{evidence.path}: declared synthetic bar at {synthetic_start.isoformat()} "
                    "is absent from the dataset file"
                )
            if (bar.open, bar.high, bar.low, bar.close, bar.volume) != (
                previous_close,
                previous_close,
                previous_close,
                previous_close,
                0.0,
            ):
                raise DatasetIntegrityError(
                    f"{evidence.path}: declared synthetic bar at {synthetic_start.isoformat()} "
                    "is not a zero-volume flat previous-close continuity bar"
                )
            declared_synthetic_starts.add(synthetic_start)

        if record is not None and evidence.symbol == "BTC/USD":
            if (record.start, record.end) not in AUTHORIZED_BTC_GAP_WINDOWS:
                raise DatasetIntegrityError(
                    f"{evidence.path}: gap_summary window {record.start.isoformat()}/"
                    f"{record.end.isoformat()} is not part of the five authorized Task 8 "
                    "BTC/USD gap windows"
                )
            if record.policy_id != BTC_GAP_POLICY_ID or record.policy_hash != BTC_GAP_POLICY_HASH:
                raise DatasetIntegrityError(
                    f"{evidence.path}: gap_summary record policy_id/policy_hash does not "
                    "match the versioned Task 8 BTC/USD gap policy"
                )

    # A real zero-volume bar can and does happen (Alpaca crypto minute/hour
    # bars occasionally report zero volume for an otherwise ordinary,
    # price-moving hour) -- zero volume alone is never synthetic evidence.
    # Only within the five exact, hash-bound authorized Task 8 BTC/USD gap
    # windows does a matching flat/zero-volume/previous-close bar have to be
    # declared; the same shape anywhere else is always a genuine bar.
    if evidence.symbol == "BTC/USD":
        previous_close: float | None = None
        for bar in bars:
            looks_synthetic = (
                bar.volume == 0.0
                and bar.open == bar.high == bar.low == bar.close
                and previous_close is not None
                and bar.close == previous_close
            )
            in_authorized_window = any(
                window_start <= bar.start < window_end
                for window_start, window_end in AUTHORIZED_BTC_GAP_WINDOWS
            )
            undeclared = bar.start not in declared_synthetic_starts
            if looks_synthetic and in_authorized_window and undeclared:
                raise DatasetIntegrityError(
                    f"{evidence.path}: undeclared approved synthetic timestamp at "
                    f"{bar.start.isoformat()} falls inside an authorized Task 8 BTC/USD gap "
                    "window but has no corresponding gap_summary record"
                )
            previous_close = bar.close


def verify_dataset_manifest(manifest: DatasetManifest) -> None:
    """Re-read every file `manifest` records and fail closed
    (`DatasetIntegrityError`) the first time its current bytes disagree
    with what the manifest recorded -- checksum, row count, first bar, or
    last bar -- or the current content itself violates a structural
    requirement (re-checked via `_parse_bars`). Raises `FileNotFoundError`
    if a recorded file no longer exists."""
    canonical_manifest = _revalidate_dataset_manifest(manifest)
    symbols = tuple(file.symbol for file in canonical_manifest.files)
    if symbols != _PRIMARY_SYMBOLS:
        raise DatasetIntegrityError(
            f"manifest must contain exactly the five primary symbols {_PRIMARY_SYMBOLS!r}, "
            f"got {symbols!r}"
        )
    if not _is_utc_month_boundary(canonical_manifest.creation_boundary):
        raise DatasetIntegrityError(
            "DatasetManifest.creation_boundary must be an exact UTC calendar-month boundary"
        )
    for file_evidence in canonical_manifest.files:
        _require_primary_evidence_policy(file_evidence)
        canonical_path = _canonical_dataset_file_path(
            file_evidence.symbol,
            file_evidence.timeframe,
            file_evidence.feed_or_venue,
        )
        if file_evidence.path != canonical_path:
            raise DatasetIntegrityError(
                f"{file_evidence.symbol}: evidence must use canonical local path "
                f"{canonical_path!r}, got {file_evidence.path!r}"
            )
    _require_complete_calendar_evidence(
        canonical_manifest.calendar_files, canonical_manifest.creation_boundary
    )
    for calendar_evidence in canonical_manifest.calendar_files:
        canonical_calendar_path = _canonical_calendar_file_path(calendar_evidence.year)
        if calendar_evidence.path != canonical_calendar_path:
            raise DatasetIntegrityError(
                "calendar evidence must use canonical local path "
                f"{canonical_calendar_path!r}, got {calendar_evidence.path!r}"
            )
    root = _checked_root(canonical_manifest.local_root)
    calendar_paths = tuple(Path(item.path) for item in canonical_manifest.calendar_files)
    current_calendar_files, sessions, _calendar_payloads = _load_frozen_calendars(
        root, calendar_paths, require_canonical_paths=True
    )
    if current_calendar_files != canonical_manifest.calendar_files:
        raise DatasetIntegrityError("frozen calendar evidence drift")
    bars_by_symbol: dict[str, tuple[Bar, ...]] = {}
    for file_evidence in canonical_manifest.files:
        path, _relative = _checked_file(root, Path(file_evidence.path))
        data = path.read_bytes()
        recomputed_hash = hashlib.sha256(data).hexdigest()
        if recomputed_hash != file_evidence.content_sha256:
            raise DatasetIntegrityError(
                f"{file_evidence.path}: checksum drift, manifest recorded "
                f"{file_evidence.content_sha256}, file now hashes to {recomputed_hash}"
            )
        bars = _parse_bars(data, path, file_evidence.symbol, file_evidence.timeframe)
        if len(bars) != file_evidence.row_count:
            raise DatasetIntegrityError(
                f"{file_evidence.path}: row_count drift, manifest recorded "
                f"{file_evidence.row_count}, file now has {len(bars)}"
            )
        if bars[0].start != file_evidence.first_bar:
            raise DatasetIntegrityError(
                f"{file_evidence.path}: first_bar drift, manifest recorded "
                f"{file_evidence.first_bar!r}, file now starts at {bars[0].start!r}"
            )
        if bars[-1].end != file_evidence.last_bar:
            raise DatasetIntegrityError(
                f"{file_evidence.path}: last_bar drift, manifest recorded "
                f"{file_evidence.last_bar!r}, file now ends at {bars[-1].end!r}"
            )
        _verify_synthetic_gap_correspondence(file_evidence, bars)
        bars_by_symbol[file_evidence.symbol] = bars

    btc_evidence = next(item for item in canonical_manifest.files if item.symbol == "BTC/USD")
    if btc_evidence.first_bar != _CANONICAL_ANCHOR:
        raise DatasetIntegrityError(
            "BTC/USD history must begin at the canonical 2021-01-04 UTC anchor"
        )
    if btc_evidence.last_bar != canonical_manifest.creation_boundary:
        raise DatasetIntegrityError(
            "BTC/USD history must end exactly at DatasetManifest.creation_boundary"
        )
    declared_btc_windows = _btc_gap_windows_from_gap_summary(btc_evidence.gap_summary)
    required_btc_windows = required_btc_gap_windows(
        btc_evidence.first_bar, canonical_manifest.creation_boundary
    )
    if declared_btc_windows != required_btc_windows:
        missing = sorted(w[0].isoformat() for w in required_btc_windows - declared_btc_windows)
        foreign = sorted(w[0].isoformat() for w in declared_btc_windows - required_btc_windows)
        raise DatasetIntegrityError(
            "BTC/USD gap_summary does not match the authorized Task 8 gap windows "
            f"required for [{btc_evidence.first_bar.isoformat()}, "
            f"{canonical_manifest.creation_boundary.isoformat()}): missing={missing}, "
            f"foreign={foreign}"
        )
    for evidence in canonical_manifest.files:
        if _is_equity_symbol(evidence.symbol):
            _validate_equity_bars_against_calendar(
                evidence.symbol,
                evidence.timeframe,
                bars_by_symbol[evidence.symbol],
                sessions,
                complete_cutoff=canonical_manifest.creation_boundary,
            )
