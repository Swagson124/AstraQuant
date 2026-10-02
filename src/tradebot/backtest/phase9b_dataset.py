"""Authenticated raw-byte validation shared by custody sealing and sealed loading."""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path, PurePosixPath
from typing import Annotated, Literal, Protocol

from pydantic import Field, RootModel, StrictInt

from tradebot.automation.models import canonical_json_bytes
from tradebot.backtest.phase9b_authority import (
    Phase9BAuthorityContext,
    Phase9BCustodyPreparationPayload,
    Phase9BDataError,
    Phase9BDeclaredInput,
    Phase9BDevelopmentDataCapability,
    _FrozenModel,
    _rebuild,
    _relative_path,
    _strict_json,
    require_development_data_authority,
)
from tradebot.backtest.phase9b_custody import (
    PathOperations,
    Phase9BPlannedDatasetFile,
    Phase9BValidatedDataset,
    _bounds,
    _checked_policy,
    _metadata,
    _requested_paths,
    _utc_text,
    validate_manifest_metadata_and_paths,
)
from tradebot.backtest.phase9b_models import (
    Phase9BDatasetFile,
    Phase9BDatasetManifest,
    Phase9BOperation,
    Phase9BPolicy,
    Sha256,
)
from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe


class Phase9BSessionCalendar(Protocol):
    """Calendar schedule supplied by the caller and bound by its schedule digest."""

    def expected_intervals(
        self,
        symbol: str,
        timeframe: Timeframe,
        start: datetime,
        end: datetime,
    ) -> tuple[tuple[datetime, datetime], ...]:
        """Return every eligible complete regular-session interval in order."""
        ...


class Phase9BPartialBarEvidence(_FrozenModel):
    """Canonical exclusion evidence; never contributes an eligible complete bar."""

    source_repo_relative_path: str
    source_sha256: Sha256
    line_number: Annotated[StrictInt, Field(ge=1)]
    timestamp: datetime
    end_timestamp: datetime
    symbol: Literal["SPY"]
    timeframe: Literal["15min"]
    row_identity_sha256: Sha256


class Phase9BCoverageEvidence(_FrozenModel):
    """Deterministic complete-slot coverage for the exact approved interval."""

    start_bound: datetime
    end_bound: datetime
    expected_slot_count: Annotated[StrictInt, Field(ge=1)]
    complete_bar_count: Annotated[StrictInt, Field(ge=1)]
    calendar_closure_count: Annotated[StrictInt, Field(ge=0)]
    unexpected_missing_count: Annotated[StrictInt, Field(ge=0)]


class Phase9BParsedDataset(_FrozenModel):
    """Complete immutable bars, excluded partial evidence, and exact coverage."""

    bars: tuple[Bar, ...]
    excluded_partial_bars: tuple[Phase9BPartialBarEvidence, ...]
    coverage: Phase9BCoverageEvidence
    authority_verified: Literal[True] = True


def build_partial_bar_evidence(
    *,
    bar: Bar,
    source_repo_relative_path: str | PurePosixPath,
    source_sha256: str,
    line_number: int,
) -> Phase9BPartialBarEvidence:
    """Construct the one canonical, source-bound representation used by both paths."""
    try:
        checked = _rebuild(bar, Bar)
        path = _relative_path(str(source_repo_relative_path).replace("\\", "/"))
        digest = source_sha256.lower()
        if not checked.is_partial or checked.symbol != "SPY" or checked.timeframe != _timeframe():
            raise ValueError("partial SPY/15min bar required")
        return Phase9BPartialBarEvidence(
            source_repo_relative_path=path,
            source_sha256=digest,
            line_number=line_number,
            timestamp=checked.start,
            end_timestamp=checked.end,
            symbol="SPY",
            timeframe="15min",
            row_identity_sha256=hashlib.sha256(canonical_json_bytes(checked)).hexdigest(),
        )
    except (ValueError, TypeError, AttributeError) as exc:
        raise Phase9BDataError("INVALID_PROVENANCE", str(exc)) from exc


def _timeframe() -> Timeframe:
    return Timeframe.from_config("15min", "equity")


def _source_digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _parse_rows(raw: bytes, policy: Phase9BPolicy) -> tuple[tuple[int, Bar], ...]:
    required = {
        "symbol",
        "timeframe",
        "start",
        "end",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "is_partial",
    }
    try:
        if type(raw) is not bytes or not raw or raw.startswith(b"\xef\xbb\xbf"):
            raise ValueError("nonempty UTF-8 JSONL without BOM required")
        rows = []
        for line_number, line in enumerate(raw.splitlines(), 1):
            payload = _strict_json(line, parse_float=Decimal)
            if type(payload) is not dict or set(payload) != required:
                raise ValueError("bar has missing or undeclared fields")
            if payload["symbol"] != "SPY" or payload["timeframe"] != "15min":
                raise ValueError("bar requires exact SPY/15min identity")
            if type(payload["is_partial"]) is not bool:
                raise ValueError("is_partial must be a boolean")
            start, end = _utc_text(payload["start"]), _utc_text(payload["end"])
            if (
                start.second
                or start.minute % 15
                or not timedelta(0) < end - start <= timedelta(minutes=15)
            ):
                raise ValueError("bar interval is not 15-minute aligned")
            if not payload["is_partial"] and end - start != timedelta(minutes=15):
                raise ValueError("complete bar duration is not 15 minutes")
            if not policy.development.start <= start < end < policy.development.end:
                raise ValueError("bar outside exact half-open development bounds")
            exact_values: dict[str, Decimal] = {}
            for field in ("open", "high", "low", "close", "volume"):
                value = payload[field]
                if type(value) not in {int, Decimal, str}:
                    raise ValueError("price/volume must be finite numeric values")
                if type(value) is str and not re.fullmatch(r"-?(?:0|[1-9]\d*)(?:\.\d+)?", value):
                    raise ValueError("noncanonical numeric string")
                try:
                    number = Decimal(value)
                except (InvalidOperation, ValueError) as exc:
                    raise ValueError("invalid decimal price or volume") from exc
                if not number.is_finite() or (number < 0 if field == "volume" else number <= 0):
                    raise ValueError("prices must be positive and volume nonnegative, all finite")
                exact_values[field] = number
            if not (
                exact_values["low"]
                <= min(exact_values["open"], exact_values["close"])
                <= max(exact_values["open"], exact_values["close"])
                <= exact_values["high"]
            ):
                raise ValueError("exact raw OHLC values do not satisfy low <= open/close <= high")
            values: dict[str, float] = {}
            for field, exact_value in exact_values.items():
                converted = float(exact_value)
                if not math.isfinite(converted) or (
                    converted < 0 if field == "volume" else converted <= 0
                ):
                    raise ValueError("OHLCV value is outside the supported Bar float range")
                values[field] = converted
            bar = Bar(
                symbol="SPY",
                timeframe=_timeframe(),
                start=start,
                end=end,
                is_partial=payload["is_partial"],
                **values,
            )
            rows.append((line_number, bar))
        if not rows:
            raise ValueError("empty input")
        return tuple(rows)
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError) as exc:
        raise Phase9BDataError("INVALID_PROVENANCE", str(exc)) from exc


def _read_source(path: Path, reader: Callable[[Path], bytes]) -> bytes:
    try:
        raw = reader(path)
        if type(raw) is not bytes:
            raise ValueError("reader must return exact bytes")
        return raw
    except (OSError, ValueError, TypeError) as exc:
        raise Phase9BDataError(
            "INVALID_PROVENANCE", "cannot read exact declared source bytes"
        ) from exc


def _file_from_rows(
    declared: Phase9BDeclaredInput | Phase9BPlannedDatasetFile,
    raw: bytes,
    digest: str,
    records: tuple[tuple[int, Bar], ...],
) -> Phase9BDatasetFile:
    first, last = records[0][1].start, records[-1][1].start
    if (first, last) != (declared.first_timestamp, declared.last_timestamp):
        raise Phase9BDataError(
            "INVALID_PROVENANCE", "raw first/last timestamps differ from declaration"
        )
    return Phase9BDatasetFile(
        relative_path=declared.relative_path,
        byte_length=len(raw),
        content_sha256=digest,
        row_count=len(records),
        complete_row_count=sum(not bar.is_partial for _, bar in records),
        partial_row_count=sum(bar.is_partial for _, bar in records),
        first_timestamp=first,
        last_timestamp=last,
        symbol="SPY",
        timeframe="15min",
        provenance=declared.provenance,
    )


def _coverage(
    all_bars: tuple[Bar, ...],
    calendar: Phase9BSessionCalendar,
    calendar_identity: Mapping[str, str],
    policy: Phase9BPolicy,
) -> tuple[tuple[Bar, ...], Phase9BCoverageEvidence]:
    try:
        intervals = calendar.expected_intervals(
            "SPY", _timeframe(), policy.development.start, policy.development.end
        )
        if type(intervals) is not tuple or not intervals:
            raise ValueError("calendar must provide a nonempty immutable schedule")
        previous_end = None
        for interval in intervals:
            if type(interval) is not tuple or len(interval) != 2:
                raise ValueError("invalid calendar interval")
            start, end = interval
            if (
                type(start) is not datetime
                or type(end) is not datetime
                or start.utcoffset() != UTC.utcoffset(None)
                or end.utcoffset() != UTC.utcoffset(None)
                or start.second
                or start.microsecond
                or start.minute % 15
                or end - start != timedelta(minutes=15)
                or not policy.development.start <= start < end < policy.development.end
                or previous_end is not None
                and start < previous_end
            ):
                raise ValueError("invalid, duplicate, or unordered calendar schedule")
            previous_end = end
        schedule_raw = canonical_json_bytes(RootModel[object]([[a, b] for a, b in intervals]))
        if hashlib.sha256(schedule_raw).hexdigest() != calendar_identity["schedule_sha256"]:
            raise ValueError("session calendar identity mismatch")
        expected = dict(intervals)
        seen: set[tuple[datetime, bool]] = set()
        previous_start = None
        complete = []
        for bar in all_bars:
            if previous_start is not None and bar.start < previous_start:
                raise ValueError("raw rows are not monotonic")
            previous_start = bar.start
            identity = (bar.start, bar.is_partial)
            if identity in seen:
                raise ValueError("duplicate raw bar identity")
            seen.add(identity)
            slot_end = expected.get(bar.start)
            if slot_end is None or bar.end > slot_end or not bar.is_partial and bar.end != slot_end:
                raise ValueError("bar outside bound regular-session schedule")
            if not bar.is_partial:
                complete.append(bar)
        missing = set(expected) - {bar.start for bar in complete}
        if missing:
            raise ValueError("complete eligible bars do not cover every expected slot")
        open_days = {start.date() for start, _ in intervals}
        total_days = (policy.development.end.date() - policy.development.start.date()).days
        coverage = Phase9BCoverageEvidence(
            start_bound=policy.development.start,
            end_bound=policy.development.end,
            expected_slot_count=len(intervals),
            complete_bar_count=len(complete),
            calendar_closure_count=total_days - len(open_days),
            unexpected_missing_count=0,
        )
        return tuple(complete), coverage
    except (ValueError, TypeError, AttributeError, KeyError) as exc:
        raise Phase9BDataError("INVALID_PROVENANCE", str(exc)) from exc


def _collect_evidence(
    records: tuple[tuple[int, Bar], ...],
    source: str,
    digest: str,
) -> tuple[Phase9BPartialBarEvidence, ...]:
    return tuple(
        build_partial_bar_evidence(
            bar=bar, source_repo_relative_path=source, source_sha256=digest, line_number=line
        )
        for line, bar in records
        if bar.is_partial
    )


def seal_phase9b_dataset_manifest(
    *,
    authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    policy: Phase9BPolicy,
    calendar: Phase9BSessionCalendar,
    read_data_bytes: Callable[[Path], bytes],
    path_ops: PathOperations,
) -> Phase9BDatasetManifest:
    """Authenticate custody, inspect literal inputs once, and return a seal without writing."""
    verified = require_development_data_authority(
        authority, authority_context, Phase9BOperation.CUSTODY_SEAL_MANIFEST
    )
    payload = verified.payload
    if not isinstance(payload, Phase9BCustodyPreparationPayload):
        raise Phase9BDataError("BLOCKED_AUTHORITY", "custody authority required")
    require_development_data_authority(
        authority, authority_context, Phase9BOperation.CUSTODY_OPEN_RAW
    )
    policy = _checked_policy(policy, authority_context)
    # Validate *every* declaration before inspecting or opening even the first file.
    for declared in payload.declared_inputs:
        if (declared.start, declared.end) != (policy.development.start, policy.development.end):
            raise Phase9BDataError("INVALID_PROVENANCE", "declared export bounds mismatch")
        _bounds(declared.first_timestamp, declared.last_timestamp, policy)
        _metadata(
            payload.adjustment_lineage,
            payload.calendar_identity,
            declared.provenance,
            policy,
            declared.last_timestamp,
        )
    input_root = path_ops.require_local_plain_directory(Path(verified.context.input_root))
    path_ops.require_absent_local_output(
        Path(verified.context.output_root), disjoint_from=input_root
    )
    allowlist = tuple(item.relative_path for item in payload.declared_inputs)
    paths = tuple(
        path_ops.require_allowlisted_child(
            input_root, item.relative_path, allowed_relative_paths=allowlist
        )
        for item in payload.declared_inputs
    )
    all_bars: list[Bar] = []
    files: list[Phase9BDatasetFile] = []
    excluded: list[Phase9BPartialBarEvidence] = []
    for declared, path in zip(payload.declared_inputs, paths, strict=True):
        path_ops.require_local_plain_file(path)
        raw = _read_source(path, read_data_bytes)
        digest = _source_digest(raw)
        records = _parse_rows(raw, policy)
        files.append(_file_from_rows(declared, raw, digest, records))
        all_bars.extend(bar for _, bar in records)
        excluded.extend(_collect_evidence(records, declared.source_repo_relative_path, digest))
    _, coverage = _coverage(tuple(all_bars), calendar, payload.calendar_identity, policy)
    return Phase9BDatasetManifest(
        schema_version=1,
        symbol="SPY",
        timeframe="15min",
        start=policy.development.start,
        end=policy.development.end,
        files=tuple(files),
        allowed_relative_paths=allowlist,
        adjustment_lineage=payload.adjustment_lineage,
        calendar_identity=payload.calendar_identity,
        coverage=coverage.model_dump(mode="json"),
        excluded_partial_bars=tuple(item.model_dump(mode="json") for item in excluded),
        custody_authority_sha256=authority_context.authority_sha256,
    )


def open_and_validate_phase9b_bars(
    *,
    authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    dataset: Phase9BValidatedDataset,
    policy: Phase9BPolicy,
    calendar: Phase9BSessionCalendar,
    read_data_bytes: Callable[[Path], bytes],
) -> Phase9BParsedDataset:
    """Reauthenticate and revalidate bindings before opening each sealed file once."""
    require_development_data_authority(authority, authority_context, Phase9BOperation.SEAL)
    require_development_data_authority(
        authority, authority_context, Phase9BOperation.CUSTODY_MANIFEST_VALIDATE
    )
    try:
        canonical = _rebuild(dataset, Phase9BValidatedDataset)
    except (ValueError, TypeError, AttributeError) as exc:
        raise Phase9BDataError("INVALID_PROVENANCE", str(exc)) from exc
    _requested_paths(
        authority_context,
        input_root=canonical.input_root,
        output_root=canonical.output_root,
        manifest_path=canonical.manifest_path,
    )
    policy = _checked_policy(policy, authority_context)
    # Pure bindings are checked before any path is passed to filesystem operations.
    if len(canonical.files) != len(canonical.manifest.files):
        raise Phase9BDataError("BLOCKED_DATA_ISOLATION", "planned file list mismatch")
    for planned, declared in zip(canonical.files, canonical.manifest.files, strict=True):
        try:
            _relative_path(declared.relative_path)
            expected_path = canonical.input_root / declared.relative_path
            expected_source = expected_path.relative_to(
                Path(authority_context.repository_root)
            ).as_posix()
            if (
                str(planned.path) != str(expected_path)
                or planned.source_repo_relative_path != expected_source
                or planned.model_dump(exclude={"path", "source_repo_relative_path"})
                != declared.model_dump()
            ):
                raise ValueError("planned file binding differs from manifest")
        except (ValueError, TypeError) as exc:
            raise Phase9BDataError("BLOCKED_DATA_ISOLATION", str(exc)) from exc
    ops = PathOperations.system()
    planned_files = validate_manifest_metadata_and_paths(
        authority=authority,
        authority_context=authority_context,
        manifest=canonical.manifest,
        input_root=canonical.input_root,
        policy=policy,
        path_ops=ops,
    )
    ops.require_absent_local_output(canonical.output_root, disjoint_from=canonical.input_root)
    all_bars: list[Bar] = []
    excluded: list[Phase9BPartialBarEvidence] = []
    for declared in planned_files:
        path = ops.require_local_plain_file(declared.path)
        raw = _read_source(path, read_data_bytes)
        digest = _source_digest(raw)
        if digest != declared.content_sha256 or len(raw) != declared.byte_length:
            raise Phase9BDataError("INVALID_PROVENANCE", "raw bytes disagree with manifest")
        records = _parse_rows(raw, policy)
        actual = _file_from_rows(declared, raw, digest, records)
        if actual.model_dump() != declared.model_dump(
            exclude={"path", "source_repo_relative_path"}
        ):
            raise Phase9BDataError(
                "INVALID_PROVENANCE", "raw row counts or metadata disagree with manifest"
            )
        all_bars.extend(bar for _, bar in records)
        excluded.extend(_collect_evidence(records, declared.source_repo_relative_path, digest))
    ordered, coverage = _coverage(
        tuple(all_bars), calendar, canonical.manifest.calendar_identity, policy
    )
    if coverage.model_dump(mode="json") != dict(canonical.manifest.coverage):
        raise Phase9BDataError(
            "INVALID_PROVENANCE", "computed coverage differs from sealed manifest"
        )
    actual_partial = tuple(item.model_dump(mode="json") for item in excluded)
    if actual_partial != tuple(dict(item) for item in canonical.manifest.excluded_partial_bars):
        raise Phase9BDataError(
            "INVALID_PROVENANCE", "partial-bar evidence differs from sealed manifest"
        )
    return Phase9BParsedDataset(
        bars=ordered, excluded_partial_bars=tuple(excluded), coverage=coverage
    )
