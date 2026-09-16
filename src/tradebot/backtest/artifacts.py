"""Canonical Phase 8 backtest artifacts (Task 8): deterministic run IDs and
atomic, byte-reproducible JSON/JSONL output for one completed backtest run.

Every artifact this module writes is a pure function of its logical inputs
(``run_id``, the validated ``BacktestResult``/``MetricsResult``/
``StrategyComparison``) -- never of the caller's own output directory path,
and never of wall-clock write time. Two fresh, differently-located output
directories written from identical logical inputs are therefore always
byte-identical (see ``BacktestArtifactWriter.write``'s own docstring).

Canonical JSON/JSONL follows this codebase's own established convention
(``core.portfolio_snapshot._canonical_json``, ``core.exposure_ledger.
_canonical_json``): ``json.dumps(payload, sort_keys=True,
separators=(",", ":"), allow_nan=False)``. ``allow_nan=False`` is not a
redundant belt-and-suspenders check -- some existing core models (e.g.
``Fill.quantity``/``Fill.price``, whose own validators only reject
``<= 0``, a comparison NaN always fails) can carry a NaN/Infinity float
through *ordinary* construction untouched, so this module's own encoding
step is the last, necessary line of defense before anything reaches disk.

Every Decimal/datetime field is rendered through Pydantic's own
``model_dump(mode="json")`` boundary, exactly as the rest of this codebase
already does at its public reporting boundaries: a ``Decimal`` becomes its
own exact digit string (never a lossy binary-float round-trip), and a UTC
``datetime`` becomes an ISO-8601 string. Nothing in this module re-derives
either conversion by hand.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path, PosixPath, WindowsPath

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from tradebot.backtest.metrics import (
    MetricsResult,
    StrategyComparison,
    compare_strategies,
    compute_metrics,
)
from tradebot.backtest.models import BacktestResult, ExecutionResult, RoundTripTrade
from tradebot.core.config import RiskConfig, Settings, StrategyConfig

ARTIFACT_SCHEMA_VERSION = 4
"""The one canonical Phase 8 artifact-set schema version this module
produces. A future incompatible change to the artifact set/shape bumps
this constant; nothing here ever writes an artifact without recording it
in ``manifest.json``. v2 (Task 9) adds ``provenance.json`` (the exact
``BacktestRunProvenance`` -- settings/risk/strategy config content -- this
run's own composition was built from) to the closed artifact set. v3
(Phase 9 Packet B v6a remediation, invariant (C)) adds the independent,
hash-bound ``control_activations.jsonl`` artifact -- ``metrics.json``'s own
``control_activations`` field is always recomputed from it (via the
canonical ``BacktestResult.control_activations`` authority), never
self-authenticated from ``metrics.json`` alone. v4 adds ``activity.json``:
successful activity is independently derived from canonical run evidence;
legacy in-memory results explicitly report unavailable observability."""

RUN_ID_SCHEMA_VERSION = 4
"""v2 (Task 9) replaces v1's optional, raw-byte-hashed
``strategy_config_dir`` binding with a required, parsed-and-validated
``BacktestRunProvenance`` binding -- content-sensitive (any real
settings/risk/strategy field change always changes the run ID) and
path/comment/formatting-insensitive (two directories holding differently
laid-out but semantically identical YAML always agree). v3 (Phase 9 Packet B
v6a remediation, invariant (B)) additionally binds an optional, validated
``score_start``/``score_end`` scoring window -- so a run scored over one
interval and an otherwise-identical run scored over a different interval (or
unscored) never collide on the same run ID. v4 isolates the activity-artifact
contract from historical output namespaces."""


class BacktestRunProvenance(BaseModel):
    """The exact settings/risk/strategy configuration content one
    `run_backtest` composition was built from -- `Settings`/`RiskConfig`
    loaded from the run's own `runtime_config_dir`, plus every strategy
    config found there (`build_strategies_from_config`'s own full
    candidate set, before its `enabled` filter -- so a currently-disabled
    strategy's own content still participates in identity, matching
    `build_run_id`'s own "content the run depends on" contract even though
    it contributes no strategy instance to this particular run).

    `strategy_configs` must already be sorted by `name` with no duplicate
    `name` -- `load_strategy_configs`'s own `sorted(strategies_dir.glob(
    "*.yaml"))` load order already produces this for a well-formed
    `config/strategies/` directory; this model never re-sorts it, so a
    caller assembling one from a differently-ordered or duplicate-named
    source fails closed here instead of silently producing an ambiguous
    identity."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    settings: Settings
    risk_config: RiskConfig
    strategy_configs: tuple[StrategyConfig, ...]

    @model_validator(mode="after")
    def _validate(self) -> BacktestRunProvenance:
        names = [config.name for config in self.strategy_configs]
        if names != sorted(names):
            raise ValueError("BacktestRunProvenance.strategy_configs must be sorted by name")
        if len(set(names)) != len(names):
            raise ValueError("BacktestRunProvenance.strategy_configs names must be unique")
        return self


def _reconstruct_canonical_provenance(provenance: object) -> BacktestRunProvenance:
    """Task 9 exact-review remediation (Important 6): both public
    boundaries that consume a caller-supplied `BacktestRunProvenance`
    (`build_run_id`, `BacktestArtifactWriter.write`) previously checked
    only the exact top-level type -- `pydantic`'s own `model_copy(update=
    {...})` never re-runs a model's validators, so a caller could hand in
    a `BacktestRunProvenance` whose own top-level type is genuine but whose
    `strategy_configs` were swapped post-construction (bypassing this
    class's own sorted/no-duplicate `_validate` invariant above), or whose
    nested `settings`/`risk_config`/each `StrategyConfig` was built via
    `model_construct` (skips validation entirely while still reporting the
    exact right `type()`) or a hostile subclass. `type(x) is not Y` alone
    catches a subclass but never a same-class validator bypass.

    This performs genuine bottom-up canonical reconstruction: each nested
    `StrategyConfig`, then `Settings`/`RiskConfig`, then the top-level
    `BacktestRunProvenance` itself, are each rebuilt via `model_validate`
    on a plain-Python `model_dump` of the caller's own instance -- never
    `model_copy`, which would silently carry forward the same bypassed
    state. `model_validate` genuinely re-runs every real field/model
    validator (including `StrategyConfig`'s own `parameters` dispatch and
    this class's own sorted/no-duplicate check), so any hostile bypass at
    any nesting level fails closed here, before either caller ever hashes
    or writes anything derived from it. Returns the reconstructed,
    fully-revalidated instance -- callers must use it, never the original
    caller-supplied object, for any further hashing/serialization.

    Every attribute access below (including the very first
    `provenance.strategy_configs`) is deliberately inside this same `try`:
    a `BacktestRunProvenance.model_construct()` built with missing fields
    reports the exact right top-level `type()` (so the check above lets it
    through) while leaving those fields entirely unset, so merely reading
    them raises a raw `AttributeError` -- that must fail closed exactly
    like a `ValidationError`/`TypeError`, never propagate past this
    function uncaught."""
    if type(provenance) is not BacktestRunProvenance:
        raise ArtifactWriteError(
            f"provenance must be an exact BacktestRunProvenance, got {provenance!r}"
        )
    try:
        strategy_configs = provenance.strategy_configs
        if type(strategy_configs) is not tuple:
            raise ArtifactWriteError(
                "provenance.strategy_configs must be an exact tuple, got "
                f"{type(strategy_configs)!r}"
            )
        for config in strategy_configs:
            if type(config) is not StrategyConfig:
                raise ArtifactWriteError(
                    f"provenance.strategy_configs entries must be exact StrategyConfig, got "
                    f"{type(config)!r}"
                )
        settings = provenance.settings
        if type(settings) is not Settings:
            raise ArtifactWriteError(
                f"provenance.settings must be an exact Settings, got {type(settings)!r}"
            )
        risk_config = provenance.risk_config
        if type(risk_config) is not RiskConfig:
            raise ArtifactWriteError(
                f"provenance.risk_config must be an exact RiskConfig, got " f"{type(risk_config)!r}"
            )
        reconstructed_strategy_configs = tuple(
            StrategyConfig.model_validate(config.model_dump(mode="python"))
            for config in strategy_configs
        )
        reconstructed_settings = Settings.model_validate(settings.model_dump(mode="python"))
        reconstructed_risk_config = RiskConfig.model_validate(risk_config.model_dump(mode="python"))
        return BacktestRunProvenance(
            settings=reconstructed_settings,
            risk_config=reconstructed_risk_config,
            strategy_configs=reconstructed_strategy_configs,
        )
    except (AttributeError, TypeError, ValidationError) as exc:
        raise ArtifactWriteError(f"provenance failed canonical reconstruction: {exc}") from exc


_CONCRETE_PATH_TYPES = (PosixPath, WindowsPath)
"""The only two concrete classes `pathlib.Path.__new__` ever actually
returns -- `Path` itself is a dispatcher, never directly instantiated, so
`type(value) is Path` is *always* False for every genuine `Path(...)`
call on every platform (a real bug this module's own construction guards
had; see test_artifacts.py). Checking membership in this tuple instead
still rejects a hostile third-party `Path` subclass (e.g. one lying about
its own `read_bytes()`/`exists()`), the original intent, while actually
accepting ordinary `Path` instances."""

_ARTIFACT_NAMES = (
    "activity.json",
    "config.json",
    "control_activations.jsonl",
    "equity_curve.jsonl",
    "execution_results.jsonl",
    "metrics.json",
    "provenance.json",
    "round_trip_trades.jsonl",
    "strategy_comparison.json",
)
"""The exact, closed artifact set (excluding ``manifest.json`` itself,
which is always written last and describes every file in this tuple) --
pinned so an accidental future addition/removal is caught by
``test_artifacts.py``'s own exact-set test. ``control_activations.jsonl``
(v3, Phase 9 Packet B v6a remediation, invariant (C)) is the one
independent, hash-bound source of control-activation evidence --
``metrics.json``'s own ``control_activations`` field is always recomputed
from it (via the canonical ``BacktestResult.control_activations``
authority), never self-authenticated."""

__all__ = [
    "ARTIFACT_SCHEMA_VERSION",
    "RUN_ID_SCHEMA_VERSION",
    "ArtifactWriteError",
    "BacktestArtifactManifest",
    "BacktestArtifactWriter",
    "BacktestRunProvenance",
    "ManifestFileEntry",
    "build_run_id",
]


class ArtifactWriteError(Exception):
    """Raised for malformed writer/run-id-builder input, or for a payload
    that cannot be canonically encoded (e.g. a NaN/Infinity float) --
    fail-closed, never a silent coercion or a torn write."""


def _canonical_json_text(payload: object) -> str:
    try:
        return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ArtifactWriteError(
            "artifact payload contains a non-finite (NaN/Infinity) number or a "
            "non-JSON-serializable value"
        ) from exc


def _canonical_json_bytes(payload: object) -> bytes:
    return (_canonical_json_text(payload) + "\n").encode("utf-8")


def _canonical_jsonl_bytes(records: list[object]) -> bytes:
    lines = [_canonical_json_text(record) for record in records]
    body = "\n".join(lines)
    if body:
        body += "\n"
    return body.encode("utf-8")


_REPLACE_MAX_ATTEMPTS = 5
_REPLACE_RETRY_DELAY_SECONDS = 0.05


def _replace_with_retry(tmp_path: Path, final_path: Path) -> None:
    """``os.replace`` onto ``final_path``, retried a small bounded number of
    times on a transient ``PermissionError`` -- independently reproduced on
    this repository's Windows development environment, where a
    freshly-created sibling temp file is occasionally still briefly held
    open by real-time antivirus/indexer scanning at the exact instant this
    rename is attempted (WinError 32, "used by another process"), never
    observed to persist beyond a handful of milliseconds. Only
    ``PermissionError`` is retried -- a genuine ACL/permission failure would
    also raise it, but always deterministically on every attempt, so this
    loop costs such a caller nothing but a few short sleeps before the same
    error still propagates; any other exception type (including a plain
    ``OSError`` that is not a ``PermissionError``) is never retried."""
    last_error: PermissionError | None = None
    for attempt in range(_REPLACE_MAX_ATTEMPTS):
        try:
            os.replace(tmp_path, final_path)
            return
        except PermissionError as exc:
            last_error = exc
            if attempt + 1 < _REPLACE_MAX_ATTEMPTS:
                time.sleep(_REPLACE_RETRY_DELAY_SECONDS)
    if last_error is None:  # pragma: no cover - defensive against an invalid retry budget
        raise RuntimeError("replace retry loop exhausted without recording an error")
    raise last_error


def _atomic_write(final_path: Path, data: bytes) -> None:
    """Writes ``data`` to a sibling temp file in ``final_path``'s own
    directory, then atomically renames it into place (``os.replace`` is
    atomic on both POSIX and Windows for a same-volume rename) -- the
    final path never observably holds a partial/torn write. On any
    failure before the rename completes, the orphaned temp file (if it
    was created at all) is removed and the original exception
    propagates; the final path is left exactly as it was before this call
    (absent on a fresh write, or still holding its prior complete content
    on an overwrite)."""
    tmp_path = final_path.with_name(f".{final_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with open(tmp_path, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        _replace_with_retry(tmp_path, final_path)
    except BaseException:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def build_run_id(
    *,
    config: object,
    data_paths: tuple[Path, ...],
    provenance: BacktestRunProvenance,
    score_start: datetime | None = None,
    score_end: datetime | None = None,
) -> str:
    """Derives a deterministic run ID (schema v3, Phase 9 Packet B v6a
    remediation) from the exact *content* a run depends on -- ``config``'s
    own canonical field values, a SHA-256 digest of each data file's bytes,
    ``provenance``'s own parsed-and-validated settings/risk/strategy
    content, and an optional validated ``score_start``/``score_end`` scoring
    window (invariant (B): binds so a scored run and an otherwise-identical
    unscored run, or two runs scored over different windows, can never
    collide on the same run ID) -- never from the literal filesystem paths
    supplied for any of them. Two directory layouts holding byte-identical
    (or merely semantically identical -- provenance is parsed content, not
    raw bytes, so whitespace/comment/key-order differences never matter)
    config/data/runtime-config content, at any paths and in any
    ``data_paths`` order, always produce the identical run ID (the per-file
    digests are sorted before hashing, so caller-supplied order never
    matters either); a single real change to any data file, any ``config``
    field, any settings/risk/strategy field ``provenance`` carries, or the
    scoring window, always changes it."""
    from tradebot.backtest.config import BacktestConfig

    if type(config) is not BacktestConfig:
        raise ArtifactWriteError(
            f"build_run_id: config must be an exact BacktestConfig, got {type(config)!r}"
        )
    try:
        canonical_config = BacktestConfig.model_validate(config.model_dump(mode="python"))
    except (AttributeError, TypeError, ValidationError, ValueError) as exc:
        raise ArtifactWriteError(
            f"build_run_id: config failed canonical reconstruction: {exc}"
        ) from exc
    if type(data_paths) is not tuple or not all(
        type(p) in _CONCRETE_PATH_TYPES for p in data_paths
    ):
        raise ArtifactWriteError("build_run_id: data_paths must be a tuple of Path")
    if not data_paths:
        raise ArtifactWriteError("build_run_id: data_paths must not be empty")
    try:
        canonical_provenance = _reconstruct_canonical_provenance(provenance)
    except ArtifactWriteError as exc:
        raise ArtifactWriteError(f"build_run_id: {exc}") from exc
    if (score_start is None) != (score_end is None):
        raise ArtifactWriteError(
            "build_run_id: score_start and score_end must both be provided or both omitted, got "
            f"score_start={score_start!r} score_end={score_end!r}"
        )
    if score_start is not None:
        for name, value in (("score_start", score_start), ("score_end", score_end)):
            is_naive_or_offset = value.tzinfo is None or value.utcoffset() != timedelta(0)
            if type(value) is not datetime or is_naive_or_offset:
                raise ArtifactWriteError(
                    f"build_run_id: {name} must be a timezone-aware UTC datetime, got {value!r}"
                )
        if score_end <= score_start:
            raise ArtifactWriteError(
                f"build_run_id: score_end ({score_end!r}) must be after score_start "
                f"({score_start!r})"
            )

    digests = []
    for path in data_paths:
        if not path.is_file():
            raise ArtifactWriteError(f"build_run_id: data path {path!r} is not a file")
        digests.append(hashlib.sha256(path.read_bytes()).hexdigest())

    payload: dict[str, object] = {
        "schema_version": RUN_ID_SCHEMA_VERSION,
        "config": canonical_config.model_dump(mode="json"),
        "data_file_digests": sorted(digests),
        "provenance": canonical_provenance.model_dump(mode="json"),
        "score_start": score_start.isoformat() if score_start is not None else None,
        "score_end": score_end.isoformat() if score_end is not None else None,
    }
    return hashlib.sha256(_canonical_json_bytes(payload)).hexdigest()


@dataclass(frozen=True)
class ManifestFileEntry:
    """One artifact file's name and exact content digest."""

    name: str
    sha256: str


@dataclass(frozen=True)
class BacktestArtifactManifest:
    """The complete manifest ``BacktestArtifactWriter.write`` returns and
    durably writes as ``manifest.json`` -- deliberately carries no output
    directory path and no wall-clock write timestamp (see module
    docstring's byte-identity guarantee)."""

    schema_version: int
    run_id: str
    files: tuple[ManifestFileEntry, ...]

    def as_json_payload(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "run_id": self.run_id,
            "files": [{"name": entry.name, "sha256": entry.sha256} for entry in self.files],
        }


def _sorted_execution_results(results: tuple[ExecutionResult, ...]) -> list[ExecutionResult]:
    return sorted(
        results,
        key=lambda r: (r.fill.filled_at, r.fill.client_order_id, r.fill.fill_id, r.instruction_id),
    )


def _sorted_round_trip_trades(trades: tuple[RoundTripTrade, ...]) -> list[RoundTripTrade]:
    return sorted(trades, key=lambda t: (t.exit_time, t.entry_time, t.strategy_id, t.symbol))


class BacktestArtifactWriter:
    """Writes the canonical, closed Phase 8 artifact set for one completed
    backtest run into ``output_dir / run_id``, atomically and
    deterministically. See module docstring for the byte-identity and
    NaN/Infinity guarantees."""

    def __init__(self, output_dir: Path) -> None:
        if type(output_dir) not in _CONCRETE_PATH_TYPES:
            raise ArtifactWriteError(
                f"BacktestArtifactWriter: output_dir must be a Path, got {type(output_dir)!r}"
            )
        self._output_dir = output_dir

    def write(
        self,
        *,
        run_id: str,
        result: BacktestResult,
        metrics: MetricsResult,
        comparison: StrategyComparison,
        provenance: BacktestRunProvenance,
    ) -> BacktestArtifactManifest:
        """Writes every artifact in ``_ARTIFACT_NAMES`` plus
        ``manifest.json`` into ``output_dir / run_id``, each via its own
        sibling-temp atomic rename (see ``_atomic_write``), and returns
        the manifest describing them. Idempotent: writing the identical
        logical inputs again (even into a directory that already holds a
        prior identical write) produces byte-identical files."""
        if (
            type(run_id) is not str
            or len(run_id) != 64
            or any(character not in "0123456789abcdef" for character in run_id)
        ):
            raise ArtifactWriteError(
                "write: run_id must be exactly 64 lowercase hexadecimal SHA-256 characters"
            )
        if type(result) is not BacktestResult:
            raise ArtifactWriteError(
                f"write: result must be an exact BacktestResult, got {type(result)!r}"
            )
        if type(metrics) is not MetricsResult:
            raise ArtifactWriteError(
                f"write: metrics must be an exact MetricsResult, got {type(metrics)!r}"
            )
        if type(comparison) is not StrategyComparison:
            raise ArtifactWriteError(
                f"write: comparison must be an exact StrategyComparison, got {type(comparison)!r}"
            )
        try:
            canonical_result = BacktestResult.model_validate(
                result.model_dump(mode="python", warnings=False)
            )
        except (AttributeError, TypeError, ValidationError, ValueError) as exc:
            raise ArtifactWriteError(
                f"write: result failed canonical reconstruction: {exc}"
            ) from exc
        try:
            canonical_metrics = MetricsResult.model_validate(
                metrics.model_dump(mode="python", warnings=False)
            )
        except (AttributeError, TypeError, ValidationError, ValueError) as exc:
            raise ArtifactWriteError(
                f"write: metrics failed canonical reconstruction: {exc}"
            ) from exc
        try:
            canonical_comparison = StrategyComparison.model_validate(
                comparison.model_dump(mode="python", warnings=False)
            )
        except (AttributeError, TypeError, ValidationError, ValueError) as exc:
            raise ArtifactWriteError(
                f"write: comparison failed canonical reconstruction: {exc}"
            ) from exc

        # Phase 9 Packet B v6a remediation, invariant (C):
        # `control_activations` is the canonical `BacktestResult` authority
        # (see that model's own docstring) -- `compute_metrics` reads it
        # straight from `canonical_result` itself, never from the caller's
        # own `canonical_metrics`, so a caller can never smuggle in control-
        # activation evidence that was never actually part of the
        # `BacktestResult` it supplied.
        authoritative_metrics = compute_metrics(canonical_result)
        if canonical_metrics != authoritative_metrics:
            raise ArtifactWriteError("write: metrics do not match the supplied result")
        authoritative_comparison = compare_strategies(authoritative_metrics)
        if canonical_comparison != authoritative_comparison:
            raise ArtifactWriteError("write: comparison does not match the supplied metrics")
        try:
            canonical_provenance = _reconstruct_canonical_provenance(provenance)
        except ArtifactWriteError as exc:
            raise ArtifactWriteError(f"write: {exc}") from exc

        run_dir = self._output_dir / run_id
        run_dir.mkdir(parents=True, exist_ok=True)

        contents: dict[str, bytes] = {
            "activity.json": _canonical_json_bytes(
                canonical_result.activity.model_dump(mode="json")
                if canonical_result.activity is not None
                else {
                    "schema_version": 1,
                    "availability": "unavailable",
                    "reason": "legacy_result_without_activity",
                }
            ),
            "config.json": _canonical_json_bytes(canonical_result.config.model_dump(mode="json")),
            "control_activations.jsonl": _canonical_jsonl_bytes(
                [
                    activation.model_dump(mode="json")
                    for activation in canonical_result.control_activations
                ]
            ),
            "equity_curve.jsonl": _canonical_jsonl_bytes(
                [point.model_dump(mode="json") for point in canonical_result.equity_curve]
            ),
            "execution_results.jsonl": _canonical_jsonl_bytes(
                [
                    item.model_dump(mode="json")
                    for item in _sorted_execution_results(canonical_result.execution_results)
                ]
            ),
            "round_trip_trades.jsonl": _canonical_jsonl_bytes(
                [
                    item.model_dump(mode="json")
                    for item in _sorted_round_trip_trades(canonical_result.round_trip_trades)
                ]
            ),
            "metrics.json": _canonical_json_bytes(authoritative_metrics.model_dump(mode="json")),
            "provenance.json": _canonical_json_bytes(canonical_provenance.model_dump(mode="json")),
            "strategy_comparison.json": _canonical_json_bytes(
                authoritative_comparison.model_dump(mode="json")
            ),
        }
        if set(contents) != set(_ARTIFACT_NAMES):
            raise ArtifactWriteError(  # pragma: no cover - defensive, never true in practice
                "write: internal artifact-name mismatch"
            )

        file_entries = []
        for name in _ARTIFACT_NAMES:
            data = contents[name]
            digest = hashlib.sha256(data).hexdigest()
            _atomic_write(run_dir / name, data)
            file_entries.append(ManifestFileEntry(name=name, sha256=digest))

        manifest = BacktestArtifactManifest(
            schema_version=ARTIFACT_SCHEMA_VERSION, run_id=run_id, files=tuple(file_entries)
        )
        _atomic_write(run_dir / "manifest.json", _canonical_json_bytes(manifest.as_json_payload()))
        return manifest
