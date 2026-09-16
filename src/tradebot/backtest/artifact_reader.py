"""Phase 9 Task 5: closed verification of one completed Phase 8 backtest
run's artifact set.

`read_verified_backtest_artifacts` re-reads `manifest.json` plus every file
it records (`tradebot.backtest.artifacts._ARTIFACT_NAMES`) from a caller-
supplied `run_dir`, rehashes every byte, parses each artifact through the
exact same strict Pydantic models Phase 8 itself writes from, reconstructs a
`BacktestResult`, and recomputes `metrics`/`comparison` -- exactly mirroring
`BacktestArtifactWriter.write`'s own write-time consistency check, applied at
read time. Any drift (a missing file, a schema mismatch, a checksum
mismatch, a malformed payload, or a metrics/comparison figure that no longer
matches the recomputed authoritative value) fails closed with
`ArtifactIntegrityError` -- a cached run directory can never be silently
reused from its own recorded fields alone.

Path containment (local-root / UNC / symlink / reparse-point / regular-file
/ canonical-locator) reuses `tradebot.backtest.dataset`'s own already-
reviewed `_checked_root`/`_checked_file` helpers directly -- not a
reimplementation "in the same spirit", but the literal same functions,
wrapped only to translate `DatasetIntegrityError` into this module's own
`ArtifactIntegrityError`. A future change to that containment logic
therefore can never drift between the two modules.

Pure module: no broker SDK, no `os.environ`/`os.getenv`, no network, no
SQLite -- its only I/O is read-only local file access under `run_dir`.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path, PosixPath, WindowsPath

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from tradebot.backtest.artifacts import (
    _ARTIFACT_NAMES,
    ARTIFACT_SCHEMA_VERSION,
    BacktestRunProvenance,
)
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.dataset import DatasetIntegrityError
from tradebot.backtest.dataset import _checked_file as _dataset_checked_file
from tradebot.backtest.dataset import _checked_root as _dataset_checked_root
from tradebot.backtest.metrics import (
    MetricsResult,
    StrategyComparison,
    compare_strategies,
    compute_metrics,
)
from tradebot.backtest.models import (
    ActivityEvidence,
    BacktestResult,
    ControlActivationRecord,
    EquityPoint,
    ExecutionResult,
    RoundTripTrade,
    _require_activity_fill_numbers,
)

__all__ = [
    "ArtifactIntegrityError",
    "VerifiedBacktestArtifacts",
    "read_verified_backtest_artifacts",
]

_CONCRETE_PATH_TYPES = (PosixPath, WindowsPath)
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")


class ArtifactIntegrityError(Exception):
    """Raised when `run_dir`'s current, freshly re-read content violates a
    structural requirement (malformed manifest, wrong schema, bad path
    containment) or no longer matches what its own `manifest.json` recorded
    (checksum) or what the artifacts themselves imply (metrics/comparison
    recomputation) -- always before any candidate-selection or reporting
    code ever trusts this run directory."""


def _checked_root(root: Path) -> Path:
    try:
        return _dataset_checked_root(root)
    except DatasetIntegrityError as exc:
        raise ArtifactIntegrityError(str(exc)) from exc
    except OSError as exc:
        raise ArtifactIntegrityError(f"run_dir could not be resolved: {root}: {exc}") from exc


def _checked_file(root: Path, path: Path) -> tuple[Path, str]:
    try:
        return _dataset_checked_file(root, path)
    except DatasetIntegrityError as exc:
        raise ArtifactIntegrityError(str(exc)) from exc
    except OSError as exc:
        raise ArtifactIntegrityError(f"artifact path could not be resolved: {path}: {exc}") from exc


class VerifiedBacktestArtifacts(BaseModel):
    """One completed, fully re-verified Phase 8 run: its canonical
    reconstructed `BacktestResult`, the metrics/comparison Phase 8 itself
    would have recomputed (never merely the recorded JSON), and its
    settings/risk/strategy provenance."""

    model_config = ConfigDict(frozen=True, extra="forbid", arbitrary_types_allowed=True)

    run_dir: Path
    run_id: str
    result: BacktestResult
    metrics: MetricsResult
    comparison: StrategyComparison
    provenance: BacktestRunProvenance

    @model_validator(mode="after")
    def _validate(self) -> VerifiedBacktestArtifacts:
        if type(self.run_id) is not str or _SHA256_PATTERN.fullmatch(self.run_id) is None:
            raise ValueError(
                f"VerifiedBacktestArtifacts.run_id must be a canonical lowercase 64-hex "
                f"SHA-256 digest, got {self.run_id!r}"
            )
        return self


def _load_json_bytes(data: bytes, label: str) -> object:
    try:
        return json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ArtifactIntegrityError(f"{label}: invalid JSON: {exc}") from exc


def _load_jsonl_bytes(data: bytes, label: str) -> list[object]:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ArtifactIntegrityError(f"{label}: invalid UTF-8: {exc}") from exc
    records: list[object] = []
    for line_number, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        try:
            records.append(json.loads(stripped))
        except json.JSONDecodeError as exc:
            raise ArtifactIntegrityError(f"{label}:{line_number}: invalid JSON: {exc}") from exc
    return records


def _read_manifest(root: Path) -> tuple[str, dict[str, str]]:
    manifest_path, _relative = _checked_file(root, root / "manifest.json")
    payload = _load_json_bytes(manifest_path.read_bytes(), "manifest.json")
    if not isinstance(payload, dict) or set(payload) != {"schema_version", "run_id", "files"}:
        raise ArtifactIntegrityError(
            "manifest.json must be a JSON object with exactly schema_version/run_id/files"
        )
    schema_version = payload["schema_version"]
    if schema_version != ARTIFACT_SCHEMA_VERSION:
        raise ArtifactIntegrityError(
            f"manifest.json schema_version must be {ARTIFACT_SCHEMA_VERSION}, "
            f"got {schema_version!r}"
        )
    run_id = payload["run_id"]
    if type(run_id) is not str or _SHA256_PATTERN.fullmatch(run_id) is None:
        raise ArtifactIntegrityError(
            f"manifest.json run_id must be a canonical lowercase 64-hex SHA-256 digest, "
            f"got {run_id!r}"
        )
    files = payload["files"]
    if not isinstance(files, list):
        raise ArtifactIntegrityError("manifest.json files must be a JSON array")
    recorded_hashes: dict[str, str] = {}
    for entry in files:
        if not isinstance(entry, dict) or set(entry) != {"name", "sha256"}:
            raise ArtifactIntegrityError(f"manifest.json malformed file entry: {entry!r}")
        name, digest = entry["name"], entry["sha256"]
        if (
            type(name) is not str
            or type(digest) is not str
            or _SHA256_PATTERN.fullmatch(digest) is None
        ):
            raise ArtifactIntegrityError(f"manifest.json malformed file entry: {entry!r}")
        if name in recorded_hashes:
            raise ArtifactIntegrityError(f"manifest.json duplicate file entry: {name!r}")
        recorded_hashes[name] = digest
    if set(recorded_hashes) != set(_ARTIFACT_NAMES):
        raise ArtifactIntegrityError(
            f"manifest.json files must be exactly {sorted(_ARTIFACT_NAMES)!r}, "
            f"got {sorted(recorded_hashes)!r}"
        )
    return run_id, recorded_hashes


def _verified_contents(root: Path, recorded_hashes: dict[str, str]) -> dict[str, bytes]:
    contents: dict[str, bytes] = {}
    for name in _ARTIFACT_NAMES:
        checked_path, _relative = _checked_file(root, root / name)
        data = checked_path.read_bytes()
        actual_hash = hashlib.sha256(data).hexdigest()
        if actual_hash != recorded_hashes[name]:
            raise ArtifactIntegrityError(
                f"{name}: checksum drift, manifest recorded {recorded_hashes[name]}, "
                f"file now hashes to {actual_hash}"
            )
        contents[name] = data
    return contents


def read_verified_backtest_artifacts(run_dir: Path) -> VerifiedBacktestArtifacts:
    """Re-reads and fully re-verifies `run_dir`'s complete Phase 8 artifact
    set, raising `ArtifactIntegrityError` (never returning a partially
    trusted result) the first time anything disagrees with what
    `manifest.json` recorded or what recomputing metrics/comparison from
    the reconstructed result implies."""
    if type(run_dir) not in _CONCRETE_PATH_TYPES:
        raise ArtifactIntegrityError(f"run_dir must be a concrete Path, got {run_dir!r}")
    root = _checked_root(run_dir)
    run_id, recorded_hashes = _read_manifest(root)
    contents = _verified_contents(root, recorded_hashes)

    try:
        activity_payload = _load_json_bytes(contents["activity.json"], "activity.json")
        if (
            not isinstance(activity_payload, dict)
            or not {"schema_version", "availability"} <= activity_payload.keys()
        ):
            raise ArtifactIntegrityError(
                "activity.json must explicitly record schema and availability"
            )
        if activity_payload == {
            "schema_version": 1,
            "availability": "unavailable",
            "reason": "legacy_result_without_activity",
        }:
            if type(activity_payload["schema_version"]) is not int:
                raise ArtifactIntegrityError("activity schema_version must be an exact integer")
            activity = None
        else:
            activity = ActivityEvidence.model_validate(activity_payload)
        config = BacktestConfig.model_validate(
            _load_json_bytes(contents["config.json"], "config.json")
        )
        equity_curve = tuple(
            EquityPoint.model_validate(row)
            for row in _load_jsonl_bytes(contents["equity_curve.jsonl"], "equity_curve.jsonl")
        )
        execution_payloads = _load_jsonl_bytes(
            contents["execution_results.jsonl"], "execution_results.jsonl"
        )
        if activity is not None:
            try:
                for row in execution_payloads:
                    if type(row) is not dict:
                        raise ValueError("activity execution record must be an object")
                    _require_activity_fill_numbers(row.get("fill"))
            except ValueError as exc:
                raise ArtifactIntegrityError(f"activity fill failed validation: {exc}") from exc
        execution_results = tuple(ExecutionResult.model_validate(row) for row in execution_payloads)
        round_trip_trades = tuple(
            RoundTripTrade.model_validate(row)
            for row in _load_jsonl_bytes(
                contents["round_trip_trades.jsonl"], "round_trip_trades.jsonl"
            )
        )
        control_activations = tuple(
            ControlActivationRecord.model_validate(row)
            for row in _load_jsonl_bytes(
                contents["control_activations.jsonl"], "control_activations.jsonl"
            )
        )
        metrics = MetricsResult.model_validate(
            _load_json_bytes(contents["metrics.json"], "metrics.json")
        )
        provenance = BacktestRunProvenance.model_validate(
            _load_json_bytes(contents["provenance.json"], "provenance.json")
        )
        comparison = StrategyComparison.model_validate(
            _load_json_bytes(contents["strategy_comparison.json"], "strategy_comparison.json")
        )
    except ValidationError as exc:
        raise ArtifactIntegrityError(f"artifact payload failed validation: {exc}") from exc

    try:
        result = BacktestResult(
            config=config,
            equity_curve=equity_curve,
            execution_results=execution_results,
            round_trip_trades=round_trip_trades,
            control_activations=control_activations,
            activity=activity,
        )
    except ValidationError as exc:
        raise ArtifactIntegrityError(
            f"reconstructed BacktestResult failed validation: {exc}"
        ) from exc

    # Phase 9 Packet B v6a remediation, invariant (C): `control_activations`
    # is read from the independent, already-hash-verified `control_
    # activations.jsonl` artifact and reconstructed onto `result` itself --
    # never taken from `metrics.json`'s own `control_activations` field --
    # so `metrics.json` can never self-authenticate control-activation
    # evidence that disagrees with the independent artifact.
    authoritative_metrics = compute_metrics(result)
    if authoritative_metrics != metrics:
        raise ArtifactIntegrityError("metrics.json does not match the recomputed result")
    authoritative_comparison = compare_strategies(authoritative_metrics)
    if authoritative_comparison != comparison:
        raise ArtifactIntegrityError(
            "strategy_comparison.json does not match the recomputed metrics"
        )

    return VerifiedBacktestArtifacts(
        run_dir=root,
        run_id=run_id,
        result=result,
        metrics=metrics,
        comparison=comparison,
        provenance=provenance,
    )
