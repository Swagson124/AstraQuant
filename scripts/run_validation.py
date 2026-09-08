"""Phase 9 Task 7: thin, local-only walk-forward validation CLI.

    python scripts/run_validation.py \
        --validation-config <path to a ValidationConfig YAML file> \
        --dataset-manifest <path to a DatasetManifest JSON file> \
        --runtime-config-dir <path to a settings.yaml/risk.yaml/strategies/ dir> \
        --backtest-config <path to a base BacktestConfig YAML file> \
        --output <directory to write the Phase 9 evidence set into>

Composes only already-implemented, already-tested Phase 9 library pieces
(Tasks 2-6: `tradebot.backtest.validation_models`, `.dataset`, `.folds`,
`.validation_costs`, `.optimizer`, `.validation_runner`,
`.validation_report`) -- it never acquires historical data, never imports a
broker SDK, never reads `.env` or an environment variable of its own, and
never accepts a paper/live flag. Every input is an explicit local flag; a
URL-shaped value for any of them is refused before it is ever opened. On
success this prints exactly the Phase 9 evidence directory (`--output`) and
exits 0; on any ordinary local-input refusal it prints one clean line to
stderr (never a traceback) and exits 1.

Candidate selection (Phase 9 Packet B v5 remediation, invariant (A)): every
outer-OOS fold performs its own *independent* inner-validation selection,
entirely within that one fold's own training window -- per-candidate "inner
validation" evidence is a real `InnerValidationEvidence` value (never an
untyped dict) scored from that one fold's own replay alone, never summed or
otherwise combined with any other fold's own training history (nested
expanding-window folds are never double-weighted as if they were
independent samples). `select_interaction_candidates` (never a hand-rolled
substitute) ranks that one fold's own bounded interaction grid from that
same typed evidence, and that fold's own selected candidate is the
best-ranked value (the same canonical sort key `select_interaction_
candidates` itself uses) across that fold's own one-factor-plus-interaction
pool -- outer-OOS and holdout data are never consulted for selection, only
for the frozen post-selection replay. Each outer fold's own winner drives
only that same fold's own outer-OOS request; the chronologically final
outer fold's own winner (the largest expanding training window) is frozen
as the one candidate used for the protected final-holdout replay.
Protected outer-OOS/final-holdout requests (Phase 9 Packet B focused Critical
remediation) replay every bar from `policy.canonical_anchor` through the
fold's own `score_end` -- so indicators, positions, marks, and controls all
warm up normally -- while a separate `score_start`/`score_end` scores only
that fold's own half-open interval (`_build_request`'s own docstring;
design doc, "Walk-forward scoring": "replayed from the canonical anchor
through the relevant fold end"). `has_hidden_control_activation` reflects
genuine per-run evidence only: whether `RiskContextService` itself actually
persisted a real `daily_loss_breach`/`drawdown_breach` control-epoch
activation (Phase 7D `control_epochs`, read back via `run_backtest`'s own
`metrics.control_activations` -- never an equity-curve-derived proxy) with
`activated_at` inside that same fold's scoring interval; a real activation
is flagged regardless of whether the fold's own equity curve later
recovered, and an aggregate equity decline that never actually triggered a
real control never fabricates one. The final holdout may be opened at most
once per canonical dataset identity (Phase 9 Packet B remediation: durable
content-addressed final-holdout seal) -- `_enforce_and_seal_holdout_plan`
atomically writes a canonical, immutable seal binding the complete frozen
selection-policy bundle (dataset/policy identity, the exact fold plan, every
strategy's own selected candidate and generated config identity, every
required/diagnostic cost multiplier, and engine/provenance identity) into a
single deterministic registry keyed only by `dataset_manifest_sha256`
(`_seal_registry_path`, beneath the fixed `_HOLDOUT_SEAL_REGISTRY_ROOT`) --
never by any caller-supplied `--dataset-manifest`/`--output` path, so a
relocated but byte-identical manifest can never open a second, independent
holdout. This seal is created only after every strategy's own inner
selection and outer-OOS replay is already complete, immediately before this
process ever constructs its first `run_stage="final_holdout"` request; a
byte-identical resubmission of the identical frozen bundle resumes cleanly
(a real rerun reuses `ValidationRunner`'s own cached, re-verified receipts),
while any disagreement of any kind is refused here, before any
final_holdout-kind request, output write, or seal mutation.
`ValidationConfig.worker_count` (or `min(5, max(1, logical_cpu_count // 2))`
when null) is read and applied to `ValidationRunner`'s own worker pool,
never a separate hardcoded count.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import shutil
import sys
import tempfile
import uuid
from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import yaml
from pydantic import ValidationError

from tradebot.backtest.artifact_reader import (
    ArtifactIntegrityError,
    VerifiedBacktestArtifacts,
    read_verified_backtest_artifacts,
)
from tradebot.backtest.artifacts import (
    BacktestRunProvenance,
    _atomic_write,
    _canonical_json_bytes,
    build_run_id,
)
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.dataset import (
    DatasetIntegrityError,
    _checked_file,
    _checked_root,
    verify_dataset_manifest,
)
from tradebot.backtest.folds import (
    InsufficientHistoryError,
    _months_between,
    _shift_months,
    plan_walk_forward_folds,
)
from tradebot.backtest.optimizer import (
    _baseline_field_values,
    _evidence_sort_key,
    _revalidate_strategy_config,
    _tunable_fields_for,
    build_one_factor_candidates,
    grid_step_distance,
    is_adjacent_grid_neighbor,
    materialize_candidate_runtime_config,
    select_interaction_candidates,
)
from tradebot.backtest.runner import _timeframe_text
from tradebot.backtest.validation_costs import build_cost_scenario
from tradebot.backtest.validation_models import (
    DatasetManifest,
    InnerValidationEvidence,
    ParameterCandidate,
    StrategyValidationEvidence,
    ValidationCandidateIneligibility,
    ValidationConfig,
    ValidationFold,
    ValidationRunKey,
    ValidationRunReceipt,
    _exact_model_fields,
    _require_sha256,
    _require_utc,
    _revalidate_validation_config,
    validation_candidate_scope_digest,
)
from tradebot.backtest.validation_report import (
    _quantize_metric_decimal,
    classify_strategy,
    write_phase9_reports,
)
from tradebot.backtest.validation_runner import (
    ValidationRunError,
    ValidationRunner,
    ValidationRunRequest,
    _engine_version,
    _provenance_version,
    build_validation_run_key,
    hash_config_file,
    hash_materialized_data,
    hash_runtime_config_dir,
)
from tradebot.core.config import (
    StrategyConfig,
    load_risk_config,
    load_settings,
    load_strategy_configs,
)
from tradebot.core.timeframe import Timeframe

__all__ = ["RunValidationInputError", "main", "run_validation"]

_URL_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]+://")
_REPO_ROOT = Path(__file__).resolve().parents[1]
_HOLDOUT_SEAL_REGISTRY_ROOT = _REPO_ROOT / "data" / "phase9" / "holdout-seals"
"""The one fixed, caller-path-independent registry root every final-holdout
seal lives beneath (Phase 9 Packet B remediation: durable content-addressed
final-holdout seal). Never derived from `--dataset-manifest`/`local_root` --
a seal's own on-disk location depends *only* on `dataset_manifest_sha256`
(`_seal_registry_path`), so relocating an identical-content manifest (and its
own sibling dataset directory) to a different filesystem path can never
create a second seal for the same dataset."""


class RunValidationInputError(Exception):
    """Raised for a missing/non-local/URL-like/malformed CLI input, or a
    candidate that could not be produced -- fail-closed before this CLI
    ever launches a real subprocess or writes any evidence."""


def _reject_url_and_resolve(value: str, label: str) -> Path:
    if "://" in value or _URL_PATTERN.match(value):
        raise RunValidationInputError(
            f"{label} must be a local filesystem path, never a URL: {value!r}"
        )
    return Path(value)


def _require_local_file(path: Path, label: str) -> Path:
    if not path.is_file():
        raise RunValidationInputError(f"{label} does not exist or is not a file: {path}")
    return path


def _require_local_dir(path: Path, label: str) -> Path:
    if not path.is_dir():
        raise RunValidationInputError(f"{label} does not exist or is not a directory: {path}")
    return path


def _load_validation_config(path: Path) -> ValidationConfig:
    try:
        text = path.read_text(encoding="utf-8")
        loaded = yaml.safe_load(text)
    except (OSError, yaml.YAMLError) as exc:
        raise RunValidationInputError(f"could not read validation-config {path}: {exc}") from exc
    if not isinstance(loaded, dict):
        raise RunValidationInputError(f"{path} must contain a YAML mapping at its root")
    try:
        return ValidationConfig.model_validate(loaded)
    except ValidationError as exc:
        raise RunValidationInputError(f"{path}: invalid validation config: {exc}") from exc


def _load_dataset_manifest(path: Path) -> DatasetManifest:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RunValidationInputError(f"could not read dataset-manifest {path}: {exc}") from exc
    if not isinstance(payload, dict):
        raise RunValidationInputError(f"{path} must contain a JSON object at its root")
    local_root = path.parent / "phase9-dataset"
    try:
        manifest = DatasetManifest.model_validate(payload | {"local_root": local_root})
    except ValidationError as exc:
        raise RunValidationInputError(f"{path}: invalid dataset manifest: {exc}") from exc
    try:
        verify_dataset_manifest(manifest)
    except DatasetIntegrityError as exc:
        raise RunValidationInputError(
            f"{path}: dataset manifest failed verification: {exc}"
        ) from exc
    return manifest


def _snapshot_one_verified_source_file(
    checked_root: Path, destination_root: Path, *, relative_path: str, content_sha256: str
) -> None:
    """Snapshots exactly one already-verified authoritative source file
    (Phase 9 Packet B v6c remediation): `relative_path` is re-checked for
    containment/reparse-point/regular-file-ness (`_checked_file`, the same
    guard `dataset.py` itself uses) at the exact moment of this read --
    never a bare `manifest.local_root / relative_path` re-open of a path
    `verify_dataset_manifest` merely checked earlier -- and the bytes just
    read are hashed and compared against `content_sha256` (the manifest's
    own recorded evidence) before they are ever written to `destination_
    root`, closing the verify-then-reread TOCTOU window between that
    earlier `verify_dataset_manifest` pass and this snapshot copy. The
    freshly-written destination bytes are then re-read and hash-checked
    again, so a short/torn write can never silently produce a snapshot file
    whose bytes disagree with what was just verified."""
    checked_source, relative = _checked_file(checked_root, Path(relative_path))
    data = checked_source.read_bytes()
    actual_sha256 = hashlib.sha256(data).hexdigest()
    if actual_sha256 != content_sha256:
        raise DatasetIntegrityError(
            f"{relative_path}: source file content drifted between manifest verification and "
            f"snapshot copy -- manifest recorded content_sha256 {content_sha256}, source now "
            f"hashes to {actual_sha256}"
        )
    destination = destination_root / relative
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(data)
    copied_sha256 = hashlib.sha256(destination.read_bytes()).hexdigest()
    if copied_sha256 != content_sha256:
        raise DatasetIntegrityError(
            f"{relative_path}: snapshot copy bytes disagree with manifest content_sha256 "
            f"{content_sha256} immediately after write"
        )


def _snapshot_dataset_source_files(
    manifest: DatasetManifest, destination_root: Path
) -> DatasetManifest:
    """Copies every `manifest.files`/`manifest.calendar_files` entry's exact
    bytes into `destination_root`, once, immediately after `_load_dataset_
    manifest`'s own `verify_dataset_manifest` call has already confirmed
    each file's `content_sha256` -- strictly before any fold-scoped slice
    (`_slice_bar_file`) is ever cut from it (Phase 9 Packet B v6c
    remediation). Every later `_dataset_file_path` lookup is rebound to this
    immutable local snapshot (the returned manifest's own `local_root`),
    never `manifest.local_root` again, for the remainder of this process.

    Without this, `verify_dataset_manifest`'s own hash check and every
    later `_slice_bar_file` read would each independently re-open the same
    caller-supplied, potentially mutable dataset path at a different point
    in time -- a classic verify-then-reread TOCTOU defect. `_snapshot_one_
    verified_source_file` closes it: each authoritative source is snapshot
    exactly once, with its own containment/reparse/regular-file guard and
    content_sha256 comparison performed at the exact moment of this read
    (never a bare re-open of a path an earlier pass merely checked), and
    its freshly-written destination bytes are re-verified immediately after
    the write too."""
    checked_root = _checked_root(manifest.local_root)
    for file_evidence in manifest.files:
        _snapshot_one_verified_source_file(
            checked_root,
            destination_root,
            relative_path=file_evidence.path,
            content_sha256=file_evidence.content_sha256,
        )
    for calendar_evidence in manifest.calendar_files:
        _snapshot_one_verified_source_file(
            checked_root,
            destination_root,
            relative_path=calendar_evidence.path,
            content_sha256=calendar_evidence.content_sha256,
        )
    return DatasetManifest.model_validate(
        manifest.model_dump(mode="json") | {"local_root": destination_root}
    )


def _load_backtest_config(path: Path) -> BacktestConfig:
    try:
        loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise RunValidationInputError(f"could not read backtest-config {path}: {exc}") from exc
    if not isinstance(loaded, dict):
        raise RunValidationInputError(f"{path} must contain a YAML mapping at its root")
    try:
        return BacktestConfig.model_validate(loaded)
    except ValidationError as exc:
        raise RunValidationInputError(f"{path}: invalid backtest config: {exc}") from exc


def _load_provenance(runtime_config_dir: Path) -> BacktestRunProvenance:
    try:
        return BacktestRunProvenance(
            settings=load_settings(runtime_config_dir),
            risk_config=load_risk_config(runtime_config_dir),
            strategy_configs=tuple(
                sorted(load_strategy_configs(runtime_config_dir), key=lambda c: c.name)
            ),
        )
    except (yaml.YAMLError, ValidationError, OSError) as exc:
        raise RunValidationInputError(
            f"{runtime_config_dir}: invalid runtime configuration: {exc}"
        ) from exc


def _dataset_file_path(manifest: DatasetManifest, symbol: str) -> Path:
    for file_evidence in manifest.files:
        if file_evidence.symbol == symbol:
            return manifest.local_root / file_evidence.path
    raise RunValidationInputError(f"dataset manifest has no series for symbol {symbol!r}")


def _slice_bar_file(source: Path, start: datetime, end: datetime, destination: Path) -> Path:
    """Writes every bar in `source` whose own `start` falls in `[start,
    end)` to `destination` -- a plain local JSONL filter, never a network
    or aggregation step."""
    kept: list[str] = []
    for line in source.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        row = json.loads(stripped)
        bar_start = datetime.fromisoformat(row["start"])
        if start <= bar_start < end:
            kept.append(stripped)
    destination.write_text(("\n".join(kept) + "\n") if kept else "", encoding="utf-8")
    return destination


def _fold_sha256(fold: ValidationFold) -> str:
    payload = json.dumps(fold.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _policy_sha256(policy: ValidationConfig) -> str:
    payload = json.dumps(policy.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _manifest_sha256(manifest: DatasetManifest) -> str:
    payload = json.dumps(manifest.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _backtest_config_sha256(config: BacktestConfig) -> str:
    payload = json.dumps(config.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _known_preflight_identities(
    *,
    runtime_config_dir: Path,
    provenance: BacktestRunProvenance,
    strategies: Sequence[StrategyConfig],
    base_backtest_config: BacktestConfig,
    cost_multipliers: Sequence[int],
) -> dict[str, object]:
    return {
        "source_runtime_config_sha256": hash_runtime_config_dir(runtime_config_dir),
        "source_provenance_version": _provenance_version(provenance),
        "backtest_config_sha256_by_strategy_and_cost": {
            strategy.name: {
                str(cost_multiplier): _backtest_config_sha256(
                    build_cost_scenario(strategy, cost_multiplier, base_backtest_config)
                )
                for cost_multiplier in cost_multipliers
            }
            for strategy in sorted(strategies, key=lambda value: value.name)
        },
    }


def _seal_registry_path(dataset_manifest_sha256: str) -> Path:
    """The one deterministic registry path for `dataset_manifest_sha256`'s
    own final-holdout seal, beneath the fixed `_HOLDOUT_SEAL_REGISTRY_ROOT`
    -- keyed purely by canonical dataset identity (a content hash), never by
    any caller-supplied `--dataset-manifest`/`--output` path."""
    _require_sha256("dataset_manifest_sha256", dataset_manifest_sha256)
    return _HOLDOUT_SEAL_REGISTRY_ROOT / f"{dataset_manifest_sha256}.json"


def _build_holdout_seal_payload(
    *,
    policy: ValidationConfig,
    policy_sha256: str,
    manifest_sha256: str,
    folds: tuple[ValidationFold, ...],
    engine_version: str,
    preflight_identities: Mapping[str, object],
    strategy_seal_inputs: Mapping[str, Mapping[str, object]],
) -> dict[str, object]:
    """The complete, canonical, deterministic frozen selection-policy bundle
    (Phase 9 Packet B remediation: durable content-addressed final-holdout
    seal) -- dataset/policy identity, the exact canonical fold plan (every
    fold, not only the final-holdout ones, so an outer-fold boundary edit
    is caught too), every strategy's own selected finalist candidate and its
    already-materialized runtime/backtest-config content identities, every
    required/diagnostic cost multiplier, engine/provenance identity, and the
    exact planned (pre-materialization) final-holdout run boundaries this
    call is about to construct requests for. No wall clock, no absolute
    path -- every field is either a content hash, a policy-derived count, or
    an ISO-8601 UTC timestamp already carried by `folds`."""
    holdout_folds = tuple(f for f in folds if f.kind == "final_holdout")
    cost_multipliers = tuple(policy.required_cost_multipliers) + tuple(
        policy.diagnostic_cost_multipliers
    )
    strategies_payload: dict[str, object] = {}
    for strategy_name in sorted(strategy_seal_inputs):
        entry = strategy_seal_inputs[strategy_name]
        candidate: ParameterCandidate = entry["candidate"]
        backtest_config_sha256_by_cost: Mapping[int, str] = entry["backtest_config_sha256_by_cost"]
        holdout_requests: Mapping[tuple[int, int], ValidationRunRequest] = entry["holdout_requests"]
        planned_runs = [
            {
                "candidate_hash": candidate.candidate_hash,
                "cost_multiplier": cost_multiplier,
                "fold_index": fold.index,
                "fold_sha256": _fold_sha256(fold),
                "window_start": policy.canonical_anchor.isoformat(),
                "window_end": fold.score_end.isoformat(),
                "score_start": fold.score_start.isoformat(),
                "score_end": fold.score_end.isoformat(),
                "backtest_config_sha256": backtest_config_sha256_by_cost[cost_multiplier],
                "run_key_digest": holdout_requests[(cost_multiplier, fold.index)].run_key.digest,
                "run_key": holdout_requests[(cost_multiplier, fold.index)].run_key.model_dump(
                    mode="json"
                ),
            }
            for cost_multiplier in cost_multipliers
            for fold in holdout_folds
        ]
        strategies_payload[strategy_name] = {
            "selected_candidate": {
                "strategy_type": candidate.strategy_type,
                "parameter_values": [list(pair) for pair in candidate.parameter_values],
                "candidate_hash": candidate.candidate_hash,
            },
            "runtime_config_sha256": entry["runtime_config_sha256"],
            "provenance_version": entry["provenance_version"],
            "planned_holdout_runs": sorted(
                planned_runs, key=lambda r: (r["cost_multiplier"], r["fold_index"])
            ),
        }
    return {
        "schema_version": 1,
        "dataset_manifest_sha256": manifest_sha256,
        "validation_policy_sha256": policy_sha256,
        "required_cost_multipliers": list(policy.required_cost_multipliers),
        "diagnostic_cost_multipliers": list(policy.diagnostic_cost_multipliers),
        "engine_version": engine_version,
        "preflight_identities": dict(preflight_identities),
        "fold_plan": [f.model_dump(mode="json") for f in folds],
        "strategies": strategies_payload,
    }


@contextmanager
def _dataset_registry_lock(manifest_sha256: str):
    _require_sha256("manifest_sha256", manifest_sha256)
    try:
        _HOLDOUT_SEAL_REGISTRY_ROOT.mkdir(parents=True, exist_ok=True)
        checked_root = _checked_root(_HOLDOUT_SEAL_REGISTRY_ROOT)
    except (DatasetIntegrityError, OSError) as exc:
        raise RunValidationInputError(f"unsafe holdout registry root: {exc}") from exc
    lock_path = checked_root / f"{manifest_sha256}.lock"
    try:
        try:
            stream = lock_path.open("x+b")
        except FileExistsError:
            _checked_file(checked_root, lock_path)
            stream = lock_path.open("r+b")
        checked_lock, _relative = _checked_file(checked_root, lock_path)
        opened_stat = os.fstat(stream.fileno())
        path_stat = checked_lock.stat()
        if (opened_stat.st_dev, opened_stat.st_ino) != (path_stat.st_dev, path_stat.st_ino):
            raise RunValidationInputError(
                f"{lock_path}: lock identity changed between path check and open"
            )
        if lock_path.stat().st_size == 0:
            stream.write(b"\0")
            stream.flush()
            os.fsync(stream.fileno())
        stream.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(stream.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        yield
    except (DatasetIntegrityError, OSError) as exc:
        raise RunValidationInputError(f"{lock_path}: holdout registry lock failed: {exc}") from exc
    finally:
        if "stream" in locals():
            try:
                stream.seek(0)
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            stream.close()


def _checked_registry_file_path(path: Path, *, create_parents: bool) -> Path:
    try:
        checked_root = _checked_root(_HOLDOUT_SEAL_REGISTRY_ROOT)
        path.relative_to(_HOLDOUT_SEAL_REGISTRY_ROOT)
        relative = path.relative_to(_HOLDOUT_SEAL_REGISTRY_ROOT)
        parent = checked_root
        for component in relative.parts[:-1]:
            parent = parent / component
            if create_parents:
                parent.mkdir(exist_ok=True)
            parent = _checked_root(parent)
        checked_path = parent / relative.name
        # Phase 9 Packet B remediation: dangling symlink/Windows
        # reparse-point containment. `Path.exists` follows the final
        # component and silently reports False for a *dangling* symlink or
        # reparse point (a broken target) -- indistinguishable, to that
        # check alone, from a genuinely absent path. `os.path.lexists`
        # (never dereferencing the final component) tells the two apart:
        # lexists-but-not-exists means a link/reparse-point entry already
        # occupies this exact locator with a missing/broken target. Every
        # caller below treats a "doesn't exist" `_checked_registry_file_
        # path` result as license to open/unlink/publish through it as if
        # it were a fresh path -- so a dangling entry must be refused here,
        # explicitly and by name, rather than silently treated as free.
        if os.path.lexists(checked_path) and not checked_path.exists():
            raise DatasetIntegrityError(
                f"registry path is a dangling symlink or reparse point: {checked_path}"
            )
        if checked_path.exists():
            checked_file, _relative = _checked_file(checked_root, checked_path)
            return checked_file
        return checked_path
    except (DatasetIntegrityError, OSError, ValueError) as exc:
        raise RunValidationInputError(f"unsafe holdout registry path {path}: {exc}") from exc


def _read_checked_registry_bytes(path: Path) -> bytes:
    """Reads one registry file through a stable, containment-checked identity."""
    checked = _checked_registry_file_path(path, create_parents=False)
    try:
        with checked.open("rb") as stream:
            opened_stat = os.fstat(stream.fileno())
            path_stat = checked.stat()
            if (opened_stat.st_dev, opened_stat.st_ino) != (path_stat.st_dev, path_stat.st_ino):
                raise RunValidationInputError(
                    f"{path}: registry file identity changed between path check and open"
                )
            data = stream.read()
        checked_after = _checked_registry_file_path(path, create_parents=False)
        after_stat = checked_after.stat()
        if (opened_stat.st_dev, opened_stat.st_ino) != (after_stat.st_dev, after_stat.st_ino):
            raise RunValidationInputError(f"{path}: registry file identity changed during read")
        return data
    except OSError as exc:
        raise RunValidationInputError(f"{path}: registry file read failed: {exc}") from exc


def _atomic_create_once(path: Path, data: bytes) -> None:
    """Publishes the immutable registry content `data` to `path` (Phase 9
    Packet B remediation: crash-safe immutable seal/completion writes).

    `path` itself is never opened for writing directly -- `data` is first
    written to a full sibling temp file in `path`'s own directory, flushed,
    and `fsync`'d, and only then published with a single atomic *no-replace*
    link (`os.link`, never `os.replace`, which would silently overwrite an
    existing immutable entry). Because nothing ever creates `path` except
    that one all-or-nothing link from an already-complete, already-`fsync`'d
    source, a crash or injected failure at any point before the link call
    leaves `path` completely absent -- never a truncated/partial file
    directly at the final, otherwise-immutable registry location (which
    would silently and permanently poison that registry entry, since every
    future caller finds `path` already "existing" and refuses to touch it
    again). Raises `FileExistsError` when `path` already exists (an exact
    peer may have published first); callers read back and compare, never
    silently overwrite. The containing directory's own entry is additionally
    best-effort `fsync`'d on platforms that support it (skipped on Windows,
    which has no directory-fsync equivalent and instead durably logs
    metadata updates through NTFS's own transaction log)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with open(tmp_path, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(tmp_path, path)
        if os.name != "nt":
            dir_fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
    finally:
        tmp_path.unlink(missing_ok=True)


def _enforce_and_seal_holdout_plan_locked(payload: Mapping[str, object]) -> None:
    """The final holdout may be opened at most once per canonical dataset
    identity (Phase 9 Packet B remediation: durable content-addressed
    final-holdout seal; design doc, "Walk-forward scoring": "The final
    holdout is opened once after the selected policy and cost assumptions
    are frozen"). Called immediately before this process ever constructs
    its first `run_stage="final_holdout"` request -- strictly after dataset
    verification, fold planning, and every strategy's own inner selection
    and outer-OOS replay are already complete, so `payload` (`_build_
    holdout_seal_payload`) already carries the complete frozen bundle. A
    byte-identical resubmission (an exact rerun of the identical dataset,
    policy, fold plan, every strategy's own selected candidate/config
    identity, cost multipliers, and engine/provenance identity) is always
    allowed -- an exact resume, never a second independent holdout; any
    disagreement of any kind is refused here, before this process's first
    final_holdout-kind request, output write, or seal mutation. The seal
    itself is written once, atomically, in canonical deterministic bytes; a
    refusal here never creates or mutates it."""
    manifest_sha256 = payload["dataset_manifest_sha256"]
    seal_path = _checked_registry_file_path(
        _seal_registry_path(manifest_sha256), create_parents=True
    )
    canonical_bytes = _canonical_json_bytes(payload)

    def _accept_existing_or_refuse() -> None:
        try:
            existing_bytes = _read_checked_registry_bytes(seal_path)
        except OSError as exc:
            raise RunValidationInputError(f"{seal_path}: unreadable holdout seal: {exc}") from exc
        if existing_bytes == canonical_bytes:
            return
        try:
            existing_payload = json.loads(existing_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RunValidationInputError(f"{seal_path}: corrupt holdout seal: {exc}") from exc
        existing_policy_sha256 = (
            existing_payload.get("validation_policy_sha256")
            if isinstance(existing_payload, dict)
            else None
        )
        if existing_policy_sha256 != payload["validation_policy_sha256"]:
            raise RunValidationInputError(
                f"final holdout for dataset {manifest_sha256} was already sealed under "
                f"validation policy {existing_policy_sha256!r}; refusing to reopen it under a "
                f"different policy {payload['validation_policy_sha256']!r}"
            )
        raise RunValidationInputError(
            f"final holdout for dataset {manifest_sha256} under validation policy "
            f"{payload['validation_policy_sha256']!r} was already sealed with a different frozen "
            "selection-policy bundle (a selected candidate, generated config identity, cost "
            "multiplier, fold plan, or engine/provenance identity changed) -- refusing to reopen "
            "the final holdout under a changed plan; only the exact sealed plan may be resumed"
        )

    if seal_path.is_file():
        _accept_existing_or_refuse()
        return
    try:
        _atomic_create_once(seal_path, canonical_bytes)
    except FileExistsError:
        # Another process won the first-publish race.  Its immutable bytes
        # are authoritative: an exact peer is an allowed resume and every
        # other plan is refused.
        _accept_existing_or_refuse()
        return
    try:
        checked_seal = _checked_registry_file_path(seal_path, create_parents=False)
        if _read_checked_registry_bytes(checked_seal) != canonical_bytes:
            raise RunValidationInputError(f"{seal_path}: holdout seal publication drifted")
    except BaseException:
        # The exotic case of the just-published bytes failing this paranoid
        # reread check must not leave a divergent registry entry that
        # permanently poisons this dataset identity.
        seal_path.unlink(missing_ok=True)
        raise


def _enforce_and_seal_holdout_plan(payload: Mapping[str, object]) -> None:
    manifest_sha256 = payload["dataset_manifest_sha256"]
    with _dataset_registry_lock(manifest_sha256):
        _enforce_and_seal_holdout_plan_locked(payload)


def _preflight_existing_holdout_seal_locked(
    *,
    manifest_sha256: str,
    policy_sha256: str,
    policy: ValidationConfig,
    folds: tuple[ValidationFold, ...],
    engine_version: str,
    preflight_identities: Mapping[str, object],
) -> None:
    """Reject every mismatch knowable before selection and any runner use."""
    seal_path = _seal_registry_path(manifest_sha256)
    seal_path = _checked_registry_file_path(seal_path, create_parents=False)
    if not seal_path.is_file():
        return
    try:
        payload = json.loads(_read_checked_registry_bytes(seal_path).decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RunValidationInputError(f"{seal_path}: unreadable holdout seal: {exc}") from exc
    expected = {
        "dataset_manifest_sha256": manifest_sha256,
        "validation_policy_sha256": policy_sha256,
        "required_cost_multipliers": list(policy.required_cost_multipliers),
        "diagnostic_cost_multipliers": list(policy.diagnostic_cost_multipliers),
        "engine_version": engine_version,
        "preflight_identities": dict(preflight_identities),
        "fold_plan": [fold.model_dump(mode="json") for fold in folds],
    }
    if not isinstance(payload, dict) or any(
        payload.get(key) != value for key, value in expected.items()
    ):
        raise RunValidationInputError(
            f"final holdout for dataset {manifest_sha256} has a changed plan (policy, fold "
            "plan, cost model, or engine identity); refusing before any validation "
            "runner or output mutation"
        )


def _preflight_existing_holdout_seal(
    *,
    manifest_sha256: str,
    policy_sha256: str,
    policy: ValidationConfig,
    folds: tuple[ValidationFold, ...],
    engine_version: str,
    preflight_identities: Mapping[str, object],
) -> None:
    with _dataset_registry_lock(manifest_sha256):
        _preflight_existing_holdout_seal_locked(
            manifest_sha256=manifest_sha256,
            policy_sha256=policy_sha256,
            policy=policy,
            folds=folds,
            engine_version=engine_version,
            preflight_identities=preflight_identities,
        )


def _holdout_completion_path(manifest_sha256: str, seal_sha256: str, run_key_digest: str) -> Path:
    for label, digest in (
        ("manifest_sha256", manifest_sha256),
        ("seal_sha256", seal_sha256),
        ("run_key_digest", run_key_digest),
    ):
        _require_sha256(label, digest)
    return (
        _HOLDOUT_SEAL_REGISTRY_ROOT
        / f"{manifest_sha256}.completed"
        / seal_sha256
        / f"{run_key_digest}.json"
    )


def _holdout_completion_payload(
    receipt: ValidationRunReceipt,
    verified: VerifiedBacktestArtifacts,
    *,
    seal_sha256: str,
) -> dict[str, object]:
    if type(verified) is not VerifiedBacktestArtifacts:
        raise RunValidationInputError(
            "persisted holdout completion requires exact verified backtest artifacts"
        )
    net_profit, round_trips, profit_factor, max_drawdown_pct = _fold_scoped_metrics(verified)
    metrics = {
        "net_profit": str(net_profit),
        "round_trip_count": round_trips,
        "profit_factor": str(profit_factor) if profit_factor is not None else None,
        "max_drawdown_pct": str(max_drawdown_pct) if max_drawdown_pct is not None else None,
        "has_control_activation": _has_control_activation(verified),
    }
    try:
        artifact_files = {
            artifact.name: base64.b64encode(artifact.read_bytes()).decode("ascii")
            for artifact in sorted(verified.run_dir.iterdir(), key=lambda value: value.name)
            if artifact.is_file()
        }
    except OSError as exc:
        raise RunValidationInputError(
            f"could not freeze verified holdout artifacts: {exc}"
        ) from exc
    if not artifact_files:
        raise RunValidationInputError("verified holdout artifact set must not be empty")
    return {
        "schema_version": 1,
        "seal_sha256": seal_sha256,
        "receipt": receipt.model_dump(mode="json"),
        "metrics": metrics,
        "metrics_sha256": hashlib.sha256(_canonical_json_bytes(metrics)).hexdigest(),
        "artifact_files": artifact_files,
    }


def _load_holdout_completion(
    path: Path,
    *,
    request: ValidationRunRequest,
    seal_sha256: str,
) -> tuple[ValidationRunReceipt, dict[str, object], dict[str, bytes]]:
    path = _checked_registry_file_path(path, create_parents=False)
    try:
        raw_payload = _read_checked_registry_bytes(path)
        payload = json.loads(raw_payload.decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RunValidationInputError(f"{path}: unreadable holdout completion: {exc}") from exc
    if not isinstance(payload, dict) or set(payload) != {
        "schema_version",
        "seal_sha256",
        "receipt",
        "metrics",
        "metrics_sha256",
        "artifact_files",
    }:
        raise RunValidationInputError(f"{path}: malformed holdout completion record")
    if _canonical_json_bytes(payload) != raw_payload:
        raise RunValidationInputError(f"{path}: holdout completion is not canonical JSON")
    if payload["schema_version"] != 1 or payload["seal_sha256"] != seal_sha256:
        raise RunValidationInputError(f"{path}: holdout completion does not match sealed plan")
    try:
        receipt = ValidationRunReceipt.model_validate(payload["receipt"])
    except ValidationError as exc:
        raise RunValidationInputError(f"{path}: invalid holdout completion receipt: {exc}") from exc
    if receipt.run_key != request.run_key:
        raise RunValidationInputError(
            f"{path}: holdout completion receipt does not match the exact planned run key"
        )
    metrics = payload["metrics"]
    if not isinstance(metrics, dict) or set(metrics) != {
        "net_profit",
        "round_trip_count",
        "profit_factor",
        "max_drawdown_pct",
        "has_control_activation",
    }:
        raise RunValidationInputError(f"{path}: malformed holdout completion metrics")
    if hashlib.sha256(_canonical_json_bytes(metrics)).hexdigest() != payload["metrics_sha256"]:
        raise RunValidationInputError(f"{path}: holdout completion metrics digest mismatch")
    try:
        canonical_metrics: dict[str, object] = {
            "net_profit": Decimal(metrics["net_profit"]),
            "round_trip_count": metrics["round_trip_count"],
            "profit_factor": (
                Decimal(metrics["profit_factor"]) if metrics["profit_factor"] is not None else None
            ),
            "max_drawdown_pct": (
                Decimal(metrics["max_drawdown_pct"])
                if metrics["max_drawdown_pct"] is not None
                else None
            ),
            "has_control_activation": metrics["has_control_activation"],
        }
    except (ArithmeticError, TypeError, ValueError) as exc:
        raise RunValidationInputError(f"{path}: invalid holdout completion metrics: {exc}") from exc
    if (
        type(canonical_metrics["round_trip_count"]) is not int
        or canonical_metrics["round_trip_count"] < 0
        or type(canonical_metrics["has_control_activation"]) is not bool
    ):
        raise RunValidationInputError(f"{path}: invalid holdout completion metric types")
    decimal_metrics = (
        canonical_metrics["net_profit"],
        canonical_metrics["profit_factor"],
        canonical_metrics["max_drawdown_pct"],
    )
    if any(value is not None and not value.is_finite() for value in decimal_metrics):
        raise RunValidationInputError(f"{path}: holdout completion metrics must be finite")
    if (
        canonical_metrics["profit_factor"] is not None and canonical_metrics["profit_factor"] <= 0
    ) or (
        canonical_metrics["max_drawdown_pct"] is not None
        and not (Decimal(0) <= canonical_metrics["max_drawdown_pct"] <= Decimal(100))
    ):
        raise RunValidationInputError(f"{path}: holdout completion metrics are out of domain")

    encoded_artifact_files = payload["artifact_files"]
    if not isinstance(encoded_artifact_files, dict) or not encoded_artifact_files:
        raise RunValidationInputError(f"{path}: malformed frozen holdout artifact set")
    artifact_files: dict[str, bytes] = {}
    with tempfile.TemporaryDirectory(prefix="phase9-completion-verify-") as temp_name:
        artifact_root = Path(temp_name)
        try:
            for name, encoded in encoded_artifact_files.items():
                if type(name) is not str or Path(name).name != name or type(encoded) is not str:
                    raise RunValidationInputError(
                        f"{path}: malformed frozen holdout artifact entry"
                    )
                if name in artifact_files:
                    raise RunValidationInputError(
                        f"{path}: duplicate frozen holdout artifact entry {name!r}"
                    )
                artifact_files[name] = base64.b64decode(encoded, validate=True)
                (artifact_root / name).write_bytes(artifact_files[name])
            manifest_hash = hashlib.sha256(
                (artifact_root / "manifest.json").read_bytes()
            ).hexdigest()
            if manifest_hash != receipt.result_hash:
                raise RunValidationInputError(
                    f"{path}: frozen artifact manifest does not match receipt result_hash"
                )
            verified = read_verified_backtest_artifacts(artifact_root)
        except (ArtifactIntegrityError, OSError, ValueError) as exc:
            if isinstance(exc, RunValidationInputError):
                raise
            raise RunValidationInputError(
                f"{path}: frozen holdout artifact verification failed: {exc}"
            ) from exc
        expected_run_id = build_run_id(
            config=_load_backtest_config(request.config_path),
            data_paths=request.data_paths,
            provenance=_load_provenance(request.runtime_config_dir),
            score_start=request.score_start,
            score_end=request.score_end,
        )
        if verified.run_id != expected_run_id:
            raise RunValidationInputError(
                f"{path}: frozen holdout artifacts do not match the planned request inputs"
            )
        recomputed = _holdout_completion_payload(receipt, verified, seal_sha256=seal_sha256)[
            "metrics"
        ]
        if recomputed != metrics:
            raise RunValidationInputError(
                f"{path}: holdout completion metrics disagree with verified artifacts"
            )
    return receipt, canonical_metrics, artifact_files


def _materialize_frozen_holdout_artifacts(
    output_dir: Path,
    *,
    receipt: ValidationRunReceipt,
    artifact_files: Mapping[str, bytes],
) -> VerifiedBacktestArtifacts:
    """Atomically restores one authenticated completion's exact closed artifact set.

    A relocated exact resume must never emit a canonical receipt whose
    relative ``run_dir`` is dead in the new output tree.  The completion
    registry owns the immutable bytes, but report consumers resolve receipts
    beneath this invocation's own ``runs-store``.  Restore into a sibling
    staging directory, re-verify there, then publish the entire directory in
    one rename.  An existing destination is accepted only when its exact file
    set and bytes are identical and independently re-verify against the
    receipt; any divergent/stale entry fails closed.
    """
    if not artifact_files:
        raise RunValidationInputError("cannot materialize an empty frozen holdout artifact set")
    if any(
        type(name) is not str or Path(name).name != name or type(data) is not bytes
        for name, data in artifact_files.items()
    ):
        raise RunValidationInputError("malformed frozen holdout artifact set")

    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        output_root = _checked_root(output_dir)
        runs_store = output_root / "runs-store"
        runs_store.mkdir(exist_ok=True)
        runs_store = _checked_root(runs_store)
        runs_root = runs_store / "runs"
        runs_root.mkdir(exist_ok=True)
        runs_root = _checked_root(runs_root)
    except (DatasetIntegrityError, OSError) as exc:
        raise RunValidationInputError(f"unsafe holdout artifact output root: {exc}") from exc

    destination = runs_root / receipt.run_key.digest

    def _verify_exact_directory(root: Path) -> VerifiedBacktestArtifacts:
        try:
            checked = _checked_root(root)
            names = {path.name for path in checked.iterdir() if path.is_file()}
            if names != set(artifact_files) or any(path.is_dir() for path in checked.iterdir()):
                raise RunValidationInputError(
                    f"{root}: materialized holdout artifact set is incomplete or contains extras"
                )
            for name, expected in artifact_files.items():
                checked_file, _relative = _checked_file(checked, checked / name)
                if checked_file.read_bytes() != expected:
                    raise RunValidationInputError(
                        f"{root}: materialized holdout artifact bytes disagree for {name!r}"
                    )
            manifest_hash = hashlib.sha256((checked / "manifest.json").read_bytes()).hexdigest()
            if manifest_hash != receipt.result_hash:
                raise RunValidationInputError(
                    f"{root}: materialized manifest does not match receipt result_hash"
                )
            return read_verified_backtest_artifacts(checked)
        except (ArtifactIntegrityError, DatasetIntegrityError, OSError) as exc:
            if isinstance(exc, RunValidationInputError):
                raise
            raise RunValidationInputError(
                f"{root}: materialized holdout artifacts failed verification: {exc}"
            ) from exc

    if destination.exists():
        return _verify_exact_directory(destination)

    stage = Path(tempfile.mkdtemp(prefix=f".{receipt.run_key.digest}-restore-", dir=runs_root))
    try:
        stage = _checked_root(stage)
        for name, data in sorted(artifact_files.items()):
            target = stage / name
            _atomic_write(target, data)
            checked_target, _relative = _checked_file(stage, target)
            if checked_target.read_bytes() != data:
                raise RunValidationInputError(
                    f"{stage}: staged holdout artifact bytes drifted for {name!r}"
                )
        _verify_exact_directory(stage)
        try:
            os.replace(stage, destination)
        except FileExistsError:
            # An exact concurrent resume may have published first.  Its
            # bytes, not this discarded stage, are authoritative.
            pass
        return _verify_exact_directory(destination)
    finally:
        if stage.exists():
            try:
                checked_stage = _checked_root(stage)
                checked_stage.relative_to(runs_root)
            except (DatasetIntegrityError, OSError, ValueError):
                pass
            else:
                shutil.rmtree(checked_stage)


def _publish_holdout_completion(path: Path, payload: Mapping[str, object]) -> None:
    path = _checked_registry_file_path(path, create_parents=True)
    canonical_bytes = _canonical_json_bytes(payload)
    try:
        _atomic_create_once(path, canonical_bytes)
    except FileExistsError:
        try:
            existing = _read_checked_registry_bytes(path)
        except OSError as exc:
            raise RunValidationInputError(f"{path}: unreadable holdout completion: {exc}") from exc
        if existing != canonical_bytes:
            raise RunValidationInputError(
                f"{path}: immutable holdout completion disagrees with completed evidence"
            )
        return
    try:
        checked_completion = _checked_registry_file_path(path, create_parents=False)
        if _read_checked_registry_bytes(checked_completion) != canonical_bytes:
            raise RunValidationInputError(f"{path}: holdout completion publication drifted")
    except BaseException:
        path.unlink(missing_ok=True)
        raise


def _holdout_pre_execution_marker_path(
    manifest_sha256: str, seal_sha256: str, run_key_digest: str
) -> Path:
    """The one deterministic registry path for one final-holdout run's own
    pre-execution marker, beneath the fixed `_HOLDOUT_SEAL_REGISTRY_ROOT` --
    the same immutable-registry namespace `_holdout_completion_path` already
    uses, keyed by dataset canonical identity, the exact frozen seal that
    authorized this run, and this run's own exact `run_key.digest`."""
    for label, digest in (
        ("manifest_sha256", manifest_sha256),
        ("seal_sha256", seal_sha256),
        ("run_key_digest", run_key_digest),
    ):
        _require_sha256(label, digest)
    return (
        _HOLDOUT_SEAL_REGISTRY_ROOT
        / f"{manifest_sha256}.pre-execution"
        / seal_sha256
        / f"{run_key_digest}.json"
    )


def _holdout_pre_execution_marker_identity(
    *, manifest_sha256: str, seal_sha256: str, run_key: ValidationRunKey
) -> dict[str, object]:
    """The immutable identity fields one pre-execution marker binds --
    dataset canonical identity, the exact frozen seal, this run's own exact
    `run_key_digest`, engine_version, strategy, cost multiplier, and fold/
    window. Deliberately excludes `published_at_utc` (a wall-clock evidence
    field, never part of this identity): two publish attempts for the exact
    same run must always agree on this identity regardless of when each one
    happened to run."""
    return {
        "schema_version": 1,
        "dataset_manifest_sha256": manifest_sha256,
        "seal_sha256": seal_sha256,
        "run_key_digest": run_key.digest,
        "engine_version": run_key.engine_version,
        "strategy_name": run_key.strategy_name,
        "cost_multiplier": run_key.cost_multiplier,
        "fold_sha256": run_key.fold_sha256,
        "score_start": run_key.score_start.isoformat() if run_key.score_start is not None else None,
        "score_end": run_key.score_end.isoformat() if run_key.score_end is not None else None,
    }


def _require_existing_holdout_pre_execution_marker(
    *, manifest_sha256: str, seal_sha256: str, run_key: ValidationRunKey
) -> None:
    """Read-only validation that a canonical, immutable pre-execution marker
    already exists for `run_key`'s own exact identity (`_holdout_pre_
    execution_marker_identity`) -- never creates or backfills one. Shared by
    `_publish_holdout_pre_execution_marker` (validating an already-existing
    marker agrees with the identity this call would otherwise have
    published) and `_run_or_resume_holdout_locked` (requiring proof that a
    completed run's own subprocess execution was itself preceded by a
    published marker, before that completion is ever accepted). A missing,
    unreadable, corrupt, malformed, non-canonical, non-UTC-timestamped, or
    identity-conflicting marker always refuses here."""
    if manifest_sha256 != run_key.dataset_manifest_sha256:
        raise RunValidationInputError(
            f"final-holdout pre-execution marker manifest_sha256 ({manifest_sha256!r}) disagrees "
            f"with run_key.dataset_manifest_sha256 ({run_key.dataset_manifest_sha256!r}) -- "
            "refusing before reading the marker path"
        )
    identity = _holdout_pre_execution_marker_identity(
        manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=run_key
    )
    raw_path = _holdout_pre_execution_marker_path(manifest_sha256, seal_sha256, run_key.digest)
    if not raw_path.parent.is_dir():
        raise RunValidationInputError(
            f"final-holdout completion for run {run_key.digest} has no already-published "
            "pre-execution marker -- refusing to accept it without one"
        )
    path = _checked_registry_file_path(raw_path, create_parents=False)
    if not path.is_file():
        raise RunValidationInputError(
            f"final-holdout completion for run {run_key.digest} has no already-published "
            "pre-execution marker -- refusing to accept it without one"
        )
    try:
        existing_bytes = _read_checked_registry_bytes(path)
    except OSError as exc:
        raise RunValidationInputError(
            f"{path}: unreadable holdout pre-execution marker: {exc}"
        ) from exc
    try:
        existing_payload = json.loads(existing_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RunValidationInputError(
            f"{path}: corrupt holdout pre-execution marker: {exc}"
        ) from exc
    published_at_ok = False
    if isinstance(existing_payload, dict):
        published_at_raw = existing_payload.get("published_at_utc")
        if isinstance(published_at_raw, str):
            try:
                parsed_published_at = datetime.fromisoformat(published_at_raw)
                _require_utc("published_at_utc", parsed_published_at)
            except ValueError:
                published_at_ok = False
            else:
                published_at_ok = True
    conflicting = (
        not isinstance(existing_payload, dict)
        or set(existing_payload) != set(identity) | {"published_at_utc"}
        or any(existing_payload.get(key) != value for key, value in identity.items())
        or not published_at_ok
        or _canonical_json_bytes(existing_payload) != existing_bytes
    )
    if conflicting:
        raise RunValidationInputError(
            f"final-holdout pre-execution marker for run {run_key.digest} exists with "
            "conflicting immutable identity fields"
        )


def _publish_holdout_pre_execution_marker(
    *, manifest_sha256: str, seal_sha256: str, run_key: ValidationRunKey
) -> None:
    """Atomically publishes one canonical, immutable pre-execution marker
    for `run_key`'s own exact `run_key.digest`, immediately before this
    process's own first final-holdout child/subprocess is ever allowed to
    touch its first holdout bar -- called once per pending request, strictly
    before `_run_batch` is ever invoked for it (`_run_or_resume_holdout_
    locked`). A byte-identical resubmission of the exact same immutable
    identity (`_holdout_pre_execution_marker_identity`) is an allowed
    idempotent resume -- this call is then a no-op, and the marker's own
    original `published_at_utc` is left untouched; any disagreement of any
    kind in that identity refuses here, before this run's own subprocess is
    ever spawned. Never a supersession/reseal -- exactly like the top-level
    holdout seal and per-run completion registry entries this function's
    own path sits alongside, a conflicting marker is refused, never
    overwritten."""
    if manifest_sha256 != run_key.dataset_manifest_sha256:
        raise RunValidationInputError(
            f"final-holdout pre-execution marker manifest_sha256 ({manifest_sha256!r}) disagrees "
            f"with run_key.dataset_manifest_sha256 ({run_key.dataset_manifest_sha256!r}) -- "
            "refusing before any filesystem mutation"
        )
    if (
        run_key.run_stage != "final_holdout"
        or run_key.score_start is None
        or run_key.score_end is None
        or run_key.score_start < run_key.replay_start
        or run_key.score_end > run_key.replay_end
        or run_key.score_end <= run_key.score_start
    ):
        raise RunValidationInputError(
            "final-holdout pre-execution marker requires run_stage == 'final_holdout' with a "
            f"consistent holdout score/replay window, got run_stage={run_key.run_stage!r} "
            f"score_start={run_key.score_start!r} score_end={run_key.score_end!r} "
            f"replay_start={run_key.replay_start!r} replay_end={run_key.replay_end!r} -- "
            "refusing before any filesystem mutation"
        )
    identity = _holdout_pre_execution_marker_identity(
        manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=run_key
    )
    path = _checked_registry_file_path(
        _holdout_pre_execution_marker_path(manifest_sha256, seal_sha256, run_key.digest),
        create_parents=True,
    )
    payload = dict(identity)
    payload["published_at_utc"] = datetime.now(UTC).isoformat()
    canonical_bytes = _canonical_json_bytes(payload)
    try:
        _atomic_create_once(path, canonical_bytes)
        return
    except FileExistsError:
        pass
    _require_existing_holdout_pre_execution_marker(
        manifest_sha256=manifest_sha256, seal_sha256=seal_sha256, run_key=run_key
    )


def _run_or_resume_holdout_locked(
    runner: ValidationRunner,
    output_dir: Path,
    requests: Sequence[ValidationRunRequest],
    *,
    manifest_sha256: str,
    seal_sha256: str,
) -> tuple[
    tuple[ValidationRunReceipt, ...],
    dict[str, dict[str, object]],
    tuple[ValidationCandidateIneligibility, ...],
]:
    receipts_by_digest: dict[str, ValidationRunReceipt] = {}
    summaries_by_digest: dict[str, dict[str, object]] = {}
    pending: list[ValidationRunRequest] = []
    for request in requests:
        completion_path = _holdout_completion_path(
            manifest_sha256, seal_sha256, request.run_key.digest
        )
        completion_path = _checked_registry_file_path(completion_path, create_parents=True)
        if completion_path.is_file():
            _require_existing_holdout_pre_execution_marker(
                manifest_sha256=manifest_sha256,
                seal_sha256=seal_sha256,
                run_key=request.run_key,
            )
            receipt, summary, artifact_files = _load_holdout_completion(
                completion_path, request=request, seal_sha256=seal_sha256
            )
            _materialize_frozen_holdout_artifacts(
                output_dir,
                receipt=receipt,
                artifact_files=artifact_files,
            )
            receipts_by_digest[request.run_key.digest] = receipt
            summaries_by_digest[request.run_key.digest] = summary
        else:
            pending.append(request)

    ineligibilities: tuple[ValidationCandidateIneligibility, ...] = ()
    if pending:
        for request in pending:
            _publish_holdout_pre_execution_marker(
                manifest_sha256=manifest_sha256,
                seal_sha256=seal_sha256,
                run_key=request.run_key,
            )
        new_receipts, new_verified, ineligibilities = _run_batch(runner, output_dir, tuple(pending))
        for receipt in new_receipts:
            digest = receipt.run_key.digest
            verified = new_verified[digest]
            if type(verified) is VerifiedBacktestArtifacts:
                payload = _holdout_completion_payload(receipt, verified, seal_sha256=seal_sha256)
                completion_path = _holdout_completion_path(manifest_sha256, seal_sha256, digest)
                _publish_holdout_completion(completion_path, payload)
            net_profit, round_trips, profit_factor, drawdown = _fold_scoped_metrics(verified)
            receipts_by_digest[digest] = receipt
            summaries_by_digest[digest] = {
                "net_profit": net_profit,
                "round_trip_count": round_trips,
                "profit_factor": profit_factor,
                "max_drawdown_pct": drawdown,
                "has_control_activation": _has_control_activation(verified),
            }

    # Task 8: a request whose own candidate is candidate-wide capital-safety
    # terminal (post-freeze -- this candidate was already sealed) never
    # produces a receipt; its digest is simply absent here rather than
    # raising -- the caller decides how a strategy missing one or more of
    # its own sealed holdout receipts is reported (never unsealed,
    # reselected, or substituted).
    ordered_receipts = tuple(
        receipts_by_digest[request.run_key.digest]
        for request in requests
        if request.run_key.digest in receipts_by_digest
    )
    return ordered_receipts, summaries_by_digest, ineligibilities


def _run_or_resume_holdout(
    runner: ValidationRunner,
    output_dir: Path,
    requests: Sequence[ValidationRunRequest],
    *,
    manifest_sha256: str,
    seal_sha256: str,
) -> tuple[
    tuple[ValidationRunReceipt, ...],
    dict[str, dict[str, object]],
    tuple[ValidationCandidateIneligibility, ...],
]:
    with _dataset_registry_lock(manifest_sha256):
        return _run_or_resume_holdout_locked(
            runner,
            output_dir,
            requests,
            manifest_sha256=manifest_sha256,
            seal_sha256=seal_sha256,
        )


def _default_worker_count() -> int:
    return min(5, max(1, (os.cpu_count() or 1) // 2))


_FREQUENCY_DRIVING_FIELDS: dict[str, tuple[str, ...]] = {
    "mean_reversion": ("moving_average_period", "entry_threshold_sigma"),
    "momentum_breakout": ("breakout_period", "volume_multiple"),
    "trend_following": ("fast_ema_period", "slow_ema_period"),
}
"""Per `strategy_type`, the tunable fields that most directly drive trade
frequency (Phase 9 baseline-first fold planning) -- an `insufficient_sample`
or `unviable` baseline is only ever expanded through these fields, one at a
time, never a full one-factor sweep and never an interaction candidate."""


def _classify_baseline_result(
    evidence: InnerValidationEvidence,
    policy: ValidationConfig,
    *,
    has_control_activation: bool = False,
) -> str:
    """Classifies a fold's already-evaluated baseline `InnerValidationEvidence`
    into exactly one of "qualified" / "insufficient_sample" / "unviable" /
    "borderline", driving `_plan_fold_expansion_wave`'s own wave shape.

    `evidence`/`policy` are canonically re-validated bottom-up
    (`InnerValidationEvidence.model_validate(_exact_model_fields(...))`/
    `_revalidate_validation_config`) before any field is trusted, matching
    `_plan_fold_interaction_wave`'s own hostile-input defenses, so a
    `model_copy`/`model_construct`-bypassed value (the identical runtime
    type, but unvalidated content -- e.g. a negative `round_trip_count`)
    can never silently reach classification. Eligibility requires the max
    drawdown to be strictly below `policy.maximum_drawdown_pct`: at the
    exact boundary, drawdown is neither strictly under the maximum
    ("qualified") nor over it ("unviable"), so it falls through to
    "borderline".

    `has_control_activation` (PROJECT.md §79 remediation) is the caller's
    own authenticated aggregate of whether *any* of this baseline's own
    inner-validation requests recorded a real risk-control activation
    (`_has_control_activation` over the baseline's own verified artifacts --
    never an equity-curve-derived proxy). A real activation must never let
    a baseline classify "qualified": that is the one classification `_plan_
    fold_expansion_wave` expands through nothing but the baseline's
    immediate one-grid-step neighbors, the narrowest possible second wave.
    Fail closed instead to "borderline", the classification whose own
    second wave evaluates the full one-factor pool, keeping broader search
    available. An already-non-qualified evidence-driven classification
    ("insufficient_sample"/"unviable") is left unchanged: it is already
    non-qualified, and each already plans its own distinct narrow
    (frequency-field-only) wave for a different, evidence-based reason."""
    canonical_evidence = InnerValidationEvidence.model_validate(
        _exact_model_fields(evidence, InnerValidationEvidence)
    )
    canonical_policy = _revalidate_validation_config(policy)
    if canonical_evidence.round_trip_count < canonical_policy.minimum_oos_round_trips:
        return "insufficient_sample"
    if (
        canonical_evidence.net_profit > 0
        and canonical_evidence.profit_factor is not None
        and canonical_evidence.profit_factor >= canonical_policy.minimum_oos_profit_factor
        and canonical_evidence.max_drawdown_pct is not None
        and canonical_evidence.max_drawdown_pct < canonical_policy.maximum_drawdown_pct
    ):
        return "borderline" if has_control_activation else "qualified"
    if canonical_evidence.net_profit <= 0 and (
        canonical_evidence.profit_factor is None
        or canonical_evidence.profit_factor < canonical_policy.minimum_oos_profit_factor
        or canonical_evidence.max_drawdown_pct is None
        or canonical_evidence.max_drawdown_pct > canonical_policy.maximum_drawdown_pct
    ):
        return "unviable"
    return "borderline"


def _plan_fold_baseline_wave(
    strategies: Sequence[StrategyConfig], policy: ValidationConfig
) -> tuple[tuple[str, ParameterCandidate], ...]:
    """Every configured strategy's own true baseline candidate, planned
    together as a fold's first wave, in the same order as `strategies`."""
    planned: list[tuple[str, ParameterCandidate]] = []
    for strategy in strategies:
        tunable_fields = _tunable_fields_for(strategy.strategy_type)
        baseline_values = _baseline_field_values(strategy, tunable_fields)
        baseline_parameter_values = tuple(sorted(baseline_values.items()))
        candidates = build_one_factor_candidates(strategy, policy)
        matches = tuple(
            candidate
            for candidate in candidates
            if candidate.parameter_values == baseline_parameter_values
        )
        if len(matches) != 1:
            raise RunValidationInputError(
                f"{strategy.name}: expected exactly one true baseline candidate among "
                f"build_one_factor_candidates, found {len(matches)}"
            )
        planned.append((strategy.name, matches[0]))
    return tuple(planned)


def _plan_fold_expansion_wave(
    strategy: StrategyConfig,
    policy: ValidationConfig,
    baseline_evidence: InnerValidationEvidence,
    *,
    has_control_activation: bool = False,
) -> tuple[ParameterCandidate, ...]:
    """Plans a fold's own second wave from exactly one strategy's own
    already-classified baseline `InnerValidationEvidence`. Never plans the
    baseline candidate itself again. "qualified" expands to the baseline's
    immediate one-grid-step one-factor neighbors; "insufficient_sample"/
    "unviable" expands only through that strategy type's frequency-driving
    fields (`_FREQUENCY_DRIVING_FIELDS`); "borderline" plans the full
    bounded non-baseline one-factor pool alone, in the same deterministic
    `candidate_hash` order `build_one_factor_candidates` itself returns --
    no interaction candidate is ever planned here. Unlike "qualified"'s
    real neighbor-adjacency test and "insufficient_sample"/"unviable"'s
    real frequency-field filter, an interaction grid ranked from a
    "borderline" baseline would have no other candidate's own real inner
    evidence available yet at this wave -- only a synthetic surrogate
    manufactured from the baseline's own figures -- so interaction
    candidates are instead planned only once every one-factor candidate in
    this pool has its own real, independently-replayed
    `InnerValidationEvidence`, by `_plan_fold_interaction_wave`.

    `strategy`/`policy`/`baseline_evidence` are canonically re-validated
    bottom-up (`_revalidate_strategy_config`/`_revalidate_validation_config`/
    `InnerValidationEvidence.model_validate(_exact_model_fields(...))`) --
    exactly like `_plan_fold_interaction_wave`'s own hostile-input
    defenses -- before any of it is trusted, so a `model_copy`/
    `model_construct`-bypassed value can never silently reach wave
    planning. `baseline_evidence.candidate` is then authenticated to be
    exactly this strategy's own true baseline candidate (matching
    `_plan_fold_baseline_wave`'s own selection) -- never a caller-supplied
    mismatch, e.g. some other one-factor candidate's own evidence.

    `has_control_activation` (PROJECT.md §79 remediation) must be the
    identical value the caller already passed to `_classify_baseline_
    result` for this same `baseline_evidence`/`policy` pair -- this
    function re-derives its own classification from the two internally
    (never accepts a caller-supplied classification string directly), and
    that re-derivation must fail closed away from "qualified" exactly the
    same way, or a "borderline"-gated third wave elsewhere would plan an
    evidence lookup over a full one-factor pool this second wave never
    actually submitted."""
    canonical_strategy = _revalidate_strategy_config(strategy)
    canonical_policy = _revalidate_validation_config(policy)
    canonical_evidence = InnerValidationEvidence.model_validate(
        _exact_model_fields(baseline_evidence, InnerValidationEvidence)
    )

    strategy_type = canonical_strategy.strategy_type
    tunable_fields = _tunable_fields_for(strategy_type)
    baseline_values = _baseline_field_values(canonical_strategy, tunable_fields)
    candidates = build_one_factor_candidates(canonical_strategy, canonical_policy)
    baseline_candidate = next(
        (
            candidate
            for candidate in candidates
            if dict(candidate.parameter_values) == baseline_values
        ),
        None,
    )
    if (
        baseline_candidate is None
        or canonical_evidence.candidate.candidate_hash != baseline_candidate.candidate_hash
    ):
        raise ValueError(
            "_plan_fold_expansion_wave requires baseline_evidence.candidate to be exactly "
            f"{canonical_strategy.name}'s own true baseline candidate, got "
            f"{canonical_evidence.candidate.candidate_hash!r}"
        )
    non_baseline = tuple(
        candidate for candidate in candidates if dict(candidate.parameter_values) != baseline_values
    )
    classification = _classify_baseline_result(
        canonical_evidence, canonical_policy, has_control_activation=has_control_activation
    )

    if classification == "qualified":
        return tuple(
            candidate
            for candidate in non_baseline
            if is_adjacent_grid_neighbor(
                strategy_type, canonical_policy, baseline_values, dict(candidate.parameter_values)
            )
        )

    if classification in ("insufficient_sample", "unviable"):
        frequency_fields = _FREQUENCY_DRIVING_FIELDS[strategy_type]
        planned = []
        for candidate in non_baseline:
            values = dict(candidate.parameter_values)
            differing = [field for field in values if values[field] != baseline_values[field]]
            if len(differing) == 1 and differing[0] in frequency_fields:
                planned.append(candidate)
        return tuple(planned)

    # "borderline": plan the full bounded one-factor pool alone (already
    # deterministically hash-ordered by `build_one_factor_candidates`).
    # Interaction candidates are never manufactured from a synthetic
    # baseline-derived surrogate here -- once this wave's own real,
    # independently-replayed evidence exists for each of these candidates,
    # `_plan_fold_interaction_wave` plans the genuine evidence-driven
    # interaction grid as this fold's own next wave.
    return non_baseline


def _plan_fold_interaction_wave(
    strategy: StrategyConfig,
    policy: ValidationConfig,
    one_factor_evidence: Mapping[str, InnerValidationEvidence],
) -> tuple[ParameterCandidate, ...]:
    """Plans a fold's own third wave -- the real, evidence-driven
    interaction grid -- from exactly one strategy's own already-replayed
    one-factor `InnerValidationEvidence` (never the synthetic surrogate
    `_plan_fold_expansion_wave`'s own "borderline" wave used to build;
    see that function's own docstring). `strategy`/`policy`/every
    `one_factor_evidence` value is canonically re-validated bottom-up
    (`_revalidate_strategy_config`/`_revalidate_validation_config`/
    `InnerValidationEvidence.model_validate(_exact_model_fields(...))`) --
    exactly like `select_interaction_candidates`'s own hostile-input
    defenses -- before any of it is trusted, so a `model_copy`/
    `model_construct`-bypassed value (the identical runtime type, but
    unvalidated or mismatched content) can never silently reach candidate
    selection.

    `one_factor_evidence` must be a genuine, nonempty `Mapping` keyed by
    each entry's own canonical `candidate.candidate_hash` (never a caller-
    supplied key that could drift from its value's real identity), and
    every one of its candidates must itself be a member of this exact
    `strategy`/`policy`'s own `build_one_factor_candidates` pool -- a
    candidate from any other strategy, any other policy, or a hand-built
    value never legitimately produced by that call is refused before
    `select_interaction_candidates` is ever invoked.

    `select_interaction_candidates` is called only on this exact canonical
    evidence (never the caller's own possibly-unvalidated mapping), and its
    own bounded interaction grid is then filtered to exclude the baseline
    candidate and every one-factor candidate already present in
    `one_factor_evidence` (this wave only ever plans a candidate this fold
    has not already evaluated), returned in the same deterministic
    `candidate_hash` order `build_one_factor_candidates`/`select_
    interaction_candidates` themselves use."""
    canonical_strategy = _revalidate_strategy_config(strategy)
    canonical_policy = _revalidate_validation_config(policy)
    if not isinstance(one_factor_evidence, Mapping) or not one_factor_evidence:
        raise ValueError(
            "_plan_fold_interaction_wave requires a nonempty Mapping of one-factor "
            "InnerValidationEvidence, keyed by each entry's own canonical candidate_hash"
        )

    strategy_type = canonical_strategy.strategy_type
    tunable_fields = _tunable_fields_for(strategy_type)
    baseline_values = _baseline_field_values(canonical_strategy, tunable_fields)
    one_factor_candidates = build_one_factor_candidates(canonical_strategy, canonical_policy)
    one_factor_hashes = {candidate.candidate_hash for candidate in one_factor_candidates}
    baseline_hash = next(
        candidate.candidate_hash
        for candidate in one_factor_candidates
        if dict(candidate.parameter_values) == baseline_values
    )

    canonical_evidence: dict[str, InnerValidationEvidence] = {}
    for key, value in one_factor_evidence.items():
        evidence = InnerValidationEvidence.model_validate(
            _exact_model_fields(value, InnerValidationEvidence)
        )
        if evidence.candidate.candidate_hash != key:
            raise ValueError(
                "_plan_fold_interaction_wave requires every entry to be keyed by its own "
                f"canonical candidate_hash, got key {key!r} for candidate "
                f"{evidence.candidate.candidate_hash!r}"
            )
        if evidence.candidate.candidate_hash not in one_factor_hashes:
            raise ValueError(
                "_plan_fold_interaction_wave requires every candidate to belong to this "
                f"strategy/policy's own build_one_factor_candidates, got "
                f"{evidence.candidate.candidate_hash!r}"
            )
        canonical_evidence[key] = evidence

    interaction_candidates = select_interaction_candidates(
        canonical_strategy, canonical_policy, canonical_evidence
    )
    already_evaluated = set(canonical_evidence) | {baseline_hash}
    planned: dict[str, ParameterCandidate] = {
        candidate.candidate_hash: candidate
        for candidate in interaction_candidates
        if candidate.candidate_hash not in already_evaluated
    }
    return tuple(sorted(planned.values(), key=lambda candidate: candidate.candidate_hash))


def _build_request(
    *,
    strategy_name: str,
    candidate: ParameterCandidate,
    fold: ValidationFold,
    run_stage: str,
    window_start: datetime,
    window_end: datetime,
    cost_multiplier: int,
    base_backtest_config: BacktestConfig,
    strategy_config: StrategyConfig,
    dataset_manifest: DatasetManifest,
    policy_sha256: str,
    manifest_sha256: str,
    source_config_dir: Path,
    work_dir: Path,
    score_start: datetime | None = None,
    score_end: datetime | None = None,
) -> ValidationRunRequest:
    """Builds one candidate's `ValidationRunRequest`, slicing local bar data
    to `[window_start, window_end)`. `run_stage` (Phase 9 Packet B v6a/v6c
    remediation) is this request's own `ValidationRunKey.run_stage` --
    `"training"` for a legacy whole-window unscored replay (no longer used
    by candidate selection, see `_select_candidate_for_one_fold`),
    `"inner_validation"` for a nested, non-overlapping inner-OOS
    candidate-selection replay (selection-visible, never protected),
    `"outer_oos"`/`"final_holdout"` for a protected replay -- so no two of
    these ever alias on the same run key. `score_start`/`score_end`
    (both-or-neither) is a half-open scoring window forwarded to `run_
    backtest`'s own scoring-window replay (Phase 9 Packet B); for a
    protected outer-OOS/final-holdout request, callers pass `window_start=
    policy.canonical_anchor` (the full warmup+score replay window) with
    `score_start=fold.score_start`/`score_end=fold.score_end` (design doc,
    "Walk-forward scoring": "replayed from the canonical anchor through the
    relevant fold end"); for an `"inner_validation"` request, callers pass
    `window_start=inner_anchor` with `score_start=inner_score_start`/
    `score_end=inner_score_end` (`_plan_inner_folds`'s own output) --
    the identical "replay from anchor through this window's own end, score
    only the narrower interval" pattern, nested one level. A legacy
    `"training"` request omits both.

    `config_sha256`/`data_sha256`/`runtime_config_sha256` (Phase 9 Packet B
    v6c remediation) are computed from the exact bytes this call materializes
    below -- never a later independent re-read of `dataset_manifest`'s own
    (already-snapshotted, see `run_validation`'s own `_snapshot_dataset_
    source_files` call) source path -- and are digest-bound identity inputs
    to `build_validation_run_key`, so this request's own materialization
    directory is named from the pre-run-key identity tuple that already
    fully determines it (`strategy_name`/`candidate_hash`/`fold_sha256`/
    `run_stage`/`cost_multiplier`/window), never the run key's own digest,
    which cannot exist until after materialization completes.

    `source_config_dir` (Phase 9 Packet B v6c remediation) is the caller-
    supplied `--runtime-config-dir` root: `materialize_candidate_runtime_
    config`'s own `settings.yaml`/`risk.yaml` are copied verbatim from it
    (never silently falling back to the committed `DEFAULT_CONFIG_DIR`), and
    this request's own `BacktestRunProvenance` is loaded fresh from the
    actual generated `runtime_dir` this candidate will be launched with --
    never a single shared provenance loaded once from `source_config_dir`
    itself, which would carry every strategy config found there instead of
    only this one candidate's own materialized strategy, and would silently
    diverge from what the real subprocess launched with `--runtime-config-
    dir runtime_dir` independently derives for its own `provenance.json`."""
    scenario_config = build_cost_scenario(strategy_config, cost_multiplier, base_backtest_config)
    fold_sha256 = _fold_sha256(fold)
    materialize_key = hashlib.sha256(
        json.dumps(
            {
                "strategy_name": strategy_name,
                "candidate_hash": candidate.candidate_hash,
                "fold_sha256": fold_sha256,
                "run_stage": run_stage,
                "cost_multiplier": cost_multiplier,
                "window_start": window_start.isoformat(),
                "window_end": window_end.isoformat(),
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()

    request_dir = work_dir / materialize_key
    request_dir.mkdir(parents=True, exist_ok=True)
    config_path = request_dir / "backtest_config.yaml"
    config_path.write_text(
        yaml.safe_dump(scenario_config.model_dump(mode="json")), encoding="utf-8"
    )
    data_path = _slice_bar_file(
        _dataset_file_path(dataset_manifest, strategy_config.symbol),
        window_start,
        window_end,
        request_dir / "data.jsonl",
    )
    runtime_dir = materialize_candidate_runtime_config(
        strategy_config,
        candidate,
        request_dir / "runtime-config",
        source_config_dir=source_config_dir,
    )
    config_sha256 = hash_config_file(config_path)
    data_sha256 = hash_materialized_data((data_path,))
    runtime_config_sha256 = hash_runtime_config_dir(runtime_dir)
    provenance = _load_provenance(runtime_dir)

    run_key = build_validation_run_key(
        strategy_name=strategy_name,
        validation_policy_sha256=policy_sha256,
        dataset_manifest_sha256=manifest_sha256,
        fold_sha256=fold_sha256,
        candidate_hash=candidate.candidate_hash,
        backtest_config=scenario_config,
        config_sha256=config_sha256,
        data_sha256=data_sha256,
        runtime_config_sha256=runtime_config_sha256,
        cost_multiplier=cost_multiplier,
        provenance=provenance,
        run_stage=run_stage,
        replay_start=window_start,
        replay_end=window_end,
        score_start=score_start,
        score_end=score_end,
    )

    return ValidationRunRequest(
        run_key=run_key,
        config_path=config_path,
        data_paths=(data_path,),
        runtime_config_dir=runtime_dir,
        score_start=score_start,
        score_end=score_end,
    )


def _run_batch(
    runner: ValidationRunner, output_dir: Path, requests: Sequence[ValidationRunRequest]
) -> tuple[
    tuple[ValidationRunReceipt, ...],
    dict[str, VerifiedBacktestArtifacts],
    tuple[ValidationCandidateIneligibility, ...],
]:
    """Runs every request in one batch (letting `ValidationRunner` dedupe
    and parallelize them), and returns `(receipts, verified_by_digest,
    ineligibilities)`, where `verified_by_digest` maps each request's own
    `run_key.digest` to its fully re-verified artifacts.

    Task 8: a request whose own candidate is (already, or newly this call)
    candidate-wide capital-safety terminal never produces a receipt
    (`ValidationRunner.run`'s own contract) -- its digest is simply absent
    from both `receipts`/`verified_by_digest` here, never a `KeyError`.
    `ineligibilities` carries every unique candidate-wide terminal
    disqualification known after this call (`ValidationRunBatchResult`'s
    own docstring); callers decide, per their own pre-freeze/post-freeze
    position, how a missing digest changes their own selection/verdict.

    Phase 9 P1-2 remediation: every one of `requests` is proven to have
    exactly one disposition before this call ever returns -- an
    authenticated receipt, or exact-scope terminal coverage, where "exact
    scope" is `validation_candidate_scope_digest` (never fold/cost-
    multiplier/run-stage-specific, matching that helper's own contract), of
    either one of `ineligibilities`' own triggering `run_key` or one of its
    own `discarded_run_keys`. A scope-based match (never a literal digest-
    string/full-`ValidationRunKey` match) is required because a request
    whose own candidate scope was already durably terminal *before* this
    exact call (`ValidationRunner.run`'s own "Task 8 aggregation seam") is
    silently skipped there -- its own digest never appears in any
    `discarded_run_keys` recorded by an earlier call -- while the scope
    itself is still correctly present in this call's own returned
    `ineligibilities` (`ValidationRunner.run` always surfaces every already-
    durable terminal record relevant to this exact batch's own requests).
    A request digest that is simply missing (neither a receipt nor any
    scope coverage -- a wrong-candidate/wrong-strategy/wrong-scope
    disqualification never counts), or claimed by both a receipt and a
    terminal-scope disposition (overlapping, never exactly one), is never
    silently treated as an ordinary terminal absence -- `ValidationRunner`/
    its own subprocess batch runner returning an incomplete or inconsistent
    result is a fatal orchestration defect, raised here as
    `ValidationRunError`, never downgraded to a partial report."""
    batch_result = runner.run(tuple(requests))
    receipts = batch_result.receipts
    ineligibilities = batch_result.ineligibilities
    receipts_by_digest = {r.run_key.digest: r for r in receipts}

    terminal_scope_digests: set[str] = set()
    for ineligibility in ineligibilities:
        for covering_key in (ineligibility.run_key, *ineligibility.discarded_run_keys):
            terminal_scope_digests.add(validation_candidate_scope_digest(covering_key))

    verified_by_digest: dict[str, VerifiedBacktestArtifacts] = {}
    for request in requests:
        digest = request.run_key.digest
        receipt = receipts_by_digest.get(digest)
        is_scope_covered = validation_candidate_scope_digest(request.run_key) in (
            terminal_scope_digests
        )
        if receipt is not None and is_scope_covered:
            raise ValidationRunError(
                f"_run_batch: request {digest} carries both an authenticated receipt and a "
                "terminal-scope disposition -- overlapping, never exactly one, fatal "
                "orchestration defect"
            )
        if receipt is not None:
            verified_by_digest[digest] = read_verified_backtest_artifacts(
                output_dir / "runs-store" / receipt.run_dir
            )
            continue
        if not is_scope_covered:
            raise ValidationRunError(
                f"_run_batch: request {digest} (strategy {request.run_key.strategy_name!r}, "
                f"candidate {request.run_key.candidate_hash}) has neither an authenticated "
                "receipt nor exact-scope terminal ineligibility coverage -- incomplete batch "
                "disposition is a fatal orchestration defect"
            )
    return receipts, verified_by_digest, ineligibilities


def _fold_scoped_metrics(
    verified: VerifiedBacktestArtifacts,
) -> tuple[Decimal, int, Decimal | None, Decimal | None]:
    """`(net_profit, round_trip_count, profit_factor, max_drawdown_pct)`
    for one already-verified fold-scoped run -- `max_drawdown_pct` as a
    percent (0-100), not a raw fraction."""
    net_profit = _quantize_metric_decimal(verified.metrics.trades.net_profit)
    round_trips = verified.metrics.trades.trade_count
    pf_value = verified.metrics.trades.profit_factor.value
    profit_factor = (
        _quantize_metric_decimal(pf_value, strictly_positive=True) if pf_value is not None else None
    )
    dd_value = verified.metrics.equity.max_drawdown.percent.value
    max_drawdown_pct = _quantize_metric_decimal(dd_value * 100) if dd_value is not None else None
    return net_profit, round_trips, profit_factor, max_drawdown_pct


def _aggregate_has_hidden_control_activation(
    *,
    outer_folds: tuple[ValidationFold, ...],
    holdout_folds: tuple[ValidationFold, ...],
    outer_holdout_requests: Mapping[tuple[str, int, int], ValidationRunRequest],
    batch_verified: Mapping[str, VerifiedBacktestArtifacts],
    required_cost_multipliers: tuple[int, ...],
) -> bool:
    """Phase 9 Packet B v6a remediation, invariant (E): a real control
    activation at *any* required cost multiplier (e.g. base costs and
    2x costs both being required per policy) must gate eligibility --
    never only the base 1x scenario. `required_cost_multipliers` is always
    `policy.required_cost_multipliers` -- a purely diagnostic multiplier
    (e.g. 3x) is never inspected here, matching the design doc's
    diagnostic-cost-multiplier policy: diagnostics never gate.
    `outer_holdout_requests` is keyed `(label, cost_multiplier, fold.index)`
    (`label` is `"outer_oos"`/`"holdout"`) -> request; `batch_verified` is
    keyed `run_key.digest` -> verified artifacts. Callers merge their own
    (possibly separately batched -- Phase 9 Packet B remediation: outer-OOS
    and final-holdout replay are two sequential passes, separated by the
    final-holdout seal checkpoint) outer-OOS/holdout requests and verified
    artifacts into this one combined shape before calling."""
    return any(
        _has_control_activation(
            batch_verified[
                outer_holdout_requests[(label, cost_multiplier, fold.index)].run_key.digest
            ]
        )
        for label, target_folds in (("outer_oos", outer_folds), ("holdout", holdout_folds))
        for fold in target_folds
        for cost_multiplier in required_cost_multipliers
    )


def _has_control_activation(verified: VerifiedBacktestArtifacts) -> bool:
    """Real per-run risk-control-activation introspection (Phase 9 Packet B
    focused Critical remediation; design doc, "Walk-forward scoring": "no
    daily-loss or drawdown control activation is hidden by later
    recovery"): True only when `RiskContextService` itself genuinely
    persisted at least one `daily_loss_breach`/`drawdown_breach`
    control-epoch activation during this exact fold-scoped run
    (`verified.metrics.control_activations`, already scoped to this fold's
    own `[score_start, score_end)` interval by `run_backtest`'s own
    scoring-window replay -- see `_build_request`'s docstring) -- never an
    equity-curve-derived proxy. A real activation is flagged regardless of
    whether the fold's own equity curve later recovered (no `recovery_at`
    check of any kind here); an aggregate equity decline that never
    actually triggered a real control (no `control_activations` row) is
    never treated as one."""
    return len(verified.metrics.control_activations) > 0


def _distance_to_baseline(
    strategy_type: str,
    policy: ValidationConfig,
    candidate: ParameterCandidate,
    baseline_values: Mapping[str, str],
) -> Decimal:
    """The exact deterministic Decimal grid-step distance (Phase 9 Packet B
    v6c remediation) from `candidate` to `baseline_values`, using
    `policy`'s own committed, configured parameter-space grid -- never a
    bare Hamming "differs/doesn't" field count."""
    return grid_step_distance(
        strategy_type, policy, baseline_values, dict(candidate.parameter_values)
    )


def _plan_inner_folds(
    outer_fold: ValidationFold, policy: ValidationConfig
) -> tuple[tuple[datetime, datetime, datetime], ...]:
    """Deterministic nested inner walk-forward split wholly inside
    `outer_fold`'s own training window `[outer_fold.train_start,
    outer_fold.train_end)` (Phase 9 Packet B v6c remediation, invariant
    (3)). Every inner fold's own replay always starts at the identical
    inner anchor `outer_fold.train_start` ("canonical/inner anchor")
    through that inner fold's own `inner_score_end`, while
    `inner_score_start`/`inner_score_end` scope one genuine,
    non-overlapping inner-OOS interval. Reuses `folds.py`'s own calendar-
    month arithmetic (`_shift_months`/`_months_between`) at nested scope,
    backward-aligned from `outer_fold.train_end` so no residual interval in
    the middle is ever silently left unscored -- exactly like `folds.py`'s
    own outer-fold alignment (only a leading partial interval before the
    first inner fold remains inner-training-only).

    The inner minimum-training requirement is deliberately
    `policy.fold_months` (never `policy.minimum_training_months`, which
    would consume the entire outer training window and leave zero room for
    even one nested split on the earliest, shortest outer folds under the
    real committed policy) -- `config/validation.yaml` defines no separate
    inner-training-months field, so this reuses the smallest already-
    committed cadence that still yields a genuine multi-fold nested
    walk-forward split (e.g. 3 non-overlapping inner-OOS folds on the
    committed 24-month minimum training / 6-month fold cadence).

    Returns an ordered tuple of `(inner_anchor, inner_score_start,
    inner_score_end)`; empty if `outer_fold`'s own training window cannot
    support even one inner split under this cadence -- callers must fail
    closed on an empty result, never silently falling back to a
    whole-window fit."""
    inner_anchor = outer_fold.train_start
    inner_first_scoring_boundary = _shift_months(inner_anchor, policy.fold_months)
    if inner_first_scoring_boundary >= outer_fold.train_end:
        return ()
    available_months = _months_between(inner_first_scoring_boundary, outer_fold.train_end)
    inner_count = available_months // policy.fold_months
    if inner_count < 1:
        return ()
    score_start = _shift_months(outer_fold.train_end, -(inner_count * policy.fold_months))
    windows: list[tuple[datetime, datetime, datetime]] = []
    for _ in range(inner_count):
        score_end = _shift_months(score_start, policy.fold_months)
        windows.append((inner_anchor, score_start, score_end))
        score_start = score_end
    return tuple(windows)


def _record_candidate_evidence(
    candidate_by_hash: dict[str, ParameterCandidate],
    evidence_by_hash: dict[str, InnerValidationEvidence],
    candidate: ParameterCandidate,
    evidence: InnerValidationEvidence,
) -> None:
    candidate_by_hash[candidate.candidate_hash] = candidate
    evidence_by_hash[candidate.candidate_hash] = evidence


def _select_candidates_for_fold(
    strategies: Sequence[StrategyConfig],
    policy: ValidationConfig,
    fold: ValidationFold,
    *,
    base_backtest_config: BacktestConfig,
    dataset_manifest: DatasetManifest,
    policy_sha256: str,
    manifest_sha256: str,
    source_config_dir: Path,
    work_root: Path,
    runner: ValidationRunner,
    output_dir: Path,
    baseline_requests_by_strategy: Mapping[str, tuple[ValidationRunRequest, ...]] | None = None,
    baseline_verified_by_digest: Mapping[str, VerifiedBacktestArtifacts] | None = None,
    baseline_receipts: tuple[ValidationRunReceipt, ...] = (),
    baseline_ineligibilities: tuple[ValidationCandidateIneligibility, ...] = (),
) -> tuple[
    dict[
        str,
        tuple[
            tuple[ParameterCandidate, ...],
            ParameterCandidate,
            bool,
            tuple[Mapping[str, object], ...],
            dict[str, ValidationRunRequest],
        ],
    ],
    tuple[ValidationRunReceipt, ...],
    tuple[ValidationCandidateIneligibility, ...],
    dict[str, ValidationRunKey],
]:
    """PROJECT.md §79 production baseline-first cross-strategy scheduler
    for one outer fold's own nested inner-validation candidate selection
    (Phase 9 Packet B v6c invariant (3), extended): genuine nested inner
    walk-forward candidate selection, entirely within *this one* outer
    fold's own training window (`fold.train_start`..`fold.train_end`) --
    never a whole-window fit, never protected outer-OOS/holdout evidence,
    and never summed with any other outer fold's own nested inner history.

    Every configured strategy's own true baseline candidate (`_plan_fold_
    baseline_wave`) is submitted together, on genuine nested inner folds
    (`_plan_inner_folds`), as this fold's *first* inner-validation wave --
    strictly before any strategy's own nonbaseline request is ever built.
    Each strategy then branches *independently* from its own real,
    aggregated baseline `InnerValidationEvidence` (never another strategy's,
    and never fabricated) via `_plan_fold_expansion_wave`: "qualified"
    plans only the baseline's immediate one-grid-step neighbors;
    "insufficient_sample"/"unviable" plans only that strategy type's
    frequency-driving one-factor fields (`_FREQUENCY_DRIVING_FIELDS`);
    "borderline" plans the full bounded nonbaseline one-factor pool. Every
    strategy's own chosen second wave (whichever shape it is) is submitted
    together as this fold's second batch.

    Only once a "borderline" strategy's own full one-factor pool carries
    real, independently-replayed `InnerValidationEvidence` (from waves one
    and two together -- never a synthetic baseline-derived surrogate) does
    `_plan_fold_interaction_wave` plan that strategy's own bounded,
    evidence-derived interaction grid; every such strategy's own interaction
    wave is submitted together as this fold's optional third batch. A
    "qualified"/"insufficient_sample"/"unviable" strategy never reaches a
    third wave and never sees an interaction candidate.

    Each strategy's own final selected candidate is the best-ranked value
    (`_evidence_sort_key`, the identical canonical sort key `select_
    interaction_candidates` itself uses) across only that strategy's own
    fold-scoped evaluated pool -- never another strategy's, never outer-
    OOS/holdout data.

    Returns `(per_strategy, receipts, ineligibilities, run_keys_by_digest)`:
    `per_strategy` maps each `strategy.name` to `(candidate_pool,
    selected_candidate, has_profitable_neighborhood, fold_trace,
    requests_by_digest)` (`fold_trace` is this strategy's own durable
    inner-evidence/ranking trace, one plain-dict entry per evaluated
    candidate, canonically sorted by `candidate_hash`, carrying exactly the
    fields `_evidence_sort_key` itself ranks on); `receipts` is every
    `ValidationRunReceipt` produced across every wave this fold actually
    ran, in submission order -- returned once at the top level (never
    duplicated per strategy), since a wave batch genuinely mixes requests
    from more than one strategy. `run_keys_by_digest` (Phase 9 P1-2
    remediation) is every `ValidationRunKey` this fold's own waves ever
    submitted, keyed by its own digest -- success or candidate-wide
    terminal, and flattened across every strategy (viable or terminal), so
    a terminal strategy's own baseline request (already dropped from
    `per_strategy` entirely) is still present here. This is the
    already-materialized submitted `ValidationRunKey` authority
    `write_phase9_reports` requires to authenticate any ineligibility this
    fold discovered, never trusted from the ineligibility record's own
    say-so alone.

    Task 8: a strategy whose own baseline candidate is (already, or newly
    this call) candidate-wide capital-safety terminal is *omitted from
    `per_strategy` entirely* for this fold -- baseline is the one mandatory
    seed every later wave/selection step depends on, so a terminal baseline
    leaves no candidate this fold could ever select for that strategy
    (design doc: "if no candidate remains for a strategy, produce a
    deterministic non-Gate-A terminal outcome for that strategy"). A
    terminal *non-baseline* candidate is instead simply excluded from that
    strategy's own evaluated pool (never selected, ranked, or contributing a
    metric) while the strategy itself proceeds normally on its surviving
    candidates. `ineligibilities` carries every unique candidate-wide
    terminal disqualification discovered or already known during this
    fold's own waves, plus `baseline_ineligibilities` verbatim.

    `baseline_requests_by_strategy`/`baseline_verified_by_digest`/
    `baseline_receipts`/`baseline_ineligibilities` are `_select_candidates_
    for_all_folds`'s own already-submitted, already-verified baseline wave
    for *this* fold (PROJECT.md §79 cross-fold baseline-first ordering:
    every outer fold's own baseline wave is constructed/submitted/completed
    together, across every fold, before any fold's own nonbaseline request
    is ever built). When `baseline_requests_by_strategy` is `None` (every
    direct caller/test that selects exactly one fold on its own), this
    fold's own baseline wave is planned and submitted here exactly as
    before."""
    strategy_by_name = {strategy.name: strategy for strategy in strategies}
    if not strategy_by_name:
        return {}, (), (), {}

    inner_folds = _plan_inner_folds(fold, policy)
    if not inner_folds:
        raise RunValidationInputError(
            f"outer fold {fold.index}: training window "
            f"[{fold.train_start.isoformat()}, {fold.train_end.isoformat()}) cannot support "
            "even one nested inner walk-forward split under the configured fold_months cadence "
            "-- failing closed rather than falling back to a whole-window fit"
        )

    receipts: list[ValidationRunReceipt] = []
    requests_by_hash: dict[str, dict[str, tuple[ValidationRunRequest, ...]]] = {
        name: {} for name in strategy_by_name
    }
    verified_by_digest: dict[str, VerifiedBacktestArtifacts] = {}
    fold_ineligibilities: dict[str, ValidationCandidateIneligibility] = {
        item.triggering_run_digest: item for item in baseline_ineligibilities
    }

    def _run_wave(wave: Mapping[str, Sequence[ParameterCandidate]]) -> None:
        """Submits every (strategy, candidate) pair in `wave` not already
        evaluated for that strategy, across every inner fold, as one
        combined batch -- so a wave genuinely mixes every strategy's own
        planned candidates for that wave into a single `_run_batch` call,
        never one call per strategy."""
        pending: dict[str, ValidationRunRequest] = {}
        new_requests: dict[str, dict[str, list[ValidationRunRequest]]] = {}
        for strategy_name in sorted(wave):
            strategy_config = strategy_by_name[strategy_name]
            already_evaluated = requests_by_hash[strategy_name]
            for candidate in wave[strategy_name]:
                if candidate.candidate_hash in already_evaluated:
                    continue
                per_candidate_requests: list[ValidationRunRequest] = []
                for inner_anchor, inner_score_start, inner_score_end in inner_folds:
                    request = _build_request(
                        strategy_name=strategy_name,
                        candidate=candidate,
                        fold=fold,
                        run_stage="inner_validation",
                        window_start=inner_anchor,
                        window_end=inner_score_end,
                        cost_multiplier=1,
                        base_backtest_config=base_backtest_config,
                        strategy_config=strategy_config,
                        dataset_manifest=dataset_manifest,
                        policy_sha256=policy_sha256,
                        manifest_sha256=manifest_sha256,
                        source_config_dir=source_config_dir,
                        work_dir=work_root,
                        score_start=inner_score_start,
                        score_end=inner_score_end,
                    )
                    pending[request.run_key.digest] = request
                    per_candidate_requests.append(request)
                new_requests.setdefault(strategy_name, {})[
                    candidate.candidate_hash
                ] = per_candidate_requests
        if not pending:
            return
        batch_receipts, batch_verified, batch_ineligibilities = _run_batch(
            runner, output_dir, tuple(pending.values())
        )
        receipts.extend(batch_receipts)
        for strategy_name, by_hash in new_requests.items():
            requests_by_hash[strategy_name].update(
                {digest: tuple(reqs) for digest, reqs in by_hash.items()}
            )
        verified_by_digest.update(batch_verified)
        fold_ineligibilities.update(
            {item.triggering_run_digest: item for item in batch_ineligibilities}
        )

    def _inner_evidence(
        strategy: StrategyConfig, candidate: ParameterCandidate
    ) -> InnerValidationEvidence | None:
        # Aggregates only across this candidate's own non-overlapping
        # inner-OOS windows (never inner-training portions, never another
        # outer fold's own inner history, never another strategy's own
        # evidence) -- the identical sum-net-profit/round-trips,
        # min-profit-factor, max-drawdown aggregation `run_validation`'s
        # own outer-OOS/holdout aggregation already uses across multiple
        # folds.
        #
        # Task 8: `None` signals this exact candidate is candidate-wide
        # capital-safety terminal -- one or more of its own non-overlapping
        # inner-OOS windows never produced a receipt (`_run_batch` never
        # raises for this; see its own docstring). Callers must never treat
        # a `None` result as ordinary zero-evidence: it means "exclude this
        # candidate from the evaluated pool entirely", never "score it".
        tunable_fields = _tunable_fields_for(strategy.strategy_type)
        baseline_values = _baseline_field_values(strategy, tunable_fields)
        requests = requests_by_hash[strategy.name][candidate.candidate_hash]
        net_profit = Decimal(0)
        round_trips = 0
        profit_factors: list[Decimal] = []
        drawdowns: list[Decimal] = []
        for request in requests:
            verified = verified_by_digest.get(request.run_key.digest)
            if verified is None:
                return None
            window_net_profit, window_round_trips, window_pf, window_dd = _fold_scoped_metrics(
                verified
            )
            net_profit += window_net_profit
            round_trips += window_round_trips
            if window_pf is not None:
                profit_factors.append(window_pf)
            if window_dd is not None:
                drawdowns.append(window_dd)
        profit_factor = min(profit_factors) if len(profit_factors) == len(requests) else None
        max_drawdown_pct = max(drawdowns) if len(drawdowns) == len(requests) else None
        return InnerValidationEvidence(
            candidate=candidate,
            net_profit=net_profit,
            profit_factor=profit_factor,
            max_drawdown_pct=max_drawdown_pct,
            round_trip_count=round_trips,
            distance_to_baseline=_distance_to_baseline(
                strategy.strategy_type, policy, candidate, baseline_values
            ),
        )

    # ---- Wave 1: every strategy's own true baseline, together -- strictly
    # before any strategy's own nonbaseline request is ever built. When the
    # caller (PROJECT.md §79's cross-fold baseline-first scheduler,
    # `_select_candidates_for_all_folds`) already submitted and completed
    # this fold's own baseline wave as part of one combined batch spanning
    # every outer fold, `baseline_requests_by_strategy` carries those
    # already-verified requests instead of resubmitting them here. ----
    baseline_wave = _plan_fold_baseline_wave(strategies, policy)
    baseline_by_strategy = dict(baseline_wave)
    if baseline_requests_by_strategy is None:
        _run_wave({name: (candidate,) for name, candidate in baseline_wave})
    else:
        receipts.extend(baseline_receipts)
        for name, candidate in baseline_wave:
            requests_by_hash[name][candidate.candidate_hash] = tuple(
                baseline_requests_by_strategy[name]
            )
        verified_by_digest.update(baseline_verified_by_digest or {})
    baseline_evidence: dict[str, InnerValidationEvidence | None] = {
        name: _inner_evidence(strategy_by_name[name], candidate)
        for name, candidate in baseline_wave
    }
    # Task 8: a strategy whose own baseline candidate is candidate-wide
    # capital-safety terminal has no candidate this fold could ever select
    # for it (baseline is the mandatory seed every later wave depends on) --
    # omitted from `per_strategy` below entirely, never planned into wave
    # 2/3, never scored. `viable_strategy_names` is every other strategy.
    viable_strategy_names = {
        name for name, evidence in baseline_evidence.items() if evidence is not None
    }

    # PROJECT.md §79 remediation: a real risk-control activation on any of
    # this baseline's own inner-validation requests (never an equity-curve
    # proxy, see `_has_control_activation`) must fail-close the baseline's
    # own classification away from "qualified" (see `_classify_baseline_
    # result`'s own docstring).
    baseline_has_control_activation: dict[str, bool] = {
        name: any(
            _has_control_activation(verified_by_digest[request.run_key.digest])
            for request in requests_by_hash[name][candidate.candidate_hash]
        )
        for name, candidate in baseline_wave
        if name in viable_strategy_names
    }
    classification_by_strategy = {
        name: _classify_baseline_result(
            evidence, policy, has_control_activation=baseline_has_control_activation[name]
        )
        for name, evidence in baseline_evidence.items()
        if evidence is not None
    }

    # ---- Wave 2: each strategy's own chosen second wave, branched only
    # from that same strategy's own baseline classification, submitted
    # together. ----
    second_wave: dict[str, tuple[ParameterCandidate, ...]] = {
        name: _plan_fold_expansion_wave(
            strategy_by_name[name],
            policy,
            baseline_evidence[name],
            has_control_activation=baseline_has_control_activation[name],
        )
        for name in viable_strategy_names
    }
    _run_wave(second_wave)

    # ---- Wave 3: only a "borderline" strategy, only once its own full
    # one-factor pool carries real inner evidence (from waves one and two
    # together), plans and runs the genuine evidence-driven interaction
    # grid. ----
    one_factor_evidence_by_strategy: dict[str, dict[str, InnerValidationEvidence]] = {}
    third_wave: dict[str, tuple[ParameterCandidate, ...]] = {}
    for name in viable_strategy_names:
        strategy = strategy_by_name[name]
        if classification_by_strategy.get(name) != "borderline":
            continue
        one_factor_candidates = build_one_factor_candidates(strategy, policy)
        # Task 8: a terminal one-factor candidate is excluded from the
        # interaction-wave's own evidence pool (never scored, never
        # ranked) -- the baseline candidate is always present and non-None
        # here (guaranteed by `viable_strategy_names`), so this mapping is
        # never empty even when some other one-factor candidate is
        # terminal.
        evidence_by_hash = {
            candidate.candidate_hash: evidence
            for candidate in one_factor_candidates
            if (evidence := _inner_evidence(strategy, candidate)) is not None
        }
        one_factor_evidence_by_strategy[name] = evidence_by_hash
        interaction_candidates = _plan_fold_interaction_wave(strategy, policy, evidence_by_hash)
        if interaction_candidates:
            third_wave[name] = interaction_candidates
    if third_wave:
        _run_wave(third_wave)

    # ---- Assemble each strategy's own final evaluated pool and select the
    # best-ranked candidate from it alone. ----
    per_strategy: dict[
        str,
        tuple[
            tuple[ParameterCandidate, ...],
            ParameterCandidate,
            bool,
            tuple[Mapping[str, object], ...],
            dict[str, ValidationRunRequest],
        ],
    ] = {}
    for name in viable_strategy_names:
        strategy = strategy_by_name[name]
        candidate_by_hash: dict[str, ParameterCandidate] = {}
        evidence_by_hash: dict[str, InnerValidationEvidence] = {}

        # Task 8: baseline is guaranteed non-None here (that is exactly what
        # `viable_strategy_names` means); every non-baseline candidate below
        # is recorded only when it has real evidence -- a terminal candidate
        # is simply never added to `candidate_by_hash`/`evidence_by_hash`,
        # so it can never be ranked, selected, or contribute a metric.
        _record_candidate_evidence(
            candidate_by_hash, evidence_by_hash, baseline_by_strategy[name], baseline_evidence[name]
        )
        for candidate in second_wave[name]:
            evidence = _inner_evidence(strategy, candidate)
            if evidence is None:
                continue
            _record_candidate_evidence(candidate_by_hash, evidence_by_hash, candidate, evidence)
        if name in one_factor_evidence_by_strategy:
            one_factor_evidence = one_factor_evidence_by_strategy[name]
            for candidate in build_one_factor_candidates(strategy, policy):
                evidence = one_factor_evidence.get(candidate.candidate_hash)
                if evidence is None:
                    continue
                _record_candidate_evidence(candidate_by_hash, evidence_by_hash, candidate, evidence)
        for candidate in third_wave.get(name, ()):
            evidence = _inner_evidence(strategy, candidate)
            if evidence is None:
                continue
            _record_candidate_evidence(candidate_by_hash, evidence_by_hash, candidate, evidence)

        ordered_candidates = tuple(
            sorted(candidate_by_hash.values(), key=lambda c: c.candidate_hash)
        )
        canonical_evidences = [
            InnerValidationEvidence.model_validate(
                _exact_model_fields(evidence_by_hash[digest], InnerValidationEvidence)
            )
            for digest in candidate_by_hash
        ]
        selected_evidence = min(canonical_evidences, key=_evidence_sort_key)
        # A "profitable neighborhood" (design doc, "Fast-track execution
        # strategy": "a profitable neighborhood requires the selected
        # candidate plus an evaluated profitable candidate differing in
        # exactly one field by one adjacent configured step; distant
        # candidates never qualify", Phase 9 Packet B v6c remediation) --
        # at least one *other* candidate in this one fold's own evaluated
        # inner-validation pool (never outer-OOS/holdout data, never
        # another fold's own pool, never another strategy's own pool) is
        # both profitable and an exact one-field/one-configured-step
        # neighbor of the selected candidate itself.
        selected_values = dict(selected_evidence.candidate.parameter_values)
        has_profitable_neighborhood = any(
            evidence.net_profit > 0
            and is_adjacent_grid_neighbor(
                strategy.strategy_type,
                policy,
                selected_values,
                dict(evidence.candidate.parameter_values),
            )
            for evidence in canonical_evidences
            if evidence.candidate.candidate_hash != selected_evidence.candidate.candidate_hash
        )

        fold_trace = tuple(
            {
                "candidate_hash": evidence.candidate.candidate_hash,
                "parameter_values": [list(pair) for pair in evidence.candidate.parameter_values],
                "net_profit": str(evidence.net_profit),
                "profit_factor": (
                    str(evidence.profit_factor) if evidence.profit_factor is not None else None
                ),
                "max_drawdown_pct": (
                    str(evidence.max_drawdown_pct)
                    if evidence.max_drawdown_pct is not None
                    else None
                ),
                "round_trip_count": evidence.round_trip_count,
                "distance_to_baseline": str(evidence.distance_to_baseline),
                "inner_run_key_digests": sorted(
                    request.run_key.digest
                    for request in requests_by_hash[name][evidence.candidate.candidate_hash]
                ),
            }
            for evidence in sorted(canonical_evidences, key=lambda e: e.candidate.candidate_hash)
        )

        per_strategy[name] = (
            ordered_candidates,
            selected_evidence.candidate,
            has_profitable_neighborhood,
            fold_trace,
            {
                request.run_key.digest: request
                for requests in requests_by_hash[name].values()
                for request in requests
            },
        )

    # Task 8 P1-2 remediation: every request this fold's own waves ever
    # submitted, success or terminal -- the "already-materialized submitted
    # ValidationRunKey" authority `write_phase9_reports` now requires to
    # authenticate any ineligibility discovered here (never trusted from the
    # ineligibility record's own say-so alone). Flattened across every
    # strategy (viable or candidate-wide terminal) and every candidate, so a
    # terminal strategy's own baseline request -- dropped from `per_strategy`
    # entirely above -- is still present here.
    all_run_keys_by_digest: dict[str, ValidationRunKey] = {
        request.run_key.digest: request.run_key
        for by_hash in requests_by_hash.values()
        for requests in by_hash.values()
        for request in requests
    }

    return (
        per_strategy,
        tuple(receipts),
        tuple(sorted(fold_ineligibilities.values(), key=lambda i: i.triggering_run_digest)),
        all_run_keys_by_digest,
    )


def _plan_fold_baseline_requests(
    fold: ValidationFold,
    strategies: Sequence[StrategyConfig],
    policy: ValidationConfig,
    *,
    base_backtest_config: BacktestConfig,
    dataset_manifest: DatasetManifest,
    policy_sha256: str,
    manifest_sha256: str,
    source_config_dir: Path,
    work_root: Path,
) -> dict[str, tuple[ValidationRunRequest, ...]]:
    """Builds (never submits) this one outer fold's own baseline-wave
    requests -- every configured strategy's own true baseline candidate,
    across every one of this fold's own nested inner folds -- the exact
    same per-candidate, per-inner-fold `_build_request` shape `_select_
    candidates_for_fold`'s own wave-1 `_run_wave` call builds. Used by
    `_select_candidates_for_all_folds` (PROJECT.md §79 cross-fold
    baseline-first ordering) to construct every outer-fold x strategy
    baseline request before any of them are submitted, so every outer
    fold's own baseline wave can be combined into one shared batch."""
    strategy_by_name = {strategy.name: strategy for strategy in strategies}
    inner_folds = _plan_inner_folds(fold, policy)
    if not inner_folds:
        raise RunValidationInputError(
            f"outer fold {fold.index}: training window "
            f"[{fold.train_start.isoformat()}, {fold.train_end.isoformat()}) cannot support "
            "even one nested inner walk-forward split under the configured fold_months cadence "
            "-- failing closed rather than falling back to a whole-window fit"
        )
    baseline_wave = _plan_fold_baseline_wave(strategies, policy)
    return {
        name: tuple(
            _build_request(
                strategy_name=name,
                candidate=candidate,
                fold=fold,
                run_stage="inner_validation",
                window_start=inner_anchor,
                window_end=inner_score_end,
                cost_multiplier=1,
                base_backtest_config=base_backtest_config,
                strategy_config=strategy_by_name[name],
                dataset_manifest=dataset_manifest,
                policy_sha256=policy_sha256,
                manifest_sha256=manifest_sha256,
                source_config_dir=source_config_dir,
                work_dir=work_root,
                score_start=inner_score_start,
                score_end=inner_score_end,
            )
            for inner_anchor, inner_score_start, inner_score_end in inner_folds
        )
        for name, candidate in baseline_wave
    }


def _select_candidates_for_all_folds(
    strategies: Sequence[StrategyConfig],
    policy: ValidationConfig,
    outer_folds: Sequence[ValidationFold],
    *,
    base_backtest_config: BacktestConfig,
    dataset_manifest: DatasetManifest,
    policy_sha256: str,
    manifest_sha256: str,
    source_config_dir: Path,
    work_root: Path,
    runner: ValidationRunner,
    output_dir: Path,
) -> tuple[
    dict[
        int,
        dict[
            str,
            tuple[
                tuple[ParameterCandidate, ...],
                ParameterCandidate,
                bool,
                tuple[Mapping[str, object], ...],
                dict[str, ValidationRunRequest],
            ],
        ],
    ],
    tuple[ValidationRunReceipt, ...],
    tuple[ValidationCandidateIneligibility, ...],
    dict[str, ValidationRunKey],
]:
    """PROJECT.md §79 baseline-first cross-fold scheduler: every outer
    fold's own baseline wave, across every configured strategy, is
    constructed and submitted together as *one* combined batch -- so every
    outer-fold x strategy baseline request completes before any fold's own
    nonbaseline (wave 2/3) request is ever built, for any fold (never only
    within one fold at a time, the way looping `_select_candidates_for_fold`
    to completion one whole fold at a time would). Each fold's own wave 2/3
    then runs independently (`_select_candidates_for_fold`, seeded with this
    fold's own already-completed baseline slice), preserving the identical
    per-fold evidence isolation and per-fold winner selection `_select_
    candidates_for_fold` alone already guarantees -- this function only
    changes *when* each fold's own baseline wave is submitted, never which
    evidence feeds which fold's own selection.

    Returns `(fold_results, receipts, ineligibilities, run_keys_by_digest)`:
    `fold_results` maps each `fold.index` to that fold's own `_select_
    candidates_for_fold`-shaped `per_strategy` mapping (Task 8: a strategy
    whose baseline is candidate-wide capital-safety terminal is omitted from
    *every* fold's own `per_strategy`, since the shared baseline batch below
    means a terminal baseline is discovered/known identically across every
    fold); `receipts` is every `ValidationRunReceipt` produced across every
    outer fold, combined baseline batch first, in submission order;
    `ineligibilities` is every unique candidate-wide terminal
    disqualification known after this call, from the combined baseline
    batch and every fold's own later waves; `run_keys_by_digest` is every
    `ValidationRunKey` ever submitted across every fold (the combined
    baseline batch plus every fold's own `_select_candidates_for_fold`-own
    `run_keys_by_digest`), keyed by its own digest -- success or
    candidate-wide terminal, the same already-materialized submitted
    `ValidationRunKey` authority `write_phase9_reports` requires to
    authenticate any ineligibility discovered anywhere in this call, never
    trusted from the ineligibility record's own say-so alone."""
    baseline_requests_by_fold: dict[int, dict[str, tuple[ValidationRunRequest, ...]]] = {}
    all_baseline_requests: dict[str, ValidationRunRequest] = {}
    for fold in outer_folds:
        fold_baseline_requests = _plan_fold_baseline_requests(
            fold,
            strategies,
            policy,
            base_backtest_config=base_backtest_config,
            dataset_manifest=dataset_manifest,
            policy_sha256=policy_sha256,
            manifest_sha256=manifest_sha256,
            source_config_dir=source_config_dir,
            work_root=work_root,
        )
        baseline_requests_by_fold[fold.index] = fold_baseline_requests
        for requests in fold_baseline_requests.values():
            for request in requests:
                all_baseline_requests[request.run_key.digest] = request

    baseline_receipts, baseline_verified_by_digest, baseline_ineligibilities = _run_batch(
        runner, output_dir, tuple(all_baseline_requests.values())
    )

    fold_results: dict[int, dict[str, tuple[object, ...]]] = {}
    # Each fold's own returned `fold_receipts` below already carries that
    # fold's own share of `baseline_receipts` (passed in as `baseline_
    # receipts=fold_baseline_receipts`, re-added by `_select_candidates_
    # for_fold` itself) -- `receipts` starts empty here so that share is
    # counted exactly once, never once here and once per fold.
    receipts: list[ValidationRunReceipt] = []
    all_ineligibilities: dict[str, ValidationCandidateIneligibility] = {
        item.triggering_run_digest: item for item in baseline_ineligibilities
    }
    all_run_keys_by_digest: dict[str, ValidationRunKey] = {
        request.run_key.digest: request.run_key for request in all_baseline_requests.values()
    }
    for fold in outer_folds:
        fold_baseline_requests = baseline_requests_by_fold[fold.index]
        fold_baseline_digests = {
            request.run_key.digest
            for requests in fold_baseline_requests.values()
            for request in requests
        }
        fold_baseline_receipts = tuple(
            receipt
            for receipt in baseline_receipts
            if receipt.run_key.digest in fold_baseline_digests
        )
        (
            per_strategy,
            fold_receipts,
            fold_ineligibilities,
            fold_run_keys_by_digest,
        ) = _select_candidates_for_fold(
            strategies,
            policy,
            fold,
            base_backtest_config=base_backtest_config,
            dataset_manifest=dataset_manifest,
            policy_sha256=policy_sha256,
            manifest_sha256=manifest_sha256,
            source_config_dir=source_config_dir,
            work_root=work_root,
            runner=runner,
            output_dir=output_dir,
            baseline_requests_by_strategy=fold_baseline_requests,
            baseline_verified_by_digest=baseline_verified_by_digest,
            baseline_receipts=fold_baseline_receipts,
            baseline_ineligibilities=baseline_ineligibilities,
        )
        fold_results[fold.index] = per_strategy
        receipts.extend(fold_receipts)
        all_ineligibilities.update(
            {item.triggering_run_digest: item for item in fold_ineligibilities}
        )
        all_run_keys_by_digest.update(fold_run_keys_by_digest)

    return (
        fold_results,
        tuple(receipts),
        tuple(sorted(all_ineligibilities.values(), key=lambda i: i.triggering_run_digest)),
        all_run_keys_by_digest,
    )


def _select_candidate_for_one_fold(
    strategy: StrategyConfig,
    policy: ValidationConfig,
    fold: ValidationFold,
    *,
    base_backtest_config: BacktestConfig,
    dataset_manifest: DatasetManifest,
    policy_sha256: str,
    manifest_sha256: str,
    source_config_dir: Path,
    work_root: Path,
    runner: ValidationRunner,
    output_dir: Path,
) -> tuple[
    tuple[ParameterCandidate, ...],
    ParameterCandidate,
    tuple[ValidationRunReceipt, ...],
    bool,
    tuple[Mapping[str, object], ...],
    dict[str, ValidationRunRequest],
]:
    """Thin single-strategy compatibility wrapper over the real production
    `_select_candidates_for_fold` baseline-first cross-strategy scheduler
    (PROJECT.md §79) -- delegates to it with a single-element `strategies`
    tuple, so its own returned `receipts` are naturally scoped to only this
    one strategy's own waves (no other strategy's own request is ever mixed
    into the same batch when only one strategy is planned). Kept for
    callers/tests that select exactly one strategy's own winner for exactly
    one outer fold. Raises `RunValidationInputError` when this strategy's
    own baseline candidate is candidate-wide capital-safety terminal for
    this fold (no candidate to return) -- this thin test-only wrapper never
    performs the multi-strategy continuation `run_validation` itself does."""
    per_strategy, receipts, _ineligibilities, _run_keys_by_digest = _select_candidates_for_fold(
        (strategy,),
        policy,
        fold,
        base_backtest_config=base_backtest_config,
        dataset_manifest=dataset_manifest,
        policy_sha256=policy_sha256,
        manifest_sha256=manifest_sha256,
        source_config_dir=source_config_dir,
        work_root=work_root,
        runner=runner,
        output_dir=output_dir,
    )
    if strategy.name not in per_strategy:
        raise RunValidationInputError(
            f"strategy {strategy.name!r}: baseline candidate is candidate-wide capital-safety "
            f"terminal for fold {fold.index} -- no candidate remains to select"
        )
    (
        candidate_pool,
        selected_candidate,
        has_profitable_neighborhood,
        fold_trace,
        requests_by_digest,
    ) = per_strategy[strategy.name]
    return (
        candidate_pool,
        selected_candidate,
        receipts,
        has_profitable_neighborhood,
        fold_trace,
        requests_by_digest,
    )


def _build_strategy_evidence(
    strategy: StrategyConfig,
    policy: ValidationConfig,
    *,
    selected_candidate: ParameterCandidate,
    has_profitable_neighborhood: bool,
    has_hidden_control_activation: bool,
    aggregate: Mapping[tuple[str, int, str], object],
) -> StrategyValidationEvidence:
    """Builds this strategy's own frozen `StrategyValidationEvidence` from
    its already-aggregated outer-OOS/holdout metrics. Phase 9 Packet B v5
    remediation, invariant (D): `has_sufficient_history` reflects genuine
    data-availability only -- a valid-history run that simply produced
    fewer than `policy.minimum_oos_round_trips` completed round trips is
    never conflated with missing history. `classify_strategy`'s own
    separate `outer_oos_round_trip_count_below_minimum` predicate already
    covers a low trade count on its own, from `outer_oos_round_trip_count`
    below; this function must never also flip `has_sufficient_history` to
    `False` for that same reason, which would incorrectly add
    `insufficient_evidence:required_history_unavailable` alongside it.

    The `_3x`-named diagnostic fields below are populated from `policy.
    diagnostic_cost_multipliers[0]` -- never a hardcoded literal `3`
    (Phase 9 Packet B remediation: diagnostics must use the configured
    diagnostic multiplier generically) -- so a policy configuring a
    different diagnostic cost multiplier (e.g. `[5]`) still populates real
    diagnostic evidence here instead of silently missing `aggregate` keys
    that were only ever built at `3`. Diagnostic evidence never influences
    `classify_strategy`'s own eligibility predicates, which never read
    these fields at all."""
    diagnostic_multiplier = policy.diagnostic_cost_multipliers[0]
    return StrategyValidationEvidence(
        strategy_name=strategy.name,
        strategy_type=strategy.strategy_type,
        selected_candidate=selected_candidate,
        has_sufficient_history=True,
        has_profitable_neighborhood=has_profitable_neighborhood,
        has_hidden_control_activation=has_hidden_control_activation,
        minimum_oos_round_trips=policy.minimum_oos_round_trips,
        minimum_profit_factor=policy.minimum_oos_profit_factor,
        maximum_drawdown_pct=policy.maximum_drawdown_pct,
        required_cost_multipliers=tuple(policy.required_cost_multipliers),
        outer_oos_round_trip_count=aggregate[("outer_oos", 1, "round_trips")],
        outer_oos_net_profit_1x=aggregate[("outer_oos", 1, "net_profit")],
        outer_oos_net_profit_2x=(
            aggregate[("outer_oos", 2, "net_profit")]
            if 2 in policy.required_cost_multipliers
            else aggregate[("outer_oos", 1, "net_profit")]
        ),
        outer_oos_profit_factor_1x=aggregate[("outer_oos", 1, "profit_factor")],
        outer_oos_profit_factor_2x=(
            aggregate[("outer_oos", 2, "profit_factor")]
            if 2 in policy.required_cost_multipliers
            else aggregate[("outer_oos", 1, "profit_factor")]
        ),
        outer_oos_max_drawdown_pct=aggregate[("outer_oos", 1, "drawdown")],
        holdout_round_trip_count=aggregate[("holdout", 1, "round_trips")],
        holdout_net_profit_1x=aggregate[("holdout", 1, "net_profit")],
        holdout_net_profit_2x=(
            aggregate[("holdout", 2, "net_profit")]
            if 2 in policy.required_cost_multipliers
            else aggregate[("holdout", 1, "net_profit")]
        ),
        holdout_profit_factor_1x=aggregate[("holdout", 1, "profit_factor")],
        holdout_profit_factor_2x=(
            aggregate[("holdout", 2, "profit_factor")]
            if 2 in policy.required_cost_multipliers
            else aggregate[("holdout", 1, "profit_factor")]
        ),
        holdout_max_drawdown_pct=aggregate[("holdout", 1, "drawdown")],
        outer_oos_net_profit_3x=aggregate.get(("outer_oos", diagnostic_multiplier, "net_profit")),
        outer_oos_profit_factor_3x=aggregate.get(
            ("outer_oos", diagnostic_multiplier, "profit_factor")
        ),
        holdout_net_profit_3x=aggregate.get(("holdout", diagnostic_multiplier, "net_profit")),
        holdout_profit_factor_3x=aggregate.get(("holdout", diagnostic_multiplier, "profit_factor")),
    )


def _aggregate_over_folds(
    *,
    target_folds: tuple[ValidationFold, ...],
    cost_multipliers: tuple[int, ...],
    requests: Mapping[tuple[int, int], ValidationRunRequest],
    verified: Mapping[str, VerifiedBacktestArtifacts],
) -> dict[tuple[int, str], object]:
    aggregate: dict[tuple[int, str], object] = {}
    for cost_multiplier in cost_multipliers:
        net_profit = Decimal(0)
        round_trips = 0
        profit_factors: list[Decimal] = []
        drawdowns: list[Decimal] = []
        for fold in target_folds:
            request = requests[(cost_multiplier, fold.index)]
            fold_net_profit, fold_round_trips, fold_pf, fold_dd = _fold_scoped_metrics(
                verified[request.run_key.digest]
            )
            net_profit += fold_net_profit
            round_trips += fold_round_trips
            if fold_pf is not None:
                profit_factors.append(fold_pf)
            if fold_dd is not None:
                drawdowns.append(fold_dd)
        aggregate[(cost_multiplier, "net_profit")] = net_profit
        aggregate[(cost_multiplier, "round_trips")] = round_trips
        aggregate[(cost_multiplier, "profit_factor")] = (
            min(profit_factors) if len(profit_factors) == len(target_folds) else None
        )
        aggregate[(cost_multiplier, "drawdown")] = (
            max(drawdowns) if len(drawdowns) == len(target_folds) else None
        )
    return aggregate


def _aggregate_holdout_summaries(
    *,
    target_folds: tuple[ValidationFold, ...],
    cost_multipliers: tuple[int, ...],
    requests: Mapping[tuple[int, int], ValidationRunRequest],
    summaries: Mapping[str, Mapping[str, object]],
) -> dict[tuple[int, str], object]:
    aggregate: dict[tuple[int, str], object] = {}
    for cost_multiplier in cost_multipliers:
        selected = [
            summaries[requests[(cost_multiplier, fold.index)].run_key.digest]
            for fold in target_folds
        ]
        aggregate[(cost_multiplier, "net_profit")] = sum(
            (summary["net_profit"] for summary in selected), Decimal(0)
        )
        aggregate[(cost_multiplier, "round_trips")] = sum(
            summary["round_trip_count"] for summary in selected
        )
        profit_factors = [summary["profit_factor"] for summary in selected]
        aggregate[(cost_multiplier, "profit_factor")] = (
            min(profit_factors) if all(value is not None for value in profit_factors) else None
        )
        drawdowns = [summary["max_drawdown_pct"] for summary in selected]
        aggregate[(cost_multiplier, "drawdown")] = (
            max(drawdowns) if all(value is not None for value in drawdowns) else None
        )
    return aggregate


def _aggregate_payload(
    *, cost_multipliers: tuple[int, ...], aggregate: Mapping[tuple[int, str], object]
) -> dict[str, dict[str, object]]:
    """A canonical, JSON-serializable rendering of one label's own
    `_aggregate_over_folds` output, keyed by `str(cost_multiplier)` (Phase 9
    Packet B remediation: durable diagnostic evidence, generic over every
    configured cost multiplier -- never only a hardcoded required/diagnostic
    subset)."""
    return {
        str(cost_multiplier): {
            "net_profit": str(aggregate[(cost_multiplier, "net_profit")]),
            "round_trip_count": aggregate[(cost_multiplier, "round_trips")],
            "profit_factor": (
                str(pf)
                if (pf := aggregate[(cost_multiplier, "profit_factor")]) is not None
                else None
            ),
            "max_drawdown_pct": (
                str(dd) if (dd := aggregate[(cost_multiplier, "drawdown")]) is not None else None
            ),
        }
        for cost_multiplier in cost_multipliers
    }


def run_validation(
    *,
    validation_config_path: Path,
    dataset_manifest_path: Path,
    runtime_config_dir: Path,
    backtest_config_path: Path,
    output_dir: Path,
) -> Path:
    policy = _load_validation_config(validation_config_path)
    manifest = _load_dataset_manifest(dataset_manifest_path)
    base_backtest_config = _load_backtest_config(backtest_config_path)
    # Fail fast on an invalid runtime_config_dir before any fold/candidate
    # work -- the returned provenance is deliberately discarded: Phase 9
    # Packet B v6c remediation derives each request's own identity-bound
    # BacktestRunProvenance fresh from its own generated per-candidate
    # runtime_dir (see _build_request's docstring), never this single
    # shared outer-directory snapshot.
    source_provenance = _load_provenance(runtime_config_dir)
    strategies = sorted(source_provenance.strategy_configs, key=lambda c: c.name)

    policy_sha256 = _policy_sha256(policy)
    manifest_sha256 = _manifest_sha256(manifest)

    try:
        folds = plan_walk_forward_folds(manifest, policy)
    except InsufficientHistoryError as exc:
        raise RunValidationInputError(
            f"dataset cannot support the configured policy: {exc}"
        ) from exc
    outer_folds = tuple(f for f in folds if f.kind == "outer_oos")
    holdout_folds = tuple(f for f in folds if f.kind == "final_holdout")
    engine_version = _engine_version()
    cost_multipliers = tuple(policy.required_cost_multipliers) + tuple(
        policy.diagnostic_cost_multipliers
    )
    preflight_identities = _known_preflight_identities(
        runtime_config_dir=runtime_config_dir,
        provenance=source_provenance,
        strategies=strategies,
        base_backtest_config=base_backtest_config,
        cost_multipliers=cost_multipliers,
    )
    _preflight_existing_holdout_seal(
        manifest_sha256=manifest_sha256,
        policy_sha256=policy_sha256,
        policy=policy,
        folds=folds,
        engine_version=engine_version,
        preflight_identities=preflight_identities,
    )

    worker_count = (
        policy.worker_count if policy.worker_count is not None else (_default_worker_count())
    )
    work_root = Path(tempfile.mkdtemp(prefix="phase9-validation-work-"))
    # Phase 9 Packet B v6c remediation: snapshot every already-verified
    # dataset source file exactly once, before any fold-scoped slice is
    # ever cut from it -- see _snapshot_dataset_source_files's own
    # docstring for the TOCTOU this closes.
    manifest = _snapshot_dataset_source_files(manifest, work_root / "dataset-snapshot")
    runner = ValidationRunner(output_dir / "runs-store", max_workers=worker_count)
    candidates_by_strategy: dict[str, tuple[ParameterCandidate, ...]] = {}
    receipts: list[ValidationRunReceipt] = []
    requests_by_digest: dict[str, ValidationRunRequest] = {}

    # ---- Pass A1: baseline-first cross-strategy inner-validation selection
    # (PROJECT.md §79), outer folds outermost -- every outer fold x
    # strategy's own true baseline candidate is constructed, submitted, and
    # completed together (`_select_candidates_for_all_folds`), across every
    # outer fold, strictly before any fold's own nonbaseline request is
    # ever built; each fold's own second/third wave then runs
    # independently, seeded with that fold's own already-completed baseline
    # slice -- see `_select_candidates_for_all_folds`/`_select_candidates_
    # for_fold` for the complete baseline-first wave schedule. Phase 9
    # Packet B v5 remediation, invariant (A): every outer fold still
    # performs its own independent inner-validation selection over its own
    # training window alone (never summed with any other fold's own
    # training history) -- that fold's own winner, per strategy, drives
    # only that fold's own outer-OOS request in Pass A2 below. The
    # chronologically final outer fold (the largest expanding-window
    # training set, closest to the holdout boundary) freezes the one
    # candidate per strategy used for the protected final-holdout replay.
    # ----
    fold_candidates_by_strategy: dict[str, dict[int, ParameterCandidate]] = {
        strategy.name: {} for strategy in strategies
    }
    fold_has_profitable_neighborhood_by_strategy: dict[str, dict[int, bool]] = {
        strategy.name: {} for strategy in strategies
    }
    fold_traces_by_strategy: dict[str, dict[int, tuple[Mapping[str, object], ...]]] = {
        strategy.name: {} for strategy in strategies
    }
    all_candidates_by_strategy: dict[str, dict[str, ParameterCandidate]] = {
        strategy.name: {} for strategy in strategies
    }
    (
        fold_results_by_index,
        pass_a1_receipts,
        pass_a1_ineligibilities,
        pass_a1_run_keys_by_digest,
    ) = _select_candidates_for_all_folds(
        strategies,
        policy,
        outer_folds,
        base_backtest_config=base_backtest_config,
        dataset_manifest=manifest,
        policy_sha256=policy_sha256,
        manifest_sha256=manifest_sha256,
        source_config_dir=runtime_config_dir,
        work_root=work_root,
        runner=runner,
        output_dir=output_dir,
    )
    receipts.extend(pass_a1_receipts)
    all_ineligibilities: dict[str, ValidationCandidateIneligibility] = {
        item.triggering_run_digest: item for item in pass_a1_ineligibilities
    }
    # Task 8 P1-2 remediation: every request ever submitted by this whole
    # run, success or terminal -- the authenticated "already-materialized
    # submitted ValidationRunKey" `write_phase9_reports` requires for every
    # ineligibility (see `_select_candidates_for_fold`'s own docstring).
    all_run_keys_by_digest: dict[str, ValidationRunKey] = dict(pass_a1_run_keys_by_digest)
    for fold in outer_folds:
        fold_results = fold_results_by_index[fold.index]
        for strategy in strategies:
            # Task 8: a strategy absent from this fold's own per_strategy is
            # candidate-wide capital-safety terminal (its baseline candidate
            # is unsafe) -- no candidate remains for it in any fold; handled
            # below by `terminal_strategy_names` after this loop, never
            # substituted with a fallback candidate here.
            if strategy.name not in fold_results:
                continue
            (
                fold_candidate_pool,
                fold_selected_candidate,
                fold_profitable_neighborhood,
                fold_trace,
                fold_selection_requests,
            ) = fold_results[strategy.name]
            fold_candidates_by_strategy[strategy.name][fold.index] = fold_selected_candidate
            fold_has_profitable_neighborhood_by_strategy[strategy.name][
                fold.index
            ] = fold_profitable_neighborhood
            fold_traces_by_strategy[strategy.name][fold.index] = fold_trace
            requests_by_digest.update(fold_selection_requests)
            for candidate in fold_candidate_pool:
                all_candidates_by_strategy[strategy.name][candidate.candidate_hash] = candidate

    # Task 8: a strategy whose own per-fold winner is missing for at least
    # one outer fold has no candidate this campaign could ever use for its
    # outer-OOS replay or final holdout -- permanently terminal for the
    # remainder of this run (never reselected, never substituted). Every
    # later pass below skips a strategy already in this set, and adds to it
    # when a later pass discovers its own (post-selection, pre- or
    # post-freeze) capital-safety ineligibility.
    terminal_strategy_names: set[str] = {
        strategy.name
        for strategy in strategies
        if len(fold_candidates_by_strategy[strategy.name]) < len(outer_folds)
    }

    # ---- Task 8 P2-1 remediation: late cross-fold leakage purge. A strategy
    # still present above (its own baseline survived every fold) can still
    # carry a *nonbaseline* candidate that only proved capital-safety
    # terminal in one fold's own wave 2/3 -- discovered independently of any
    # other fold's own already-completed evaluation of the identical
    # candidate. An earlier fold's own already-recorded real (now
    # falsified) evidence for that exact candidate must never survive into
    # the campaign catalog, that fold's own selection trace, or the
    # accumulated Pass A1 receipts -- and if that exact candidate was an
    # earlier fold's own selected *winner*, that whole strategy has no
    # viable candidate left and becomes terminal too (never reselected or
    # substituted, matching every other terminal-discovery path in this
    # module). Other candidates for the same strategy, and every other
    # strategy, are entirely unaffected. ----
    nonbaseline_terminal_hashes_by_strategy: dict[str, set[str]] = {}
    for ineligibility in all_ineligibilities.values():
        name = ineligibility.run_key.strategy_name
        if name in terminal_strategy_names:
            continue
        nonbaseline_terminal_hashes_by_strategy.setdefault(name, set()).add(
            ineligibility.candidate_hash
        )
    for name, purged_hashes in nonbaseline_terminal_hashes_by_strategy.items():
        for candidate_hash in purged_hashes:
            all_candidates_by_strategy[name].pop(candidate_hash, None)
        strategy_now_terminal = False
        for fold in outer_folds:
            winner = fold_candidates_by_strategy[name].get(fold.index)
            if winner is not None and winner.candidate_hash in purged_hashes:
                strategy_now_terminal = True
            fold_traces_by_strategy[name][fold.index] = tuple(
                entry
                for entry in fold_traces_by_strategy[name][fold.index]
                if entry["candidate_hash"] not in purged_hashes
            )
        if strategy_now_terminal:
            terminal_strategy_names.add(name)
    if nonbaseline_terminal_hashes_by_strategy:
        purged_scopes = {
            (name, candidate_hash)
            for name, hashes in nonbaseline_terminal_hashes_by_strategy.items()
            for candidate_hash in hashes
        }
        receipts = [
            receipt
            for receipt in receipts
            if (receipt.run_key.strategy_name, receipt.run_key.candidate_hash) not in purged_scopes
        ]
        kept_digests = {receipt.run_key.digest for receipt in receipts}
        requests_by_digest = {
            digest: request
            for digest, request in requests_by_digest.items()
            if digest in kept_digests
        }

    # ---- Pass A2: every strategy's own outer-OOS replay, driven by that
    # same strategy's own per-fold winners from Pass A1 above -- entirely
    # before the final-holdout seal below is ever built or enforced (Phase 9
    # Packet B remediation: do not create/seal anything before dataset
    # verification, fold planning, and every strategy's own inner selection
    # are complete). ----
    per_strategy: dict[str, dict[str, object]] = {}
    selection_trace: list[dict[str, object]] = []
    for strategy in strategies:
        if strategy.name in terminal_strategy_names:
            continue
        fold_candidates = fold_candidates_by_strategy[strategy.name]
        fold_has_profitable_neighborhood = fold_has_profitable_neighborhood_by_strategy[
            strategy.name
        ]
        fold_traces = fold_traces_by_strategy[strategy.name]

        candidates = tuple(
            sorted(
                all_candidates_by_strategy[strategy.name].values(),
                key=lambda c: c.candidate_hash,
            )
        )
        candidates_by_strategy[strategy.name] = candidates

        frozen_fold = outer_folds[-1]
        selected_candidate = fold_candidates[frozen_fold.index]
        has_profitable_neighborhood = fold_has_profitable_neighborhood[frozen_fold.index]

        outer_requests: dict[tuple[int, int], ValidationRunRequest] = {}
        for cost_multiplier in cost_multipliers:
            for fold in outer_folds:
                # Each outer-OOS request is driven by *that same fold's own*
                # inner-validation winner (never a single cross-fold
                # candidate). Every protected outer-OOS request replays from
                # the canonical anchor through this fold's own score_end
                # (full warmup), while score_start/score_end scope only
                # which evidence counts (see _build_request's docstring and
                # design doc, "Walk-forward scoring").
                outer_requests[(cost_multiplier, fold.index)] = _build_request(
                    strategy_name=strategy.name,
                    candidate=fold_candidates[fold.index],
                    fold=fold,
                    run_stage="outer_oos",
                    window_start=policy.canonical_anchor,
                    window_end=fold.score_end,
                    cost_multiplier=cost_multiplier,
                    base_backtest_config=base_backtest_config,
                    strategy_config=strategy,
                    dataset_manifest=manifest,
                    policy_sha256=policy_sha256,
                    manifest_sha256=manifest_sha256,
                    source_config_dir=runtime_config_dir,
                    work_dir=work_root,
                    score_start=fold.score_start,
                    score_end=fold.score_end,
                )
        all_run_keys_by_digest.update(
            {request.run_key.digest: request.run_key for request in outer_requests.values()}
        )
        outer_batch_receipts, outer_verified, outer_ineligibilities = _run_batch(
            runner, output_dir, tuple(outer_requests.values())
        )
        all_ineligibilities.update(
            {item.triggering_run_digest: item for item in outer_ineligibilities}
        )
        # Task 8: pre-freeze -- this strategy's own already-selected
        # per-fold candidate turned out capital-safety ineligible on its
        # full outer-OOS replay. No candidate remains viable for this
        # strategy (a substitute was never outer-OOS-tested); produce a
        # deterministic non-Gate-A terminal outcome for it alone and
        # continue every unrelated strategy.
        if len(outer_batch_receipts) != len(outer_requests):
            terminal_strategy_names.add(strategy.name)
            candidates_by_strategy.pop(strategy.name, None)
            continue
        receipts.extend(outer_batch_receipts)
        requests_by_digest.update(
            (request.run_key.digest, request) for request in outer_requests.values()
        )

        outer_oos_aggregate = _aggregate_over_folds(
            target_folds=outer_folds,
            cost_multipliers=cost_multipliers,
            requests=outer_requests,
            verified=outer_verified,
        )

        # The frozen candidate's own already-materialized outer-OOS request
        # for the frozen fold carries exactly the window-independent
        # runtime/backtest-config content identities the final-holdout seal
        # below needs (Phase 9 Packet B remediation) -- reused verbatim,
        # never independently re-materialized before the seal exists.
        frozen_requests_by_cost = {
            cost_multiplier: outer_requests[(cost_multiplier, frozen_fold.index)]
            for cost_multiplier in cost_multipliers
        }
        any_frozen_request = frozen_requests_by_cost[cost_multipliers[0]]

        per_strategy[strategy.name] = {
            "strategy": strategy,
            "selected_candidate": selected_candidate,
            "has_profitable_neighborhood": has_profitable_neighborhood,
            "outer_requests": outer_requests,
            "outer_verified": outer_verified,
            "outer_oos_aggregate": outer_oos_aggregate,
            "runtime_config_sha256": any_frozen_request.run_key.runtime_config_sha256,
            "provenance_version": any_frozen_request.run_key.provenance_version,
            "backtest_config_sha256_by_cost": {
                cm: req.run_key.backtest_config_sha256
                for cm, req in frozen_requests_by_cost.items()
            },
        }
        selection_trace.append(
            {
                "strategy_name": strategy.name,
                "outer_folds": [
                    {
                        "fold_index": fold.index,
                        "selected_candidate_hash": fold_candidates[fold.index].candidate_hash,
                        "has_profitable_neighborhood": fold_has_profitable_neighborhood[fold.index],
                        "candidates": fold_traces[fold.index],
                    }
                    for fold in outer_folds
                ],
                "frozen_fold_index": frozen_fold.index,
                "selected_finalist_candidate_hash": selected_candidate.candidate_hash,
            }
        )

    # Materialize every exact final-holdout run key without submitting any
    # protected replay.  These worker-owned inputs are required to bind the
    # immutable seal to the complete ValidationRunKey identity, not merely
    # to a looser set of planned window/config hints.
    for strategy in strategies:
        if strategy.name not in per_strategy:
            continue
        info = per_strategy[strategy.name]
        selected_candidate = info["selected_candidate"]
        holdout_requests: dict[tuple[int, int], ValidationRunRequest] = {}
        for cost_multiplier in cost_multipliers:
            for fold in holdout_folds:
                holdout_requests[(cost_multiplier, fold.index)] = _build_request(
                    strategy_name=strategy.name,
                    candidate=selected_candidate,
                    fold=fold,
                    run_stage="final_holdout",
                    window_start=policy.canonical_anchor,
                    window_end=fold.score_end,
                    cost_multiplier=cost_multiplier,
                    base_backtest_config=base_backtest_config,
                    strategy_config=strategy,
                    dataset_manifest=manifest,
                    policy_sha256=policy_sha256,
                    manifest_sha256=manifest_sha256,
                    source_config_dir=runtime_config_dir,
                    work_dir=work_root,
                    score_start=fold.score_start,
                    score_end=fold.score_end,
                )
        info["holdout_requests"] = holdout_requests
        all_run_keys_by_digest.update(
            {request.run_key.digest: request.run_key for request in holdout_requests.values()}
        )

    # ---- Final-holdout seal checkpoint: created/enforced only now, after
    # every strategy's own inner selection and outer-OOS replay above is
    # complete, and strictly before this process ever constructs its first
    # run_stage="final_holdout" request (Phase 9 Packet B remediation:
    # durable content-addressed final-holdout seal).
    #
    # Task 8 P1-3 remediation: if every configured strategy has already
    # become candidate-wide capital-safety terminal before this checkpoint
    # (`per_strategy` empty), never create/enforce a holdout seal at all --
    # an immutable *empty* seal would permanently occupy this exact dataset
    # identity's own one-time registry slot (`_seal_registry_path`, keyed
    # only by `dataset_manifest_sha256`), forever refusing a later
    # remediated run's own genuine non-empty seal for the identical dataset
    # (`_enforce_and_seal_holdout_plan_locked` only ever accepts an exact
    # byte-identical resubmission of an already-sealed plan). Pass B below
    # is unreachable anyway when `per_strategy` is empty (its own loop
    # already skips every strategy absent from `per_strategy`), so skipping
    # the seal checkpoint here changes no downstream Pass B behavior --
    # `seal_sha256` is simply `None`, matching `write_phase9_reports`'s own
    # "holdout_seal_sha256 is not required when selection_trace is empty"
    # contract for this fully-terminal, non-Gate-A outcome. ----
    if per_strategy:
        seal_payload = _build_holdout_seal_payload(
            policy=policy,
            policy_sha256=policy_sha256,
            manifest_sha256=manifest_sha256,
            folds=folds,
            engine_version=engine_version,
            preflight_identities=preflight_identities,
            strategy_seal_inputs={
                name: {
                    "candidate": info["selected_candidate"],
                    "runtime_config_sha256": info["runtime_config_sha256"],
                    "provenance_version": info["provenance_version"],
                    "backtest_config_sha256_by_cost": info["backtest_config_sha256_by_cost"],
                    "holdout_requests": info["holdout_requests"],
                }
                for name, info in per_strategy.items()
            },
        )
        _enforce_and_seal_holdout_plan(seal_payload)
        seal_sha256 = hashlib.sha256(_canonical_json_bytes(seal_payload)).hexdigest()
    else:
        seal_sha256 = None

    # ---- Pass B: final-holdout replay -- only after the seal above
    # accepted this exact frozen plan. ----
    verdicts = []
    for strategy in strategies:
        if strategy.name not in per_strategy:
            continue
        info = per_strategy[strategy.name]
        selected_candidate = info["selected_candidate"]

        holdout_requests: dict[tuple[int, int], ValidationRunRequest] = info["holdout_requests"]
        holdout_batch_receipts, holdout_summaries, holdout_ineligibilities = _run_or_resume_holdout(
            runner,
            output_dir,
            tuple(holdout_requests.values()),
            manifest_sha256=manifest_sha256,
            seal_sha256=seal_sha256,
        )
        all_ineligibilities.update(
            {item.triggering_run_digest: item for item in holdout_ineligibilities}
        )
        # Task 8: post-freeze -- the already-sealed finalist candidate
        # turned out capital-safety ineligible on its own final-holdout
        # replay. The seal itself is never unsealed, reselected, or
        # substituted (design doc: "After freeze/holdout, never unseal,
        # reselect, or silently substitute"); this strategy alone produces
        # a deterministic non-Gate-A terminal outcome and every unrelated
        # strategy continues.
        if len(holdout_batch_receipts) != len(holdout_requests):
            terminal_strategy_names.add(strategy.name)
            candidates_by_strategy.pop(strategy.name, None)
            continue
        receipts.extend(holdout_batch_receipts)
        requests_by_digest.update(
            (request.run_key.digest, request) for request in holdout_requests.values()
        )

        holdout_aggregate = _aggregate_holdout_summaries(
            target_folds=holdout_folds,
            cost_multipliers=cost_multipliers,
            requests=holdout_requests,
            summaries=holdout_summaries,
        )

        combined_requests: dict[tuple[str, int, int], ValidationRunRequest] = {
            ("outer_oos", cost_multiplier, fold_index): request
            for (cost_multiplier, fold_index), request in info["outer_requests"].items()
        }
        combined_requests.update(
            {
                ("holdout", cost_multiplier, fold_index): request
                for (cost_multiplier, fold_index), request in holdout_requests.items()
            }
        )
        outer_has_hidden_control_activation = _aggregate_has_hidden_control_activation(
            outer_folds=outer_folds,
            holdout_folds=(),
            outer_holdout_requests=combined_requests,
            batch_verified=info["outer_verified"],
            required_cost_multipliers=tuple(policy.required_cost_multipliers),
        )
        holdout_has_hidden_control_activation = any(
            holdout_summaries[holdout_requests[(cost_multiplier, fold.index)].run_key.digest][
                "has_control_activation"
            ]
            for fold in holdout_folds
            for cost_multiplier in policy.required_cost_multipliers
        )
        has_hidden_control_activation = (
            outer_has_hidden_control_activation or holdout_has_hidden_control_activation
        )

        aggregate: dict[tuple[str, int, str], object] = {}
        for cost_multiplier in cost_multipliers:
            for field in ("net_profit", "round_trips", "profit_factor", "drawdown"):
                aggregate[("outer_oos", cost_multiplier, field)] = info["outer_oos_aggregate"][
                    (cost_multiplier, field)
                ]
                aggregate[("holdout", cost_multiplier, field)] = holdout_aggregate[
                    (cost_multiplier, field)
                ]

        evidence = _build_strategy_evidence(
            strategy,
            policy,
            selected_candidate=selected_candidate,
            has_profitable_neighborhood=info["has_profitable_neighborhood"],
            has_hidden_control_activation=has_hidden_control_activation,
            aggregate=aggregate,
        )
        verdict = classify_strategy(evidence)
        verdicts.append(verdict)

        strategy_trace = next(
            entry for entry in selection_trace if entry["strategy_name"] == strategy.name
        )
        strategy_trace["holdout_seal_sha256"] = seal_sha256
        strategy_trace["required_aggregates"] = {
            "outer_oos": _aggregate_payload(
                cost_multipliers=tuple(policy.required_cost_multipliers),
                aggregate=info["outer_oos_aggregate"],
            ),
            "holdout": _aggregate_payload(
                cost_multipliers=tuple(policy.required_cost_multipliers),
                aggregate=holdout_aggregate,
            ),
        }
        strategy_trace["diagnostic_aggregates"] = {
            "outer_oos": _aggregate_payload(
                cost_multipliers=tuple(policy.diagnostic_cost_multipliers),
                aggregate=info["outer_oos_aggregate"],
            ),
            "holdout": _aggregate_payload(
                cost_multipliers=tuple(policy.diagnostic_cost_multipliers),
                aggregate=holdout_aggregate,
            ),
        }
        strategy_trace["verdict"] = {
            "classification": verdict.classification.value,
            "reasons": list(verdict.reasons),
        }

    # Task 8: a candidate-wide capital-safety terminal strategy contributes
    # zero ordinary evidence to the report -- filtered out here regardless
    # of exactly which pass discovered its own terminal condition, so it can
    # never leak a receipt, a candidate, a verdict, or a selection-trace
    # entry into the reviewable evidence set (design doc: "contributes no
    # performance metrics, cannot be ranked, selected, used as fallback, or
    # satisfy/reach Gate A"). Its own dedicated `ValidationCandidateIneligibility`
    # record is the sole evidence of it in the written report.
    final_receipts = tuple(
        receipt
        for receipt in receipts
        if receipt.run_key.strategy_name not in terminal_strategy_names
    )
    final_receipt_digests = {receipt.run_key.digest for receipt in final_receipts}
    final_requests_by_digest = {
        digest: request
        for digest, request in requests_by_digest.items()
        if digest in final_receipt_digests
    }
    final_candidates_by_strategy = {
        name: candidates
        for name, candidates in candidates_by_strategy.items()
        if name not in terminal_strategy_names
    }
    final_verdicts = tuple(
        verdict for verdict in verdicts if verdict.strategy_name not in terminal_strategy_names
    )
    final_selection_trace = tuple(
        entry for entry in selection_trace if entry["strategy_name"] not in terminal_strategy_names
    )
    final_source_strategy_configs = {
        strategy.name: strategy
        for strategy in strategies
        if strategy.name not in terminal_strategy_names
    }
    # Phase 9 P1-1 remediation: every configured strategy's own enabled
    # source configuration, regardless of terminal status -- deliberately
    # never filtered by `terminal_strategy_names` the way
    # `final_source_strategy_configs` is. `write_phase9_reports`' own
    # ineligibility authentication authenticates a disqualified strategy's
    # own evidence.symbol/timeframe against this exact orchestration-
    # supplied roster, which must still carry that strategy's own entry.
    enabled_strategy_configs = {strategy.name: strategy for strategy in strategies}
    # Phase 9 P1 remediation: the exact full anchor-qualified canonical
    # timeframe text for every enabled strategy, built the identical way
    # `ValidationRunner`'s own sidecar verification derives it
    # (`Timeframe.from_config` resolving each strategy's own configured
    # `market_type`, then `runner._timeframe_text`) -- never a same-prefix
    # stand-in this call's own orchestration never actually resolved.
    symbol_market_types = {
        symbol.symbol: symbol.market_type for symbol in source_provenance.settings.symbols
    }
    enabled_strategy_timeframes: dict[str, str] = {}
    for strategy in strategies:
        market_type = symbol_market_types.get(strategy.symbol)
        if market_type is None:
            raise RunValidationInputError(
                f"strategy {strategy.name!r} trades {strategy.symbol!r}, which has no "
                "market_type entry in the runtime config's own settings.yaml symbols list"
            )
        enabled_strategy_timeframes[strategy.name] = _timeframe_text(
            Timeframe.from_config(strategy.timeframe, market_type)
        )

    write_phase9_reports(
        output_dir,
        validation_config=policy,
        dataset_manifest=manifest,
        folds=folds,
        candidates_by_strategy=final_candidates_by_strategy,
        receipts=final_receipts,
        verdicts=final_verdicts,
        selection_trace=final_selection_trace,
        requests_by_digest=final_requests_by_digest,
        source_strategy_configs=final_source_strategy_configs,
        holdout_seal_sha256=seal_sha256,
        ineligibilities=tuple(
            sorted(all_ineligibilities.values(), key=lambda item: item.triggering_run_digest)
        ),
        submitted_run_keys_by_digest=all_run_keys_by_digest,
        enabled_strategy_configs=enabled_strategy_configs,
        enabled_strategy_timeframes=enabled_strategy_timeframes,
    )
    return output_dir


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="run_validation.py",
        description="Run local Phase 9 walk-forward validation and write its canonical evidence "
        "set.",
    )
    parser.add_argument("--validation-config", required=True)
    parser.add_argument("--dataset-manifest", required=True)
    parser.add_argument("--runtime-config-dir", required=True)
    parser.add_argument("--backtest-config", required=True)
    parser.add_argument("--output", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        validation_config_path = _require_local_file(
            _reject_url_and_resolve(args.validation_config, "--validation-config"),
            "--validation-config",
        )
        dataset_manifest_path = _require_local_file(
            _reject_url_and_resolve(args.dataset_manifest, "--dataset-manifest"),
            "--dataset-manifest",
        )
        runtime_config_dir = _require_local_dir(
            _reject_url_and_resolve(args.runtime_config_dir, "--runtime-config-dir"),
            "--runtime-config-dir",
        )
        backtest_config_path = _require_local_file(
            _reject_url_and_resolve(args.backtest_config, "--backtest-config"), "--backtest-config"
        )
        output_dir = _reject_url_and_resolve(args.output, "--output")

        result_dir = run_validation(
            validation_config_path=validation_config_path,
            dataset_manifest_path=dataset_manifest_path,
            runtime_config_dir=runtime_config_dir,
            backtest_config_path=backtest_config_path,
            output_dir=output_dir,
        )
    except (RunValidationInputError, ArtifactIntegrityError, ValidationRunError) as exc:
        print(f"run_validation refused: {exc}", file=sys.stderr)
        return 1
    print(result_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
