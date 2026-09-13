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
broker SDK, never reads `.env` or a credential of any kind, and never
accepts a paper/live flag.

Its *one* environment read is `_supersession_git_env`, which builds the
environment the read-only local git provenance subprocesses are launched
under: a short, explicitly enumerated allowlist of non-secret launch names
(`_SUPERSESSION_GIT_ENV_ALLOWLIST` -- `PATH`, `COMSPEC`, a temp directory
and the like), re-filtered so no ambient `GIT*` name survives and then
overwritten with constructed hermetic values. No name is chosen at runtime,
`os.environ` is never copied, iterated or splatted, and nothing the CLI
itself does is configurable from the environment. The boundary is enforced
on the parsed syntax by `tests/test_architecture_boundaries.py`.

Every other input is an explicit local flag; a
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
import stat
import subprocess
import sys
import tempfile
import uuid
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path, PurePosixPath
from typing import NamedTuple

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
    _validation_run_key_digest,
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


# ---------------------------------------------------------------------------
# Phase 9 Task 8 Option E: append-only dual-authority final-holdout
# supersession. Bound to Cowork's approval `reports/phase9/task8_option_e_
# cowork_adjudication_approval.json` (sha256 e37a3515dc8c1553ebf5d153b8fa
# 96bfd593616a1c015c944d67ba27e757db9e). Closed-scope, hash-bound recovery
# for the one exact incident BF-1 disclosed (v6/v7/Option D engine
# corrections made while replaying data spanning the sealed final-holdout
# window) -- deliberately separate from every ordinary Pass A1/A2/final-
# holdout code path above: never re-selects a candidate, never mutates the
# original per-dataset seal/marker/completion namespace those functions own,
# and changes nothing about `_preflight_existing_holdout_seal_locked` or any
# other existing behavior. The only field this supersession is ever
# authorized to change, in an otherwise byte-identical sealed plan, is
# `engine_version` (approval condition C-4): sealed
# 346272dab352a0f2b4b03c43418a8f6e227b56a426cfd3653d211e8a37e1be82 ->
# f9f52f498e0ae03f8ec1af8a3f6d31ee6802e52f51c9f6d7cfd631e0dffcd174 exactly;
# every other divergence refuses.
#
# Authority direction, deliberately: the *execution* boundary
# (`authorize_holdout_supersession_execution`, and therefore
# `execute_holdout_supersession` and `main`) never accepts an authority value
# from its caller. It takes paths and one independently supplied expected
# digest, then reads the bound identities below directly out of this module,
# reconstructs the run keys from the real seal itself, and re-authenticates
# them field-by-field against the immutable prepared authority record. The
# lower-level `verify_and_reconstruct_holdout_supersession` still exposes
# `expected_*` parameters so it can be exercised against entirely synthetic
# identities in isolation, but no production path ever supplies them: they
# are always the module constants below. Tests reach a synthetic world by
# replacing those module constants (exactly as they already replace
# `_HOLDOUT_SEAL_REGISTRY_ROOT`), never by passing a trusted mapping in.
# ---------------------------------------------------------------------------

_SUPERSESSION_SEALED_ENGINE_VERSION = (
    "346272dab352a0f2b4b03c43418a8f6e227b56a426cfd3653d211e8a37e1be82"
)
_SUPERSESSION_TARGET_ENGINE_VERSION = (
    "f9f52f498e0ae03f8ec1af8a3f6d31ee6802e52f51c9f6d7cfd631e0dffcd174"
)
_SUPERSESSION_VALIDATION_POLICY_SHA256 = (
    "45b87931708f51f632fce3200ffdd05458c346943e0ba31aa4725b9d57627aa4"
)
_SUPERSESSION_WORKER_COUNT = 14
_SUPERSESSION_DATASET_MANIFEST_SHA256 = (
    "eebfb5cbabc56d6fd9064876915cdb1c9a184755c82c7f48475d1034c5c2f0df"
)
_SUPERSESSION_ORIGINAL_SEAL_PAYLOAD_SHA256 = (
    "2b1c8ee6d478233c2208471374d19f1ea80f30a79e512d9e7e67d9e9f9ff5629"
)
_SUPERSESSION_COWORK_APPROVAL_PATH = (
    "reports/phase9/task8_option_e_cowork_adjudication_approval.json"
)
_SUPERSESSION_COWORK_APPROVAL_SHA256 = (
    "e37a3515dc8c1553ebf5d153b8fa96bfd593616a1c015c944d67ba27e757db9e"
)
_SUPERSESSION_MARK_AUTHORIZATION_PATH = "reports/phase9/task8_option_e_mark_authorization.json"
_SUPERSESSION_APPROVAL_TIME_RUNNER_SHA256 = (
    "cd40b66971ca7897c68d61164dda7ab5ad06a5db8b7dced1f1829d56e19375a0"
)
_SUPERSESSION_APPROVED_RUN_KEY_DIGESTS = frozenset(
    {
        "6eaf38eae88b7662e4486326ad235a520bcf2517b138b61f90798a04aa8e19be",
        "a6539567e1fe7eb8cbfd6d8ffde24b8e85df9e0e7475d264395f37da1788ccc0",
        "a5300136b93c0ea46c60c40c6d64dbac1051b25f8830dcad8c7605524c7d3999",
        "2bb3f6076733f448d59cd171e921f4b6b2ed9fbdf177dd86658f5b2d7289407b",
        "b835a0d6ade9d1bf50784d0929abb2a81fbf53cfe4a7b327688f32e222fcdd12",
        "73267bd451f9f8a9012ca60b9b55674c0c39284753a4c70e2f6b0fbcc13dc187",
        "849a15321b93cdcee008100db33b6327d6e10afc27f122d8829d3333d70a1f1d",
        "e0573c2fd9edcc0395e52eab885a103065e751e7ea2c272db1f4cac580f951a1",
        "56ee00ff640e1f5580c6bb673cdaf71b6bb29c444aeaa4dfb4831faf7d0b6637",
        "d10f7a1e15a1751b0d781bd94704cde34ea1b722e17844d8985cd5b9aff6f3a3",
        "9dc7ffca737fd5b2df99b4ec3feb7fcde461b44d9269dcd98b4d11fbb519e691",
        "acd35f9ea99ec64948129ba17d180eda63e7d697d34691aafe85ee0448cf7fdb",
        "46b1ce6688df4e83c42a4299d87720521db996e9c47539f480a9452cd0df0832",
        "445dd142b751bb04a16fee5b9fe59185d356bbd6ee0b84435fbda83debe6d318",
        "fe8e7c892d69f64e4ef2970c2dd59ab91d4a1aa5e41c0398ca51a05ef6f7a237",
    }
)
"""Every one of the exact 15 sealed final_holdout run_key.digest values
Cowork's approval independently re-derived and bound (`bindings.
bound_run_keys`, `set_equality_with_sealed_plan: "verified_exact"`) -- the
digest of a `ValidationRunKey` already hashes every one of its own fields
(`_validation_run_key_digest`), so membership in this exact set alone pins
strategy/cost/fold/candidate/window/stage/engine identity together; nothing
outside this set, and nothing fewer than this whole set, is ever
reconstructed."""

_SUPERSESSION_MARK_AUTHORIZATION_SHA256 = (
    "4e45f94ad7a4cfc8542bb41110654667c71a01ee6bd70512e525759cb54e4fa1"
)

_SUPERSESSION_REBIND_ARTIFACT_ROOT = _REPO_ROOT
"""The one repository root the Cowork rebind artifact is ever read from --
a module-level constant, never a caller argument, so no call site can point
the execution boundary at an artifact of its own choosing. (The test suite
redirects it to a scratch tree, exactly as it already redirects
`_HOLDOUT_SEAL_REGISTRY_ROOT`.)"""

_SUPERSESSION_REBIND_ARTIFACT_PATH = "reports/phase9/task8_option_e_cowork_rebind_approval.json"
"""The one fixed, append-only, repository-relative path a real Cowork
runner-hash rebind approval may ever live at. Deliberately committed here
*before* that artifact exists: the artifact is pure data, so Cowork can
issue it later without changing `scripts/run_validation.py` again -- which
is what keeps the `runner_sha256` the artifact binds valid at the moment it
is issued. Its absence always refuses."""

_SUPERSESSION_REBIND_TRUST_ROOT_NOTE = (
    "Unavoidable trust root, stated plainly. This runner can only enforce what it can "
    "independently recompute: it hashes the exact on-disk bytes of "
    "reports/phase9/task8_option_e_cowork_rebind_approval.json, read through a fixed lexical "
    "repository-relative path that refuses any symlink or Windows reparse-point component, "
    "compares that digest to an expected value supplied separately by the operator on the "
    "command line (never read from the artifact itself), captures HEAD once and requires the "
    "artifact to be tracked there and byte-for-byte identical to its raw HEAD blob (git "
    "plumbing, never git diff, never an eol/clean filter), and requires its content to bind "
    "this exact runner sha256, an already-existing predecessor implementation commit that is a "
    "strict ancestor of that HEAD and already carries this exact runner and this exact "
    "prepared record byte-identically -- never the commit that contains the artifact itself, "
    "which no file can ever assert -- the pre-preflight authority record's own payload digest, "
    "both dual-authority artifact digests (whose bytes are themselves re-hashed here), the "
    "exact engine/policy/dataset/seal/worker scope, the exact 15 approved sealed run keys, and "
    "one -- and only one -- execution pass. What it cannot verify is the authenticity of the "
    "human/Cowork act behind those bytes: anyone able to both commit that artifact to this "
    "repository and deliver the matching expected digest out of band can authorize one pass. "
    "That pair is the trust root, and it deliberately lives outside this file."
)


_SUPERSESSION_RUNNER_REPO_RELATIVE_PATH = "scripts/run_validation.py"
"""This runner's own one fixed, lexical, repository-relative path -- the
first of the two blobs a rebind's named predecessor implementation commit
must already contain byte-identically."""

_SUPERSESSION_PREPARED_RECORD_REPO_RELATIVE_PATH = (
    "reports/phase9/task8_option_e_supersession_record.json"
)
"""The prepared pre-preflight authority record's own one fixed, lexical,
repository-relative path -- the second of those two blobs."""

_SUPERSESSION_HEAD_COMMIT_PATTERN = re.compile(r"[0-9a-f]{40}")

_SUPERSESSION_GIT_OBJECT_ID_PATTERN = re.compile(r"[0-9a-f]{40,64}")

_SUPERSESSION_RUN_KEY_DIGEST_PATTERN = re.compile(r"[0-9a-f]{64}")

_SUPERSESSION_REGULAR_BLOB_MODES: frozenset[str] = frozenset({"100644", "100755"})
"""The only two git tree modes a hash-bound artifact may ever be read
through. `120000` (a symlink blob whose content is a path) and `160000` (a
gitlink) both redirect the identity somewhere this runner never verified,
and a tree is not a file at all."""

_SUPERSESSION_GIT_TIMEOUT_SECONDS = 60

_SUPERSESSION_GIT_ENV_ALLOWLIST: tuple[str, ...] = (
    "COMSPEC",
    "LD_LIBRARY_PATH",
    "PATH",
    "PATHEXT",
    "SYSTEMDRIVE",
    "SYSTEMROOT",
    "TEMP",
    "TMP",
    "TMPDIR",
    "WINDIR",
)
"""The only ambient environment names a supersession git subprocess ever
inherits -- purely what is needed to find and launch the executable and to
give it a scratch directory. Deliberately contains no git name of any kind,
no `HOME`/`USERPROFILE`/`XDG_CONFIG_HOME` (which would reintroduce global
git configuration by the back door), and nothing else."""

_SUPERSESSION_GIT_FORBIDDEN_ENV_PREFIX = "GIT"
"""No environment name beginning with this prefix is ever passed to a
supersession git subprocess -- `GIT_DIR`, `GIT_WORK_TREE`,
`GIT_COMMON_DIR`, `GIT_OBJECT_DIRECTORY`,
`GIT_ALTERNATE_OBJECT_DIRECTORIES`, `GIT_INDEX_FILE`, `GIT_NAMESPACE`,
`GIT_REPLACE_REF_BASE`, the whole `GIT_CONFIG*` family, and every other
`GIT*` name alike."""

_SUPERSESSION_GIT_HERMETIC_ENV: dict[str, str] = {
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_CONFIG_SYSTEM": os.devnull,
    "GIT_CONFIG_GLOBAL": os.devnull,
    "GIT_TERMINAL_PROMPT": "0",
    "GIT_OPTIONAL_LOCKS": "0",
}
"""The only `GIT*` names a supersession subprocess ever carries, with
*constructed* values that are never read from `os.environ`.

Removing every ambient `GIT_*` name stops the operator choosing which
configuration git reads; it does not stop git reading any. A probe under
the bare allowlist still loaded `C:/Program Files/Git/etc/gitconfig`, and a
system or global configuration file can define `core.alternateRefsCommand`,
a clean/smudge filter, a partial-clone promisor, or an `include.path`
pulling in anything at all -- each of which decides a provenance answer as
completely as the object store does. `GIT_CONFIG_NOSYSTEM` and a null
system/global configuration file therefore make the subprocess hermetic by
construction. `GIT_TERMINAL_PROMPT` and `GIT_OPTIONAL_LOCKS` are the same
posture applied to behaviour rather than configuration: a provenance check
never blocks on a credential prompt and never takes or refreshes a lock in
a repository it is only reading. These are set *after* the ambient
`GIT`-prefixed filter, so an ambient `GIT_CONFIG_GLOBAL` is replaced by the
trusted value rather than merely deleted or inherited."""

_SUPERSESSION_GIT_GLOBAL_ARGS: tuple[str, ...] = (
    "--no-replace-objects",
    "--no-lazy-fetch",
    "-c",
    "protocol.allow=never",
)
"""The global git arguments every supersession invocation carries, before
its subcommand.

`--no-replace-objects` stops a planted `refs/replace/*` entry substituting
one object's content for another's behind a verified object id.
`--no-lazy-fetch` stops a missing object in a partial clone being fetched
from a promisor remote mid-check -- which is the one documented way a
read-only plumbing read could answer a hash-bound identity from the
network, and is therefore where this module's actual network guarantee
comes from, together with the fixed set of local read-only subcommands
`_supersession_git` is ever called with.

`protocol.allow=never` is defence in depth on top of that, and is claimed
as no more than that: it sets the *fallback* policy for protocols that have
no policy of their own, and git resolves a specific `protocol.<name>.allow`
in preference to it, so a configuration reaching git with (say)
`protocol.https.allow=always` set would still permit that one transport.
Passing it as `-c` puts it above any file-based value of the same
fallback key -- which is exactly what a hostile configuration file would
edit -- and the constructed hermetic environment leaves the repository's
own already-confined configuration as the only file git reads at all; it
does not make the denial unconditional, and nothing here depends on it
being unconditional.

An older git that does not understand one of these exits nonzero and every
provenance check refuses fail-closed."""

_SUPERSESSION_GIT_CONFIG_FILE_NAMES: tuple[str, ...] = ("config", "config.worktree")
"""The repository-local configuration files git reads out of a metadata
directory. Both are already confined against redirection as consumed
metadata children; their *contents* are additionally checked for the
directives below."""

_SUPERSESSION_GIT_REFUSED_CONFIG_SECTION_PATTERN = re.compile(r"\[[ \t]*include", re.IGNORECASE)
"""Any `[include]` or `[includeIf "..."]` section header, in any spelling or
case, refuses. An include names a further configuration file by content
alone -- the `GIT_CONFIG_GLOBAL` redirection the constructed environment
already refuses, arriving instead through a file inside the repository. The
named path is never read, resolved, or followed: following it even to
report it would be the redirection itself, so the directive's mere textual
presence refuses. A commented-out `[include` refuses too; over-refusing a
comment is the safe side of this line."""

_SUPERSESSION_GIT_REFUSED_CONFIG_KEY_NAMES: tuple[str, ...] = (
    "alternaterefscommand",
    "alternaterefsprefixes",
    "fsmonitor",
    "gitproxy",
    "packobjectshook",
    "partialclone",
    "promisor",
    "sshcommand",
)
"""Repository-local configuration keys that redirect where objects or refs
come from, or hand git a command to run, matched case-insensitively as
substrings of the raw file. `alternateRefsCommand`/`alternateRefsPrefixes`,
`fsmonitor`, `gitProxy`, `packObjectsHook` and `sshCommand` each name an
external program; `partialClone` and `promisor` mark objects as fetchable
from a remote rather than present locally. None of them belongs in this
project's configuration, and any of them appearing there refuses rather
than being neutralised by a `-c` override the same file could out-rank."""

_SUPERSESSION_GIT_OBJECT_ID_HASHES: dict[int, str] = {40: "sha1", 64: "sha256"}
"""Git's two object-id widths and the hash each is computed with, used to
re-derive an object id from the bytes git returned for it."""

_SUPERSESSION_CONFINEMENT_THREAT_BOUNDARY = (
    "The confinement walk refuses redirections that are *present* when it "
    "runs: a symlink or Windows reparse point at any component of the git "
    "metadata directory, of any metadata child git consumes, or of any "
    "existing path beneath the object store. Each path is judged from one "
    "single non-following observation, so no second, unchecked stat can "
    "disagree with the first. What is deliberately NOT closed is concurrent "
    "replacement by an adversary running as the same user: between the "
    "observation of a directory and the enumeration of that same path, and "
    "again between the completed walk and the git subprocess that consumes "
    "those paths, a same-user process can swap a directory for a junction "
    "and restore it. Closing that window needs handle-based, non-following "
    "directory traversal held across the subprocess (openat/O_NOFOLLOW, or "
    "NtCreateFile with FILE_OPEN_REPARSE_POINT and restrictive sharing), "
    "which portable Python does not expose. The mitigation that does hold "
    "regardless is byte-level: every blob this runner reads is re-hashed "
    "and must reproduce the object id it was requested under, because git "
    "itself does not check that -- a `git cat-file blob <oid>` against a "
    "loose object whose content was replaced returns the replacement "
    "without complaint. A same-user adversary with concurrent write access "
    "to this machine can in any case edit this runner, the record, or the "
    "git executable on PATH, so that adversary is outside the governance "
    "trust model rather than inside a gap this walk could close."
)
"""The explicit trust/threat boundary of the redirection confinement walk --
stated rather than papered over, and referenced by the Phase 9 evidence
package so the residual is adjudicated rather than assumed absent."""

_SUPERSESSION_GIT_DIR_POINTER_PREFIX = "gitdir: "
"""The one prefix a linked worktree's `.git` *file* may use to name its git
metadata directory."""

_SUPERSESSION_GIT_METADATA_DIR_NAME = ".git"
"""The one entry name at a repository root that ever names git metadata --
a directory in a normal checkout, a pointer file in a linked worktree."""

_SUPERSESSION_LINKED_WORKTREE_CONTAINER_NAME = ".worktrees"
"""The one directory a linked worktree of this project may live directly
under: this repository's layout is `<project>/.worktrees/<name>`, so the
expected common metadata root is derived from it purely lexically
(`<project>/.git`) rather than discovered, asked of git, or believed from
the pointer file itself."""

_SUPERSESSION_GIT_WORKTREES_DIR_NAME = "worktrees"
"""The one subdirectory of the common metadata directory that holds linked
worktree metadata -- a pointer target must be a *direct* child of it."""

_SUPERSESSION_GIT_COMMONDIR_FILE_NAME = "commondir"
"""A linked worktree metadata directory's own name for its common metadata
directory -- required, and required to be spelled exactly
`_SUPERSESSION_GIT_CANONICAL_COMMONDIR_LINE`."""

_SUPERSESSION_GIT_CANONICAL_COMMONDIR_LINE = "../.."
"""The *one* raw `commondir` spelling this runner accepts -- the one git
itself writes for a linked worktree, whose metadata directory is always
`<common>/worktrees/<name>`.

Accepting any equivalent spelling means normalising one, and normalising a
`..` before inspecting it is a way past the confinement check rather than
part of it. The raw value `../../redirect/..` collapses lexically to this
repository's own `<project>/.git`, so every per-component redirection check
then runs against a path the `redirect` component has already vanished
from -- while git resolves the original path through the filesystem and
reads whatever `redirect` points at. This project's layout is fixed, so
there is exactly one correct spelling and every other one refuses,
including spellings that name the right directory."""

_SUPERSESSION_GIT_CANONICAL_COMMONDIR_FILE_BYTES: tuple[bytes, ...] = (
    b"../..",
    b"../..\n",
    b"../..\r\n",
)
"""The complete, explicitly enumerated set of raw `commondir` *file
contents* this runner accepts -- compared byte-for-byte before the file is
decoded, split into lines, or whitespace-filtered in any way.

Deciding the canonical form from a parsed line is deciding it from this
module's parser rather than from git's, and the two do not agree. Python's
`str.splitlines()` breaks on `\\v`, `\\f`, `\\x1c`, `\\x1d`, `\\x1e`,
`\\x85`, `U+2028` and `U+2029`; git's `commondir` reader breaks on none of
them, stripping only trailing `\\n`/`\\r`. The raw bytes
`b"../..\\xe2\\x80\\xa8\\n"` therefore decode to `"../..\\u2028\\n"`, whose
`splitlines()` yields `["../..", ""]` -- so a line-based checker sees the
canonical `"../.."` and confines `<project>/.git`, while git resolves
`"../..\\u2028"`, an entirely different directory nothing was ever checked
against. Comparing the undecoded bytes first removes the parser from the
decision: only these three spellings exist, and each means exactly `../..`
under git's own trailing-CR/LF rule as well as this one."""

_SUPERSESSION_POINTER_TRAILING_LINE_END_BYTES = b"\r\n"
"""The only bytes stripped from the end of a git pointer file, matching
git's own loop (`while (len && (buf[len-1] == '\\n' || buf[len-1] ==
'\\r')) buf[--len] = 0;`) exactly. Stripping less would refuse the files
git writes; stripping more -- any whitespace, any Unicode separator --
would accept a pointer whose path git reads differently from this
runner."""

_SUPERSESSION_POINTER_REFUSED_TEXT_CHARS = frozenset("\n\r\v\f\x1c\x1d\x1e\x85\u2028\u2029\x00")
"""Every character whose presence anywhere in a pointer file's remaining
content refuses outright. These are exactly the characters `str.splitlines`
treats as a line break (plus NUL, which truncates a path at the OS
boundary) and that git treats as ordinary path bytes. Refusing rather than
splitting on them is what keeps the two parsers from ever disagreeing: a
pointer file that means one path to git and another to Python has no
answer, so it is given none."""

_SUPERSESSION_GIT_RECIPROCAL_POINTER_FILE_NAME = "gitdir"
"""A linked worktree metadata directory's own back-pointer -- required, and
required to name exactly this repository root's fixed lexical `.git` file,
so the association is proven in both directions rather than asserted by the
worktree alone."""

_SUPERSESSION_GIT_OBJECT_STORE_DIR_NAME = "objects"
"""The one child of a common metadata directory that holds every object a
provenance answer is ever read out of."""

_SUPERSESSION_GIT_OBJECT_INFO_DIR_NAME = "info"
"""The object store's own metadata subdirectory -- where an alternates file
would live if one existed."""

_SUPERSESSION_GIT_REFUSED_ALTERNATES_FILE_NAMES: tuple[str, ...] = (
    "alternates",
    "http-alternates",
)
"""Object-store files whose mere *existence* refuses, whatever they
contain. Each names further object stores by content alone -- exactly the
`GIT_ALTERNATE_OBJECT_DIRECTORIES` redirection the constructed environment
already refuses, arriving instead through a file on disk. A `cat-file`
answered from an alternate is answered from bytes this runner never
confined, so neither file is ever parsed, emptiness-checked, or
compared: it is refused on sight."""

_SUPERSESSION_GIT_CONSUMED_METADATA_CHILD_NAMES: tuple[str, ...] = (
    "HEAD",
    "config",
    "config.worktree",
    "index",
    "info",
    "packed-refs",
    "refs",
    "shallow",
)
"""The metadata children git itself consumes on the way to a provenance
answer, checked -- with every existing path beneath them -- before any git
subprocess is launched. HEAD names the commit; `config`/`config.worktree`
can define filters, replacement refs and alternate-ref commands; `index`
substitutes the staged tree; `info` carries `exclude`/`attributes`;
`packed-refs` and `refs/` resolve every ref. A redirection at any of them
decides the answer just as completely as one inside the object store.
Deliberately excludes `objects` (checked separately and in full by
`_refuse_redirecting_object_store`) and the linked-worktree
`commondir`/`gitdir` pointers (each already checked, read and matched
against this repository's own lexically derived paths)."""

_SUPERSESSION_REDIRECTION_WALK_MAX_DEPTH = 64
"""How far below a confined root the redirection walk will descend before
refusing. A git object store is three levels deep at most
(`objects/info/commit-graphs/<graph>`) and a ref namespace rarely more, so
this is a fail-closed backstop against a pathological tree, never a working
limit -- and it keeps an unfollowed but genuinely deep directory from
turning a confinement check into an unbounded traversal."""

_SUPERSESSION_REDIRECTION_WALK_MAX_ENTRIES = 500_000
"""How many paths one confinement walk will check before refusing. The
refusal is the point: a walk that quietly stopped early would report the
part it did check as clean, which is exactly the answer an attacker who can
plant half a million files would be buying."""

_FILE_ATTRIBUTE_REPARSE_POINT = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)


def _refuse_symlink_or_reparse_component(path: Path) -> os.stat_result | None:
    """Refuses one path component that redirects elsewhere -- a POSIX
    symlink or any Windows reparse point (symlink, junction, mount point).
    A component that does not exist yet is not an error here: absence is
    the caller's own refusal to make, and is reported as `None`.

    Returns the *one* non-following observation the refusal was decided on,
    so a caller that then needs to know whether this path is a directory
    takes that decision from the same observation rather than from a second,
    later `lstat` that could see a different object entirely."""
    try:
        info = path.lstat()
    except (FileNotFoundError, NotADirectoryError):
        return None
    except OSError as exc:
        raise HoldoutSupersessionError(
            f"{path}: could not check this path component for redirection: {exc} -- refusing"
        ) from exc
    if stat.S_ISLNK(info.st_mode):
        raise HoldoutSupersessionError(
            f"{path}: this path component is a symlink -- a hash-bound artifact identity is "
            "never read through a redirection; refusing"
        )
    if getattr(info, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT:
        raise HoldoutSupersessionError(
            f"{path}: this path component is a Windows reparse point (symlink, junction, or "
            "mount point) -- a hash-bound artifact identity is never read through a "
            "redirection; refusing"
        )
    return info


def _refuse_redirection_in_every_component(path: Path) -> None:
    """Refuses a redirection at *any* component of `path`, from its anchor
    down to its own leaf.

    Checking only the leaf is not a containment check: a junction planted at
    `<project>/.git/worktrees` leaves every lexical relationship below it
    intact while sending each read to bytes this runner never confined. A
    path is only inside this repository if every step of the way there is."""
    for component in (*reversed(path.parents), path):
        _refuse_symlink_or_reparse_component(component)


def _refuse_redirection_in_tree(path: Path, *, context: str, what: str) -> None:
    """Refuses a redirection at `path` *or at any existing path beneath it*,
    walking with `lstat` and never following a single link.

    Checking only the named child is not a confinement check either: git
    reads `objects/pack/<name>.pack`, `objects/<fanout>/<rest>` and
    `refs/heads/<branch>` as whole trees, so a junction planted several
    levels down redirects exactly as effectively as one at the root while
    leaving every path above it genuinely local. A path that does not exist
    is not an error here -- absence is the caller's own refusal to make --
    and because nothing is ever followed, the walk stays inside one real
    directory tree.

    The walk is *bounded* in depth and in entry count, and both bounds
    refuse rather than truncate: an unbounded confinement check can be
    pointed at a pathological tree and made to run forever, while a check
    that silently gave up partway through would report the part it did
    reach as clean -- a redirection two entries past the cutoff would then
    be indistinguishable from no redirection at all. It is also iterative
    rather than recursive, so a deep tree refuses as a
    `HoldoutSupersessionError` instead of escaping `main()`'s clean-refusal
    contract as a `RecursionError`.

    Two properties of *how* it walks are part of the refusal, not details:

    * Each path is judged from **one** non-following observation. Deciding
      "not a redirection" from one `lstat` and "this is a directory,
      enumerate it" from a second, later one is a race with a name: a
      directory swapped for a junction between the two satisfies both,
      because a junction reports `S_ISDIR`, and the enumeration then
      follows it. One observation cannot disagree with itself.
    * Enumeration **streams** against the remaining budget. Materialising
      and sorting a whole directory before the counter sees it means the
      very check whose bound exists to refuse an enormous directory has
      already read all of it; entries are pulled one at a time and the walk
      refuses the moment the budget would be exceeded.

    What this cannot close is stated in
    `_SUPERSESSION_CONFINEMENT_THREAT_BOUNDARY`: a same-user process that
    replaces a checked directory concurrently -- between the observation and
    the enumeration, or between this walk and the git subprocess that reads
    the same paths -- is outside what portable Python can defend against,
    and is answered instead by re-hashing every blob against the object id
    it was requested under."""
    pending: list[tuple[Path, int]] = [(path, 0)]
    checked = 0
    while pending:
        current, depth = pending.pop()
        info = _refuse_symlink_or_reparse_component(current)
        checked += 1
        if checked > _SUPERSESSION_REDIRECTION_WALK_MAX_ENTRIES:
            raise HoldoutSupersessionError(
                f"{context}: {what} at {path} holds too many entries to confine (more than "
                f"{_SUPERSESSION_REDIRECTION_WALK_MAX_ENTRIES}) -- the walk refuses rather "
                "than stopping early and reporting the part it reached as clean"
            )
        if info is None or not stat.S_ISDIR(info.st_mode):
            continue
        if depth >= _SUPERSESSION_REDIRECTION_WALK_MAX_DEPTH:
            raise HoldoutSupersessionError(
                f"{context}: {what} at {current} is nested too deep to confine (more than "
                f"{_SUPERSESSION_REDIRECTION_WALK_MAX_DEPTH} levels below {path}) -- refusing"
            )
        try:
            with closing(os.scandir(current)) as entries:
                for entry in entries:
                    if checked + len(pending) >= _SUPERSESSION_REDIRECTION_WALK_MAX_ENTRIES:
                        raise HoldoutSupersessionError(
                            f"{context}: {what} at {path} holds too many entries to confine "
                            f"(more than {_SUPERSESSION_REDIRECTION_WALK_MAX_ENTRIES}) -- the "
                            "walk refuses as soon as the budget is exceeded rather than "
                            "reading the rest of the directory first"
                        )
                    pending.append((Path(entry.path), depth + 1))
        except OSError as exc:
            raise HoldoutSupersessionError(
                f"{context}: could not enumerate {what} {current}: {exc} -- refusing"
            ) from exc


def _refuse_redirecting_git_metadata_children(git_dir: Path, *, context: str) -> None:
    """Refuses a redirection anywhere in the metadata git will read out of
    `git_dir` -- HEAD, the configuration it honours, the index, `info`, and
    the refs it resolves through, each with everything beneath it.

    Pinning the metadata *directory* only fixes which directory answers; it
    says nothing about whether the individual files inside it are this
    repository's. A junction at `HEAD` or at `config` hands the commit --
    or a filter, a replacement ref, an `alternateRefsCommand` -- to bytes
    chosen by whoever planted it, with the pinned directory still lexically
    intact."""
    for name in _SUPERSESSION_GIT_CONSUMED_METADATA_CHILD_NAMES:
        _refuse_redirection_in_tree(git_dir / name, context=context, what="git metadata")
    _refuse_redirecting_git_config(git_dir, context=context)


def _refuse_redirecting_git_config(git_dir: Path, *, context: str) -> None:
    """Refuses a repository-local git configuration that redirects where
    configuration, objects or refs come from -- without ever following it.

    `_supersession_git_env` makes the *system* and *global* configuration
    hermetic, but git still reads the repository's own `config` and
    `config.worktree`, and those files are inside the tree an attacker who
    can plant a junction can also write. An `[include]` or `[includeIf]`
    directive there reintroduces the whole `GIT_CONFIG_GLOBAL` redirection
    through a file; `core.alternateRefsCommand`, `core.fsmonitor`,
    `core.sshCommand`, `core.gitProxy` and `uploadpack.packObjectsHook`
    each hand git a command to run; `extensions.partialClone` and a
    `promisor` remote mark objects as fetchable from the network rather
    than present locally.

    None of it is parsed with git and none of it is followed: an include's
    named path is never read, because reading it -- even to report what it
    said -- would be exactly the redirection being refused. The check is a
    textual one over the raw bytes, so it over-refuses a commented-out
    directive, which is the safe side of the line."""
    for name in _SUPERSESSION_GIT_CONFIG_FILE_NAMES:
        config_file = git_dir / name
        info = _refuse_symlink_or_reparse_component(config_file)
        if info is None or not stat.S_ISREG(info.st_mode):
            continue
        try:
            text = config_file.read_bytes().decode("utf-8", "replace")
        except OSError as exc:
            raise HoldoutSupersessionError(
                f"{context}: unreadable git configuration {config_file}: {exc} -- refusing"
            ) from exc
        if _SUPERSESSION_GIT_REFUSED_CONFIG_SECTION_PATTERN.search(text) is not None:
            raise HoldoutSupersessionError(
                f"{context}: {config_file} carries a git configuration include directive -- an "
                "include names a further configuration file by content alone, so a provenance "
                "answer could be decided by settings this runner never saw; the named path is "
                "never read or followed and the directive's presence refuses"
            )
        lowered = text.lower()
        for key in _SUPERSESSION_GIT_REFUSED_CONFIG_KEY_NAMES:
            if key in lowered:
                raise HoldoutSupersessionError(
                    f"{context}: {config_file} names the redirecting git configuration key "
                    f"{key!r} -- repository-local configuration may not hand git a command to "
                    "run or mark this repository's objects as fetchable from elsewhere; "
                    "refusing"
                )


def _refuse_redirecting_object_store(objects_dir: Path, *, context: str) -> None:
    """Confines the one object store every provenance answer is read out
    of: no redirection at its root or at any existing path beneath it, and
    no alternates file naming further stores.

    Both halves are necessary. A verified object id is only meaningful if
    the bytes behind it came from this repository, and there are two ways
    they may not have: the store's own paths can be redirected (a junction
    at `objects`, at `objects/pack`, or at a single `.pack`/`.idx`/
    multi-pack-index/commit-graph file), or the store can *legitimately*
    delegate to another one through `objects/info/alternates` or its
    `http-alternates` sibling. The first is refused by walking every
    existing path with `lstat`; the second by refusing those two names on
    sight, without ever reading them."""
    _refuse_redirection_in_tree(objects_dir, context=context, what="git object store")
    info_dir = objects_dir / _SUPERSESSION_GIT_OBJECT_INFO_DIR_NAME
    for name in _SUPERSESSION_GIT_REFUSED_ALTERNATES_FILE_NAMES:
        alternates = info_dir / name
        try:
            alternates.lstat()
        except (FileNotFoundError, NotADirectoryError):
            continue
        except OSError as exc:
            raise HoldoutSupersessionError(
                f"{context}: could not check for the object store alternates file "
                f"{alternates}: {exc} -- refusing"
            ) from exc
        raise HoldoutSupersessionError(
            f"{context}: {alternates} exists -- an object store alternates file names further "
            "object stores, so a verified object id could be answered from bytes this runner "
            "never confined; its contents are never consulted and its mere presence refuses"
        )


def _supersession_fixed_repo_path(root: Path, relative_posix: str) -> Path:
    """Joins one *fixed lexical* repository-relative path onto `root`
    without ever resolving it, refusing any component that redirects.

    Deliberately never `Path.resolve`: resolving silently follows exactly
    the redirection this refuses, so anyone able to plant a symlink or a
    Windows junction at any component could point a hash-bound identity at
    bytes outside this repository and the resolved path would still look
    like it lived inside it. `relative_posix` must be a plain
    forward-slash-separated relative path: no anchor, no drive, no
    backslash, and no empty, `.`, or `..` component."""
    parts = relative_posix.split("/")
    if (
        not relative_posix
        or "\\" in relative_posix
        or PurePosixPath(relative_posix).is_absolute()
        or ":" in relative_posix
        or any(part in ("", ".", "..") for part in parts)
    ):
        raise HoldoutSupersessionError(
            f"{relative_posix!r} is not a fixed lexical repository-relative path -- refusing"
        )
    current = root
    _refuse_symlink_or_reparse_component(current)
    for part in parts:
        current = current / part
        _refuse_symlink_or_reparse_component(current)
    return current


def _supersession_git_env() -> dict[str, str]:
    """The complete, explicitly constructed environment every supersession
    git subprocess runs under -- an allowlist, never `os.environ` and never
    a copy of it with a few names deleted.

    Ambient git environment variables do not merely configure git, they
    *redefine which repository it is*: `GIT_DIR`, `GIT_COMMON_DIR` and
    `GIT_WORK_TREE` repoint it entirely; `GIT_OBJECT_DIRECTORY` and
    `GIT_ALTERNATE_OBJECT_DIRECTORIES` add object stores an attacker
    controls, so a `cat-file blob <oid>` could be answered from bytes this
    runner never verified; `GIT_INDEX_FILE` substitutes an index;
    `GIT_NAMESPACE` and `GIT_REPLACE_REF_BASE` swap the ref/replacement
    namespace; and the `GIT_CONFIG*` family injects arbitrary configuration
    (including `core.alternateRefsCommand` and filter definitions) from a
    file the operator chose. A hash-bound identity check that inherits any
    of those is not a check at all, so *no ambient* `GIT`-prefixed name is
    ever carried through: the allowlist contains only what is needed to
    locate and launch the executable, and the filtering comprehension
    re-filters it so that even a future edit to the allowlist cannot
    reintroduce git influence.

    Deleting names is necessary but not sufficient. With every `GIT_*` name
    removed, git still reads the system and global configuration files it
    finds for itself -- a probe under the bare allowlist loaded
    `C:/Program Files/Git/etc/gitconfig` -- and those files can define a
    filter, `core.alternateRefsCommand`, a promisor remote, or an
    `include.path` naming anything at all. `_SUPERSESSION_GIT_HERMETIC_ENV`
    is therefore overlaid *last*, with constructed constant values that are
    never read from `os.environ`: an ambient `GIT_CONFIG_GLOBAL` is not
    merely dropped, it is replaced by a null configuration file."""
    env = {
        name: os.environ[name]
        for name in _SUPERSESSION_GIT_ENV_ALLOWLIST
        if isinstance(os.environ.get(name), str)
    }
    hermetic = {
        name: value
        for name, value in env.items()
        if not name.upper().startswith(_SUPERSESSION_GIT_FORBIDDEN_ENV_PREFIX)
    }
    hermetic.update(_SUPERSESSION_GIT_HERMETIC_ENV)
    return hermetic


def _supersession_pointer_file_bytes(path: Path, *, context: str, what: str) -> bytes:
    """The raw, undecoded contents of one git pointer file.

    Separated from parsing so a caller that knows the exact byte spelling it
    will accept -- `commondir` does -- can compare against it *before* any
    decoding or splitting has had a chance to normalise a hostile spelling
    into an accepted one."""
    try:
        return path.read_bytes()
    except OSError as exc:
        raise HoldoutSupersessionError(f"{context}: unreadable {what}: {exc} -- refusing") from exc


def _supersession_single_pointer_line(path: Path, *, context: str, what: str) -> str:
    """The content of one git pointer file, parsed exactly as git parses
    one: on raw bytes, stripping only trailing CR/LF, then decoded strictly
    as UTF-8.

    Deliberately never `str.splitlines()`. Python breaks lines on `\\v`,
    `\\f`, `\\x1c`, `\\x1d`, `\\x1e`, `\\x85`, `U+2028` and `U+2029`; git
    breaks on none of them. A pointer file ending `b"..\\xe2\\x80\\xa8\\n"`
    therefore *loses* its `U+2028` to a `splitlines()`-based reader -- which
    then confines and approves one directory while git resolves and reads
    another. Nor is a blank line filtered out: git reads a `.git` pointer
    whole and requires it to begin with `gitdir: `, so discarding a leading
    blank line would accept a file git itself rejects.

    So every byte that survives git's own trailing-CR/LF strip must survive
    here too, and any remaining break character, NUL, empty content or
    non-UTF-8 byte refuses instead of being repaired: a metadata pointer
    with two candidate readings has no reading."""
    raw = _supersession_pointer_file_bytes(path, context=context, what=what)
    stripped = raw.rstrip(_SUPERSESSION_POINTER_TRAILING_LINE_END_BYTES)
    if not stripped:
        raise HoldoutSupersessionError(f"{context}: {what} is empty -- refusing")
    try:
        text = stripped.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise HoldoutSupersessionError(f"{context}: unreadable {what}: {exc} -- refusing") from exc
    if not _SUPERSESSION_POINTER_REFUSED_TEXT_CHARS.isdisjoint(text):
        raise HoldoutSupersessionError(
            f"{context}: {what} carries an embedded line break, Unicode line separator or NUL, "
            "which git reads as part of the path it names and this runner would not -- refusing"
        )
    return text


def _supersession_lexical_metadata_path(raw: str, *, base: Path, context: str, what: str) -> Path:
    """One git metadata path named by a pointer file, joined onto `base`
    when relative and normalised *purely lexically*.

    Deliberately never `Path.resolve`: resolving follows exactly the
    symlinks and Windows reparse points this module refuses, so a
    containment decision taken on a resolved path would be taken on
    somebody else's path. Callers check every component of the result for
    redirection separately.

    Every component the *raw* path traverses is checked for a redirection
    **before** any parent component is collapsed. Normalising first is a way
    past the check rather than part of it: `<gitdir>/redirect/..` collapses
    lexically to `<gitdir>`, so a per-component check run on the normalised
    result runs on a path `redirect` has already vanished from -- while git
    resolves the original path through the filesystem and reads whatever
    `redirect` is a junction to. Walking the uncollapsed components means a
    redirecting directory is refused at the moment it is stepped into, and
    only then is the equivalent lexical path derived."""
    target = raw.strip()
    if not target or "\x00" in target:
        raise HoldoutSupersessionError(
            f"{context}: {what} names an empty or malformed path -- refusing"
        )
    candidate = Path(target)
    if not candidate.is_absolute():
        candidate = base / candidate
    parts = candidate.parts
    if not parts:
        raise HoldoutSupersessionError(
            f"{context}: {what} names an empty or malformed path -- refusing"
        )
    walked = Path(parts[0])
    _refuse_symlink_or_reparse_component(walked)
    for part in parts[1:]:
        if part == ".":
            continue
        walked = walked.parent if part == ".." else walked / part
        _refuse_symlink_or_reparse_component(walked)
    return Path(os.path.normpath(str(candidate)))


def _supersession_plain_checkout_git_dir(dot_git: Path, *, context: str) -> Path:
    """A normal checkout's *own* `.git` directory -- which is both its git
    directory and its common metadata directory, and the only one this
    runner will ever accept for it.

    Requires a real object store here *and* refuses a `commondir` file
    outright. Those are two separate refusals, not one: git honours a
    `commondir` in preference to the `objects` directory sitting right
    beside it, so a local object store is no evidence that the local store
    is the one being read. Whichever way round they appear, a `commondir`
    in a plain `.git` directory hands the object store to a path named by
    on-disk content -- precisely the redirection this function exists to
    refuse.

    The metadata children git reads and the whole object store are then
    confined before the directory is returned, so no `HEAD`, `config`,
    `refs`, pack file or fanout directory on the way to a provenance answer
    can be a symlink or a Windows reparse point."""
    _refuse_redirection_in_every_component(dot_git)
    _refuse_redirecting_git_metadata_children(dot_git, context=context)
    if not (dot_git / "HEAD").is_file():
        raise HoldoutSupersessionError(
            f"{context}: {dot_git} is not a git metadata directory containing HEAD -- refusing"
        )
    objects_dir = dot_git / _SUPERSESSION_GIT_OBJECT_STORE_DIR_NAME
    if not objects_dir.is_dir():
        raise HoldoutSupersessionError(
            f"{context}: {dot_git} has no objects directory -- a normal checkout's own .git "
            "directory is its common metadata directory and must hold its own object store; "
            "refusing"
        )
    commondir_file = dot_git / _SUPERSESSION_GIT_COMMONDIR_FILE_NAME
    _refuse_symlink_or_reparse_component(commondir_file)
    if commondir_file.exists():
        raise HoldoutSupersessionError(
            f"{context}: {commondir_file} exists -- a normal checkout's own .git directory is "
            "its own common metadata directory, and git would honour this file's named object "
            f"store in preference to the local {objects_dir} beside it; refusing"
        )
    _refuse_redirecting_object_store(objects_dir, context=context)
    return dot_git


def _supersession_expected_common_git_dir(repo_root: Path, *, context: str) -> Path:
    """The common metadata directory a linked worktree at `repo_root` is
    *required* to belong to, derived lexically from this repository's own
    layout and from nothing else.

    This project's worktrees live at `<project>/.worktrees/<name>`, so the
    expected common metadata root is `<project>/.git`. Deriving it from the
    repository root -- rather than reading it out of the pointer file, or
    asking git -- is what makes the later checks a containment decision
    instead of a consistency one: a perfectly self-consistent foreign
    repository still fails, because it is not *this* `<project>/.git`.

    The metadata children git reads out of this directory are confined
    here, because they are read on the way to every provenance answer. The
    object store is deliberately *not* walked here: it is confined by
    `_supersession_linked_worktree_git_dir` only once the pointer, the
    `commondir` and the reciprocal `gitdir` have been matched exactly, so a
    store belonging to somebody else is refused by identity -- the honest
    refusal -- rather than by a filesystem walk of it."""
    container = repo_root.parent
    if container.name != _SUPERSESSION_LINKED_WORKTREE_CONTAINER_NAME:
        raise HoldoutSupersessionError(
            f"{context}: {repo_root} is not a linked worktree of this repository -- a .git "
            "pointer file is only ever honoured at "
            f"<project>/{_SUPERSESSION_LINKED_WORKTREE_CONTAINER_NAME}/<name>, never wherever "
            "the pointer itself happens to lead; refusing"
        )
    common_dir = container.parent / _SUPERSESSION_GIT_METADATA_DIR_NAME
    _refuse_redirection_in_every_component(common_dir)
    _refuse_redirecting_git_metadata_children(common_dir, context=context)
    objects_dir = common_dir / _SUPERSESSION_GIT_OBJECT_STORE_DIR_NAME
    if not common_dir.is_dir() or not (common_dir / "HEAD").is_file() or not objects_dir.is_dir():
        raise HoldoutSupersessionError(
            f"{context}: {common_dir} is not this repository's common git metadata directory "
            "(an existing directory with HEAD and an object store) -- refusing"
        )
    return common_dir


def _supersession_linked_worktree_git_dir(repo_root: Path, dot_git: Path, *, context: str) -> Path:
    """The one git metadata directory a linked worktree at `repo_root` is
    pinned to, proven to belong to this exact repository in all three
    directions before it is ever used.

    The `.git` pointer file must be a single `gitdir: <path>` line whose
    lexically normalised target is a *direct* child of
    `<project>/.git/worktrees/` -- not a grandchild, not the common
    directory itself, and not a foreign store however internally consistent
    that store is. The target's own `commondir` must then name exactly that
    same `<project>/.git`, and its reciprocal `gitdir` file must name
    exactly this worktree's fixed lexical `.git` file, so neither side of
    the association can be asserted unilaterally. Every component of the
    pointer target, of the named common directory, and of the named
    reciprocal path is checked for a symlink or Windows reparse point,
    because each lexical relationship above holds just as well through a
    junction pointing anywhere at all. The metadata this worktree's own
    directory supplies (HEAD, its per-worktree configuration, its index and
    refs) is confined here, and the common object store every object is
    actually read from is confined last of all, once all three legs of the
    agreement have been matched exactly -- proving which directory answers
    says nothing about whether the files inside it are local, and walking a
    store before knowing it is ours would refuse a stranger's store for the
    wrong reason."""
    line = _supersession_single_pointer_line(dot_git, context=context, what=".git pointer file")
    if not line.startswith(_SUPERSESSION_GIT_DIR_POINTER_PREFIX):
        raise HoldoutSupersessionError(
            f"{context}: .git is not a single 'gitdir: <path>' pointer line -- refusing"
        )
    git_dir = _supersession_lexical_metadata_path(
        line[len(_SUPERSESSION_GIT_DIR_POINTER_PREFIX) :],
        base=repo_root,
        context=context,
        what=".git pointer",
    )
    common_dir = _supersession_expected_common_git_dir(repo_root, context=context)
    worktrees_dir = common_dir / _SUPERSESSION_GIT_WORKTREES_DIR_NAME
    if git_dir.parent != worktrees_dir:
        raise HoldoutSupersessionError(
            f"{context}: the .git pointer target {git_dir} is not a direct child of "
            f"{worktrees_dir} -- this repository's provenance is never answered by git "
            "metadata outside its own common metadata root; refusing"
        )
    _refuse_redirection_in_every_component(git_dir)
    _refuse_redirecting_git_metadata_children(git_dir, context=context)
    if not git_dir.is_dir() or not (git_dir / "HEAD").is_file():
        raise HoldoutSupersessionError(
            f"{context}: {git_dir} is not a git metadata directory containing HEAD -- refusing"
        )
    commondir_file = git_dir / _SUPERSESSION_GIT_COMMONDIR_FILE_NAME
    _refuse_symlink_or_reparse_component(commondir_file)
    if not commondir_file.is_file():
        raise HoldoutSupersessionError(
            f"{context}: {git_dir} has no commondir file -- a linked worktree's metadata "
            "directory must name the common metadata directory it belongs to; refusing"
        )
    commondir_bytes = _supersession_pointer_file_bytes(
        commondir_file, context=context, what="commondir file"
    )
    if commondir_bytes not in _SUPERSESSION_GIT_CANONICAL_COMMONDIR_FILE_BYTES:
        raise HoldoutSupersessionError(
            f"{context}: the commondir file {commondir_file} holds the raw bytes "
            f"{commondir_bytes!r}, not one of the explicitly accepted byte spellings "
            f"{_SUPERSESSION_GIT_CANONICAL_COMMONDIR_FILE_BYTES!r} of this project's one "
            f"canonical raw form {_SUPERSESSION_GIT_CANONICAL_COMMONDIR_LINE!r} -- the "
            "bytes are compared before any decoding or line splitting, because git strips only "
            "trailing CR/LF while Python's splitlines() also breaks on U+2028, U+2029, U+0085 "
            "and the C0 separators, so a parsed line can name a directory git never resolves "
            "to; refusing"
        )
    commondir_line = _supersession_single_pointer_line(
        commondir_file, context=context, what="commondir file"
    )
    if commondir_line != _SUPERSESSION_GIT_CANONICAL_COMMONDIR_LINE:
        raise HoldoutSupersessionError(
            f"{context}: the commondir file {commondir_file} names the common metadata "
            f"directory as {commondir_line!r}, not this project's one canonical raw form "
            f"{_SUPERSESSION_GIT_CANONICAL_COMMONDIR_LINE!r} -- an equivalent spelling would "
            "have to be normalised to be compared, and normalising a parent component erases "
            "a directory git itself resolves through; refusing"
        )
    named_common_dir = git_dir.parent.parent
    _refuse_redirection_in_every_component(named_common_dir)
    if named_common_dir != common_dir:
        raise HoldoutSupersessionError(
            f"{context}: the commondir file {commondir_file} names the common metadata "
            f"directory {named_common_dir}, not this repository's own {common_dir} -- refusing"
        )
    reciprocal_file = git_dir / _SUPERSESSION_GIT_RECIPROCAL_POINTER_FILE_NAME
    _refuse_symlink_or_reparse_component(reciprocal_file)
    if not reciprocal_file.is_file():
        raise HoldoutSupersessionError(
            f"{context}: {git_dir} has no reciprocal gitdir file -- the association between a "
            "worktree and its metadata is never asserted by the worktree alone; refusing"
        )
    named_worktree_dot_git = _supersession_lexical_metadata_path(
        _supersession_single_pointer_line(
            reciprocal_file, context=context, what="reciprocal gitdir file"
        ),
        base=git_dir,
        context=context,
        what="reciprocal gitdir file",
    )
    _refuse_redirection_in_every_component(named_worktree_dot_git)
    if named_worktree_dot_git != dot_git:
        raise HoldoutSupersessionError(
            f"{context}: {reciprocal_file} names the worktree {named_worktree_dot_git}, not "
            f"this repository's own {dot_git} -- refusing"
        )
    _refuse_redirecting_object_store(
        common_dir / _SUPERSESSION_GIT_OBJECT_STORE_DIR_NAME, context=context
    )
    return git_dir


def _supersession_fixed_git_dir(repo_root: Path) -> Path:
    """The one git metadata directory this repository is pinned to, derived
    *lexically* from `repo_root`'s own `.git` entry and confined to this
    exact repository.

    Git's default behaviour is to discover a repository by walking parents
    (and to let `GIT_DIR` override that outright). Both are refused here: a
    provenance check that can be answered by an enclosing repository, or by
    one an ambient variable names, authenticates the wrong object store.
    `repo_root/.git` is therefore read directly, and there are exactly two
    accepted shapes:

    * a real `.git` *directory* -- a normal checkout, pinned to that exact
      directory as its own common metadata
      (`_supersession_plain_checkout_git_dir`); or
    * a `.git` *pointer file* -- a linked worktree at
      `<project>/.worktrees/<name>`, as this Phase 9 worktree is, pinned
      only to a direct child of the lexically derived
      `<project>/.git/worktrees/` that names that same common directory and
      names this worktree back (`_supersession_linked_worktree_git_dir`).

    Structural plausibility is never enough on its own: an attacker-planted
    `C:\\attacker\\.git\\worktrees\\wt` can satisfy every internal
    consistency rule git itself applies, and is refused here anyway because
    it is not this project's metadata. Nothing on any accepted path may
    redirect -- every component is checked for a symlink or Windows reparse
    point, as is every metadata child git reads and every existing path
    beneath the common object store, which may additionally carry no
    alternates file -- and nothing is ever `Path.resolve`d, since resolving
    would follow precisely those redirections."""
    context = f"{repo_root}: fixed git metadata"
    fixed_root = Path(os.path.normpath(str(repo_root)))
    _refuse_redirection_in_every_component(fixed_root)
    dot_git = fixed_root / _SUPERSESSION_GIT_METADATA_DIR_NAME
    _refuse_symlink_or_reparse_component(dot_git)
    if dot_git.is_dir():
        return _supersession_plain_checkout_git_dir(dot_git, context=context)
    if dot_git.is_file():
        return _supersession_linked_worktree_git_dir(fixed_root, dot_git, context=context)
    raise HoldoutSupersessionError(
        f"{context}: no .git directory or pointer file at {dot_git} -- repository "
        "provenance is never answered by parent discovery or by an ambient GIT_DIR; refusing"
    )


def _supersession_git_run(
    repo_root: Path, *args: str, context: str
) -> subprocess.CompletedProcess[bytes]:
    """Runs one read-only git plumbing command against the repository
    `repo_root` is *pinned* to, in binary mode, and returns its completed
    process -- never text mode (which would decode and newline-translate the
    very bytes being authenticated), never a filter, never an index flag,
    never a network or mutating operation.

    The repository is named explicitly (`--git-dir`/`--work-tree` from
    `_supersession_fixed_git_dir`) rather than discovered, the environment
    is rebuilt from an allowlist that carries no *ambient* git influence at
    all and is then made hermetic by construction
    (`_supersession_git_env`), and `_SUPERSESSION_GIT_GLOBAL_ARGS` is
    passed on every invocation: `--no-replace-objects` so a planted
    `refs/replace/*` entry cannot substitute one object's content for
    another's behind a verified object id, `--no-lazy-fetch` so a missing
    object is never fetched from a promisor remote mid-check, and
    `-c protocol.allow=never` as a defence-in-depth fallback transport
    denial (a specific `protocol.<name>.allow` still takes precedence over
    it, so it is not an unconditional one -- see
    `_SUPERSESSION_GIT_GLOBAL_ARGS`).

    Both ways a `subprocess.run` call can fail without returning -- an OS
    error (git missing, permission denied) and a timeout -- are wrapped
    fail-closed in `HoldoutSupersessionError` here, so no caller ever sees a
    bare subprocess exception escape past `main()`'s own clean-refusal
    contract."""
    git_dir = _supersession_fixed_git_dir(repo_root)
    try:
        return subprocess.run(  # noqa: S603
            [  # noqa: S607
                "git",
                "--git-dir",
                str(git_dir),
                "--work-tree",
                str(repo_root),
                *_SUPERSESSION_GIT_GLOBAL_ARGS,
                *args,
            ],
            capture_output=True,
            check=False,
            timeout=_SUPERSESSION_GIT_TIMEOUT_SECONDS,
            cwd=str(repo_root),
            env=_supersession_git_env(),
        )
    except subprocess.TimeoutExpired as exc:
        raise HoldoutSupersessionError(
            f"{context}: git {args[0]!r} timed out after "
            f"{_SUPERSESSION_GIT_TIMEOUT_SECONDS}s -- refusing"
        ) from exc
    except OSError as exc:
        raise HoldoutSupersessionError(
            f"{context}: repository provenance check could not run git: {exc} -- refusing"
        ) from exc


def _supersession_git(repo_root: Path, *args: str, context: str) -> bytes:
    """`_supersession_git_run` plus a fail-closed nonzero-exit refusal --
    used for every command whose only acceptable outcome is success."""
    completed = _supersession_git_run(repo_root, *args, context=context)
    if completed.returncode != 0:
        raise HoldoutSupersessionError(
            f"{context}: git {args[0]!r} exited {completed.returncode} -- refusing"
        )
    return completed.stdout


def _supersession_git_tree_entry(
    repo_root: Path, commit: str, relative_posix: str, *, context: str
) -> str | None:
    """The single regular-file blob object id `relative_posix` has at
    `commit`, or `None` when that path is not tracked there at all.

    `git ls-tree -z --full-tree` is read straight out of the named commit's
    own tree -- never the index, never the working tree. The entry's mode
    must be a regular file (`100644`/`100755`): a `120000` symlink blob, a
    `160000` gitlink, or a subtree all refuse rather than silently
    authenticating a redirection."""
    listing = _supersession_git(
        repo_root, "ls-tree", "-z", "--full-tree", commit, "--", relative_posix, context=context
    )
    records = [record for record in listing.split(b"\x00") if record]
    if not records:
        return None
    if len(records) != 1:
        raise HoldoutSupersessionError(
            f"{context}: {relative_posix} is not a single tracked entry at commit {commit} "
            "-- refusing"
        )
    header = records[0].partition(b"\t")[0]
    fields = header.split()
    if len(fields) != 3:
        raise HoldoutSupersessionError(
            f"{context}: malformed git ls-tree record for {relative_posix} at commit {commit} "
            "-- refusing"
        )
    mode, object_type, object_id = (field.decode("ascii", "replace") for field in fields)
    if mode not in _SUPERSESSION_REGULAR_BLOB_MODES or object_type != "blob":
        raise HoldoutSupersessionError(
            f"{context}: {relative_posix} at commit {commit} has git mode {mode!r} and type "
            f"{object_type!r} -- only a regular file blob is ever read (never a 120000 symlink "
            "blob, a 160000 gitlink, or a tree); refusing"
        )
    if _SUPERSESSION_GIT_OBJECT_ID_PATTERN.fullmatch(object_id) is None:
        raise HoldoutSupersessionError(
            f"{context}: malformed git object id {object_id!r} for {relative_posix} at commit "
            f"{commit} -- refusing"
        )
    return object_id


def _supersession_git_cat_blob(repo_root: Path, object_id: str, *, context: str) -> bytes:
    """The raw bytes of one git blob, re-hashed here and refused unless they
    reproduce the exact object id they were requested under.

    Git does not do this for its caller. A `git cat-file blob <oid>` against
    a loose object whose stored content has been replaced returns the
    replacement and exits zero -- verified directly against the git in use
    here -- so "the object id was verified, therefore the bytes are that
    object's" is a claim this runner has to establish itself. Re-deriving
    the id from git's own `blob <size>\\0<payload>` framing establishes it:
    an object store that was redirected, replaced, or tampered with after
    `_refuse_redirecting_object_store` walked it can no longer answer a
    verified object id with anything except that object id's real bytes.

    This is the byte-level half of
    `_SUPERSESSION_CONFINEMENT_THREAT_BOUNDARY`: it holds regardless of any
    concurrent same-user replacement the confinement walk cannot close."""
    payload = _supersession_git(repo_root, "cat-file", "blob", object_id, context=context)
    algorithm = _SUPERSESSION_GIT_OBJECT_ID_HASHES.get(len(object_id))
    if algorithm is None:
        raise HoldoutSupersessionError(
            f"{context}: git object id {object_id!r} is not one of git's two known object id "
            f"widths ({sorted(_SUPERSESSION_GIT_OBJECT_ID_HASHES)}) -- its bytes cannot be "
            "authenticated against it; refusing"
        )
    framed = b"blob " + str(len(payload)).encode("ascii") + b"\x00" + payload
    digest = hashlib.new(algorithm, framed).hexdigest()
    if digest != object_id:
        raise HoldoutSupersessionError(
            f"{context}: the bytes git returned for object {object_id} do not hash to that "
            f"object id (they hash to {digest}) -- git does not check this itself, and bytes "
            "that are not the object they were requested under can never authenticate a "
            "hash-bound artifact; refusing"
        )
    return payload


def _supersession_git_blob(
    repo_root: Path, commit: str, relative_posix: str, *, context: str
) -> bytes:
    """The exact raw blob bytes `relative_posix` has at `commit`.

    Equivalent to `git show <commit>:<path>` but read as
    `git cat-file blob <oid>` of the exact object id `git ls-tree` reported,
    so nothing decodes, newline-translates, applies a clean/smudge filter,
    or consults the index between the object store and this comparison."""
    object_id = _supersession_git_tree_entry(repo_root, commit, relative_posix, context=context)
    if object_id is None:
        raise HoldoutSupersessionError(
            f"{context}: {relative_posix} is not tracked at commit {commit} -- refusing"
        )
    return _supersession_git_cat_blob(repo_root, object_id, context=context)


class TrustedArtifactProvenance(NamedTuple):
    """One trusted local artifact's own repository provenance -- the exact
    HEAD commit it was checked against (captured once), whether it is
    tracked there at all, and whether its raw HEAD blob bytes are
    byte-for-byte identical to the exact on-disk bytes the caller already
    hashed."""

    head_commit: str
    tracked_at_head: bool
    identical_to_head: bool


def _git_trusted_artifact_provenance(
    relative_posix: str, on_disk_bytes: bytes
) -> TrustedArtifactProvenance:
    """The production repository-provenance check for one fixed, lexical,
    repository-relative path beneath `_SUPERSESSION_REBIND_ARTIFACT_ROOT`.

    Captures HEAD exactly once, then answers whether that one path is
    tracked at that exact commit and whether its raw blob bytes there equal
    `on_disk_bytes` -- the very bytes the caller already hashed, so nothing
    can change between the hash and the comparison. Deliberately never
    `git diff` (which consults the index and applies eol/clean filters, so a
    CRLF-for-LF rewrite reads as "clean" while the bytes differ), never a
    resolved/realpath, never any normalization at all. Read-only git
    plumbing only -- never a network operation, never a mutation, never a
    remote. The test suite substitutes a git-independent stub for this via
    the module-level `_SUPERSESSION_TRUSTED_ARTIFACT_PROVENANCE` seam;
    production execution always verifies the real path, bytes, and
    provenance."""
    repo_root = Path(_SUPERSESSION_REBIND_ARTIFACT_ROOT)
    context = f"{relative_posix}: repository provenance check"
    head = (
        _supersession_git(repo_root, "rev-parse", "HEAD", context=context)
        .decode("ascii", "replace")
        .strip()
    )
    if _SUPERSESSION_HEAD_COMMIT_PATTERN.fullmatch(head) is None:
        raise HoldoutSupersessionError(
            f"{context}: git rev-parse returned {head!r}, which is not a full 40-hex commit "
            "-- refusing"
        )
    object_id = _supersession_git_tree_entry(repo_root, head, relative_posix, context=context)
    if object_id is None:
        return TrustedArtifactProvenance(
            head_commit=head, tracked_at_head=False, identical_to_head=False
        )
    blob = _supersession_git_cat_blob(repo_root, object_id, context=context)
    return TrustedArtifactProvenance(
        head_commit=head, tracked_at_head=True, identical_to_head=blob == on_disk_bytes
    )


_SUPERSESSION_TRUSTED_ARTIFACT_PROVENANCE: Callable[[str, bytes], TrustedArtifactProvenance] = (
    _git_trusted_artifact_provenance
)
"""The one repository-provenance verifier the execution boundary uses --
a module-level seam (never a caller parameter), so no call site can supply
a permissive verifier of its own."""


class ImplementationCommitProvenance(NamedTuple):
    """Whether a rebind's named predecessor implementation commit really is
    an ancestor of the captured HEAD that contains the later rebind
    artifact, and whether the runner and prepared-record blobs it already
    carries are byte-identical both to their current on-disk bytes and to
    the same paths' blobs at that captured HEAD -- and, for the prepared
    record, to the exact authenticated record bytes this invocation ran
    its whole authority chain against."""

    is_ancestor: bool
    runner_blob_identical: bool
    prepared_record_blob_identical: bool


def _git_implementation_commit_provenance(
    implementation_commit: str, head_commit: str, prepared_record_bytes: bytes
) -> ImplementationCommitProvenance:
    """The production predecessor-implementation-commit check.

    A rebind artifact is itself committed in `head_commit`, so it can never
    assert that commit's own digest; it names instead the already-existing
    implementation commit that already contains the final runner and the
    final prepared record. This proves that claim three ways for each of
    those two fixed paths: the named commit is an ancestor of the captured
    HEAD, and its raw blob bytes equal both the current on-disk bytes and
    the blob at that HEAD. Read-only git plumbing only.

    `prepared_record_bytes` is the *exact* pre-preflight authority record
    the current invocation actually authenticated, threaded down from
    `authorize_holdout_supersession_execution`, and the prepared-record leg
    must equal it too. Without that fourth term the three git/disk terms
    can all agree on a record that is not the one under authority at all:
    the fixed on-disk record could be stale but perfectly stable (identical
    at the implementation commit, at HEAD, and on disk) while the operator
    pointed `--holdout-supersession-record` at some *other*, separately
    valid record, and the rebind would then bind a predecessor commit for
    bytes this pass never ran under."""
    repo_root = Path(_SUPERSESSION_REBIND_ARTIFACT_ROOT)
    context = f"rebind implementation commit {implementation_commit}"
    for label, value in (
        ("implementation commit", implementation_commit),
        ("head commit", head_commit),
    ):
        if not isinstance(value, str) or _SUPERSESSION_HEAD_COMMIT_PATTERN.fullmatch(value) is None:
            raise HoldoutSupersessionError(
                f"{context}: {label} {value!r} is not a full 40-hex commit -- refusing"
            )
    if not isinstance(prepared_record_bytes, bytes) or not prepared_record_bytes:
        raise HoldoutSupersessionError(
            f"{context}: the authenticated prepared-record bytes are missing or not bytes -- "
            "refusing"
        )
    ancestry = _supersession_git_run(
        repo_root,
        "merge-base",
        "--is-ancestor",
        implementation_commit,
        head_commit,
        context=context,
    )
    if ancestry.returncode not in (0, 1):
        raise HoldoutSupersessionError(
            f"{context}: git 'merge-base --is-ancestor' exited {ancestry.returncode} -- refusing"
        )
    if ancestry.returncode != 0:
        return ImplementationCommitProvenance(
            is_ancestor=False, runner_blob_identical=False, prepared_record_blob_identical=False
        )
    identical: list[bool] = []
    for relative_posix, authenticated in (
        (_SUPERSESSION_RUNNER_REPO_RELATIVE_PATH, None),
        (_SUPERSESSION_PREPARED_RECORD_REPO_RELATIVE_PATH, prepared_record_bytes),
    ):
        on_disk_path = _supersession_fixed_repo_path(repo_root, relative_posix)
        try:
            on_disk = on_disk_path.read_bytes()
        except OSError as exc:
            raise HoldoutSupersessionError(
                f"{context}: unreadable {relative_posix}: {exc} -- refusing"
            ) from exc
        at_implementation = _supersession_git_blob(
            repo_root, implementation_commit, relative_posix, context=context
        )
        at_head = _supersession_git_blob(repo_root, head_commit, relative_posix, context=context)
        matches = at_implementation == on_disk and at_implementation == at_head
        if authenticated is not None:
            matches = matches and at_implementation == authenticated
        identical.append(matches)
    return ImplementationCommitProvenance(
        is_ancestor=True,
        runner_blob_identical=identical[0],
        prepared_record_blob_identical=identical[1],
    )


_SUPERSESSION_IMPLEMENTATION_COMMIT_PROVENANCE: Callable[
    [str, str, bytes], ImplementationCommitProvenance
] = _git_implementation_commit_provenance
"""The one predecessor-implementation-commit verifier the execution
boundary uses -- a module-level seam, never a caller parameter."""

_SUPERSESSION_BOUND_RUN_KEY_ENTRIES: tuple[dict[str, object], ...] = (
    {
        "strategy_name": "gld_trend_following",
        "cost_multiplier": 1,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "599c6e4c85dcd63bf2962d4889d279f1ac88adb08cf816782ef4b4d34b219208",
        "sealed_run_key_digest": "2bb3f6076733f448d59cd171e921f4b6b2ed9fbdf177dd86658f5b2d7289407b",
    },
    {
        "strategy_name": "uso_trend_following",
        "cost_multiplier": 2,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "78f3b2db69a90a5d3504bbf3219aee4d8048f307b39ef4c87d9b5cfffa1cb0f4",
        "sealed_run_key_digest": "445dd142b751bb04a16fee5b9fe59185d356bbd6ee0b84435fbda83debe6d318",
    },
    {
        "strategy_name": "uso_trend_following",
        "cost_multiplier": 1,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "78f3b2db69a90a5d3504bbf3219aee4d8048f307b39ef4c87d9b5cfffa1cb0f4",
        "sealed_run_key_digest": "46b1ce6688df4e83c42a4299d87720521db996e9c47539f480a9452cd0df0832",
    },
    {
        "strategy_name": "qqq_mean_reversion",
        "cost_multiplier": 3,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "6d0f21b42267de0d28148610d0252c13faa7c19e08b5118972ccd84ab7104bb3",
        "sealed_run_key_digest": "56ee00ff640e1f5580c6bb673cdaf71b6bb29c444aeaa4dfb4831faf7d0b6637",
    },
    {
        "strategy_name": "btc_momentum_breakout",
        "cost_multiplier": 1,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "415b9aae2a3570b4acf3cdba2a799f7325a1251f033adc85ff6dd60425c3ad6a",
        "sealed_run_key_digest": "6eaf38eae88b7662e4486326ad235a520bcf2517b138b61f90798a04aa8e19be",
    },
    {
        "strategy_name": "gld_trend_following",
        "cost_multiplier": 3,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "599c6e4c85dcd63bf2962d4889d279f1ac88adb08cf816782ef4b4d34b219208",
        "sealed_run_key_digest": "73267bd451f9f8a9012ca60b9b55674c0c39284753a4c70e2f6b0fbcc13dc187",
    },
    {
        "strategy_name": "qqq_mean_reversion",
        "cost_multiplier": 1,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "6d0f21b42267de0d28148610d0252c13faa7c19e08b5118972ccd84ab7104bb3",
        "sealed_run_key_digest": "849a15321b93cdcee008100db33b6327d6e10afc27f122d8829d3333d70a1f1d",
    },
    {
        "strategy_name": "spy_mean_reversion",
        "cost_multiplier": 2,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "59291f3fd42474fd4171ef3107e9f28027b1579390ae34f234f98b938c81f437",
        "sealed_run_key_digest": "9dc7ffca737fd5b2df99b4ec3feb7fcde461b44d9269dcd98b4d11fbb519e691",
    },
    {
        "strategy_name": "btc_momentum_breakout",
        "cost_multiplier": 3,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "415b9aae2a3570b4acf3cdba2a799f7325a1251f033adc85ff6dd60425c3ad6a",
        "sealed_run_key_digest": "a5300136b93c0ea46c60c40c6d64dbac1051b25f8830dcad8c7605524c7d3999",
    },
    {
        "strategy_name": "btc_momentum_breakout",
        "cost_multiplier": 2,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "415b9aae2a3570b4acf3cdba2a799f7325a1251f033adc85ff6dd60425c3ad6a",
        "sealed_run_key_digest": "a6539567e1fe7eb8cbfd6d8ffde24b8e85df9e0e7475d264395f37da1788ccc0",
    },
    {
        "strategy_name": "spy_mean_reversion",
        "cost_multiplier": 3,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "59291f3fd42474fd4171ef3107e9f28027b1579390ae34f234f98b938c81f437",
        "sealed_run_key_digest": "acd35f9ea99ec64948129ba17d180eda63e7d697d34691aafe85ee0448cf7fdb",
    },
    {
        "strategy_name": "gld_trend_following",
        "cost_multiplier": 2,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "599c6e4c85dcd63bf2962d4889d279f1ac88adb08cf816782ef4b4d34b219208",
        "sealed_run_key_digest": "b835a0d6ade9d1bf50784d0929abb2a81fbf53cfe4a7b327688f32e222fcdd12",
    },
    {
        "strategy_name": "spy_mean_reversion",
        "cost_multiplier": 1,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "59291f3fd42474fd4171ef3107e9f28027b1579390ae34f234f98b938c81f437",
        "sealed_run_key_digest": "d10f7a1e15a1751b0d781bd94704cde34ea1b722e17844d8985cd5b9aff6f3a3",
    },
    {
        "strategy_name": "qqq_mean_reversion",
        "cost_multiplier": 2,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "6d0f21b42267de0d28148610d0252c13faa7c19e08b5118972ccd84ab7104bb3",
        "sealed_run_key_digest": "e0573c2fd9edcc0395e52eab885a103065e751e7ea2c272db1f4cac580f951a1",
    },
    {
        "strategy_name": "uso_trend_following",
        "cost_multiplier": 3,
        "fold_index": 5,
        "run_stage": "final_holdout",
        "score_start": "2025-08-01T00:00:00Z",
        "score_end": "2026-08-01T00:00:00Z",
        "candidate_hash": "78f3b2db69a90a5d3504bbf3219aee4d8048f307b39ef4c87d9b5cfffa1cb0f4",
        "sealed_run_key_digest": "fe8e7c892d69f64e4ef2970c2dd59ab91d4a1aa5e41c0398ca51a05ef6f7a237",
    },
)
"""The exact same 15 approved final_holdout run keys as
`_SUPERSESSION_APPROVED_RUN_KEY_DIGESTS`, carried verbatim from
`reports/phase9/task8_option_e_cowork_adjudication_approval.json`'s own
`bindings.bound_run_keys.entries` -- but with every field Cowork's approval
independently re-derived and bound for each key (never only the bare
digest), so the PRE-PREFLIGHT authority record below can be built without
ever reading the real final-holdout seal."""


class HoldoutSupersessionError(RunValidationInputError):
    """Raised for any Task 8 Option E supersession refusal. Subclasses
    `RunValidationInputError` so `main`'s existing CLI-refusal handling
    (one clean stderr line, exit 1, never a traceback) covers this path
    without any separate wiring."""


class ReconstructedHoldoutRunKey(NamedTuple):
    """One of the exact 15 reconstructed final-holdout run keys --
    `original_digest` is the sealed (pre-supersession) `run_key.digest`,
    preserved for evidence/audit even though `run_key.digest` itself is now
    a different value (the same identity with `engine_version` swapped)."""

    original_digest: str
    fold_index: int
    run_key: ValidationRunKey


def _supersession_seal_bytes(manifest_sha256: str) -> tuple[dict, bytes]:
    seal_path = _checked_registry_file_path(
        _seal_registry_path(manifest_sha256), create_parents=False
    )
    if not seal_path.is_file():
        raise HoldoutSupersessionError(
            f"no existing final-holdout seal for dataset {manifest_sha256} -- the Option E "
            "supersession requires an already-sealed plan, never a fresh selection"
        )
    raw = _read_checked_registry_bytes(seal_path)
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HoldoutSupersessionError(f"{seal_path}: corrupt holdout seal: {exc}") from exc
    if not isinstance(payload, dict):
        raise HoldoutSupersessionError(f"{seal_path}: holdout seal is not a JSON object")
    return payload, raw


def verify_and_reconstruct_holdout_supersession(
    *,
    manifest_sha256: str,
    validation_policy_sha256: str,
    worker_count: int | None,
    current_engine_version: str,
    expected_dataset_manifest_sha256: str = _SUPERSESSION_DATASET_MANIFEST_SHA256,
    expected_original_seal_payload_sha256: str = _SUPERSESSION_ORIGINAL_SEAL_PAYLOAD_SHA256,
    expected_sealed_engine_version: str = _SUPERSESSION_SEALED_ENGINE_VERSION,
    expected_target_engine_version: str = _SUPERSESSION_TARGET_ENGINE_VERSION,
    expected_validation_policy_sha256: str = _SUPERSESSION_VALIDATION_POLICY_SHA256,
    expected_worker_count: int = _SUPERSESSION_WORKER_COUNT,
    expected_run_key_digests: frozenset[str] = _SUPERSESSION_APPROVED_RUN_KEY_DIGESTS,
) -> tuple[dict, tuple[ReconstructedHoldoutRunKey, ...]]:
    """Loads the existing sealed final-holdout plan for `manifest_sha256`,
    fails closed unless every bound identity is exact-equal to the supplied
    expected values (approval condition C-1), and returns the sealed
    payload together with exactly 15 `ReconstructedHoldoutRunKey` values --
    byte-identical to their sealed originals except `engine_version`, the
    one field this supersession is ever authorized to change (approval
    condition C-4). Never writes anything, never launches a runner, and
    never constructs a `ValidationRunRequest`. It is nonetheless the one
    production seal read, so it is reachable only through
    `_reconstruct_authorized_holdout_supersession`, downstream of the
    Cowork rebind gate -- `--preflight-only` authenticates that rebind
    before this is ever called."""
    if manifest_sha256 != expected_dataset_manifest_sha256:
        raise HoldoutSupersessionError(
            f"dataset_manifest_sha256 {manifest_sha256!r} does not match the exact bound "
            f"approved dataset identity {expected_dataset_manifest_sha256!r} -- refusing"
        )
    if validation_policy_sha256 != expected_validation_policy_sha256:
        raise HoldoutSupersessionError(
            f"validation_policy_sha256 {validation_policy_sha256!r} does not match the exact "
            f"bound approved policy identity {expected_validation_policy_sha256!r} -- refusing"
        )
    if worker_count != expected_worker_count:
        raise HoldoutSupersessionError(
            f"validation policy worker_count {worker_count!r} does not match the exact bound "
            f"approved worker_count {expected_worker_count!r} -- refusing"
        )
    if current_engine_version != expected_target_engine_version:
        raise HoldoutSupersessionError(
            f"current engine_version {current_engine_version!r} does not match the exact bound "
            f"approved target engine identity {expected_target_engine_version!r} -- this "
            "authorization has lapsed (approval condition C-1); refusing before reading any seal"
        )

    seal_payload, raw = _supersession_seal_bytes(manifest_sha256)
    observed_seal_sha256 = hashlib.sha256(raw).hexdigest()
    if observed_seal_sha256 != expected_original_seal_payload_sha256:
        raise HoldoutSupersessionError(
            f"sealed holdout plan sha256 {observed_seal_sha256!r} does not match the exact "
            f"bound approved original seal {expected_original_seal_payload_sha256!r} -- the seal "
            "has changed since Cowork's approval; refusing"
        )
    if seal_payload.get("engine_version") != expected_sealed_engine_version:
        raise HoldoutSupersessionError(
            f"sealed engine_version {seal_payload.get('engine_version')!r} does not match the "
            f"exact bound sealed engine identity {expected_sealed_engine_version!r} -- refusing"
        )
    if seal_payload.get("validation_policy_sha256") != expected_validation_policy_sha256:
        raise HoldoutSupersessionError(
            "sealed validation_policy_sha256 does not match the exact bound approved policy "
            "identity -- refusing"
        )
    if seal_payload.get("dataset_manifest_sha256") != expected_dataset_manifest_sha256:
        raise HoldoutSupersessionError(
            "sealed dataset_manifest_sha256 does not match the exact bound approved dataset "
            "identity -- refusing"
        )

    strategies = seal_payload.get("strategies")
    if not isinstance(strategies, dict) or not strategies:
        raise HoldoutSupersessionError("sealed holdout plan has no strategies -- refusing")

    reconstructed: list[ReconstructedHoldoutRunKey] = []
    seen_digests: set[str] = set()
    for strategy_name in sorted(strategies):
        entry = strategies[strategy_name]
        if not isinstance(entry, dict):
            raise HoldoutSupersessionError(f"strategy {strategy_name!r}: malformed seal entry")
        planned_runs = entry.get("planned_holdout_runs")
        if not isinstance(planned_runs, list) or not planned_runs:
            raise HoldoutSupersessionError(
                f"strategy {strategy_name!r}: no planned_holdout_runs in the sealed plan"
            )
        for planned in planned_runs:
            if not isinstance(planned, dict):
                raise HoldoutSupersessionError(
                    f"strategy {strategy_name!r}: malformed planned_holdout_runs entry"
                )
            original_digest = planned.get("run_key_digest")
            fold_index = planned.get("fold_index")
            original_run_key_payload = planned.get("run_key")
            if (
                not isinstance(original_digest, str)
                or not isinstance(fold_index, int)
                or not isinstance(original_run_key_payload, dict)
            ):
                raise HoldoutSupersessionError(
                    f"strategy {strategy_name!r}: malformed planned_holdout_runs run_key entry"
                )
            try:
                original_key = ValidationRunKey.model_validate(original_run_key_payload)
            except ValidationError as exc:
                raise HoldoutSupersessionError(
                    f"strategy {strategy_name!r}: sealed run_key failed validation: {exc}"
                ) from exc
            if original_key.digest != original_digest:
                raise HoldoutSupersessionError(
                    f"strategy {strategy_name!r}: sealed run_key_digest {original_digest!r} "
                    f"does not match its own embedded run_key's canonical digest "
                    f"{original_key.digest!r} -- refusing"
                )
            if original_digest not in expected_run_key_digests:
                raise HoldoutSupersessionError(
                    f"strategy {strategy_name!r}: sealed run_key_digest {original_digest!r} is "
                    "not one of the exact 15 approved final_holdout run keys -- refusing"
                )
            if original_digest in seen_digests:
                raise HoldoutSupersessionError(
                    f"sealed run_key_digest {original_digest!r} is duplicated in the sealed "
                    "plan -- refusing"
                )
            seen_digests.add(original_digest)
            if original_key.run_stage != "final_holdout":
                raise HoldoutSupersessionError(
                    f"strategy {strategy_name!r}: sealed run_key run_stage "
                    f"{original_key.run_stage!r} is not final_holdout -- refusing"
                )
            if original_key.engine_version != expected_sealed_engine_version:
                raise HoldoutSupersessionError(
                    f"strategy {strategy_name!r}: sealed run_key engine_version "
                    f"{original_key.engine_version!r} does not match the exact bound sealed "
                    f"engine identity {expected_sealed_engine_version!r} -- refusing"
                )
            if original_key.strategy_name != strategy_name:
                raise HoldoutSupersessionError(
                    f"strategy {strategy_name!r}: sealed run_key strategy_name "
                    f"{original_key.strategy_name!r} does not match its own containing entry "
                    "-- refusing"
                )

            provisional = original_key.model_copy(
                update={"engine_version": current_engine_version, "digest": "0" * 64}
            )
            new_digest = _validation_run_key_digest(provisional)
            reconstructed_key = original_key.model_copy(
                update={"engine_version": current_engine_version, "digest": new_digest}
            )
            reconstructed.append(
                ReconstructedHoldoutRunKey(original_digest, fold_index, reconstructed_key)
            )

    if len(reconstructed) != 15:
        raise HoldoutSupersessionError(
            "holdout supersession requires exactly 15 reconstructed final_holdout run keys, "
            f"got {len(reconstructed)} -- refusing"
        )
    if seen_digests != expected_run_key_digests:
        raise HoldoutSupersessionError(
            "sealed plan's own final_holdout run_key_digest set does not exactly equal the 15 "
            "approved run keys -- refusing"
        )
    return seal_payload, tuple(sorted(reconstructed, key=lambda item: item.original_digest))


_SUPERSESSION_BINDING_CONDITIONS: tuple[dict[str, str], ...] = (
    {
        "id": "C-1",
        "condition": (
            "This authorization is bound to the identities recorded above. If, at "
            "implementation or execution time, any of the 87 engine-closure files, "
            "config/validation.yaml, scripts/run_validation.py, the original seal payload, or "
            "the dataset manifest differs from the value bound here, this authorization lapses "
            "automatically and re-adjudication is required before proceeding."
        ),
    },
    {
        "id": "C-2",
        "condition": (
            "The supersession record must itself carry the "
            "engine_level_holdout_exposure_disclosure and its non-downgradeable protection, "
            "not merely reference them, so the disclosure travels with the authorizing "
            "document."
        ),
    },
    {
        "id": "C-3",
        "condition": (
            "Writes are permitted only to the new supersession seal and its own completion "
            "namespace. The original seal file and its completion directory must remain "
            "byte-unchanged and empty; they must never be backfilled or reinterpreted."
        ),
    },
    {
        "id": "C-4",
        "condition": (
            "Deterministic preflight must run and succeed. The only identity divergence this "
            "approval excuses is engine_version 346272da... -> f9f52f49.... If preflight "
            "refuses for any other reason, stop and re-adjudicate; do not bypass, weaken, or "
            "special-case the ordinary fail-closed refusal for this or any other dataset."
        ),
    },
    {
        "id": "C-5",
        "condition": (
            "The pre-execution marker must be published before each authorized run and must "
            "never be created retroactively or backfilled for a run already attempted."
        ),
    },
    {
        "id": "C-6",
        "condition": (
            "This is one execution pass, not a retry budget. If any of the 15 runs crashes or "
            "is interrupted, preserve all evidence, stop, and treat it as a new incident "
            "requiring fresh adjudication. Do not re-run under this authorization."
        ),
    },
    {
        "id": "C-7",
        "condition": (
            "Results are evidence only. Task 8 completion, ready_for_cowork_audit, the "
            "consolidated Phase 9 audit, and Gate A each remain separate determinations, in "
            "that order."
        ),
    },
)

_SUPERSESSION_ENGINE_LEVEL_DISCLOSURE_STATEMENT = (
    "Engine changes (the v6 ledger OHLC low>close correction, the v7 multi-fill "
    "weighted-average divisibility correction, and the Option D "
    "ProtectiveExitHandoffInterveningStrategySignalMismatchError remediation) were made in "
    "response to crashes observed while replaying data spanning the sealed final-holdout "
    "window 2025-08-01T00:00:00Z..2026-08-01T00:00:00Z (diagnostic time "
    "2026-03-02T17:00:00Z, reports/phase9/_debug_repro_attempt4_result.json). This exposure "
    "is engine-level, not selection-level or parameter-level: it lives in shared ledger "
    "normalization, multi-fill accounting, and protective-exit/admission authority code, not "
    "in any one candidate's own selection. Freezing candidate hashes before execution binds "
    "and forecloses SELECTION contamination but does not, and cannot, erase or bound "
    "ENGINE-level exposure. Its magnitude is unquantifiable and must never be described, in "
    "this or any downstream document, code change, commit message, or communication, as zero, "
    "absent, uncontaminated, clean, harmless, or otherwise downgraded. This protection is "
    "non-downgradeable, equivalent to "
    "holdout_consumption_status.may_be_asserted_never_opened_or_never_consumed, whose "
    "assertion flag is set false here; only additive findings are ever permitted."
)

_SUPERSESSION_APPEND_ONLY_NOTE = (
    "This record is additive evidence only. It never edits, retracts, or reinterprets "
    "the original immutable final-holdout seal, reports/phase9/"
    "task8_holdout_incident_proposal.json, task8_option_e_mark_authorization.json, "
    "task8_option_e_cowork_adjudication.json, or "
    "task8_option_e_cowork_adjudication_approval.json."
)

_SUPERSESSION_RUNNER_SHA256_NOTE = (
    "Implementing this supersession changed scripts/run_validation.py's own bytes, "
    "and therefore its own sha256, away from the value Cowork's approval bound "
    "(approval_time). Execution under this record is withheld pending a fresh "
    "Cowork adjudication that rebinds the post_implementation value. That rebind is "
    "enforced at runtime, not merely documented, and it gates every privileged path rather "
    "than only the write-bearing one: reading and reconstructing from the sealed "
    "final-holdout window is itself privileged, so the read-only --preflight-only path and "
    "the callable execution boundary both authenticate the rebind BEFORE any production "
    "seal byte is read. Both refuse "
    "unless the committed, repository-tracked Cowork rebind artifact at "
    "reports/phase9/task8_option_e_cowork_rebind_approval.json exists, hashes to an "
    "independently supplied expected sha256, is byte-identical to its raw HEAD blob, names an "
    "already-existing predecessor implementation commit that is a strict ancestor of that HEAD "
    "and already carries this exact runner and this exact prepared record byte-identically, "
    "and binds this exact post_implementation runner sha256 together with this record's own "
    "payload digest and the full approved scope. This record never asserts the digest of the "
    "commit that contains it -- a file can never do that, which is exactly why the rebind "
    "artifact names an already-existing predecessor implementation commit instead of its own "
    "containing commit."
)

_SUPERSESSION_RECONSTRUCTION_STATUS_REASON = (
    "This implementation/finalization session was explicitly instructed to never run the "
    "real Task 8 Option E supersession CLI or verify_and_reconstruct_holdout_supersession "
    "against the real production final-holdout seal under data/phase9/holdout-seals/, even "
    "in --preflight-only / read-only form. Consequently each run_key's own true "
    "post-supersession reconstructed_run_key_digest (the sealed run_key with only "
    "engine_version swapped sealed_engine_version -> target_engine_version, per approval "
    "condition C-4) is not independently re-derived here and is recorded as null rather "
    "than fabricated -- recording an invented digest in a capital-safety evidence document "
    "would itself be an integrity defect. The sealed_run_key_digest values above are "
    "carried verbatim from reports/phase9/task8_option_e_cowork_adjudication_approval."
    "json's own bindings.bound_run_keys.entries "
    "(_SUPERSESSION_BOUND_RUN_KEY_ENTRIES), independently re-verified here (set-equal, 15 "
    "of 15) against _SUPERSESSION_APPROVED_RUN_KEY_DIGESTS before this record was built. "
    "The real reconstruction and the one authorized execution pass remain a separate, "
    "later, explicitly-authorized step -- and per binding condition C-1, this record's own "
    "runner_sha256.post_implementation already differs from runner_sha256.approval_time, so "
    "that later step requires a fresh Cowork re-adjudication before any real preflight or "
    "execution may be attempted."
)


_SUPERSESSION_PRE_PREFLIGHT_RECORD_KIND = (
    "task8_option_e_holdout_supersession_pre_preflight_authority_record"
)
_SUPERSESSION_PRE_PREFLIGHT_RECORD_SCHEMA = "A_pre_preflight_authority"

_SUPERSESSION_EXECUTION_EVIDENCE_RECORD_KIND = (
    "task8_option_e_holdout_supersession_execution_evidence_record"
)
_SUPERSESSION_EXECUTION_EVIDENCE_RECORD_SCHEMA = "B_execution_evidence"
"""The two supersession record schemas' own discriminators. Schema A is the
reproducible pre-preflight *authority* record (no real seal, every
reconstructed digest null); schema B is the post-preflight *execution
evidence* record reconstructed from the real seal. They are never
interchangeable and nothing ever compares one schema's bytes or digest
against the other's, so they deliberately share neither `kind` nor
`record_schema` -- a record of the wrong schema can never be mistaken for
the right one merely because every other field was made to agree."""


def build_pre_preflight_supersession_authority_record(
    *, post_implementation_runner_sha256: str
) -> dict[str, object]:
    """The deterministic, append-only Task 8 Option E PRE-PREFLIGHT
    supersession authority record (schema-A) -- reproducible entirely from
    committed Mark/Cowork approvals and the exact 15 bound sealed run keys
    (`_SUPERSESSION_BOUND_RUN_KEY_ENTRIES`), never from the real final-
    holdout seal. Every `run_keys` entry's own `reconstructed_run_key_digest`
    is always `None` here: a real post-supersession reconstructed digest is
    post-preflight/execution evidence (`build_holdout_supersession_record`,
    schema-B), never fabricated in this pre-preflight authority record. Every
    `_SUPERSESSION_*` module constant is referenced directly here (never
    bound as a default parameter value), so a caller with hash-bound
    authority to change one of them -- a real re-adjudication, or a test
    exercising an entirely synthetic bound identity -- is observed here too,
    the same call. Deliberately excludes its own digest -- see
    `pre_preflight_supersession_authority_payload_sha256`."""
    entries = sorted(
        _SUPERSESSION_BOUND_RUN_KEY_ENTRIES, key=lambda entry: entry["sealed_run_key_digest"]
    )
    if len(entries) != 15 or len({entry["sealed_run_key_digest"] for entry in entries}) != 15:
        raise HoldoutSupersessionError(
            "_SUPERSESSION_BOUND_RUN_KEY_ENTRIES must contain exactly 15 unique sealed "
            "run_key_digest values -- refusing to build a pre-preflight authority record"
        )
    return {
        "schema_version": 1,
        "kind": _SUPERSESSION_PRE_PREFLIGHT_RECORD_KIND,
        "record_schema": _SUPERSESSION_PRE_PREFLIGHT_RECORD_SCHEMA,
        "append_only_note": _SUPERSESSION_APPEND_ONLY_NOTE,
        "binding_conditions": [dict(condition) for condition in _SUPERSESSION_BINDING_CONDITIONS],
        "bindings": {
            "dataset_manifest_sha256": _SUPERSESSION_DATASET_MANIFEST_SHA256,
            "original_seal_payload_sha256": _SUPERSESSION_ORIGINAL_SEAL_PAYLOAD_SHA256,
            "sealed_engine_version": _SUPERSESSION_SEALED_ENGINE_VERSION,
            "target_engine_version": _SUPERSESSION_TARGET_ENGINE_VERSION,
            "validation_policy_sha256": _SUPERSESSION_VALIDATION_POLICY_SHA256,
            "worker_count": _SUPERSESSION_WORKER_COUNT,
        },
        "dual_authority": {
            "cowork_adjudication_approval": {
                "path": _SUPERSESSION_COWORK_APPROVAL_PATH,
                "sha256": _SUPERSESSION_COWORK_APPROVAL_SHA256,
            },
            "mark_authorization": {
                "path": _SUPERSESSION_MARK_AUTHORIZATION_PATH,
                "sha256": _SUPERSESSION_MARK_AUTHORIZATION_SHA256,
            },
        },
        "engine_level_holdout_exposure_disclosure": {
            "may_be_asserted_zero_absent_or_downgraded": False,
            "non_downgradeable": True,
            "statement": _SUPERSESSION_ENGINE_LEVEL_DISCLOSURE_STATEMENT,
        },
        "execution_status": "not_yet_performed",
        "rebind_requirement": {
            "artifact_path": _SUPERSESSION_REBIND_ARTIFACT_PATH,
            "enforced_at_execution_boundary": True,
            "enforced_before_any_production_seal_access": True,
            "expected_artifact_sha256_supplied_independently": True,
            "predecessor_implementation_commit_required": True,
            "predecessor_implementation_commit_bound_paths": [
                _SUPERSESSION_RUNNER_REPO_RELATIVE_PATH,
                _SUPERSESSION_PREPARED_RECORD_REPO_RELATIVE_PATH,
            ],
            "repository_provenance_required": "tracked_and_byte_identical_to_raw_head_blob",
            "trust_root_note": _SUPERSESSION_REBIND_TRUST_ROOT_NOTE,
        },
        "reconstruction_status": {
            "execution_performed_this_session": False,
            "reconstruction_performed_this_session": False,
            "reason": _SUPERSESSION_RECONSTRUCTION_STATUS_REASON,
        },
        "run_keys": [
            {
                "strategy_name": entry["strategy_name"],
                "cost_multiplier": entry["cost_multiplier"],
                "fold_index": entry["fold_index"],
                "run_stage": entry["run_stage"],
                "score_start": entry["score_start"],
                "score_end": entry["score_end"],
                "candidate_hash": entry["candidate_hash"],
                "sealed_run_key_digest": entry["sealed_run_key_digest"],
                "reconstructed_run_key_digest": None,
            }
            for entry in entries
        ],
        "runner_sha256": {
            "approval_time": _SUPERSESSION_APPROVAL_TIME_RUNNER_SHA256,
            "post_implementation": post_implementation_runner_sha256,
            "note": _SUPERSESSION_RUNNER_SHA256_NOTE,
        },
    }


def pre_preflight_supersession_authority_payload_sha256(record_core: Mapping[str, object]) -> str:
    """The one documented, non-circular canonical digest of a PRE-PREFLIGHT
    supersession authority record's own core payload (schema-A) -- computed
    over `record_core` exactly as returned by
    `build_pre_preflight_supersession_authority_record` (which never
    includes this digest itself). Deliberately a distinct function from
    `holdout_supersession_payload_sha256` (schema-B, post-preflight/
    execution evidence): the two schemas are never interchangeable, and
    nothing ever compares one schema's bytes against the other's."""
    return hashlib.sha256(_canonical_json_bytes(record_core)).hexdigest()


def render_pre_preflight_supersession_authority_record(record_core: Mapping[str, object]) -> bytes:
    """Human-readable, deterministic pretty-printed bytes for the checked-in
    pre-preflight authority record file -- sorted keys, 2-space indent, a
    single trailing LF newline. `main()`'s own byte-for-byte comparison
    (`_authenticate_supersession_prepared_record`) uses these exact bytes, so a
    fresh reconstruction and the checked-in file are byte-identical whenever
    `record_core` and `post_implementation_runner_sha256` agree."""
    record = dict(record_core)
    record["supersession_payload_sha256"] = pre_preflight_supersession_authority_payload_sha256(
        record_core
    )
    return (json.dumps(record, indent=2, sort_keys=True) + "\n").encode("utf-8")


def build_holdout_supersession_record(
    seal_payload: Mapping[str, object],
    reconstructed: Sequence[ReconstructedHoldoutRunKey],
    *,
    approval_time_runner_sha256: str,
    post_implementation_runner_sha256: str,
    original_seal_payload_sha256: str = _SUPERSESSION_ORIGINAL_SEAL_PAYLOAD_SHA256,
    sealed_engine_version: str = _SUPERSESSION_SEALED_ENGINE_VERSION,
    target_engine_version: str = _SUPERSESSION_TARGET_ENGINE_VERSION,
    cowork_approval_path: str = _SUPERSESSION_COWORK_APPROVAL_PATH,
    cowork_approval_sha256: str = _SUPERSESSION_COWORK_APPROVAL_SHA256,
    mark_authorization_path: str = _SUPERSESSION_MARK_AUTHORIZATION_PATH,
    mark_authorization_sha256: str = _SUPERSESSION_MARK_AUTHORIZATION_SHA256,
    worker_count: int = _SUPERSESSION_WORKER_COUNT,
) -> dict[str, object]:
    """The append-only Task 8 Option E dual-authority supersession record
    core payload -- carries the engine-level holdout exposure disclosure
    itself (approval condition C-2), both authorizing artifacts by path and
    sha256 (dual authority), the exact 15 reconstructed run keys (each
    original sealed digest alongside its new engine-swapped digest), and
    binding conditions C-1..C-7 verbatim. Deliberately excludes its own
    digest -- `holdout_supersession_payload_sha256` hashes this exact
    return value; nothing here ever asserts the digest of itself (no
    self-reference, the same lesson this codebase's own seal/run_key digest
    conventions already apply). Fails closed unless `reconstructed` is
    exactly 15 unique original sealed run keys -- this is the record
    builder's own independent enforcement of the exact-15 invariant, never
    merely inherited from whatever already validated its caller's own
    `reconstructed` sequence."""
    if len(reconstructed) != 15:
        raise HoldoutSupersessionError(
            "holdout supersession record requires exactly 15 reconstructed final_holdout run "
            f"keys, got {len(reconstructed)} -- refusing"
        )
    if len({item.original_digest for item in reconstructed}) != 15:
        raise HoldoutSupersessionError(
            "holdout supersession record's reconstructed run keys contain a duplicate original "
            "sealed run_key_digest -- refusing"
        )
    return {
        "schema_version": 1,
        "kind": _SUPERSESSION_EXECUTION_EVIDENCE_RECORD_KIND,
        "record_schema": _SUPERSESSION_EXECUTION_EVIDENCE_RECORD_SCHEMA,
        "append_only_note": _SUPERSESSION_APPEND_ONLY_NOTE,
        "dual_authority": {
            "mark_authorization": {
                "path": mark_authorization_path,
                "sha256": mark_authorization_sha256,
            },
            "cowork_adjudication_approval": {
                "path": cowork_approval_path,
                "sha256": cowork_approval_sha256,
            },
        },
        "engine_level_holdout_exposure_disclosure": {
            "non_downgradeable": True,
            "may_be_asserted_zero_absent_or_downgraded": False,
            "statement": _SUPERSESSION_ENGINE_LEVEL_DISCLOSURE_STATEMENT,
        },
        "bindings": {
            "original_seal_payload_sha256": original_seal_payload_sha256,
            "sealed_engine_version": sealed_engine_version,
            "target_engine_version": target_engine_version,
            "validation_policy_sha256": seal_payload.get("validation_policy_sha256"),
            "worker_count": worker_count,
            "dataset_manifest_sha256": seal_payload.get("dataset_manifest_sha256"),
        },
        "runner_sha256": {
            "approval_time": approval_time_runner_sha256,
            "post_implementation": post_implementation_runner_sha256,
            "note": _SUPERSESSION_RUNNER_SHA256_NOTE,
        },
        "binding_conditions": [dict(condition) for condition in _SUPERSESSION_BINDING_CONDITIONS],
        "run_keys": [
            {
                "strategy_name": item.run_key.strategy_name,
                "cost_multiplier": item.run_key.cost_multiplier,
                "fold_index": item.fold_index,
                "run_stage": item.run_key.run_stage,
                "sealed_run_key_digest": item.original_digest,
                "reconstructed_run_key_digest": item.run_key.digest,
                "reconstructed_run_key": json.loads(item.run_key.model_dump_json()),
            }
            for item in reconstructed
        ],
    }


def holdout_supersession_payload_sha256(record_core: Mapping[str, object]) -> str:
    """The one documented, non-circular canonical digest of a supersession
    record's own core payload -- computed over `record_core` exactly as
    returned by `build_holdout_supersession_record` (which never includes
    this digest itself), the disjoint marker/completion namespace key for
    `execute_holdout_supersession`."""
    return hashlib.sha256(_canonical_json_bytes(record_core)).hexdigest()


def _supersession_pre_execution_marker_path(payload_sha256: str, run_key_digest: str) -> Path:
    """The disjoint pre-execution marker namespace for one supersession
    run -- deliberately never `_holdout_pre_execution_marker_path`'s own
    `{manifest_sha256}.pre-execution` namespace, keyed instead by this
    supersession's own payload digest so it can never collide with, or be
    mistaken for, the original per-dataset holdout namespace."""
    for label, digest in (
        ("payload_sha256", payload_sha256),
        ("run_key_digest", run_key_digest),
    ):
        _require_sha256(label, digest)
    return (
        _HOLDOUT_SEAL_REGISTRY_ROOT
        / f"supersession-{payload_sha256}.pre-execution"
        / f"{run_key_digest}.json"
    )


def _supersession_completion_path(payload_sha256: str, run_key_digest: str) -> Path:
    """The disjoint completion namespace for one supersession run -- see
    `_supersession_pre_execution_marker_path`'s own docstring."""
    for label, digest in (
        ("payload_sha256", payload_sha256),
        ("run_key_digest", run_key_digest),
    ):
        _require_sha256(label, digest)
    return (
        _HOLDOUT_SEAL_REGISTRY_ROOT
        / f"supersession-{payload_sha256}.completed"
        / f"{run_key_digest}.json"
    )


def _refuse_if_any_supersession_marker_or_completion_exists(
    payload_sha256: str, run_keys: Sequence[ValidationRunKey]
) -> None:
    """This is one execution pass, not a retry budget (approval condition
    C-6): unlike the ordinary per-dataset holdout namespace (which tolerates
    an idempotent resume from an already-published marker/completion), any
    pre-existing marker or completion anywhere in this exact supersession's
    own disjoint namespace means a prior attempt already happened -- refuse
    the whole pass before publishing anything for any of the 15 runs."""
    for run_key in run_keys:
        raw_marker_path = _supersession_pre_execution_marker_path(payload_sha256, run_key.digest)
        # `raw_marker_path.parent.is_dir()` is checked before ever calling
        # `_checked_registry_file_path(..., create_parents=False)` on it --
        # the same guard `_require_existing_holdout_pre_execution_marker`
        # already uses -- because that call's own `_checked_root` requires
        # the parent to already exist; a namespace with no prior attempt at
        # all (the common case) has no `.pre-execution`/`.completed`
        # directory yet, which must read as "absent", never as an error.
        if raw_marker_path.parent.is_dir():
            marker_path = _checked_registry_file_path(raw_marker_path, create_parents=False)
            if marker_path.is_file():
                raise HoldoutSupersessionError(
                    f"a pre-execution marker already exists for run {run_key.digest} under "
                    f"supersession payload {payload_sha256} -- this is one execution pass, not "
                    "a retry budget (approval condition C-6); refusing before any publication"
                )
        raw_completion_path = _supersession_completion_path(payload_sha256, run_key.digest)
        if raw_completion_path.parent.is_dir():
            completion_path = _checked_registry_file_path(raw_completion_path, create_parents=False)
            if completion_path.is_file():
                raise HoldoutSupersessionError(
                    f"a completion already exists for run {run_key.digest} under supersession "
                    f"payload {payload_sha256} -- this is one execution pass, not a retry "
                    "budget (approval condition C-6); refusing before any publication"
                )


def _publish_supersession_pre_execution_marker(
    payload_sha256: str, run_key: ValidationRunKey
) -> None:
    """Publishes one supersession run's own pre-execution marker,
    immediately before that run's own subprocess is ever allowed to touch
    its first holdout bar (approval condition C-5) -- unlike the ordinary
    per-dataset marker publisher, a pre-existing marker here is never an
    idempotent resume: it always refuses (approval condition C-6, one pass,
    no retry)."""
    if run_key.run_stage != "final_holdout":
        raise HoldoutSupersessionError(
            "supersession pre-execution marker requires run_stage == 'final_holdout', got "
            f"{run_key.run_stage!r} -- refusing before any filesystem mutation"
        )
    path = _checked_registry_file_path(
        _supersession_pre_execution_marker_path(payload_sha256, run_key.digest),
        create_parents=True,
    )
    payload = {
        "schema_version": 1,
        "supersession_payload_sha256": payload_sha256,
        "run_key_digest": run_key.digest,
        "engine_version": run_key.engine_version,
        "strategy_name": run_key.strategy_name,
        "cost_multiplier": run_key.cost_multiplier,
        "fold_sha256": run_key.fold_sha256,
        "score_start": run_key.score_start.isoformat() if run_key.score_start is not None else None,
        "score_end": run_key.score_end.isoformat() if run_key.score_end is not None else None,
        "published_at_utc": datetime.now(UTC).isoformat(),
    }
    canonical_bytes = _canonical_json_bytes(payload)
    try:
        _atomic_create_once(path, canonical_bytes)
    except FileExistsError as exc:
        raise HoldoutSupersessionError(
            f"a pre-execution marker already exists for run {run_key.digest} under "
            f"supersession payload {payload_sha256} -- this is one execution pass, not a retry "
            "budget (approval condition C-6); refusing"
        ) from exc


_SUPERSESSION_REBIND_KIND = "task8_option_e_holdout_supersession_rebind_approval"

_SUPERSESSION_REBIND_REQUIRED_KEYS: frozenset[str] = frozenset(
    {
        "schema_version",
        "kind",
        "rebind_artifact_path",
        "governing_record_payload_sha256",
        "runner_sha256",
        "implementation_commit",
        "mark_authorization_sha256",
        "cowork_adjudication_approval_sha256",
        "sealed_engine_version",
        "target_engine_version",
        "validation_policy_sha256",
        "dataset_manifest_sha256",
        "original_seal_payload_sha256",
        "worker_count",
        "run_key_digests",
        "authorizes_one_execution_pass",
    }
)


def verify_holdout_supersession_rebind_approval(
    rebind_approval: Mapping[str, object],
    *,
    governing_record_payload_sha256: str,
    current_runner_sha256: str,
    captured_head_commit: str,
    expected_mark_authorization_sha256: str,
    expected_cowork_approval_sha256: str,
    expected_sealed_engine_version: str,
    expected_target_engine_version: str,
    expected_validation_policy_sha256: str,
    expected_dataset_manifest_sha256: str,
    expected_original_seal_payload_sha256: str,
    expected_worker_count: int,
    expected_run_key_digests: frozenset[str],
) -> None:
    """The semantic half of the execution boundary's rebind enforcement --
    never merely documentary (approval condition C-1's own
    lapse-on-divergence rule, applied here to `scripts/run_validation.py`
    having changed since Cowork's approval). The *bytes* half (fixed path,
    independently supplied expected sha256, repository provenance) lives in
    `load_and_verify_holdout_supersession_rebind_artifact`, which is the
    only supported way to reach this function in production: there is no
    mapping-only execution API.

    Fails closed unless `rebind_approval` is an exact-shaped object (no
    extra, missing, or reordered-away keys) that names the one fixed
    artifact path, and binds the exact authenticated pre-preflight
    authority record payload digest, the exact current runner sha256, an
    already-existing *predecessor* implementation commit, both
    dual-authority artifact digests, the exact bound
    engine/policy/dataset/seal/worker scope, the exact 15 approved sealed
    run keys, and an explicit `authorizes_one_execution_pass: true` flag --
    one rebind authorizes one execution pass, never a standing approval.

    `implementation_commit` deliberately replaces the old `head_commit`
    field, which was an impossible self-reference: a committed, repository-
    tracked rebind artifact lives *inside* the captured HEAD, so requiring
    it to also name that HEAD required the artifact to assert the digest of
    its own containing commit -- a thing no file can ever do. What it names
    instead is the commit that already existed when Cowork issued the
    rebind: the one containing the final runner and the final prepared
    record. Only its shape and its non-identity with the captured HEAD are
    semantic; that it really is an ancestor carrying byte-identical blobs is
    proved separately, against git, by
    `load_and_verify_holdout_supersession_rebind_artifact`."""
    if not isinstance(rebind_approval, dict):
        raise HoldoutSupersessionError(
            "holdout supersession rebind approval must be a JSON object -- refusing"
        )
    if set(rebind_approval) != _SUPERSESSION_REBIND_REQUIRED_KEYS:
        raise HoldoutSupersessionError(
            "holdout supersession rebind approval has extra or missing keys -- refusing"
        )
    if rebind_approval.get("schema_version") != 1:
        raise HoldoutSupersessionError(
            "holdout supersession rebind approval schema_version mismatch -- refusing"
        )
    if rebind_approval.get("kind") != _SUPERSESSION_REBIND_KIND:
        raise HoldoutSupersessionError(
            "holdout supersession rebind approval kind mismatch -- refusing"
        )
    if rebind_approval.get("rebind_artifact_path") != _SUPERSESSION_REBIND_ARTIFACT_PATH:
        raise HoldoutSupersessionError(
            "rebind approval rebind_artifact_path does not name the one fixed append-only "
            f"Cowork rebind artifact {_SUPERSESSION_REBIND_ARTIFACT_PATH!r} -- refusing"
        )
    implementation_commit = rebind_approval.get("implementation_commit")
    if (
        not isinstance(implementation_commit, str)
        or _SUPERSESSION_HEAD_COMMIT_PATTERN.fullmatch(implementation_commit) is None
    ):
        raise HoldoutSupersessionError(
            f"rebind approval implementation_commit {implementation_commit!r} is not a full "
            "40-hex commit id -- refusing"
        )
    if implementation_commit == captured_head_commit:
        raise HoldoutSupersessionError(
            "rebind approval implementation_commit names the very commit that contains this "
            "rebind artifact -- no file can assert the digest of its own containing commit; it "
            "must name the already-existing predecessor implementation commit that carries the "
            "final runner and the final prepared record; refusing"
        )
    if rebind_approval.get("governing_record_payload_sha256") != governing_record_payload_sha256:
        raise HoldoutSupersessionError(
            "rebind approval governing_record_payload_sha256 does not match the exact current "
            "governing record payload digest -- refusing"
        )
    if rebind_approval.get("runner_sha256") != current_runner_sha256:
        raise HoldoutSupersessionError(
            "rebind approval runner_sha256 does not match the exact current runner sha256 -- "
            "this rebind is stale; refusing"
        )
    for label, expected in (
        ("mark_authorization_sha256", expected_mark_authorization_sha256),
        ("cowork_adjudication_approval_sha256", expected_cowork_approval_sha256),
        ("sealed_engine_version", expected_sealed_engine_version),
        ("target_engine_version", expected_target_engine_version),
        ("validation_policy_sha256", expected_validation_policy_sha256),
        ("dataset_manifest_sha256", expected_dataset_manifest_sha256),
        ("original_seal_payload_sha256", expected_original_seal_payload_sha256),
        ("worker_count", expected_worker_count),
    ):
        if rebind_approval.get(label) != expected:
            raise HoldoutSupersessionError(
                f"rebind approval {label} does not match the exact bound scope -- refusing"
            )
    run_key_digests = rebind_approval.get("run_key_digests")
    if not isinstance(run_key_digests, list) or len(run_key_digests) != 15:
        raise HoldoutSupersessionError(
            "rebind approval run_key_digests must list exactly 15 unique run key digests -- "
            "refusing"
        )
    if not all(
        isinstance(digest, str) and _SUPERSESSION_RUN_KEY_DIGEST_PATTERN.fullmatch(digest)
        for digest in run_key_digests
    ):
        raise HoldoutSupersessionError(
            "rebind approval run_key_digests must contain only 64-hex run key digest strings "
            "-- refusing"
        )
    if len(set(run_key_digests)) != 15:
        raise HoldoutSupersessionError(
            "rebind approval run_key_digests must list exactly 15 unique run key digests -- "
            "refusing"
        )
    if frozenset(run_key_digests) != expected_run_key_digests:
        raise HoldoutSupersessionError(
            "rebind approval run_key_digests do not exactly equal the bound approved run key "
            "scope -- refusing"
        )
    if rebind_approval.get("authorizes_one_execution_pass") is not True:
        raise HoldoutSupersessionError(
            "rebind approval must explicitly set authorizes_one_execution_pass true -- refusing"
        )


def load_and_verify_holdout_supersession_rebind_artifact(
    *,
    expected_artifact_sha256: str,
    governing_record_payload_sha256: str,
    authenticated_prepared_record_bytes: bytes,
    current_runner_sha256: str,
    expected_mark_authorization_sha256: str,
    expected_cowork_approval_sha256: str,
    expected_sealed_engine_version: str,
    expected_target_engine_version: str,
    expected_validation_policy_sha256: str,
    expected_dataset_manifest_sha256: str,
    expected_original_seal_payload_sha256: str,
    expected_worker_count: int,
    expected_run_key_digests: frozenset[str],
) -> tuple[Mapping[str, object], str, str]:
    """The bytes half of the execution boundary's rebind enforcement, and
    the only production way a rebind approval ever enters this module.

    There is deliberately no mapping-only API: a caller cannot hand over an
    in-memory approval it fabricated. The artifact must exist at the one
    fixed *lexical* repository-relative path
    `_SUPERSESSION_REBIND_ARTIFACT_PATH` -- joined without resolution and
    refusing any symlink or Windows reparse-point component, since absence
    always refuses but a redirection would silently authenticate bytes from
    somewhere this runner never checked. Its exact bytes must hash to
    `expected_artifact_sha256` (supplied independently by the operator,
    never read from the artifact itself), and those same bytes must pass the
    module-level repository-provenance check: HEAD captured once, the path
    tracked there as a regular-file blob, and that raw blob byte-for-byte
    identical to the bytes just hashed.

    Only then is its content checked semantically by
    `verify_holdout_supersession_rebind_approval`, and only then is the
    predecessor implementation commit it names proved against git -- a
    strict ancestor of that captured HEAD whose runner blob is
    byte-identical to the current runner and whose prepared-record blob is
    byte-identical both to the fixed on-disk record and to
    `authenticated_prepared_record_bytes`, the exact record bytes this
    invocation authenticated at preflight. The artifact never names its own
    containing commit; that was an impossible self-reference.

    See `_SUPERSESSION_REBIND_TRUST_ROOT_NOTE` for the unavoidable trust
    root this reduces to. Returns the verified approval together with the
    captured HEAD commit and the verified predecessor implementation
    commit."""
    try:
        _require_sha256("expected rebind artifact sha256", expected_artifact_sha256)
    except ValueError as exc:
        raise HoldoutSupersessionError(
            f"the independently supplied expected rebind artifact sha256 is malformed: {exc}"
        ) from exc

    artifact_path = _supersession_fixed_repo_path(
        Path(_SUPERSESSION_REBIND_ARTIFACT_ROOT), _SUPERSESSION_REBIND_ARTIFACT_PATH
    )
    if not artifact_path.is_file():
        raise HoldoutSupersessionError(
            f"no Cowork rebind artifact at {_SUPERSESSION_REBIND_ARTIFACT_PATH} -- Task 8 "
            "Option E execution requires a committed, repository-tracked rebind approval "
            "issued after this runner's own bytes changed; refusing"
        )
    try:
        raw = artifact_path.read_bytes()
    except OSError as exc:
        raise HoldoutSupersessionError(
            f"{artifact_path}: unreadable Cowork rebind artifact: {exc}"
        ) from exc
    observed_artifact_sha256 = hashlib.sha256(raw).hexdigest()
    if observed_artifact_sha256 != expected_artifact_sha256:
        raise HoldoutSupersessionError(
            f"{artifact_path}: rebind artifact sha256 {observed_artifact_sha256!r} does not "
            "match the independently supplied expected artifact sha256 "
            f"{expected_artifact_sha256!r} -- refusing"
        )

    provenance = _SUPERSESSION_TRUSTED_ARTIFACT_PROVENANCE(_SUPERSESSION_REBIND_ARTIFACT_PATH, raw)
    if not isinstance(provenance, TrustedArtifactProvenance):
        raise HoldoutSupersessionError(
            f"{artifact_path}: repository provenance check returned a non-provenance value -- "
            "refusing"
        )
    if _SUPERSESSION_HEAD_COMMIT_PATTERN.fullmatch(provenance.head_commit) is None:
        raise HoldoutSupersessionError(
            f"{artifact_path}: repository provenance check returned a malformed HEAD commit "
            f"{provenance.head_commit!r} -- refusing"
        )
    if not provenance.tracked_at_head:
        raise HoldoutSupersessionError(
            f"{artifact_path}: the Cowork rebind artifact is not tracked in this repository at "
            f"commit {provenance.head_commit} -- an uncommitted approval is self-attested; "
            "refusing"
        )
    if not provenance.identical_to_head:
        raise HoldoutSupersessionError(
            f"{artifact_path}: the Cowork rebind artifact's exact bytes differ from its raw "
            f"committed HEAD blob at commit {provenance.head_commit} -- refusing"
        )

    try:
        rebind_approval = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HoldoutSupersessionError(
            f"{artifact_path}: corrupt Cowork rebind artifact: {exc}"
        ) from exc
    verify_holdout_supersession_rebind_approval(
        rebind_approval,
        governing_record_payload_sha256=governing_record_payload_sha256,
        current_runner_sha256=current_runner_sha256,
        captured_head_commit=provenance.head_commit,
        expected_mark_authorization_sha256=expected_mark_authorization_sha256,
        expected_cowork_approval_sha256=expected_cowork_approval_sha256,
        expected_sealed_engine_version=expected_sealed_engine_version,
        expected_target_engine_version=expected_target_engine_version,
        expected_validation_policy_sha256=expected_validation_policy_sha256,
        expected_dataset_manifest_sha256=expected_dataset_manifest_sha256,
        expected_original_seal_payload_sha256=expected_original_seal_payload_sha256,
        expected_worker_count=expected_worker_count,
        expected_run_key_digests=expected_run_key_digests,
    )

    implementation_commit = rebind_approval["implementation_commit"]
    implementation = _SUPERSESSION_IMPLEMENTATION_COMMIT_PROVENANCE(
        implementation_commit, provenance.head_commit, authenticated_prepared_record_bytes
    )
    if not isinstance(implementation, ImplementationCommitProvenance):
        raise HoldoutSupersessionError(
            f"{artifact_path}: the predecessor implementation commit check returned a "
            "non-provenance value -- refusing"
        )
    if not implementation.is_ancestor:
        raise HoldoutSupersessionError(
            f"{artifact_path}: the rebind's implementation commit {implementation_commit} is "
            f"not an ancestor of the verified HEAD commit {provenance.head_commit} -- a rebind "
            "binds an already-existing predecessor commit, never a future or unrelated one; "
            "refusing"
        )
    if not implementation.runner_blob_identical:
        raise HoldoutSupersessionError(
            f"{artifact_path}: {_SUPERSESSION_RUNNER_REPO_RELATIVE_PATH} at implementation "
            f"commit {implementation_commit} is not byte-identical to this runner's current "
            "bytes and to its blob at the verified HEAD -- the rebind does not name the commit "
            "that contains this implementation; refusing"
        )
    if not implementation.prepared_record_blob_identical:
        raise HoldoutSupersessionError(
            f"{artifact_path}: {_SUPERSESSION_PREPARED_RECORD_REPO_RELATIVE_PATH} at "
            f"implementation commit {implementation_commit} is not byte-identical to the "
            "fixed on-disk prepared record, to its blob at the verified HEAD, and to the exact "
            "authenticated prepared-record bytes this invocation ran under -- refusing"
        )
    return rebind_approval, provenance.head_commit, implementation_commit


def _verify_supersession_dual_authority_bytes() -> tuple[str, str]:
    """Re-hashes the exact on-disk bytes of both committed authorizing
    artifacts -- Mark's authorization and Cowork's original adjudication
    approval -- against their hash-bound identities, so the execution
    boundary binds *content*, never only a path. Returns
    `(mark_authorization_sha256, cowork_adjudication_approval_sha256)`."""
    verified: list[str] = []
    for label, relative, expected in (
        (
            "mark_authorization",
            _SUPERSESSION_MARK_AUTHORIZATION_PATH,
            _SUPERSESSION_MARK_AUTHORIZATION_SHA256,
        ),
        (
            "cowork_adjudication_approval",
            _SUPERSESSION_COWORK_APPROVAL_PATH,
            _SUPERSESSION_COWORK_APPROVAL_SHA256,
        ),
    ):
        path = _REPO_ROOT / relative
        if not path.is_file():
            raise HoldoutSupersessionError(
                f"{label}: no authorizing artifact at {relative} -- refusing"
            )
        try:
            observed = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError as exc:
            raise HoldoutSupersessionError(
                f"{label}: unreadable authorizing artifact {relative}: {exc}"
            ) from exc
        if observed != expected:
            raise HoldoutSupersessionError(
                f"{label}: {relative} sha256 {observed!r} does not match the exact bound "
                f"authorizing identity {expected!r} -- refusing"
            )
        verified.append(observed)
    return verified[0], verified[1]


def _supersession_instant(label: str, value: object) -> datetime:
    """Parses one bound UTC instant from an approved record entry, tolerating
    both the `...Z` and `...+00:00` spellings of the same instant -- the
    approval's own bound entries and a sealed `ValidationRunKey`'s own
    `isoformat()` do not agree on spelling, and a *spelling* difference must
    never read as an identity divergence (nor the reverse: the parsed
    instants must be exactly equal)."""
    if not isinstance(value, str):
        raise HoldoutSupersessionError(f"approved run key {label} is not a string -- refusing")
    text = f"{value[:-1]}+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise HoldoutSupersessionError(
            f"approved run key {label} {value!r} is not a valid ISO-8601 instant -- refusing"
        ) from exc
    if parsed.tzinfo is None:
        raise HoldoutSupersessionError(
            f"approved run key {label} {value!r} has no UTC offset -- refusing"
        )
    return parsed.astimezone(UTC)


def _verify_reconstruction_matches_prepared_record(
    prepared_record: Mapping[str, object],
    reconstructed: Sequence[ReconstructedHoldoutRunKey],
) -> None:
    """Authenticates a reconstruction against the immutable prepared
    authority record -- the execution boundary's own independent proof that
    what it is about to run is exactly the approved scope, never a
    caller-selected one.

    Requires three-way exact set equality between the immutable approved 15
    sealed digests (`_SUPERSESSION_APPROVED_RUN_KEY_DIGESTS`), the prepared
    record's own 15 entries, and the reconstruction -- so extra, fewer,
    repeated, or substituted keys all refuse, and ordering is irrelevant
    because nothing is compared positionally. For each key it then requires
    every approved field (strategy/cost/fold/stage/window/candidate) to
    match exactly, and requires the *only* divergence from the sealed
    identity to be the approved engine substitution: the reconstructed key
    must carry the target engine version, its digest must be its own
    canonical digest, and swapping the sealed engine version back in must
    reproduce the sealed digest bit-for-bit."""
    approved = frozenset(_SUPERSESSION_APPROVED_RUN_KEY_DIGESTS)
    if len(approved) != 15:
        raise HoldoutSupersessionError(
            f"the approved sealed run key scope is not exactly 15 digests (got {len(approved)}) "
            "-- refusing"
        )
    entries = prepared_record.get("run_keys")
    if not isinstance(entries, list) or len(entries) != 15:
        raise HoldoutSupersessionError(
            "the prepared authority record does not carry exactly 15 approved run keys -- "
            "refusing"
        )
    entries_by_digest: dict[str, Mapping[str, object]] = {}
    for entry in entries:
        if not isinstance(entry, dict):
            raise HoldoutSupersessionError(
                "the prepared authority record has a malformed run key entry -- refusing"
            )
        digest = entry.get("sealed_run_key_digest")
        if not isinstance(digest, str) or digest in entries_by_digest:
            raise HoldoutSupersessionError(
                "the prepared authority record has a missing or repeated sealed run key digest "
                "-- refusing"
            )
        entries_by_digest[digest] = entry
    if frozenset(entries_by_digest) != approved:
        raise HoldoutSupersessionError(
            "the prepared authority record's own sealed run key digests do not exactly equal "
            "the immutable approved 15 -- refusing"
        )
    if len(reconstructed) != 15:
        raise HoldoutSupersessionError(
            "holdout supersession execution requires exactly 15 reconstructed final_holdout run "
            f"keys, got {len(reconstructed)} -- refusing"
        )
    observed = frozenset(item.original_digest for item in reconstructed)
    if len(observed) != 15 or observed != approved:
        raise HoldoutSupersessionError(
            "the reconstructed sealed run key digests do not exactly equal the immutable "
            "approved 15 (extra, missing, or repeated keys) -- refusing"
        )

    for item in reconstructed:
        entry = entries_by_digest[item.original_digest]
        run_key = item.run_key
        for label, approved_value, observed_value in (
            ("strategy_name", entry.get("strategy_name"), run_key.strategy_name),
            ("cost_multiplier", entry.get("cost_multiplier"), run_key.cost_multiplier),
            ("fold_index", entry.get("fold_index"), item.fold_index),
            ("run_stage", entry.get("run_stage"), run_key.run_stage),
            ("candidate_hash", entry.get("candidate_hash"), run_key.candidate_hash),
        ):
            if approved_value != observed_value:
                raise HoldoutSupersessionError(
                    f"reconstructed run key {item.original_digest}: {label} {observed_value!r} "
                    f"does not match the approved bound value {approved_value!r} -- refusing"
                )
        for label, bound, actual in (
            ("score_start", entry.get("score_start"), run_key.score_start),
            ("score_end", entry.get("score_end"), run_key.score_end),
        ):
            if actual is None or _supersession_instant(label, bound) != actual.astimezone(UTC):
                raise HoldoutSupersessionError(
                    f"reconstructed run key {item.original_digest}: {label} {actual!r} does not "
                    f"match the approved bound window value {bound!r} -- refusing"
                )
        if run_key.engine_version != _SUPERSESSION_TARGET_ENGINE_VERSION:
            raise HoldoutSupersessionError(
                f"reconstructed run key {item.original_digest}: engine_version "
                f"{run_key.engine_version!r} is not the exact approved target engine identity "
                f"{_SUPERSESSION_TARGET_ENGINE_VERSION!r} -- refusing"
            )
        recomputed = _validation_run_key_digest(run_key.model_copy(update={"digest": "0" * 64}))
        if recomputed != run_key.digest:
            raise HoldoutSupersessionError(
                f"reconstructed run key {item.original_digest}: its own digest {run_key.digest!r} "
                f"is not its canonical digest {recomputed!r} -- refusing"
            )
        resealed = _validation_run_key_digest(
            run_key.model_copy(
                update={
                    "engine_version": _SUPERSESSION_SEALED_ENGINE_VERSION,
                    "digest": "0" * 64,
                }
            )
        )
        if resealed != item.original_digest:
            raise HoldoutSupersessionError(
                f"reconstructed run key {item.original_digest}: swapping the sealed engine "
                f"identity back in yields {resealed!r}, so more than engine_version was changed "
                "-- refusing"
            )


class HoldoutSupersessionRebindAuthority(NamedTuple):
    """Everything the rebind gate authenticated *before* the production
    final-holdout seal is opened at all.

    Every field here is derived from committed repository bytes and fixed
    module constants alone -- the prepared authority record's own bytes,
    both dual-authority artifacts' bytes, and the committed Cowork rebind
    artifact's bytes -- so the whole gate runs without reading, reconstructing
    from, or otherwise touching `data/phase9/holdout-seals/`. That is the
    point: the prepared record states that this runner's bytes differ from
    the bytes Cowork's approval bound, so a fresh rebind is required before
    *any* real preflight, not merely before execution."""

    prepared_record: Mapping[str, object]
    authenticated_record_bytes: bytes
    payload_sha256: str
    current_runner_sha256: str
    mark_authorization_sha256: str
    cowork_approval_sha256: str
    rebind_approval: Mapping[str, object]
    head_commit: str
    implementation_commit: str


class HoldoutSupersessionExecutionAuthority(NamedTuple):
    """Everything the execution boundary authenticated for itself before a
    single byte is written -- no element of it was supplied by a caller."""

    seal_payload: Mapping[str, object]
    reconstructed: tuple[ReconstructedHoldoutRunKey, ...]
    prepared_record: Mapping[str, object]
    payload_sha256: str
    execution_evidence_record: Mapping[str, object]
    execution_evidence_payload_sha256: str
    rebind_approval: Mapping[str, object]
    current_runner_sha256: str
    head_commit: str
    implementation_commit: str


def authorize_holdout_supersession_execution(
    *,
    manifest_sha256: str,
    validation_policy_sha256: str,
    worker_count: int | None,
    current_engine_version: str,
    holdout_supersession_record_path: Path,
    expected_rebind_artifact_sha256: str,
) -> HoldoutSupersessionExecutionAuthority:
    """The whole pre-execution authority chain, in one place, deriving every
    authority value itself rather than accepting one, and in the one order
    that keeps the production final-holdout seal shut until authority
    exists:

    1. `_run_holdout_supersession_preflight` runs
       `authorize_holdout_supersession_rebind` *first* -- proving the
       on-disk authority record is byte-identical to what the production
       builder regenerates from the committed constants and this runner's
       own current bytes, re-hashing both dual-authority artifacts, and
       authenticating the committed Cowork rebind artifact -- and only then
       reconstructs the 15 run keys from the real seal against those same
       fixed module constants (never caller-supplied expectations). No
       production seal byte is read until every one of those checks has
       passed.
    2. The namespace digest is derived *solely* from that authenticated
       immutable prepared record -- there is no caller-selectable namespace.
    3. `_verify_reconstruction_matches_prepared_record` re-authenticates the
       reconstruction field-by-field against the approved 15 and the one
       approved engine substitution.
    4. The execution evidence record must bind the exact dual-authority
       digests step 1 re-hashed -- Mark's authorization by content, not only
       by path.

    The rebind gate itself (step 1) locates the committed Cowork artifact at
    its one fixed lexical path (no symlink or reparse-point component),
    hashes it against an independently supplied expected digest,
    byte-compares it to its raw blob at a once-captured HEAD, binds it
    semantically to the current runner, the prepared record's own payload
    digest, both dual-authority digests, the full approved scope and
    one-pass authorization, and proves it names an already-existing
    predecessor implementation commit whose runner and prepared-record blobs
    are byte-identical to the current ones -- and, for the record, to the
    exact authenticated bytes, so a stale-but-stable fixed record can never
    stand in for the record actually under authority.

    Writes nothing and launches nothing: it is safe to call purely to prove
    that execution *would* be authorized."""
    (
        seal_payload,
        reconstructed,
        rebind_authority,
    ) = _run_holdout_supersession_preflight(
        manifest_sha256=manifest_sha256,
        validation_policy_sha256=validation_policy_sha256,
        worker_count=worker_count,
        current_engine_version=current_engine_version,
        holdout_supersession_record_path=holdout_supersession_record_path,
        expected_rebind_artifact_sha256=expected_rebind_artifact_sha256,
    )
    prepared_record = rebind_authority.prepared_record
    payload_sha256 = rebind_authority.payload_sha256
    current_runner_sha256 = rebind_authority.current_runner_sha256
    _verify_reconstruction_matches_prepared_record(prepared_record, reconstructed)

    execution_evidence_record = build_holdout_supersession_record(
        seal_payload,
        reconstructed,
        approval_time_runner_sha256=_SUPERSESSION_APPROVAL_TIME_RUNNER_SHA256,
        post_implementation_runner_sha256=current_runner_sha256,
    )
    evidence_dual_authority = execution_evidence_record["dual_authority"]
    for label, verified_sha256 in (
        ("mark_authorization", rebind_authority.mark_authorization_sha256),
        ("cowork_adjudication_approval", rebind_authority.cowork_approval_sha256),
    ):
        if evidence_dual_authority[label].get("sha256") != verified_sha256:
            raise HoldoutSupersessionError(
                f"the execution governing record's {label} sha256 does not match the verified "
                "bytes of that authorizing artifact -- refusing"
            )
    execution_evidence_payload_sha256 = holdout_supersession_payload_sha256(
        execution_evidence_record
    )

    return HoldoutSupersessionExecutionAuthority(
        seal_payload=seal_payload,
        reconstructed=tuple(reconstructed),
        prepared_record=prepared_record,
        payload_sha256=payload_sha256,
        execution_evidence_record=execution_evidence_record,
        execution_evidence_payload_sha256=execution_evidence_payload_sha256,
        rebind_approval=rebind_authority.rebind_approval,
        current_runner_sha256=current_runner_sha256,
        head_commit=rebind_authority.head_commit,
        implementation_commit=rebind_authority.implementation_commit,
    )


class SupersessionRunResult(NamedTuple):
    """One supersession run's own receipt bundled with the exact completion
    evidence written to disk for it -- the engine-level holdout exposure
    disclosure and `execution_status` always travel with the receipt
    (approval condition C-2); a bare receipt is never presentable on its
    own as clean evidence."""

    receipt: ValidationRunReceipt
    completion_payload: Mapping[str, object]


def _supersession_completion_payload(
    receipt: ValidationRunReceipt,
    verified: VerifiedBacktestArtifacts,
    *,
    payload_sha256: str,
    execution_evidence_payload_sha256: str,
    head_commit: str,
    implementation_commit: str,
) -> dict[str, object]:
    """The disjoint supersession completion payload -- the ordinary
    `_holdout_completion_payload` core plus this record's own mutable
    `execution_status`, the authenticated authority chain this pass ran
    under, and the full engine-level holdout exposure disclosure, so the
    persisted evidence itself (never only the governing record it
    superseded) always carries the non-downgradeable disclosure."""
    base = _holdout_completion_payload(receipt, verified, seal_sha256=payload_sha256)
    return {
        **base,
        "execution_status": "performed",
        "supersession_authority": {
            "prepared_record_payload_sha256": payload_sha256,
            "execution_evidence_record_payload_sha256": execution_evidence_payload_sha256,
            "rebind_artifact_path": _SUPERSESSION_REBIND_ARTIFACT_PATH,
            "rebind_head_commit": head_commit,
            "rebind_implementation_commit": implementation_commit,
        },
        "engine_level_holdout_exposure_disclosure": {
            "non_downgradeable": True,
            "may_be_asserted_zero_absent_or_downgraded": False,
            "statement": _SUPERSESSION_ENGINE_LEVEL_DISCLOSURE_STATEMENT,
        },
    }


def execute_holdout_supersession(
    *,
    holdout_supersession_record_path: Path,
    expected_rebind_artifact_sha256: str,
    manifest_sha256: str,
    validation_policy_sha256: str,
    worker_count: int | None,
    current_engine_version: str,
    build_request: Callable[[ValidationRunKey], ValidationRunRequest],
    runner: object,
    output_dir: Path,
) -> tuple[SupersessionRunResult, ...]:
    """Executes exactly the approved supersession run keys, one pass, no
    retry, entirely inside the disjoint `supersession-{payload_sha256}`
    namespace -- never the original per-dataset seal/marker/completion
    namespace those functions above own (approval condition C-3).

    Takes *paths and an expected digest only*. There is deliberately no
    `seal_payload`, `reconstructed`, `rebind_approval`, `payload_sha256`, or
    `governing_record` parameter: the entire authority chain -- the
    authenticated immutable prepared record, the reconstruction from the
    real seal, the approved-15/engine-substitution re-authentication, both
    dual-authority artifacts' exact bytes, and the committed Cowork rebind
    artifact -- is derived and verified here by
    `authorize_holdout_supersession_execution`, so a caller can neither
    select the scope it runs nor the namespace it runs in. The namespace
    digest comes solely from the authenticated prepared record.

    `build_request` materializes one already-verified `ValidationRunKey`'s
    own `ValidationRunRequest` (config/data/runtime-config bytes) --
    caller-injected so this function never re-derives materialization
    itself, keeping it independently testable (a stub
    `build_request`/`runner`) without any real dataset I/O or subprocess
    launch, and reusable verbatim by real CLI wiring once execution is
    authorized; every materialized request is still checked against the
    exact authenticated run key before any marker is published. Every
    returned `SupersessionRunResult` carries its own completion payload
    (authority chain, disclosure, and `execution_status` included) beside
    its receipt -- a bare receipt is never returned alone."""
    authority = authorize_holdout_supersession_execution(
        manifest_sha256=manifest_sha256,
        validation_policy_sha256=validation_policy_sha256,
        worker_count=worker_count,
        current_engine_version=current_engine_version,
        holdout_supersession_record_path=holdout_supersession_record_path,
        expected_rebind_artifact_sha256=expected_rebind_artifact_sha256,
    )
    payload_sha256 = authority.payload_sha256
    run_keys = tuple(item.run_key for item in authority.reconstructed)
    _refuse_if_any_supersession_marker_or_completion_exists(payload_sha256, run_keys)

    requests: list[ValidationRunRequest] = []
    for run_key in run_keys:
        request = build_request(run_key)
        if request.run_key != run_key:
            raise HoldoutSupersessionError(
                f"materialized request run_key does not match the exact reconstructed "
                f"supersession run_key {run_key.digest} -- refusing"
            )
        _publish_supersession_pre_execution_marker(payload_sha256, run_key)
        requests.append(request)

    receipts, verified_by_digest, ineligibilities = _run_batch(runner, output_dir, tuple(requests))
    if ineligibilities:
        raise HoldoutSupersessionError(
            "a supersession final-holdout run was capital-safety ineligible -- this is one "
            "execution pass with no retry; preserve all evidence and treat as a new incident "
            "requiring fresh adjudication (approval condition C-6)"
        )
    if len(receipts) != len(requests):
        raise HoldoutSupersessionError(
            "supersession batch returned an incomplete disposition -- refusing to publish any "
            "completion"
        )

    results: list[SupersessionRunResult] = []
    for receipt in receipts:
        digest = receipt.run_key.digest
        verified = verified_by_digest[digest]
        if type(verified) is not VerifiedBacktestArtifacts:
            raise HoldoutSupersessionError(
                f"supersession run {digest} did not produce exact verified backtest artifacts"
            )
        completion_payload = _supersession_completion_payload(
            receipt,
            verified,
            payload_sha256=payload_sha256,
            execution_evidence_payload_sha256=authority.execution_evidence_payload_sha256,
            head_commit=authority.head_commit,
            implementation_commit=authority.implementation_commit,
        )
        completion_path = _supersession_completion_path(payload_sha256, digest)
        _publish_holdout_completion(completion_path, completion_payload)
        results.append(SupersessionRunResult(receipt, completion_payload))

    return tuple(sorted(results, key=lambda result: result.receipt.run_key.digest))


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
    parser.add_argument(
        "--preflight-only",
        action="store_true",
        help=(
            "Task 8 Option E: validate --holdout-supersession-record's own exact "
            "pre-preflight authority record, authenticate the committed Cowork rebind "
            "artifact, and only then verify and reconstruct the 15 approved final_holdout "
            "supersession run keys against the exact bound identities and exit -- zero "
            "writes, never runs Pass A1/A2 or any validation-runner subprocess. Requires "
            "both --holdout-supersession-record and --holdout-supersession-rebind-sha256: "
            "reading the sealed final-holdout window is itself privileged, so it is gated "
            "on the same fresh rebind execution is."
        ),
    )
    parser.add_argument(
        "--holdout-supersession-record",
        required=False,
        default=None,
        help=(
            "Task 8 Option E: path to an already-generated, code-generated pre-preflight "
            "supersession authority record (build_pre_preflight_supersession_authority_"
            "record) to validate before --preflight-only ever reads the real seal. Always "
            "given together with --holdout-supersession-rebind-sha256, either with "
            "--preflight-only (read-only) or without it (an actual execution attempt)."
        ),
    )
    parser.add_argument(
        "--holdout-supersession-rebind-sha256",
        required=False,
        default=None,
        help=(
            "Task 8 Option E: the independently supplied expected sha256 of the committed, "
            "repository-tracked Cowork rebind approval artifact "
            + _SUPERSESSION_REBIND_ARTIFACT_PATH
            + ", authorizing exactly one real execution pass of "
            "--holdout-supersession-record. "
            "The artifact's own path is fixed and is never a CLI input -- only this expected "
            "digest is, and it is deliberately delivered out of band rather than read from "
            "the artifact. Required whenever --holdout-supersession-record is given, "
            "including with --preflight-only: the prepared record's own binding condition "
            "C-1 withholds ANY real preflight or execution until a fresh Cowork rebind "
            "exists, and a real preflight reads and reconstructs from the sealed "
            "final-holdout window. --preflight-only still never performs or authorizes "
            "execution, and even a fully verified rebind does not yet enable real execution "
            "in this CLI -- see main()'s own fail-closed refusal."
        ),
    )
    return parser


def _current_runner_sha256() -> str:
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def _authenticate_supersession_prepared_record(
    holdout_supersession_record_path: Path,
) -> tuple[dict[str, object], bytes, str, str]:
    """Validates that `holdout_supersession_record_path`'s own on-disk bytes
    are exactly the current, freshly-computed PRE-PREFLIGHT supersession
    authority record (`build_pre_preflight_supersession_authority_record`,
    schema-A) -- any divergence at all (tampered bytes, a tampered digest, a
    changed bound identity, or `scripts/run_validation.py` itself having
    changed since this record was last regenerated, i.e. the harness is not
    freshly rebound) refuses here. Never compares against the distinct
    post-preflight/execution-evidence schema
    (`build_holdout_supersession_record`, schema-B). Once the exact expected
    bytes are confirmed, this also re-verifies that
    `_SUPERSESSION_BOUND_RUN_KEY_ENTRIES`' own sealed_run_key_digest values
    still exactly equal `_SUPERSESSION_APPROVED_RUN_KEY_DIGESTS` -- the
    latter, not a set re-derived from the former, is the authoritative
    expected set later passed to the real, real-seal-reading
    `verify_and_reconstruct_holdout_supersession` (approval condition C-4).

    Reads nothing but the caller's record path and this runner's own bytes:
    no production seal, no git subprocess, no writes. Returns the freshly
    rendered record core, the *exact authenticated record bytes* it just
    compared (what binds every later provenance check to this invocation's
    own record rather than to whatever happens to sit at the fixed
    repository path), that record's canonical payload digest, and this
    runner's current sha256."""
    record_path = _require_local_file(
        holdout_supersession_record_path, "--holdout-supersession-record"
    )
    on_disk_bytes = record_path.read_bytes()
    current_runner_sha256 = _current_runner_sha256()
    expected_core = build_pre_preflight_supersession_authority_record(
        post_implementation_runner_sha256=current_runner_sha256
    )
    expected_bytes = render_pre_preflight_supersession_authority_record(expected_core)
    if on_disk_bytes != expected_bytes:
        raise HoldoutSupersessionError(
            f"{record_path}: does not match the exact expected pre-preflight supersession "
            "authority record -- tampered bytes/digest, a changed bound identity, or "
            "scripts/run_validation.py has changed since this record was last regenerated "
            "(the harness is not freshly rebound); refusing before reading any seal"
        )
    bound_run_key_digests = frozenset(
        entry["sealed_run_key_digest"] for entry in _SUPERSESSION_BOUND_RUN_KEY_ENTRIES
    )
    if bound_run_key_digests != _SUPERSESSION_APPROVED_RUN_KEY_DIGESTS:
        raise HoldoutSupersessionError(
            "_SUPERSESSION_BOUND_RUN_KEY_ENTRIES sealed_run_key_digest values do not exactly "
            "equal _SUPERSESSION_APPROVED_RUN_KEY_DIGESTS -- refusing before reading any seal"
        )
    payload_sha256 = pre_preflight_supersession_authority_payload_sha256(expected_core)
    return expected_core, on_disk_bytes, payload_sha256, current_runner_sha256


def authorize_holdout_supersession_rebind(
    *,
    holdout_supersession_record_path: Path,
    expected_rebind_artifact_sha256: str,
) -> HoldoutSupersessionRebindAuthority:
    """The complete rebind authority gate, and the *only* gate any real
    preflight or execution passes through before the production
    final-holdout seal is opened.

    The prepared record itself states the reason this exists: implementing
    the supersession changed this runner's bytes away from the bytes
    Cowork's approval bound, so a fresh Cowork adjudication/rebind is
    required before ANY real preflight or execution -- not merely before the
    write-bearing execution pass. Reading and reconstructing from the sealed
    final-holdout window is itself a privileged act against a
    capital-safety-sealed artifact, so it happens only downstream of this.

    In order, all from committed repository bytes and fixed module
    constants:

    1. `_authenticate_supersession_prepared_record` -- the on-disk prepared
       record is byte-identical to what the production builder regenerates
       from the committed constants and this runner's own current bytes, and
       the bound run keys still equal the approved 15.
    2. `_verify_supersession_dual_authority_bytes` -- Mark's authorization
       and Cowork's original adjudication approval are re-hashed from their
       exact on-disk bytes.
    3. `load_and_verify_holdout_supersession_rebind_artifact` -- the
       committed Cowork rebind artifact at its one fixed lexical path is
       hashed against the independently supplied expected digest,
       byte-compared to its raw blob at a once-captured HEAD, bound
       semantically to this exact runner sha256, this record's own payload
       digest, both dual-authority digests, the full approved scope and one
       -- and only one -- execution pass, and proved to name a strict
       predecessor implementation commit already carrying this exact runner
       and this exact prepared record byte-identically.

    Writes nothing, launches no validation runner, and never touches
    `_HOLDOUT_SEAL_REGISTRY_ROOT`. An invalid, absent, stale, or tampered
    rebind therefore refuses strictly before any production seal access."""
    (
        prepared_record,
        authenticated_record_bytes,
        payload_sha256,
        current_runner_sha256,
    ) = _authenticate_supersession_prepared_record(holdout_supersession_record_path)
    mark_authorization_sha256, cowork_approval_sha256 = _verify_supersession_dual_authority_bytes()
    (
        rebind_approval,
        head_commit,
        implementation_commit,
    ) = load_and_verify_holdout_supersession_rebind_artifact(
        expected_artifact_sha256=expected_rebind_artifact_sha256,
        governing_record_payload_sha256=payload_sha256,
        authenticated_prepared_record_bytes=authenticated_record_bytes,
        current_runner_sha256=current_runner_sha256,
        expected_mark_authorization_sha256=mark_authorization_sha256,
        expected_cowork_approval_sha256=cowork_approval_sha256,
        expected_sealed_engine_version=_SUPERSESSION_SEALED_ENGINE_VERSION,
        expected_target_engine_version=_SUPERSESSION_TARGET_ENGINE_VERSION,
        expected_validation_policy_sha256=_SUPERSESSION_VALIDATION_POLICY_SHA256,
        expected_dataset_manifest_sha256=_SUPERSESSION_DATASET_MANIFEST_SHA256,
        expected_original_seal_payload_sha256=_SUPERSESSION_ORIGINAL_SEAL_PAYLOAD_SHA256,
        expected_worker_count=_SUPERSESSION_WORKER_COUNT,
        expected_run_key_digests=frozenset(_SUPERSESSION_APPROVED_RUN_KEY_DIGESTS),
    )
    return HoldoutSupersessionRebindAuthority(
        prepared_record=prepared_record,
        authenticated_record_bytes=authenticated_record_bytes,
        payload_sha256=payload_sha256,
        current_runner_sha256=current_runner_sha256,
        mark_authorization_sha256=mark_authorization_sha256,
        cowork_approval_sha256=cowork_approval_sha256,
        rebind_approval=rebind_approval,
        head_commit=head_commit,
        implementation_commit=implementation_commit,
    )


def _reconstruct_authorized_holdout_supersession(
    *,
    manifest_sha256: str,
    validation_policy_sha256: str,
    worker_count: int | None,
    current_engine_version: str,
) -> tuple[dict, tuple[ReconstructedHoldoutRunKey, ...]]:
    """The one production seal read: reconstructs the 15 approved run keys
    from the real final-holdout seal against the fixed module constants
    (never caller-supplied expectations). Deliberately a separate, private
    function with no authority arguments at all, so the *only* way to reach
    it is downstream of `authorize_holdout_supersession_rebind` -- there is
    no code path that reads the production seal without the rebind gate
    having already passed. Zero writes."""
    return verify_and_reconstruct_holdout_supersession(
        manifest_sha256=manifest_sha256,
        validation_policy_sha256=validation_policy_sha256,
        worker_count=worker_count,
        current_engine_version=current_engine_version,
        expected_dataset_manifest_sha256=_SUPERSESSION_DATASET_MANIFEST_SHA256,
        expected_original_seal_payload_sha256=_SUPERSESSION_ORIGINAL_SEAL_PAYLOAD_SHA256,
        expected_sealed_engine_version=_SUPERSESSION_SEALED_ENGINE_VERSION,
        expected_target_engine_version=_SUPERSESSION_TARGET_ENGINE_VERSION,
        expected_validation_policy_sha256=_SUPERSESSION_VALIDATION_POLICY_SHA256,
        expected_worker_count=_SUPERSESSION_WORKER_COUNT,
        expected_run_key_digests=_SUPERSESSION_APPROVED_RUN_KEY_DIGESTS,
    )


def _run_holdout_supersession_preflight(
    *,
    manifest_sha256: str,
    validation_policy_sha256: str,
    worker_count: int | None,
    current_engine_version: str,
    holdout_supersession_record_path: Path,
    expected_rebind_artifact_sha256: str,
) -> tuple[dict, tuple[ReconstructedHoldoutRunKey, ...], HoldoutSupersessionRebindAuthority]:
    """Authority first, seal second -- the ordering both the CLI's
    `--preflight-only` branch and the callable execution boundary share.

    `authorize_holdout_supersession_rebind` must fully succeed before
    `_reconstruct_authorized_holdout_supersession` reads a single byte of
    the production final-holdout seal, so an absent, stale, malformed,
    wrong-digest, wrong-binding or non-predecessor rebind refuses with the
    seal still shut. Zero writes and no subprocess validation-runner launch
    in every case; the only subprocesses involved at all are the read-only
    git plumbing calls the rebind gate itself makes.

    Returns the real seal payload, the reconstructed run keys, and the
    rebind authority that permitted the read."""
    rebind_authority = authorize_holdout_supersession_rebind(
        holdout_supersession_record_path=holdout_supersession_record_path,
        expected_rebind_artifact_sha256=expected_rebind_artifact_sha256,
    )
    seal_payload, reconstructed = _reconstruct_authorized_holdout_supersession(
        manifest_sha256=manifest_sha256,
        validation_policy_sha256=validation_policy_sha256,
        worker_count=worker_count,
        current_engine_version=current_engine_version,
    )
    return seal_payload, reconstructed, rebind_authority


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

        if (
            args.preflight_only
            or args.holdout_supersession_record is not None
            or args.holdout_supersession_rebind_sha256 is not None
        ):
            # Task 8 Option E supersession: entirely separate from the
            # ordinary Pass A1/A2/final-holdout pipeline below -- never
            # calls run_validation, never re-selects a candidate, never
            # writes to the ordinary per-dataset seal/marker/completion
            # namespace. Any one of the three supersession options is
            # sufficient to enter this guard processing -- an invalid
            # combination must refuse here, never fall through below.
            if args.preflight_only and args.holdout_supersession_record is None:
                raise RunValidationInputError(
                    "--preflight-only and --holdout-supersession-record must be given "
                    "together -- refusing"
                )
            if args.preflight_only and args.holdout_supersession_rebind_sha256 is None:
                raise RunValidationInputError(
                    "--preflight-only requires --holdout-supersession-rebind-sha256 -- a "
                    "real preflight reads and reconstructs from the sealed final-holdout "
                    "window, and binding condition C-1 withholds any real preflight until a "
                    "fresh Cowork rebind exists; refusing"
                )
            if (
                args.holdout_supersession_rebind_sha256 is not None
                and args.holdout_supersession_record is None
            ):
                raise RunValidationInputError(
                    "--holdout-supersession-rebind-sha256 requires --holdout-supersession-"
                    "record -- refusing"
                )
            record_path = _reject_url_and_resolve(
                args.holdout_supersession_record, "--holdout-supersession-record"
            )
            policy = _load_validation_config(validation_config_path)
            manifest = _load_dataset_manifest(dataset_manifest_path)
            policy_sha256 = _policy_sha256(policy)
            manifest_sha256 = _manifest_sha256(manifest)
            current_engine_version = _engine_version()
            if args.preflight_only:
                # Authority first, seal second: the committed Cowork rebind
                # artifact is authenticated inside
                # _run_holdout_supersession_preflight before it reads or
                # reconstructs anything from the production final-holdout
                # seal. Still zero writes and no validation-runner
                # subprocess, and it never performs or authorizes execution.
                _, reconstructed, _ = _run_holdout_supersession_preflight(
                    manifest_sha256=manifest_sha256,
                    validation_policy_sha256=policy_sha256,
                    worker_count=policy.worker_count,
                    current_engine_version=current_engine_version,
                    holdout_supersession_record_path=record_path,
                    expected_rebind_artifact_sha256=args.holdout_supersession_rebind_sha256,
                )
                print(
                    "holdout supersession preflight succeeded: "
                    f"{len(reconstructed)} exact final_holdout run keys reconstructed; zero "
                    "writes performed"
                )
                return 0

            # Actual execution attempt (--preflight-only not given): the
            # fresh Cowork runner-hash rebind is mandatory (approval
            # condition C-1) and is enforced for real here, not merely
            # documented -- the whole authority chain runs through
            # authorize_holdout_supersession_execution, exactly as
            # execute_holdout_supersession itself does. Real execution
            # wiring (a real ValidationRunner/build_request over real
            # historical data) does not exist in this CLI yet, so even a
            # fully authorized rebind still refuses below: fail-closed for
            # now, reachable only once that wiring lands.
            if args.holdout_supersession_rebind_sha256 is None:
                raise HoldoutSupersessionError(
                    "Task 8 Option E execution requires --holdout-supersession-rebind-sha256 "
                    "-- no independently supplied expected digest for the committed Cowork "
                    f"rebind artifact {_SUPERSESSION_REBIND_ARTIFACT_PATH} was given; refusing"
                )
            authorize_holdout_supersession_execution(
                manifest_sha256=manifest_sha256,
                validation_policy_sha256=policy_sha256,
                worker_count=policy.worker_count,
                current_engine_version=current_engine_version,
                holdout_supersession_record_path=record_path,
                expected_rebind_artifact_sha256=args.holdout_supersession_rebind_sha256,
            )
            raise HoldoutSupersessionError(
                "Task 8 Option E real execution wiring is not yet implemented in this CLI -- "
                "a fully authorized rebind is necessary but not sufficient until that wiring "
                "lands; refusing"
            )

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
