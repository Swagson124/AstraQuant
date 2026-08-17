"""Phase 9 Task 5: deterministic cache identity plus a resumable,
process-isolated validation scheduler.

`build_validation_run_key` derives the exact SHA-256 identity of one
candidate's replay through one fold at one cost multiplier -- validation
policy, dataset manifest, fold, candidate config, backtest config, cost
multiplier, and *content-derived* engine/provenance versions (design doc,
"Deterministic scheduling and cache"). Neither `engine_version` nor
`provenance_version` is ever a hand-picked literal: `provenance_version`
reuses `tradebot.backtest.artifacts`'s own canonical `BacktestRunProvenance`
reconstruction (the same content this codebase's Phase 8 `build_run_id`
already hashes), and `engine_version` hashes the current source bytes of the
complete authoritative transitive closure reachable from the one shared
engine/risk/gateway/simulator entrypoints (`tradebot.core.engine`,
`tradebot.execution.admission_gateway`,
`tradebot.execution.admission.risk_context_service`,
`tradebot.backtest.execution`, `tradebot.backtest.runner`,
`tradebot.backtest.portfolio`, `tradebot.backtest.costs`,
`tradebot.backtest.metrics`, `tradebot.backtest.artifacts`,
`tradebot.core.identity`, `tradebot.core.models`,
`tradebot.core.scaled_decimal`, `tradebot.core.timeframe`) plus
`scripts/run_backtest.py` itself. The closure is discovered, never
hand-picked, by recursively parsing every entrypoint's own `import
tradebot....`/`from tradebot.... import ...` statements with `ast`
(`_transitive_tradebot_module_closure`) -- so every genuinely imported risk
evaluator, execution/control adapter or store (e.g. every
`tradebot/risk/*.py` submodule, `protective_exit_handoff_store`,
`execution_lifecycle_store`, ...) is picked up automatically, together with
every `tradebot/strategies/*.py` file (discovered by listing that package's
own directory, since strategies are loaded dynamically by name rather than
statically imported) and `artifacts.py`'s own
`RUN_ID_SCHEMA_VERSION`/`ARTIFACT_SCHEMA_VERSION` constants. The hashed
payload is an *ordered list of (source identity, digest) pairs* sorted by
identity -- never a bare sorted list of digests alone -- so swapping two
authoritative modules' own byte content between their two distinct paths
always changes `engine_version`, even though the same multiset of digests
would otherwise reappear; nothing in this module invents its own separate
engine-version scheme, and no strategy/risk/adapter module name is ever
hardcoded into the closure walk itself.

`ValidationRunner.run` deduplicates requests by `run_key.digest`, reuses only
a cached run directory whose receipt and artifacts both fully re-verify
(`artifact_reader.read_verified_backtest_artifacts`), and launches every
remaining candidate as a fresh, explicitly-scrubbed-environment subprocess of
`scripts/run_backtest.py` -- never a shell, never the parent's full
`os.environ` -- through a bounded `ProcessPoolExecutor`. Every receipt is
written once via sibling-temp-file atomic replacement; the final returned
tuple is always sorted by `run_key.digest`, so worker completion order can
never affect it. No semantic failure (a nonzero `run_backtest.py` exit, or a
malformed/missing output) is ever automatically retried -- it propagates as
`ValidationRunError` and the caller decides what to do next.

Pure-of-secrets module: no `.env` read, no broker SDK import, no network
call of its own -- its only external I/O is the explicit `subprocess.run`
launch of the already-audited local `scripts/run_backtest.py` CLI.
"""

from __future__ import annotations

import ast
import hashlib
import importlib
import inspect
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from concurrent.futures import Executor, ProcessPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path, PosixPath, WindowsPath

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.backtest.artifact_reader import (
    ArtifactIntegrityError,
    VerifiedBacktestArtifacts,
    read_verified_backtest_artifacts,
)
from tradebot.backtest.artifacts import (
    ARTIFACT_SCHEMA_VERSION,
    RUN_ID_SCHEMA_VERSION,
    BacktestRunProvenance,
    _reconstruct_canonical_provenance,
    build_run_id,
)
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.runner import (
    RunBacktestInputError,
    _copy_exact_bytes,
    _snapshot_data_paths,
    _snapshot_runtime_config_dir,
)
from tradebot.backtest.validation_models import (
    ValidationRunKey,
    ValidationRunReceipt,
    _require_sha256,
    _revalidate_validation_run_key,
    _validation_run_key_digest,
)

__all__ = [
    "ValidationRunError",
    "ValidationRunRequest",
    "ValidationRunner",
    "build_validation_run_key",
    "hash_config_file",
    "hash_materialized_data",
    "hash_runtime_config_dir",
]

_CONCRETE_PATH_TYPES = (PosixPath, WindowsPath)
_REPO_ROOT = Path(__file__).resolve().parents[3]
_DEFAULT_RUN_BACKTEST_SCRIPT = _REPO_ROOT / "scripts" / "run_backtest.py"

_ENGINE_SOURCE_MODULES = (
    "tradebot.core.engine",
    "tradebot.execution.admission_gateway",
    "tradebot.execution.admission.risk_context_service",
    "tradebot.backtest.execution",
    "tradebot.backtest.runner",
    "tradebot.backtest.portfolio",
    "tradebot.backtest.costs",
    "tradebot.backtest.metrics",
    "tradebot.backtest.artifacts",
    "tradebot.core.identity",
    "tradebot.core.models",
    "tradebot.core.scaled_decimal",
    "tradebot.core.timeframe",
)
"""The explicit authoritative closure entrypoints (design doc's "engine,
metrics, artifacts, runner and gateway" plus "core identity/models/scaled-
decimal/timeframe"). `_engine_version` walks the real transitive
`tradebot.*` import graph rooted at these entrypoints -- every risk
evaluator, execution/control adapter, and store genuinely imported from
here is discovered automatically, never hand-picked one at a time."""

_ALLOWED_ENV_KEYS = (
    "SystemRoot",
    "windir",
    "TEMP",
    "TMP",
    "PATHEXT",
    "COMSPEC",
    "PATH",
)
"""The one explicit environment-variable allowlist every candidate
subprocess is launched with -- never `os.environ.copy()`. Nothing that
could carry a credential (`.env` content, an Alpaca key, ...) is ever on
this list; every entry here exists purely so the child Python interpreter
and its own `tempfile`/DLL-loading machinery can function on this
repository's Windows development environment."""

_RECEIPT_FILE_NAME = "receipt.json"
_VALIDATION_RUN_KEY_ARTIFACT_FILE_NAME = "validation_run_key.json"
_RENAME_MAX_ATTEMPTS = 5
_RENAME_RETRY_DELAY_SECONDS = 0.05
_INPUT_SNAPSHOT_DIR_PREFIX = "tradebot-validation-input-snapshot-"


class ValidationRunError(Exception):
    """Raised when one candidate's fresh subprocess replay itself fails
    (nonzero exit, or a missing/ambiguous output directory) -- a semantic
    failure this scheduler never automatically retries."""


_RISK_PACKAGE_PREFIX = "tradebot.risk."
_STRATEGIES_PACKAGE_NAME = "tradebot.strategies"
_RISK_CONTEXT_SERVICE_MODULE = "tradebot.execution.admission.risk_context_service"


def _module_source_path(module_name: str) -> Path:
    module = importlib.import_module(module_name)
    return Path(inspect.getsourcefile(module))


def _risk_submodules_imported_by(module_name: str) -> tuple[str, ...]:
    """Every distinct `tradebot.risk.<name>` submodule `module_name` itself
    imports via `from tradebot.risk.<name> import ...`, discovered by
    parsing that module's own source with `ast` -- never a hand-picked
    literal list, so a future import this module's own authors add is
    automatically picked up without an engine-version code change."""
    source_path = _module_source_path(module_name)
    tree = ast.parse(source_path.read_text(encoding="utf-8"), filename=str(source_path))
    names: set[str] = set()
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.ImportFrom)
            and node.module is not None
            and node.module.startswith(_RISK_PACKAGE_PREFIX)
        ):
            names.add(node.module)
    return tuple(sorted(names))


def _strategy_source_module_names() -> tuple[str, ...]:
    """Every `tradebot/strategies/*.py` module name, discovered by listing
    that package's own directory -- never a hand-picked literal list."""
    strategies_package = importlib.import_module(_STRATEGIES_PACKAGE_NAME)
    strategies_dir = Path(strategies_package.__file__).resolve().parent
    return tuple(
        f"{_STRATEGIES_PACKAGE_NAME}.{path.stem}"
        for path in sorted(strategies_dir.glob("*.py"))
        if path.stem != "__init__"
    )


def _direct_tradebot_imports(module_name: str) -> tuple[str, ...]:
    """Every `tradebot`/`tradebot.*` name `module_name` itself imports at
    module scope, discovered by parsing its own source with `ast` -- never
    a hand-picked literal list. `from tradebot.pkg import submodule`
    (package-relative submodule import, e.g. `from tradebot.execution.
    admission import phase7d_schema`) is distinguished from an ordinary
    `from tradebot.pkg.module import Name` value import by actually trying
    to import `tradebot.pkg.submodule`: only a name that is itself a real,
    importable module is ever added as its own closure node."""
    source_path = _module_source_path(module_name)
    tree = ast.parse(source_path.read_text(encoding="utf-8"), filename=str(source_path))
    names: set[str] = set()
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.ImportFrom)
            and node.level == 0
            and node.module is not None
            and (node.module == "tradebot" or node.module.startswith("tradebot."))
        ):
            names.add(node.module)
            for alias in node.names:
                candidate = f"{node.module}.{alias.name}"
                try:
                    importlib.import_module(candidate)
                except ImportError:
                    continue
                names.add(candidate)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "tradebot" or alias.name.startswith("tradebot."):
                    names.add(alias.name)
    return tuple(sorted(names))


def _transitive_tradebot_module_closure(entry_module_names: tuple[str, ...]) -> frozenset[str]:
    """Every `tradebot.*` module reachable from `entry_module_names` by
    repeatedly following real module-scope imports (`_direct_tradebot_
    imports`) -- the complete authoritative transitive closure, discovered
    purely from the actual import graph, never a hand-picked list. A
    genuine edit that adds a new import anywhere in this reachable graph
    (a new risk evaluator, a new execution/control adapter or store, ...)
    is therefore always picked up automatically."""
    visited: set[str] = set()
    frontier = list(entry_module_names)
    while frontier:
        name = frontier.pop()
        if name in visited:
            continue
        visited.add(name)
        for imported in _direct_tradebot_imports(name):
            if imported not in visited:
                frontier.append(imported)
    return frozenset(visited)


def _engine_version() -> str:
    module_names: set[str] = set(_transitive_tradebot_module_closure(_ENGINE_SOURCE_MODULES))
    module_names.update(_strategy_source_module_names())
    ordered_module_names = sorted(module_names)
    source_digests = [
        {
            "identity": name,
            "digest": hashlib.sha256(_module_source_path(name).read_bytes()).hexdigest(),
        }
        for name in ordered_module_names
    ]
    run_backtest_script = _DEFAULT_RUN_BACKTEST_SCRIPT.resolve()
    source_digests.append(
        {
            "identity": run_backtest_script.relative_to(_REPO_ROOT).as_posix(),
            "digest": hashlib.sha256(run_backtest_script.read_bytes()).hexdigest(),
        }
    )
    source_digests.sort(key=lambda entry: entry["identity"])
    payload = {
        "artifact_schema_version": ARTIFACT_SCHEMA_VERSION,
        "source_digests": source_digests,
        "run_id_schema_version": RUN_ID_SCHEMA_VERSION,
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _provenance_version(provenance: BacktestRunProvenance) -> str:
    canonical = _reconstruct_canonical_provenance(provenance)
    payload = {
        "run_id_schema_version": RUN_ID_SCHEMA_VERSION,
        "provenance": canonical.model_dump(mode="json"),
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def hash_materialized_data(data_paths: tuple[Path, ...]) -> str:
    """The exact content hash of one candidate's own immutable materialized
    bar-data inputs (Phase 9 Packet B v6c remediation) -- an ordered list of
    each `data_paths` entry's own SHA-256 (order matters: two requests
    supplying the identical file set in a different order are genuinely
    different inputs to `run_backtest`'s own ordered `--data` argv), never a
    caller-supplied path string. Callers materialize `data_paths` from a
    single already-snapshotted read (see `scripts/run_validation.py`'s own
    dataset-snapshot step) and hash the exact bytes just written -- never a
    later, independent re-read of a caller-supplied mutable source path."""
    digests = [
        {"index": index, "digest": _sha256_bytes(path.read_bytes())}
        for index, path in enumerate(data_paths)
    ]
    payload = json.dumps(digests, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return _sha256_bytes(payload)


def hash_config_file(config_path: Path) -> str:
    """The exact content hash of one candidate's own materialized `--config`
    YAML file (Phase 9 Packet B v6c remediation) -- `config_path`'s own
    exact bytes, never the in-memory `BacktestConfig` model
    `backtest_config_sha256` is independently derived from. Callers
    materialize `config_path` from a single already-written file and hash
    the exact bytes just written -- never a later, independent re-read of a
    caller-supplied mutable source path."""
    return _sha256_bytes(config_path.read_bytes())


def hash_runtime_config_dir(directory: Path) -> str:
    """The exact content hash of one candidate's own generated
    `runtime_config_dir` (Phase 9 Packet B v6c remediation) --
    `settings.yaml`/`risk.yaml`/every `strategies/*.yaml` file's own exact
    bytes, identified by its posix-relative path (never a bare file list,
    so two directories with the identical file set under different
    relative names can never collide)."""
    entries: list[dict[str, str]] = [
        {"path": name, "digest": _sha256_bytes((directory / name).read_bytes())}
        for name in ("settings.yaml", "risk.yaml")
    ]
    strategies_dir = directory / "strategies"
    if strategies_dir.is_dir():
        for strategy_path in sorted(strategies_dir.glob("*.yaml")):
            relative = strategy_path.relative_to(directory).as_posix()
            entries.append({"path": relative, "digest": _sha256_bytes(strategy_path.read_bytes())})
    entries.sort(key=lambda entry: entry["path"])
    payload = json.dumps(entries, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return _sha256_bytes(payload)


def _backtest_config_sha256(backtest_config: BacktestConfig) -> str:
    """The exact canonical hash `ValidationRunKey.backtest_config_sha256`
    binds -- shared by `build_validation_run_key` (computed from the
    caller's in-memory config) and `ValidationRunner._verified_cached_
    receipt` (recomputed from a cached run_dir's own re-verified
    `config.json`), so both sides can never independently drift from the
    same canonicalization."""
    if type(backtest_config) is not BacktestConfig:
        raise ValueError(
            f"_backtest_config_sha256: backtest_config must be an exact BacktestConfig, got "
            f"{type(backtest_config)!r}"
        )
    canonical_backtest_config = BacktestConfig.model_validate(
        backtest_config.model_dump(mode="python")
    )
    return hashlib.sha256(
        json.dumps(
            canonical_backtest_config.model_dump(mode="json"),
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()


def _require_artifact_config_and_provenance_match(
    verified: VerifiedBacktestArtifacts, run_key: ValidationRunKey, *, context: str
) -> None:
    """Requires `verified`'s own re-parsed `config`/`provenance` to hash to
    exactly `run_key.backtest_config_sha256`/`run_key.provenance_version` --
    shared by `_run_candidate_subprocess` (applied immediately after a
    *fresh* run's own artifacts are first verified, before the sidecar/
    receipt are ever written) and `ValidationRunner._verified_cached_
    receipt` (applied to a *cached* run's re-verified artifacts), so both
    call sites can never independently drift.

    `ValidationRunRequest`'s own construction-time validator only re-hashes
    `config_path`/`runtime_config_dir`'s raw *bytes* against `run_key.
    config_sha256`/`runtime_config_sha256` -- it has no way to catch a
    caller-supplied `backtest_config`/`provenance` object (passed to
    `build_validation_run_key`) whose *semantic* content disagrees with
    what genuinely parsing those same files would yield. Without this
    check, that mismatch would previously go uncaught on a run's first,
    fresh launch -- only ever surfacing on a *second* request for the same
    digest, once `_verified_cached_receipt` re-parsed the already-written
    artifacts."""
    if _backtest_config_sha256(verified.result.config) != run_key.backtest_config_sha256:
        raise ArtifactIntegrityError(
            f"{context}: artifact config.json does not hash to run_key.backtest_config_sha256"
        )
    if _provenance_version(verified.provenance) != run_key.provenance_version:
        raise ArtifactIntegrityError(
            f"{context}: artifact provenance.json does not hash to run_key.provenance_version"
        )


def build_validation_run_key(
    *,
    strategy_name: str,
    validation_policy_sha256: str,
    dataset_manifest_sha256: str,
    fold_sha256: str,
    candidate_hash: str,
    backtest_config: BacktestConfig,
    config_sha256: str,
    data_sha256: str,
    runtime_config_sha256: str,
    cost_multiplier: int,
    provenance: BacktestRunProvenance,
    run_stage: str,
    replay_start: datetime,
    replay_end: datetime,
    score_start: datetime | None = None,
    score_end: datetime | None = None,
) -> ValidationRunKey:
    """Builds the deterministic identity of one candidate's replay through
    one fold at one cost multiplier -- see module docstring for
    `engine_version`/`provenance_version`'s own content-derived provenance.

    `run_stage`/`replay_start`/`replay_end`/`score_start`/`score_end`
    (Phase 9 Packet B v6a remediation, invariant (A)) are required,
    digest-bound identity inputs -- see `ValidationRunKey`'s own docstring
    for why an unscored training/inner-validation replay and a protected
    outer-OOS/final-holdout replay of the identical candidate/fold/cost-
    multiplier combination must never alias without them.

    `config_sha256`/`data_sha256`/`runtime_config_sha256` (Phase 9 Packet B
    v6c remediation) are required, digest-bound identity inputs too --
    `hash_config_file`/`hash_materialized_data`/`hash_runtime_config_dir`'s
    own exact content hash of this request's own already-materialized
    `--config` file/bar-data/runtime-config inputs. Callers compute them
    once, from the exact bytes they just wrote (never a later independent
    re-read of a caller-supplied source path)."""
    if type(backtest_config) is not BacktestConfig:
        raise ValueError(
            f"build_validation_run_key: backtest_config must be an exact BacktestConfig, "
            f"got {type(backtest_config)!r}"
        )
    backtest_config_sha256 = _backtest_config_sha256(backtest_config)
    if type(provenance) is not BacktestRunProvenance:
        raise ValueError(
            f"build_validation_run_key: provenance must be an exact BacktestRunProvenance, "
            f"got {type(provenance)!r}"
        )
    _require_sha256("build_validation_run_key: config_sha256", config_sha256)
    _require_sha256("build_validation_run_key: data_sha256", data_sha256)
    _require_sha256("build_validation_run_key: runtime_config_sha256", runtime_config_sha256)

    engine_version = _engine_version()
    provenance_version = _provenance_version(provenance)

    provisional = ValidationRunKey.model_construct(
        strategy_name=strategy_name,
        validation_policy_sha256=validation_policy_sha256,
        dataset_manifest_sha256=dataset_manifest_sha256,
        fold_sha256=fold_sha256,
        candidate_hash=candidate_hash,
        backtest_config_sha256=backtest_config_sha256,
        config_sha256=config_sha256,
        data_sha256=data_sha256,
        runtime_config_sha256=runtime_config_sha256,
        cost_multiplier=cost_multiplier,
        engine_version=engine_version,
        provenance_version=provenance_version,
        run_stage=run_stage,
        replay_start=replay_start,
        replay_end=replay_end,
        score_start=score_start,
        score_end=score_end,
        digest="0" * 64,
    )
    digest = _validation_run_key_digest(provisional)
    return ValidationRunKey(
        strategy_name=strategy_name,
        validation_policy_sha256=validation_policy_sha256,
        dataset_manifest_sha256=dataset_manifest_sha256,
        fold_sha256=fold_sha256,
        candidate_hash=candidate_hash,
        backtest_config_sha256=backtest_config_sha256,
        config_sha256=config_sha256,
        data_sha256=data_sha256,
        runtime_config_sha256=runtime_config_sha256,
        cost_multiplier=cost_multiplier,
        engine_version=engine_version,
        provenance_version=provenance_version,
        run_stage=run_stage,
        replay_start=replay_start,
        replay_end=replay_end,
        score_start=score_start,
        score_end=score_end,
        digest=digest,
    )


class ValidationRunRequest(BaseModel):
    """One candidate's already-materialized local inputs, ready to launch
    as a fresh `scripts/run_backtest.py` subprocess: an explicit
    `BacktestConfig` YAML file, one or more local fold-scoped JSONL bar
    files, and a candidate runtime-config directory (`settings.yaml`,
    `risk.yaml`, `strategies/`) with exactly the strategy under test
    enabled at its candidate parameters. `run_key` is this request's own
    already-computed cache identity (`build_validation_run_key`).

    `score_start`/`score_end` (Phase 9 Packet B, both-or-neither) is an
    optional half-open scoring window forwarded verbatim to `scripts/
    run_backtest.py`'s own `--score-start`/`--score-end` flags -- see
    `runner.run_backtest`'s own "Scoring-window replay" docstring section.
    `None`/`None` (the default) matches every pre-existing caller's exact
    behavior. This request's own `data_paths` are expected to already span
    the full replay window (e.g. canonical anchor through fold end for a
    protected outer-OOS/final-holdout request) whenever a scoring window is
    supplied -- this model does not itself enforce that relationship, since
    it has no fold/policy context of its own; the caller (`scripts/
    run_validation.py`) owns building a request whose `data_paths` and
    scoring window are mutually consistent."""

    model_config = ConfigDict(frozen=True, extra="forbid", arbitrary_types_allowed=True)

    run_key: ValidationRunKey
    config_path: Path
    data_paths: tuple[Path, ...]
    runtime_config_dir: Path
    score_start: datetime | None = None
    score_end: datetime | None = None

    @model_validator(mode="after")
    def _validate(self) -> ValidationRunRequest:
        if type(self.config_path) not in _CONCRETE_PATH_TYPES:
            raise ValueError(
                f"ValidationRunRequest.config_path must be a concrete Path, "
                f"got {type(self.config_path)!r}"
            )
        if type(self.data_paths) is not tuple or not self.data_paths:
            raise ValueError("ValidationRunRequest.data_paths must be a non-empty tuple")
        for entry in self.data_paths:
            if type(entry) not in _CONCRETE_PATH_TYPES:
                raise ValueError(
                    f"ValidationRunRequest.data_paths entries must be concrete Path, got "
                    f"{type(entry)!r}"
                )
        if type(self.runtime_config_dir) not in _CONCRETE_PATH_TYPES:
            raise ValueError(
                f"ValidationRunRequest.runtime_config_dir must be a concrete Path, got "
                f"{type(self.runtime_config_dir)!r}"
            )
        if (self.score_start is None) != (self.score_end is None):
            raise ValueError(
                "ValidationRunRequest.score_start and score_end must both be provided or both "
                f"omitted, got score_start={self.score_start!r} score_end={self.score_end!r}"
            )
        if self.score_start is not None:
            for name, value in (("score_start", self.score_start), ("score_end", self.score_end)):
                if value.tzinfo is None or value.utcoffset() != timedelta(0):
                    raise ValueError(
                        f"ValidationRunRequest.{name} must be timezone-aware UTC, got {value!r}"
                    )
            if self.score_end <= self.score_start:
                raise ValueError(
                    f"ValidationRunRequest.score_end ({self.score_end!r}) must be after "
                    f"score_start ({self.score_start!r})"
                )
        # Phase 9 Packet B v6a remediation, invariant (A): `run_key` is
        # bottom-up canonically reconstructed here (never trusted as
        # already-validated -- an instance handed in via `model_construct`/
        # `model_copy` carries the exact right `type()` while skipping its
        # own validators) and this request's own `score_start`/`score_end`
        # must exactly agree with the identity `run_key` itself carries --
        # ordinary construction of `ValidationRunRequest` therefore always
        # catches request/key disagreement before this request ever reaches
        # grouping, cache lookup, work-dir creation, or subprocess launch.
        canonical_run_key = _revalidate_validation_run_key(self.run_key)
        if (canonical_run_key.score_start, canonical_run_key.score_end) != (
            self.score_start,
            self.score_end,
        ):
            raise ValueError(
                "ValidationRunRequest.score_start/score_end must exactly match "
                f"run_key.score_start/score_end: request carries "
                f"({self.score_start!r}, {self.score_end!r}), run_key carries "
                f"({canonical_run_key.score_start!r}, {canonical_run_key.score_end!r})"
            )
        # Phase 9 Packet B v6c remediation: this request's own already-
        # materialized `config_path`/`data_paths`/`runtime_config_dir` bytes
        # are re-hashed from disk on every ordinary reconstruction of this
        # model -- including `ValidationRunner.run`'s own bottom-up rebuild
        # immediately before grouping/cache lookup/subprocess launch -- and
        # must exactly match `run_key.config_sha256`/`run_key.data_sha256`/
        # `run_key.runtime_config_sha256`. A mutation landing on any of the
        # three paths after `run_key` was first built (or any other
        # disagreement between them) fails closed here, before this request
        # can ever reach a cached-receipt decision or a real subprocess
        # launch.
        try:
            actual_config_sha256 = hash_config_file(self.config_path)
            actual_data_sha256 = hash_materialized_data(self.data_paths)
            actual_runtime_config_sha256 = hash_runtime_config_dir(self.runtime_config_dir)
        except OSError as exc:
            raise ValueError(
                f"ValidationRunRequest: could not re-hash materialized inputs: {exc}"
            ) from exc
        if actual_config_sha256 != canonical_run_key.config_sha256:
            raise ValueError(
                "ValidationRunRequest.config_path's own current content hash "
                f"{actual_config_sha256!r} does not match run_key.config_sha256 "
                f"{canonical_run_key.config_sha256!r} -- mutated after run_key construction"
            )
        if actual_data_sha256 != canonical_run_key.data_sha256:
            raise ValueError(
                "ValidationRunRequest.data_paths' own current content hash "
                f"{actual_data_sha256!r} does not match run_key.data_sha256 "
                f"{canonical_run_key.data_sha256!r} -- mutated after run_key construction"
            )
        if actual_runtime_config_sha256 != canonical_run_key.runtime_config_sha256:
            raise ValueError(
                "ValidationRunRequest.runtime_config_dir's own current content hash "
                f"{actual_runtime_config_sha256!r} does not match run_key.runtime_config_sha256 "
                f"{canonical_run_key.runtime_config_sha256!r} -- mutated after run_key "
                "construction"
            )
        return self


def _scrubbed_environment(repo_root: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    for key in _ALLOWED_ENV_KEYS:
        value = os.environ.get(key)
        if value is not None:
            env[key] = value
    env["PYTHONPATH"] = str(repo_root / "src")
    return env


def _rename_with_retry(source: Path, destination: Path) -> None:
    """`Path.rename`, retried a small bounded number of times on a
    transient `PermissionError` -- mirrors `tradebot.backtest.artifacts.
    _replace_with_retry`'s own documented Windows antivirus/indexer
    rationale, applied to a directory rename instead of a file replace."""
    last_error: PermissionError | None = None
    for attempt in range(_RENAME_MAX_ATTEMPTS):
        try:
            source.rename(destination)
            return
        except PermissionError as exc:
            last_error = exc
            if attempt + 1 < _RENAME_MAX_ATTEMPTS:
                time.sleep(_RENAME_RETRY_DELAY_SECONDS)
    if last_error is None:  # pragma: no cover - defensive
        raise RuntimeError("rename retry loop exhausted without recording an error")
    raise last_error


def _receipt_path(output_root: Path, digest: str) -> Path:
    return output_root / "runs" / digest / _RECEIPT_FILE_NAME


def _atomic_write_json(path: Path, payload: object) -> None:
    data = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with open(tmp_path, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp_path, path)


def _write_receipt(output_root: Path, receipt: ValidationRunReceipt) -> None:
    path = _receipt_path(output_root, receipt.run_key.digest)
    payload = {
        "run_key": receipt.run_key.model_dump(mode="json"),
        "run_dir": receipt.run_dir.as_posix(),
        "result_hash": receipt.result_hash,
    }
    _atomic_write_json(path, payload)


def _read_receipt(output_root: Path, digest: str) -> ValidationRunReceipt | None:
    path = _receipt_path(output_root, digest)
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ArtifactIntegrityError(f"receipt for {digest} is unreadable: {exc}") from exc
    try:
        run_key = ValidationRunKey.model_validate(payload["run_key"])
        return ValidationRunReceipt(
            run_key=run_key,
            run_dir=Path(payload["run_dir"]),
            result_hash=payload["result_hash"],
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ArtifactIntegrityError(f"receipt for {digest} is malformed: {exc}") from exc


def _validation_run_key_artifact_path(output_root: Path, digest: str) -> Path:
    return output_root / "runs" / digest / _VALIDATION_RUN_KEY_ARTIFACT_FILE_NAME


def _write_validation_run_key_artifact(output_root: Path, run_key: ValidationRunKey) -> None:
    """Writes `run_key`'s own canonical content once, atomically, as a
    child-produced identity artifact -- deliberately independent of
    `receipt.json`'s own mutable scheduling bookkeeping (whose
    `result_hash` this module already treats as untrusted and recomputes
    from the run_dir's current `manifest.json` on every read, rather than
    ever trusting the stored value alone). `run_stage`/`replay_start`/
    `replay_end` never reach the child `run_backtest.py` process at all
    (see `_run_candidate_subprocess`'s own argv -- it carries no such
    flag), so nothing in the Phase 8 artifact set (`manifest.json`'s own
    `run_id`, `config.json`, `provenance.json`, ...) can ever attest to
    them; this sidecar is the one durable record, written by the same
    worker that just produced and verified this run_dir's evidence, that
    `_verified_cached_receipt` can bind a cache-reuse decision's full
    canonical identity -- including those two fields -- against, instead
    of relying on `receipt.run_key` alone."""
    path = _validation_run_key_artifact_path(output_root, run_key.digest)
    _atomic_write_json(path, run_key.model_dump(mode="json"))


def _read_validation_run_key_artifact(output_root: Path, digest: str) -> ValidationRunKey:
    path = _validation_run_key_artifact_path(output_root, digest)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ArtifactIntegrityError(
            f"validation_run_key artifact for {digest} is unreadable: {exc}"
        ) from exc
    try:
        return _revalidate_validation_run_key(ValidationRunKey.model_validate(payload))
    except (TypeError, ValueError) as exc:
        raise ArtifactIntegrityError(
            f"validation_run_key artifact for {digest} is malformed: {exc}"
        ) from exc


def _run_candidate_subprocess(
    request: ValidationRunRequest,
    *,
    output_root: Path,
    python_executable: str,
    run_backtest_script: Path,
    repo_root: Path,
) -> ValidationRunReceipt:
    """Launches one fresh, explicitly-scrubbed-environment, no-shell
    subprocess of `run_backtest_script` for `request`, then verifies and
    durably records its output. Runs inside a `ProcessPoolExecutor` worker
    -- must remain a plain module-level function so it stays picklable.

    Phase 9 Packet B remediation, Important finding 1: a pre-launch hash
    check against `request`'s own *original* `config_path`/`data_paths`/
    `runtime_config_dir` (the v6c remediation this docstring used to
    describe) does not actually close the TOCTOU window -- arbitrary
    wall-clock time (subprocess spawn overhead alone) still separates that
    check from the real child process's own independent read of the
    identical paths, so a mutation landing in *that* window still reaches
    the child. This worker instead copies every input's exact bytes into
    its own worker-owned temporary snapshot directory (`_copy_exact_bytes`/
    `_snapshot_data_paths`/`_snapshot_runtime_config_dir`, reused verbatim
    from `tradebot.backtest.runner`'s own identical Task 9 TOCTOU
    remediation) *before* ever launching the subprocess, verifies the
    snapshot's own content hash against `request.run_key`'s bound
    `config_sha256`/`data_sha256`/`runtime_config_sha256`, and launches the
    child against *only* those snapshot paths -- `request.config_path`/
    `data_paths`/`runtime_config_dir` (the caller's own original paths) are
    never read again past the snapshot copy, and never appear in the
    child's own argv/environment. A mutation landing anywhere before the
    snapshot copy is still caught by the hash check below (closing the
    window as far as Python's own file primitives permit); a mutation
    landing after the snapshot copy can no longer reach the child at all,
    regardless of how much wall-clock time subsequently passes. The
    snapshot directory is removed in a `finally` block on every exit path."""
    digest = request.run_key.digest
    snapshot_root = Path(tempfile.mkdtemp(prefix=_INPUT_SNAPSHOT_DIR_PREFIX))
    try:
        snapshot_config_path = snapshot_root / "config" / request.config_path.name
        try:
            _copy_exact_bytes(request.config_path, snapshot_config_path, "config_path")
        except RunBacktestInputError as exc:
            raise ValidationRunError(
                f"candidate run {digest}: could not snapshot config_path: {exc}"
            ) from exc
        try:
            snapshot_data_paths = _snapshot_data_paths(request.data_paths, snapshot_root / "data")
        except RunBacktestInputError as exc:
            raise ValidationRunError(
                f"candidate run {digest}: could not snapshot data_paths: {exc}"
            ) from exc
        try:
            snapshot_runtime_config_dir = _snapshot_runtime_config_dir(
                request.runtime_config_dir, snapshot_root / "runtime_config"
            )
        except RunBacktestInputError as exc:
            raise ValidationRunError(
                f"candidate run {digest}: could not snapshot runtime_config_dir: {exc}"
            ) from exc

        if hash_config_file(snapshot_config_path) != request.run_key.config_sha256:
            raise ValidationRunError(
                f"candidate run {digest}: config_path's own just-snapshotted content hash does "
                "not match run_key.config_sha256 -- mutated at or before the snapshot copy"
            )
        if hash_materialized_data(snapshot_data_paths) != request.run_key.data_sha256:
            raise ValidationRunError(
                f"candidate run {digest}: data_paths' own just-snapshotted content hash does "
                "not match run_key.data_sha256 -- mutated at or before the snapshot copy"
            )
        if (
            hash_runtime_config_dir(snapshot_runtime_config_dir)
            != request.run_key.runtime_config_sha256
        ):
            raise ValidationRunError(
                f"candidate run {digest}: runtime_config_dir's own just-snapshotted content "
                "hash does not match run_key.runtime_config_sha256 -- mutated at or before the "
                "snapshot copy"
            )

        staging_dir = output_root / "staging" / digest
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        staging_dir.parent.mkdir(parents=True, exist_ok=True)

        argv = [
            python_executable,
            str(run_backtest_script),
            "--config",
            str(snapshot_config_path),
            "--data",
            *[str(p) for p in snapshot_data_paths],
            "--output",
            str(staging_dir),
            "--runtime-config-dir",
            str(snapshot_runtime_config_dir),
        ]
        if request.score_start is not None:
            argv.extend(
                [
                    "--score-start",
                    request.score_start.isoformat(),
                    "--score-end",
                    request.score_end.isoformat(),
                ]
            )
        completed = subprocess.run(  # noqa: S603 - argv is built entirely from snapshot Paths
            argv,
            cwd=str(repo_root),
            env=_scrubbed_environment(repo_root),
            capture_output=True,
            text=True,
            shell=False,
        )
    finally:
        shutil.rmtree(snapshot_root, ignore_errors=True)
    if completed.returncode != 0:
        raise ValidationRunError(
            f"candidate run {digest} failed (exit {completed.returncode}): "
            f"{completed.stderr.strip()[-2000:]}"
        )

    produced = (
        sorted(p for p in staging_dir.iterdir() if p.is_dir()) if staging_dir.is_dir() else []
    )
    if len(produced) != 1:
        raise ValidationRunError(
            f"candidate run {digest}: expected exactly one output run directory under "
            f"{staging_dir}, found {len(produced)}"
        )

    final_dir = output_root / "runs" / digest
    final_dir.parent.mkdir(parents=True, exist_ok=True)
    _rename_with_retry(produced[0], final_dir)
    shutil.rmtree(staging_dir, ignore_errors=True)

    verified = read_verified_backtest_artifacts(final_dir)
    _require_artifact_config_and_provenance_match(
        verified, request.run_key, context=f"fresh run {digest}"
    )
    result_hash = hashlib.sha256((final_dir / "manifest.json").read_bytes()).hexdigest()
    _write_validation_run_key_artifact(output_root, request.run_key)
    receipt = ValidationRunReceipt(
        run_key=request.run_key, run_dir=Path("runs") / digest, result_hash=result_hash
    )
    _write_receipt(output_root, receipt)
    return receipt


class ValidationRunner:
    """Deduplicates, caches, and dispatches candidate validation runs
    through a bounded `ProcessPoolExecutor` of `scripts/run_backtest.py`
    subprocesses -- see module docstring."""

    def __init__(
        self,
        output_root: Path,
        *,
        max_workers: int = 1,
        python_executable: str | None = None,
        run_backtest_script: Path | None = None,
        repo_root: Path | None = None,
        executor_factory: Callable[[], Executor] | None = None,
    ) -> None:
        if type(output_root) not in _CONCRETE_PATH_TYPES:
            raise ValueError(
                f"ValidationRunner: output_root must be a concrete Path, got {type(output_root)!r}"
            )
        if type(max_workers) is not int or max_workers < 1:
            raise ValueError(
                f"ValidationRunner: max_workers must be a positive int, got {max_workers!r}"
            )
        self._output_root = output_root
        self._max_workers = max_workers
        self._python_executable = python_executable or sys.executable
        self._run_backtest_script = run_backtest_script or _DEFAULT_RUN_BACKTEST_SCRIPT
        self._repo_root = repo_root or _REPO_ROOT
        self._executor_factory = executor_factory or (
            lambda: ProcessPoolExecutor(max_workers=self._max_workers)
        )

    def _verified_cached_receipt(
        self, digest: str, request: ValidationRunRequest
    ) -> ValidationRunReceipt | None:
        receipt = _read_receipt(self._output_root, digest)
        if receipt is None:
            return None
        if receipt.run_key.digest != digest:
            raise ArtifactIntegrityError(
                f"cached receipt for {digest} carries a mismatched run_key digest "
                f"{receipt.run_key.digest}"
            )
        run_dir = self._output_root / receipt.run_dir
        verified = read_verified_backtest_artifacts(run_dir)
        recomputed_result_hash = hashlib.sha256(
            (run_dir / "manifest.json").read_bytes()
        ).hexdigest()
        if recomputed_result_hash != receipt.result_hash:
            raise ArtifactIntegrityError(
                f"cached receipt for {digest} result_hash does not match the run directory's "
                "current manifest"
            )
        # Cache-authority remediation: none of the checks above proves the
        # run_dir's own artifacts are the actual output of *this exact*
        # request -- a wholesale-substituted but internally self-consistent
        # artifact set from a different run could still satisfy every one of
        # them (see test_a_receipt_pointing_at_another_runs_substituted_
        # evidence_fails_closed). Everything from here on is checked against
        # `request.run_key` (this exact call's own already bottom-up-
        # reconstructed identity, never `receipt.run_key`) -- `receipt.json`
        # is this module's own documented mutable scheduling bookkeeping
        # (its `result_hash` is already never trusted, only recomputed
        # above); the identity a cache-reuse decision is bound against must
        # not rest on that same file's `run_key` field alone.
        artifact_run_key = _read_validation_run_key_artifact(self._output_root, digest)
        if artifact_run_key != request.run_key:
            raise ArtifactIntegrityError(
                f"cached run {digest}: run_dir's own validation_run_key.json artifact does not "
                "match this exact request's canonical ValidationRunKey -- run_stage/replay_start/"
                "replay_end/score_start/score_end (fields the child run_backtest.py process never "
                "sees, so no Phase 8 artifact can attest to them) are only trustworthy via this "
                "child-produced sidecar, never the mutable receipt alone"
            )
        # `backtest_config_sha256`/`provenance_version` recomputed from the
        # run_dir's own re-verified `config.json`/`provenance.json` content
        # (not merely self-consistent with `build_run_id` below, but bound
        # directly to what this request's own `run_key` claims) -- the same
        # check `_run_candidate_subprocess` already applies to a *fresh*
        # run's own artifacts, immediately after first verifying them.
        _require_artifact_config_and_provenance_match(
            verified, request.run_key, context=f"cached run {digest}"
        )
        # `manifest.json`'s own `run_id` (Phase 8's `build_run_id`) is the
        # one artifact field that already binds config/data/provenance/
        # score-window content together; recomputing it from this exact
        # request's own hash-verified `data_paths` (never the run_dir's own,
        # potentially substituted, original inputs) and `score_start`/
        # `score_end`, combined with the run_dir's own re-verified `config`/
        # `provenance`, and requiring it to still equal the run_dir's
        # recorded `run_id`, closes the remaining gap: a substituted
        # run_dir's config/provenance can only reproduce its own true
        # run_id when paired with its own true data, never this request's
        # data.
        expected_run_id = build_run_id(
            config=verified.result.config,
            data_paths=request.data_paths,
            provenance=verified.provenance,
            score_start=request.score_start,
            score_end=request.score_end,
        )
        if expected_run_id != verified.run_id:
            raise ArtifactIntegrityError(
                f"cached receipt for {digest}: run_dir's manifest.json run_id does not match "
                "the run identity recomputed from this exact request's own "
                "config/data/provenance/score-window"
            )
        return receipt

    def run(self, requests: tuple[ValidationRunRequest, ...]) -> tuple[ValidationRunReceipt, ...]:
        """Runs every unique `run_key.digest` in `requests` exactly once
        (reusing a fully-reverified cached run whenever one already exists),
        and returns one `ValidationRunReceipt` per unique digest, always in
        ascending-digest order -- independent of `requests`' own order or
        of worker completion order."""
        if type(requests) is not tuple:
            raise ValueError("ValidationRunner.run: requests must be a tuple")

        by_digest: dict[str, ValidationRunRequest] = {}
        for request in requests:
            if type(request) is not ValidationRunRequest:
                raise ValueError(
                    "ValidationRunner.run: requests entries must be exact ValidationRunRequest, "
                    f"got {type(request)!r}"
                )
            # Phase 9 Packet B v6a remediation, invariant (A): genuine
            # bottom-up reconstruction before this request is ever used for
            # grouping, cache lookup, work-dir creation, or subprocess
            # launch -- `model_dump(mode="python")` recursively rebuilds
            # `run_key` too, so a hostile `model_construct`/`model_copy`
            # bypass anywhere in this request (including nested inside its
            # own `run_key`) fails closed here.
            request = ValidationRunRequest.model_validate(request.model_dump(mode="python"))
            digest = request.run_key.digest
            existing = by_digest.get(digest)
            if existing is not None and existing != request:
                raise ValueError(
                    f"ValidationRunner.run: two requests share run_key digest {digest} but "
                    "differ in content"
                )
            by_digest[digest] = request

        receipts: dict[str, ValidationRunReceipt] = {}
        pending: list[ValidationRunRequest] = []
        for digest, request in by_digest.items():
            cached = self._verified_cached_receipt(digest, request)
            if cached is not None:
                receipts[digest] = cached
            else:
                pending.append(request)

        if pending:
            (self._output_root / "runs").mkdir(parents=True, exist_ok=True)
            with self._executor_factory() as executor:
                futures = {
                    executor.submit(
                        _run_candidate_subprocess,
                        request,
                        output_root=self._output_root,
                        python_executable=self._python_executable,
                        run_backtest_script=self._run_backtest_script,
                        repo_root=self._repo_root,
                    ): request.run_key.digest
                    for request in pending
                }
                for future in as_completed(futures):
                    digest = futures[future]
                    receipts[digest] = future.result()

        return tuple(receipts[digest] for digest in sorted(receipts))
