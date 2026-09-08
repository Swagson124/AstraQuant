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
`ValidationRunBatchResult`'s `receipts`/`ineligibilities` are each always
sorted by digest, so worker completion order can never affect either. No
semantic failure (a nonzero `run_backtest.py` exit, or a malformed/missing
output) is ever automatically retried -- it propagates as `ValidationRunError`
and the caller decides what to do next. A candidate proven candidate-wide
capital-safety-ineligible is durably sealed under a dedicated `terminal/`
evidence directory (Task 8 aggregation seam, `ValidationRunBatchResult`'s own
docstring) -- see `validation_candidate_scope_digest`.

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
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable
from concurrent.futures import Executor, ProcessPoolExecutor, as_completed
from datetime import UTC, datetime, timedelta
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
from tradebot.backtest.capital_safety_protocol import (
    CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
    CAPITAL_SAFETY_SIDECAR_FILENAME,
    CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION,
    CapitalSafetyIneligibilityEvidence,
    require_sha256_or_none,
)
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.runner import (
    RunBacktestInputError,
    _copy_exact_bytes,
    _load_backtest_config,
    _load_run_provenance,
    _snapshot_data_paths,
    _snapshot_runtime_config_dir,
    _timeframe_text,
)
from tradebot.backtest.validation_models import (
    ValidationCandidateIneligibility,
    ValidationRunBatchResult,
    ValidationRunKey,
    ValidationRunReceipt,
    _require_sha256,
    _revalidate_validation_run_key,
    _validation_run_key_digest,
    build_validation_candidate_ineligibility,
    validation_candidate_scope_digest,
)
from tradebot.strategies.base import build_strategies_from_config

__all__ = [
    "ValidationRunError",
    "ValidationRunRequest",
    "ValidationRunner",
    "build_validation_run_key",
    "hash_config_file",
    "hash_materialized_data",
    "hash_runtime_config_dir",
    "validation_terminal_authority_sha256",
]

_CONCRETE_PATH_TYPES = (PosixPath, WindowsPath)
_REPO_ROOT = Path(__file__).resolve().parents[3]
_DEFAULT_RUN_BACKTEST_SCRIPT = _REPO_ROOT / "scripts" / "run_backtest.py"

_TERMINAL_AUTHORITY_RELATIVE_PATHS = (
    "src/tradebot/backtest/capital_safety_protocol.py",
    "src/tradebot/backtest/validation_models.py",
    "src/tradebot/backtest/validation_runner.py",
    "scripts/run_backtest.py",
    "scripts/run_validation.py",
)
"""The exact, explicit closure of validation-orchestration/protocol authority
files a candidate-wide terminal disqualification's own scope is bound
against (independent-review remediation, "candidate terminal scope must be
content-bound to validation orchestration/protocol authority") -- the
capital-safety evidence schema/authentication protocol, the terminal-record
schema and its scheduling/aggregation logic, and the two CLI entrypoints
that drive them. Deliberately never derived from `_engine_version`'s own
closure walk: that closure covers the *replay engine* (risk/execution/
strategy code an ordinary backtest replay exercises), a distinct concern
from *whether a run is terminal-ineligible at all*, which is what this list
covers."""

_TERMINAL_AUTHORITY_SCHEMA_VERSION = 1


def validation_terminal_authority_sha256() -> str:
    """The deterministic content identity of every
    `_TERMINAL_AUTHORITY_RELATIVE_PATHS` file's own exact current bytes, as
    an explicit manifest of `{identity, digest}` pairs sorted by identity,
    hashed with the same canonical-JSON convention `_engine_version` already
    uses. Reads each file's bytes fresh from disk on every call -- exactly
    the same "hash a fixed, explicit file list's own current on-disk bytes"
    pattern `_engine_version` already applies to `scripts/run_backtest.py`
    from within this very module, so a function defined inside
    `validation_runner.py` hashing `validation_runner.py`'s own current
    bytes is not a self-referential paradox: it is an ordinary, well-defined
    read of whatever bytes are already durably on disk at call time, no
    different in kind from hashing any of the other four listed files.
    Editing this function (or any other line in one of the five files)
    necessarily changes that file's own digest and therefore this aggregate
    -- the intended, unambiguous consequence, not a hashing cycle."""
    entries = [
        {
            "identity": relative_path,
            "digest": hashlib.sha256((_REPO_ROOT / relative_path).read_bytes()).hexdigest(),
        }
        for relative_path in _TERMINAL_AUTHORITY_RELATIVE_PATHS
    ]
    entries.sort(key=lambda entry: entry["identity"])
    payload = {"schema_version": _TERMINAL_AUTHORITY_SCHEMA_VERSION, "files": entries}
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _terminal_candidate_scope_digest(
    candidate_scope_digest: str, terminal_authority_sha256: str
) -> str:
    """The exact identity `_persist_terminal_event`/`_scan_terminal_evidence`
    group and file-name durable terminal-disqualification evidence by:
    `validation_candidate_scope_digest`'s own candidate/campaign identity
    combined with the exact current `validation_terminal_authority_sha256`
    -- so a genuine edit to any one of the five validation-orchestration/
    protocol authority files always yields a fresh terminal scope. A prior
    terminal record captured under a since-changed authority therefore never
    silently continues to disqualify the identical candidate under new
    orchestration code: it simply falls outside every current request's own
    current-authority scope (though `_scan_terminal_evidence` still fully
    re-verifies its own internal self-consistency regardless of relevance,
    per that function's own docstring)."""
    payload = {
        "candidate_scope_digest": candidate_scope_digest,
        "terminal_authority_sha256": terminal_authority_sha256,
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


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

_DEFAULT_SUBPROCESS_TIMEOUT_SECONDS = 21600
"""Conservative default ceiling (6 hours) on one candidate's fresh
`scripts/run_backtest.py` subprocess -- generous enough to never prematurely
kill a legitimate long historical replay across this project's full
multi-year, multi-symbol dataset, but bounded so a genuinely hung child
process (a bug, not a slow-but-progressing replay) can never block a
validation batch indefinitely. Configurable per `ValidationRunner` instance
(`subprocess_timeout_seconds`) for callers with a different basis for what
"conservative" means for their own workload."""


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


_CAPITAL_SAFETY_SIDECAR_FIELDS = frozenset(
    {
        "schema_version",
        "run_id",
        "validation_run_key_digest",
        "validation_candidate_hash",
        "evidence",
        "content_hash",
    }
)


def _read_capital_safety_sidecar_strict(path: Path, *, context: str) -> dict:
    """Strictly parses and locally re-verifies one capital-safety-ineligible
    sidecar written by `scripts/run_backtest.py`'s own dedicated-exit-code
    transport (see that module's docstring) -- exactly the declared field
    set (an `extra="forbid"` equivalent for this plain JSON dict), the exact
    declared `CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION`, and a `content_hash`
    that independently recomputes over `{schema_version, run_id,
    validation_run_key_digest, validation_candidate_hash, evidence}` using
    the identical canonical encoding the CLI itself hashed. Never trusted on
    the strength of merely existing or merely parsing as JSON.
    `validation_run_key_digest`/`validation_candidate_hash` (Phase 9 sidecar
    substitution remediation) must each be `None` or a canonical SHA-256
    digest, and must be both-or-neither -- the caller (`_handle_capital_
    safety_ineligible_exit`) is the one that knows the requesting candidate's
    own identity and refuses a `None` binding or a mismatched one."""
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValidationRunError(
            f"{context}: could not read capital-safety sidecar at {path}: {exc}"
        ) from exc
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValidationRunError(
            f"{context}: capital-safety sidecar at {path} is not valid JSON: {exc}"
        ) from exc
    if type(payload) is not dict or set(payload) != _CAPITAL_SAFETY_SIDECAR_FIELDS:
        raise ValidationRunError(
            f"{context}: capital-safety sidecar at {path} must contain exactly "
            f"{sorted(_CAPITAL_SAFETY_SIDECAR_FIELDS)!r}, got "
            f"{sorted(payload) if type(payload) is dict else type(payload).__name__!r}"
        )
    if payload["schema_version"] != CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION:
        raise ValidationRunError(
            f"{context}: capital-safety sidecar schema_version must be "
            f"{CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION}, got {payload['schema_version']!r}"
        )
    if type(payload["run_id"]) is not str or not payload["run_id"]:
        raise ValidationRunError(
            f"{context}: capital-safety sidecar run_id must be a non-empty string, got "
            f"{payload['run_id']!r}"
        )
    try:
        require_sha256_or_none(
            "capital-safety sidecar validation_run_key_digest", payload["validation_run_key_digest"]
        )
        require_sha256_or_none(
            "capital-safety sidecar validation_candidate_hash", payload["validation_candidate_hash"]
        )
    except ValueError as exc:
        raise ValidationRunError(f"{context}: {exc}") from exc
    if (payload["validation_run_key_digest"] is None) != (
        payload["validation_candidate_hash"] is None
    ):
        raise ValidationRunError(
            f"{context}: capital-safety sidecar validation_run_key_digest/"
            "validation_candidate_hash must both be null or both be set, got "
            f"{payload['validation_run_key_digest']!r} / {payload['validation_candidate_hash']!r}"
        )
    if type(payload["content_hash"]) is not str:
        raise ValidationRunError(
            f"{context}: capital-safety sidecar content_hash must be a string, got "
            f"{payload['content_hash']!r}"
        )
    content_fields = {
        "schema_version": payload["schema_version"],
        "run_id": payload["run_id"],
        "validation_run_key_digest": payload["validation_run_key_digest"],
        "validation_candidate_hash": payload["validation_candidate_hash"],
        "evidence": payload["evidence"],
    }
    recomputed_content_hash = hashlib.sha256(
        json.dumps(content_fields, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    if payload["content_hash"] != recomputed_content_hash:
        raise ValidationRunError(
            f"{context}: capital-safety sidecar content_hash does not match its own recomputed "
            "content -- truncated, substituted, or tampered"
        )
    return payload


def _handle_capital_safety_ineligible_exit(
    *,
    digest: str,
    staging_dir: Path,
    request: ValidationRunRequest,
    snapshot_config_path: Path,
    snapshot_data_paths: tuple[Path, ...],
    snapshot_runtime_config_dir: Path,
    terminal_authority_sha256: str,
) -> ValidationCandidateIneligibility:
    """Converts the dedicated capital-safety exit code into a typed,
    independently re-verified `ValidationCandidateIneligibility` (Task 8
    dedicated-exit-code remediation) -- every check here is fatal
    (`ValidationRunError`) on any ambiguity: a missing/extra staging-
    workspace entry, a malformed or tampered sidecar, a sidecar whose own
    `run_id` disagrees with the run identity this exact request's own
    (already hash-verified) snapshot inputs independently derive, or (Phase 9
    sidecar substitution remediation) a sidecar whose own
    `validation_run_key_digest`/`validation_candidate_hash` binding is
    `None` or disagrees with this exact requesting candidate's own
    `request.run_key`, whose `evidence.strategy_id` disagrees with
    `request.run_key.strategy_name`, or whose `evidence.symbol`/
    `evidence.timeframe` disagree with the one exact enabled strategy this
    request's own snapshotted runtime configuration declares for that
    strategy name -- never trusted on the strength of the dedicated exit
    code, an internally self-consistent `content_hash`, or a merely-matching
    `run_id` alone: a sidecar genuinely produced for a different candidate
    (e.g. a different symbol/timeframe sharing byte-identical config/data/
    runtime-config inputs, and therefore the identical `run_id`) must still
    be rejected for this candidate. Persists nothing of its own; the caller
    decides what to do with the returned record (Task 8 next seam: candidate-
    wide terminal-cache persistence and `ValidationRunner.run` aggregation
    are deliberately out of scope here)."""
    if not staging_dir.is_dir():
        raise ValidationRunError(
            f"candidate run {digest}: dedicated capital-safety exit code but no output workspace "
            f"was produced at {staging_dir}"
        )
    sidecar_path = staging_dir / CAPITAL_SAFETY_SIDECAR_FILENAME
    entries = sorted(staging_dir.iterdir())
    if entries != [sidecar_path]:
        raise ValidationRunError(
            f"candidate run {digest}: dedicated capital-safety exit code requires exactly one "
            f"{CAPITAL_SAFETY_SIDECAR_FILENAME} sidecar and no other output-workspace entry, got "
            f"{[p.name for p in entries]!r}"
        )

    payload = _read_capital_safety_sidecar_strict(sidecar_path, context=f"candidate run {digest}")

    if payload["validation_run_key_digest"] is None or payload["validation_candidate_hash"] is None:
        raise ValidationRunError(
            f"candidate run {digest}: capital-safety sidecar carries no validation run-key "
            "binding (null validation_run_key_digest/validation_candidate_hash) -- refusing to "
            "trust a sidecar that was not produced for this exact validation-run identity"
        )
    if payload["validation_run_key_digest"] != request.run_key.digest:
        raise ValidationRunError(
            f"candidate run {digest}: capital-safety sidecar validation_run_key_digest "
            f"{payload['validation_run_key_digest']!r} does not match this exact request's own "
            f"run_key.digest {request.run_key.digest!r}"
        )
    if payload["validation_candidate_hash"] != request.run_key.candidate_hash:
        raise ValidationRunError(
            f"candidate run {digest}: capital-safety sidecar validation_candidate_hash "
            f"{payload['validation_candidate_hash']!r} does not match this exact request's own "
            f"run_key.candidate_hash {request.run_key.candidate_hash!r}"
        )

    try:
        evidence = CapitalSafetyIneligibilityEvidence.model_validate(payload["evidence"])
    except (TypeError, ValueError) as exc:
        raise ValidationRunError(
            f"candidate run {digest}: capital-safety sidecar evidence failed to revalidate: {exc}"
        ) from exc

    if evidence.strategy_id != request.run_key.strategy_name:
        raise ValidationRunError(
            f"candidate run {digest}: capital-safety sidecar evidence.strategy_id "
            f"{evidence.strategy_id!r} does not match this exact request's own "
            f"run_key.strategy_name {request.run_key.strategy_name!r}"
        )

    try:
        enabled_strategies = build_strategies_from_config(snapshot_runtime_config_dir)
    except ValueError as exc:
        raise ValidationRunError(
            f"candidate run {digest}: could not independently parse the snapshotted runtime "
            f"configuration's enabled strategies: {exc}"
        ) from exc
    matching_strategies = [
        strategy
        for strategy in enabled_strategies
        if strategy.strategy_id == request.run_key.strategy_name
    ]
    if len(matching_strategies) != 1:
        raise ValidationRunError(
            f"candidate run {digest}: this request's own snapshotted runtime configuration "
            f"must declare exactly one enabled strategy named "
            f"{request.run_key.strategy_name!r}, found {len(matching_strategies)}"
        )
    (matched_strategy,) = matching_strategies
    matched_timeframe_text = _timeframe_text(matched_strategy.timeframe)
    if evidence.symbol != matched_strategy.symbol or evidence.timeframe != matched_timeframe_text:
        raise ValidationRunError(
            f"candidate run {digest}: capital-safety sidecar evidence "
            f"symbol/timeframe ({evidence.symbol!r}, {evidence.timeframe!r}) does not match the "
            f"exact enabled candidate strategy {request.run_key.strategy_name!r}'s own "
            f"configured symbol/timeframe ({matched_strategy.symbol!r}, "
            f"{matched_timeframe_text!r})"
        )

    try:
        expected_config = _load_backtest_config(snapshot_config_path)
        expected_provenance = _load_run_provenance(snapshot_runtime_config_dir)
    except RunBacktestInputError as exc:
        raise ValidationRunError(
            f"candidate run {digest}: could not independently derive the expected run_id from "
            f"this request's own snapshot inputs: {exc}"
        ) from exc
    expected_run_id = build_run_id(
        config=expected_config,
        data_paths=snapshot_data_paths,
        provenance=expected_provenance,
        score_start=request.score_start,
        score_end=request.score_end,
    )
    if expected_run_id != payload["run_id"]:
        raise ValidationRunError(
            f"candidate run {digest}: capital-safety sidecar run_id {payload['run_id']!r} does "
            "not match the run identity independently derived from this exact request's own "
            f"config/data/runtime/score-window inputs ({expected_run_id!r})"
        )

    return build_validation_candidate_ineligibility(
        run_key=request.run_key,
        run_id=payload["run_id"],
        sidecar_content_hash=payload["content_hash"],
        evidence=evidence,
        captured_at=datetime.now(UTC),
        terminal_authority_sha256=terminal_authority_sha256,
    )


def _refuse_preexisting_staging_workspace_evidence(staging_dir: Path, digest: str) -> None:
    """Refuses to silently discard a pre-existing capital-safety sidecar or
    produced output directory left behind in `staging_dir` by an earlier
    attempt at this exact digest (Task 8 dedicated-exit-code remediation) --
    this worker never deletes stale evidence just to make a rerun pass.
    Ordinary empty/partial scratch (no sidecar, no produced directory) is
    still safely cleared by the caller immediately afterward."""
    sidecar_path = staging_dir / CAPITAL_SAFETY_SIDECAR_FILENAME
    produced_dirs = [p for p in staging_dir.iterdir() if p.is_dir()]
    if sidecar_path.exists() or produced_dirs:
        raise ValidationRunError(
            f"candidate run {digest}: refusing to launch -- staging workspace {staging_dir} "
            "already contains prior evidence (a capital-safety sidecar and/or a produced output "
            "directory) from an earlier attempt; this worker never deletes stale evidence to make "
            "a rerun pass"
        )


def _run_candidate_subprocess(
    request: ValidationRunRequest,
    *,
    output_root: Path,
    python_executable: str,
    run_backtest_script: Path,
    repo_root: Path,
    terminal_authority_sha256: str,
    subprocess_timeout_seconds: float,
) -> ValidationRunReceipt | ValidationCandidateIneligibility:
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
    snapshot directory is removed in a `finally` block on every exit path.

    `terminal_authority_sha256` is `ValidationRunner.run`'s own single
    computed-at-validation-start `validation_terminal_authority_sha256()`,
    forwarded verbatim into any `ValidationCandidateIneligibility` this call
    builds. `subprocess_timeout_seconds` bounds the child's wall-clock
    runtime -- a `subprocess.TimeoutExpired` becomes a fatal
    `ValidationRunError` (never silently retried, never treated as anything
    other than an ordinary semantic failure of this exact run)."""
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
            _refuse_preexisting_staging_workspace_evidence(staging_dir, digest)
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
            "--validation-run-key-digest",
            request.run_key.digest,
            "--validation-candidate-hash",
            request.run_key.candidate_hash,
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
        try:
            completed = subprocess.run(  # noqa: S603 - argv is built entirely from snapshot Paths
                argv,
                cwd=str(repo_root),
                env=_scrubbed_environment(repo_root),
                capture_output=True,
                text=True,
                shell=False,
                timeout=subprocess_timeout_seconds,
            )
        except subprocess.TimeoutExpired as exc:
            raise ValidationRunError(
                f"candidate run {digest}: subprocess exceeded the "
                f"{subprocess_timeout_seconds}s validation timeout and was terminated"
            ) from exc

        ineligibility: ValidationCandidateIneligibility | None = None
        if completed.returncode == CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE:
            # Handled here, still inside this `try`, while `snapshot_config_
            # path`/`snapshot_data_paths`/`snapshot_runtime_config_dir` (the
            # frozen-content inputs the expected run_id is independently
            # derived from) are still present -- `finally` below removes
            # `snapshot_root` on every exit path, this one included.
            ineligibility = _handle_capital_safety_ineligible_exit(
                digest=digest,
                staging_dir=staging_dir,
                request=request,
                snapshot_config_path=snapshot_config_path,
                snapshot_data_paths=snapshot_data_paths,
                snapshot_runtime_config_dir=snapshot_runtime_config_dir,
                terminal_authority_sha256=terminal_authority_sha256,
            )
    finally:
        shutil.rmtree(snapshot_root, ignore_errors=True)

    if ineligibility is not None:
        return ineligibility

    if completed.returncode != 0:
        raise ValidationRunError(
            f"candidate run {digest} failed (exit {completed.returncode}): "
            f"{completed.stderr.strip()[-2000:]}"
        )

    capital_safety_sidecar_path = staging_dir / CAPITAL_SAFETY_SIDECAR_FILENAME
    if capital_safety_sidecar_path.exists():
        raise ValidationRunError(
            f"candidate run {digest}: exited successfully (0) but a capital-safety sidecar "
            f"{capital_safety_sidecar_path} is also present -- ambiguous, refusing"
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


_TERMINAL_DIR_NAME = "terminal"
"""The dedicated validation-output evidence subdirectory holding every
durably-persisted candidate-wide terminal disqualification record (Task 8
aggregation seam) -- deliberately separate from `runs/` (per-digest replay
evidence) and `staging/` (in-flight scratch workspaces)."""

_TERMINAL_FILENAME_PATTERN = re.compile(r"^([0-9a-f]{64})__([0-9a-f]{64})\.json$")
"""`{candidate_scope_digest}__{triggering_run_digest}.json` -- both halves
are themselves canonical SHA-256 hex digests, so a filename that does not
match this exact shape can never be genuine evidence this module itself
wrote."""


def _terminal_evidence_path(
    output_root: Path, scope_digest: str, triggering_run_digest: str
) -> Path:
    return output_root / _TERMINAL_DIR_NAME / f"{scope_digest}__{triggering_run_digest}.json"


def _read_terminal_evidence_strict(
    path: Path, *, expected_scope_digest: str, expected_triggering_run_digest: str
) -> ValidationCandidateIneligibility:
    """Strictly parses and locally re-verifies one durable terminal-
    disqualification record: valid JSON, an exactly-revalidating
    `ValidationCandidateIneligibility` (which already re-derives its own
    `canonical_hash`/`evidence_digest` -- see that model's own validator),
    a `triggering_run_digest` matching this exact file's own filename-
    encoded digest, and a `run_key`-derived candidate scope matching this
    exact file's own filename-encoded scope. Every failure mode here is
    fatal (`ValidationRunError`): unreadable, malformed JSON, a record that
    fails its own internal revalidation, or content substituted/tampered to
    disagree with the exact identity its own filename claims."""
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValidationRunError(f"terminal evidence at {path} is unreadable: {exc}") from exc
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValidationRunError(f"terminal evidence at {path} is not valid JSON: {exc}") from exc
    try:
        ineligibility = ValidationCandidateIneligibility.model_validate(payload)
    except (TypeError, ValueError) as exc:
        raise ValidationRunError(f"terminal evidence at {path} is malformed: {exc}") from exc
    if ineligibility.triggering_run_digest != expected_triggering_run_digest:
        raise ValidationRunError(
            f"terminal evidence at {path}: triggering_run_digest "
            f"{ineligibility.triggering_run_digest!r} does not match this file's own "
            f"filename-encoded digest {expected_triggering_run_digest!r} -- substituted or "
            "tampered evidence"
        )
    actual_scope_digest = _terminal_candidate_scope_digest(
        validation_candidate_scope_digest(ineligibility.run_key),
        ineligibility.terminal_authority_sha256,
    )
    if actual_scope_digest != expected_scope_digest:
        raise ValidationRunError(
            f"terminal evidence at {path}: run_key's own candidate scope combined with this "
            f"record's own terminal_authority_sha256 ({actual_scope_digest!r}) does not match "
            f"this file's own filename-encoded scope {expected_scope_digest!r} -- wrong-scope "
            "or authority-tampered evidence"
        )
    return ineligibility


def _persist_terminal_event(
    output_root: Path, scope_digest: str, ineligibility: ValidationCandidateIneligibility
) -> ValidationCandidateIneligibility:
    """Immutably, atomically publishes `ineligibility` under its own
    canonical `{scope_digest}__{triggering_run_digest}.json` path (Task 8
    aggregation seam) -- mirrors this module's own `_atomic_write_json`
    convention but never overwrites an existing file: the already-`fsync`'d
    temp file is published with a single no-replace `os.link`, never
    `os.replace`. A `FileExistsError` there means an exact peer (this exact
    scope + triggering run) already published first -- this function always
    then re-reads/strict-parses/hash-verifies whatever is now durably on
    disk (`_read_terminal_evidence_strict`); a persistence uncertainty (an
    unreadable or malformed result at that exact path, from either
    participant) is fatal, never silently swallowed. On a genuine collision,
    the already-published record must also be exactly semantically equal to
    this call's own `ineligibility` (full model equality, not merely a
    self-consistent record for the same scope/triggering run) -- two
    honest peers racing to seal the identical triggering run must always
    independently derive byte-identical evidence/discarded-run-keys/
    authority content; any genuine disagreement (a different
    `discarded_run_keys` set, a different `captured_at`, or anything else)
    is a real conflict, never silently accepted as an equivalent success."""
    path = _terminal_evidence_path(output_root, scope_digest, ineligibility.triggering_run_digest)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = ineligibility.model_dump(mode="json")
    data = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    collided = False
    try:
        with open(tmp_path, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(tmp_path, path)
        except FileExistsError:
            collided = True
    finally:
        tmp_path.unlink(missing_ok=True)
    published = _read_terminal_evidence_strict(
        path,
        expected_scope_digest=scope_digest,
        expected_triggering_run_digest=ineligibility.triggering_run_digest,
    )
    if collided and published != ineligibility:
        raise ValidationRunError(
            f"terminal evidence at {path}: an already-published record disagrees with this "
            "call's own independently-derived terminal disqualification -- two genuinely "
            "conflicting terminal records for the identical scope and triggering run"
        )
    return published


def _scan_terminal_evidence(
    output_root: Path,
) -> dict[str, tuple[ValidationCandidateIneligibility, ...]]:
    """Every already-durable candidate-wide terminal disqualification found
    under `output_root`'s dedicated `terminal/` evidence directory (Task 8
    aggregation seam), strictly re-verified and grouped by candidate scope
    digest -- called before every batch's submissions so a restart never
    re-executes, or resurrects a cached receipt for, an already-terminal
    candidate. Every entry within one scope is kept (sorted ascending by
    `triggering_run_digest`) rather than picking a single winner -- see
    `ValidationRunBatchResult`'s own docstring. Fatal
    (`ValidationRunError`) on any unexpected directory entry, malformed
    filename, or a `triggering_run_digest` that two distinct files disagree
    about which candidate scope it belongs to; evidence for a candidate
    scope no request in the current batch cares about is still fully
    re-verified here (never merely ignored) but otherwise never disqualifies
    anything in this call."""
    terminal_dir = output_root / _TERMINAL_DIR_NAME
    if terminal_dir.exists() and not terminal_dir.is_dir():
        raise ValidationRunError(
            f"terminal evidence path {terminal_dir} exists but is not a directory -- refusing "
            "to treat it as an empty cache"
        )
    if not terminal_dir.is_dir():
        return {}
    by_scope: dict[str, list[ValidationCandidateIneligibility]] = {}
    scope_by_triggering_digest: dict[str, str] = {}
    for path in sorted(terminal_dir.iterdir()):
        if not path.is_file():
            raise ValidationRunError(
                f"terminal evidence directory contains an unexpected non-file entry {path}"
            )
        match = _TERMINAL_FILENAME_PATTERN.fullmatch(path.name)
        if match is None:
            raise ValidationRunError(
                f"terminal evidence directory contains a malformed filename {path}"
            )
        scope_digest, triggering_digest = match.group(1), match.group(2)
        ineligibility = _read_terminal_evidence_strict(
            path,
            expected_scope_digest=scope_digest,
            expected_triggering_run_digest=triggering_digest,
        )
        existing_scope = scope_by_triggering_digest.get(triggering_digest)
        if existing_scope is not None and existing_scope != scope_digest:
            raise ValidationRunError(
                f"terminal evidence for triggering run {triggering_digest} disagrees about its "
                f"own candidate scope across two files ({existing_scope!r} vs {scope_digest!r})"
            )
        scope_by_triggering_digest[triggering_digest] = scope_digest
        by_scope.setdefault(scope_digest, []).append(ineligibility)
    return {
        scope: tuple(sorted(items, key=lambda item: item.triggering_run_digest))
        for scope, items in by_scope.items()
    }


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
        subprocess_timeout_seconds: float = _DEFAULT_SUBPROCESS_TIMEOUT_SECONDS,
    ) -> None:
        if type(output_root) not in _CONCRETE_PATH_TYPES:
            raise ValueError(
                f"ValidationRunner: output_root must be a concrete Path, got {type(output_root)!r}"
            )
        if type(max_workers) is not int or max_workers < 1:
            raise ValueError(
                f"ValidationRunner: max_workers must be a positive int, got {max_workers!r}"
            )
        if (
            type(subprocess_timeout_seconds) not in (int, float)
            or not math.isfinite(subprocess_timeout_seconds)
            or subprocess_timeout_seconds <= 0
        ):
            raise ValueError(
                "ValidationRunner: subprocess_timeout_seconds must be a finite positive int or "
                f"float, got {subprocess_timeout_seconds!r}"
            )
        self._output_root = output_root
        self._max_workers = max_workers
        self._python_executable = python_executable or sys.executable
        self._run_backtest_script = run_backtest_script or _DEFAULT_RUN_BACKTEST_SCRIPT
        self._repo_root = repo_root or _REPO_ROOT
        self._executor_factory = executor_factory or (
            lambda: ProcessPoolExecutor(max_workers=self._max_workers)
        )
        self._subprocess_timeout_seconds = subprocess_timeout_seconds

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

    def run(self, requests: tuple[ValidationRunRequest, ...]) -> ValidationRunBatchResult:
        """Runs every unique `run_key.digest` in `requests` exactly once
        (reusing a fully-reverified cached run whenever one already exists),
        and returns a `ValidationRunBatchResult` of every unique successful
        receipt plus every unique candidate-wide terminal capital-safety
        disqualification known after this call -- always in canonical
        sorted order, independent of `requests`' own order or of worker
        completion order (see `ValidationRunBatchResult`'s own docstring).

        Independent-review remediation (early-exit-on-error durability): a
        `future.result()` exception is never allowed to abandon the
        remaining, already-submitted futures mid-drain -- every submitted
        future is still retrieved and processed (its terminal outcome
        persisted, its receipt recorded) before this call raises anything.
        Every exception encountered is collected keyed by its own
        `run_key.digest`; if one or more occurred, the one whose digest
        sorts first is re-raised, verbatim, once every future has been
        drained -- a choice keyed by digest rather than by completion order,
        so which one is raised can never depend on worker completion order.
        No error is ever converted or suppressed: an unrelated scope's
        legitimate terminal outcome still becomes durable even though this
        call ultimately still raises.

        Task 8 aggregation seam: before any submission, every request whose
        candidate scope (`validation_candidate_scope_digest`, combined with
        this call's own `validation_terminal_authority_sha256` -- see
        `_terminal_candidate_scope_digest`) is already durably terminal
        (`_scan_terminal_evidence`) is skipped entirely -- never executed,
        never resurrected from an already-cached receipt. A fresh
        candidate-wide disqualification discovered during this call is
        sealed with every other same-scope request this exact call knows
        about (`discarded_run_keys`, honestly reflecting whichever of them
        are about to be discarded from `receipts`, cancelled, or left to
        complete and be ignored), persisted immediately
        (`_persist_terminal_event`), discards every already-collected
        receipt sharing its scope, and best-effort cancels every
        not-yet-started same-scope future; already-running same-scope
        futures are still drained to completion, and a later same-scope
        success is ignored. Any genuine `ValidationRunError` from any
        future -- same scope or not, before or after a terminal mark --
        always still propagates; it is never masked by a terminal
        outcome. The terminal authority itself (`validation_terminal_
        authority_sha256`) is computed exactly once, at this call's own
        start, and reused for every request/subprocess/persisted record in
        this batch."""
        if type(requests) is not tuple:
            raise ValueError("ValidationRunner.run: requests must be a tuple")

        current_terminal_authority_sha256 = validation_terminal_authority_sha256()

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

        scope_by_digest = {
            digest: _terminal_candidate_scope_digest(
                validation_candidate_scope_digest(request.run_key),
                current_terminal_authority_sha256,
            )
            for digest, request in by_digest.items()
        }

        # Every file under the durable terminal-evidence directory is fully
        # scanned/re-verified regardless of relevance (a wrong-scope/
        # malformed/tampered file anywhere is always fatal), but only
        # scopes this exact batch's own requests actually touch are ever
        # surfaced in `terminal_scopes`/`ineligibilities` below -- evidence
        # from an unrelated campaign/candidate sharing the same
        # `output_root` must never disqualify, or even appear as noise in
        # the result of, a call that never asked about it.
        relevant_scopes = set(scope_by_digest.values())
        terminal_by_scope = _scan_terminal_evidence(self._output_root)
        terminal_scopes: set[str] = {
            scope for scope in terminal_by_scope if scope in relevant_scopes
        }
        ineligibilities: dict[str, ValidationCandidateIneligibility] = {
            ineligibility.triggering_run_digest: ineligibility
            for scope, items in terminal_by_scope.items()
            if scope in relevant_scopes
            for ineligibility in items
        }

        receipts: dict[str, ValidationRunReceipt] = {}
        pending: list[ValidationRunRequest] = []
        for digest, request in by_digest.items():
            if scope_by_digest[digest] in terminal_scopes:
                # Durably terminal candidate scope: never execute or
                # resurrect it, even if a stale receipt for this exact
                # digest is still cached on disk from before disqualification.
                continue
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
                        terminal_authority_sha256=current_terminal_authority_sha256,
                        subprocess_timeout_seconds=self._subprocess_timeout_seconds,
                    ): request.run_key.digest
                    for request in pending
                }
                fatal_errors: dict[str, BaseException] = {}
                for future in as_completed(futures):
                    if future.cancelled():
                        # Only ever true for a future this same call itself
                        # cancelled below, once its scope was already known
                        # terminal -- never a genuine failure to propagate.
                        continue
                    digest = futures[future]
                    scope = scope_by_digest[digest]
                    try:
                        result = future.result()
                    except Exception as exc:
                        # Recorded, never raised here -- every remaining
                        # already-submitted future must still be drained (its
                        # own legitimate terminal outcome, if any, still made
                        # durable) before this call raises anything. See this
                        # method's own docstring.
                        fatal_errors[digest] = exc
                        continue
                    if isinstance(result, ValidationCandidateIneligibility):
                        was_already_terminal = scope in terminal_scopes
                        if was_already_terminal:
                            sealed_result = result
                        else:
                            discarded_run_keys = tuple(
                                sorted(
                                    (
                                        by_digest[other_digest].run_key
                                        for other_digest, other_scope in scope_by_digest.items()
                                        if other_scope == scope and other_digest != digest
                                    ),
                                    key=lambda key: key.digest,
                                )
                            )
                            sealed_result = build_validation_candidate_ineligibility(
                                run_key=result.run_key,
                                run_id=result.run_id,
                                sidecar_content_hash=result.sidecar_content_hash,
                                evidence=result.evidence,
                                captured_at=result.captured_at,
                                terminal_authority_sha256=result.terminal_authority_sha256,
                                discarded_run_keys=discarded_run_keys,
                            )
                        persisted = _persist_terminal_event(self._output_root, scope, sealed_result)
                        ineligibilities[persisted.triggering_run_digest] = persisted
                        if not was_already_terminal:
                            terminal_scopes.add(scope)
                            for other_digest, other_scope in scope_by_digest.items():
                                if other_scope == scope:
                                    receipts.pop(other_digest, None)
                            for other_future, other_digest in futures.items():
                                if other_future is future:
                                    continue
                                if scope_by_digest[other_digest] == scope:
                                    other_future.cancel()
                    elif scope not in terminal_scopes:
                        receipts[digest] = result
                    # else: a same-scope success completing after this
                    # candidate's own scope already went terminal -- ignored.

                if fatal_errors:
                    # Deterministic by digest, never by completion order --
                    # see this method's own docstring. Re-raised verbatim:
                    # never wrapped, converted, or suppressed.
                    raise fatal_errors[min(fatal_errors)]

        return ValidationRunBatchResult(
            receipts=tuple(receipts[digest] for digest in sorted(receipts)),
            ineligibilities=tuple(ineligibilities[digest] for digest in sorted(ineligibilities)),
        )
