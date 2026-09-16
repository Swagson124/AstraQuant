"""run_backtest: Phase 8 Task 8's local, explicit-input backtest runner and
CLI composition root.

`run_backtest(config_path, data_paths, output_dir)` composes every piece the
rest of Phase 8 already built -- a `BacktestConfig` loaded strictly from one
explicit local YAML file, a merged local bar feed built from one or more
explicit local JSONL data files, a fresh run-scoped `RiskContextService`,
`SimulatedExecutionHandler`/`AdmissionExecutionGateway`, and the shared
`EventDrivenEngine` -- runs one full backtest, derives a `BacktestResult`,
computes metrics/comparison (Task 7), and writes the canonical artifact set
(Task 8's own `BacktestArtifactWriter`/`build_run_id`) into
``output_dir/run_id``. Every input is explicit and local: no environment
variable is ever consulted (grep this module for ``os.environ``/
``os.getenv`` -- there is none), no URL is ever accepted, and this module
never imports Alpaca or reads ``.env``.

**No `tradebot.data.feed`/`tradebot.backtest.feed.MergedDataFeed` import.**
That import chain transitively imports `tradebot.core.calendar`, which fails
at import time in this repository's current Windows/Python 3.14 test
environment with a pre-existing, unrelated `tzdata`/`zoneinfo` gap
(independently reproduced: ``import tradebot.backtest.feed`` alone raises
``ModuleNotFoundError: No module named 'tzdata'`` via
``tradebot.data.aggregation`` -> ``tradebot.core.calendar``). `tests/
test_engine.py`'s own `_ListDataFeed` documents the identical, already-
established reason for avoiding this same import in Task 6's own test
module. This module instead implements its own minimal local multi-file
bar merge (`_LocalListFeed`/`_LocalMergedFeed`) replaying already-local
JSONL bar files -- no aggregation, no calendar, no network -- mirroring
`MergedDataFeed`'s own `(bar.end, symbol, timeframe)` merge order exactly
(see `_sort_key`) without depending on its unavailable import chain.
`EventDrivenEngine` itself only ever requires a duck-typed `next_bar()`
(see `core.engine`'s own construction guard), so this is a legitimate,
narrowly-justified substitution, not a behavioral shortcut.

**Strategy discovery.** This module never accepts a `strategies` parameter
(the plan's own `run_backtest(config_path, data_paths, output_dir)` has
none) -- it composes every *enabled* production strategy
(`strategies.base.build_strategies_from_config`, the exact same source real
paper/live composition will eventually use) whose `symbol` appears among
the symbols present in the supplied local bar data. `enabled` is a
deliberate, real gate (Gate A discipline, `build_strategies_from_config`'s
own docstring) -- this module never bypasses it to manufacture a "more
interesting" backtest; under the repository's currently committed
`config/strategies/*.yaml` (every strategy `enabled: false` pending Gate A),
`run_backtest` legitimately composes zero strategies and produces an
honest, empty-of-trades but otherwise complete artifact set. Flipping a
strategy's own `enabled: true` is the one sanctioned way to include it in a
`run_backtest` run -- never a `run_backtest`-specific override, keeping
exactly one source of truth for which strategies are live in this
codebase.

**`runtime_config_dir` (Task 9).** Settings/risk/strategy configuration is
read from exactly one directory, `runtime_config_dir` -- defaulting to the
fixed production `tradebot.core.config.DEFAULT_CONFIG_DIR`, but overridable
by an explicit local caller (e.g. a determinism proof composing from its
own temporary copy of that same committed content). That one directory is
threaded consistently into every consumer: `build_strategies_from_config`,
`RiskContextService.bootstrap(config_dir=...)`, and
`AdmissionStore(config_dir=...)` -- never a mix of the caller's override in
one place and the fixed default in another. `config_path` (the
`BacktestConfig` cash/cost parameters) remains its own separate, always-
explicit per-call input, mirroring `core.config.load_risk_config`'s own
fixed-directory convention for the parameters it does *not* cover.

**Real Phase 7D capital-control anchors are synchronized every bar (Task 9
exact-review remediation).** This module never seeds a one-time anchor from
`config.starting_cash` before the engine ever starts: `AdmissionExecution
Gateway.advance`, the one shared per-bar production seam `EventDrivenEngine`
already calls before any strategy dispatch/admission for that same bar,
itself calls `RiskContextService.roll_daily_baseline_for_new_trading_day`
*before* `handler.on_bar` runs (so a genuine UTC-trading-day rollover always
rolls from real pre-bar equity, never that same bar's own not-yet-applied
P&L) and `RiskContextService.synchronize_high_water_mark` after that bar's
own handler/lifecycle state is durable (post-bar equity, so a real new high
is never missed). The very first bar any real run ever processes therefore
self-initializes both anchors (using that bar's own real pre-bar equity,
which still equals `config.starting_cash` before any fill has happened)
strictly before any `ENTER_LONG` can be evaluated -- this module itself
never fabricates or seeds either anchor at all. Never more than those two
anchors -- no other Phase 7 capital-control state (control epochs,
liquidation batches) is fabricated or synchronized here.

**More than one matched strategy in a single run is supported (Task 9).**
`SimulatedExecutionHandler.submit_oto` deliberately carries no strategy
identity of its own (see `backtest.execution`'s module docstring) and relies
on a caller-injected `client_order_id -> strategy_id` resolver authority --
this module's own resolver now queries the real, durable
`AdmissionStore.resolve_strategy_id_for_client_order_id` (the exact
`entry_reservations.claimed_client_order_id -> strategy_id` authority every
real admission already commits before any OTO submission), rather than a
caller-built in-memory closure keyed off construction-time knowledge of
exactly one strategy. Correct for zero, one, or many concurrently admitted
strategies sharing this run's own `AdmissionStore`/`RiskContextService`.

**RiskContextService uses a replay clock, never the wall clock (Task 9).**
Every real `ENTER_LONG` admission requires broker evidence timestamped no
more than 30 seconds (wall-clock-independent; see `risk.
broker_snapshot_authority.MAX_BROKER_SNAPSHOT_AGE`) before its own
`evaluated_at` (always the triggering bar's own `bar.end`, set by
`core.engine`). A single fixed clock value can only ever satisfy that bound
for bars within 30 seconds of it; a real historical replay spans bars far
more than 30 seconds apart. `_ReplayClock` starts at `_compute_replay_origin`
-- the earliest `bar.start` across every supplied data file, never
`datetime.now(UTC)` -- and is advanced to each bar's own `end` by
`_ObservingFeed.next_bar` strictly before the engine can dispatch that same
bar's own signals, so `RiskContextService`'s broker-evidence timestamp
always matches the bar actually being evaluated, for any historical range,
and two runs over byte-identical bar data always replay from the identical
deterministic origin regardless of when either run actually executes.
Every other consumer that once used a real-wall-clock-derived instant
(capital-anchor seeding, `AdmissionStore`'s own clock) now uses this same
deterministic `replay_origin` -- `run_backtest` itself never calls
`datetime.now` at all.

**Robust immutable input capture (Task 9 TOCTOU remediation).** Before this
module ever loads provenance, computes `build_run_id`, constructs strategies,
or bootstraps `RiskContextService`/`AdmissionStore`, it snapshots every
required runtime config file (`runtime_config_dir/settings.yaml`,
`risk.yaml`, every `strategies/*.yaml`) and every explicit `data_paths` entry
into its own runner-owned temporary directory (`_snapshot_runtime_config_dir`
/ `_snapshot_data_paths`, each built on `_copy_exact_bytes`'s single
`read_bytes()`-then-`write_bytes()` capture) -- exactly once, each. Every
downstream consumer (`_load_run_provenance`, `build_run_id`,
`_load_local_bars`, `build_strategies_from_config`,
`RiskContextService.bootstrap(config_dir=...)`,
`AdmissionStore(config_dir=...)`) is thereafter pointed at those snapshot
paths only -- `checked_runtime_config_dir`/`checked_data_paths` (the
caller's own original paths) are never read again after the snapshot
completes. Without this, provenance/`build_run_id` and every later consumer
each independently re-read the same caller-supplied original path at a
different point in time; a mutation landing in that window (e.g. a strategy
YAML edited, or a data file rewritten, between the hash and the later read)
would make the written `provenance.json`/run ID silently disagree with what
was actually composed and executed -- a classic TOCTOU defect, not merely a
race on some incidental resource. `build_run_id` still hashes/serializes only
*content* (file bytes, parsed provenance), never a path, so snapshotting
changes no run ID for any caller whose inputs are not concurrently mutated:
identical bytes/models at different original locations still always produce
the identical run ID. `_snapshot_data_paths` snapshots each `data_paths`
entry into its own `{index:04d}/{basename}` subdirectory (never a flat
shared directory), so two entries sharing a basename -- different original
directories, or literally the same path supplied twice -- can never collide.
Every `_copy_exact_bytes` failure (a source read error, a destination write
error) fails closed as `RunBacktestInputError`, never a bare `OSError`. The
whole snapshot directory is removed in a `finally` block on every exit path
(success or failure), exactly like the pre-existing ephemeral
`RiskContextService` `work_dir` below it.
"""

from __future__ import annotations

import hashlib
import json
import re
import shutil
import tempfile
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path, PosixPath, WindowsPath

import yaml
from pydantic import ValidationError

from tradebot.backtest.artifacts import (
    BacktestArtifactWriter,
    BacktestRunProvenance,
    build_run_id,
)
from tradebot.backtest.capital_safety_protocol import (
    CapitalSafetyIneligibilityEvidence,
    _capital_safety_evidence_digest,
    _require_evidence_utc,
)
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.costs import CompositeCostModel
from tradebot.backtest.execution import SimulatedExecutionHandler
from tradebot.backtest.metrics import ControlActivationRecord, compare_strategies, compute_metrics
from tradebot.backtest.models import BacktestResult, build_activity_evidence
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.config import (
    DEFAULT_CONFIG_DIR,
    load_risk_config,
    load_settings,
    load_strategy_configs,
)
from tradebot.core.engine import EventDrivenEngine
from tradebot.core.exposure_ledger import _exact_product, _exact_sum
from tradebot.core.identity import (
    build_atr_evidence_identity,
    build_atr_evidence_stable_identity,
    build_control_epoch_id,
)
from tradebot.core.models import Bar, OrderSide, SignalAction
from tradebot.core.scaled_decimal import RoundingDirection, from_scaled_int, to_scaled_int
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import Timeframe
from tradebot.execution.admission.execution_lifecycle_store import (
    find_unique_application_receipt,
)
from tradebot.execution.admission.phase8_execution_schema import (
    _is_canonical_identifier_value,
    register_phase8_execution_sql_functions,
    verify_v9_schema_authority,
)
from tradebot.execution.admission.protective_exit_handoff_models import (
    InterveningStrategySignalCausalOrigin,
    ProtectiveExitHandoffInterveningStrategySignalMismatchError,
)
from tradebot.execution.admission.protective_exit_handoff_store import (
    _is_genuinely_reconstructed_non_strategy_signal_trigger,
    _verify_fresh_partial_entry_protective_authority,
    _verify_protective_fill_closure_graph_authority,
    verify_and_read_protective_exit_handoff,
)
from tradebot.execution.admission.risk_context_service import (
    PRICE_SCALE,
    QUANTITY_SCALE,
    RiskContextService,
)
from tradebot.execution.admission.signal_authority_index import (
    SignalIdentity,
    ZeroDownstreamAuthorityIndex,
    authenticate_terminal_policy_rejected_enter_batch,
    both_legs_share_current_policy_identity,
    build_zero_downstream_authority_index,
    current_authoritative_policy_hash,
    fetch_unique_entry_reservation_for_trigger,
    trigger_matches_current_policy,
    trigger_matches_current_policy_hash,
    trigger_matches_current_policy_hash_value,
)
from tradebot.execution.admission.store import AdmissionStore, resolve_entry_execution_terms
from tradebot.execution.admission_gateway import AdmissionExecutionGateway
from tradebot.execution.idempotency import build_canonical_identity
from tradebot.execution.signal_envelope_adapter import (
    SignalEnvelopeAdapter,
    SignalEnvelopeAdapterIntegrityError,
)
from tradebot.strategies.base import build_strategies_from_config
from tradebot.strategies.indicators import ATR

__all__ = [
    "CapitalSafetyIneligibilityEvidence",
    "RunBacktestCapitalSafetyIneligibleError",
    "RunBacktestControlEvidenceIntegrityError",
    "RunBacktestError",
    "RunBacktestInputError",
    "RunBacktestUnsupportedError",
    "run_backtest",
]

_CONCRETE_PATH_TYPES = (PosixPath, WindowsPath)
_ATR_SCALE = 4
"""Fractional digits this module's local ATR evidence source quantizes to
-- comfortably within `AtrEvidence.atr_scale`'s own [0, 8] domain, and finer
than PRICE_SCALE (2)."""


class RunBacktestError(Exception):
    """Base class for every domain exception this module raises -- the CLI
    catches this class specifically to report a clean, traceback-free
    refusal for any ordinary input problem."""


class RunBacktestInputError(RunBacktestError):
    """Raised for a missing/non-local/URL-like/malformed `config_path` or
    `data_paths` entry, or a malformed `BacktestConfig`/bar record -- fail-
    closed before any further composition proceeds."""


class RunBacktestUnsupportedError(RunBacktestError):
    """Raised when the composed inputs would require a capability this
    module does not implement (see module docstring) -- e.g. an ATR period
    this run's local ATR evidence source has no tracker for, or that has not
    yet seeded. Never silently approximated."""


class RunBacktestControlEvidenceIntegrityError(RunBacktestError):
    """Raised by `_read_control_activations` (Phase 9 Packet B v6c
    remediation) when a `control_epochs` row this run's own
    `RiskContextService` persisted does not carry exactly one authenticated
    `control_epoch_causation_evidence` row: missing or duplicate causation
    rows (`fetchall`-and-require-exactly-one, never `fetchone`, so a
    hostile schema lacking the production `PRIMARY KEY` constraint can never
    silently pick one arbitrary row among several), non-canonical or
    duplicate-key `evidence_json`, a recomputed hash disagreeing with the
    persisted `evidence_hash`, non-canonical `recorded_at`/`activated_at`/
    `deactivated_at`, a missing or disagreeing embedded/columnar
    `cause_type`, a missing `evidence_json.evaluated_at`, `control_epochs.
    activated_at`/`control_epoch_causation_evidence.recorded_at`/
    `evidence_json.evaluated_at` disagreeing with one another, or a
    `control_epoch_id` that does not equal `build_control_epoch_id(
    control_type, activated_at)`. A control activation is independently
    hash-bound result evidence, never a field `metrics.json`
    self-authorizes -- this scan runs before any `ControlActivationRecord`/
    `BacktestResult` is ever constructed, so a tampered or incomplete
    causation row can never silently reach evidence."""


class RunBacktestCapitalSafetyIneligibleError(RunBacktestError):
    """Raised by `run_backtest` in place of the original
    `ProtectiveExitHandoffInterveningStrategySignalMismatchError` only when
    the ephemeral admission ledger unambiguously re-authenticates, purely
    from that exception's own structured `causal_origin`, the exact narrow
    shape captured by `CapitalSafetyIneligibilityEvidence` -- never for any
    other relationship-mismatch subtype or cause, and never by inspecting the
    original exception's own message text. This run is not a success and
    carries no metrics; the
    CLI (`scripts/run_backtest.py`) is the one place that turns this into a
    durable, versioned sidecar artifact and a dedicated process exit code --
    this class itself performs no I/O."""

    def __init__(self, evidence: CapitalSafetyIneligibilityEvidence, *, run_id: str) -> None:
        if type(evidence) is not CapitalSafetyIneligibilityEvidence:
            raise ValueError(
                "RunBacktestCapitalSafetyIneligibleError requires an exact "
                f"CapitalSafetyIneligibilityEvidence, got {type(evidence)!r}"
            )
        if type(run_id) is not str or not run_id.strip():
            raise ValueError(
                f"RunBacktestCapitalSafetyIneligibleError requires a non-empty run_id, got "
                f"{run_id!r}"
            )
        super().__init__(
            f"run_backtest: capital-safety ineligible ({evidence.reason_code}) "
            f"strategy_id={evidence.strategy_id!r} symbol={evidence.symbol!r} "
            f"entry_reservation_id={evidence.entry_reservation_id!r}"
        )
        self.evidence = evidence
        self.run_id = run_id


# ---------------------------------------------------------------------------
# Explicit local-input validation (no URL, no environment, no discovery)
# ---------------------------------------------------------------------------


def _reject_url_and_resolve(value: str | Path, label: str) -> Path:
    """Rejects any `value` whose *original string form* contains `"://"`
    (http://, https://, s3://, ...) before ever constructing a `Path` from
    it -- `pathlib.Path` on Windows collapses `"https://x"` into
    `"https:\\x"` (independently verified), silently destroying the "://"
    substring a check performed *after* `Path()` construction would need to
    see. Accepting `str | Path` and checking the raw string first is the
    only way this rejection is reliable on every platform."""
    raw = value if isinstance(value, str) else str(value)
    if "://" in raw or re.match(r"^[A-Za-z][A-Za-z0-9+.-]+:[\\/]", raw):
        raise RunBacktestInputError(
            f"{label} must be a local filesystem path, never a URL: {raw!r}"
        )
    return Path(value)


def _require_local_file(path: Path, label: str) -> Path:
    if not path.is_file():
        raise RunBacktestInputError(f"{label} does not exist or is not a file: {path}")
    return path


def _require_local_dir(path: Path, label: str) -> Path:
    if not path.is_dir():
        raise RunBacktestInputError(f"{label} does not exist or is not a directory: {path}")
    return path


def _require_valid_runtime_config_dir(path: Path) -> Path:
    """Validates `runtime_config_dir` (Task 9) actually holds the exact
    layout `load_settings`/`load_risk_config`/`load_strategy_configs`/
    `build_strategies_from_config` all require -- `settings.yaml`,
    `risk.yaml`, and a `strategies/` subdirectory -- before this module
    ever composes anything from it. Never the committed
    `config/strategies/*.yaml` files themselves opened for writing: this
    only validates whatever local directory the caller supplied (its own
    default, `core.config.DEFAULT_CONFIG_DIR`, or an explicit local copy)."""
    _require_local_dir(path, "runtime_config_dir")
    _require_local_file(path / "settings.yaml", "runtime_config_dir/settings.yaml")
    _require_local_file(path / "risk.yaml", "runtime_config_dir/risk.yaml")
    _require_local_dir(path / "strategies", "runtime_config_dir/strategies")
    return path


def _load_run_provenance(runtime_config_dir: Path) -> BacktestRunProvenance:
    """Loads the exact settings/risk/strategy configuration content this
    run's own composition is built from (Task 9) -- every strategy config
    found in `runtime_config_dir/strategies/`, not only the currently
    `enabled` ones (see `BacktestRunProvenance`'s own docstring for why),
    sorted by name (`load_strategy_configs`'s own load order already
    satisfies this for a well-formed directory).

    Task 9 exact-review remediation (Important 3): `load_settings`/
    `load_risk_config`/`load_strategy_configs` read and parse ordinary
    caller-supplied local YAML with no error-boundary of their own -- a
    malformed `runtime_config_dir/risk.yaml` (or settings.yaml, or any
    `strategies/*.yaml`) previously let a raw `yaml.YAMLError` (e.g.
    `yaml.parser.ParserError`) or pydantic `ValidationError` escape all the
    way to the CLI, printing a bare traceback instead of this module's own
    clean `RunBacktestError` refusal. Every ordinary malformed-local-input
    failure from this exact loading step is converted to
    `RunBacktestInputError` here -- never a bare `except Exception`, which
    would also swallow a genuine unrelated runtime/trading fault raised
    from deeper in this same call stack."""
    try:
        return BacktestRunProvenance(
            settings=load_settings(runtime_config_dir),
            risk_config=load_risk_config(runtime_config_dir),
            strategy_configs=tuple(
                sorted(load_strategy_configs(runtime_config_dir), key=lambda config: config.name)
            ),
        )
    except yaml.YAMLError as exc:
        raise RunBacktestInputError(
            f"runtime_config_dir {runtime_config_dir!r}: invalid YAML: {exc}"
        ) from exc
    except ValidationError as exc:
        raise RunBacktestInputError(
            f"runtime_config_dir {runtime_config_dir!r}: invalid settings/risk/strategy "
            f"configuration: {exc}"
        ) from exc
    except OSError as exc:
        raise RunBacktestInputError(
            f"runtime_config_dir {runtime_config_dir!r}: could not read configuration: {exc}"
        ) from exc


def _load_backtest_config(config_path: Path) -> BacktestConfig:
    """Strict single-file YAML load -- mirrors `backtest.config.
    load_backtest_config`'s own strictness (reject non-mapping YAML, reject
    unknown fields via `BacktestConfig`'s own `extra="forbid"`), but reads
    one exact caller-supplied file path rather than a `config_dir` +
    fixed filename -- `run_backtest`'s own explicit-local-input contract."""
    try:
        text = config_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise RunBacktestInputError(f"could not read config_path {config_path}: {exc}") from exc
    try:
        loaded = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise RunBacktestInputError(f"invalid YAML in {config_path}: {exc}") from exc
    if loaded is None:
        loaded = {}
    if not isinstance(loaded, dict):
        raise RunBacktestInputError(
            f"{config_path} must contain a YAML mapping at its root, got {type(loaded).__name__}"
        )
    try:
        return BacktestConfig.model_validate(loaded)
    except ValidationError as exc:
        raise RunBacktestInputError(f"{config_path}: invalid backtest config: {exc}") from exc


def _load_local_bars(path: Path) -> tuple[Bar, ...]:
    """Parses one local JSONL bar file -- one canonical `Bar.model_dump
    (mode="json")`-shaped JSON object per line, conventionally one
    (symbol, timeframe) series per file (mirrors `HistoricalDataFeed`'s own
    one-series-per-feed convention) -- into a chronologically sorted tuple
    of `Bar`. Blank lines are skipped; a malformed line fails closed with
    `RunBacktestInputError` naming the exact file and line number."""
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise RunBacktestInputError(f"could not read data path {path}: {exc}") from exc

    bars: list[Bar] = []
    for line_number, line in enumerate(raw_text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        try:
            payload = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise RunBacktestInputError(f"{path}:{line_number}: invalid JSON: {exc}") from exc
        try:
            bar = Bar.model_validate(payload)
        except ValidationError as exc:
            raise RunBacktestInputError(f"{path}:{line_number}: invalid Bar record: {exc}") from exc
        bars.append(bar)

    return tuple(sorted(bars, key=lambda bar: (bar.start, bar.end)))


_FALLBACK_REPLAY_ORIGIN = datetime(2020, 1, 1, tzinfo=UTC)
"""Used only when every supplied data file is genuinely empty of bars (no
replay ever advances the clock past it) -- a fixed constant, never the
real wall clock, so this module's own "no datetime.now escape" contract
holds even in that degenerate case."""


def _compute_replay_origin(per_file_bars: tuple[tuple[Bar, ...], ...]) -> datetime:
    """The deterministic replay clock's own starting instant (Task 9): the
    earliest `bar.start` across every supplied data file -- never
    `datetime.now(UTC)`. Two runs over byte-identical bar data always
    start their replay clock at the identical instant, regardless of when
    either run actually executes."""
    starts = [bars[0].start for bars in per_file_bars if bars]
    return min(starts) if starts else _FALLBACK_REPLAY_ORIGIN


# ---------------------------------------------------------------------------
# Robust immutable input capture (Task 9 TOCTOU remediation -- see module
# docstring). Every required runtime config file/directory and each
# explicit local data file is read exactly once here, before any of this
# module's other consumers ever read it themselves.
# ---------------------------------------------------------------------------

_INPUT_SNAPSHOT_DIR_PREFIX = "tradebot-backtest-input-snapshot-"


def _copy_exact_bytes(source: Path, destination: Path, label: str) -> None:
    """Reads `source`'s complete contents in one `read_bytes()` call --
    capturing them at this exact instant, the one and only time this
    module ever reads `source` -- and writes that captured content
    unmodified to `destination`, creating its parent directory first if
    needed. Any `OSError` on either the read or the write is wrapped
    fail-closed as `RunBacktestInputError` naming `label`/`source`; a
    partial file this call itself created at `destination` is never left
    behind on a write failure (removed before the exception propagates --
    but only if `destination` is actually a file: e.g. a caller passing a
    pre-existing directory as `destination` must never have that
    directory itself removed, only the write failure reported)."""
    try:
        data = source.read_bytes()
    except OSError as exc:
        raise RunBacktestInputError(f"could not read {label} {source}: {exc}") from exc
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        destination.write_bytes(data)
    except OSError as exc:
        if destination.is_file():
            destination.unlink(missing_ok=True)
        raise RunBacktestInputError(
            f"could not snapshot {label} {source} to {destination}: {exc}"
        ) from exc


def _snapshot_runtime_config_dir(source: Path, destination: Path) -> Path:
    """Copies `source`'s exact `settings.yaml`/`risk.yaml`/
    `strategies/*.yaml` content into `destination`, once, before any
    consumer (`_load_run_provenance`, `build_strategies_from_config`,
    `RiskContextService.bootstrap`, `AdmissionStore`) ever reads
    configuration for this run -- every one of those consumers is
    thereafter pointed at `destination`, never `source` again, so a
    mutation to `source` made after this call returns can never be
    observed by any of them. `strategies/*.yaml` file names are preserved
    verbatim (never renamed): a `config_dir` can only ever hold one file
    per name, so no collision is possible there, and preserving names
    keeps `load_strategy_configs`'s own `sorted(glob("*.yaml"))` load
    order identical between `source` and `destination`."""
    _copy_exact_bytes(
        source / "settings.yaml", destination / "settings.yaml", "runtime_config_dir/settings.yaml"
    )
    _copy_exact_bytes(
        source / "risk.yaml", destination / "risk.yaml", "runtime_config_dir/risk.yaml"
    )
    source_strategies_dir = source / "strategies"
    try:
        strategy_files = sorted(source_strategies_dir.glob("*.yaml"))
    except OSError as exc:
        raise RunBacktestInputError(
            f"could not list runtime_config_dir/strategies {source_strategies_dir}: {exc}"
        ) from exc
    destination_strategies_dir = destination / "strategies"
    destination_strategies_dir.mkdir(parents=True, exist_ok=True)
    for strategy_file in strategy_files:
        _copy_exact_bytes(
            strategy_file,
            destination_strategies_dir / strategy_file.name,
            "runtime_config_dir/strategies file",
        )
    return destination


def _snapshot_data_paths(sources: tuple[Path, ...], destination_root: Path) -> tuple[Path, ...]:
    """Copies each `sources` entry's exact bytes into its own
    index-numbered subdirectory of `destination_root` --
    `destination_root/{index:04d}/{basename}` -- once, before
    `build_run_id` ever hashes it or `_load_local_bars` ever parses it.
    Every one of those consumers is thereafter pointed at the returned
    snapshot paths, never `sources` again. The index-numbered
    subdirectory (never a flat `destination_root/{basename}`) is what
    makes this collision-free for two (or more) `sources` entries that
    share a basename -- different original directories, or literally the
    same path supplied twice -- each entry always gets its own directory.
    Order is preserved exactly (`result[i]` is `sources[i]`'s own
    snapshot); `build_run_id`'s own digest sort and `_LocalMergedFeed`'s
    own bar-content merge are both already order-insensitive, so this
    correspondence exists only for the caller, not for any hashing/merge
    semantics."""
    snapshots = []
    for index, source in enumerate(sources):
        destination = destination_root / f"{index:04d}" / source.name
        _copy_exact_bytes(source, destination, "data_paths file")
        snapshots.append(destination)
    return tuple(snapshots)


# ---------------------------------------------------------------------------
# Local multi-file merged bar feed (see module docstring: no
# tradebot.data.feed import)
# ---------------------------------------------------------------------------


class _LocalListFeed:
    """Replays one already-parsed, already-sorted `tuple[Bar, ...]` --
    the simplest possible `next_bar()` source, matching
    `HistoricalDataFeed`'s own "pre-fetched once at construction" shape."""

    def __init__(self, bars: tuple[Bar, ...]) -> None:
        self._bars = bars
        self._index = 0

    def next_bar(self) -> Bar | None:
        if self._index >= len(self._bars):
            return None
        bar = self._bars[self._index]
        self._index += 1
        return bar


def _sort_key(bar: Bar) -> tuple[datetime, str, str, str, int]:
    timeframe: Timeframe = bar.timeframe
    return (bar.end, bar.symbol, timeframe.anchor.value, timeframe.unit.value, timeframe.amount)


class _LocalMergedFeed:
    """Merges one or more `_LocalListFeed` children into one
    `(bar.end, symbol, timeframe)`-ordered stream -- see module docstring
    for why this is a local reimplementation of `backtest.feed.
    MergedDataFeed`'s own merge algorithm rather than an import of it."""

    def __init__(self, feeds: tuple[_LocalListFeed, ...]) -> None:
        self._feeds = feeds
        self._buffers: list[Bar | None] = [None] * len(feeds)
        self._exhausted: list[bool] = [False] * len(feeds)
        self._last_ends: list[datetime | None] = [None] * len(feeds)

    def next_bar(self) -> Bar | None:
        self._fill_buffers()
        index = self._select_next_index()
        if index is None:
            return None
        bar = self._buffers[index]
        self._buffers[index] = None
        return bar

    def _fill_buffers(self) -> None:
        for index, feed in enumerate(self._feeds):
            if self._buffers[index] is not None or self._exhausted[index]:
                continue
            bar = feed.next_bar()
            if bar is None:
                self._exhausted[index] = True
                continue
            last_end = self._last_ends[index]
            if last_end is not None and bar.end < last_end:
                raise RunBacktestInputError(
                    f"data feed {index} moved backward: bar.end {bar.end!r} < previous end "
                    f"{last_end!r}"
                )
            self._last_ends[index] = bar.end
            self._buffers[index] = bar

    def _select_next_index(self) -> int | None:
        best_index: int | None = None
        best_key = None
        keys_seen: set[tuple[datetime, str, str, str, int]] = set()
        for index, bar in enumerate(self._buffers):
            if bar is None:
                continue
            key = _sort_key(bar)
            if key in keys_seen:
                raise RunBacktestInputError(
                    f"duplicate canonical bar key across data feeds: {key!r}"
                )
            keys_seen.add(key)
            if best_key is None or key < best_key:
                best_key = key
                best_index = index
        return best_index


class _ReplayClock:
    """Mutable clock tracking the most recently observed bar's own `end`
    (Task 9). `RiskContextService.evaluate_and_admit_entry` acquires broker
    evidence timestamped by this clock and then requires that evidence be
    no more than `risk.broker_snapshot_authority.MAX_BROKER_SNAPSHOT_AGE`
    (30s) older than its own `evaluated_at` (always the triggering bar's
    own `bar.end`, set by `core.engine`). A fixed clock value can only ever
    match one instant; a real historical replay spans many bars far more
    than 30s apart, so the clock must track the replay's own current bar
    time, not a single fixed moment. Starts at `initial` (used only if
    ever queried before the first bar is observed)."""

    def __init__(self, initial: datetime) -> None:
        self._current = initial

    def advance(self, at: datetime) -> None:
        self._current = at

    def __call__(self) -> datetime:
        return self._current


class _ObservingFeed:
    """Wraps `_LocalMergedFeed`, feeding every bar it yields into
    `atr_provider.observe_bar` and `replay_clock.advance` *before*
    returning it to the engine -- so a `RiskContextService.
    evaluate_and_admit_entry` call triggered by that exact bar's own
    signal dispatch (which happens strictly after this `next_bar()` call
    returns) always sees ATR state and a clock that already reflect this
    bar, never a stale one-bar-late value."""

    def __init__(
        self,
        inner: _LocalMergedFeed,
        atr_provider: _LocalAtrEvidenceSource,
        replay_clock: _ReplayClock,
    ) -> None:
        self._inner = inner
        self._atr_provider = atr_provider
        self._replay_clock = replay_clock

    def next_bar(self) -> Bar | None:
        bar = self._inner.next_bar()
        if bar is not None:
            self._atr_provider.observe_bar(bar)
            self._replay_clock.advance(bar.end)
        return bar


# ---------------------------------------------------------------------------
# Local ATR evidence source: real Wilder ATR from the replayed local bars
# ---------------------------------------------------------------------------


class _LocalAtrEvidenceSource:
    """Computes real Wilder-smoothed ATR (`strategies.indicators.ATR`, the
    same approved indicator production strategies already use) from the
    exact local historical bars this run replays -- never a fixed or
    fabricated value.

    `get_atr_evidence` stamps `acquired_at` from its own caller-supplied
    `decision_time` (Task 9) -- the exact replay instant the evidence is
    being acquired for, always the triggering bar's own `bar.end` -- never
    a single fixed wall-clock-ish value. `risk.atr_evidence_authority.
    require_atr_evidence_authoritative` requires `acquired_at <=
    evaluated_at` (and no more than `MAX_ATR_EVIDENCE_AGE` before it); a
    fixed value can only ever satisfy that bound for bars near the moment
    this run itself started, so a real historical replay (bars from months
    or years in the past) would otherwise see evidence "from the future"
    and fail closed with `AtrEvidenceAuthorityViolationError` for every
    admission attempt."""

    def __init__(
        self, *, atr_periods_by_stream: Mapping[tuple[str, Timeframe], frozenset[int]]
    ) -> None:
        self._trackers: dict[tuple[str, Timeframe, int], ATR] = {
            (symbol, timeframe, period): ATR(period)
            for (symbol, timeframe), periods in atr_periods_by_stream.items()
            for period in periods
        }

    def observe_bar(self, bar: Bar) -> None:
        for (symbol, timeframe, _period), tracker in self._trackers.items():
            if symbol == bar.symbol and timeframe == bar.timeframe:
                tracker.update(bar.high, bar.low, bar.close)

    def get_atr_evidence(
        self,
        *,
        symbol: str,
        timeframe: Timeframe,
        decision_time: datetime,
        bar_identity: str,
        atr_period: int,
    ) -> AtrEvidence:
        tracker = self._trackers.get((symbol, timeframe, atr_period))
        if tracker is None:
            raise RunBacktestUnsupportedError(
                f"no local ATR tracker configured for symbol={symbol!r} atr_period={atr_period!r}"
            )
        raw_value = tracker.value()
        if raw_value is None:
            raise RunBacktestUnsupportedError(
                f"ATR for symbol={symbol!r} atr_period={atr_period!r} has not yet seeded "
                f"({atr_period} bars of history required) at decision_time={decision_time!r}"
            )
        exact = from_scaled_int(
            to_scaled_int(Decimal(str(raw_value)), _ATR_SCALE, RoundingDirection.FLOOR),
            _ATR_SCALE,
        )
        if exact <= 0:
            raise RunBacktestUnsupportedError(
                f"computed local ATR for symbol={symbol!r} atr_period={atr_period!r} quantized "
                "to a non-positive value"
            )
        identity = build_atr_evidence_identity(
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=exact,
            atr_scale=_ATR_SCALE,
            source_identity="tradebot.backtest.runner._LocalAtrEvidenceSource",
            source_version="v1",
            acquired_at=decision_time,
        )
        stable_identity = build_atr_evidence_stable_identity(
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=exact,
            atr_scale=_ATR_SCALE,
            source_identity="tradebot.backtest.runner._LocalAtrEvidenceSource",
            source_version="v1",
        )
        return AtrEvidence(
            schema_version=ATR_EVIDENCE_SCHEMA_VERSION,
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=exact,
            atr_scale=_ATR_SCALE,
            source_identity="tradebot.backtest.runner._LocalAtrEvidenceSource",
            source_version="v1",
            acquired_at=decision_time,
            evidence_identity=identity,
            stable_identity=stable_identity,
        )


def _atr_period_for(parameters: object) -> int | None:
    """Reads the ATR period a strategy's own parameters declare --
    `atr_period` (momentum_breakout, trend_following) or `stop_atr_period`
    (mean_reversion, see `core.config.MeanReversionParameters`'s own
    docstring) -- never both, never neither, for any currently registered
    strategy type."""
    period = getattr(parameters, "atr_period", None)
    if period is None:
        period = getattr(parameters, "stop_atr_period", None)
    return period


# ---------------------------------------------------------------------------
# Strategy resolver: the real, durable parent-client-order-id -> strategy_id
# authority (Task 9) -- correct for zero, one, or many matched strategies
# ---------------------------------------------------------------------------


def _build_strategy_resolver(admission_store: AdmissionStore):
    """Every real `ENTER_LONG` admission durably commits its own
    `entry_reservations.claimed_client_order_id -> strategy_id` row before
    `AdmissionExecutionGateway._route_enter_long` ever calls
    `handler.submit_oto` (see `route()`'s own sequencing in
    `execution.admission_gateway`) -- so a resolver that simply queries that
    same durable authority through `admission_store.
    resolve_strategy_id_for_client_order_id` is always correct, for any
    number of concurrently admitted strategies sharing this run's own
    `AdmissionStore`, never a caller-built closure limited to construction-
    time knowledge of exactly one strategy."""

    def _resolve(client_order_id: str) -> str:
        return admission_store.resolve_strategy_id_for_client_order_id(client_order_id)

    return _resolve


# ---------------------------------------------------------------------------
# Scoring-window replay (Phase 9 Packet B, focused Critical remediation).
# `run_backtest` always replays every supplied bar (unchanged) -- an
# optional `score_start`/`score_end` pair instead scopes which *evidence*
# (equity curve, completed round trips, control activations) counts toward
# this run's own metrics/artifacts, exactly mirroring `ValidationFold`'s own
# half-open `[score_start, score_end)` convention (design doc, "Walk-forward
# scoring": "replayed from the canonical anchor through the relevant fold
# end. Scoring uses only complete round trips whose entry and exit are both
# inside the scoring interval. Equity scoring starts from the first
# scoring-boundary mark"). Every bar strictly before `score_start` still
# runs through the real engine/risk/gateway/simulator path -- warming up
# indicators, opening real positions, and genuinely evaluating (and, if
# warranted, activating) daily-loss/drawdown controls -- it is only ever
# excluded from the *scored* equity curve/round trips, never skipped by the
# replay itself.
# ---------------------------------------------------------------------------


def _require_utc_datetime(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise RunBacktestInputError(f"{name} must be timezone-aware UTC, got {value!r}")


def _scope_result_to_scoring_window(
    result: BacktestResult, score_start: datetime, score_end: datetime
) -> BacktestResult:
    """Filters `result.equity_curve` to points at/after `score_start` and
    strictly before `score_end` (the first surviving point is therefore the
    real engine's own mark at or immediately after `score_start` --
    "the first scoring-boundary mark", already reflecting every position and
    control effect the full warmup replay produced), and `result.
    round_trip_trades` to only those whose `entry_time`/`exit_time` are
    *both* inside that same half-open interval. `execution_results` (the
    raw fill-level audit trail) is left complete/unfiltered -- Phase 8's own
    trade-level metrics never read it directly (see `metrics.py`'s module
    docstring). `result.control_activations` is left untouched here -- see
    `_activations_overlapping_scoring_window` (Phase 9 Packet B v6a
    remediation, invariant (D)), applied by `run_backtest` before this
    function's own `result` is ever constructed."""
    scoped_equity_curve = tuple(
        point for point in result.equity_curve if score_start <= point.at < score_end
    )
    scoped_round_trip_trades = tuple(
        trade
        for trade in result.round_trip_trades
        if trade.entry_time >= score_start and trade.exit_time < score_end
    )
    scoped = BacktestResult(
        config=result.config,
        equity_curve=scoped_equity_curve,
        execution_results=result.execution_results,
        round_trip_trades=scoped_round_trip_trades,
        control_activations=result.control_activations,
    )
    if result.activity is not None:
        activity = build_activity_evidence(
            result=scoped,
            bar_observations=result.activity.bar_observations,
            route_observations=result.activity.route_observations,
            replay_round_trip_trades=result.activity.replay_round_trip_trades,
            score_start=score_start,
            score_end=score_end,
        )
        scoped = BacktestResult(**{**scoped.model_dump(mode="python"), "activity": activity})
    return scoped


def _activations_overlapping_scoring_window(
    activations: tuple[ControlActivationRecord, ...], score_start: datetime, score_end: datetime
) -> tuple[ControlActivationRecord, ...]:
    """Retains every control activation whose real active interval
    `[activated_at, deactivated_at or +inf)` overlaps the half-open scoring
    window `[score_start, score_end)` -- including a warmup activation that
    began *before* `score_start` and is either still active (`deactivated_at
    is None`) or deactivated strictly after `score_start` (Phase 9 Packet B
    v6a remediation, invariant (D); design doc, "no daily-loss or drawdown
    control activation is hidden by later recovery"). An activation that
    both began and ended strictly before `score_start`, or that only begins
    at/after `score_end`, never overlaps and is excluded."""
    return tuple(
        activation
        for activation in activations
        if activation.activated_at < score_end
        and (activation.deactivated_at is None or activation.deactivated_at > score_start)
    )


def _reject_duplicate_json_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """`object_pairs_hook` for `json.loads` -- rejects a duplicate JSON
    object key fail-closed rather than silently keeping only the last value
    (Python `json`'s own default). Mirrors `phase7d_schema._reject_
    duplicate_keys`'s own documented rationale."""
    seen: set[str] = set()
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in seen:
            raise ValueError(f"duplicate JSON object key: {key!r}")
        seen.add(key)
        result[key] = value
    return result


def _canonical_causation_json_dumps(obj: object) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _require_canonical_utc_timestamp(label: str, raw: object) -> datetime:
    """`label`'s own persisted timestamp column must be canonical UTC
    ISO-8601 spelling -- exact `.isoformat()` output only, matching
    `phase7d_schema._parse_canonical_utc`'s own documented rationale: every
    timestamp this codebase's stores ever persist is written via `datetime.
    isoformat()` on an already-UTC-aware value, so any other spelling can
    only originate from tampering. Returns the parsed value. Phase 9 Packet
    B v6c remediation applies this to every `control_epochs`/`control_
    epoch_causation_evidence` timestamp column this module reads
    (`activated_at`/`deactivated_at` too, not just `recorded_at`)."""
    if type(raw) is not str:
        raise RunBacktestControlEvidenceIntegrityError(
            f"{label} must be a persisted TEXT timestamp, got {raw!r}"
        )
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise RunBacktestControlEvidenceIntegrityError(
            f"{label} {raw!r} is not a valid ISO-8601 timestamp: {exc}"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0) or parsed.isoformat() != raw:
        raise RunBacktestControlEvidenceIntegrityError(
            f"{label} {raw!r} is not canonical UTC ISO-8601 spelling"
        )
    return parsed


_CAUSATION_CAUSE_TYPE_TO_CONTROL_TYPE: dict[str, str] = {
    "daily_loss_breach": "daily_loss_breach",
    "drawdown_breach": "drawdown_breach",
}
"""`daily_loss_breach`/`drawdown_breach` only -- `_read_control_activations`
already filters `control_epochs` to these two `control_type` values (a
`kill_switch` epoch is a distinct, externally-triggered operator action no
ordinary backtest replay can produce), so `cause_type == 'kill_switch_file'`
(the third value `phase7d_schema`'s own committed `CHECK` constraint allows)
can never legitimately appear here."""

_CAUSATION_EVIDENCE_SCHEMA_VERSION = 2
"""The exact `schema_version` every genuine `daily_loss_breach`/
`drawdown_breach` causation row's `evidence_json` embeds -- both
`Phase7DCapitalControlStore._prepare_daily_loss_breach_evidence`/
`_prepare_drawdown_breach_evidence` (`phase7d_capital_control_store.py`)
mint only this one literal value; there is no other genuine mint path for
either cause type this backtest replay can ever produce."""

_CAUSATION_EVIDENCE_ANCHOR_EQUITY_FIELD: dict[str, str] = {
    "daily_loss_breach": "daily_baseline_equity",
    "drawdown_breach": "high_water_mark_equity",
}
"""The one cause-specific v2 evidence field name distinguishing
`_prepare_daily_loss_breach_evidence`'s own payload from `_prepare_
drawdown_breach_evidence`'s -- every other v2 field name below is shared
verbatim between both mint paths."""

_CAUSATION_EVIDENCE_COMMON_STRING_FIELDS = (
    "evaluator_version",
    "policy_hash",
    "limit_pct",
    "exposure_ledger_snapshot_identity",
    "account_snapshot_identity",
    "anchor_event_id",
    "account_equity",
    "detail",
)
"""Every plain non-empty-string v2 causation-evidence field both mint paths
embed identically -- `schema_version`/`cause_type`/`evaluated_at`/
`is_breached`/the cause-specific anchor-equity field each have their own
distinct type/invariant, checked separately."""

_SHA256_HEX_PATTERN = re.compile(r"^[0-9a-f]{64}$")

_CAUSATION_EVIDENCE_EVALUATOR_VERSION: dict[str, str] = {
    "daily_loss_breach": "daily_loss_guard_v1",
    "drawdown_breach": "drawdown_guard_v1",
}
"""The exact `evaluator_version` string each cause type's own mint path
embeds -- `Phase7DCapitalControlStore._DAILY_LOSS_EVALUATOR_VERSION`/
`_DRAWDOWN_EVALUATOR_VERSION` (`phase7d_capital_control_store.py`)
respectively -- never the other cause's own version string."""

_CAUSATION_EVIDENCE_ANCHOR_EVENT_ID_PATTERN: dict[str, re.Pattern[str]] = {
    "daily_loss_breach": re.compile(r"^dbe-[0-9a-f]{32}$"),
    "drawdown_breach": re.compile(r"^hwe-[0-9a-f]{16}$"),
}
"""Cause-appropriate deterministic anchor identity shape. A genuine
`daily_loss_breach` anchor is always the current trading day's `daily_
baseline_events` row, minted only via `core.identity.build_daily_baseline_
rollover_event_id` (a `dbe-` prefix over a 32-lowercase-hex SHA-256
prefix) -- backtest replay's own `roll_daily_baseline_for_new_trading_day`
seam (see this module's docstring above) never exercises the alternate
account-activity-adjustment mint path. A genuine `drawdown_breach` anchor
is always the current `high_water_mark_events` row, minted only via
`Phase7DCapitalControlStore.advance_high_water_mark_using_connection`'s own
`_new_id("hwe")` (a `hwe-` prefix over 16 lowercase hex digits drawn from a
random UUID) -- the account-activity-adjustment `hwe-`-prefixed 32-hex path
is likewise never exercised by backtest replay's `synchronize_high_water_
mark` seam."""

_CAUSATION_EVIDENCE_ANCHOR_TABLE: dict[str, str] = {
    "daily_loss_breach": "daily_baseline_events",
    "drawdown_breach": "high_water_mark_events",
}
_CAUSATION_EVIDENCE_ANCHOR_TABLE_EQUITY_COLUMN: dict[str, str] = {
    "daily_loss_breach": "baseline_equity",
    "drawdown_breach": "high_water_mark_equity",
}
"""The persisted anchor table/equity-column pair each cause type's own
`anchor_event_id` must resolve to -- both tables share this same run's one
SQLite database with `control_epoch_causation_evidence`, so the referenced
anchor authority is always available to cross-check."""


def _require_causation_evidence_string_field(
    control_epoch_id: str, parsed: dict, field: str
) -> str:
    value = parsed[field]
    if type(value) is not str or not value.strip():
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json.{field} "
            f"must be a non-empty string, got {value!r}"
        )
    return value


def _require_canonical_percent_causation_decimal(
    control_epoch_id: str, field: str, raw: str
) -> Decimal:
    """`field`'s own string must parse as a finite Decimal within
    `core.config.PercentagePolicyField`'s own `[0, 100]` domain (`RiskConfig.
    daily_loss_limit_pct`/`max_drawdown_circuit_breaker_pct`) -- rejects
    non-Decimal text, NaN, +/-Infinity, and any out-of-range percentage.

    Returns the *canonical* Decimal: a signed-zero value (`Decimal('-0.0')`
    -- the exact string a genuine `RiskConfig` percent field's legitimate
    0% limit can serialize as, since `PercentagePolicyField`'s own `ge=0`
    float validation admits `-0.0`) is collapsed to unsigned `Decimal(0)`,
    exactly mirroring `risk.position_limits._canonical_unsigned_percent` --
    both `evaluate_daily_loss`/`evaluate_drawdown` call that same helper
    before ever multiplying by a limit, because `_exact_product` rejects
    any negative sign bit regardless of numeric value. Callers must use
    this function's own return value wherever `limit_pct` feeds arithmetic
    -- never re-parse `raw` directly -- or that same sign bit leaks back
    in."""
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json."
            f"{field} must parse as an exact Decimal, got {raw!r}"
        ) from exc
    if not value.is_finite() or value < 0 or value > 100:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json."
            f"{field} must be a finite Decimal in [0, 100] (matching core.config."
            f"PercentagePolicyField's own domain), got {raw!r}"
        )
    if value == 0:
        return Decimal(0)
    return value


def _require_positive_finite_causation_decimal(
    control_epoch_id: str, field: str, raw: str
) -> Decimal:
    """`field`'s own string must parse as a finite, strictly positive
    Decimal -- matching `risk.daily_loss_guard`/`risk.drawdown_guard`'s own
    identical `account_equity`/`daily_baseline_equity`/`high_water_mark_
    equity` invariant (each evaluator rejects `<= 0`, which -- since
    `Decimal('-0') == 0` -- also rejects negative zero). Rejects
    non-Decimal text, NaN, +/-Infinity, zero, and any negative value."""
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json."
            f"{field} must parse as an exact Decimal, got {raw!r}"
        ) from exc
    if not value.is_finite() or value <= 0:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json."
            f"{field} must be a finite, strictly positive Decimal (matching risk.daily_loss_"
            f"guard/risk.drawdown_guard's own account/anchor equity invariant), got {raw!r}"
        )
    return value


def _authenticate_causation_evidence_v2_shape(
    parsed: dict, *, control_epoch_id: str, cause_type: str
) -> None:
    """Authenticates `parsed`'s own complete `schema_version == 2` shape for
    `cause_type` (Phase 9 Packet B remediation, Important finding 2): the
    exact mandatory field set, per-field type, and cause-specific invariants
    both `Phase7DCapitalControlStore._prepare_daily_loss_breach_evidence`/
    `_prepare_drawdown_breach_evidence` actually mint -- never merely
    `cause_type`/`evaluated_at` alone. Rejects a missing or non-`2`
    `schema_version`, an incomplete or over-complete field set (e.g. a
    hand-rolled two-field `{cause_type, evaluated_at}` payload, or the
    other cause type's own anchor-equity field name substituted for this
    one's), a wrong field type, or an `is_breached` other than `True` (a
    control epoch can only ever be minted from a genuine breach).

    Causation remediation follow-up: also authenticates the actual
    cause-specific v2 *semantic* contract, never merely arbitrary non-empty/
    Decimal-parseable strings -- `evaluator_version` must be exactly this
    `cause_type`'s own evaluator (`_CAUSATION_EVIDENCE_EVALUATOR_VERSION`,
    never the other cause's), `anchor_event_id` must match this cause
    type's own deterministic identity shape
    (`_CAUSATION_EVIDENCE_ANCHOR_EVENT_ID_PATTERN`), `policy_hash`/
    `exposure_ledger_snapshot_identity` must each be a canonical lowercase
    64-hex SHA-256 digest, `limit_pct` must be a finite Decimal in the
    production `[0, 100]` percent domain, and `account_equity`/the
    cause-specific anchor-equity field must each be a finite, strictly
    positive Decimal -- rejecting NaN, +/-Infinity, negative, and negative-
    zero values the same way `risk.daily_loss_guard`/`risk.drawdown_guard`
    themselves would. Called only for `cause_type in _CAUSATION_CAUSE_TYPE_
    TO_CONTROL_TYPE`, so `cause_type` is always one of the two known keys."""
    anchor_field = _CAUSATION_EVIDENCE_ANCHOR_EQUITY_FIELD[cause_type]
    expected_fields = frozenset(
        {"schema_version", "cause_type", "evaluated_at", "is_breached", anchor_field}
        | set(_CAUSATION_EVIDENCE_COMMON_STRING_FIELDS)
    )
    actual_fields = frozenset(parsed)
    if actual_fields != expected_fields:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json must "
            f"contain exactly the schema_version={_CAUSATION_EVIDENCE_SCHEMA_VERSION} "
            f"{cause_type!r} field set {sorted(expected_fields)!r}, got {sorted(actual_fields)!r}"
        )

    schema_version = parsed["schema_version"]
    if type(schema_version) is not int or schema_version != _CAUSATION_EVIDENCE_SCHEMA_VERSION:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json."
            f"schema_version must be exactly the int {_CAUSATION_EVIDENCE_SCHEMA_VERSION!r}, "
            f"got {schema_version!r}"
        )

    for field in _CAUSATION_EVIDENCE_COMMON_STRING_FIELDS:
        _require_causation_evidence_string_field(control_epoch_id, parsed, field)
    _require_causation_evidence_string_field(control_epoch_id, parsed, anchor_field)
    _require_causation_evidence_string_field(control_epoch_id, parsed, "evaluated_at")

    for sha256_field in ("policy_hash", "exposure_ledger_snapshot_identity"):
        sha256_value = parsed[sha256_field]
        if _SHA256_HEX_PATTERN.fullmatch(sha256_value) is None:
            raise RunBacktestControlEvidenceIntegrityError(
                f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json."
                f"{sha256_field} must be a canonical lowercase 64-hex SHA-256 digest, got "
                f"{sha256_value!r}"
            )

    expected_evaluator_version = _CAUSATION_EVIDENCE_EVALUATOR_VERSION[cause_type]
    evaluator_version = parsed["evaluator_version"]
    if evaluator_version != expected_evaluator_version:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json."
            f"evaluator_version for cause_type {cause_type!r} must be exactly "
            f"{expected_evaluator_version!r}, got {evaluator_version!r}"
        )

    anchor_event_id = parsed["anchor_event_id"]
    anchor_event_id_pattern = _CAUSATION_EVIDENCE_ANCHOR_EVENT_ID_PATTERN[cause_type]
    if anchor_event_id_pattern.fullmatch(anchor_event_id) is None:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json."
            f"anchor_event_id for cause_type {cause_type!r} must match "
            f"{anchor_event_id_pattern.pattern!r}, got {anchor_event_id!r}"
        )

    _require_canonical_percent_causation_decimal(control_epoch_id, "limit_pct", parsed["limit_pct"])
    _require_positive_finite_causation_decimal(
        control_epoch_id, "account_equity", parsed["account_equity"]
    )
    _require_positive_finite_causation_decimal(control_epoch_id, anchor_field, parsed[anchor_field])

    is_breached = parsed["is_breached"]
    if type(is_breached) is not bool or is_breached is not True:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json."
            f"is_breached must be exactly True, got {is_breached!r}"
        )


def _authenticate_causation_evidence_anchor_row(
    conn, *, control_epoch_id: str, cause_type: str, parsed: dict, activated_at: datetime
) -> None:
    """Causation remediation follow-up: `parsed["anchor_event_id"]` must
    resolve to a genuinely persisted anchor row in this exact same run's
    SQLite database -- `daily_baseline_events` for `daily_loss_breach`,
    `high_water_mark_events` for `drawdown_breach` (`_CAUSATION_EVIDENCE_
    ANCHOR_TABLE`/`_CAUSATION_EVIDENCE_ANCHOR_TABLE_EQUITY_COLUMN`) --
    never merely a well-formed-looking string. Requires: a matching row
    exists (a well-formed but wrong/unlinked anchor is rejected); its own
    scaled-integer equity (`core.scaled_decimal.from_scaled_int`) equals
    `parsed`'s own already-validated anchor-equity Decimal exactly (an
    anchor-row equity mismatch is rejected -- evidence can never
    self-authorize a value the persisted anchor authority disagrees with);
    and its own canonical `recorded_at` is never after `activated_at` (an
    anchor cannot justify a breach evaluated before that anchor was ever
    established). Called only after `_authenticate_causation_evidence_v2_
    shape` has already validated `anchor_event_id`'s own format and the
    anchor-equity field's own finite/positive Decimal domain."""
    table = _CAUSATION_EVIDENCE_ANCHOR_TABLE[cause_type]
    equity_column = _CAUSATION_EVIDENCE_ANCHOR_TABLE_EQUITY_COLUMN[cause_type]
    anchor_field = _CAUSATION_EVIDENCE_ANCHOR_EQUITY_FIELD[cause_type]
    anchor_event_id = parsed["anchor_event_id"]

    row = conn.execute(
        f"SELECT {equity_column}, money_scale, recorded_at FROM {table} WHERE event_id = ?",
        (anchor_event_id,),
    ).fetchone()
    if row is None:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json."
            f"anchor_event_id {anchor_event_id!r} does not correspond to any persisted "
            f"{table} row"
        )

    stored_equity = row[equity_column]
    stored_scale = row["money_scale"]
    if type(stored_equity) is not int or type(stored_scale) is not int:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: {table} row for "
            f"anchor_event_id {anchor_event_id!r} must persist {equity_column}/money_scale as "
            "SQLite INTEGER"
        )
    try:
        persisted_equity = from_scaled_int(stored_equity, stored_scale)
    except ValueError as exc:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: {table} row for "
            f"anchor_event_id {anchor_event_id!r} has an unreadable scaled equity: {exc}"
        ) from exc

    evidence_equity = Decimal(parsed[anchor_field])
    if persisted_equity != evidence_equity:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json."
            f"{anchor_field} {evidence_equity!r} disagrees with the persisted {table}."
            f"{equity_column} {persisted_equity!r} for anchor_event_id {anchor_event_id!r}"
        )

    anchor_recorded_at = _require_canonical_utc_timestamp(
        f"{table} row for anchor_event_id {anchor_event_id!r}: recorded_at",
        row["recorded_at"],
    )
    if anchor_recorded_at > activated_at:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: {table}.recorded_at "
            f"{row['recorded_at']!r} for anchor_event_id {anchor_event_id!r} is after this "
            f"row's own activated_at {activated_at.isoformat()!r} -- an anchor cannot justify a "
            "breach evaluated before that anchor was ever established"
        )

    _require_genuine_breach_predicate(
        control_epoch_id,
        anchor_field=anchor_field,
        anchor_equity=persisted_equity,
        account_equity=Decimal(parsed["account_equity"]),
        limit_pct=_require_canonical_percent_causation_decimal(
            control_epoch_id, "limit_pct", parsed["limit_pct"]
        ),
    )


def _require_genuine_breach_predicate(
    control_epoch_id: str,
    *,
    anchor_field: str,
    anchor_equity: Decimal,
    account_equity: Decimal,
    limit_pct: Decimal,
) -> None:
    """Causation remediation follow-up (Important finding): independently
    recomputes the exact cross-multiplied breach predicate `risk.daily_
    loss_guard.evaluate_daily_loss`/`risk.drawdown_guard.evaluate_drawdown`
    themselves compute -- `100 * anchor_equity >= 100 * account_equity +
    anchor_equity * limit_pct` -- from already-authenticated persisted
    anchor equity, evidence `account_equity`, and evidence `limit_pct`, and
    requires it to hold. `evidence_json.is_breached` is never trusted
    alone: `account_equity` strictly above `anchor_equity` can never
    breach a nonnegative `limit_pct`; a genuine decline too small to cross
    `limit_pct` never breaches either; and at `limit_pct == 100` no
    strictly positive `account_equity` can ever breach (the inequality
    reduces to `account_equity <= 0`). Boundary equality (`lhs == rhs`) is
    still accepted -- both evaluators themselves use `>=`, never `>`.
    Uses `core.exposure_ledger._exact_product`/`_exact_sum`, the identical
    ambient-Decimal-context-independent exact arithmetic both evaluators
    use, never a plain `Decimal` multiply/add that could silently round or
    trap under a hostile ambient context. `_exact_product`/`_exact_sum`
    themselves reject any negative sign bit (including signed zero) with a
    raw `ValueError` -- every caller must already hand this function
    canonicalized, sign-collapsed operands (`_require_positive_finite_
    causation_decimal`/`_require_canonical_percent_causation_decimal`'s own
    return values, never a raw re-parse of the evidence string), but a raw
    `ValueError` is still never allowed to leak past this integrity scan:
    caught here and re-raised as the one typed `RunBacktestControl
    EvidenceIntegrityError` every other check in this scan already uses."""
    try:
        lhs = _exact_product(Decimal(100), anchor_equity)
        rhs = _exact_sum(
            (
                _exact_product(Decimal(100), account_equity),
                _exact_product(anchor_equity, limit_pct),
            )
        )
    except ValueError as exc:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json's own "
            f"account_equity={account_equity!r}/limit_pct={limit_pct!r} against persisted anchor "
            f"{anchor_field}={anchor_equity!r} could not be evaluated by the exact breach "
            f"predicate arithmetic: {exc}"
        ) from exc
    if lhs < rhs:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json's own "
            f"account_equity={account_equity!r}/limit_pct={limit_pct!r} against persisted anchor "
            f"{anchor_field}={anchor_equity!r} does not satisfy the production breach predicate "
            "(100 * anchor >= 100 * equity + anchor * limit_pct) -- evidence_json.is_breached is "
            "never trusted alone"
        )


def _authenticate_causation_evidence(
    conn, *, control_epoch_id: str, control_type: str, activated_at_raw: str
) -> None:
    """Authenticates `control_epoch_id`'s own `control_epoch_causation_
    evidence` row before any `ControlActivationRecord`/`BacktestResult`
    evidence is ever constructed from it (Phase 9 Packet B v6c remediation):
    a control activation is independently hash-bound result evidence, never
    a field `metrics.json` self-authorizes. Mirrors `phase7d_schema._scan_
    causation_evidence_integrity`'s own documented checks, applied read-only
    to exactly this one already-selected `control_epochs` row (never a
    schema-wide preflight scan, and never a write of any kind).

    Reads with `fetchall` and requires exactly one matching row -- never
    `fetchone`, which would silently pick one arbitrary row and ignore a
    duplicate under a hostile schema that lacks (or no longer enforces) the
    production `control_epoch_causation_evidence.control_epoch_id PRIMARY
    KEY` constraint. `evidence_json`'s own embedded `cause_type`/
    `evaluated_at` are mandatory (never optional, "if present" checks) --
    the production evidence schema (`phase7d_capital_control_store.
    _prepare_daily_loss_breach_evidence`/`_prepare_drawdown_breach_
    evidence`) always embeds both, so a row missing either can only be
    tampered or hand-rolled. Phase 9 Packet B remediation, Important
    finding 2: `_authenticate_causation_evidence_v2_shape` additionally
    requires the *complete* mandatory `schema_version == 2` field set,
    per-field type, and cause-specific invariants both mint paths actually
    embed -- an underspecified payload carrying only `cause_type`/
    `evaluated_at` (or any other incomplete/over-complete/mistyped shape)
    is rejected before any of the checks below ever run. `activated_at`
    (the `control_epochs` column),
    `recorded_at` (the causation row's own column), and `evidence_json.
    evaluated_at` must all agree exactly -- `_mint_control_epoch` always
    persists `recorded_at = activated_at.isoformat()`, and this codebase's
    own admission-side re-authentication (`risk_context_service`'s own
    `evaluated_at` cross-check) already requires `evidence_json.
    evaluated_at == activated_at` for a genuine mint -- so any disagreement
    among the three can only originate from tampering."""
    rows = conn.execute(
        "SELECT cause_type, evidence_json, evidence_hash, recorded_at "
        "FROM control_epoch_causation_evidence WHERE control_epoch_id = ?",
        (control_epoch_id,),
    ).fetchall()
    if len(rows) != 1:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epochs row {control_epoch_id!r} must have exactly one matching "
            f"control_epoch_causation_evidence row, found {len(rows)}"
        )
    row = rows[0]
    try:
        parsed = json.loads(row["evidence_json"], object_pairs_hook=_reject_duplicate_json_keys)
    except ValueError as exc:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json is not "
            f"valid duplicate-key-free JSON: {exc}"
        ) from exc
    if not isinstance(parsed, dict):
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json must "
            f"parse as a JSON object, got {type(parsed).__name__}"
        )
    canonical = _canonical_causation_json_dumps(parsed)
    if row["evidence_json"] != canonical:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json is not "
            "byte-identical to its own canonical serialization"
        )
    recomputed_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    if recomputed_hash != row["evidence_hash"]:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: recomputed evidence "
            f"hash {recomputed_hash!r} disagrees with the persisted evidence_hash "
            f"{row['evidence_hash']!r}"
        )
    _require_canonical_utc_timestamp(
        f"control_epoch_causation_evidence row {control_epoch_id!r}: recorded_at",
        row["recorded_at"],
    )
    if "cause_type" not in parsed:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json must "
            "embed its own cause_type"
        )
    embedded_cause_type = parsed["cause_type"]
    if embedded_cause_type != row["cause_type"]:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json's own "
            f"cause_type {embedded_cause_type!r} disagrees with the column value "
            f"{row['cause_type']!r}"
        )
    expected_control_type = _CAUSATION_CAUSE_TYPE_TO_CONTROL_TYPE.get(row["cause_type"])
    if expected_control_type is None or expected_control_type != control_type:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: cause_type "
            f"{row['cause_type']!r} is inconsistent with linked control_epochs.control_type "
            f"{control_type!r}"
        )
    _authenticate_causation_evidence_v2_shape(
        parsed, control_epoch_id=control_epoch_id, cause_type=row["cause_type"]
    )
    activated_at = _require_canonical_utc_timestamp(
        f"control_epochs row {control_epoch_id!r}: activated_at", activated_at_raw
    )
    expected_control_epoch_id = build_control_epoch_id(control_type, activated_at)
    if expected_control_epoch_id != control_epoch_id:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epochs row {control_epoch_id!r} does not equal its own deterministic "
            f"build_control_epoch_id(control_type={control_type!r}, "
            f"activated_at={activated_at_raw!r}) = {expected_control_epoch_id!r}"
        )
    embedded_evaluated_at = parsed["evaluated_at"]
    if row["recorded_at"] != activated_at_raw or embedded_evaluated_at != activated_at_raw:
        raise RunBacktestControlEvidenceIntegrityError(
            f"control_epoch_causation_evidence row {control_epoch_id!r}: control_epochs."
            f"activated_at ({activated_at_raw!r}), control_epoch_causation_evidence."
            f"recorded_at ({row['recorded_at']!r}), and evidence_json.evaluated_at "
            f"({embedded_evaluated_at!r}) must all agree exactly"
        )
    _authenticate_causation_evidence_anchor_row(
        conn,
        control_epoch_id=control_epoch_id,
        cause_type=row["cause_type"],
        parsed=parsed,
        activated_at=activated_at,
    )


def _timeframe_text(timeframe: Timeframe) -> str:
    """The exact flat `"{amount}{unit}:{anchor}"` text representation this
    codebase's persisted `trigger_signal_envelopes.timeframe`/`Capital
    SafetyIneligibilityEvidence.timeframe` columns already use -- mirrors
    `signal_envelope_adapter._timeframe_text` (kept local rather than
    imported since that helper is private to its own module)."""
    return f"{timeframe.amount}{timeframe.unit.value}:{timeframe.anchor.value}"


def _capital_safety_scaled_quantity(field: str, value: float, scale: int) -> int:
    """Reconstructs the exact scaled integer a REAL-column quantity/price
    (`fills.quantity`, `orders.filled_quantity`) was originally derived
    from -- the identical `Decimal(str(value))` -> `to_scaled_int(...,
    RoundingDirection.FLOOR)` -> exact-round-trip-check idiom already used
    by `execution_lifecycle_store._scaled` -- raising `ValueError` (caught by
    this module's own broad authentication guard) rather than ever silently
    accepting an inexact float."""
    if type(value) is not float or not (value == value) or value in (float("inf"), float("-inf")):
        raise ValueError(f"{field} must be an exact finite float")
    decimal_value = Decimal(str(value))
    scaled = to_scaled_int(decimal_value, scale, RoundingDirection.FLOOR)
    if Decimal(scaled).scaleb(-scale) != decimal_value:
        raise ValueError(f"{field} is not exact at scale {scale}")
    return scaled


def _authenticate_weighted_fill_price(
    fill_rows: Sequence[Mapping[str, object]],
    *,
    quantity_scale: int,
    price_scale: int,
    expected_total_quantity_scaled: int,
    order_filled_avg_price: object,
) -> bool:
    """Mirrors `phase8_execution_schema._ExactFillAuthorityAggregate`'s own
    SQL aggregate exactly (never a SQLite/Python REAL `SUM(quantity *
    price)`): every real fill's own quantity/price independently rescaled
    without rounding, the Python-integer-accumulated total quantity equal
    to `expected_total_quantity_scaled`, and the deterministic floor of
    the weighted numerator divided by that total quantity equal to the
    order's own exactly-scaled `filled_avg_price`. At least one fill row
    is required; any invalid/non-positive/mismatched row or a floor-
    average disagreement fails closed (returns `False`)."""
    if type(expected_total_quantity_scaled) is not int or expected_total_quantity_scaled <= 0:
        return False
    if not fill_rows:
        return False
    total_quantity = 0
    weighted = 0
    for fill_row in fill_rows:
        try:
            quantity = _capital_safety_scaled_quantity(
                "fills.quantity", fill_row["quantity"], quantity_scale
            )
            price = _capital_safety_scaled_quantity("fills.price", fill_row["price"], price_scale)
        except ValueError:
            return False
        if quantity <= 0 or price <= 0:
            return False
        total_quantity += quantity
        weighted += quantity * price
    if total_quantity != expected_total_quantity_scaled:
        return False
    try:
        order_avg_price_scaled = _capital_safety_scaled_quantity(
            "orders.filled_avg_price", order_filled_avg_price, price_scale
        )
    except ValueError:
        return False
    if order_avg_price_scaled <= 0:
        return False
    return weighted // total_quantity == order_avg_price_scaled


def _authenticate_opening_entry_order(
    conn,
    entry: Mapping[str, object],
    *,
    strategy_id: str,
    symbol: str,
    entry_decision_time: datetime,
    entry_trigger_key: str,
    fill_upper_bound: datetime,
    expected_status: str,
    config_dir: Path,
):
    """Authenticates an `entry_reservations` row's own claimed BUY order
    exactly like `protective_exit_handoff_store._verify_referenced_graph_
    authority`'s own parent-order authentication -- reservation identity/
    provenance (`expected_client_order_id`/`client_order_id_scheme`/
    `client_order_id_scheme_version`/`identity_source_type`/
    `identity_source_id`/`claimed_at`), the order's own canonical
    identity/order_type/time_in_force/price terms/broker identity, and
    every real fill it produced independently enumerated, chronologically
    bounded (never before `entry_decision_time`, never after
    `fill_upper_bound`), each proven by its own unique newly-applied
    `execution_batches` receipt, and weighted-average-price-agreeing with
    the order's own `filled_avg_price` -- never a third, weaker definition
    of "this ENTER genuinely, cleanly filled" (independent re-review
    remediation, requirement 1).

    `expected_status` (`"filled"` or `"partially_filled"`) is the caller's
    own already-authenticated reservation shape, never inferred here --
    the order's own `status` must agree with it exactly. Every check that
    is order-terms-only (canonical identity, `order_type`/`time_in_force`,
    price terms, broker identity, per-fill identity/chronology/batch
    receipt, weighted-average fill price) applies identically to both
    shapes; only the requested-quantity cross-check is shape-aware: the
    order's own requested `quantity` always binds to the reservation's own
    `original_quantity` (its full requested size, `PARTIALLY_FILLED`
    included), never silently narrowed to the filled portion -- so a
    genuinely partial fill is authenticated as exactly that, never
    quietly upgraded to a fully-filled shape. Returns the validated
    `orders` row on an exact, unambiguous match; `None` for anything
    else."""
    if (
        entry["expected_client_order_id"] != entry["claimed_client_order_id"]
        or entry["client_order_id_scheme"] != "strategy_signal_v1"
        or entry["client_order_id_scheme_version"] != 1
        or entry["identity_source_type"] != "trigger_signal_envelope"
        or entry["identity_source_id"] != entry_trigger_key
        or type(entry["claimed_at"]) is not int
    ):
        return None
    order_row = conn.execute(
        "SELECT canonical_identity, strategy_id, symbol, side, status, quantity, "
        "order_type, time_in_force, stop_price, limit_price, broker_order_id, "
        "filled_quantity, filled_avg_price, submitted_at FROM orders WHERE client_order_id = ?",
        (entry["claimed_client_order_id"],),
    ).fetchone()
    if order_row is None:
        return None
    entry_order_type, entry_time_in_force, _protective_order_type = resolve_entry_execution_terms(
        symbol, config_dir=config_dir
    )
    expected_identity = build_canonical_identity(
        strategy_id, symbol, OrderSide.BUY, entry_decision_time
    )
    if (
        order_row["side"] != "buy"
        or order_row["strategy_id"] != strategy_id
        or order_row["symbol"] != symbol
        or order_row["status"] != expected_status
        or order_row["canonical_identity"] != expected_identity
        or order_row["order_type"] != entry_order_type
        or order_row["time_in_force"] != entry_time_in_force
        or order_row["stop_price"] is not None
        or order_row["limit_price"] is None
        or not _is_canonical_identifier_value(order_row["broker_order_id"])
    ):
        return None
    order_submitted_at = _require_canonical_utc_timestamp(
        f"orders {entry['claimed_client_order_id']!r}: submitted_at", order_row["submitted_at"]
    )
    scale = entry["quantity_scale"]
    price_scale = entry["price_scale"]
    try:
        requested_scaled = _capital_safety_scaled_quantity(
            "orders.quantity", order_row["quantity"], scale
        )
        filled_scaled = _capital_safety_scaled_quantity(
            "orders.filled_quantity", order_row["filled_quantity"], scale
        )
        expected_limit_price = float(from_scaled_int(entry["max_limit_price"], price_scale))
    except ValueError:
        return None
    if (
        # The order's own requested size always binds to the reservation's
        # own full `original_quantity` -- for a `FILLED` reservation this
        # already equals `filled_quantity` (the caller's own prior
        # full-quantity projection check), and for a genuinely
        # `PARTIALLY_FILLED` one it is strictly larger -- never narrowed
        # to whatever happened to fill.
        requested_scaled != entry["original_quantity"]
        or filled_scaled != entry["filled_quantity"]
        or order_row["limit_price"] != expected_limit_price
    ):
        return None
    fill_rows = conn.execute(
        "SELECT fill_id, client_order_id, symbol, side, quantity, price, filled_at "
        "FROM fills WHERE client_order_id = ?",
        (entry["claimed_client_order_id"],),
    ).fetchall()
    if not fill_rows:
        return None
    fill_ids = [row["fill_id"] for row in fill_rows]
    if len(set(fill_ids)) != len(fill_ids):
        return None
    for fill_row in fill_rows:
        if fill_row["symbol"] != symbol or fill_row["side"] != "buy":
            return None
        fill_at = _require_canonical_utc_timestamp(
            f"fills row {fill_row['fill_id']!r}: filled_at", fill_row["filled_at"]
        )
        # Independent-review remediation (Finding 2): a fill can never be
        # authenticated as genuinely produced by this order unless the
        # order was itself already submitted at or before that fill --
        # never merely bounded by entry_decision_time/fill_upper_bound
        # alone, which a fill dated before the order's own submitted_at
        # would otherwise still satisfy.
        if not (entry_decision_time <= order_submitted_at <= fill_at <= fill_upper_bound):
            return None
        if (
            find_unique_application_receipt(
                conn,
                order_id=entry["claimed_client_order_id"],
                fill_id=fill_row["fill_id"],
                not_before=fill_at,
                not_after=fill_upper_bound,
            )
            is None
        ):
            return None
    if not _authenticate_weighted_fill_price(
        fill_rows,
        quantity_scale=scale,
        price_scale=price_scale,
        expected_total_quantity_scaled=entry["filled_quantity"],
        order_filled_avg_price=order_row["filled_avg_price"],
    ):
        return None
    return order_row


def _authenticate_origin_exit_envelope(
    conn, causal_origin: InterveningStrategySignalCausalOrigin
) -> tuple[str, str, Timeframe] | None:
    """Authenticates `causal_origin.exit_trigger_key`'s own EXIT_LONG
    strategy-signal envelope exactly -- via the identical `SignalEnvelope
    Adapter` production admission already trusts (canonical trigger-key
    recomputation, `source_bar_identity` shape, canonical payload bytes/
    hash -- never a hand-rolled re-check), requiring the adapter's own
    typed `action`/`decision_time` to agree with `causal_origin` -- purely
    by identity, never by re-discovering "the" fresh exit from a free scan.
    Returns `(strategy_id, symbol, timeframe)` on an exact match, `None`
    for anything else."""
    try:
        envelope = SignalEnvelopeAdapter(conn).get_for_trigger(causal_origin.exit_trigger_key)
    except SignalEnvelopeAdapterIntegrityError:
        return None
    if envelope.action is not SignalAction.EXIT_LONG:
        return None
    if envelope.decision_time != causal_origin.exit_decision_time:
        return None
    return envelope.strategy_id, envelope.symbol, envelope.timeframe


def _authenticate_origin_closure_graph(
    conn,
    causal_origin: InterveningStrategySignalCausalOrigin,
    *,
    strategy_id: str,
    symbol: str,
    config_dir: Path,
    current_policy_hash: str,
) -> dict[str, object] | None:
    """Authenticates the stale protective-fill closure graph named by
    `causal_origin`'s own IDs by consuming the exact production authority
    `find_protective_fill_closed_episode` itself uses to prove this shape
    (`protective_exit_handoff_store._verify_protective_fill_closure_graph_
    authority`) -- never an independent runner-only reimplementation of
    any subset of that graph proof (third-pass architectural remediation):
    parent entry order/reservation/envelope/opening-fill/CPA/OTO-child
    graph, protective stop economics, target type/TIF/prices/broker/
    weighted-average/fill-price chronology, and close-reservation
    counters/provenance, all in one call. Only the causal identity binding
    the verifier itself does not take as an input (`causal_origin.opening_
    entry_trigger_key`'s own reciprocal linkage to the episode's real
    opening reservation) is checked here first. Returns a dict with
    `position_episode_id`/`closed_at` (`datetime`)/`opening_entry_decision_
    time` (`datetime`)/`timeframe` on an exact match; `None` if the episode
    or its opening reservation cannot even be located. Any deeper graph
    disagreement propagates as the verifier's own typed exception, caught
    by this module's own outer broad guard.

    `current_policy_hash` (complexity fix, Codex review) is always caller-
    supplied -- `_authenticate_capital_safety_ineligibility` computes this
    run's own current authoritative policy hash exactly once for its
    entire causal-origin scan and threads it into every role checked here
    and in `_authenticate_origin_intervening_window`; this function never
    reloads/reparses `config/risk.yaml` itself."""
    episode = conn.execute(
        "SELECT opening_entry_reservation_id FROM position_episodes WHERE position_episode_id = ?",
        (causal_origin.position_episode_id,),
    ).fetchone()
    if episode is None:
        return None
    opening_entry = conn.execute(
        "SELECT trigger_key FROM entry_reservations WHERE entry_reservation_id = ?",
        (episode["opening_entry_reservation_id"],),
    ).fetchone()
    if (
        opening_entry is None
        or opening_entry["trigger_key"] != causal_origin.opening_entry_trigger_key
    ):
        return None
    # Finding 6 (origin trigger role): the stale closure's own opening
    # ENTER must itself carry the exact current authoritative canonical-
    # policy identity -- never a `RiskConfig` value-equality comparison,
    # which a stale schema version can satisfy despite being a genuinely
    # different canonical policy. `_verify_protective_fill_closure_graph_
    # authority` below proves the graph's own internal consistency but
    # never this cross-cutting, current-run policy-identity requirement.
    if not trigger_matches_current_policy_hash_value(
        conn, causal_origin.opening_entry_trigger_key, current_policy_hash
    ):
        return None

    close_reservation = conn.execute(
        "SELECT quantity_scale, price_scale, granted_quantity FROM close_reservations "
        "WHERE close_reservation_id = ?",
        (causal_origin.protective_close_reservation_id,),
    ).fetchone()
    if close_reservation is None:
        return None
    protective_stop = conn.execute(
        "SELECT protective_stop_id FROM protective_stops WHERE close_reservation_id = ?",
        (causal_origin.protective_close_reservation_id,),
    ).fetchone()
    if protective_stop is None:
        return None

    _verify_protective_fill_closure_graph_authority(
        conn,
        trigger_key=causal_origin.exit_trigger_key,
        strategy_id=strategy_id,
        symbol=symbol,
        quantity_scale=close_reservation["quantity_scale"],
        price_scale=close_reservation["price_scale"],
        episode_id=causal_origin.position_episode_id,
        close_reservation_id=causal_origin.protective_close_reservation_id,
        protective_stop_id=protective_stop["protective_stop_id"],
        target_client_order_id=causal_origin.protective_close_order_id,
        granted_quantity=close_reservation["granted_quantity"],
        decision_time=causal_origin.exit_decision_time,
        closed_at=causal_origin.closure_event_at,
        # This module's own `_authenticate_origin_intervening_window` scan
        # (run immediately after this closure graph is proven) already
        # independently classifies every same-series occupant between
        # this closure and the current EXIT -- including the exact fresh
        # partial ENTER `causal_origin.intervening_trigger_key` names --
        # so the production graph-authority's own blanket "any intervening
        # entry_reservations row is fatal ambiguity" gate (calibrated for
        # its own free-discovery candidate-acceptance use, never for a
        # caller that already knows exactly which occupant exists and has
        # independently proven it harmless) must not be re-applied here.
        reject_intervening_entry_reservation_ambiguity=False,
        # Authoritative runtime config snapshot (independent re-review
        # remediation, third pass): every config-resolved field this
        # proof checks (target time_in_force/order_type) must be resolved
        # against this exact run's own `config_dir` -- never the
        # verifier's own committed-default fallback, which could
        # genuinely diverge from what this run actually used.
        config_dir=config_dir,
    )

    opening_envelope = SignalEnvelopeAdapter(conn).get_for_trigger(
        causal_origin.opening_entry_trigger_key
    )
    return {
        "position_episode_id": causal_origin.position_episode_id,
        "closed_at": causal_origin.closure_event_at,
        "opening_entry_decision_time": opening_envelope.decision_time,
        "timeframe": opening_envelope.timeframe,
    }


def _intervening_exit_is_authority_free(
    index: ZeroDownstreamAuthorityIndex, *, trigger_key: str
) -> bool:
    """A same-series EXIT_LONG dispatched at or after the candidate
    closure's own `closure_event_at` (independent re-review remediation,
    requirement 1: equality shares this same authority-free gate, never an
    unconditional pass) can only ever be excused -- whether as the
    historical/equality-time closure-causing candidate or as a strictly-
    after duplicate exit notice -- exactly like `find_protective_fill_
    closed_episode`'s own classification loop -- when it carries zero
    downstream authority of any kind. P1 remediation (exhaustive schema
    review): the prior narrow shape checked only `close_reservations` (P1)
    and a stray canonical-SELL `orders` row (P3), silently ignoring every
    other trigger-bound/deterministic-identity authority table (a bare
    `risk_decisions` row, or any OTO/handoff/batch descendant, was
    previously invisible to this exact gate). This now consults the
    identical comprehensive `ZeroDownstreamAuthorityIndex` the broker-inert
    cycle's own two legs are held to -- never a weaker rule for a leftover,
    unpaired EXIT than for a paired one."""
    return index.is_broker_inert(trigger_key)


def _authenticate_broker_inert_completed_signal_cycle(
    conn,
    *,
    enter_trigger_key: str,
    enter_decision_time: datetime,
    exit_trigger_key: str,
    exit_decision_time: datetime,
    closure_event_at: datetime,
    window_end: datetime,
    index: ZeroDownstreamAuthorityIndex,
    batch_authenticated_inert_enters: frozenset[str],
) -> bool:
    """Authenticates one strictly-ordered, adjacent ENTER_LONG -> EXIT_LONG
    signal cycle that the admission pipeline never acted on at all -- never
    a weakening of `_authenticate_resolved_intervening_round_trip`'s own
    admitted-and-FILLED authority, and never a blanket excuse for any bare
    ENTER with no reservation (Phase 9 real-BTC-replay remediation: a real
    multi-year window between a stale protective closure and a much later
    fresh partial entry can hold many hundreds of these -- a momentum-
    style strategy re-emitting the identical ENTER_LONG/EXIT_LONG pair every
    bar while already flat, each one genuinely dispatched and durably
    enveloped but never reaching the admission pipeline at all, e.g.
    because it was suppressed while a position from a wholly different,
    already-excused round trip was still open). The EXIT leg always uses
    the comprehensive, preloaded `index` alone -- strict, never the batched
    fallback. The ENTER leg is strict-inert-or-batch-authenticated: `index.
    is_broker_inert(enter_trigger_key)` first (identical to the EXIT leg),
    falling back only to whether the caller's own pre-computed `batch_
    authenticated_inert_enters` already proved this exact trigger_key both
    a genuine terminal-rejection graph *and* exclusion-aware inert (see
    `authenticate_terminal_policy_rejected_enter_batch`) -- this function
    itself never re-authenticates or rebuilds any index; the caller builds
    the strict index once and the batched fallback set at most once per
    causal-origin window, regardless of how many pairs it scans. Both legs
    must share `index`'s own current authoritative canonical-policy hash.
    The ENTER must strictly precede the EXIT, and both must fall strictly
    inside the open interval `(closure_event_at, window_end)` -- the causal
    origin's own stale closure and this run's own current EXIT,
    respectively (independent re-review remediation, P2: a pair landing
    exactly at `window_end`, the current EXIT's own decision_time, was
    previously never rejected here; the causal origin's own separate
    stale-closure equality-time EXIT handling is untouched -- this bound is
    the *upper*, current-EXIT boundary, never the lower one). Returns
    `True` only on an exact, unambiguous match; the caller is solely
    responsible for pairing candidates by strict chronological adjacency
    against the *original* total ordering (never a pre-filtered one) so a
    nested, duplicated, or otherwise malformed cycle is never offered to
    this function as a clean pair in the first place.

    Real-BTC-replay remediation (root cause of the ongoing Task 8 blocker):
    a real risk pipeline evaluates -- and durably rejects -- every one of
    these duplicate ENTER re-dispatches (a genuine, terminal `risk_
    evaluation_attempts`/`admission_verdicts` pair), so `index.is_broker_
    inert(enter_trigger_key)` is never `True` for the ENTER leg at real
    scale, even though that rejection itself proves zero capital exposure.
    `index` (the shared, comprehensive sweep every other role in this
    module is held to) is never modified to excuse this -- when it alone
    says the ENTER leg is not inert, this falls back to the caller's own
    pre-computed batch result (`execution.admission.signal_authority_
    index.authenticate_terminal_policy_rejected_enter_batch`), which
    independently proves that exact terminal-rejection shape and zero
    *other* downstream descendant for every candidate in the window at
    once, never folded into `index` itself, so a rejected ENTER is never
    globally broker-inert for any other role/caller. The EXIT leg always
    uses the comprehensive `index` alone -- this fallback is ENTER-only,
    matching the real asymmetry a strategy's own duplicate-EXIT-while-flat
    dispatch never reaching risk evaluation at all leaves behind."""
    if not (closure_event_at < enter_decision_time < exit_decision_time < window_end):
        return False
    if not index.is_broker_inert(exit_trigger_key):
        return False
    enter_is_inert = (
        index.is_broker_inert(enter_trigger_key)
        or enter_trigger_key in batch_authenticated_inert_enters
    )
    if not enter_is_inert:
        return False
    return both_legs_share_current_policy_identity(
        conn,
        enter_trigger_key=enter_trigger_key,
        exit_trigger_key=exit_trigger_key,
        index=index,
    )


def _authenticate_resolved_intervening_round_trip(
    conn,
    *,
    strategy_id: str,
    symbol: str,
    timeframe: Timeframe,
    enter_trigger_key: str,
    enter_decision_time: datetime,
    window_end: datetime,
    closure_event_at: datetime,
    excluded_trigger_keys: frozenset[str],
    excluded_episode_id: str,
    config_dir: Path,
) -> str | None:
    """Proves `enter_trigger_key`'s own ENTER_LONG occupant and its own
    strategy-initiated closing EXIT_LONG together form one complete,
    already-CLOSED, entirely unrelated round trip -- never merely "some
    ENTER exists" or "some EXIT exists" in isolation -- by consuming the
    exact production authority for a resolved `strategy_exit` handoff
    (`protective_exit_handoff_store.verify_and_read_protective_exit_
    handoff`, the same non-mutating `get()` proof `ProtectiveExitHandoff
    Store` itself uses: full parent entry order/reservation/envelope/
    opening-fill/CPA/OTO-child graph, superseded stop/reservation
    provenance, and replacement economics) rather than an independent
    runner-only reimplementation of that graph (third-pass architectural
    remediation) -- never a protective-stop fill. Returns the matched
    EXIT_LONG occupant's own trigger_key on an exact, unambiguous match;
    `None` for anything else -- including a resolved pair that touches
    `excluded_episode_id` (the causal origin's own stale closure) or
    either of `excluded_trigger_keys` (the causal origin's own opening
    ENTER/current EXIT), which this helper must never independently
    re-excuse under a different name. Resolved-pair forgiveness temporal
    bound (independent re-review remediation, requirement 5): this whole
    round trip -- its own ENTER decision, not merely its own closure --
    must fall wholly after `closure_event_at` (the causal origin's own
    stale protective closure); a separate round trip that began while the
    stale episode was still open remains fatal, never excused under a
    different episode's name."""
    # Finding 5: `entry_reservations.trigger_key` is not declared UNIQUE --
    # a bare `.fetchone()` silently accepts one arbitrary row out of a real
    # duplicate, and never notices an opposite-side `close_reservations`
    # row sharing this exact `trigger_key`. `fetch_unique_entry_reservation_
    # for_trigger` requires exact cardinality one and rejects the
    # opposite-side collision.
    entry = fetch_unique_entry_reservation_for_trigger(conn, enter_trigger_key)
    if (
        entry is None
        or entry["state"] != "FILLED"
        or entry["position_episode_id"] is None
        or entry["position_episode_id"] == excluded_episode_id
        or entry["strategy_id"] != strategy_id
        or entry["symbol"] != symbol
    ):
        return None
    if enter_decision_time <= closure_event_at:
        # Requirement 5: never merely "after its own ENTER and before the
        # current EXIT" -- a round trip that begins at or before the stale
        # episode's own closure is never wholly after it, regardless of
        # when it later, independently closes.
        return None

    episode = conn.execute(
        "SELECT strategy_id, symbol, state, closed_at FROM position_episodes "
        "WHERE position_episode_id = ?",
        (entry["position_episode_id"],),
    ).fetchone()
    if (
        episode is None
        or episode["state"] != "CLOSED"
        or episode["strategy_id"] != strategy_id
        or episode["symbol"] != symbol
        or episode["closed_at"] is None
    ):
        return None
    closed_at = datetime.fromisoformat(episode["closed_at"])
    _require_evidence_utc("closure_closed_at", closed_at)
    if closed_at <= enter_decision_time or closed_at > window_end:
        return None

    close_reservation_rows = conn.execute(
        "SELECT close_reservation_id, trigger_key FROM close_reservations "
        "WHERE position_episode_id = ? AND reservation_kind = 'strategy_exit'",
        (entry["position_episode_id"],),
    ).fetchall()
    if len(close_reservation_rows) != 1:
        # Never "at least one qualifying close_reservations row exists" --
        # exactly one, unambiguous strategy-exit closure per episode.
        return None
    close_reservation = close_reservation_rows[0]
    exit_trigger_key = close_reservation["trigger_key"]
    if exit_trigger_key is None or exit_trigger_key in excluded_trigger_keys:
        return None
    # Finding: this round trip's own admission/fill/handoff graph being
    # genuine never implies its own persisted risk-policy evidence is --
    # both legs must independently carry the exact current authoritative
    # canonical-policy hash (schema v2, evaluator v1, current config), the
    # identical rule `_authenticate_broker_inert_completed_signal_cycle`'s
    # own paired legs and every role `_authenticate_origin_intervening_
    # window` accepts are already held to (Finding 6); a stale-schema
    # reconstruction of an equal `RiskConfig` is never accepted. No
    # `ZeroDownstreamAuthorityIndex` exists yet at this point in the scan
    # (this authenticator runs strictly before `_authenticate_origin_
    # intervening_window` builds one), so this reuses `trigger_matches_
    # current_policy_hash` -- the same config_dir-only current-policy proof
    # already used for the origin trigger's own identical before-the-index
    # role -- never a hand-rolled reimplementation.
    if not (
        trigger_matches_current_policy_hash(conn, enter_trigger_key, config_dir)
        and trigger_matches_current_policy_hash(conn, exit_trigger_key, config_dir)
    ):
        return None

    handoff_id_rows = conn.execute(
        "SELECT handoff_id FROM protective_exit_handoffs "
        "WHERE strategy_exit_close_reservation_id = ?",
        (close_reservation["close_reservation_id"],),
    ).fetchall()
    if len(handoff_id_rows) != 1:
        # Never "at least one handoff row exists" -- exactly one, and it
        # must genuinely govern this exact strategy-exit close reservation.
        return None
    record = verify_and_read_protective_exit_handoff(
        conn, handoff_id_rows[0]["handoff_id"], config_dir=config_dir
    )
    if (
        record is None
        # Only a CONFIRMED resolution genuinely represents a completed,
        # replaced-protection round trip -- ABORTED/FILLED_INSTEAD/
        # AMBIGUOUS/PREPARED are all real, unresolved, or abandoned
        # shapes this excuse mechanism must never paper over.
        or record.state != "CONFIRMED"
        or record.strategy_id != strategy_id
        or record.symbol != symbol
        or record.position_episode_id != entry["position_episode_id"]
        or record.parent_entry_reservation_id != entry["entry_reservation_id"]
    ):
        return None

    exit_envelope = SignalEnvelopeAdapter(conn).get_for_trigger(exit_trigger_key)
    enter_envelope = SignalEnvelopeAdapter(conn).get_for_trigger(enter_trigger_key)
    if (
        exit_envelope.action is not SignalAction.EXIT_LONG
        or exit_envelope.strategy_id != strategy_id
        or exit_envelope.symbol != symbol
        or exit_envelope.timeframe != timeframe
        # A `strategy_exit` closure is never same-bar like a protective-stop
        # fill: `AdmissionExecutionGateway._route_exit_long`'s own real
        # replace-protection path dispatches this EXIT's signal strictly
        # before the MARKET-replacement order's own later fill genuinely
        # closes the episode -- so the signal's own `decision_time` must
        # fall strictly after the opening ENTER and no later than (never
        # equal-or-after) its own real closure event, never required to
        # equal it outright. This cross-ENTER/EXIT chronology binding is
        # never something the production handoff graph proof itself
        # checks (it has no notion of "some other candidate ENTER" at
        # all), so it remains this scan's own responsibility.
        or not (enter_decision_time < exit_envelope.decision_time <= closed_at)
        or enter_envelope.action is not SignalAction.ENTER_LONG
        or enter_envelope.strategy_id != strategy_id
        or enter_envelope.symbol != symbol
        or enter_envelope.timeframe != timeframe
        or enter_envelope.decision_time != enter_decision_time
    ):
        return None

    # Execution-batch receipt authority (independent re-review
    # remediation, requirement 4): the production terminal-graph proof
    # above authenticates the opening ENTER's and the replacement's own
    # *aggregate* fill economics (quantity/weighted-average price against
    # each order's own persisted columns), but never each individual
    # `fills` row's own chronology or its own unique newly-applied
    # `execution_batches` receipt -- that remains this module's own
    # responsibility, exactly as it already is for every other fill graph
    # this file authenticates.
    entry_order_row = conn.execute(
        "SELECT submitted_at FROM orders WHERE client_order_id = ?",
        (entry["claimed_client_order_id"],),
    ).fetchone()
    if entry_order_row is None:
        return None
    entry_order_submitted_at = _require_canonical_utc_timestamp(
        f"orders {entry['claimed_client_order_id']!r}: submitted_at",
        entry_order_row["submitted_at"],
    )
    entry_fill_rows = conn.execute(
        "SELECT fill_id, filled_at FROM fills WHERE client_order_id = ?",
        (entry["claimed_client_order_id"],),
    ).fetchall()
    if not entry_fill_rows:
        return None
    for fill_row in entry_fill_rows:
        fill_at = _require_canonical_utc_timestamp(
            f"fills row {fill_row['fill_id']!r}: filled_at", fill_row["filled_at"]
        )
        # Independent-review remediation (Finding 2): the opening ENTER's
        # own order must already have been submitted at or before each of
        # its own fills -- never merely bounded by enter_decision_time/the
        # current EXIT's own decision_time alone, which a fill dated
        # before the order's own submitted_at would otherwise still
        # satisfy.
        if not (
            enter_decision_time
            <= entry_order_submitted_at
            <= fill_at
            <= exit_envelope.decision_time
        ):
            return None
        if (
            find_unique_application_receipt(
                conn,
                order_id=entry["claimed_client_order_id"],
                fill_id=fill_row["fill_id"],
                not_before=fill_at,
                not_after=exit_envelope.decision_time,
            )
            is None
        ):
            return None
    replacement_fill_rows = conn.execute(
        "SELECT fill_id, filled_at FROM fills WHERE client_order_id = ?",
        (record.replacement_client_order_id,),
    ).fetchall()
    if not replacement_fill_rows:
        return None
    for fill_row in replacement_fill_rows:
        fill_at = _require_canonical_utc_timestamp(
            f"fills row {fill_row['fill_id']!r}: filled_at", fill_row["filled_at"]
        )
        # Replacement closing-fill chronology: the MARKET-replacement
        # SELL can only ever fill at or after the strategy's own EXIT
        # decision that caused it to be dispatched in the first place --
        # never before it -- and never later than the episode's own
        # closure event.
        if not (exit_envelope.decision_time <= fill_at <= closed_at):
            return None
        if (
            find_unique_application_receipt(
                conn,
                order_id=record.replacement_client_order_id,
                fill_id=fill_row["fill_id"],
                not_before=fill_at,
                not_after=closed_at,
            )
            is None
        ):
            return None

    return exit_trigger_key


def _authenticate_origin_intervening_window(
    conn,
    causal_origin: InterveningStrategySignalCausalOrigin,
    *,
    strategy_id: str,
    symbol: str,
    timeframe: Timeframe,
    window_start: datetime,
    window_end: datetime,
    closure_event_at: datetime,
    config_dir: Path,
    current_policy_hash: str,
) -> tuple[str, ZeroDownstreamAuthorityIndex] | tuple[None, None]:
    """Replaces the unsound "the window holds exactly one occupant, and it
    is the fresh partial ENTER" assumption (Phase 9 runner hardening -- a
    real multi-year BTC replay's own causal window between a stale
    protective closure and a much later EXIT_LONG can legitimately hold
    many same-series ENTER/EXIT occupants belonging to entirely unrelated,
    already fully-resolved round trips -- see `reports/phase9/
    task8_v9_btc_partial_fill_graph.json`). Every occupant -- excluding
    only the already-authenticated opening-ENTER and current-EXIT
    trigger_keys -- is classified by the identical rules `find_protective_
    fill_closed_episode`'s own causal-chain loop applies:

    - a non-strategy-signal candidate must exactly reconstruct as a genuine
      `protective_stop_breach` (`_is_genuinely_reconstructed_non_strategy_
      signal_trigger`, the identical orphan-trigger defense production
      trusts) -- anything else can never be ruled out as a disguised
      intervening signal, and this whole call fails closed;
    - an ENTER_LONG that itself, together with its own strategy-initiated
      closing EXIT_LONG, exactly reconstructs as one complete, already-
      CLOSED, unrelated round trip (`_authenticate_resolved_intervening_
      round_trip`, the identical evidence-closure rigor `_authenticate_
      origin_closure_graph` requires for the causal origin's own stale
      closure) is excused entirely -- neither occupant is ever counted
      toward `enter_candidates`/`closure_causing_candidates` below. This
      is never "some ENTER exists" or "some EXIT exists" independently:
      only a genuinely matched, reciprocal pair is excused, and a resolved
      pair may never touch the causal origin's own stale closure episode
      or its own opening-ENTER/current-EXIT trigger_keys. Production's own
      unmodified `find_protective_fill_closed_episode` hard-fails on the
      first ENTER_LONG it walks past `closure_event_at` regardless of
      timing, so `causal_origin.intervening_trigger_key` genuinely can name
      a resolved round trip's own occupant (its ENTER or its EXIT) rather
      than the fresh partial entry itself -- proving it resolves to one
      unambiguous, fully-authenticated, harmless round trip is itself
      sufficient proof this exact raise was over inert evidence;
    - separately, a strictly ordered, adjacent ENTER_LONG -> EXIT_LONG pair
      (by (decision_time, trigger_key), against the *original* total
      ordering of every candidate envelope -- never one with resolved-
      round-trip members already removed, which could manufacture a false
      adjacency) that the admission pipeline never acted on at all -- a
      comprehensive absence sweep across every reservation/risk-decision/
      execution-plan/order/fill/execution-batch-JSON-mention authority on
      either side, both strictly inside `(closure_event_at, window_end)`,
      and both sharing the identical, currently-expected risk-policy
      identity -- is excused as a genuinely broker-inert completed signal
      cycle (`_authenticate_broker_inert_completed_signal_cycle`), never a
      weakening of the admitted-and-FILLED resolved-round-trip rule above
      and never a blanket excuse for any bare no-reservation ENTER: a real
      multi-year window can hold hundreds of these (a momentum-style
      strategy re-emitting the identical pair every bar while already
      flat). A nested ENTER, a duplicated EXIT, a policy mismatch, a pair
      landing at or after the current EXIT's own decision_time, or any
      authority-bearing leg is left standing as an ordinary candidate;
    - any other ENTER_LONG is the fresh-partial-entry candidate;
    - an EXIT_LONG strictly *before* `closure_event_at` can never be
      excused as anything -- this whole call fails closed immediately
      (independent re-review remediation, requirement 1: the prior `<=`
      boundary wrongly treated any strictly-before EXIT as an always-
      permitted historical closure-causing occupant);
    - an EXIT_LONG at exactly `closure_event_at` (equality, never `<`) is
      the historical/equality-time closure-causing candidate only if it is
      itself authority-free (`_intervening_exit_is_authority_free`: zero
      downstream authority of any kind, per the identical comprehensive
      `ZeroDownstreamAuthorityIndex` the broker-inert cycle's own legs are
      held to) -- an equality-time EXIT carrying any authority is real,
      unexplained interference and this whole call fails closed, never
      "permitted regardless of authority";
    - an EXIT_LONG strictly after `closure_event_at` is unchanged: a
      permitted, authority-free duplicate exit notice only if
      `_intervening_exit_is_authority_free` holds -- otherwise it is real,
      unexplained interference and this whole call fails closed.

    Requires (never weakens cardinality): exactly one ENTER_LONG occupant,
    and at most one closure-causing EXIT_LONG occupant, after every
    genuinely resolved round trip has been excused. `causal_origin.
    intervening_trigger_key` -- the exact occupant `find_protective_fill_
    closed_episode` itself raised over -- must equal one of those (at most
    two) disqualifying occupants, or one of the occupants of a genuinely
    resolved round trip; it is never assumed to be the fresh partial ENTER.
    Every accepted role -- the fresh partial ENTER, any unpaired/equality-
    time historical closure-causing EXIT, and the current EXIT itself --
    must also carry the exact current authoritative canonical-policy
    identity (Finding 6); a stale-schema match is never accepted. Returns
    `(fresh partial ENTER's own trigger_key, the comprehensive
    ZeroDownstreamAuthorityIndex built over every occupant plus the current
    EXIT)` on an exact, unambiguous match; `(None, None)` for anything
    else.

    Finding 1: the current EXIT's own trigger_key is excluded only from
    occupant *classification* below (it is the window's own upper
    boundary, never an intervening occupant to pair/resolve) -- it is
    never excluded from the comprehensive authority sweep itself. Its own
    zero-downstream-authority proof is the caller's responsibility, using
    the same `authority_index` this function returns, never a narrower,
    hand-rolled subset of tables.

    `current_policy_hash` (complexity fix, Codex review) is always caller-
    supplied -- `_authenticate_capital_safety_ineligibility` computes it
    exactly once for its entire causal-origin scan -- and is threaded
    straight into the strict `build_zero_downstream_authority_index` call
    below, which therefore never reloads/reparses `config/risk.yaml`
    itself; the exclusion-aware batch recheck inside this same call already
    reuses that identical index's own `current_policy_hash`."""
    excluded_trigger_keys = frozenset(
        (causal_origin.opening_entry_trigger_key, causal_origin.exit_trigger_key)
    )
    candidate_envelopes: list[tuple[str, SignalAction, datetime]] = []
    for row in conn.execute(
        "SELECT t.trigger_key AS trigger_key, t.trigger_type AS trigger_type, "
        "t.source_signal_key AS source_signal_key, t.control_epoch_id AS control_epoch_id, "
        "t.liquidation_batch_id AS liquidation_batch_id, "
        "e.trigger_key AS envelope_trigger_key "
        "FROM triggers t LEFT JOIN trigger_signal_envelopes e ON e.trigger_key = t.trigger_key"
    ).fetchall():
        candidate_trigger_key = row["trigger_key"]
        if candidate_trigger_key in excluded_trigger_keys:
            continue
        if row["envelope_trigger_key"] is None:
            if not _is_genuinely_reconstructed_non_strategy_signal_trigger(conn, row):
                return None, None
            continue
        try:
            envelope = SignalEnvelopeAdapter(conn).get_for_trigger(candidate_trigger_key)
        except SignalEnvelopeAdapterIntegrityError:
            return None, None
        if (
            envelope.strategy_id != strategy_id
            or envelope.symbol != symbol
            or envelope.timeframe != timeframe
            or envelope.action not in (SignalAction.ENTER_LONG, SignalAction.EXIT_LONG)
        ):
            continue
        if not (window_start < envelope.decision_time <= window_end):
            continue
        candidate_envelopes.append((candidate_trigger_key, envelope.action, envelope.decision_time))

    resolved_exit_trigger_keys: set[str] = set()
    resolved_pair_trigger_keys: set[str] = set()
    for candidate_trigger_key, action, decision_time in candidate_envelopes:
        if action is not SignalAction.ENTER_LONG:
            continue
        resolved_exit_trigger_key = _authenticate_resolved_intervening_round_trip(
            conn,
            strategy_id=strategy_id,
            symbol=symbol,
            timeframe=timeframe,
            enter_trigger_key=candidate_trigger_key,
            enter_decision_time=decision_time,
            window_end=window_end,
            closure_event_at=closure_event_at,
            excluded_trigger_keys=excluded_trigger_keys,
            excluded_episode_id=causal_origin.position_episode_id,
            config_dir=config_dir,
        )
        if resolved_exit_trigger_key is not None:
            resolved_exit_trigger_keys.add(resolved_exit_trigger_key)
            resolved_pair_trigger_keys.add(candidate_trigger_key)
            resolved_pair_trigger_keys.add(resolved_exit_trigger_key)

    # Broker-inert completed signal cycle excusal (Phase 9 real-BTC-replay
    # remediation): never a weakening of the admitted-and-FILLED resolved-
    # round-trip authority above -- a strictly ordered, adjacent ENTER_LONG
    # -> EXIT_LONG pair the admission pipeline never acted on at all (see
    # `_authenticate_broker_inert_completed_signal_cycle`'s own docstring).
    # Independent re-review remediation (P2, third finding): adjacency is
    # evaluated against the *original* total (decision_time, trigger_key)
    # ordering of every candidate envelope -- resolved-round-trip members
    # are never removed from this sequence before the scan runs. Removing
    # them first would let an unrelated inert ENTER/EXIT pair straddling a
    # resolved round trip (e.g. [inert ENTER, admitted ENTER, admitted
    # EXIT, inert EXIT]) collapse into a false adjacent pair once the
    # admitted occupants vanished from the list. Instead, a resolved-pair
    # member is walked over like any other occupant but can never itself
    # be paired here (the `not in resolved_pair_trigger_keys` guard) --
    # it acts as a wall that blocks adjacency without shrinking the
    # sequence, so removing one pair can never manufacture a new one. A
    # nested ENTER, a duplicated EXIT, or any other malformed ordering
    # likewise never gets offered to the authenticator as a clean pair --
    # it is left standing as an ordinary candidate, still governed by
    # every existing cardinality/authority rule below.
    #
    # O(T log T + total authority rows) complexity (Finding 6): one
    # preloaded `ZeroDownstreamAuthorityIndex` covers every candidate
    # envelope in this window at once (`execution.admission.
    # signal_authority_index`) -- never a per-pair-history table scan or
    # per-pair YAML/policy reload.
    # Finding 1: the current EXIT's own trigger_key is added to the
    # comprehensive authority sweep here -- never excluded from it, only
    # from occupant *classification* above -- so its own zero-downstream-
    # authority proof (used by the caller before any typed capital-
    # ineligibility conversion) covers deterministic client-ID orders,
    # orphan fills, execution-batch mentions, risk decisions, execution
    # plans, and every other table this index indexes, never merely a
    # close-reservation/canonical-identity-order subset.
    window_identities = [
        SignalIdentity(
            trigger_key=candidate_trigger_key,
            side=OrderSide.BUY if action is SignalAction.ENTER_LONG else OrderSide.SELL,
            strategy_id=strategy_id,
            symbol=symbol,
            decision_time=decision_time,
        )
        for candidate_trigger_key, action, decision_time in candidate_envelopes
    ]
    window_identities.append(
        SignalIdentity(
            trigger_key=causal_origin.exit_trigger_key,
            side=OrderSide.SELL,
            strategy_id=strategy_id,
            symbol=symbol,
            decision_time=causal_origin.exit_decision_time,
        )
    )
    authority_index = build_zero_downstream_authority_index(
        conn,
        identities=window_identities,
        config_dir=config_dir,
        current_policy_hash=current_policy_hash,
    )
    # Batch exact-row exclusion redesign (Phase 9 real-BTC-replay
    # remediation, complexity fix): every ENTER_LONG candidate the strict
    # `authority_index` alone does not already prove inert is authenticated
    # in one call, against `authority_index`'s own already-loaded current
    # policy hash -- never one `authenticate_terminal_policy_rejected_enter`
    # call (and its own single-candidate index rebuild) per pair. A real
    # multi-year window between a stale protective closure and a much later
    # fresh partial entry can hold hundreds of these; this window now builds
    # at most one exclusion-aware index total for all of them, instead of
    # one per candidate.
    rejected_enter_candidates = [
        SignalIdentity(
            trigger_key=candidate_trigger_key,
            side=OrderSide.BUY,
            strategy_id=strategy_id,
            symbol=symbol,
            decision_time=decision_time,
        )
        for candidate_trigger_key, action, decision_time in candidate_envelopes
        if action is SignalAction.ENTER_LONG
        and not authority_index.is_broker_inert(candidate_trigger_key)
    ]
    batch_authenticated_inert_enters = authenticate_terminal_policy_rejected_enter_batch(
        conn,
        candidates=rejected_enter_candidates,
        config_dir=config_dir,
        current_policy_hash=authority_index.current_policy_hash,
    )
    inert_pair_trigger_keys: set[str] = set()
    full_ordered_candidates = sorted(
        (decision_time, candidate_trigger_key, action)
        for candidate_trigger_key, action, decision_time in candidate_envelopes
    )
    scan_index = 0
    while scan_index + 1 < len(full_ordered_candidates):
        enter_time, enter_trigger, enter_action = full_ordered_candidates[scan_index]
        exit_time, exit_trigger, exit_action = full_ordered_candidates[scan_index + 1]
        if (
            enter_trigger not in resolved_pair_trigger_keys
            and exit_trigger not in resolved_pair_trigger_keys
            and enter_action is SignalAction.ENTER_LONG
            and exit_action is SignalAction.EXIT_LONG
            and _authenticate_broker_inert_completed_signal_cycle(
                conn,
                enter_trigger_key=enter_trigger,
                enter_decision_time=enter_time,
                exit_trigger_key=exit_trigger,
                exit_decision_time=exit_time,
                closure_event_at=closure_event_at,
                window_end=window_end,
                index=authority_index,
                batch_authenticated_inert_enters=batch_authenticated_inert_enters,
            )
        ):
            inert_pair_trigger_keys.add(enter_trigger)
            inert_pair_trigger_keys.add(exit_trigger)
            scan_index += 2
        else:
            scan_index += 1

    enter_candidates: list[str] = []
    for candidate_trigger_key, action, decision_time in candidate_envelopes:
        if (
            action is not SignalAction.ENTER_LONG
            or candidate_trigger_key in resolved_pair_trigger_keys
            or candidate_trigger_key in inert_pair_trigger_keys
        ):
            continue
        enter_candidates.append(candidate_trigger_key)

    closure_causing_candidates: list[str] = []
    # Finding 4: a strictly-after-closure duplicate EXIT notice is excused
    # from disqualifying this call the identical way the equality-time
    # closure-causing candidate is (authority-free, per the same
    # comprehensive index) -- but it is a distinct occupant with its own
    # real, persisted policy evidence, never implicitly covered by the
    # equality-time candidate's own check below. Tracked separately so
    # every one of them -- not only the single equality-time occupant --
    # is individually held to the exact current policy identity.
    strictly_after_duplicate_exit_candidates: list[str] = []
    for candidate_trigger_key, action, decision_time in candidate_envelopes:
        if (
            action is not SignalAction.EXIT_LONG
            or candidate_trigger_key in resolved_exit_trigger_keys
            or candidate_trigger_key in inert_pair_trigger_keys
        ):
            continue
        if decision_time < closure_event_at:
            # Strictly-before is never excusable (requirement 1) -- unlike
            # the equality and strictly-after cases, there is no
            # authority-free rescue for this shape at all.
            return None, None
        if _intervening_exit_is_authority_free(
            authority_index,
            trigger_key=candidate_trigger_key,
        ):
            if decision_time == closure_event_at:
                closure_causing_candidates.append(candidate_trigger_key)
            else:
                strictly_after_duplicate_exit_candidates.append(candidate_trigger_key)
            continue
        return None, None

    if len(enter_candidates) != 1 or len(closure_causing_candidates) > 1:
        return None, None
    entry_trigger_key = enter_candidates[0]
    closure_causing_trigger_key = (
        closure_causing_candidates[0] if closure_causing_candidates else None
    )
    if (
        causal_origin.intervening_trigger_key
        not in (entry_trigger_key, closure_causing_trigger_key)
        and causal_origin.intervening_trigger_key not in resolved_pair_trigger_keys
        and causal_origin.intervening_trigger_key not in inert_pair_trigger_keys
        # Independent review, second pass: production's own real scan
        # (`protective_exit_handoff_store.py`'s `find_protective_fill_
        # closed_episode`) walks `triggers` with no `ORDER BY` and raises
        # on the first candidate it cannot rule out -- for an EXIT_LONG
        # candidate strictly after `closure_event_at`, that is only ever
        # skipped when it already carries a `close_reservations` row or a
        # stray canonical order, so a genuinely orphaned, authority-free
        # one is exactly as raise-worthy as any other occupant. This role
        # is independently authenticated below (authority-free,
        # current-policy-hash) exactly like every other accepted role, so
        # it must be accepted here too -- never only the equality-time
        # historical exit or the fresh partial ENTER.
        and causal_origin.intervening_trigger_key not in strictly_after_duplicate_exit_candidates
    ):
        return None, None

    # Finding 6 (and Finding 4 for the strictly-after role): every role
    # this call accepts as legitimate must itself carry the exact current
    # authoritative canonical-policy identity -- the fresh partial ENTER,
    # any unpaired/equality-time historical closure-causing EXIT, every
    # strictly-after-closure duplicate EXIT notice, and the current EXIT
    # itself (paired inert-cycle legs are already held to this identically
    # by `_authenticate_broker_inert_completed_signal_cycle`'s own `both_
    # legs_share_current_policy_identity` call; a genuinely resolved round
    # trip's own policy identity is authenticated by `_authenticate_
    # resolved_intervening_round_trip`'s own production graph proof, never
    # re-derived here).
    if not trigger_matches_current_policy(conn, entry_trigger_key, authority_index):
        return None, None
    if closure_causing_trigger_key is not None and not trigger_matches_current_policy(
        conn, closure_causing_trigger_key, authority_index
    ):
        return None, None
    for duplicate_exit_trigger_key in strictly_after_duplicate_exit_candidates:
        if not trigger_matches_current_policy(conn, duplicate_exit_trigger_key, authority_index):
            return None, None
    if not trigger_matches_current_policy(conn, causal_origin.exit_trigger_key, authority_index):
        return None, None

    return entry_trigger_key, authority_index


def _authenticate_one_capital_safety_candidate(
    conn,
    candidate: Mapping[str, object],
    *,
    strategy_id: str,
    symbol: str,
    timeframe: Timeframe,
    exit_trigger_key: str,
    exit_decision_time: datetime,
    closure: Mapping[str, object],
    causal_origin: InterveningStrategySignalCausalOrigin,
    config_dir: Path,
    authority_index: ZeroDownstreamAuthorityIndex,
) -> CapitalSafetyIneligibilityEvidence | None:
    """Applies every remaining narrow-shape check (module docstring
    addendum) to the one `entry_reservations` row identified by
    `causal_origin.intervening_trigger_key` -- returns proof only on an
    exact, unambiguous match; `None` for every other outcome (this
    candidate simply is not the shape, or is ambiguous). Never raises --
    any unexpected row shape/arithmetic failure while evaluating this
    candidate is treated exactly like "this candidate does not prove the
    shape", by the same broad guard `_authenticate_capital_safety_
    ineligibility` wraps the whole call in. `authority_index` is the same
    comprehensive `ZeroDownstreamAuthorityIndex` `_authenticate_origin_
    intervening_window` already built over every window occupant plus the
    current EXIT (Finding 1) -- never a fresh, narrower sweep."""
    if (
        candidate["strategy_id"] != strategy_id
        or candidate["symbol"] != symbol
        or candidate["state"] != "PARTIALLY_FILLED"
        or candidate["position_episode_id"] is not None
        or candidate["released_quantity"] != 0
        or candidate["filled_quantity"] <= 0
        or candidate["filled_quantity"] >= candidate["original_quantity"]
        or candidate["remaining_quantity"]
        != candidate["original_quantity"] - candidate["filled_quantity"]
    ):
        return None

    try:
        entry_envelope = SignalEnvelopeAdapter(conn).get_for_trigger(candidate["trigger_key"])
    except SignalEnvelopeAdapterIntegrityError:
        return None
    if (
        entry_envelope.action is not SignalAction.ENTER_LONG
        or entry_envelope.strategy_id != strategy_id
        or entry_envelope.symbol != symbol
        or entry_envelope.timeframe != timeframe
    ):
        return None
    entry_decision_time = entry_envelope.decision_time
    # Requirement (module docstring addendum): the stale closure must
    # strictly predate this fresh partial entry, which must in turn fall at
    # or before the current EXIT's own decision_time.
    if not (closure["closed_at"] < entry_decision_time <= exit_decision_time):
        return None

    scale = candidate["quantity_scale"]

    # Fresh partial-entry opening-order authentication (independent
    # re-review remediation, requirement 1 symmetry): the exact same
    # strength `_authenticate_opening_entry_order` applies to a fully-
    # `FILLED` opening ENTER -- reservation identity/provenance, canonical
    # identity, config-authoritative order_type/time_in_force/limit terms,
    # broker identity, every real fill's own identity/chronology/unique
    # newly-applied batch receipt, and weighted-average fill price
    # agreement -- applies here too, `expected_status="partially_filled"`
    # the only shape-aware difference (the order's own requested quantity
    # still binds to the reservation's full `original_quantity`; its own
    # `filled_quantity` binds to the reservation's genuinely partial
    # `filled_quantity`, never silently treated as fully filled).
    order_row = _authenticate_opening_entry_order(
        conn,
        candidate,
        strategy_id=strategy_id,
        symbol=symbol,
        entry_decision_time=entry_decision_time,
        entry_trigger_key=candidate["trigger_key"],
        fill_upper_bound=exit_decision_time,
        expected_status="partially_filled",
        config_dir=config_dir,
    )
    if order_row is None:
        return None

    # Reject reciprocal episode linkage (Phase 9 runner hardening): even
    # though `candidate.position_episode_id` is already required to be
    # NULL above, a corrupted graph could still carry a `position_episodes`
    # row that reciprocally names this exact reservation as its own
    # opening_entry_reservation_id -- proving this reservation genuinely
    # materialized a position despite its own column claiming otherwise.
    reciprocal_episode = conn.execute(
        "SELECT 1 FROM position_episodes WHERE opening_entry_reservation_id = ? LIMIT 1",
        (candidate["entry_reservation_id"],),
    ).fetchone()
    if reciprocal_episode is not None:
        return None

    # No downstream close reservation/handoff already registered against
    # this exact candidate entry -- real independent evidence a different
    # resolution already covers it.
    downstream_close = conn.execute(
        "SELECT 1 FROM close_reservations WHERE parent_entry_reservation_id = ? LIMIT 1",
        (candidate["entry_reservation_id"],),
    ).fetchone()
    if downstream_close is not None:
        return None

    existing_handoff = conn.execute(
        "SELECT 1 FROM protective_exit_handoffs WHERE parent_entry_client_order_id = ? LIMIT 1",
        (candidate["claimed_client_order_id"],),
    ).fetchone()
    if existing_handoff is not None:
        return None

    # Full OTO/contingent-protection graph re-authentication (Finding 4,
    # fourth pass -- independent-review remediation): centralized in
    # `_verify_fresh_partial_entry_protective_authority`, the one shared
    # non-mutating authority for this exact shape, mirroring `_verify_
    # protective_fill_closure_graph_authority`'s own architectural
    # pattern -- claimed_at chronology, the CONVERTED contingent
    # protective authorization, its one expected SELL child (OEC->CPA
    # link included), the config-resolved protective order_type/
    # time_in_force for `symbol`, the real held OTO child order's own
    # identity/economics, the v6 companion protective-limits row, and the
    # child's own T2b reconciliation evidence. This module never hand-
    # rolls any subset of that graph proof itself; a real mismatch raises
    # a typed `ProtectiveExitHandoff*` error, caught by this module's own
    # outer broad guard exactly like `_authenticate_origin_closure_graph`/
    # `_authenticate_resolved_intervening_round_trip` already rely on.
    _verify_fresh_partial_entry_protective_authority(
        conn,
        strategy_id=strategy_id,
        symbol=symbol,
        quantity_scale=scale,
        entry_reservation_id=candidate["entry_reservation_id"],
        parent_client_order_id=candidate["claimed_client_order_id"],
        original_quantity=candidate["original_quantity"],
        claimed_at=candidate["claimed_at"],
        entry_decision_time=entry_decision_time,
        exit_decision_time=exit_decision_time,
        config_dir=config_dir,
    )

    # Finding 1: the current EXIT itself must show zero downstream broker
    # authority of any kind -- never only a close-reservation/canonical-
    # identity-order subset. `authority_index` already covers the current
    # EXIT's own trigger_key (built by `_authenticate_origin_intervening_
    # window` over every occupant plus this exact trigger), so this reuses
    # the identical comprehensive sweep every other role in this module is
    # held to: deterministic client-order-ID orders, orphan fills,
    # execution-batch mentions, risk decisions, execution plans, and every
    # other table `signal_authority_index` indexes.
    if not authority_index.is_broker_inert(exit_trigger_key):
        return None

    evidence_fields = {
        "reason_code": ("partial_fill_entry_no_episode_protective_exit_relationship_mismatch"),
        "strategy_id": strategy_id,
        "symbol": symbol,
        "timeframe": _timeframe_text(timeframe),
        "exit_trigger_key": exit_trigger_key,
        "exit_decision_time": exit_decision_time,
        "entry_trigger_key": candidate["trigger_key"],
        "entry_reservation_id": candidate["entry_reservation_id"],
        "entry_decision_time": entry_decision_time,
        "parent_client_order_id": candidate["claimed_client_order_id"],
        "quantity_scale": scale,
        "requested_quantity": candidate["original_quantity"],
        "filled_quantity": candidate["filled_quantity"],
        "remaining_quantity": candidate["remaining_quantity"],
        "released_quantity": candidate["released_quantity"],
        "closure_position_episode_id": closure["position_episode_id"],
        "closure_closed_at": closure["closed_at"],
        "opening_entry_trigger_key": causal_origin.opening_entry_trigger_key,
        "intervening_trigger_key": causal_origin.intervening_trigger_key,
        "protective_close_reservation_id": causal_origin.protective_close_reservation_id,
        "protective_close_order_id": causal_origin.protective_close_order_id,
    }
    digest = _capital_safety_evidence_digest(
        CapitalSafetyIneligibilityEvidence.model_construct(
            evidence_digest="0" * 64, **evidence_fields
        )
    )
    return CapitalSafetyIneligibilityEvidence(evidence_digest=digest, **evidence_fields)


def _authenticate_capital_safety_ineligibility(
    db_path: Path,
    causal_origin: InterveningStrategySignalCausalOrigin,
    *,
    config_dir: Path = DEFAULT_CONFIG_DIR,
) -> CapitalSafetyIneligibilityEvidence | None:
    """Authenticates, purely from this run's own ephemeral admission ledger
    keyed by the just-caught `ProtectiveExitHandoffInterveningStrategySignal
    MismatchError`'s own structured `causal_origin` -- never by a free
    ledger scan decoupled from that exception's own identity, never by
    parsing its message, never by exception type alone -- whether it is
    proven to be exactly one narrow, explainable shape (module docstring
    addendum, "Capital-safety candidate falsification"): `causal_origin.
    exit_trigger_key`'s own EXIT_LONG envelope; `causal_origin`'s own stale
    protective-fill closure graph (episode/close-reservation/order/opening-
    ENTER, proven by an append-only `execution_batches` receipt); every
    same-series ENTER/EXIT occupant between that closure and this EXIT
    independently classified (`_authenticate_origin_intervening_window`) --
    exactly one fresh partial ENTER, at most one historical/equality-time
    closure-causing EXIT, and zero occupants with unexplained interference
    -- with `causal_origin.intervening_trigger_key` bound to whichever of
    those (at most two) disqualifying occupants actually caused the raised
    subtype, never assumed to be the fresh partial ENTER; that fresh
    entry's own `entry_reservations` row proven to be a `PARTIALLY_FILLED`,
    no-episode, complete/consistent-fill BUY that falls strictly after the
    stale closure and at or before this EXIT; exactly one sanctioned OTO
    relationship/child state; and no downstream close reservation/handoff/
    canonical order already registered against either the candidate entry
    or this exact EXIT trigger.

    Returns `None` -- never raises -- for absolutely any other outcome: any
    origin identity that fails to re-authenticate exactly, zero or more
    than one same-series intervening signal in the window, a wrong-identity
    join, a quantity/fill-sum inconsistency, a missing/wrong OTO
    relationship, an already-registered downstream close/handoff/order, or
    any unexpected row shape/arithmetic failure encountered while checking
    any of the above. The caller's own contract is: `None` means re-raise
    the original exception completely unchanged; only a real
    `CapitalSafetyIneligibilityEvidence` authorizes converting it. This
    function performs no write of any kind."""
    if type(causal_origin) is not InterveningStrategySignalCausalOrigin:
        return None
    conn = open_connection(db_path)
    try:
        # Cardinality/schema authority (independent re-review remediation,
        # requirement 7): every read below trusts the v9 execution/
        # admission schema's own triggers/constraints to have been applied
        # exactly as production migrated them -- never a bare `fetchone()`
        # over a connection whose schema authority was never itself
        # verified. Raises fail-closed (caught by this function's own
        # broad guard below) on any drift.
        verify_v9_schema_authority(conn)
        # Authoritative runtime config snapshot (independent re-review
        # remediation, requirement 8): every SQL-level authority this
        # module's own production dependencies rely on (e.g.
        # `phase8_exact_fill_authority`, consumed by `_verify_protective_
        # fill_closure_graph_authority` below) is registered against this
        # exact run's own `config_dir` -- explicitly threaded in by
        # `run_backtest` as its own `snapshot_runtime_config_dir` -- never
        # a bare committed-default fallback silently substituted for a
        # caller-specific runtime configuration.
        register_phase8_execution_sql_functions(conn, config_dir=config_dir)

        exit_identity = _authenticate_origin_exit_envelope(conn, causal_origin)
        if exit_identity is None:
            return None
        strategy_id, symbol, timeframe = exit_identity

        # Complexity fix (Codex review): this run's own current
        # authoritative canonical-policy hash is loaded exactly once for
        # this entire causal-origin scan -- never once per authenticator --
        # and threaded explicitly into both the origin closure graph and
        # the strict window index below; the exclusion-aware batch recheck
        # inside the window scan already reuses it via `authority_index.
        # current_policy_hash`.
        current_policy_hash = current_authoritative_policy_hash(config_dir)

        closure = _authenticate_origin_closure_graph(
            conn,
            causal_origin,
            strategy_id=strategy_id,
            symbol=symbol,
            config_dir=config_dir,
            current_policy_hash=current_policy_hash,
        )
        if closure is None or closure["timeframe"] != timeframe:
            return None

        fresh_entry_trigger_key, authority_index = _authenticate_origin_intervening_window(
            conn,
            causal_origin,
            strategy_id=strategy_id,
            symbol=symbol,
            timeframe=timeframe,
            window_start=closure["opening_entry_decision_time"],
            window_end=causal_origin.exit_decision_time,
            closure_event_at=closure["closed_at"],
            config_dir=config_dir,
            current_policy_hash=current_policy_hash,
        )
        if fresh_entry_trigger_key is None:
            return None

        # Finding 5: exact cardinality one, and no opposite-side
        # `close_reservations` collision at this exact trigger_key.
        candidate = fetch_unique_entry_reservation_for_trigger(conn, fresh_entry_trigger_key)
        if candidate is None:
            return None

        return _authenticate_one_capital_safety_candidate(
            conn,
            candidate,
            strategy_id=strategy_id,
            symbol=symbol,
            timeframe=timeframe,
            exit_trigger_key=causal_origin.exit_trigger_key,
            exit_decision_time=causal_origin.exit_decision_time,
            closure=closure,
            causal_origin=causal_origin,
            config_dir=config_dir,
            authority_index=authority_index,
        )
    except Exception:
        # Deliberate, narrow, documented broad catch (never a bare `except:`):
        # this function's entire contract is "prove the exact shape or prove
        # nothing" -- any failure while evaluating that proof (a malformed
        # row, an arithmetic inexactness, a schema surprise) must fall
        # through to "not proven", exactly like a genuine zero/ambiguous
        # match, so the caller always falls back to re-raising the original
        # ProtectiveExitHandoffInterveningStrategySignalMismatchError
        # unchanged rather than ever risking a second, different,
        # uncontrolled failure mode replacing it.
        return None
    finally:
        conn.close()


def _read_control_activations(db_path: Path) -> tuple[ControlActivationRecord, ...]:
    """Reads every genuine daily-loss/drawdown control-epoch activation
    this run's own `RiskContextService` actually persisted during replay
    (Phase 7D `control_epochs` -- `daily_loss_breach`/`drawdown_breach`
    `control_type` rows only; a `kill_switch` epoch is a distinct,
    externally-triggered operator action no ordinary backtest replay can
    produce) -- never an inferred/proxy value. Called with `db_path` still
    intact, strictly before this run's ephemeral SQLite journal is removed
    (see `run_backtest`'s own `finally` cleanup).

    Phase 9 Packet B v6c remediation: each candidate row's own `control_
    epoch_causation_evidence` row is authenticated (`_authenticate_
    causation_evidence`) before it is ever allowed to become a
    `ControlActivationRecord` -- a missing or duplicate causation row,
    non-canonical/duplicate-key evidence JSON, a hash mismatch, a missing
    or disagreeing cause/type, a `control_epoch_id` that disagrees with its
    own deterministic `build_control_epoch_id`, or `activated_at`/
    `recorded_at`/`evidence_json.evaluated_at` disagreeing with one another
    all fail closed here, raising `RunBacktestControlEvidenceIntegrityError`
    before any `BacktestResult` is ever constructed. `activated_at`/
    `deactivated_at` (this table's own columns) must each be canonical UTC
    ISO-8601 spelling too, independently of `_authenticate_causation_
    evidence`'s own `activated_at` check."""
    conn = open_connection(db_path)
    try:
        rows = conn.execute(
            "SELECT control_epoch_id, control_type, activated_at, deactivated_at "
            "FROM control_epochs "
            "WHERE control_type IN ('daily_loss_breach', 'drawdown_breach') "
            "ORDER BY activated_at, control_epoch_id"
        ).fetchall()
        activated_ats: list[datetime] = []
        deactivated_ats: list[datetime | None] = []
        for row in rows:
            _authenticate_causation_evidence(
                conn,
                control_epoch_id=row["control_epoch_id"],
                control_type=row["control_type"],
                activated_at_raw=row["activated_at"],
            )
            activated_ats.append(
                _require_canonical_utc_timestamp(
                    f"control_epochs row {row['control_epoch_id']!r}: activated_at",
                    row["activated_at"],
                )
            )
            deactivated_ats.append(
                _require_canonical_utc_timestamp(
                    f"control_epochs row {row['control_epoch_id']!r}: deactivated_at",
                    row["deactivated_at"],
                )
                if row["deactivated_at"] is not None
                else None
            )
    finally:
        conn.close()
    return tuple(
        ControlActivationRecord(
            control_epoch_id=row["control_epoch_id"],
            control_type=row["control_type"],
            activated_at=activated_at,
            deactivated_at=deactivated_at,
        )
        for row, activated_at, deactivated_at in zip(
            rows, activated_ats, deactivated_ats, strict=True
        )
    )


# ---------------------------------------------------------------------------
# run_backtest
# ---------------------------------------------------------------------------


def run_backtest(
    config_path: str | Path,
    data_paths: Sequence[str | Path],
    output_dir: str | Path,
    *,
    runtime_config_dir: str | Path = DEFAULT_CONFIG_DIR,
    score_start: datetime | None = None,
    score_end: datetime | None = None,
) -> Path:
    """Runs one complete local Phase 8 backtest and writes its canonical
    artifact set. See module docstring for the full composition and its
    documented scope boundaries. Returns the exact output artifact
    directory (`output_dir/run_id`) on success; raises `RunBacktestError`
    (never a bare exception from a malformed/URL/missing input) otherwise.

    `runtime_config_dir` (Task 9's own smallest explicit local composition
    seam) is the one directory `Settings`/`RiskConfig`/every `StrategyConfig`
    -- and therefore `build_strategies_from_config`, `RiskContextService`'s
    own admission-layer config resolution, and `AdmissionStore`'s own
    entry-execution-terms resolution -- are all consistently read from.
    Defaults to `core.config.DEFAULT_CONFIG_DIR`, preserving every pre-
    Task-9 caller's exact behavior: the real committed
    `config/strategies/*.yaml` directory, every scenario `enabled: false`
    pending Gate A. This exists solely so a caller (e.g. a determinism
    proof) can point composition at its own local, temporary copy of that
    same committed content with only local `enabled: true` overrides --
    never the committed files themselves, and never a global monkeypatch of
    `build_strategies_from_config` standing in as if it were the production
    seam. Its own settings/risk/strategy content (`BacktestRunProvenance`,
    parsed and validated, never raw file bytes/paths) participates in
    `build_run_id`'s own identity (see that function's docstring) so two
    runs over genuinely different runtime configuration can never silently
    collide on the same run ID, while two differently-laid-out directories
    holding identical content always agree.

    `score_start`/`score_end` (Phase 9 Packet B) are an optional, both-or-
    neither half-open `[score_start, score_end)` scoring window -- see the
    "Scoring-window replay" section above `_scope_result_to_scoring_window`
    for the exact scoping semantics. `None`/`None` (the default) preserves
    every pre-existing caller's exact behavior: every replayed bar's own
    evidence counts, exactly as before this parameter existed."""
    if (score_start is None) != (score_end is None):
        raise RunBacktestInputError(
            "score_start and score_end must both be provided or both omitted, got "
            f"score_start={score_start!r} score_end={score_end!r}"
        )
    if score_start is not None:
        _require_utc_datetime("score_start", score_start)
        _require_utc_datetime("score_end", score_end)
        if score_end <= score_start:
            raise RunBacktestInputError(
                f"score_end ({score_end!r}) must be after score_start ({score_start!r})"
            )
    checked_config_path = _require_local_file(
        _reject_url_and_resolve(config_path, "config_path"), "config_path"
    )
    if not isinstance(data_paths, (list, tuple)) or len(data_paths) == 0:
        raise RunBacktestInputError("data_paths must be a non-empty list or tuple")
    checked_data_paths_with_repetitions = tuple(
        _require_local_file(_reject_url_and_resolve(p, "data_paths"), "data_paths")
        for p in data_paths
    )
    checked_data_paths = tuple(dict.fromkeys(checked_data_paths_with_repetitions))
    checked_runtime_config_dir = _require_valid_runtime_config_dir(
        _reject_url_and_resolve(runtime_config_dir, "runtime_config_dir")
    )
    output_dir_path = _reject_url_and_resolve(output_dir, "output_dir")

    config = _load_backtest_config(checked_config_path)

    # Robust immutable input capture (Task 9 TOCTOU remediation -- see
    # module docstring): every required runtime config file and each
    # explicit data file is read exactly once, right here, into this
    # run's own temporary snapshot. Every consumer below is pointed at
    # the returned snapshot paths only -- `checked_runtime_config_dir`/
    # `checked_data_paths` (the caller's own original paths) are never
    # read again past this point.
    input_snapshot_dir = Path(tempfile.mkdtemp(prefix=_INPUT_SNAPSHOT_DIR_PREFIX))
    try:
        snapshot_runtime_config_dir = _snapshot_runtime_config_dir(
            checked_runtime_config_dir, input_snapshot_dir / "runtime_config"
        )
        snapshot_data_paths = _snapshot_data_paths(checked_data_paths, input_snapshot_dir / "data")

        provenance = _load_run_provenance(snapshot_runtime_config_dir)
        run_id = build_run_id(
            config=config,
            data_paths=snapshot_data_paths,
            provenance=provenance,
            score_start=score_start,
            score_end=score_end,
        )

        per_file_bars = tuple(_load_local_bars(p) for p in snapshot_data_paths)
        seen_bar_keys: dict[tuple[datetime, str, str, str, int], int] = {}
        for file_index, bars in enumerate(per_file_bars):
            for bar in bars:
                key = _sort_key(bar)
                prior_file_index = seen_bar_keys.get(key)
                if prior_file_index is not None and prior_file_index != file_index:
                    raise RunBacktestInputError(
                        "duplicate bar identity across data files: "
                        f"canonical_key={key!r}, file_indexes=({prior_file_index}, {file_index})"
                    )
                seen_bar_keys[key] = file_index
        symbols_present = {bar.symbol for bars in per_file_bars for bar in bars}

        all_enabled_strategies = build_strategies_from_config(snapshot_runtime_config_dir)
        strategies = tuple(s for s in all_enabled_strategies if s.symbol in symbols_present)

        atr_periods_by_stream: dict[tuple[str, Timeframe], set[int]] = {}
        for strategy in strategies:
            period = _atr_period_for(strategy.parameters)
            if period is not None:
                atr_periods_by_stream.setdefault((strategy.symbol, strategy.timeframe), set()).add(
                    period
                )
        frozen_atr_periods_by_stream = {
            stream: frozenset(periods) for stream, periods in atr_periods_by_stream.items()
        }

        replay_origin = _compute_replay_origin(per_file_bars)
        atr_provider = _LocalAtrEvidenceSource(atr_periods_by_stream=frozen_atr_periods_by_stream)

        feeds = tuple(_LocalListFeed(bars) for bars in per_file_bars)
        replay_clock = _ReplayClock(replay_origin)
        observing_feed = _ObservingFeed(_LocalMergedFeed(feeds), atr_provider, replay_clock)

        quantity_scales = {symbol: QUANTITY_SCALE for symbol in symbols_present}
        price_scales = {symbol: PRICE_SCALE for symbol in symbols_present}

        work_dir = Path(tempfile.mkdtemp(prefix="tradebot-backtest-risk-"))
        try:
            db_path = work_dir / "risk_context.sqlite3"
            # One state path only (Task 9 Important remediation): the real
            # SimulatedExecutionHandler/PortfolioLedger this run's own engine
            # mutates is constructed first and passed directly as
            # RiskContextService's own `broker` -- it already implements the
            # exact `BrokerEvidenceSource` protocol (`get_account`/
            # `get_positions`/`list_open_orders`), so a second, delegating
            # broker double carrying no ledger of its own is unnecessary.
            strategy_resolver = _build_strategy_resolver(
                AdmissionStore(
                    db_path=db_path,
                    config_dir=snapshot_runtime_config_dir,
                    clock=lambda: replay_origin,
                )
            )
            ledger = PortfolioLedger(config)
            cost_model = CompositeCostModel.from_cost_config(config.costs)
            handler = SimulatedExecutionHandler(
                ledger, cost_model, strategy_resolver, quantity_scales, price_scales
            )

            service = RiskContextService.bootstrap(
                db_path=db_path,
                broker=handler,
                atr_provider=atr_provider,
                clock=replay_clock,
                config_dir=snapshot_runtime_config_dir,
            )
            # Task 9 exact-review remediation (Important 7): no one-time
            # anchor seed here -- `gateway.advance(bar)` (called first,
            # unconditionally, for every bar `engine.run()` processes)
            # synchronizes both Phase7D anchors from this run's own real
            # handler evidence before any strategy dispatch/admission ever
            # runs (see module docstring).
            gateway = AdmissionExecutionGateway(
                risk_context_service=service,
                handler=handler,
                config_dir=snapshot_runtime_config_dir,
            )

            engine = EventDrivenEngine(observing_feed, strategies, gateway)
            try:
                engine_summary = engine.run()
            except ProtectiveExitHandoffInterveningStrategySignalMismatchError as exc:
                # Capital-safety candidate falsification (module docstring
                # addendum): only this one narrow, structured-causal-origin
                # subtype is ever caught here -- every other relationship-
                # mismatch/base exception propagates unchanged. Authenticate
                # purely from this run's own still-intact ephemeral ledger,
                # keyed by `exc.causal_origin`'s own identities, never from
                # `exc`'s own message text or exception type alone. Any
                # ambiguity/inconsistency (including the ordinary, origin-
                # unauthenticatable "not this shape at all" outcome)
                # re-raises `exc` completely unchanged -- only an exact,
                # unambiguous proof authorizes the structured, non-crash
                # outcome below.
                evidence = _authenticate_capital_safety_ineligibility(
                    db_path, exc.causal_origin, config_dir=snapshot_runtime_config_dir
                )
                if evidence is None:
                    raise
                raise RunBacktestCapitalSafetyIneligibleError(evidence, run_id=run_id) from exc

            # Phase 9 Packet B: read every genuine daily-loss/drawdown
            # control-epoch activation this run's own RiskContextService
            # actually persisted, while `db_path` is still intact --
            # strictly before this run's ephemeral SQLite journal is
            # removed in the `finally` block below.
            control_activations = _read_control_activations(db_path)
            if score_start is not None:
                # Phase 9 Packet B v6a remediation, invariant (D): retain
                # every activation whose real active interval overlaps the
                # scoring window -- including a warmup activation that
                # began before score_start and is still active at the
                # boundary -- never only activations that literally began
                # inside the window.
                control_activations = _activations_overlapping_scoring_window(
                    control_activations, score_start, score_end
                )

            # Phase 9 Packet B v6a remediation, invariant (C):
            # `control_activations` is carried directly on the canonical
            # `BacktestResult` -- the one authority `compute_metrics` reads
            # it from -- never supplied to `compute_metrics` independently.
            result = BacktestResult(
                config=config,
                equity_curve=handler.equity_curve,
                execution_results=handler.execution_results,
                round_trip_trades=ledger.round_trip_trades,
                control_activations=control_activations,
            )
            if score_start is not None:
                result = _scope_result_to_scoring_window(result, score_start, score_end)
            # Projection occurs only after a successful run, before cleanup.
            # No strategy is called again and no journal is changed here.
            bar_observations = []
            route_observations = []
            for event in engine_summary.events:
                if event.kind == "advance":
                    bar_observations.append(
                        dict(sequence=event.sequence, symbol=event.symbol, bar_end=event.bar_end)
                    )
                elif event.kind == "route" and event.route_receipt is not None:
                    receipt = event.route_receipt
                    route_observations.append(
                        dict(
                            sequence=event.sequence,
                            at=event.bar_end,
                            symbol=event.symbol,
                            strategy_id=event.strategy_id,
                            action=receipt.signal_action.name,
                            outcome=receipt.outcome,
                            trigger_key=receipt.trigger_key,
                            rejection_reason=receipt.rejection_reason,
                            entry_reservation_id=receipt.entry_reservation_id,
                            parent_client_order_id=receipt.parent_client_order_id,
                            contingent_authorization_id=receipt.contingent_authorization_id,
                            protective_client_order_id=receipt.protective_client_order_id,
                            replacement_outcome=receipt.replacement_outcome,
                        )
                    )
                else:
                    raise ValueError("incomplete successful engine activity evidence")
            if len(bar_observations) != engine_summary.bars_processed:
                raise ValueError("engine activity bar count disagrees with successful summary")
            activity = build_activity_evidence(
                result=result,
                bar_observations=tuple(bar_observations),
                route_observations=tuple(route_observations),
                replay_round_trip_trades=ledger.round_trip_trades,
                score_start=score_start,
                score_end=score_end,
            )
            result = BacktestResult(**{**result.model_dump(mode="python"), "activity": activity})
            metrics = compute_metrics(result)
            comparison = compare_strategies(metrics)

            writer = BacktestArtifactWriter(output_dir_path)
            writer.write(
                run_id=run_id,
                result=result,
                metrics=metrics,
                comparison=comparison,
                provenance=provenance,
            )
            return output_dir_path / run_id
        finally:
            # The ephemeral RiskContextService SQLite journal is working
            # state, never a canonical output artifact (CLAUDE.md rule #5)
            # -- it is always removed once this run's real artifacts
            # (written above, before this block, on the success path) are
            # already durable. `RiskContextService` itself is a deliberate
            # process-wide singleton (see risk_context_service.py's own
            # docstring: "there is no per-call caller-selected authority
            # graph") -- this module never resets it (that seam,
            # `_reset_for_testing`, is restricted to tests/ by architecture
            # test); a second `run_backtest` call in the same process is
            # therefore only possible from test code that resets it itself
            # between calls, exactly like every other RiskContextService-
            # composing test in this repository already does (`tests/
            # test_engine.py`'s own autouse fixture).
            shutil.rmtree(work_dir, ignore_errors=True)
    finally:
        # This run's own immutable input snapshot (Task 9 TOCTOU
        # remediation) is working state, never a canonical output artifact
        # -- always removed once this run's real artifacts are already
        # durable (success path) or on any failure.
        shutil.rmtree(input_snapshot_dir, ignore_errors=True)
