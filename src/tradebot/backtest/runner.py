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

import json
import re
import shutil
import tempfile
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path, PosixPath, WindowsPath

import yaml
from pydantic import ValidationError

from tradebot.backtest.artifacts import (
    BacktestArtifactWriter,
    BacktestRunProvenance,
    build_run_id,
)
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.costs import CompositeCostModel
from tradebot.backtest.execution import SimulatedExecutionHandler
from tradebot.backtest.metrics import compare_strategies, compute_metrics
from tradebot.backtest.models import BacktestResult
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.config import (
    DEFAULT_CONFIG_DIR,
    load_risk_config,
    load_settings,
    load_strategy_configs,
)
from tradebot.core.engine import EventDrivenEngine
from tradebot.core.identity import build_atr_evidence_identity, build_atr_evidence_stable_identity
from tradebot.core.models import Bar
from tradebot.core.scaled_decimal import RoundingDirection, from_scaled_int, to_scaled_int
from tradebot.core.timeframe import Timeframe
from tradebot.execution.admission.risk_context_service import (
    PRICE_SCALE,
    QUANTITY_SCALE,
    RiskContextService,
)
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.admission_gateway import AdmissionExecutionGateway
from tradebot.strategies.base import build_strategies_from_config
from tradebot.strategies.indicators import ATR

__all__ = [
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
# run_backtest
# ---------------------------------------------------------------------------


def run_backtest(
    config_path: str | Path,
    data_paths: Sequence[str | Path],
    output_dir: str | Path,
    *,
    runtime_config_dir: str | Path = DEFAULT_CONFIG_DIR,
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
    holding identical content always agree."""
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
        run_id = build_run_id(config=config, data_paths=snapshot_data_paths, provenance=provenance)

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
            gateway = AdmissionExecutionGateway(risk_context_service=service, handler=handler)

            engine = EventDrivenEngine(observing_feed, strategies, gateway)
            engine.run()

            result = BacktestResult(
                config=config,
                equity_curve=handler.equity_curve,
                execution_results=handler.execution_results,
                round_trip_trades=ledger.round_trip_trades,
            )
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
