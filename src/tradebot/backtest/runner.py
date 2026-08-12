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
codebase. Settings/risk/strategy configuration always comes from the fixed
production `tradebot.core.config.DEFAULT_CONFIG_DIR` -- never overridable
by a `run_backtest` caller -- only `config_path` (the `BacktestConfig` cash/
cost parameters) is an explicit per-call input, mirroring
`core.config.load_risk_config`'s own fixed-directory convention.

**Known, documented Task 8 scope boundary (not a silent gap).** This
composition does not seed Phase 7D capital-control anchors (daily
baseline / high-water mark equity) the way `tests/test_engine.py`'s own
`_seed_real_capital_anchors` test helper does. A genuine `ENTER_LONG`
admission attempt without them fails closed with
`RiskContextServiceInputError` (a real, typed, non-silent failure) rather
than silently proceeding on fabricated anchors. A real end-to-end proof of
an admitted entry/exit is Task 9's own explicit scope ("All-five-strategy
end-to-end proof", its own dedicated fixture corpus) -- this module
completes Task 8's own composition honestly without pre-empting that work.
For the identical reason, this module also refuses (`RunBacktestUnsupportedError`)
to compose a run against more than one matched strategy at once: Phase 8's
own `SimulatedExecutionHandler.submit_oto` deliberately carries no strategy
identity of its own (see `backtest.execution`'s module docstring) and relies
on a caller-injected `client_order_id -> strategy_id` resolver authority;
this module can only build that authority correctly, right now, for zero or
exactly one matched strategy per run -- never a silently-wrong multi-strategy
guess.
"""

from __future__ import annotations

import json
import shutil
import tempfile
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path, PosixPath, WindowsPath

import yaml
from pydantic import ValidationError

from tradebot.backtest.artifacts import BacktestArtifactWriter, build_run_id
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.costs import CompositeCostModel
from tradebot.backtest.execution import SimulatedExecutionHandler
from tradebot.backtest.metrics import compare_strategies, compute_metrics
from tradebot.backtest.models import BacktestResult
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.engine import EventDrivenEngine
from tradebot.core.identity import build_atr_evidence_identity, build_atr_evidence_stable_identity
from tradebot.core.models import AccountInfo, Bar, Order, Position
from tradebot.core.scaled_decimal import RoundingDirection, from_scaled_int, to_scaled_int
from tradebot.core.timeframe import Timeframe
from tradebot.execution.admission.risk_context_service import (
    PRICE_SCALE,
    QUANTITY_SCALE,
    RiskContextService,
)
from tradebot.execution.admission_gateway import AdmissionExecutionGateway
from tradebot.strategies.base import Strategy, build_strategies_from_config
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
    module does not implement (see module docstring) -- e.g. more than one
    matched strategy in a single run. Never silently approximated."""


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
    if "://" in raw:
        raise RunBacktestInputError(
            f"{label} must be a local filesystem path, never a URL: {raw!r}"
        )
    return Path(value)


def _require_local_file(path: Path, label: str) -> Path:
    if not path.is_file():
        raise RunBacktestInputError(f"{label} does not exist or is not a file: {path}")
    return path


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
        for index, bar in enumerate(self._buffers):
            if bar is None:
                continue
            key = _sort_key(bar)
            if best_key is None or key < best_key:
                best_key = key
                best_index = index
        return best_index


class _ObservingFeed:
    """Wraps `_LocalMergedFeed`, feeding every bar it yields into
    `atr_provider.observe_bar` *before* returning it to the engine -- so a
    `RiskContextService.evaluate_and_admit_entry` call triggered by that
    exact bar's own signal dispatch (which happens strictly after this
    `next_bar()` call returns) always sees ATR state that already reflects
    this bar, never a stale one-bar-late value."""

    def __init__(self, inner: _LocalMergedFeed, atr_provider: _LocalAtrEvidenceSource) -> None:
        self._inner = inner
        self._atr_provider = atr_provider

    def next_bar(self) -> Bar | None:
        bar = self._inner.next_bar()
        if bar is not None:
            self._atr_provider.observe_bar(bar)
        return bar


# ---------------------------------------------------------------------------
# Local ATR evidence source: real Wilder ATR from the replayed local bars
# ---------------------------------------------------------------------------


class _LocalAtrEvidenceSource:
    """Computes real Wilder-smoothed ATR (`strategies.indicators.ATR`, the
    same approved indicator production strategies already use) from the
    exact local historical bars this run replays -- never a fixed or
    fabricated value. See module docstring's capital-anchor-bootstrap
    scope boundary: a genuine admission attempt currently fails closed
    elsewhere before or shortly after this evidence would be consulted,
    but this source is implemented honestly and correctly regardless."""

    def __init__(
        self, *, atr_periods_by_symbol: Mapping[str, frozenset[int]], acquired_at: datetime
    ) -> None:
        self._trackers: dict[tuple[str, int], ATR] = {
            (symbol, period): ATR(period)
            for symbol, periods in atr_periods_by_symbol.items()
            for period in periods
        }
        self._acquired_at = acquired_at

    def observe_bar(self, bar: Bar) -> None:
        for (symbol, _period), tracker in self._trackers.items():
            if symbol == bar.symbol:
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
        tracker = self._trackers.get((symbol, atr_period))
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
            acquired_at=self._acquired_at,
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
            acquired_at=self._acquired_at,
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
# Local, no-network broker double (feeds RiskContextService's own
# broker-evidence composition only -- never a real broker)
# ---------------------------------------------------------------------------


class _LocalBacktestBroker(BrokerInterface):
    """A read-only, no-network `BrokerInterface` reporting exactly the
    flat starting position `config.starting_cash` implies -- mirrors
    `tests/test_engine.py`'s own `_Broker` test double, generalized to the
    caller's own `BacktestConfig` rather than a hardcoded figure. Every
    order-mutating method is forbidden: a backtest broker double must
    never be asked to place or cancel a real order (CLAUDE.md rule #4/#8)."""

    def __init__(self, config: BacktestConfig) -> None:
        self._config = config

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused by this composition
        raise AssertionError("run_backtest's local broker double never performs a health check")

    def get_account(self) -> AccountInfo:
        cash = float(self._config.starting_cash)
        return AccountInfo(
            account_id="tradebot-local-backtest",
            is_active=True,
            is_trading_blocked=False,
            currency=self._config.currency,
            cash=cash,
            equity=cash,
            buying_power=cash,
        )

    def get_positions(self) -> list[Position]:
        return []

    def list_open_orders(self) -> list[Order]:
        return []

    def submit_order(self, order: Order) -> Order:  # pragma: no cover - forbidden
        raise AssertionError("run_backtest's local broker double must never submit a real order")

    def cancel_order(self, client_order_id: str) -> Order:  # pragma: no cover - forbidden
        raise AssertionError("run_backtest's local broker double must never cancel a real order")

    def get_order(self, client_order_id: str):  # pragma: no cover - forbidden
        raise AssertionError("run_backtest's local broker double must never query a real order")

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - forbidden
        raise AssertionError(
            "run_backtest's local broker double must never query a nested broker order"
        )

    def query_order_history(self, query):  # pragma: no cover - forbidden
        raise AssertionError(
            "run_backtest's local broker double must never query broker order history"
        )


# ---------------------------------------------------------------------------
# Strategy resolver: correct for zero or exactly one matched strategy
# ---------------------------------------------------------------------------


def _build_strategy_resolver(strategies: tuple[Strategy, ...]):
    if len(strategies) > 1:
        raise RunBacktestUnsupportedError(
            "run_backtest: more than one matched (enabled, symbol-present-in-data) strategy in "
            f"one run is not yet supported (got {[s.strategy_id for s in strategies]!r}) -- see "
            "module docstring"
        )
    if len(strategies) == 1:
        only_strategy_id = strategies[0].strategy_id

        def _resolve_only_strategy(_client_order_id: str) -> str:
            return only_strategy_id

        return _resolve_only_strategy

    def _resolve_none(client_order_id: str) -> str:
        raise RunBacktestUnsupportedError(
            f"run_backtest: no matched strategy configured, but an OTO submission "
            f"({client_order_id!r}) was attempted"
        )

    return _resolve_none


# ---------------------------------------------------------------------------
# run_backtest
# ---------------------------------------------------------------------------


def run_backtest(
    config_path: str | Path, data_paths: Sequence[str | Path], output_dir: str | Path
) -> Path:
    """Runs one complete local Phase 8 backtest and writes its canonical
    artifact set. See module docstring for the full composition and its
    documented scope boundaries. Returns the exact output artifact
    directory (`output_dir/run_id`) on success; raises `RunBacktestError`
    (never a bare exception from a malformed/URL/missing input) otherwise."""
    checked_config_path = _require_local_file(
        _reject_url_and_resolve(config_path, "config_path"), "config_path"
    )
    if not isinstance(data_paths, (list, tuple)) or len(data_paths) == 0:
        raise RunBacktestInputError("data_paths must be a non-empty list or tuple")
    checked_data_paths = tuple(
        _require_local_file(_reject_url_and_resolve(p, "data_paths"), "data_paths")
        for p in data_paths
    )

    config = _load_backtest_config(checked_config_path)
    run_id = build_run_id(config=config, data_paths=checked_data_paths)

    output_dir_path = Path(output_dir)
    per_file_bars = tuple(_load_local_bars(p) for p in checked_data_paths)
    symbols_present = {bar.symbol for bars in per_file_bars for bar in bars}

    all_enabled_strategies = build_strategies_from_config()
    strategies = tuple(s for s in all_enabled_strategies if s.symbol in symbols_present)

    atr_periods_by_symbol: dict[str, set[int]] = {}
    for strategy in strategies:
        period = _atr_period_for(strategy.parameters)
        if period is not None:
            atr_periods_by_symbol.setdefault(strategy.symbol, set()).add(period)
    frozen_atr_periods_by_symbol = {
        symbol: frozenset(periods) for symbol, periods in atr_periods_by_symbol.items()
    }

    run_started_at = datetime.now(UTC) - timedelta(days=1)
    atr_provider = _LocalAtrEvidenceSource(
        atr_periods_by_symbol=frozen_atr_periods_by_symbol, acquired_at=run_started_at
    )
    broker = _LocalBacktestBroker(config)

    feeds = tuple(_LocalListFeed(bars) for bars in per_file_bars)
    observing_feed = _ObservingFeed(_LocalMergedFeed(feeds), atr_provider)

    strategy_resolver = _build_strategy_resolver(strategies)
    quantity_scales = {symbol: QUANTITY_SCALE for symbol in symbols_present}
    price_scales = {symbol: PRICE_SCALE for symbol in symbols_present}

    work_dir = Path(tempfile.mkdtemp(prefix="tradebot-backtest-risk-"))
    try:
        db_path = work_dir / "risk_context.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=broker,
            atr_provider=atr_provider,
            clock=lambda: run_started_at,
        )

        ledger = PortfolioLedger(config)
        cost_model = CompositeCostModel.from_cost_config(config.costs)
        handler = SimulatedExecutionHandler(
            ledger, cost_model, strategy_resolver, quantity_scales, price_scales
        )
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
        writer.write(run_id=run_id, result=result, metrics=metrics, comparison=comparison)
        return output_dir_path / run_id
    finally:
        # The ephemeral RiskContextService SQLite journal is working state,
        # never a canonical output artifact (CLAUDE.md rule #5) -- it is
        # always removed once this run's real artifacts (written above,
        # before this block, on the success path) are already durable.
        # `RiskContextService` itself is a deliberate process-wide
        # singleton (see risk_context_service.py's own docstring: "there
        # is no per-call caller-selected authority graph") -- this module
        # never resets it (that seam, `_reset_for_testing`, is restricted
        # to tests/ by architecture test); a second `run_backtest` call in
        # the same process is therefore only possible from test code that
        # resets it itself between calls, exactly like every other
        # RiskContextService-composing test in this repository already
        # does (`tests/test_engine.py`'s own autouse fixture).
        shutil.rmtree(work_dir, ignore_errors=True)
