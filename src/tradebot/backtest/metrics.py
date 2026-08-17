"""Phase 8 deterministic backtest metrics: complete, net-of-cost
performance statistics computed purely from an existing, already-validated
`BacktestResult` (see tradebot.backtest.models) -- no engine, admission,
execution, or artifact-writer dependency.

Two independent sources of truth are combined, and deliberately never
conflated:

- `BacktestResult.equity_curve` -- the real cash-plus-marked-inventory
  curve `PortfolioLedger.mark()` produced -- is the only source for
  equity-level metrics (`EquityMetrics`: starting/ending equity, total/
  annualized return, max drawdown, Sharpe, Sortino, exposure time,
  turnover). It reflects unrealized P&L from open inventory, exactly as a
  real account snapshot would.
- `BacktestResult.round_trip_trades` -- each already net of both legs'
  commissions -- is the only source for trade-level metrics
  (`TradeMetrics`: profit factor, win/loss rates, averages, medians,
  expectancy, payoff ratio, largest win/loss, streaks, trade count). Open
  (never-closed) inventory never appears here, exactly as
  `PortfolioLedger`'s own docstring requires ("open inventory is never
  reported as realized").

`RoundTripTrade` is the only record carrying both `strategy_id` and
`symbol` (`ExecutionResult` wraps a bare `Fill`, which carries neither), so
per-strategy/per-symbol breakdowns and strategy comparison are necessarily
trade-scoped. The Phase 8 design's `(net_profit desc, max_drawdown_pct asc,
strategy_id)` comparison ordering needs a drawdown figure per strategy, but
`PortfolioLedger` never tracks equity by strategy (positions aggregate
across strategies by symbol only) -- so `StrategyBreakdown.trade_drawdown`
is an explicit, documented proxy: peak-to-trough drawdown of that
strategy's own cumulative net-of-cost realized P&L, anchored at
`config.starting_cash` and ordered by each trade's own `exit_time`. It is
never presented as, or substituted for, the real portfolio equity curve.

Sharpe/Sortino annualize using a periods-per-year figure derived from the
equity curve's own point spacing (`_effective_annualization_factor`), never
`config.annualization_factor` directly: `equity_curve` is appended once per
processed bar, so a curve built from 15m/1h/4h/daily strategies has no
single true sampling period for a static config value to describe. The
policy -- median of consecutive strictly-positive timestamp gaps,
`_SECONDS_PER_YEAR / that median` -- is deterministic and reproducible, but
honestly approximate, not exact, when a curve genuinely mixes cadences: it
reports one blended factor for the whole curve rather than a
per-period-correct one, and both ratios are `undefined` whenever no
positive gap exists at all (fewer than two points, or every consecutive
pair sharing a timestamp).

Every ratio that can be numerically undefined (division by zero, no data,
zero variance, a non-positive base) reports `RatioResult(value=None,
undefined_reason=...)` -- never NaN or Infinity. All computation runs
under a local, high-precision Decimal context (see `compute_metrics`) so a
caller's ambient `decimal` context (low precision, non-default rounding,
trapped Inexact/Rounded) can never change a result -- the same discipline
`tradebot.backtest.portfolio` documents for its own scaled-integer
arithmetic. Every DTO here is a public reporting boundary, not a
persistence one: money and ratio figures alike surface as plain `float`,
mirroring `AccountInfo`/`Position` (see tradebot.core.models) -- internal
summation of `RoundTripTrade.realized_pnl`/commissions (already
`CanonicalDecimal`) stays in Decimal for exactness up to that boundary.
"""

from __future__ import annotations

import decimal
import math
import statistics
from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.backtest.models import BacktestResult, ControlActivationRecord, RoundTripTrade

__all__ = [
    "ControlActivationRecord",
    "DrawdownMetrics",
    "EquityMetrics",
    "MetricsResult",
    "RatioResult",
    "StrategyBreakdown",
    "StrategyComparison",
    "StrategyComparisonEntry",
    "SymbolBreakdown",
    "TradeMetrics",
    "compare_strategies",
    "compute_metrics",
]

_DECIMAL_CONTEXT = decimal.Context(prec=50)
"""A fixed, generous-precision context used for every Decimal computation
in this module (see module docstring) -- never the caller's ambient one."""

_SECONDS_PER_YEAR = 365.0 * 86400.0
"""A 365-day, non-leap-year second count -- the sole definition of "one
year" this module uses to annualize Sharpe/Sortino (see
`_effective_annualization_factor`)."""


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


class RatioResult(BaseModel):
    """One metric that may be numerically undefined for the current data
    (no trades, no losing trades, zero variance, a non-positive base, ...).
    Exactly one of `value`/`undefined_reason` is set; `value`, when
    present, is always finite -- never NaN or Infinity."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    value: float | None = None
    undefined_reason: str | None = None

    @model_validator(mode="after")
    def _validate(self) -> RatioResult:
        if (self.value is None) == (self.undefined_reason is None):
            raise ValueError("RatioResult: exactly one of value or undefined_reason must be set")
        if self.value is not None and not math.isfinite(self.value):
            raise ValueError(f"RatioResult.value must be finite, got {self.value!r}")
        if self.undefined_reason is not None and not self.undefined_reason.strip():
            raise ValueError("RatioResult.undefined_reason must not be empty")
        return self

    @classmethod
    def defined(cls, value: float) -> RatioResult:
        return cls(value=value)

    @classmethod
    def undefined(cls, reason: str) -> RatioResult:
        return cls(undefined_reason=reason)


class DrawdownMetrics(BaseModel):
    """One peak-to-trough drawdown measurement over a chronological
    (timestamp, value) series: the largest dollar decline observed, the
    percent of the preceding peak it represents (undefined if that peak is
    not positive), and when the peak, trough, and recovery (first later
    point back at or above that same peak, if any) occurred."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    amount: float
    percent: RatioResult
    peak_at: datetime | None
    trough_at: datetime | None
    recovery_at: datetime | None

    @model_validator(mode="after")
    def _validate(self) -> DrawdownMetrics:
        if not math.isfinite(self.amount) or self.amount < 0:
            raise ValueError(f"DrawdownMetrics.amount must be >= 0 and finite, got {self.amount!r}")
        if self.percent.value is not None and self.percent.value < 0:
            raise ValueError(
                f"DrawdownMetrics.percent must be >= 0 when defined, got {self.percent.value!r}"
            )
        if (self.peak_at is None) != (self.trough_at is None):
            raise ValueError("DrawdownMetrics: peak_at and trough_at must be set together")
        if self.recovery_at is not None and self.trough_at is None:
            raise ValueError("DrawdownMetrics: recovery_at requires a trough_at")
        for name, value in (
            ("peak_at", self.peak_at),
            ("trough_at", self.trough_at),
            ("recovery_at", self.recovery_at),
        ):
            if value is not None:
                _require_utc(f"DrawdownMetrics.{name}", value)
        if (
            self.peak_at is not None
            and self.trough_at is not None
            and self.trough_at < self.peak_at
        ):
            raise ValueError("DrawdownMetrics.trough_at must not precede peak_at")
        if (
            self.recovery_at is not None
            and self.trough_at is not None
            and self.recovery_at < self.trough_at
        ):
            raise ValueError("DrawdownMetrics.recovery_at must not precede trough_at")
        return self


class TradeMetrics(BaseModel):
    """Trade-level performance over one group of net-of-cost
    `RoundTripTrade` records (overall, or scoped to one strategy/symbol).
    A win is `realized_pnl > 0`, a loss is `realized_pnl < 0`; a breakeven
    trade (`== 0`) counts toward `trade_count` but neither rate, and breaks
    both streaks."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    net_profit: float
    profit_factor: RatioResult
    win_rate: RatioResult
    loss_rate: RatioResult
    average_win: RatioResult
    average_loss: RatioResult
    median_win: RatioResult
    median_loss: RatioResult
    expectancy: RatioResult
    payoff_ratio: RatioResult
    largest_win: RatioResult
    largest_loss: RatioResult
    win_streak: int
    loss_streak: int
    trade_count: int

    @model_validator(mode="after")
    def _validate(self) -> TradeMetrics:
        if not math.isfinite(self.net_profit):
            raise ValueError(f"TradeMetrics.net_profit must be finite, got {self.net_profit!r}")
        if self.trade_count < 0:
            raise ValueError(f"TradeMetrics.trade_count must be >= 0, got {self.trade_count!r}")
        if self.win_streak < 0 or self.loss_streak < 0:
            raise ValueError("TradeMetrics: streaks must be >= 0")
        if self.win_streak > self.trade_count or self.loss_streak > self.trade_count:
            raise ValueError("TradeMetrics: a streak cannot exceed trade_count")
        return self


class EquityMetrics(BaseModel):
    """Equity-curve-level performance over the real portfolio equity
    curve -- includes unrealized P&L from open inventory, unlike
    `TradeMetrics`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    starting_equity: float
    ending_equity: float
    net_profit: float
    total_return: RatioResult
    annualized_return: RatioResult
    max_drawdown: DrawdownMetrics
    sharpe_ratio: RatioResult
    sortino_ratio: RatioResult
    exposure_time: RatioResult
    turnover: RatioResult

    @model_validator(mode="after")
    def _validate(self) -> EquityMetrics:
        for name in ("starting_equity", "ending_equity", "net_profit"):
            value = getattr(self, name)
            if not math.isfinite(value):
                raise ValueError(f"EquityMetrics.{name} must be finite, got {value!r}")
        if self.exposure_time.value is not None and not (0.0 <= self.exposure_time.value <= 1.0):
            raise ValueError(
                f"EquityMetrics.exposure_time must be in [0, 1] when defined, "
                f"got {self.exposure_time.value!r}"
            )
        return self


class StrategyBreakdown(BaseModel):
    """One strategy's own `TradeMetrics` plus its cumulative-realized-P&L
    drawdown proxy (see module docstring)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy_id: str
    trades: TradeMetrics
    trade_drawdown: DrawdownMetrics

    @model_validator(mode="after")
    def _validate(self) -> StrategyBreakdown:
        if not self.strategy_id.strip():
            raise ValueError("StrategyBreakdown.strategy_id must not be empty")
        return self


class SymbolBreakdown(BaseModel):
    """One symbol's own `TradeMetrics`, aggregated across every strategy
    that traded it -- mirrors `PortfolioLedger.positions()`'s own
    cross-strategy aggregation-by-symbol."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    symbol: str
    trades: TradeMetrics

    @model_validator(mode="after")
    def _validate(self) -> SymbolBreakdown:
        if not self.symbol.strip():
            raise ValueError("SymbolBreakdown.symbol must not be empty")
        return self


class MetricsResult(BaseModel):
    """The complete Phase 8 metric set for one `BacktestResult`: overall
    equity- and trade-level metrics, plus per-strategy/per-symbol
    breakdowns in stable, sorted, duplicate-free key order.

    `control_activations` (Phase 9 Packet B) is never independently supplied
    -- `compute_metrics` always echoes it straight from the canonical
    `BacktestResult.control_activations` authority (see
    `ControlActivationRecord`'s own docstring in `tradebot.backtest.models`).
    Defaults to empty so every pre-existing caller/comparison is
    unaffected."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    equity: EquityMetrics
    trades: TradeMetrics
    by_strategy: tuple[StrategyBreakdown, ...]
    by_symbol: tuple[SymbolBreakdown, ...]
    control_activations: tuple[ControlActivationRecord, ...] = ()

    @model_validator(mode="after")
    def _validate(self) -> MetricsResult:
        strategy_ids = [b.strategy_id for b in self.by_strategy]
        if strategy_ids != sorted(strategy_ids) or len(set(strategy_ids)) != len(strategy_ids):
            raise ValueError(
                "MetricsResult.by_strategy must be sorted by strategy_id with no duplicates"
            )
        symbols = [b.symbol for b in self.by_symbol]
        if symbols != sorted(symbols) or len(set(symbols)) != len(symbols):
            raise ValueError("MetricsResult.by_symbol must be sorted by symbol with no duplicates")
        activation_keys = [
            (activation.activated_at, activation.control_epoch_id)
            for activation in self.control_activations
        ]
        if activation_keys != sorted(activation_keys):
            raise ValueError(
                "MetricsResult.control_activations must be sorted by "
                "(activated_at, control_epoch_id)"
            )
        activation_ids = [activation.control_epoch_id for activation in self.control_activations]
        if len(set(activation_ids)) != len(activation_ids):
            raise ValueError("MetricsResult.control_activations must have no duplicate epoch ids")
        return self


class StrategyComparisonEntry(BaseModel):
    """One strategy's ranking inputs for `StrategyComparison`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy_id: str
    net_profit: float
    max_drawdown_pct: RatioResult

    @model_validator(mode="after")
    def _validate(self) -> StrategyComparisonEntry:
        if not self.strategy_id.strip():
            raise ValueError("StrategyComparisonEntry.strategy_id must not be empty")
        if not math.isfinite(self.net_profit):
            raise ValueError(
                f"StrategyComparisonEntry.net_profit must be finite, got {self.net_profit!r}"
            )
        return self


def _comparison_sort_key(entry: StrategyComparisonEntry) -> tuple[float, float, str]:
    drawdown_key = (
        entry.max_drawdown_pct.value if entry.max_drawdown_pct.value is not None else math.inf
    )
    return (-entry.net_profit, drawdown_key, entry.strategy_id)


class StrategyComparison(BaseModel):
    """Every traded strategy, ordered `(net_profit desc, max_drawdown_pct
    asc, strategy_id)` -- an undefined `max_drawdown_pct` sorts after every
    defined value within the same net-profit tier."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    entries: tuple[StrategyComparisonEntry, ...]

    @model_validator(mode="after")
    def _validate(self) -> StrategyComparison:
        keys = [_comparison_sort_key(entry) for entry in self.entries]
        if keys != sorted(keys):
            raise ValueError(
                "StrategyComparison.entries must be in "
                "(net_profit desc, max_drawdown_pct asc, strategy_id) order"
            )
        return self


def _sorted_round_trips(trades: Sequence[RoundTripTrade]) -> tuple[RoundTripTrade, ...]:
    """Canonical chronological order: `RoundTripTrade` order within a
    `BacktestResult` is not itself validated, so every consumer here sorts
    independently before computing anything order-sensitive (streaks, the
    per-strategy drawdown proxy)."""
    return tuple(sorted(trades, key=lambda t: (t.exit_time, t.entry_time, t.strategy_id, t.symbol)))


def _streaks(pnls: Sequence[Decimal]) -> tuple[int, int]:
    best_win = current_win = 0
    best_loss = current_loss = 0
    for pnl in pnls:
        if pnl > 0:
            current_win += 1
            current_loss = 0
        elif pnl < 0:
            current_loss += 1
            current_win = 0
        else:
            current_win = 0
            current_loss = 0
        best_win = max(best_win, current_win)
        best_loss = max(best_loss, current_loss)
    return best_win, best_loss


def _trade_metrics(trades: Sequence[RoundTripTrade]) -> TradeMetrics:
    """`trades` must already be in the caller's intended (chronological)
    order -- only streak detection is order-sensitive; every other figure
    here is order-independent."""
    trade_count = len(trades)
    if trade_count == 0:
        no_trades = RatioResult.undefined("no trades")
        no_wins = RatioResult.undefined("no winning trades")
        no_losses = RatioResult.undefined("no losing trades")
        return TradeMetrics(
            net_profit=0.0,
            profit_factor=no_trades,
            win_rate=no_trades,
            loss_rate=no_trades,
            average_win=no_wins,
            average_loss=no_losses,
            median_win=no_wins,
            median_loss=no_losses,
            expectancy=no_trades,
            payoff_ratio=no_wins,
            largest_win=no_wins,
            largest_loss=no_losses,
            win_streak=0,
            loss_streak=0,
            trade_count=0,
        )

    pnls = [t.realized_pnl for t in trades]
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p < 0]
    net_profit = sum(pnls, Decimal(0))
    gross_win = sum(wins, Decimal(0))
    gross_loss = sum(losses, Decimal(0))

    if gross_loss == 0:
        profit_factor = (
            RatioResult.undefined("no losing trades")
            if gross_win > 0
            else RatioResult.undefined("no trades with nonzero profit or loss")
        )
    else:
        profit_factor = RatioResult.defined(float(gross_win / abs(gross_loss)))

    average_win = (
        RatioResult.defined(float(gross_win / len(wins)))
        if wins
        else RatioResult.undefined("no winning trades")
    )
    average_loss = (
        RatioResult.defined(float(gross_loss / len(losses)))
        if losses
        else RatioResult.undefined("no losing trades")
    )
    median_win = (
        RatioResult.defined(float(statistics.median(wins)))
        if wins
        else RatioResult.undefined("no winning trades")
    )
    median_loss = (
        RatioResult.defined(float(statistics.median(losses)))
        if losses
        else RatioResult.undefined("no losing trades")
    )

    if average_win.value is not None and average_loss.value is not None and average_loss.value != 0:
        payoff_ratio = RatioResult.defined(abs(average_win.value / average_loss.value))
    elif average_win.value is None:
        payoff_ratio = RatioResult.undefined("no winning trades")
    else:
        payoff_ratio = RatioResult.undefined("no losing trades")

    largest_win = (
        RatioResult.defined(float(max(wins)))
        if wins
        else RatioResult.undefined("no winning trades")
    )
    largest_loss = (
        RatioResult.defined(float(min(losses)))
        if losses
        else RatioResult.undefined("no losing trades")
    )
    win_streak, loss_streak = _streaks(pnls)

    return TradeMetrics(
        net_profit=float(net_profit),
        profit_factor=profit_factor,
        win_rate=RatioResult.defined(len(wins) / trade_count),
        loss_rate=RatioResult.defined(len(losses) / trade_count),
        average_win=average_win,
        average_loss=average_loss,
        median_win=median_win,
        median_loss=median_loss,
        expectancy=RatioResult.defined(float(net_profit / trade_count)),
        payoff_ratio=payoff_ratio,
        largest_win=largest_win,
        largest_loss=largest_loss,
        win_streak=win_streak,
        loss_streak=loss_streak,
        trade_count=trade_count,
    )


def _max_drawdown(points: Sequence[tuple[datetime, Decimal]]) -> DrawdownMetrics:
    """`points` must already be in chronological order. Standard
    peak-to-trough scan: tracks the running peak, and records the point
    where `peak - value` is largest along with the peak that produced it
    and the first later point (if any) back at or above that same peak."""
    if not points:
        return DrawdownMetrics(
            amount=0.0,
            percent=RatioResult.undefined("no equity data"),
            peak_at=None,
            trough_at=None,
            recovery_at=None,
        )

    running_peak_value = points[0][1]
    running_peak_at = points[0][0]
    best_amount = Decimal(0)
    best_peak_at: datetime | None = None
    best_peak_value: Decimal | None = None
    best_trough_at: datetime | None = None
    best_trough_index: int | None = None

    for index, (at, value) in enumerate(points):
        if value > running_peak_value:
            running_peak_value = value
            running_peak_at = at
        drawdown = running_peak_value - value
        if drawdown > best_amount:
            best_amount = drawdown
            best_peak_at = running_peak_at
            best_peak_value = running_peak_value
            best_trough_at = at
            best_trough_index = index

    if best_amount > 0:
        # best_peak_value is a genuine intermediate peak this decline fell
        # from -- undefined only if that peak itself was non-positive.
        best_percent = (
            RatioResult.defined(float(best_amount / best_peak_value))  # type: ignore[operator]
            if best_peak_value > 0  # type: ignore[operator]
            else RatioResult.undefined("non-positive peak equity")
        )
    else:
        # No decline was ever observed: a genuine, well-defined 0% drawdown
        # against the highest value this series reached (never undefined
        # merely for lack of a dip) -- unless that highest value itself
        # was never positive.
        best_percent = (
            RatioResult.defined(0.0)
            if running_peak_value > 0
            else RatioResult.undefined("non-positive peak equity")
        )

    recovery_at = None
    if best_trough_index is not None:
        for at, value in points[best_trough_index + 1 :]:
            if value >= best_peak_value:  # type: ignore[operator]
                recovery_at = at
                break

    return DrawdownMetrics(
        amount=float(best_amount),
        percent=best_percent,
        peak_at=best_peak_at,
        trough_at=best_trough_at,
        recovery_at=recovery_at,
    )


def _strategy_drawdown(trades: Sequence[RoundTripTrade], starting_cash: Decimal) -> DrawdownMetrics:
    """The documented per-strategy drawdown proxy (see module docstring):
    peak-to-trough drawdown of this strategy's own cumulative net-of-cost
    realized P&L, anchored at `starting_cash` at the first trade's own
    entry_time. `trades` must already be sorted by exit_time."""
    if not trades:
        return _max_drawdown(())
    points: list[tuple[datetime, Decimal]] = [(trades[0].entry_time, starting_cash)]
    running = starting_cash
    for trade in trades:
        running += trade.realized_pnl
        points.append((trade.exit_time, running))
    return _max_drawdown(points)


def _period_returns(points: Sequence[tuple[datetime, Decimal]]) -> list[float]:
    """Point-to-point percent returns, skipping any period whose base
    value is zero (no return is defined from a zero base) -- deliberately
    tolerant of irregular time spacing between points, since each period
    is weighted equally regardless of its elapsed duration."""
    returns: list[float] = []
    for (_, prev), (_, curr) in zip(points, points[1:]):
        if prev == 0:
            continue
        returns.append(float((curr - prev) / prev))
    return returns


def _effective_annualization_factor(
    points: Sequence[tuple[datetime, Decimal]],
) -> tuple[float | None, str | None]:
    """The periods-per-year figure Sharpe/Sortino scale by, derived from
    the equity curve's own timestamps rather than trusting
    `config.annualization_factor` -- a single static value (e.g. 252
    trading days/year) that cannot be correct for a curve appended once per
    processed bar, since the same `BacktestResult` can mix 15m/1h/4h/daily
    cadences with no single true sampling period.

    Policy (deterministic, documented, and honestly limited): take every
    consecutive pair of equity points, keep only strictly positive gaps
    (non-increasing timestamps carry no usable period information), and use
    `_SECONDS_PER_YEAR / median(positive gaps)`. The median is a
    reproducible middle estimate, not a claim that all periods share one
    true cadence -- a curve that genuinely mixes 15-minute and 4-hour
    spacing gets one blended factor, which is honest-but-approximate for
    the mixed-cadence case, not exact for every period. Returns `(None,
    reason)` when no positive gap exists at all (fewer than two points, or
    every consecutive pair shares the same timestamp).
    """
    timestamps = [at for at, _ in points]
    gaps = [(b - a).total_seconds() for a, b in zip(timestamps, timestamps[1:])]
    positive_gaps = [gap for gap in gaps if gap > 0]
    if not positive_gaps:
        return None, "no positive equity-point spacing"
    median_gap_seconds = statistics.median(positive_gaps)
    return _SECONDS_PER_YEAR / median_gap_seconds, None


def _sharpe_ratio(
    points: Sequence[tuple[datetime, Decimal]],
    effective_factor: float | None,
    factor_undefined_reason: str | None,
) -> RatioResult:
    returns = _period_returns(points)
    if len(returns) < 2:
        return RatioResult.undefined("insufficient return periods")
    if effective_factor is None:
        return RatioResult.undefined(factor_undefined_reason)  # type: ignore[arg-type]
    stdev = statistics.stdev(returns)
    if stdev == 0:
        return RatioResult.undefined("zero variance")
    sharpe = (statistics.fmean(returns) / stdev) * math.sqrt(effective_factor)
    if not math.isfinite(sharpe):
        return RatioResult.undefined("non-finite result")
    return RatioResult.defined(sharpe)


def _sortino_ratio(
    points: Sequence[tuple[datetime, Decimal]],
    effective_factor: float | None,
    factor_undefined_reason: str | None,
) -> RatioResult:
    returns = _period_returns(points)
    if len(returns) < 2:
        return RatioResult.undefined("insufficient return periods")
    if effective_factor is None:
        return RatioResult.undefined(factor_undefined_reason)  # type: ignore[arg-type]
    downside_deviation = math.sqrt(sum(min(r, 0.0) ** 2 for r in returns) / len(returns))
    if downside_deviation == 0:
        return RatioResult.undefined("zero downside deviation")
    sortino = (statistics.fmean(returns) / downside_deviation) * math.sqrt(effective_factor)
    if not math.isfinite(sortino):
        return RatioResult.undefined("non-finite result")
    return RatioResult.defined(sortino)


def _total_return(starting_equity: Decimal, ending_equity: Decimal) -> RatioResult:
    if starting_equity <= 0:
        return RatioResult.undefined("non-positive starting equity")
    return RatioResult.defined(float((ending_equity - starting_equity) / starting_equity))


def _annualized_return(total_return: RatioResult, elapsed_days: float) -> RatioResult:
    if total_return.value is None:
        return RatioResult.undefined(total_return.undefined_reason)  # type: ignore[arg-type]
    if elapsed_days <= 0:
        return RatioResult.undefined("insufficient elapsed time")
    base = 1.0 + total_return.value
    if base <= 0:
        return RatioResult.undefined("non-positive compounding base")
    annualized = base ** (365.0 / elapsed_days) - 1.0
    if not math.isfinite(annualized):
        return RatioResult.undefined("non-finite result")
    return RatioResult.defined(annualized)


def _exposure_time(
    trades: Sequence[RoundTripTrade], start_at: datetime | None, end_at: datetime | None
) -> RatioResult:
    if start_at is None or end_at is None or end_at <= start_at:
        return RatioResult.undefined("insufficient elapsed time")
    total_elapsed = (end_at - start_at).total_seconds()
    clipped = []
    for trade in trades:
        interval_start = max(trade.entry_time, start_at)
        interval_end = min(trade.exit_time, end_at)
        if interval_end > interval_start:
            clipped.append((interval_start, interval_end))
    clipped.sort(key=lambda pair: pair[0])
    merged: list[list[datetime]] = []
    for interval_start, interval_end in clipped:
        if merged and interval_start <= merged[-1][1]:
            if interval_end > merged[-1][1]:
                merged[-1][1] = interval_end
        else:
            merged.append([interval_start, interval_end])
    covered_seconds = sum((end - start).total_seconds() for start, end in merged)
    return RatioResult.defined(covered_seconds / total_elapsed)


def _turnover(
    trades: Sequence[RoundTripTrade], points: Sequence[tuple[datetime, Decimal]]
) -> RatioResult:
    if not points:
        return RatioResult.undefined("no equity data")
    average_equity = statistics.fmean(float(equity) for _, equity in points)
    if average_equity <= 0:
        return RatioResult.undefined("non-positive average equity")
    total_notional = Decimal(0)
    for trade in trades:
        entry_notional = Decimal(str(trade.entry_price)) * Decimal(str(trade.quantity))
        exit_notional = Decimal(str(trade.exit_price)) * Decimal(str(trade.quantity))
        total_notional += entry_notional + exit_notional
    return RatioResult.defined(float(total_notional) / average_equity)


def compute_metrics(result: BacktestResult) -> MetricsResult:
    """Compute the complete Phase 8 metric set for `result` (see module
    docstring). Defensively re-derives `result` through ordinary validated
    construction first -- exactly `tradebot.backtest.portfolio`'s own
    discipline -- so an unsafe `model_construct`/`model_copy(update=...)`
    bypass can never reach this module's arithmetic un-validated.

    Phase 9 Packet B v6a remediation, invariant (C): `control_activations`
    is never independently supplied -- it is read straight from this same
    canonically-reconstructed `result.control_activations` (the one
    authoritative `ControlActivationRecord` source, see that model's own
    docstring in `tradebot.backtest.models`) and echoed onto the returned
    `MetricsResult` unchanged, so a caller can never authenticate its own
    control-activation evidence independently of the `BacktestResult` it
    actually supplied."""
    if type(result) is not BacktestResult:
        raise ValueError(f"compute_metrics: result must be a BacktestResult, got {type(result)!r}")
    result = BacktestResult.model_validate(result.model_dump(warnings=False))
    canonical_control_activations = result.control_activations

    with decimal.localcontext(_DECIMAL_CONTEXT):
        equity_points = [(point.at, point.equity) for point in result.equity_curve]
        sorted_trades = _sorted_round_trips(result.round_trip_trades)

        if equity_points:
            starting_equity_dec = equity_points[0][1]
            ending_equity_dec = equity_points[-1][1]
            total_return = _total_return(starting_equity_dec, ending_equity_dec)
            elapsed_days = (
                (equity_points[-1][0] - equity_points[0][0]).total_seconds() / 86400.0
                if len(equity_points) >= 2
                else 0.0
            )
            annualized_return = _annualized_return(total_return, elapsed_days)
            effective_factor, factor_undefined_reason = _effective_annualization_factor(
                equity_points
            )
            sharpe_ratio = _sharpe_ratio(equity_points, effective_factor, factor_undefined_reason)
            sortino_ratio = _sortino_ratio(equity_points, effective_factor, factor_undefined_reason)
            turnover = _turnover(sorted_trades, equity_points)
            start_at: datetime | None = equity_points[0][0]
            end_at: datetime | None = equity_points[-1][0]
        else:
            starting_equity_dec = ending_equity_dec = result.config.starting_cash
            total_return = RatioResult.undefined("no equity data")
            annualized_return = RatioResult.undefined("no equity data")
            sharpe_ratio = RatioResult.undefined("no equity data")
            sortino_ratio = RatioResult.undefined("no equity data")
            turnover = RatioResult.undefined("no equity data")
            start_at = end_at = None

        net_profit_dec = ending_equity_dec - starting_equity_dec
        max_drawdown = _max_drawdown(equity_points)
        exposure_time = _exposure_time(sorted_trades, start_at, end_at)

        equity_metrics = EquityMetrics(
            starting_equity=float(starting_equity_dec),
            ending_equity=float(ending_equity_dec),
            net_profit=float(net_profit_dec),
            total_return=total_return,
            annualized_return=annualized_return,
            max_drawdown=max_drawdown,
            sharpe_ratio=sharpe_ratio,
            sortino_ratio=sortino_ratio,
            exposure_time=exposure_time,
            turnover=turnover,
        )

        overall_trades = _trade_metrics(sorted_trades)

        by_strategy_groups: dict[str, list[RoundTripTrade]] = {}
        by_symbol_groups: dict[str, list[RoundTripTrade]] = {}
        for trade in sorted_trades:
            by_strategy_groups.setdefault(trade.strategy_id, []).append(trade)
            by_symbol_groups.setdefault(trade.symbol, []).append(trade)

        by_strategy = tuple(
            StrategyBreakdown(
                strategy_id=strategy_id,
                trades=_trade_metrics(trades),
                trade_drawdown=_strategy_drawdown(trades, result.config.starting_cash),
            )
            for strategy_id, trades in sorted(by_strategy_groups.items())
        )
        by_symbol = tuple(
            SymbolBreakdown(symbol=symbol, trades=_trade_metrics(trades))
            for symbol, trades in sorted(by_symbol_groups.items())
        )

        return MetricsResult(
            equity=equity_metrics,
            trades=overall_trades,
            by_strategy=by_strategy,
            by_symbol=by_symbol,
            control_activations=canonical_control_activations,
        )


def compare_strategies(metrics: MetricsResult) -> StrategyComparison:
    """Rank every traded strategy `(net_profit desc, max_drawdown_pct asc,
    strategy_id)` using each `StrategyBreakdown`'s own trade net_profit and
    drawdown proxy (see module docstring)."""
    if type(metrics) is not MetricsResult:
        raise ValueError(
            f"compare_strategies: metrics must be a MetricsResult, got {type(metrics)!r}"
        )
    entries = [
        StrategyComparisonEntry(
            strategy_id=breakdown.strategy_id,
            net_profit=breakdown.trades.net_profit,
            max_drawdown_pct=breakdown.trade_drawdown.percent,
        )
        for breakdown in metrics.by_strategy
    ]
    entries.sort(key=_comparison_sort_key)
    return StrategyComparison(entries=tuple(entries))
