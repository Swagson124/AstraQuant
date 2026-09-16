"""Task 1 immutable backtest records: AdmittedOrderInstruction,
ExecutionResult, EquityPoint, RoundTripTrade, BacktestResult.

These exist alongside — never in place of — the existing broker-agnostic
Bar, Signal, Order, Fill, and Position models in tradebot.core.models,
which remain authoritative (see docs/superpowers/specs/
2026-08-08-phase-8-backtesting-design.md, "Events and ordering"). Each
model here is frozen and extra="forbid", like every other domain record in
this codebase, and validates itself at ordinary construction — Task 1
defines the shape and invariants only; Tasks 4-9 own how these are
produced (admission/execution/portfolio/engine) and consumed
(metrics/artifacts).
"""

from __future__ import annotations

import math
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from tradebot.backtest.config import BacktestConfig, CanonicalDecimal
from tradebot.core.models import Fill, OrderSide
from tradebot.core.scaled_decimal import (
    MAX_SCALED_INT,
    MAX_SUPPORTED_SCALE,
    RoundingDirection,
    from_scaled_int,
    to_scaled_int,
)
from tradebot.execution.instruction_models import AdmittedOrderInstruction

__all__ = [
    "ActivityBarObservation",
    "ActivityCounts",
    "ActivityCoverage",
    "ActivityEvidence",
    "ActivityInventory",
    "ActivityRoundTripCount",
    "ActivityRouteObservation",
    "AdmittedOrderInstruction",
    "BacktestResult",
    "ControlActivationRecord",
    "EquityPoint",
    "ExecutionResult",
    "RoundTripTrade",
    "build_activity_evidence",
]


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


def _require_finite_decimal(name: str, value: Decimal) -> None:
    if not value.is_finite():
        raise ValueError(f"{name} must be a finite Decimal, got {value!r}")


def _require_nonnegative_finite_decimal(name: str, value: Decimal) -> None:
    _require_finite_decimal(name, value)
    if value < 0:
        raise ValueError(f"{name} must be >= 0, got {value!r}")


def _require_positive_finite_float(name: str, value: float) -> None:
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be positive and finite, got {value!r}")


class ExecutionResult(BaseModel):
    """One realized fill against an AdmittedOrderInstruction, wrapping the
    existing Fill model (never duplicating it) plus the pessimistic
    commission Task 2's cost model charges against it."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instruction_id: str
    fill: Fill
    commission: CanonicalDecimal

    @model_validator(mode="after")
    def _validate(self) -> ExecutionResult:
        if not self.instruction_id.strip():
            raise ValueError("ExecutionResult.instruction_id must not be empty")
        _require_nonnegative_finite_decimal("ExecutionResult.commission", self.commission)
        return self


class EquityPoint(BaseModel):
    """One point on the UTC equity curve: cash plus marked inventory at a
    moment in time. A plain data carrier — solvency/consistency invariants
    (e.g. equity = starting_cash + realized + unrealized - costs) belong to
    PortfolioLedger (Task 3), not to this record."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    at: datetime
    cash: CanonicalDecimal
    equity: CanonicalDecimal

    @model_validator(mode="after")
    def _validate(self) -> EquityPoint:
        _require_utc("EquityPoint.at", self.at)
        _require_finite_decimal("EquityPoint.cash", self.cash)
        _require_finite_decimal("EquityPoint.equity", self.equity)
        return self


class RoundTripTrade(BaseModel):
    """One completed FIFO round trip: an entry lot matched to its exit,
    net of both legs' commissions. Task 3's PortfolioLedger is the only
    producer; Task 1 defines the shape and its self-consistent
    invariants."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy_id: str
    symbol: str
    side: OrderSide
    quantity: float
    entry_time: datetime
    entry_price: float
    entry_commission: CanonicalDecimal
    exit_time: datetime
    exit_price: float
    exit_commission: CanonicalDecimal
    realized_pnl: CanonicalDecimal

    @model_validator(mode="after")
    def _validate(self) -> RoundTripTrade:
        if not self.strategy_id.strip():
            raise ValueError("RoundTripTrade.strategy_id must not be empty")
        if not self.symbol.strip():
            raise ValueError("RoundTripTrade.symbol must not be empty")
        _require_positive_finite_float("RoundTripTrade.quantity", self.quantity)
        _require_utc("RoundTripTrade.entry_time", self.entry_time)
        _require_utc("RoundTripTrade.exit_time", self.exit_time)
        if self.exit_time < self.entry_time:
            raise ValueError(
                f"RoundTripTrade.exit_time ({self.exit_time}) must not precede "
                f"entry_time ({self.entry_time})"
            )
        _require_positive_finite_float("RoundTripTrade.entry_price", self.entry_price)
        _require_positive_finite_float("RoundTripTrade.exit_price", self.exit_price)
        _require_nonnegative_finite_decimal(
            "RoundTripTrade.entry_commission", self.entry_commission
        )
        _require_nonnegative_finite_decimal("RoundTripTrade.exit_commission", self.exit_commission)
        _require_finite_decimal("RoundTripTrade.realized_pnl", self.realized_pnl)
        return self


class ControlActivationRecord(BaseModel):
    """One genuine daily-loss/drawdown risk-control activation this run's
    own shared `RiskContextService` actually persisted during replay
    (Phase 7D `control_epochs`, `daily_loss_breach`/`drawdown_breach`
    `control_type` rows only -- a `kill_switch` epoch is a distinct,
    externally-triggered operator action, never a threshold breach an
    ordinary backtest replay could produce) -- never an inferred proxy
    derived from the equity curve.

    Phase 9 Packet B v6a remediation, invariant (C): this is the one
    canonical authority for control-activation evidence, carried directly
    on `BacktestResult` -- nothing downstream (`compute_metrics`, the
    artifact writer/reader) can derive it from any other field of
    `BacktestResult`, and nothing may substitute an independently-supplied
    value that was never actually part of the reconstructed `BacktestResult`
    itself."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    control_epoch_id: str
    control_type: Literal["daily_loss_breach", "drawdown_breach"]
    activated_at: datetime
    deactivated_at: datetime | None

    @model_validator(mode="after")
    def _validate(self) -> ControlActivationRecord:
        if not self.control_epoch_id.strip():
            raise ValueError("ControlActivationRecord.control_epoch_id must not be empty")
        _require_utc("ControlActivationRecord.activated_at", self.activated_at)
        if self.deactivated_at is not None:
            _require_utc("ControlActivationRecord.deactivated_at", self.deactivated_at)
            if self.deactivated_at < self.activated_at:
                raise ValueError(
                    "ControlActivationRecord.deactivated_at must not precede activated_at"
                )
        return self


_ActivityCount = Annotated[int, Field(strict=True, ge=0)]
_ActivityText = Annotated[str, Field(strict=True, min_length=1)]


class _ActivityRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", revalidate_instances="always")

    @model_validator(mode="after")
    def _canonical_fields(self) -> _ActivityRecord:
        for name in type(self).model_fields:
            value = getattr(self, name)
            if isinstance(value, datetime):
                _require_utc(name, value)
            if isinstance(value, str) and (not value or value != value.strip()):
                raise ValueError(f"activity {name} must be a canonical nonempty string")
        return self


class ActivityBarObservation(_ActivityRecord):
    """One successful engine advance, copied without replaying the feed."""

    sequence: Annotated[int, Field(strict=True, gt=0)]
    symbol: _ActivityText
    bar_end: datetime


class ActivityRouteObservation(_ActivityRecord):
    """Counter-relevant fields of one processed emission and gateway receipt.

    Internal random handoff IDs are not counter identities. Durable entry
    reservation, trigger and parent order identities are retained verbatim.
    """

    sequence: Annotated[int, Field(strict=True, gt=0)]
    at: datetime
    strategy_id: _ActivityText
    symbol: _ActivityText
    action: Literal["ENTER_LONG", "EXIT_LONG"]
    outcome: _ActivityText
    trigger_key: _ActivityText
    rejection_reason: _ActivityText | None = None
    entry_reservation_id: _ActivityText | None = None
    parent_client_order_id: _ActivityText | None = None
    contingent_authorization_id: _ActivityText | None = None
    protective_client_order_id: _ActivityText | None = None
    replacement_outcome: _ActivityText | None = None

    @model_validator(mode="after")
    def _admission_identity(self) -> ActivityRouteObservation:
        if self.outcome == "ADMITTED" and (
            self.action != "ENTER_LONG"
            or self.entry_reservation_id is None
            or self.parent_client_order_id is None
        ):
            raise ValueError("activity admission is missing its durable entry identity")
        if self.action == "ENTER_LONG" and self.outcome not in ("ADMITTED", "REJECTED"):
            raise ValueError("activity entry outcome must be ADMITTED or REJECTED")
        if self.outcome != "ADMITTED" and self.entry_reservation_id is not None:
            raise ValueError("non-admission receipt cannot claim an admission identity")
        return self


class ActivityCounts(_ActivityRecord):
    """Counts of emissions, reservations and fill IDs, never quantities."""

    scope: Literal["whole_replay", "pre_score", "in_score", "post_score"]
    symbol: _ActivityText | None
    emitted_signals: _ActivityCount
    entry_signals: _ActivityCount
    exit_signals: _ActivityCount
    admitted_entries: _ActivityCount
    fills: _ActivityCount
    buy_fills: _ActivityCount
    sell_fills: _ActivityCount

    @model_validator(mode="after")
    def _splits(self) -> ActivityCounts:
        if self.emitted_signals != self.entry_signals + self.exit_signals:
            raise ValueError("activity signal split disagrees with total")
        if self.fills != self.buy_fills + self.sell_fills:
            raise ValueError("activity fill split disagrees with total")
        return self


class ActivityInventory(_ActivityRecord):
    """Exact positive symbol quantity at the labelled observation boundary."""

    symbol: _ActivityText
    quantity: CanonicalDecimal

    @model_validator(mode="after")
    def _quantity(self) -> ActivityInventory:
        if not self.quantity.is_finite() or self.quantity <= 0:
            raise ValueError("activity inventory quantity must be positive and finite")
        if self.quantity.as_tuple().exponent < -MAX_SUPPORTED_SCALE:
            raise ValueError("activity inventory quantity exceeds supported scale")
        to_scaled_int(self.quantity, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR)
        return self


class ActivityRoundTripCount(_ActivityRecord):
    """Existing scored FIFO records per symbol (whole replay when unscoped)."""

    symbol: _ActivityText
    completed_round_trips: _ActivityCount


class ActivityCoverage(_ActivityRecord):
    """Observed bar-end coverage, not an assertion of gap-free market data."""

    symbol: _ActivityText
    first_bar_end: datetime
    last_bar_end: datetime
    bars_processed: _ActivityCount
    boundary_reached: Annotated[bool, Field(strict=True)] | None
    exact_end_bar: Annotated[bool, Field(strict=True)] | None


class _ActivitySources(_ActivityRecord):
    score_start: datetime | None
    score_end: datetime | None
    bar_observations: tuple[ActivityBarObservation, ...]
    route_observations: tuple[ActivityRouteObservation, ...]
    replay_round_trip_trades: tuple[RoundTripTrade, ...]

    @model_validator(mode="after")
    def _bounds_and_trace(self) -> _ActivitySources:
        if (self.score_start is None) != (self.score_end is None):
            raise ValueError("activity scoring bounds must both be supplied or absent")
        if self.score_start is not None and self.score_end <= self.score_start:
            raise ValueError("activity score_end must be after score_start")
        for observations in (self.bar_observations, self.route_observations):
            sequences = [event.sequence for event in observations]
            if sequences != sorted(set(sequences)):
                raise ValueError("activity observations must have strictly ordered sequences")
        events = sorted(
            (*self.bar_observations, *self.route_observations), key=lambda e: e.sequence
        )
        current_bar = None
        for sequence, event in enumerate(events, 1):
            if event.sequence != sequence:
                raise ValueError("activity trace must be complete with contiguous sequences")
            if isinstance(event, ActivityBarObservation):
                if current_bar is not None and event.bar_end < current_bar.bar_end:
                    raise ValueError("activity bar observations moved backward")
                current_bar = event
            elif current_bar is None or (event.at, event.symbol) != (
                current_bar.bar_end,
                current_bar.symbol,
            ):
                raise ValueError("activity route observation disagrees with its engine bar")
        return self


class ActivityEvidence(_ActivitySources):
    """Successful replay evidence; totals are checked against BacktestResult.

    Raw route/advance observations and ledger trades remain separate from
    claimed derived fields. An absent ActivityEvidence means unavailable.
    Coverage reports only observed bar ends, not gap-free window coverage.
    """

    schema_version: Annotated[int, Field(strict=True, ge=1, le=1)] = 1
    availability: Literal["complete"] = "complete"
    counters: tuple[ActivityCounts, ...]
    inventory_boundary: Literal["score_end_minus", "replay_end"]
    inventory: tuple[ActivityInventory, ...]
    open_positions: _ActivityCount
    completed_round_trips: _ActivityCount
    coverage: tuple[ActivityCoverage, ...]
    accepted_fill_ids: tuple[_ActivityText, ...]
    round_trip_counts: tuple[ActivityRoundTripCount, ...]


def _activity_units(value: float) -> int:
    """Mirror the existing ledger's exact float-to-scaled-quantity rule."""
    if type(value) is not float or not math.isfinite(value) or value <= 0:
        raise ValueError("activity fill/trade quantity or price must be a positive finite float")
    decimal = Decimal(str(value))
    if decimal.as_tuple().exponent < -MAX_SUPPORTED_SCALE:
        raise ValueError("activity quantity or price exceeds supported exact scale")
    return to_scaled_int(decimal, MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR)


def _require_activity_fill_numbers(fill: object) -> None:
    """Reject malformed numbers before Pydantic can coerce them to floats."""
    if type(fill) is Fill:
        values = (fill.quantity, fill.price)
    elif type(fill) is dict:
        values = (fill.get("quantity"), fill.get("price"))
    else:
        raise ValueError("activity requires a canonical fill object")
    for value in values:
        if type(value) not in (int, float):
            raise ValueError("activity fill quantity and price must be numbers, never booleans")
        if type(value) is int and not 0 < value <= MAX_SCALED_INT // (10**MAX_SUPPORTED_SCALE):
            raise ValueError("activity fill number lies outside the supported exact domain")
        _activity_units(float(value))


def _derive_activity_fields(
    source: _ActivitySources,
    executions: tuple[ExecutionResult, ...],
    scored_trades: tuple[RoundTripTrade, ...],
) -> dict[str, object]:
    """Pure evidence projection; never calls strategies, brokers or ledgers."""
    admissions: dict[str, ActivityRouteObservation] = {}
    trigger_ids: dict[str, str] = {}
    parent_ids: dict[str, str] = {}
    for route in source.route_observations:
        if route.outcome != "ADMITTED":
            continue
        reservation = route.entry_reservation_id
        identity = (
            route.trigger_key,
            route.parent_client_order_id,
            route.symbol,
            route.strategy_id,
        )
        previous = admissions.get(reservation)
        if previous is not None and identity != (
            previous.trigger_key,
            previous.parent_client_order_id,
            previous.symbol,
            previous.strategy_id,
        ):
            raise ValueError("conflicting durable admission identity")
        for index, key in (
            (trigger_ids, route.trigger_key),
            (parent_ids, route.parent_client_order_id),
        ):
            if key in index and index[key] != reservation:
                raise ValueError("admission identity maps to multiple reservations")
            index[key] = reservation
        if previous is None or route.at < previous.at:
            admissions[reservation] = route

    bars_by_symbol: dict[str, list[datetime]] = defaultdict(list)
    for bar in source.bar_observations:
        bars_by_symbol[bar.symbol].append(bar.bar_end)
    unique_fills: dict[str, ExecutionResult] = {}
    for execution in executions:
        if type(execution) is not ExecutionResult or type(execution.fill) is not Fill:
            raise ValueError("activity requires canonical accepted fill records")
        _activity_units(execution.fill.quantity)
        _activity_units(execution.fill.price)
        canonical = ExecutionResult.model_validate(
            execution.model_dump(mode="python", warnings=False)
        )
        fill = canonical.fill
        _require_utc("activity fill.filled_at", fill.filled_at)
        for text in (fill.fill_id, fill.client_order_id, fill.symbol):
            if not text or text != text.strip():
                raise ValueError("activity fill identity must be canonical")
        previous = unique_fills.get(fill.fill_id)
        if previous is not None and previous != canonical:
            raise ValueError("conflicting accepted fill identity")
        if fill.symbol not in bars_by_symbol or fill.filled_at > bars_by_symbol[fill.symbol][-1]:
            raise ValueError("activity fill lies outside observed replay coverage")
        if fill.side is OrderSide.BUY:
            reservation = parent_ids.get(fill.client_order_id)
            admission = admissions.get(reservation)
            if (
                admission is None
                or admission.symbol != fill.symbol
                or admission.at > fill.filled_at
            ):
                raise ValueError("accepted entry fill has no consistent prior admission")
        unique_fills[fill.fill_id] = canonical

    # Use all accepted fills independently of score filtering. Integer
    # arithmetic matches the existing ledger, including same-symbol lots.
    fills = sorted(
        unique_fills.values(),
        key=lambda e: (e.fill.filled_at, e.fill.side is OrderSide.SELL, e.fill.fill_id),
    )
    balances: dict[str, int] = defaultdict(int)
    boundary_balances: dict[str, int] = defaultdict(int)
    buys: dict[tuple, int] = defaultdict(int)
    sells: dict[tuple, int] = defaultdict(int)
    for execution in fills:
        fill = execution.fill
        units = _activity_units(fill.quantity)
        sign = 1 if fill.side is OrderSide.BUY else -1
        balances[fill.symbol] += sign * units
        if not 0 <= balances[fill.symbol] <= MAX_SCALED_INT:
            raise ValueError("activity fill inventory is negative or outside exact quantity domain")
        if source.score_end is None or fill.filled_at < source.score_end:
            boundary_balances[fill.symbol] += sign * units
        if fill.side is OrderSide.BUY:
            strategy = admissions[parent_ids[fill.client_order_id]].strategy_id
            buys[(fill.symbol, strategy, fill.filled_at, fill.price)] += units
        else:
            sells[(fill.symbol, fill.filled_at, fill.price)] += units

    # Check the existing FIFO records against accepted legs, without
    # manufacturing trades or redefining partial matches as closed episodes.
    used_buys: dict[tuple, int] = defaultdict(int)
    used_sells: dict[tuple, int] = defaultdict(int)
    replay_trades = tuple(
        RoundTripTrade.model_validate(t.model_dump(mode="python", warnings=False))
        for t in source.replay_round_trip_trades
    )
    for trade in replay_trades:
        units = _activity_units(trade.quantity)
        if trade.side is not OrderSide.BUY:
            raise ValueError("activity round trips must be existing long FIFO matches")
        used_buys[(trade.symbol, trade.strategy_id, trade.entry_time, trade.entry_price)] += units
        used_sells[(trade.symbol, trade.exit_time, trade.exit_price)] += units
    if dict(used_sells) != dict(sells) or any(
        units > buys.get(key, 0) for key, units in used_buys.items()
    ):
        raise ValueError("activity replay round trips disagree with accepted fill quantities")
    selected = tuple(
        t
        for t in replay_trades
        if source.score_start is None
        or source.score_start <= t.entry_time <= t.exit_time < source.score_end
    )
    if sorted(t.model_dump_json() for t in selected) != sorted(
        t.model_dump_json() for t in scored_trades
    ):
        raise ValueError("activity scored round trips disagree with BacktestResult")

    def in_scope(at: datetime, scope: str) -> bool:
        if scope == "whole_replay":
            return True
        if scope == "pre_score":
            return at < source.score_start
        if scope == "post_score":
            return at >= source.score_end
        return source.score_start <= at < source.score_end

    scopes = (
        ("whole_replay",)
        if source.score_start is None
        else ("whole_replay", "pre_score", "in_score", "post_score")
    )
    counters = []
    for scope in scopes:
        for symbol in (None, *sorted(bars_by_symbol)):
            routes = [
                r
                for r in source.route_observations
                if (symbol is None or r.symbol == symbol) and in_scope(r.at, scope)
            ]
            entries = [
                r
                for r in admissions.values()
                if (symbol is None or r.symbol == symbol) and in_scope(r.at, scope)
            ]
            scoped_fills = [
                e.fill
                for e in fills
                if (symbol is None or e.fill.symbol == symbol) and in_scope(e.fill.filled_at, scope)
            ]
            counters.append(
                ActivityCounts(
                    scope=scope,
                    symbol=symbol,
                    emitted_signals=len(routes),
                    entry_signals=sum(r.action == "ENTER_LONG" for r in routes),
                    exit_signals=sum(r.action == "EXIT_LONG" for r in routes),
                    admitted_entries=len(entries),
                    fills=len(scoped_fills),
                    buy_fills=sum(f.side is OrderSide.BUY for f in scoped_fills),
                    sell_fills=sum(f.side is OrderSide.SELL for f in scoped_fills),
                )
            )
    inventory = tuple(
        ActivityInventory(symbol=symbol, quantity=from_scaled_int(units, MAX_SUPPORTED_SCALE))
        for symbol, units in sorted(boundary_balances.items())
        if units > 0
    )
    coverage = tuple(
        ActivityCoverage(
            symbol=symbol,
            first_bar_end=ends[0],
            last_bar_end=ends[-1],
            bars_processed=len(ends),
            boundary_reached=None if source.score_end is None else ends[-1] >= source.score_end,
            exact_end_bar=None if source.score_end is None else source.score_end in ends,
        )
        for symbol, ends in sorted(bars_by_symbol.items())
    )
    return dict(
        counters=tuple(counters),
        inventory_boundary="replay_end" if source.score_end is None else "score_end_minus",
        inventory=inventory,
        open_positions=len(inventory),
        completed_round_trips=len(selected),
        coverage=coverage,
        accepted_fill_ids=tuple(sorted(unique_fills)),
        round_trip_counts=tuple(
            ActivityRoundTripCount(
                symbol=symbol,
                completed_round_trips=sum(t.symbol == symbol for t in selected),
            )
            for symbol in sorted(bars_by_symbol)
        ),
    )


def build_activity_evidence(
    *,
    result: BacktestResult,
    bar_observations: tuple[ActivityBarObservation | dict, ...],
    route_observations: tuple[ActivityRouteObservation | dict, ...],
    replay_round_trip_trades: tuple[RoundTripTrade, ...],
    score_start: datetime | None = None,
    score_end: datetime | None = None,
) -> ActivityEvidence:
    """Derive immutable successful-run activity from existing raw evidence."""
    source = _ActivitySources(
        score_start=score_start,
        score_end=score_end,
        bar_observations=bar_observations,
        route_observations=route_observations,
        replay_round_trip_trades=replay_round_trip_trades,
    )
    fields = _derive_activity_fields(source, result.execution_results, result.round_trip_trades)
    return ActivityEvidence(**source.model_dump(mode="python"), **fields)


class BacktestResult(BaseModel):
    """The complete output of one backtest run: its configuration, UTC
    equity curve, every realized fill, every completed round trip, and
    every genuine risk-control activation this run's own `RiskContextService`
    persisted (`control_activations`, Phase 9 Packet B v6a remediation,
    invariant (C) -- see `ControlActivationRecord`'s own docstring; defaults
    to empty so every pre-existing caller/comparison is unaffected). Task 6's
    EventDrivenEngine is the only producer; Task 7/8 are its consumers
    (metrics, artifacts)."""

    model_config = ConfigDict(frozen=True, extra="forbid", revalidate_instances="always")

    config: BacktestConfig
    equity_curve: tuple[EquityPoint, ...]
    execution_results: tuple[ExecutionResult, ...]
    round_trip_trades: tuple[RoundTripTrade, ...]
    control_activations: tuple[ControlActivationRecord, ...] = ()
    activity: ActivityEvidence | None = None

    @model_validator(mode="before")
    @classmethod
    def _activity_fill_numbers(cls, data: object) -> object:
        if isinstance(data, dict) and data.get("activity") is not None:
            records = data.get("execution_results", ())
            if type(records) not in (tuple, list):
                raise ValueError("activity execution_results must be a sequence")
            for record in records:
                if type(record) is ExecutionResult:
                    fill = record.fill
                elif type(record) is dict:
                    fill = record.get("fill")
                else:
                    raise ValueError("activity execution_results contain a malformed record")
                _require_activity_fill_numbers(fill)
        return data

    @model_validator(mode="after")
    def _validate(self) -> BacktestResult:
        previous_at: datetime | None = None
        for point in self.equity_curve:
            if previous_at is not None and point.at < previous_at:
                raise ValueError(
                    "BacktestResult.equity_curve must be nondecreasing by EquityPoint.at, "
                    f"got {point.at} after {previous_at}"
                )
            previous_at = point.at
        activation_keys = [
            (activation.activated_at, activation.control_epoch_id)
            for activation in self.control_activations
        ]
        if activation_keys != sorted(activation_keys):
            raise ValueError(
                "BacktestResult.control_activations must be sorted by "
                "(activated_at, control_epoch_id)"
            )
        activation_ids = [activation.control_epoch_id for activation in self.control_activations]
        if len(set(activation_ids)) != len(activation_ids):
            raise ValueError("BacktestResult.control_activations must have no duplicate epoch ids")
        if self.activity is not None:
            observed_bar_ends = Counter(bar.bar_end for bar in self.activity.bar_observations)
            retained_equity_ats = Counter(point.at for point in self.equity_curve)
            if retained_equity_ats - observed_bar_ends:
                raise ValueError(
                    "activity bar coverage does not include retained equity observation"
                )
            if self.activity.score_start is not None and any(
                not self.activity.score_start <= point.at < self.activity.score_end
                for point in self.equity_curve
            ):
                raise ValueError("activity scoring bounds disagree with the scoped equity curve")
            derived = _derive_activity_fields(
                self.activity, self.execution_results, self.round_trip_trades
            )
            if any(getattr(self.activity, name) != value for name, value in derived.items()):
                raise ValueError("activity claimed fields disagree with canonical run evidence")
        return self
