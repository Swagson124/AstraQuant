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
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.backtest.config import BacktestConfig, CanonicalDecimal
from tradebot.core.models import Fill, OrderSide
from tradebot.execution.instruction_models import AdmittedOrderInstruction

__all__ = [
    "AdmittedOrderInstruction",
    "BacktestResult",
    "ControlActivationRecord",
    "EquityPoint",
    "ExecutionResult",
    "RoundTripTrade",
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


class BacktestResult(BaseModel):
    """The complete output of one backtest run: its configuration, UTC
    equity curve, every realized fill, every completed round trip, and
    every genuine risk-control activation this run's own `RiskContextService`
    persisted (`control_activations`, Phase 9 Packet B v6a remediation,
    invariant (C) -- see `ControlActivationRecord`'s own docstring; defaults
    to empty so every pre-existing caller/comparison is unaffected). Task 6's
    EventDrivenEngine is the only producer; Task 7/8 are its consumers
    (metrics, artifacts)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    config: BacktestConfig
    equity_curve: tuple[EquityPoint, ...]
    execution_results: tuple[ExecutionResult, ...]
    round_trip_trades: tuple[RoundTripTrade, ...]
    control_activations: tuple[ControlActivationRecord, ...] = ()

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
        return self
