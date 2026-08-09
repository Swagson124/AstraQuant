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

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.backtest.config import BacktestConfig, CanonicalDecimal
from tradebot.core.models import Fill, OrderSide, OrderType, TimeInForce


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


class AdmittedOrderInstruction(BaseModel):
    """One concrete order instruction to submit to an ExecutionHandler,
    already approved by Phase 7 admission. An OTO entry + protective-stop
    pair is two instructions sharing a strategy_id/symbol, the child's
    parent_instruction_id pointing at the parent's instruction_id — Task 1
    defines only this shared shape; Task 4/5 own how it is produced and
    submitted through the real Phase 7 OTO lifecycle."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instruction_id: str
    parent_instruction_id: str | None
    strategy_id: str
    symbol: str
    side: OrderSide
    order_type: OrderType
    time_in_force: TimeInForce
    quantity: float
    limit_price: float | None
    stop_price: float | None
    source_bar_end: datetime
    """The end of the real Phase 7 source bar that triggered admission —
    the earliest bar this instruction may fill against (never same-bar)."""

    @model_validator(mode="after")
    def _validate(self) -> AdmittedOrderInstruction:
        if not self.instruction_id.strip():
            raise ValueError("AdmittedOrderInstruction.instruction_id must not be empty")
        if self.parent_instruction_id is not None and not self.parent_instruction_id.strip():
            raise ValueError(
                "AdmittedOrderInstruction.parent_instruction_id must not be empty when provided"
            )
        if not self.strategy_id.strip():
            raise ValueError("AdmittedOrderInstruction.strategy_id must not be empty")
        if not self.symbol.strip():
            raise ValueError("AdmittedOrderInstruction.symbol must not be empty")
        _require_positive_finite_float("AdmittedOrderInstruction.quantity", self.quantity)
        if self.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) and self.limit_price is None:
            raise ValueError(
                f"AdmittedOrderInstruction.limit_price is required for order_type={self.order_type}"
            )
        if self.order_type in (OrderType.STOP, OrderType.STOP_LIMIT) and self.stop_price is None:
            raise ValueError(
                f"AdmittedOrderInstruction.stop_price is required for order_type={self.order_type}"
            )
        if self.limit_price is not None:
            _require_positive_finite_float("AdmittedOrderInstruction.limit_price", self.limit_price)
        if self.stop_price is not None:
            _require_positive_finite_float("AdmittedOrderInstruction.stop_price", self.stop_price)
        _require_utc("AdmittedOrderInstruction.source_bar_end", self.source_bar_end)
        return self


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


class BacktestResult(BaseModel):
    """The complete output of one backtest run: its configuration, UTC
    equity curve, every realized fill, and every completed round trip.
    Task 6's EventDrivenEngine is the only producer; Task 7/8 are its
    consumers (metrics, artifacts)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    config: BacktestConfig
    equity_curve: tuple[EquityPoint, ...]
    execution_results: tuple[ExecutionResult, ...]
    round_trip_trades: tuple[RoundTripTrade, ...]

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
        return self
