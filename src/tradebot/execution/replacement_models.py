"""Neutral, handler-facing replacement-outcome records for Phase 8 Task 5C's
protective-stop to strategy-exit handoff.

`ReplacementOutcome`/`ReplacementResult` live under `tradebot.execution` --
never under `tradebot.backtest` or `tradebot.execution.admission` -- because
every concrete `ExecutionHandler` implementation (simulated, paper, live)
reports through this exact same frozen shape; only the durable
`ProtectiveExitHandoffStore` (Phase 8 execution-schema v4, out of this
module's scope) maps a `ReplacementResult` onto its own persisted handoff
state machine.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, TimeInForce


class ReplacementOutcome(StrEnum):
    """Exactly the four outcomes an `ExecutionHandler.replace_protection(...)`
    call may report -- nothing else exists. Ordinary durable handoff
    resolution maps `REJECTED_NO_CHANGE` onto handoff state `ABORTED`; the
    remaining three names map directly onto their identically-named durable
    handoff states."""

    CONFIRMED = "CONFIRMED"
    REJECTED_NO_CHANGE = "REJECTED_NO_CHANGE"
    FILLED_INSTEAD = "FILLED_INSTEAD"
    AMBIGUOUS = "AMBIGUOUS"


def _require_utc(name: str, value: object) -> None:
    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be an exact timezone-aware UTC datetime, got {value!r}")


def _require_canonical(name: str, value: object) -> None:
    if type(value) is not str or not value:
        raise ValueError(f"{name} must be a non-empty str, got {value!r}")


def _is_canonical_identifier(value: object) -> bool:
    return (
        type(value) is str
        and bool(value)
        and len(value) <= 128
        and value == value.strip()
        and all(character.isprintable() and not character.isspace() for character in value)
    )


def _has_coherent_fill_lifecycle(order: Order) -> bool:
    if (
        type(order.quantity) is not float
        or type(order.filled_quantity) is not float
        or not math.isfinite(order.quantity)
        or not math.isfinite(order.filled_quantity)
        or order.quantity <= 0.0
        or order.filled_quantity < 0.0
        or order.filled_quantity > order.quantity
    ):
        return False
    if order.filled_quantity == 0.0:
        if order.filled_avg_price is not None:
            return False
    elif (
        type(order.filled_avg_price) is not float
        or not math.isfinite(order.filled_avg_price)
        or order.filled_avg_price <= 0.0
    ):
        return False
    if order.status is OrderStatus.FILLED:
        return Decimal(str(order.filled_quantity)) == Decimal(str(order.quantity))
    if order.status is OrderStatus.PARTIALLY_FILLED:
        return 0.0 < order.filled_quantity < order.quantity
    if order.status in (
        OrderStatus.PENDING_SUBMIT,
        OrderStatus.SUBMITTED,
        OrderStatus.HELD,
    ):
        return order.filled_quantity == 0.0
    if order.status in (OrderStatus.CANCELED, OrderStatus.EXPIRED):
        return order.filled_quantity < order.quantity
    if order.status is OrderStatus.REJECTED:
        return order.filled_quantity == 0.0
    return True


def _has_exact_order_field_types(order: Order) -> bool:
    return (
        type(order.client_order_id) is str
        and type(order.symbol) is str
        and type(order.side) is OrderSide
        and type(order.quantity) is float
        and type(order.order_type) is OrderType
        and type(order.time_in_force) is TimeInForce
        and type(order.status) is OrderStatus
        and (order.limit_price is None or type(order.limit_price) is float)
        and (order.stop_price is None or type(order.stop_price) is float)
        and (order.broker_order_id is None or type(order.broker_order_id) is str)
        and type(order.filled_quantity) is float
        and (order.filled_avg_price is None or type(order.filled_avg_price) is float)
        and (order.submitted_at is None or type(order.submitted_at) is datetime)
        and (order.updated_at is None or type(order.updated_at) is datetime)
    )


class ReplacementReconciliationEvidence(BaseModel):
    """The frozen, typed replacement for the old mutable `dict[str, str]`
    reconciliation payload -- explicit observed target/replacement
    identities and statuses, plus the human-readable `reason` a handler
    reached this outcome. `replacement_client_order_id` and
    `replacement_status` are either both present (a concrete replacement
    order was observed, whether or not it is `ReplacementResult.
    replacement_order` itself -- e.g. a conflicting identity in
    `AMBIGUOUS`) or both absent (no replacement identity was ever
    observed)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    reason: str
    target_client_order_id: str
    target_status: OrderStatus
    replacement_client_order_id: str | None = None
    replacement_status: OrderStatus | None = None

    @model_validator(mode="after")
    def _validate(self) -> ReplacementReconciliationEvidence:
        _require_canonical("ReplacementReconciliationEvidence.reason", self.reason)
        _require_canonical(
            "ReplacementReconciliationEvidence.target_client_order_id",
            self.target_client_order_id,
        )
        if (self.replacement_client_order_id is None) != (self.replacement_status is None):
            raise ValueError(
                "ReplacementReconciliationEvidence: replacement_client_order_id and "
                "replacement_status must both be present or both be absent"
            )
        if self.replacement_client_order_id is not None:
            _require_canonical(
                "ReplacementReconciliationEvidence.replacement_client_order_id",
                self.replacement_client_order_id,
            )
        return self


class ReplacementResult(BaseModel):
    """The frozen, neutral result of one `ExecutionHandler.replace_protection(
    ...)` call -- exactly what the handler itself directly observed about
    the target protective-stop order and, when admitted, its replacement.
    Carries no durable-store state of its own.

    `target_order` is the exact `Order` the handler observed for
    `target_client_order_id` at `observed_at` -- `CANCELED` only for
    `CONFIRMED`, unchanged (still live) for `REJECTED_NO_CHANGE`/
    `AMBIGUOUS`, and `FILLED` for `FILLED_INSTEAD`. `replacement_order` is
    present and `SUBMITTED` only for `CONFIRMED`; for every other outcome it
    is either absent or still exactly local `PENDING_SUBMIT` -- a stale
    replacement never submits merely because this call observed a race.
    `reconciliation_evidence` is a frozen, typed `ReplacementReconciliationEvidence`
    record sufficient to reconstruct what the handler observed -- never
    free-form, mutable, or omitted.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    outcome: ReplacementOutcome
    target_order: Order
    replacement_order: Order | None
    observed_at: datetime
    reconciliation_evidence: ReplacementReconciliationEvidence

    @model_validator(mode="after")
    def _validate(self) -> ReplacementResult:
        _require_utc("ReplacementResult.observed_at", self.observed_at)
        if type(self.target_order) is not Order or (
            self.replacement_order is not None and type(self.replacement_order) is not Order
        ):
            raise ValueError("ReplacementResult: nested orders must be exact Order records")
        canonical_target = Order.model_validate(self.target_order.model_dump(warnings=False))
        if canonical_target != self.target_order:
            raise ValueError("ReplacementResult: target_order is not canonical")
        if self.replacement_order is not None:
            canonical_replacement = Order.model_validate(
                self.replacement_order.model_dump(warnings=False)
            )
            if canonical_replacement != self.replacement_order:
                raise ValueError("ReplacementResult: replacement_order is not canonical")
        for name, order in (
            ("target_order", self.target_order),
            ("replacement_order", self.replacement_order),
        ):
            if order is None:
                continue
            if not _has_exact_order_field_types(order):
                raise ValueError(
                    f"ReplacementResult: {name} contains non-exact field storage types"
                )
            if order.submitted_at is not None:
                _require_utc(f"ReplacementResult.{name}.submitted_at", order.submitted_at)
                if order.submitted_at > self.observed_at:
                    raise ValueError(f"ReplacementResult: {name}.submitted_at follows observed_at")
            if order.updated_at is not None:
                _require_utc(f"ReplacementResult.{name}.updated_at", order.updated_at)
                if order.updated_at > self.observed_at:
                    raise ValueError(f"ReplacementResult: {name}.updated_at follows observed_at")
            if (
                order.submitted_at is not None
                and order.updated_at is not None
                and order.updated_at < order.submitted_at
            ):
                raise ValueError(f"ReplacementResult: {name}.updated_at precedes submitted_at")
            for price_name, price in (
                ("limit_price", order.limit_price),
                ("stop_price", order.stop_price),
            ):
                if price is not None and (not math.isfinite(price) or price <= 0.0):
                    raise ValueError(
                        f"ReplacementResult: {name}.{price_name} must be finite and positive"
                    )
            if not _has_coherent_fill_lifecycle(order):
                raise ValueError(
                    f"ReplacementResult: {name} has incoherent fill lifecycle evidence"
                )
        if (
            not _is_canonical_identifier(self.target_order.client_order_id)
            or not _is_canonical_identifier(self.target_order.symbol)
            or not _is_canonical_identifier(self.target_order.broker_order_id)
            or self.target_order.side is not OrderSide.SELL
            or self.target_order.order_type not in (OrderType.STOP, OrderType.STOP_LIMIT)
            or type(self.target_order.quantity) is not float
            or not math.isfinite(self.target_order.quantity)
            or self.target_order.quantity <= 0.0
        ):
            raise ValueError(
                "ReplacementResult: target_order must be exact broker-identified protective "
                "SELL stop evidence"
            )
        evidence = self.reconciliation_evidence
        if (
            evidence.target_client_order_id != self.target_order.client_order_id
            or evidence.target_status is not self.target_order.status
        ):
            raise ValueError(
                "ReplacementResult: reconciliation evidence disagrees with target order"
            )
        if self.replacement_order is None:
            if evidence.replacement_client_order_id is not None:
                raise ValueError(
                    "ReplacementResult: reconciliation evidence names an absent replacement order"
                )
        elif (
            evidence.replacement_client_order_id != self.replacement_order.client_order_id
            or evidence.replacement_status is not self.replacement_order.status
        ):
            raise ValueError(
                "ReplacementResult: reconciliation evidence disagrees with replacement order"
            )

        if self.outcome is ReplacementOutcome.CONFIRMED:
            if self.target_order.status is not OrderStatus.CANCELED:
                raise ValueError(
                    "ReplacementResult: CONFIRMED requires target_order.status == CANCELED"
                )
            if self.replacement_order is None:
                raise ValueError("ReplacementResult: CONFIRMED requires a replacement_order")
            if self.replacement_order.status is not OrderStatus.SUBMITTED:
                raise ValueError(
                    "ReplacementResult: CONFIRMED requires replacement_order.status == SUBMITTED"
                )
            if self.replacement_order.client_order_id == self.target_order.client_order_id:
                raise ValueError(
                    "ReplacementResult: replacement_order must not share the target order's "
                    "own client_order_id"
                )
            replacement = self.replacement_order
            if (
                self.target_order.side is not OrderSide.SELL
                or self.target_order.order_type not in (OrderType.STOP, OrderType.STOP_LIMIT)
                or replacement.side is not OrderSide.SELL
                or replacement.order_type is not OrderType.MARKET
                or replacement.limit_price is not None
                or replacement.stop_price is not None
                or not _is_canonical_identifier(replacement.client_order_id)
                or not _is_canonical_identifier(replacement.symbol)
                or replacement.symbol != self.target_order.symbol
                or replacement.time_in_force is not self.target_order.time_in_force
                or type(replacement.quantity) is not float
                or type(self.target_order.quantity) is not float
                or not math.isfinite(replacement.quantity)
                or not math.isfinite(self.target_order.quantity)
                or Decimal(str(replacement.quantity)) != Decimal(str(self.target_order.quantity))
                or not _is_canonical_identifier(self.target_order.broker_order_id)
                or not _is_canonical_identifier(replacement.broker_order_id)
                or self.target_order.broker_order_id == replacement.broker_order_id
                or type(self.target_order.filled_quantity) is not float
                or self.target_order.filled_quantity != 0.0
                or self.target_order.filled_avg_price is not None
                or type(replacement.filled_quantity) is not float
                or replacement.filled_quantity != 0.0
                or replacement.filled_avg_price is not None
            ):
                raise ValueError(
                    "ReplacementResult: CONFIRMED requires a protective SELL stop and an "
                    "exact matching standalone SELL MARKET replacement"
                )
        elif self.outcome is ReplacementOutcome.FILLED_INSTEAD:
            if self.target_order.status is not OrderStatus.FILLED:
                raise ValueError(
                    "ReplacementResult: FILLED_INSTEAD requires target_order.status == FILLED"
                )
            if self.replacement_order is not None:
                raise ValueError(
                    "ReplacementResult: FILLED_INSTEAD must never carry a replacement_order -- "
                    "the stale replacement never submits"
                )
        elif self.outcome is ReplacementOutcome.REJECTED_NO_CHANGE:
            if self.target_order.status is OrderStatus.FILLED:
                raise ValueError(
                    f"ReplacementResult: {self.outcome!r} must not report target_order.status "
                    "== FILLED -- that is exactly FILLED_INSTEAD"
                )
            if (
                self.replacement_order is not None
                and self.replacement_order.status is not OrderStatus.PENDING_SUBMIT
            ):
                raise ValueError(
                    f"ReplacementResult: {self.outcome!r} requires replacement_order to remain "
                    "local PENDING_SUBMIT when present"
                )
        elif self.target_order.status is OrderStatus.FILLED and self.replacement_order is None:
            raise ValueError(
                "ReplacementResult: a one-sided filled target with no replacement is "
                "FILLED_INSTEAD, not AMBIGUOUS"
            )
        return self
