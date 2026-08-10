"""Neutral, handler-facing replacement-outcome records for Phase 8 Task 5C's
protective-stop to strategy-exit handoff.

`ReplacementOutcome`/`ReplacementResult` live under `tradebot.execution` --
never under `tradebot.backtest` or `tradebot.execution.admission` -- because
every concrete `ExecutionHandler` implementation (simulated, paper, live)
reports through this exact same frozen shape; only the durable
`ProtectiveExitHandoffStore` (Phase 8 execution-schema v4, out of this
module's scope) maps a `ReplacementResult` onto its own persisted handoff
state machine.

`AmbiguityReconciliationResult` (Task 5C4A) is the neutral, handler-facing
record of *reconciling* an already-observed `AMBIGUOUS` outcome -- never a
fresh `replace_protection(...)` observation. Because a handoff only ever
reaches `AMBIGUOUS` after a genuine, broker-acknowledged replacement order
was observed (see `ReplacementOutcome`'s own docstring), reconciliation can
never itself be ambiguous again, and the replacement order is always
present -- never optional -- and always carries its own canonical broker
identity, distinct from the target's.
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


_AMBIGUITY_RECONCILIATION_OUTCOMES: frozenset[ReplacementOutcome] = frozenset(
    {
        ReplacementOutcome.CONFIRMED,
        ReplacementOutcome.REJECTED_NO_CHANGE,
        ReplacementOutcome.FILLED_INSTEAD,
    }
)

_AMBIGUITY_RECONCILIATION_TERMINAL_REPLACEMENT_STATUSES: frozenset[OrderStatus] = frozenset(
    {OrderStatus.CANCELED, OrderStatus.REJECTED, OrderStatus.EXPIRED}
)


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


def _is_zero_fill(order: Order) -> bool:
    return (
        type(order.filled_quantity) is float
        and order.filled_quantity == 0.0
        and order.filled_avg_price is None
    )


def _is_protective_sell_stop(order: Order) -> bool:
    return (
        _is_canonical_identifier(order.client_order_id)
        and _is_canonical_identifier(order.symbol)
        and _is_canonical_identifier(order.broker_order_id)
        and order.side is OrderSide.SELL
        and order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT)
        and type(order.quantity) is float
        and math.isfinite(order.quantity)
        and order.quantity > 0.0
    )


def _is_matching_sell_market_replacement(target_order: Order, replacement_order: Order) -> bool:
    """Whether `replacement_order` is an exact, standalone SELL MARKET order
    matching `target_order`'s own symbol/time-in-force/quantity and carrying
    its own canonical broker identity, distinct from the target's -- the
    shape every genuine protective-stop replacement must have, regardless of
    which outcome it settles into."""
    return (
        target_order.side is OrderSide.SELL
        and target_order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT)
        and replacement_order.side is OrderSide.SELL
        and replacement_order.order_type is OrderType.MARKET
        and replacement_order.limit_price is None
        and replacement_order.stop_price is None
        and _is_canonical_identifier(replacement_order.client_order_id)
        and _is_canonical_identifier(replacement_order.symbol)
        and replacement_order.symbol == target_order.symbol
        and replacement_order.time_in_force is target_order.time_in_force
        and type(replacement_order.quantity) is float
        and type(target_order.quantity) is float
        and math.isfinite(replacement_order.quantity)
        and math.isfinite(target_order.quantity)
        and Decimal(str(replacement_order.quantity)) == Decimal(str(target_order.quantity))
        and _is_canonical_identifier(target_order.broker_order_id)
        and _is_canonical_identifier(replacement_order.broker_order_id)
        and target_order.broker_order_id != replacement_order.broker_order_id
        and replacement_order.client_order_id != target_order.client_order_id
    )


def _require_canonical_order(prefix: str, name: str, order: Order) -> None:
    canonical = Order.model_validate(order.model_dump(warnings=False))
    if canonical != order:
        raise ValueError(f"{prefix}: {name} is not canonical")


def _validate_order_evidence(prefix: str, name: str, order: Order, observed_at: datetime) -> None:
    """Shared, outcome-agnostic hardening for one observed `Order` nested
    inside a replacement/reconciliation record: exact field storage types
    (never a coercible string standing in for a `datetime`/enum -- the
    `model_copy`/`model_construct` bypass this module's hostile tests
    exercise), UTC/ordering discipline against `observed_at`, finite
    positive prices, and a coherent fill lifecycle for the order's own
    reported `status`."""
    if not _has_exact_order_field_types(order):
        raise ValueError(f"{prefix}: {name} contains non-exact field storage types")
    if order.submitted_at is not None:
        _require_utc(f"{prefix}.{name}.submitted_at", order.submitted_at)
        if order.submitted_at > observed_at:
            raise ValueError(f"{prefix}: {name}.submitted_at follows observed_at")
    if order.updated_at is not None:
        _require_utc(f"{prefix}.{name}.updated_at", order.updated_at)
        if order.updated_at > observed_at:
            raise ValueError(f"{prefix}: {name}.updated_at follows observed_at")
    if (
        order.submitted_at is not None
        and order.updated_at is not None
        and order.updated_at < order.submitted_at
    ):
        raise ValueError(f"{prefix}: {name}.updated_at precedes submitted_at")
    for price_name, price in (
        ("limit_price", order.limit_price),
        ("stop_price", order.stop_price),
    ):
        if price is not None and (not math.isfinite(price) or price <= 0.0):
            raise ValueError(f"{prefix}: {name}.{price_name} must be finite and positive")
    if not _has_coherent_fill_lifecycle(order):
        raise ValueError(f"{prefix}: {name} has incoherent fill lifecycle evidence")


def _require_evidence_matches_orders(
    prefix: str,
    evidence: ReplacementReconciliationEvidence,
    target_order: Order,
    replacement_order: Order | None,
) -> None:
    if (
        evidence.target_client_order_id != target_order.client_order_id
        or evidence.target_status is not target_order.status
    ):
        raise ValueError(f"{prefix}: reconciliation evidence disagrees with target order")
    if replacement_order is None:
        if evidence.replacement_client_order_id is not None:
            raise ValueError(f"{prefix}: reconciliation evidence names an absent replacement order")
    elif (
        evidence.replacement_client_order_id != replacement_order.client_order_id
        or evidence.replacement_status is not replacement_order.status
    ):
        raise ValueError(f"{prefix}: reconciliation evidence disagrees with replacement order")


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
        prefix = "ReplacementResult"
        _require_utc(f"{prefix}.observed_at", self.observed_at)
        if type(self.target_order) is not Order or (
            self.replacement_order is not None and type(self.replacement_order) is not Order
        ):
            raise ValueError(f"{prefix}: nested orders must be exact Order records")
        _require_canonical_order(prefix, "target_order", self.target_order)
        if self.replacement_order is not None:
            _require_canonical_order(prefix, "replacement_order", self.replacement_order)
        for name, order in (
            ("target_order", self.target_order),
            ("replacement_order", self.replacement_order),
        ):
            if order is None:
                continue
            _validate_order_evidence(prefix, name, order, self.observed_at)
        if not _is_protective_sell_stop(self.target_order):
            raise ValueError(
                f"{prefix}: target_order must be exact broker-identified protective "
                "SELL stop evidence"
            )
        _require_evidence_matches_orders(
            prefix, self.reconciliation_evidence, self.target_order, self.replacement_order
        )

        if self.outcome is ReplacementOutcome.CONFIRMED:
            if self.target_order.status is not OrderStatus.CANCELED:
                raise ValueError(f"{prefix}: CONFIRMED requires target_order.status == CANCELED")
            if self.replacement_order is None:
                raise ValueError(f"{prefix}: CONFIRMED requires a replacement_order")
            if self.replacement_order.status is not OrderStatus.SUBMITTED:
                raise ValueError(
                    f"{prefix}: CONFIRMED requires replacement_order.status == SUBMITTED"
                )
            if (
                not _is_matching_sell_market_replacement(self.target_order, self.replacement_order)
                or not _is_zero_fill(self.target_order)
                or not _is_zero_fill(self.replacement_order)
            ):
                raise ValueError(
                    f"{prefix}: CONFIRMED requires a protective SELL stop and an "
                    "exact matching standalone SELL MARKET replacement"
                )
        elif self.outcome is ReplacementOutcome.FILLED_INSTEAD:
            if self.target_order.status is not OrderStatus.FILLED:
                raise ValueError(f"{prefix}: FILLED_INSTEAD requires target_order.status == FILLED")
            if self.replacement_order is not None:
                raise ValueError(
                    f"{prefix}: FILLED_INSTEAD must never carry a replacement_order -- "
                    "the stale replacement never submits"
                )
        elif self.outcome is ReplacementOutcome.REJECTED_NO_CHANGE:
            if self.target_order.status is OrderStatus.FILLED:
                raise ValueError(
                    f"{prefix}: {self.outcome!r} must not report target_order.status "
                    "== FILLED -- that is exactly FILLED_INSTEAD"
                )
            if (
                self.replacement_order is not None
                and self.replacement_order.status is not OrderStatus.PENDING_SUBMIT
            ):
                raise ValueError(
                    f"{prefix}: {self.outcome!r} requires replacement_order to remain "
                    "local PENDING_SUBMIT when present"
                )
        elif self.target_order.status is OrderStatus.FILLED and self.replacement_order is None:
            raise ValueError(
                f"{prefix}: a one-sided filled target with no replacement is "
                "FILLED_INSTEAD, not AMBIGUOUS"
            )
        return self


class AmbiguityReconciliationResult(BaseModel):
    """The frozen, neutral result of *reconciling* an already-observed
    `AMBIGUOUS` `ReplacementResult` -- never a fresh `replace_protection(
    ...)` observation, and never itself `AMBIGUOUS` again (a genuine,
    broker-acknowledged replacement was already observed to reach
    `AMBIGUOUS` in the first place, so reconciliation only ever settles what
    became of it).

    `replacement_order` is therefore always present -- never optional, as it
    is on `ReplacementResult` -- and, together with `target_order`, is
    hardened by the same nested-`Order` canonicalization/exact-type/finite-
    fill machinery `ReplacementResult` uses. `outcome` is restricted to
    `CONFIRMED` (`target_order` `CANCELED` zero-fill; `replacement_order`
    `SUBMITTED` zero-fill -- the replacement genuinely took over),
    `REJECTED_NO_CHANGE` (`target_order` still `SUBMITTED` zero-fill;
    `replacement_order` reached a zero-fill terminal `CANCELED`/`REJECTED`/
    `EXPIRED` -- the replacement never took over), or `FILLED_INSTEAD`
    (`target_order` `FILLED` with a full, coherent fill; `replacement_order`
    reached a zero-fill terminal `CANCELED`/`REJECTED`/`EXPIRED` -- the
    original target filled first). In every outcome, `replacement_order`
    remains the exact matching standalone SELL MARKET order
    `ReplacementResult.CONFIRMED` requires, with its own canonical broker
    identity distinct from the target's.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    outcome: ReplacementOutcome
    target_order: Order
    replacement_order: Order
    observed_at: datetime
    reconciliation_evidence: ReplacementReconciliationEvidence

    @model_validator(mode="after")
    def _validate(self) -> AmbiguityReconciliationResult:
        prefix = "AmbiguityReconciliationResult"
        _require_utc(f"{prefix}.observed_at", self.observed_at)
        if self.outcome not in _AMBIGUITY_RECONCILIATION_OUTCOMES:
            raise ValueError(
                f"{prefix}: outcome must be one of CONFIRMED, REJECTED_NO_CHANGE, or "
                "FILLED_INSTEAD -- an ambiguous handoff can never reconcile to ambiguous again"
            )
        if type(self.target_order) is not Order or type(self.replacement_order) is not Order:
            raise ValueError(
                f"{prefix}: target_order and replacement_order must be exact Order records"
            )
        _require_canonical_order(prefix, "target_order", self.target_order)
        _require_canonical_order(prefix, "replacement_order", self.replacement_order)
        _validate_order_evidence(prefix, "target_order", self.target_order, self.observed_at)
        _validate_order_evidence(
            prefix, "replacement_order", self.replacement_order, self.observed_at
        )
        if not _is_protective_sell_stop(self.target_order):
            raise ValueError(
                f"{prefix}: target_order must be exact broker-identified protective "
                "SELL stop evidence"
            )
        _require_evidence_matches_orders(
            prefix, self.reconciliation_evidence, self.target_order, self.replacement_order
        )
        if self.reconciliation_evidence.replacement_client_order_id is None:
            raise ValueError(
                f"{prefix}: reconciliation evidence must name the required replacement order"
            )
        if not _is_matching_sell_market_replacement(self.target_order, self.replacement_order):
            raise ValueError(
                f"{prefix}: replacement_order must be an exact matching standalone SELL "
                "MARKET order distinct from target_order"
            )

        if self.outcome is ReplacementOutcome.CONFIRMED:
            if self.target_order.status is not OrderStatus.CANCELED or not _is_zero_fill(
                self.target_order
            ):
                raise ValueError(f"{prefix}: CONFIRMED requires a zero-fill canceled target_order")
            if self.replacement_order.status is not OrderStatus.SUBMITTED or not _is_zero_fill(
                self.replacement_order
            ):
                raise ValueError(
                    f"{prefix}: CONFIRMED requires a zero-fill submitted replacement_order"
                )
        elif self.outcome is ReplacementOutcome.REJECTED_NO_CHANGE:
            if self.target_order.status is not OrderStatus.SUBMITTED or not _is_zero_fill(
                self.target_order
            ):
                raise ValueError(
                    f"{prefix}: REJECTED_NO_CHANGE requires a zero-fill still-submitted "
                    "target_order"
                )
            if (
                self.replacement_order.status
                not in _AMBIGUITY_RECONCILIATION_TERMINAL_REPLACEMENT_STATUSES
                or not _is_zero_fill(self.replacement_order)
            ):
                raise ValueError(
                    f"{prefix}: REJECTED_NO_CHANGE requires a zero-fill terminal "
                    "(CANCELED, REJECTED, or EXPIRED) replacement_order"
                )
        else:
            if self.target_order.status is not OrderStatus.FILLED:
                raise ValueError(f"{prefix}: FILLED_INSTEAD requires a filled target_order")
            if (
                self.replacement_order.status
                not in _AMBIGUITY_RECONCILIATION_TERMINAL_REPLACEMENT_STATUSES
                or not _is_zero_fill(self.replacement_order)
            ):
                raise ValueError(
                    f"{prefix}: FILLED_INSTEAD requires a zero-fill terminal "
                    "(CANCELED, REJECTED, or EXPIRED) replacement_order"
                )
        return self


def _require_exact_type(name: str, value: object, expected: type) -> None:
    if type(value) is not expected:
        raise ValueError(f"{name} must be an exact {expected.__name__}, got {type(value).__name__}")


def _reconstruct_exact_order(prefix: str, name: str, order: object) -> Order:
    """Authenticates one nested `Order`'s own exact runtime field types --
    never trusting a `model_copy`/`model_construct` bypass that preserves
    `type(order) is Order` while smuggling a coercible/subclassed field
    value past this module's own validators (task-5c4-high-review.md
    Important 2) -- then reconstructs a fresh, fully-revalidated instance."""
    _require_exact_type(f"{prefix}.{name}", order, Order)
    if not _has_exact_order_field_types(order):
        raise ValueError(f"{prefix}: {name} contains non-exact field storage types")
    return Order.model_validate(order.model_dump(warnings=False))


def _reconstruct_exact_evidence(prefix: str, evidence: object) -> ReplacementReconciliationEvidence:
    _require_exact_type(
        f"{prefix}.reconciliation_evidence", evidence, ReplacementReconciliationEvidence
    )
    _require_exact_type(f"{prefix}.reconciliation_evidence.reason", evidence.reason, str)
    _require_exact_type(
        f"{prefix}.reconciliation_evidence.target_client_order_id",
        evidence.target_client_order_id,
        str,
    )
    _require_exact_type(
        f"{prefix}.reconciliation_evidence.target_status", evidence.target_status, OrderStatus
    )
    if evidence.replacement_client_order_id is not None:
        _require_exact_type(
            f"{prefix}.reconciliation_evidence.replacement_client_order_id",
            evidence.replacement_client_order_id,
            str,
        )
    if evidence.replacement_status is not None:
        _require_exact_type(
            f"{prefix}.reconciliation_evidence.replacement_status",
            evidence.replacement_status,
            OrderStatus,
        )
    return ReplacementReconciliationEvidence(
        reason=evidence.reason,
        target_client_order_id=evidence.target_client_order_id,
        target_status=evidence.target_status,
        replacement_client_order_id=evidence.replacement_client_order_id,
        replacement_status=evidence.replacement_status,
    )


def reconstruct_exact_replacement_result(value: ReplacementResult) -> ReplacementResult:
    """Strict bottom-up reconstruction defeating a `model_copy`/
    `model_construct` bypass of `ReplacementResult`'s own validators
    (task-5c4-high-review.md Important 2): every nested field's exact
    runtime type is authenticated -- never relying on `StrEnum` value
    equality or Pydantic's own permissive revalidation, both of which a
    plain `str` outcome or a `datetime` subclass would otherwise survive --
    before any coercion-capable constructor call. Callers must use the
    returned canonical instance, never the untrusted `value` itself."""
    prefix = "ReplacementResult"
    _require_exact_type(prefix, value, ReplacementResult)
    _require_exact_type(f"{prefix}.outcome", value.outcome, ReplacementOutcome)
    _require_exact_type(f"{prefix}.observed_at", value.observed_at, datetime)
    target_order = _reconstruct_exact_order(prefix, "target_order", value.target_order)
    replacement_order = (
        None
        if value.replacement_order is None
        else _reconstruct_exact_order(prefix, "replacement_order", value.replacement_order)
    )
    evidence = _reconstruct_exact_evidence(prefix, value.reconciliation_evidence)
    return ReplacementResult(
        outcome=value.outcome,
        target_order=target_order,
        replacement_order=replacement_order,
        observed_at=value.observed_at,
        reconciliation_evidence=evidence,
    )


def reconstruct_exact_ambiguity_reconciliation_result(
    value: AmbiguityReconciliationResult,
) -> AmbiguityReconciliationResult:
    """Strict bottom-up reconstruction defeating a `model_copy`/
    `model_construct` bypass of `AmbiguityReconciliationResult`'s own
    validators (task-5c4-high-review.md Important 2) -- the same hardening
    as `reconstruct_exact_replacement_result`, applied to the required
    (never optional) `replacement_order`. Callers must use the returned
    canonical instance, never the untrusted `value` itself."""
    prefix = "AmbiguityReconciliationResult"
    _require_exact_type(prefix, value, AmbiguityReconciliationResult)
    _require_exact_type(f"{prefix}.outcome", value.outcome, ReplacementOutcome)
    _require_exact_type(f"{prefix}.observed_at", value.observed_at, datetime)
    target_order = _reconstruct_exact_order(prefix, "target_order", value.target_order)
    replacement_order = _reconstruct_exact_order(
        prefix, "replacement_order", value.replacement_order
    )
    evidence = _reconstruct_exact_evidence(prefix, value.reconciliation_evidence)
    return AmbiguityReconciliationResult(
        outcome=value.outcome,
        target_order=target_order,
        replacement_order=replacement_order,
        observed_at=value.observed_at,
        reconciliation_evidence=evidence,
    )
