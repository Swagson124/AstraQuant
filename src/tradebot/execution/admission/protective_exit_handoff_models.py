"""Typed inputs/outputs and domain exceptions for
tradebot.execution.admission.protective_exit_handoff_store.

Task 5C2 — atomic protective-exit handoff preparation. Frozen, extra="forbid"
records mirroring `phase8_execution_schema`'s `protective_exit_handoffs` v4
schema (the sole enforcement authority for the row shape these records
mirror) and `AdmittedOrderInstruction`'s own frozen convention
(`tradebot.backtest.models`). No custom cross-field validators here beyond
what Pydantic's own field types already enforce — mirroring
`phase7b_close_reservation_models.py`'s own documented convention that
schema/trigger-enforced invariants are never parallel-reimplemented in
Python.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.core.models import OrderSide, OrderType, TimeInForce


class ProtectiveExitHandoffRecord(BaseModel):
    """Typed mirror of one `protective_exit_handoffs` row, reconstructed
    from durable, authenticated rows — never from caller-supplied objects.
    `parent_entry_reservation_id` is the `entry_reservations` row's own
    primary key (looked up via the persisted `parent_entry_client_order_id`
    column, which is what the v4 schema itself stores), not a client order
    id. `canonical_reconciliation_json` mirrors the persisted `reconciliation_
    json` column — `None` for every `PREPARED` row this packet ever
    produces; outcome resolution is Task 5C3/5C4, out of this packet's
    scope."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    handoff_id: str
    strategy_exit_close_reservation_id: str
    superseded_close_reservation_id: str
    protective_stop_id: str
    position_episode_id: str
    parent_entry_reservation_id: str
    strategy_id: str
    symbol: str
    quantity_scale: int
    price_scale: int
    replacement_quantity_scaled: int
    target_client_order_id: str
    target_broker_order_id: str
    replacement_client_order_id: str
    target_order_type: str
    target_time_in_force: str
    target_stop_price_scaled: int
    target_limit_price_scaled: int | None
    state: str
    prepared_at: datetime
    resolved_at: datetime | None
    ambiguity_reconciled_at: datetime | None
    canonical_reconciliation_json: str | None
    canonical_json: str
    content_hash: str


class ReplacementOrderInstruction(BaseModel):
    """`execution/admission` may never import `tradebot.backtest`
    (`tests/test_architecture_boundaries.py::
    test_execution_admission_and_risk_never_import_backtest` — the reverse
    dependency direction Phase 8 Task 4's `SimulatedExecutionHandler`
    purity design depends on), so this is a field-for-field local
    equivalent of `tradebot.backtest.models.AdmittedOrderInstruction`
    rather than a reuse of that class. A later, non-`execution/admission`
    integration layer (Task 5C3+, out of this packet's scope) constructs
    the real `AdmittedOrderInstruction` from this instruction's own fields
    before ever handing it to `ExecutionHandler.submit()`."""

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
    mirrors `AdmittedOrderInstruction.source_bar_end`'s own contract
    exactly."""

    @model_validator(mode="after")
    def _validate(self) -> ReplacementOrderInstruction:
        if not self.instruction_id.strip():
            raise ValueError("ReplacementOrderInstruction.instruction_id must not be empty")
        if self.parent_instruction_id is not None and not self.parent_instruction_id.strip():
            raise ValueError(
                "ReplacementOrderInstruction.parent_instruction_id must not be empty when "
                "provided"
            )
        if not self.strategy_id.strip():
            raise ValueError("ReplacementOrderInstruction.strategy_id must not be empty")
        if not self.symbol.strip():
            raise ValueError("ReplacementOrderInstruction.symbol must not be empty")
        if not math.isfinite(self.quantity) or self.quantity <= 0:
            raise ValueError(
                f"ReplacementOrderInstruction.quantity must be positive and finite, got "
                f"{self.quantity!r}"
            )
        if self.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) and self.limit_price is None:
            raise ValueError(
                "ReplacementOrderInstruction.limit_price is required for order_type="
                f"{self.order_type}"
            )
        if self.order_type in (OrderType.STOP, OrderType.STOP_LIMIT) and self.stop_price is None:
            raise ValueError(
                "ReplacementOrderInstruction.stop_price is required for order_type="
                f"{self.order_type}"
            )
        for label, value in (
            ("limit_price", self.limit_price),
            ("stop_price", self.stop_price),
        ):
            if value is not None and (not math.isfinite(value) or value <= 0):
                raise ValueError(
                    f"ReplacementOrderInstruction.{label} must be positive and finite, got "
                    f"{value!r}"
                )
        if self.source_bar_end.tzinfo is None or self.source_bar_end.utcoffset() != timedelta(0):
            raise ValueError(
                "ReplacementOrderInstruction.source_bar_end must be timezone-aware UTC, got "
                f"{self.source_bar_end!r}"
            )
        return self


class PreparedProtectiveExitHandoff(BaseModel):
    """The complete return value of `ProtectiveExitHandoffStore.prepare()`:
    the durable `protective_exit_handoffs` record plus the
    `ReplacementOrderInstruction` reconstructed from the real local
    `pending_submit` MARKET SELL replacement order it names."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    record: ProtectiveExitHandoffRecord
    replacement: ReplacementOrderInstruction


class ProtectiveExitHandoffError(Exception):
    """Base class for every domain exception this module raises. Never
    raised directly."""


class ProtectiveExitHandoffValidationError(ProtectiveExitHandoffError, ValueError):
    """Raised for a malformed caller input — a wrong runtime type, a naive
    or non-UTC `evaluated_at`/`expires_at`, or `evaluated_at >= expires_at`
    — always before any broker acquisition or mutation. Also a `ValueError`
    so ordinary `pytest.raises(ValueError)` callers keep working."""


class ProtectiveExitHandoffIncoherentBrokerEvidenceError(ProtectiveExitHandoffError):
    """Raised when `BrokerEvidenceAdapter.acquire()` returns
    `BrokerOnlyEvidence.is_coherent=False` — mirrors `phase7b_close_
    reservation_models.IncoherentBrokerEvidenceError` exactly: refused
    immediately after acquisition, strictly before any transaction opens."""


class ProtectiveExitHandoffSchemaAuthorityError(ProtectiveExitHandoffError):
    """Raised when `phase8_execution_schema.verify_v4_schema_authority`
    (or its full v1-v4/Phase 7B/7D/7E predecessor chain) reports drift —
    verified before any row change, inside the same open transaction."""


class ProtectiveExitHandoffNotFoundError(ProtectiveExitHandoffError):
    """Raised when a required durable row (the protective close reservation,
    its position episode, its parent entry reservation/order, its OTO
    authorization/child, its protective stop, or its target order) does not
    exist."""


class ProtectiveExitHandoffStateError(ProtectiveExitHandoffError):
    """Raised when a required durable row exists but is in a state this
    operation cannot act on: the protective close reservation is not
    `SUBMITTED`, the protective stop is not `ACTIVE`, the position episode
    is not `OPEN`, the OTO authorization is not `CONVERTED`, the target
    order is not broker-`submitted`/zero-fill, the envelope's action is not
    `exit_long`, the protective close reservation has expired, or a
    conflicting `PREPARED`/`AMBIGUOUS` handoff already owns the same
    superseded close reservation or position episode."""


class ProtectiveExitHandoffRelationshipMismatchError(ProtectiveExitHandoffError):
    """Raised when two authenticated durable rows that must mutually agree
    — episode/parent/strategy/symbol/quantity_scale/price_scale/quantity/
    stop price/limit price/order type/time-in-force/target identity/target
    fill state — disagree with each other."""


class ProtectiveExitHandoffTargetEvidenceMismatchError(ProtectiveExitHandoffError):
    """Raised when the caller-supplied, handler-observed `target: Order`
    disagrees with the authenticated durable `orders` row it is supposed to
    describe, or with the independently stabilized broker-open evidence for
    the same `broker_order_id` — the caller-supplied `target` is evidence to
    authenticate, never an authority to invent economics from."""


class ProtectiveExitHandoffReplayConflictError(ProtectiveExitHandoffError):
    """Raised when an existing `protective_exit_handoffs` row is found for
    the deterministic `handoff_id` this call would otherwise mint, and the
    freshly recomputed canonical content disagrees with what that row
    already persists — a genuine conflicting retry, never silently adopted
    as though it were the same request. Zero DML is issued once this
    disagreement is detected."""


class ProtectiveExitHandoffIntegrityError(ProtectiveExitHandoffError):
    """Raised when a row this module just wrote inside the current
    transaction cannot be read back by its own primary key, or a database
    trigger rejects a write despite every precondition this module checks
    having passed — under correct semantics neither should happen; this
    exists so either failure surfaces as a typed exception instead of a raw
    `sqlite3.IntegrityError`."""
