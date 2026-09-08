"""Typed records and domain errors for
tradebot.execution.admission.protective_exit_handoff_store (Task 5C2:
atomic protective-exit handoff preparation).

This module owns `prepare()`/`get()`'s public shapes only — outcome
resolution and ambiguity reconciliation remain Task 5C3/5C4. The returned
replacement instruction is always the one neutral
`tradebot.execution.instruction_models.AdmittedOrderInstruction` (never a
local lookalike DTO — task-5c2-review-report.md Important 1).
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict

from tradebot.core.models import Order
from tradebot.execution.instruction_models import AdmittedOrderInstruction


class ProtectiveExitHandoffRecord(BaseModel):
    """Typed mirror of one immutable `protective_exit_handoffs` row, as of
    the moment it was PREPARED or (on an exact replay) already persisted."""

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
    canonical_ambiguity_reconciliation_json: str | None
    canonical_json: str
    content_hash: str


class ResolvedLiveTargetForExit(BaseModel):
    """One `ProtectiveExitHandoffStore.resolve_live_target_for_exit()`
    result: the still-live protective target for an `EXIT_LONG` trigger, or
    the durable handoff that already governs it.

    `existing_handoff is None` requires `target` to be an exact, freshly
    re-authenticated live target. A `PREPARED` `existing_handoff` requires
    that same still-live target. A terminal or `AMBIGUOUS` `existing_handoff`
    always has `target is None` -- a caller must never attempt a second
    replace against it."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    trigger_key: str
    protective_close_reservation_id: str
    position_episode_id: str
    strategy_id: str
    symbol: str
    target: Order | None
    existing_handoff: ProtectiveExitHandoffRecord | None


class PreparedProtectiveExitHandoff(BaseModel):
    """One successful `ProtectiveExitHandoffStore.prepare()` result: the
    durable v4 record plus the exact neutral `AdmittedOrderInstruction`
    (never a local lookalike -- task-5c2-review-report.md Important 1) a
    caller may later submit as the replacement MARKET SELL."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    record: ProtectiveExitHandoffRecord
    replacement: AdmittedOrderInstruction


class ProtectiveExitHandoffError(Exception):
    """Base class for every domain exception this module raises. Never
    raised directly."""


class ProtectiveExitHandoffValidationError(ProtectiveExitHandoffError):
    """Raised when a caller-supplied argument to `prepare()`/`get()` fails
    hardened, pre-transaction validation: a wrong runtime type, an empty
    identifier, a naive or non-UTC timestamp, or `expires_at` at or before
    `evaluated_at`."""


class ProtectiveExitHandoffNotFoundError(ProtectiveExitHandoffError):
    """Raised when `protective_close_reservation_id`, or a durable row it
    transitively depends on, names no matching row."""


class ProtectiveExitHandoffStateError(ProtectiveExitHandoffError):
    """Raised when the referenced protective close reservation, protective
    stop, OTO authorization, position episode, or local target order exists
    but is not in the exact live state this preparation requires."""


class ProtectiveExitHandoffNoLiveTargetError(ProtectiveExitHandoffStateError):
    """The one `ProtectiveExitHandoffStateError` subtype
    `resolve_live_target_for_exit` raises specifically when zero candidate
    live-protective-target graphs exist for a trigger's strategy_id/symbol
    and no existing handoff governs it -- distinct from every sibling
    `ProtectiveExitHandoffStateError` this method raises (malformed
    trigger/envelope, multiple candidates, relationship mismatches), which
    remain genuine hard failures. `AdmissionExecutionGateway._route_exit_long`
    catches only this exact subtype to check the sanctioned "the protective
    stop already filled and closed the episode before the strategy's own
    EXIT_LONG signal was even dispatched" fallback
    (`ProtectiveExitHandoffStore.find_protective_fill_closed_episode`) before
    ever treating this as a hard failure."""


class ProtectiveExitHandoffRelationshipMismatchError(ProtectiveExitHandoffError):
    """Raised when two durable rows this preparation binds together
    disagree on strategy/symbol/episode/parent/scale/quantity/price/order-
    shape identity."""


class InterveningStrategySignalCausalOrigin(BaseModel):
    """Immutable structured evidence for the exact intervening
    strategy-signal trigger relationship mismatch
    `find_protective_fill_closed_episode` raises when a strategy-signal
    trigger falls between the selected candidate closure's opening ENTER
    and the current EXIT_LONG's own decision_time. Carries only values
    already authenticated at that raise site, for later causal binding
    without parsing the exception's human-readable message."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    exit_trigger_key: str
    intervening_trigger_key: str
    position_episode_id: str
    opening_entry_trigger_key: str
    protective_close_reservation_id: str
    protective_close_order_id: str
    closure_event_at: datetime
    exit_decision_time: datetime
    reason_code: Literal["INTERVENING_STRATEGY_SIGNAL_TRIGGER"] = (
        "INTERVENING_STRATEGY_SIGNAL_TRIGGER"
    )


class ProtectiveExitHandoffInterveningStrategySignalMismatchError(
    ProtectiveExitHandoffRelationshipMismatchError
):
    """The one `ProtectiveExitHandoffRelationshipMismatchError` subtype
    raised specifically at the exact intervening strategy-signal trigger
    branch in `find_protective_fill_closed_episode`. Carries
    `causal_origin`, immutable structured evidence
    (`InterveningStrategySignalCausalOrigin`) sufficient for later causal
    binding without parsing this exception's message. Preserves the base
    class's existing human-readable message and inheritance -- every
    caller catching `ProtectiveExitHandoffRelationshipMismatchError`
    behaves identically. Every other relationship-mismatch raise site in
    this module remains the plain base type."""

    def __init__(
        self, message: str, *, causal_origin: InterveningStrategySignalCausalOrigin
    ) -> None:
        super().__init__(message)
        self.causal_origin = causal_origin


class ProtectiveExitHandoffTargetEvidenceMismatchError(ProtectiveExitHandoffError):
    """Raised when the caller-supplied handler-observed `target` Order, the
    durable local target order row, or the independently re-acquired
    broker-open target disagree with each other on any identity/economic
    field -- or when the broker-open target is missing, duplicated, or of
    the wrong runtime type."""


class ProtectiveExitHandoffIncoherentBrokerEvidenceError(ProtectiveExitHandoffError):
    """Raised when broker evidence acquisition does not stabilize (the
    bounded double-read retry never observes two consecutive identical
    reads) before any transaction opens."""


class ProtectiveExitHandoffReplayConflictError(ProtectiveExitHandoffError):
    """Raised when a retried `prepare()` call for the same underlying
    strategy-exit close reservation (or already-persisted handoff)
    disagrees with the originally persisted trigger/protective-target/
    evaluation-time/expiry/relationship evidence."""


class ProtectiveExitHandoffIntegrityError(ProtectiveExitHandoffError):
    """Raised by `get()` when a persisted `protective_exit_handoffs` row's
    `canonical_json`/`content_hash` cannot be reproduced from the row's own
    projected fields, or when a row it references (the protective stop it
    superseded) disagrees with the row's own immutable target-order
    snapshot -- never returned as if it were trustworthy data."""
