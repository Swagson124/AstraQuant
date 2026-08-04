"""Typed inputs/outputs for tradebot.execution.admission.store.

Deliberately minimal for Phase 7A: these models carry already-computed
values (quantities, prices, risk amounts) as plain scaled integers — the
*computation* of those values (sizing, exposure-limit checks, correlation
rules) is pure risk/ logic assigned to Phase 7B and is not implemented
here. What Phase 7A implements is the durable admission mechanics: given
an already-decided reservation, record it atomically, idempotently, and
recoverably.
"""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict


class ExpectedChildSpec(BaseModel):
    """Everything about an OTO stop-loss child's intended shape except its
    identity, which does not exist until Alpaca assigns it (Phase 7A
    Step 0 spike finding)."""

    model_config = ConfigDict(frozen=True)

    parent_client_order_id: str
    symbol: str
    side: str = "sell"
    max_quantity: int
    quantity_scale: int
    stop_price: int
    price_scale: int
    order_type: str  # "stop" | "stop_limit"
    time_in_force: str


class ResolvedChildEvidence(BaseModel):
    """What T2b receives once a real child has been returned by Alpaca (or
    recovered via an explicit-nested lookup after a crash)."""

    model_config = ConfigDict(frozen=True)

    child_client_order_id: str
    broker_child_order_id: str
    symbol: str
    side: str
    quantity: int
    quantity_scale: int
    stop_price: int
    price_scale: int
    order_type: str
    time_in_force: str
    status: str
    evidence: str
    """Free-text description of how this evidence was obtained (e.g. which
    API call, at what timestamp) — recorded verbatim into
    oto_children.reconciliation_evidence_json for audit."""


class T2bIngestionOutcome(StrEnum):
    """What happened when T2b tried to ingest response/recovery evidence."""

    RESOLVED = "resolved"
    """A new oto_children row was inserted — first successful ingestion."""
    ALREADY_RESOLVED_MATCHING = "already_resolved_matching"
    """A row already existed and this replay's evidence matches it exactly
    — a safe no-op, per item 3's idempotency requirement."""
    INTEGRITY_BLOCKED_ZERO_CHILDREN = "integrity_blocked_zero_children"
    INTEGRITY_BLOCKED_MULTIPLE_CHILDREN = "integrity_blocked_multiple_children"
    INTEGRITY_BLOCKED_SPEC_MISMATCH = "integrity_blocked_spec_mismatch"
    MANUAL_RESOLUTION_REQUIRED_CONFLICTING_REPLAY = "manual_resolution_required_conflicting_replay"
    """A row already existed and this replay's evidence *disagrees* with
    it (different child identity for the same expected spec) — never
    silently overwritten."""
    MANUAL_RESOLUTION_REQUIRED_CONFLICTING_PARENT_EVIDENCE = (
        "manual_resolution_required_conflicting_parent_evidence"
    )
    """16th-round independent-review remediation, Finding 3: the replayed
    child identity matches the already-resolved oto_children row exactly,
    but this replay's own parent_broker_order_id/parent_status/
    parent_filled_quantity disagrees with what the original resolution
    persisted on the parent orders row — never silently accepted as a
    matching replay; zero writes are made and the already-resolved state
    is preserved untouched."""


class T2bResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    outcome: T2bIngestionOutcome
    detail: str


class PartialFillCancellationOutcome(StrEnum):
    """Every observation-branch a cancellation of an OTO parent with
    filled_quantity > 0 can land in (architecture review, this
    implementation round). Only PARENT_CANCELED_CHILD_CANCELED (whether by
    observed cascade or by an explicit child-cancel) is safe to proceed
    past — every other outcome holds CANCELLATION_PENDING."""

    PARENT_CANCELED_CHILD_CANCELED = "parent_canceled_child_canceled"
    PARENT_CANCELED_CHILD_STILL_HELD = "parent_canceled_child_still_held"
    PARENT_CANCELED_CHILD_ACTIVE = "parent_canceled_child_active"
    PARENT_CANCELED_CHILD_MISSING = "parent_canceled_child_missing"
    PARENT_CHILD_STATUS_INCONSISTENT = "parent_child_status_inconsistent"
    AMBIGUOUS_BROKER_RESPONSE = "ambiguous_broker_response"


SAFE_TO_PROCEED_OUTCOMES = frozenset(
    {PartialFillCancellationOutcome.PARENT_CANCELED_CHILD_CANCELED}
)
"""Only this outcome authorizes releasing reservation quantity, converting
a contingent authorization, or installing fallback protection."""
