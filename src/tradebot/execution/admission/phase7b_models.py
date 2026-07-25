"""Typed inputs/outputs for tradebot.execution.admission.phase7b_attempt_store.

Plain typed containers only, mirroring Phase 7A's execution/admission/
models.py convention — no custom cross-field validators here. Phase 7B's
architecture is explicit that invariants "are enforced by the database
itself, not by application code discipline" (PHASE_7B_ARCHITECTURE.md); a
parallel Python-side validation layer would risk drifting from the
approved CHECK constraints and triggers rather than reinforcing them.
Field types below mirror risk_evaluation_attempts/risk_evaluation_evidence
exactly (see phase7b_schema.NEW_TABLE_DDL) — in particular every timestamp
is an integer count of microseconds since the Unix epoch, not an ISO
string, unlike Phase 7A's orders/risk_decisions tables.
"""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict


class AttemptState(StrEnum):
    CLAIMED = "CLAIMED"
    EXTERNAL_EVIDENCE_COMPLETE = "EXTERNAL_EVIDENCE_COMPLETE"
    COMMITTED = "COMMITTED"
    FAILED = "FAILED"
    ABANDONED = "ABANDONED"


class AcquisitionResult(StrEnum):
    SUCCESS = "SUCCESS"
    BROKER_TIMEOUT = "BROKER_TIMEOUT"
    BROKER_ERROR = "BROKER_ERROR"
    MARKET_DATA_TIMEOUT = "MARKET_DATA_TIMEOUT"
    MARKET_DATA_ERROR = "MARKET_DATA_ERROR"
    MARKET_CONTEXT_UNAVAILABLE = "MARKET_CONTEXT_UNAVAILABLE"
    INCOHERENT_BROKER_EVIDENCE = "INCOHERENT_BROKER_EVIDENCE"
    STALE_EVIDENCE = "STALE_EVIDENCE"
    POLICY_FEATURE_INCOMPATIBLE = "POLICY_FEATURE_INCOMPATIBLE"
    MARKET_DATA_INVALID = "MARKET_DATA_INVALID"
    MARKET_CONTEXT_INTEGRITY_ERROR = "MARKET_CONTEXT_INTEGRITY_ERROR"


class AttemptOutcome(StrEnum):
    ADMITTED = "ADMITTED"
    FINAL_POLICY_REJECTED = "FINAL_POLICY_REJECTED"
    FINAL_IGNORED = "FINAL_IGNORED"
    FINAL_EXECUTED = "FINAL_EXECUTED"
    INTEGRITY_BLOCKED = "INTEGRITY_BLOCKED"
    DEFERRED_RETRYABLE = "DEFERRED_RETRYABLE"
    MANUAL_RESOLUTION_REQUIRED = "MANUAL_RESOLUTION_REQUIRED"


class AttemptRecord(BaseModel):
    """Typed mirror of one risk_evaluation_attempts row."""

    model_config = ConfigDict(frozen=True)

    attempt_id: str
    trigger_key: str
    attempt_number: int
    ownership_token: str
    state: AttemptState
    acquisition_result: AcquisitionResult | None
    claimed_at: int
    lease_expires_at: int
    finalized_at: int | None
    outcome: AttemptOutcome | None
    failure_reason: str | None
    counts_toward_evidence_limit: int
    observed_terminal_evaluation_id: str | None
    provenance_verified: int | None
    finalization_detail_json: str | None


class EvidenceRecord(BaseModel):
    """Typed mirror of one risk_evaluation_evidence row."""

    model_config = ConfigDict(frozen=True)

    attempt_id: str
    evidence_schema_version: int
    acquisition_result: AcquisitionResult
    broker_evidence_json: str | None
    market_context_json: str | None
    nested_order_evidence_json: str | None
    protection_request_plan_json: str | None
    protection_request_plan_hash: str | None
    error_detail_json: str | None
    retrieval_started_at: int
    retrieval_completed_at: int
    external_evidence_hash: str
    policy_hash: str
    evidence_completed_at: int


class AcquisitionEvidenceInput(BaseModel):
    """What a caller supplies to record T1's acquisition evidence.
    `evidence_completed_at` is deliberately absent — the repository stamps
    it at the moment the row is durably written, since that is what the
    column represents (see phase7b_schema's CHECK: retrieval_started_at <=
    retrieval_completed_at <= evidence_completed_at)."""

    model_config = ConfigDict(frozen=True)

    acquisition_result: AcquisitionResult
    evidence_schema_version: int = 1
    broker_evidence_json: str | None = None
    market_context_json: str | None = None
    nested_order_evidence_json: str | None = None
    protection_request_plan_json: str | None = None
    protection_request_plan_hash: str | None = None
    error_detail_json: str | None = None
    retrieval_started_at: int
    retrieval_completed_at: int
    external_evidence_hash: str
    policy_hash: str


class Phase7BAttemptError(Exception):
    """Base class for every domain exception this module raises. Never
    raised directly."""


class AttemptNotFoundError(Phase7BAttemptError):
    """Raised when an operation references an attempt_id that does not
    exist — distinct from a state/ownership conflict on an attempt that
    does exist."""


class AttemptBlockedByHoldError(Phase7BAttemptError):
    """Raised when claiming an attempt is rejected because an ACTIVE
    trigger_integrity_holds row exists for the trigger_key
    (trg_attempt_insert_blocked_by_hold)."""


class AttemptOwnershipMismatchError(Phase7BAttemptError):
    """Raised when a claim is attempted for a trigger_key that already has
    an active (CLAIMED or EXTERNAL_EVIDENCE_COMPLETE) attempt owned by a
    different ownership_token — a real conflict, not a safe idempotent
    replay."""


class InvalidAttemptTransitionError(Phase7BAttemptError):
    """Raised when a caller requests a state transition that is not on the
    approved forward-only lifecycle (PHASE_7B_ARCHITECTURE.md, "T0-T3
    attempt lifecycle"), including EXTERNAL_EVIDENCE_COMPLETE -> ABANDONED:
    that transition is described as valid by the architecture doc's prose
    and permitted by trg_attempt_state_transition's own WHEN clause, but is
    schema-unreachable in practice — risk_evaluation_attempts' shape CHECK
    requires an ABANDONED row to have acquisition_result IS NULL, while
    trg_acquisition_result_immutable forbids ever clearing an
    already-set acquisition_result. Flagged for Cowork/a future slice; not
    resolved here, since Slice 1's schema and triggers are immutable in
    Slice 2."""


class EvidenceConflictError(Phase7BAttemptError):
    """Raised when recording acquisition evidence for an attempt that
    already has an EXTERNAL_EVIDENCE_COMPLETE evidence record whose
    acquisition_result or external_evidence_hash disagrees with this
    call's — never silently overwritten."""


class FinalizationConflictError(Phase7BAttemptError):
    """Raised when a commit/fail/abandon call targets an attempt already
    finalized (COMMITTED/FAILED/ABANDONED) with different outcome/
    failure_reason/finalization_detail_json than what is already durably
    recorded — never silently overwritten. A replay with identical values
    is a safe idempotent no-op instead."""


class AttemptPersistenceInvariantError(Phase7BAttemptError):
    """Raised when a row this module just wrote inside the current
    transaction cannot be read back by its own primary key. Under correct
    SQLite semantics this never happens (a write is visible to later reads
    within the same connection/transaction) — this exists so that
    violation fails loudly with a typed exception instead of silently
    propagating None where an AttemptRecord/EvidenceRecord is expected, and
    so it is never a bare `assert` a `python -O` run could strip."""
