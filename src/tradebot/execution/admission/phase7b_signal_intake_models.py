"""Typed inputs/outputs and domain exceptions for
tradebot.execution.admission.phase7b_signal_intake_store.

Phase 7B Slice 4 — Strategy Signal Intake and Evidence Capture (PROJECT.md
§16). Plain typed containers only, mirroring phase7b_entry_reservation_models.
py's convention: no custom cross-field validators here beyond what pydantic
gives for free.

Unlike Slice 1-3's schema (CHECK constraints and triggers, "enforced by the
database itself, not by application code discipline" per
PHASE_7B_ARCHITECTURE.md), this slice adds no new CHECK constraint or trigger
of its own. Its replay-conflict invariants — payload/policy content equality,
trigger shape agreement — are enforced by explicit comparison in
phase7b_signal_intake_store.py's application code, not by the database. Only
structural invariants (trigger_key/policy_hash uniqueness, the
trigger_signal_envelopes → triggers foreign key, canonical_policy_json's
json_valid CHECK) are database-enforced here.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, field_validator

from tradebot.core.config import RiskConfig
from tradebot.core.models import SignalAction
from tradebot.core.timeframe import Timeframe
from tradebot.risk.policy_authority import require_supported_evaluator_version


class RiskPolicySnapshotInput(BaseModel):
    """The caller-supplied risk policy content to be content-addressed and
    persisted (or re-verified on replay) alongside a signal's evidence.
    RiskConfig is reused directly, not duplicated into a new DTO — the
    snapshot is authoritative only over RiskConfig's modeled fields.
    evaluator_version must be exactly risk.policy_authority.
    SUPPORTED_RISK_EVALUATOR_VERSION (Phase 7B Slice 8). The store repeats
    evaluator and RiskConfig validation at its pure pre-persistence boundary
    because Pydantic's model_copy/model_construct APIs intentionally do not
    validate updates."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    evaluator_version: int
    policy: RiskConfig

    @field_validator("evaluator_version", mode="before")
    @classmethod
    def _evaluator_version_must_be_supported(cls, value: object) -> int:
        return require_supported_evaluator_version(value)


class SignalIntakeRecord(BaseModel):
    """Typed mirror of the evidence `record_strategy_signal` durably wrote
    (or, on replay, already durably held) across `triggers`,
    `trigger_signal_envelopes`, and `risk_policy_snapshots`.

    `triggers.created_at` is deliberately not exposed here: it is parse-
    validated internally (as timezone-aware UTC) but never compared on
    replay, so it must not appear in the public DTO."""

    model_config = ConfigDict(frozen=True)

    trigger_key: str
    trigger_id: str
    trigger_type: Literal["strategy_signal"]
    envelope_schema_version: int
    strategy_id: str
    symbol: str
    action: SignalAction
    decision_time: datetime
    timeframe: Timeframe
    source_bar_identity: str
    payload_hash: str
    policy_hash: str
    economic_expiry_at: datetime
    recorded_at: datetime


class SignalIntakeError(Exception):
    """Base class for every domain exception this module raises. Never
    raised directly."""


class SignalBarSymbolMismatchError(SignalIntakeError):
    """Raised when signal.symbol and source_bar.symbol disagree."""


class SignalBarTimeframeMismatchError(SignalIntakeError):
    """Raised when signal.timeframe and source_bar.timeframe disagree."""


class SignalBarDecisionTimeMismatchError(SignalIntakeError):
    """Raised when signal.decision_time != source_bar.end — decision_time
    is defined as the triggering bar's close."""


class PartialSourceBarRejectedError(SignalIntakeError):
    """Raised when source_bar.is_partial is True. A partial bar's evidence
    is not a stable, replay-safe fingerprint of "the bar that closed"."""


class NonFiniteBarValueError(SignalIntakeError):
    """Raised when any of source_bar's open/high/low/close/volume is NaN or
    +/-infinity. Bar rejects these at ordinary construction since Slice 6;
    this store repeats the check before database access as defense in depth
    against unsafely constructed inputs."""


class EconomicExpiryNotAfterDecisionTimeError(SignalIntakeError):
    """Raised when economic_expiry_at is not strictly after decision_time,
    or is not a timezone-aware UTC timestamp."""


class NonFinitePolicyValueError(SignalIntakeError):
    """Raised when any float field of the supplied RiskConfig is NaN or
    +/-infinity, discovered by an explicit math.isfinite() sweep before
    serialization (allow_nan=False on json.dumps is a generic backstop,
    not the primary defense)."""


class InvalidRiskPolicySnapshotError(SignalIntakeError):
    """Raised when revalidation at the pure pre-persistence boundary finds
    that a copied/constructed RiskConfig is missing fields or violates the
    canonical model's semantic constraints. This is distinct from a
    non-finite value, which retains its more specific error above."""


class PolicySnapshotConflictError(SignalIntakeError):
    """Raised when a risk_policy_snapshots row addressed by policy_hash
    disagrees, on replay, with the freshly re-derived content it should
    contain — either because the caller supplied different policy content
    under an existing trigger_key (via the envelope's own policy_hash
    column disagreeing), or because the persisted snapshot row itself has
    been corrupted since it was written (via direct re-verification against
    the row read back at replay time). Never rewritten either way."""


class TriggerConflictError(SignalIntakeError):
    """Raised on replay when the existing `triggers` row disagrees with
    what this trigger_key's strategy_signal shape requires: trigger_id,
    trigger_type, or any of source_signal_key/control_epoch_id/
    liquidation_batch_id being non-NULL."""


class EnvelopeConflictError(SignalIntakeError):
    """Raised on replay when the existing `trigger_signal_envelopes` row
    disagrees with this call's freshly-derived values on any compared
    column (including schema_version, payload_hash, and policy_hash) —
    covers both a changed Signal/Bar/policy for the same trigger_key and a
    changed Signal.reason, which is replay-authoritative audit evidence
    even though it is never branched on."""


class SignalIntakePersistenceInvariantError(SignalIntakeError):
    """Raised when persisted evidence this store depends on is not in a
    state application logic can safely reconcile: a trigger-only or
    envelope-only existence-matrix state (PHASE_7B_ARCHITECTURE.md:117
    requires atomic co-creation, and neither state is adoptable/
    backfillable after the fact); a persisted timestamp (triggers.
    created_at, trigger_signal_envelopes.recorded_at, or
    risk_policy_snapshots.first_recorded_at) that fails to parse as
    timezone-aware UTC; a risk_policy_snapshots row referenced by
    policy_hash that is missing entirely; or a row this store just wrote
    inside the current transaction that cannot be read back by its own
    primary key. Under correct semantics none of these should happen; this
    exists so any of them surfaces as a typed exception rather than a raw
    sqlite3 error or an unguarded assumption."""
