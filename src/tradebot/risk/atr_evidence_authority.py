"""Pure fail-closed binding/freshness authority for `AtrEvidence`
(independent-review remediation, Finding 4).

Mirrors `risk.broker_snapshot_authority`'s role for broker evidence: the
DTO's own self-verification (`core.atr_evidence.AtrEvidence`) proves only
that its content is internally consistent, never that it was acquired for
the exact candidate a caller is about to size a stop against, nor that it
is still fresh enough to trust. This module closes both gaps, and performs
no I/O -- it evaluates already-acquired evidence only.

`require_atr_evidence_authoritative` is the sole entry point
`RiskContextService` uses; it always reconstructs a canonical `AtrEvidence`
via ordinary `model_validate` (defeating a `model_construct`/
`model_copy(update=...)` bypass a hostile or buggy authority might attempt)
before any binding/freshness check runs, exactly like
`risk.position_limits`'s own `_reconstruct_canonical` defense.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pydantic import ValidationError

from tradebot.core.atr_evidence import AtrEvidence
from tradebot.core.timeframe import Timeframe

MAX_ATR_EVIDENCE_AGE = timedelta(hours=1)
"""ATR evidence is bound to a specific already-closed bar's decision
time, not to sub-second broker-grade freshness -- but it must still not
be arbitrarily old. One hour is a generous, code-owned bound a caller
policy can never widen."""


class AtrEvidenceAuthorityViolationError(ValueError):
    """Raised when `AtrEvidence` is missing, mismatched, stale, or
    otherwise fails this authority's binding/freshness checks. Fail
    closed: never silently substitutes different evidence or a default
    value."""


def _reconstruct_canonical_atr_evidence(value: object) -> AtrEvidence | None:
    if type(value) is not AtrEvidence:
        return None
    try:
        field_values = {name: getattr(value, name) for name in AtrEvidence.model_fields}
    except AttributeError:
        return None
    try:
        return AtrEvidence.model_validate(field_values, strict=True)
    except (TypeError, ValidationError, ValueError):
        return None


def require_atr_evidence_authoritative(
    evidence: AtrEvidence,
    *,
    symbol: str,
    timeframe: Timeframe,
    decision_time: datetime,
    bar_identity: str,
    atr_period: int,
    evaluated_at: datetime,
) -> AtrEvidence:
    """Return `evidence` (canonically reconstructed) if it is bound to
    exactly the requested symbol/timeframe/decision_time/bar_identity/
    atr_period and was acquired neither after `evaluated_at` nor more
    than `MAX_ATR_EVIDENCE_AGE` before it. Raises
    `AtrEvidenceAuthorityViolationError` fail-closed for a missing,
    mismatched, stale, or hostile (`model_construct`-bypassed, self-
    inconsistent) evidence instance."""
    canonical = _reconstruct_canonical_atr_evidence(evidence)
    if canonical is None:
        raise AtrEvidenceAuthorityViolationError(
            f"evidence must be an exact, canonically self-consistent AtrEvidence instance, "
            f"got {evidence!r}"
        )
    if (
        canonical.symbol != symbol
        or canonical.timeframe != timeframe
        or canonical.decision_time != decision_time
        or canonical.bar_identity != bar_identity
        or canonical.atr_period != atr_period
    ):
        raise AtrEvidenceAuthorityViolationError(
            "AtrEvidence is not bound to the requested symbol/timeframe/decision_time/"
            f"bar_identity/atr_period (requested symbol={symbol!r}, bar_identity="
            f"{bar_identity!r}, atr_period={atr_period!r}; evidence symbol="
            f"{canonical.symbol!r}, bar_identity={canonical.bar_identity!r}, atr_period="
            f"{canonical.atr_period!r})"
        )
    if evaluated_at.tzinfo is None or evaluated_at.utcoffset() != timedelta(0):
        raise AtrEvidenceAuthorityViolationError(
            f"evaluated_at must be timezone-aware UTC, got {evaluated_at!r}"
        )
    if canonical.acquired_at > evaluated_at:
        raise AtrEvidenceAuthorityViolationError(
            f"AtrEvidence.acquired_at {canonical.acquired_at!r} is after evaluated_at "
            f"{evaluated_at!r} -- evidence from the future can never authorize a decision"
        )
    if evaluated_at - canonical.acquired_at > MAX_ATR_EVIDENCE_AGE:
        raise AtrEvidenceAuthorityViolationError(
            f"AtrEvidence.acquired_at {canonical.acquired_at!r} is more than "
            f"{MAX_ATR_EVIDENCE_AGE} before evaluated_at {evaluated_at!r} -- stale evidence "
            "can never authorize a decision"
        )
    return canonical
