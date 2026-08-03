"""Immutable, self-verifying ATR/market evidence (independent-review
remediation, Finding 4).

Closes the gap `core.market_context.MarketContextBarEvidence`'s own
docstring named as deliberately out of scope: "no ATR, stop-distance, or
freshness/staleness field or computation." A public `atr: Decimal`
parameter on `RiskContextService.evaluate_and_admit_entry` let any caller
fabricate the exact number that drives stop-distance/position sizing --
this DTO is the shape a small, bootstrap-owned, read-only ATR authority
(``execution.atr_evidence_adapter``) returns instead, and the only shape
``risk.atr_evidence_authority`` ever accepts.

Self-verification is symmetric with `MarketContextBarEvidence`'s: ordinary
construction recomputes `evidence_identity` from every other field via
`core.identity.build_atr_evidence_identity` and rejects disagreement,
so a caller (or a compromised authority) can never hand back evidence
whose own identity does not honestly describe its own content. It does
not, and cannot, prove the acquiring authority itself is trustworthy --
exactly like `MarketContextBarEvidence`'s own bar-provenance caveat --
that trust is `risk.atr_evidence_authority`'s binding/freshness checks
plus `RiskContextService`'s bootstrap-time wiring.

**Two distinct identities (independent-review remediation, 3rd round,
Finding 3).** `evidence_identity` is the full, `acquired_at`-inclusive
content identity -- a truthful, tamper-evident audit record of exactly
when this specific acquisition happened. `stable_identity` binds the
same economic/provenance content (symbol/timeframe/decision_time/bar/
period/value/scale/source identity/version) but deliberately excludes
`acquired_at`, so a legitimate reacquisition of unchanged evidence (which
always has a new, real `acquired_at`) can be recognized as economically
identical rather than a conflicting retry. `risk_context_service`'s
replay conflict-detection compares `stable_identity`; `evidence_identity`
remains what is persisted for freshness/audit provenance.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.core.identity import build_atr_evidence_identity, build_atr_evidence_stable_identity
from tradebot.core.timeframe import Timeframe

ATR_EVIDENCE_SCHEMA_VERSION = 1
"""The one ATR evidence schema this codebase produces and trusts. Not
caller-selectable in production."""

_MAX_ATR_SCALE = 8


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


class AtrEvidence(BaseModel):
    """Immutable evidence binding one bootstrap-owned ATR authority's
    answer -- an ATR value/scale, the configured period it was computed
    over, and the authority's own source identity/version/acquisition
    time -- to the exact symbol/timeframe/decision_time/bar_identity it
    was acquired for. Construction recomputes and compares
    `evidence_identity`, so ordinary construction can never produce
    evidence that disagrees with its own bound content."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    schema_version: int
    symbol: str
    timeframe: Timeframe
    decision_time: datetime
    bar_identity: str
    atr_period: int
    atr_value: Decimal
    atr_scale: int
    source_identity: str
    source_version: str
    acquired_at: datetime
    evidence_identity: str
    stable_identity: str

    @model_validator(mode="after")
    def _validate(self) -> AtrEvidence:
        if (
            type(self.schema_version) is not int
            or self.schema_version != ATR_EVIDENCE_SCHEMA_VERSION
        ):
            raise ValueError(
                f"AtrEvidence.schema_version must be exactly {ATR_EVIDENCE_SCHEMA_VERSION!r}, "
                f"got {self.schema_version!r}"
            )
        if not self.symbol.strip():
            raise ValueError("AtrEvidence.symbol must not be empty")
        if not self.bar_identity.strip():
            raise ValueError("AtrEvidence.bar_identity must not be empty")
        if not self.source_identity.strip():
            raise ValueError("AtrEvidence.source_identity must not be empty")
        if not self.source_version.strip():
            raise ValueError("AtrEvidence.source_version must not be empty")

        _require_utc("AtrEvidence.decision_time", self.decision_time)
        _require_utc("AtrEvidence.acquired_at", self.acquired_at)

        if type(self.atr_period) is not int or self.atr_period <= 0:
            raise ValueError(
                f"AtrEvidence.atr_period must be a strictly positive int, got {self.atr_period!r}"
            )
        if (
            type(self.atr_value) is not Decimal
            or not self.atr_value.is_finite()
            or self.atr_value <= 0
        ):
            raise ValueError(
                f"AtrEvidence.atr_value must be a finite, strictly positive Decimal, "
                f"got {self.atr_value!r}"
            )
        if type(self.atr_scale) is not int or not (0 <= self.atr_scale <= _MAX_ATR_SCALE):
            raise ValueError(
                f"AtrEvidence.atr_scale must be an int between 0 and {_MAX_ATR_SCALE}, "
                f"got {self.atr_scale!r}"
            )

        expected_identity = build_atr_evidence_identity(
            symbol=self.symbol,
            timeframe=self.timeframe,
            decision_time=self.decision_time,
            bar_identity=self.bar_identity,
            atr_period=self.atr_period,
            atr_value=self.atr_value,
            atr_scale=self.atr_scale,
            source_identity=self.source_identity,
            source_version=self.source_version,
            acquired_at=self.acquired_at,
        )
        if self.evidence_identity != expected_identity:
            raise ValueError(
                "AtrEvidence.evidence_identity does not match its recomputed content identity: "
                f"{self.evidence_identity!r} != {expected_identity!r}"
            )
        expected_stable_identity = build_atr_evidence_stable_identity(
            symbol=self.symbol,
            timeframe=self.timeframe,
            decision_time=self.decision_time,
            bar_identity=self.bar_identity,
            atr_period=self.atr_period,
            atr_value=self.atr_value,
            atr_scale=self.atr_scale,
            source_identity=self.source_identity,
            source_version=self.source_version,
        )
        if self.stable_identity != expected_stable_identity:
            raise ValueError(
                "AtrEvidence.stable_identity does not match its recomputed content identity: "
                f"{self.stable_identity!r} != {expected_stable_identity!r}"
            )
        return self
