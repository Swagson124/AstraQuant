"""Immutable, self-verifying market-context bar evidence (Phase 7B Slice
13, Task 3).

Lives in core/ for the same reason core/exposure_ledger.py does (see that
module's docstring): a future execution/-layer producer (a runtime path
still holding the real Bar right after Strategy.on_bar()) and a future
risk/-layer consumer both need this shape, and core/ depends on neither.

MarketContextBarEvidence proves internal coherence only: that its symbol,
timeframe, and decision_time agree with the bound Bar, that the bar is
closed (non-partial), and that its bar_identity is the exact
core.identity.build_bar_identity of that same bar. It does not, and
cannot, prove that the bound Bar came from a trusted, real DataFeed —
exactly like the Slice 9 broker-snapshot evidence's own caveat, that
provenance trust remains a future RiskContextService's responsibility.

This slice deliberately carries no ATR, stop-distance, or freshness/
staleness field or computation — see docs/architecture/phase7b/
PHASE_7B_ARCHITECTURE.md and the Slice 13 plan for the unresolved
architecture decision that gap depends on.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from tradebot.core.identity import build_bar_identity
from tradebot.core.models import Bar
from tradebot.core.timeframe import Timeframe

MARKET_CONTEXT_EVIDENCE_SCHEMA_VERSION = 1
"""The one market-context bar evidence schema this codebase produces and
trusts. Not caller-selectable in production."""


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


def _reconstruct_canonical_timeframe(value: object) -> Timeframe:
    """Reconstruct `value` through Timeframe's own ordinary validation
    rather than trusting it as-is — a caller-held Timeframe instance may
    have reached this DTO via `model_construct`/`model_copy`, which never
    runs field validation."""
    if type(value) is not Timeframe:
        raise ValueError(
            f"MarketContextBarEvidence timeframe must be an exact Timeframe instance, "
            f"got {value!r}"
        )
    try:
        field_values = {name: getattr(value, name) for name in Timeframe.model_fields}
        return Timeframe.model_validate(field_values, strict=True)
    except (AttributeError, TypeError, ValidationError) as exc:
        raise ValueError(
            "MarketContextBarEvidence timeframe does not satisfy canonical Timeframe semantics"
        ) from exc


def _reconstruct_canonical_bar(value: object) -> Bar:
    """Reconstruct `value` through Bar's own ordinary validation (including
    its nested timeframe) rather than trusting it as-is. This is what
    prevents a `model_construct`/`model_copy`-bypassed Bar from ever being
    treated as valid market context merely because a bar_identity honestly
    recomputed from that same bypassed Bar happens to agree with it."""
    if type(value) is not Bar:
        raise ValueError(
            f"MarketContextBarEvidence.bar must be an exact Bar instance, got {value!r}"
        )
    try:
        field_values = {name: getattr(value, name) for name in Bar.model_fields}
    except AttributeError as exc:
        raise ValueError("MarketContextBarEvidence.bar is missing an expected field") from exc
    field_values["timeframe"] = _reconstruct_canonical_timeframe(field_values["timeframe"])
    try:
        return Bar.model_validate(field_values, strict=True)
    except (TypeError, ValidationError) as exc:
        raise ValueError(
            "MarketContextBarEvidence.bar does not satisfy canonical Bar semantics"
        ) from exc


class MarketContextBarEvidence(BaseModel):
    """Immutable evidence binding a caller-supplied real, closed `Bar` to
    its symbol/timeframe/decision-time and recomputed `bar_identity`.
    Construction recomputes and compares every one of those, so ordinary
    construction can never produce evidence that disagrees with its own
    bound bar — the same self-check ExposureLedgerSnapshot performs for
    the evidence it binds."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    schema_version: int
    symbol: str
    timeframe: Timeframe
    decision_time: datetime
    bar: Bar
    bar_identity: str

    @model_validator(mode="after")
    def _validate(self) -> MarketContextBarEvidence:
        if (
            type(self.schema_version) is not int
            or self.schema_version != MARKET_CONTEXT_EVIDENCE_SCHEMA_VERSION
        ):
            raise ValueError(
                "MarketContextBarEvidence.schema_version must be exactly "
                f"{MARKET_CONTEXT_EVIDENCE_SCHEMA_VERSION!r}, got {self.schema_version!r}"
            )
        if not self.symbol.strip():
            raise ValueError("MarketContextBarEvidence.symbol must not be empty")

        canonical_timeframe = _reconstruct_canonical_timeframe(self.timeframe)
        canonical_bar = _reconstruct_canonical_bar(self.bar)

        if canonical_bar.is_partial:
            raise ValueError(
                "MarketContextBarEvidence.bar must be a closed, non-partial bar — a "
                "partial bar is not a stable, replay-safe fingerprint of the bar that closed"
            )
        _require_utc("MarketContextBarEvidence.decision_time", self.decision_time)

        if self.symbol != canonical_bar.symbol:
            raise ValueError(
                "MarketContextBarEvidence.symbol must match bar.symbol, got "
                f"{self.symbol!r} != {canonical_bar.symbol!r}"
            )
        if canonical_timeframe != canonical_bar.timeframe:
            raise ValueError(
                "MarketContextBarEvidence.timeframe must match bar.timeframe, got "
                f"{canonical_timeframe!r} != {canonical_bar.timeframe!r}"
            )
        if self.decision_time != canonical_bar.end:
            raise ValueError(
                "MarketContextBarEvidence.decision_time must equal bar.end (the triggering "
                f"bar's close), got {self.decision_time!r} != {canonical_bar.end!r}"
            )

        expected_bar_identity = build_bar_identity(canonical_bar)
        if self.bar_identity != expected_bar_identity:
            raise ValueError(
                "MarketContextBarEvidence.bar_identity does not match its recomputed "
                f"content identity: {self.bar_identity!r} != {expected_bar_identity!r}"
            )

        # Store the reconstructed canonical instances, not the caller-supplied
        # ones: strict Bar/Timeframe reconstruction can canonicalize a field
        # (e.g. int OHLCV -> float) while leaving the original instance's raw
        # values untouched, which would otherwise let accepted evidence retain
        # a bar for which build_bar_identity(self.bar) disagrees with
        # self.bar_identity even though the *canonical* recomputation matched.
        # object.__setattr__ is the documented way to normalize a field from
        # inside a frozen model's mode="after" validator; frozen enforcement
        # against later external mutation is unaffected.
        object.__setattr__(self, "timeframe", canonical_timeframe)
        object.__setattr__(self, "bar", canonical_bar)
        return self
