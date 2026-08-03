"""AtrEvidenceAdapter: the bootstrap-owned port/adapter for the small ATR/
market evidence authority (independent-review remediation, Finding 4).

Removes `RiskContextService.evaluate_and_admit_entry`'s public `atr:
Decimal` parameter -- any caller could fabricate the exact number that
drives stop-distance/position sizing, and it was never bound to the
persisted signal envelope/bar the candidate was actually decided against,
nor recorded in the canonical `admission_verdicts` row for replay
verification. `AtrEvidenceSource` is the minimal read-only port a
configured authority implements (mirroring
`execution.broker_evidence_adapter.BrokerEvidenceSource`'s own minimal-port
convention); `AtrEvidenceAdapter.acquire()` is the sole production seam
`RiskContextService` calls, always with the caller's own persisted
envelope/bar identity -- never a caller-suppliable `AtrEvidence` DTO or
raw value.

`acquire()` performs one structural integrity check beyond
`core.atr_evidence.AtrEvidence`'s own self-verification: the returned
evidence's bound symbol/bar_identity/atr_period must exactly match what
was requested. A source is not required to prove this itself (an honest
one always does), but a hostile or buggy source that hands back
otherwise-valid, self-consistent evidence for the *wrong* bar/period must
never be silently accepted -- exactly the same "structurally impossible to
substitute the wrong evidence" property `RiskEvidenceComposer` already
enforces for the account/exposure evidence it composes.

Never invents broker/network access: this module makes no I/O call of its
own at all -- it wraps whatever synchronous read the configured
`AtrEvidenceSource` performs (a config-file read, a precomputed table
lookup, or -- in every test here -- a fake), exactly as thin as
`BrokerEvidenceAdapter` is thin over a `BrokerInterface`.
"""

from __future__ import annotations

from datetime import datetime
from typing import Protocol

from tradebot.core.atr_evidence import AtrEvidence
from tradebot.core.timeframe import Timeframe


class AtrEvidenceAdapterError(Exception):
    """Base class for every domain exception this module raises."""


class AtrEvidenceAdapterIntegrityError(AtrEvidenceAdapterError):
    """Raised when the configured `AtrEvidenceSource` returns a value that
    is not an exact `AtrEvidence` instance, or whose bound symbol/
    bar_identity/atr_period disagrees with what was requested -- a
    hostile or buggy source must never silently substitute evidence for
    the wrong bar/period."""


class AtrEvidenceSource(Protocol):
    """Minimal read-only ATR evidence port a configured authority
    implements. Bootstrap-owned: `RiskContextService` never accepts a
    per-call caller-supplied implementation."""

    def get_atr_evidence(
        self,
        *,
        symbol: str,
        timeframe: Timeframe,
        decision_time: datetime,
        bar_identity: str,
        atr_period: int,
    ) -> AtrEvidence: ...


class AtrEvidenceAdapter:
    """Acquires ATR evidence from a configured `AtrEvidenceSource` and
    verifies it is structurally bound to the exact request it was asked
    for. Never touches SQLite or a broker -- see module docstring."""

    def __init__(self, source: AtrEvidenceSource) -> None:
        self._source = source

    def acquire(
        self,
        *,
        symbol: str,
        timeframe: Timeframe,
        decision_time: datetime,
        bar_identity: str,
        atr_period: int,
    ) -> AtrEvidence:
        evidence = self._source.get_atr_evidence(
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
        )
        if type(evidence) is not AtrEvidence:
            raise AtrEvidenceAdapterIntegrityError(
                f"configured AtrEvidenceSource must return an exact AtrEvidence instance, "
                f"got {evidence!r}"
            )
        if (
            evidence.symbol != symbol
            or evidence.timeframe != timeframe
            or evidence.decision_time != decision_time
            or evidence.bar_identity != bar_identity
            or evidence.atr_period != atr_period
        ):
            raise AtrEvidenceAdapterIntegrityError(
                "configured AtrEvidenceSource returned evidence bound to a different "
                f"symbol/timeframe/decision_time/bar_identity/atr_period than requested "
                f"(requested symbol={symbol!r}, bar_identity={bar_identity!r}, "
                f"atr_period={atr_period!r}; got symbol={evidence.symbol!r}, "
                f"bar_identity={evidence.bar_identity!r}, atr_period={evidence.atr_period!r})"
            )
        return evidence
