"""Tests for tradebot.risk.atr_evidence_authority: the pure fail-closed
binding/freshness authority for AtrEvidence (independent-review
remediation, Finding 4)."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.identity import (
    build_atr_evidence_identity,
    build_atr_evidence_stable_identity,
    build_bar_identity,
)
from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.risk.atr_evidence_authority import (
    MAX_ATR_EVIDENCE_AGE,
    AtrEvidenceAuthorityViolationError,
    require_atr_evidence_authoritative,
)

SYMBOL = "GLD"
TIMEFRAME = Timeframe(amount=4, unit=TimeframeUnit.HOUR, anchor=AnchorMode.SESSION_OPEN)
DECISION_TIME = datetime(2026, 7, 20, 16, 0, tzinfo=UTC)
EVALUATED_AT = DECISION_TIME + timedelta(minutes=1)


def _bar() -> Bar:
    return Bar(
        symbol=SYMBOL,
        timeframe=TIMEFRAME,
        start=DECISION_TIME.replace(hour=12),
        end=DECISION_TIME,
        open=180.0,
        high=182.0,
        low=179.0,
        close=181.0,
        volume=10_000.0,
        is_partial=False,
    )


def _evidence(**overrides: object) -> AtrEvidence:
    fields: dict[str, object] = {
        "schema_version": ATR_EVIDENCE_SCHEMA_VERSION,
        "symbol": SYMBOL,
        "timeframe": TIMEFRAME,
        "decision_time": DECISION_TIME,
        "bar_identity": build_bar_identity(_bar()),
        "atr_period": 14,
        "atr_value": Decimal("3.00"),
        "atr_scale": 2,
        "source_identity": "fake-atr-authority",
        "source_version": "v1",
        "acquired_at": DECISION_TIME,
    }
    fields.update(overrides)
    identity_fields = {k: v for k, v in fields.items() if k != "schema_version"}
    fields["evidence_identity"] = build_atr_evidence_identity(**identity_fields)
    stable_fields = {
        k: v
        for k, v in fields.items()
        if k not in ("schema_version", "acquired_at", "evidence_identity")
    }
    fields["stable_identity"] = build_atr_evidence_stable_identity(**stable_fields)
    return AtrEvidence(**fields)


def _require_kwargs(**overrides):
    fields = dict(
        symbol=SYMBOL,
        timeframe=TIMEFRAME,
        decision_time=DECISION_TIME,
        bar_identity=build_bar_identity(_bar()),
        atr_period=14,
        evaluated_at=EVALUATED_AT,
    )
    fields.update(overrides)
    return fields


def test_accepts_matching_fresh_evidence():
    evidence = _evidence()
    result = require_atr_evidence_authoritative(evidence, **_require_kwargs())
    assert result == evidence


def test_rejects_mismatched_symbol():
    evidence = _evidence()
    with pytest.raises(AtrEvidenceAuthorityViolationError):
        require_atr_evidence_authoritative(evidence, **_require_kwargs(symbol="QQQ"))


def test_rejects_mismatched_bar_identity():
    evidence = _evidence()
    with pytest.raises(AtrEvidenceAuthorityViolationError):
        require_atr_evidence_authoritative(
            evidence, **_require_kwargs(bar_identity="bar-" + "0" * 64)
        )


def test_rejects_mismatched_atr_period():
    evidence = _evidence()
    with pytest.raises(AtrEvidenceAuthorityViolationError):
        require_atr_evidence_authoritative(evidence, **_require_kwargs(atr_period=20))


def test_rejects_evidence_acquired_after_evaluated_at():
    evidence = _evidence(acquired_at=EVALUATED_AT + timedelta(seconds=1))
    with pytest.raises(AtrEvidenceAuthorityViolationError):
        require_atr_evidence_authoritative(evidence, **_require_kwargs())


def test_rejects_evidence_older_than_max_age():
    stale_acquired_at = EVALUATED_AT - MAX_ATR_EVIDENCE_AGE - timedelta(seconds=1)
    evidence = _evidence(acquired_at=stale_acquired_at)
    with pytest.raises(AtrEvidenceAuthorityViolationError):
        require_atr_evidence_authoritative(evidence, **_require_kwargs())


def test_accepts_evidence_exactly_at_max_age_boundary():
    boundary_acquired_at = EVALUATED_AT - MAX_ATR_EVIDENCE_AGE
    evidence = _evidence(acquired_at=boundary_acquired_at)
    result = require_atr_evidence_authoritative(evidence, **_require_kwargs())
    assert result == evidence


def test_rejects_a_non_atr_evidence_instance():
    with pytest.raises(AtrEvidenceAuthorityViolationError):
        require_atr_evidence_authoritative(object(), **_require_kwargs())


def test_rejects_evidence_bypassed_via_model_construct_with_hostile_value():
    honest = _evidence()
    values = {name: getattr(honest, name) for name in AtrEvidence.model_fields}
    values["atr_value"] = Decimal("999999")  # disagrees with evidence_identity
    hostile = AtrEvidence.model_construct(**values)
    with pytest.raises(AtrEvidenceAuthorityViolationError):
        require_atr_evidence_authoritative(hostile, **_require_kwargs())
