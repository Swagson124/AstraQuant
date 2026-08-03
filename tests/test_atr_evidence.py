"""Tests for tradebot.core.atr_evidence: the pure, self-verifying
AtrEvidence producer/verifier (independent-review remediation, Finding 4).
Mirrors tradebot.core.market_context's own self-verification pattern."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.identity import (
    build_atr_evidence_identity,
    build_atr_evidence_stable_identity,
    build_bar_identity,
)
from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit

SYMBOL = "GLD"
TIMEFRAME = Timeframe(amount=4, unit=TimeframeUnit.HOUR, anchor=AnchorMode.SESSION_OPEN)
DECISION_TIME = datetime(2026, 7, 20, 16, 0, tzinfo=UTC)


def _bar_identity() -> str:
    bar = Bar(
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
    return build_bar_identity(bar)


def _make_evidence(**overrides: object) -> AtrEvidence:
    fields: dict[str, object] = {
        "schema_version": ATR_EVIDENCE_SCHEMA_VERSION,
        "symbol": SYMBOL,
        "timeframe": TIMEFRAME,
        "decision_time": DECISION_TIME,
        "bar_identity": _bar_identity(),
        "atr_period": 14,
        "atr_value": Decimal("3.00"),
        "atr_scale": 2,
        "source_identity": "fake-atr-authority",
        "source_version": "v1",
        "acquired_at": DECISION_TIME,
    }
    fields.update(overrides)
    if "evidence_identity" not in fields:
        identity_fields = {
            k: v for k, v in fields.items() if k not in ("schema_version", "stable_identity")
        }
        fields["evidence_identity"] = build_atr_evidence_identity(**identity_fields)
    if "stable_identity" not in fields:
        stable_fields = {
            k: v
            for k, v in fields.items()
            if k not in ("schema_version", "acquired_at", "evidence_identity")
        }
        fields["stable_identity"] = build_atr_evidence_stable_identity(**stable_fields)
    return AtrEvidence(**fields)


# --- valid construction ---


def test_valid_construction_succeeds():
    evidence = _make_evidence()
    assert evidence.symbol == SYMBOL
    assert evidence.atr_value == Decimal("3.00")
    assert evidence.evidence_identity == build_atr_evidence_identity(
        symbol=evidence.symbol,
        timeframe=evidence.timeframe,
        decision_time=evidence.decision_time,
        bar_identity=evidence.bar_identity,
        atr_period=evidence.atr_period,
        atr_value=evidence.atr_value,
        atr_scale=evidence.atr_scale,
        source_identity=evidence.source_identity,
        source_version=evidence.source_version,
        acquired_at=evidence.acquired_at,
    )
    assert evidence.stable_identity == build_atr_evidence_stable_identity(
        symbol=evidence.symbol,
        timeframe=evidence.timeframe,
        decision_time=evidence.decision_time,
        bar_identity=evidence.bar_identity,
        atr_period=evidence.atr_period,
        atr_value=evidence.atr_value,
        atr_scale=evidence.atr_scale,
        source_identity=evidence.source_identity,
        source_version=evidence.source_version,
    )
    assert evidence.stable_identity != evidence.evidence_identity


# --- schema_version ---


def test_wrong_schema_version_rejected():
    with pytest.raises(ValidationError, match="schema_version"):
        _make_evidence(schema_version=2)


@pytest.mark.parametrize("bad_schema_version", ["1", True, 1.0])
def test_schema_version_coercible_types_rejected(bad_schema_version):
    with pytest.raises(ValidationError):
        _make_evidence(schema_version=bad_schema_version)


# --- evidence_identity self-verification: tampering with any bound field
# without recomputing evidence_identity must be rejected at construction ---


def test_tampered_evidence_identity_rejected():
    with pytest.raises(ValidationError, match="evidence_identity"):
        _make_evidence(evidence_identity="0" * 64)


@pytest.mark.parametrize(
    "override",
    [
        {"symbol": "SPY"},
        {"atr_period": 20},
        {"atr_value": Decimal("3.01")},
        {"atr_scale": 4},
        {"source_identity": "other-authority"},
        {"source_version": "v2"},
    ],
)
def test_field_changed_without_recomputed_identity_rejected(override):
    base_kwargs = {
        "schema_version": ATR_EVIDENCE_SCHEMA_VERSION,
        "symbol": SYMBOL,
        "timeframe": TIMEFRAME,
        "decision_time": DECISION_TIME,
        "bar_identity": _bar_identity(),
        "atr_period": 14,
        "atr_value": Decimal("3.00"),
        "atr_scale": 2,
        "source_identity": "fake-atr-authority",
        "source_version": "v1",
        "acquired_at": DECISION_TIME,
    }
    stale_identity = build_atr_evidence_identity(
        **{k: v for k, v in base_kwargs.items() if k != "schema_version"}
    )
    stale_stable_identity = build_atr_evidence_stable_identity(
        **{k: v for k, v in base_kwargs.items() if k not in ("schema_version", "acquired_at")}
    )
    base_kwargs.update(override)
    base_kwargs["evidence_identity"] = stale_identity
    base_kwargs["stable_identity"] = stale_stable_identity
    with pytest.raises(ValidationError, match="evidence_identity"):
        AtrEvidence(**base_kwargs)


# --- stable_identity self-verification (independent-review remediation,
# 3rd round, Finding 3): tampering with any economic/provenance field
# without recomputing stable_identity must be rejected at construction ---


def test_tampered_stable_identity_rejected():
    with pytest.raises(ValidationError, match="stable_identity"):
        _make_evidence(stable_identity="0" * 64)


@pytest.mark.parametrize(
    "override",
    [
        {"symbol": "SPY"},
        {"atr_period": 20},
        {"atr_value": Decimal("3.01")},
        {"atr_scale": 4},
        {"source_identity": "other-authority"},
        {"source_version": "v2"},
    ],
)
def test_stable_identity_field_changed_without_recomputed_identity_rejected(override):
    base_kwargs = {
        "schema_version": ATR_EVIDENCE_SCHEMA_VERSION,
        "symbol": SYMBOL,
        "timeframe": TIMEFRAME,
        "decision_time": DECISION_TIME,
        "bar_identity": _bar_identity(),
        "atr_period": 14,
        "atr_value": Decimal("3.00"),
        "atr_scale": 2,
        "source_identity": "fake-atr-authority",
        "source_version": "v1",
        "acquired_at": DECISION_TIME,
    }
    stable_identity = build_atr_evidence_stable_identity(
        **{k: v for k, v in base_kwargs.items() if k not in ("schema_version", "acquired_at")}
    )
    base_kwargs.update(override)
    # evidence_identity is recomputed correctly (isolating the failure to
    # stable_identity alone) -- but stable_identity is left stale.
    base_kwargs["evidence_identity"] = build_atr_evidence_identity(
        **{k: v for k, v in base_kwargs.items() if k != "schema_version"}
    )
    base_kwargs["stable_identity"] = stable_identity
    with pytest.raises(ValidationError, match="stable_identity"):
        AtrEvidence(**base_kwargs)


def test_stable_identity_is_unaffected_by_acquired_at_change():
    """The entire point of this identity scheme: a real reacquisition at
    a different, later `acquired_at` -- with everything else identical --
    must produce the same `stable_identity` even though `evidence_identity`
    (correctly) changes."""
    evidence_t1 = _make_evidence(acquired_at=DECISION_TIME)
    evidence_t2 = _make_evidence(acquired_at=DECISION_TIME.replace(hour=14))
    assert evidence_t1.evidence_identity != evidence_t2.evidence_identity
    assert evidence_t1.stable_identity == evidence_t2.stable_identity


# --- atr_value/atr_period/atr_scale domain validation ---


def test_non_positive_atr_value_rejected():
    with pytest.raises(ValidationError):
        _make_evidence(atr_value=Decimal("0"))


def test_non_finite_atr_value_rejected():
    with pytest.raises(ValidationError):
        _make_evidence(atr_value=Decimal("NaN"))


def test_non_positive_atr_period_rejected():
    with pytest.raises(ValidationError):
        _make_evidence(atr_period=0)


def test_negative_atr_scale_rejected():
    with pytest.raises(ValidationError):
        _make_evidence(atr_scale=-1)


# --- UTC defense in depth ---


def test_naive_decision_time_rejected():
    with pytest.raises(ValidationError, match="UTC"):
        _make_evidence(
            decision_time=datetime(2026, 7, 20, 16, 0),
            evidence_identity="0" * 64,
            stable_identity="0" * 64,
        )


def test_naive_acquired_at_rejected():
    with pytest.raises(ValidationError, match="UTC"):
        _make_evidence(
            acquired_at=datetime(2026, 7, 20, 16, 0),
            evidence_identity="0" * 64,
            stable_identity="0" * 64,
        )


# --- frozen immutability + extra=forbid ---


def test_evidence_is_frozen_and_rejects_unknown_fields():
    evidence = _make_evidence()
    with pytest.raises(ValidationError):
        evidence.atr_value = Decimal("5.00")
    with pytest.raises(ValidationError):
        AtrEvidence(**evidence.model_dump(), unexpected=True)
