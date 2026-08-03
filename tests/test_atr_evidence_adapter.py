"""Tests for tradebot.execution.atr_evidence_adapter: the bootstrap-owned
port/adapter for the small ATR/market evidence authority (independent-
review remediation, Finding 4)."""

from datetime import UTC, datetime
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
from tradebot.execution.atr_evidence_adapter import (
    AtrEvidenceAdapter,
    AtrEvidenceAdapterIntegrityError,
)

SYMBOL = "GLD"
TIMEFRAME = Timeframe(amount=4, unit=TimeframeUnit.HOUR, anchor=AnchorMode.SESSION_OPEN)
DECISION_TIME = datetime(2026, 7, 20, 16, 0, tzinfo=UTC)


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


class _FakeAtrSource:
    def __init__(self, evidence: AtrEvidence | object) -> None:
        self._evidence = evidence

    def get_atr_evidence(self, *, symbol, timeframe, decision_time, bar_identity, atr_period):
        return self._evidence


def _acquire_kwargs(**overrides):
    fields = dict(
        symbol=SYMBOL,
        timeframe=TIMEFRAME,
        decision_time=DECISION_TIME,
        bar_identity=build_bar_identity(_bar()),
        atr_period=14,
    )
    fields.update(overrides)
    return fields


def test_acquire_returns_the_sources_matching_evidence():
    evidence = _evidence()
    adapter = AtrEvidenceAdapter(_FakeAtrSource(evidence))
    result = adapter.acquire(**_acquire_kwargs())
    assert result == evidence


def test_acquire_rejects_evidence_for_a_different_symbol():
    evidence = _evidence(symbol=SYMBOL)
    adapter = AtrEvidenceAdapter(_FakeAtrSource(evidence))
    with pytest.raises(AtrEvidenceAdapterIntegrityError):
        adapter.acquire(**_acquire_kwargs(symbol="QQQ"))


def test_acquire_rejects_evidence_for_a_different_bar_identity():
    evidence = _evidence()
    adapter = AtrEvidenceAdapter(_FakeAtrSource(evidence))
    with pytest.raises(AtrEvidenceAdapterIntegrityError):
        adapter.acquire(**_acquire_kwargs(bar_identity="bar-" + "0" * 64))


def test_acquire_rejects_evidence_for_a_different_atr_period():
    evidence = _evidence(atr_period=14)
    adapter = AtrEvidenceAdapter(_FakeAtrSource(evidence))
    with pytest.raises(AtrEvidenceAdapterIntegrityError):
        adapter.acquire(**_acquire_kwargs(atr_period=20))


def test_acquire_rejects_a_non_atr_evidence_return_value():
    class _NotEvidence:
        pass

    adapter = AtrEvidenceAdapter(_FakeAtrSource(_NotEvidence()))
    with pytest.raises(AtrEvidenceAdapterIntegrityError):
        adapter.acquire(**_acquire_kwargs())
