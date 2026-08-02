"""Tests for tradebot.core.market_context: the pure, self-verifying
MarketContextBarEvidence producer/verifier (Phase 7B Slice 13, Task 3)."""

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from tradebot.core.identity import build_bar_identity
from tradebot.core.market_context import (
    MARKET_CONTEXT_EVIDENCE_SCHEMA_VERSION,
    MarketContextBarEvidence,
)
from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit

SYMBOL = "SPY"
TIMEFRAME = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
START = datetime(2026, 7, 19, 13, 30, tzinfo=UTC)
END = datetime(2026, 7, 19, 13, 45, tzinfo=UTC)


def _make_bar(**overrides: object) -> Bar:
    fields: dict[str, object] = {
        "symbol": SYMBOL,
        "timeframe": TIMEFRAME,
        "start": START,
        "end": END,
        "open": 100.0,
        "high": 101.5,
        "low": 99.5,
        "close": 101.0,
        "volume": 12345.0,
        "is_partial": False,
    }
    fields.update(overrides)
    return Bar(**fields)


def _make_evidence(**overrides: object) -> MarketContextBarEvidence:
    bar = overrides.pop("bar", None) or _make_bar()
    fields: dict[str, object] = {
        "schema_version": MARKET_CONTEXT_EVIDENCE_SCHEMA_VERSION,
        "symbol": SYMBOL,
        "timeframe": TIMEFRAME,
        "decision_time": END,
        "bar": bar,
    }
    if "bar_identity" not in overrides:
        fields["bar_identity"] = build_bar_identity(bar)
    fields.update(overrides)
    return MarketContextBarEvidence(**fields)


# --- valid construction ---


def test_valid_construction_from_real_bar_succeeds():
    evidence = _make_evidence()
    assert evidence.symbol == SYMBOL
    assert evidence.timeframe == TIMEFRAME
    assert evidence.decision_time == END
    assert evidence.bar_identity == build_bar_identity(evidence.bar)


# --- symbol/timeframe/decision_time agreement with the bar ---


def test_symbol_disagreeing_with_bar_symbol_rejected():
    bar = _make_bar(symbol="QQQ")
    with pytest.raises(ValidationError, match="symbol"):
        _make_evidence(bar=bar, bar_identity=build_bar_identity(bar))


def test_timeframe_disagreeing_with_bar_timeframe_rejected():
    other_timeframe = Timeframe(
        amount=30, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN
    )
    with pytest.raises(ValidationError, match="timeframe"):
        _make_evidence(timeframe=other_timeframe)


def test_decision_time_disagreeing_with_bar_end_rejected():
    other_time = datetime(2026, 7, 19, 14, 0, tzinfo=UTC)
    with pytest.raises(ValidationError, match="decision_time"):
        _make_evidence(decision_time=other_time)


# --- partial bar rejection ---


def test_partial_bar_rejected():
    bar = _make_bar(is_partial=True)
    with pytest.raises(ValidationError, match="partial"):
        _make_evidence(bar=bar, bar_identity=build_bar_identity(bar))


# --- decision_time UTC defense in depth ---


def test_naive_decision_time_rejected():
    with pytest.raises(ValidationError, match="UTC"):
        _make_evidence(decision_time=datetime(2026, 7, 19, 13, 45))


def test_non_utc_decision_time_rejected():
    from datetime import timedelta, timezone

    non_utc = datetime(2026, 7, 19, 9, 45, tzinfo=timezone(timedelta(hours=-4)))
    with pytest.raises(ValidationError, match="UTC"):
        _make_evidence(decision_time=non_utc)


# --- schema_version ---


def test_wrong_schema_version_rejected():
    with pytest.raises(ValidationError, match="schema_version"):
        _make_evidence(schema_version=2)


# --- bar_identity tampering: a caller who arrived at a wrong bar_identity
# (e.g. via model_construct/model_copy on some other evidence and then
# ordinarily constructing a new one with the stale value) must be rejected
# at ordinary construction, exactly like
# ExposureLedgerSnapshot.exposure_ledger_snapshot_identity is ---


def test_bar_identity_disagreeing_with_recomputation_rejected():
    with pytest.raises(ValidationError, match="bar_identity"):
        _make_evidence(bar_identity="bar-" + "0" * 64)


# --- unsafe nested Bar/Timeframe bypass: the self-verifier must not trust a
# caller-constructed nested DTO if ordinary reconstruction would reject it,
# even when a naive bar_identity recomputation from that same tampered bar
# would otherwise "agree" ---


def test_bar_tampered_via_model_copy_with_nonfinite_field_rejected_even_if_identity_agrees():
    bar = _make_bar()
    tampered_bar = bar.model_copy(update={"open": float("nan")})
    # An honest recomputation from the tampered bar would "agree" — proving
    # identity-match alone is not a sufficient defense.
    with pytest.raises(ValidationError):
        _make_evidence(bar=tampered_bar, bar_identity=build_bar_identity(tampered_bar))


def test_bar_tampered_via_model_construct_with_invalid_high_low_invariant_rejected():
    bar = _make_bar()
    values = {name: getattr(bar, name) for name in Bar.model_fields}
    values["high"] = 1.0  # violates high >= max(open, close, low)
    tampered_bar = Bar.model_construct(**values)
    with pytest.raises(ValidationError):
        _make_evidence(bar=tampered_bar, bar_identity=build_bar_identity(tampered_bar))


def test_bar_tampered_via_model_copy_with_non_bool_is_partial_rejected():
    bar = _make_bar()
    tampered_bar = bar.model_copy(update={"is_partial": "yes"})
    with pytest.raises(ValidationError):
        _make_evidence(bar=tampered_bar, bar_identity=build_bar_identity(tampered_bar))


def test_bar_timeframe_tampered_via_model_copy_with_invalid_unit_rejected():
    bar = _make_bar()
    tampered_timeframe = bar.timeframe.model_copy(update={"unit": "bogus_unit"})
    tampered_bar = bar.model_copy(update={"timeframe": tampered_timeframe})
    # build_bar_identity cannot even be honestly recomputed from this
    # tampered bar (its unit no longer has a real .value) — an arbitrary
    # well-formed hash is enough to isolate the nested-timeframe defect.
    with pytest.raises(ValidationError):
        _make_evidence(
            bar=tampered_bar,
            timeframe=tampered_timeframe,
            bar_identity="bar-" + "3" * 64,
        )


def test_bar_not_an_exact_bar_instance_rejected():
    class _FakeBar:
        symbol = SYMBOL
        timeframe = TIMEFRAME
        start = START
        end = END
        open = 100.0
        high = 101.5
        low = 99.5
        close = 101.0
        volume = 12345.0
        is_partial = False

    with pytest.raises(ValidationError):
        _make_evidence(bar=_FakeBar(), bar_identity="bar-" + "2" * 64)


def test_top_level_timeframe_not_an_exact_timeframe_instance_rejected():
    with pytest.raises(ValidationError):
        _make_evidence(timeframe=object())


# --- frozen immutability + extra=forbid ---


def test_evidence_is_frozen_and_rejects_unknown_fields():
    evidence = _make_evidence()
    with pytest.raises(ValidationError):
        evidence.symbol = "QQQ"
    with pytest.raises(ValidationError):
        MarketContextBarEvidence(**evidence.model_dump(), unexpected=True)


# --- Finding 1 regression: accepted evidence must never retain a
# noncanonical unsafe nested Bar merely because a naive bar_identity
# recomputation from its Pydantic-canonicalized reconstruction happens to
# "agree" with the caller-supplied value — the stored evidence.bar itself
# must always satisfy build_bar_identity(evidence.bar) == evidence.bar_identity ---


def test_accepted_evidence_bar_identity_always_matches_recomputation_from_evidence_bar():
    evidence = _make_evidence()
    assert build_bar_identity(evidence.bar) == evidence.bar_identity


def test_unsafe_bar_with_noncanonical_int_ohlcv_cannot_produce_evidence_with_mismatched_identity():
    canonical_bar = _make_bar(open=100, high=102, low=98, close=101, volume=1000)
    # Ordinary Bar construction canonicalizes int OHLCV to float.
    assert type(canonical_bar.open) is float

    unsafe_values = {name: getattr(canonical_bar, name) for name in Bar.model_fields}
    unsafe_values.update(open=100, high=102, low=98, close=101, volume=1000)
    unsafe_bar = Bar.model_construct(**unsafe_values)
    # Genuinely noncanonical: model_construct never runs field validation,
    # so int OHLCV values survive unlike ordinary construction above.
    assert type(unsafe_bar.open) is int

    # A caller who honestly canonicalizes before hashing arrives at exactly
    # this identity — the same one strict reconstruction inside the
    # after-validator would recompute from the unsafe bar.
    canonical_identity = build_bar_identity(canonical_bar)

    try:
        evidence = _make_evidence(bar=unsafe_bar, bar_identity=canonical_identity)
    except ValidationError:
        return  # outright rejection of the type/content disagreement is acceptable too
    assert build_bar_identity(evidence.bar) == evidence.bar_identity
    assert type(evidence.bar.open) is float
    assert type(evidence.bar.high) is float
    assert type(evidence.bar.low) is float
    assert type(evidence.bar.close) is float
    assert type(evidence.bar.volume) is float


# --- Finding 2 regression: schema_version must satisfy strict, exact int
# boundary semantics — coercible values ('1', True, 1.0) reaching the
# after-validator already normalized to int 1 must never pass ---


@pytest.mark.parametrize("bad_schema_version", ["1", True, 1.0])
def test_schema_version_coercible_types_rejected(bad_schema_version):
    with pytest.raises(ValidationError):
        _make_evidence(schema_version=bad_schema_version)


# --- adversarial: nearby symbol/bar_identity/decision_time coercions must
# not weaken the contract now that strict boundary semantics are required ---


def test_symbol_non_str_rejected():
    with pytest.raises(ValidationError):
        _make_evidence(symbol=12345)


def test_bar_identity_non_str_rejected():
    with pytest.raises(ValidationError):
        _make_evidence(bar_identity=12345)


def test_decision_time_iso_string_rejected():
    with pytest.raises(ValidationError):
        _make_evidence(decision_time="2026-07-19T13:45:00+00:00")
