"""Phase 7B Slice 8 — evaluator-version authority.

Tests for tradebot.risk.policy_authority: the one place that decides whether
an evaluator_version is the exact integer this codebase is authorized to run
against.
"""

from __future__ import annotations

import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.core.config import DEFAULT_CONFIG_DIR, RiskConfig, load_risk_config
from tradebot.risk.policy_authority import (
    POLICY_CONTENT_SCHEMA_VERSION,
    SUPPORTED_RISK_EVALUATOR_VERSION,
    InvalidRiskPolicyError,
    PolicyVerificationError,
    UnsupportedRiskEvaluatorVersionError,
    build_canonical_policy,
    require_supported_evaluator_version,
    verify_persisted_policy,
)


def test_supported_version_constant_is_exactly_one():
    assert SUPPORTED_RISK_EVALUATOR_VERSION == 1
    assert type(SUPPORTED_RISK_EVALUATOR_VERSION) is int


def test_accepts_exact_supported_version():
    assert require_supported_evaluator_version(1) == 1


def test_rejects_deceptive_integer_subclass():
    class DeceptiveInt(int):
        def __ne__(self, other):
            return False

    value = DeceptiveInt(2)
    with pytest.raises(UnsupportedRiskEvaluatorVersionError):
        require_supported_evaluator_version(value)


@pytest.mark.parametrize(
    "value",
    [0, -1, -100, 2, 3, 1_000_000_000_000, True, False, "1", "one", 1.0, float("nan")],
)
def test_rejects_every_unsupported_value(value):
    with pytest.raises(UnsupportedRiskEvaluatorVersionError):
        require_supported_evaluator_version(value)


def test_exception_payload_carries_the_rejected_value_and_supported_version():
    with pytest.raises(UnsupportedRiskEvaluatorVersionError) as excinfo:
        require_supported_evaluator_version(2)
    assert excinfo.value.value == 2
    assert excinfo.value.supported_version == SUPPORTED_RISK_EVALUATOR_VERSION


def test_module_has_no_import_side_effects_beyond_pure_python():
    """A purity smoke test at the unit level — the full boundary sweep (no
    execution/brokers imports, no I/O) lives in
    tests/test_architecture_boundaries.py."""
    import tradebot.risk.policy_authority as module

    assert not hasattr(module, "sqlite3")
    assert not hasattr(module, "os")


def test_enforced_under_optimized_mode(tmp_path):
    """python -O strips assert statements — proves this module uses none
    for its enforcement and stays active."""
    script = textwrap.dedent("""
        import sys
        sys.path.insert(0, {src!r})
        from tradebot.risk.policy_authority import (
            require_supported_evaluator_version,
            UnsupportedRiskEvaluatorVersionError,
        )

        assert require_supported_evaluator_version(1) == 1

        try:
            require_supported_evaluator_version(2)
        except UnsupportedRiskEvaluatorVersionError:
            pass
        else:
            raise SystemExit("expected UnsupportedRiskEvaluatorVersionError for 2")

        try:
            require_supported_evaluator_version(True)
        except UnsupportedRiskEvaluatorVersionError:
            pass
        else:
            raise SystemExit("expected UnsupportedRiskEvaluatorVersionError for True")

        print("OK")
        """).format(src=str(Path(__file__).resolve().parents[1] / "src"))
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


def test_canonical_policy_preserves_committed_version_one_content():
    evidence = build_canonical_policy(load_risk_config(DEFAULT_CONFIG_DIR), evaluator_version=1)

    assert evidence.schema_version == POLICY_CONTENT_SCHEMA_VERSION == 1
    assert evidence.evaluator_version == 1
    assert (
        evidence.policy_hash == "67ab7d68f1864fb433d7e3e2c6d9a5fef4b995d8c8b3119c4e05766020b8ab90"
    )
    assert '"schema_version":1' in evidence.canonical_policy_json
    assert '"evaluator_version":1' in evidence.canonical_policy_json


def test_canonical_policy_ignores_subclass_only_fields_like_signal_intake_does():
    class ExtendedRiskConfig(RiskConfig):
        ignored: str = "not policy"

    base = load_risk_config(DEFAULT_CONFIG_DIR)
    extended = ExtendedRiskConfig(**base.model_dump())

    assert build_canonical_policy(extended, 1) == build_canonical_policy(base, 1)


def test_canonical_policy_revalidates_unsafe_model_construction():
    base = load_risk_config(DEFAULT_CONFIG_DIR)
    missing = RiskConfig.model_construct(risk_per_trade_pct=base.risk_per_trade_pct)
    nonfinite = RiskConfig.model_construct(
        **(base.model_dump() | {"risk_per_trade_pct": float("nan")})
    )

    with pytest.raises(InvalidRiskPolicyError):
        build_canonical_policy(missing, 1)
    with pytest.raises(InvalidRiskPolicyError):
        build_canonical_policy(nonfinite, 1)


def test_persisted_policy_round_trip_returns_frozen_verified_evidence():
    expected = build_canonical_policy(load_risk_config(DEFAULT_CONFIG_DIR), 1)
    actual = verify_persisted_policy(
        expected.canonical_policy_json,
        expected.policy_hash,
        schema_version=1,
        evaluator_version=1,
    )

    assert actual == expected
    with pytest.raises(ValidationError):
        actual.policy_hash = "0" * 64


@pytest.mark.parametrize(
    ("transform", "match"),
    [
        (
            lambda evidence: (evidence.canonical_policy_json + " ", evidence.policy_hash, 1, 1),
            "canonical",
        ),
        (
            lambda evidence: (
                evidence.canonical_policy_json.replace(
                    '"schema_version":1', '"schema_version":1,"schema_version":1'
                ),
                evidence.policy_hash,
                1,
                1,
            ),
            "duplicate",
        ),
        (lambda evidence: (evidence.canonical_policy_json, "0" * 64, 1, 1), "hash"),
        (lambda evidence: (evidence.canonical_policy_json, evidence.policy_hash, 2, 1), "schema"),
        (
            lambda evidence: (evidence.canonical_policy_json, evidence.policy_hash, 1, 2),
            "evaluator",
        ),
        (
            lambda evidence: (evidence.canonical_policy_json, evidence.policy_hash, True, 1),
            "schema",
        ),
    ],
)
def test_persisted_policy_rejects_noncanonical_or_disagreeing_evidence(transform, match):
    expected = build_canonical_policy(load_risk_config(DEFAULT_CONFIG_DIR), 1)
    canonical_json, policy_hash, schema_version, evaluator_version = transform(expected)

    with pytest.raises(PolicyVerificationError, match=match):
        verify_persisted_policy(
            canonical_json,
            policy_hash,
            schema_version=schema_version,
            evaluator_version=evaluator_version,
        )
