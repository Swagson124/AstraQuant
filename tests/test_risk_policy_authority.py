"""Phase 7B Slice 8 — evaluator-version authority.

Tests for tradebot.risk.policy_authority: the one place that decides whether
an evaluator_version is the exact integer this codebase is authorized to run
against.
"""

from __future__ import annotations

import json
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.core.config import DEFAULT_CONFIG_DIR, RiskConfig, load_risk_config
from tradebot.risk.policy_authority import (
    LATEST_POLICY_CONTENT_SCHEMA_VERSION,
    POLICY_CONTENT_SCHEMA_VERSION_V1,
    POLICY_CONTENT_SCHEMA_VERSION_V2,
    SUPPORTED_POLICY_CONTENT_SCHEMA_VERSIONS,
    SUPPORTED_RISK_EVALUATOR_VERSION,
    InvalidRiskPolicyError,
    PolicyVerificationError,
    UnsupportedPolicyContentSchemaVersionError,
    UnsupportedRiskEvaluatorVersionError,
    build_canonical_policy,
    require_supported_evaluator_version,
    require_supported_policy_content_schema_version,
    verify_persisted_policy,
)

_HISTORICAL_V1_POLICY_HASH = "dee111259795b92855b0ca9a92ab571afa5579799e43dc69a20d2b652228ade1"
"""The exact SHA-256 committed at base commit 231cf10, before the Phase 7
policy-fast slice added ``risk_on_symbols`` — this literal must never
change; it is what proves schema version 1 replays forever."""

_CURRENT_V2_POLICY_HASH = "df6f78e0d5a741b8d84b57af5984cd0b874745183fb0a5d15b7dedff587486b9"
"""The schema-version-2 hash for the real committed config/risk.yaml
(includes risk_on_symbols)."""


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


def test_schema_version_constants_are_exactly_one_and_two():
    assert POLICY_CONTENT_SCHEMA_VERSION_V1 == 1
    assert POLICY_CONTENT_SCHEMA_VERSION_V2 == 2
    assert LATEST_POLICY_CONTENT_SCHEMA_VERSION == POLICY_CONTENT_SCHEMA_VERSION_V2
    assert SUPPORTED_POLICY_CONTENT_SCHEMA_VERSIONS == frozenset({1, 2})


def test_require_supported_policy_content_schema_version_accepts_supported_versions():
    assert require_supported_policy_content_schema_version(1) == 1
    assert require_supported_policy_content_schema_version(2) == 2


@pytest.mark.parametrize("value", [0, -1, 3, 1_000_000, True, False, "1", "one", 1.0, 2.0])
def test_require_supported_policy_content_schema_version_rejects_every_other_value(value):
    with pytest.raises(UnsupportedPolicyContentSchemaVersionError):
        require_supported_policy_content_schema_version(value)


def test_canonical_policy_defaults_to_latest_schema_version():
    evidence = build_canonical_policy(load_risk_config(DEFAULT_CONFIG_DIR), evaluator_version=1)

    assert evidence.schema_version == LATEST_POLICY_CONTENT_SCHEMA_VERSION == 2
    assert evidence.evaluator_version == 1
    assert evidence.policy_hash == _CURRENT_V2_POLICY_HASH
    assert '"schema_version":2' in evidence.canonical_policy_json
    assert '"evaluator_version":1' in evidence.canonical_policy_json
    assert '"risk_on_symbols":["BTC/USD"]' in evidence.canonical_policy_json


def test_canonical_policy_schema_version_one_reproduces_historical_committed_hash():
    """The exact byte-for-byte hash committed at base commit 231cf10 (before
    risk_on_symbols existed) must still verify forever under schema version
    1 -- proving replay of historical evidence is preserved, not rewritten."""
    evidence = build_canonical_policy(
        load_risk_config(DEFAULT_CONFIG_DIR),
        evaluator_version=1,
        schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1,
    )

    assert evidence.schema_version == POLICY_CONTENT_SCHEMA_VERSION_V1 == 1
    assert evidence.evaluator_version == 1
    assert evidence.policy_hash == _HISTORICAL_V1_POLICY_HASH
    assert '"schema_version":1' in evidence.canonical_policy_json
    assert '"evaluator_version":1' in evidence.canonical_policy_json
    assert "risk_on_symbols" not in evidence.canonical_policy_json


def test_schema_version_one_rejects_non_default_risk_on_symbols():
    """Schema version 1 predates risk_on_symbols entirely -- it must never
    silently drop a real, non-default policy difference from the hash it
    produces."""
    base = load_risk_config(DEFAULT_CONFIG_DIR)
    changed = base.model_copy(update={"risk_on_symbols": ("BTC/USD", "GLD")})

    with pytest.raises(InvalidRiskPolicyError, match="risk_on_symbols"):
        build_canonical_policy(
            changed, evaluator_version=1, schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1
        )


def test_schema_version_one_implicit_risk_on_symbols_is_frozen_not_the_live_model_default():
    """Schema version 1's "predates risk_on_symbols" contract must be pinned
    to the exact historical literal ``("BTC/USD",)`` forever -- never to
    whatever ``RiskConfig.model_fields["risk_on_symbols"].default`` happens
    to be at import time. Mutating the live field default (as a later,
    unrelated config change might) must not silently change what schema
    version 1 accepts or rejects."""
    base = load_risk_config(DEFAULT_CONFIG_DIR)
    assert base.risk_on_symbols == ("BTC/USD",)

    field_info = RiskConfig.model_fields["risk_on_symbols"]
    original_default = field_info.default
    field_info.default = ("BTC/USD", "GLD")
    try:
        # The live model default changed, but schema version 1 must still
        # accept the frozen historical ("BTC/USD",) value -- the check is
        # not keyed off the (now different) live default at all.
        evidence = build_canonical_policy(
            base, evaluator_version=1, schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1
        )
        assert evidence.policy_hash == _HISTORICAL_V1_POLICY_HASH

        # A value that matches the newly mutated *live* default, but not
        # the frozen historical literal, must still be rejected.
        changed = base.model_copy(update={"risk_on_symbols": ("BTC/USD", "GLD")})
        with pytest.raises(InvalidRiskPolicyError, match="risk_on_symbols"):
            build_canonical_policy(
                changed, evaluator_version=1, schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1
            )
    finally:
        field_info.default = original_default


def test_schema_versions_one_and_two_of_the_same_policy_disagree():
    base = load_risk_config(DEFAULT_CONFIG_DIR)
    v1 = build_canonical_policy(base, 1, schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1)
    v2 = build_canonical_policy(base, 1, schema_version=POLICY_CONTENT_SCHEMA_VERSION_V2)

    assert v1.policy_hash != v2.policy_hash
    assert v1.canonical_policy_json != v2.canonical_policy_json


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
        schema_version=2,
        evaluator_version=1,
    )

    assert actual == expected
    with pytest.raises(ValidationError):
        actual.policy_hash = "0" * 64


def test_persisted_policy_round_trip_of_historical_schema_version_one_evidence():
    expected = build_canonical_policy(
        load_risk_config(DEFAULT_CONFIG_DIR), 1, schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1
    )
    actual = verify_persisted_policy(
        expected.canonical_policy_json,
        expected.policy_hash,
        schema_version=1,
        evaluator_version=1,
    )

    assert actual == expected
    assert actual.policy_hash == _HISTORICAL_V1_POLICY_HASH


def test_verify_persisted_policy_reconstructs_frozen_v1_literal_despite_changed_live_default():
    """Independent review finding: verify_persisted_policy must reconstruct
    historical schema-version-1 evidence using the frozen v1
    risk_on_symbols literal even if a future live RiskConfig default
    changes -- not silently fail (or silently verify against the wrong
    content) because RiskConfig.model_validate would otherwise fill the
    field absent from a v1 payload with whatever the live default happens
    to be at verification time."""
    base = load_risk_config(DEFAULT_CONFIG_DIR)
    expected = build_canonical_policy(
        base, evaluator_version=1, schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1
    )
    assert expected.policy_hash == _HISTORICAL_V1_POLICY_HASH
    assert "risk_on_symbols" not in expected.canonical_policy_json

    field_info = RiskConfig.model_fields["risk_on_symbols"]
    original_default = field_info.default
    field_info.default = ("BTC/USD", "GLD")
    try:
        actual = verify_persisted_policy(
            expected.canonical_policy_json,
            expected.policy_hash,
            schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1,
            evaluator_version=1,
        )
    finally:
        field_info.default = original_default

    assert actual == expected
    assert actual.risk_config.risk_on_symbols == ("BTC/USD",)
    assert actual.policy_hash == _HISTORICAL_V1_POLICY_HASH


def test_verify_persisted_policy_rejects_v1_payload_smuggling_risk_on_symbols():
    """A genuine schema-version-1 payload's risk_config JSON object never
    contains risk_on_symbols at all (see build_canonical_policy) -- a
    persisted row that does must be tampered/malformed, not silently
    accepted with the smuggled value substituted in for the frozen v1
    literal."""
    expected = build_canonical_policy(
        load_risk_config(DEFAULT_CONFIG_DIR),
        evaluator_version=1,
        schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1,
    )
    payload = json.loads(expected.canonical_policy_json)
    payload["risk_config"]["risk_on_symbols"] = ["BTC/USD"]
    tampered_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))

    with pytest.raises(PolicyVerificationError, match="risk_on_symbols"):
        verify_persisted_policy(
            tampered_json,
            expected.policy_hash,
            schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1,
            evaluator_version=1,
        )


@pytest.mark.parametrize(
    ("transform", "match"),
    [
        (
            lambda evidence: (evidence.canonical_policy_json + " ", evidence.policy_hash, 2, 1),
            "canonical",
        ),
        (
            lambda evidence: (
                evidence.canonical_policy_json.replace(
                    '"schema_version":2', '"schema_version":2,"schema_version":2'
                ),
                evidence.policy_hash,
                2,
                1,
            ),
            "duplicate",
        ),
        (lambda evidence: (evidence.canonical_policy_json, "0" * 64, 2, 1), "hash"),
        (lambda evidence: (evidence.canonical_policy_json, evidence.policy_hash, 1, 1), "schema"),
        (
            lambda evidence: (evidence.canonical_policy_json, evidence.policy_hash, 2, 2),
            "evaluator",
        ),
        (
            lambda evidence: (evidence.canonical_policy_json, evidence.policy_hash, 3, 1),
            "schema",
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
