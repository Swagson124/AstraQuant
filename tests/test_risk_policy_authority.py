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

from tradebot.risk.policy_authority import (
    SUPPORTED_RISK_EVALUATOR_VERSION,
    UnsupportedRiskEvaluatorVersionError,
    require_supported_evaluator_version,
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
