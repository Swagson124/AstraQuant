"""Authority for the one risk-evaluator version this codebase is allowed to
run against.

Pure module: no SQLite, filesystem, environment, network, or clock I/O, and
no dependency on execution/ or brokers/ (tests/test_architecture_boundaries.py
enforces this). It exists so "which evaluator version may this process trust"
is answered in exactly one place, with explicit type/value checks rather than
coercion or bare ``assert`` — the latter would silently disappear under
``python -O`` (PYTHONOPTIMIZE strips assert statements), which is
unacceptable for a safety gate.
"""

from __future__ import annotations

SUPPORTED_RISK_EVALUATOR_VERSION = 1


class UnsupportedRiskEvaluatorVersionError(Exception):
    """Raised by ``require_supported_evaluator_version`` for any value other
    than the exact integer ``SUPPORTED_RISK_EVALUATOR_VERSION``."""

    def __init__(self, value: object) -> None:
        self.value = value
        self.supported_version = SUPPORTED_RISK_EVALUATOR_VERSION
        super().__init__(
            f"unsupported risk evaluator version {value!r}; this codebase is only "
            f"authorized to run evaluator version {SUPPORTED_RISK_EVALUATOR_VERSION!r}"
        )


def require_supported_evaluator_version(value: object) -> int:
    """Return ``value`` unchanged only when it is exactly the integer
    ``SUPPORTED_RISK_EVALUATOR_VERSION``.

    Never coerces: booleans (a ``bool`` is an ``int`` subclass in Python),
    strings, and floats are all rejected even when numerically equal to the
    supported version, because a coerced "1" from a malformed caller is not
    proof the caller actually means the authorized evaluator.
    """
    if type(value) is not int:
        raise UnsupportedRiskEvaluatorVersionError(value)
    if value != SUPPORTED_RISK_EVALUATOR_VERSION:
        raise UnsupportedRiskEvaluatorVersionError(value)
    return value
