"""Authority for the one risk-evaluator version this codebase is allowed to
run against, and for every policy-content schema version this codebase can
still verify.

Pure module: no SQLite, filesystem, environment, network, or clock I/O, and
no dependency on execution/ or brokers/ (tests/test_architecture_boundaries.py
enforces this). It exists so "which evaluator version may this process trust"
is answered in exactly one place, with explicit type/value checks rather than
coercion or bare ``assert`` — the latter would silently disappear under
``python -O`` (PYTHONOPTIMIZE strips assert statements), which is
unacceptable for a safety gate.

**Policy-content schema versioning.** ``RiskConfig`` itself is not frozen in
shape forever — the Phase 7 policy-fast slice added ``risk_on_symbols`` — but
a policy's canonical JSON/hash *is* forever, because it is what every
already-persisted ``risk_policy_snapshots`` row's ``policy_hash`` proves.
Silently folding a newly added ``RiskConfig`` field into "the" canonical
payload (as the Phase 7 policy-fast slice's first cut did, before this
remediation) breaks that promise: an old row stamped ``schema_version=1``
can no longer replay to its own historically committed hash, because
"schema version 1" would retroactively mean two different JSON shapes.
Each policy-content schema version therefore owns its own fixed, explicit
``risk_config`` field list (below) — never "every field ``RiskConfig``
happens to declare today" — so a schema version's canonical bytes can never
change after the fact, only a new schema version can extend the shape.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import re
from typing import Any

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from tradebot.core.config import RiskConfig

POLICY_CONTENT_SCHEMA_VERSION_V1 = 1
"""The original policy-content schema (Phase 7B Slice 8): every RiskConfig
field that existed before the Phase 7 policy-fast slice — deliberately
excludes ``risk_on_symbols``, forever, regardless of what value a supplied
RiskConfig instance carries for that field. Frozen: never edit this tuple."""

POLICY_CONTENT_SCHEMA_VERSION_V2 = 2
"""The current policy-content schema (Phase 7 policy-fast slice
remediation): schema version 1's fields plus ``risk_on_symbols``."""

LATEST_POLICY_CONTENT_SCHEMA_VERSION = POLICY_CONTENT_SCHEMA_VERSION_V2
"""The schema version this codebase builds *new* canonical policy evidence
at. Never use this to verify already-persisted evidence — that must always
use the evidence's own persisted ``schema_version`` column, whatever it is,
so historical rows keep verifying forever."""

_POLICY_CONTENT_SCHEMA_VERSION_V1_FIELDS: tuple[str, ...] = (
    "risk_per_trade_pct",
    "hard_stop_required",
    "never_increase_risk_after_loss",
    "never_scale_up_after_wins",
    "per_position_max_pct",
    "gross_exposure_max_pct",
    "spy_qqq_combined_open_risk_max_pct",
    "daily_loss_limit_pct",
    "max_drawdown_circuit_breaker_pct",
    "risk_on_correlation_rule",
    "kill_switch_enabled",
    "min_order_notional_usd",
)
_POLICY_CONTENT_SCHEMA_VERSION_V2_FIELDS: tuple[str, ...] = (
    *_POLICY_CONTENT_SCHEMA_VERSION_V1_FIELDS,
    "risk_on_symbols",
)

_SCHEMA_VERSION_RISK_CONFIG_FIELDS: dict[int, tuple[str, ...]] = {
    POLICY_CONTENT_SCHEMA_VERSION_V1: _POLICY_CONTENT_SCHEMA_VERSION_V1_FIELDS,
    POLICY_CONTENT_SCHEMA_VERSION_V2: _POLICY_CONTENT_SCHEMA_VERSION_V2_FIELDS,
}

SUPPORTED_POLICY_CONTENT_SCHEMA_VERSIONS = frozenset(_SCHEMA_VERSION_RISK_CONFIG_FIELDS)

_POLICY_CONTENT_SCHEMA_VERSION_V1_IMPLICIT_RISK_ON_SYMBOLS: tuple[str, ...] = ("BTC/USD",)
"""The exact, frozen historical ``risk_on_symbols`` value schema version 1's
"predates ``risk_on_symbols``" contract assumes -- a literal, never derived
from ``RiskConfig.model_fields["risk_on_symbols"].default`` (the live,
mutable field default). Reading the live default here would silently change
what schema version 1 accepts if that default is ever changed for a later
config revision, even though schema version 1's own byte content never
includes ``risk_on_symbols`` at all and must mean exactly one fixed thing
forever. Never edit this literal."""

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


class RiskPolicyAuthorityError(ValueError):
    """Base class for typed canonical-policy authority failures."""


class InvalidRiskPolicyError(RiskPolicyAuthorityError):
    """Raised when supplied policy content cannot become canonical policy."""


class PolicyVerificationError(RiskPolicyAuthorityError):
    """Raised when persisted policy evidence is malformed or inconsistent."""


class UnsupportedPolicyContentSchemaVersionError(RiskPolicyAuthorityError):
    """Raised by ``require_supported_policy_content_schema_version`` for any
    value other than one of the exact integers in
    ``SUPPORTED_POLICY_CONTENT_SCHEMA_VERSIONS``."""

    def __init__(self, value: object) -> None:
        self.value = value
        self.supported_versions = SUPPORTED_POLICY_CONTENT_SCHEMA_VERSIONS
        super().__init__(
            f"unsupported policy content schema version {value!r}; this codebase can only "
            f"build or verify schema versions {sorted(SUPPORTED_POLICY_CONTENT_SCHEMA_VERSIONS)!r}"
        )


def require_supported_policy_content_schema_version(value: object) -> int:
    """Return ``value`` unchanged only when it is exactly one of the
    currently-supported policy-content schema version integers.

    Never coerces, matching ``require_supported_evaluator_version``'s own
    contract: a ``bool`` (an ``int`` subclass), a numerically-equal
    ``float``/``str``, or any integer outside
    ``SUPPORTED_POLICY_CONTENT_SCHEMA_VERSIONS`` is rejected.
    """
    if type(value) is not int or value not in SUPPORTED_POLICY_CONTENT_SCHEMA_VERSIONS:
        raise UnsupportedPolicyContentSchemaVersionError(value)
    return value


def _canonical_components(
    policy: object, evaluator_version: object, schema_version: object
) -> tuple[RiskConfig, str, str]:
    require_supported_evaluator_version(evaluator_version)
    require_supported_policy_content_schema_version(schema_version)
    if not isinstance(policy, RiskConfig):
        raise InvalidRiskPolicyError("policy must be a RiskConfig instance")
    try:
        dumped = policy.model_dump()
        canonical_fields = {name: dumped[name] for name in RiskConfig.model_fields}
        canonical_policy = RiskConfig.model_validate(canonical_fields)
    except (AttributeError, KeyError, TypeError, ValueError, ValidationError) as exc:
        raise InvalidRiskPolicyError("policy violates canonical RiskConfig semantics") from exc
    if (
        schema_version == POLICY_CONTENT_SCHEMA_VERSION_V1
        and canonical_policy.risk_on_symbols
        != _POLICY_CONTENT_SCHEMA_VERSION_V1_IMPLICIT_RISK_ON_SYMBOLS
    ):
        raise InvalidRiskPolicyError(
            "policy content schema version 1 predates risk_on_symbols and can only represent "
            f"its own frozen historical value "
            f"{_POLICY_CONTENT_SCHEMA_VERSION_V1_IMPLICIT_RISK_ON_SYMBOLS!r}, "
            f"got {canonical_policy.risk_on_symbols!r}"
        )
    payload_field_names = _SCHEMA_VERSION_RISK_CONFIG_FIELDS[schema_version]
    if set(payload_field_names) - set(RiskConfig.model_fields):
        raise InvalidRiskPolicyError(
            "policy content schema version field registry has drifted from RiskConfig's own "
            "declared fields"
        )
    try:
        full_risk_config_dump = canonical_policy.model_dump()
        payload_risk_config = {name: full_risk_config_dump[name] for name in payload_field_names}
        payload = {
            "schema_version": schema_version,
            "evaluator_version": evaluator_version,
            "risk_config": payload_risk_config,
        }
        canonical_json = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (AttributeError, KeyError, TypeError, ValueError, ValidationError) as exc:
        raise InvalidRiskPolicyError("policy violates canonical RiskConfig semantics") from exc
    policy_hash = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    return canonical_policy, canonical_json, policy_hash


class CanonicalRiskPolicy(BaseModel):
    """Immutable, self-verifying canonical risk-policy evidence."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: int
    evaluator_version: int
    risk_config: RiskConfig
    canonical_policy_json: str
    policy_hash: str

    @model_validator(mode="after")
    def _verify_content(self) -> CanonicalRiskPolicy:
        if (
            type(self.schema_version) is not int
            or self.schema_version not in SUPPORTED_POLICY_CONTENT_SCHEMA_VERSIONS
        ):
            raise ValueError("unsupported canonical policy schema version")
        canonical_policy, canonical_json, policy_hash = _canonical_components(
            self.risk_config, self.evaluator_version, self.schema_version
        )
        if type(self.risk_config) is not RiskConfig or self.risk_config != canonical_policy:
            raise ValueError("risk_config is not exact canonical RiskConfig evidence")
        if self.canonical_policy_json != canonical_json:
            raise ValueError("canonical_policy_json disagrees with canonical policy content")
        if not hmac.compare_digest(self.policy_hash, policy_hash):
            raise ValueError("policy_hash disagrees with canonical policy content")
        return self


def build_canonical_policy(
    policy: object,
    evaluator_version: object,
    *,
    schema_version: object = LATEST_POLICY_CONTENT_SCHEMA_VERSION,
) -> CanonicalRiskPolicy:
    """Validate and derive one canonical versioned policy payload, at
    ``schema_version`` (default: :data:`LATEST_POLICY_CONTENT_SCHEMA_VERSION`,
    the version this codebase builds all new evidence at). Pass an explicit
    older ``POLICY_CONTENT_SCHEMA_VERSION_V*`` only to reproduce or verify a
    historically persisted evidence's exact bytes — never for new evidence.
    """
    canonical_policy, canonical_json, policy_hash = _canonical_components(
        policy, evaluator_version, schema_version
    )
    return CanonicalRiskPolicy(
        schema_version=schema_version,
        evaluator_version=evaluator_version,
        risk_config=canonical_policy,
        canonical_policy_json=canonical_json,
        policy_hash=policy_hash,
    )


class _DuplicatePolicyKeyError(ValueError):
    pass


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise _DuplicatePolicyKeyError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def verify_persisted_policy(
    canonical_policy_json: object,
    policy_hash: object,
    *,
    schema_version: object,
    evaluator_version: object,
) -> CanonicalRiskPolicy:
    """Reconstruct and verify persisted trigger-bound policy evidence.

    For a schema-version-1 row, ``risk_on_symbols`` is always reconstructed
    as the frozen historical literal
    :data:`_POLICY_CONTENT_SCHEMA_VERSION_V1_IMPLICIT_RISK_ON_SYMBOLS`, never
    from ``RiskConfig``'s own live field default -- a later, unrelated
    change to that live default must never change whether an
    already-persisted v1 row still verifies against its own historically
    committed hash.
    """
    if type(canonical_policy_json) is not str:
        raise PolicyVerificationError("canonical policy JSON must be exact text")
    if type(policy_hash) is not str or re.fullmatch(r"[0-9a-f]{64}", policy_hash) is None:
        raise PolicyVerificationError("policy hash must be lowercase SHA-256 text")
    try:
        require_supported_policy_content_schema_version(schema_version)
    except UnsupportedPolicyContentSchemaVersionError as exc:
        raise PolicyVerificationError("unsupported persisted policy schema version") from exc
    try:
        require_supported_evaluator_version(evaluator_version)
    except UnsupportedRiskEvaluatorVersionError as exc:
        raise PolicyVerificationError("unsupported persisted evaluator version") from exc
    try:
        payload = json.loads(
            canonical_policy_json,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=lambda value: (_ for _ in ()).throw(
                ValueError(f"non-finite JSON constant {value!r}")
            ),
        )
    except _DuplicatePolicyKeyError as exc:
        raise PolicyVerificationError("duplicate key in canonical policy JSON") from exc
    except (json.JSONDecodeError, TypeError, ValueError) as exc:
        raise PolicyVerificationError("malformed canonical policy JSON") from exc
    if type(payload) is not dict or set(payload) != {
        "schema_version",
        "evaluator_version",
        "risk_config",
    }:
        raise PolicyVerificationError("canonical policy JSON has an invalid top-level shape")
    if type(payload["schema_version"]) is not int or payload["schema_version"] != schema_version:
        raise PolicyVerificationError("embedded and stored policy schema versions disagree")
    if (
        type(payload["evaluator_version"]) is not int
        or payload["evaluator_version"] != evaluator_version
    ):
        raise PolicyVerificationError("embedded and stored evaluator versions disagree")
    if type(payload["risk_config"]) is not dict:
        raise PolicyVerificationError("persisted risk_config must be a JSON object")
    risk_config_payload = dict(payload["risk_config"])
    if schema_version == POLICY_CONTENT_SCHEMA_VERSION_V1:
        # Schema version 1's own payload never carries risk_on_symbols at
        # all -- RiskConfig.model_validate would otherwise silently fill
        # the field with whatever RiskConfig.model_fields["risk_on_symbols"]
        # .default happens to be *right now*, not the frozen historical
        # value schema version 1 has always meant. A future, unrelated
        # config change to that live default must never change what an
        # already-persisted v1 row reconstructs to, or it can no longer
        # replay to its own historically committed hash.
        if "risk_on_symbols" in risk_config_payload:
            raise PolicyVerificationError(
                "schema version 1 persisted risk_config must not carry risk_on_symbols"
            )
        risk_config_payload["risk_on_symbols"] = list(
            _POLICY_CONTENT_SCHEMA_VERSION_V1_IMPLICIT_RISK_ON_SYMBOLS
        )
    try:
        risk_config = RiskConfig.model_validate(risk_config_payload)
        evidence = build_canonical_policy(
            risk_config, evaluator_version, schema_version=schema_version
        )
    except (
        ValidationError,
        InvalidRiskPolicyError,
        UnsupportedRiskEvaluatorVersionError,
        UnsupportedPolicyContentSchemaVersionError,
    ) as exc:
        raise PolicyVerificationError("persisted risk_config is invalid") from exc
    if canonical_policy_json != evidence.canonical_policy_json:
        raise PolicyVerificationError("persisted policy JSON is not canonical")
    if not hmac.compare_digest(policy_hash, evidence.policy_hash):
        raise PolicyVerificationError("persisted policy hash disagrees with canonical content")
    return evidence
