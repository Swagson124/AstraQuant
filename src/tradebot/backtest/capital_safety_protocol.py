"""Single-source ownership of the Phase 9 capital-safety-ineligible protocol:
the durable sidecar filename/schema version, the dedicated process exit
code, and the hash-bound `CapitalSafetyIneligibilityEvidence` shape those
artifacts carry. Moved here (mechanical, no behavioral/schema change) so
that `runner.py` (the CLI composition root) and `validation_models.py` (the
Phase 9 policy/evidence-record module) both depend on this one import-safe
module instead of one depending on the other.

Pure module: no broker SDK, no `os.environ`/`os.getenv`, no network, no
SQLite, no `risk`/`execution` import.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

__all__ = [
    "CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE",
    "CAPITAL_SAFETY_SIDECAR_FILENAME",
    "CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION",
    "CapitalSafetyIneligibilityEvidence",
    "require_sha256_or_none",
]

_SHA256_HEX_PATTERN = re.compile(r"[0-9a-f]{64}")


def require_sha256_or_none(name: str, value: str | None) -> None:
    """Validates that `value` is either `None` or a canonical lowercase
    64-hex SHA-256 digest -- the one shared format rule for the sidecar's
    `validation_run_key_digest`/`validation_candidate_hash` identity-binding
    fields (Phase 9 sidecar substitution remediation), applied identically
    by the sidecar CLI writer (`scripts/run_backtest.py`) and the sidecar
    parent reader (`tradebot.backtest.validation_runner`)."""
    if value is not None and (
        type(value) is not str or _SHA256_HEX_PATTERN.fullmatch(value) is None
    ):
        raise ValueError(
            f"{name} must be None or a canonical lowercase 64-hex SHA-256 digest, got {value!r}"
        )


CAPITAL_SAFETY_SIDECAR_FILENAME = "capital_safety_ineligible.json"
"""The one authoritative definition of the capital-safety-ineligible sidecar
filename -- `scripts.run_backtest` (the CLI writer) and
`tradebot.backtest.validation_runner` (the parent-side reader) both import
this exact name; neither ever hand-rolls its own duplicate literal."""

CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION = 1
"""The one authoritative sidecar schema version -- see
`CAPITAL_SAFETY_SIDECAR_FILENAME`."""

CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE = 3
"""The one authoritative dedicated process exit code -- see
`CAPITAL_SAFETY_SIDECAR_FILENAME`."""


def _require_evidence_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"CapitalSafetyIneligibilityEvidence.{name} must be UTC, got {value!r}")


def _require_evidence_nonblank(name: str, value: str) -> None:
    if type(value) is not str or not value.strip() or value != value.strip():
        raise ValueError(
            f"CapitalSafetyIneligibilityEvidence.{name} must be a non-empty, whitespace-trimmed "
            f"string, got {value!r}"
        )


def _capital_safety_evidence_digest(evidence: CapitalSafetyIneligibilityEvidence) -> str:
    payload = {
        "reason_code": evidence.reason_code,
        "strategy_id": evidence.strategy_id,
        "symbol": evidence.symbol,
        "timeframe": evidence.timeframe,
        "exit_trigger_key": evidence.exit_trigger_key,
        "exit_decision_time": evidence.exit_decision_time.isoformat(),
        "entry_trigger_key": evidence.entry_trigger_key,
        "entry_reservation_id": evidence.entry_reservation_id,
        "entry_decision_time": evidence.entry_decision_time.isoformat(),
        "parent_client_order_id": evidence.parent_client_order_id,
        "quantity_scale": evidence.quantity_scale,
        "requested_quantity": evidence.requested_quantity,
        "filled_quantity": evidence.filled_quantity,
        "remaining_quantity": evidence.remaining_quantity,
        "released_quantity": evidence.released_quantity,
        "closure_position_episode_id": evidence.closure_position_episode_id,
        "closure_closed_at": evidence.closure_closed_at.isoformat(),
        "opening_entry_trigger_key": evidence.opening_entry_trigger_key,
        "intervening_trigger_key": evidence.intervening_trigger_key,
        "protective_close_reservation_id": evidence.protective_close_reservation_id,
        "protective_close_order_id": evidence.protective_close_order_id,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class CapitalSafetyIneligibilityEvidence(BaseModel):
    """Structured, hash-bound proof of the one exact narrow capital-safety
    defect shape this module falsifies (module docstring addendum, "Capital-
    safety candidate falsification"): a `PARTIALLY_FILLED` entry reservation
    that never materialized a position episode, followed by an unambiguous,
    single, causally-relevant fresh EXIT signal for the same strategy/symbol/
    timeframe, itself strictly preceded by exactly one authenticated prior
    episode closure for that same strategy/symbol and no other ENTER/EXIT
    signal in between. Every field here is re-derived from the ephemeral
    admission ledger by `_authenticate_capital_safety_ineligibility` -- never
    invented, never parsed from an exception message. `evidence_digest` is
    the local-integrity binding (never described as authentication against a
    hostile process) every downstream consumer (the CLI sidecar, the
    validation-runner parent) re-verifies before trusting this evidence."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    reason_code: Literal["partial_fill_entry_no_episode_protective_exit_relationship_mismatch"]
    strategy_id: str
    symbol: str
    timeframe: str
    exit_trigger_key: str
    exit_decision_time: datetime
    entry_trigger_key: str
    entry_reservation_id: str
    entry_decision_time: datetime
    parent_client_order_id: str
    quantity_scale: int = Field(ge=0, strict=True)
    requested_quantity: int = Field(gt=0, strict=True)
    filled_quantity: int = Field(gt=0, strict=True)
    remaining_quantity: int = Field(gt=0, strict=True)
    released_quantity: int = Field(strict=True)
    closure_position_episode_id: str
    closure_closed_at: datetime
    # Causal-origin identities (Phase 9 runner hardening): re-derived, never
    # invented, from the `InterveningStrategySignalCausalOrigin` that
    # `find_protective_fill_closed_episode` itself attached to the raised
    # `ProtectiveExitHandoffInterveningStrategySignalMismatchError`. Optional
    # with a `None` default only so older evidence constructions (predating
    # this hardening) still validate -- `_authenticate_capital_safety_
    # ineligibility` always populates every one of these for real.
    opening_entry_trigger_key: str | None = None
    intervening_trigger_key: str | None = None
    protective_close_reservation_id: str | None = None
    protective_close_order_id: str | None = None
    evidence_digest: str

    @model_validator(mode="after")
    def _validate(self) -> CapitalSafetyIneligibilityEvidence:
        for name in (
            "strategy_id",
            "symbol",
            "timeframe",
            "exit_trigger_key",
            "entry_trigger_key",
            "entry_reservation_id",
            "parent_client_order_id",
            "closure_position_episode_id",
        ):
            _require_evidence_nonblank(name, getattr(self, name))
        for name in (
            "opening_entry_trigger_key",
            "intervening_trigger_key",
            "protective_close_reservation_id",
            "protective_close_order_id",
        ):
            value = getattr(self, name)
            if value is not None:
                _require_evidence_nonblank(name, value)
        _require_evidence_utc("exit_decision_time", self.exit_decision_time)
        _require_evidence_utc("entry_decision_time", self.entry_decision_time)
        _require_evidence_utc("closure_closed_at", self.closure_closed_at)
        if self.closure_closed_at >= self.entry_decision_time:
            raise ValueError(
                "CapitalSafetyIneligibilityEvidence.closure_closed_at must strictly precede "
                f"entry_decision_time, got closure_closed_at={self.closure_closed_at!r} "
                f"entry_decision_time={self.entry_decision_time!r}"
            )
        if self.entry_decision_time >= self.exit_decision_time:
            raise ValueError(
                "CapitalSafetyIneligibilityEvidence.entry_decision_time must strictly precede "
                f"exit_decision_time, got entry_decision_time={self.entry_decision_time!r} "
                f"exit_decision_time={self.exit_decision_time!r}"
            )
        if self.released_quantity != 0:
            raise ValueError(
                "CapitalSafetyIneligibilityEvidence.released_quantity must be exactly 0, got "
                f"{self.released_quantity!r}"
            )
        if self.filled_quantity >= self.requested_quantity:
            raise ValueError(
                "CapitalSafetyIneligibilityEvidence requires requested_quantity > "
                f"filled_quantity, got requested={self.requested_quantity!r} "
                f"filled={self.filled_quantity!r}"
            )
        if self.remaining_quantity != self.requested_quantity - self.filled_quantity:
            raise ValueError(
                "CapitalSafetyIneligibilityEvidence.remaining_quantity must equal "
                "requested_quantity - filled_quantity, got remaining="
                f"{self.remaining_quantity!r} requested={self.requested_quantity!r} "
                f"filled={self.filled_quantity!r}"
            )
        expected_digest = _capital_safety_evidence_digest(self)
        if self.evidence_digest != expected_digest:
            raise ValueError(
                "CapitalSafetyIneligibilityEvidence.evidence_digest does not match its "
                f"canonical content: expected {expected_digest}, got {self.evidence_digest}"
            )
        return self
