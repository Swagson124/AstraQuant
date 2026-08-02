"""Pure fail-closed kill-switch/control-state boundary (Phase 7D).

``control_epochs`` (schema.py) unifies three control mechanisms under one
table -- ``daily_loss_breach``, ``drawdown_breach``, and a manually
activated ``kill_switch`` (PROJECT.md §6: "Manual flag file/command stops
all trading immediately"). This module decides only the resulting
trading posture from whatever control epochs are *currently active*
(``deactivated_at IS NULL``): which of them block new entries, and which
of them additionally mandate liquidating every open position.

A kill switch alone blocks new entries but never by itself mandates
automatic liquidation -- PROJECT.md's kill-switch row says only "stops
all trading immediately," never "flatten everything," so a human reviews
open positions before any of them are closed. A daily-loss or drawdown
breach epoch does both (PROJECT.md §6: "flatten everything" / "full
shutdown; manual review required to restart").

This module decides nothing about *when* a new control epoch should be
minted -- persisting a fresh ``daily_loss_breach``/``drawdown_breach``
epoch from ``risk.daily_loss_guard``/``risk.drawdown_guard``'s own
decisions, or detecting a manual kill-switch activation in the first
place, is write-side orchestration for a future slice (Phase 8 event-loop
wiring). It only interprets already-persisted control-epoch evidence,
which ``execution.control_state_adapter.ControlStateAdapter`` reads from
the real ``control_epochs`` table over one caller-owned connection.

Performs no I/O, imports no execution, broker, or SQLite module. Every
unsafe nested DTO bypass (``model_construct``/``model_copy(update=...)``)
is reconstructed through ordinary validated construction before any
decision is made.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

ControlType = Literal["daily_loss_breach", "drawdown_breach", "kill_switch"]

_CONTROL_TYPES_REQUIRING_LIQUIDATION: frozenset[str] = frozenset(
    {"daily_loss_breach", "drawdown_breach"}
)
"""A kill switch is deliberately excluded: PROJECT.md §6 documents it as
halting trading only, never as an automatic flatten command."""


class ControlStateInputError(ValueError):
    """Raised when supplied control-epoch evidence cannot become canonical
    evaluator input, before any decision is made."""


class ActiveControlEpoch(BaseModel):
    """One currently-active (not yet deactivated) ``control_epochs`` row."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    control_epoch_id: str
    control_type: ControlType
    activated_at: datetime
    activated_by: str | None

    @model_validator(mode="after")
    def _validate(self) -> ActiveControlEpoch:
        if not self.control_epoch_id.strip():
            raise ValueError("ActiveControlEpoch.control_epoch_id must not be empty")
        if self.activated_at.tzinfo is None or self.activated_at.utcoffset() != timedelta(0):
            raise ValueError("ActiveControlEpoch.activated_at must be timezone-aware UTC")
        if self.activated_by is not None and not self.activated_by.strip():
            raise ValueError("ActiveControlEpoch.activated_by must be null or a nonempty string")
        return self


class ControlStateEvidence(BaseModel):
    """Immutable evidence: every control epoch active at ``evaluated_at``."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    evaluated_at: datetime
    active_epochs: tuple[ActiveControlEpoch, ...]

    @model_validator(mode="after")
    def _validate(self) -> ControlStateEvidence:
        if self.evaluated_at.tzinfo is None or self.evaluated_at.utcoffset() != timedelta(0):
            raise ValueError("ControlStateEvidence.evaluated_at must be timezone-aware UTC")
        epoch_ids = [epoch.control_epoch_id for epoch in self.active_epochs]
        if len(epoch_ids) != len(set(epoch_ids)):
            raise ValueError("ControlStateEvidence.active_epochs must have unique epoch IDs")
        return self


class ControlStateDecision(BaseModel):
    """Complete immutable control posture for one evaluation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    blocks_new_entries: bool
    requires_liquidation: bool
    active_control_types: tuple[ControlType, ...]
    detail: str


class TradingHaltedError(Exception):
    """Raised when ``require_entries_unblocked`` rejects an active control
    state fail-closed."""

    def __init__(self, decision: ControlStateDecision) -> None:
        self.decision = decision
        super().__init__(decision.detail)


def _reconstruct_canonical_epoch(value: object) -> ActiveControlEpoch | None:
    if type(value) is not ActiveControlEpoch:
        return None
    if set(vars(value)) != set(ActiveControlEpoch.model_fields):
        return None
    field_values = {name: getattr(value, name) for name in ActiveControlEpoch.model_fields}
    try:
        return ActiveControlEpoch.model_validate(field_values, strict=True)
    except (TypeError, ValidationError, ValueError):
        return None


def _reconstruct_canonical_evidence(value: object) -> ControlStateEvidence | None:
    if type(value) is not ControlStateEvidence:
        return None
    if set(vars(value)) != set(ControlStateEvidence.model_fields):
        return None
    if type(value.active_epochs) is not tuple:
        return None
    canonical_epochs = tuple(_reconstruct_canonical_epoch(epoch) for epoch in value.active_epochs)
    if any(epoch is None for epoch in canonical_epochs):
        return None
    field_values = {name: getattr(value, name) for name in ControlStateEvidence.model_fields}
    field_values["active_epochs"] = canonical_epochs
    try:
        return ControlStateEvidence.model_validate(field_values, strict=True)
    except (TypeError, ValidationError, ValueError):
        return None


def evaluate_control_state(evidence: ControlStateEvidence) -> ControlStateDecision:
    """Return the complete, deterministic control posture implied by
    ``evidence``'s currently-active control epochs. Never raises for an
    active control epoch -- only :class:`ControlStateInputError` for
    malformed input."""
    canonical = _reconstruct_canonical_evidence(evidence)
    if canonical is None:
        raise ControlStateInputError(
            "evidence must satisfy canonical ControlStateEvidence semantics"
        )

    active_types = tuple(sorted({epoch.control_type for epoch in canonical.active_epochs}))
    blocks_new_entries = bool(active_types)
    requires_liquidation = any(
        control_type in _CONTROL_TYPES_REQUIRING_LIQUIDATION for control_type in active_types
    )

    if active_types:
        detail = f"active control epoch(s) restrict trading: {', '.join(active_types)}"
    else:
        detail = "no active control epoch; trading is unrestricted"

    return ControlStateDecision(
        blocks_new_entries=blocks_new_entries,
        requires_liquidation=requires_liquidation,
        active_control_types=active_types,
        detail=detail,
    )


def require_entries_unblocked(evidence: ControlStateEvidence) -> ControlStateDecision:
    """Return the admissible :class:`ControlStateDecision`, or raise
    :class:`TradingHaltedError` fail-closed."""
    decision = evaluate_control_state(evidence)
    if decision.blocks_new_entries:
        raise TradingHaltedError(decision)
    return decision
