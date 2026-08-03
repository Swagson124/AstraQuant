"""Immutable evidence for the SPY+QQQ combined open-risk cap (Phase 7
policy-fast slice remediation).

Lives in core/ for the same reason ``core.exposure_ledger`` does: the
one-read execution adapter builds this evidence, the pure
``risk.spy_qqq_open_risk_guard`` evaluator consumes it, and core/ depends
on neither.

Two distinct evidence shapes:

- :class:`PositionStopRiskEvidence` -- one existing SPY/QQQ *position*'s or
  proposed *candidate*'s stop-distance-based open risk (``quantity *
  stop_distance``). Self-verifying: construction recomputes and compares
  ``open_risk_amount`` against the exact product of the other two fields.
  Provenance of a real position's stop-distance evidence (which protective
  stop, how fresh) remains a future execution-adapter's job -- no
  ``entry_reservations``-equivalent persisted column exists for it yet, the
  same caller-supplied-evidence boundary ``risk.atr_stop_sizing``/
  ``risk.position_limits`` already draw for ATR/candidate-notional
  evidence.
- :class:`SpyQqqEntryRiskEvidence` -- one active (never terminal) SPY or
  QQQ *entry-reservation*'s exact, already-persisted open-risk
  contribution: ``entry_reservations.original_risk_amount`` at
  ``entry_reservations.money_scale``, read directly by
  ``execution.spy_qqq_open_risk_adapter.SpyQqqOpenRiskAdapter``. Never
  independently recomputed from ``quantity * stop_distance`` --
  ``entry_reservations`` has no ``stop_distance`` column at all (a
  reservation's protective stop is only authorized later, via
  ``contingent_protective_authorizations``); the risk amount is instead
  fixed once, at admission time, and trusted exactly as persisted, the same
  way ``core.exposure_ledger.EntryExposureObligation`` trusts
  ``original_notional`` directly rather than decomposing it.

:class:`SpyQqqOpenRiskSnapshot` binds one account's ``account_equity``
together with the active SPY/QQQ entry-reservation set supplied to it into
one immutable, self-verifying identity. Construction recomputes and
compares ``snapshot_identity``, so ordinary construction can never produce
a snapshot whose stored identity disagrees with its own content -- but that
is a *self-consistency* proof only, not a provenance or completeness
guarantee: nothing at this DTO layer can prove the supplied equity/
reservation set actually came from a real broker read, or that it is the
*complete* active set for the account, only that whatever content it does
carry has not been tampered with after the fact. Provenance and
completeness are the configured runtime/composer boundary's job --
``execution.risk_evidence_composer.RiskEvidenceComposer`` is the one
production caller that builds this snapshot (via
``execution.spy_qqq_open_risk_adapter.SpyQqqOpenRiskAdapter``) from a
caller-owned connection's already-active, retained transaction, binding it
into ``execution.coherent_risk_evidence_bundle.CoherentRiskEvidenceBundle``
alongside the same transaction's ``PortfolioSnapshot``/
``ExposureLedgerSnapshot`` reads, so a hand-assembled snapshot built outside
that one retained transaction is never the trusted production path.
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, model_validator

from tradebot.core.exposure_ledger import (
    _canonical_json,
    _decimal_str,
    _exact_product,
    _require_exact_persisted_money,
    _require_finite_nonnegative_decimal,
)

SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION = 1
"""The one SPY/QQQ open-risk snapshot evidence schema this codebase
produces and trusts. Not caller-selectable in production."""

_SPY_QQQ_SYMBOLS = frozenset({"SPY", "QQQ"})

ACTIVE_ENTRY_RISK_STATES = frozenset(
    {
        "RESERVED",
        "CLAIMED",
        "SUBMITTED",
        "PARTIALLY_FILLED",
        "UNCONFIRMED",
        "CANCELLATION_PENDING",
    }
)
"""Reservation states that still represent a real, uncompleted obligation
against future broker capital -- identical to ``risk.exposure_ledger.
ACTIVE_ENTRY_OBLIGATION_STATES``, deliberately duplicated here (core/ has
no dependency on risk/) rather than imported. FILLED and RELEASED are
terminal: FILLED means a real Position now exists (with its own,
separately-supplied open-risk evidence), RELEASED means the reservation
committed nothing."""


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


class PositionStopRiskEvidence(BaseModel):
    """One existing SPY/QQQ position's or a proposed candidate's
    authoritative open-risk contribution: the exact dollar amount that
    would be lost if exactly ``quantity`` units were stopped out at exactly
    ``stop_distance`` per unit -- never notional alone. Self-verifying:
    construction recomputes and compares ``open_risk_amount`` against the
    exact product of ``quantity`` and ``stop_distance``.

    A flat/fully-exited position is the *absence* of evidence, not a
    zero-quantity entry -- matching ``core.models.Position``'s own "a flat
    position is the absence of a Position" convention -- so ``quantity``
    and ``stop_distance`` must both be strictly positive.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    symbol: str
    quantity: Decimal
    stop_distance: Decimal
    open_risk_amount: Decimal

    @model_validator(mode="after")
    def _validate(self) -> PositionStopRiskEvidence:
        if not self.symbol.strip() or self.symbol != self.symbol.strip():
            raise ValueError(
                f"PositionStopRiskEvidence.symbol must be a non-empty, whitespace-trimmed "
                f"str, got {self.symbol!r}"
            )
        for name, value in (
            ("quantity", self.quantity),
            ("stop_distance", self.stop_distance),
            ("open_risk_amount", self.open_risk_amount),
        ):
            if type(value) is not Decimal or not value.is_finite():
                raise ValueError(
                    f"PositionStopRiskEvidence.{name} must be a finite Decimal, got {value!r}"
                )
            if value <= 0:
                raise ValueError(
                    f"PositionStopRiskEvidence.{name} must be strictly positive, got {value!r}"
                )
        expected = _exact_product(self.quantity, self.stop_distance)
        if self.open_risk_amount != expected:
            raise ValueError(
                "PositionStopRiskEvidence.open_risk_amount must equal quantity * "
                f"stop_distance exactly, got {self.open_risk_amount!r} != {expected!r} "
                f"({self.quantity!r} * {self.stop_distance!r})"
            )
        return self


class SpyQqqEntryRiskEvidence(BaseModel):
    """One active (never terminal) SPY or QQQ entry-reservation's exact,
    already-persisted open-risk contribution -- ``entry_reservations.
    original_risk_amount`` at ``entry_reservations.money_scale``, trusted
    directly rather than recomputed (see module docstring)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    entry_reservation_id: str
    symbol: str
    state: str
    original_risk_amount: Decimal = Field(strict=True)
    money_scale: StrictInt

    @model_validator(mode="after")
    def _validate(self) -> SpyQqqEntryRiskEvidence:
        if not self.entry_reservation_id.strip():
            raise ValueError("SpyQqqEntryRiskEvidence.entry_reservation_id must not be empty")
        if self.symbol not in _SPY_QQQ_SYMBOLS:
            raise ValueError(
                f"SpyQqqEntryRiskEvidence.symbol must be 'SPY' or 'QQQ', got {self.symbol!r}"
            )
        if self.state not in ACTIVE_ENTRY_RISK_STATES:
            raise ValueError(
                "SpyQqqEntryRiskEvidence.state must be one of "
                f"{sorted(ACTIVE_ENTRY_RISK_STATES)}, got {self.state!r}"
            )
        _require_exact_persisted_money(
            "SpyQqqEntryRiskEvidence.original_risk_amount",
            self.original_risk_amount,
            self.money_scale,
        )
        if self.original_risk_amount <= 0:
            raise ValueError(
                "SpyQqqEntryRiskEvidence.original_risk_amount must be strictly positive -- an "
                "active entry reservation always carries a real, nonzero protective-stop-based "
                f"open risk, got {self.original_risk_amount!r}"
            )
        return self


def _canonical_entry_risk(item: SpyQqqEntryRiskEvidence) -> dict[str, object]:
    return {
        "entry_reservation_id": item.entry_reservation_id,
        "symbol": item.symbol,
        "state": item.state,
        "original_risk_amount": _decimal_str(
            "SpyQqqEntryRiskEvidence.original_risk_amount", item.original_risk_amount
        ),
        "money_scale": item.money_scale,
    }


def compute_spy_qqq_open_risk_snapshot_identity(
    *,
    schema_version: int,
    account_snapshot_identity: str,
    account_equity: Decimal,
    active_entry_risk: Sequence[SpyQqqEntryRiskEvidence],
    computed_at: datetime,
) -> str:
    """Lowercase SHA-256 over one canonical version-1 JSON object binding
    the broker snapshot identity, account equity, every active SPY/QQQ
    entry-reservation risk line, and the computation timestamp."""
    if (
        type(schema_version) is not int
        or schema_version != SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION
    ):
        raise ValueError(
            "schema_version must be exactly "
            f"{SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION!r}, got {schema_version!r}"
        )
    _require_utc("computed_at", computed_at)

    payload = {
        "schema_version": schema_version,
        "account_snapshot_identity": account_snapshot_identity,
        "account_equity": _decimal_str("account_equity", account_equity),
        "active_entry_risk": sorted(
            (_canonical_entry_risk(item) for item in active_entry_risk),
            key=_canonical_json,
        ),
        "computed_at": computed_at.isoformat(),
    }
    canonical = _canonical_json(payload)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class SpyQqqOpenRiskSnapshot(BaseModel):
    """Immutable, self-verifying evidence binding one account's equity to
    the complete, same-transaction set of active SPY/QQQ entry-reservation
    open-risk contributions. Construction recomputes and compares
    ``snapshot_identity``, so ordinary construction can never produce a
    snapshot whose stored identity disagrees with its own content."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: StrictInt
    account_snapshot_identity: StrictStr
    account_equity: Decimal = Field(strict=True)
    active_entry_risk: tuple[SpyQqqEntryRiskEvidence, ...]
    computed_at: datetime
    snapshot_identity: StrictStr

    @model_validator(mode="after")
    def _validate(self) -> SpyQqqOpenRiskSnapshot:
        if (
            type(self.schema_version) is not int
            or self.schema_version != SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION
        ):
            raise ValueError(
                "SpyQqqOpenRiskSnapshot.schema_version must be exactly "
                f"{SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION!r}, got {self.schema_version!r}"
            )
        if not self.account_snapshot_identity.strip():
            raise ValueError("SpyQqqOpenRiskSnapshot.account_snapshot_identity must not be empty")
        _require_finite_nonnegative_decimal(
            "SpyQqqOpenRiskSnapshot.account_equity", self.account_equity
        )
        if self.account_equity <= 0:
            raise ValueError(
                "SpyQqqOpenRiskSnapshot.account_equity must be strictly positive, got "
                f"{self.account_equity!r}"
            )
        _require_utc("SpyQqqOpenRiskSnapshot.computed_at", self.computed_at)

        reservation_ids = tuple(item.entry_reservation_id for item in self.active_entry_risk)
        if len(set(reservation_ids)) != len(reservation_ids):
            raise ValueError(
                "SpyQqqOpenRiskSnapshot.active_entry_risk entry_reservation_id values must be "
                "unique"
            )
        if tuple(sorted(reservation_ids)) != reservation_ids:
            raise ValueError(
                "SpyQqqOpenRiskSnapshot.active_entry_risk must be sorted by " "entry_reservation_id"
            )

        expected_identity = compute_spy_qqq_open_risk_snapshot_identity(
            schema_version=self.schema_version,
            account_snapshot_identity=self.account_snapshot_identity,
            account_equity=self.account_equity,
            active_entry_risk=self.active_entry_risk,
            computed_at=self.computed_at,
        )
        if self.snapshot_identity != expected_identity:
            raise ValueError(
                "SpyQqqOpenRiskSnapshot.snapshot_identity does not match its recomputed "
                "canonical content identity"
            )
        return self
