"""Immutable exposure-ledger evidence and its canonical content identity
(Phase 7B Slice 10, Task 2).

Lives in core/ for the same reason PortfolioSnapshot does (see that
module's docstring): execution/ builds this evidence, risk/ (pure
evaluation) consumes it, and core/ depends on neither.

This is evidence only. Nothing here decides a position-sizing, cap, or
admission outcome — see risk/exposure_ledger.py for the pure evaluator
that produces an ExposureLedgerSnapshot from a PortfolioSnapshot and a
tuple of EntryExposureObligation evidence.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, model_validator

EXPOSURE_LEDGER_SCHEMA_VERSION = 1
"""The one exposure-ledger evidence schema this codebase produces and
trusts. Not caller-selectable in production."""

_KNOWN_ENTRY_OBLIGATION_STATES = frozenset(
    {
        "RESERVED",
        "CLAIMED",
        "SUBMITTED",
        "PARTIALLY_FILLED",
        "FILLED",
        "RELEASED",
        "UNCONFIRMED",
        "CANCELLATION_PENDING",
    }
)
"""The full entry_reservations lifecycle vocabulary (Phase 7B v5.28
schema). Which of these are *active* obligations for exposure-ledger
purposes is a risk-layer policy decision (see
risk.exposure_ledger.ACTIVE_ENTRY_OBLIGATION_STATES) — this module only
validates that a state string is a real, known reservation state."""


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


def _require_finite_nonnegative_decimal(name: str, value: Decimal) -> None:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError(f"{name} must be a finite Decimal, got {value!r}")
    if value < 0:
        raise ValueError(f"{name} must not be negative, got {value!r}")


def _decimal_str(name: str, value: Decimal) -> str:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError(f"{name} must be a finite Decimal, got {value!r}")
    return format(value, "f")


class EntryExposureObligation(BaseModel):
    """One active entry-reservation obligation contributing to committed
    exposure. Always counted at its full, exact ``original_notional`` —
    partially filled obligations are intentionally over-counted until a
    later lifecycle update makes them terminal (see plan Global
    Constraints)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    entry_reservation_id: str
    symbol: str
    state: str
    original_notional: Decimal = Field(strict=True)
    money_scale: StrictInt
    validation_revision: StrictInt
    claimed_client_order_id: str | None

    @model_validator(mode="after")
    def _validate(self) -> EntryExposureObligation:
        if not self.entry_reservation_id.strip():
            raise ValueError("EntryExposureObligation.entry_reservation_id must not be empty")
        if not self.symbol.strip():
            raise ValueError("EntryExposureObligation.symbol must not be empty")
        if self.state not in _KNOWN_ENTRY_OBLIGATION_STATES:
            raise ValueError(
                "EntryExposureObligation.state must be one of "
                f"{sorted(_KNOWN_ENTRY_OBLIGATION_STATES)}, got {self.state!r}"
            )
        _require_finite_nonnegative_decimal(
            "EntryExposureObligation.original_notional", self.original_notional
        )
        if self.money_scale < 0:
            raise ValueError(
                f"EntryExposureObligation.money_scale must be >= 0, got {self.money_scale}"
            )
        if self.validation_revision < 0:
            raise ValueError(
                "EntryExposureObligation.validation_revision must be >= 0, "
                f"got {self.validation_revision}"
            )
        if self.claimed_client_order_id is not None and not self.claimed_client_order_id.strip():
            raise ValueError(
                "EntryExposureObligation.claimed_client_order_id must not be empty when provided"
            )
        return self


class SymbolExposure(BaseModel):
    """One symbol's committed exposure: the broker's current mark-to-market
    position notional plus every active entry obligation's reserved
    notional for that symbol."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    symbol: str
    position_notional: Decimal = Field(strict=True)
    reserved_notional: Decimal = Field(strict=True)
    total_notional: Decimal = Field(strict=True)

    @model_validator(mode="after")
    def _validate(self) -> SymbolExposure:
        if not self.symbol.strip():
            raise ValueError("SymbolExposure.symbol must not be empty")
        _require_finite_nonnegative_decimal(
            "SymbolExposure.position_notional", self.position_notional
        )
        _require_finite_nonnegative_decimal(
            "SymbolExposure.reserved_notional", self.reserved_notional
        )
        _require_finite_nonnegative_decimal("SymbolExposure.total_notional", self.total_notional)
        if self.total_notional != self.position_notional + self.reserved_notional:
            raise ValueError(
                "SymbolExposure.total_notional must equal position_notional + reserved_notional "
                f"exactly, got {self.total_notional!r} != "
                f"{self.position_notional!r} + {self.reserved_notional!r}"
            )
        return self


def _canonical_symbol_exposure(item: SymbolExposure) -> dict[str, object]:
    return {
        "symbol": item.symbol,
        "position_notional": _decimal_str(
            "SymbolExposure.position_notional", item.position_notional
        ),
        "reserved_notional": _decimal_str(
            "SymbolExposure.reserved_notional", item.reserved_notional
        ),
        "total_notional": _decimal_str("SymbolExposure.total_notional", item.total_notional),
    }


def _canonical_entry_obligation(item: EntryExposureObligation) -> dict[str, object]:
    return {
        "entry_reservation_id": item.entry_reservation_id,
        "symbol": item.symbol,
        "state": item.state,
        "original_notional": _decimal_str(
            "EntryExposureObligation.original_notional", item.original_notional
        ),
        "money_scale": item.money_scale,
        "validation_revision": item.validation_revision,
        "claimed_client_order_id": item.claimed_client_order_id,
    }


def _canonical_json(payload: object) -> str:
    try:
        return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            "exposure ledger identity payload contains a non-finite (NaN/Infinity) "
            "number or non-JSON value"
        ) from exc


def _sorted_canonical(items: list[dict[str, object]]) -> list[dict[str, object]]:
    return sorted(items, key=_canonical_json)


def compute_exposure_ledger_snapshot_identity(
    *,
    schema_version: int,
    account_snapshot_identity: str,
    account_currency: str,
    account_equity: Decimal,
    positions: Sequence[SymbolExposure],
    entry_obligations: Sequence[EntryExposureObligation],
    gross_position_notional: Decimal,
    reserved_entry_notional: Decimal,
    gross_committed_notional: Decimal,
    computed_at: datetime,
) -> str:
    """Lowercase SHA-256 over one canonical version-1 JSON object binding
    the broker snapshot identity, account currency/equity, every
    per-symbol position line, every obligation field, the gross totals,
    and the computation timestamp.

    Positions/obligations are canonicalized and sorted by their own full
    content so equivalent input order always produces one identity, while
    exact duplicates are preserved (this is a sort, not a
    de-duplication — callers are expected to have already rejected
    duplicates by symbol/entry_reservation_id).
    """
    if type(schema_version) is not int or schema_version != EXPOSURE_LEDGER_SCHEMA_VERSION:
        raise ValueError(
            f"schema_version must be exactly {EXPOSURE_LEDGER_SCHEMA_VERSION!r}, "
            f"got {schema_version!r}"
        )
    _require_utc("computed_at", computed_at)

    payload = {
        "schema_version": schema_version,
        "account_snapshot_identity": account_snapshot_identity,
        "account_currency": account_currency,
        "account_equity": _decimal_str("account_equity", account_equity),
        "positions": _sorted_canonical([_canonical_symbol_exposure(p) for p in positions]),
        "entry_obligations": _sorted_canonical(
            [_canonical_entry_obligation(o) for o in entry_obligations]
        ),
        "gross_position_notional": _decimal_str("gross_position_notional", gross_position_notional),
        "reserved_entry_notional": _decimal_str("reserved_entry_notional", reserved_entry_notional),
        "gross_committed_notional": _decimal_str(
            "gross_committed_notional", gross_committed_notional
        ),
        "computed_at": computed_at.isoformat(),
    }
    canonical = _canonical_json(payload)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class ExposureLedgerSnapshot(BaseModel):
    """Immutable, self-verifying exposure-ledger evidence. Construction
    recomputes and compares ``exposure_ledger_snapshot_identity``, so
    ordinary construction can never produce a snapshot whose stored
    identity disagrees with its own content — the same self-check
    PortfolioSnapshot performs for the broker-only evidence it binds."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: StrictInt
    account_snapshot_identity: StrictStr
    account_currency: StrictStr
    account_equity: Decimal = Field(strict=True)
    positions: tuple[SymbolExposure, ...]
    entry_obligations: tuple[EntryExposureObligation, ...]
    gross_position_notional: Decimal = Field(strict=True)
    reserved_entry_notional: Decimal = Field(strict=True)
    gross_committed_notional: Decimal = Field(strict=True)
    computed_at: datetime
    exposure_ledger_snapshot_identity: StrictStr

    @model_validator(mode="after")
    def _validate(self) -> ExposureLedgerSnapshot:
        if (
            type(self.schema_version) is not int
            or self.schema_version != EXPOSURE_LEDGER_SCHEMA_VERSION
        ):
            raise ValueError(
                "ExposureLedgerSnapshot.schema_version must be exactly "
                f"{EXPOSURE_LEDGER_SCHEMA_VERSION!r}, got {self.schema_version!r}"
            )
        if not self.account_snapshot_identity.strip():
            raise ValueError("ExposureLedgerSnapshot.account_snapshot_identity must not be empty")
        if not self.account_currency.strip():
            raise ValueError("ExposureLedgerSnapshot.account_currency must not be empty")
        _require_finite_nonnegative_decimal(
            "ExposureLedgerSnapshot.account_equity", self.account_equity
        )
        _require_utc("ExposureLedgerSnapshot.computed_at", self.computed_at)

        symbols = tuple(position.symbol for position in self.positions)
        if len(set(symbols)) != len(symbols):
            raise ValueError("ExposureLedgerSnapshot.positions symbols must be unique")
        if tuple(sorted(symbols)) != symbols:
            raise ValueError("ExposureLedgerSnapshot.positions must be sorted by symbol")

        obligation_ids = tuple(
            obligation.entry_reservation_id for obligation in self.entry_obligations
        )
        if len(set(obligation_ids)) != len(obligation_ids):
            raise ValueError(
                "ExposureLedgerSnapshot.entry_obligations entry_reservation_id values must be "
                "unique"
            )
        if tuple(sorted(obligation_ids)) != obligation_ids:
            raise ValueError(
                "ExposureLedgerSnapshot.entry_obligations must be sorted by entry_reservation_id"
            )

        _require_finite_nonnegative_decimal(
            "ExposureLedgerSnapshot.gross_position_notional", self.gross_position_notional
        )
        _require_finite_nonnegative_decimal(
            "ExposureLedgerSnapshot.reserved_entry_notional", self.reserved_entry_notional
        )
        _require_finite_nonnegative_decimal(
            "ExposureLedgerSnapshot.gross_committed_notional", self.gross_committed_notional
        )

        expected_gross_position_notional = sum(
            (position.position_notional for position in self.positions), Decimal(0)
        )
        if self.gross_position_notional != expected_gross_position_notional:
            raise ValueError(
                "ExposureLedgerSnapshot.gross_position_notional must equal the exact sum of "
                "every position line's position_notional"
            )
        expected_reserved_entry_notional = sum(
            (obligation.original_notional for obligation in self.entry_obligations), Decimal(0)
        )
        if self.reserved_entry_notional != expected_reserved_entry_notional:
            raise ValueError(
                "ExposureLedgerSnapshot.reserved_entry_notional must equal the exact sum of "
                "every obligation's original_notional"
            )
        if (
            self.gross_committed_notional
            != self.gross_position_notional + self.reserved_entry_notional
        ):
            raise ValueError(
                "ExposureLedgerSnapshot.gross_committed_notional must equal "
                "gross_position_notional + reserved_entry_notional exactly"
            )

        expected_identity = compute_exposure_ledger_snapshot_identity(
            schema_version=self.schema_version,
            account_snapshot_identity=self.account_snapshot_identity,
            account_currency=self.account_currency,
            account_equity=self.account_equity,
            positions=self.positions,
            entry_obligations=self.entry_obligations,
            gross_position_notional=self.gross_position_notional,
            reserved_entry_notional=self.reserved_entry_notional,
            gross_committed_notional=self.gross_committed_notional,
            computed_at=self.computed_at,
        )
        if self.exposure_ledger_snapshot_identity != expected_identity:
            raise ValueError(
                "ExposureLedgerSnapshot.exposure_ledger_snapshot_identity does not match its "
                "recomputed canonical content identity"
            )
        return self
