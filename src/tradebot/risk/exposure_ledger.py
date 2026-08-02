"""Pure fail-closed ExposureLedger evaluator (Phase 7B Slice 10, Task 3).

Consumes one immutable :class:`PortfolioSnapshot` and a tuple of
:class:`EntryExposureObligation` evidence and produces one immutable
:class:`ExposureLedgerSnapshot`. Performs no I/O, imports no execution or
broker module, reads no config, and makes no sizing, cap, or admission
decision — it only proves what the broker-grounded gross committed
exposure currently is.

This module reuses the existing Slice 9 broker-snapshot authority and
Slice 7 account-exclusivity gate rather than reimplementing weakened
freshness/coherence/exclusivity checks; ``build_exposure_ledger`` calls
both before computing any total.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, ValidationError

from tradebot.core.exposure_ledger import (
    EXPOSURE_LEDGER_SCHEMA_VERSION,
    EntryExposureObligation,
    ExposureLedgerSnapshot,
    SymbolExposure,
    _exact_product,
    _exact_sum,
    compute_exposure_ledger_snapshot_identity,
)
from tradebot.core.portfolio_snapshot import PortfolioSnapshot
from tradebot.risk.account_exclusivity import require_entry_safe
from tradebot.risk.broker_snapshot_authority import require_entry_snapshot_authoritative

ACTIVE_ENTRY_OBLIGATION_STATES = frozenset(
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
against future broker capital. FILLED and RELEASED are terminal — the
execution adapter (Task 4) must never supply them as obligations."""


class ExposureLedgerFindingKind(StrEnum):
    """Stable categories emitted by the exposure-ledger builder."""

    DUPLICATE_ENTRY_OBLIGATION = "duplicate_entry_obligation"
    MALFORMED_ENTRY_OBLIGATION = "malformed_entry_obligation"
    MALFORMED_ENTRY_OBLIGATIONS_INPUT = "malformed_entry_obligations_input"
    NON_USD_ACCOUNT_CURRENCY = "non_usd_account_currency"
    UNSUPPORTED_OBLIGATION_STATE = "unsupported_obligation_state"
    ZERO_ACCOUNT_EQUITY = "zero_account_equity"


class ExposureLedgerFinding(BaseModel):
    """One deterministic reason the given evidence cannot build an
    exposure ledger."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: ExposureLedgerFindingKind
    identifier: str
    detail: str


class ExposureLedgerBuildResult(BaseModel):
    """Complete immutable evaluation result for one build attempt."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    findings: tuple[ExposureLedgerFinding, ...]

    @property
    def is_valid(self) -> bool:
        return not self.findings


class ExposureLedgerViolationError(Exception):
    """Raised when ``build_exposure_ledger`` rejects the given evidence."""

    def __init__(self, result: ExposureLedgerBuildResult) -> None:
        self.result = result
        super().__init__(
            f"exposure ledger rejected evidence with {len(result.findings)} finding(s)"
        )


def _finding(
    kind: ExposureLedgerFindingKind, identifier: str, detail: str
) -> ExposureLedgerFinding:
    return ExposureLedgerFinding(kind=kind, identifier=identifier, detail=detail)


def _reconstruct_canonical_obligation(value: object) -> EntryExposureObligation | None:
    """Strictly re-derive ``value`` as a genuine EntryExposureObligation,
    the same defense-in-depth pattern
    ``broker_snapshot_authority._reconstruct_canonical_model`` uses: an
    unsafe ``model_construct``/``model_copy(update=...)`` bypass that
    smuggled in a numerically-widened or otherwise invalid field cannot
    silently flow into totals or the output identity."""
    if type(value) is not EntryExposureObligation:
        return None
    try:
        field_values = {name: getattr(value, name) for name in EntryExposureObligation.model_fields}
        return EntryExposureObligation.model_validate(field_values, strict=True)
    except (AttributeError, TypeError, ValidationError, ValueError):
        return None


def build_exposure_ledger(
    portfolio_snapshot: PortfolioSnapshot,
    entry_obligations: tuple[EntryExposureObligation, ...],
    *,
    evaluated_at: datetime,
) -> ExposureLedgerSnapshot:
    """Return the current broker-grounded exposure ledger, or raise
    :class:`ExposureLedgerViolationError` fail-closed.

    ``portfolio_snapshot`` must already satisfy Slice 9's entry
    authoritativeness and Slice 7's account exclusivity — both are
    re-checked here, not weakened or bypassed. This function makes no
    sizing, cap, or admission decision.
    """
    require_entry_snapshot_authoritative(portfolio_snapshot, evaluated_at=evaluated_at)
    require_entry_safe(portfolio_snapshot)

    findings: list[ExposureLedgerFinding] = []

    if portfolio_snapshot.account.currency != "USD":
        findings.append(
            _finding(
                ExposureLedgerFindingKind.NON_USD_ACCOUNT_CURRENCY,
                "account.currency",
                "exposure ledger requires a USD-denominated account",
            )
        )
    if portfolio_snapshot.account.equity <= 0:
        findings.append(
            _finding(
                ExposureLedgerFindingKind.ZERO_ACCOUNT_EQUITY,
                "account.equity",
                "exposure ledger requires strictly positive account equity",
            )
        )

    canonical_obligations: list[EntryExposureObligation] = []
    if type(entry_obligations) is not tuple:
        findings.append(
            _finding(
                ExposureLedgerFindingKind.MALFORMED_ENTRY_OBLIGATIONS_INPUT,
                "entry_obligations",
                "entry obligations must be supplied as an exact tuple",
            )
        )
    else:
        seen_reservation_ids: set[str] = set()
        for index, obligation in enumerate(entry_obligations):
            canonical = _reconstruct_canonical_obligation(obligation)
            if canonical is None:
                findings.append(
                    _finding(
                        ExposureLedgerFindingKind.MALFORMED_ENTRY_OBLIGATION,
                        f"entry_obligations[{index}]",
                        "entry obligation does not satisfy canonical "
                        "EntryExposureObligation semantics",
                    )
                )
                continue
            if canonical.entry_reservation_id in seen_reservation_ids:
                findings.append(
                    _finding(
                        ExposureLedgerFindingKind.DUPLICATE_ENTRY_OBLIGATION,
                        canonical.entry_reservation_id,
                        "entry_reservation_id appears more than once in the supplied obligations",
                    )
                )
                continue
            seen_reservation_ids.add(canonical.entry_reservation_id)
            if canonical.state not in ACTIVE_ENTRY_OBLIGATION_STATES:
                findings.append(
                    _finding(
                        ExposureLedgerFindingKind.UNSUPPORTED_OBLIGATION_STATE,
                        canonical.entry_reservation_id,
                        f"obligation state {canonical.state!r} is not an active entry "
                        "obligation state",
                    )
                )
                continue
            canonical_obligations.append(canonical)

    if findings:
        findings.sort(key=lambda finding: (finding.kind.value, finding.identifier, finding.detail))
        raise ExposureLedgerViolationError(ExposureLedgerBuildResult(findings=tuple(findings)))

    sorted_obligations = tuple(
        sorted(canonical_obligations, key=lambda obligation: obligation.entry_reservation_id)
    )

    position_notionals: dict[str, Decimal] = {
        position.symbol: _exact_product(
            Decimal(str(position.quantity)).copy_abs(), Decimal(str(position.current_price))
        )
        for position in portfolio_snapshot.positions
    }

    reserved_notionals_by_symbol: dict[str, list[Decimal]] = {}
    for obligation in sorted_obligations:
        reserved_notionals_by_symbol.setdefault(obligation.symbol, []).append(
            obligation.original_notional
        )
    reserved_notionals: dict[str, Decimal] = {
        symbol: _exact_sum(notionals) for symbol, notionals in reserved_notionals_by_symbol.items()
    }

    symbols = sorted(set(position_notionals) | set(reserved_notionals))
    symbol_exposures = tuple(
        SymbolExposure(
            symbol=symbol,
            position_notional=position_notionals.get(symbol, Decimal(0)),
            reserved_notional=reserved_notionals.get(symbol, Decimal(0)),
            total_notional=_exact_sum(
                (
                    position_notionals.get(symbol, Decimal(0)),
                    reserved_notionals.get(symbol, Decimal(0)),
                )
            ),
        )
        for symbol in symbols
    )

    gross_position_notional = _exact_sum(position_notionals.values())
    reserved_entry_notional = _exact_sum(
        obligation.original_notional for obligation in sorted_obligations
    )
    gross_committed_notional = _exact_sum((gross_position_notional, reserved_entry_notional))
    account_equity = Decimal(str(portfolio_snapshot.account.equity))

    identity = compute_exposure_ledger_snapshot_identity(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity=portfolio_snapshot.account_snapshot_identity,
        account_currency=portfolio_snapshot.account.currency,
        account_equity=account_equity,
        positions=symbol_exposures,
        entry_obligations=sorted_obligations,
        gross_position_notional=gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=evaluated_at,
    )

    return ExposureLedgerSnapshot(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity=portfolio_snapshot.account_snapshot_identity,
        account_currency=portfolio_snapshot.account.currency,
        account_equity=account_equity,
        positions=symbol_exposures,
        entry_obligations=sorted_obligations,
        gross_position_notional=gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=evaluated_at,
        exposure_ledger_snapshot_identity=identity,
    )
