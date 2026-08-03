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
from tradebot.core.models import AccountInfo, Position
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

    ACCOUNT_RECONSTRUCTION_FAILED = "account_reconstruction_failed"
    DUPLICATE_ENTRY_OBLIGATION = "duplicate_entry_obligation"
    MALFORMED_ENTRY_OBLIGATION = "malformed_entry_obligation"
    MALFORMED_ENTRY_OBLIGATIONS_INPUT = "malformed_entry_obligations_input"
    NON_USD_ACCOUNT_CURRENCY = "non_usd_account_currency"
    POSITION_RECONSTRUCTION_FAILED = "position_reconstruction_failed"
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


def _reconstruct_canonical_account(value: object) -> AccountInfo | None:
    """Bottom-up reconstruction of the broker account -- the same defense
    ``_reconstruct_canonical_obligation`` below already applies to entry
    obligations, and ``risk.broker_snapshot_authority._reconstruct_
    canonical_model``/``execution.admission.risk_context_service._
    reconstruct_canonical_broker_account`` already apply to broker-account
    evidence elsewhere in this codebase. Strict pydantic re-validation of
    every field's *value* (never the original object identity) discards
    any hostile subclass a ``model_construct`` bypass smuggled in (e.g. a
    ``float`` subclass whose own ``__str__`` lies about its underlying
    numeric value) before any equity value is ever read back out of it
    (independent-review remediation, 5th round, Finding 1). Reaching this
    function with a value that fails reconstruction is structurally
    unreachable in production: ``require_entry_snapshot_authoritative``
    (called immediately above, in ``build_exposure_ledger``) already
    performs the identical reconstruction and raises first for any
    account that would fail it here -- the ``None`` fallback below is
    defense in depth only, never relied on to detect a real violation."""
    if type(value) is not AccountInfo:
        return None
    try:
        field_values = {name: getattr(value, name) for name in AccountInfo.model_fields}
        return AccountInfo.model_validate(field_values, strict=True)
    except (AttributeError, TypeError, ValidationError, ValueError):
        return None


def _reconstruct_canonical_position(value: object) -> Position | None:
    """Same bottom-up defense as ``_reconstruct_canonical_account``,
    applied to one broker-reported ``Position`` -- closes the identical
    hostile-subclass gap for ``quantity``/``current_price``, both read via
    ``Decimal(str(...))`` when computing gross committed notional. Also
    structurally unreachable on a genuinely malformed position, for the
    same reason: ``require_entry_snapshot_authoritative`` already
    reconstructs every position and raises first."""
    if type(value) is not Position:
        return None
    try:
        field_values = {name: getattr(value, name) for name in Position.model_fields}
        return Position.model_validate(field_values, strict=True)
    except (AttributeError, TypeError, ValidationError, ValueError):
        return None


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

    # Independent-review remediation, 6th round, Finding 1 (IMPORTANT): the
    # `require_entry_snapshot_authoritative` call above already performs a
    # bottom-up canonical reconstruction of `portfolio_snapshot.account`/
    # `.positions` internally (that is how its own identity check stays
    # honest against a hostile float subclass whose `__str__` lies), but
    # this module previously performed its own, second, independent
    # reconstruction and then silently fell back to the original,
    # unreconstructed object whenever that second reconstruction returned
    # `None` -- letting every equity/notional derivation below read
    # whatever the original object currently reports, never proven to
    # agree with what authority validated. `canonical_account`/
    # `canonical_positions` are the one reconstructed representation every
    # computation below reads from now on; a reconstruction failure here
    # is never papered over with the original object -- it raises
    # `ExposureLedgerViolationError` fail-closed instead, exactly like
    # every other finding this builder detects.
    canonical_account = _reconstruct_canonical_account(portfolio_snapshot.account)
    reconstruction_findings: list[ExposureLedgerFinding] = []
    if canonical_account is None:
        reconstruction_findings.append(
            _finding(
                ExposureLedgerFindingKind.ACCOUNT_RECONSTRUCTION_FAILED,
                "account",
                "broker account does not satisfy canonical AccountInfo semantics",
            )
        )

    canonical_positions_list: list[Position] = []
    for index, position in enumerate(portfolio_snapshot.positions):
        canonical_position = _reconstruct_canonical_position(position)
        if canonical_position is None:
            reconstruction_findings.append(
                _finding(
                    ExposureLedgerFindingKind.POSITION_RECONSTRUCTION_FAILED,
                    f"positions[{index}]",
                    "broker position does not satisfy canonical Position semantics",
                )
            )
        else:
            canonical_positions_list.append(canonical_position)

    if reconstruction_findings:
        reconstruction_findings.sort(
            key=lambda finding: (finding.kind.value, finding.identifier, finding.detail)
        )
        raise ExposureLedgerViolationError(
            ExposureLedgerBuildResult(findings=tuple(reconstruction_findings))
        )

    canonical_positions = tuple(canonical_positions_list)

    findings: list[ExposureLedgerFinding] = []

    if canonical_account.currency != "USD":
        findings.append(
            _finding(
                ExposureLedgerFindingKind.NON_USD_ACCOUNT_CURRENCY,
                "account.currency",
                "exposure ledger requires a USD-denominated account",
            )
        )
    if canonical_account.equity <= 0:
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
        for position in canonical_positions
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
    account_equity = Decimal(str(canonical_account.equity))

    identity = compute_exposure_ledger_snapshot_identity(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity=portfolio_snapshot.account_snapshot_identity,
        account_currency=canonical_account.currency,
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
        account_currency=canonical_account.currency,
        account_equity=account_equity,
        positions=symbol_exposures,
        entry_obligations=sorted_obligations,
        gross_position_notional=gross_position_notional,
        reserved_entry_notional=reserved_entry_notional,
        gross_committed_notional=gross_committed_notional,
        computed_at=evaluated_at,
        exposure_ledger_snapshot_identity=identity,
    )
