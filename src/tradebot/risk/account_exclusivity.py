"""Pure account-exclusivity evaluation for new-entry eligibility.

This module consumes one immutable :class:`PortfolioSnapshot` and performs
no I/O. It does not size positions or route exits; it only proves whether a
new entry may proceed past this specific trust boundary.
"""

from __future__ import annotations

import math
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from tradebot.core.portfolio_snapshot import PortfolioSnapshot
from tradebot.core.position_reconstruction import POSITION_QUANTITY_EPSILON


class AccountExclusivityFindingKind(StrEnum):
    """Stable categories emitted by the account-exclusivity evaluator."""

    BROKER_ONLY_POSITION = "broker_only_position"
    DUPLICATE_BROKER_POSITION = "duplicate_broker_position"
    DUPLICATE_LOCAL_POSITION = "duplicate_local_position"
    FOREIGN_BROKER_OPEN_ORDER = "foreign_broker_open_order"
    INCOHERENT_SNAPSHOT = "incoherent_snapshot"
    LOCAL_ONLY_POSITION = "local_only_position"
    NONFINITE_BROKER_POSITION = "nonfinite_broker_position"
    NONFINITE_LOCAL_POSITION = "nonfinite_local_position"
    POSITION_QUANTITY_MISMATCH = "position_quantity_mismatch"


class AccountExclusivityFinding(BaseModel):
    """One deterministic reason a new entry is not account-exclusive."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: AccountExclusivityFindingKind
    identifier: str
    detail: str
    broker_quantity: float | None = None
    local_quantity: float | None = None


class AccountExclusivityResult(BaseModel):
    """Complete immutable evaluation result for one snapshot."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    findings: tuple[AccountExclusivityFinding, ...]

    @property
    def is_entry_safe(self) -> bool:
        """True only when the evaluator found no blocking evidence."""
        return not self.findings


class AccountExclusivityViolationError(Exception):
    """Raised when ``require_entry_safe`` rejects a new entry."""

    def __init__(self, result: AccountExclusivityResult) -> None:
        self.result = result
        super().__init__(
            f"account exclusivity rejected new entry with {len(result.findings)} finding(s)"
        )


def _finding(
    kind: AccountExclusivityFindingKind,
    identifier: str,
    detail: str,
    *,
    broker_quantity: float | None = None,
    local_quantity: float | None = None,
) -> AccountExclusivityFinding:
    return AccountExclusivityFinding(
        kind=kind,
        identifier=identifier,
        detail=detail,
        broker_quantity=broker_quantity,
        local_quantity=local_quantity,
    )


def evaluate_account_exclusivity(snapshot: PortfolioSnapshot) -> AccountExclusivityResult:
    """Evaluate whether ``snapshot`` is safe for a new entry.

    Broker positions and locally reconstructed positions are compared over
    their union, with an absent side treated as zero. Malformed evidence is
    reported and its affected symbol is excluded from secondary comparisons
    so one root defect does not produce misleading derivative findings.
    """
    findings: list[AccountExclusivityFinding] = []
    if not snapshot.is_coherent:
        findings.append(
            _finding(
                AccountExclusivityFindingKind.INCOHERENT_SNAPSHOT,
                "snapshot",
                "broker account, position, and open-order reads did not stabilize",
            )
        )

    evidence = snapshot.account_exclusivity
    known_ids = set(evidence.journal_known_broker_open_client_order_ids)
    for client_order_id in evidence.broker_open_client_order_ids:
        if client_order_id not in known_ids:
            findings.append(
                _finding(
                    AccountExclusivityFindingKind.FOREIGN_BROKER_OPEN_ORDER,
                    client_order_id,
                    "broker-open order is absent from the local journal evidence",
                )
            )

    broker_groups: dict[str, list[float]] = {}
    for position in snapshot.positions:
        broker_groups.setdefault(position.symbol, []).append(position.quantity)
    local_groups: dict[str, list[float]] = {}
    for position in evidence.local_positions:
        local_groups.setdefault(position.symbol, []).append(position.quantity)

    invalid_symbols: set[str] = set()
    broker_positions: dict[str, float] = {}
    for symbol, quantities in broker_groups.items():
        if len(quantities) != 1:
            invalid_symbols.add(symbol)
            findings.append(
                _finding(
                    AccountExclusivityFindingKind.DUPLICATE_BROKER_POSITION,
                    symbol,
                    "broker snapshot contains more than one position for the symbol",
                )
            )
            continue
        quantity = quantities[0]
        if not math.isfinite(quantity):
            invalid_symbols.add(symbol)
            findings.append(
                _finding(
                    AccountExclusivityFindingKind.NONFINITE_BROKER_POSITION,
                    symbol,
                    "broker position quantity is not finite",
                )
            )
            continue
        broker_positions[symbol] = quantity

    local_positions: dict[str, float] = {}
    for symbol, quantities in local_groups.items():
        if len(quantities) != 1:
            invalid_symbols.add(symbol)
            findings.append(
                _finding(
                    AccountExclusivityFindingKind.DUPLICATE_LOCAL_POSITION,
                    symbol,
                    "local evidence contains more than one position for the symbol",
                )
            )
            continue
        quantity = quantities[0]
        if not math.isfinite(quantity):
            invalid_symbols.add(symbol)
            findings.append(
                _finding(
                    AccountExclusivityFindingKind.NONFINITE_LOCAL_POSITION,
                    symbol,
                    "local reconstructed position quantity is not finite",
                )
            )
            continue
        local_positions[symbol] = quantity

    for symbol in sorted((set(broker_positions) | set(local_positions)) - invalid_symbols):
        broker_present = symbol in broker_positions
        local_present = symbol in local_positions
        broker_quantity = broker_positions.get(symbol, 0.0)
        local_quantity = local_positions.get(symbol, 0.0)
        if broker_present and not local_present:
            findings.append(
                _finding(
                    AccountExclusivityFindingKind.BROKER_ONLY_POSITION,
                    symbol,
                    "broker position has no locally reconstructed position",
                    broker_quantity=broker_quantity,
                    local_quantity=0.0,
                )
            )
        elif local_present and not broker_present:
            findings.append(
                _finding(
                    AccountExclusivityFindingKind.LOCAL_ONLY_POSITION,
                    symbol,
                    "locally reconstructed position is absent from the broker snapshot",
                    broker_quantity=0.0,
                    local_quantity=local_quantity,
                )
            )
        elif abs(broker_quantity - local_quantity) > POSITION_QUANTITY_EPSILON:
            findings.append(
                _finding(
                    AccountExclusivityFindingKind.POSITION_QUANTITY_MISMATCH,
                    symbol,
                    "broker and locally reconstructed quantities disagree beyond tolerance",
                    broker_quantity=broker_quantity,
                    local_quantity=local_quantity,
                )
            )

    findings.sort(key=lambda finding: (finding.kind.value, finding.identifier, finding.detail))
    return AccountExclusivityResult(findings=tuple(findings))


def require_entry_safe(snapshot: PortfolioSnapshot) -> AccountExclusivityResult:
    """Return the complete result or raise when a new entry is unsafe."""
    result = evaluate_account_exclusivity(snapshot)
    if not result.is_entry_safe:
        raise AccountExclusivityViolationError(result)
    return result
