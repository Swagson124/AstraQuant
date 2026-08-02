"""Pure broker-snapshot content and freshness authority for new risk.

The evaluator performs no I/O and receives evaluation time explicitly. It
reports complete immutable findings without deciding what an exit should do.
Only :func:`require_entry_snapshot_authoritative` raises, and that helper is
for entries or other risk increases only; it must never be used to suppress a
protective or otherwise risk-reducing exit.

The unkeyed content identity proves that a snapshot is internally consistent.
It is not proof that the snapshot came from a real broker. A future
``RiskContextService`` must enforce the trusted ``PortfolioAdapter`` path by
dependency wiring before this authority is used in production.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta
from enum import StrEnum
from typing import TypeVar

from pydantic import BaseModel, ConfigDict, ValidationError

from tradebot.core.models import AccountInfo, Order, Position
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    PortfolioSnapshot,
    compute_account_snapshot_identity,
)

MAX_BROKER_SNAPSHOT_ASSEMBLY_DURATION = timedelta(seconds=15)
MAX_BROKER_SNAPSHOT_AGE = timedelta(seconds=30)


class BrokerSnapshotAuthorityFindingKind(StrEnum):
    """Stable categories emitted by the broker-snapshot authority."""

    ASSEMBLY_DURATION_EXCEEDED = "assembly_duration_exceeded"
    FUTURE_SNAPSHOT = "future_snapshot"
    IDENTITY_MISMATCH = "identity_mismatch"
    IDENTITY_RECOMPUTATION_FAILED = "identity_recomputation_failed"
    INCOHERENT_SNAPSHOT = "incoherent_snapshot"
    INVALID_ACCOUNT = "invalid_account"
    INVALID_ACCOUNT_SNAPSHOT_IDENTITY = "invalid_account_snapshot_identity"
    INVALID_ASSEMBLY_COMPLETED_AT = "invalid_assembly_completed_at"
    INVALID_ASSEMBLY_INTERVAL = "invalid_assembly_interval"
    INVALID_ASSEMBLY_STARTED_AT = "invalid_assembly_started_at"
    INVALID_COHERENCE = "invalid_coherence"
    INVALID_EVALUATION_TIME = "invalid_evaluation_time"
    INVALID_BROKER_OPEN_ORDER = "invalid_broker_open_order"
    INVALID_POSITION = "invalid_position"
    INVALID_RETRY_COUNT = "invalid_retry_count"
    SNAPSHOT_TOO_OLD = "snapshot_too_old"
    UNSUPPORTED_SCHEMA_VERSION = "unsupported_schema_version"


class BrokerSnapshotAuthorityFinding(BaseModel):
    """One deterministic reason broker evidence cannot authorize new risk."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: BrokerSnapshotAuthorityFindingKind
    identifier: str
    detail: str


class BrokerSnapshotAuthorityResult(BaseModel):
    """Complete immutable evaluation result for one broker snapshot."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    findings: tuple[BrokerSnapshotAuthorityFinding, ...]

    @property
    def is_entry_authoritative(self) -> bool:
        """True only when this evidence may authorize a risk increase."""
        return not self.findings


class BrokerSnapshotAuthorityViolationError(Exception):
    """Raised when the entry-specific authority rejects broker evidence."""

    def __init__(self, result: BrokerSnapshotAuthorityResult) -> None:
        self.result = result
        super().__init__(
            "broker snapshot authority rejected new risk with " f"{len(result.findings)} finding(s)"
        )


def _finding(
    kind: BrokerSnapshotAuthorityFindingKind,
    identifier: str,
    detail: str,
) -> BrokerSnapshotAuthorityFinding:
    return BrokerSnapshotAuthorityFinding(
        kind=kind,
        identifier=identifier,
        detail=detail,
    )


def _is_utc_datetime(value: object) -> bool:
    return (
        isinstance(value, datetime)
        and value.tzinfo is not None
        and value.utcoffset() == timedelta(0)
    )


_LOWERCASE_HEX_DIGITS = frozenset("0123456789abcdef")
_NONFINITE_FIELDS: dict[type[BaseModel], tuple[str, ...]] = {
    AccountInfo: ("cash", "equity", "buying_power"),
    Position: ("quantity", "avg_entry_price"),
    Order: (
        "quantity",
        "limit_price",
        "stop_price",
        "filled_quantity",
        "filled_avg_price",
    ),
}
_CanonicalModelT = TypeVar("_CanonicalModelT", bound=BaseModel)


def _is_canonical_identity(value: object) -> bool:
    return (
        type(value) is str
        and len(value) == 64
        and all(character in _LOWERCASE_HEX_DIGITS for character in value)
    )


def _contains_nonfinite_number(value: BaseModel, expected_type: type[BaseModel]) -> bool:
    for field_name in _NONFINITE_FIELDS[expected_type]:
        field_value = getattr(value, field_name, None)
        if isinstance(field_value, (int, float)) and not math.isfinite(field_value):
            return True
    return False


def _reconstruct_canonical_model(
    value: object,
    expected_type: type[_CanonicalModelT],
) -> _CanonicalModelT | None:
    if type(value) is not expected_type:
        return None
    try:
        field_values = {
            field_name: getattr(value, field_name) for field_name in expected_type.model_fields
        }
        if _contains_nonfinite_number(value, expected_type):
            # Preserve the identity canonicalizer's specific non-finite
            # failure instead of replacing it with a generic DTO finding.
            return value
        return expected_type.model_validate(field_values, strict=True)
    except (AttributeError, TypeError, ValidationError, ValueError):
        return None


def evaluate_broker_snapshot_authority(
    snapshot: PortfolioSnapshot,
    *,
    evaluated_at: datetime,
) -> BrokerSnapshotAuthorityResult:
    """Return every reason ``snapshot`` cannot authorize a new entry.

    The code-owned 15-second assembly and 30-second age limits cannot be
    replaced by caller policy. Age is measured from assembly start, so slow
    acquisition never makes old broker evidence appear fresh.
    """
    findings: list[BrokerSnapshotAuthorityFinding] = []

    schema_is_supported = (
        type(snapshot.schema_version) is int
        and snapshot.schema_version == BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION
    )
    if not schema_is_supported:
        findings.append(
            _finding(
                BrokerSnapshotAuthorityFindingKind.UNSUPPORTED_SCHEMA_VERSION,
                "schema_version",
                "broker snapshot schema version is not the exact supported integer",
            )
        )

    if type(snapshot.is_coherent) is not bool:
        findings.append(
            _finding(
                BrokerSnapshotAuthorityFindingKind.INVALID_COHERENCE,
                "is_coherent",
                "broker snapshot coherence marker must be an exact boolean",
            )
        )
    elif not snapshot.is_coherent:
        findings.append(
            _finding(
                BrokerSnapshotAuthorityFindingKind.INCOHERENT_SNAPSHOT,
                "snapshot",
                "broker account, position, and open-order reads did not stabilize",
            )
        )

    if type(snapshot.retry_count) is not int or snapshot.retry_count < 1:
        findings.append(
            _finding(
                BrokerSnapshotAuthorityFindingKind.INVALID_RETRY_COUNT,
                "retry_count",
                "broker snapshot retry count must be a positive exact integer",
            )
        )

    identity_is_canonical = _is_canonical_identity(snapshot.account_snapshot_identity)
    if not identity_is_canonical:
        findings.append(
            _finding(
                BrokerSnapshotAuthorityFindingKind.INVALID_ACCOUNT_SNAPSHOT_IDENTITY,
                "account_snapshot_identity",
                "account snapshot identity must be an exact built-in str containing "
                "64 lowercase hexadecimal characters",
            )
        )

    canonical_account = _reconstruct_canonical_model(snapshot.account, AccountInfo)
    nested_content_is_canonical = canonical_account is not None
    if canonical_account is None:
        nested_content_is_canonical = False
        findings.append(
            _finding(
                BrokerSnapshotAuthorityFindingKind.INVALID_ACCOUNT,
                "account",
                "broker account does not satisfy canonical AccountInfo semantics",
            )
        )

    canonical_positions: tuple[Position, ...] | None = None
    if type(snapshot.positions) is not tuple:
        nested_content_is_canonical = False
        findings.append(
            _finding(
                BrokerSnapshotAuthorityFindingKind.INVALID_POSITION,
                "positions",
                "broker positions must be an exact tuple of canonical Position values",
            )
        )
    else:
        reconstructed_positions: list[Position] = []
        for index, position in enumerate(snapshot.positions):
            canonical_position = _reconstruct_canonical_model(position, Position)
            if canonical_position is None:
                nested_content_is_canonical = False
                findings.append(
                    _finding(
                        BrokerSnapshotAuthorityFindingKind.INVALID_POSITION,
                        f"positions[{index}]",
                        "broker position does not satisfy canonical Position semantics",
                    )
                )
            else:
                reconstructed_positions.append(canonical_position)
        canonical_positions = tuple(reconstructed_positions)

    canonical_broker_open_orders: tuple[Order, ...] | None = None
    if type(snapshot.broker_open_orders) is not tuple:
        nested_content_is_canonical = False
        findings.append(
            _finding(
                BrokerSnapshotAuthorityFindingKind.INVALID_BROKER_OPEN_ORDER,
                "broker_open_orders",
                "broker open orders must be an exact tuple of canonical Order values",
            )
        )
    else:
        reconstructed_orders: list[Order] = []
        for index, order in enumerate(snapshot.broker_open_orders):
            canonical_order = _reconstruct_canonical_model(order, Order)
            if canonical_order is None:
                nested_content_is_canonical = False
                findings.append(
                    _finding(
                        BrokerSnapshotAuthorityFindingKind.INVALID_BROKER_OPEN_ORDER,
                        f"broker_open_orders[{index}]",
                        "broker open order does not satisfy canonical Order semantics",
                    )
                )
            else:
                reconstructed_orders.append(canonical_order)
        canonical_broker_open_orders = tuple(reconstructed_orders)

    started_is_utc = _is_utc_datetime(snapshot.assembly_started_at)
    completed_is_utc = _is_utc_datetime(snapshot.assembly_completed_at)
    evaluated_is_utc = _is_utc_datetime(evaluated_at)
    if not started_is_utc:
        findings.append(
            _finding(
                BrokerSnapshotAuthorityFindingKind.INVALID_ASSEMBLY_STARTED_AT,
                "assembly_started_at",
                "assembly start must be a timezone-aware UTC datetime",
            )
        )
    if not completed_is_utc:
        findings.append(
            _finding(
                BrokerSnapshotAuthorityFindingKind.INVALID_ASSEMBLY_COMPLETED_AT,
                "assembly_completed_at",
                "assembly completion must be a timezone-aware UTC datetime",
            )
        )
    if not evaluated_is_utc:
        findings.append(
            _finding(
                BrokerSnapshotAuthorityFindingKind.INVALID_EVALUATION_TIME,
                "evaluated_at",
                "evaluation time must be a timezone-aware UTC datetime",
            )
        )

    if started_is_utc and completed_is_utc:
        if snapshot.assembly_started_at > snapshot.assembly_completed_at:
            findings.append(
                _finding(
                    BrokerSnapshotAuthorityFindingKind.INVALID_ASSEMBLY_INTERVAL,
                    "assembly_interval",
                    "assembly completion precedes assembly start",
                )
            )
        elif (
            snapshot.assembly_completed_at - snapshot.assembly_started_at
            > MAX_BROKER_SNAPSHOT_ASSEMBLY_DURATION
        ):
            findings.append(
                _finding(
                    BrokerSnapshotAuthorityFindingKind.ASSEMBLY_DURATION_EXCEEDED,
                    "assembly_interval",
                    "broker snapshot assembly exceeded the code-owned 15-second limit",
                )
            )

        if evaluated_is_utc:
            if (
                snapshot.assembly_started_at > evaluated_at
                or snapshot.assembly_completed_at > evaluated_at
            ):
                findings.append(
                    _finding(
                        BrokerSnapshotAuthorityFindingKind.FUTURE_SNAPSHOT,
                        "assembly_interval",
                        "broker snapshot contains evidence from after evaluation time",
                    )
                )
            elif evaluated_at - snapshot.assembly_started_at > MAX_BROKER_SNAPSHOT_AGE:
                findings.append(
                    _finding(
                        BrokerSnapshotAuthorityFindingKind.SNAPSHOT_TOO_OLD,
                        "assembly_started_at",
                        "broker snapshot age exceeded the code-owned 30-second limit",
                    )
                )

    if (
        schema_is_supported
        and nested_content_is_canonical
        and canonical_account is not None
        and canonical_positions is not None
        and canonical_broker_open_orders is not None
    ):
        try:
            expected_identity = compute_account_snapshot_identity(
                schema_version=snapshot.schema_version,
                assembly_started_at=snapshot.assembly_started_at,
                assembly_completed_at=snapshot.assembly_completed_at,
                is_coherent=snapshot.is_coherent,
                retry_count=snapshot.retry_count,
                account=canonical_account,
                positions=canonical_positions,
                broker_open_orders=canonical_broker_open_orders,
            )
        except (AttributeError, TypeError, ValueError) as exc:
            findings.append(
                _finding(
                    BrokerSnapshotAuthorityFindingKind.IDENTITY_RECOMPUTATION_FAILED,
                    "account_snapshot_identity",
                    f"broker-only content could not be canonicalized: {type(exc).__name__}",
                )
            )
        else:
            if identity_is_canonical and snapshot.account_snapshot_identity != expected_identity:
                findings.append(
                    _finding(
                        BrokerSnapshotAuthorityFindingKind.IDENTITY_MISMATCH,
                        "account_snapshot_identity",
                        "stored identity does not match canonical broker-only content",
                    )
                )

    findings.sort(key=lambda finding: (finding.kind.value, finding.identifier, finding.detail))
    return BrokerSnapshotAuthorityResult(findings=tuple(findings))


def require_entry_snapshot_authoritative(
    snapshot: PortfolioSnapshot,
    *,
    evaluated_at: datetime,
) -> BrokerSnapshotAuthorityResult:
    """Return the result or reject an entry/risk increase fail-closed.

    This is deliberately not an exit-authorization API. Protective and
    risk-reducing exits must not call it.
    """
    result = evaluate_broker_snapshot_authority(snapshot, evaluated_at=evaluated_at)
    if not result.is_entry_authoritative:
        raise BrokerSnapshotAuthorityViolationError(result)
    return result
