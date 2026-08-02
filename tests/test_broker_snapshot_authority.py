"""Phase 7B Slice 9 broker-snapshot identity and freshness authority."""

from __future__ import annotations

import inspect
import re
import subprocess
import sys
import textwrap
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.core.models import (
    AccountInfo,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    TimeInForce,
)
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    AccountExclusivityEvidence,
    LocalPositionQuantity,
    PortfolioSnapshot,
    compute_account_snapshot_identity,
)
from tradebot.risk.broker_snapshot_authority import (
    MAX_BROKER_SNAPSHOT_AGE,
    MAX_BROKER_SNAPSHOT_ASSEMBLY_DURATION,
    BrokerSnapshotAuthorityFindingKind,
    BrokerSnapshotAuthorityViolationError,
    evaluate_broker_snapshot_authority,
    require_entry_snapshot_authoritative,
)

STARTED_AT = datetime(2026, 8, 1, 12, 0, tzinfo=UTC)
COMPLETED_AT = STARTED_AT + timedelta(seconds=15)
EVALUATED_AT = STARTED_AT + timedelta(seconds=30)


def _account(**overrides: object) -> AccountInfo:
    values: dict[str, object] = {
        "account_id": "acct-1",
        "is_active": True,
        "is_trading_blocked": False,
        "currency": "USD",
        "cash": 100_000.0,
        "equity": 100_500.0,
        "buying_power": 200_000.0,
    }
    values.update(overrides)
    return AccountInfo(**values)


def _position(**overrides: object) -> Position:
    values: dict[str, object] = {
        "symbol": "SPY",
        "quantity": 2.5,
        "avg_entry_price": 450.25,
        "current_price": 452.75,
    }
    values.update(overrides)
    return Position(**values)


def _order(**overrides: object) -> Order:
    values: dict[str, object] = {
        "client_order_id": "tb-1",
        "symbol": "SPY",
        "side": OrderSide.BUY,
        "quantity": 2.5,
        "order_type": OrderType.LIMIT,
        "time_in_force": TimeInForce.DAY,
        "status": OrderStatus.SUBMITTED,
        "limit_price": 449.5,
        "stop_price": 430.0,
        "broker_order_id": "broker-1",
        "filled_quantity": 0.5,
        "filled_avg_price": 449.75,
        "submitted_at": STARTED_AT - timedelta(seconds=2),
        "updated_at": STARTED_AT,
    }
    values.update(overrides)
    return Order(**values)


def _identity(
    *,
    schema_version: int = BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    assembly_started_at: datetime = STARTED_AT,
    assembly_completed_at: datetime = COMPLETED_AT,
    is_coherent: bool = True,
    retry_count: int = 1,
    account: AccountInfo | None = None,
    positions: tuple[Position, ...] | None = None,
    broker_open_orders: tuple[Order, ...] | None = None,
) -> str:
    return compute_account_snapshot_identity(
        schema_version=schema_version,
        assembly_started_at=assembly_started_at,
        assembly_completed_at=assembly_completed_at,
        is_coherent=is_coherent,
        retry_count=retry_count,
        account=account or _account(),
        positions=positions if positions is not None else (_position(),),
        broker_open_orders=(broker_open_orders if broker_open_orders is not None else (_order(),)),
    )


def _snapshot(
    *,
    assembly_started_at: datetime = STARTED_AT,
    assembly_completed_at: datetime = COMPLETED_AT,
    is_coherent: bool = True,
    retry_count: int = 1,
    account: AccountInfo | None = None,
    positions: tuple[Position, ...] | None = None,
    broker_open_orders: tuple[Order, ...] | None = None,
    account_snapshot_identity: str | None = None,
) -> PortfolioSnapshot:
    resolved_account = account or _account()
    resolved_positions = positions if positions is not None else (_position(),)
    resolved_orders = broker_open_orders if broker_open_orders is not None else (_order(),)
    broker_ids = tuple(sorted(order.client_order_id for order in resolved_orders))
    local_positions = tuple(
        LocalPositionQuantity(symbol=position.symbol, quantity=position.quantity)
        for position in sorted(resolved_positions, key=lambda position: position.symbol)
    )
    identity = account_snapshot_identity or compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=assembly_started_at,
        assembly_completed_at=assembly_completed_at,
        is_coherent=is_coherent,
        retry_count=retry_count,
        account=resolved_account,
        positions=resolved_positions,
        broker_open_orders=resolved_orders,
    )
    return PortfolioSnapshot(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=assembly_started_at,
        assembly_completed_at=assembly_completed_at,
        is_coherent=is_coherent,
        retry_count=retry_count,
        account=resolved_account,
        positions=resolved_positions,
        broker_open_orders=resolved_orders,
        nonterminal_orders=resolved_orders,
        integrity_flags=(),
        account_exclusivity=AccountExclusivityEvidence(
            broker_open_client_order_ids=broker_ids,
            journal_known_broker_open_client_order_ids=broker_ids,
            local_positions=local_positions,
        ),
        account_snapshot_identity=identity,
    )


def _unsafe_update(snapshot: PortfolioSnapshot, **changes: object) -> PortfolioSnapshot:
    """Simulate a Pydantic validation bypass the risk verifier must distrust."""
    return PortfolioSnapshot.model_construct(**{**snapshot.__dict__, **changes})


def _bypass_snapshot_validation(
    snapshot: PortfolioSnapshot, bypass: str, **changes: object
) -> PortfolioSnapshot:
    if bypass == "model_copy":
        return snapshot.model_copy(update=changes)
    if bypass == "model_construct":
        return PortfolioSnapshot.model_construct(**{**snapshot.__dict__, **changes})
    raise AssertionError(f"unsupported test bypass {bypass!r}")


class _DeceptiveIdentity(str):
    """A str subclass that lies to both equality operators."""

    def __eq__(self, other: object) -> bool:
        return True

    def __ne__(self, other: object) -> bool:
        return False


IDENTITY_CORRUPTION_CASES = [
    pytest.param(_DeceptiveIdentity("0" * 64), id="deceptive-str-subclass"),
    pytest.param("A" * 64, id="uppercase-hex"),
    pytest.param("g" * 64, id="non-hex"),
    pytest.param("0" * 63, id="short-hash"),
]


def _snapshot_with_nested_type_corruption(
    component: str, bypass: str
) -> tuple[PortfolioSnapshot, str]:
    snapshot = _snapshot()
    account = snapshot.account
    positions = snapshot.positions
    broker_open_orders = snapshot.broker_open_orders

    if component == "account":
        values = {**account.__dict__, "cash": "100000.0"}
        account = (
            account.model_copy(update={"cash": "100000.0"})
            if bypass == "model_copy"
            else AccountInfo.model_construct(**values)
        )
        expected_kind = "invalid_account"
    elif component == "position":
        position = positions[0]
        values = {**position.__dict__, "quantity": "2.5"}
        corrupt_position = (
            position.model_copy(update={"quantity": "2.5"})
            if bypass == "model_copy"
            else Position.model_construct(**values)
        )
        positions = (corrupt_position,)
        expected_kind = "invalid_position"
    elif component == "broker_open_order":
        order = broker_open_orders[0]
        values = {**order.__dict__, "quantity": "2.5"}
        corrupt_order = (
            order.model_copy(update={"quantity": "2.5"})
            if bypass == "model_copy"
            else Order.model_construct(**values)
        )
        broker_open_orders = (corrupt_order,)
        expected_kind = "invalid_broker_open_order"
    else:  # pragma: no cover - test table is closed below
        raise AssertionError(f"unsupported nested component {component!r}")

    matching_identity = compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=snapshot.assembly_started_at,
        assembly_completed_at=snapshot.assembly_completed_at,
        is_coherent=snapshot.is_coherent,
        retry_count=snapshot.retry_count,
        account=account,
        positions=positions,
        broker_open_orders=broker_open_orders,
    )
    return (
        _bypass_snapshot_validation(
            snapshot,
            bypass,
            account=account,
            positions=positions,
            broker_open_orders=broker_open_orders,
            account_snapshot_identity=matching_identity,
        ),
        expected_kind,
    )


def _snapshot_with_numeric_widening(component: str, bypass: str) -> PortfolioSnapshot:
    snapshot = _snapshot()
    account = snapshot.account
    positions = snapshot.positions
    broker_open_orders = snapshot.broker_open_orders

    if component == "account":
        values = {**account.__dict__, "cash": 100_000}
        account = (
            account.model_copy(update={"cash": 100_000})
            if bypass == "model_copy"
            else AccountInfo.model_construct(**values)
        )
    elif component == "position":
        position = positions[0]
        values = {**position.__dict__, "quantity": 2}
        widened_position = (
            position.model_copy(update={"quantity": 2})
            if bypass == "model_copy"
            else Position.model_construct(**values)
        )
        positions = (widened_position,)
    elif component == "broker_open_order":
        order = broker_open_orders[0]
        values = {**order.__dict__, "stop_price": 430}
        widened_order = (
            order.model_copy(update={"stop_price": 430})
            if bypass == "model_copy"
            else Order.model_construct(**values)
        )
        broker_open_orders = (widened_order,)
    else:  # pragma: no cover - test table is closed below
        raise AssertionError(f"unsupported nested component {component!r}")

    raw_identity = compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=snapshot.assembly_started_at,
        assembly_completed_at=snapshot.assembly_completed_at,
        is_coherent=snapshot.is_coherent,
        retry_count=snapshot.retry_count,
        account=account,
        positions=positions,
        broker_open_orders=broker_open_orders,
    )
    return _bypass_snapshot_validation(
        snapshot,
        bypass,
        account=account,
        positions=positions,
        broker_open_orders=broker_open_orders,
        account_snapshot_identity=raw_identity,
    )


def _kinds(
    snapshot: PortfolioSnapshot, *, evaluated_at: datetime = EVALUATED_AT
) -> tuple[BrokerSnapshotAuthorityFindingKind, ...]:
    return tuple(
        finding.kind
        for finding in evaluate_broker_snapshot_authority(
            snapshot, evaluated_at=evaluated_at
        ).findings
    )


# --- Canonical version-2 broker-only content identity ---


def test_identity_is_exact_lowercase_sha256_for_pinned_version_two_fixture():
    assert BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION == 2
    identity = _identity()
    assert identity == "38ad87dc15a49bcd3c8ad3deb6c246e7d3f5202598800f1332aef3d00fb1f7e4"
    assert re.fullmatch(r"[0-9a-f]{64}", identity)


ACCOUNT_FIELD_ALTERNATIVES = {
    "account_id": "acct-2",
    "is_active": False,
    "is_trading_blocked": True,
    "currency": "EUR",
    "cash": 99_999.0,
    "equity": 100_499.0,
    "buying_power": 199_999.0,
}


@pytest.mark.parametrize(("field", "replacement"), ACCOUNT_FIELD_ALTERNATIVES.items())
def test_every_account_field_changes_identity(field, replacement):
    assert set(ACCOUNT_FIELD_ALTERNATIVES) == set(AccountInfo.model_fields)
    changed = _account().model_copy(update={field: replacement})
    assert _identity(account=changed) != _identity()


POSITION_FIELD_ALTERNATIVES = {
    "symbol": "QQQ",
    "quantity": 3.5,
    "avg_entry_price": 451.25,
    "current_price": 453.25,
}


@pytest.mark.parametrize(("field", "replacement"), POSITION_FIELD_ALTERNATIVES.items())
def test_every_position_field_changes_identity(field, replacement):
    assert set(POSITION_FIELD_ALTERNATIVES) == set(Position.model_fields)
    changed = _position().model_copy(update={field: replacement})
    assert _identity(positions=(changed,)) != _identity()


ORDER_FIELD_ALTERNATIVES = {
    "client_order_id": "tb-2",
    "symbol": "QQQ",
    "side": OrderSide.SELL,
    "quantity": 3.5,
    "order_type": OrderType.STOP_LIMIT,
    "time_in_force": TimeInForce.GTC,
    "status": OrderStatus.PARTIALLY_FILLED,
    "limit_price": 448.5,
    "stop_price": 429.0,
    "broker_order_id": "broker-2",
    "filled_quantity": 1.5,
    "filled_avg_price": 450.0,
    "submitted_at": STARTED_AT - timedelta(seconds=1),
    "updated_at": STARTED_AT + timedelta(seconds=1),
}


@pytest.mark.parametrize(("field", "replacement"), ORDER_FIELD_ALTERNATIVES.items())
def test_every_broker_open_order_field_changes_identity(field, replacement):
    assert set(ORDER_FIELD_ALTERNATIVES) == set(Order.model_fields)
    changed = _order().model_copy(update={field: replacement})
    assert _identity(broker_open_orders=(changed,)) != _identity()


@pytest.mark.parametrize(
    ("field", "replacement"),
    [
        ("assembly_started_at", STARTED_AT - timedelta(microseconds=1)),
        ("assembly_completed_at", COMPLETED_AT - timedelta(microseconds=1)),
        ("is_coherent", False),
        ("retry_count", 2),
    ],
)
def test_every_assembly_and_coherence_field_changes_identity(field, replacement):
    values = {
        "assembly_started_at": STARTED_AT,
        "assembly_completed_at": COMPLETED_AT,
        "is_coherent": True,
        "retry_count": 1,
    }
    values[field] = replacement
    assert _identity(**values) != _identity()


def test_broker_return_order_does_not_change_identity_and_duplicates_are_preserved():
    positions = (_position(), _position(symbol="QQQ", quantity=3.0))
    orders = (
        _order(),
        _order(client_order_id="tb-2", symbol="QQQ", broker_order_id="broker-2"),
    )
    forward = _identity(positions=positions, broker_open_orders=orders)
    reverse = _identity(
        positions=tuple(reversed(positions)),
        broker_open_orders=tuple(reversed(orders)),
    )
    duplicate = _identity(
        positions=positions + (positions[0],),
        broker_open_orders=orders + (orders[0],),
    )
    assert forward == reverse
    assert duplicate != forward


@pytest.mark.parametrize("field", ["cash", "equity", "buying_power"])
def test_identity_rejects_nonfinite_account_numbers(field):
    account = _account().model_copy(update={field: float("nan")})
    with pytest.raises(ValueError, match="non-finite"):
        _identity(account=account)


@pytest.mark.parametrize("field", ["quantity", "avg_entry_price", "current_price"])
def test_identity_rejects_nonfinite_position_numbers(field):
    position = _position().model_copy(update={field: float("inf")})
    with pytest.raises(ValueError, match="non-finite"):
        _identity(positions=(position,))


@pytest.mark.parametrize(
    "field",
    [
        "quantity",
        "limit_price",
        "stop_price",
        "filled_quantity",
        "filled_avg_price",
    ],
)
def test_identity_rejects_nonfinite_broker_order_numbers(field):
    order = _order().model_copy(update={field: float("-inf")})
    with pytest.raises(ValueError, match="non-finite"):
        _identity(broker_open_orders=(order,))


@pytest.mark.parametrize("schema_version", [True, "2", 2.0, 1, 3])
def test_identity_helper_rejects_caller_selected_or_coercible_schema_versions(
    schema_version,
):
    with pytest.raises(ValueError, match="schema_version"):
        compute_account_snapshot_identity(
            schema_version=schema_version,
            assembly_started_at=STARTED_AT,
            assembly_completed_at=COMPLETED_AT,
            is_coherent=True,
            retry_count=1,
            account=_account(),
            positions=(_position(),),
            broker_open_orders=(_order(),),
        )


# --- Ordinary PortfolioSnapshot construction ---


@pytest.mark.parametrize("field", ["broker_open_orders", "account_snapshot_identity"])
def test_enriched_broker_evidence_fields_are_required(field):
    values = _snapshot().model_dump()
    del values[field]
    with pytest.raises(ValidationError):
        PortfolioSnapshot(**values)


@pytest.mark.parametrize("schema_version", [True, "2", 2.0, 1, 3])
def test_snapshot_rejects_unsupported_or_coercible_schema_versions(schema_version):
    values = _snapshot().model_dump()
    values["schema_version"] = schema_version
    with pytest.raises(ValidationError, match="schema_version"):
        PortfolioSnapshot(**values)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("assembly_started_at", datetime(2026, 8, 1, 12, 0)),
        (
            "assembly_completed_at",
            datetime(2026, 8, 1, 7, 0, 15, tzinfo=timezone(timedelta(hours=-5))),
        ),
        ("assembly_started_at", COMPLETED_AT + timedelta(microseconds=1)),
    ],
)
def test_snapshot_rejects_non_utc_or_reversed_assembly_timestamps(field, value):
    values = _snapshot().model_dump()
    values[field] = value
    with pytest.raises(ValidationError):
        PortfolioSnapshot(**values)


def test_snapshot_rejects_identity_disagreement():
    values = _snapshot().model_dump()
    values["account_snapshot_identity"] = "0" * 64
    with pytest.raises(ValidationError, match="account_snapshot_identity"):
        PortfolioSnapshot(**values)


def test_snapshot_is_frozen_and_rejects_unknown_fields():
    snapshot = _snapshot()
    with pytest.raises(ValidationError):
        snapshot.account_snapshot_identity = "0" * 64
    with pytest.raises(ValidationError):
        PortfolioSnapshot(**snapshot.model_dump(), unexpected=True)


# --- Pure entry-specific authority ---


def test_code_owned_limits_and_exact_valid_boundaries_are_authoritative():
    assert MAX_BROKER_SNAPSHOT_ASSEMBLY_DURATION == timedelta(seconds=15)
    assert MAX_BROKER_SNAPSHOT_AGE == timedelta(seconds=30)
    result = evaluate_broker_snapshot_authority(_snapshot(), evaluated_at=EVALUATED_AT)
    assert result.is_entry_authoritative is True
    assert result.findings == ()
    assert require_entry_snapshot_authoritative(_snapshot(), evaluated_at=EVALUATED_AT) == result


def test_one_microsecond_over_assembly_limit_is_rejected():
    snapshot = _snapshot(
        assembly_completed_at=STARTED_AT
        + MAX_BROKER_SNAPSHOT_ASSEMBLY_DURATION
        + timedelta(microseconds=1)
    )
    assert _kinds(snapshot) == (BrokerSnapshotAuthorityFindingKind.ASSEMBLY_DURATION_EXCEEDED,)


def test_one_microsecond_over_age_limit_is_rejected_from_assembly_start():
    evaluated_at = STARTED_AT + MAX_BROKER_SNAPSHOT_AGE + timedelta(microseconds=1)
    assert _kinds(_snapshot(), evaluated_at=evaluated_at) == (
        BrokerSnapshotAuthorityFindingKind.SNAPSHOT_TOO_OLD,
    )


def test_future_evidence_is_rejected():
    future_start = EVALUATED_AT + timedelta(microseconds=1)
    snapshot = _snapshot(
        assembly_started_at=future_start,
        assembly_completed_at=future_start,
    )
    assert _kinds(snapshot) == (BrokerSnapshotAuthorityFindingKind.FUTURE_SNAPSHOT,)


def test_incoherent_evidence_is_rejected():
    assert _kinds(_snapshot(is_coherent=False)) == (
        BrokerSnapshotAuthorityFindingKind.INCOHERENT_SNAPSHOT,
    )


@pytest.mark.parametrize("schema_version", [True, "2", 2.0, 1, 3])
def test_unsafe_schema_version_bypass_fails_closed(schema_version):
    snapshot = _unsafe_update(_snapshot(), schema_version=schema_version)
    assert BrokerSnapshotAuthorityFindingKind.UNSUPPORTED_SCHEMA_VERSION in _kinds(snapshot)


@pytest.mark.parametrize("is_coherent", [1, "true", None])
def test_unsafe_coherence_type_bypass_fails_closed(is_coherent):
    snapshot = _unsafe_update(_snapshot(), is_coherent=is_coherent)
    assert BrokerSnapshotAuthorityFindingKind.INVALID_COHERENCE in _kinds(snapshot)


@pytest.mark.parametrize("retry_count", [True, 0, -1, 1.0, "1"])
def test_unsafe_retry_count_bypass_fails_closed(retry_count):
    snapshot = _unsafe_update(_snapshot(), retry_count=retry_count)
    assert BrokerSnapshotAuthorityFindingKind.INVALID_RETRY_COUNT in _kinds(snapshot)


@pytest.mark.parametrize(
    ("field", "value", "expected_kind"),
    [
        (
            "assembly_started_at",
            datetime(2026, 8, 1, 12, 0),
            BrokerSnapshotAuthorityFindingKind.INVALID_ASSEMBLY_STARTED_AT,
        ),
        (
            "assembly_completed_at",
            datetime(2026, 8, 1, 7, 0, 15, tzinfo=timezone(timedelta(hours=-5))),
            BrokerSnapshotAuthorityFindingKind.INVALID_ASSEMBLY_COMPLETED_AT,
        ),
    ],
)
def test_unsafe_timestamp_bypass_fails_closed(field, value, expected_kind):
    assert expected_kind in _kinds(_unsafe_update(_snapshot(), **{field: value}))


def test_reversed_assembly_interval_bypass_fails_closed():
    snapshot = _unsafe_update(
        _snapshot(),
        assembly_started_at=COMPLETED_AT + timedelta(microseconds=1),
        assembly_completed_at=COMPLETED_AT,
    )
    assert BrokerSnapshotAuthorityFindingKind.INVALID_ASSEMBLY_INTERVAL in _kinds(snapshot)


@pytest.mark.parametrize(
    "evaluated_at",
    [
        datetime(2026, 8, 1, 12, 0),
        datetime(2026, 8, 1, 7, 0, tzinfo=timezone(timedelta(hours=-5))),
    ],
)
def test_invalid_evaluation_time_is_reported_instead_of_reading_a_clock(evaluated_at):
    assert _kinds(_snapshot(), evaluated_at=evaluated_at) == (
        BrokerSnapshotAuthorityFindingKind.INVALID_EVALUATION_TIME,
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"account": _account(cash=99_000.0)},
        {"positions": (_position(quantity=3.0),)},
        {"broker_open_orders": (_order(limit_price=448.0),)},
        {"assembly_started_at": STARTED_AT + timedelta(microseconds=1)},
        {"assembly_completed_at": COMPLETED_AT - timedelta(microseconds=1)},
        {"is_coherent": False},
        {"retry_count": 2},
    ],
)
def test_unsafe_content_tamper_with_stale_identity_is_rejected(changes):
    snapshot = _unsafe_update(_snapshot(), **changes)
    assert BrokerSnapshotAuthorityFindingKind.IDENTITY_MISMATCH in _kinds(snapshot)


@pytest.mark.parametrize("identity", IDENTITY_CORRUPTION_CASES)
@pytest.mark.parametrize("bypass", ["model_copy", "model_construct"])
def test_evaluator_rejects_noncanonical_identity_before_deceptive_comparison(identity, bypass):
    snapshot = _bypass_snapshot_validation(_snapshot(), bypass, account_snapshot_identity=identity)
    result = evaluate_broker_snapshot_authority(snapshot, evaluated_at=EVALUATED_AT)
    assert result.is_entry_authoritative is False
    assert "invalid_account_snapshot_identity" in {
        finding.kind.value for finding in result.findings
    }


@pytest.mark.parametrize("identity", IDENTITY_CORRUPTION_CASES)
@pytest.mark.parametrize("bypass", ["model_copy", "model_construct"])
def test_entry_api_rejects_noncanonical_identity_before_deceptive_comparison(identity, bypass):
    snapshot = _bypass_snapshot_validation(_snapshot(), bypass, account_snapshot_identity=identity)
    with pytest.raises(BrokerSnapshotAuthorityViolationError) as raised:
        require_entry_snapshot_authoritative(snapshot, evaluated_at=EVALUATED_AT)
    assert "invalid_account_snapshot_identity" in {
        finding.kind.value for finding in raised.value.result.findings
    }


@pytest.mark.parametrize("component", ["account", "position", "broker_open_order"])
@pytest.mark.parametrize("bypass", ["model_copy", "model_construct"])
def test_evaluator_revalidates_nested_dto_semantics_before_identity_trust(component, bypass):
    snapshot, expected_kind = _snapshot_with_nested_type_corruption(component, bypass)
    result = evaluate_broker_snapshot_authority(snapshot, evaluated_at=EVALUATED_AT)
    assert result.is_entry_authoritative is False
    assert expected_kind in {finding.kind.value for finding in result.findings}


@pytest.mark.parametrize("component", ["account", "position", "broker_open_order"])
@pytest.mark.parametrize("bypass", ["model_copy", "model_construct"])
def test_entry_api_revalidates_nested_dto_semantics_before_identity_trust(component, bypass):
    snapshot, expected_kind = _snapshot_with_nested_type_corruption(component, bypass)
    with pytest.raises(BrokerSnapshotAuthorityViolationError) as raised:
        require_entry_snapshot_authoritative(snapshot, evaluated_at=EVALUATED_AT)
    assert expected_kind in {finding.kind.value for finding in raised.value.result.findings}


@pytest.mark.parametrize("component", ["account", "position", "broker_open_order"])
@pytest.mark.parametrize("bypass", ["model_copy", "model_construct"])
def test_evaluator_hashes_strictly_reconstructed_numeric_types(component, bypass):
    snapshot = _snapshot_with_numeric_widening(component, bypass)
    assert _kinds(snapshot) == (BrokerSnapshotAuthorityFindingKind.IDENTITY_MISMATCH,)


@pytest.mark.parametrize("component", ["account", "position", "broker_open_order"])
@pytest.mark.parametrize("bypass", ["model_copy", "model_construct"])
def test_entry_api_hashes_strictly_reconstructed_numeric_types(component, bypass):
    snapshot = _snapshot_with_numeric_widening(component, bypass)
    with pytest.raises(BrokerSnapshotAuthorityViolationError) as raised:
        require_entry_snapshot_authoritative(snapshot, evaluated_at=EVALUATED_AT)
    assert tuple(finding.kind for finding in raised.value.result.findings) == (
        BrokerSnapshotAuthorityFindingKind.IDENTITY_MISMATCH,
    )


def test_nonfinite_unsafe_content_is_a_finding_not_an_evaluator_crash():
    unsafe_account = _account().model_copy(update={"cash": float("nan")})
    snapshot = _unsafe_update(_snapshot(), account=unsafe_account)
    assert _kinds(snapshot) == (BrokerSnapshotAuthorityFindingKind.IDENTITY_RECOMPUTATION_FAILED,)


def test_findings_accumulate_in_deterministic_kind_and_identifier_order():
    snapshot = _unsafe_update(
        _snapshot(),
        is_coherent=False,
        retry_count=0,
        account_snapshot_identity="0" * 64,
    )
    result = evaluate_broker_snapshot_authority(
        snapshot,
        evaluated_at=EVALUATED_AT + timedelta(microseconds=1),
    )
    keys = tuple(
        (finding.kind.value, finding.identifier, finding.detail) for finding in result.findings
    )
    assert keys == tuple(sorted(keys))
    assert {finding.kind for finding in result.findings} == {
        BrokerSnapshotAuthorityFindingKind.IDENTITY_MISMATCH,
        BrokerSnapshotAuthorityFindingKind.INCOHERENT_SNAPSHOT,
        BrokerSnapshotAuthorityFindingKind.INVALID_RETRY_COUNT,
        BrokerSnapshotAuthorityFindingKind.SNAPSHOT_TOO_OLD,
    }


def test_entry_helper_raises_typed_error_with_complete_result_but_evaluator_does_not():
    snapshot = _snapshot(is_coherent=False)
    result = evaluate_broker_snapshot_authority(snapshot, evaluated_at=EVALUATED_AT)
    assert result.is_entry_authoritative is False
    with pytest.raises(BrokerSnapshotAuthorityViolationError) as raised:
        require_entry_snapshot_authoritative(snapshot, evaluated_at=EVALUATED_AT)
    assert raised.value.result == result


def test_result_and_findings_are_frozen_and_schema_exact():
    result = evaluate_broker_snapshot_authority(
        _snapshot(is_coherent=False), evaluated_at=EVALUATED_AT
    )
    assert set(type(result).model_fields) == {"findings"}
    assert set(type(result.findings[0]).model_fields) == {"kind", "identifier", "detail"}
    with pytest.raises(ValidationError):
        result.findings = ()
    with pytest.raises(ValidationError):
        type(result)(findings=(), unexpected=True)
    with pytest.raises(ValidationError):
        type(result.findings[0])(
            kind=BrokerSnapshotAuthorityFindingKind.INCOHERENT_SNAPSHOT,
            identifier="snapshot",
            detail="blocked",
            unexpected=True,
        )


def test_callers_cannot_supply_a_weaker_ttl_or_assembly_limit():
    assert tuple(inspect.signature(evaluate_broker_snapshot_authority).parameters) == (
        "snapshot",
        "evaluated_at",
    )
    assert tuple(inspect.signature(require_entry_snapshot_authoritative).parameters) == (
        "snapshot",
        "evaluated_at",
    )
    with pytest.raises(TypeError):
        evaluate_broker_snapshot_authority(
            _snapshot(), evaluated_at=EVALUATED_AT, max_age=timedelta(days=1)
        )


def test_manually_synthesized_consistent_content_is_not_misrepresented_as_provenance():
    # The content hash proves internal consistency only. This deliberately
    # synthetic DTO can therefore verify; future RiskContextService wiring,
    # not this pure authority, must require the trusted PortfolioAdapter path.
    assert evaluate_broker_snapshot_authority(
        _snapshot(), evaluated_at=EVALUATED_AT
    ).is_entry_authoritative


def test_entry_guard_remains_active_under_python_optimized_mode():
    script = textwrap.dedent("""
        import sys
        from datetime import UTC, datetime, timedelta
        sys.path.insert(0, {src!r})
        from tradebot.core.models import AccountInfo
        from tradebot.core.portfolio_snapshot import (
            BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
            AccountExclusivityEvidence,
            PortfolioSnapshot,
            compute_account_snapshot_identity,
        )
        from tradebot.risk.broker_snapshot_authority import (
            BrokerSnapshotAuthorityViolationError,
            require_entry_snapshot_authoritative,
        )
        evaluated_at = datetime(2026, 8, 1, 12, 0, tzinfo=UTC)
        started_at = evaluated_at - timedelta(seconds=31)
        account = AccountInfo(account_id="a", is_active=True, is_trading_blocked=False,
                              currency="USD", cash=1, equity=1, buying_power=1)
        identity = compute_account_snapshot_identity(
            schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
            assembly_started_at=started_at, assembly_completed_at=started_at,
            is_coherent=True, retry_count=1, account=account,
            positions=(), broker_open_orders=(),
        )
        snapshot = PortfolioSnapshot(
            schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
            assembly_started_at=started_at, assembly_completed_at=started_at,
            is_coherent=True, retry_count=1, account=account, positions=(),
            broker_open_orders=(), nonterminal_orders=(), integrity_flags=(),
            account_exclusivity=AccountExclusivityEvidence(
                broker_open_client_order_ids=(),
                journal_known_broker_open_client_order_ids=(), local_positions=(),
            ),
            account_snapshot_identity=identity,
        )
        try:
            require_entry_snapshot_authoritative(snapshot, evaluated_at=evaluated_at)
        except BrokerSnapshotAuthorityViolationError:
            print("OK")
        else:
            raise SystemExit("entry guard was bypassed")
        """).format(src=str(Path(__file__).resolve().parents[1] / "src"))
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert "OK" in result.stdout
