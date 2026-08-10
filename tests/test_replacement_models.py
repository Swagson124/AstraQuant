"""Focused tests for tradebot.execution.replacement -- Phase 8 Task 5C's
neutral ReplacementOutcome/ReplacementResult records."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, TimeInForce
from tradebot.execution.replacement_models import (
    AmbiguityReconciliationResult,
    ReplacementOutcome,
    ReplacementReconciliationEvidence,
    ReplacementResult,
    reconstruct_exact_ambiguity_reconciliation_result,
    reconstruct_exact_replacement_result,
)


class _HostileDateTime(datetime):
    """A `datetime` subclass -- `isinstance` and value-equality checks
    against it succeed, but `type(x) is datetime` correctly rejects it."""


T0 = datetime(2026, 6, 15, 14, 30, tzinfo=UTC)


def _evidence(target: Order, replacement: Order | None = None) -> ReplacementReconciliationEvidence:
    return ReplacementReconciliationEvidence(
        reason="test",
        target_client_order_id=target.client_order_id,
        target_status=target.status,
        replacement_client_order_id=replacement.client_order_id if replacement else None,
        replacement_status=replacement.status if replacement else None,
    )


def _order(client_order_id: str, status: OrderStatus, **overrides) -> Order:
    defaults = dict(
        client_order_id=client_order_id,
        symbol="SPY",
        side=OrderSide.SELL,
        quantity=10.0,
        order_type=OrderType.STOP,
        time_in_force=TimeInForce.DAY,
        status=status,
        stop_price=100.0,
        broker_order_id=f"broker-{client_order_id}",
    )
    defaults.update(overrides)
    return Order(**defaults)


def test_replacement_outcome_has_exactly_four_members():
    assert {member.value for member in ReplacementOutcome} == {
        "CONFIRMED",
        "REJECTED_NO_CHANGE",
        "FILLED_INSTEAD",
        "AMBIGUOUS",
    }


def test_confirmed_requires_canceled_target_and_submitted_replacement():
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _order(
        "repl-1", OrderStatus.SUBMITTED, order_type=OrderType.MARKET, stop_price=None
    )
    result = ReplacementResult(
        outcome=ReplacementOutcome.CONFIRMED,
        target_order=target,
        replacement_order=replacement,
        observed_at=T0,
        reconciliation_evidence=_evidence(target, replacement),
    )
    assert result.outcome is ReplacementOutcome.CONFIRMED
    assert result.target_order.status is OrderStatus.CANCELED
    assert result.replacement_order.status is OrderStatus.SUBMITTED


def test_confirmed_rejects_still_live_target():
    target = _order("target-1", OrderStatus.SUBMITTED)
    replacement = _order(
        "repl-1", OrderStatus.SUBMITTED, order_type=OrderType.MARKET, stop_price=None
    )
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_confirmed_requires_a_replacement_order():
    target = _order("target-1", OrderStatus.CANCELED)
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=None,
            observed_at=T0,
            reconciliation_evidence=_evidence(target),
        )


@pytest.mark.parametrize(
    "replacement_overrides",
    (
        {"side": OrderSide.BUY},
        {"symbol": "QQQ"},
        {"quantity": 9.0},
        {"time_in_force": TimeInForce.GTC},
        {"order_type": OrderType.LIMIT, "limit_price": 99.0},
        {"limit_price": 99.0},
    ),
)
def test_confirmed_rejects_capital_invalid_replacement_shape(replacement_overrides):
    target = _order("target-1", OrderStatus.CANCELED)
    shape = {"order_type": OrderType.MARKET, "stop_price": None}
    shape.update(replacement_overrides)
    replacement = _order("repl-1", OrderStatus.SUBMITTED, **shape)
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


@pytest.mark.parametrize(
    "target_overrides",
    ({"side": OrderSide.BUY}, {"order_type": OrderType.LIMIT, "limit_price": 100.0}),
)
def test_confirmed_rejects_non_protective_target_shape(target_overrides):
    target = _order("target-1", OrderStatus.CANCELED, **target_overrides)
    replacement = _order(
        "repl-1", OrderStatus.SUBMITTED, order_type=OrderType.MARKET, stop_price=None
    )
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


@pytest.mark.parametrize("brokerless", ("target", "replacement"))
def test_confirmed_rejects_brokerless_order_evidence(brokerless):
    target = _order(
        "target-1",
        OrderStatus.CANCELED,
        broker_order_id=None if brokerless == "target" else "broker-target-1",
    )
    replacement = _order(
        "repl-1",
        OrderStatus.SUBMITTED,
        order_type=OrderType.MARKET,
        stop_price=None,
        broker_order_id=None if brokerless == "replacement" else "broker-repl-1",
    )
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_confirmed_rejects_submitted_replacement_with_nonzero_fill_evidence():
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _order(
        "repl-1",
        OrderStatus.SUBMITTED,
        order_type=OrderType.MARKET,
        stop_price=None,
        filled_quantity=1.0,
        filled_avg_price=100.0,
    )
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_confirmed_rejects_canceled_target_with_fill_evidence():
    target = _order(
        "target-1",
        OrderStatus.CANCELED,
        filled_quantity=1.0,
        filled_avg_price=100.0,
    )
    replacement = _order(
        "repl-1", OrderStatus.SUBMITTED, order_type=OrderType.MARKET, stop_price=None
    )
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_filled_instead_requires_filled_target_and_no_replacement():
    target = _order("target-1", OrderStatus.FILLED, filled_quantity=10.0, filled_avg_price=100.0)
    result = ReplacementResult(
        outcome=ReplacementOutcome.FILLED_INSTEAD,
        target_order=target,
        replacement_order=None,
        observed_at=T0,
        reconciliation_evidence=_evidence(target),
    )
    assert result.replacement_order is None


def test_filled_instead_rejects_zero_fill_target_evidence():
    target = _order("target-1", OrderStatus.FILLED)
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.FILLED_INSTEAD,
            target_order=target,
            replacement_order=None,
            observed_at=T0,
            reconciliation_evidence=_evidence(target),
        )


def test_filled_instead_rejects_a_replacement_order():
    target = _order("target-1", OrderStatus.FILLED, filled_quantity=10.0, filled_avg_price=100.0)
    replacement = _order(
        "repl-1", OrderStatus.PENDING_SUBMIT, order_type=OrderType.MARKET, stop_price=None
    )
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.FILLED_INSTEAD,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_rejected_no_change_rejects_filled_target():
    target = _order("target-1", OrderStatus.FILLED, filled_quantity=10.0, filled_avg_price=100.0)
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
            target_order=target,
            replacement_order=None,
            observed_at=T0,
            reconciliation_evidence=_evidence(target),
        )


def test_rejected_no_change_allows_still_live_target_and_pending_replacement():
    target = _order("target-1", OrderStatus.SUBMITTED)
    replacement = _order(
        "repl-1", OrderStatus.PENDING_SUBMIT, order_type=OrderType.MARKET, stop_price=None
    )
    result = ReplacementResult(
        outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
        target_order=target,
        replacement_order=replacement,
        observed_at=T0,
        reconciliation_evidence=_evidence(target, replacement),
    )
    assert result.outcome is ReplacementOutcome.REJECTED_NO_CHANGE


def test_rejected_no_change_rejects_submitted_replacement():
    target = _order("target-1", OrderStatus.SUBMITTED)
    replacement = _order(
        "repl-1", OrderStatus.SUBMITTED, order_type=OrderType.MARKET, stop_price=None
    )
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_ambiguous_preserves_a_concrete_observed_replacement_order():
    target = _order("target-1", OrderStatus.SUBMITTED)
    replacement = _order(
        "repl-1", OrderStatus.SUBMITTED, order_type=OrderType.MARKET, stop_price=None
    )
    result = ReplacementResult(
        outcome=ReplacementOutcome.AMBIGUOUS,
        target_order=target,
        replacement_order=replacement,
        observed_at=T0,
        reconciliation_evidence=_evidence(target, replacement),
    )
    assert result.replacement_order == replacement


def test_ambiguous_preserves_both_orders_when_target_filled_and_replacement_observed():
    target = _order("target-1", OrderStatus.FILLED, filled_quantity=10.0, filled_avg_price=100.0)
    replacement = _order(
        "repl-1", OrderStatus.SUBMITTED, order_type=OrderType.MARKET, stop_price=None
    )
    result = ReplacementResult(
        outcome=ReplacementOutcome.AMBIGUOUS,
        target_order=target,
        replacement_order=replacement,
        observed_at=T0,
        reconciliation_evidence=_evidence(target, replacement),
    )
    assert result.target_order.status is OrderStatus.FILLED
    assert result.replacement_order == replacement


def test_ambiguous_rejects_one_sided_filled_target_without_replacement():
    target = _order("target-1", OrderStatus.FILLED, filled_quantity=10.0, filled_avg_price=100.0)
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.AMBIGUOUS,
            target_order=target,
            replacement_order=None,
            observed_at=T0,
            reconciliation_evidence=_evidence(target),
        )


@pytest.mark.parametrize("method", ("model_copy", "model_construct"))
@pytest.mark.parametrize("order_name", ("target", "replacement"))
def test_result_rejects_nested_order_with_coercible_string_timestamp(method, order_name):
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _order(
        "repl-1", OrderStatus.SUBMITTED, order_type=OrderType.MARKET, stop_price=None
    )
    original = target if order_name == "target" else replacement
    if method == "model_copy":
        hostile = original.model_copy(update={"submitted_at": "2026-06-15T14:30:00Z"})
    else:
        values = original.model_dump(warnings=False)
        values["submitted_at"] = "2026-06-15T14:30:00Z"
        hostile = Order.model_construct(**values)
    if order_name == "target":
        target = hostile
    else:
        replacement = hostile

    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_result_rejects_order_timestamped_after_observation():
    future = T0 + timedelta(minutes=5)
    target = _order("target-1", OrderStatus.CANCELED, submitted_at=future, updated_at=future)
    replacement = _order(
        "repl-1",
        OrderStatus.SUBMITTED,
        order_type=OrderType.MARKET,
        stop_price=None,
        submitted_at=future,
        updated_at=future,
    )
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_ambiguous_rejects_fully_filled_replacement_labeled_canceled():
    target = _order("target-1", OrderStatus.SUBMITTED)
    replacement = _order(
        "repl-1",
        OrderStatus.CANCELED,
        order_type=OrderType.MARKET,
        stop_price=None,
        filled_quantity=10.0,
        filled_avg_price=100.0,
    )
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.AMBIGUOUS,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_reconciliation_evidence_must_match_observed_orders():
    target = _order("target-1", OrderStatus.SUBMITTED)
    wrong_evidence = ReplacementReconciliationEvidence(
        reason="test",
        target_client_order_id=target.client_order_id,
        target_status=OrderStatus.CANCELED,
    )
    with pytest.raises(ValidationError, match="target order"):
        ReplacementResult(
            outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
            target_order=target,
            replacement_order=None,
            observed_at=T0,
            reconciliation_evidence=wrong_evidence,
        )


def test_observed_at_must_be_utc():
    target = _order("target-1", OrderStatus.SUBMITTED)
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
            target_order=target,
            replacement_order=None,
            observed_at=datetime(2026, 6, 15, 14, 30),
            reconciliation_evidence=_evidence(target),
        )


def test_reconciliation_evidence_must_be_a_valid_typed_record():
    target = _order("target-1", OrderStatus.SUBMITTED)
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
            target_order=target,
            replacement_order=None,
            observed_at=T0,
            reconciliation_evidence={},
        )


def test_reconciliation_evidence_is_frozen_and_forbids_extra_fields():
    target = _order("target-1", OrderStatus.SUBMITTED)
    evidence = _evidence(target)
    with pytest.raises(ValidationError):
        evidence.reason = "mutated"
    with pytest.raises(ValidationError):
        ReplacementReconciliationEvidence(
            reason="test",
            target_client_order_id=target.client_order_id,
            target_status=target.status,
            extra_field="nope",
        )


def test_result_is_frozen_and_forbids_extra_fields():
    target = _order("target-1", OrderStatus.SUBMITTED)
    result = ReplacementResult(
        outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
        target_order=target,
        replacement_order=None,
        observed_at=T0,
        reconciliation_evidence=_evidence(target),
    )
    with pytest.raises(ValidationError):
        result.outcome = ReplacementOutcome.CONFIRMED
    with pytest.raises(ValidationError):
        ReplacementResult(
            outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
            target_order=target,
            replacement_order=None,
            observed_at=T0,
            reconciliation_evidence=_evidence(target),
            extra_field="nope",
        )


# ---------------------------------------------------------------------------
# AmbiguityReconciliationResult (Task 5C4A)
# ---------------------------------------------------------------------------


def _market_replacement(client_order_id: str, status: OrderStatus, **overrides) -> Order:
    shape = dict(order_type=OrderType.MARKET, stop_price=None)
    shape.update(overrides)
    return _order(client_order_id, status, **shape)


def test_ambiguity_reconciliation_confirmed_requires_canceled_target_and_submitted_replacement():
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED)
    result = AmbiguityReconciliationResult(
        outcome=ReplacementOutcome.CONFIRMED,
        target_order=target,
        replacement_order=replacement,
        observed_at=T0,
        reconciliation_evidence=_evidence(target, replacement),
    )
    assert result.outcome is ReplacementOutcome.CONFIRMED
    assert result.replacement_order.status is OrderStatus.SUBMITTED


@pytest.mark.parametrize(
    "terminal_status", (OrderStatus.CANCELED, OrderStatus.REJECTED, OrderStatus.EXPIRED)
)
def test_ambiguity_reconciliation_rejected_no_change_allows_terminal_zero_fill_replacement(
    terminal_status,
):
    target = _order("target-1", OrderStatus.SUBMITTED)
    replacement = _market_replacement("repl-1", terminal_status)
    result = AmbiguityReconciliationResult(
        outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
        target_order=target,
        replacement_order=replacement,
        observed_at=T0,
        reconciliation_evidence=_evidence(target, replacement),
    )
    assert result.replacement_order.status is terminal_status


@pytest.mark.parametrize(
    "terminal_status", (OrderStatus.CANCELED, OrderStatus.REJECTED, OrderStatus.EXPIRED)
)
def test_ambiguity_reconciliation_filled_instead_allows_terminal_zero_fill_replacement(
    terminal_status,
):
    target = _order("target-1", OrderStatus.FILLED, filled_quantity=10.0, filled_avg_price=100.0)
    replacement = _market_replacement("repl-1", terminal_status)
    result = AmbiguityReconciliationResult(
        outcome=ReplacementOutcome.FILLED_INSTEAD,
        target_order=target,
        replacement_order=replacement,
        observed_at=T0,
        reconciliation_evidence=_evidence(target, replacement),
    )
    assert result.target_order.status is OrderStatus.FILLED
    assert result.replacement_order.status is terminal_status


def test_ambiguity_reconciliation_rejects_ambiguous_outcome():
    target = _order("target-1", OrderStatus.SUBMITTED)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED)
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.AMBIGUOUS,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_ambiguity_reconciliation_requires_a_replacement_order():
    target = _order("target-1", OrderStatus.CANCELED)
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=None,
            observed_at=T0,
            reconciliation_evidence=_evidence(target),
        )


def test_ambiguity_reconciliation_confirmed_rejects_still_live_target():
    target = _order("target-1", OrderStatus.SUBMITTED)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED)
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_ambiguity_reconciliation_rejected_no_change_rejects_filled_target():
    target = _order("target-1", OrderStatus.FILLED, filled_quantity=10.0, filled_avg_price=100.0)
    replacement = _market_replacement("repl-1", OrderStatus.CANCELED)
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


@pytest.mark.parametrize("nonterminal_status", (OrderStatus.PENDING_SUBMIT, OrderStatus.SUBMITTED))
def test_ambiguity_reconciliation_rejected_no_change_rejects_nonterminal_replacement(
    nonterminal_status,
):
    target = _order("target-1", OrderStatus.SUBMITTED)
    replacement = _market_replacement("repl-1", nonterminal_status)
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_ambiguity_reconciliation_rejected_no_change_rejects_nonzero_fill_terminal_replacement():
    target = _order("target-1", OrderStatus.SUBMITTED)
    replacement = _market_replacement(
        "repl-1", OrderStatus.CANCELED, filled_quantity=1.0, filled_avg_price=100.0
    )
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.REJECTED_NO_CHANGE,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_ambiguity_reconciliation_filled_instead_rejects_zero_fill_target():
    target = _order("target-1", OrderStatus.FILLED)
    replacement = _market_replacement("repl-1", OrderStatus.CANCELED)
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.FILLED_INSTEAD,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_ambiguity_reconciliation_filled_instead_rejects_pending_replacement():
    target = _order("target-1", OrderStatus.FILLED, filled_quantity=10.0, filled_avg_price=100.0)
    replacement = _market_replacement("repl-1", OrderStatus.PENDING_SUBMIT)
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.FILLED_INSTEAD,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


@pytest.mark.parametrize(
    "replacement_overrides",
    (
        {"side": OrderSide.BUY},
        {"symbol": "QQQ"},
        {"quantity": 9.0},
        {"time_in_force": TimeInForce.GTC},
        {"order_type": OrderType.LIMIT, "limit_price": 99.0},
        {"limit_price": 99.0},
    ),
)
def test_ambiguity_reconciliation_rejects_capital_invalid_replacement_shape(replacement_overrides):
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED, **replacement_overrides)
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_ambiguity_reconciliation_rejects_replacement_sharing_target_broker_id():
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _market_replacement(
        "repl-1", OrderStatus.SUBMITTED, broker_order_id="broker-target-1"
    )
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


@pytest.mark.parametrize(
    "target_overrides",
    ({"side": OrderSide.BUY}, {"order_type": OrderType.LIMIT, "limit_price": 100.0}),
)
def test_ambiguity_reconciliation_rejects_non_protective_target_shape(target_overrides):
    target = _order("target-1", OrderStatus.CANCELED, **target_overrides)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED)
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_ambiguity_reconciliation_evidence_must_name_the_replacement():
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED)
    evidence = ReplacementReconciliationEvidence(
        reason="test",
        target_client_order_id=target.client_order_id,
        target_status=target.status,
    )
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=evidence,
        )


def test_ambiguity_reconciliation_evidence_must_match_observed_orders():
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED)
    wrong_evidence = ReplacementReconciliationEvidence(
        reason="test",
        target_client_order_id=target.client_order_id,
        target_status=OrderStatus.SUBMITTED,
        replacement_client_order_id=replacement.client_order_id,
        replacement_status=replacement.status,
    )
    with pytest.raises(ValidationError, match="target order"):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=wrong_evidence,
        )


def test_ambiguity_reconciliation_observed_at_must_be_utc():
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED)
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=datetime(2026, 6, 15, 14, 30),
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_ambiguity_reconciliation_rejects_order_timestamped_after_observation():
    future = T0 + timedelta(minutes=5)
    target = _order("target-1", OrderStatus.CANCELED, submitted_at=future, updated_at=future)
    replacement = _market_replacement(
        "repl-1", OrderStatus.SUBMITTED, submitted_at=future, updated_at=future
    )
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


@pytest.mark.parametrize("method", ("model_copy", "model_construct"))
@pytest.mark.parametrize("order_name", ("target", "replacement"))
def test_ambiguity_reconciliation_rejects_nested_order_with_coercible_string_timestamp(
    method, order_name
):
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED)
    original = target if order_name == "target" else replacement
    if method == "model_copy":
        hostile = original.model_copy(update={"submitted_at": "2026-06-15T14:30:00Z"})
    else:
        values = original.model_dump(warnings=False)
        values["submitted_at"] = "2026-06-15T14:30:00Z"
        hostile = Order.model_construct(**values)
    if order_name == "target":
        target = hostile
    else:
        replacement = hostile

    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
        )


def test_ambiguity_reconciliation_result_is_frozen_and_forbids_extra_fields():
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED)
    result = AmbiguityReconciliationResult(
        outcome=ReplacementOutcome.CONFIRMED,
        target_order=target,
        replacement_order=replacement,
        observed_at=T0,
        reconciliation_evidence=_evidence(target, replacement),
    )
    with pytest.raises(ValidationError):
        result.outcome = ReplacementOutcome.REJECTED_NO_CHANGE
    with pytest.raises(ValidationError):
        AmbiguityReconciliationResult(
            outcome=ReplacementOutcome.CONFIRMED,
            target_order=target,
            replacement_order=replacement,
            observed_at=T0,
            reconciliation_evidence=_evidence(target, replacement),
            extra_field="nope",
        )


# ---------------------------------------------------------------------------
# task-5c4-high-review.md Important 2: `model_copy`/`model_construct` bypass
# hostile-DTO reconstruction (`reconstruct_exact_replacement_result` /
# `reconstruct_exact_ambiguity_reconciliation_result`).
# ---------------------------------------------------------------------------


def _clean_ambiguity_reconciliation_result() -> AmbiguityReconciliationResult:
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED)
    return AmbiguityReconciliationResult(
        outcome=ReplacementOutcome.CONFIRMED,
        target_order=target,
        replacement_order=replacement,
        observed_at=T0,
        reconciliation_evidence=_evidence(target, replacement),
    )


def _clean_replacement_result() -> ReplacementResult:
    target = _order("target-1", OrderStatus.CANCELED)
    replacement = _market_replacement("repl-1", OrderStatus.SUBMITTED)
    return ReplacementResult(
        outcome=ReplacementOutcome.CONFIRMED,
        target_order=target,
        replacement_order=replacement,
        observed_at=T0,
        reconciliation_evidence=_evidence(target, replacement),
    )


def test_reconstruct_exact_replacement_result_accepts_clean_instance():
    clean = _clean_replacement_result()
    reconstructed = reconstruct_exact_replacement_result(clean)
    assert reconstructed == clean
    assert type(reconstructed) is ReplacementResult


def test_reconstruct_exact_ambiguity_reconciliation_result_accepts_clean_instance():
    clean = _clean_ambiguity_reconciliation_result()
    reconstructed = reconstruct_exact_ambiguity_reconciliation_result(clean)
    assert reconstructed == clean
    assert type(reconstructed) is AmbiguityReconciliationResult


@pytest.mark.parametrize(
    "build_hostile",
    (
        lambda clean: clean.model_copy(update={"outcome": "CONFIRMED"}),
        lambda clean: clean.model_copy(
            update={
                "observed_at": _HostileDateTime(
                    clean.observed_at.year,
                    clean.observed_at.month,
                    clean.observed_at.day,
                    clean.observed_at.hour,
                    clean.observed_at.minute,
                    tzinfo=clean.observed_at.tzinfo,
                )
            }
        ),
        lambda clean: clean.model_copy(
            update={
                "reconciliation_evidence": clean.reconciliation_evidence.model_copy(
                    update={"reason": clean.reconciliation_evidence.reason}
                ).model_copy(update={"target_status": clean.target_order.status.value})
            }
        ),
    ),
    ids=("outcome-string", "observed-at-subclass", "nested-evidence-status-string"),
)
def test_reconstruct_exact_ambiguity_reconciliation_result_rejects_hostile_model_copy(
    build_hostile,
):
    clean = _clean_ambiguity_reconciliation_result()
    hostile = build_hostile(clean)
    assert type(hostile) is AmbiguityReconciliationResult
    with pytest.raises(ValueError):
        reconstruct_exact_ambiguity_reconciliation_result(hostile)


@pytest.mark.parametrize(
    "build_hostile",
    (
        lambda clean: clean.model_copy(update={"outcome": "CONFIRMED"}),
        lambda clean: clean.model_copy(
            update={
                "observed_at": _HostileDateTime(
                    clean.observed_at.year,
                    clean.observed_at.month,
                    clean.observed_at.day,
                    clean.observed_at.hour,
                    clean.observed_at.minute,
                    tzinfo=clean.observed_at.tzinfo,
                )
            }
        ),
    ),
    ids=("outcome-string", "observed-at-subclass"),
)
def test_reconstruct_exact_replacement_result_rejects_hostile_model_copy(build_hostile):
    clean = _clean_replacement_result()
    hostile = build_hostile(clean)
    assert type(hostile) is ReplacementResult
    with pytest.raises(ValueError):
        reconstruct_exact_replacement_result(hostile)


def test_reconstruct_exact_ambiguity_reconciliation_result_rejects_model_construct():
    clean = _clean_ambiguity_reconciliation_result()
    values = clean.model_dump(warnings=False)
    values["outcome"] = "CONFIRMED"
    hostile = AmbiguityReconciliationResult.model_construct(**values)
    assert type(hostile) is AmbiguityReconciliationResult
    with pytest.raises(ValueError):
        reconstruct_exact_ambiguity_reconciliation_result(hostile)


def test_reconstruct_exact_replacement_result_rejects_model_construct():
    clean = _clean_replacement_result()
    values = clean.model_dump(warnings=False)
    values["outcome"] = "CONFIRMED"
    hostile = ReplacementResult.model_construct(**values)
    assert type(hostile) is ReplacementResult
    with pytest.raises(ValueError):
        reconstruct_exact_replacement_result(hostile)


def test_reconstruct_exact_ambiguity_reconciliation_result_rejects_nested_order_model_copy():
    clean = _clean_ambiguity_reconciliation_result()
    hostile = clean.model_copy(
        update={
            "target_order": clean.target_order.model_copy(
                update={"submitted_at": "2026-06-15T14:30:00Z"}
            )
        }
    )
    assert type(hostile) is AmbiguityReconciliationResult
    with pytest.raises(ValueError):
        reconstruct_exact_ambiguity_reconciliation_result(hostile)


def test_reconstruct_exact_replacement_result_rejects_wrong_outer_type():
    with pytest.raises(ValueError):
        reconstruct_exact_replacement_result(_clean_ambiguity_reconciliation_result())


def test_reconstruct_exact_ambiguity_reconciliation_result_rejects_wrong_outer_type():
    with pytest.raises(ValueError):
        reconstruct_exact_ambiguity_reconciliation_result(_clean_replacement_result())
