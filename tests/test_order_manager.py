"""Tests for tradebot.execution.order_manager.OrderManager: the single
path from a validated OrderRequest to a broker-confirmed, journaled Order.

Uses a fake BrokerInterface implementation (never Alpaca) so these tests
also prove the manager stays broker-agnostic by construction, not just by
convention.
"""

from datetime import UTC, datetime

import pytest

from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.models import (
    AccountInfo,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    TimeInForce,
)
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.execution.journal import OrderJournal
from tradebot.execution.order_manager import OrderManager, OrderRequest

DECISION_TIME = datetime(2026, 6, 15, 13, 45, tzinfo=UTC)


class _FakeBroker(BrokerInterface):
    """Minimal BrokerInterface implementation for testing OrderManager in
    isolation. Only submit_order/get_order are exercised by OrderManager;
    the rest raise if ever called, so an accidental dependency on them
    would fail loudly."""

    def __init__(self):
        self.orders: dict[str, Order] = {}
        self.submit_calls: list[Order] = []
        self.raise_on_submit: Exception | None = None
        self._next_broker_id = 1

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:  # pragma: no cover - unused
        raise NotImplementedError

    def get_positions(self) -> list[Position]:  # pragma: no cover - unused
        raise NotImplementedError

    def submit_order(self, order: Order) -> Order:
        self.submit_calls.append(order)
        if self.raise_on_submit is not None:
            raise self.raise_on_submit
        confirmed = order.model_copy(
            update={
                "status": OrderStatus.SUBMITTED,
                "broker_order_id": f"broker-{self._next_broker_id}",
                "submitted_at": DECISION_TIME,
                "updated_at": DECISION_TIME,
            }
        )
        self._next_broker_id += 1
        self.orders[order.client_order_id] = confirmed
        return confirmed

    def cancel_order(self, client_order_id: str) -> Order:  # pragma: no cover - unused
        raise NotImplementedError

    def get_order(self, client_order_id: str) -> Order | None:
        return self.orders.get(client_order_id)

    def list_open_orders(self) -> list[Order]:  # pragma: no cover - unused
        raise NotImplementedError

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


def _request(**overrides) -> OrderRequest:
    defaults = dict(
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        side=OrderSide.BUY,
        decision_time=DECISION_TIME,
        quantity=10.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
    )
    defaults.update(overrides)
    return OrderRequest(**defaults)


def _manager(tmp_path) -> tuple[OrderManager, _FakeBroker, OrderJournal]:
    broker = _FakeBroker()
    journal = OrderJournal(db_path=tmp_path / "journal.sqlite3")
    return OrderManager(broker=broker, journal=journal), broker, journal


_SPY_BUY_CLIENT_ORDER_ID = generate_client_order_id(
    "spy_mean_reversion", "SPY", OrderSide.BUY, DECISION_TIME
)
_SPY_BUY_CANONICAL_IDENTITY = build_canonical_identity(
    "spy_mean_reversion", "SPY", OrderSide.BUY, DECISION_TIME
)


def _pending_order(**overrides) -> Order:
    """The PENDING_SUBMIT row OrderManager.submit_order() would have
    journaled for _request()'s default decision, before ever calling the
    broker — the exact state a crash in that window leaves behind."""
    defaults = dict(
        client_order_id=_SPY_BUY_CLIENT_ORDER_ID,
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        status=OrderStatus.PENDING_SUBMIT,
    )
    defaults.update(overrides)
    return Order(**defaults)


# --- OrderRequest validation ---


def test_order_request_rejects_naive_decision_time():
    with pytest.raises(ValueError, match="timezone-aware UTC"):
        _request(decision_time=datetime(2026, 6, 15, 13, 45))


def test_order_request_rejects_non_positive_quantity():
    with pytest.raises(ValueError, match="quantity must be positive"):
        _request(quantity=0)


def test_order_request_rejects_empty_strategy_id():
    with pytest.raises(ValueError, match="strategy_id must not be empty"):
        _request(strategy_id="  ")


# --- submit_order: happy path ---


def test_submit_order_generates_deterministic_client_order_id(tmp_path):
    manager, _, _ = _manager(tmp_path)
    expected_id = generate_client_order_id(
        "spy_mean_reversion", "SPY", OrderSide.BUY, DECISION_TIME
    )

    result = manager.submit_order(_request())

    assert result.client_order_id == expected_id


def test_submit_order_submits_through_broker_with_correct_fields(tmp_path):
    manager, broker, _ = _manager(tmp_path)

    manager.submit_order(_request(quantity=25.0, order_type=OrderType.LIMIT, limit_price=450.0))

    assert len(broker.submit_calls) == 1
    submitted = broker.submit_calls[0]
    assert submitted.symbol == "SPY"
    assert submitted.side == OrderSide.BUY
    assert submitted.quantity == 25.0
    assert submitted.order_type == OrderType.LIMIT
    assert submitted.limit_price == 450.0
    assert submitted.status == OrderStatus.PENDING_SUBMIT


def test_submit_order_returns_broker_confirmed_state(tmp_path):
    manager, _, _ = _manager(tmp_path)

    result = manager.submit_order(_request())

    assert result.status == OrderStatus.SUBMITTED
    assert result.broker_order_id == "broker-1"


def test_submit_order_persists_confirmed_order_to_journal(tmp_path):
    manager, _, journal = _manager(tmp_path)

    result = manager.submit_order(_request())

    journaled = journal.get_order(result.client_order_id)
    assert journaled is not None
    assert journaled.status == OrderStatus.SUBMITTED
    assert journaled.broker_order_id == "broker-1"


def test_submit_order_records_canonical_identity_and_strategy_id(tmp_path):
    manager, _, journal = _manager(tmp_path)

    result = manager.submit_order(_request(strategy_id="spy_mean_reversion"))

    assert journal.get_strategy_id(result.client_order_id) == "spy_mean_reversion"
    assert journal.get_canonical_identity(result.client_order_id) == (
        "spy_mean_reversion|SPY|buy|2026-06-15T13:45:00+00:00"
    )


# --- submit_order: idempotency / duplicate prevention ---


def test_resubmitting_identical_decision_does_not_call_broker_again(tmp_path):
    manager, broker, _ = _manager(tmp_path)

    first = manager.submit_order(_request())
    second = manager.submit_order(_request())

    assert len(broker.submit_calls) == 1
    assert second.client_order_id == first.client_order_id
    assert second == first


def test_different_decision_time_produces_a_second_independent_submission(tmp_path):
    manager, broker, _ = _manager(tmp_path)

    first = manager.submit_order(_request(decision_time=DECISION_TIME))
    second = manager.submit_order(_request(decision_time=datetime(2026, 6, 15, 14, 0, tzinfo=UTC)))

    assert len(broker.submit_calls) == 2
    assert first.client_order_id != second.client_order_id


def test_two_strategies_same_symbol_same_bar_both_submit_independently(tmp_path):
    manager, broker, _ = _manager(tmp_path)

    a = manager.submit_order(_request(strategy_id="strategy_a"))
    b = manager.submit_order(_request(strategy_id="strategy_b"))

    assert len(broker.submit_calls) == 2
    assert a.client_order_id != b.client_order_id


# --- submit_order: failure handling ---


def test_submit_order_raises_but_preserves_pending_submit_intent_on_broker_failure(tmp_path):
    """The crash-window fix: the PENDING_SUBMIT intent is journaled BEFORE
    the broker call, so a failure still leaves a durable record of what
    decision this ID represents — never an empty journal."""
    manager, broker, journal = _manager(tmp_path)
    broker.raise_on_submit = RuntimeError("network timeout")
    expected_id = generate_client_order_id(
        "spy_mean_reversion", "SPY", OrderSide.BUY, DECISION_TIME
    )

    with pytest.raises(RuntimeError, match="network timeout"):
        manager.submit_order(_request())

    journaled = journal.get_order(expected_id)
    assert journaled is not None
    assert journaled.status == OrderStatus.PENDING_SUBMIT
    assert journal.get_strategy_id(expected_id) == "spy_mean_reversion"


def test_retry_after_broker_failure_reattempts_submission_with_same_id(tmp_path):
    manager, broker, _ = _manager(tmp_path)
    broker.raise_on_submit = RuntimeError("network timeout")

    with pytest.raises(RuntimeError):
        manager.submit_order(_request())

    broker.raise_on_submit = None
    result = manager.submit_order(_request())

    assert len(broker.submit_calls) == 2
    assert broker.submit_calls[0].client_order_id == broker.submit_calls[1].client_order_id
    assert result.status == OrderStatus.SUBMITTED


def test_invalid_request_raises_before_touching_broker_or_journal(tmp_path):
    manager, broker, journal = _manager(tmp_path)

    with pytest.raises(ValueError, match="limit_price is required"):
        manager.submit_order(_request(order_type=OrderType.LIMIT, limit_price=None))

    assert broker.submit_calls == []
    assert journal.list_orders() == []


# --- submit_order: crash-window recovery (Phase 4 review, step 1, 2026-07-18) ---


def test_recovery_after_crash_before_broker_call_resubmits_safely(tmp_path):
    """Crash after the PENDING_SUBMIT journal write but before
    broker.submit_order() was ever called: the broker has no record at
    all, so the recovery path must fall through and actually submit."""
    manager, broker, journal = _manager(tmp_path)
    journal.record_order(
        _pending_order(),
        canonical_identity=_SPY_BUY_CANONICAL_IDENTITY,
        strategy_id="spy_mean_reversion",
    )
    assert broker.orders == {}  # confirms the broker genuinely never received it

    result = manager.submit_order(_request())

    assert len(broker.submit_calls) == 1
    assert result.status == OrderStatus.SUBMITTED
    assert journal.get_order(_SPY_BUY_CLIENT_ORDER_ID).status == OrderStatus.SUBMITTED


def test_recovery_after_crash_after_broker_call_creates_no_duplicate_position(tmp_path):
    """Crash after the broker accepted the order but before the confirmed
    state was journaled: the journal still shows PENDING_SUBMIT while the
    broker already has it. This is the dangerous case a naive retry would
    turn into a duplicate position — recovery must find the broker already
    has it and must NOT submit a second time."""
    manager, broker, journal = _manager(tmp_path)
    journal.record_order(
        _pending_order(),
        canonical_identity=_SPY_BUY_CANONICAL_IDENTITY,
        strategy_id="spy_mean_reversion",
    )
    # The broker already has the confirmed order, set directly (bypassing
    # OrderManager) to simulate the crash happening AFTER the broker
    # accepted it but before the journal could record that fact.
    broker.orders[_SPY_BUY_CLIENT_ORDER_ID] = _pending_order(
        status=OrderStatus.SUBMITTED, broker_order_id="broker-preexisting"
    )

    result = manager.submit_order(_request())

    assert broker.submit_calls == []  # the critical guarantee: no duplicate position
    assert result.status == OrderStatus.SUBMITTED
    assert result.broker_order_id == "broker-preexisting"
    recovered = journal.get_order(_SPY_BUY_CLIENT_ORDER_ID)
    assert recovered.status == OrderStatus.SUBMITTED
    assert recovered.broker_order_id == "broker-preexisting"


def test_restart_recovers_pending_submission_via_fresh_journal_and_manager(tmp_path):
    """Literal restart simulation: a brand-new OrderJournal instance (same
    DB file, as a fresh process would open) and a brand-new OrderManager
    recover a PENDING_SUBMIT row left behind when a prior run crashed
    after the broker accepted the order — proving recovery survives an
    actual process boundary, not just reuse of the same Python objects."""
    db_path = tmp_path / "journal.sqlite3"
    broker = _FakeBroker()

    first_journal = OrderJournal(db_path=db_path)
    first_journal.record_order(
        _pending_order(),
        canonical_identity=_SPY_BUY_CANONICAL_IDENTITY,
        strategy_id="spy_mean_reversion",
    )
    broker.orders[_SPY_BUY_CLIENT_ORDER_ID] = _pending_order(
        status=OrderStatus.FILLED, filled_quantity=10.0, broker_order_id="broker-restart"
    )

    second_journal = OrderJournal(db_path=db_path)
    new_manager = OrderManager(broker=broker, journal=second_journal)

    result = new_manager.submit_order(_request())

    assert broker.submit_calls == []
    assert result.status == OrderStatus.FILLED
    assert second_journal.get_order(_SPY_BUY_CLIENT_ORDER_ID).status == OrderStatus.FILLED


# --- sync_order_status ---


def test_sync_order_status_updates_journal_from_broker(tmp_path):
    manager, broker, journal = _manager(tmp_path)
    submitted = manager.submit_order(_request())
    filled = broker.orders[submitted.client_order_id].model_copy(
        update={"status": OrderStatus.FILLED, "filled_quantity": 10.0, "filled_avg_price": 451.5}
    )
    broker.orders[submitted.client_order_id] = filled

    result = manager.sync_order_status(submitted.client_order_id)

    assert result.status == OrderStatus.FILLED
    assert result.filled_avg_price == 451.5
    assert journal.get_order(submitted.client_order_id).status == OrderStatus.FILLED


def test_sync_order_status_raises_for_unknown_client_order_id(tmp_path):
    manager, _, _ = _manager(tmp_path)

    with pytest.raises(ValueError, match="No journal record"):
        manager.sync_order_status("tb-never-submitted")


def test_sync_order_status_when_broker_has_no_record_returns_local_unchanged(tmp_path):
    manager, broker, journal = _manager(tmp_path)
    submitted = manager.submit_order(_request())
    del broker.orders[submitted.client_order_id]

    result = manager.sync_order_status(submitted.client_order_id)

    assert result.status == OrderStatus.SUBMITTED
    assert journal.get_order(submitted.client_order_id).status == OrderStatus.SUBMITTED
