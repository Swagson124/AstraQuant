"""Tests for tradebot.brokers.base: BrokerInterface contract, health checks."""

from datetime import UTC, datetime

import pytest

from tradebot.brokers.base import (
    REQUIRED_HEALTH_CHECK_NAMES,
    BrokerInterface,
    HealthCheckItem,
    HealthCheckResult,
)
from tradebot.core.models import AccountInfo, Order, OrderSide, OrderType, Position, TimeInForce
from tradebot.core.order_history import NestedOrderView, OrderHistoryQuery, OrderHistoryResult


class _FullyImplementedBroker(BrokerInterface):
    """A minimal but complete BrokerInterface implementation, used only to
    prove the abstract contract can be satisfied — not a real broker."""

    def __init__(self) -> None:
        self._orders_by_client_id: dict[str, Order] = {}
        self._orders_by_broker_id: dict[str, Order] = {}
        self._children_by_broker_id: dict[str, tuple[Order, ...]] = {}

    def health_check(self) -> HealthCheckResult:
        return self.build_health_check_result(
            [HealthCheckItem(name="credentials_valid", passed=True, detail="ok")]
        )

    def get_account(self) -> AccountInfo:
        return AccountInfo(
            account_id="fake-1",
            is_active=True,
            is_trading_blocked=False,
            currency="USD",
            cash=1000.0,
            equity=1000.0,
            buying_power=1000.0,
        )

    def get_positions(self) -> list[Position]:
        return []

    def submit_order(self, order: Order) -> Order:
        return order

    def cancel_order(self, client_order_id: str) -> Order:
        raise NotImplementedError

    def get_order(self, client_order_id: str):
        return self._orders_by_client_id.get(client_order_id)

    def list_open_orders(self) -> list[Order]:
        return []

    def get_nested_order(self, broker_order_id: str) -> NestedOrderView:
        parent = self._orders_by_broker_id[broker_order_id]
        return NestedOrderView(
            parent=parent, children=self._children_by_broker_id.get(broker_order_id, ())
        )

    def query_order_history(self, query: OrderHistoryQuery) -> OrderHistoryResult:
        return OrderHistoryResult(orders=(), retrieval_evidence="fake broker, no history")


def _order():
    return Order(
        client_order_id="tb-1",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=1.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
    )


# --- Abstract contract enforcement ---


def test_broker_interface_cannot_be_instantiated_directly():
    with pytest.raises(TypeError):
        BrokerInterface()


def test_incomplete_implementation_cannot_be_instantiated():
    class _MissingMethods(BrokerInterface):
        def health_check(self):
            return None

    with pytest.raises(TypeError):
        _MissingMethods()


def test_fully_implemented_broker_can_be_instantiated_and_used():
    broker = _FullyImplementedBroker()
    assert broker.get_positions() == []
    assert broker.submit_order(_order()).client_order_id == "tb-1"
    assert broker.get_account().account_id == "fake-1"


# --- resolve_parent_with_nested_children (the canonical OTO lookup) ---


def test_resolve_parent_with_nested_children_returns_none_when_broker_has_no_record():
    broker = _FullyImplementedBroker()
    assert broker.resolve_parent_with_nested_children("tb-unknown") is None


def test_resolve_parent_with_nested_children_composes_get_order_and_get_nested_order():
    broker = _FullyImplementedBroker()
    parent = _order().model_copy(update={"broker_order_id": "broker-parent-1"})
    child = _order().model_copy(
        update={
            "client_order_id": "tb-child-1",
            "broker_order_id": "broker-child-1",
            "side": OrderSide.SELL,
        }
    )
    broker._orders_by_client_id["tb-1"] = parent
    broker._orders_by_broker_id["broker-parent-1"] = parent
    broker._children_by_broker_id["broker-parent-1"] = (child,)

    result = broker.resolve_parent_with_nested_children("tb-1")
    assert result is not None
    assert result.parent.client_order_id == "tb-1"
    assert result.children == (child,)


def test_resolve_parent_with_nested_children_raises_if_parent_has_no_broker_order_id_yet():
    broker = _FullyImplementedBroker()
    broker._orders_by_client_id["tb-1"] = _order()  # broker_order_id is None (PENDING_SUBMIT)
    with pytest.raises(ValueError, match="no broker_order_id yet"):
        broker.resolve_parent_with_nested_children("tb-1")


# --- HealthCheckItem / HealthCheckResult ---


def test_health_check_item_is_immutable():
    item = HealthCheckItem(name="credentials_valid", passed=True, detail="ok")
    with pytest.raises(Exception):
        item.passed = False


def test_health_check_result_failure_reasons_empty_when_all_pass():
    result = HealthCheckResult(
        passed=True,
        checks=[HealthCheckItem(name="credentials_valid", passed=True, detail="ok")],
        checked_at=datetime.now(UTC),
    )
    assert result.failure_reasons == []


def test_health_check_result_failure_reasons_lists_only_failed_checks():
    result = HealthCheckResult(
        passed=False,
        checks=[
            HealthCheckItem(name="credentials_valid", passed=True, detail="ok"),
            HealthCheckItem(name="broker_reachable", passed=False, detail="timeout"),
            HealthCheckItem(name="environment_is_paper", passed=False, detail="was live"),
        ],
        checked_at=datetime.now(UTC),
    )
    assert result.failure_reasons == [
        "broker_reachable: timeout",
        "environment_is_paper: was live",
    ]


# --- build_health_check_result ---


def test_build_health_check_result_all_pass():
    result = BrokerInterface.build_health_check_result(
        [
            HealthCheckItem(name="credentials_valid", passed=True, detail="ok"),
            HealthCheckItem(name="broker_reachable", passed=True, detail="ok"),
        ]
    )
    assert result.passed is True
    assert result.failure_reasons == []
    assert result.checked_at.tzinfo is not None


def test_build_health_check_result_any_failure_makes_overall_result_fail():
    result = BrokerInterface.build_health_check_result(
        [
            HealthCheckItem(name="credentials_valid", passed=True, detail="ok"),
            HealthCheckItem(name="environment_is_paper", passed=False, detail="was live"),
        ]
    )
    assert result.passed is False
    assert result.failure_reasons == ["environment_is_paper: was live"]


def test_required_health_check_names_are_exactly_the_five_specified():
    assert REQUIRED_HEALTH_CHECK_NAMES == {
        "credentials_valid",
        "broker_reachable",
        "account_active",
        "account_info_retrievable",
        "environment_is_paper",
    }
