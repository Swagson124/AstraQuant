"""Tests for tradebot.brokers.alpaca.broker.AlpacaBroker.

Uses a fake TradingClient built from alpaca-py's real enums/exceptions (not
guessed stand-ins), so the mapping logic is verified against Alpaca's
actual contract. No real orders are ever placed.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from alpaca.common.exceptions import APIError
from alpaca.trading.client import TradingClient
from alpaca.trading.enums import AccountStatus, PositionSide
from alpaca.trading.enums import OrderSide as AlpacaOrderSide
from alpaca.trading.enums import OrderStatus as AlpacaOrderStatus
from alpaca.trading.enums import OrderType as AlpacaOrderType
from alpaca.trading.enums import TimeInForce as AlpacaTimeInForce
from alpaca.trading.requests import (
    LimitOrderRequest,
    MarketOrderRequest,
    StopLimitOrderRequest,
    StopOrderRequest,
)

from tradebot.brokers.alpaca.broker import (
    AlpacaBroker,
    UnknownOrderStatusError,
    _map_order_status,
    _normalize_alpaca_symbol,
)
from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, TimeInForce
from tradebot.core.order_history import OrderHistoryQuery


@dataclass
class _FakeAccount:
    id: str = "acct-1"
    status: AccountStatus = AccountStatus.ACTIVE
    trading_blocked: bool = False
    currency: str = "USD"
    cash: str = "100000"
    equity: str = "100000"
    buying_power: str = "400000"


@dataclass
class _FakePosition:
    symbol: str
    qty: str
    side: PositionSide
    avg_entry_price: str
    current_price: str = "455.0"


@dataclass
class _FakeAlpacaOrder:
    client_order_id: str
    id: str
    symbol: str
    side: AlpacaOrderSide
    qty: str
    type: AlpacaOrderType
    time_in_force: AlpacaTimeInForce
    status: AlpacaOrderStatus
    limit_price: str | None = None
    stop_price: str | None = None
    filled_qty: str | None = "0"
    filled_avg_price: str | None = None
    submitted_at: datetime | None = None
    updated_at: datetime | None = None
    legs: list | None = None


def _not_found_error() -> APIError:
    http_error = SimpleNamespace(response=SimpleNamespace(status_code=404))
    return APIError('{"code": 1, "message": "order not found"}', http_error=http_error)


class _FakeTradingClient:
    def __init__(self, account=None):
        self.account = account or _FakeAccount()
        self.positions: list[_FakePosition] = []
        self.orders: dict[str, _FakeAlpacaOrder] = {}
        self.submitted_requests: list = []
        self.canceled_order_ids: list[str] = []
        self.get_account_error: Exception | None = None

    def get_account(self):
        if self.get_account_error is not None:
            raise self.get_account_error
        return self.account

    def get_all_positions(self):
        return self.positions

    def submit_order(self, request):
        self.submitted_requests.append(request)
        order = _FakeAlpacaOrder(
            client_order_id=request.client_order_id,
            id=f"broker-{request.client_order_id}",
            symbol=request.symbol,
            side=request.side,
            qty=str(request.qty),
            type=_request_to_order_type(request),
            time_in_force=request.time_in_force,
            status=AlpacaOrderStatus.NEW,
            limit_price=(
                str(getattr(request, "limit_price", None))
                if getattr(request, "limit_price", None) is not None
                else None
            ),
            stop_price=(
                str(getattr(request, "stop_price", None))
                if getattr(request, "stop_price", None) is not None
                else None
            ),
            submitted_at=datetime(2026, 6, 15, 14, 0, tzinfo=UTC),
            updated_at=datetime(2026, 6, 15, 14, 0, tzinfo=UTC),
        )
        self.orders[order.client_order_id] = order
        return order

    def get_order_by_client_id(self, client_order_id):
        if client_order_id not in self.orders:
            raise _not_found_error()
        return self.orders[client_order_id]

    def get_order_by_id(self, order_id, filter=None):
        for order in self.orders.values():
            if order.id == str(order_id):
                return order
        raise _not_found_error()

    def cancel_order_by_id(self, order_id):
        self.canceled_order_ids.append(order_id)
        for order in self.orders.values():
            if order.id == order_id:
                order.status = AlpacaOrderStatus.PENDING_CANCEL

    def get_orders(self, request):
        return list(self.orders.values())


def _request_to_order_type(request) -> AlpacaOrderType:
    if isinstance(request, MarketOrderRequest):
        return AlpacaOrderType.MARKET
    if isinstance(request, StopLimitOrderRequest):
        return AlpacaOrderType.STOP_LIMIT
    if isinstance(request, LimitOrderRequest):
        return AlpacaOrderType.LIMIT
    if isinstance(request, StopOrderRequest):
        return AlpacaOrderType.STOP
    raise AssertionError(f"unexpected request type: {type(request)}")


def _order(**overrides):
    defaults = dict(
        client_order_id="tb-abc123",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
    )
    defaults.update(overrides)
    return Order(**defaults)


# --- SDK contract: _FakeTradingClient must only claim methods that really exist ---
#
# Real incident (Phase 4 step 8, 2026-07-18): AlpacaBroker.get_order() called
# self._client.get_order_by_client_order_id(), which does not exist on
# alpaca-py's TradingClient (the real method is get_order_by_client_id) — a
# typo a live paper order caught, because _FakeTradingClient above had
# independently invented the identical wrong name, so the mock matched the
# bug instead of reality and every unit test passed anyway. These tests
# would have caught it immediately, with no network access required.
#
# Deliberately narrow: this only checks that method NAMES exist on the real
# TradingClient class — it cannot verify signatures, return shapes, or
# behavior without a live call. That's what scripts/smoke_test_broker.py is
# for.

# Every TradingClient method AlpacaBroker actually calls (brokers/alpaca/broker.py,
# grep "self._client\."), named explicitly so a rename shows up as a one-line
# diff here — the same exhaustive-enumeration philosophy as _ORDER_STATUS_MAP.
TRADING_CLIENT_METHODS_USED_BY_ALPACA_BROKER = frozenset(
    {
        "get_account",
        "get_all_positions",
        "submit_order",
        "cancel_order_by_id",
        "get_order_by_client_id",
        "get_order_by_id",
        "get_orders",
    }
)


def test_methods_alpaca_broker_calls_exist_on_the_real_sdk():
    missing = sorted(
        name
        for name in TRADING_CLIENT_METHODS_USED_BY_ALPACA_BROKER
        if not hasattr(TradingClient, name)
    )
    assert missing == [], (
        f"AlpacaBroker calls TradingClient method(s) that don't exist on the "
        f"installed alpaca-py SDK: {missing}. Either the SDK changed or "
        "brokers/alpaca/broker.py has a typo — fix before any paper/live run."
    )


def test_fake_trading_client_defines_only_real_methods():
    """The actual bug-shaped scenario this guards against: a hand-written
    fake inventing a plausible-but-wrong method name that happens to match
    a typo in production code, so the whole suite passes while the real
    call would fail. Every public method the fake defines must be real."""
    fake_public_methods = {
        name
        for name in vars(_FakeTradingClient)
        if not name.startswith("_") and callable(getattr(_FakeTradingClient, name))
    }
    missing = sorted(name for name in fake_public_methods if not hasattr(TradingClient, name))
    assert missing == [], (
        f"_FakeTradingClient defines method(s) that don't exist on the real "
        f"TradingClient: {missing}. This mock would hide a broken call from "
        "the entire test suite."
    )


def test_fake_trading_client_covers_every_method_alpaca_broker_calls():
    """The complementary direction: the fake must not be *missing* a method
    AlpacaBroker actually calls — a coverage gap here means some code path
    is untested by the whole fake-based suite."""
    fake_public_methods = {
        name
        for name in vars(_FakeTradingClient)
        if not name.startswith("_") and callable(getattr(_FakeTradingClient, name))
    }
    uncovered = sorted(TRADING_CLIENT_METHODS_USED_BY_ALPACA_BROKER - fake_public_methods)
    assert uncovered == [], f"_FakeTradingClient has no stand-in for: {uncovered}"


# --- get_account ---


def test_get_account_maps_fields_correctly():
    client = _FakeTradingClient(
        account=_FakeAccount(id="acct-42", cash="5000", equity="6000", buying_power="7000")
    )
    broker = AlpacaBroker(trading_client=client)

    account_info = broker.get_account()
    assert account_info.account_id == "acct-42"
    assert account_info.is_active is True
    assert account_info.cash == 5000.0
    assert account_info.equity == 6000.0
    assert account_info.buying_power == 7000.0


def test_get_account_is_active_false_when_status_not_active():
    client = _FakeTradingClient(account=_FakeAccount(status=AccountStatus.ACCOUNT_UPDATED))
    broker = AlpacaBroker(trading_client=client)

    assert broker.get_account().is_active is False


# --- get_positions ---


def test_get_positions_long_position_positive_quantity():
    client = _FakeTradingClient()
    client.positions = [
        _FakePosition(symbol="SPY", qty="10", side=PositionSide.LONG, avg_entry_price="450.0")
    ]
    broker = AlpacaBroker(trading_client=client)

    positions = broker.get_positions()
    assert positions[0].quantity == 10.0
    assert positions[0].current_price == 455.0


def test_get_positions_short_position_negative_quantity():
    client = _FakeTradingClient()
    client.positions = [
        _FakePosition(symbol="SPY", qty="10", side=PositionSide.SHORT, avg_entry_price="450.0")
    ]
    broker = AlpacaBroker(trading_client=client)

    positions = broker.get_positions()
    assert positions[0].quantity == -10.0


# --- get_positions: crypto symbol normalization (Phase 4 review, 2026-07-18) ---
#
# Confirmed against Alpaca's own support documentation: the positions list
# reports crypto holdings without the trading-pair slash ("BTCUSD"), while
# orders use the slash form ("BTC/USD") — the two must be reconciled here,
# inside brokers/alpaca/, so nothing outside this module ever sees Alpaca's
# broker-specific symbol shape (D4).


def test_get_positions_normalizes_crypto_symbol_to_slash_form():
    client = _FakeTradingClient()
    client.positions = [
        _FakePosition(symbol="BTCUSD", qty="0.5", side=PositionSide.LONG, avg_entry_price="60000.0")
    ]
    broker = AlpacaBroker(trading_client=client)

    positions = broker.get_positions()
    assert positions[0].symbol == "BTC/USD"
    assert positions[0].quantity == 0.5


def test_get_positions_leaves_equity_symbols_unchanged():
    client = _FakeTradingClient()
    client.positions = [
        _FakePosition(symbol="SPY", qty="10", side=PositionSide.LONG, avg_entry_price="450.0"),
        _FakePosition(symbol="GLD", qty="5", side=PositionSide.LONG, avg_entry_price="200.0"),
    ]
    broker = AlpacaBroker(trading_client=client)

    symbols = {p.symbol for p in broker.get_positions()}
    assert symbols == {"SPY", "GLD"}


def test_get_positions_normalizes_crypto_symbol_for_short_position_too():
    client = _FakeTradingClient()
    client.positions = [
        _FakePosition(
            symbol="BTCUSD", qty="0.1", side=PositionSide.SHORT, avg_entry_price="60000.0"
        )
    ]
    broker = AlpacaBroker(trading_client=client)

    positions = broker.get_positions()
    assert positions[0].symbol == "BTC/USD"
    assert positions[0].quantity == -0.1


# --- _normalize_alpaca_symbol unit tests ---


def test_normalize_alpaca_symbol_inserts_slash_before_usd_suffix():
    assert _normalize_alpaca_symbol("BTCUSD") == "BTC/USD"


def test_normalize_alpaca_symbol_is_a_noop_when_slash_already_present():
    assert _normalize_alpaca_symbol("BTC/USD") == "BTC/USD"


def test_normalize_alpaca_symbol_is_a_noop_for_equity_symbols():
    for symbol in ("SPY", "QQQ", "GLD", "USO"):
        assert _normalize_alpaca_symbol(symbol) == symbol


def test_normalize_alpaca_symbol_generalizes_to_other_usd_quoted_pairs():
    """Not hardcoded to "BTCUSD" specifically — any USD-quoted no-slash
    pair is corrected the same way, matching Alpaca's only supported
    crypto quote currency, so a future symbol needs no change here."""
    assert _normalize_alpaca_symbol("ETHUSD") == "ETH/USD"


def test_normalize_alpaca_symbol_is_a_noop_for_bare_usd():
    """ "USD" itself has nothing to split a base asset from — must not be
    mangled into "/USD" or similar."""
    assert _normalize_alpaca_symbol("USD") == "USD"


# --- get_capabilities ---


def test_get_capabilities_equity():
    broker = AlpacaBroker(trading_client=_FakeTradingClient())
    caps = broker.get_capabilities("equity")
    assert caps.supports_shorting is True
    assert caps.supports_trailing_stop is True
    assert caps.supports_stop_limit is True
    assert caps.supports_crypto is False


def test_get_capabilities_crypto_has_no_stop_or_trailing_stop():
    broker = AlpacaBroker(trading_client=_FakeTradingClient())
    caps = broker.get_capabilities("crypto")
    assert caps.supports_shorting is False
    assert caps.supports_trailing_stop is False
    assert caps.supports_stop_limit is True
    assert caps.supports_crypto is True


# --- health_check ---


def test_health_check_all_pass():
    broker = AlpacaBroker(trading_client=_FakeTradingClient())
    result = broker.health_check()
    assert result.passed is True
    assert {c.name for c in result.checks} >= {
        "credentials_valid",
        "broker_reachable",
        "account_active",
        "account_info_retrievable",
        "environment_is_paper",
    }


def test_health_check_fails_when_get_account_raises():
    client = _FakeTradingClient()
    client.get_account_error = _not_found_error()
    broker = AlpacaBroker(trading_client=client)

    result = broker.health_check()
    assert result.passed is False
    failed_names = {c.name for c in result.checks if not c.passed}
    assert {
        "credentials_valid",
        "broker_reachable",
        "account_info_retrievable",
        "account_active",
    } <= failed_names


def test_health_check_fails_when_account_not_active():
    client = _FakeTradingClient(account=_FakeAccount(status=AccountStatus.ACCOUNT_UPDATED))
    broker = AlpacaBroker(trading_client=client)

    result = broker.health_check()
    assert result.passed is False
    assert any(c.name == "account_active" and not c.passed for c in result.checks)


def test_health_check_fails_when_trading_blocked():
    client = _FakeTradingClient(account=_FakeAccount(trading_blocked=True))
    broker = AlpacaBroker(trading_client=client)

    result = broker.health_check()
    assert any(c.name == "account_active" and not c.passed for c in result.checks)


def test_health_check_environment_is_paper_always_passes():
    broker = AlpacaBroker(trading_client=_FakeTradingClient())
    result = broker.health_check()
    env_check = next(c for c in result.checks if c.name == "environment_is_paper")
    assert env_check.passed is True


# --- submit_order ---


def test_submit_market_order():
    client = _FakeTradingClient()
    broker = AlpacaBroker(trading_client=client)

    result = broker.submit_order(_order(order_type=OrderType.MARKET))
    assert result.status == OrderStatus.SUBMITTED
    assert result.broker_order_id == "broker-tb-abc123"
    assert isinstance(client.submitted_requests[0], MarketOrderRequest)


def test_submit_limit_order():
    client = _FakeTradingClient()
    broker = AlpacaBroker(trading_client=client)

    order = _order(order_type=OrderType.LIMIT, limit_price=450.0)
    result = broker.submit_order(order)
    assert result.limit_price == 450.0
    assert isinstance(client.submitted_requests[0], LimitOrderRequest)


def test_submit_stop_order():
    client = _FakeTradingClient()
    broker = AlpacaBroker(trading_client=client)

    order = _order(order_type=OrderType.STOP, stop_price=440.0)
    result = broker.submit_order(order)
    assert result.stop_price == 440.0
    assert isinstance(client.submitted_requests[0], StopOrderRequest)


def test_submit_stop_limit_order():
    client = _FakeTradingClient()
    broker = AlpacaBroker(trading_client=client)

    order = _order(order_type=OrderType.STOP_LIMIT, limit_price=450.0, stop_price=440.0)
    result = broker.submit_order(order)
    assert result.limit_price == 450.0
    assert result.stop_price == 440.0
    assert isinstance(client.submitted_requests[0], StopLimitOrderRequest)


def test_submit_trailing_stop_raises_not_implemented():
    broker = AlpacaBroker(trading_client=_FakeTradingClient())
    order = Order(
        client_order_id="tb-1",
        symbol="SPY",
        side=OrderSide.SELL,
        quantity=1.0,
        order_type=OrderType.TRAILING_STOP,
        time_in_force=TimeInForce.GTC,
    )
    with pytest.raises(NotImplementedError, match="trail_percent"):
        broker.submit_order(order)


# --- get_order ---


def test_get_order_returns_none_on_404():
    broker = AlpacaBroker(trading_client=_FakeTradingClient())
    assert broker.get_order("tb-does-not-exist") is None


def test_get_order_reraises_non_404_errors():
    client = _FakeTradingClient()
    http_error = SimpleNamespace(response=SimpleNamespace(status_code=500))
    server_error = APIError('{"code": 1, "message": "server error"}', http_error=http_error)

    def raising_get_order(client_order_id):
        raise server_error

    client.get_order_by_client_id = raising_get_order
    broker = AlpacaBroker(trading_client=client)

    with pytest.raises(APIError):
        broker.get_order("tb-1")


# --- cancel_order ---


def test_cancel_order_calls_broker_and_returns_updated_state():
    client = _FakeTradingClient()
    broker = AlpacaBroker(trading_client=client)
    broker.submit_order(_order())

    result = broker.cancel_order("tb-abc123")
    assert result.status == OrderStatus.PENDING_CANCEL
    assert client.canceled_order_ids == ["broker-tb-abc123"]


def test_cancel_order_raises_for_unknown_client_order_id():
    broker = AlpacaBroker(trading_client=_FakeTradingClient())
    with pytest.raises(ValueError, match="unknown order"):
        broker.cancel_order("tb-does-not-exist")


# --- list_open_orders ---


def test_list_open_orders_maps_all():
    client = _FakeTradingClient()
    broker = AlpacaBroker(trading_client=client)
    broker.submit_order(_order(client_order_id="tb-1"))
    broker.submit_order(_order(client_order_id="tb-2"))

    orders = broker.list_open_orders()
    assert {o.client_order_id for o in orders} == {"tb-1", "tb-2"}


# --- Order status mapping: every known Alpaca status, plus unknowns ---


@pytest.mark.parametrize(
    ("alpaca_status", "expected"),
    [
        (AlpacaOrderStatus.NEW, OrderStatus.SUBMITTED),
        (AlpacaOrderStatus.PENDING_NEW, OrderStatus.SUBMITTED),
        (AlpacaOrderStatus.ACCEPTED, OrderStatus.SUBMITTED),
        (AlpacaOrderStatus.ACCEPTED_FOR_BIDDING, OrderStatus.SUBMITTED),
        (AlpacaOrderStatus.PENDING_REVIEW, OrderStatus.SUBMITTED),
        (AlpacaOrderStatus.HELD, OrderStatus.HELD),
        (AlpacaOrderStatus.STOPPED, OrderStatus.SUBMITTED),
        (AlpacaOrderStatus.REPLACED, OrderStatus.SUBMITTED),
        (AlpacaOrderStatus.PENDING_REPLACE, OrderStatus.SUBMITTED),
        (AlpacaOrderStatus.SUSPENDED, OrderStatus.SUBMITTED),
        (AlpacaOrderStatus.PARTIALLY_FILLED, OrderStatus.PARTIALLY_FILLED),
        (AlpacaOrderStatus.PENDING_CANCEL, OrderStatus.PENDING_CANCEL),
        (AlpacaOrderStatus.FILLED, OrderStatus.FILLED),
        (AlpacaOrderStatus.CALCULATED, OrderStatus.FILLED),
        (AlpacaOrderStatus.CANCELED, OrderStatus.CANCELED),
        (AlpacaOrderStatus.EXPIRED, OrderStatus.EXPIRED),
        (AlpacaOrderStatus.DONE_FOR_DAY, OrderStatus.EXPIRED),
        (AlpacaOrderStatus.REJECTED, OrderStatus.REJECTED),
    ],
)
def test_map_order_status_covers_every_known_alpaca_status(alpaca_status, expected):
    assert _map_order_status(alpaca_status) == expected


def test_map_order_status_raises_loudly_for_unknown_status():
    with pytest.raises(UnknownOrderStatusError, match="No mapping defined"):
        _map_order_status("some_future_status_alpaca_invented")


# --- get_nested_order / query_order_history (Phase 7A, items 7 & 10) ---


def _fake_child_leg(**overrides) -> _FakeAlpacaOrder:
    defaults = dict(
        client_order_id="alpaca-child-1",
        id="broker-child-1",
        symbol="SPY",
        side=AlpacaOrderSide.SELL,
        qty="1",
        type=AlpacaOrderType.STOP,
        time_in_force=AlpacaTimeInForce.DAY,
        status=AlpacaOrderStatus.HELD,
        stop_price="5",
    )
    defaults.update(overrides)
    return _FakeAlpacaOrder(**defaults)


def test_get_nested_order_uses_get_order_by_id_with_explicit_nested_filter():
    client = _FakeTradingClient()
    child = _fake_child_leg()
    parent = _FakeAlpacaOrder(
        client_order_id="tb-parent-1",
        id="broker-parent-1",
        symbol="SPY",
        side=AlpacaOrderSide.BUY,
        qty="1",
        type=AlpacaOrderType.LIMIT,
        time_in_force=AlpacaTimeInForce.DAY,
        status=AlpacaOrderStatus.ACCEPTED,
        limit_price="10",
        legs=[child],
    )
    client.orders["tb-parent-1"] = parent
    broker = AlpacaBroker(trading_client=client)

    result = broker.get_nested_order("broker-parent-1")
    assert result.parent.client_order_id == "tb-parent-1"
    assert len(result.children) == 1
    assert result.children[0].client_order_id == "alpaca-child-1"
    assert result.children[0].status == OrderStatus.HELD


def test_get_nested_order_returns_empty_children_when_no_legs():
    client = _FakeTradingClient()
    parent = _FakeAlpacaOrder(
        client_order_id="tb-parent-1",
        id="broker-parent-1",
        symbol="SPY",
        side=AlpacaOrderSide.BUY,
        qty="1",
        type=AlpacaOrderType.MARKET,
        time_in_force=AlpacaTimeInForce.DAY,
        status=AlpacaOrderStatus.FILLED,
        legs=None,
    )
    client.orders["tb-parent-1"] = parent
    broker = AlpacaBroker(trading_client=client)

    result = broker.get_nested_order("broker-parent-1")
    assert result.children == ()


def test_query_order_history_maps_orders_and_legs_to_broker_agnostic_result():
    client = _FakeTradingClient()
    child = _fake_child_leg()
    parent = _FakeAlpacaOrder(
        client_order_id="tb-parent-1",
        id="broker-parent-1",
        symbol="SPY",
        side=AlpacaOrderSide.BUY,
        qty="1",
        type=AlpacaOrderType.LIMIT,
        time_in_force=AlpacaTimeInForce.DAY,
        status=AlpacaOrderStatus.CANCELED,
        limit_price="10",
        legs=[child],
    )
    client.orders["tb-parent-1"] = parent
    broker = AlpacaBroker(trading_client=client)

    result = broker.query_order_history(
        OrderHistoryQuery(status="all", limit=5, direction="desc", include_nested_legs=True)
    )
    assert len(result.orders) == 1
    assert result.orders[0].parent.client_order_id == "tb-parent-1"
    assert len(result.orders[0].children) == 1
    assert "status=all" in result.retrieval_evidence


def test_resolve_parent_with_nested_children_end_to_end_against_alpaca_broker():
    """The canonical OTO lookup: client_order_id -> broker id -> explicit
    nested re-fetch — exercised against AlpacaBroker's real composition of
    get_order() + get_nested_order(), not just the fake in isolation."""
    client = _FakeTradingClient()
    child = _fake_child_leg()
    parent = _FakeAlpacaOrder(
        client_order_id="tb-parent-1",
        id="broker-parent-1",
        symbol="SPY",
        side=AlpacaOrderSide.BUY,
        qty="1",
        type=AlpacaOrderType.LIMIT,
        time_in_force=AlpacaTimeInForce.DAY,
        status=AlpacaOrderStatus.ACCEPTED,
        limit_price="10",
        legs=[child],
    )
    client.orders["tb-parent-1"] = parent
    broker = AlpacaBroker(trading_client=client)

    result = broker.resolve_parent_with_nested_children("tb-parent-1")
    assert result is not None
    assert result.parent.client_order_id == "tb-parent-1"
    assert result.children[0].client_order_id == "alpaca-child-1"
