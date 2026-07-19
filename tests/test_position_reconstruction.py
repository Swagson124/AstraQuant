"""Tests for tradebot.core.position_reconstruction.compute_local_positions
(Phase 7A audit amendment, item 8): the shared signed-position logic
extracted from execution.reconciliation.Reconciler._compute_local_positions.
Mirrors the position-computation scenarios test_reconciliation.py already
covers indirectly through Reconciler, exercised directly against the
extracted function here."""

from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, TimeInForce
from tradebot.core.position_reconstruction import compute_local_positions


def _order(**overrides) -> Order:
    defaults = dict(
        client_order_id="tb-abc123",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        status=OrderStatus.FILLED,
        filled_quantity=10.0,
    )
    defaults.update(overrides)
    return Order(**defaults)


def test_no_orders_yields_no_positions():
    assert compute_local_positions([]) == {}


def test_unfilled_order_contributes_nothing():
    orders = [_order(filled_quantity=0.0)]
    assert compute_local_positions(orders) == {}


def test_single_buy_nets_a_long_position():
    orders = [_order(filled_quantity=10.0)]
    assert compute_local_positions(orders) == {"SPY": 10.0}


def test_multiple_fills_net_correctly():
    orders = [
        _order(client_order_id="o1", filled_quantity=10.0, side=OrderSide.BUY),
        _order(client_order_id="o2", filled_quantity=4.0, side=OrderSide.SELL),
        _order(client_order_id="o3", filled_quantity=3.0, side=OrderSide.BUY),
    ]
    assert compute_local_positions(orders) == {"SPY": 9.0}


def test_net_sell_with_no_prior_buy_nets_a_short_position():
    orders = [_order(filled_quantity=5.0, side=OrderSide.SELL)]
    assert compute_local_positions(orders) == {"SPY": -5.0}


def test_a_position_that_nets_to_flat_is_omitted_entirely():
    orders = [
        _order(client_order_id="o1", filled_quantity=10.0, side=OrderSide.BUY),
        _order(client_order_id="o2", filled_quantity=10.0, side=OrderSide.SELL),
    ]
    assert compute_local_positions(orders) == {}


def test_fractional_crypto_quantities_are_preserved():
    orders = [
        _order(
            client_order_id="o1",
            symbol="BTC/USD",
            filled_quantity=0.12345678,
            side=OrderSide.BUY,
        )
    ]
    assert compute_local_positions(orders) == {"BTC/USD": 0.12345678}


def test_multiple_symbols_are_tracked_independently():
    orders = [
        _order(client_order_id="o1", symbol="SPY", filled_quantity=10.0, side=OrderSide.BUY),
        _order(client_order_id="o2", symbol="QQQ", filled_quantity=5.0, side=OrderSide.SELL),
    ]
    assert compute_local_positions(orders) == {"SPY": 10.0, "QQQ": -5.0}
