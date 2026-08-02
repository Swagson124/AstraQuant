"""Tests for tradebot.core.models: Bar, Order, Fill, Position, OrderStatus, AccountInfo."""

from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from tradebot.core.models import (
    AccountInfo,
    Bar,
    Fill,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    Signal,
    SignalAction,
    TimeInForce,
)
from tradebot.core.timeframe import Timeframe

FIFTEEN_MIN = Timeframe.from_config("15min", "equity")


def _bar(**overrides):
    defaults = dict(
        symbol="SPY",
        timeframe=FIFTEEN_MIN,
        start=datetime(2026, 3, 9, 14, 30, tzinfo=UTC),
        end=datetime(2026, 3, 9, 14, 45, tzinfo=UTC),
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
        is_partial=False,
    )
    defaults.update(overrides)
    return Bar(**defaults)


def test_valid_bar_constructs():
    bar = _bar()
    assert bar.symbol == "SPY"
    assert bar.is_partial is False


def test_partial_bar_is_preserved_not_dropped():
    # Shorter than the timeframe's nominal 15min duration, e.g. the last bar
    # of a session that closed early — still a valid, retained Bar.
    bar = _bar(end=datetime(2026, 3, 9, 14, 40, tzinfo=UTC), is_partial=True)
    assert bar.is_partial is True


def test_rejects_naive_start():
    with pytest.raises(ValidationError, match="timezone-aware UTC"):
        _bar(start=datetime(2026, 3, 9, 14, 30))


def test_rejects_non_utc_timezone():
    eastern = timezone(timedelta(hours=-5))
    with pytest.raises(ValidationError, match="timezone-aware UTC"):
        _bar(start=datetime(2026, 3, 9, 9, 30, tzinfo=eastern))


def test_rejects_end_before_start():
    with pytest.raises(ValidationError, match="must be after"):
        _bar(
            start=datetime(2026, 3, 9, 14, 45, tzinfo=UTC),
            end=datetime(2026, 3, 9, 14, 30, tzinfo=UTC),
        )


def test_rejects_high_below_open_close_low():
    with pytest.raises(ValidationError, match="high"):
        _bar(high=90.0)


def test_rejects_low_above_open_close_high():
    with pytest.raises(ValidationError, match="low"):
        _bar(low=200.0)


def test_rejects_negative_volume():
    with pytest.raises(ValidationError, match="volume"):
        _bar(volume=-1.0)


def test_bar_is_immutable():
    bar = _bar()
    with pytest.raises(Exception):
        bar.close = 999.0


@pytest.mark.parametrize("field", ["open", "high", "low", "close", "volume"])
@pytest.mark.parametrize(
    "value", [float("nan"), float("inf"), float("-inf")], ids=["nan", "inf", "-inf"]
)
def test_rejects_non_finite_ohlcv_field(field, value):
    with pytest.raises(ValidationError, match=field):
        _bar(**{field: value})


# --- OrderStatus ---


@pytest.mark.parametrize(
    "status",
    [OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.REJECTED, OrderStatus.EXPIRED],
)
def test_terminal_statuses_report_is_terminal_true(status):
    assert status.is_terminal is True


@pytest.mark.parametrize(
    "status",
    [
        OrderStatus.PENDING_SUBMIT,
        OrderStatus.SUBMITTED,
        OrderStatus.HELD,
        OrderStatus.PARTIALLY_FILLED,
        OrderStatus.PENDING_CANCEL,
    ],
)
def test_non_terminal_statuses_report_is_terminal_false(status):
    assert status.is_terminal is False


# --- Order ---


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


def test_valid_market_order_constructs_with_defaults():
    order = _order()
    assert order.status == OrderStatus.PENDING_SUBMIT
    assert order.limit_price is None
    assert order.filled_quantity == 0.0


def test_valid_limit_order_requires_limit_price():
    order = _order(order_type=OrderType.LIMIT, limit_price=450.0)
    assert order.limit_price == 450.0


def test_limit_order_without_limit_price_rejected():
    with pytest.raises(ValidationError, match="limit_price is required"):
        _order(order_type=OrderType.LIMIT)


def test_valid_stop_order_requires_stop_price():
    order = _order(order_type=OrderType.STOP, stop_price=440.0)
    assert order.stop_price == 440.0


def test_stop_order_without_stop_price_rejected():
    with pytest.raises(ValidationError, match="stop_price is required"):
        _order(order_type=OrderType.STOP)


def test_stop_limit_order_requires_both_prices():
    order = _order(order_type=OrderType.STOP_LIMIT, limit_price=450.0, stop_price=440.0)
    assert order.limit_price == 450.0
    assert order.stop_price == 440.0


def test_stop_limit_order_missing_limit_price_rejected():
    with pytest.raises(ValidationError, match="limit_price is required"):
        _order(order_type=OrderType.STOP_LIMIT, stop_price=440.0)


def test_stop_limit_order_missing_stop_price_rejected():
    with pytest.raises(ValidationError, match="stop_price is required"):
        _order(order_type=OrderType.STOP_LIMIT, limit_price=450.0)


def test_order_rejects_empty_client_order_id():
    with pytest.raises(ValidationError, match="client_order_id must not be empty"):
        _order(client_order_id="   ")


def test_order_rejects_non_positive_quantity():
    with pytest.raises(ValidationError, match="quantity must be positive"):
        _order(quantity=0)


def test_order_rejects_non_positive_limit_price():
    with pytest.raises(ValidationError, match="limit_price must be positive"):
        _order(order_type=OrderType.LIMIT, limit_price=-1.0)


def test_order_rejects_non_positive_stop_price():
    with pytest.raises(ValidationError, match="stop_price must be positive"):
        _order(order_type=OrderType.STOP, stop_price=0)


def test_order_rejects_negative_filled_quantity():
    with pytest.raises(ValidationError, match="filled_quantity must be >= 0"):
        _order(filled_quantity=-1.0)


def test_order_rejects_filled_quantity_exceeding_quantity():
    with pytest.raises(ValidationError, match="cannot exceed quantity"):
        _order(quantity=10.0, filled_quantity=11.0)


def test_order_is_immutable():
    order = _order()
    with pytest.raises(Exception):
        order.status = OrderStatus.FILLED


def test_order_lifecycle_transition_via_model_copy():
    """The intended pattern: a transition produces a new, validated Order."""
    submitted = _order().model_copy(
        update={"status": OrderStatus.SUBMITTED, "broker_order_id": "alpaca-xyz"}
    )
    assert submitted.status == OrderStatus.SUBMITTED
    assert submitted.broker_order_id == "alpaca-xyz"

    filled = submitted.model_copy(
        update={
            "status": OrderStatus.FILLED,
            "filled_quantity": submitted.quantity,
            "filled_avg_price": 452.10,
        }
    )
    assert filled.status.is_terminal is True
    assert filled.filled_quantity == filled.quantity


# --- Fill ---


def _fill(**overrides):
    defaults = dict(
        client_order_id="tb-abc123",
        fill_id="fill-1",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        price=452.10,
        filled_at=datetime(2026, 3, 9, 14, 45, tzinfo=UTC),
    )
    defaults.update(overrides)
    return Fill(**defaults)


def test_valid_fill_constructs():
    fill = _fill()
    assert fill.quantity == 10.0
    assert fill.price == 452.10


def test_fill_rejects_naive_filled_at():
    with pytest.raises(ValidationError, match="timezone-aware UTC"):
        _fill(filled_at=datetime(2026, 3, 9, 14, 45))


def test_fill_rejects_non_utc_timezone():
    eastern = timezone(timedelta(hours=-5))
    with pytest.raises(ValidationError, match="timezone-aware UTC"):
        _fill(filled_at=datetime(2026, 3, 9, 9, 45, tzinfo=eastern))


def test_fill_rejects_non_positive_quantity():
    with pytest.raises(ValidationError, match="quantity must be positive"):
        _fill(quantity=0)


def test_fill_rejects_non_positive_price():
    with pytest.raises(ValidationError, match="price must be positive"):
        _fill(price=-1.0)


# --- Position ---


def test_valid_long_position_constructs():
    position = Position(symbol="SPY", quantity=10.0, avg_entry_price=450.0, current_price=455.0)
    assert position.quantity == 10.0
    assert position.current_price == 455.0


def test_valid_short_position_constructs():
    position = Position(symbol="SPY", quantity=-10.0, avg_entry_price=450.0, current_price=455.0)
    assert position.quantity == -10.0


def test_position_rejects_zero_quantity():
    with pytest.raises(ValidationError, match="must not be zero"):
        Position(symbol="SPY", quantity=0, avg_entry_price=450.0, current_price=455.0)


def test_position_rejects_non_positive_avg_entry_price():
    with pytest.raises(ValidationError, match="avg_entry_price must be positive"):
        Position(symbol="SPY", quantity=10.0, avg_entry_price=0, current_price=455.0)


@pytest.mark.parametrize("field", ["quantity", "avg_entry_price"])
@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_position_rejects_nonfinite_quantity_and_entry_price(field, value):
    values = {
        "symbol": "SPY",
        "quantity": 10.0,
        "avg_entry_price": 450.0,
        "current_price": 455.0,
    }
    values[field] = value
    with pytest.raises(ValidationError, match=f"{field} must be finite"):
        Position(**values)


@pytest.mark.parametrize("current_price", [0.0, -1.0, float("nan"), float("inf"), float("-inf")])
def test_position_rejects_nonfinite_or_nonpositive_current_price(current_price):
    with pytest.raises(ValidationError, match="current_price must be finite and positive"):
        Position(
            symbol="SPY",
            quantity=10.0,
            avg_entry_price=450.0,
            current_price=current_price,
        )


# --- AccountInfo ---


def _account_info(**overrides):
    defaults = dict(
        account_id="paper-account-1",
        is_active=True,
        is_trading_blocked=False,
        currency="USD",
        cash=100000.0,
        equity=100000.0,
        buying_power=400000.0,
    )
    defaults.update(overrides)
    return AccountInfo(**defaults)


def test_valid_account_info_constructs():
    account = _account_info()
    assert account.is_active is True
    assert account.buying_power == 400000.0


def test_account_info_rejects_empty_account_id():
    with pytest.raises(ValidationError, match="account_id must not be empty"):
        _account_info(account_id="  ")


def test_account_info_rejects_empty_currency():
    with pytest.raises(ValidationError, match="currency must not be empty"):
        _account_info(currency=" ")


def test_account_info_rejects_negative_cash():
    with pytest.raises(ValidationError, match="cash must be >= 0"):
        _account_info(cash=-1.0)


def test_account_info_rejects_negative_equity():
    with pytest.raises(ValidationError, match="equity must be >= 0"):
        _account_info(equity=-1.0)


def test_account_info_rejects_negative_buying_power():
    with pytest.raises(ValidationError, match="buying_power must be >= 0"):
        _account_info(buying_power=-1.0)


def test_account_info_is_immutable():
    account = _account_info()
    with pytest.raises(Exception):
        account.cash = 0.0


# --- Signal ---


def _signal(**overrides):
    defaults = dict(
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        timeframe=FIFTEEN_MIN,
        action=SignalAction.ENTER_LONG,
        decision_time=datetime(2026, 6, 15, 13, 45, tzinfo=UTC),
    )
    defaults.update(overrides)
    return Signal(**defaults)


def test_valid_signal_constructs_with_no_reason_given():
    signal = _signal()
    assert signal.action == SignalAction.ENTER_LONG
    assert signal.reason is None


def test_signal_with_reason_constructs():
    signal = _signal(reason="close > mean + 1.5 sigma")
    assert signal.reason == "close > mean + 1.5 sigma"


@pytest.mark.parametrize(
    "action",
    [
        SignalAction.ENTER_LONG,
        SignalAction.EXIT_LONG,
        SignalAction.ENTER_SHORT,
        SignalAction.EXIT_SHORT,
    ],
)
def test_signal_accepts_every_action(action):
    signal = _signal(action=action)
    assert signal.action == action


def test_signal_rejects_naive_decision_time():
    with pytest.raises(ValidationError, match="timezone-aware UTC"):
        _signal(decision_time=datetime(2026, 6, 15, 13, 45))


def test_signal_rejects_non_utc_decision_time():
    eastern = timezone(timedelta(hours=-5))
    with pytest.raises(ValidationError, match="timezone-aware UTC"):
        _signal(decision_time=datetime(2026, 6, 15, 9, 45, tzinfo=eastern))


def test_signal_rejects_empty_strategy_id():
    with pytest.raises(ValidationError, match="strategy_id must not be empty"):
        _signal(strategy_id="   ")


def test_signal_rejects_empty_symbol():
    with pytest.raises(ValidationError, match="symbol must not be empty"):
        _signal(symbol="")


def test_signal_is_immutable():
    signal = _signal()
    with pytest.raises(Exception):
        signal.action = SignalAction.EXIT_LONG
