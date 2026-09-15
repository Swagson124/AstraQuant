"""Tests for tradebot.backtest.execution.SimulatedExecutionHandler and
tradebot.execution.handler.ExecutionHandler (Phase 8 Task 4).

Covers next-bar timing, every conservative price rule (market/limit/stop,
including gaps), FIFO volume partials across orders and bars, stable
hash-derived fill IDs, idempotent/conflicting submit and submit_oto
retries, cancel/cascade, exactly-once PortfolioLedger accounting, cost
application, coherent broker-evidence double reads, OTO evidence
scale/identity reconstruction, held-child activation, recovery, terminal
transitions, hostile Decimal contexts, unsafe model instances, and
failure atomicity -- see .superpowers/sdd/2026-08-08-phase-8-backtesting/
task-4-brief.md.
"""

from __future__ import annotations

import decimal
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.costs import (
    BasisPointSlippage,
    BasisPointSpread,
    CommissionSchedule,
    CompositeCostModel,
)
from tradebot.backtest.execution import (
    SimulatedExecutionHandler,
    _bar_volume_capacity_units,
    _reference_price,
)
from tradebot.backtest.models import AdmittedOrderInstruction
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.core.models import Bar, OrderSide, OrderStatus, OrderType, TimeInForce
from tradebot.core.scaled_decimal import (
    MAX_SUPPORTED_SCALE,
    RoundingDirection,
    from_scaled_int,
    to_scaled_int,
)
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission.models import ResolvedChildEvidence
from tradebot.execution.broker_evidence_adapter import BrokerEvidenceSource
from tradebot.execution.handler import ExecutionHandler
from tradebot.execution.oto_submitter import OtoOrderPort
from tradebot.execution.replacement_models import ReplacementOutcome

ONE_MIN = Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)
SYMBOL = "SPY"
STRATEGY = "strat-1"
T0 = datetime(2026, 6, 15, 14, 30, tzinfo=UTC)
T1 = T0 + timedelta(minutes=1)
T2 = T0 + timedelta(minutes=2)
T3 = T0 + timedelta(minutes=3)

_ALL_ROUNDING_MODES = (
    decimal.ROUND_CEILING,
    decimal.ROUND_DOWN,
    decimal.ROUND_FLOOR,
    decimal.ROUND_HALF_DOWN,
    decimal.ROUND_HALF_EVEN,
    decimal.ROUND_HALF_UP,
    decimal.ROUND_UP,
    decimal.ROUND_05UP,
)


def _config(starting_cash: str = "1000000") -> BacktestConfig:
    return BacktestConfig(starting_cash=Decimal(starting_cash))


def _ledger(starting_cash: str = "1000000") -> PortfolioLedger:
    return PortfolioLedger(_config(starting_cash))


def _zero_cost_model() -> CompositeCostModel:
    return CompositeCostModel(
        cost_models=(),
        commission_schedule=CommissionSchedule(
            per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
        ),
    )


def _real_cost_model() -> CompositeCostModel:
    return CompositeCostModel(
        cost_models=(BasisPointSpread(Decimal("10")), BasisPointSlippage(Decimal("5"))),
        commission_schedule=CommissionSchedule(
            per_order=Decimal("1.00"), per_unit=Decimal("0.005"), minimum=Decimal("1.00")
        ),
    )


def _handler(
    *,
    ledger: PortfolioLedger | None = None,
    cost_model: CompositeCostModel | None = None,
    strategy_resolver=None,
    quantity_scales: dict | None = None,
    price_scales: dict | None = None,
) -> SimulatedExecutionHandler:
    return SimulatedExecutionHandler(
        ledger if ledger is not None else _ledger(),
        cost_model if cost_model is not None else _zero_cost_model(),
        strategy_resolver if strategy_resolver is not None else (lambda client_order_id: STRATEGY),
        quantity_scales if quantity_scales is not None else {SYMBOL: 6},
        price_scales if price_scales is not None else {SYMBOL: 2},
    )


def _bar(
    *,
    start: datetime,
    end: datetime,
    open_: float,
    high: float,
    low: float,
    close: float,
    volume: float,
    symbol: str = SYMBOL,
) -> Bar:
    return Bar(
        symbol=symbol,
        timeframe=ONE_MIN,
        start=start,
        end=end,
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=volume,
    )


def _instruction(**overrides) -> AdmittedOrderInstruction:
    defaults = dict(
        instruction_id="instr-1",
        parent_instruction_id=None,
        strategy_id=STRATEGY,
        symbol=SYMBOL,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        quantity=10.0,
        limit_price=None,
        stop_price=None,
        source_bar_end=T0,
    )
    defaults.update(overrides)
    return AdmittedOrderInstruction(**defaults)


# --- ExecutionHandler / broker-evidence / OTO port structural conformance ---


def test_simulated_execution_handler_satisfies_execution_handler_protocol():
    handler = _handler()
    assert isinstance(handler, ExecutionHandler)


def test_simulated_execution_handler_has_broker_evidence_and_oto_port_methods():
    for method_name in ("get_account", "get_positions", "list_open_orders"):
        assert callable(getattr(SimulatedExecutionHandler, method_name, None))
    assert BrokerEvidenceSource is not None  # imported for documentation/parity only
    for method_name in ("submit_oto", "recover_oto"):
        assert callable(getattr(SimulatedExecutionHandler, method_name, None))
    assert OtoOrderPort is not None


# --- next-bar timing ---


def test_order_does_not_fill_on_its_own_source_bar():
    handler = _handler()
    source_bar = _bar(
        start=T0 - ONE_MIN.nominal_duration,
        end=T0,
        open_=100,
        high=101,
        low=99,
        close=100.5,
        volume=1000,
    )
    handler.submit(_instruction(source_bar_end=T0))

    handler.on_bar(source_bar)

    order = handler.get_order("instr-1")
    assert order.status == OrderStatus.SUBMITTED
    assert order.filled_quantity == 0.0


def test_order_fills_on_the_next_eligible_bar():
    handler = _handler()
    source_bar = _bar(
        start=T0 - ONE_MIN.nominal_duration,
        end=T0,
        open_=100,
        high=101,
        low=99,
        close=100.5,
        volume=1000,
    )
    next_bar = _bar(start=T0, end=T1, open_=101, high=102, low=100, close=101.5, volume=1000)
    handler.submit(_instruction(source_bar_end=T0))

    handler.on_bar(source_bar)
    handler.on_bar(next_bar)

    order = handler.get_order("instr-1")
    assert order.status == OrderStatus.FILLED
    assert order.filled_quantity == pytest.approx(10.0)
    assert order.filled_avg_price == pytest.approx(101.0)


# --- reference price rules ---


def test_market_fills_at_bar_open():
    handler = _handler()
    handler.submit(_instruction(order_type=OrderType.MARKET, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=105, high=106, low=104, close=105.5, volume=1000))
    assert handler.execution_results[0].fill.price == pytest.approx(105.0)


def test_buy_limit_fills_at_min_limit_open_when_bar_trades_at_or_below_limit():
    handler = _handler()
    handler.submit(_instruction(order_type=OrderType.LIMIT, limit_price=100.0, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=101, high=102, low=99, close=100.5, volume=1000))
    assert handler.execution_results[0].fill.price == pytest.approx(100.0)


def test_buy_limit_uses_open_when_open_is_below_limit():
    handler = _handler()
    handler.submit(_instruction(order_type=OrderType.LIMIT, limit_price=100.0, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=98, high=99, low=97, close=98.5, volume=1000))
    assert handler.execution_results[0].fill.price == pytest.approx(98.0)


def test_buy_limit_does_not_fill_when_bar_low_stays_above_limit():
    handler = _handler()
    handler.submit(_instruction(order_type=OrderType.LIMIT, limit_price=100.0, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=105, high=106, low=101, close=105.5, volume=1000))
    order = handler.get_order("instr-1")
    assert order.status == OrderStatus.SUBMITTED
    assert handler.execution_results == ()


def _open_long_position(handler: SimulatedExecutionHandler, quantity: float = 10.0) -> None:
    """Establish a long SPY position via a filled BUY so a subsequent SELL
    order under test has real shares to sell against."""
    handler.submit(_instruction(instruction_id="opening-buy", quantity=quantity, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))


def test_sell_limit_fills_at_max_limit_open_when_bar_trades_at_or_above_limit():
    handler = _handler()
    _open_long_position(handler)
    handler.submit(
        _instruction(
            side=OrderSide.SELL, order_type=OrderType.LIMIT, limit_price=105.0, source_bar_end=T1
        )
    )
    handler.on_bar(_bar(start=T1, end=T2, open_=104, high=106, low=103, close=104.5, volume=1000))
    assert handler.execution_results[-1].fill.price == pytest.approx(105.0)


def test_sell_stop_gap_down_fills_at_worse_open():
    handler = _handler()
    _open_long_position(handler)
    handler.submit(
        _instruction(
            side=OrderSide.SELL, order_type=OrderType.STOP, stop_price=95.0, source_bar_end=T1
        )
    )
    handler.on_bar(_bar(start=T1, end=T2, open_=90, high=91, low=89, close=90.5, volume=1000))
    assert handler.execution_results[-1].fill.price == pytest.approx(90.0)


def test_sell_stop_ordinary_trigger_fills_at_stop():
    handler = _handler()
    _open_long_position(handler)
    handler.submit(
        _instruction(
            side=OrderSide.SELL, order_type=OrderType.STOP, stop_price=95.0, source_bar_end=T1
        )
    )
    handler.on_bar(_bar(start=T1, end=T2, open_=96, high=97, low=94, close=96.5, volume=1000))
    assert handler.execution_results[-1].fill.price == pytest.approx(95.0)


def test_buy_stop_fills_at_max_stop_open():
    handler = _handler()
    handler.submit(
        _instruction(
            side=OrderSide.BUY, order_type=OrderType.STOP, stop_price=110.0, source_bar_end=T0
        )
    )
    handler.on_bar(_bar(start=T0, end=T1, open_=112, high=113, low=111, close=112.5, volume=1000))
    assert handler.execution_results[0].fill.price == pytest.approx(112.0)


# --- volume-aware FIFO partial fills ---


def test_bar_volume_capacity_units_floors_at_the_given_symbol_scale():
    # Real Alpaca BTC/USD hourly bar volume (Task 8 acquisition evidence)
    # -- nine fractional digits, floored to a plausible crypto
    # quantity_scale of 8 (scaled_decimal module docstring: "crypto
    # quantity, 1e-8").
    assert _bar_volume_capacity_units("bar.volume", 165.837483211, 8) == 16583748321


def test_bar_volume_capacity_units_use_the_symbols_own_scale_not_a_global_one():
    # The exact same literal volume floors differently at SPY's coarser
    # quantity_scale (6) -- proof this is symbol-scale-aware, never a
    # hardcoded MAX_SUPPORTED_SCALE.
    assert _bar_volume_capacity_units("bar.volume", 165.837483211, 6) == 165837483


def test_bar_volume_capacity_units_never_scales_up_a_sub_unit_volume():
    assert _bar_volume_capacity_units("bar.volume", 0.000000009, 6) == 0


def test_bar_volume_capacity_units_rejects_a_nan_value():
    with pytest.raises(ValueError):
        _bar_volume_capacity_units("bar.volume", float("nan"), 6)


def test_bar_volume_capacity_units_rejects_an_infinite_value():
    with pytest.raises(ValueError):
        _bar_volume_capacity_units("bar.volume", float("inf"), 6)


def test_bar_volume_capacity_units_rejects_a_negative_value():
    with pytest.raises(ValueError):
        _bar_volume_capacity_units("bar.volume", -0.000001, 6)


def test_bar_volume_capacity_units_rejects_overflowing_magnitude():
    with pytest.raises(ValueError):
        _bar_volume_capacity_units("bar.volume", 1e12, 8)


def test_zero_volume_bar_produces_no_fill():
    handler = _handler()
    handler.submit(_instruction(source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=0))
    order = handler.get_order("instr-1")
    assert order.status == OrderStatus.SUBMITTED
    assert order.filled_quantity == 0.0


def test_partial_fill_accumulates_across_bars():
    handler = _handler()
    handler.submit(_instruction(quantity=10.0, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=4))
    order = handler.get_order("instr-1")
    assert order.status == OrderStatus.PARTIALLY_FILLED
    assert order.filled_quantity == pytest.approx(4.0)

    handler.on_bar(_bar(start=T1, end=T2, open_=100, high=101, low=99, close=100.5, volume=100))
    order = handler.get_order("instr-1")
    assert order.status == OrderStatus.FILLED
    assert order.filled_quantity == pytest.approx(10.0)


def test_volume_consumed_fifo_across_orders_in_submission_order():
    handler = _handler()
    handler.submit(_instruction(instruction_id="first", quantity=6.0, source_bar_end=T0))
    handler.submit(_instruction(instruction_id="second", quantity=6.0, source_bar_end=T0))

    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=8))

    first = handler.get_order("first")
    second = handler.get_order("second")
    assert first.status == OrderStatus.FILLED
    assert first.filled_quantity == pytest.approx(6.0)
    assert second.status == OrderStatus.PARTIALLY_FILLED
    assert second.filled_quantity == pytest.approx(2.0)


def test_on_bar_fills_up_to_the_literal_alpaca_btc_hourly_volume_floored_at_symbol_scale():
    handler = _handler(
        ledger=_ledger("10000000000"),
        quantity_scales={"BTC/USD": 8},
        price_scales={"BTC/USD": 2},
    )
    handler.submit(_instruction(symbol="BTC/USD", quantity=165.83748322, source_bar_end=T0))
    handler.on_bar(
        _bar(
            symbol="BTC/USD",
            start=T0,
            end=T1,
            open_=22000.0,
            high=22200.0,
            low=21900.0,
            close=22136.884881415,
            volume=165.837483211,
        )
    )
    order = handler.get_order("instr-1")
    # Capacity floors to 165.83748321 (the ninth digit is dropped, never
    # rounded up) -- one hundred-millionth short of the order's own
    # 165.83748322, so it stays partially filled at exactly the floored
    # capacity.
    assert order.status == OrderStatus.PARTIALLY_FILLED
    assert order.filled_quantity == pytest.approx(165.83748321)


def test_on_bar_volume_capacity_uses_the_bar_symbols_own_scale_not_a_global_one():
    handler = _handler()  # SPY, quantity_scale=6
    handler.submit(_instruction(quantity=165.837483, source_bar_end=T0))
    handler.on_bar(
        _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=165.837483211)
    )
    order = handler.get_order("instr-1")
    assert order.status == OrderStatus.FILLED
    assert order.filled_quantity == pytest.approx(165.837483)


def test_on_bar_never_scales_a_sub_unit_volume_up_to_grant_any_fill():
    handler = _handler()  # SPY, quantity_scale=6
    handler.submit(_instruction(quantity=1.0, source_bar_end=T0))
    handler.on_bar(
        _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=0.0000009)
    )
    order = handler.get_order("instr-1")
    assert order.status == OrderStatus.SUBMITTED
    assert order.filled_quantity == 0.0


def test_fifo_never_exceeds_the_integer_volume_budget_across_orders():
    handler = _handler(quantity_scales={SYMBOL: 2}, price_scales={SYMBOL: 2})
    handler.submit(_instruction(instruction_id="first", quantity=5.0, source_bar_end=T0))
    handler.submit(_instruction(instruction_id="second", quantity=5.0, source_bar_end=T0))

    # 7.129 floors to a 7.12-unit budget at quantity_scale=2 -- FIFO must
    # never allocate more than that exact integer-unit total, regardless
    # of the volume float's own finer precision.
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=7.129))

    first = handler.get_order("first")
    second = handler.get_order("second")
    assert first.status == OrderStatus.FILLED
    assert first.filled_quantity == pytest.approx(5.0)
    assert second.status == OrderStatus.PARTIALLY_FILLED
    assert second.filled_quantity == pytest.approx(2.12)
    assert first.filled_quantity + second.filled_quantity == pytest.approx(7.12)


def test_on_bar_rejects_missing_quantity_scale_evidence_before_any_mutation():
    # SPY itself is never submitted -- submit() now enforces its own
    # symbol-scale evidence requirement (Phase 9 REVISE), so a submitted
    # order can no longer be the source of a missing-SPY-evidence case.
    # QQQ has evidence and fills normally; this proves on_bar's own
    # independent check still runs for the bar's own symbol regardless of
    # whether any order was ever submitted for it.
    handler = _handler(quantity_scales={"QQQ": 6}, price_scales={SYMBOL: 2, "QQQ": 2})
    handler.submit(_instruction(symbol="QQQ", source_bar_end=T0))
    before = _handler_public_snapshot(handler, ("instr-1",))

    bar = _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000)
    with pytest.raises(ValueError):
        handler.on_bar(bar)

    assert _handler_public_snapshot(handler, ("instr-1",)) == before


def test_on_bar_rejects_volume_capacity_overflow_before_any_mutation():
    handler = _handler(quantity_scales={SYMBOL: 8}, price_scales={SYMBOL: 2})
    handler.submit(_instruction(source_bar_end=T0))
    before = _handler_public_snapshot(handler, ("instr-1",))

    bar = _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1e12)
    with pytest.raises(ValueError):
        handler.on_bar(bar)

    assert _handler_public_snapshot(handler, ("instr-1",)) == before


# --- stable, hash-derived fill IDs ---


def test_fill_id_is_stable_and_bound_to_client_id_and_cumulative_quantity():
    def _run() -> str:
        handler = _handler()
        handler.submit(_instruction(source_bar_end=T0))
        handler.on_bar(
            _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000)
        )
        return handler.execution_results[0].fill.fill_id

    assert _run() == _run()


def test_partial_fills_of_the_same_order_get_distinct_fill_ids():
    handler = _handler()
    handler.submit(_instruction(quantity=10.0, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=4))
    handler.on_bar(_bar(start=T1, end=T2, open_=100, high=101, low=99, close=100.5, volume=100))
    fill_ids = [result.fill.fill_id for result in handler.execution_results]
    assert len(fill_ids) == 2
    assert len(set(fill_ids)) == 2


# --- idempotent / conflicting submit retries ---


def test_identical_submit_retry_returns_the_same_order():
    handler = _handler()
    first = handler.submit(_instruction())
    second = handler.submit(_instruction())
    assert first == second
    assert len(handler.list_open_orders()) == 1


def test_conflicting_submit_retry_raises_before_mutation():
    handler = _handler()
    handler.submit(_instruction(quantity=10.0))
    with pytest.raises(ValueError):
        handler.submit(_instruction(quantity=999.0))
    order = handler.get_order("instr-1")
    assert order.quantity == pytest.approx(10.0)


def test_submit_rejects_unsupported_stop_limit_order_type():
    handler = _handler()
    instruction = _instruction(order_type=OrderType.STOP_LIMIT, limit_price=100.0, stop_price=95.0)
    with pytest.raises(ValueError):
        handler.submit(instruction)
    assert handler.list_open_orders() == []


def test_submit_rejects_unsupported_trailing_stop_order_type():
    handler = _handler()
    instruction = _instruction(
        order_type=OrderType.TRAILING_STOP, limit_price=None, stop_price=None
    )
    with pytest.raises(ValueError):
        handler.submit(instruction)
    assert handler.list_open_orders() == []


# --- STOP_LIMIT: pre-mutation shape/side guard (Task 4) ---


def test_submit_rejects_buy_stop_limit_pre_mutation():
    handler = _handler()
    instruction = _instruction(
        order_type=OrderType.STOP_LIMIT, side=OrderSide.BUY, stop_price=100.0, limit_price=99.0
    )
    with pytest.raises(ValueError, match="STOP_LIMIT is only implemented for SELL"):
        handler.submit(instruction)
    assert handler.get_order("instr-1") is None
    assert handler.list_open_orders() == []


def test_submit_rejects_stop_limit_missing_stop_or_limit_price():
    handler = _handler()
    with pytest.raises(Exception, match="limit_price is required"):
        _instruction(
            order_type=OrderType.STOP_LIMIT,
            side=OrderSide.SELL,
            stop_price=100.0,
            limit_price=None,
        )
    assert handler.get_order("instr-1") is None
    assert handler.list_open_orders() == []


def test_reference_price_returns_uniform_price_activated_tuple_for_every_supported_order_type():
    bar = _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100, volume=1000)
    for order_type, side, kwargs in (
        (OrderType.MARKET, OrderSide.BUY, {}),
        (OrderType.LIMIT, OrderSide.BUY, {"limit_price": 100.0}),
        (OrderType.STOP, OrderSide.SELL, {"stop_price": 100.0}),
        (OrderType.STOP_LIMIT, OrderSide.SELL, {"stop_price": 100.0, "limit_price": 99.0}),
    ):
        instruction = _instruction(order_type=order_type, side=side, **kwargs)
        order = _handler().submit(instruction)
        result = _reference_price(order, bar, 2)
        assert isinstance(result, tuple)
        assert len(result) == 2
        assert isinstance(result[1], bool)


# --- Task 8 acquisition evidence: real Alpaca OHLC precision (accepted,
# quantized pessimistically to price_scale only at reference/fill time) ---


def test_reference_price_accepts_the_literal_alpaca_btc_close_and_ceils_it_for_a_buy():
    # Alpaca BTC/USD hourly close, real observed data: nine fractional
    # digits, used here as the bar's own open (a BUY's reference price) --
    # never rejected, and quantized UP (worse for the buyer) to price_scale.
    order = _handler().submit(_instruction(order_type=OrderType.MARKET))
    bar = _bar(
        start=T0,
        end=T1,
        open_=22136.884881415,
        high=22200.0,
        low=22100.0,
        close=22150.0,
        volume=1000.0,
    )
    reference_price, activated = _reference_price(order, bar, 2)
    assert reference_price == Decimal("22136.89")
    assert activated is False


def test_reference_price_accepts_the_literal_alpaca_btc_close_and_floors_it_for_a_sell():
    order = _handler().submit(
        _instruction(
            side=OrderSide.SELL,
            order_type=OrderType.STOP_LIMIT,
            stop_price=22150.0,
            limit_price=22100.0,
        )
    )
    bar = _bar(
        start=T0,
        end=T1,
        open_=22200.0,
        high=22250.0,
        low=22130.0,
        close=22136.884881415,
        volume=1000.0,
    )
    reference_price, activated = _reference_price(order, bar, 2)
    # A SELL may never fill better than the true market -- the real
    # 22136.884881415 close rounds DOWN to price_scale, never up.
    assert reference_price == Decimal("22136.88")
    assert activated is True


def test_stop_limit_activates_same_bar_when_open_below_stop_fills_above_limit():
    handler = _handler()
    instruction = _instruction(
        order_type=OrderType.STOP_LIMIT,
        side=OrderSide.SELL,
        stop_price=100.0,
        limit_price=98.0,
        parent_instruction_id="parent-1",
        source_bar_end=T0,
    )
    handler.submit(_instruction(instruction_id="parent-1", source_bar_end=T0))
    handler.submit(instruction)
    results = handler.on_bar(
        _bar(start=T0, end=T1, open_=99, high=99.5, low=97, close=99, volume=1000)
    )
    child_results = tuple(result for result in results if result.instruction_id == "instr-1")
    assert len(child_results) == 1
    assert child_results[0].fill.price >= 98.0


def test_stop_limit_activates_intrabar_without_fill_then_remains_activated():
    handler = _handler()
    handler.submit(_instruction(instruction_id="parent-1", source_bar_end=T0))
    handler.submit(
        _instruction(
            order_type=OrderType.STOP_LIMIT,
            side=OrderSide.SELL,
            stop_price=100.0,
            limit_price=98.0,
            parent_instruction_id="parent-1",
            source_bar_end=T0,
        )
    )
    results = handler.on_bar(
        _bar(start=T0, end=T1, open_=101, high=101, low=97, close=97, volume=1000)
    )
    assert all(result.instruction_id != "instr-1" for result in results)
    assert handler._stop_limit_activated["instr-1"] is True
    assert (
        handler.on_bar(_bar(start=T1, end=T2, open_=97, high=97.5, low=96, close=96, volume=1000))
        == ()
    )


def test_stop_limit_sell_fill_never_realizes_below_limit_price_after_cost_model():
    handler = _handler(cost_model=_real_cost_model())
    handler.submit(_instruction(instruction_id="parent-1", source_bar_end=T0))
    handler.submit(
        _instruction(
            instruction_id="stop-limit-1",
            parent_instruction_id="parent-1",
            order_type=OrderType.STOP_LIMIT,
            side=OrderSide.SELL,
            stop_price=100.0,
            limit_price=99.9,
            source_bar_end=T0,
        )
    )
    results = handler.on_bar(
        _bar(start=T0, end=T1, open_=99.9, high=99.9, low=99.9, close=99.9, volume=1000)
    )
    assert all(result.instruction_id != "stop-limit-1" for result in results)


def test_stop_limit_activation_state_commits_atomically_with_bar():
    handler = _handler(ledger=_ledger(starting_cash="100"))
    handler.submit(_instruction(instruction_id="parent-1", source_bar_end=T0))
    handler.submit(
        _instruction(
            instruction_id="stop-limit-1",
            parent_instruction_id="parent-1",
            side=OrderSide.SELL,
            order_type=OrderType.STOP_LIMIT,
            stop_price=95.0,
            limit_price=90.0,
            source_bar_end=T0,
        )
    )
    before = dict(handler._stop_limit_activated)
    with pytest.raises(ValueError):
        handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=94, close=94, volume=1000))
    assert handler._stop_limit_activated == before


def test_submit_rejects_impossible_parent_link():
    handler = _handler()
    instruction = _instruction(instruction_id="child-1", parent_instruction_id="nonexistent-parent")
    with pytest.raises(ValueError):
        handler.submit(instruction)
    assert handler.get_order("child-1") is None


def test_submit_rejects_unsafe_model_construct_bypass():
    handler = _handler()
    unsafe = AdmittedOrderInstruction.model_construct(
        instruction_id="bad",
        parent_instruction_id=None,
        strategy_id=STRATEGY,
        symbol=SYMBOL,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        quantity=-5.0,
        limit_price=None,
        stop_price=None,
        source_bar_end=T0,
    )
    with pytest.raises(ValueError):
        handler.submit(unsafe)
    assert handler.get_order("bad") is None


# --- parent-linked (submit()) child: HELD until exact parent fill ---


def test_parent_linked_child_starts_held_and_activates_after_parent_fully_fills():
    handler = _handler()
    handler.submit(
        _instruction(instruction_id="entry", side=OrderSide.BUY, quantity=10.0, source_bar_end=T0)
    )
    handler.submit(
        _instruction(
            instruction_id="stop",
            parent_instruction_id="entry",
            side=OrderSide.SELL,
            order_type=OrderType.STOP,
            stop_price=90.0,
            quantity=10.0,
            source_bar_end=T0,
        )
    )
    assert handler.get_order("stop").status == OrderStatus.HELD

    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))

    assert handler.get_order("entry").status == OrderStatus.FILLED
    assert handler.get_order("stop").status == OrderStatus.SUBMITTED


# --- cancel / cascade / terminal transitions ---


def test_cancel_nonterminal_order_transitions_to_canceled():
    handler = _handler()
    handler.submit(_instruction())
    canceled = handler.cancel("instr-1")
    assert canceled.status == OrderStatus.CANCELED


def test_cancel_unknown_order_raises():
    handler = _handler()
    with pytest.raises(ValueError):
        handler.cancel("nonexistent")


def test_cancel_terminal_order_raises():
    handler = _handler()
    handler.submit(_instruction())
    handler.cancel("instr-1")
    with pytest.raises(ValueError):
        handler.cancel("instr-1")


def test_cancel_parent_cascades_to_held_child():
    handler = _handler()
    handler.submit(_instruction(instruction_id="entry", quantity=10.0))
    handler.submit(
        _instruction(
            instruction_id="stop",
            parent_instruction_id="entry",
            side=OrderSide.SELL,
            order_type=OrderType.STOP,
            stop_price=90.0,
            quantity=10.0,
        )
    )
    handler.cancel("entry")
    assert handler.get_order("stop").status == OrderStatus.CANCELED


def test_cancel_partially_filled_parent_still_cascades_to_held_child():
    handler = _handler()
    handler.submit(_instruction(instruction_id="entry", quantity=10.0, source_bar_end=T0))
    handler.submit(
        _instruction(
            instruction_id="stop",
            parent_instruction_id="entry",
            side=OrderSide.SELL,
            order_type=OrderType.STOP,
            stop_price=90.0,
            quantity=10.0,
            source_bar_end=T0,
        )
    )
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=4))
    assert handler.get_order("entry").status == OrderStatus.PARTIALLY_FILLED
    assert handler.get_order("stop").status == OrderStatus.HELD

    handler.cancel("entry")
    assert handler.get_order("stop").status == OrderStatus.CANCELED


# --- Task 5C: replace_protection atomic protective-stop replacement ---


def _open_protective_stop(
    handler: SimulatedExecutionHandler,
    *,
    parent_id: str = "entry",
    quantity: float = 10.0,
    stop_price: float = 90.0,
) -> str:
    """Open a long position with a parent-linked protective SELL STOP
    child, then fully fill the parent so the child activates to a live
    SUBMITTED order -- the only state replace_protection may confirm a
    replacement against."""
    result = handler.submit_oto(
        client_order_id=parent_id,
        symbol=SYMBOL,
        quantity=quantity,
        limit_price=100.0,
        time_in_force="day",
        stop_price=stop_price,
        child_order_type="stop",
        child_limit_price=None,
    )
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))
    child_id = result.child.child_client_order_id
    assert handler.get_order(child_id).status == OrderStatus.SUBMITTED
    return child_id


def _replacement_instruction(**overrides) -> AdmittedOrderInstruction:
    defaults = dict(
        instruction_id="exit-1",
        parent_instruction_id=None,
        strategy_id=STRATEGY,
        symbol=SYMBOL,
        side=OrderSide.SELL,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        quantity=10.0,
        limit_price=None,
        stop_price=None,
        source_bar_end=T1,
    )
    defaults.update(overrides)
    return AdmittedOrderInstruction(**defaults)


def test_replace_protection_confirms_atomic_replacement_of_live_protective_stop():
    handler = _handler()
    target_id = _open_protective_stop(handler)

    result = handler.replace_protection(
        target_client_order_id=target_id, replacement=_replacement_instruction()
    )

    assert result.outcome is ReplacementOutcome.CONFIRMED
    assert result.target_order.status == OrderStatus.CANCELED
    assert result.replacement_order.status == OrderStatus.SUBMITTED
    assert handler.get_order(target_id).status == OrderStatus.CANCELED
    assert handler.get_order("exit-1").status == OrderStatus.SUBMITTED
    assert result.reconciliation_evidence.target_status == OrderStatus.CANCELED
    assert result.reconciliation_evidence.replacement_status == OrderStatus.SUBMITTED


def test_replace_protection_accepts_activated_stop_limit_child_and_preserves_gtc_exit():
    handler = _handler()
    submitted = handler.submit_oto(
        client_order_id="entry-stop-limit",
        symbol=SYMBOL,
        quantity=10.0,
        limit_price=100.0,
        time_in_force="gtc",
        stop_price=90.0,
        child_order_type="stop_limit",
        child_limit_price=89.0,
    )
    child_id = submitted.child.child_client_order_id
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100, volume=1000))
    result = handler.replace_protection(
        target_client_order_id=child_id,
        replacement=_replacement_instruction(
            instruction_id="exit-stop-limit",
            time_in_force=TimeInForce.GTC,
        ),
    )
    assert result.outcome is ReplacementOutcome.CONFIRMED
    assert result.replacement_order.time_in_force is TimeInForce.GTC
    assert handler.get_order(child_id).status == OrderStatus.CANCELED
    assert handler.get_order("exit-stop-limit").status == OrderStatus.SUBMITTED


def test_replace_protection_exact_replay_returns_already_confirmed_state_without_further_mutation():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    replacement = _replacement_instruction()
    first = handler.replace_protection(target_client_order_id=target_id, replacement=replacement)
    before = _handler_public_snapshot(handler, (target_id, "exit-1"))
    indexes_before = (
        tuple(handler._submission_order),
        tuple((key, tuple(value)) for key, value in handler._orders_by_symbol.items()),
        tuple((key, tuple(value)) for key, value in handler._children_by_parent.items()),
    )

    second = handler.replace_protection(target_client_order_id=target_id, replacement=replacement)

    assert second.outcome is ReplacementOutcome.CONFIRMED
    assert second.target_order == first.target_order
    assert second.replacement_order == first.replacement_order
    assert _handler_public_snapshot(handler, (target_id, "exit-1")) == before
    assert (
        tuple(handler._submission_order),
        tuple((key, tuple(value)) for key, value in handler._orders_by_symbol.items()),
        tuple((key, tuple(value)) for key, value in handler._children_by_parent.items()),
    ) == indexes_before


def test_replace_protection_reports_filled_instead_when_target_already_filled():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    handler.on_bar(_bar(start=T1, end=T2, open_=89, high=90, low=88, close=88.5, volume=1000))
    assert handler.get_order(target_id).status == OrderStatus.FILLED

    result = handler.replace_protection(
        target_client_order_id=target_id, replacement=_replacement_instruction()
    )

    assert result.outcome is ReplacementOutcome.FILLED_INSTEAD
    assert result.replacement_order is None
    assert handler.get_order("exit-1") is None


def test_replace_protection_validates_replacement_before_filled_instead_outcome():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    handler.on_bar(_bar(start=T1, end=T2, open_=89, high=90, low=88, close=88.5, volume=1000))

    with pytest.raises(ValueError, match="SELL"):
        handler.replace_protection(
            target_client_order_id=target_id,
            replacement=_replacement_instruction(side=OrderSide.BUY),
        )

    assert handler.get_order("exit-1") is None


def test_replace_protection_rejected_no_change_when_target_not_yet_live():
    handler = _handler()
    result = handler.submit_oto(
        client_order_id="entry",
        symbol=SYMBOL,
        quantity=10.0,
        limit_price=100.0,
        time_in_force="day",
        stop_price=90.0,
        child_order_type="stop",
        child_limit_price=None,
    )
    target_id = result.child.child_client_order_id
    assert handler.get_order(target_id).status == OrderStatus.HELD

    result = handler.replace_protection(
        target_client_order_id=target_id, replacement=_replacement_instruction()
    )

    assert result.outcome is ReplacementOutcome.REJECTED_NO_CHANGE
    assert handler.get_order(target_id).status == OrderStatus.HELD
    assert handler.get_order("exit-1") is None


def test_replace_protection_reports_ambiguous_on_conflicting_replacement_identity():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    handler.submit(_instruction(instruction_id="exit-1", quantity=1.0, source_bar_end=T1))

    result = handler.replace_protection(
        target_client_order_id=target_id, replacement=_replacement_instruction()
    )

    assert result.outcome is ReplacementOutcome.AMBIGUOUS
    assert result.replacement_order == handler.get_order("exit-1")
    assert result.reconciliation_evidence.replacement_status == OrderStatus.SUBMITTED
    assert handler.get_order(target_id).status == OrderStatus.SUBMITTED


def test_replace_protection_rejects_unknown_target():
    handler = _handler()
    with pytest.raises(ValueError):
        handler.replace_protection(
            target_client_order_id="nonexistent", replacement=_replacement_instruction()
        )
    assert handler.get_order("exit-1") is None


def test_replace_protection_rejects_target_not_owned_by_this_handler():
    handler = _handler()
    handler.submit(_instruction(instruction_id="plain-order", quantity=10.0, source_bar_end=T0))
    before = _handler_public_snapshot(handler, ("plain-order",))

    with pytest.raises(ValueError):
        handler.replace_protection(
            target_client_order_id="plain-order", replacement=_replacement_instruction()
        )
    assert _handler_public_snapshot(handler, ("plain-order",)) == before
    assert handler.get_order("exit-1") is None


def test_replace_protection_rejects_ordinary_parent_linked_stop_without_oto_record():
    handler = _handler()
    handler.submit(_instruction(instruction_id="entry", quantity=10.0, source_bar_end=T0))
    handler.submit(
        _instruction(
            instruction_id="ordinary-stop",
            parent_instruction_id="entry",
            side=OrderSide.SELL,
            order_type=OrderType.STOP,
            stop_price=90.0,
            quantity=10.0,
            source_bar_end=T0,
        )
    )
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))
    before = _handler_public_snapshot(handler, ("entry", "ordinary-stop"))

    with pytest.raises(ValueError, match="OTO"):
        handler.replace_protection(
            target_client_order_id="ordinary-stop", replacement=_replacement_instruction()
        )

    assert _handler_public_snapshot(handler, ("entry", "ordinary-stop")) == before
    assert handler.get_order("exit-1") is None


@pytest.mark.parametrize(
    ("field", "value"),
    (("symbol", "QQQ"), ("side", OrderSide.BUY), ("order_type", OrderType.LIMIT)),
)
def test_replace_protection_rejects_corrupt_oto_child_identity(field, value):
    handler = _handler()
    target_id = _open_protective_stop(handler)
    handler._orders[target_id] = handler._orders[target_id].model_copy(update={field: value})
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError, match="OTO"):
        handler.replace_protection(
            target_client_order_id=target_id, replacement=_replacement_instruction()
        )

    assert _handler_public_snapshot(handler, (target_id,)) == before
    assert handler.get_order("exit-1") is None


def test_replace_protection_same_shape_existing_identity_is_ambiguous_without_index_duplication():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    replacement = _replacement_instruction()
    handler.submit(replacement)
    before = (
        _handler_public_snapshot(handler, (target_id, "exit-1")),
        tuple(handler._submission_order),
        tuple((key, tuple(value)) for key, value in handler._orders_by_symbol.items()),
    )

    result = handler.replace_protection(target_client_order_id=target_id, replacement=replacement)

    assert result.outcome is ReplacementOutcome.AMBIGUOUS
    assert result.replacement_order == handler.get_order("exit-1")
    assert handler.get_order(target_id).status is OrderStatus.SUBMITTED
    assert (
        _handler_public_snapshot(handler, (target_id, "exit-1")),
        tuple(handler._submission_order),
        tuple((key, tuple(value)) for key, value in handler._orders_by_symbol.items()),
    ) == before


def test_replace_protection_corrupt_confirmed_replay_is_ambiguous_not_false_confirmation():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    replacement = _replacement_instruction()
    handler.replace_protection(target_client_order_id=target_id, replacement=replacement)
    handler._orders["exit-1"] = handler._orders["exit-1"].model_copy(update={"side": OrderSide.BUY})
    before = _handler_public_snapshot(handler, (target_id, "exit-1"))

    result = handler.replace_protection(target_client_order_id=target_id, replacement=replacement)

    assert result.outcome is ReplacementOutcome.AMBIGUOUS
    assert result.replacement_order.side is OrderSide.BUY
    assert _handler_public_snapshot(handler, (target_id, "exit-1")) == before


def test_replace_protection_replay_fails_closed_when_internal_index_is_corrupt():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    replacement = _replacement_instruction()
    handler.replace_protection(target_client_order_id=target_id, replacement=replacement)
    handler._submission_order.remove("exit-1")
    before = _handler_public_snapshot(handler, (target_id, "exit-1"))

    with pytest.raises(ValueError, match="index"):
        handler.replace_protection(target_client_order_id=target_id, replacement=replacement)

    assert _handler_public_snapshot(handler, (target_id, "exit-1")) == before


@pytest.mark.parametrize("missing_store", ("weighted", "commission"))
def test_replace_protection_replay_fails_closed_when_fill_bookkeeping_is_missing(
    missing_store,
):
    handler = _handler()
    target_id = _open_protective_stop(handler)
    replacement = _replacement_instruction()
    handler.replace_protection(target_client_order_id=target_id, replacement=replacement)
    store = (
        handler._weighted_price_numerator_units
        if missing_store == "weighted"
        else handler._cumulative_commission_decimal
    )
    del store["exit-1"]
    before = _handler_public_snapshot(handler, (target_id, "exit-1"))

    with pytest.raises(ValueError, match="index"):
        handler.replace_protection(target_client_order_id=target_id, replacement=replacement)

    assert _handler_public_snapshot(handler, (target_id, "exit-1")) == before


def test_replace_protection_rejects_oto_child_in_wrong_symbol_bucket():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    handler._orders_by_symbol[SYMBOL].remove(target_id)
    handler._orders_by_symbol["QQQ"] = [target_id]
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError, match="OTO"):
        handler.replace_protection(
            target_client_order_id=target_id, replacement=_replacement_instruction()
        )

    assert _handler_public_snapshot(handler, (target_id,)) == before


def test_replace_protection_rejects_oto_child_linked_under_second_parent():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    handler._children_by_parent["unrelated-parent"] = [target_id]
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError, match="OTO"):
        handler.replace_protection(
            target_client_order_id=target_id, replacement=_replacement_instruction()
        )

    assert _handler_public_snapshot(handler, (target_id,)) == before


@pytest.mark.parametrize("when", ("before_confirmation", "before_replay"))
def test_replace_protection_rejects_replacement_linked_as_another_parent_child(when):
    handler = _handler()
    target_id = _open_protective_stop(handler)
    replacement = _replacement_instruction()
    if when == "before_replay":
        handler.replace_protection(target_client_order_id=target_id, replacement=replacement)
    handler._children_by_parent["unrelated-parent"] = ["exit-1"]
    before = _handler_public_snapshot(handler, (target_id, "exit-1"))

    with pytest.raises(ValueError, match="identity|index"):
        handler.replace_protection(target_client_order_id=target_id, replacement=replacement)

    assert _handler_public_snapshot(handler, (target_id, "exit-1")) == before


@pytest.mark.parametrize(
    ("store_name", "lookalike"),
    (
        ("_order_quantity_decimal", 10),
        ("_filled_quantity_decimal", 0),
        ("_weighted_price_numerator_units", False),
        ("_cumulative_commission_decimal", 0),
    ),
)
def test_replace_protection_replay_rejects_fill_bookkeeping_type_lookalikes(store_name, lookalike):
    handler = _handler()
    target_id = _open_protective_stop(handler)
    replacement = _replacement_instruction()
    handler.replace_protection(target_client_order_id=target_id, replacement=replacement)
    getattr(handler, store_name)["exit-1"] = lookalike
    before = _handler_public_snapshot(handler, (target_id, "exit-1"))

    with pytest.raises(ValueError, match="index"):
        handler.replace_protection(target_client_order_id=target_id, replacement=replacement)

    assert _handler_public_snapshot(handler, (target_id, "exit-1")) == before


@pytest.mark.parametrize(
    ("store_name", "hostile_value"),
    (
        ("_filled_quantity_decimal", Decimal("5")),
        ("_filled_quantity_decimal", 0),
        ("_weighted_price_numerator_units", False),
        ("_weighted_price_numerator_units", 1),
        ("_cumulative_commission_decimal", 0),
        ("_cumulative_commission_decimal", Decimal("1")),
        ("_filled_quantity_decimal", None),
    ),
)
def test_replace_protection_rejects_contradictory_target_fill_bookkeeping(
    store_name, hostile_value
):
    handler = _handler()
    target_id = _open_protective_stop(handler)
    store = getattr(handler, store_name)
    if hostile_value is None:
        del store[target_id]
    else:
        store[target_id] = hostile_value
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError, match="OTO|bookkeeping"):
        handler.replace_protection(
            target_client_order_id=target_id, replacement=_replacement_instruction()
        )

    assert _handler_public_snapshot(handler, (target_id,)) == before
    assert handler.get_order("exit-1") is None


def test_replace_protection_rejects_contradictory_oto_parent_fill_bookkeeping():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    handler._filled_quantity_decimal["entry"] = Decimal(0)
    before = _handler_public_snapshot(handler, ("entry", target_id))

    with pytest.raises(ValueError, match="bookkeeping"):
        handler.replace_protection(
            target_client_order_id=target_id, replacement=_replacement_instruction()
        )

    assert _handler_public_snapshot(handler, ("entry", target_id)) == before
    assert handler.get_order("exit-1") is None


@pytest.mark.parametrize(
    "hostile_status",
    (
        OrderStatus.CANCELED,
        OrderStatus.EXPIRED,
        OrderStatus.REJECTED,
        OrderStatus.PENDING_SUBMIT,
    ),
)
def test_replace_protection_rejects_fully_filled_parent_relabel(hostile_status):
    handler = _handler()
    target_id = _open_protective_stop(handler)
    handler._orders["entry"] = handler._orders["entry"].model_copy(
        update={"status": hostile_status}
    )
    before = _handler_public_snapshot(handler, ("entry", target_id))

    with pytest.raises(ValueError, match="lifecycle|fill evidence"):
        handler.replace_protection(
            target_client_order_id=target_id, replacement=_replacement_instruction()
        )

    assert _handler_public_snapshot(handler, ("entry", target_id)) == before


def test_replace_protection_rejects_non_datetime_oto_source_evidence():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    hostile_time = "1970-01-01T00:00:00Z"
    handler._source_end_by_client_id["entry"] = hostile_time
    handler._orders["entry"] = handler._orders["entry"].model_copy(
        update={"submitted_at": hostile_time}
    )
    before = _handler_public_snapshot(handler, ("entry", target_id))

    with pytest.raises(ValueError, match="source|storage"):
        handler.replace_protection(
            target_client_order_id=target_id, replacement=_replacement_instruction()
        )

    assert _handler_public_snapshot(handler, ("entry", target_id)) == before


@pytest.mark.parametrize(
    "hostile_submitted_at",
    (
        T2,
        datetime(2026, 6, 15, 14, 30),
    ),
)
def test_replace_protection_rejects_target_timestamp_before_atomic_commit(
    hostile_submitted_at,
):
    handler = _handler()
    target_id = _open_protective_stop(handler)
    handler._orders[target_id] = handler._orders[target_id].model_copy(
        update={"submitted_at": hostile_submitted_at}
    )
    handler._source_end_by_client_id[target_id] = hostile_submitted_at
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError, match="source|timestamp|submitted_at|storage"):
        handler.replace_protection(
            target_client_order_id=target_id, replacement=_replacement_instruction()
        )

    assert _handler_public_snapshot(handler, (target_id,)) == before
    assert handler.get_order("exit-1") is None


def test_replace_protection_rejects_live_child_without_filled_oto_parent():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    handler._orders["entry"] = handler._orders["entry"].model_copy(
        update={
            "status": OrderStatus.SUBMITTED,
            "filled_quantity": 0.0,
            "filled_avg_price": None,
        }
    )
    handler._filled_quantity_decimal["entry"] = Decimal(0)
    handler._weighted_price_numerator_units["entry"] = 0
    handler._cumulative_commission_decimal["entry"] = Decimal(0)
    before = _handler_public_snapshot(handler, ("entry", target_id))

    with pytest.raises(ValueError, match="parent|activation"):
        handler.replace_protection(
            target_client_order_id=target_id, replacement=_replacement_instruction()
        )

    assert _handler_public_snapshot(handler, ("entry", target_id)) == before
    assert handler.get_order("exit-1") is None


def test_replace_protection_replay_rejects_parent_lifecycle_drift():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    replacement = _replacement_instruction()
    handler.replace_protection(target_client_order_id=target_id, replacement=replacement)
    handler._orders["entry"] = handler._orders["entry"].model_copy(
        update={
            "status": OrderStatus.SUBMITTED,
            "filled_quantity": 0.0,
            "filled_avg_price": None,
        }
    )
    handler._filled_quantity_decimal["entry"] = Decimal(0)
    handler._weighted_price_numerator_units["entry"] = 0
    handler._cumulative_commission_decimal["entry"] = Decimal(0)
    before = _handler_public_snapshot(handler, ("entry", target_id, "exit-1"))

    with pytest.raises(ValueError, match="parent"):
        handler.replace_protection(target_client_order_id=target_id, replacement=replacement)

    assert _handler_public_snapshot(handler, ("entry", target_id, "exit-1")) == before


def test_replace_protection_observed_existing_order_wins_over_filled_instead_classification():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    handler.on_bar(_bar(start=T1, end=T2, open_=89, high=90, low=88, close=88.5, volume=1000))
    handler.submit(_instruction(instruction_id="exit-1", quantity=1.0, source_bar_end=T2))

    result = handler.replace_protection(
        target_client_order_id=target_id, replacement=_replacement_instruction()
    )

    assert result.outcome is ReplacementOutcome.AMBIGUOUS
    assert result.target_order.status is OrderStatus.FILLED
    assert result.replacement_order == handler.get_order("exit-1")
    assert result.reconciliation_evidence.replacement_client_order_id == "exit-1"


def test_replace_protection_rejects_malformed_constructed_instruction_before_outcome():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    malformed = _replacement_instruction().model_copy(update={"quantity": float("nan")})
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError):
        handler.replace_protection(target_client_order_id=target_id, replacement=malformed)

    assert _handler_public_snapshot(handler, (target_id,)) == before
    assert handler.get_order("exit-1") is None


def test_replace_protection_rejects_replacement_with_wrong_side():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError):
        handler.replace_protection(
            target_client_order_id=target_id,
            replacement=_replacement_instruction(side=OrderSide.BUY),
        )
    assert _handler_public_snapshot(handler, (target_id,)) == before
    assert handler.get_order("exit-1") is None


def test_replace_protection_rejects_replacement_with_wrong_order_type():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError):
        handler.replace_protection(
            target_client_order_id=target_id,
            replacement=_replacement_instruction(order_type=OrderType.LIMIT, limit_price=95.0),
        )
    assert _handler_public_snapshot(handler, (target_id,)) == before
    assert handler.get_order("exit-1") is None


def test_replace_protection_rejects_replacement_with_mismatched_symbol():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError):
        handler.replace_protection(
            target_client_order_id=target_id, replacement=_replacement_instruction(symbol="QQQ")
        )
    assert _handler_public_snapshot(handler, (target_id,)) == before
    assert handler.get_order("exit-1") is None


def test_replace_protection_rejects_replacement_with_mismatched_strategy_id():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError):
        handler.replace_protection(
            target_client_order_id=target_id,
            replacement=_replacement_instruction(strategy_id="strat-other"),
        )
    assert _handler_public_snapshot(handler, (target_id,)) == before
    assert handler.get_order("exit-1") is None


def test_replace_protection_rejects_replacement_with_mismatched_quantity():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError):
        handler.replace_protection(
            target_client_order_id=target_id, replacement=_replacement_instruction(quantity=5.0)
        )
    assert _handler_public_snapshot(handler, (target_id,)) == before
    assert handler.get_order("exit-1") is None


def test_replace_protection_rejects_replacement_with_mismatched_time_in_force():
    handler = _handler()
    target_id = _open_protective_stop(handler)
    before = _handler_public_snapshot(handler, (target_id,))

    with pytest.raises(ValueError, match="time_in_force"):
        handler.replace_protection(
            target_client_order_id=target_id,
            replacement=_replacement_instruction(time_in_force=TimeInForce.GTC),
        )
    assert _handler_public_snapshot(handler, (target_id,)) == before
    assert handler.get_order("exit-1") is None


# --- Codex Ultra follow-up: replace_protection's own OTO fill-bookkeeping
# verifier (_validated_execution_bookkeeping) must never compare a target's
# stored *raw* (uncapped, unquantized) cumulative commission against
# CompositeCostModel.commission(filled, avg_price) -- that recomputation is
# minimum-applied, CEIL-quantized to MAX_SUPPORTED_SCALE, and driven by a
# lossy floored *average* fill price, so it can diverge from the exact raw
# accumulator whenever the order's minimum floor binds, the raw total
# carries digits past the eighth decimal place, or the order filled at more
# than one price -- rejecting a perfectly legitimate protective replacement.
# ---


def _stop_replacement_cost_model(
    *,
    per_order: str = "2.00",
    per_unit: str = "0.01",
    minimum: str = "1.00",
    bps: str = "36.9876",
) -> CompositeCostModel:
    return CompositeCostModel(
        cost_models=(),
        commission_schedule=CommissionSchedule(
            per_order=Decimal(per_order),
            per_unit=Decimal(per_unit),
            minimum=Decimal(minimum),
            commission_bps=Decimal(bps),
        ),
    )


def _open_protective_stop_with_multi_price_parent_fills(
    handler: SimulatedExecutionHandler,
    prices_and_quantities: list[tuple[float, float]],
    *,
    parent_id: str = "entry",
    stop_price: float = 90.0,
) -> str:
    """Open a long position whose *parent* BUY LIMIT order itself fills
    across more than one bar at more than one price before its protective
    SELL STOP child activates. `replace_protection` validates the OTO
    parent's own fill bookkeeping on every call
    (`_validated_execution_bookkeeping(parent_id, parent)`), independent of
    the child target's own fill state -- so a parent that filled at more
    than one price exercises the same commission-evidence check a
    partially-filled child would, without landing on the
    replaceable-only-while-untouched child restriction (`target.status is
    not SUBMITTED` -> `REJECTED_NO_CHANGE`)."""
    quantity = sum(qty for _price, qty in prices_and_quantities)
    result = handler.submit_oto(
        client_order_id=parent_id,
        symbol=SYMBOL,
        quantity=quantity,
        limit_price=100.0,
        time_in_force="day",
        stop_price=stop_price,
        child_order_type="stop",
        child_limit_price=None,
    )
    start = T0
    for price, qty in prices_and_quantities:
        end = start + ONE_MIN.nominal_duration
        handler.on_bar(
            _bar(
                start=start,
                end=end,
                open_=price,
                high=price + 1,
                low=price - 1,
                close=price,
                volume=qty,
            )
        )
        start = end
    assert handler.get_order(parent_id).status == OrderStatus.FILLED
    child_id = result.child.child_client_order_id
    assert handler.get_order(child_id).status == OrderStatus.SUBMITTED
    return child_id


def test_replace_protection_confirms_when_oto_parent_filled_at_rising_prices():
    handler = _handler(cost_model=_stop_replacement_cost_model())
    target_id = _open_protective_stop_with_multi_price_parent_fills(
        handler, [(79.42, 4.0), (83.17, 6.0)]
    )

    result = handler.replace_protection(
        target_client_order_id=target_id,
        replacement=_replacement_instruction(source_bar_end=T2),
    )

    assert result.outcome is ReplacementOutcome.CONFIRMED
    assert handler.get_order(target_id).status == OrderStatus.CANCELED
    assert handler.get_order("exit-1").status == OrderStatus.SUBMITTED


def test_replace_protection_confirms_when_oto_parent_filled_at_falling_prices():
    handler = _handler(cost_model=_stop_replacement_cost_model())
    target_id = _open_protective_stop_with_multi_price_parent_fills(
        handler, [(83.17, 6.0), (79.42, 4.0)]
    )

    result = handler.replace_protection(
        target_client_order_id=target_id,
        replacement=_replacement_instruction(source_bar_end=T2),
    )

    assert result.outcome is ReplacementOutcome.CONFIRMED
    assert handler.get_order(target_id).status == OrderStatus.CANCELED
    assert handler.get_order("exit-1").status == OrderStatus.SUBMITTED


def test_replace_protection_confirms_when_final_raw_commission_stays_below_the_minimum_floor():
    cost_model = _stop_replacement_cost_model(minimum="50.00")
    handler = _handler(cost_model=cost_model)
    # A single small fill whose exact raw commission never approaches the
    # 50.00 minimum -- CompositeCostModel.commission would floor its own
    # recomputation up to the minimum, but the stored raw accumulator must
    # never be compared against that floored value.
    target_id = _open_protective_stop(handler, quantity=1.0)

    result = handler.replace_protection(
        target_client_order_id=target_id, replacement=_replacement_instruction(quantity=1.0)
    )

    assert result.outcome is ReplacementOutcome.CONFIRMED
    assert handler.get_order(target_id).status == OrderStatus.CANCELED
    assert handler.get_order("exit-1").status == OrderStatus.SUBMITTED


def test_replace_protection_confirms_when_raw_commission_crosses_above_the_minimum_floor():
    cost_model = _stop_replacement_cost_model(
        per_order="0", per_unit="0", minimum="5.00", bps="100.0001"
    )
    handler = _handler(cost_model=cost_model)
    # The first fill's own raw commission alone sits just below the 5.00
    # minimum; only the second (different-priced) fill's contribution
    # pushes the parent order's cumulative raw commission above it -- and
    # that second price also makes the reconstructed average price lossy,
    # so a recomputation from it disagrees with the exact raw accumulator.
    target_id = _open_protective_stop_with_multi_price_parent_fills(
        handler, [(83.13, 6.0), (79.87, 4.0)]
    )

    result = handler.replace_protection(
        target_client_order_id=target_id,
        replacement=_replacement_instruction(source_bar_end=T2),
    )

    assert result.outcome is ReplacementOutcome.CONFIRMED
    assert handler.get_order(target_id).status == OrderStatus.CANCELED
    assert handler.get_order("exit-1").status == OrderStatus.SUBMITTED


def test_replace_protection_confirms_with_sub_eight_place_commission_residue():
    # commission_bps itself carries fractional basis points, so this single
    # fill's raw bps component (831.70 * 36.9876 / 10_000) does not
    # terminate at MAX_SUPPORTED_SCALE (8) places -- CompositeCostModel.
    # commission would CEIL-quantize its own recomputation there, but the
    # stored raw accumulator must stay exact and never be compared against
    # that rounded value.
    cost_model = _stop_replacement_cost_model(bps="36.9876")
    handler = _handler(cost_model=cost_model)
    target_id = _open_protective_stop(handler)
    handler.on_bar(_bar(start=T1, end=T2, open_=83.17, high=91, low=80, close=83.0, volume=10.0))
    assert handler.get_order(target_id).status == OrderStatus.FILLED

    result = handler.replace_protection(
        target_client_order_id=target_id, replacement=_replacement_instruction()
    )

    assert result.outcome is ReplacementOutcome.FILLED_INSTEAD
    assert handler.get_order("exit-1") is None


def test_replace_protection_replay_is_idempotent_when_oto_parent_filled_at_multiple_prices():
    handler = _handler(cost_model=_stop_replacement_cost_model())
    target_id = _open_protective_stop_with_multi_price_parent_fills(
        handler, [(79.42, 4.0), (83.17, 6.0)]
    )
    replacement = _replacement_instruction(source_bar_end=T2)

    first = handler.replace_protection(target_client_order_id=target_id, replacement=replacement)
    before = _handler_public_snapshot(handler, (target_id, "exit-1"))

    second = handler.replace_protection(target_client_order_id=target_id, replacement=replacement)

    assert second.outcome is ReplacementOutcome.CONFIRMED
    assert second.target_order == first.target_order
    assert second.replacement_order == first.replacement_order
    assert _handler_public_snapshot(handler, (target_id, "exit-1")) == before


# --- exactly-once portfolio accounting / cost application ---


def test_fill_applies_to_ledger_exactly_once():
    ledger = _ledger()
    handler = _handler(ledger=ledger)
    handler.submit(_instruction(source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))
    assert len(ledger.applied_fill_ids) == 1
    positions = ledger.positions()
    assert len(positions) == 1
    assert positions[0].quantity == pytest.approx(10.0)


def test_replaying_the_identical_bar_never_duplicates_fills_or_lots():
    ledger = _ledger()
    handler = _handler(ledger=ledger)
    handler.submit(_instruction(source_bar_end=T0))
    bar = _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000)
    handler.on_bar(bar)
    handler.on_bar(bar)  # identical replay -- idempotent no-op

    assert len(ledger.applied_fill_ids) == 1
    assert len(handler.execution_results) == 1
    assert len(handler.equity_curve) == 1


def test_on_bar_rejects_a_conflicting_replay_for_the_same_symbol_end():
    handler = _handler()
    handler.submit(_instruction(source_bar_end=T0))
    bar = _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000)
    handler.on_bar(bar)
    conflicting = _bar(start=T0, end=T1, open_=200, high=201, low=199, close=200.5, volume=1000)
    with pytest.raises(ValueError):
        handler.on_bar(conflicting)


def test_cost_model_pessimistically_adjusts_execution_price_and_commission():
    """`SimulatedExecutionHandler` re-quantizes `CompositeCostModel.
    execution_price`'s own MAX_SUPPORTED_SCALE(8)-exact result down to this
    symbol's own (coarser) admission-layer `price_scale`, in the identical
    pessimistic direction (CEIL for a BUY) -- required so a real fill can
    ever satisfy `ExecutionLifecycleStore.ingest_execution_batch`'s own
    price_scale-exactness contract (Task 9 remediation); `expected_price`
    is derived through that identical two-step process, never the
    cost model's own unquantized-to-price_scale answer."""
    cost_model = _real_cost_model()
    handler = _handler(cost_model=cost_model)
    handler.submit(_instruction(order_type=OrderType.MARKET, quantity=10.0, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))

    raw_expected_price = cost_model.execution_price(OrderSide.BUY, Decimal("100"))
    expected_price = from_scaled_int(
        to_scaled_int(raw_expected_price, 2, RoundingDirection.CEIL), 2
    )
    expected_commission = cost_model.commission(Decimal("10"), expected_price)
    result = handler.execution_results[0]
    assert Decimal(str(result.fill.price)) == expected_price
    assert result.commission == expected_commission
    assert expected_price > Decimal("100")  # a BUY execution price only ever moves up


def test_failed_fill_atomically_leaves_no_order_or_ledger_mutation():
    ledger = _ledger(starting_cash="100")  # far too little cash for the order below
    handler = _handler(ledger=ledger)
    handler.submit(_instruction(order_type=OrderType.MARKET, quantity=10.0, source_bar_end=T0))

    with pytest.raises(ValueError):
        handler.on_bar(
            _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000)
        )

    order = handler.get_order("instr-1")
    assert order.status == OrderStatus.SUBMITTED
    assert order.filled_quantity == 0.0
    assert ledger.applied_fill_ids == ()
    assert handler.execution_results == ()


# --- coherent double-read broker evidence ---


def test_get_account_positions_and_open_orders_are_stable_across_repeated_reads():
    handler = _handler()
    handler.submit(_instruction(source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))

    assert handler.get_account() == handler.get_account()
    assert handler.get_positions() == handler.get_positions()
    assert handler.list_open_orders() == handler.list_open_orders()


def test_list_open_orders_excludes_terminal_orders_in_stable_submission_order():
    handler = _handler()
    handler.submit(_instruction(instruction_id="a"))
    handler.submit(_instruction(instruction_id="b"))
    handler.cancel("a")
    open_orders = handler.list_open_orders()
    assert [order.client_order_id for order in open_orders] == ["b"]


# --- OTO submission: evidence, scales, identities, activation, recovery ---


def test_submit_oto_creates_deterministic_limit_parent_and_held_stop_child():
    handler = _handler()
    result = handler.submit_oto(
        client_order_id="parent-1",
        symbol=SYMBOL,
        quantity=10.0,
        limit_price=100.0,
        time_in_force="day",
        stop_price=95.0,
        child_order_type="stop",
        child_limit_price=None,
    )
    parent = handler.get_order("parent-1")
    assert parent.status == OrderStatus.SUBMITTED
    assert parent.order_type == OrderType.LIMIT

    child = handler.get_order(result.child.child_client_order_id)
    assert child is not None
    assert child.status == OrderStatus.HELD
    assert child.order_type == OrderType.STOP


def test_submit_oto_reconstructs_child_evidence_at_injected_scales():
    handler = _handler(quantity_scales={SYMBOL: 6}, price_scales={SYMBOL: 2})
    result = handler.submit_oto(
        client_order_id="parent-1",
        symbol=SYMBOL,
        quantity=10.0,
        limit_price=100.0,
        time_in_force="day",
        stop_price=95.0,
        child_order_type="stop",
        child_limit_price=None,
    )
    assert result.child.quantity == 10_000_000
    assert result.child.quantity_scale == 6
    assert result.child.stop_price == 9500
    assert result.child.price_scale == 2
    assert result.child.status == "held"
    assert result.child.order_type == "stop"


def test_submit_oto_stop_limit_preserves_child_shape_and_exact_replay():
    handler = _handler()
    kwargs = dict(
        client_order_id="parent-stop-limit",
        symbol=SYMBOL,
        quantity=10.0,
        limit_price=100.0,
        time_in_force="gtc",
        stop_price=95.0,
        child_order_type="stop_limit",
        child_limit_price=94.0,
    )
    first = handler.submit_oto(**kwargs)
    second = handler.submit_oto(**kwargs)
    child = handler.get_order(first.child.child_client_order_id)
    assert second.broker_order_id == first.broker_order_id
    assert second.child == first.child
    assert child is not None
    assert child.order_type is OrderType.STOP_LIMIT
    assert child.time_in_force is TimeInForce.GTC
    assert child.limit_price == 94.0
    assert first.child.order_type == "stop_limit"
    assert first.child.limit_price == 9400


def test_submit_oto_stop_and_stop_limit_shapes_are_authenticated_exactly():
    handler = _handler()
    handler.submit_oto(
        client_order_id="parent-1",
        symbol=SYMBOL,
        quantity=10.0,
        limit_price=100.0,
        time_in_force="day",
        stop_price=95.0,
        child_order_type="stop",
        child_limit_price=None,
    )
    with pytest.raises(ValueError, match="conflicting retry"):
        handler.submit_oto(
            client_order_id="parent-1",
            symbol=SYMBOL,
            quantity=10.0,
            limit_price=100.0,
            time_in_force="day",
            stop_price=95.0,
            child_order_type="stop_limit",
            child_limit_price=94.0,
        )


def test_submit_oto_missing_scale_evidence_fails_closed():
    handler = _handler(quantity_scales={}, price_scales={})
    with pytest.raises(ValueError):
        handler.submit_oto(
            client_order_id="parent-1",
            symbol=SYMBOL,
            quantity=10.0,
            limit_price=100.0,
            time_in_force="day",
            stop_price=95.0,
            child_order_type="stop",
            child_limit_price=None,
        )
    assert handler.get_order("parent-1") is None


def test_submit_oto_missing_resolver_evidence_fails_closed():
    def _raising_resolver(client_order_id: str) -> str:
        raise KeyError(client_order_id)

    handler = _handler(strategy_resolver=_raising_resolver)
    with pytest.raises(KeyError):
        handler.submit_oto(
            client_order_id="parent-1",
            symbol=SYMBOL,
            quantity=10.0,
            limit_price=100.0,
            time_in_force="day",
            stop_price=95.0,
            child_order_type="stop",
            child_limit_price=None,
        )
    assert handler.get_order("parent-1") is None


def test_submit_oto_identical_retry_returns_the_same_recorded_result():
    handler = _handler()
    kwargs = dict(
        client_order_id="parent-1",
        symbol=SYMBOL,
        quantity=10.0,
        limit_price=100.0,
        time_in_force="day",
        stop_price=95.0,
        child_order_type="stop",
        child_limit_price=None,
    )
    first = handler.submit_oto(**kwargs)
    second = handler.submit_oto(**kwargs)
    assert first.broker_order_id == second.broker_order_id
    assert first.child.child_client_order_id == second.child.child_client_order_id
    assert len(handler.list_open_orders()) == 2  # not duplicated


def test_submit_oto_conflicting_retry_raises():
    handler = _handler()
    handler.submit_oto(
        client_order_id="parent-1",
        symbol=SYMBOL,
        quantity=10.0,
        limit_price=100.0,
        time_in_force="day",
        stop_price=95.0,
        child_order_type="stop",
        child_limit_price=None,
    )
    with pytest.raises(ValueError):
        handler.submit_oto(
            client_order_id="parent-1",
            symbol=SYMBOL,
            quantity=999.0,
            limit_price=100.0,
            time_in_force="day",
            stop_price=95.0,
            child_order_type="stop",
            child_limit_price=None,
        )


def test_submit_oto_child_activates_only_after_parent_fully_fills():
    handler = _handler()
    result = handler.submit_oto(
        client_order_id="parent-1",
        symbol=SYMBOL,
        quantity=10.0,
        limit_price=100.0,
        time_in_force="day",
        stop_price=90.0,
        child_order_type="stop",
        child_limit_price=None,
    )
    child_id = result.child.child_client_order_id

    # Bar below the limit but well within the current bar -- doesn't fill on
    # the submission bar itself (T0 is the handler's clock before any bar).
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))
    assert handler.get_order("parent-1").status == OrderStatus.FILLED
    assert handler.get_order(child_id).status == OrderStatus.SUBMITTED

    handler.on_bar(_bar(start=T1, end=T2, open_=95, high=96, low=89, close=90, volume=1000))
    assert handler.get_order(child_id).status == OrderStatus.FILLED


def test_recover_oto_returns_none_before_any_submission():
    handler = _handler()
    assert handler.recover_oto(client_order_id="never-submitted") is None


def test_recover_oto_returns_the_exact_recorded_pair_and_creates_no_state():
    handler = _handler()
    result = handler.submit_oto(
        client_order_id="parent-1",
        symbol=SYMBOL,
        quantity=10.0,
        limit_price=100.0,
        time_in_force="day",
        stop_price=95.0,
        child_order_type="stop",
        child_limit_price=None,
    )
    open_orders_before = handler.list_open_orders()
    recovered = handler.recover_oto(client_order_id="parent-1")
    assert recovered.broker_order_id == result.broker_order_id
    assert recovered.child.child_client_order_id == result.child.child_client_order_id
    assert handler.list_open_orders() == open_orders_before


# --- hostile Decimal context parity ---


@pytest.mark.parametrize("rounding", _ALL_ROUNDING_MODES)
def test_execution_price_and_fill_are_identical_under_every_hostile_rounding_mode(rounding):
    def _run() -> tuple[float, Decimal]:
        cost_model = _real_cost_model()
        handler = _handler(cost_model=cost_model)
        handler.submit(_instruction(order_type=OrderType.MARKET, quantity=10.0, source_bar_end=T0))
        handler.on_bar(
            _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000)
        )
        result = handler.execution_results[0]
        return result.fill.price, result.commission

    baseline = _run()
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = rounding
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        hostile = _run()

    assert hostile == baseline


@pytest.mark.parametrize("rounding", _ALL_ROUNDING_MODES)
def test_volume_capacity_and_price_are_stable_under_hostile_rounding_modes(
    rounding,
):
    def _run() -> tuple[str, float, float]:
        handler = _handler(quantity_scales={"BTC/USD": 8}, price_scales={"BTC/USD": 2})
        handler.submit(
            _instruction(
                symbol="BTC/USD", order_type=OrderType.MARKET, quantity=1.0, source_bar_end=T0
            )
        )
        handler.on_bar(
            _bar(
                symbol="BTC/USD",
                start=T0,
                end=T1,
                open_=22136.884881415,
                high=22200.0,
                low=21900.0,
                close=22136.884881415,
                volume=165.837483211,
            )
        )
        order = handler.get_order("instr-1")
        return order.status, order.filled_quantity, order.filled_avg_price

    baseline = _run()
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = rounding
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        hostile = _run()

    assert hostile == baseline


# --- Finding 1: commission is charged per order, not per partial fill ---


def test_commission_charged_across_partial_fills_sums_exactly_to_the_one_order_commission():
    cost_model = _real_cost_model()
    handler = _handler(cost_model=cost_model)
    handler.submit(_instruction(order_type=OrderType.MARKET, quantity=10.0, source_bar_end=T0))

    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=4))
    handler.on_bar(_bar(start=T1, end=T2, open_=100, high=101, low=99, close=100.5, volume=1000))

    results = handler.execution_results
    assert len(results) == 2
    first_commission, second_commission = results[0].commission, results[1].commission

    reference_price = Decimal("100")
    execution_price = cost_model.execution_price(OrderSide.BUY, reference_price)
    whole_order_commission = cost_model.commission(Decimal("10"), execution_price)
    commission_at_four = cost_model.commission(Decimal("4"), execution_price)

    assert first_commission == commission_at_four
    assert second_commission == whole_order_commission - commission_at_four
    assert first_commission + second_commission == whole_order_commission


def test_commission_split_across_four_and_six_units_matches_the_ten_unit_order_exactly():
    cost_model = _real_cost_model()
    handler = _handler(cost_model=cost_model)
    handler.submit(_instruction(order_type=OrderType.MARKET, quantity=10.0, source_bar_end=T0))

    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=4))
    handler.on_bar(_bar(start=T1, end=T2, open_=100, high=101, low=99, close=100.5, volume=6))

    results = handler.execution_results
    assert [float(r.fill.quantity) for r in results] == [pytest.approx(4.0), pytest.approx(6.0)]

    execution_price = cost_model.execution_price(OrderSide.BUY, Decimal("100"))
    one_shot_commission = cost_model.commission(Decimal("10"), execution_price)
    assert sum((r.commission for r in results), start=Decimal("0")) == one_shot_commission


def test_zero_cost_schedule_never_charges_commission_across_partial_fills():
    handler = _handler()  # zero cost model
    handler.submit(_instruction(order_type=OrderType.MARKET, quantity=10.0, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=4))
    handler.on_bar(_bar(start=T1, end=T2, open_=100, high=101, low=99, close=100.5, volume=1000))
    assert all(result.commission == Decimal("0") for result in handler.execution_results)


# --- Phase 9 remediation: a partial fill's commission is charged at its own
# fill price, never by repricing an earlier fill's already-charged quantity
# at a later fill's price. Each fill charges exactly: per_order once (first
# fill of the order only) + per_unit * that fill's own quantity +
# commission_bps/10_000 * that fill's own quantity * that fill's own price.
# ---


def _bps_cost_model(
    bps: str, *, per_order: str = "2.00", per_unit: str = "0.01", minimum: str = "0.01"
) -> CompositeCostModel:
    return CompositeCostModel(
        cost_models=(),
        commission_schedule=CommissionSchedule(
            per_order=Decimal(per_order),
            per_unit=Decimal(per_unit),
            minimum=Decimal(minimum),
            commission_bps=Decimal(bps),
        ),
    )


def _expected_fill_commission(
    schedule: CommissionSchedule, *, is_first_fill: bool, quantity: str, price: str
) -> Decimal:
    quantity_decimal = Decimal(quantity)
    price_decimal = Decimal(price)
    per_order_component = schedule.per_order if is_first_fill else Decimal("0")
    per_unit_component = schedule.per_unit * quantity_decimal
    bps_component = (quantity_decimal * price_decimal * schedule.commission_bps) / Decimal("10000")
    return per_order_component + per_unit_component + bps_component


def _run_two_bar_commission_split(
    cost_model: CompositeCostModel, *, first_price: float, second_price: float
) -> tuple[Decimal, Decimal]:
    handler = _handler(cost_model=cost_model)
    handler.submit(_instruction(order_type=OrderType.MARKET, quantity=100.0, source_bar_end=T0))
    handler.on_bar(
        _bar(
            start=T0,
            end=T1,
            open_=first_price,
            high=first_price,
            low=first_price,
            close=first_price,
            volume=60,
        )
    )
    handler.on_bar(
        _bar(
            start=T1,
            end=T2,
            open_=second_price,
            high=second_price,
            low=second_price,
            close=second_price,
            volume=1000,
        )
    )
    results = handler.execution_results
    assert len(results) == 2
    assert results[0].fill.quantity == pytest.approx(60.0)
    assert results[1].fill.quantity == pytest.approx(40.0)
    assert results[0].fill.price == pytest.approx(first_price)
    assert results[1].fill.price == pytest.approx(second_price)
    return results[0].commission, results[1].commission


def test_commission_charges_each_fill_at_its_own_price_rising():
    cost_model = _bps_cost_model("100")
    schedule = cost_model.commission_schedule

    first_commission, second_commission = _run_two_bar_commission_split(
        cost_model, first_price=10.0, second_price=20.0
    )

    expected_first = _expected_fill_commission(
        schedule, is_first_fill=True, quantity="60", price="10"
    )
    expected_second = _expected_fill_commission(
        schedule, is_first_fill=False, quantity="40", price="20"
    )
    assert first_commission == expected_first
    assert second_commission == expected_second
    assert first_commission + second_commission == Decimal("17.00")


def test_commission_charges_each_fill_at_its_own_price_falling():
    cost_model = _bps_cost_model("100")
    schedule = cost_model.commission_schedule

    first_commission, second_commission = _run_two_bar_commission_split(
        cost_model, first_price=20.0, second_price=10.0
    )

    expected_first = _expected_fill_commission(
        schedule, is_first_fill=True, quantity="60", price="20"
    )
    expected_second = _expected_fill_commission(
        schedule, is_first_fill=False, quantity="40", price="10"
    )
    assert first_commission == expected_first
    assert second_commission == expected_second
    assert first_commission + second_commission == Decimal("19.00")


def test_commission_bps_zero_still_charges_per_order_and_per_unit_across_price_changes():
    cost_model = _bps_cost_model("0")
    schedule = cost_model.commission_schedule

    first_commission, second_commission = _run_two_bar_commission_split(
        cost_model, first_price=10.0, second_price=20.0
    )

    expected_first = _expected_fill_commission(
        schedule, is_first_fill=True, quantity="60", price="10"
    )
    expected_second = _expected_fill_commission(
        schedule, is_first_fill=False, quantity="40", price="20"
    )
    assert first_commission == expected_first
    assert second_commission == expected_second
    assert first_commission == Decimal("2.60")
    assert second_commission == Decimal("0.40")


@pytest.mark.parametrize("rounding", _ALL_ROUNDING_MODES)
def test_commission_split_across_different_prices_is_stable_under_hostile_rounding_modes(
    rounding,
):
    def _run() -> tuple[Decimal, Decimal]:
        return _run_two_bar_commission_split(
            _bps_cost_model("100"), first_price=10.0, second_price=20.0
        )

    baseline = _run()
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = rounding
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        hostile = _run()

    assert hostile == baseline


# --- Finding 2: a next-bar fill's timestamp is bar.start, never bar.end ---


def test_market_fill_timestamp_is_bar_start_and_order_transitions_at_bar_start():
    handler = _handler()
    handler.submit(_instruction(order_type=OrderType.MARKET, quantity=10.0, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))

    result = handler.execution_results[0]
    assert result.fill.filled_at == T0

    order = handler.get_order("instr-1")
    assert order.updated_at == T0
    assert order.updated_at != T1


def test_close_mark_stays_at_bar_end_while_fill_stays_at_bar_start():
    handler = _handler()
    handler.submit(_instruction(order_type=OrderType.MARKET, quantity=10.0, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))

    assert handler.execution_results[0].fill.filled_at == T0
    assert handler.equity_curve[-1].at == T1


def test_partial_fill_transition_times_are_each_fills_own_bar_start():
    handler = _handler()
    handler.submit(_instruction(quantity=10.0, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=4))
    assert handler.get_order("instr-1").updated_at == T0
    assert handler.execution_results[0].fill.filled_at == T0

    handler.on_bar(_bar(start=T1, end=T2, open_=100, high=101, low=99, close=100.5, volume=100))
    assert handler.get_order("instr-1").updated_at == T1
    assert handler.execution_results[1].fill.filled_at == T1


# --- Finding 3: no fallible arithmetic/model construction after the one
# portfolio mutation; the weighted-average price is context-independent ---


def test_partial_fill_average_price_is_exact_and_identical_under_a_hostile_all_traps_context():
    def _run() -> tuple[str, float, float]:
        ledger = _ledger()
        cost_model = _real_cost_model()
        handler = _handler(ledger=ledger, cost_model=cost_model)
        handler.submit(_instruction(quantity=10.0, source_bar_end=T0))
        handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=3))
        handler.on_bar(
            _bar(start=T1, end=T2, open_=105, high=106, low=104, close=105.5, volume=1000)
        )
        order = handler.get_order("instr-1")
        return order.status, order.filled_quantity, order.filled_avg_price

    baseline = _run()
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = decimal.ROUND_DOWN
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.DivisionByZero] = True
        ctx.traps[decimal.InvalidOperation] = True
        ctx.traps[decimal.Overflow] = True
        ctx.traps[decimal.Underflow] = True
        hostile = _run()

    assert hostile == baseline


def test_second_partial_fill_failure_leaves_every_public_state_surface_unchanged():
    ledger = _ledger(starting_cash="405")  # exactly enough for the first partial, not the second
    handler = _handler(ledger=ledger)
    handler.submit(_instruction(quantity=10.0, source_bar_end=T0))
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=4))

    order_after_first = handler.get_order("instr-1")
    assert order_after_first.status == OrderStatus.PARTIALLY_FILLED
    assert order_after_first.filled_quantity == pytest.approx(4.0)
    fill_ids_after_first = ledger.applied_fill_ids
    results_after_first = handler.execution_results
    equity_after_first = handler.equity_curve
    open_orders_after_first = handler.list_open_orders()

    with pytest.raises(ValueError):
        handler.on_bar(_bar(start=T1, end=T2, open_=100, high=101, low=99, close=100.5, volume=100))

    assert handler.get_order("instr-1") == order_after_first
    assert ledger.applied_fill_ids == fill_ids_after_first
    assert handler.execution_results == results_after_first
    assert handler.equity_curve == equity_after_first
    assert handler.list_open_orders() == open_orders_after_first


# --- Finding 4: a child activated on its parent's own fill bar is
# conservatively evaluated later in that same bar against remaining volume ---


def test_activated_child_fills_within_the_same_bar_as_its_parents_fill_and_leaves_flat():
    handler = _handler()
    handler.submit(
        _instruction(
            instruction_id="entry",
            side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            quantity=10.0,
            source_bar_end=T0,
        )
    )
    handler.submit(
        _instruction(
            instruction_id="stop",
            parent_instruction_id="entry",
            side=OrderSide.SELL,
            order_type=OrderType.STOP,
            stop_price=95.0,
            quantity=10.0,
            source_bar_end=T0,
        )
    )

    results = handler.on_bar(
        _bar(start=T0, end=T1, open_=100, high=101, low=90, close=90.5, volume=1000)
    )

    entry = handler.get_order("entry")
    stop = handler.get_order("stop")
    assert entry.status == OrderStatus.FILLED
    assert stop.status == OrderStatus.FILLED
    assert handler.get_positions() == []
    assert [r.instruction_id for r in results] == ["entry", "stop"]


def test_activated_child_with_insufficient_remaining_volume_stays_deterministically_partial():
    handler = _handler()
    handler.submit(
        _instruction(
            instruction_id="entry",
            side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            quantity=10.0,
            source_bar_end=T0,
        )
    )
    handler.submit(
        _instruction(
            instruction_id="stop",
            parent_instruction_id="entry",
            side=OrderSide.SELL,
            order_type=OrderType.STOP,
            stop_price=95.0,
            quantity=10.0,
            source_bar_end=T0,
        )
    )

    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=90, close=90.5, volume=13))

    entry = handler.get_order("entry")
    stop = handler.get_order("stop")
    assert entry.status == OrderStatus.FILLED
    assert stop.status == OrderStatus.PARTIALLY_FILLED
    assert stop.filled_quantity == pytest.approx(3.0)


# --- Finding 5: direct child binding -- exact protective shape only ---


def test_submit_rejects_child_of_a_non_buy_parent():
    handler = _handler()
    handler.submit(
        _instruction(
            instruction_id="entry", side=OrderSide.SELL, order_type=OrderType.MARKET, quantity=10.0
        )
    )
    with pytest.raises(ValueError):
        handler.submit(
            _instruction(
                instruction_id="stop",
                parent_instruction_id="entry",
                side=OrderSide.SELL,
                order_type=OrderType.STOP,
                stop_price=90.0,
                quantity=10.0,
            )
        )
    assert handler.get_order("stop") is None


def test_submit_rejects_child_with_mismatched_side():
    handler = _handler()
    handler.submit(_instruction(instruction_id="entry", side=OrderSide.BUY, quantity=10.0))
    with pytest.raises(ValueError):
        handler.submit(
            _instruction(
                instruction_id="stop",
                parent_instruction_id="entry",
                side=OrderSide.BUY,
                order_type=OrderType.STOP,
                stop_price=90.0,
                quantity=10.0,
            )
        )
    assert handler.get_order("stop") is None


def test_submit_rejects_child_with_mismatched_order_type():
    handler = _handler()
    handler.submit(_instruction(instruction_id="entry", side=OrderSide.BUY, quantity=10.0))
    with pytest.raises(ValueError):
        handler.submit(
            _instruction(
                instruction_id="stop",
                parent_instruction_id="entry",
                side=OrderSide.SELL,
                order_type=OrderType.LIMIT,
                limit_price=90.0,
                quantity=10.0,
            )
        )
    assert handler.get_order("stop") is None


def test_submit_rejects_child_with_mismatched_symbol():
    handler = _handler()
    handler.submit(_instruction(instruction_id="entry", side=OrderSide.BUY, quantity=10.0))
    with pytest.raises(ValueError):
        handler.submit(
            _instruction(
                instruction_id="stop",
                parent_instruction_id="entry",
                symbol="QQQ",
                side=OrderSide.SELL,
                order_type=OrderType.STOP,
                stop_price=90.0,
                quantity=10.0,
            )
        )
    assert handler.get_order("stop") is None


def test_submit_rejects_child_with_mismatched_strategy_id():
    handler = _handler()
    handler.submit(_instruction(instruction_id="entry", side=OrderSide.BUY, quantity=10.0))
    with pytest.raises(ValueError):
        handler.submit(
            _instruction(
                instruction_id="stop",
                parent_instruction_id="entry",
                strategy_id="other-strategy",
                side=OrderSide.SELL,
                order_type=OrderType.STOP,
                stop_price=90.0,
                quantity=10.0,
            )
        )
    assert handler.get_order("stop") is None


def test_submit_rejects_child_with_mismatched_quantity():
    handler = _handler()
    handler.submit(_instruction(instruction_id="entry", side=OrderSide.BUY, quantity=10.0))
    with pytest.raises(ValueError):
        handler.submit(
            _instruction(
                instruction_id="stop",
                parent_instruction_id="entry",
                side=OrderSide.SELL,
                order_type=OrderType.STOP,
                stop_price=90.0,
                quantity=5.0,
            )
        )
    assert handler.get_order("stop") is None


# --- Finding 6: OTO boundary -- canonical DAY, stop < limit, exact scales ---


def test_submit_oto_rejects_unknown_time_in_force():
    handler = _handler()
    with pytest.raises(ValueError):
        handler.submit_oto(
            client_order_id="parent-1",
            symbol=SYMBOL,
            quantity=10.0,
            limit_price=100.0,
            time_in_force="bogus",
            stop_price=95.0,
            child_order_type="stop",
            child_limit_price=None,
        )
    assert handler.get_order("parent-1") is None


def test_submit_oto_rejects_stop_price_not_strictly_below_limit_price():
    handler = _handler()
    with pytest.raises(ValueError):
        handler.submit_oto(
            client_order_id="parent-1",
            symbol=SYMBOL,
            quantity=10.0,
            limit_price=100.0,
            time_in_force="day",
            stop_price=100.0,
            child_order_type="stop",
            child_limit_price=None,
        )
    assert handler.get_order("parent-1") is None


def test_submit_oto_rejects_limit_price_not_exact_at_the_injected_price_scale():
    handler = _handler(price_scales={SYMBOL: 2})
    with pytest.raises(ValueError):
        handler.submit_oto(
            client_order_id="parent-1",
            symbol=SYMBOL,
            quantity=10.0,
            limit_price=100.001,
            time_in_force="day",
            stop_price=95.0,
            child_order_type="stop",
            child_limit_price=None,
        )
    assert handler.get_order("parent-1") is None


def test_submit_oto_rejects_quantity_not_exact_at_the_injected_quantity_scale():
    handler = _handler(quantity_scales={SYMBOL: 0})
    with pytest.raises(ValueError):
        handler.submit_oto(
            client_order_id="parent-1",
            symbol=SYMBOL,
            quantity=10.5,
            limit_price=100.0,
            time_in_force="day",
            stop_price=95.0,
            child_order_type="stop",
            child_limit_price=None,
        )
    assert handler.get_order("parent-1") is None


# --- Phase 9 REVISE: ordinary submit() enforces the identical symbol-scale
# discipline submit_oto already enforces above -- exact quantity_scale/
# price_scale, evidence required, all before any state mutation ---


def test_submit_rejects_quantity_not_exact_at_the_injected_quantity_scale():
    handler = _handler(quantity_scales={SYMBOL: 0})
    with pytest.raises(ValueError):
        handler.submit(_instruction(quantity=10.5))
    assert handler.get_order("instr-1") is None
    assert handler.list_open_orders() == []


def test_submit_rejects_limit_price_not_exact_at_the_injected_price_scale():
    handler = _handler(price_scales={SYMBOL: 2})
    with pytest.raises(ValueError):
        handler.submit(_instruction(order_type=OrderType.LIMIT, limit_price=100.001))
    assert handler.get_order("instr-1") is None
    assert handler.list_open_orders() == []


def test_submit_rejects_stop_price_not_exact_at_the_injected_price_scale():
    handler = _handler(price_scales={SYMBOL: 2})
    with pytest.raises(ValueError):
        handler.submit(_instruction(order_type=OrderType.STOP, stop_price=100.001))
    assert handler.get_order("instr-1") is None
    assert handler.list_open_orders() == []


def test_submit_missing_quantity_scale_evidence_fails_closed():
    handler = _handler(quantity_scales={}, price_scales={SYMBOL: 2})
    with pytest.raises(ValueError):
        handler.submit(_instruction())
    assert handler.get_order("instr-1") is None
    assert handler.list_open_orders() == []


def test_submit_missing_price_scale_evidence_for_a_limit_order_fails_closed():
    handler = _handler(quantity_scales={SYMBOL: 6}, price_scales={})
    with pytest.raises(ValueError):
        handler.submit(_instruction(order_type=OrderType.LIMIT, limit_price=100.0))
    assert handler.get_order("instr-1") is None
    assert handler.list_open_orders() == []


def test_submit_accepts_a_market_order_with_only_quantity_scale_evidence_present():
    # A MARKET order carries neither limit_price nor stop_price, so
    # price_scale evidence is never required for it at submission -- only
    # quantity_scale is (mirrors the symbol-scale requirement's own scope:
    # never broader than the fields actually present on this instruction).
    handler = _handler(quantity_scales={SYMBOL: 6}, price_scales={})
    order = handler.submit(_instruction())
    assert order.status == OrderStatus.SUBMITTED


def test_recover_oto_rejects_a_noncanonical_client_order_id_and_creates_no_state():
    handler = _handler()
    with pytest.raises(ValueError):
        handler.recover_oto(client_order_id="")
    assert handler.list_open_orders() == []


# --- Finding 7: submission values are bounded to the signed-64-bit,
# eight-place domain at submission -- never left to fail later ---


def test_submit_rejects_a_huge_finite_quantity_before_creating_any_order():
    handler = _handler()
    with pytest.raises(ValueError):
        handler.submit(_instruction(quantity=1e100))
    assert handler.get_order("instr-1") is None
    assert handler.list_open_orders() == []


def test_submit_oto_rejects_a_huge_finite_quantity_before_creating_any_order():
    handler = _handler()
    with pytest.raises(ValueError):
        handler.submit_oto(
            client_order_id="parent-1",
            symbol=SYMBOL,
            quantity=1e100,
            limit_price=100.0,
            time_in_force="day",
            stop_price=95.0,
            child_order_type="stop",
            child_limit_price=None,
        )
    assert handler.get_order("parent-1") is None


# --- Finding 8: on_bar returns exactly the ExecutionResults it produced ---


def test_on_bar_returns_exactly_the_execution_results_it_produced_this_call():
    handler = _handler()
    handler.submit(_instruction(instruction_id="first", quantity=6.0, source_bar_end=T0))
    handler.submit(_instruction(instruction_id="second", quantity=6.0, source_bar_end=T0))

    results = handler.on_bar(
        _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=8)
    )

    assert results == handler.execution_results
    assert [r.instruction_id for r in results] == ["first", "second"]


def test_on_bar_returns_only_this_calls_own_results_not_the_full_history():
    handler = _handler()
    handler.submit(_instruction(quantity=10.0, source_bar_end=T0))
    first_results = handler.on_bar(
        _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000)
    )
    assert len(first_results) == 1

    handler.submit(
        _instruction(instruction_id="second", quantity=10.0, source_bar_end=T1, symbol=SYMBOL)
    )
    second_results = handler.on_bar(
        _bar(start=T1, end=T2, open_=100, high=101, low=99, close=100.5, volume=1000)
    )
    assert len(second_results) == 1
    assert len(handler.execution_results) == 2
    assert second_results[0] not in first_results


def test_on_bar_returns_an_empty_tuple_for_an_identical_bar_replay():
    handler = _handler()
    handler.submit(_instruction(quantity=10.0, source_bar_end=T0))
    bar = _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000)
    handler.on_bar(bar)
    replayed_results = handler.on_bar(bar)
    assert replayed_results == ()


# --- Review remediation 1: same merged (bar.end, symbol) timestamp across
# two different symbols must not reject the second symbol's own bar-open
# fill just because the first symbol's mark already advanced the shared
# account clock (task-4-review-report.md I1) ---


def test_same_start_end_different_symbols_both_fill_at_bar_start():
    handler = _handler(quantity_scales={SYMBOL: 6, "QQQ": 6}, price_scales={SYMBOL: 2, "QQQ": 2})
    handler.submit(_instruction(instruction_id="spy-1", symbol=SYMBOL, source_bar_end=T0))
    handler.submit(_instruction(instruction_id="qqq-1", symbol="QQQ", source_bar_end=T0))

    spy_results = handler.on_bar(
        _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000, symbol=SYMBOL)
    )
    qqq_results = handler.on_bar(
        _bar(start=T0, end=T1, open_=200, high=201, low=199, close=200.5, volume=1000, symbol="QQQ")
    )

    assert handler.get_order("spy-1").status == OrderStatus.FILLED
    assert handler.get_order("qqq-1").status == OrderStatus.FILLED
    assert spy_results[0].fill.filled_at == T0
    assert qqq_results[0].fill.filled_at == T0
    # A non-regressing account clock: reading account_info after both bars
    # must not raise even though QQQ's own fill/mark timestamps are earlier
    # than SPY's already-committed mark.
    handler.get_account()


def test_same_start_end_different_symbols_preserve_per_symbol_chronology():
    handler = _handler(quantity_scales={SYMBOL: 6, "QQQ": 6}, price_scales={SYMBOL: 2, "QQQ": 2})
    handler.submit(_instruction(instruction_id="spy-1", symbol=SYMBOL, source_bar_end=T0))
    handler.submit(_instruction(instruction_id="qqq-1", symbol="QQQ", source_bar_end=T0))
    handler.on_bar(
        _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000, symbol=SYMBOL)
    )
    handler.on_bar(
        _bar(start=T0, end=T1, open_=200, high=201, low=199, close=200.5, volume=1000, symbol="QQQ")
    )

    # Per-symbol monotonicity is still enforced: a later SPY bar that does
    # not advance past SPY's own already-processed bar.end is rejected,
    # regardless of QQQ's interleaved bar at the same timestamp.
    with pytest.raises(ValueError):
        handler.on_bar(
            _bar(
                start=T0,
                end=T1,
                open_=100,
                high=101,
                low=99,
                close=101.0,
                volume=1000,
                symbol=SYMBOL,
            )
        )


# --- Review remediation 2: a fallible post-fill mark/equity condition must
# be proven before any fill or mark is committed, leaving every handler and
# ledger public surface unchanged on rejection (task-4-review-report.md I2)
# ---


def _handler_public_snapshot(handler: SimulatedExecutionHandler, client_order_ids: tuple[str, ...]):
    return (
        tuple(handler.get_order(cid) for cid in client_order_ids),
        handler.execution_results,
        handler.equity_curve,
        handler.get_positions(),
        handler.list_open_orders(),
        handler.get_account(),
    )


def test_nine_place_close_is_accepted_and_leaves_the_bar_itself_unmutated():
    handler = _handler()
    handler.submit(_instruction(source_bar_end=T0))

    bar = _bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.123456789, volume=1000)
    handler.on_bar(bar)

    # Bar market observations must remain unchanged -- on_bar never
    # rounds or otherwise mutates the caller's own Bar.
    assert bar.close == 100.123456789
    order = handler.get_order("instr-1")
    assert order.status == OrderStatus.FILLED


def test_prospective_equity_overflow_after_fill_leaves_every_public_surface_unchanged():
    # Both the fill's own notional and the bar's own close individually lie
    # within the signed-64-bit, eight-place domain, but marking this fill's
    # resulting position at this bar's close would push total equity past
    # that domain -- a condition that only arises *after* the prospective
    # fill, not from the ledger's state before it.
    handler = _handler(ledger=_ledger("92000000000"))
    handler.submit(_instruction(quantity=9_000_000_000.0, source_bar_end=T0))
    before = _handler_public_snapshot(handler, ("instr-1",))

    bar = _bar(start=T0, end=T1, open_=1.0, high=11.0, low=1.0, close=11.0, volume=20_000_000_000.0)
    with pytest.raises(ValueError):
        handler.on_bar(bar)

    assert _handler_public_snapshot(handler, ("instr-1",)) == before


# --- Phase 9 REVISE: on_bar's own `ledger_bar` (a MAX_SUPPORTED_SCALE-
# floored copy of `bar`'s close, built solely for PortfolioLedger's own
# exact-scale boundary) must never leak into trigger/reference decisions,
# and must be the one, consistent value both PortfolioLedger.preflight_bar
# and PortfolioLedger.mark actually receive ---


def test_on_bar_retains_the_bars_own_unfloored_close_for_future_trigger_state():
    handler = _handler()
    handler.submit(_instruction(source_bar_end=T0))

    # Nine fractional digits (Task 8 acquisition evidence shape) -- far
    # finer than MAX_SUPPORTED_SCALE(8) itself would preserve if
    # `ledger_bar` were mistakenly retained here instead of `bar`.
    raw_close = 100.123456789
    bar = _bar(start=T0, end=T1, open_=100.0, high=101.0, low=99.0, close=raw_close, volume=1000)
    handler.on_bar(bar)

    # `_last_bar_by_symbol` is the same `bar` object every subsequent
    # trigger/monotonicity decision reads (see `on_bar`'s own `prior`
    # lookup) -- it must be the caller's full-precision bar, never the
    # ledger-only floored copy.
    assert handler._last_bar_by_symbol[SYMBOL].close == raw_close


def test_on_bar_mark_receives_exactly_the_floor_converted_close():
    handler = _handler()
    handler.submit(_instruction(source_bar_end=T0))

    # 100.123456789 floors (never rounds nearest/up) to 100.12345678 at
    # MAX_SUPPORTED_SCALE(8) -- the ninth digit is simply dropped.
    bar = _bar(
        start=T0, end=T1, open_=100.0, high=101.0, low=99.0, close=100.123456789, volume=1000
    )
    handler.on_bar(bar)

    expected_units = to_scaled_int(
        Decimal("100.12345678"), MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR
    )
    assert handler._ledger._marks[SYMBOL] == expected_units


def test_on_bar_preflight_and_committed_mark_receive_the_identical_ledger_bar(monkeypatch):
    handler = _handler()
    handler.submit(_instruction(source_bar_end=T0))

    recorded_preflight_bar = {}
    recorded_mark_bar = {}
    original_preflight_bar = PortfolioLedger.preflight_bar
    original_mark = PortfolioLedger.mark

    def _spy_preflight_bar(self, fills, bar):
        recorded_preflight_bar["bar"] = bar
        return original_preflight_bar(self, fills, bar)

    def _spy_mark(self, bar):
        recorded_mark_bar["bar"] = bar
        return original_mark(self, bar)

    monkeypatch.setattr(PortfolioLedger, "preflight_bar", _spy_preflight_bar)
    monkeypatch.setattr(PortfolioLedger, "mark", _spy_mark)

    raw_close = 100.123456789
    bar = _bar(start=T0, end=T1, open_=100.0, high=101.0, low=99.0, close=raw_close, volume=1000)
    handler.on_bar(bar)

    assert recorded_preflight_bar["bar"].close == recorded_mark_bar["bar"].close
    assert recorded_preflight_bar["bar"].close == pytest.approx(100.12345678)
    # Neither ledger call ever saw the caller's own raw, too-precise bar.
    assert recorded_preflight_bar["bar"].close != raw_close


def test_a_failing_high_precision_mark_leaves_the_handler_and_ledger_unchanged():
    # Isolates a mark-only failure (no new fill this bar -- the order
    # already filled in full on the prior bar) so the ninth-fractional-
    # digit close alone is what pushes total equity past the signed-64-bit
    # domain once floored and applied to the existing position.
    handler = _handler(ledger=_ledger("10000000000"))
    handler.submit(_instruction(quantity=9_000_000_000.0, source_bar_end=T0))
    handler.on_bar(
        _bar(start=T0, end=T1, open_=1.0, high=1.0, low=1.0, close=1.0, volume=20_000_000_000.0)
    )
    assert handler.get_order("instr-1").status == OrderStatus.FILLED
    before = _handler_public_snapshot(handler, ("instr-1",))

    bar2 = _bar(
        start=T1, end=T2, open_=1.0, high=12.123456789, low=1.0, close=11.123456789, volume=1.0
    )
    with pytest.raises(ValueError):
        handler.on_bar(bar2)

    assert _handler_public_snapshot(handler, ("instr-1",)) == before


def test_on_bar_accepts_a_bar_whose_close_floors_to_below_its_full_precision_low():
    # Exact regression shape for the Phase 9 v6 candidate rejection:
    # "Bar.low (26208.609473252) must be <= open/close/high". `close` and
    # `low` share the same nine-fractional-digit provider value (a
    # legitimate bar that closes exactly at its low) -- FLOOR-converting
    # only `close` to MAX_SUPPORTED_SCALE(8) drops its ninth digit and
    # pushes the ledger copy's `close` (26208.60947325) below the still
    # full-precision `low` (26208.609473252). `ledger_bar`'s own eventual
    # `Bar.model_validate` then rejects a bar that was always valid at the
    # caller's own full precision.
    handler = _handler()
    price = 26208.609473252
    bar = _bar(start=T0, end=T1, open_=price, high=price, low=price, close=price, volume=1000)

    handler.on_bar(bar)  # must not raise

    expected_units = to_scaled_int(
        Decimal(str(price)), MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR
    )
    assert handler._ledger._marks[SYMBOL] == expected_units
    # The caller's own bar (used for every trigger/reference decision) must
    # remain untouched at full precision.
    assert handler._last_bar_by_symbol[SYMBOL].low == price
    assert handler._last_bar_by_symbol[SYMBOL].close == price


@pytest.mark.parametrize("boundary_field", ("low", "high"))
def test_on_bar_accepts_ohlc_boundary_field_equal_to_close_at_full_precision(boundary_field):
    # Property case: whichever field sits exactly on the OHLC boundary
    # (low == close, or high == close) at full provider precision must
    # never be pushed out of order purely by `ledger_bar`'s internal
    # MAX_SUPPORTED_SCALE conversion, in either direction.
    handler = _handler()
    close = 100.123456789
    kwargs = dict(start=T0, end=T1, open_=close, high=close, low=close, close=close, volume=1000)
    kwargs[boundary_field] = close
    bar = _bar(**kwargs)

    handler.on_bar(bar)  # must not raise

    expected_units = to_scaled_int(
        Decimal(str(close)), MAX_SUPPORTED_SCALE, RoundingDirection.FLOOR
    )
    assert handler._ledger._marks[SYMBOL] == expected_units


# --- Review remediation 3: complete fail-closed order/bar/lifecycle
# validation before any mutation (task-4-review-report.md I3) ---


def test_submit_rejects_market_order_carrying_a_limit_price():
    handler = _handler()
    instruction = _instruction(order_type=OrderType.MARKET, limit_price=1.0)
    with pytest.raises(ValueError):
        handler.submit(instruction)
    assert handler.get_order("instr-1") is None


def test_submit_rejects_market_order_carrying_a_stop_price():
    handler = _handler()
    instruction = _instruction(order_type=OrderType.MARKET, stop_price=1.0)
    with pytest.raises(ValueError):
        handler.submit(instruction)
    assert handler.get_order("instr-1") is None


def test_submit_rejects_limit_order_carrying_an_extraneous_stop_price():
    handler = _handler()
    instruction = _instruction(order_type=OrderType.LIMIT, limit_price=100.0, stop_price=95.0)
    with pytest.raises(ValueError):
        handler.submit(instruction)
    assert handler.get_order("instr-1") is None


def test_submit_rejects_stop_order_carrying_an_extraneous_limit_price():
    handler = _handler()
    instruction = _instruction(order_type=OrderType.STOP, stop_price=95.0, limit_price=100.0)
    with pytest.raises(ValueError):
        handler.submit(instruction)
    assert handler.get_order("instr-1") is None


def test_submit_rejects_unsafe_model_construct_bypass_of_required_limit_price():
    handler = _handler()
    unsafe = AdmittedOrderInstruction.model_construct(
        instruction_id="bad",
        parent_instruction_id=None,
        strategy_id=STRATEGY,
        symbol=SYMBOL,
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        time_in_force=TimeInForce.DAY,
        quantity=10.0,
        limit_price=None,
        stop_price=None,
        source_bar_end=T0,
    )
    with pytest.raises(ValueError):
        handler.submit(unsafe)
    assert handler.get_order("bad") is None


def test_submit_rejects_a_noncanonical_instruction_id_with_surrounding_whitespace():
    handler = _handler()
    instruction = _instruction(instruction_id=" spaced ")
    with pytest.raises(ValueError):
        handler.submit(instruction)
    assert handler.get_order(" spaced ") is None
    assert handler.get_order("spaced") is None
    assert handler.list_open_orders() == []


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("strategy_id", "bad strategy"),
        ("strategy_id", " strat-1 "),
        ("strategy_id", "bad\nstrategy"),
        ("symbol", "SP Y"),
        ("symbol", " SPY "),
        ("symbol", "SP\nY"),
    ),
)
def test_submit_rejects_noncanonical_strategy_and_symbol_before_mutation(field, value):
    handler = _handler()
    before = _handler_public_snapshot(handler, ("instr-1",))

    with pytest.raises(ValueError, match=field):
        handler.submit(_instruction(**{field: value}))

    assert _handler_public_snapshot(handler, ("instr-1",)) == before


def test_submit_rejects_a_noncanonical_parent_instruction_id_with_surrounding_whitespace():
    handler = _handler()
    handler.submit(_instruction(instruction_id="parent-1"))
    instruction = _instruction(
        instruction_id="child-1",
        parent_instruction_id=" parent-1 ",
        side=OrderSide.SELL,
        order_type=OrderType.STOP,
        limit_price=None,
        stop_price=95.0,
    )
    with pytest.raises(ValueError):
        handler.submit(instruction)
    assert handler.get_order("child-1") is None


def test_submit_oto_rejects_a_noncanonical_client_order_id_with_surrounding_whitespace():
    handler = _handler()
    with pytest.raises(ValueError):
        handler.submit_oto(
            client_order_id=" parent-1 ",
            symbol=SYMBOL,
            quantity=10.0,
            limit_price=100.0,
            time_in_force="day",
            stop_price=95.0,
            child_order_type="stop",
            child_limit_price=None,
        )
    assert handler.get_order(" parent-1 ") is None
    assert handler.list_open_orders() == []


def test_on_bar_accepts_a_high_precision_low_trigger_value_and_fills():
    handler = _handler()
    handler.submit(_instruction(order_type=OrderType.LIMIT, limit_price=100.0, source_bar_end=T0))

    bar = _bar(start=T0, end=T1, open_=100.5, high=101, low=99.999999999, close=100.5, volume=1000)
    handler.on_bar(bar)

    order = handler.get_order("instr-1")
    assert order.status == OrderStatus.FILLED
    assert handler.execution_results[0].fill.price == pytest.approx(100.0)


@pytest.mark.parametrize(
    "field",
    ("open_", "high", "low", "close"),
)
def test_on_bar_accepts_any_high_precision_ohlc_field_without_mutating_the_bar(field):
    handler = _handler()
    handler.submit(_instruction(source_bar_end=T0))

    kwargs = dict(start=T0, end=T1, open_=100.0, high=105.0, low=95.0, close=100.5, volume=1000)
    high_precision_values = {
        "open_": 100.000000001,
        "high": 105.000000001,
        "low": 95.000000001,
        "close": 100.500000001,
    }
    kwargs[field] = high_precision_values[field]
    bar = _bar(**kwargs)

    handler.on_bar(bar)

    bar_field = "open" if field == "open_" else field
    assert getattr(bar, bar_field) == high_precision_values[field]


def test_on_bar_accepts_volume_precision_finer_than_quantity_scale_and_floors_capacity():
    handler = _handler()  # SPY, quantity_scale=6
    # The order's own quantity must itself be exact at SPY's quantity_scale
    # (6) -- submit() now rejects off-scale dust (Phase 9 REVISE) -- but
    # the bar's own observed volume is independent market data, still
    # accepted at full provider precision (nine fractional digits here) and
    # floored only for capacity purposes.
    handler.submit(_instruction(quantity=1000.000001, source_bar_end=T0))

    bar = _bar(
        start=T0, end=T1, open_=100.0, high=101.0, low=99.0, close=100.5, volume=1000.000000001
    )
    handler.on_bar(bar)

    order = handler.get_order("instr-1")
    # Capacity floors to 1000.0 (quantity_scale=6), while the order's own
    # submitted precision (1000.000001) is preserved untouched -- so this
    # stays capacity-bound, filling only the floored amount.
    assert order.status == OrderStatus.PARTIALLY_FILLED
    assert order.filled_quantity == pytest.approx(1000.0)


def test_submit_rejects_a_new_child_of_an_already_canceled_parent():
    handler = _handler()
    handler.submit(_instruction(instruction_id="parent-1"))
    handler.cancel("parent-1")

    instruction = _instruction(
        instruction_id="child-1",
        parent_instruction_id="parent-1",
        side=OrderSide.SELL,
        order_type=OrderType.STOP,
        limit_price=None,
        stop_price=95.0,
    )
    with pytest.raises(ValueError):
        handler.submit(instruction)
    assert handler.get_order("child-1") is None
    # A CANCELED parent's own state (and its already-canceled status) is
    # unaffected by the rejected child submission attempt.
    assert handler.get_order("parent-1").status == OrderStatus.CANCELED


# --- Review remediation 4: an OTO submission result must never be the
# handler's own mutable authority, and recovery/retry must always reflect
# the parent's *current* actual lifecycle (task-4-review-report.md I4) ---


def _submit_test_oto(handler: SimulatedExecutionHandler, client_order_id: str = "parent-1"):
    return handler.submit_oto(
        client_order_id=client_order_id,
        symbol=SYMBOL,
        quantity=10.0,
        limit_price=100.0,
        time_in_force="day",
        stop_price=90.0,
        child_order_type="stop",
        child_limit_price=None,
    )


def test_mutating_the_returned_oto_result_does_not_affect_recover_or_retry():
    handler = _handler()
    result = _submit_test_oto(handler)

    result.broker_order_id = "corrupted-broker-id"
    result.status = "filled"
    result.filled_quantity = 10.0

    recovered = handler.recover_oto(client_order_id="parent-1")
    assert recovered.broker_order_id != "corrupted-broker-id"
    assert recovered.status == "submitted"
    assert recovered.filled_quantity == 0.0

    retried = _submit_test_oto(handler)
    assert retried.broker_order_id != "corrupted-broker-id"
    assert retried.status == "submitted"
    assert retried.filled_quantity == 0.0

    parent = handler.get_order("parent-1")
    assert parent.broker_order_id == "sim-broker-parent-1"
    assert parent.status == OrderStatus.SUBMITTED


def test_mutating_the_returned_oto_result_does_not_affect_actual_orders():
    handler = _handler()
    result = _submit_test_oto(handler)
    result.status = "canceled"

    assert handler.get_order("parent-1").status == OrderStatus.SUBMITTED
    assert handler.get_order(result.child.child_client_order_id).status == OrderStatus.HELD


def test_replacing_the_nested_child_wholesale_does_not_affect_recover_or_retry():
    handler = _handler()
    result = _submit_test_oto(handler)
    original_child_broker_id = result.child.broker_child_order_id

    corrupted_child = ResolvedChildEvidence(
        child_client_order_id=result.child.child_client_order_id,
        broker_child_order_id="corrupted-broker-child",
        symbol=SYMBOL,
        side="sell",
        quantity=999_999,
        quantity_scale=6,
        stop_price=1,
        price_scale=2,
        order_type="stop",
        limit_price=None,
        time_in_force="day",
        status="filled",
        evidence="corrupted",
    )
    result.child = corrupted_child

    recovered = handler.recover_oto(client_order_id="parent-1")
    assert recovered.child.broker_child_order_id == original_child_broker_id
    assert recovered.child.status == "held"

    retried = _submit_test_oto(handler)
    assert retried.child.broker_child_order_id == original_child_broker_id
    assert retried.child.status == "held"


def test_recover_oto_preserves_the_exact_recorded_submission_pair_after_a_full_fill():
    handler = _handler()
    _submit_test_oto(handler)
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))

    assert handler.get_order("parent-1").status == OrderStatus.FILLED
    recovered = handler.recover_oto(client_order_id="parent-1")
    assert recovered.status == "submitted"
    assert recovered.filled_quantity == 0.0


def test_submit_oto_identical_retry_preserves_the_recorded_pair_after_a_full_fill():
    handler = _handler()
    _submit_test_oto(handler)
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=1000))

    assert handler.get_order("parent-1").status == OrderStatus.FILLED
    retried = _submit_test_oto(handler)
    assert retried.status == "submitted"
    assert retried.filled_quantity == 0.0


def test_recover_oto_preserves_the_recorded_pair_after_a_partial_fill():
    handler = _handler()
    _submit_test_oto(handler)
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=4))

    assert handler.get_order("parent-1").status == OrderStatus.PARTIALLY_FILLED
    recovered = handler.recover_oto(client_order_id="parent-1")
    assert recovered.status == "submitted"
    assert recovered.filled_quantity == 0.0


def test_partial_oto_parent_fill_activates_exact_quantity_matched_child():
    handler = _handler()
    result = _submit_test_oto(handler)
    handler.on_bar(_bar(start=T0, end=T1, open_=100, high=101, low=99, close=100.5, volume=4))
    parent = handler.get_order("parent-1")
    child = handler.get_order(result.child.child_client_order_id)
    assert parent.status == OrderStatus.PARTIALLY_FILLED
    assert parent.filled_quantity == pytest.approx(4.0)
    assert child.status == OrderStatus.SUBMITTED
    assert child.quantity == pytest.approx(4.0)
    assert child.filled_quantity == pytest.approx(0.0)
    handler.on_bar(_bar(start=T1, end=T2, open_=100, high=101, low=99, close=100.5, volume=6))
    parent = handler.get_order("parent-1")
    child = handler.get_order(result.child.child_client_order_id)
    assert parent.status == OrderStatus.FILLED
    assert parent.filled_quantity == pytest.approx(10.0)
    assert child.status == OrderStatus.SUBMITTED
    assert child.quantity == pytest.approx(10.0)
    assert child.filled_quantity == pytest.approx(0.0)


@pytest.mark.parametrize("bad_id", ("parent\n1", "parent\t1", "parent\x001"))
def test_submit_oto_rejects_internal_whitespace_and_control_characters_in_ids(bad_id):
    handler = _handler()
    with pytest.raises(ValueError):
        _submit_test_oto(handler, client_order_id=bad_id)
    assert handler.list_open_orders() == []


def test_corrupted_internal_parent_order_relationship_fails_closed_on_recovery():
    handler = _handler()
    _submit_test_oto(handler)
    corrupted_parent = handler.get_order("parent-1").model_copy(update={"symbol": "QQQ"})
    handler._orders["parent-1"] = corrupted_parent  # simulate impossible internal corruption

    with pytest.raises(ValueError):
        handler.recover_oto(client_order_id="parent-1")
    with pytest.raises(ValueError):
        _submit_test_oto(handler)
