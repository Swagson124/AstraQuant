"""Tests for tradebot.backtest.portfolio.PortfolioLedger: exact,
integer-scaled cash/FIFO-lot accounting and broker-shaped
AccountInfo/Position/EquityPoint snapshots.

Includes RED-turned-GREEN reproductions for the three independently
reproduced first-implementation failures (atomicity on an out-of-domain
realized_pnl, an undetected SELL-driven negative cash, and ambient-Decimal-
context dependence), plus coverage for every other remediation requirement:
the exact 8-place signed-64-bit domain, hostile/nonfinite/subclass input,
every `decimal` rounding mode, unsafe `model_construct` bypasses, residual
conservation, failure atomicity, `mark()`'s `EquityPoint` return, histories,
strategy isolation, stable ordering, and `python -O` parity.
"""

from __future__ import annotations

import decimal
import math
import subprocess
import sys
import textwrap
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from tradebot.backtest.config import BacktestConfig, CostConfig
from tradebot.backtest.models import EquityPoint
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.core.models import Bar, Fill, OrderSide
from tradebot.core.scaled_decimal import (
    MAX_SCALED_INT,
    MAX_SUPPORTED_SCALE,
    from_scaled_int,
)
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit

ONE_MIN = Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)
NOW = datetime(2026, 6, 15, 14, 30, tzinfo=UTC)
STRATEGY = "spy_mean_reversion"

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


class _HostileDecimalSubclass(Decimal):
    """A Decimal subclass -- used to prove every commission/config
    conversion here rejects it outright rather than silently accepting its
    exponent."""


_HOSTILE_TINY_EXPONENT = Decimal("1E-999999999")
_HOSTILE_HUGE_EXPONENT = Decimal("1E+999999999")


def _config(starting_cash: str = "100000") -> BacktestConfig:
    return BacktestConfig(starting_cash=Decimal(starting_cash))


def _fill(**overrides) -> Fill:
    defaults = dict(
        client_order_id="client-1",
        fill_id="fill-1",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        price=100.0,
        filled_at=NOW,
    )
    defaults.update(overrides)
    return Fill(**defaults)


def _bar(symbol: str, end: datetime, close: float) -> Bar:
    return Bar(
        symbol=symbol,
        timeframe=ONE_MIN,
        start=end - ONE_MIN.nominal_duration,
        end=end,
        open=close,
        high=close + 1,
        low=close - 1,
        close=close,
        volume=10.0,
    )


def _state_snapshot(ledger: PortfolioLedger, at: datetime) -> tuple:
    return (
        ledger.account_info(at),
        ledger.positions(),
        ledger.round_trip_trades,
        ledger.applied_fill_ids,
    )


# --- entry debit ---


def test_buy_fill_debits_cash_by_notional_plus_commission():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(side=OrderSide.BUY, quantity=10.0, price=100.0), Decimal("1.00"), strategy_id=STRATEGY
    )
    info = ledger.account_info(NOW)
    assert info.cash == pytest.approx(100000.0 - 1000.0 - 1.0)


def test_buy_fill_opens_a_position():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(side=OrderSide.BUY, quantity=10.0, price=100.0), Decimal("0"), strategy_id=STRATEGY
    )
    positions = ledger.positions()
    assert len(positions) == 1
    assert positions[0].symbol == "SPY"
    assert positions[0].quantity == pytest.approx(10.0)
    assert positions[0].avg_entry_price == pytest.approx(100.0)


def test_buy_returns_no_round_trip_trades():
    ledger = PortfolioLedger(_config())
    result = ledger.apply_fill(
        _fill(side=OrderSide.BUY, quantity=10.0, price=100.0), Decimal("0"), strategy_id=STRATEGY
    )
    assert result == ()


# --- exit credit ---


def test_full_exit_credits_cash_by_notional_minus_commission():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=10.0, price=100.0),
        Decimal("1.00"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="exit",
            side=OrderSide.SELL,
            quantity=10.0,
            price=110.0,
            filled_at=NOW + timedelta(minutes=5),
        ),
        Decimal("2.00"),
        strategy_id=STRATEGY,
    )
    info = ledger.account_info(NOW + timedelta(minutes=5))
    expected_cash = 100000.0 - 1000.0 - 1.0 + 1100.0 - 2.0
    assert info.cash == pytest.approx(expected_cash)


def test_full_exit_closes_the_position():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=10.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="exit",
            side=OrderSide.SELL,
            quantity=10.0,
            price=110.0,
            filled_at=NOW + timedelta(minutes=5),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    assert ledger.positions() == ()


def test_full_exit_produces_one_round_trip_trade_both_legs_net_of_commission():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=10.0, price=100.0),
        Decimal("1.00"),
        strategy_id=STRATEGY,
    )
    trades = ledger.apply_fill(
        _fill(
            fill_id="exit",
            side=OrderSide.SELL,
            quantity=10.0,
            price=110.0,
            filled_at=NOW + timedelta(minutes=5),
        ),
        Decimal("2.00"),
        strategy_id=STRATEGY,
    )
    assert len(trades) == 1
    trade = trades[0]
    assert trade.strategy_id == STRATEGY
    assert trade.symbol == "SPY"
    assert trade.quantity == pytest.approx(10.0)
    assert trade.entry_price == pytest.approx(100.0)
    assert trade.exit_price == pytest.approx(110.0)
    assert trade.entry_commission == Decimal("1.00")
    assert trade.exit_commission == Decimal("2.00")
    # gross = (110-100)*10 = 100; net of both legs' commissions: 100 - 1 - 2 = 97
    assert trade.realized_pnl == Decimal("97.00")


# --- FIFO partial / multi-lot exits ---


def test_partial_exit_leaves_remaining_lot_open():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=10.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    trades = ledger.apply_fill(
        _fill(
            fill_id="exit",
            side=OrderSide.SELL,
            quantity=4.0,
            price=110.0,
            filled_at=NOW + timedelta(minutes=5),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    assert len(trades) == 1
    assert trades[0].quantity == pytest.approx(4.0)
    positions = ledger.positions()
    assert len(positions) == 1
    assert positions[0].quantity == pytest.approx(6.0)
    assert positions[0].avg_entry_price == pytest.approx(100.0)


def test_multi_lot_exit_matches_fifo_order_across_two_entries():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry-1", side=OrderSide.BUY, quantity=5.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="entry-2",
            side=OrderSide.BUY,
            quantity=5.0,
            price=105.0,
            filled_at=NOW + timedelta(minutes=1),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    trades = ledger.apply_fill(
        _fill(
            fill_id="exit",
            side=OrderSide.SELL,
            quantity=8.0,
            price=110.0,
            filled_at=NOW + timedelta(minutes=5),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    assert len(trades) == 2
    first, second = trades
    assert first.entry_price == pytest.approx(100.0)
    assert first.quantity == pytest.approx(5.0)
    assert second.entry_price == pytest.approx(105.0)
    assert second.quantity == pytest.approx(3.0)
    positions = ledger.positions()
    assert len(positions) == 1
    assert positions[0].quantity == pytest.approx(2.0)
    assert positions[0].avg_entry_price == pytest.approx(105.0)


def test_multi_lot_exit_splits_commission_exactly_across_round_trips():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry-1", side=OrderSide.BUY, quantity=5.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="entry-2",
            side=OrderSide.BUY,
            quantity=5.0,
            price=100.0,
            filled_at=NOW + timedelta(minutes=1),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    trades = ledger.apply_fill(
        _fill(
            fill_id="exit",
            side=OrderSide.SELL,
            quantity=10.0,
            price=110.0,
            filled_at=NOW + timedelta(minutes=5),
        ),
        Decimal("3.00"),
        strategy_id=STRATEGY,
    )
    assert len(trades) == 2
    total_exit_commission = trades[0].exit_commission + trades[1].exit_commission
    assert total_exit_commission == Decimal("3.00")


# =====================================================================
# avg_entry_price: exact quantity-weighted average of fill price units,
# excluding pessimistic BUY-notional rounding and commission
# =====================================================================


def test_avg_entry_price_excludes_pessimistic_buy_notional_rounding():
    """A fractional-quantity BUY whose notional must round CEIL (favoring
    the ledger, never the trader) must not leak that rounding into the
    reported avg_entry_price -- it must be exactly the fill's own price."""
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(side=OrderSide.BUY, quantity=0.5, price=0.00000003),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    positions = ledger.positions()
    assert len(positions) == 1
    assert positions[0].avg_entry_price == pytest.approx(0.00000003)


def test_avg_entry_price_is_quantity_weighted_across_partial_lots():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry-1", side=OrderSide.BUY, quantity=1.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="entry-2",
            side=OrderSide.BUY,
            quantity=3.0,
            price=200.0,
            filled_at=NOW + timedelta(minutes=1),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    positions = ledger.positions()
    assert len(positions) == 1
    # weighted average: (1*100 + 3*200) / 4 = 175
    assert positions[0].avg_entry_price == pytest.approx(175.0)


def test_avg_entry_price_is_quantity_weighted_across_strategies_for_the_same_symbol():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="a-entry", side=OrderSide.BUY, quantity=1.0, price=100.0),
        Decimal("0"),
        strategy_id="strategy-a",
    )
    ledger.apply_fill(
        _fill(
            fill_id="b-entry",
            side=OrderSide.BUY,
            quantity=1.0,
            price=300.0,
            filled_at=NOW + timedelta(minutes=1),
        ),
        Decimal("0"),
        strategy_id="strategy-b",
    )
    positions = ledger.positions()
    assert len(positions) == 1
    assert positions[0].quantity == pytest.approx(2.0)
    # weighted average across strategies (positions() has no strategy dimension): (100+300)/2 = 200
    assert positions[0].avg_entry_price == pytest.approx(200.0)


def test_avg_entry_price_boundary_conversion_produces_a_finite_core_valid_float():
    """The final int-division-then-from_scaled_int boundary at Position
    construction must never itself produce a non-finite or otherwise
    core-model-invalid float."""
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(side=OrderSide.BUY, quantity=0.5, price=0.00000003),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    positions = ledger.positions()
    assert math.isfinite(positions[0].avg_entry_price)
    assert positions[0].avg_entry_price > 0


# --- realized / unrealized P&L, equity ---


def test_mark_updates_unrealized_equity_for_open_position():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(side=OrderSide.BUY, quantity=10.0, price=100.0), Decimal("0"), strategy_id=STRATEGY
    )
    ledger.mark(_bar("SPY", NOW + timedelta(minutes=1), close=110.0))
    info = ledger.account_info(NOW + timedelta(minutes=1))
    # cash after buy = 100000 - 1000 = 99000; unrealized = 10 * 110 = 1100
    assert info.equity == pytest.approx(99000.0 + 1100.0)
    positions = ledger.positions()
    assert positions[0].current_price == pytest.approx(110.0)


def test_equity_with_no_position_equals_cash():
    ledger = PortfolioLedger(_config())
    info = ledger.account_info(NOW)
    assert info.equity == pytest.approx(100000.0)
    assert info.cash == pytest.approx(100000.0)


def test_conservation_equity_equals_starting_cash_plus_realized_plus_unrealized_minus_open_costs():
    ledger = PortfolioLedger(_config("100000"))
    ledger.apply_fill(
        _fill(fill_id="entry-1", side=OrderSide.BUY, quantity=10.0, price=100.0),
        Decimal("1.00"),
        strategy_id=STRATEGY,
    )
    trades = ledger.apply_fill(
        _fill(
            fill_id="exit-partial",
            side=OrderSide.SELL,
            quantity=4.0,
            price=110.0,
            filled_at=NOW + timedelta(minutes=5),
        ),
        Decimal("0.40"),
        strategy_id=STRATEGY,
    )
    ledger.mark(_bar("SPY", NOW + timedelta(minutes=6), close=120.0))
    info = ledger.account_info(NOW + timedelta(minutes=6))

    realized = sum((trade.realized_pnl for trade in trades), Decimal("0"))
    remaining_qty = 6.0
    remaining_entry_price = 100.0
    unrealized = (120.0 - remaining_entry_price) * remaining_qty
    open_entry_commission_alloc = Decimal("1.00") * Decimal("6") / Decimal("10")

    expected_equity = (
        Decimal("100000") + realized + Decimal(str(unrealized)) - open_entry_commission_alloc
    )
    assert Decimal(str(info.equity)) == pytest.approx(expected_equity)


# --- duplicate fills ---


def test_duplicate_fill_id_is_rejected_and_does_not_mutate_state():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(_fill(fill_id="dup"), Decimal("0"), strategy_id=STRATEGY)
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(fill_id="dup"), Decimal("0"), strategy_id=STRATEGY)
    positions = ledger.positions()
    assert len(positions) == 1
    assert positions[0].quantity == pytest.approx(10.0)


# --- oversells ---


def test_oversell_beyond_open_quantity_is_rejected():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=5.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(
                fill_id="exit",
                side=OrderSide.SELL,
                quantity=6.0,
                price=110.0,
                filled_at=NOW + timedelta(minutes=1),
            ),
            Decimal("0"),
            strategy_id=STRATEGY,
        )


def test_sell_with_no_open_lots_is_rejected():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(side=OrderSide.SELL, quantity=1.0, price=100.0),
            Decimal("0"),
            strategy_id=STRATEGY,
        )


def test_oversell_across_strategies_is_scoped_per_strategy():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=5.0, price=100.0),
        Decimal("0"),
        strategy_id="strategy-a",
    )
    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(
                fill_id="exit",
                side=OrderSide.SELL,
                quantity=1.0,
                price=100.0,
                filled_at=NOW + timedelta(minutes=1),
            ),
            Decimal("0"),
            strategy_id="strategy-b",
        )


# --- negative cash ---


def test_buy_that_would_leave_cash_negative_is_rejected():
    ledger = PortfolioLedger(_config("1000"))
    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(side=OrderSide.BUY, quantity=100.0, price=100.0),
            Decimal("0"),
            strategy_id=STRATEGY,
        )
    info = ledger.account_info(NOW)
    assert info.cash == pytest.approx(1000.0)
    assert ledger.positions() == ()


def test_buy_exactly_exhausting_cash_is_accepted():
    ledger = PortfolioLedger(_config("1000"))
    ledger.apply_fill(
        _fill(side=OrderSide.BUY, quantity=10.0, price=100.0), Decimal("0"), strategy_id=STRATEGY
    )
    info = ledger.account_info(NOW)
    assert info.cash == pytest.approx(0.0)


@pytest.mark.parametrize("second_strategy", (STRATEGY, "second_strategy_same_symbol"))
def test_buy_rejects_aggregate_symbol_quantity_overflow_atomically(second_strategy):
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="large-1", quantity=50_000_000_000.0, price=0.00000001),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    before = _state_snapshot(ledger, NOW + timedelta(minutes=1))

    with pytest.raises(ValueError, match="aggregate open quantity"):
        ledger.apply_fill(
            _fill(
                client_order_id="large-client-2",
                fill_id="large-2",
                quantity=50_000_000_000.0,
                price=0.00000001,
                filled_at=NOW + timedelta(minutes=1),
            ),
            Decimal("0"),
            strategy_id=second_strategy,
        )

    assert _state_snapshot(ledger, NOW + timedelta(minutes=1)) == before


# --- stable ordering ---


def test_positions_are_ordered_by_symbol_regardless_of_fill_order():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="qqq", symbol="QQQ", side=OrderSide.BUY, quantity=1.0, price=10.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="spy",
            symbol="SPY",
            side=OrderSide.BUY,
            quantity=1.0,
            price=10.0,
            filled_at=NOW + timedelta(minutes=1),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    positions = ledger.positions()
    assert [position.symbol for position in positions] == ["QQQ", "SPY"]


def test_round_trip_trades_and_applied_fill_ids_are_in_stable_application_order():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="b1", symbol="QQQ", side=OrderSide.BUY, quantity=1.0, price=10.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="b2",
            symbol="SPY",
            side=OrderSide.BUY,
            quantity=1.0,
            price=10.0,
            filled_at=NOW + timedelta(minutes=1),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="s1",
            symbol="QQQ",
            side=OrderSide.SELL,
            quantity=1.0,
            price=11.0,
            filled_at=NOW + timedelta(minutes=2),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="s2",
            symbol="SPY",
            side=OrderSide.SELL,
            quantity=1.0,
            price=11.0,
            filled_at=NOW + timedelta(minutes=3),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    assert ledger.applied_fill_ids == ("b1", "b2", "s1", "s2")
    assert [trade.symbol for trade in ledger.round_trip_trades] == ["QQQ", "SPY"]


def test_account_info_rejects_naive_at():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.account_info(datetime(2026, 6, 15, 14, 30))


def test_account_info_rejects_at_before_last_event():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(_fill(filled_at=NOW), Decimal("0"), strategy_id=STRATEGY)
    with pytest.raises(ValueError):
        ledger.account_info(NOW - timedelta(minutes=1))


def test_apply_fill_rejects_out_of_order_filled_at():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(_fill(fill_id="first", filled_at=NOW), Decimal("0"), strategy_id=STRATEGY)
    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(fill_id="second", filled_at=NOW - timedelta(minutes=1)),
            Decimal("0"),
            strategy_id=STRATEGY,
        )


def test_mark_rejects_out_of_order_bar_end():
    ledger = PortfolioLedger(_config())
    ledger.mark(_bar("SPY", NOW, close=100.0))
    with pytest.raises(ValueError):
        ledger.mark(_bar("SPY", NOW - timedelta(minutes=1), close=100.0))


def test_mark_ordering_is_per_symbol_while_global_clock_does_not_regress():
    ledger = PortfolioLedger(_config())
    spy_end = NOW + timedelta(minutes=2)
    qqq_end = NOW + timedelta(minutes=1)

    ledger.mark(_bar("SPY", spy_end, close=100.0))
    qqq_point = ledger.mark(_bar("QQQ", qqq_end, close=200.0))

    assert qqq_point.at == qqq_end
    assert ledger.account_info(spy_end).equity == pytest.approx(100000.0)
    with pytest.raises(ValueError):
        ledger.mark(_bar("QQQ", NOW, close=199.0))


# --- invalid input ---


def test_apply_fill_rejects_non_fill():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill("not-a-fill", Decimal("0"), strategy_id=STRATEGY)  # type: ignore[arg-type]


def test_apply_fill_rejects_empty_strategy_id():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(), Decimal("0"), strategy_id=" ")


def test_apply_fill_rejects_non_canonical_strategy_id():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(), Decimal("0"), strategy_id=" padded ")


def test_apply_fill_rejects_negative_commission():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(), Decimal("-0.01"), strategy_id=STRATEGY)


def test_apply_fill_rejects_non_finite_commission():
    ledger = PortfolioLedger(_config())
    for bad_commission in (Decimal("Infinity"), Decimal("-Infinity"), Decimal("NaN")):
        with pytest.raises(ValueError):
            ledger.apply_fill(_fill(), bad_commission, strategy_id=STRATEGY)


def test_mark_rejects_non_bar():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.mark("not-a-bar")  # type: ignore[arg-type]


# =====================================================================
# RED reproductions (first-implementation failures) -- now GREEN
# =====================================================================


def test_repro_1_realized_pnl_domain_overflow_rejects_atomically_without_removing_the_lot():
    """Reproduction 1: a SELL whose realized_pnl would fall outside the
    signed-64-bit money domain must be rejected before the matched lot is
    ever removed or split -- not after."""
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=1.0, price=0.00000003),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    before = _state_snapshot(ledger, NOW)

    huge_commission = Decimal(MAX_SCALED_INT) / Decimal(10**MAX_SUPPORTED_SCALE)
    assert huge_commission == Decimal("92233720368.54775807")
    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(
                fill_id="exit",
                side=OrderSide.SELL,
                quantity=1.0,
                price=0.00000001,
                filled_at=NOW + timedelta(minutes=1),
            ),
            huge_commission,
            strategy_id=STRATEGY,
        )

    after = _state_snapshot(ledger, NOW)
    assert before == after
    positions = ledger.positions()
    assert len(positions) == 1
    assert positions[0].quantity == pytest.approx(1.0)


def test_repro_2_sell_that_would_drive_cash_negative_is_rejected_before_commit():
    """Reproduction 2: SELL proceeds minus commission driving cash negative
    must reject the fill outright, not be accepted and surface only later
    at account_info()."""
    ledger = PortfolioLedger(_config("10.00"))
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=1.0, price=1.00),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    before = _state_snapshot(ledger, NOW)

    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(
                fill_id="exit",
                side=OrderSide.SELL,
                quantity=1.0,
                price=1.00,
                filled_at=NOW + timedelta(minutes=1),
            ),
            Decimal("20.00"),
            strategy_id=STRATEGY,
        )

    after = _state_snapshot(ledger, NOW)
    assert before == after
    info = ledger.account_info(NOW)
    assert info.cash == pytest.approx(9.00)
    assert info.cash >= 0.0


def test_repro_3_ordinary_buy_notional_survives_hostile_decimal_context():
    """Reproduction 3: an ordinary BUY's notional arithmetic must not raise
    under a caller-hostile ambient Decimal context (precision 1, Inexact
    and Rounded trapped)."""
    ledger = PortfolioLedger(_config())
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ledger.apply_fill(
            _fill(side=OrderSide.BUY, quantity=3.0, price=33.33333333),
            Decimal("0.01"),
            strategy_id=STRATEGY,
        )
    info = ledger.account_info(NOW)
    assert info.cash == pytest.approx(100000.0 - 3 * 33.33333333 - 0.01)


def test_repro_4_sell_that_would_push_cash_above_max_scaled_int_is_rejected_atomically():
    """Reproduction 4 (independent probe): starting at exactly
    MAX_SCALED_INT, a BUY then a SELL whose proceeds would push cash to
    MAX_SCALED_INT + 2 must be rejected atomically -- both fills' worth of
    state (the lot, cash) must never be committed -- not accepted only to
    have `account_info()` raise afterward."""
    starting_cash = from_scaled_int(MAX_SCALED_INT, MAX_SUPPORTED_SCALE)
    ledger = PortfolioLedger(_config(str(starting_cash)))
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=1.0, price=0.00000001),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    before = _state_snapshot(ledger, NOW)

    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(
                fill_id="exit",
                side=OrderSide.SELL,
                quantity=1.0,
                price=0.00000003,
                filled_at=NOW + timedelta(minutes=1),
            ),
            Decimal("0"),
            strategy_id=STRATEGY,
        )

    after = _state_snapshot(ledger, NOW)
    assert before == after
    # account_info() must not raise: the ledger's own cash never left the domain.
    info = ledger.account_info(NOW)
    assert info.cash == pytest.approx(float(starting_cash))
    positions = ledger.positions()
    assert len(positions) == 1
    assert positions[0].quantity == pytest.approx(1.0)


# =====================================================================
# MAX_SUPPORTED_SCALE domain
# =====================================================================


def test_max_supported_scale_is_eight():
    assert MAX_SUPPORTED_SCALE == 8


# =====================================================================
# >8-place float-derived values
# =====================================================================


def test_buy_price_with_more_than_eight_fractional_places_is_rejected():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(side=OrderSide.BUY, quantity=1.0, price=0.1 + 0.2),
            Decimal("0"),
            strategy_id=STRATEGY,
        )


def test_buy_quantity_with_more_than_eight_fractional_places_is_rejected():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(side=OrderSide.BUY, quantity=0.1 + 0.2, price=100.0),
            Decimal("0"),
            strategy_id=STRATEGY,
        )


def test_sell_price_with_more_than_eight_fractional_places_is_rejected_and_lot_survives():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=10.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    before = _state_snapshot(ledger, NOW)
    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(
                fill_id="exit",
                side=OrderSide.SELL,
                quantity=1.0,
                price=0.1 + 0.2,
                filled_at=NOW + timedelta(minutes=1),
            ),
            Decimal("0"),
            strategy_id=STRATEGY,
        )
    assert before == _state_snapshot(ledger, NOW)


def test_mark_close_with_more_than_eight_fractional_places_is_rejected():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.mark(_bar("SPY", NOW, close=0.1 + 0.2))


def test_buy_price_at_exactly_eight_fractional_places_is_accepted():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(side=OrderSide.BUY, quantity=1.0, price=100.00000001),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    assert ledger.positions()[0].avg_entry_price == pytest.approx(100.00000001)


@pytest.mark.parametrize("bad_price", [0.0, -1.0, float("nan"), float("inf"), float("-inf")])
def test_fill_price_nonfinite_or_nonpositive_is_rejected(bad_price):
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(
            Fill.model_construct(
                client_order_id="c",
                fill_id="f",
                symbol="SPY",
                side=OrderSide.BUY,
                quantity=1.0,
                price=bad_price,
                filled_at=NOW,
            ),
            Decimal("0"),
            strategy_id=STRATEGY,
        )


@pytest.mark.parametrize("bad_quantity", [0.0, -1.0, float("nan"), float("inf"), float("-inf")])
def test_fill_quantity_nonfinite_or_nonpositive_is_rejected(bad_quantity):
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(
            Fill.model_construct(
                client_order_id="c",
                fill_id="f",
                symbol="SPY",
                side=OrderSide.BUY,
                quantity=bad_quantity,
                price=1.0,
                filled_at=NOW,
            ),
            Decimal("0"),
            strategy_id=STRATEGY,
        )


@pytest.mark.parametrize("bad_close", [float("nan"), float("inf"), float("-inf"), 0.0, -1.0])
def test_bar_close_nonfinite_or_nonpositive_is_rejected(bad_close):
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.mark(
            Bar.model_construct(
                symbol="SPY",
                timeframe=ONE_MIN,
                start=NOW - ONE_MIN.nominal_duration,
                end=NOW,
                open=bad_close if math.isfinite(bad_close) else 1.0,
                high=bad_close if math.isfinite(bad_close) else 1.0,
                low=bad_close if math.isfinite(bad_close) else 1.0,
                close=bad_close,
                volume=1.0,
                is_partial=False,
            )
        )


# =====================================================================
# hostile / nonfinite / subclass commission
# =====================================================================


def test_commission_rejects_decimal_subclass():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(), _HostileDecimalSubclass("1.00"), strategy_id=STRATEGY)


def test_commission_rejects_non_decimal_types():
    ledger = PortfolioLedger(_config())
    for bad in (1.0, "1.00", 1, True, None):
        with pytest.raises(ValueError):
            ledger.apply_fill(_fill(), bad, strategy_id=STRATEGY)  # type: ignore[arg-type]


def test_commission_rejects_negative_zero():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(), Decimal("-0"), strategy_id=STRATEGY)


def test_commission_rejects_more_than_eight_fractional_places():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(), Decimal("0.123456789"), strategy_id=STRATEGY)


def test_commission_rejects_hostile_tiny_exponent():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(), _HOSTILE_TINY_EXPONENT, strategy_id=STRATEGY)


def test_commission_rejects_hostile_huge_exponent():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(), _HOSTILE_HUGE_EXPONENT, strategy_id=STRATEGY)


def test_commission_rejects_magnitude_that_overflows_signed_64_bit():
    ledger = PortfolioLedger(_config())
    too_big = Decimal(MAX_SCALED_INT + 1) / Decimal(10**MAX_SUPPORTED_SCALE)
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(), too_big, strategy_id=STRATEGY)


def test_commission_accepts_large_bounded_magnitude_near_the_signed_64_bit_domain_edge():
    # The signed-64-bit domain's edge (~92233720368.54775807) cannot itself
    # be reached end-to-end through apply_fill's own cash math (starting_cash
    # is bounded to that same edge, leaving no room for a nonzero notional
    # on top of an edge-sized commission) -- so this proves a commission
    # deep in the large-magnitude region, well beyond ordinary use, is still
    # accepted rather than mistakenly rejected as "hostile magnitude".
    boundary = Decimal(MAX_SCALED_INT) / Decimal(10**MAX_SUPPORTED_SCALE)
    large_commission = Decimal("46116860184.27387903")
    ledger = PortfolioLedger(_config(str(boundary)))
    ledger.apply_fill(
        _fill(side=OrderSide.BUY, quantity=1.0, price=1.0), large_commission, strategy_id=STRATEGY
    )
    positions = ledger.positions()
    assert positions[0].quantity == pytest.approx(1.0)


# =====================================================================
# Fill/Bar string identities: nonempty and canonical (unstripped-equal)
# =====================================================================


def test_apply_fill_rejects_empty_client_order_id():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(client_order_id=""), Decimal("0"), strategy_id=STRATEGY)


def test_apply_fill_rejects_whitespace_only_client_order_id():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(client_order_id="   "), Decimal("0"), strategy_id=STRATEGY)


def test_apply_fill_rejects_non_canonical_client_order_id():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(client_order_id=" padded "), Decimal("0"), strategy_id=STRATEGY)


def test_apply_fill_rejects_empty_fill_id():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(fill_id=""), Decimal("0"), strategy_id=STRATEGY)


def test_apply_fill_rejects_non_canonical_fill_id():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(fill_id=" padded "), Decimal("0"), strategy_id=STRATEGY)


def test_apply_fill_rejects_empty_symbol_and_creates_no_position():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(symbol=""), Decimal("0"), strategy_id=STRATEGY)
    assert ledger.positions() == ()


def test_apply_fill_rejects_whitespace_only_symbol():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(symbol="   "), Decimal("0"), strategy_id=STRATEGY)


def test_apply_fill_rejects_non_canonical_symbol():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.apply_fill(_fill(symbol=" SPY "), Decimal("0"), strategy_id=STRATEGY)


def test_apply_fill_rejecting_bad_symbol_leaves_state_unchanged():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=1.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    before = _state_snapshot(ledger, NOW)
    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(
                fill_id="bad",
                symbol="",
                side=OrderSide.BUY,
                quantity=1.0,
                price=100.0,
                filled_at=NOW + timedelta(minutes=1),
            ),
            Decimal("0"),
            strategy_id=STRATEGY,
        )
    assert before == _state_snapshot(ledger, NOW)


def test_mark_rejects_empty_symbol():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.mark(_bar("", NOW, close=100.0))


def test_mark_rejects_non_canonical_symbol():
    ledger = PortfolioLedger(_config())
    with pytest.raises(ValueError):
        ledger.mark(_bar(" SPY ", NOW, close=100.0))


# =====================================================================
# hostile Decimal context and every rounding mode
# =====================================================================


@pytest.mark.parametrize("rounding_mode", _ALL_ROUNDING_MODES)
def test_full_round_trip_is_context_independent_under_every_rounding_mode(rounding_mode):
    baseline = PortfolioLedger(_config())
    baseline.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=7.0, price=33.33333333),
        Decimal("1.23456789"),
        strategy_id=STRATEGY,
    )
    baseline.mark(_bar("SPY", NOW + timedelta(minutes=1), close=40.00000001))
    baseline_trades = baseline.apply_fill(
        _fill(
            fill_id="exit",
            side=OrderSide.SELL,
            quantity=7.0,
            price=44.44444444,
            filled_at=NOW + timedelta(minutes=2),
        ),
        Decimal("0.00000001"),
        strategy_id=STRATEGY,
    )
    baseline_info = baseline.account_info(NOW + timedelta(minutes=2))

    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.rounding = rounding_mode
        for trap in (decimal.Inexact, decimal.Rounded, decimal.Subnormal, decimal.Clamped):
            ctx.traps[trap] = True

        hostile = PortfolioLedger(_config())
        hostile.apply_fill(
            _fill(fill_id="entry", side=OrderSide.BUY, quantity=7.0, price=33.33333333),
            Decimal("1.23456789"),
            strategy_id=STRATEGY,
        )
        hostile.mark(_bar("SPY", NOW + timedelta(minutes=1), close=40.00000001))
        hostile_trades = hostile.apply_fill(
            _fill(
                fill_id="exit",
                side=OrderSide.SELL,
                quantity=7.0,
                price=44.44444444,
                filled_at=NOW + timedelta(minutes=2),
            ),
            Decimal("0.00000001"),
            strategy_id=STRATEGY,
        )
        hostile_info = hostile.account_info(NOW + timedelta(minutes=2))

    assert hostile_trades == baseline_trades
    assert hostile_info == baseline_info


def test_mark_and_account_info_are_context_independent():
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ledger = PortfolioLedger(_config())
        ledger.apply_fill(
            _fill(side=OrderSide.BUY, quantity=10.0, price=100.0),
            Decimal("0"),
            strategy_id=STRATEGY,
        )
        point = ledger.mark(_bar("SPY", NOW + timedelta(minutes=1), close=123.45678901))
        info = ledger.account_info(NOW + timedelta(minutes=1))
    assert point.equity == pytest.approx(Decimal(str(info.equity)))


# =====================================================================
# unsafe model_construct input
# =====================================================================


def test_portfolio_ledger_rejects_unsafe_backtest_config_top_level_field():
    hostile_config = BacktestConfig.model_construct(
        starting_cash=_HostileDecimalSubclass("100000"),
        currency="USD",
        annualization_factor=252,
        costs=CostConfig(),
    )
    with pytest.raises(ValueError):
        PortfolioLedger(hostile_config)


def test_portfolio_ledger_rejects_unsafe_backtest_config_nested_field():
    hostile_costs = CostConfig.model_construct(
        half_spread_bps=_HostileDecimalSubclass("1"),
        slippage_bps=Decimal("2"),
        commission_per_order=Decimal("0"),
        commission_per_unit=Decimal("0"),
        commission_minimum=Decimal("0"),
    )
    hostile_config = BacktestConfig.model_construct(
        starting_cash=Decimal("100000"),
        currency="USD",
        annualization_factor=252,
        costs=hostile_costs,
    )
    with pytest.raises(ValueError):
        PortfolioLedger(hostile_config)


def test_portfolio_ledger_rejects_non_backtest_config():
    with pytest.raises(ValueError):
        PortfolioLedger("not-a-config")  # type: ignore[arg-type]


def test_apply_fill_rejects_unsafe_fill_hostile_side():
    ledger = PortfolioLedger(_config())
    hostile_fill = Fill.model_construct(
        client_order_id="c",
        fill_id="f",
        symbol="SPY",
        side="not-a-side",
        quantity=1.0,
        price=1.0,
        filled_at=NOW,
    )
    with pytest.raises(ValueError):
        ledger.apply_fill(hostile_fill, Decimal("0"), strategy_id=STRATEGY)


def test_apply_fill_rejects_unsafe_fill_naive_filled_at():
    ledger = PortfolioLedger(_config())
    hostile_fill = Fill.model_construct(
        client_order_id="c",
        fill_id="f",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=1.0,
        price=1.0,
        filled_at=datetime(2026, 6, 15, 14, 30),
    )
    with pytest.raises(ValueError):
        ledger.apply_fill(hostile_fill, Decimal("0"), strategy_id=STRATEGY)


def test_apply_fill_rejects_unsafe_fill_non_coercible_price():
    ledger = PortfolioLedger(_config())
    hostile_fill = Fill.model_construct(
        client_order_id="c",
        fill_id="f",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=1.0,
        price="not-a-number",
        filled_at=NOW,
    )
    with pytest.raises(ValueError):
        ledger.apply_fill(hostile_fill, Decimal("0"), strategy_id=STRATEGY)


def test_apply_fill_revalidation_coerces_a_decimal_price_into_an_ordinary_float():
    # A Decimal price *is* coercible to a genuine float by Fill's own
    # revalidation -- this is intended normalization, not something to
    # reject (unlike a value, e.g. a non-numeric string, float() itself
    # cannot coerce).
    ledger = PortfolioLedger(_config())
    fill = Fill.model_construct(
        client_order_id="c",
        fill_id="f",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=1.0,
        price=Decimal("100.00"),
        filled_at=NOW,
    )
    ledger.apply_fill(fill, Decimal("0"), strategy_id=STRATEGY)
    assert ledger.positions()[0].avg_entry_price == pytest.approx(100.0)


def test_apply_fill_rejects_non_fill_subclass():
    class _HostileFill(Fill):
        pass

    ledger = PortfolioLedger(_config())
    hostile = _HostileFill.model_construct(
        client_order_id="c",
        fill_id="f",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=1.0,
        price=1.0,
        filled_at=NOW,
    )
    with pytest.raises(ValueError):
        ledger.apply_fill(hostile, Decimal("0"), strategy_id=STRATEGY)


def test_mark_rejects_unsafe_bar_naive_end():
    ledger = PortfolioLedger(_config())
    hostile_bar = Bar.model_construct(
        symbol="SPY",
        timeframe=ONE_MIN,
        start=datetime(2026, 6, 15, 14, 29),
        end=datetime(2026, 6, 15, 14, 30),
        open=1.0,
        high=1.0,
        low=1.0,
        close=1.0,
        volume=1.0,
        is_partial=False,
    )
    with pytest.raises(ValueError):
        ledger.mark(hostile_bar)


def test_mark_rejects_non_bar_subclass():
    class _HostileBar(Bar):
        pass

    ledger = PortfolioLedger(_config())
    hostile = _HostileBar.model_construct(
        symbol="SPY",
        timeframe=ONE_MIN,
        start=NOW - ONE_MIN.nominal_duration,
        end=NOW,
        open=1.0,
        high=1.0,
        low=1.0,
        close=1.0,
        volume=1.0,
        is_partial=False,
    )
    with pytest.raises(ValueError):
        ledger.mark(hostile)


# =====================================================================
# combined partial / multi-lot notional and commission residual
# conservation
# =====================================================================


def test_three_way_multi_lot_exit_conserves_quantity_and_commission_exactly():
    ledger = PortfolioLedger(_config())
    for index, (qty, price) in enumerate([(3.0, 100.0), (3.0, 101.0), (3.0, 102.0)]):
        ledger.apply_fill(
            _fill(
                fill_id=f"entry-{index}",
                side=OrderSide.BUY,
                quantity=qty,
                price=price,
                filled_at=NOW + timedelta(minutes=index),
            ),
            Decimal("0"),
            strategy_id=STRATEGY,
        )
    before_cash = Decimal(str(ledger.account_info(NOW + timedelta(minutes=3)).cash))
    trades = ledger.apply_fill(
        _fill(
            fill_id="exit",
            side=OrderSide.SELL,
            quantity=7.0,
            price=110.11111111,
            filled_at=NOW + timedelta(minutes=10),
        ),
        Decimal("3.33333333"),
        strategy_id=STRATEGY,
    )
    assert len(trades) == 3
    assert sum((t.quantity for t in trades), 0.0) == pytest.approx(7.0)
    assert sum((t.exit_commission for t in trades), Decimal("0")) == Decimal("3.33333333")

    # SELL proceeds use FLOOR: 7 * 110.11111111 = 770.77777777 exactly (no
    # fractional remainder at 8 places), so cash conservation is exact here.
    after_cash = Decimal(str(ledger.account_info(NOW + timedelta(minutes=10)).cash))
    assert after_cash == before_cash + Decimal("770.77777777") - Decimal("3.33333333")


def test_partial_lot_split_conserves_entry_notional_and_commission_exactly():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=10.0, price=33.33333333),
        Decimal("7.77777777"),
        strategy_id=STRATEGY,
    )
    trades_first = ledger.apply_fill(
        _fill(
            fill_id="exit-1",
            side=OrderSide.SELL,
            quantity=3.0,
            price=40.0,
            filled_at=NOW + timedelta(minutes=1),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    trades_second = ledger.apply_fill(
        _fill(
            fill_id="exit-2",
            side=OrderSide.SELL,
            quantity=7.0,
            price=40.0,
            filled_at=NOW + timedelta(minutes=2),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    total_entry_commission_alloc = (
        trades_first[0].entry_commission + trades_second[0].entry_commission
    )
    assert total_entry_commission_alloc == Decimal("7.77777777")


def test_cash_is_exactly_conserved_across_a_full_multi_lot_round_trip():
    starting_cash = Decimal("100000")
    ledger = PortfolioLedger(_config(str(starting_cash)))
    ledger.apply_fill(
        _fill(fill_id="entry-1", side=OrderSide.BUY, quantity=3.0, price=33.33333333),
        Decimal("0.11111111"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="entry-2",
            side=OrderSide.BUY,
            quantity=4.0,
            price=44.44444444,
            filled_at=NOW + timedelta(minutes=1),
        ),
        Decimal("0.22222222"),
        strategy_id=STRATEGY,
    )
    trades = ledger.apply_fill(
        _fill(
            fill_id="exit",
            side=OrderSide.SELL,
            quantity=7.0,
            price=55.55555555,
            filled_at=NOW + timedelta(minutes=2),
        ),
        Decimal("0.33333333"),
        strategy_id=STRATEGY,
    )
    info = ledger.account_info(NOW + timedelta(minutes=2))
    realized_total = sum((t.realized_pnl for t in trades), Decimal("0"))
    # cash conservation: ending cash == starting cash + sum of realized P&L
    # (both entry lots fully closed, so no residual entry commission remains open)
    assert Decimal(str(info.cash)) == pytest.approx(starting_cash + realized_total)


# =====================================================================
# failure atomicity across every public state surface
# =====================================================================


@pytest.mark.parametrize(
    "make_bad_call",
    [
        lambda ledger: ledger.apply_fill(_fill(fill_id="dup"), Decimal("0"), strategy_id=STRATEGY),
        lambda ledger: ledger.apply_fill(
            _fill(
                fill_id="oversell",
                side=OrderSide.SELL,
                quantity=999.0,
                price=100.0,
                filled_at=NOW + timedelta(minutes=1),
            ),
            Decimal("0"),
            strategy_id=STRATEGY,
        ),
        lambda ledger: ledger.apply_fill(
            _fill(
                fill_id="huge-buy",
                side=OrderSide.BUY,
                quantity=999999.0,
                price=999999.0,
                filled_at=NOW + timedelta(minutes=1),
            ),
            Decimal("0"),
            strategy_id=STRATEGY,
        ),
        lambda ledger: ledger.apply_fill(
            _fill(fill_id="bad-commission", filled_at=NOW + timedelta(minutes=1)),
            Decimal("NaN"),
            strategy_id=STRATEGY,
        ),
        lambda ledger: ledger.apply_fill(
            _fill(
                fill_id="out-of-order",
                filled_at=NOW - timedelta(minutes=1),
            ),
            Decimal("0"),
            strategy_id=STRATEGY,
        ),
        lambda ledger: ledger.mark(_bar("SPY", NOW - timedelta(minutes=1), close=100.0)),
        lambda ledger: ledger.mark(_bar("SPY", NOW, close=float("nan"))),
    ],
)
def test_every_rejected_call_leaves_every_public_state_surface_unchanged(make_bad_call):
    ledger = PortfolioLedger(_config("1000"))
    ledger.apply_fill(
        _fill(fill_id="dup", side=OrderSide.BUY, quantity=1.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    before = _state_snapshot(ledger, NOW)
    with pytest.raises(ValueError):
        make_bad_call(ledger)
    assert before == _state_snapshot(ledger, NOW)


# =====================================================================
# mark() return / equity
# =====================================================================


def test_mark_returns_an_equity_point():
    ledger = PortfolioLedger(_config())
    point = ledger.mark(_bar("SPY", NOW, close=100.0))
    assert isinstance(point, EquityPoint)
    assert point.at == NOW
    assert point.cash == pytest.approx(Decimal("100000"))
    assert point.equity == pytest.approx(Decimal("100000"))


def test_mark_may_mark_a_symbol_with_no_holding():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(symbol="SPY", side=OrderSide.BUY, quantity=1.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    point = ledger.mark(_bar("QQQ", NOW + timedelta(minutes=1), close=50.0))
    assert isinstance(point, EquityPoint)
    # QQQ has no holding: equity is unaffected by its mark. SPY has never
    # been marked, so it still values at its own entry price (100 * 1 = 100),
    # giving cash(99900) + unrealized(100) = 100000 exactly.
    assert point.equity == pytest.approx(Decimal("100000"))


def test_mark_equity_aggregates_lots_by_symbol_before_flooring_not_per_lot():
    """RED equivalence: splitting the same symbol/total-quantity BUY across
    several lots (fills, and/or strategies) must value identically to one
    lot at mark time -- valuation must floor once per symbol, not once per
    lot -- isolating this from the intentionally per-fill BUY-notional
    rounding (a distinct, separate concern; both configurations spend the
    exact same cash on entry, and the assertion below is on equity, i.e.
    valuation, only).

    Each lot's own quantity (0.00000001) times the mark price
    (1.5) floors to 0 remainder-worth 0.5 individually -- three separate
    per-lot floors would each independently discard that 0.5, losing
    3 * 0.5 = 1.5 (scaled) units of value versus aggregating the identical
    total quantity (0.00000003) and flooring exactly once.
    """
    mark_close = 1.5

    single_lot = PortfolioLedger(_config())
    single_lot.apply_fill(
        _fill(side=OrderSide.BUY, quantity=0.00000003, price=1.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    single_point = single_lot.mark(_bar("SPY", NOW + timedelta(minutes=1), close=mark_close))

    split_lots = PortfolioLedger(_config())
    for index in range(3):
        split_lots.apply_fill(
            _fill(
                fill_id=f"entry-{index}",
                side=OrderSide.BUY,
                quantity=0.00000001,
                price=1.0,
                filled_at=NOW + timedelta(seconds=index),
            ),
            Decimal("0"),
            strategy_id=STRATEGY,
        )
    split_point = split_lots.mark(_bar("SPY", NOW + timedelta(minutes=1), close=mark_close))

    assert split_point.equity == single_point.equity


def test_mark_equity_aggregates_lots_across_strategies_before_flooring():
    mark_close = 1.5
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="a-entry", side=OrderSide.BUY, quantity=0.00000001, price=1.0),
        Decimal("0"),
        strategy_id="strategy-a",
    )
    ledger.apply_fill(
        _fill(
            fill_id="b-entry",
            side=OrderSide.BUY,
            quantity=0.00000002,
            price=1.0,
            filled_at=NOW + timedelta(seconds=1),
        ),
        Decimal("0"),
        strategy_id="strategy-b",
    )
    point = ledger.mark(_bar("SPY", NOW + timedelta(minutes=1), close=mark_close))

    single_lot = PortfolioLedger(_config())
    single_lot.apply_fill(
        _fill(side=OrderSide.BUY, quantity=0.00000003, price=1.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    single_point = single_lot.mark(_bar("SPY", NOW + timedelta(minutes=1), close=mark_close))

    assert point.equity == single_point.equity


def test_mark_equity_reflects_pessimistic_floor_notional():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(side=OrderSide.BUY, quantity=3.0, price=1.0), Decimal("0"), strategy_id=STRATEGY
    )
    point = ledger.mark(_bar("SPY", NOW + timedelta(minutes=1), close=1.00000001))
    # 3 * 1.00000001 = 3.00000003 exactly representable -- no flooring loss here,
    # but the pessimistic floor path must still produce the exact conserved value.
    assert point.equity == pytest.approx(Decimal("99997") + Decimal("3.00000003"))


# =====================================================================
# histories
# =====================================================================


def test_round_trip_trades_property_is_a_read_only_tuple():
    ledger = PortfolioLedger(_config())
    assert ledger.round_trip_trades == ()
    with pytest.raises(AttributeError):
        ledger.round_trip_trades = ()  # type: ignore[misc]


def test_applied_fill_ids_property_is_a_read_only_tuple():
    ledger = PortfolioLedger(_config())
    assert ledger.applied_fill_ids == ()
    with pytest.raises(AttributeError):
        ledger.applied_fill_ids = ()  # type: ignore[misc]


def test_applied_fill_ids_includes_both_buy_and_sell():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=1.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="exit",
            side=OrderSide.SELL,
            quantity=1.0,
            price=110.0,
            filled_at=NOW + timedelta(minutes=1),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    assert ledger.applied_fill_ids == ("entry", "exit")


def test_round_trip_trades_accumulate_across_multiple_sells():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="entry", side=OrderSide.BUY, quantity=10.0, price=100.0),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="exit-1",
            side=OrderSide.SELL,
            quantity=4.0,
            price=110.0,
            filled_at=NOW + timedelta(minutes=1),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    ledger.apply_fill(
        _fill(
            fill_id="exit-2",
            side=OrderSide.SELL,
            quantity=6.0,
            price=120.0,
            filled_at=NOW + timedelta(minutes=2),
        ),
        Decimal("0"),
        strategy_id=STRATEGY,
    )
    assert len(ledger.round_trip_trades) == 2


# =====================================================================
# strategy isolation
# =====================================================================


def test_round_trip_trades_never_cross_strategies_for_the_same_symbol():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(
        _fill(fill_id="a-entry", side=OrderSide.BUY, quantity=5.0, price=100.0),
        Decimal("0"),
        strategy_id="strategy-a",
    )
    ledger.apply_fill(
        _fill(
            fill_id="b-entry",
            side=OrderSide.BUY,
            quantity=5.0,
            price=200.0,
            filled_at=NOW + timedelta(minutes=1),
        ),
        Decimal("0"),
        strategy_id="strategy-b",
    )
    trades = ledger.apply_fill(
        _fill(
            fill_id="a-exit",
            side=OrderSide.SELL,
            quantity=5.0,
            price=110.0,
            filled_at=NOW + timedelta(minutes=2),
        ),
        Decimal("0"),
        strategy_id="strategy-a",
    )
    assert len(trades) == 1
    assert trades[0].entry_price == pytest.approx(100.0)
    assert trades[0].strategy_id == "strategy-a"
    # strategy-b's lot is untouched
    remaining = ledger.positions()
    assert len(remaining) == 1
    assert remaining[0].quantity == pytest.approx(5.0)
    assert remaining[0].avg_entry_price == pytest.approx(200.0)


# =====================================================================
# Task 4 remediation, Finding 1: per-symbol fill chronology, not a global
# clock -- a fill for one symbol must never be rejected merely because a
# *different* symbol was already marked at a later timestamp.
# =====================================================================


def test_apply_fill_for_a_different_symbol_at_an_earlier_timestamp_than_the_global_clock_succeeds():
    ledger = PortfolioLedger(_config())
    later = NOW + timedelta(minutes=1)
    ledger.mark(_bar("SPY", later, close=100.0))

    trades = ledger.apply_fill(
        _fill(fill_id="qqq-fill", symbol="QQQ", filled_at=NOW), Decimal("0"), strategy_id=STRATEGY
    )

    assert trades == ()
    assert ledger.applied_fill_ids == ("qqq-fill",)
    positions = {position.symbol: position for position in ledger.positions()}
    assert positions["QQQ"].quantity == pytest.approx(10.0)


def test_apply_fill_still_rejects_out_of_order_fills_for_the_same_symbol_after_the_fix():
    ledger = PortfolioLedger(_config())
    ledger.apply_fill(_fill(fill_id="first", filled_at=NOW), Decimal("0"), strategy_id=STRATEGY)
    with pytest.raises(ValueError):
        ledger.apply_fill(
            _fill(fill_id="second", symbol="SPY", filled_at=NOW - timedelta(minutes=1)),
            Decimal("0"),
            strategy_id=STRATEGY,
        )


# =====================================================================
# Task 4 remediation, Finding 2: `preflight_bar` -- read-only proof that an
# entire bar's fill-then-mark sequence will succeed, before any of it is
# ever committed.
# =====================================================================


def test_preflight_bar_validates_an_ordinary_fill_and_mark_without_mutating_the_ledger():
    ledger = PortfolioLedger(_config())
    before = _state_snapshot(ledger, NOW)
    bar = _bar("SPY", NOW + timedelta(minutes=1), close=100.0)
    fill = _fill(fill_id="entry", filled_at=NOW)

    ledger.preflight_bar([(fill, Decimal("0"), STRATEGY)], bar)

    after = _state_snapshot(ledger, NOW)
    assert before == after
    assert ledger.applied_fill_ids == ()
    assert ledger.positions() == ()


def test_preflight_bar_rejects_an_out_of_scale_bar_close_and_mutates_nothing():
    ledger = PortfolioLedger(_config())
    before = _state_snapshot(ledger, NOW)
    fill = _fill(fill_id="entry", filled_at=NOW)
    bad_bar = _bar("SPY", NOW + timedelta(minutes=1), close=100.123456789)

    with pytest.raises(ValueError):
        ledger.preflight_bar([(fill, Decimal("0"), STRATEGY)], bad_bar)

    after = _state_snapshot(ledger, NOW)
    assert before == after
    assert ledger.applied_fill_ids == ()


def test_preflight_bar_rejects_a_fill_that_would_drive_cash_negative_and_mutates_nothing():
    ledger = PortfolioLedger(_config("100"))
    before = _state_snapshot(ledger, NOW)
    fill = _fill(fill_id="entry", quantity=10.0, price=1000.0, filled_at=NOW)
    bar = _bar("SPY", NOW + timedelta(minutes=1), close=1000.0)

    with pytest.raises(ValueError):
        ledger.preflight_bar([(fill, Decimal("0"), STRATEGY)], bar)

    after = _state_snapshot(ledger, NOW)
    assert before == after
    assert ledger.applied_fill_ids == ()


def test_preflight_bar_rejects_equity_overflow_that_only_arises_after_the_prospective_fill():
    """The nine-place-close reproduction is a shallow check; this is the
    deeper Finding 2 requirement: an equity-domain overflow that exists
    *only* once the bar's own prospective fill is accounted for -- not
    before it -- must still be caught before any fill is committed."""
    starting_cash = Decimal("20000000")
    bar = _bar("SPY", NOW + timedelta(minutes=1), close=100.0)

    # Without the fill below, mark() alone succeeds against this same bar:
    # equity == cash, comfortably within the signed-64-bit domain.
    baseline_ledger = PortfolioLedger(_config(str(starting_cash)))
    baseline_ledger.mark(bar)

    ledger = PortfolioLedger(_config(str(starting_cash)))
    before = _state_snapshot(ledger, NOW)
    huge_fill = _fill(fill_id="huge-buy", quantity=1_000_000_000.0, price=0.01, filled_at=NOW)

    with pytest.raises(ValueError):
        ledger.preflight_bar([(huge_fill, Decimal("0"), STRATEGY)], bar)

    after = _state_snapshot(ledger, NOW)
    assert before == after
    assert ledger.applied_fill_ids == ()


def test_preflight_bar_success_is_repeatable_for_real_against_the_same_unmutated_ledger():
    ledger = PortfolioLedger(_config())
    bar = _bar("SPY", NOW + timedelta(minutes=1), close=100.0)
    fill = _fill(fill_id="entry", filled_at=NOW)

    ledger.preflight_bar([(fill, Decimal("0"), STRATEGY)], bar)
    # Preflight must not have mutated anything -- the identical real
    # sequence below succeeds exactly as preflight proved it would.
    ledger.apply_fill(fill, Decimal("0"), strategy_id=STRATEGY)
    point = ledger.mark(bar)

    assert ledger.applied_fill_ids == ("entry",)
    assert point.equity == pytest.approx(100000.0)


def test_preflight_bar_proves_a_multi_order_sequence_atomically():
    ledger = PortfolioLedger(_config("1005"))
    before = _state_snapshot(ledger, NOW)
    bar = _bar("SPY", NOW + timedelta(minutes=1), close=100.0)
    first = _fill(fill_id="first", quantity=10.0, price=100.0, filled_at=NOW)
    second = _fill(fill_id="second", quantity=10.0, price=100.0, filled_at=NOW)

    with pytest.raises(ValueError):
        ledger.preflight_bar(
            [(first, Decimal("0"), STRATEGY), (second, Decimal("0"), STRATEGY)], bar
        )

    after = _state_snapshot(ledger, NOW)
    assert before == after
    assert ledger.applied_fill_ids == ()


# =====================================================================
# python -O parity
# =====================================================================


def test_portfolio_validation_survives_python_optimized_mode():
    script = textwrap.dedent(f"""
        import sys
        sys.path.insert(0, {str(Path(__file__).resolve().parents[2] / "src")!r})
        import math
        from datetime import UTC, datetime, timedelta
        from decimal import Decimal
        from tradebot.backtest.config import BacktestConfig
        from tradebot.backtest.portfolio import PortfolioLedger
        from tradebot.core.models import Fill, OrderSide

        NOW = datetime(2026, 6, 15, 14, 30, tzinfo=UTC)
        ledger = PortfolioLedger(BacktestConfig(starting_cash=Decimal("100000")))
        ledger.apply_fill(
            Fill(
                client_order_id="c", fill_id="entry", symbol="SPY", side=OrderSide.BUY,
                quantity=10.0, price=100.0, filled_at=NOW,
            ),
            Decimal("1.00"),
            strategy_id="s",
        )
        trades = ledger.apply_fill(
            Fill(
                client_order_id="c", fill_id="exit", symbol="SPY", side=OrderSide.SELL,
                quantity=10.0, price=110.0, filled_at=NOW + timedelta(minutes=1),
            ),
            Decimal("2.00"),
            strategy_id="s",
        )
        assert len(trades) == 1
        assert trades[0].realized_pnl == Decimal("97.00")

        for bad_price in (0.0, -1.0, float("nan"), float("inf")):
            try:
                ledger.apply_fill(
                    Fill.model_construct(
                        client_order_id="c", fill_id="bad", symbol="SPY", side=OrderSide.BUY,
                        quantity=1.0, price=bad_price, filled_at=NOW + timedelta(minutes=2),
                    ),
                    Decimal("0"),
                    strategy_id="s",
                )
            except ValueError:
                pass
            else:
                raise SystemExit(f"hostile price {{bad_price!r}} was accepted")

        print("OK")
        """)
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout
