"""Tests for tradebot.backtest.costs: ExecutionCostModel, BasisPointSpread,
BasisPointSlippage, CommissionSchedule, and CompositeCostModel.
"""

from __future__ import annotations

import dataclasses
import decimal
from decimal import Decimal
from pathlib import Path

import pytest

from tradebot.backtest.config import MAX_BASIS_POINTS, MAX_COMMISSION_USD, CostConfig
from tradebot.backtest.costs import (
    BasisPointSlippage,
    BasisPointSpread,
    CommissionSchedule,
    CompositeCostModel,
    ExecutionCostModel,
)
from tradebot.core.models import OrderSide
from tradebot.core.scaled_decimal import MAX_SUPPORTED_SCALE


class _HostileDecimalSubclass(Decimal):
    """A Decimal subclass -- used to prove every constructor/argument here
    rejects it outright rather than silently accepting its exponent."""


_HOSTILE_TINY_EXPONENT = Decimal("1E-999999999")
_HOSTILE_HUGE_EXPONENT = Decimal("1E+999999999")


def _composite(
    *,
    half_spread_bps="1",
    slippage_bps="2",
    per_order="0",
    per_unit="0",
    minimum="0",
    commission_bps="0",
) -> CompositeCostModel:
    return CompositeCostModel(
        cost_models=(
            BasisPointSpread(Decimal(half_spread_bps)),
            BasisPointSlippage(Decimal(slippage_bps)),
        ),
        commission_schedule=CommissionSchedule(
            per_order=Decimal(per_order),
            per_unit=Decimal(per_unit),
            minimum=Decimal(minimum),
            commission_bps=Decimal(commission_bps),
        ),
    )


# --- MAX_SUPPORTED_SCALE=8: the public quantization bound ---


def test_max_supported_scale_is_eight():
    assert MAX_SUPPORTED_SCALE == 8


# --- BasisPointSpread / BasisPointSlippage: adverse buy/sell prices ---


def test_basis_point_spread_buy_moves_price_up():
    model = BasisPointSpread(Decimal("10"))
    assert model.execution_price(OrderSide.BUY, Decimal("100.00")) == Decimal("100.10")


def test_basis_point_spread_sell_moves_price_down():
    model = BasisPointSpread(Decimal("10"))
    assert model.execution_price(OrderSide.SELL, Decimal("100.00")) == Decimal("99.90")


def test_basis_point_slippage_buy_moves_price_up():
    model = BasisPointSlippage(Decimal("25"))
    assert model.execution_price(OrderSide.BUY, Decimal("200.00")) == Decimal("200.50")


def test_basis_point_slippage_sell_moves_price_down():
    model = BasisPointSlippage(Decimal("25"))
    assert model.execution_price(OrderSide.SELL, Decimal("200.00")) == Decimal("199.50")


def test_basis_point_spread_and_slippage_are_both_execution_cost_models():
    assert isinstance(BasisPointSpread(Decimal("1")), ExecutionCostModel)
    assert isinstance(BasisPointSlippage(Decimal("1")), ExecutionCostModel)


# --- zero costs ---


def test_zero_bps_spread_leaves_price_unchanged():
    model = BasisPointSpread(Decimal("0"))
    assert model.execution_price(OrderSide.BUY, Decimal("123.45")) == Decimal("123.45")
    assert model.execution_price(OrderSide.SELL, Decimal("123.45")) == Decimal("123.45")


def test_zero_cost_composite_execution_price_equals_reference_price():
    model = _composite(half_spread_bps="0", slippage_bps="0")
    assert model.execution_price(OrderSide.BUY, Decimal("100.00")) == Decimal("100.00")
    assert model.execution_price(OrderSide.SELL, Decimal("100.00")) == Decimal("100.00")


def test_zero_cost_composite_commission_is_zero():
    model = _composite(
        half_spread_bps="0", slippage_bps="0", per_order="0", per_unit="0", minimum="0"
    )
    assert model.commission(Decimal("10"), Decimal("100.00")) == Decimal("0")


# --- CommissionSchedule: minimum floor and composition of per-order/per-unit ---


def test_commission_schedule_applies_minimum_floor_when_computed_is_lower():
    schedule = CommissionSchedule(
        per_order=Decimal("0"), per_unit=Decimal("0.005"), minimum=Decimal("1.00")
    )
    assert schedule.commission(Decimal("10"), Decimal("100.00")) == Decimal("1.00")


def test_commission_schedule_uses_computed_when_above_minimum():
    schedule = CommissionSchedule(
        per_order=Decimal("0"), per_unit=Decimal("0.005"), minimum=Decimal("1.00")
    )
    assert schedule.commission(Decimal("1000"), Decimal("100.00")) == Decimal("5.00")


def test_commission_schedule_combines_per_order_and_per_unit():
    schedule = CommissionSchedule(
        per_order=Decimal("1.00"), per_unit=Decimal("0.01"), minimum=Decimal("0")
    )
    assert schedule.commission(Decimal("50"), Decimal("10.00")) == Decimal("1.50")


def test_composite_commission_applies_configured_minimum():
    model = _composite(per_order="0", per_unit="0.005", minimum="1.00")
    assert model.commission(Decimal("10"), Decimal("100.00")) == Decimal("1.00")


# --- commission_bps: pessimistic notional-basis-point commission (Phase 9 Task 3) ---


def test_crypto_low_volume_taker_fee_is_charged_per_side():
    config = CostConfig(commission_bps=Decimal("25"))
    model = CompositeCostModel.from_cost_config(config)
    assert model.commission(quantity=Decimal("0.01"), execution_price=Decimal("10000")) >= Decimal(
        "0.25"
    )


def test_commission_bps_exact_on_notional():
    schedule = CommissionSchedule(
        per_order=Decimal("0"),
        per_unit=Decimal("0"),
        minimum=Decimal("0"),
        commission_bps=Decimal("25"),
    )
    # notional = 0.01 * 10000 = 100; 25bps of 100 = 0.25 exactly
    assert schedule.commission(Decimal("0.01"), Decimal("10000")) == Decimal("0.25")


def test_commission_bps_composes_with_per_order_and_per_unit():
    schedule = CommissionSchedule(
        per_order=Decimal("1.00"),
        per_unit=Decimal("0.01"),
        minimum=Decimal("0"),
        commission_bps=Decimal("10"),
    )
    # per_order 1.00 + per_unit 0.01*50=0.50 + bps 10bps of (50*10.00=500)=0.50 -> 2.00
    assert schedule.commission(Decimal("50"), Decimal("10.00")) == Decimal("2.00")


def test_commission_bps_defaults_to_zero_and_preserves_phase8_behavior():
    schedule = CommissionSchedule(
        per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
    )
    assert schedule.commission_bps == Decimal("0")
    assert schedule.commission(Decimal("10"), Decimal("100.00")) == Decimal("0")


def test_commission_bps_never_reduces_commission():
    schedule_zero = CommissionSchedule(Decimal("0"), Decimal("0"), Decimal("0"), Decimal("0"))
    schedule_positive = CommissionSchedule(Decimal("0"), Decimal("0"), Decimal("0"), Decimal("5"))
    zero_commission = schedule_zero.commission(Decimal("1"), Decimal("100.00"))
    positive_commission = schedule_positive.commission(Decimal("1"), Decimal("100.00"))
    assert positive_commission >= zero_commission


def test_commission_schedule_rejects_commission_bps_above_ceiling():
    with pytest.raises(ValueError):
        CommissionSchedule(
            per_order=Decimal("0"),
            per_unit=Decimal("0"),
            minimum=Decimal("0"),
            commission_bps=MAX_BASIS_POINTS + 1,
        )


def test_commission_schedule_rejects_negative_commission_bps():
    with pytest.raises(ValueError):
        CommissionSchedule(
            per_order=Decimal("0"),
            per_unit=Decimal("0"),
            minimum=Decimal("0"),
            commission_bps=Decimal("-1"),
        )


# --- composition: spread + slippage stack, commission wraps both cost models ---


def test_composite_execution_price_composes_spread_then_slippage_buy():
    # Sequential application: stage 1 (spread, 10 bps) on 100.00 -> 100.10;
    # stage 2 (slippage, 20 bps) on 100.10 -> 100.10 * 1.002 = 100.3002,
    # already exact at 8 places (no rounding needed).
    model = CompositeCostModel(
        cost_models=(BasisPointSpread(Decimal("10")), BasisPointSlippage(Decimal("20"))),
        commission_schedule=CommissionSchedule(Decimal("0"), Decimal("0"), Decimal("0")),
    )
    assert model.execution_price(OrderSide.BUY, Decimal("100.00")) == Decimal("100.3002")


def test_composite_execution_price_composes_spread_then_slippage_sell():
    model = CompositeCostModel(
        cost_models=(BasisPointSpread(Decimal("10")), BasisPointSlippage(Decimal("20"))),
        commission_schedule=CommissionSchedule(Decimal("0"), Decimal("0"), Decimal("0")),
    )
    assert model.execution_price(OrderSide.SELL, Decimal("100.00")) == Decimal("99.7002")


def test_composite_cost_model_from_cost_config_at_ceiling_prices_both_sides_positively():
    """half_spread_bps and slippage_bps simultaneously at the accepted
    MAX_BASIS_POINTS=1000 ceiling must never zero out (or reject) a
    positive reference price: the composite must produce an exact,
    deterministic, strictly positive price on both BUY and SELL.
    reference=100: SELL stage 1 (spread, 1000bps=10%) -> 100 - 10 = 90;
    stage 2 (slippage, 1000bps=10%) -> 90 - 9 = 81, exact, no rounding.
    BUY mirrors: 100 + 10 = 110, then 110 + 11 = 121, exact."""
    config = CostConfig(half_spread_bps=MAX_BASIS_POINTS, slippage_bps=MAX_BASIS_POINTS)
    model = CompositeCostModel.from_cost_config(config)
    reference_price = Decimal("100")
    buy_price = model.execution_price(OrderSide.BUY, reference_price)
    sell_price = model.execution_price(OrderSide.SELL, reference_price)
    assert buy_price == Decimal("121.00000000")
    assert sell_price == Decimal("81.00000000")
    assert buy_price > 0
    assert sell_price > 0


def test_composite_cost_model_from_cost_config_matches_manual_composition():
    config = CostConfig(
        half_spread_bps=Decimal("1"),
        slippage_bps=Decimal("2"),
        commission_per_order=Decimal("0"),
        commission_per_unit=Decimal("0"),
        commission_minimum=Decimal("0"),
    )
    from_config = CompositeCostModel.from_cost_config(config)
    manual = _composite(half_spread_bps="1", slippage_bps="2")
    assert from_config.execution_price(OrderSide.BUY, Decimal("100.00")) == manual.execution_price(
        OrderSide.BUY, Decimal("100.00")
    )
    assert from_config.execution_price(OrderSide.SELL, Decimal("100.00")) == manual.execution_price(
        OrderSide.SELL, Decimal("100.00")
    )


# --- quantization at MAX_SUPPORTED_SCALE=8: never favors the trader, and
# distinguishes 8 fractional places from cents ---


def test_execution_price_buy_ceils_at_eight_places_not_cents():
    # BTC-precision reference price (8 fractional digits): 50000.12345678 *
    # 1bp = 5.000012345678 exactly, buy raw = 50005.123469125678 (12
    # fractional digits). Ceiling at 8 places -> 50005.12346913. A
    # cents-only (2-place) quantization would instead discard this to
    # 50005.13, losing all sub-cent precision this scale exists to keep.
    model = BasisPointSpread(Decimal("1"))
    composite = CompositeCostModel(
        cost_models=(model,),
        commission_schedule=CommissionSchedule(Decimal(0), Decimal(0), Decimal(0)),
    )
    raw = composite.execution_price(OrderSide.BUY, Decimal("50000.12345678"))
    assert raw == Decimal("50005.12346913")


def test_execution_price_sell_floors_at_eight_places_not_cents():
    # Same setup, SELL: sell raw = 49995.123444434322 (12 fractional
    # digits). Flooring at 8 places -> 49995.12344443, distinct from the
    # cents-only 49995.12.
    model = BasisPointSpread(Decimal("1"))
    composite = CompositeCostModel(
        cost_models=(model,),
        commission_schedule=CommissionSchedule(Decimal(0), Decimal(0), Decimal(0)),
    )
    raw = composite.execution_price(OrderSide.SELL, Decimal("50000.12345678"))
    assert raw == Decimal("49995.12344443")


def test_commission_ceils_at_eight_places_not_cents():
    # per_unit=0.00000001 (1 satoshi-equivalent) * quantity=2.5 =
    # 0.000000025 exactly. Ceiling at 8 places -> 0.00000003, distinct from
    # the cents-only 0.01.
    schedule = CommissionSchedule(
        per_order=Decimal("0"), per_unit=Decimal("0.00000001"), minimum=Decimal("0")
    )
    composite = CompositeCostModel(
        cost_models=(BasisPointSpread(Decimal("0")),), commission_schedule=schedule
    )
    assert composite.commission(Decimal("2.5"), Decimal("100.00")) == Decimal("0.00000003")


# --- fail-closed: SELL execution_price must never expose a non-positive
# post-quantization price ---


def test_composite_execution_price_sell_rejects_when_quantization_would_reach_zero():
    """reference_price at the smallest representable positive amount
    (MAX_SUPPORTED_SCALE=8 fractional digits, 0.00000001) plus any
    nonzero SELL cost produces an unquantized price strictly between 0
    and the smallest scaled unit; floor-quantizing that to
    MAX_SUPPORTED_SCALE would silently expose a non-positive execution
    price (0E-8). CompositeCostModel.execution_price must fail closed
    with ValueError instead."""
    model = CompositeCostModel(
        cost_models=(BasisPointSpread(Decimal("1")), BasisPointSlippage(Decimal("0"))),
        commission_schedule=CommissionSchedule(Decimal(0), Decimal(0), Decimal(0)),
    )
    reference_price = Decimal("0.00000001")
    with pytest.raises(ValueError):
        model.execution_price(OrderSide.SELL, reference_price)
    # BUY at the same minimum-scale reference price is unaffected: it only
    # ever moves up, so it stays exact and strictly positive.
    assert model.execution_price(OrderSide.BUY, reference_price) == Decimal("0.00000002")


# --- hostile Decimal context: never consults ambient precision/rounding/traps ---


def test_basis_point_spread_exact_under_hostile_context():
    model = BasisPointSpread(Decimal("3"))
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        result = model.execution_price(OrderSide.BUY, Decimal("33.33"))
    assert result == Decimal("33.339999")


def test_composite_execution_price_exact_under_hostile_context():
    model = _composite(half_spread_bps="1", slippage_bps="2")
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        buy_price = model.execution_price(OrderSide.BUY, Decimal("100.00"))
        sell_price = model.execution_price(OrderSide.SELL, Decimal("100.00"))
        commission = model.commission(Decimal("10"), Decimal("100.00"))
    assert buy_price == Decimal("100.030002")
    assert sell_price == Decimal("99.970002")
    assert commission == Decimal("0")


def test_commission_schedule_minimum_exact_under_hostile_context():
    schedule = CommissionSchedule(
        per_order=Decimal("0"), per_unit=Decimal("0.005"), minimum=Decimal("1.00")
    )
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        result = schedule.commission(Decimal("10"), Decimal("100.00"))
    assert result == Decimal("1.00")


@pytest.mark.parametrize("hostile_bps", [_HOSTILE_TINY_EXPONENT, _HOSTILE_HUGE_EXPONENT])
def test_basis_point_spread_rejects_hostile_exponent_bps_under_hostile_context(hostile_bps):
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        with pytest.raises(ValueError):
            BasisPointSpread(hostile_bps)


@pytest.mark.parametrize("hostile_price", [_HOSTILE_TINY_EXPONENT, _HOSTILE_HUGE_EXPONENT])
def test_basis_point_spread_execution_price_rejects_hostile_exponent_under_hostile_context(
    hostile_price,
):
    model = BasisPointSpread(Decimal("1"))
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        with pytest.raises(ValueError):
            model.execution_price(OrderSide.BUY, hostile_price)


@pytest.mark.parametrize("hostile_value", [_HOSTILE_TINY_EXPONENT, _HOSTILE_HUGE_EXPONENT])
def test_commission_schedule_rejects_hostile_exponent_fields_under_hostile_context(hostile_value):
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        with pytest.raises(ValueError):
            CommissionSchedule(per_order=hostile_value, per_unit=Decimal("0"), minimum=Decimal("0"))


# --- invalid values ---


def test_basis_point_spread_rejects_negative_bps():
    with pytest.raises(ValueError):
        BasisPointSpread(Decimal("-1"))


def test_basis_point_spread_rejects_nonfinite_bps():
    with pytest.raises(ValueError):
        BasisPointSpread(Decimal("Infinity"))
    with pytest.raises(ValueError):
        BasisPointSpread(Decimal("NaN"))


def test_basis_point_spread_rejects_bps_above_ceiling():
    with pytest.raises(ValueError):
        BasisPointSpread(MAX_BASIS_POINTS + 1)


def test_basis_point_spread_rejects_wrong_type_bps():
    with pytest.raises(ValueError):
        BasisPointSpread(1)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        BasisPointSpread("1")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        BasisPointSpread(True)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        BasisPointSpread(_HostileDecimalSubclass("1"))


@pytest.mark.parametrize("hostile_bps", [_HOSTILE_TINY_EXPONENT, _HOSTILE_HUGE_EXPONENT])
def test_basis_point_spread_rejects_hostile_exponent_bps(hostile_bps):
    with pytest.raises(ValueError):
        BasisPointSpread(hostile_bps)


@pytest.mark.parametrize("hostile_bps", [_HOSTILE_TINY_EXPONENT, _HOSTILE_HUGE_EXPONENT])
def test_basis_point_slippage_rejects_hostile_exponent_bps(hostile_bps):
    with pytest.raises(ValueError):
        BasisPointSlippage(hostile_bps)


def test_execution_price_rejects_invalid_side():
    model = BasisPointSpread(Decimal("1"))
    with pytest.raises(ValueError):
        model.execution_price("buy", Decimal("100.00"))  # type: ignore[arg-type]


def test_execution_price_rejects_nonpositive_reference_price():
    model = BasisPointSpread(Decimal("1"))
    with pytest.raises(ValueError):
        model.execution_price(OrderSide.BUY, Decimal("0"))
    with pytest.raises(ValueError):
        model.execution_price(OrderSide.BUY, Decimal("-1"))


def test_execution_price_rejects_wrong_type_reference_price():
    model = BasisPointSpread(Decimal("1"))
    with pytest.raises(ValueError):
        model.execution_price(OrderSide.BUY, 100.00)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        model.execution_price(OrderSide.BUY, "100.00")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        model.execution_price(OrderSide.BUY, True)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        model.execution_price(OrderSide.BUY, _HostileDecimalSubclass("100.00"))


@pytest.mark.parametrize("hostile_price", [_HOSTILE_TINY_EXPONENT, _HOSTILE_HUGE_EXPONENT])
def test_execution_price_rejects_hostile_exponent_reference_price(hostile_price):
    model = BasisPointSpread(Decimal("1"))
    with pytest.raises(ValueError):
        model.execution_price(OrderSide.BUY, hostile_price)


def test_composite_execution_price_requires_exact_decimal_reference_price():
    model = _composite()
    for bad_price in (100.00, "100.00", True, 0.0, float("nan"), float("inf")):
        with pytest.raises(ValueError):
            model.execution_price(OrderSide.BUY, bad_price)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        model.execution_price(OrderSide.BUY, _HostileDecimalSubclass("100.00"))


def test_composite_execution_price_rejects_nonpositive_or_nonfinite_reference_price():
    model = _composite()
    for bad_price in (Decimal("0"), Decimal("-1"), Decimal("NaN"), Decimal("Infinity")):
        with pytest.raises(ValueError):
            model.execution_price(OrderSide.BUY, bad_price)


def test_composite_execution_price_rejects_reference_price_with_too_many_fractional_digits():
    model = _composite()
    with pytest.raises(ValueError):
        model.execution_price(OrderSide.BUY, Decimal("100.123456789"))  # 9 fractional digits


def test_composite_commission_requires_exact_decimal_quantity():
    model = _composite()
    for bad_quantity in (10.0, "10", True, 0.0, float("nan"), float("inf")):
        with pytest.raises(ValueError):
            model.commission(bad_quantity, Decimal("100.00"))  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        model.commission(_HostileDecimalSubclass("10"), Decimal("100.00"))


def test_composite_commission_rejects_nonpositive_or_nonfinite_quantity():
    model = _composite()
    for bad_quantity in (Decimal("0"), Decimal("-1"), Decimal("NaN"), Decimal("Infinity")):
        with pytest.raises(ValueError):
            model.commission(bad_quantity, Decimal("100.00"))


def test_composite_commission_rejects_quantity_with_too_many_fractional_digits():
    model = _composite()
    with pytest.raises(ValueError):
        model.commission(Decimal("1.123456789"), Decimal("100.00"))  # 9 fractional digits


def test_composite_commission_rejects_invalid_execution_price():
    model = _composite()
    with pytest.raises(ValueError):
        model.commission(Decimal("1"), Decimal("0"))
    with pytest.raises(ValueError):
        model.commission(Decimal("1"), Decimal("-1"))
    with pytest.raises(ValueError):
        model.commission(Decimal("1"), 100.0)  # type: ignore[arg-type]


def test_commission_schedule_rejects_negative_fields():
    with pytest.raises(ValueError):
        CommissionSchedule(per_order=Decimal("-1"), per_unit=Decimal("0"), minimum=Decimal("0"))
    with pytest.raises(ValueError):
        CommissionSchedule(per_order=Decimal("0"), per_unit=Decimal("-1"), minimum=Decimal("0"))
    with pytest.raises(ValueError):
        CommissionSchedule(per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("-1"))


def test_commission_schedule_rejects_above_ceiling():
    with pytest.raises(ValueError):
        CommissionSchedule(
            per_order=MAX_COMMISSION_USD + 1, per_unit=Decimal("0"), minimum=Decimal("0")
        )


@pytest.mark.parametrize("hostile_value", [_HOSTILE_TINY_EXPONENT, _HOSTILE_HUGE_EXPONENT])
def test_commission_schedule_rejects_hostile_exponent_fields(hostile_value):
    with pytest.raises(ValueError):
        CommissionSchedule(per_order=hostile_value, per_unit=Decimal("0"), minimum=Decimal("0"))
    with pytest.raises(ValueError):
        CommissionSchedule(per_order=Decimal("0"), per_unit=hostile_value, minimum=Decimal("0"))
    with pytest.raises(ValueError):
        CommissionSchedule(per_order=Decimal("0"), per_unit=Decimal("0"), minimum=hostile_value)


def test_commission_schedule_rejects_decimal_subclass_fields():
    with pytest.raises(ValueError):
        CommissionSchedule(
            per_order=_HostileDecimalSubclass("1"), per_unit=Decimal("0"), minimum=Decimal("0")
        )


def test_commission_schedule_commission_rejects_hostile_exponent_quantity():
    schedule = CommissionSchedule(Decimal("0"), Decimal("0"), Decimal("0"))
    with pytest.raises(ValueError):
        schedule.commission(_HOSTILE_TINY_EXPONENT, Decimal("100.00"))
    with pytest.raises(ValueError):
        schedule.commission(_HOSTILE_HUGE_EXPONENT, Decimal("100.00"))


def test_composite_cost_model_rejects_non_execution_cost_model_member():
    with pytest.raises(ValueError):
        CompositeCostModel(
            cost_models=("not-a-model",),  # type: ignore[arg-type]
            commission_schedule=CommissionSchedule(Decimal(0), Decimal(0), Decimal(0)),
        )


def test_composite_cost_model_rejects_non_commission_schedule():
    with pytest.raises(ValueError):
        CompositeCostModel(
            cost_models=(BasisPointSpread(Decimal("1")),),
            commission_schedule="not-a-schedule",  # type: ignore[arg-type]
        )


# --- immutability ---


def test_basis_point_spread_is_frozen():
    model = BasisPointSpread(Decimal("1"))
    with pytest.raises(dataclasses.FrozenInstanceError):
        model.bps = Decimal("2")  # type: ignore[misc]


def test_commission_schedule_is_frozen():
    schedule = CommissionSchedule(Decimal("0"), Decimal("0"), Decimal("0"))
    with pytest.raises(dataclasses.FrozenInstanceError):
        schedule.minimum = Decimal("1")  # type: ignore[misc]


def test_composite_cost_model_is_frozen():
    model = _composite()
    with pytest.raises(dataclasses.FrozenInstanceError):
        model.commission_schedule = CommissionSchedule(Decimal(0), Decimal(0), Decimal(0))  # type: ignore[misc]


# --- python -O: validation must not rely on stripped assert statements ---


def test_costs_validation_survives_python_optimized_mode():
    import subprocess
    import sys
    import textwrap

    script = textwrap.dedent(f"""
        import sys
        sys.path.insert(0, {str(Path(__file__).resolve().parents[2] / "src")!r})
        from decimal import Decimal
        from tradebot.backtest.costs import BasisPointSpread, CompositeCostModel, CommissionSchedule
        from tradebot.core.models import OrderSide

        model = BasisPointSpread(Decimal("10"))
        assert model.execution_price(OrderSide.BUY, Decimal("100.00")) == Decimal("100.10")

        for bad_bps in (
            Decimal("-1"), Decimal("Infinity"), Decimal("NaN"),
            Decimal("1E-999999999"), Decimal("1E+999999999"),
        ):
            try:
                BasisPointSpread(bad_bps)
            except ValueError:
                pass
            else:
                raise SystemExit(f"hostile bps {{bad_bps!r}} was accepted")

        composite = CompositeCostModel(
            cost_models=(BasisPointSpread(Decimal("1")),),
            commission_schedule=CommissionSchedule(Decimal(0), Decimal(0), Decimal(0)),
        )
        for bad_price in (
            0.0, -1.0, float("nan"), float("inf"), "100.00", True,
            Decimal("0"), Decimal("-1"), Decimal("NaN"), Decimal("Infinity"),
            Decimal("1E-999999999"), Decimal("1E+999999999"),
        ):
            try:
                composite.execution_price(OrderSide.BUY, bad_price)
            except ValueError:
                pass
            else:
                raise SystemExit(f"hostile reference_price {{bad_price!r}} was accepted")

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
