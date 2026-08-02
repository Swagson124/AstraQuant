"""Tests for tradebot.core.scaled_decimal: directional fixed-point
rounding and overflow behavior (Phase 7 architecture review item 8)."""

import decimal
from decimal import Decimal

import pytest

from tradebot.core.scaled_decimal import (
    MAX_SUPPORTED_SCALE,
    RoundingDirection,
    ceil_money,
    ceil_protective_stop_price,
    floor_buy_limit_price,
    floor_quantity,
    from_scaled_int,
    to_scaled_int,
)

# --- basic round trip ---


def test_round_trip_exact_value():
    scaled = to_scaled_int(Decimal("123.456"), scale=3, direction=RoundingDirection.FLOOR)
    assert scaled == 123456
    assert from_scaled_int(scaled, scale=3) == Decimal("123.456")


# --- directional rounding ---


def test_floor_rounds_down_on_a_fractional_remainder():
    # 1.2349 at 3 decimal places: exact would be 1.2349, floor truncates toward -inf
    scaled = to_scaled_int(Decimal("1.2349"), scale=3, direction=RoundingDirection.FLOOR)
    assert scaled == 1234


def test_ceil_rounds_up_on_a_fractional_remainder():
    scaled = to_scaled_int(Decimal("1.2341"), scale=3, direction=RoundingDirection.CEIL)
    assert scaled == 1235


def test_floor_and_ceil_agree_on_an_exact_value():
    floor_result = to_scaled_int(Decimal("2.500"), scale=2, direction=RoundingDirection.FLOOR)
    ceil_result = to_scaled_int(Decimal("2.500"), scale=2, direction=RoundingDirection.CEIL)
    assert floor_result == ceil_result == 250


def test_floor_rounds_toward_negative_infinity_for_negative_values():
    # floor(-1.001) at scale 0 must be -2, not -1 (truncation-toward-zero would be wrong)
    scaled = to_scaled_int(Decimal("-1.001"), scale=0, direction=RoundingDirection.FLOOR)
    assert scaled == -2


def test_ceil_rounds_toward_positive_infinity_for_negative_values():
    scaled = to_scaled_int(Decimal("-1.999"), scale=0, direction=RoundingDirection.CEIL)
    assert scaled == -1


# --- purpose-named wrappers match the documented directional rules ---


def test_floor_quantity_never_claims_more_than_computed():
    assert floor_quantity(Decimal("9.999999"), quantity_scale=6) == 9999999


def test_ceil_money_never_under_reserves():
    assert ceil_money(Decimal("100.00001"), money_scale=4) == 1000001


def test_floor_buy_limit_price_never_exceeds_approved_maximum():
    approved_max = Decimal("250.129")
    submitted = floor_buy_limit_price(approved_max, price_scale=2)
    assert from_scaled_int(submitted, scale=2) <= approved_max


def test_ceil_protective_stop_price_never_widens_stop_distance():
    entry_price = Decimal("100.00")
    computed_stop = Decimal("95.001")  # below entry — a long-position protective stop
    stop_scaled = ceil_protective_stop_price(computed_stop, price_scale=2)
    stop = from_scaled_int(stop_scaled, scale=2)
    # ceiling moves the stop price UP (toward entry), never down (away from entry,
    # which would widen the actual dollar risk beyond what sizing approved)
    assert stop >= computed_stop
    assert stop < entry_price


# --- validation ---


def test_rejects_nonfinite_value():
    with pytest.raises(ValueError, match="finite"):
        to_scaled_int(Decimal("NaN"), scale=2, direction=RoundingDirection.FLOOR)


def test_rejects_negative_scale():
    with pytest.raises(ValueError, match="scale must be >= 0"):
        to_scaled_int(Decimal("1.0"), scale=-1, direction=RoundingDirection.FLOOR)


# --- overflow ---


def test_overflow_beyond_signed_64_bit_integer_raises():
    huge = Decimal(10) ** 30
    with pytest.raises(ValueError, match="overflows"):
        to_scaled_int(huge, scale=4, direction=RoundingDirection.CEIL)


def test_max_realistic_crypto_quantity_does_not_overflow():
    # 21,000,000 BTC (the entire supply cap) at 1e-8 scale is nowhere near overflow
    btc_supply_cap = Decimal("21000000")
    scaled = to_scaled_int(btc_supply_cap, scale=8, direction=RoundingDirection.FLOOR)
    assert from_scaled_int(scaled, scale=8) == btc_supply_cap


def test_max_realistic_money_amount_does_not_overflow():
    # $1 trillion at money_scale=4 is far beyond any realistic account size
    one_trillion = Decimal("1000000000000.00")
    scaled = to_scaled_int(one_trillion, scale=4, direction=RoundingDirection.CEIL)
    assert from_scaled_int(scaled, scale=4) == one_trillion


# --- context-free inverse conversion (Codex High finding 1) ---


def test_from_scaled_int_is_exact_and_context_free_under_low_precision_and_traps():
    """Under a low-precision ambient context with Inexact/Rounded trapped,
    from_scaled_int must still produce the exact value (proving it performs
    no context-consulting Decimal arithmetic at all), must never trip those
    traps, and must leave the caller's own context object and its flags
    completely untouched — the same guarantee to_scaled_int already has via
    its own wide localcontext."""
    outer_context = decimal.getcontext()
    outer_flags_before = dict(outer_context.flags)
    with decimal.localcontext() as ctx:
        ctx.prec = 2
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        local_flags_before = dict(ctx.flags)
        result = from_scaled_int(1234567890123456789, 3)
        assert dict(ctx.flags) == local_flags_before
    assert result == Decimal("1234567890123456.789")
    assert decimal.getcontext() is outer_context
    assert dict(outer_context.flags) == outer_flags_before


# --- supported scale bound (Codex High finding 2) ---


def test_max_supported_scale_is_eight():
    assert MAX_SUPPORTED_SCALE == 8


def test_to_scaled_int_rejects_scale_beyond_max_supported():
    with pytest.raises(ValueError, match="scale must be <="):
        to_scaled_int(Decimal("1"), scale=MAX_SUPPORTED_SCALE + 1, direction=RoundingDirection.CEIL)


def test_from_scaled_int_rejects_scale_beyond_max_supported():
    with pytest.raises(ValueError, match="scale must be <="):
        from_scaled_int(1, scale=MAX_SUPPORTED_SCALE + 1)


@pytest.mark.parametrize(
    "scale", [True, 2.0, Decimal("2"), "2", type("IntSubclass", (int,), {})(2)]
)
def test_scaled_int_conversions_require_an_exact_integer_scale(scale):
    with pytest.raises(ValueError, match="scale must be an exact int"):
        from_scaled_int(1, scale=scale)
    with pytest.raises(ValueError, match="scale must be an exact int"):
        to_scaled_int(Decimal("1"), scale=scale, direction=RoundingDirection.CEIL)


@pytest.mark.parametrize(
    "value", [True, 1.0, Decimal("1"), "1", type("IntSubclass", (int,), {})(1)]
)
def test_from_scaled_int_requires_an_exact_integer_value(value):
    with pytest.raises(ValueError, match="value must be an exact int"):
        from_scaled_int(value, scale=2)


@pytest.mark.parametrize("value", [2**63, -(2**63) - 1])
def test_from_scaled_int_rejects_values_outside_signed_int64(value):
    with pytest.raises(ValueError, match="signed 64-bit SQLite INTEGER"):
        from_scaled_int(value, scale=0)


def test_from_scaled_int_rejects_huge_integer_before_python_string_conversion_limit():
    huge_value = 10**5000
    with pytest.raises(ValueError, match="signed 64-bit SQLite INTEGER"):
        from_scaled_int(huge_value, scale=0)


def test_from_scaled_int_rejects_the_previously_silently_clamped_extreme_scale():
    # Before the fix, from_scaled_int(1, 1_000_027) silently returned
    # Decimal('0E-1000026') instead of raising — a huge caller-supplied
    # scale must be rejected outright, never quietly clamped to zero.
    with pytest.raises(ValueError, match="scale must be <="):
        from_scaled_int(1, scale=1_000_027)


def test_to_scaled_int_rejects_the_previously_leaked_extreme_scale_overflow():
    # Before the fix this leaked a raw decimal.Overflow instead of the
    # typed, fail-closed ValueError every other scaled_decimal rejection uses.
    with pytest.raises(ValueError, match="scale must be <="):
        to_scaled_int(Decimal("1"), scale=1_000_027, direction=RoundingDirection.CEIL)


def test_max_supported_scale_round_trips_exactly_at_the_int64_boundary():
    max_int64 = 2**63 - 1
    scaled = to_scaled_int(
        Decimal("92233720368.54775807"), scale=MAX_SUPPORTED_SCALE, direction=RoundingDirection.CEIL
    )
    assert scaled == max_int64
    assert from_scaled_int(scaled, scale=MAX_SUPPORTED_SCALE) == Decimal("92233720368.54775807")


@pytest.mark.parametrize(
    ("value", "direction", "expected"),
    [
        (Decimal("1." + "0" * 100 + "1"), RoundingDirection.CEIL, 2),
        (Decimal("1." + "9" * 100), RoundingDirection.FLOOR, 1),
        (Decimal("-1." + "0" * 100 + "1"), RoundingDirection.CEIL, -1),
        (Decimal("-1." + "9" * 100), RoundingDirection.FLOOR, -2),
    ],
)
def test_to_scaled_int_rounds_exactly_beyond_sixty_significant_digits(value, direction, expected):
    assert to_scaled_int(value, scale=0, direction=direction) == expected


def test_to_scaled_int_is_context_independent_for_long_coefficients():
    outer_context = decimal.getcontext()
    outer_flags_before = dict(outer_context.flags)
    with decimal.localcontext() as ctx:
        ctx.prec = 2
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        local_flags_before = dict(ctx.flags)
        result = to_scaled_int(
            Decimal("1." + "0" * 100 + "1"),
            scale=0,
            direction=RoundingDirection.CEIL,
        )
        assert dict(ctx.flags) == local_flags_before
    assert result == 2
    assert decimal.getcontext() is outer_context
    assert dict(outer_context.flags) == outer_flags_before


@pytest.mark.parametrize("value", [1, 1.0, "1", True])
def test_to_scaled_int_requires_an_exact_decimal_value(value):
    with pytest.raises(ValueError, match="value must be an exact Decimal"):
        to_scaled_int(value, scale=0, direction=RoundingDirection.FLOOR)


def test_to_scaled_int_requires_an_exact_rounding_direction():
    with pytest.raises(ValueError, match="direction must be FLOOR or CEIL"):
        to_scaled_int(Decimal("1"), scale=0, direction="floor")
