"""Tests for tradebot.core.scaled_decimal: directional fixed-point
rounding and overflow behavior (Phase 7 architecture review item 8)."""

from decimal import Decimal

import pytest

from tradebot.core.scaled_decimal import (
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
