"""Fixed-point scaled-integer conversion for money-safe SQLite storage.

Phase 7 architecture review (v5 item 8): SQLite has no native Decimal type,
and `CAST(text AS REAL)` in a CHECK constraint proves nothing about decimal
correctness — IEEE-754 float drift is exactly the failure mode a trading
system's risk/reservation ledger cannot tolerate. Every quantity, price,
and money value Phase 7 persists is therefore stored as a plain SQLite
INTEGER, scaled by an explicit, independently-chosen number of decimal
places per *kind* of value:

- quantity_scale: share/coin counts. Instrument-specific (equities and
  crypto need different precision) — Phase 7A carries no live-fetched
  broker metadata for this (see PROJECT.md, Phase 7A Step 0 spike finding:
  the Alpaca asset endpoint returns None for min_trade_increment on every
  equity symbol tested); scale values are supplied by the caller from
  committed policy, never invented here.
- price_scale: per-share/per-coin prices (limit, stop, stop-limit legs).
  Independent of quantity_scale and of money_scale — conflating price
  with notional/money was an earlier (v4) design mistake this module does
  not repeat.
- money_scale: notional, risk amounts, realized P&L, equity, buying
  power — anything denominated in account currency. Independent of
  price_scale even though both are sometimes "$" figures, because a
  per-unit price and an aggregate dollar amount have different precision
  needs and must never be silently interchanged.

Every conversion site must choose FLOOR or CEIL explicitly — there is no
default, and in particular no ROUND_HALF_UP anywhere in this module.
Which direction is safe depends on what the number represents, not on
convention:
- entry/close QUANTITIES round FLOOR (never claim more shares/coins than
  exactly computed);
- reserved MONEY/RISK amounts round CEIL (never under-reserve against an
  exposure limit — the safe error is reserving slightly more than needed,
  not less);
- a BUY limit price rounds FLOOR (may not exceed an approved maximum —
  flooring to the price increment guarantees the submitted limit never
  rounds above the cap);
- a protective STOP price (long position, sell-side stop) rounds CEIL
  (toward the entry price) so quantization never *widens* the approved
  stop distance beyond what sizing authorized.

Overflow: SQLite INTEGER is a signed 64-bit value, max ~9.22e18. At the
finest scale this project plausibly needs (crypto quantity, 1e-8) that
represents ~9.22e10 units of the underlying asset — far beyond BTC's
21,000,000-coin supply cap. At a money scale of 1e-4 (hundredths of a
cent) the same bound represents ~9.22e14 USD — far beyond any realistic
account size. No instrument or account size this project trades comes
remotely close to either bound.

Supported scale bound (Phase 7B Slice 10 Codex High finding 2): every
caller-supplied `scale` this module accepts is bounded to
`MAX_SUPPORTED_SCALE` (8), matching the finest per-unit increment this
project's committed policy plausibly needs (crypto quantity, 1e-8, see
above) — no committed call site anywhere in this codebase uses a coarser
bound. This is deliberately tighter than a generic "large but arbitrary"
precision ceiling: combined with the signed-64-bit persistence bound
above, it is the exact domain a real SQLite INTEGER column can hold, so
a corrupted or adversarial `scale` (e.g. a caller-supplied exponent in
the millions) is rejected outright here rather than reaching Decimal
arithmetic or fixed-point canonical formatting that could exhaust
resources trying to honor it.
"""

from __future__ import annotations

from decimal import Decimal
from enum import StrEnum

# SQLite INTEGER is signed 64-bit.
MAX_SCALED_INT = 2**63 - 1
MIN_SCALED_INT = -(2**63)

MAX_SUPPORTED_SCALE = 8
"""The one fixed-point scale bound every scaled-integer conversion in this
module enforces (see module docstring). Not caller-relaxable."""


class RoundingDirection(StrEnum):
    """Explicit, per-call-site rounding direction. No default exists —
    every conversion site must pick one and state why (see module
    docstring)."""

    FLOOR = "floor"
    CEIL = "ceil"


def _require_supported_scale(operation: str, scale: object) -> int:
    """Return one exact supported scale, rejecting coercible lookalikes."""
    if type(scale) is not int:
        raise ValueError(f"{operation}: scale must be an exact int")
    if scale < 0:
        raise ValueError(f"{operation}: scale must be >= 0, got {scale}")
    if scale > MAX_SUPPORTED_SCALE:
        raise ValueError(f"{operation}: scale must be <= {MAX_SUPPORTED_SCALE}, got {scale}")
    return scale


def to_scaled_int(value: Decimal, scale: int, direction: RoundingDirection) -> int:
    """Convert `value` to a scaled integer with `scale` decimal places of
    precision, rounding explicitly FLOOR or CEIL — never nearest/half-up.

    Raises ValueError for a nonfinite value, a negative scale, or a result
    that would not fit in a signed 64-bit SQLite INTEGER.
    """
    scale = _require_supported_scale("to_scaled_int", scale)
    if type(value) is not Decimal:
        raise ValueError("to_scaled_int: value must be an exact Decimal")
    if not value.is_finite():
        raise ValueError(f"to_scaled_int: value must be finite, got {value!r}")
    if type(direction) is not RoundingDirection:
        raise ValueError("to_scaled_int: direction must be FLOOR or CEIL")

    sign, digits, exponent = value.as_tuple()
    scaled_exponent = exponent + scale
    first_nonzero = next((index for index, digit in enumerate(digits) if digit), len(digits))

    if scaled_exponent >= 0:
        significant_length = len(digits) - first_nonzero
        if significant_length == 0:
            return 0
        if significant_length + scaled_exponent > 19:
            raise ValueError("to_scaled_int: result overflows a signed 64-bit SQLite INTEGER")
        magnitude = 0
        for digit in digits[first_nonzero:]:
            magnitude = magnitude * 10 + digit
        magnitude *= 10**scaled_exponent
        remainder_nonzero = False
    else:
        split = len(digits) + scaled_exponent
        if split <= 0:
            magnitude = 0
            remainder_nonzero = any(digits)
        else:
            quotient_first_nonzero = min(first_nonzero, split)
            if split - quotient_first_nonzero > 19:
                raise ValueError("to_scaled_int: result overflows a signed 64-bit SQLite INTEGER")
            magnitude = 0
            for digit in digits[quotient_first_nonzero:split]:
                magnitude = magnitude * 10 + digit
            remainder_nonzero = any(digits[split:])

    if sign:
        result = -(magnitude + (direction is RoundingDirection.FLOOR and remainder_nonzero))
    else:
        result = magnitude + (direction is RoundingDirection.CEIL and remainder_nonzero)

    if not (MIN_SCALED_INT <= result <= MAX_SCALED_INT):
        raise ValueError("to_scaled_int: result overflows a signed 64-bit SQLite INTEGER")
    return result


def from_scaled_int(value: int, scale: int) -> Decimal:
    """Inverse of to_scaled_int — exact, no rounding is possible in this
    direction (a scaled integer has no precision beyond `scale` to lose).

    Built directly from `value`'s and `scale`'s own (sign, digits,
    exponent) — never through a context-consulting arithmetic operation —
    so the result can never be influenced by the ambient Decimal context's
    precision, rounding mode, or trap configuration (Phase 7B Slice 10
    Codex High finding 1: under `decimal.localcontext(prec=2)`, the
    previous `Decimal(value) * quantum` implementation silently rounded a
    large exact scaled integer to a handful of significant digits)."""
    scale = _require_supported_scale("from_scaled_int", scale)
    if type(value) is not int:
        raise ValueError("from_scaled_int: value must be an exact int")
    if not (MIN_SCALED_INT <= value <= MAX_SCALED_INT):
        raise ValueError("from_scaled_int: value must fit a signed 64-bit SQLite INTEGER")
    sign = 1 if value < 0 else 0
    digits = tuple(int(digit) for digit in str(abs(value)))
    return Decimal((sign, digits, -scale))


def floor_quantity(value: Decimal, quantity_scale: int) -> int:
    """Entry/close quantities: floor. Never claim more shares/coins than
    exactly computed."""
    return to_scaled_int(value, quantity_scale, RoundingDirection.FLOOR)


def ceil_money(value: Decimal, money_scale: int) -> int:
    """Reserved notional/risk amounts: ceiling. Never under-reserve
    exposure against a limit check."""
    return to_scaled_int(value, money_scale, RoundingDirection.CEIL)


def floor_buy_limit_price(value: Decimal, price_scale: int) -> int:
    """A BUY limit price may not exceed the approved maximum — flooring to
    the price increment guarantees the submitted limit never rounds above
    the approved cap."""
    return to_scaled_int(value, price_scale, RoundingDirection.FLOOR)


def ceil_protective_stop_price(value: Decimal, price_scale: int) -> int:
    """A protective stop price on a long position rounds toward the entry
    price (ceiling), so quantization never widens the approved stop
    distance beyond what sizing authorized."""
    return to_scaled_int(value, price_scale, RoundingDirection.CEIL)
