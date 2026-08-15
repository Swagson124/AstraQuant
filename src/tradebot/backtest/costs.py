"""Pessimistic, context-independent transaction-cost models (Phase 8 Task 2).

Every fill this backtest engine simulates pays: a half-spread crossing cost
(``BasisPointSpread``), adverse slippage (``BasisPointSlippage``), and a
commission (``CommissionSchedule``) -- composed by ``CompositeCostModel``,
the one type Task 4's ``SimulatedExecutionHandler`` calls. Every adjustment
is pessimistic (never in the trader's favor): a BUY execution price only
ever moves up, a SELL execution price only ever moves down, and a
commission is only ever rounded up.

All arithmetic reads each Decimal operand's own ``(sign, digits, exponent)``
tuple directly and combines them with plain Python integers -- the same
technique ``core.exposure_ledger``'s ``_exact_product``/``_exact_sum`` and
``risk.atr_stop_sizing``'s ``_percent_of_decimal`` already use -- so a
hostile ambient Decimal context (low precision, ROUND_DOWN, or trapping
Inexact/Rounded) can never mask or alter a cost. The one quantization step
(to ``core.scaled_decimal.MAX_SUPPORTED_SCALE``, 8 fractional digits --
enough for BTC/fractional-share precision, unlike a fixed USD-cents scale)
happens once, at each ``CompositeCostModel`` public boundary method, in the
direction that is never favorable to the trader; the individual per-bps
adjustments compose exactly, with no intermediate rounding.

``reference_price``/``quantity``/``execution_price`` are exact, positive,
finite, non-subclass ``Decimal`` values everywhere in this module's public
API -- never float or bool, which is why every public entry point validates
its Decimal arguments cheaply (reading ``(sign, digits, exponent)``
directly, never a context-consulting comparison or arithmetic operation)
before any arithmetic runs. Two related but distinct bounded-domain checks
exist:

- ``_canonicalize_bounded_decimal``/``_require_positive_bounded_decimal``:
  the strict persisted-money domain (at most ``MAX_SUPPORTED_SCALE`` (8)
  fractional digits, magnitude bounded to fit a signed 64-bit scaled
  integer) -- applied to every caller-supplied boundary value: a
  ``BasisPointSpread``/``BasisPointSlippage`` ``bps``, a
  ``CommissionSchedule`` field, and ``CompositeCostModel.execution_price``/
  ``.commission``'s ``reference_price``/``quantity``/``execution_price``
  parameters.
- ``_canonicalize_composed_decimal``/``_require_positive_composed_decimal``:
  a looser exponent-magnitude-only check, used only for the
  ``reference_price`` a composed ``ExecutionCostModel`` stage receives
  (``BasisPointSpread``/``BasisPointSlippage.execution_price``), because
  ``CompositeCostModel`` deliberately does not round between stages -- an
  already-adjusted intermediate price can legitimately carry more than 8
  fractional digits. It still cheaply rejects a hostile exponent such as
  ``Decimal('1E-999999999')`` before it can reach exponent-alignment
  arithmetic.

Every Decimal constructor/method input in this module goes through one of
these two checks -- no comparison or arithmetic operation ever sees an
un-canonicalized value.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol, runtime_checkable

from tradebot.backtest.config import MAX_BASIS_POINTS, MAX_COMMISSION_USD, CostConfig
from tradebot.core.exposure_ledger import (
    _exact_decimal_coefficient,
    _exact_decimal_from_parts,
    _exact_product,
)
from tradebot.core.models import OrderSide
from tradebot.core.scaled_decimal import (
    MAX_SCALED_INT,
    MAX_SUPPORTED_SCALE,
    MIN_SCALED_INT,
    RoundingDirection,
    from_scaled_int,
    to_scaled_int,
)

_BASIS_POINTS_DIVISOR_EXPONENT_SHIFT = 4
"""bps -> fraction is division by the exact power of ten 10_000; shifting
an exact product's own exponent by -4 is precisely what that division means
for an already-exact Decimal (the same trick
risk.atr_stop_sizing._percent_of_decimal uses for percent/100)."""

_MAX_BOUNDED_DECIMAL_INTEGER_DIGITS = len(str(MAX_SCALED_INT))
_MAX_POSITIVE_SCALED_DIGITS = tuple(int(digit) for digit in str(MAX_SCALED_INT))
_MAX_NEGATIVE_SCALED_DIGITS = tuple(int(digit) for digit in str(abs(MIN_SCALED_INT)))


def _canonicalize_bounded_decimal(name: str, value: object) -> Decimal:
    """Canonicalize a numerically-zero Decimal -- signed (``Decimal('-0')``)
    or hostile-exponent (``Decimal('0E+999999')``) -- to unsigned
    ``Decimal(0)``, then cheaply reject any exponent/magnitude outside the
    repository's persisted-money domain (core.scaled_decimal's signed
    64-bit scaled-integer bound, MAX_SUPPORTED_SCALE fractional digits)
    using only integer length/exponent comparisons -- never ``10 **
    exponent`` or a context-consulting Decimal comparison -- before any
    arithmetic on this value ever runs (mirrors
    backtest.config._canonicalize_bounded_decimal /
    risk.position_limits._require_bounded_exact_money). Rejects float,
    bool, and any Decimal subclass outright."""
    if type(value) is not Decimal:
        raise ValueError(
            f"{name} must be an exact Decimal, not {type(value).__name__}, got {value!r}"
        )
    sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise ValueError(f"{name} must be a finite Decimal, got {value!r}")
    if all(digit == 0 for digit in digits):
        return Decimal(0)
    if -exponent > MAX_SUPPORTED_SCALE:
        raise ValueError(
            f"{name} must have at most {MAX_SUPPORTED_SCALE} fractional digits, got {value!r}"
        )
    scaled_exponent = exponent + MAX_SUPPORTED_SCALE
    scaled_length = len(digits) + scaled_exponent
    if scaled_length > _MAX_BOUNDED_DECIMAL_INTEGER_DIGITS:
        raise ValueError(f"{name} must be a bounded Decimal magnitude, got {value!r}")
    if scaled_length == _MAX_BOUNDED_DECIMAL_INTEGER_DIGITS:
        scaled_digits = digits + (0,) * scaled_exponent
        boundary = _MAX_NEGATIVE_SCALED_DIGITS if sign else _MAX_POSITIVE_SCALED_DIGITS
        if scaled_digits > boundary:
            raise ValueError(f"{name} must be a bounded Decimal magnitude, got {value!r}")
    return value


def _require_bounded_nonnegative_decimal(name: str, value: object, maximum: Decimal) -> Decimal:
    canonical = _canonicalize_bounded_decimal(name, value)
    if canonical.as_tuple().sign:
        raise ValueError(f"{name} must be >= 0, got {value!r}")
    if canonical > maximum:
        raise ValueError(f"{name} must be <= {maximum!r}, got {value!r}")
    return canonical


def _require_positive_bounded_decimal(name: str, value: object) -> Decimal:
    canonical = _canonicalize_bounded_decimal(name, value)
    if canonical <= 0:
        raise ValueError(f"{name} must be positive, got {value!r}")
    return canonical


_MAX_COMPOSED_EXPONENT_MAGNITUDE = 4 * MAX_SUPPORTED_SCALE
"""Cheap exponent-magnitude bound for an already-adjusted, not-yet-
quantized ``reference_price`` flowing between composed
``ExecutionCostModel`` stages -- distinct from
``_canonicalize_bounded_decimal``'s stricter MAX_SUPPORTED_SCALE-place
boundary check, because ``CompositeCostModel`` deliberately does not round
between stages (see module docstring): each bps adjustment can add up to
``_BASIS_POINTS_DIVISOR_EXPONENT_SHIFT`` (4) fractional digits beyond its
input's own scale, so a boundary price already bounded to
MAX_SUPPORTED_SCALE=8 fractional digits can legitimately carry more
fractional digits after a couple of stages. This bound is still small and
fixed enough to keep exponent-alignment arithmetic cheap, and still
rejects a hostile exponent such as ``Decimal('1E-999999999')`` before it
ever reaches that arithmetic."""


def _canonicalize_composed_decimal(name: str, value: object) -> Decimal:
    if type(value) is not Decimal:
        raise ValueError(
            f"{name} must be an exact Decimal, not {type(value).__name__}, got {value!r}"
        )
    sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise ValueError(f"{name} must be a finite Decimal, got {value!r}")
    if all(digit == 0 for digit in digits):
        return Decimal(0)
    if abs(exponent) > _MAX_COMPOSED_EXPONENT_MAGNITUDE:
        raise ValueError(
            f"{name} exponent magnitude exceeds the supported bounded domain, got {value!r}"
        )
    return value


def _require_positive_composed_decimal(name: str, value: object) -> Decimal:
    canonical = _canonicalize_composed_decimal(name, value)
    if canonical <= 0:
        raise ValueError(f"{name} must be positive, got {value!r}")
    return canonical


def _exact_sum(values: tuple[Decimal, ...]) -> Decimal:
    """Exact sum of finite, non-negative Decimals, independent of the
    ambient Decimal context (see module docstring)."""
    parts = [_exact_decimal_coefficient(value) for value in values]
    if not parts:
        return Decimal(0)
    min_exponent = min(exponent for _coefficient, exponent in parts)
    total = sum(coefficient * 10 ** (exponent - min_exponent) for coefficient, exponent in parts)
    return _exact_decimal_from_parts(total, min_exponent)


def _exact_difference(minuend: Decimal, subtrahend: Decimal) -> Decimal:
    """Exact non-negative ``minuend - subtrahend``, independent of the
    ambient Decimal context (see module docstring). Raises ValueError if
    the exact result would be negative."""
    min_coeff, min_exp = _exact_decimal_coefficient(minuend)
    sub_coeff, sub_exp = _exact_decimal_coefficient(subtrahend)
    common_exponent = min(min_exp, sub_exp)
    min_scaled = min_coeff * 10 ** (min_exp - common_exponent)
    sub_scaled = sub_coeff * 10 ** (sub_exp - common_exponent)
    difference = min_scaled - sub_scaled
    if difference < 0:
        raise ValueError(
            f"exact difference must be non-negative, got minuend={minuend!r} "
            f"subtrahend={subtrahend!r}"
        )
    return _exact_decimal_from_parts(difference, common_exponent)


def _bps_fraction_of(value: Decimal, bps: Decimal) -> Decimal:
    """Exact ``value * bps / 10_000``, independent of the ambient Decimal
    context (see module docstring)."""
    product = _exact_product(value, bps)
    coefficient, exponent = _exact_decimal_coefficient(product)
    return _exact_decimal_from_parts(coefficient, exponent - _BASIS_POINTS_DIVISOR_EXPONENT_SHIFT)


def _quantize_pessimistic(value: Decimal, direction: RoundingDirection) -> Decimal:
    return from_scaled_int(
        to_scaled_int(value, MAX_SUPPORTED_SCALE, direction), MAX_SUPPORTED_SCALE
    )


def _require_side(side: object) -> OrderSide:
    if side is not OrderSide.BUY and side is not OrderSide.SELL:
        raise ValueError(f"side must be OrderSide.BUY or OrderSide.SELL, got {side!r}")
    return side


@runtime_checkable
class ExecutionCostModel(Protocol):
    """One pessimistic price adjustment applied to a reference price for
    one side of a trade, operating purely on already-canonical Decimal
    values. ``BasisPointSpread`` and ``BasisPointSlippage`` each implement
    this; ``CompositeCostModel`` folds a sequence of them together, so any
    conforming implementation composes."""

    def execution_price(self, side: OrderSide, reference_price: Decimal) -> Decimal: ...


@dataclass(frozen=True)
class BasisPointSpread:
    """Half-spread crossing cost: a BUY pays `reference_price *
    (1 + bps/10_000)`, a SELL receives `reference_price *
    (1 - bps/10_000)` -- exact, unquantized (composition/quantization is
    CompositeCostModel's job, see module docstring)."""

    bps: Decimal

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "bps",
            _require_bounded_nonnegative_decimal(
                "BasisPointSpread.bps", self.bps, MAX_BASIS_POINTS
            ),
        )

    def execution_price(self, side: OrderSide, reference_price: Decimal) -> Decimal:
        canonical_side = _require_side(side)
        canonical_price = _require_positive_composed_decimal("reference_price", reference_price)
        adjustment = _bps_fraction_of(canonical_price, self.bps)
        if canonical_side is OrderSide.BUY:
            return _exact_sum((canonical_price, adjustment))
        return _exact_difference(canonical_price, adjustment)


@dataclass(frozen=True)
class BasisPointSlippage:
    """Adverse slippage: same shape as BasisPointSpread, a distinct type
    so a CompositeCostModel's cost_models sequence can name each
    contributor independently."""

    bps: Decimal

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "bps",
            _require_bounded_nonnegative_decimal(
                "BasisPointSlippage.bps", self.bps, MAX_BASIS_POINTS
            ),
        )

    def execution_price(self, side: OrderSide, reference_price: Decimal) -> Decimal:
        canonical_side = _require_side(side)
        canonical_price = _require_positive_composed_decimal("reference_price", reference_price)
        adjustment = _bps_fraction_of(canonical_price, self.bps)
        if canonical_side is OrderSide.BUY:
            return _exact_sum((canonical_price, adjustment))
        return _exact_difference(canonical_price, adjustment)


@dataclass(frozen=True)
class CommissionSchedule:
    """Flat per-order plus per-unit plus notional-basis-point commission
    with a floor: ``max(per_order + per_unit * quantity + commission_bps/
    10_000 * quantity * execution_price, minimum)`` -- exact, unquantized
    (CompositeCostModel.commission quantizes once, pessimistically, see
    module docstring). ``commission_bps`` (Phase 9 Task 3) defaults to
    exact Decimal zero, preserving every Phase 8 caller that only ever
    supplied three positional arguments."""

    per_order: Decimal
    per_unit: Decimal
    minimum: Decimal
    commission_bps: Decimal = Decimal("0")

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "per_order",
            _require_bounded_nonnegative_decimal(
                "CommissionSchedule.per_order", self.per_order, MAX_COMMISSION_USD
            ),
        )
        object.__setattr__(
            self,
            "per_unit",
            _require_bounded_nonnegative_decimal(
                "CommissionSchedule.per_unit", self.per_unit, MAX_COMMISSION_USD
            ),
        )
        object.__setattr__(
            self,
            "minimum",
            _require_bounded_nonnegative_decimal(
                "CommissionSchedule.minimum", self.minimum, MAX_COMMISSION_USD
            ),
        )
        object.__setattr__(
            self,
            "commission_bps",
            _require_bounded_nonnegative_decimal(
                "CommissionSchedule.commission_bps", self.commission_bps, MAX_BASIS_POINTS
            ),
        )

    def commission(self, quantity: Decimal, execution_price: Decimal) -> Decimal:
        canonical_quantity = _require_positive_bounded_decimal("quantity", quantity)
        canonical_execution_price = _require_positive_bounded_decimal(
            "execution_price", execution_price
        )
        per_unit_total = _exact_product(self.per_unit, canonical_quantity)
        notional = _exact_product(canonical_quantity, canonical_execution_price)
        bps_total = _bps_fraction_of(notional, self.commission_bps)
        computed = _exact_sum((self.per_order, per_unit_total, bps_total))
        return computed if computed > self.minimum else self.minimum


@dataclass(frozen=True)
class CompositeCostModel:
    """The one type Task 4's SimulatedExecutionHandler calls: composes an
    ordered sequence of ExecutionCostModel price adjustments plus one
    CommissionSchedule, and quantizes the final result pessimistically to
    MAX_SUPPORTED_SCALE exactly once (see module docstring).
    ``execution_price`` fails closed with ``ValueError`` if a SELL's
    pessimistic (floor) quantization would otherwise expose a non-positive
    execution price -- e.g. a minimum-scale positive reference price with
    any nonzero cost -- rather than silently returning zero."""

    cost_models: tuple[ExecutionCostModel, ...]
    commission_schedule: CommissionSchedule

    def __post_init__(self) -> None:
        if not isinstance(self.cost_models, tuple) or not all(
            isinstance(model, ExecutionCostModel) for model in self.cost_models
        ):
            raise ValueError(
                f"cost_models must be a tuple of ExecutionCostModel, got {self.cost_models!r}"
            )
        if not isinstance(self.commission_schedule, CommissionSchedule):
            raise ValueError(
                "commission_schedule must be a CommissionSchedule, got "
                f"{self.commission_schedule!r}"
            )

    @classmethod
    def from_cost_config(cls, config: CostConfig) -> CompositeCostModel:
        return cls(
            cost_models=(
                BasisPointSpread(config.half_spread_bps),
                BasisPointSlippage(config.slippage_bps),
            ),
            commission_schedule=CommissionSchedule(
                per_order=config.commission_per_order,
                per_unit=config.commission_per_unit,
                minimum=config.commission_minimum,
                commission_bps=config.commission_bps,
            ),
        )

    def execution_price(self, side: OrderSide, reference_price: Decimal) -> Decimal:
        canonical_side = _require_side(side)
        canonical_price = _require_positive_bounded_decimal("reference_price", reference_price)
        for model in self.cost_models:
            canonical_price = model.execution_price(canonical_side, canonical_price)
        direction = (
            RoundingDirection.CEIL if canonical_side is OrderSide.BUY else RoundingDirection.FLOOR
        )
        quantized = _quantize_pessimistic(canonical_price, direction)
        if quantized <= 0:
            raise ValueError(
                "execution_price must be positive after pessimistic quantization, got "
                f"{quantized!r} for side={canonical_side!r} reference_price={reference_price!r}"
            )
        return quantized

    def commission(self, quantity: Decimal, execution_price: Decimal) -> Decimal:
        canonical_quantity = _require_positive_bounded_decimal("quantity", quantity)
        canonical_execution_price = _require_positive_bounded_decimal(
            "execution_price", execution_price
        )
        computed = self.commission_schedule.commission(
            canonical_quantity, canonical_execution_price
        )
        return _quantize_pessimistic(computed, RoundingDirection.CEIL)
