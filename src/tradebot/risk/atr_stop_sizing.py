"""Pure ATR stop-distance ownership resolution and ATR-based candidate
sizing (Phase 7B Slice 16).

Resolves the architecture's carried-forward "who owns stop-distance
evidence" question (see ``PHASE_7B_ARCHITECTURE.md``, Slice 13's
market-context checkpoint) for exactly the scope a pure evidence layer can
decide, without touching the `Signal`/`Strategy` boundary (D2/D3):

- **Ownership**: :func:`resolve_stop_atr_multiple` decides *which* ATR
  multiple is authoritative for a candidate's stop distance, from a
  caller's already-canonical `StrategyConfig.parameters`. Momentum
  breakout and trend following reuse their own declared
  ``atr_trail_multiple`` directly — the same number that already drives
  each strategy's trailing exit, not a duplicated field. Mean reversion
  has no such field in SPEC.md (its exit is a fixed mean-touch target, not
  a trail), so it gets its own distinct, purpose-built
  ``stop_atr_multiple`` config field (Phase 7B Slice 16 addition,
  documented as a Claude proposal/hypothesis, never a SPEC.md value).
- **Computation**: :func:`compute_atr_stop_distance` turns a caller-
  supplied ATR value, that multiple, and a reference price into a
  stop distance/stop price for a long-only protective stop.
- **Sizing**: :func:`size_atr_stop_candidate` turns account equity,
  ``RiskConfig.risk_per_trade_pct``, and that stop distance into a
  candidate quantity/notional using the ~1%-of-equity ATR risk-sizing
  formula (PROJECT.md §6 / SPEC.md) — the exact `candidate_notional`
  :func:`tradebot.risk.position_limits.evaluate_position_limits` already
  consumes.

This module does not solve ATR evidence *provenance* or *freshness* —
`atr`/`reference_price` remain caller-supplied evidence, exactly like
`candidate_notional` in Slice 15's position-limits evaluator; who computes
and how fresh that ATR is remains a future orchestrator's job. Performs no
I/O, imports no execution or broker module, and makes no per-position/
gross-exposure cap or admission decision — this module never calls
`risk.position_limits`, and nothing here is invoked from any production
orchestration path. All arithmetic is exact: it reuses
``core.exposure_ledger``'s own exact-Decimal-tuple primitives and
``core.scaled_decimal``'s scaled-integer conversion, so it can never
consult the ambient Decimal context's precision, rounding, or traps.
"""

from __future__ import annotations

from decimal import Decimal
from typing import TypeVar

from pydantic import BaseModel, ConfigDict, ValidationError

from tradebot.core.config import (
    MeanReversionParameters,
    MomentumBreakoutParameters,
    RiskConfig,
    TrendFollowingParameters,
)
from tradebot.core.exposure_ledger import (
    _exact_decimal_coefficient,
    _exact_decimal_from_parts,
    _exact_product,
)
from tradebot.core.scaled_decimal import (
    MAX_SUPPORTED_SCALE,
    RoundingDirection,
    from_scaled_int,
    to_scaled_int,
)

_CanonicalModelT = TypeVar("_CanonicalModelT", bound=BaseModel)

_STRATEGY_PARAMETER_TYPES: tuple[type[BaseModel], ...] = (
    MeanReversionParameters,
    MomentumBreakoutParameters,
    TrendFollowingParameters,
)


class AtrStopSizingInputError(ValueError):
    """Raised for any malformed, non-canonical, non-finite, out-of-domain,
    or degenerate input to this module — before any capital math runs, and
    for a floor-to-zero candidate quantity. Never raised for I/O, since
    this module performs none."""


class AtrStopDistanceResult(BaseModel):
    """Immutable result of resolving one long-only ATR-based protective
    stop from caller-supplied evidence."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    atr: Decimal
    atr_multiple: Decimal
    reference_price: Decimal
    stop_distance: Decimal
    stop_price: Decimal


class AtrSizedCandidate(BaseModel):
    """Immutable result of sizing one ATR-stopped candidate: the resolved
    stop distance/price plus the resulting quantity and notional, ready to
    hand directly to ``risk.position_limits.evaluate_position_limits`` as
    ``candidate_notional``."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    atr: Decimal
    atr_multiple: Decimal
    reference_price: Decimal
    stop_distance: Decimal
    stop_price: Decimal
    quantity: Decimal
    quantity_scale: int
    candidate_notional: Decimal
    money_scale: int


def _has_exact_declared_field_shape(value: object, expected_type: type[BaseModel]) -> bool:
    """True only when ``value``'s own instance ``__dict__`` contains
    exactly ``expected_type``'s declared fields — no more, no fewer. A
    ``model_copy(update={...})`` bypass on an ``extra='forbid'`` model
    writes straight into ``__dict__`` without validation, so an undeclared
    key can survive there even though ``model_fields`` never grows; only
    reading ``vars(value)`` directly, rather than iterating
    ``expected_type.model_fields``, catches it (same pattern
    ``risk.position_limits`` uses)."""
    try:
        return set(vars(value)) == set(expected_type.model_fields)
    except TypeError:
        return False


def _reconstruct_canonical(
    value: object, expected_type: type[_CanonicalModelT]
) -> _CanonicalModelT | None:
    """Strictly re-derive ``value`` as a genuine ``expected_type``
    instance, defeating a ``model_construct``/``model_copy(update=...)``
    bypass. Every model this module reconstructs (``RiskConfig`` and the
    three strategy-parameter models) is flat — no nested Decimal or DTO
    field — so one generic bottom-up reconstruction suffices."""
    if type(value) is not expected_type:
        return None
    if not _has_exact_declared_field_shape(value, expected_type):
        return None
    try:
        field_values = {name: getattr(value, name) for name in expected_type.model_fields}
    except AttributeError:
        return None
    try:
        return expected_type.model_validate(field_values, strict=True)
    except (TypeError, ValidationError, ValueError):
        return None


def resolve_stop_atr_multiple(
    parameters: MeanReversionParameters | MomentumBreakoutParameters | TrendFollowingParameters,
) -> Decimal:
    """Return the ATR multiple that owns one strategy's candidate stop
    distance: ``atr_trail_multiple`` for momentum breakout/trend following
    (the same number already driving that strategy's own trailing exit),
    or mean reversion's distinct ``stop_atr_multiple`` (a hard-stop-only
    multiple; mean reversion never trails)."""
    for expected_type in _STRATEGY_PARAMETER_TYPES:
        if type(parameters) is expected_type:
            canonical = _reconstruct_canonical(parameters, expected_type)
            if canonical is None:
                break
            if isinstance(canonical, MeanReversionParameters):
                raw_multiple = canonical.stop_atr_multiple
            else:
                raw_multiple = canonical.atr_trail_multiple
            return _require_bounded_positive_decimal("atr_multiple", Decimal(str(raw_multiple)))
    raise AtrStopSizingInputError(
        "parameters must be a canonical MeanReversionParameters, "
        f"MomentumBreakoutParameters, or TrendFollowingParameters instance, got {parameters!r}"
    )


def resolve_atr_period(
    parameters: MeanReversionParameters | MomentumBreakoutParameters | TrendFollowingParameters,
) -> int:
    """Return the configured ATR period that owns one strategy's candidate
    ATR query: ``atr_period`` for momentum breakout/trend following, or
    mean reversion's distinct ``stop_atr_period`` -- mirrors
    :func:`resolve_stop_atr_multiple`'s own per-strategy-type dispatch.
    The bootstrap-owned ATR evidence authority (independent-review
    remediation, Finding 4) always queries for exactly this period, never
    a caller-fabricated one."""
    for expected_type in _STRATEGY_PARAMETER_TYPES:
        if type(parameters) is expected_type:
            canonical = _reconstruct_canonical(parameters, expected_type)
            if canonical is None:
                break
            if isinstance(canonical, MeanReversionParameters):
                return canonical.stop_atr_period
            return canonical.atr_period
    raise AtrStopSizingInputError(
        "parameters must be a canonical MeanReversionParameters, "
        f"MomentumBreakoutParameters, or TrendFollowingParameters instance, got {parameters!r}"
    )


_MAX_EXACT_DECIMAL_INTEGER_DIGITS = 19
"""Matches ``core.scaled_decimal.MAX_SCALED_INT``'s digit count and
``risk.position_limits``'s own bound: the repository's persisted-money
magnitude boundary for a signed 64-bit SQLite ``INTEGER`` column."""

_MAX_EXACT_DECIMAL_FRACTIONAL_SCALE = 8
"""Matches ``core.scaled_decimal.MAX_SUPPORTED_SCALE``."""


def _require_bounded_positive_decimal(name: str, value: object) -> Decimal:
    """Reject a non-Decimal (including a Decimal subclass — a strict
    ``type(value) is Decimal`` check, not ``isinstance``), non-finite,
    non-positive, or adversarially huge/tiny-exponent Decimal before any
    exact arithmetic runs, using only integer length/exponent comparisons
    — never ``10 ** exponent`` — so an exponent like ``1E+1000000000``
    can never force exponent-alignment to materialize an unboundedly
    large integer."""
    if type(value) is not Decimal or not value.is_finite():
        raise AtrStopSizingInputError(f"{name} must be a finite Decimal, got {value!r}")
    if value <= 0:
        raise AtrStopSizingInputError(f"{name} must be strictly positive, got {value!r}")
    _sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise AtrStopSizingInputError(f"{name} must have a finite integer exponent, got {value!r}")
    if -exponent > _MAX_EXACT_DECIMAL_FRACTIONAL_SCALE:
        raise AtrStopSizingInputError(
            f"{name} has more fractional precision than the supported domain allows, "
            f"got {value!r}"
        )
    total_digits = len(digits) + exponent + _MAX_EXACT_DECIMAL_FRACTIONAL_SCALE
    if total_digits > _MAX_EXACT_DECIMAL_INTEGER_DIGITS:
        raise AtrStopSizingInputError(
            f"{name} exceeds the supported magnitude domain, got {value!r}"
        )
    return value


def _exact_difference(minuend: Decimal, subtrahend: Decimal) -> Decimal:
    """Exact ``minuend - subtrahend`` for two finite, non-negative,
    already-bounded Decimals, independent of the ambient Decimal context:
    aligns both operands to their shared minimum exponent using exact
    integer scaling, then subtracts directly. Raises if the result would
    be negative — every call site here has already established
    ``minuend > subtrahend``, so this is a defensive invariant check, not
    a reachable production path."""
    min_coeff, min_exp = _exact_decimal_coefficient(minuend)
    sub_coeff, sub_exp = _exact_decimal_coefficient(subtrahend)
    common_exponent = min(min_exp, sub_exp)
    min_scaled = min_coeff * 10 ** (min_exp - common_exponent)
    sub_scaled = sub_coeff * 10 ** (sub_exp - common_exponent)
    difference = min_scaled - sub_scaled
    if difference < 0:
        raise AtrStopSizingInputError(
            f"exact difference must be non-negative, got minuend={minuend!r} "
            f"subtrahend={subtrahend!r}"
        )
    return _exact_decimal_from_parts(difference, common_exponent)


def compute_atr_stop_distance(
    *, atr: Decimal, atr_multiple: Decimal, reference_price: Decimal
) -> AtrStopDistanceResult:
    """Return the long-only protective stop distance/price for one
    candidate: ``stop_distance = atr * atr_multiple``,
    ``stop_price = reference_price - stop_distance``. Never raises for a
    genuine risk decision — only :class:`AtrStopSizingInputError` for
    malformed input, including a stop distance at or beyond the reference
    price (which would place a non-positive or negative stop)."""
    canonical_atr = _require_bounded_positive_decimal("atr", atr)
    canonical_multiple = _require_bounded_positive_decimal("atr_multiple", atr_multiple)
    canonical_reference_price = _require_bounded_positive_decimal(
        "reference_price", reference_price
    )

    stop_distance = _exact_product(canonical_atr, canonical_multiple)
    if stop_distance >= canonical_reference_price:
        raise AtrStopSizingInputError(
            f"stop_distance {stop_distance} must be strictly less than reference_price "
            f"{canonical_reference_price} for a long-only protective stop"
        )
    stop_price = _exact_difference(canonical_reference_price, stop_distance)

    return AtrStopDistanceResult(
        atr=canonical_atr,
        atr_multiple=canonical_multiple,
        reference_price=canonical_reference_price,
        stop_distance=stop_distance,
        stop_price=stop_price,
    )


def _require_supported_scale(name: str, value: object) -> int:
    if type(value) is not int or not (0 <= value <= MAX_SUPPORTED_SCALE):
        raise AtrStopSizingInputError(
            f"{name} must be an int between 0 and {MAX_SUPPORTED_SCALE}, got {value!r}"
        )
    return value


def _percent_of_decimal(value: Decimal, percent: Decimal) -> Decimal:
    """Exact ``value * percent / 100`` without ever performing a context-
    consulting Decimal division: the exact product's own coefficient/
    exponent is rebuilt with its exponent shifted by two, which is exactly
    what dividing by the exact power of ten 100 means for an already-exact
    Decimal (the same trick ``risk.position_limits._cap_notional`` uses)."""
    product = _exact_product(value, percent)
    coefficient, exponent = _exact_decimal_coefficient(product)
    return _exact_decimal_from_parts(coefficient, exponent - 2)


def _floor_quotient_scaled_int(numerator: Decimal, denominator: Decimal, scale: int) -> int:
    """``floor(numerator / denominator * 10**scale)`` as an exact Python
    int, for two finite, non-negative, already-bounded Decimals with a
    strictly positive denominator — entirely through integer arithmetic,
    never a context-consulting Decimal division."""
    num_coeff, num_exp = _exact_decimal_coefficient(numerator)
    den_coeff, den_exp = _exact_decimal_coefficient(denominator)
    if den_coeff == 0:
        raise AtrStopSizingInputError("denominator must be strictly positive")
    total_exponent = num_exp - den_exp + scale
    if total_exponent >= 0:
        return (num_coeff * 10**total_exponent) // den_coeff
    return num_coeff // (den_coeff * 10 ** (-total_exponent))


def size_atr_stop_candidate(
    *,
    account_equity: Decimal,
    risk_config: RiskConfig,
    atr: Decimal,
    atr_multiple: Decimal,
    reference_price: Decimal,
    quantity_scale: int,
    money_scale: int,
) -> AtrSizedCandidate:
    """Size one ATR-stopped candidate from account equity,
    ``risk_config.risk_per_trade_pct``, and the ATR stop distance derived
    from ``atr``/``atr_multiple``/``reference_price``: quantity floors to
    ``quantity_scale`` (never claim more shares/coins than exactly
    computed), and the resulting notional ceils to ``money_scale`` (never
    under-reserve against a downstream exposure cap) — the same FLOOR/CEIL
    convention ``core.scaled_decimal`` documents for quantities and
    reserved money amounts respectively. Raises
    :class:`AtrStopSizingInputError` for malformed input or for a candidate
    quantity that floors to zero (the risk budget cannot fund even one
    scale-``quantity_scale`` unit at this stop distance)."""
    stop = compute_atr_stop_distance(
        atr=atr, atr_multiple=atr_multiple, reference_price=reference_price
    )
    canonical_equity = _require_bounded_positive_decimal("account_equity", account_equity)
    canonical_risk_config = _reconstruct_canonical(risk_config, RiskConfig)
    if canonical_risk_config is None:
        raise AtrStopSizingInputError("risk_config must satisfy canonical RiskConfig semantics")

    canonical_quantity_scale = _require_supported_scale("quantity_scale", quantity_scale)
    canonical_money_scale = _require_supported_scale("money_scale", money_scale)

    risk_percent = Decimal(str(canonical_risk_config.risk_per_trade_pct))
    risk_dollars = _percent_of_decimal(canonical_equity, risk_percent)

    quantity_scaled_int = _floor_quotient_scaled_int(
        risk_dollars, stop.stop_distance, canonical_quantity_scale
    )
    if quantity_scaled_int <= 0:
        raise AtrStopSizingInputError(
            f"risk budget {risk_dollars} at stop distance {stop.stop_distance} floors to a "
            f"non-positive quantity at scale {canonical_quantity_scale}"
        )
    try:
        quantity_decimal = from_scaled_int(quantity_scaled_int, canonical_quantity_scale)
    except ValueError as exc:
        raise AtrStopSizingInputError(str(exc)) from exc

    exact_notional = _exact_product(quantity_decimal, stop.reference_price)
    try:
        candidate_notional_scaled_int = to_scaled_int(
            exact_notional, canonical_money_scale, RoundingDirection.CEIL
        )
        candidate_notional = from_scaled_int(candidate_notional_scaled_int, canonical_money_scale)
    except ValueError as exc:
        raise AtrStopSizingInputError(str(exc)) from exc

    return AtrSizedCandidate(
        atr=stop.atr,
        atr_multiple=stop.atr_multiple,
        reference_price=stop.reference_price,
        stop_distance=stop.stop_distance,
        stop_price=stop.stop_price,
        quantity=quantity_decimal,
        quantity_scale=canonical_quantity_scale,
        candidate_notional=candidate_notional,
        money_scale=canonical_money_scale,
    )


def build_atr_stop_candidate_for_strategy(
    *,
    parameters: MeanReversionParameters | MomentumBreakoutParameters | TrendFollowingParameters,
    risk_config: RiskConfig,
    account_equity: Decimal,
    atr: Decimal,
    reference_price: Decimal,
    quantity_scale: int,
    money_scale: int,
) -> AtrSizedCandidate:
    """Compose stop-distance ownership resolution with sizing: resolve the
    authoritative ATR multiple for ``parameters``' strategy type, then size
    the resulting candidate. The single end-to-end entry point this slice
    adds — everything else is independently callable for a caller that
    already knows which multiple applies."""
    atr_multiple = resolve_stop_atr_multiple(parameters)
    return size_atr_stop_candidate(
        account_equity=account_equity,
        risk_config=risk_config,
        atr=atr,
        atr_multiple=atr_multiple,
        reference_price=reference_price,
        quantity_scale=quantity_scale,
        money_scale=money_scale,
    )
