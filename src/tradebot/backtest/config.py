"""Backtest configuration (config/backtest.yaml): starting cash,
annualization factor, and pessimistic transaction-cost parameters.

Per CLAUDE.md rule #7, values live in YAML under config/, not hardcoded —
this module only parses and validates what config/backtest.yaml declares,
mirroring tradebot.core.config's load_*() convention.

Every monetary/cost field is a Decimal, not a float: YAML gives us str/int/
bool/float, and _parse_decimal below is the one conversion point, built
directly from the raw value's own digits (str) or exact int conversion —
never through a context-consulting arithmetic Decimal operation — so
loading is unaffected by the ambient Decimal context's precision, rounding
mode, or traps (the same discipline core.scaled_decimal documents for
scaled-integer conversion). float is rejected outright: a YAML author who
wants an exact decimal must quote it as a string.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Annotated

import yaml
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, model_validator

from tradebot.core.scaled_decimal import MAX_SCALED_INT, MAX_SUPPORTED_SCALE, MIN_SCALED_INT

DEFAULT_CONFIG_DIR = Path(__file__).resolve().parents[3] / "config"

MAX_BASIS_POINTS = Decimal("1000")
"""Defensive sanity ceiling for a basis-point cost field: 1000 bps (10%
of the reference price) per stage. This is already far beyond any
realistic committed default, and is deliberately far below 10000 bps
(100% of the reference price): even with a SELL reference price
quantized to the smallest representable positive amount
(MAX_SUPPORTED_SCALE=8 fractional digits) and both half-spread and
slippage stages simultaneously at this ceiling, floor-quantizing the
composed SELL execution price can never reach zero (unlike a ceiling
approaching 10000 bps, which can). 10000 bps exactly is never accepted
regardless: a BasisPointSpread/BasisPointSlippage stage with bps=10000
would map a positive SELL reference price to exactly zero, and
CompositeCostModel's positive-price API must never accept a cost stage
capable of doing that. No committed config approaches this ceiling; it
exists to reject a config typo (e.g. a missing decimal point), not to
describe a real-world spread/slippage figure."""

MAX_COMMISSION_USD = Decimal("1000000")
"""Defensive sanity ceiling for a per-order/per-unit/minimum commission
figure, in USD. Same purpose as MAX_BASIS_POINTS: reject a typo, not
describe a real fee schedule."""


_MAX_BOUNDED_DECIMAL_INTEGER_DIGITS = len(str(MAX_SCALED_INT))
"""Matches core.scaled_decimal.MAX_SCALED_INT's digit count (2**63 - 1):
the repository's persisted-money magnitude boundary for a signed 64-bit
SQLite INTEGER column."""

_MAX_POSITIVE_SCALED_DIGITS = tuple(int(digit) for digit in str(MAX_SCALED_INT))
_MAX_NEGATIVE_SCALED_DIGITS = tuple(int(digit) for digit in str(abs(MIN_SCALED_INT)))


def _canonicalize_bounded_decimal(value: Decimal) -> Decimal:
    """Canonicalize a numerically-zero Decimal — signed (``Decimal('-0')``)
    or hostile-exponent (``Decimal('0E+999999')``) — to unsigned
    ``Decimal(0)``, then cheaply reject any exponent/magnitude outside the
    repository's persisted-money domain (core.scaled_decimal's signed
    64-bit scaled-integer bound, MAX_SUPPORTED_SCALE fractional digits)
    using only integer length/exponent comparisons — never ``10 **
    exponent`` or a context-consulting Decimal comparison — before any
    arithmetic on this value ever runs (mirrors
    risk.position_limits._require_bounded_exact_money). Assumes `value` is
    already an exact, non-subclass, finite-or-nonfinite Decimal; nonfinite
    values (Infinity/NaN, whose as_tuple() exponent is not an int) are
    rejected outright."""
    sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise ValueError(f"expected a finite Decimal, got {value!r}")
    if all(digit == 0 for digit in digits):
        return Decimal(0)
    if -exponent > MAX_SUPPORTED_SCALE:
        raise ValueError(f"expected at most {MAX_SUPPORTED_SCALE} fractional digits, got {value!r}")
    scaled_exponent = exponent + MAX_SUPPORTED_SCALE
    scaled_length = len(digits) + scaled_exponent
    if scaled_length > _MAX_BOUNDED_DECIMAL_INTEGER_DIGITS:
        raise ValueError(f"expected a bounded Decimal magnitude, got {value!r}")
    if scaled_length == _MAX_BOUNDED_DECIMAL_INTEGER_DIGITS:
        scaled_digits = digits + (0,) * scaled_exponent
        boundary = _MAX_NEGATIVE_SCALED_DIGITS if sign else _MAX_POSITIVE_SCALED_DIGITS
        if scaled_digits > boundary:
            raise ValueError(f"expected a bounded Decimal magnitude, got {value!r}")
    return value


def _parse_decimal(value: object) -> Decimal:
    """Convert a YAML-sourced value to Decimal without consulting the
    ambient Decimal context. A Decimal passes through unchanged only if
    it is an exact built-in Decimal, never a subclass (direct Python
    construction, e.g. in tests); an int converts exactly (Decimal(int)
    never loses precision); a str parses via the Decimal constructor
    itself, which reads its own digits and never rounds through the
    ambient context. bool and float are rejected outright — bool because
    it is not a numeric config value, float because its binary
    representation can silently misrepresent an exact decimal figure
    (e.g. 0.1). Every result is then canonicalized/bounded by
    _canonicalize_bounded_decimal before it can reach any comparison or
    arithmetic."""
    if isinstance(value, bool):
        raise ValueError(
            f"expected a canonical decimal string, int, or Decimal, got bool {value!r}"
        )
    if isinstance(value, Decimal):
        if type(value) is not Decimal:
            raise ValueError(
                f"expected an exact Decimal, not a subclass, got {type(value).__name__}"
            )
        return _canonicalize_bounded_decimal(value)
    if isinstance(value, int):
        return _canonicalize_bounded_decimal(Decimal(value))
    if isinstance(value, str):
        try:
            parsed = Decimal(value)
        except InvalidOperation as exc:
            raise ValueError(f"invalid decimal string {value!r}") from exc
        return _canonicalize_bounded_decimal(parsed)
    raise ValueError(
        f"expected a canonical decimal string, int, or Decimal, got {type(value).__name__}"
    )


CanonicalDecimal = Annotated[Decimal, BeforeValidator(_parse_decimal), Field(strict=True)]
"""A Decimal field that accepts a canonical decimal string, an exact int,
or a Decimal instance — never a float, bool, or Decimal subclass — parsed
independent of the ambient Decimal context and canonicalized/bounded to
the repository's persisted-money domain (see _parse_decimal,
_canonicalize_bounded_decimal)."""


def _require_canonical_currency(value: object) -> str:
    """Reject anything but an exact three-letter uppercase ASCII currency
    code — no blank, lowercase, whitespace, or wrong-length string."""
    if type(value) is not str or len(value) != 3 or any(not ("A" <= ch <= "Z") for ch in value):
        raise ValueError(
            f"expected an exact three-letter uppercase ASCII currency code, got {value!r}"
        )
    return value


CanonicalCurrency = Annotated[str, BeforeValidator(_require_canonical_currency), Field(strict=True)]
"""A currency field that accepts only a canonical three-letter uppercase
ASCII code (see _require_canonical_currency)."""


def _require_finite(name: str, value: Decimal) -> None:
    if not value.is_finite():
        raise ValueError(f"{name} must be finite, got {value!r}")


def _require_bounded_nonnegative(name: str, value: Decimal, maximum: Decimal) -> None:
    _require_finite(name, value)
    if value < 0:
        raise ValueError(f"{name} must be >= 0, got {value!r}")
    if value > maximum:
        raise ValueError(f"{name} must be <= {maximum!r}, got {value!r}")


class CostConfig(BaseModel):
    """Pessimistic, immutable transaction-cost parameters. Task 2's
    ExecutionCostModel/CompositeCostModel consume this shape; Task 1 only
    defines and validates it."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    half_spread_bps: CanonicalDecimal = Decimal("1")
    slippage_bps: CanonicalDecimal = Decimal("2")
    commission_per_order: CanonicalDecimal = Decimal("0")
    commission_per_unit: CanonicalDecimal = Decimal("0")
    commission_minimum: CanonicalDecimal = Decimal("0")
    commission_bps: CanonicalDecimal = Decimal("0")
    """Pessimistic commission charged on executed notional (Phase 9 Task 3),
    in addition to `commission_per_order`/`commission_per_unit`/
    `commission_minimum` -- e.g. BTC/USD's 25 bps-per-side lowest-volume
    Alpaca taker tier. Defaults to exact Decimal zero, preserving every
    Phase 8 caller/artifact that never set this field."""

    @model_validator(mode="after")
    def _validate(self) -> CostConfig:
        _require_bounded_nonnegative(
            "CostConfig.half_spread_bps", self.half_spread_bps, MAX_BASIS_POINTS
        )
        _require_bounded_nonnegative("CostConfig.slippage_bps", self.slippage_bps, MAX_BASIS_POINTS)
        _require_bounded_nonnegative(
            "CostConfig.commission_bps", self.commission_bps, MAX_BASIS_POINTS
        )
        _require_bounded_nonnegative(
            "CostConfig.commission_per_order", self.commission_per_order, MAX_COMMISSION_USD
        )
        _require_bounded_nonnegative(
            "CostConfig.commission_per_unit", self.commission_per_unit, MAX_COMMISSION_USD
        )
        _require_bounded_nonnegative(
            "CostConfig.commission_minimum", self.commission_minimum, MAX_COMMISSION_USD
        )
        return self


class BacktestConfig(BaseModel):
    """Top-level backtest engine configuration (config/backtest.yaml)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    starting_cash: CanonicalDecimal = Decimal("100000.00")
    currency: CanonicalCurrency = "USD"
    annualization_factor: int = Field(default=252, gt=0, strict=True)
    costs: CostConfig = Field(default_factory=CostConfig)

    @model_validator(mode="after")
    def _validate(self) -> BacktestConfig:
        _require_finite("BacktestConfig.starting_cash", self.starting_cash)
        if self.starting_cash <= 0:
            raise ValueError(
                f"BacktestConfig.starting_cash must be positive, got {self.starting_cash!r}"
            )
        return self


def _read_yaml_mapping(path: Path) -> dict:
    text = path.read_text(encoding="utf-8")
    try:
        loaded = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ValueError(f"invalid YAML in {path}: {exc}") from exc
    if loaded is None:
        loaded = {}
    if not isinstance(loaded, dict):
        raise ValueError(
            f"{path} must contain a YAML mapping at its root, got {type(loaded).__name__}"
        )
    return loaded


def load_backtest_config(config_dir: Path = DEFAULT_CONFIG_DIR) -> BacktestConfig:
    """Load and validate config/backtest.yaml (or backtest.yaml under
    `config_dir`, for tests). Raises FileNotFoundError if the file is
    missing, ValueError for malformed/non-mapping YAML, and
    pydantic.ValidationError for a schema violation."""
    return BacktestConfig.model_validate(_read_yaml_mapping(config_dir / "backtest.yaml"))
