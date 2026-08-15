"""Tests for tradebot.backtest.config: BacktestConfig, CostConfig, and
load_backtest_config() against the real config/backtest.yaml.
"""

import decimal
from decimal import Decimal, localcontext
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from tradebot.backtest.config import (
    MAX_BASIS_POINTS,
    MAX_COMMISSION_USD,
    BacktestConfig,
    CostConfig,
    load_backtest_config,
)


class _HostileDecimalSubclass(Decimal):
    """A Decimal subclass — used to prove CanonicalDecimal rejects it
    outright rather than silently accepting its exponent/precision."""


# --- load_backtest_config: the real config/backtest.yaml ---


def test_load_backtest_config_matches_committed_defaults():
    config = load_backtest_config()
    assert config.starting_cash == Decimal("100000.00")
    assert config.currency == "USD"
    assert config.annualization_factor == 252
    assert config.costs.half_spread_bps == Decimal("1")
    assert config.costs.slippage_bps == Decimal("2")
    assert config.costs.commission_per_order == Decimal("0")
    assert config.costs.commission_per_unit == Decimal("0")
    assert config.costs.commission_minimum == Decimal("0")


def test_backtest_config_default_construction_matches_committed_defaults():
    """Direct Python construction (no YAML) must use the same committed
    defaults as config/backtest.yaml — the two must never silently drift
    apart."""
    config = BacktestConfig()
    assert config.starting_cash == Decimal("100000.00")
    assert config.currency == "USD"
    assert config.annualization_factor == 252
    assert config.costs == CostConfig()
    assert config.costs.half_spread_bps == Decimal("1")
    assert config.costs.slippage_bps == Decimal("2")
    assert config.costs.commission_per_order == Decimal("0")
    assert config.costs.commission_per_unit == Decimal("0")
    assert config.costs.commission_minimum == Decimal("0")


def test_load_backtest_config_missing_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_backtest_config(config_dir=tmp_path)


def test_load_backtest_config_rejects_malformed_yaml(tmp_path):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "backtest.yaml").write_text("starting_cash: [unterminated", encoding="utf-8")
    with pytest.raises(ValueError):
        load_backtest_config(config_dir=config_dir)


def test_load_backtest_config_rejects_non_mapping_root(tmp_path):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "backtest.yaml").write_text(
        yaml.safe_dump(["not", "a", "mapping"]), encoding="utf-8"
    )
    with pytest.raises(ValueError):
        load_backtest_config(config_dir=config_dir)


def test_load_backtest_config_rejects_unknown_field(tmp_path):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    data = {
        "starting_cash": "100000.00",
        "annualization_factor": 252,
        "costs": {
            "half_spread_bps": "1",
            "slippage_bps": "2",
            "commission_per_order": "0",
            "commission_per_unit": "0",
            "commission_minimum": "0",
        },
        "unexpected_field": 123,
    }
    (config_dir / "backtest.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")
    with pytest.raises(ValidationError):
        load_backtest_config(config_dir=config_dir)


def test_load_backtest_config_overridable(tmp_path):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    data = {
        "starting_cash": "250000.50",
        "currency": "EUR",
        "annualization_factor": 365,
        "costs": {
            "half_spread_bps": "3",
            "slippage_bps": "4",
            "commission_per_order": "1.00",
            "commission_per_unit": "0.005",
            "commission_minimum": "0.50",
        },
    }
    (config_dir / "backtest.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")
    config = load_backtest_config(config_dir=config_dir)
    assert config.starting_cash == Decimal("250000.50")
    assert config.currency == "EUR"
    assert config.annualization_factor == 365
    assert config.costs.half_spread_bps == Decimal("3")
    assert config.costs.commission_per_unit == Decimal("0.005")


def test_load_backtest_config_preserves_exact_decimal_under_hostile_context(tmp_path):
    """The YAML string -> Decimal conversion must never consult the
    ambient Decimal context (precision/rounding/traps)."""
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    data = {
        "starting_cash": "100000.12345678",
        "annualization_factor": 252,
        "costs": {
            "half_spread_bps": "1.12345678",
            "slippage_bps": "2",
            "commission_per_order": "0",
            "commission_per_unit": "0",
            "commission_minimum": "0",
        },
    }
    (config_dir / "backtest.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")

    with localcontext() as ctx:
        ctx.prec = 2
        config = load_backtest_config(config_dir=config_dir)

    assert config.starting_cash == Decimal("100000.12345678")
    assert config.costs.half_spread_bps == Decimal("1.12345678")


# --- BacktestConfig: positive cash, finite, frozen, extra-forbid ---


def test_backtest_config_frozen_rejects_mutation():
    config = BacktestConfig()
    with pytest.raises(ValidationError):
        config.starting_cash = Decimal("1")


def test_backtest_config_rejects_unknown_field():
    with pytest.raises(ValidationError):
        BacktestConfig.model_validate({"starting_cash": "100000.00", "bogus": 1})


@pytest.mark.parametrize("bad_value", [Decimal("0"), Decimal("-1"), Decimal("-100000.00")])
def test_backtest_config_rejects_non_positive_starting_cash(bad_value):
    with pytest.raises(ValidationError):
        BacktestConfig(starting_cash=bad_value)


@pytest.mark.parametrize("bad_value", [Decimal("Infinity"), Decimal("-Infinity"), Decimal("NaN")])
def test_backtest_config_rejects_non_finite_starting_cash(bad_value):
    with pytest.raises(ValidationError):
        BacktestConfig(starting_cash=bad_value)


def test_backtest_config_rejects_float_starting_cash():
    with pytest.raises(ValidationError):
        BacktestConfig.model_validate({"starting_cash": 100000.0})


def test_backtest_config_accepts_int_starting_cash_exactly():
    config = BacktestConfig.model_validate({"starting_cash": 100000})
    assert config.starting_cash == Decimal("100000")


@pytest.mark.parametrize("bad_value", [0, -1, True])
def test_backtest_config_rejects_non_positive_annualization_factor(bad_value):
    with pytest.raises(ValidationError):
        BacktestConfig(annualization_factor=bad_value)


# --- BacktestConfig.currency: canonical 3-letter uppercase ASCII, default USD ---


def test_backtest_config_currency_defaults_to_usd():
    config = BacktestConfig()
    assert config.currency == "USD"


def test_backtest_config_currency_yaml_round_trip(tmp_path):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    data = {"starting_cash": "100000.00", "currency": "GBP"}
    (config_dir / "backtest.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")
    config = load_backtest_config(config_dir=config_dir)
    assert config.currency == "GBP"


def test_backtest_config_currency_frozen_rejects_mutation():
    config = BacktestConfig()
    with pytest.raises(ValidationError):
        config.currency = "EUR"


def test_backtest_config_currency_field_rejects_unknown_extra_field():
    with pytest.raises(ValidationError):
        BacktestConfig.model_validate({"currency": "USD", "bogus": 1})


@pytest.mark.parametrize(
    "bad_value",
    [
        "",
        "   ",
        "usd",
        "Usd",
        " USD",
        "USD ",
        "US",
        "USDX",
        "12D",
        "US1",
    ],
)
def test_backtest_config_rejects_non_canonical_currency(bad_value):
    with pytest.raises(ValidationError):
        BacktestConfig(currency=bad_value)


@pytest.mark.parametrize("bad_value", [1, 1.0, True, None, ("U", "S", "D")])
def test_backtest_config_rejects_non_string_currency(bad_value):
    with pytest.raises(ValidationError):
        BacktestConfig.model_validate({"currency": bad_value})


# --- CostConfig: bounded nonnegative, frozen, extra-forbid ---

_COST_FIELDS = (
    "half_spread_bps",
    "slippage_bps",
    "commission_per_order",
    "commission_per_unit",
    "commission_minimum",
    "commission_bps",
)

_BASIS_POINT_FIELDS = ("half_spread_bps", "slippage_bps", "commission_bps")


def test_cost_config_defaults():
    costs = CostConfig()
    assert costs.half_spread_bps == Decimal("1")
    assert costs.slippage_bps == Decimal("2")
    assert costs.commission_per_order == Decimal("0")
    assert costs.commission_per_unit == Decimal("0")
    assert costs.commission_minimum == Decimal("0")
    assert costs.commission_bps == Decimal("0")


def test_load_backtest_config_matches_committed_defaults_commission_bps():
    """Phase 9 Task 3's new field must default to zero for the committed
    config/backtest.yaml, which never sets it -- every Phase 8 caller and
    artifact is preserved exactly."""
    config = load_backtest_config()
    assert config.costs.commission_bps == Decimal("0")


def test_cost_config_frozen_rejects_mutation():
    costs = CostConfig()
    with pytest.raises(ValidationError):
        costs.half_spread_bps = Decimal("5")


def test_cost_config_rejects_unknown_field():
    with pytest.raises(ValidationError):
        CostConfig.model_validate({"half_spread_bps": "1", "bogus": 1})


@pytest.mark.parametrize("field_name", _COST_FIELDS)
def test_cost_config_rejects_negative_value(field_name):
    with pytest.raises(ValidationError):
        CostConfig(**{field_name: Decimal("-0.01")})


@pytest.mark.parametrize("field_name", _COST_FIELDS)
@pytest.mark.parametrize("bad_value", [Decimal("Infinity"), Decimal("-Infinity"), Decimal("NaN")])
def test_cost_config_rejects_non_finite_value(field_name, bad_value):
    with pytest.raises(ValidationError):
        CostConfig(**{field_name: bad_value})


@pytest.mark.parametrize("field_name", _BASIS_POINT_FIELDS)
def test_cost_config_rejects_basis_points_above_bound(field_name):
    with pytest.raises(ValidationError):
        CostConfig(**{field_name: MAX_BASIS_POINTS + Decimal("0.01")})


@pytest.mark.parametrize("field_name", _BASIS_POINT_FIELDS)
def test_cost_config_accepts_basis_points_at_exact_bound(field_name):
    costs = CostConfig(**{field_name: MAX_BASIS_POINTS})
    assert getattr(costs, field_name) == MAX_BASIS_POINTS


@pytest.mark.parametrize("field_name", _BASIS_POINT_FIELDS)
def test_cost_config_rejects_exactly_ten_thousand_basis_points(field_name):
    """10000 bps = 100% of the reference price: a positive-price API must
    never accept a cost stage capable of reducing a positive price to
    zero, so this must be rejected regardless of MAX_BASIS_POINTS."""
    with pytest.raises(ValidationError):
        CostConfig(**{field_name: Decimal("10000")})


@pytest.mark.parametrize("field_name", _BASIS_POINT_FIELDS)
def test_cost_config_rejects_one_scaled_unit_above_max_basis_points(field_name):
    """MAX_BASIS_POINTS=1000 is a hard ceiling: one scaled unit (10^-8)
    above it must be rejected, not just values approaching 10000."""
    with pytest.raises(ValidationError):
        CostConfig(**{field_name: MAX_BASIS_POINTS + Decimal("0.00000001")})


@pytest.mark.parametrize(
    "field_name", ("commission_per_order", "commission_per_unit", "commission_minimum")
)
def test_cost_config_rejects_commission_above_bound(field_name):
    with pytest.raises(ValidationError):
        CostConfig(**{field_name: MAX_COMMISSION_USD + Decimal("0.01")})


@pytest.mark.parametrize("field_name", _COST_FIELDS)
def test_cost_config_accepts_zero(field_name):
    costs = CostConfig(**{field_name: Decimal("0")})
    assert getattr(costs, field_name) == Decimal("0")


@pytest.mark.parametrize("field_name", _COST_FIELDS)
def test_cost_config_rejects_float(field_name):
    with pytest.raises(ValidationError):
        CostConfig.model_validate({field_name: 1.5})


@pytest.mark.parametrize("field_name", _COST_FIELDS)
def test_cost_config_rejects_bool(field_name):
    with pytest.raises(ValidationError):
        CostConfig.model_validate({field_name: True})


def test_cost_config_string_field_parses_exact_decimal():
    costs = CostConfig.model_validate({"half_spread_bps": "1.5"})
    assert costs.half_spread_bps == Decimal("1.5")


def test_cost_config_rejects_unparsable_decimal_string():
    with pytest.raises(ValidationError):
        CostConfig.model_validate({"half_spread_bps": "not-a-number"})


# --- CanonicalDecimal: hostile representations are rejected/canonicalized ---


@pytest.mark.parametrize("field_name", _COST_FIELDS)
def test_cost_config_rejects_decimal_subclass(field_name):
    with pytest.raises(ValidationError):
        CostConfig(**{field_name: _HostileDecimalSubclass("1")})


def test_cost_config_canonicalizes_signed_zero_to_unsigned():
    costs = CostConfig(half_spread_bps=Decimal("-0"), slippage_bps=Decimal("-0.00"))
    assert costs.half_spread_bps.as_tuple() == Decimal(0).as_tuple()
    assert costs.slippage_bps.as_tuple() == Decimal(0).as_tuple()
    assert str(costs.half_spread_bps) == "0"


def test_cost_config_canonicalizes_hostile_exponent_zero_to_unsigned():
    costs = CostConfig(
        half_spread_bps=Decimal("0E+999999999"), slippage_bps=Decimal("-0E-999999999")
    )
    assert costs.half_spread_bps.as_tuple() == Decimal(0).as_tuple()
    assert costs.slippage_bps.as_tuple() == Decimal(0).as_tuple()


@pytest.mark.parametrize("field_name", _COST_FIELDS)
def test_cost_config_accepts_exactly_max_supported_scale_fractional_digits(field_name):
    costs = CostConfig(**{field_name: Decimal("1.00000001")})
    assert getattr(costs, field_name) == Decimal("1.00000001")


@pytest.mark.parametrize("field_name", _COST_FIELDS)
def test_cost_config_rejects_more_than_max_supported_scale_fractional_digits(field_name):
    with pytest.raises(ValidationError):
        CostConfig(**{field_name: Decimal("1.000000001")})


@pytest.mark.parametrize("field_name", _COST_FIELDS)
def test_cost_config_rejects_huge_positive_exponent_cheaply(field_name):
    with pytest.raises(ValidationError):
        CostConfig(**{field_name: Decimal("1E+999999999")})


@pytest.mark.parametrize("field_name", _COST_FIELDS)
def test_cost_config_rejects_huge_negative_exponent_cheaply(field_name):
    with pytest.raises(ValidationError):
        CostConfig(**{field_name: Decimal("1E-999999999")})


def test_backtest_config_rejects_decimal_subclass_starting_cash():
    with pytest.raises(ValidationError):
        BacktestConfig(starting_cash=_HostileDecimalSubclass("100000.00"))


def test_backtest_config_accepts_exact_signed_64_bit_scaled_boundary():
    config = BacktestConfig(starting_cash=Decimal("92233720368.54775807"))
    assert config.starting_cash == Decimal("92233720368.54775807")


def test_backtest_config_rejects_one_scaled_unit_above_signed_64_bit_boundary():
    with pytest.raises(ValidationError):
        BacktestConfig(starting_cash=Decimal("92233720368.54775808"))


def test_backtest_config_canonicalizes_hostile_exponent_zero_starting_cash():
    """A hostile-exponent zero starting_cash must still be rejected — not
    because the hostile exponent itself is dangerous, but because the
    canonical value (zero) is not positive."""
    with pytest.raises(ValidationError):
        BacktestConfig(starting_cash=Decimal("0E+999999999"))


def test_cost_config_is_exact_under_low_precision_all_traps_context():
    with decimal.localcontext() as ctx:
        ctx.prec = 1
        ctx.traps[decimal.Inexact] = True
        ctx.traps[decimal.Rounded] = True
        ctx.traps[decimal.InvalidOperation] = True
        ctx.traps[decimal.Overflow] = True
        ctx.traps[decimal.Underflow] = True
        costs = CostConfig(half_spread_bps=Decimal("1.12345678"), slippage_bps=Decimal("-0"))
        with pytest.raises(ValidationError):
            CostConfig(half_spread_bps=Decimal("1.000000001"))
        with pytest.raises(ValidationError):
            CostConfig(half_spread_bps=Decimal("1E+999999999"))

    assert costs.half_spread_bps == Decimal("1.12345678")
    assert costs.slippage_bps.as_tuple() == Decimal(0).as_tuple()


def test_backtest_config_semantic_validation_survives_python_optimized_mode():
    import subprocess
    import sys
    import textwrap

    script = textwrap.dedent(f"""
        import sys
        sys.path.insert(0, {str(Path(__file__).resolve().parents[2] / "src")!r})
        from decimal import Decimal
        from pydantic import ValidationError
        from tradebot.backtest.config import BacktestConfig

        try:
            BacktestConfig(starting_cash=Decimal("-1"))
        except ValidationError:
            print("OK")
        else:
            raise SystemExit("negative starting_cash was accepted")
        """)
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


def test_cost_config_hostile_decimal_and_currency_validation_survives_python_optimized_mode():
    import subprocess
    import sys
    import textwrap

    script = textwrap.dedent(f"""
        import sys
        sys.path.insert(0, {str(Path(__file__).resolve().parents[2] / "src")!r})
        from decimal import Decimal
        from pydantic import ValidationError
        from tradebot.backtest.config import BacktestConfig, CostConfig

        costs = CostConfig(half_spread_bps=Decimal("-0"), slippage_bps=Decimal("0E+999999999"))
        assert str(costs.half_spread_bps) == "0", costs.half_spread_bps
        assert str(costs.slippage_bps) == "0", costs.slippage_bps

        for bad_value in (Decimal("1.000000001"), Decimal("1E+999999999"), Decimal("1E-999999999")):
            try:
                CostConfig(half_spread_bps=bad_value)
            except ValidationError:
                pass
            else:
                raise SystemExit(f"hostile half_spread_bps {{bad_value!r}} was accepted")

        for bad_currency in ("usd", "", "US", "USDX"):
            try:
                BacktestConfig(currency=bad_currency)
            except ValidationError:
                pass
            else:
                raise SystemExit(f"non-canonical currency {{bad_currency!r}} was accepted")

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
