"""Tests for tradebot.backtest.validation_costs.build_cost_scenario
(Phase 9 Task 3)."""

from __future__ import annotations

from decimal import Decimal, Inexact, Rounded, localcontext

import pytest

from tradebot.backtest.config import BacktestConfig, CostConfig, load_backtest_config
from tradebot.backtest.validation_costs import build_cost_scenario
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_strategy_configs

_BASE = load_backtest_config()


def _strategy(name: str):
    configs = {c.name: c for c in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    return configs[name]


_BTC = _strategy("btc_momentum_breakout")
_SPY = _strategy("spy_mean_reversion")


def test_crypto_scenario_charges_25bps_commission_at_one_times() -> None:
    scenario = build_cost_scenario(_BTC, 1, _BASE)
    assert scenario.costs.commission_bps == Decimal("25")


def test_equity_scenario_keeps_zero_commission_bps() -> None:
    scenario = build_cost_scenario(_SPY, 1, _BASE)
    assert scenario.costs.commission_bps == Decimal("0")


def test_equity_scenario_preserves_configured_commission_bps() -> None:
    base = BacktestConfig(costs=CostConfig(commission_bps=Decimal("7.25")))
    assert build_cost_scenario(_SPY, 1, base).costs.commission_bps == Decimal("7.25")
    assert build_cost_scenario(_SPY, 3, base).costs.commission_bps == Decimal("21.75")


def test_crypto_scenario_never_reduces_configured_commission_bps() -> None:
    below_floor = BacktestConfig(costs=CostConfig(commission_bps=Decimal("10")))
    above_floor = BacktestConfig(costs=CostConfig(commission_bps=Decimal("30")))
    assert build_cost_scenario(_BTC, 1, below_floor).costs.commission_bps == Decimal("25")
    assert build_cost_scenario(_BTC, 2, above_floor).costs.commission_bps == Decimal("60")


def test_commission_scaling_is_exact_under_hostile_decimal_context() -> None:
    base = BacktestConfig(costs=CostConfig(commission_bps=Decimal("30.12345678")))
    with localcontext() as context:
        context.prec = 1
        context.traps[Inexact] = True
        context.traps[Rounded] = True
        scenario = build_cost_scenario(_BTC, 3, base)
    assert scenario.costs.commission_bps == Decimal("90.37037034")


def test_multiplier_never_reduces_any_cost() -> None:
    one = build_cost_scenario(_BTC, 1, _BASE)
    two = build_cost_scenario(_BTC, 2, _BASE)
    assert two.costs.commission_bps == one.costs.commission_bps * 2
    assert two.costs.half_spread_bps == one.costs.half_spread_bps * 2
    assert two.costs.slippage_bps == one.costs.slippage_bps * 2


def test_multiplier_one_matches_base_scenario_spread_and_slippage() -> None:
    scenario = build_cost_scenario(_SPY, 1, _BASE)
    assert scenario.costs.half_spread_bps == _BASE.costs.half_spread_bps
    assert scenario.costs.slippage_bps == _BASE.costs.slippage_bps


def test_multiplier_preserves_flat_and_per_unit_commission_unscaled() -> None:
    base_with_flat = _BASE.model_copy(
        update={
            "costs": _BASE.costs.model_copy(
                update={
                    "commission_per_order": Decimal("1.00"),
                    "commission_per_unit": Decimal("0.01"),
                }
            )
        }
    )
    scenario = build_cost_scenario(_SPY, 3, base_with_flat)
    assert scenario.costs.commission_per_order == Decimal("1.00")
    assert scenario.costs.commission_per_unit == Decimal("0.01")


def test_rejects_nonpositive_multiplier() -> None:
    with pytest.raises(ValueError):
        build_cost_scenario(_SPY, 0, _BASE)


def test_rejects_non_int_multiplier() -> None:
    with pytest.raises(ValueError):
        build_cost_scenario(_SPY, 1.0, _BASE)


def test_scenario_starting_cash_and_currency_preserved() -> None:
    scenario = build_cost_scenario(_SPY, 2, _BASE)
    assert scenario.starting_cash == _BASE.starting_cash
    assert scenario.currency == _BASE.currency


def test_rejects_constructed_invalid_strategy_parameters() -> None:
    invalid_parameters = _SPY.parameters.model_copy(update={"moving_average_period": 1})
    invalid_strategy = _SPY.model_copy(update={"parameters": invalid_parameters})
    with pytest.raises(ValueError):
        build_cost_scenario(invalid_strategy, 1, _BASE)


def test_rejects_constructed_invalid_nested_cost_config() -> None:
    invalid_costs = _BASE.costs.model_copy(update={"commission_bps": Decimal("-1")})
    invalid_base = _BASE.model_copy(update={"costs": invalid_costs})
    with pytest.raises(ValueError):
        build_cost_scenario(_SPY, 1, invalid_base)


def test_rejects_constructed_invalid_top_level_backtest_config() -> None:
    invalid_base = _BASE.model_copy(update={"starting_cash": Decimal("-1")})
    with pytest.raises(ValueError):
        build_cost_scenario(_SPY, 1, invalid_base)
