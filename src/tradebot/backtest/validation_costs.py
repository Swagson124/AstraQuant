"""Phase 9 Task 3: asset-aware cost scenarios.

`build_cost_scenario` derives one strategy's pessimistic per-multiplier
`BacktestConfig` from a base config -- BTC/USD gets the documented 25 bps
lowest-volume Alpaca taker commission per side (design doc, "Asset-aware
costs"); equities preserve any configured commission, while BTC/USD uses
the greater of that configured value and the 25 bps floor. The multiplier
scales `half_spread_bps`, `slippage_bps`, and
`commission_bps` together -- exactly, never through the ambient Decimal
context -- and never any other field, so it can only ever raise a cost,
never reduce one.

Pure module: no broker SDK, no environment, no network, no SQLite -- its
only inputs are an already-validated `StrategyConfig` and `BacktestConfig`.
"""

from __future__ import annotations

from decimal import Decimal

from tradebot.backtest.config import BacktestConfig, CostConfig
from tradebot.core.config import (
    MeanReversionParameters,
    MomentumBreakoutParameters,
    StrategyConfig,
    TrendFollowingParameters,
)
from tradebot.core.exposure_ledger import _exact_product

__all__ = ["build_cost_scenario"]

_BTC_USD_COMMISSION_BPS = Decimal("25")
"""The documented lowest-volume Alpaca crypto taker tier, charged per side
(design doc, "Asset-aware costs")."""


def _is_crypto_symbol(symbol: str) -> bool:
    """BTC/USD-style pair notation ("/") is this codebase's existing
    convention for a crypto instrument (see config/settings.yaml's
    `symbols` list) -- never guessed from a hardcoded symbol allowlist, so
    a future crypto instrument needs no change here."""
    return "/" in symbol


def _scale_bps(value: Decimal, multiplier: int) -> Decimal:
    """Exact ``value * multiplier``, independent of the ambient Decimal
    context (mirrors backtest.costs's own exact-arithmetic discipline)."""
    return _exact_product(value, Decimal(multiplier))


def _exact_model_fields(value: object, expected_type: type) -> dict[str, object]:
    if type(value) is not expected_type:
        raise ValueError(f"expected exact {expected_type.__name__}, got {type(value).__name__}")
    fields = vars(value)
    if set(fields) != set(expected_type.model_fields):
        raise ValueError(f"{expected_type.__name__} has an invalid field shape")
    return {name: getattr(value, name) for name in expected_type.model_fields}


def _revalidate_strategy(value: object) -> StrategyConfig:
    fields = _exact_model_fields(value, StrategyConfig)
    parameter_types = {
        "mean_reversion": MeanReversionParameters,
        "momentum_breakout": MomentumBreakoutParameters,
        "trend_following": TrendFollowingParameters,
    }
    parameter_type = parameter_types.get(fields["strategy_type"])
    if parameter_type is None:
        raise ValueError(f"unknown strategy_type {fields['strategy_type']!r}")
    fields["parameters"] = _exact_model_fields(fields["parameters"], parameter_type)
    return StrategyConfig.model_validate(fields)


def _revalidate_backtest_config(value: object) -> BacktestConfig:
    fields = _exact_model_fields(value, BacktestConfig)
    fields["costs"] = CostConfig.model_validate(_exact_model_fields(fields["costs"], CostConfig))
    return BacktestConfig.model_validate(fields)


def build_cost_scenario(
    strategy: StrategyConfig, multiplier: int, base: BacktestConfig
) -> BacktestConfig:
    """Derive one asset-aware, multiplier-scaled `BacktestConfig` scenario
    from `base`. `multiplier` must be an exact positive int (1x is the
    least-stressed scenario and never reduces a configured cost). `commission_per_order`/
    `commission_per_unit`/`commission_minimum` are carried through from
    `base` unscaled -- the multiplier only ever scales spread, slippage,
    and the notional-basis-point commission (design doc, "Asset-aware
    costs")."""
    if type(multiplier) is not int or multiplier < 1:
        raise ValueError(f"multiplier must be an exact positive int, got {multiplier!r}")

    canonical_strategy = _revalidate_strategy(strategy)
    canonical_base = _revalidate_backtest_config(base)
    commission_floor = (
        _BTC_USD_COMMISSION_BPS if _is_crypto_symbol(canonical_strategy.symbol) else Decimal("0")
    )
    base_commission_bps = max(canonical_base.costs.commission_bps, commission_floor)

    scaled_costs = CostConfig(
        half_spread_bps=_scale_bps(canonical_base.costs.half_spread_bps, multiplier),
        slippage_bps=_scale_bps(canonical_base.costs.slippage_bps, multiplier),
        commission_per_order=canonical_base.costs.commission_per_order,
        commission_per_unit=canonical_base.costs.commission_per_unit,
        commission_minimum=canonical_base.costs.commission_minimum,
        commission_bps=_scale_bps(base_commission_bps, multiplier),
    )
    return BacktestConfig(
        starting_cash=canonical_base.starting_cash,
        currency=canonical_base.currency,
        annualization_factor=canonical_base.annualization_factor,
        costs=scaled_costs,
    )
