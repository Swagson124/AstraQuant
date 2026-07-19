"""Tests for tradebot.core.config: the real config/ files must parse and validate."""

import pytest
from pydantic import ValidationError

from tradebot.core.config import (
    MeanReversionParameters,
    MomentumBreakoutParameters,
    RiskConfig,
    Settings,
    StrategyConfig,
    TrendFollowingParameters,
    load_risk_config,
    load_settings,
    load_strategy_configs,
)


def test_load_settings():
    settings = load_settings()
    assert settings.environment == "paper"
    assert settings.timezone == "UTC"
    assert [s.symbol for s in settings.symbols] == ["SPY", "QQQ", "BTC/USD", "GLD", "USO"]
    assert {s.symbol: s.market_type for s in settings.symbols} == {
        "SPY": "equity",
        "QQQ": "equity",
        "BTC/USD": "crypto",
        "GLD": "equity",
        "USO": "equity",
    }
    assert settings.data.feed_tier == "iex"
    assert settings.data.adjustment == "all"


def test_load_risk_config():
    risk = load_risk_config()
    assert risk.risk_per_trade_pct == 1.0
    assert risk.per_position_max_pct == 25.0
    assert risk.gross_exposure_max_pct == 100.0
    assert risk.spy_qqq_combined_open_risk_max_pct == 1.5
    assert risk.daily_loss_limit_pct == 3.0
    assert risk.max_drawdown_circuit_breaker_pct == 10.0
    assert risk.hard_stop_required is True
    assert risk.never_increase_risk_after_loss is True
    assert risk.never_scale_up_after_wins is True
    assert risk.risk_on_correlation_rule is True
    assert risk.kill_switch_enabled is True


def test_load_strategy_configs():
    """The real config/strategies/*.yaml files, unmodified, must parse
    into the correct typed parameter model per strategy_type — this is
    the compatibility guarantee for tightening StrategyConfig.parameters
    from a generic dict into per-type pydantic models."""
    strategies = load_strategy_configs()
    by_name = {s.name: s for s in strategies}

    assert set(by_name) == {
        "spy_mean_reversion",
        "qqq_mean_reversion",
        "btc_momentum_breakout",
        "gld_trend_following",
        "uso_trend_following",
    }
    assert all(s.enabled is False for s in strategies)

    assert isinstance(by_name["spy_mean_reversion"].parameters, MeanReversionParameters)
    assert by_name["spy_mean_reversion"].parameters.entry_threshold_sigma == 1.5
    assert isinstance(by_name["qqq_mean_reversion"].parameters, MeanReversionParameters)
    assert by_name["qqq_mean_reversion"].parameters.entry_threshold_sigma == 1.8
    assert isinstance(by_name["btc_momentum_breakout"].parameters, MomentumBreakoutParameters)
    assert by_name["btc_momentum_breakout"].parameters.volume_multiple == 1.5
    assert isinstance(by_name["gld_trend_following"].parameters, TrendFollowingParameters)
    assert by_name["gld_trend_following"].parameters.atr_trail_multiple == 3.0
    assert isinstance(by_name["uso_trend_following"].parameters, TrendFollowingParameters)
    assert by_name["uso_trend_following"].symbol == "USO"


def test_settings_rejects_invalid_environment():
    with pytest.raises(ValidationError):
        Settings.model_validate(
            {
                "environment": "production",  # only paper|live are valid
                "timezone": "UTC",
                "symbols": ["SPY"],
                "data": {"provider": "alpaca", "feed_tier": "iex"},
                "logging": {"level": "INFO", "format": "json"},
            }
        )


def test_strategy_config_rejects_unknown_strategy_type():
    with pytest.raises(ValidationError):
        StrategyConfig.model_validate(
            {
                "name": "bogus",
                "symbol": "SPY",
                "strategy_type": "not_a_real_type",
                "timeframe": "15min",
                "enabled": False,
                "parameters": {},
            }
        )


def test_risk_config_requires_all_fields():
    with pytest.raises(ValidationError):
        RiskConfig.model_validate({"risk_per_trade_pct": 1.0})


# --- StrategyConfig.parameters: explicit per-strategy_type dispatch ---


def _strategy_config(**overrides):
    defaults = dict(
        name="test_strategy",
        symbol="SPY",
        strategy_type="mean_reversion",
        timeframe="15min",
        enabled=False,
        parameters={
            "moving_average_period": 20,
            "entry_threshold_sigma": 1.5,
            "exit_target": "mean",
        },
    )
    defaults.update(overrides)
    return StrategyConfig.model_validate(defaults)


def test_dispatches_mean_reversion_parameters():
    config = _strategy_config()
    assert isinstance(config.parameters, MeanReversionParameters)
    assert config.parameters.moving_average_period == 20


def test_dispatches_momentum_breakout_parameters():
    config = _strategy_config(
        strategy_type="momentum_breakout",
        parameters={"breakout_period": 20, "volume_multiple": 1.5, "atr_trail_multiple": 2.0},
    )
    assert isinstance(config.parameters, MomentumBreakoutParameters)
    assert config.parameters.breakout_period == 20


def test_dispatches_trend_following_parameters():
    config = _strategy_config(
        strategy_type="trend_following",
        parameters={"fast_ema_period": 50, "slow_ema_period": 200, "atr_trail_multiple": 3.0},
    )
    assert isinstance(config.parameters, TrendFollowingParameters)
    assert config.parameters.fast_ema_period == 50


def test_rejects_parameters_shaped_for_a_different_strategy_type():
    """The safeguard this dispatch exists for: a config claiming
    strategy_type=mean_reversion but whose parameters are actually
    trend_following-shaped (wrong fields entirely) must be rejected, not
    silently accepted via pydantic's union auto-detection picking
    whichever model happens to fit best."""
    with pytest.raises(ValidationError, match="moving_average_period"):
        _strategy_config(
            strategy_type="mean_reversion",
            parameters={"fast_ema_period": 50, "slow_ema_period": 200, "atr_trail_multiple": 3.0},
        )


def test_rejects_unknown_parameter_field_for_the_matched_type():
    """Proves the dispatch is strict, not permissive: an extra/misspelled
    field for the correct strategy_type is still an error, not silently
    ignored — catches a YAML typo instead of masking it."""
    with pytest.raises(ValidationError):
        _strategy_config(
            strategy_type="mean_reversion",
            parameters={
                "moving_average_period": 20,
                "entry_threshold_sigma": 1.5,
                "exit_target": "mean",
                "extra_unexpected_field": 123,
            },
        )


def test_rejects_incomplete_parameters_for_the_matched_type():
    with pytest.raises(ValidationError, match="entry_threshold_sigma"):
        _strategy_config(strategy_type="mean_reversion", parameters={"moving_average_period": 20})
