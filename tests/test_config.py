"""Tests for tradebot.core.config: the real config/ files must parse and validate."""

import pytest
from pydantic import ValidationError

from tradebot.core.config import (
    RiskConfig,
    Settings,
    StrategyConfig,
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

    assert by_name["spy_mean_reversion"].parameters["entry_threshold_sigma"] == 1.5
    assert by_name["qqq_mean_reversion"].parameters["entry_threshold_sigma"] == 1.8
    assert by_name["btc_momentum_breakout"].parameters["volume_multiple"] == 1.5
    assert by_name["gld_trend_following"].parameters["atr_trail_multiple"] == 3.0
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
