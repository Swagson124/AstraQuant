"""Tests for tradebot.core.config: the real config/ files must parse and validate."""

import math
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from tradebot.core.config import (
    ExecutionConfig,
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


def test_load_settings_includes_execution_config():
    settings = load_settings()
    assert settings.execution.crypto_protective_stop_limit_buffer_bps > 0


def test_execution_config_rejects_non_positive_buffer_bps():
    with pytest.raises(ValidationError):
        ExecutionConfig(crypto_protective_stop_limit_buffer_bps=0)


def test_execution_config_rejects_buffer_bps_at_or_above_ten_thousand():
    with pytest.raises(ValidationError):
        ExecutionConfig(crypto_protective_stop_limit_buffer_bps=10_000)


def test_execution_config_rejects_non_strict_int_buffer_bps():
    with pytest.raises(ValidationError):
        ExecutionConfig(crypto_protective_stop_limit_buffer_bps=50.0)
    with pytest.raises(ValidationError):
        ExecutionConfig(crypto_protective_stop_limit_buffer_bps=True)


def test_execution_config_frozen_rejects_mutation():
    config = ExecutionConfig(crypto_protective_stop_limit_buffer_bps=50)
    with pytest.raises(ValidationError):
        config.crypto_protective_stop_limit_buffer_bps = 100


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
    assert risk.min_order_notional_usd == 10.00


# --- min_order_notional_usd (Phase 7A audit amendment, item 7) ---


def _risk_config_dict(**overrides) -> dict:
    defaults = dict(
        risk_per_trade_pct=1.0,
        hard_stop_required=True,
        never_increase_risk_after_loss=True,
        never_scale_up_after_wins=True,
        per_position_max_pct=25.0,
        gross_exposure_max_pct=100.0,
        spy_qqq_combined_open_risk_max_pct=1.5,
        daily_loss_limit_pct=3.0,
        max_drawdown_circuit_breaker_pct=10.0,
        risk_on_correlation_rule=True,
        kill_switch_enabled=True,
        min_order_notional_usd=10.00,
    )
    defaults.update(overrides)
    return defaults


def test_risk_config_requires_min_order_notional_usd():
    data = _risk_config_dict()
    del data["min_order_notional_usd"]
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(data)


def test_risk_config_rejects_a_non_positive_min_order_notional_usd():
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(_risk_config_dict(min_order_notional_usd=0.0))


def test_risk_config_min_order_notional_usd_is_overridable(tmp_path):
    """Configuration loading and override behavior: a config/ directory
    with a different min_order_notional_usd must load with that override,
    proving the value is genuinely config-driven, not hardcoded."""
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    overridden = _risk_config_dict(min_order_notional_usd=25.00)
    (config_dir / "risk.yaml").write_text(yaml.safe_dump(overridden), encoding="utf-8")

    risk = load_risk_config(config_dir=config_dir)
    assert risk.min_order_notional_usd == 25.00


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
    assert by_name["spy_mean_reversion"].parameters.stop_atr_multiple == 2.0
    assert by_name["spy_mean_reversion"].parameters.stop_atr_period == 14
    assert isinstance(by_name["qqq_mean_reversion"].parameters, MeanReversionParameters)
    assert by_name["qqq_mean_reversion"].parameters.entry_threshold_sigma == 1.8
    assert by_name["qqq_mean_reversion"].parameters.stop_atr_multiple == 2.0
    assert by_name["qqq_mean_reversion"].parameters.stop_atr_period == 14
    assert isinstance(by_name["btc_momentum_breakout"].parameters, MomentumBreakoutParameters)
    assert by_name["btc_momentum_breakout"].parameters.volume_multiple == 1.5
    assert by_name["btc_momentum_breakout"].parameters.volume_period == 20
    assert by_name["btc_momentum_breakout"].parameters.atr_period == 14
    assert isinstance(by_name["gld_trend_following"].parameters, TrendFollowingParameters)
    assert by_name["gld_trend_following"].parameters.atr_trail_multiple == 3.0
    assert by_name["gld_trend_following"].parameters.atr_period == 14
    assert isinstance(by_name["uso_trend_following"].parameters, TrendFollowingParameters)
    assert by_name["uso_trend_following"].symbol == "USO"
    assert by_name["uso_trend_following"].parameters.atr_period == 14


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


def test_risk_config_frozen_rejects_mutation():
    risk = RiskConfig.model_validate(_risk_config_dict())
    with pytest.raises(ValidationError):
        risk.risk_per_trade_pct = 2.0


def test_risk_config_rejects_unknown_field():
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(_risk_config_dict(extra_unexpected_field=123))


_PERCENTAGE_POLICY_FIELDS = (
    "risk_per_trade_pct",
    "per_position_max_pct",
    "gross_exposure_max_pct",
    "spy_qqq_combined_open_risk_max_pct",
    "daily_loss_limit_pct",
    "max_drawdown_circuit_breaker_pct",
)


@pytest.mark.parametrize("field_name", _PERCENTAGE_POLICY_FIELDS)
@pytest.mark.parametrize("bad_value", [-0.01, 100.01, math.nan, math.inf, -math.inf, True, "1"])
def test_risk_config_rejects_invalid_percentage_policy_values(field_name, bad_value):
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(_risk_config_dict(**{field_name: bad_value}))


@pytest.mark.parametrize(
    "field_name",
    (
        "hard_stop_required",
        "never_increase_risk_after_loss",
        "never_scale_up_after_wins",
        "risk_on_correlation_rule",
        "kill_switch_enabled",
    ),
)
@pytest.mark.parametrize("bad_value", [False, 0, 1, "true", "false"])
def test_risk_config_rejects_disabled_or_coercible_hard_policy_control(field_name, bad_value):
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(_risk_config_dict(**{field_name: bad_value}))


def test_risk_config_treats_distinct_caps_as_independent_fail_closed_limits():
    policy = RiskConfig.model_validate(
        _risk_config_dict(
            per_position_max_pct=75.0,
            gross_exposure_max_pct=50.0,
            risk_per_trade_pct=2.0,
            spy_qqq_combined_open_risk_max_pct=1.5,
            daily_loss_limit_pct=11.0,
            max_drawdown_circuit_breaker_pct=10.0,
        )
    )
    assert policy.gross_exposure_max_pct == 50.0
    assert policy.spy_qqq_combined_open_risk_max_pct == 1.5
    assert policy.max_drawdown_circuit_breaker_pct == 10.0


def test_risk_config_accepts_exact_upper_and_cross_field_boundaries():
    policy = RiskConfig.model_validate(
        _risk_config_dict(
            risk_per_trade_pct=100.0,
            per_position_max_pct=100.0,
            gross_exposure_max_pct=100.0,
            spy_qqq_combined_open_risk_max_pct=100.0,
            daily_loss_limit_pct=100.0,
            max_drawdown_circuit_breaker_pct=100.0,
        )
    )
    assert all(getattr(policy, field_name) == 100.0 for field_name in _PERCENTAGE_POLICY_FIELDS)


def test_risk_config_accepts_zero_as_a_fail_closed_percentage_limit():
    policy = RiskConfig.model_validate(
        _risk_config_dict(
            risk_per_trade_pct=0.0,
            per_position_max_pct=0.0,
            gross_exposure_max_pct=0.0,
            spy_qqq_combined_open_risk_max_pct=0.0,
            daily_loss_limit_pct=0.0,
            max_drawdown_circuit_breaker_pct=0.0,
        )
    )
    assert all(getattr(policy, field_name) == 0.0 for field_name in _PERCENTAGE_POLICY_FIELDS)


def test_risk_config_semantic_validation_survives_python_optimized_mode():
    script = textwrap.dedent("""
        import sys
        sys.path.insert(0, {src!r})
        from pydantic import ValidationError
        from tradebot.core.config import RiskConfig

        fields = {fields!r}
        fields["hard_stop_required"] = False
        try:
            RiskConfig.model_validate(fields)
        except ValidationError:
            pass
        else:
            raise SystemExit("disabled hard stop was accepted")

        fields["hard_stop_required"] = True
        fields["risk_per_trade_pct"] = 101.0
        try:
            RiskConfig.model_validate(fields)
        except ValidationError:
            print("OK")
        else:
            raise SystemExit("over-100 percentage was accepted")
        """).format(
        src=str(Path(__file__).resolve().parents[1] / "src"),
        fields=_risk_config_dict(),
    )
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


# --- risk_on_symbols (Phase 7 policy-fast slice): the risk-on correlation
# rule's explicit, config-hashed instrument set ---


def test_risk_config_default_risk_on_symbols_is_btc_usd_only():
    risk = RiskConfig.model_validate(_risk_config_dict())
    assert risk.risk_on_symbols == ("BTC/USD",)


def test_load_risk_config_real_yaml_has_btc_usd_risk_on_symbols():
    risk = load_risk_config()
    assert risk.risk_on_symbols == ("BTC/USD",)


def test_risk_config_risk_on_symbols_is_overridable(tmp_path):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    overridden = _risk_config_dict(risk_on_symbols=["BTC/USD", "GLD"])
    (config_dir / "risk.yaml").write_text(yaml.safe_dump(overridden), encoding="utf-8")

    risk = load_risk_config(config_dir=config_dir)
    assert risk.risk_on_symbols == ("BTC/USD", "GLD")


def test_risk_config_rejects_empty_or_whitespace_risk_on_symbol():
    for bad_symbol in ["", "   ", " BTC/USD", "BTC/USD "]:
        with pytest.raises(ValidationError):
            RiskConfig.model_validate(_risk_config_dict(risk_on_symbols=[bad_symbol]))


def test_risk_config_rejects_duplicate_risk_on_symbols():
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(_risk_config_dict(risk_on_symbols=["BTC/USD", "BTC/USD"]))


def test_risk_config_rejects_non_canonically_sorted_risk_on_symbols():
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(_risk_config_dict(risk_on_symbols=["GLD", "BTC/USD"]))


@pytest.mark.parametrize("reserved_symbol", ["SPY", "QQQ"])
def test_risk_config_rejects_spy_or_qqq_in_risk_on_symbols(reserved_symbol):
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(
            _risk_config_dict(risk_on_symbols=sorted(["BTC/USD", reserved_symbol]))
        )


def test_risk_config_rejects_empty_risk_on_symbols():
    """An empty set would silently disable the correlation rule entirely."""
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(_risk_config_dict(risk_on_symbols=[]))


def test_risk_config_rejects_risk_on_symbols_missing_mandatory_baseline():
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(_risk_config_dict(risk_on_symbols=["GLD"]))


@pytest.mark.parametrize(
    "bad_symbols",
    [["btc/usd"], ["Btc/Usd"], ["spy"], ["qqq"], ["BTC/usd", "GLD"]],
)
def test_risk_config_rejects_lowercase_or_mixed_case_risk_on_symbols(bad_symbols):
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(_risk_config_dict(risk_on_symbols=sorted(bad_symbols)))


def test_risk_config_rejects_non_string_risk_on_symbol():
    with pytest.raises(ValidationError):
        RiskConfig.model_validate(_risk_config_dict(risk_on_symbols=[123]))


def test_risk_config_risk_on_symbols_is_frozen_tuple_not_list():
    risk = RiskConfig.model_validate(_risk_config_dict())
    assert isinstance(risk.risk_on_symbols, tuple)


def test_changing_risk_on_symbols_changes_the_canonical_policy_hash():
    from tradebot.risk.policy_authority import build_canonical_policy

    base = RiskConfig.model_validate(_risk_config_dict())
    changed = RiskConfig.model_validate(_risk_config_dict(risk_on_symbols=["BTC/USD", "GLD"]))

    base_policy = build_canonical_policy(base, 1)
    changed_policy = build_canonical_policy(changed, 1)

    assert base_policy.policy_hash != changed_policy.policy_hash


def test_same_risk_on_symbols_content_yields_identical_policy_hash():
    """The hash depends on the canonical (sorted) set's content, not on
    which already-sorted instance produced it -- two independently built
    RiskConfig instances with the same risk_on_symbols must hash the same."""
    from tradebot.risk.policy_authority import build_canonical_policy

    first = RiskConfig.model_validate(_risk_config_dict(risk_on_symbols=["BTC/USD", "GLD"]))
    second = RiskConfig.model_validate(_risk_config_dict(risk_on_symbols=("BTC/USD", "GLD")))

    assert (
        build_canonical_policy(first, 1).policy_hash
        == build_canonical_policy(second, 1).policy_hash
    )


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


# --- Step 3A: typed parameter validation (Field constraints, defaults, frozen) ---


def _momentum_strategy_config(**parameter_overrides):
    parameters = {
        "breakout_period": 20,
        "volume_multiple": 1.5,
        "atr_trail_multiple": 2.0,
    }
    parameters.update(parameter_overrides)
    return _strategy_config(strategy_type="momentum_breakout", parameters=parameters)


def _trend_strategy_config(**parameter_overrides):
    parameters = {
        "fast_ema_period": 50,
        "slow_ema_period": 200,
        "atr_trail_multiple": 3.0,
    }
    parameters.update(parameter_overrides)
    return _strategy_config(strategy_type="trend_following", parameters=parameters)


def test_momentum_breakout_defaults_volume_period_and_atr_period():
    config = _momentum_strategy_config()
    assert config.parameters.volume_period == 20
    assert config.parameters.atr_period == 14


def test_trend_following_defaults_atr_period():
    config = _trend_strategy_config()
    assert config.parameters.atr_period == 14


def test_mean_reversion_parameters_frozen_rejects_mutation():
    config = _strategy_config()
    with pytest.raises(ValidationError):
        config.parameters.moving_average_period = 30


def test_momentum_breakout_parameters_frozen_rejects_mutation():
    config = _momentum_strategy_config()
    with pytest.raises(ValidationError):
        config.parameters.breakout_period = 30


def test_trend_following_parameters_frozen_rejects_mutation():
    config = _trend_strategy_config()
    with pytest.raises(ValidationError):
        config.parameters.fast_ema_period = 30


# --- MeanReversionParameters validation ---


def _mean_reversion_parameters(**overrides):
    parameters = {
        "moving_average_period": 20,
        "entry_threshold_sigma": 1.5,
        "exit_target": "mean",
    }
    parameters.update(overrides)
    return parameters


def test_rejects_moving_average_period_of_one():
    with pytest.raises(ValidationError):
        _strategy_config(parameters=_mean_reversion_parameters(moving_average_period=1))


def test_rejects_moving_average_period_of_zero():
    with pytest.raises(ValidationError):
        _strategy_config(parameters=_mean_reversion_parameters(moving_average_period=0))


def test_rejects_entry_threshold_sigma_of_zero():
    with pytest.raises(ValidationError):
        _strategy_config(parameters=_mean_reversion_parameters(entry_threshold_sigma=0))


def test_rejects_negative_entry_threshold_sigma():
    with pytest.raises(ValidationError):
        _strategy_config(parameters=_mean_reversion_parameters(entry_threshold_sigma=-1.5))


def test_accepts_moving_average_period_boundary_of_two():
    config = _strategy_config(parameters=_mean_reversion_parameters(moving_average_period=2))
    assert config.parameters.moving_average_period == 2


def test_rejects_boolean_for_moving_average_period():
    with pytest.raises(ValidationError):
        _strategy_config(parameters=_mean_reversion_parameters(moving_average_period=True))


# --- MeanReversionParameters.stop_atr_multiple / stop_atr_period
# (Phase 7B Slice 16 — hard-stop-only ATR multiple, distinct from the
# trailing atr_trail_multiple momentum breakout/trend following use) ---


def test_mean_reversion_defaults_stop_atr_multiple_and_period():
    config = _strategy_config()
    assert config.parameters.stop_atr_multiple == 2.0
    assert config.parameters.stop_atr_period == 14


def test_mean_reversion_stop_atr_multiple_is_overridable():
    config = _strategy_config(
        parameters=_mean_reversion_parameters(stop_atr_multiple=3.5, stop_atr_period=20)
    )
    assert config.parameters.stop_atr_multiple == 3.5
    assert config.parameters.stop_atr_period == 20


def test_rejects_zero_stop_atr_multiple():
    with pytest.raises(ValidationError):
        _strategy_config(parameters=_mean_reversion_parameters(stop_atr_multiple=0))


def test_rejects_negative_stop_atr_multiple():
    with pytest.raises(ValidationError):
        _strategy_config(parameters=_mean_reversion_parameters(stop_atr_multiple=-2.0))


@pytest.mark.parametrize("bad_value", [math.inf, -math.inf, math.nan])
def test_rejects_non_finite_stop_atr_multiple(bad_value):
    with pytest.raises(ValidationError):
        _strategy_config(parameters=_mean_reversion_parameters(stop_atr_multiple=bad_value))


def test_rejects_zero_stop_atr_period():
    with pytest.raises(ValidationError):
        _strategy_config(parameters=_mean_reversion_parameters(stop_atr_period=0))


# --- MomentumBreakoutParameters validation ---


def test_rejects_breakout_period_of_zero():
    with pytest.raises(ValidationError):
        _momentum_strategy_config(breakout_period=0)


def test_accepts_breakout_period_boundary_of_one():
    config = _momentum_strategy_config(breakout_period=1)
    assert config.parameters.breakout_period == 1


def test_rejects_volume_period_of_zero():
    with pytest.raises(ValidationError):
        _momentum_strategy_config(volume_period=0)


def test_accepts_volume_period_boundary_of_one():
    config = _momentum_strategy_config(volume_period=1)
    assert config.parameters.volume_period == 1


def test_rejects_volume_multiple_of_zero():
    with pytest.raises(ValidationError):
        _momentum_strategy_config(volume_multiple=0)


def test_rejects_negative_volume_multiple():
    with pytest.raises(ValidationError):
        _momentum_strategy_config(volume_multiple=-1.5)


@pytest.mark.parametrize("bad_value", [math.inf, -math.inf, math.nan])
def test_rejects_non_finite_atr_trail_multiple_momentum_breakout(bad_value):
    with pytest.raises(ValidationError):
        _momentum_strategy_config(atr_trail_multiple=bad_value)


def test_rejects_atr_period_of_zero():
    with pytest.raises(ValidationError):
        _momentum_strategy_config(atr_period=0)


def test_accepts_atr_period_boundary_of_one():
    config = _momentum_strategy_config(atr_period=1)
    assert config.parameters.atr_period == 1


def test_rejects_atr_trail_multiple_of_zero():
    with pytest.raises(ValidationError):
        _momentum_strategy_config(atr_trail_multiple=0)


def test_rejects_negative_atr_trail_multiple():
    with pytest.raises(ValidationError):
        _momentum_strategy_config(atr_trail_multiple=-2.0)


def test_volume_period_independent_from_breakout_period():
    config = _momentum_strategy_config(breakout_period=20, volume_period=10)
    assert config.parameters.breakout_period == 20
    assert config.parameters.volume_period == 10


def test_rejects_boolean_for_breakout_period():
    with pytest.raises(ValidationError):
        _momentum_strategy_config(breakout_period=True)


# --- TrendFollowingParameters validation ---


def test_rejects_fast_ema_period_of_zero():
    with pytest.raises(ValidationError):
        _trend_strategy_config(fast_ema_period=0)


def test_accepts_fast_ema_period_boundary_of_one():
    config = _trend_strategy_config(fast_ema_period=1, slow_ema_period=2)
    assert config.parameters.fast_ema_period == 1


def test_rejects_slow_ema_period_of_zero():
    with pytest.raises(ValidationError):
        _trend_strategy_config(fast_ema_period=1, slow_ema_period=0)


def test_rejects_slow_ema_period_equal_to_fast_ema_period():
    with pytest.raises(ValidationError, match="50"):
        _trend_strategy_config(fast_ema_period=50, slow_ema_period=50)


def test_rejects_slow_ema_period_less_than_fast_ema_period():
    with pytest.raises(ValidationError, match="200"):
        _trend_strategy_config(fast_ema_period=200, slow_ema_period=50)


def test_accepts_slow_ema_period_one_greater_than_fast_ema_period():
    config = _trend_strategy_config(fast_ema_period=50, slow_ema_period=51)
    assert config.parameters.slow_ema_period == 51


def test_rejects_boolean_for_fast_ema_period():
    with pytest.raises(ValidationError):
        _trend_strategy_config(fast_ema_period=True)


def test_trend_following_rejects_atr_trail_multiple_of_zero():
    with pytest.raises(ValidationError):
        _trend_strategy_config(atr_trail_multiple=0)


@pytest.mark.parametrize("bad_value", [math.inf, -math.inf, math.nan])
def test_rejects_non_finite_atr_trail_multiple_trend_following(bad_value):
    with pytest.raises(ValidationError):
        _trend_strategy_config(atr_trail_multiple=bad_value)


# --- non-finite stop/trail multiples survive python -O (Independent Codex
# High review, Phase 7B Slice 16 remediation): allow_inf_nan=False is
# enforced by pydantic-core, not a strippable Python assert, but this proves
# it end to end in a genuinely optimized subprocess rather than merely
# asserting that fact. ---


def test_strategy_parameter_families_reject_positive_infinity_in_optimized_mode():
    script = textwrap.dedent("""
        import math
        import sys
        sys.path.insert(0, {src!r})
        from pydantic import ValidationError
        from tradebot.core.config import (
            MeanReversionParameters,
            MomentumBreakoutParameters,
            TrendFollowingParameters,
        )

        try:
            MeanReversionParameters.model_validate(dict(
                moving_average_period=20,
                entry_threshold_sigma=1.5,
                exit_target="mean",
                stop_atr_multiple=math.inf,
            ))
        except ValidationError:
            pass
        else:
            raise SystemExit("MeanReversionParameters accepted positive infinity")

        try:
            MomentumBreakoutParameters.model_validate(dict(
                breakout_period=20,
                volume_multiple=1.5,
                atr_trail_multiple=math.inf,
            ))
        except ValidationError:
            pass
        else:
            raise SystemExit("MomentumBreakoutParameters accepted positive infinity")

        try:
            TrendFollowingParameters.model_validate(dict(
                fast_ema_period=50,
                slow_ema_period=200,
                atr_trail_multiple=math.inf,
            ))
        except ValidationError:
            pass
        else:
            raise SystemExit("TrendFollowingParameters accepted positive infinity")

        print("OK")
        """).format(src=str(Path(__file__).resolve().parents[1] / "src"))
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout
