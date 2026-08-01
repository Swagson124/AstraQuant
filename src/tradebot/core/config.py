"""Load and validate YAML configuration files under config/.

Per CLAUDE.md rule #7: all parameters live in YAML under config/; secrets only
in .env. Nothing here hardcodes a trading parameter — these models only parse
and validate what's already declared in the YAML files.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

DEFAULT_CONFIG_DIR = Path(__file__).resolve().parents[3] / "config"


class DataConfig(BaseModel):
    """Market data provider settings."""

    provider: str
    feed_tier: Literal["iex", "sip"]
    adjustment: Literal["raw", "split", "dividend", "all"] = "all"
    """Equity price adjustment mode. "all" (split+dividend) is the default:
    verified live 2026-07 that Alpaca's raw bars are unadjusted, and USO's
    2020 1:8 reverse split makes unadjusted history unusable for 200-EMA
    trend backtests (PROJECT.md §10/§11). Crypto has no adjustment concept.
    Changing this requires clearing data/cache/bars/ — cached files don't
    record which adjustment mode produced them."""


class SymbolConfig(BaseModel):
    """A traded instrument and its market type.

    market_type drives how the data layer anchors bars for this symbol
    (session-anchored for "equity", calendar/UTC-anchored for "crypto") —
    adding a new instrument never requires touching timeframe or calendar
    code, only a new entry here plus its own strategy YAML.
    """

    symbol: str
    market_type: Literal["equity", "crypto"]


class LoggingConfig(BaseModel):
    """Structured logging settings."""

    level: str = "INFO"
    format: Literal["json"] = "json"
    directory: str = "logs"
    filename: str = "tradebot.log"


class Settings(BaseModel):
    """Global, non-strategy, non-risk settings (config/settings.yaml)."""

    environment: Literal["paper", "live"]
    timezone: str
    symbols: list[SymbolConfig]
    data: DataConfig
    logging: LoggingConfig


class RiskConfig(BaseModel):
    """Risk policy parameters (config/risk.yaml). See PROJECT.md §6."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    risk_per_trade_pct: float
    hard_stop_required: bool
    never_increase_risk_after_loss: bool
    never_scale_up_after_wins: bool
    per_position_max_pct: float
    gross_exposure_max_pct: float
    spy_qqq_combined_open_risk_max_pct: float
    daily_loss_limit_pct: float
    max_drawdown_circuit_breaker_pct: float
    risk_on_correlation_rule: bool
    kill_switch_enabled: bool
    min_order_notional_usd: float = Field(gt=0)
    """Crypto minimum order notional (Phase 7A audit amendment, item 7).
    Configurable, not an immutable broker constant: the value is an
    *empirical observation* from the Step 0 spike (2026-07-19, a real
    Alpaca paper-API crypto order was correctly rejected below $10
    notional) — Alpaca has not documented this as a guaranteed permanent
    minimum, so it must remain overridable, not hardcoded. Currently
    dormant: no code path reads this setting, because BTC/USD entry is
    disabled during Phase 7 (no crypto-entry behavior is authorized by
    this amendment). It exists now so a future crypto-entry sizing path
    (Phase 7B+) has a config-driven floor to consult rather than needing
    to reintroduce it as a hardcoded literal."""


class MeanReversionParameters(BaseModel):
    """spy_mean_reversion, qqq_mean_reversion (SPEC.md)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    moving_average_period: int = Field(ge=2, strict=True)
    entry_threshold_sigma: float = Field(gt=0)
    exit_target: Literal["mean"]
    """Exact exit rule (touch/partial/opposite band) is an open question
    (PROJECT.md §10) — "mean" is the only value any config declares today."""


class MomentumBreakoutParameters(BaseModel):
    """btc_momentum_breakout (SPEC.md)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    breakout_period: int = Field(ge=1, strict=True)
    volume_multiple: float = Field(gt=0)
    volume_period: int = Field(default=20, ge=1, strict=True)
    """Independent from breakout_period even when their initial values match."""
    atr_trail_multiple: float = Field(gt=0)
    atr_period: int = Field(default=14, ge=1, strict=True)


class TrendFollowingParameters(BaseModel):
    """gld_trend_following, uso_trend_following (SPEC.md)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    fast_ema_period: int = Field(ge=1, strict=True)
    slow_ema_period: int = Field(ge=1, strict=True)
    atr_trail_multiple: float = Field(gt=0)
    atr_period: int = Field(default=14, ge=1, strict=True)

    @model_validator(mode="after")
    def _slow_must_exceed_fast(self) -> TrendFollowingParameters:
        if self.slow_ema_period <= self.fast_ema_period:
            raise ValueError(
                f"slow_ema_period ({self.slow_ema_period}) must exceed "
                f"fast_ema_period ({self.fast_ema_period})"
            )
        return self


_STRATEGY_TYPE_TO_PARAMETERS: dict[str, type[BaseModel]] = {
    "mean_reversion": MeanReversionParameters,
    "momentum_breakout": MomentumBreakoutParameters,
    "trend_following": TrendFollowingParameters,
}


class StrategyConfig(BaseModel):
    """A single strategy's configuration (config/strategies/*.yaml).

    parameters is dispatched to the correct typed model explicitly from
    strategy_type (_dispatch_parameters below) — never via pydantic's
    union auto-detection, which would guess from field-shape alone and
    could pick the wrong model silently if two parameter shapes ever
    happened to overlap.
    """

    name: str
    symbol: str
    strategy_type: Literal["mean_reversion", "momentum_breakout", "trend_following"]
    timeframe: str
    enabled: bool
    parameters: MeanReversionParameters | MomentumBreakoutParameters | TrendFollowingParameters

    @model_validator(mode="before")
    @classmethod
    def _dispatch_parameters(cls, data):
        if not isinstance(data, dict) or not isinstance(data.get("parameters"), dict):
            return data
        strategy_type = data.get("strategy_type")
        parameters_cls = _STRATEGY_TYPE_TO_PARAMETERS.get(strategy_type)
        if parameters_cls is None:
            raise ValueError(
                f"Unknown strategy_type {strategy_type!r} — no parameter model "
                f"registered for it. Known types: {sorted(_STRATEGY_TYPE_TO_PARAMETERS)}"
            )
        data = dict(data)
        data["parameters"] = parameters_cls.model_validate(data["parameters"])
        return data


def _read_yaml(path: Path) -> dict:
    with path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_settings(config_dir: Path = DEFAULT_CONFIG_DIR) -> Settings:
    """Load and validate config/settings.yaml."""
    return Settings.model_validate(_read_yaml(config_dir / "settings.yaml"))


def load_risk_config(config_dir: Path = DEFAULT_CONFIG_DIR) -> RiskConfig:
    """Load and validate config/risk.yaml."""
    return RiskConfig.model_validate(_read_yaml(config_dir / "risk.yaml"))


def load_strategy_configs(config_dir: Path = DEFAULT_CONFIG_DIR) -> list[StrategyConfig]:
    """Load and validate every YAML file under config/strategies/."""
    strategies_dir = config_dir / "strategies"
    return [
        StrategyConfig.model_validate(_read_yaml(path))
        for path in sorted(strategies_dir.glob("*.yaml"))
    ]
