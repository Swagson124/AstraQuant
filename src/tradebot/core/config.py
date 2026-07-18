"""Load and validate YAML configuration files under config/.

Per CLAUDE.md rule #7: all parameters live in YAML under config/; secrets only
in .env. Nothing here hardcodes a trading parameter — these models only parse
and validate what's already declared in the YAML files.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel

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


class StrategyConfig(BaseModel):
    """A single strategy's configuration (config/strategies/*.yaml)."""

    name: str
    symbol: str
    strategy_type: Literal["mean_reversion", "momentum_breakout", "trend_following"]
    timeframe: str
    enabled: bool
    parameters: dict[str, float | int | str]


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
