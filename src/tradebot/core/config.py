"""Load and validate YAML configuration files under config/.

Per CLAUDE.md rule #7: all parameters live in YAML under config/; secrets only
in .env. Nothing here hardcodes a trading parameter — these models only parse
and validate what's already declared in the YAML files.
"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictStr, model_validator

PercentagePolicyField = Annotated[float, Field(ge=0, le=100, allow_inf_nan=False, strict=True)]
"""A risk-policy percentage field (Phase 7B Slice 8): finite, nonnegative,
and no greater than 100 — shared by every RiskConfig field
expressed as a percent of equity or risk budget."""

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


class ExecutionConfig(BaseModel):
    """Execution-shape policy parameters (config/settings.yaml `execution:`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    crypto_protective_stop_limit_buffer_bps: int = Field(gt=0, lt=10_000, strict=True)
    """Basis-point buffer subtracted from the protective stop price to derive the STOP_LIMIT
    child's limit price for crypto entries. A STOP_LIMIT order only bounds the price at which the
    child, once triggered, is allowed to fill -- it never caps the maximum realized loss, because a
    fast decline through both stop and limit can leave the order entirely unfilled while the
    position keeps losing value."""


class Settings(BaseModel):
    """Global, non-strategy, non-risk settings (config/settings.yaml)."""

    environment: Literal["paper", "live"]
    timezone: str
    symbols: list[SymbolConfig]
    data: DataConfig
    logging: LoggingConfig
    execution: ExecutionConfig


_MANDATORY_RISK_ON_BASELINE_SYMBOLS: frozenset[str] = frozenset({"BTC/USD"})
"""The risk-on correlation rule's mandatory current-version baseline
(SPEC.md's original concrete target: "no new BTC longs"). RiskConfig.
risk_on_symbols may never omit this — an empty or BTC/USD-less set would
silently disable or narrow the rule below what this version requires.
Removing it entirely from the mandatory baseline is a future versioned
policy decision (see risk.policy_authority's schema versioning), never a
silent config edit."""


class RiskConfig(BaseModel):
    """Risk policy parameters (config/risk.yaml). See PROJECT.md §6."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    risk_per_trade_pct: PercentagePolicyField
    hard_stop_required: StrictBool
    never_increase_risk_after_loss: StrictBool
    never_scale_up_after_wins: StrictBool
    per_position_max_pct: PercentagePolicyField
    gross_exposure_max_pct: PercentagePolicyField
    spy_qqq_combined_open_risk_max_pct: PercentagePolicyField
    daily_loss_limit_pct: PercentagePolicyField
    max_drawdown_circuit_breaker_pct: PercentagePolicyField
    risk_on_correlation_rule: StrictBool
    kill_switch_enabled: StrictBool
    risk_on_symbols: tuple[StrictStr, ...] = ("BTC/USD",)
    """The explicit, config-driven "risk-on" instrument set for the
    correlation rule (PROJECT.md §6's open design question, resolved here):
    when SPY and QQQ are both long, no *additional* long exposure may be
    opened in any symbol listed here. SPEC.md's own original concrete
    target — "no new BTC longs" — is the only member with a real,
    documented rationale (SPY/QQQ's ~0.9 daily-return correlation makes
    BTC's own separate risk-on/risk-off behavior the compounding case the
    rule exists to catch), so it is the sole default. Whether GLD and/or
    USO also belong in this set is an open Phase 9 hypothesis, not decided
    here: GLD is traditionally a risk-off/safe-haven hedge (arguably the
    *opposite* of risk-on) and USO's correlation to SPY/QQQ has not been
    empirically measured in this codebase yet — adding either would be a
    future config change backed by that measurement, never a hardcoded
    guess. SPY/QQQ themselves must never appear here: their own combined
    exposure is governed separately by
    `spy_qqq_combined_open_risk_max_pct`, not this set."""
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

    @model_validator(mode="after")
    def _validate_hard_controls(self) -> RiskConfig:
        hard_controls = (
            ("hard_stop_required", self.hard_stop_required),
            ("never_increase_risk_after_loss", self.never_increase_risk_after_loss),
            ("never_scale_up_after_wins", self.never_scale_up_after_wins),
            ("risk_on_correlation_rule", self.risk_on_correlation_rule),
            ("kill_switch_enabled", self.kill_switch_enabled),
        )
        disabled = [name for name, enabled in hard_controls if enabled is not True]
        if disabled:
            raise ValueError(f"hard risk-policy controls must remain enabled: {disabled}")
        return self

    @model_validator(mode="after")
    def _validate_risk_on_symbols(self) -> RiskConfig:
        symbols = self.risk_on_symbols
        if not symbols:
            raise ValueError(
                "risk_on_symbols must not be empty — an empty set would silently disable the "
                "risk-on correlation rule entirely. Removing this version's mandatory baseline "
                f"({sorted(_MANDATORY_RISK_ON_BASELINE_SYMBOLS)!r}) is itself a versioned policy "
                "decision (see risk.policy_authority's schema versioning), never a silent config "
                "edit"
            )
        for symbol in symbols:
            if not symbol.strip() or symbol != symbol.strip():
                raise ValueError(
                    f"risk_on_symbols entries must be non-empty, whitespace-trimmed, got {symbol!r}"
                )
            if symbol != symbol.upper():
                raise ValueError(
                    "risk_on_symbols entries must be canonical uppercase instrument tickers "
                    f"(no lowercase aliases), got {symbol!r}"
                )
        if len(set(symbols)) != len(symbols):
            raise ValueError(f"risk_on_symbols must not contain duplicates, got {symbols!r}")
        if tuple(sorted(symbols)) != symbols:
            raise ValueError(f"risk_on_symbols must be sorted canonically, got {symbols!r}")
        reserved = {"SPY", "QQQ"} & set(symbols)
        if reserved:
            raise ValueError(
                "risk_on_symbols must not contain SPY or QQQ — their combined exposure is "
                f"governed by spy_qqq_combined_open_risk_max_pct instead, got {sorted(reserved)!r}"
            )
        missing_baseline = _MANDATORY_RISK_ON_BASELINE_SYMBOLS - set(symbols)
        if missing_baseline:
            raise ValueError(
                "risk_on_symbols must contain this version's mandatory baseline "
                f"{sorted(_MANDATORY_RISK_ON_BASELINE_SYMBOLS)!r}, got {symbols!r} — removing "
                "the baseline is a versioned policy decision, never a silent config edit"
            )
        return self


class MeanReversionParameters(BaseModel):
    """spy_mean_reversion, qqq_mean_reversion (SPEC.md)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    moving_average_period: int = Field(ge=2, strict=True)
    entry_threshold_sigma: float = Field(gt=0)
    exit_target: Literal["mean"]
    """Exact exit rule (touch/partial/opposite band) is an open question
    (PROJECT.md §10) — "mean" is the only value any config declares today."""
    stop_atr_multiple: float = Field(default=2.0, gt=0, allow_inf_nan=False)
    """Hard-stop ATR multiple (Phase 7B Slice 16 — Claude proposal, not in
    SPEC.md, hypothesis pending Phase 9 validation). SPEC.md gives SPY/QQQ
    mean reversion a mean-touch exit target but no ATR trail — unlike
    momentum breakout/trend following, this strategy never trails a stop.
    This field exists only to size and place the hard protective stop the
    risk policy always requires (`hard_stop_required`), independent of the
    strategy's own mean-touch exit. Deliberately a distinct field from
    `atr_trail_multiple` (momentum breakout/trend following), not a shared
    name: this multiple never drives a trailing exit signal here."""
    stop_atr_period: int = Field(default=14, ge=1, strict=True)
    """ATR period backing `stop_atr_multiple`, matching the default
    `atr_period` used by the other strategy types."""


class MomentumBreakoutParameters(BaseModel):
    """btc_momentum_breakout (SPEC.md)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    breakout_period: int = Field(ge=1, strict=True)
    volume_multiple: float = Field(gt=0)
    volume_period: int = Field(default=20, ge=1, strict=True)
    """Independent from breakout_period even when their initial values match."""
    atr_trail_multiple: float = Field(gt=0, allow_inf_nan=False)
    atr_period: int = Field(default=14, ge=1, strict=True)


class TrendFollowingParameters(BaseModel):
    """gld_trend_following, uso_trend_following (SPEC.md)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    fast_ema_period: int = Field(ge=1, strict=True)
    slow_ema_period: int = Field(ge=1, strict=True)
    atr_trail_multiple: float = Field(gt=0, allow_inf_nan=False)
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
