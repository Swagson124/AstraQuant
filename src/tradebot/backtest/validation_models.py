"""Phase 9 Task 2: immutable validation policy and evidence models.

`config/validation.yaml` is the sole committed Phase 9 policy file, loaded
through `load_validation_config` into `ValidationConfig` -- frozen,
extra-forbid, strictly typed, deterministic, hash-bound where a hash field
exists, UTC internally, and reconstructed through ordinary Pydantic
validation at every public boundary (never a bespoke `__new__`/bypass path).

Every numeric threshold that is not a plain count reuses `backtest.config`'s
`CanonicalDecimal` -- the same exact, ambient-context-independent Decimal
parsing `CostConfig`/`BacktestConfig` already rely on -- so a validation
threshold can never silently drift through binary-float imprecision or a
hostile Decimal context.

This module also defines the remaining Task 2 evidence-record shapes Tasks 4
and later consume (`DatasetFileEvidence`, `DatasetManifest`, `ValidationFold`,
`ParameterCandidate`, `ValidationRunKey`, `ValidationRunReceipt`,
`StrategyTechnicalClassification`, `StrategyValidationVerdict`). Task 2 only
defines their shape and self-consistency invariants -- it implements no
scheduling, optimization, dataset acquisition, or verdict-computation logic;
that is later Phase 9 tasks' job.

Pure module: no broker SDK, no `os.environ`/`os.getenv`, no network, no
SQLite, no `risk`/`execution` import -- every field this module accepts is
already-in-memory data (a caller-supplied local YAML mapping, or ordinary
Python objects for direct construction).
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_serializer, model_validator

from tradebot.backtest.capital_safety_protocol import (
    CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
    CAPITAL_SAFETY_SIDECAR_FILENAME,
    CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION,
    CapitalSafetyIneligibilityEvidence,
)
from tradebot.backtest.config import CanonicalDecimal
from tradebot.core.timeframe import Timeframe

DEFAULT_CONFIG_DIR = Path(__file__).resolve().parents[3] / "config"

_MAX_RISK_PER_TRADE_PCT = Decimal("1.0")
"""The committed risk-per-trade ceiling (config/risk.yaml's current
1.0%) -- a robustness candidate may never exceed it (design doc, "Parameter
spaces": "a lower-risk result may be recommended, but never a value above
the committed 1.0%")."""

_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
ALPACA_CRYPTO_LOCS = frozenset({"us", "us-1", "eu-1", "us-2", "bs-1"})

__all__ = [
    "ALPACA_CRYPTO_LOCS",
    "CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE",
    "CAPITAL_SAFETY_SIDECAR_FILENAME",
    "CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION",
    "DEFAULT_CONFIG_DIR",
    "CalendarFileEvidence",
    "DatasetFileEvidence",
    "DatasetManifest",
    "InnerValidationEvidence",
    "MeanReversionParameterSpace",
    "MomentumBreakoutParameterSpace",
    "ParameterCandidate",
    "ParameterSpaces",
    "StrategyTechnicalClassification",
    "StrategyValidationEvidence",
    "StrategyValidationVerdict",
    "TrendFollowingParameterSpace",
    "ValidationCandidateIneligibility",
    "ValidationCandidateTerminalStatus",
    "ValidationConfig",
    "ValidationFold",
    "ValidationRunBatchResult",
    "ValidationRunKey",
    "ValidationRunReceipt",
    "build_validation_candidate_ineligibility",
    "load_validation_config",
    "validation_candidate_scope_digest",
]


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


def _require_sha256(name: str, value: str) -> None:
    if type(value) is not str or _SHA256_PATTERN.fullmatch(value) is None:
        raise ValueError(
            f"{name} must be a canonical lowercase 64-hex SHA-256 digest, got {value!r}"
        )


def _require_nonblank(name: str, value: str) -> None:
    if type(value) is not str or not value.strip() or value != value.strip():
        raise ValueError(f"{name} must be a non-empty, whitespace-trimmed string, got {value!r}")


def _require_sorted_unique_strings(name: str, values: tuple[str, ...]) -> None:
    for value in values:
        _require_nonblank(f"{name} entry", value)
    if len(set(values)) != len(values):
        raise ValueError(f"{name} must not contain duplicates, got {values!r}")
    if tuple(sorted(values)) != values:
        raise ValueError(f"{name} must be sorted ascending, got {values!r}")


def _exact_model_fields(value: object, expected_type: type[BaseModel]) -> dict[str, object]:
    """Return an exact model's declared fields without trusting a Pydantic
    instance that may have been created through ``model_construct`` or
    ``model_copy(update=...)``.

    Checking ``vars`` catches both missing fields and undeclared fields
    inserted by ``model_copy``. Callers then feed the returned plain mapping
    through ordinary validation, bottom-up, before they hash or consume it.
    """
    if type(value) is not expected_type:
        raise ValueError(f"expected exact {expected_type.__name__}, got {type(value).__name__}")
    try:
        fields = vars(value)
    except TypeError as exc:
        raise ValueError(f"could not inspect {expected_type.__name__}") from exc
    expected_fields = set(expected_type.model_fields)
    if set(fields) != expected_fields:
        raise ValueError(
            f"{expected_type.__name__} must contain exactly {sorted(expected_fields)!r}, "
            f"got {sorted(fields)!r}"
        )
    return {name: getattr(value, name) for name in expected_type.model_fields}


def _revalidate_timeframe(value: object) -> Timeframe:
    canonical = Timeframe.model_validate(_exact_model_fields(value, Timeframe))
    if type(canonical.amount) is not int or canonical.amount <= 0:
        raise ValueError(
            f"Timeframe.amount must be an exact positive int, got {canonical.amount!r}"
        )
    return canonical


def _require_sorted_unique_decimals(name: str, values: tuple[Decimal, ...]) -> None:
    if not values:
        raise ValueError(f"{name} must not be empty")
    if len(set(values)) != len(values):
        raise ValueError(f"{name} must not contain duplicates, got {values!r}")
    if tuple(sorted(values)) != values:
        raise ValueError(f"{name} must be sorted ascending, got {values!r}")


def _require_sorted_unique_ints(name: str, values: tuple[int, ...]) -> None:
    if not values:
        raise ValueError(f"{name} must not be empty")
    for value in values:
        if type(value) is not int or value <= 0:
            raise ValueError(f"{name} entries must be exact positive int, got {value!r}")
    if len(set(values)) != len(values):
        raise ValueError(f"{name} must not contain duplicates, got {values!r}")
    if tuple(sorted(values)) != values:
        raise ValueError(f"{name} must be sorted ascending, got {values!r}")


def _canonical_calendar_file_path(year: int) -> str:
    return f"calendar/{year}.json"


def _canonical_dataset_file_path(symbol: str, timeframe: Timeframe, feed_or_venue: str) -> str:
    canonical_symbol = symbol.lower().replace("/", "_")
    canonical_feed_or_venue = feed_or_venue.lower()
    return (
        f"series/{canonical_symbol}-{timeframe.amount}-{timeframe.unit.value}-"
        f"{timeframe.anchor.value}-{canonical_feed_or_venue}.jsonl"
    )


# ---------------------------------------------------------------------------
# Parameter spaces (design doc, "Parameter spaces")
# ---------------------------------------------------------------------------


class MeanReversionParameterSpace(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    moving_average_period: tuple[int, ...]
    entry_threshold_sigma: tuple[CanonicalDecimal, ...]
    stop_atr_multiple: tuple[CanonicalDecimal, ...]
    stop_atr_period: tuple[int, ...]
    exit_target: Literal["mean"]

    @model_validator(mode="after")
    def _validate(self) -> MeanReversionParameterSpace:
        _require_sorted_unique_ints(
            "MeanReversionParameterSpace.moving_average_period", self.moving_average_period
        )
        _require_sorted_unique_decimals(
            "MeanReversionParameterSpace.entry_threshold_sigma", self.entry_threshold_sigma
        )
        _require_sorted_unique_decimals(
            "MeanReversionParameterSpace.stop_atr_multiple", self.stop_atr_multiple
        )
        _require_sorted_unique_ints(
            "MeanReversionParameterSpace.stop_atr_period", self.stop_atr_period
        )
        return self


class MomentumBreakoutParameterSpace(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    breakout_period: tuple[int, ...]
    volume_multiple: tuple[CanonicalDecimal, ...]
    volume_period: tuple[int, ...]
    atr_trail_multiple: tuple[CanonicalDecimal, ...]
    atr_period: tuple[int, ...]

    @model_validator(mode="after")
    def _validate(self) -> MomentumBreakoutParameterSpace:
        _require_sorted_unique_ints(
            "MomentumBreakoutParameterSpace.breakout_period", self.breakout_period
        )
        _require_sorted_unique_decimals(
            "MomentumBreakoutParameterSpace.volume_multiple", self.volume_multiple
        )
        _require_sorted_unique_ints(
            "MomentumBreakoutParameterSpace.volume_period", self.volume_period
        )
        _require_sorted_unique_decimals(
            "MomentumBreakoutParameterSpace.atr_trail_multiple", self.atr_trail_multiple
        )
        _require_sorted_unique_ints("MomentumBreakoutParameterSpace.atr_period", self.atr_period)
        return self


class TrendFollowingParameterSpace(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    fast_ema_period: tuple[int, ...]
    slow_ema_period: tuple[int, ...]
    atr_trail_multiple: tuple[CanonicalDecimal, ...]
    atr_period: tuple[int, ...]

    @model_validator(mode="after")
    def _validate(self) -> TrendFollowingParameterSpace:
        _require_sorted_unique_ints(
            "TrendFollowingParameterSpace.fast_ema_period", self.fast_ema_period
        )
        _require_sorted_unique_ints(
            "TrendFollowingParameterSpace.slow_ema_period", self.slow_ema_period
        )
        if self.slow_ema_period[0] <= self.fast_ema_period[-1]:
            raise ValueError(
                "TrendFollowingParameterSpace.slow_ema_period must be strictly greater than "
                f"every fast_ema_period candidate, got slow={self.slow_ema_period!r} "
                f"fast={self.fast_ema_period!r}"
            )
        _require_sorted_unique_decimals(
            "TrendFollowingParameterSpace.atr_trail_multiple", self.atr_trail_multiple
        )
        _require_sorted_unique_ints("TrendFollowingParameterSpace.atr_period", self.atr_period)
        return self


class ParameterSpaces(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    mean_reversion: MeanReversionParameterSpace
    momentum_breakout: MomentumBreakoutParameterSpace
    trend_following: TrendFollowingParameterSpace

    @model_validator(mode="before")
    @classmethod
    def _reconstruct_nested_models(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data
        rebuilt = dict(data)
        for name, expected_type in (
            ("mean_reversion", MeanReversionParameterSpace),
            ("momentum_breakout", MomentumBreakoutParameterSpace),
            ("trend_following", TrendFollowingParameterSpace),
        ):
            value = rebuilt.get(name)
            if type(value) is expected_type:
                rebuilt[name] = _exact_model_fields(value, expected_type)
        return rebuilt

    @model_validator(mode="after")
    def _validate(self) -> ParameterSpaces:
        MeanReversionParameterSpace.model_validate(
            _exact_model_fields(self.mean_reversion, MeanReversionParameterSpace)
        )
        MomentumBreakoutParameterSpace.model_validate(
            _exact_model_fields(self.momentum_breakout, MomentumBreakoutParameterSpace)
        )
        TrendFollowingParameterSpace.model_validate(
            _exact_model_fields(self.trend_following, TrendFollowingParameterSpace)
        )
        return self


# ---------------------------------------------------------------------------
# ValidationConfig (design doc, "Validation configuration")
# ---------------------------------------------------------------------------


class ValidationConfig(BaseModel):
    """The sole committed Phase 9 policy (config/validation.yaml)."""

    model_config = ConfigDict(frozen=True, extra="forbid", revalidate_instances="always")

    schema_version: Literal[1]
    canonical_anchor: datetime
    minimum_training_months: int = Field(gt=0, strict=True)
    fold_months: int = Field(gt=0, strict=True)
    final_holdout_months: int = Field(gt=0, strict=True)
    minimum_oos_round_trips: int = Field(gt=0, strict=True)
    minimum_oos_profit_factor: CanonicalDecimal
    maximum_drawdown_pct: CanonicalDecimal
    required_cost_multipliers: tuple[int, ...]
    diagnostic_cost_multipliers: tuple[int, ...]
    maximum_interaction_candidates_per_strategy: int = Field(gt=0, strict=True)
    worker_count: int | None = Field(default=None, strict=True)
    risk_per_trade_pct_candidates: tuple[CanonicalDecimal, ...]
    parameter_spaces: ParameterSpaces

    @model_validator(mode="before")
    @classmethod
    def _reconstruct_parameter_spaces(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data
        rebuilt = dict(data)
        spaces = rebuilt.get("parameter_spaces")
        if type(spaces) is ParameterSpaces:
            rebuilt["parameter_spaces"] = _exact_model_fields(spaces, ParameterSpaces)
        return rebuilt

    @model_validator(mode="after")
    def _validate(self) -> ValidationConfig:
        ParameterSpaces.model_validate(_exact_model_fields(self.parameter_spaces, ParameterSpaces))
        _require_utc("ValidationConfig.canonical_anchor", self.canonical_anchor)
        if self.canonical_anchor != datetime(2021, 1, 4, tzinfo=UTC):
            raise ValueError(
                "ValidationConfig.canonical_anchor must be exactly 2021-01-04T00:00:00Z, got "
                f"{self.canonical_anchor!r}"
            )
        if self.worker_count is not None and self.worker_count <= 0:
            raise ValueError(
                f"ValidationConfig.worker_count must be a positive int or null, got "
                f"{self.worker_count!r}"
            )
        _require_sorted_unique_ints(
            "ValidationConfig.required_cost_multipliers", self.required_cost_multipliers
        )
        _require_sorted_unique_ints(
            "ValidationConfig.diagnostic_cost_multipliers", self.diagnostic_cost_multipliers
        )
        if self.diagnostic_cost_multipliers[0] <= self.required_cost_multipliers[-1]:
            raise ValueError(
                "ValidationConfig.diagnostic_cost_multipliers must each exceed every "
                f"required_cost_multipliers entry, got required={self.required_cost_multipliers!r} "
                f"diagnostic={self.diagnostic_cost_multipliers!r}"
            )
        _require_sorted_unique_decimals(
            "ValidationConfig.risk_per_trade_pct_candidates", self.risk_per_trade_pct_candidates
        )
        for candidate in self.risk_per_trade_pct_candidates:
            if candidate <= 0 or candidate > _MAX_RISK_PER_TRADE_PCT:
                raise ValueError(
                    "ValidationConfig.risk_per_trade_pct_candidates entries must be in "
                    f"(0, {_MAX_RISK_PER_TRADE_PCT}], got {candidate!r}"
                )
        if self.minimum_oos_profit_factor <= 0:
            raise ValueError(
                "ValidationConfig.minimum_oos_profit_factor must be positive, got "
                f"{self.minimum_oos_profit_factor!r}"
            )
        if self.maximum_drawdown_pct <= 0 or self.maximum_drawdown_pct > 100:
            raise ValueError(
                "ValidationConfig.maximum_drawdown_pct must be in (0, 100], got "
                f"{self.maximum_drawdown_pct!r}"
            )
        return self


def _revalidate_validation_config(value: object) -> ValidationConfig:
    fields = _exact_model_fields(value, ValidationConfig)
    spaces_fields = _exact_model_fields(fields["parameter_spaces"], ParameterSpaces)
    spaces_fields["mean_reversion"] = _exact_model_fields(
        spaces_fields["mean_reversion"], MeanReversionParameterSpace
    )
    spaces_fields["momentum_breakout"] = _exact_model_fields(
        spaces_fields["momentum_breakout"], MomentumBreakoutParameterSpace
    )
    spaces_fields["trend_following"] = _exact_model_fields(
        spaces_fields["trend_following"], TrendFollowingParameterSpace
    )
    fields["parameter_spaces"] = spaces_fields
    return ValidationConfig.model_validate(fields)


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


def load_validation_config(config_dir: Path = DEFAULT_CONFIG_DIR) -> ValidationConfig:
    """Load and validate config/validation.yaml (or validation.yaml under
    `config_dir`, for tests). Raises FileNotFoundError if the file is
    missing, ValueError for malformed/non-mapping YAML, and
    pydantic.ValidationError for a schema violation."""
    return ValidationConfig.model_validate(_read_yaml_mapping(config_dir / "validation.yaml"))


# ---------------------------------------------------------------------------
# Historical-data authority shapes (design doc, "Historical-data authority") --
# Task 4 is the sole producer of DatasetManifest/DatasetFileEvidence content;
# this module only defines their shape and self-consistency invariants.
# ---------------------------------------------------------------------------


class CalendarFileEvidence(BaseModel):
    """One frozen production-format exchange-calendar cache file."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    path: str
    year: int = Field(ge=1, strict=True)
    content_sha256: str
    session_count: int = Field(gt=0, strict=True)
    first_session_date: date
    last_session_date: date

    @model_validator(mode="after")
    def _validate(self) -> CalendarFileEvidence:
        _require_nonblank("CalendarFileEvidence.path", self.path)
        _require_sha256("CalendarFileEvidence.content_sha256", self.content_sha256)
        if self.first_session_date.year != self.year or self.last_session_date.year != self.year:
            raise ValueError("CalendarFileEvidence session dates must belong to its declared year")
        if self.last_session_date < self.first_session_date:
            raise ValueError(
                "CalendarFileEvidence.last_session_date must not precede first_session_date"
            )
        return self


class DatasetFileEvidence(BaseModel):
    """One local historical-data file's recorded provenance."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    path: str
    source: str
    feed_or_venue: str
    adjustment: str
    symbol: str
    timeframe: Timeframe
    first_bar: datetime
    last_bar: datetime
    row_count: int = Field(gt=0, strict=True)
    content_sha256: str
    gap_summary: tuple[str, ...]
    aggregation_policy: str

    @model_validator(mode="after")
    def _validate(self) -> DatasetFileEvidence:
        _require_nonblank("DatasetFileEvidence.path", self.path)
        _require_nonblank("DatasetFileEvidence.source", self.source)
        _require_nonblank("DatasetFileEvidence.feed_or_venue", self.feed_or_venue)
        _require_nonblank("DatasetFileEvidence.adjustment", self.adjustment)
        _require_nonblank("DatasetFileEvidence.symbol", self.symbol)
        _require_nonblank("DatasetFileEvidence.aggregation_policy", self.aggregation_policy)
        if self.symbol == "BTC/USD" and self.feed_or_venue not in ALPACA_CRYPTO_LOCS:
            raise ValueError(
                "BTC/USD DatasetFileEvidence.feed_or_venue must bind one exact allowed "
                f"Alpaca loc {tuple(sorted(ALPACA_CRYPTO_LOCS))!r}"
            )
        _revalidate_timeframe(self.timeframe)
        _require_utc("DatasetFileEvidence.first_bar", self.first_bar)
        _require_utc("DatasetFileEvidence.last_bar", self.last_bar)
        if self.last_bar < self.first_bar:
            raise ValueError(
                f"DatasetFileEvidence.last_bar ({self.last_bar}) must not precede first_bar "
                f"({self.first_bar})"
            )
        _require_sha256("DatasetFileEvidence.content_sha256", self.content_sha256)
        _require_sorted_unique_strings("DatasetFileEvidence.gap_summary", self.gap_summary)
        return self


class DatasetManifest(BaseModel):
    """The frozen, extra-forbid historical-data authority record (design
    doc, "Historical-data authority"): schema version, creation boundary,
    and every file's recorded provenance."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal[1]
    creation_boundary: datetime
    local_root: Path = Field(default=Path("."), exclude=True)
    calendar_files: tuple[CalendarFileEvidence, ...] = ()
    files: tuple[DatasetFileEvidence, ...]

    @model_validator(mode="after")
    def _validate(self) -> DatasetManifest:
        _require_utc("DatasetManifest.creation_boundary", self.creation_boundary)
        if not self.files:
            raise ValueError("DatasetManifest.files must not be empty")
        canonical_calendars = tuple(
            _revalidate_calendar_file_evidence(item) for item in self.calendar_files
        )
        years = tuple(item.year for item in canonical_calendars)
        if len(set(years)) != len(years):
            raise ValueError(
                f"DatasetManifest.calendar_files must not contain duplicate years, got {years!r}"
            )
        if tuple(sorted(years)) != years:
            raise ValueError(
                f"DatasetManifest.calendar_files must be sorted by year, got {years!r}"
            )
        seen: set[tuple[str, int, str, str]] = set()
        for file_evidence in self.files:
            canonical_file = _revalidate_dataset_file_evidence(file_evidence)
            timeframe = canonical_file.timeframe
            key = (
                canonical_file.symbol,
                timeframe.amount,
                timeframe.unit.value,
                timeframe.anchor.value,
            )
            if key in seen:
                raise ValueError(
                    f"DatasetManifest.files must not contain duplicate (symbol, timeframe) "
                    f"entries, got duplicate {key!r}"
                )
            seen.add(key)
            if canonical_file.last_bar > self.creation_boundary:
                raise ValueError(
                    "DatasetManifest.creation_boundary must be at or after every file's "
                    f"last_bar, got creation_boundary={self.creation_boundary!r} last_bar="
                    f"{canonical_file.last_bar!r} for symbol={canonical_file.symbol!r}"
                )

        def canonical_sort(f: DatasetFileEvidence) -> tuple[object, ...]:
            return (
                f.symbol,
                f.timeframe.amount,
                f.timeframe.unit.value,
                f.timeframe.anchor.value,
                f.first_bar,
            )

        if tuple(sorted(self.files, key=canonical_sort)) != self.files:
            raise ValueError(
                "DatasetManifest.files must be canonically sorted by "
                "(symbol, timeframe, first_bar)"
            )
        return self


def _revalidate_dataset_file_evidence(value: object) -> DatasetFileEvidence:
    fields = _exact_model_fields(value, DatasetFileEvidence)
    fields["timeframe"] = _exact_model_fields(_revalidate_timeframe(fields["timeframe"]), Timeframe)
    return DatasetFileEvidence.model_validate(fields)


def _revalidate_calendar_file_evidence(value: object) -> CalendarFileEvidence:
    return CalendarFileEvidence.model_validate(_exact_model_fields(value, CalendarFileEvidence))


def _revalidate_dataset_manifest(value: object) -> DatasetManifest:
    fields = _exact_model_fields(value, DatasetManifest)
    calendar_files = fields["calendar_files"]
    if type(calendar_files) is not tuple:
        raise ValueError(
            "DatasetManifest.calendar_files must be an exact tuple, got "
            f"{type(calendar_files).__name__}"
        )
    fields["calendar_files"] = tuple(
        _revalidate_calendar_file_evidence(item) for item in calendar_files
    )
    files = fields["files"]
    if type(files) is not tuple:
        raise ValueError(
            f"DatasetManifest.files must be an exact tuple, got {type(files).__name__}"
        )
    fields["files"] = tuple(_revalidate_dataset_file_evidence(item) for item in files)
    return DatasetManifest.model_validate(fields)


# ---------------------------------------------------------------------------
# Walk-forward folds (design doc, "Validation configuration" /
# "Walk-forward scoring")
# ---------------------------------------------------------------------------


class ValidationFold(BaseModel):
    """One walk-forward fold: an expanding training interval and its
    scoring interval, both half-open [start, end) in UTC."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    index: int = Field(ge=0, strict=True)
    kind: Literal["outer_oos", "final_holdout"]
    train_start: datetime
    train_end: datetime
    score_start: datetime
    score_end: datetime

    @model_validator(mode="after")
    def _validate(self) -> ValidationFold:
        for name, value in (
            ("train_start", self.train_start),
            ("train_end", self.train_end),
            ("score_start", self.score_start),
            ("score_end", self.score_end),
        ):
            _require_utc(f"ValidationFold.{name}", value)
        if self.train_end <= self.train_start:
            raise ValueError(
                f"ValidationFold.train_end ({self.train_end}) must be after train_start "
                f"({self.train_start})"
            )
        if self.score_start < self.train_end:
            raise ValueError(
                f"ValidationFold.score_start ({self.score_start}) must not precede train_end "
                f"({self.train_end})"
            )
        if self.score_end <= self.score_start:
            raise ValueError(
                f"ValidationFold.score_end ({self.score_end}) must be after score_start "
                f"({self.score_start})"
            )
        return self


# ---------------------------------------------------------------------------
# Candidate/run/verdict shapes (design doc, "Parameter spaces" /
# "Walk-forward scoring") -- shape only; no search, scheduling, or scoring
# logic lives here.
# ---------------------------------------------------------------------------


class ParameterCandidate(BaseModel):
    """One immutable, hash-identified parameter candidate for one strategy
    type. `parameter_values` is a canonically sorted (key, value) tuple --
    never a plain dict -- so two candidates with identical content always
    compare and hash identically regardless of construction order."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy_type: Literal["mean_reversion", "momentum_breakout", "trend_following"]
    parameter_values: tuple[tuple[str, str], ...]
    candidate_hash: str

    @model_validator(mode="after")
    def _validate(self) -> ParameterCandidate:
        if not self.parameter_values:
            raise ValueError("ParameterCandidate.parameter_values must not be empty")
        keys = tuple(key for key, _value in self.parameter_values)
        if len(set(keys)) != len(keys):
            raise ValueError(
                f"ParameterCandidate.parameter_values keys must be unique, got {keys!r}"
            )
        if tuple(sorted(self.parameter_values)) != self.parameter_values:
            raise ValueError(
                "ParameterCandidate.parameter_values must be canonically sorted by key, got "
                f"{self.parameter_values!r}"
            )
        for key, value in self.parameter_values:
            _require_nonblank("ParameterCandidate.parameter_values key", key)
            if type(value) is not str:
                raise ValueError(
                    f"ParameterCandidate.parameter_values value must be str, got {value!r}"
                )
        _require_sha256("ParameterCandidate.candidate_hash", self.candidate_hash)
        expected_hash = _parameter_candidate_hash(self.strategy_type, self.parameter_values)
        if self.candidate_hash != expected_hash:
            raise ValueError(
                "ParameterCandidate.candidate_hash does not match its canonical content: "
                f"expected {expected_hash}, got {self.candidate_hash}"
            )
        return self


def _parameter_candidate_hash(
    strategy_type: str, parameter_values: tuple[tuple[str, str], ...]
) -> str:
    encoded = json.dumps(
        {"parameter_values": parameter_values, "strategy_type": strategy_type},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class ValidationRunKey(BaseModel):
    """The deterministic identity of one candidate's replay through one
    fold at one cost multiplier -- worker completion order must never
    affect this identity (design doc, "Non-negotiable architecture").

    `run_stage`/`replay_start`/`replay_end`/`score_start`/`score_end`
    (Phase 9 Packet B v6a remediation, invariant (A)) are digest-bound so
    an unscored training/inner-validation replay and a protected outer-OOS/
    final-holdout replay of the identical candidate/fold/cost-multiplier
    combination can never collide on the same identity -- without them, two
    such requests (e.g. a fold's own training-window candidate-selection
    replay and that same fold's own canonical-anchor-to-score-end outer-OOS
    replay, at the same cost multiplier) would otherwise share every other
    field and therefore alias. `run_stage == "training"` carries no score
    window (a whole-window, unscored replay); `"inner_validation"`
    (Phase 9 Packet B v6c remediation) is a nested, deterministic
    walk-forward candidate-selection replay wholly inside one outer fold's
    own training window -- it always carries a score window, scoping
    evidence to that one non-overlapping inner-OOS interval alone, but
    (like `"training"`) is never protected outer-OOS/holdout evidence and
    remains fully visible to candidate selection. `"outer_oos"`/
    `"final_holdout"` always carry a score window too, nested inside
    `[replay_start, replay_end]`, and are the only protected stages.

    `data_sha256`/`runtime_config_sha256`/`config_sha256` (Phase 9 Packet B
    v6c remediation) are the exact content hashes of this run's own
    immutable materialized child-process inputs -- the sliced bar data this
    request's own `ValidationRunRequest.data_paths` was written with, the
    generated candidate `runtime_config_dir` (`settings.yaml`/`risk.yaml`/
    `strategies/<name>.yaml`), and the exact `--config` YAML file bytes this
    request's own `ValidationRunRequest.config_path` was written with --
    computed once from the exact bytes this codebase's own orchestration
    just wrote (never a later re-read of a caller-supplied source path).
    `config_sha256` is deliberately independent of `backtest_config_sha256`
    (which hashes only the in-memory `BacktestConfig` model's own canonical
    field values): binding the actual on-disk `--config` file bytes too
    means a request whose `config_path` was mutated after `run_key`
    construction (e.g. a `starting_cash` edit landing directly on the YAML
    file, never touching the in-memory model this key was built from) can
    never silently reuse a cached run or launch a subprocess with content
    other than what its own identity implies. Binding all three into this
    identity means a cache/artifact-reuse decision can never silently accept
    a run whose actual materialized inputs disagree with what this key's
    other fields already imply -- a defensive, independently re-verifiable
    check against a slicing/materialization bug or a post-construction
    mutation, not mere trust that those other fields alone were derived
    correctly."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy_name: str
    validation_policy_sha256: str
    dataset_manifest_sha256: str
    fold_sha256: str
    candidate_hash: str
    backtest_config_sha256: str
    config_sha256: str
    data_sha256: str
    runtime_config_sha256: str
    cost_multiplier: int = Field(gt=0, strict=True)
    engine_version: str
    provenance_version: str
    run_stage: Literal["training", "inner_validation", "outer_oos", "final_holdout"]
    replay_start: datetime
    replay_end: datetime
    score_start: datetime | None = None
    score_end: datetime | None = None
    digest: str

    @model_validator(mode="after")
    def _validate(self) -> ValidationRunKey:
        _require_nonblank("ValidationRunKey.strategy_name", self.strategy_name)
        for name, value in (
            ("validation_policy_sha256", self.validation_policy_sha256),
            ("dataset_manifest_sha256", self.dataset_manifest_sha256),
            ("fold_sha256", self.fold_sha256),
            ("candidate_hash", self.candidate_hash),
            ("backtest_config_sha256", self.backtest_config_sha256),
            ("config_sha256", self.config_sha256),
            ("data_sha256", self.data_sha256),
            ("runtime_config_sha256", self.runtime_config_sha256),
            ("digest", self.digest),
        ):
            _require_sha256(f"ValidationRunKey.{name}", value)
        _require_nonblank("ValidationRunKey.engine_version", self.engine_version)
        _require_nonblank("ValidationRunKey.provenance_version", self.provenance_version)
        _require_utc("ValidationRunKey.replay_start", self.replay_start)
        _require_utc("ValidationRunKey.replay_end", self.replay_end)
        if self.replay_end <= self.replay_start:
            raise ValueError(
                f"ValidationRunKey.replay_end ({self.replay_end}) must be after replay_start "
                f"({self.replay_start})"
            )
        if (self.score_start is None) != (self.score_end is None):
            raise ValueError(
                "ValidationRunKey.score_start and score_end must both be set or both omitted, "
                f"got score_start={self.score_start!r} score_end={self.score_end!r}"
            )
        if self.score_start is not None:
            _require_utc("ValidationRunKey.score_start", self.score_start)
            _require_utc("ValidationRunKey.score_end", self.score_end)
            if self.score_end <= self.score_start:
                raise ValueError(
                    f"ValidationRunKey.score_end ({self.score_end}) must be after score_start "
                    f"({self.score_start})"
                )
            if self.score_start < self.replay_start or self.score_end > self.replay_end:
                raise ValueError(
                    "ValidationRunKey.score_start/score_end must fall within "
                    f"[replay_start, replay_end] ({self.replay_start}, {self.replay_end}), got "
                    f"({self.score_start}, {self.score_end})"
                )
        if self.run_stage == "training" and self.score_start is not None:
            raise ValueError(
                'ValidationRunKey.run_stage == "training" must carry no score_start/score_end'
            )
        if (
            self.run_stage in ("inner_validation", "outer_oos", "final_holdout")
            and self.score_start is None
        ):
            raise ValueError(
                f"ValidationRunKey.run_stage == {self.run_stage!r} requires score_start/score_end"
            )
        expected_digest = _validation_run_key_digest(self)
        if self.digest != expected_digest:
            raise ValueError(
                "ValidationRunKey.digest does not match its canonical identity payload: "
                f"expected {expected_digest}, got {self.digest}"
            )
        return self


def _validation_run_key_digest(value: ValidationRunKey) -> str:
    payload = {
        "strategy_name": value.strategy_name,
        "validation_policy_sha256": value.validation_policy_sha256,
        "dataset_manifest_sha256": value.dataset_manifest_sha256,
        "fold_sha256": value.fold_sha256,
        "candidate_hash": value.candidate_hash,
        "backtest_config_sha256": value.backtest_config_sha256,
        "config_sha256": value.config_sha256,
        "data_sha256": value.data_sha256,
        "runtime_config_sha256": value.runtime_config_sha256,
        "cost_multiplier": value.cost_multiplier,
        "engine_version": value.engine_version,
        "provenance_version": value.provenance_version,
        "run_stage": value.run_stage,
        "replay_start": value.replay_start.isoformat(),
        "replay_end": value.replay_end.isoformat(),
        "score_start": value.score_start.isoformat() if value.score_start is not None else None,
        "score_end": value.score_end.isoformat() if value.score_end is not None else None,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _revalidate_validation_run_key(value: object) -> ValidationRunKey:
    return ValidationRunKey.model_validate(_exact_model_fields(value, ValidationRunKey))


class ValidationRunReceipt(BaseModel):
    """A completed candidate run's immutable evidence pointer.

    ``run_dir`` is the canonical relative ``runs/<run-key digest>`` path;
    it never stores a machine-specific absolute path or wall-clock time.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_key: ValidationRunKey
    run_dir: Path
    result_hash: str

    @field_serializer("run_dir", when_used="json")
    def _serialize_run_dir(self, value: Path) -> str:
        return value.as_posix()

    @model_validator(mode="after")
    def _validate(self) -> ValidationRunReceipt:
        canonical_key = _revalidate_validation_run_key(self.run_key)
        expected_run_dir = Path("runs") / canonical_key.digest
        if self.run_dir != expected_run_dir:
            raise ValueError(
                "ValidationRunReceipt.run_dir must be the canonical relative path "
                f"{expected_run_dir}, got {self.run_dir}"
            )
        _require_sha256("ValidationRunReceipt.result_hash", self.result_hash)
        return self


class StrategyTechnicalClassification(StrEnum):
    """The technical (never Gate A) classification of one strategy's
    validation evidence (design doc, "Walk-forward scoring")."""

    ELIGIBLE_FOR_GATE_A_REVIEW = "eligible_for_gate_a_review"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"
    PARK = "park"


class StrategyValidationVerdict(BaseModel):
    """One strategy's final technical classification and its reasons --
    evidence, never a Gate A decision (design doc, "Objective")."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy_name: str
    classification: StrategyTechnicalClassification
    selected_candidate: ParameterCandidate | None
    reasons: tuple[str, ...]

    @model_validator(mode="after")
    def _validate(self) -> StrategyValidationVerdict:
        _require_nonblank("StrategyValidationVerdict.strategy_name", self.strategy_name)
        if not self.reasons:
            raise ValueError("StrategyValidationVerdict.reasons must not be empty")
        _require_sorted_unique_strings("StrategyValidationVerdict.reasons", self.reasons)
        if self.selected_candidate is not None:
            ParameterCandidate.model_validate(
                _exact_model_fields(self.selected_candidate, ParameterCandidate)
            )
        is_eligible = (
            self.classification is StrategyTechnicalClassification.ELIGIBLE_FOR_GATE_A_REVIEW
        )
        if is_eligible and self.selected_candidate is None:
            raise ValueError(
                "StrategyValidationVerdict.selected_candidate is required when classification is "
                "eligible_for_gate_a_review"
            )
        if (
            self.classification is StrategyTechnicalClassification.INSUFFICIENT_EVIDENCE
            and self.selected_candidate is not None
        ):
            raise ValueError(
                "StrategyValidationVerdict.selected_candidate must be null when classification "
                "is insufficient_evidence"
            )
        return self


# ---------------------------------------------------------------------------
# Task 6 (Phase 9 Packet B): candidate-selection/technical-verdict evidence
# shapes -- strictly additive to this module. Every model above this comment
# (through StrategyValidationVerdict) is unchanged Packet A shape/behavior.
# ---------------------------------------------------------------------------


class InnerValidationEvidence(BaseModel):
    """One candidate's training/inner-validation-only evidence (design doc,
    "Fast-track execution strategy": "Early elimination may consult only
    training and inner-validation data, never an outer OOS fold or the
    final holdout"). Deliberately carries no outer-OOS or final-holdout
    field of any kind, by type -- candidate-selection code that only ever
    accepts this model can therefore never structurally inspect either
    protected scoring surface, regardless of what its own implementation
    tries to do."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    candidate: ParameterCandidate
    net_profit: CanonicalDecimal
    profit_factor: CanonicalDecimal | None
    max_drawdown_pct: CanonicalDecimal | None
    round_trip_count: int = Field(ge=0, strict=True)
    distance_to_baseline: CanonicalDecimal

    @model_validator(mode="after")
    def _validate(self) -> InnerValidationEvidence:
        ParameterCandidate.model_validate(_exact_model_fields(self.candidate, ParameterCandidate))
        if self.profit_factor is not None and self.profit_factor <= 0:
            raise ValueError(
                "InnerValidationEvidence.profit_factor must be positive when defined, got "
                f"{self.profit_factor!r}"
            )
        if self.max_drawdown_pct is not None and (
            self.max_drawdown_pct < 0 or self.max_drawdown_pct > 100
        ):
            raise ValueError(
                "InnerValidationEvidence.max_drawdown_pct must be in [0, 100] when defined, got "
                f"{self.max_drawdown_pct!r}"
            )
        if self.distance_to_baseline < 0:
            raise ValueError(
                "InnerValidationEvidence.distance_to_baseline must be >= 0, got "
                f"{self.distance_to_baseline!r}"
            )
        return self


class StrategyValidationEvidence(BaseModel):
    """One strategy's complete outer-OOS/holdout technical evidence bundle,
    assembled only after its selected candidate and cost assumptions are
    frozen (design doc, "Walk-forward scoring"). Carries the exact policy
    thresholds (`minimum_oos_round_trips`/`minimum_profit_factor`/
    `maximum_drawdown_pct`) it was evaluated against, so
    `classify_strategy` can remain a pure, total function of this type
    alone -- never separately re-importing `ValidationConfig`, which would
    risk silently drifting from the policy this evidence was actually
    produced under."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy_name: str
    strategy_type: Literal["mean_reversion", "momentum_breakout", "trend_following"]
    selected_candidate: ParameterCandidate | None
    has_sufficient_history: bool
    has_profitable_neighborhood: bool
    has_hidden_control_activation: bool
    minimum_oos_round_trips: int = Field(gt=0, strict=True)
    minimum_profit_factor: CanonicalDecimal
    maximum_drawdown_pct: CanonicalDecimal
    required_cost_multipliers: tuple[int, ...] = (1, 2)
    outer_oos_round_trip_count: int = Field(ge=0, strict=True)
    outer_oos_net_profit_1x: CanonicalDecimal
    outer_oos_net_profit_2x: CanonicalDecimal
    outer_oos_profit_factor_1x: CanonicalDecimal | None
    outer_oos_profit_factor_2x: CanonicalDecimal | None
    outer_oos_max_drawdown_pct: CanonicalDecimal | None
    holdout_round_trip_count: int = Field(ge=0, strict=True)
    holdout_net_profit_1x: CanonicalDecimal
    holdout_net_profit_2x: CanonicalDecimal
    holdout_profit_factor_1x: CanonicalDecimal | None
    holdout_profit_factor_2x: CanonicalDecimal | None
    holdout_max_drawdown_pct: CanonicalDecimal | None

    # Phase 9 Packet B (strictly additive, design doc's diagnostic-cost-
    # multiplier policy): three-times-cost figures are purely informational
    # stress diagnostics, computed only for the selected candidate -- never
    # inspected by classify_strategy's own eligibility predicates. `None`
    # whenever no selected candidate exists (e.g. insufficient_evidence) or
    # the 3x diagnostic run was never produced.
    outer_oos_net_profit_3x: CanonicalDecimal | None = None
    outer_oos_profit_factor_3x: CanonicalDecimal | None = None
    holdout_net_profit_3x: CanonicalDecimal | None = None
    holdout_profit_factor_3x: CanonicalDecimal | None = None

    @model_validator(mode="after")
    def _validate(self) -> StrategyValidationEvidence:
        _require_nonblank("StrategyValidationEvidence.strategy_name", self.strategy_name)
        _require_sorted_unique_ints(
            "StrategyValidationEvidence.required_cost_multipliers",
            self.required_cost_multipliers,
        )
        if 1 not in self.required_cost_multipliers or any(
            multiplier not in (1, 2) for multiplier in self.required_cost_multipliers
        ):
            raise ValueError(
                "StrategyValidationEvidence.required_cost_multipliers must contain 1 and may "
                f"only contain the structurally represented required costs 1/2, got "
                f"{self.required_cost_multipliers!r}"
            )
        if self.selected_candidate is not None:
            canonical_candidate = ParameterCandidate.model_validate(
                _exact_model_fields(self.selected_candidate, ParameterCandidate)
            )
            if canonical_candidate.strategy_type != self.strategy_type:
                raise ValueError(
                    "StrategyValidationEvidence.selected_candidate.strategy_type must match "
                    "strategy_type"
                )
        if self.minimum_profit_factor <= 0:
            raise ValueError(
                "StrategyValidationEvidence.minimum_profit_factor must be positive, got "
                f"{self.minimum_profit_factor!r}"
            )
        if self.maximum_drawdown_pct <= 0 or self.maximum_drawdown_pct > 100:
            raise ValueError(
                "StrategyValidationEvidence.maximum_drawdown_pct must be in (0, 100], got "
                f"{self.maximum_drawdown_pct!r}"
            )
        for name, value in (
            ("outer_oos_profit_factor_1x", self.outer_oos_profit_factor_1x),
            ("outer_oos_profit_factor_2x", self.outer_oos_profit_factor_2x),
            ("outer_oos_profit_factor_3x", self.outer_oos_profit_factor_3x),
            ("holdout_profit_factor_1x", self.holdout_profit_factor_1x),
            ("holdout_profit_factor_2x", self.holdout_profit_factor_2x),
            ("holdout_profit_factor_3x", self.holdout_profit_factor_3x),
        ):
            if value is not None and value <= 0:
                raise ValueError(
                    f"StrategyValidationEvidence.{name} must be positive when defined, got "
                    f"{value!r}"
                )
        for name, value in (
            ("outer_oos_max_drawdown_pct", self.outer_oos_max_drawdown_pct),
            ("holdout_max_drawdown_pct", self.holdout_max_drawdown_pct),
        ):
            if value is not None and (value < 0 or value > 100):
                raise ValueError(
                    f"StrategyValidationEvidence.{name} must be in [0, 100] when defined, got "
                    f"{value!r}"
                )
        return self


# ---------------------------------------------------------------------------
# Task 8 (Phase 9 Packet B v6c+ remediation): capital-safety candidate-wide
# terminal disqualification. Once one run of a candidate re-authenticates the
# exact narrow defect shape
# `backtest.capital_safety_protocol.CapitalSafetyIneligibilityEvidence`
# describes, that whole candidate is permanently ineligible across every
# fold/cost-multiplier -- never an ordinary `StrategyTechnicalClassification`
# outcome (no PARK mapping, no eligibility-enum reuse), and never a wider
# state machine than the one terminal status Task 8 requires.
# ---------------------------------------------------------------------------


class ValidationCandidateTerminalStatus(StrEnum):
    """The sole permanent, candidate-wide disqualification status a
    completed run can bind. Deliberately a single member: no speculative
    future terminal state is defined here ahead of need."""

    CAPITAL_SAFETY_INELIGIBLE = "capital_safety_ineligible"


class ValidationCandidateIneligibility(BaseModel):
    """One candidate's permanent, hash-bound capital-safety disqualification
    record: binds the exact `ValidationRunKey` whose replay first proved the
    defect, that run's own re-verified `CapitalSafetyIneligibilityEvidence`,
    and the CLI sidecar's own `content_hash` this record was built from
    (`sidecar_content_hash`) -- never re-derived from a re-read of that
    sidecar file. `discarded_run_keys` records every other already-
    materialized run of this identical candidate that this disqualification
    makes moot; each must share the triggering run's own exact
    `validation_candidate_scope_digest` (never merely the same
    `candidate_hash` -- two runs of the identical parameter combination
    under two different validation campaigns/policies/datasets are never
    each other's discard), must never include the triggering run itself,
    and the tuple must be canonically sorted and duplicate-free so two
    functionally identical records always compare and hash identically
    regardless of construction order. `terminal_authority_sha256` binds the
    exact `validation_terminal_authority_sha256` (`tradebot.backtest.
    validation_runner`) in effect when this record was captured -- so a
    later change to the validation orchestration/protocol authority itself
    is never silently reused against a record captured under different
    orchestration code. `canonical_hash` is the whole record's own local-
    integrity binding -- computed over every other field, including the
    complete nested `run_key`/`evidence` content (never only their own
    digests), and is never itself included in what it hashes."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal[1]
    status: ValidationCandidateTerminalStatus
    run_key: ValidationRunKey
    candidate_hash: str
    triggering_run_digest: str
    run_id: str
    reason_code: str
    sidecar_content_hash: str
    evidence_digest: str
    evidence: CapitalSafetyIneligibilityEvidence
    discarded_run_keys: tuple[ValidationRunKey, ...] = ()
    terminal_authority_sha256: str
    captured_at: datetime
    canonical_hash: str

    @model_validator(mode="after")
    def _validate(self) -> ValidationCandidateIneligibility:
        if self.status is not ValidationCandidateTerminalStatus.CAPITAL_SAFETY_INELIGIBLE:
            raise ValueError(
                "ValidationCandidateIneligibility.status must be CAPITAL_SAFETY_INELIGIBLE, "
                f"got {self.status!r}"
            )
        _require_nonblank("ValidationCandidateIneligibility.run_id", self.run_id)
        _require_nonblank("ValidationCandidateIneligibility.reason_code", self.reason_code)
        for name, value in (
            ("candidate_hash", self.candidate_hash),
            ("triggering_run_digest", self.triggering_run_digest),
            ("sidecar_content_hash", self.sidecar_content_hash),
            ("evidence_digest", self.evidence_digest),
            ("terminal_authority_sha256", self.terminal_authority_sha256),
        ):
            _require_sha256(f"ValidationCandidateIneligibility.{name}", value)
        _require_utc("ValidationCandidateIneligibility.captured_at", self.captured_at)

        canonical_run_key = _revalidate_validation_run_key(self.run_key)
        if self.candidate_hash != canonical_run_key.candidate_hash:
            raise ValueError(
                "ValidationCandidateIneligibility.candidate_hash must equal run_key."
                f"candidate_hash, got {self.candidate_hash!r} != "
                f"{canonical_run_key.candidate_hash!r}"
            )
        if self.triggering_run_digest != canonical_run_key.digest:
            raise ValueError(
                "ValidationCandidateIneligibility.triggering_run_digest must equal run_key."
                f"digest, got {self.triggering_run_digest!r} != {canonical_run_key.digest!r}"
            )

        canonical_evidence = CapitalSafetyIneligibilityEvidence.model_validate(
            _exact_model_fields(self.evidence, CapitalSafetyIneligibilityEvidence)
        )
        if self.evidence_digest != canonical_evidence.evidence_digest:
            raise ValueError(
                "ValidationCandidateIneligibility.evidence_digest must equal evidence."
                f"evidence_digest, got {self.evidence_digest!r} != "
                f"{canonical_evidence.evidence_digest!r}"
            )
        if self.reason_code != canonical_evidence.reason_code:
            raise ValueError(
                "ValidationCandidateIneligibility.reason_code must equal evidence.reason_code, "
                f"got {self.reason_code!r} != {canonical_evidence.reason_code!r}"
            )

        canonical_discarded = tuple(
            _revalidate_validation_run_key(item) for item in self.discarded_run_keys
        )
        canonical_scope_digest = validation_candidate_scope_digest(canonical_run_key)
        for discarded in canonical_discarded:
            if discarded.digest == canonical_run_key.digest:
                raise ValueError(
                    "ValidationCandidateIneligibility.discarded_run_keys must not contain the "
                    f"triggering run itself, got {discarded.digest!r}"
                )
            if validation_candidate_scope_digest(discarded) != canonical_scope_digest:
                raise ValueError(
                    "ValidationCandidateIneligibility.discarded_run_keys must all share the "
                    f"triggering run's exact candidate scope {canonical_scope_digest!r}, got a "
                    f"discarded run_key whose own scope is "
                    f"{validation_candidate_scope_digest(discarded)!r}"
                )
        digests = tuple(item.digest for item in canonical_discarded)
        if len(set(digests)) != len(digests):
            raise ValueError(
                "ValidationCandidateIneligibility.discarded_run_keys must not contain "
                f"duplicates, got {digests!r}"
            )
        if tuple(sorted(digests)) != digests:
            raise ValueError(
                "ValidationCandidateIneligibility.discarded_run_keys must be sorted ascending "
                f"by digest, got {digests!r}"
            )

        expected_hash = _validation_candidate_ineligibility_hash(self)
        if self.canonical_hash != expected_hash:
            raise ValueError(
                "ValidationCandidateIneligibility.canonical_hash does not match its canonical "
                f"content: expected {expected_hash}, got {self.canonical_hash}"
            )
        return self


def _validation_candidate_ineligibility_payload(
    value: ValidationCandidateIneligibility,
) -> dict:
    status = value.status
    return {
        "schema_version": value.schema_version,
        "status": status.value if isinstance(status, ValidationCandidateTerminalStatus) else status,
        "run_key": value.run_key.model_dump(mode="json"),
        "candidate_hash": value.candidate_hash,
        "triggering_run_digest": value.triggering_run_digest,
        "run_id": value.run_id,
        "reason_code": value.reason_code,
        "sidecar_content_hash": value.sidecar_content_hash,
        "evidence_digest": value.evidence_digest,
        "evidence": value.evidence.model_dump(mode="json"),
        "discarded_run_keys": [key.model_dump(mode="json") for key in value.discarded_run_keys],
        "terminal_authority_sha256": value.terminal_authority_sha256,
        "captured_at": value.captured_at.isoformat(),
    }


def _validation_candidate_ineligibility_hash(value: ValidationCandidateIneligibility) -> str:
    encoded = json.dumps(
        _validation_candidate_ineligibility_payload(value), sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def build_validation_candidate_ineligibility(
    *,
    run_key: ValidationRunKey,
    run_id: str,
    sidecar_content_hash: str,
    evidence: CapitalSafetyIneligibilityEvidence,
    captured_at: datetime,
    terminal_authority_sha256: str,
    discarded_run_keys: tuple[ValidationRunKey, ...] = (),
) -> ValidationCandidateIneligibility:
    """The sole constructor for `ValidationCandidateIneligibility` -- callers
    always compose the record from a triggering run's own already-validated
    identity/evidence, never hand-rolling `canonical_hash` themselves."""
    fields = {
        "schema_version": CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION,
        "status": ValidationCandidateTerminalStatus.CAPITAL_SAFETY_INELIGIBLE,
        "run_key": run_key,
        "candidate_hash": run_key.candidate_hash,
        "triggering_run_digest": run_key.digest,
        "run_id": run_id,
        "reason_code": evidence.reason_code,
        "sidecar_content_hash": sidecar_content_hash,
        "evidence_digest": evidence.evidence_digest,
        "evidence": evidence,
        "discarded_run_keys": discarded_run_keys,
        "terminal_authority_sha256": terminal_authority_sha256,
        "captured_at": captured_at,
    }
    provisional = ValidationCandidateIneligibility.model_construct(
        canonical_hash="0" * 64, **fields
    )
    canonical_hash = _validation_candidate_ineligibility_hash(provisional)
    return ValidationCandidateIneligibility.model_validate(
        {**fields, "canonical_hash": canonical_hash}
    )


# ---------------------------------------------------------------------------
# Task 8 aggregation seam (Phase 9 direct aggregation/cache slice):
# candidate-scope identity for cross-fold/cross-cost-multiplier terminal
# reuse, and `ValidationRunner.run`'s own explicit batch-result shape.
# ---------------------------------------------------------------------------

_CANDIDATE_SCOPE_FIELDS = (
    "strategy_name",
    "validation_policy_sha256",
    "dataset_manifest_sha256",
    "candidate_hash",
    "runtime_config_sha256",
    "engine_version",
    "provenance_version",
)
"""The exact `ValidationRunKey` fields a candidate-wide terminal
disqualification scope is derived from -- every one of them is invariant
across every fold, cost multiplier, and run stage of the identical
candidate within the identical validation campaign (the dataset-manifest,
policy, candidate, runtime-config, engine-source, and run-provenance
authorities). Deliberately excludes `fold_sha256`, `cost_multiplier`,
`config_sha256`, `backtest_config_sha256`, `data_sha256`, `run_stage`,
`replay_start`, `replay_end`, `score_start`, `score_end`, and `digest` --
each of those identifies one particular *run* of the candidate, never the
candidate itself, and `ValidationCandidateIneligibility` is already
documented ("that whole candidate is permanently ineligible across every
fold/cost-multiplier") to disqualify across every one of them."""


def validation_candidate_scope_digest(run_key: ValidationRunKey) -> str:
    """The deterministic identity of one candidate's whole disqualification
    scope within one validation campaign -- two `ValidationRunKey`s that
    replay the identical candidate under the identical dataset/policy/
    runtime/engine/provenance authority always collapse to the identical
    scope, regardless of which fold, cost multiplier, or run stage they
    replay, exactly the property a candidate-wide terminal disqualification
    must bind against (see `_CANDIDATE_SCOPE_FIELDS`). A genuine change to
    any one of those authorities -- a new dataset manifest, an edited
    validation policy, a different candidate runtime config, or a changed
    engine/provenance version -- always yields a different scope, so a
    terminal record captured under a stale authority version can never be
    silently reused against a changed one. `run_key` is bottom-up
    reconstructed here (never trusted as already-validated) before any
    field is read."""
    canonical = _revalidate_validation_run_key(run_key)
    payload = {name: getattr(canonical, name) for name in _CANDIDATE_SCOPE_FIELDS}
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class ValidationRunBatchResult(BaseModel):
    """The complete, explicit outcome of one `ValidationRunner.run` batch:
    every unique successful receipt plus every unique candidate-wide
    terminal capital-safety disqualification known after that batch --
    whether reached during this exact call or already durable from an
    earlier one (Task 8 aggregation seam).

    Iterating, or taking `len()` of, a `ValidationRunBatchResult` behaves
    exactly like the plain `tuple[ValidationRunReceipt, ...]`
    `ValidationRunner.run` returned before this record existed -- the one
    deliberate compatibility seam so an existing caller that only ever
    consumes ordinary receipts (never a disqualified candidate) keeps
    working unchanged; a caller that must also see terminal
    disqualifications reads `.ineligibilities` directly.

    Both `receipts` and `ineligibilities` are always canonically sorted --
    `receipts` by `run_key.digest`, `ineligibilities` by
    `triggering_run_digest` -- so worker completion order, submission
    order, or restart-scan order can never affect either sequence. Distinct
    `ineligibilities` entries may legitimately share the same underlying
    candidate scope (two independent runs each authentically proving the
    identical candidate unsafe) -- this model preserves every one of them,
    rather than picking a single winner, so no genuine evidence is ever
    silently discarded."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    receipts: tuple[ValidationRunReceipt, ...] = ()
    ineligibilities: tuple[ValidationCandidateIneligibility, ...] = ()

    def __iter__(self):
        return iter(self.receipts)

    def __len__(self) -> int:
        return len(self.receipts)

    @model_validator(mode="after")
    def _validate(self) -> ValidationRunBatchResult:
        receipt_digests = tuple(receipt.run_key.digest for receipt in self.receipts)
        if len(set(receipt_digests)) != len(receipt_digests):
            raise ValueError(
                f"ValidationRunBatchResult.receipts must not contain duplicate digests, got "
                f"{receipt_digests!r}"
            )
        if tuple(sorted(receipt_digests)) != receipt_digests:
            raise ValueError(
                f"ValidationRunBatchResult.receipts must be sorted ascending by digest, got "
                f"{receipt_digests!r}"
            )
        ineligibility_digests = tuple(
            ineligibility.triggering_run_digest for ineligibility in self.ineligibilities
        )
        if len(set(ineligibility_digests)) != len(ineligibility_digests):
            raise ValueError(
                "ValidationRunBatchResult.ineligibilities must not contain duplicate "
                f"triggering_run_digest values, got {ineligibility_digests!r}"
            )
        if tuple(sorted(ineligibility_digests)) != ineligibility_digests:
            raise ValueError(
                "ValidationRunBatchResult.ineligibilities must be sorted ascending by "
                f"triggering_run_digest, got {ineligibility_digests!r}"
            )
        return self
