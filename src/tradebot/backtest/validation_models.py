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
    "DEFAULT_CONFIG_DIR",
    "CalendarFileEvidence",
    "DatasetFileEvidence",
    "DatasetManifest",
    "MeanReversionParameterSpace",
    "MomentumBreakoutParameterSpace",
    "ParameterCandidate",
    "ParameterSpaces",
    "StrategyTechnicalClassification",
    "StrategyValidationVerdict",
    "TrendFollowingParameterSpace",
    "ValidationConfig",
    "ValidationFold",
    "ValidationRunKey",
    "ValidationRunReceipt",
    "load_validation_config",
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
    affect this identity (design doc, "Non-negotiable architecture")."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy_name: str
    validation_policy_sha256: str
    dataset_manifest_sha256: str
    fold_sha256: str
    candidate_hash: str
    backtest_config_sha256: str
    cost_multiplier: int = Field(gt=0, strict=True)
    engine_version: str
    provenance_version: str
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
            ("digest", self.digest),
        ):
            _require_sha256(f"ValidationRunKey.{name}", value)
        _require_nonblank("ValidationRunKey.engine_version", self.engine_version)
        _require_nonblank("ValidationRunKey.provenance_version", self.provenance_version)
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
        "cost_multiplier": value.cost_multiplier,
        "engine_version": value.engine_version,
        "provenance_version": value.provenance_version,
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
