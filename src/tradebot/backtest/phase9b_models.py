"""Pure, strict models for the Phase 9B SPY redesign research boundary."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    StrictStr,
    field_serializer,
    field_validator,
    model_validator,
)

Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
CandidateParameters = tuple[tuple[str, str], ...]
PHASE9B_H2_ENTRY_THRESHOLD_CODES = (("1.0", 100), ("1.5", 150), ("2.0", 200))


class FrozenMapping(Mapping[str, object]):
    """Tuple-backed recursively immutable mapping with deterministic order."""

    __slots__ = ("_items",)

    def __init__(self, value: Mapping[str, object]) -> None:
        object.__setattr__(
            self,
            "_items",
            tuple((key, _freeze_value(item)) for key, item in value.items()),
        )

    def __getitem__(self, key: str) -> object:
        for candidate, value in self._items:
            if candidate == key:
                return value
        raise KeyError(key)

    def __iter__(self) -> Iterator[str]:
        return (key for key, _ in self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __setattr__(self, name: str, value: object) -> None:
        raise TypeError("FrozenMapping is immutable")

    def __delattr__(self, name: str) -> None:
        raise TypeError("FrozenMapping is immutable")


def _freeze_value(value: object) -> object:
    if isinstance(value, FrozenMapping):
        return value
    if isinstance(value, Mapping):
        return FrozenMapping(value)
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_value(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(_freeze_value(item) for item in value)
    return value


def _thaw_value(value: object) -> object:
    if isinstance(value, Mapping):
        return {key: _thaw_value(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return tuple(_thaw_value(item) for item in value)
    if isinstance(value, frozenset):
        return tuple(_thaw_value(item) for item in value)
    return value


def phase9b_h2_threshold_code(value: str) -> int:
    """Return the fixed ID code for one canonical H2 threshold spelling."""
    for threshold, code in PHASE9B_H2_ENTRY_THRESHOLD_CODES:
        if value == threshold:
            return code
    raise ValueError("H2 entry_threshold is outside the approved canonical vocabulary")


class _Phase9BModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", revalidate_instances="always")


class _Phase9BSchemaModel(_Phase9BModel):
    schema_version: StrictInt

    @field_validator("schema_version")
    @classmethod
    def _exact_schema_version(cls, value: int) -> int:
        if value != 1:
            raise ValueError("schema_version must equal integer 1")
        return value


def _require_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError("datetime must be timezone-aware UTC")
    return value.astimezone(UTC)


def _require_finite(value: Decimal) -> Decimal:
    if not value.is_finite():
        raise ValueError("decimal value must be finite")
    return value


class Phase9BOperation(StrEnum):
    CUSTODY_PREFLIGHT = "CUSTODY_PREFLIGHT"
    CUSTODY_MANIFEST_VALIDATE = "CUSTODY_MANIFEST_VALIDATE"
    CUSTODY_OPEN_RAW = "CUSTODY_OPEN_RAW"
    CUSTODY_SEAL_MANIFEST = "CUSTODY_SEAL_MANIFEST"
    REVIEW_IMPLEMENTATION = "REVIEW_IMPLEMENTATION"
    PREFLIGHT = "PREFLIGHT"
    SEAL = "SEAL"
    RUN_INNER = "RUN_INNER"
    SEAL_SELECTIONS = "SEAL_SELECTIONS"
    RUN_OUTER = "RUN_OUTER"
    REPORT = "REPORT"
    LEDGER_APPEND = "LEDGER_APPEND"
    RECEIPT_READ = "RECEIPT_READ"
    RECEIPT_BOUND_FILES = "RECEIPT_BOUND_FILES"
    CACHE_READ = "CACHE_READ"
    RUN = "RUN"
    REVIEW_EVIDENCE = "REVIEW_EVIDENCE"


class Phase9BFamily(StrEnum):
    B0 = "B0"
    H1 = "H1"
    H2 = "H2"


class Phase9BRunRole(StrEnum):
    inner = "inner"
    outer = "outer"
    neighbor = "neighbor"
    baseline = "baseline"
    diagnostic = "diagnostic"


class Phase9BPrimaryClassification(StrEnum):
    BLOCKED_AUTHORITY = "BLOCKED_AUTHORITY"
    INVALID_CONTAMINATION = "INVALID_CONTAMINATION"
    BLOCKED_DATA_ISOLATION = "BLOCKED_DATA_ISOLATION"
    INVALID_PROVENANCE = "INVALID_PROVENANCE"
    INVALID_ENGINE_OR_EVIDENCE = "INVALID_ENGINE_OR_EVIDENCE"
    INCOMPLETE_EXECUTION = "INCOMPLETE_EXECUTION"
    REJECT_WARMUP = "REJECT_WARMUP"
    REJECT_INNER_SELECTION = "REJECT_INNER_SELECTION"
    REJECT_SAMPLE_SIZE = "REJECT_SAMPLE_SIZE"
    REJECT_ECONOMICS = "REJECT_ECONOMICS"
    REJECT_DRAWDOWN = "REJECT_DRAWDOWN"
    REJECT_NEIGHBOR_STABILITY = "REJECT_NEIGHBOR_STABILITY"
    REJECT_RISK_VISIBILITY = "REJECT_RISK_VISIBILITY"
    DEVELOPMENT_SUPPORTED_PENDING_REVIEW = "DEVELOPMENT_SUPPORTED_PENDING_REVIEW"


class Phase9BInterval(_Phase9BModel):
    start: datetime
    end: datetime

    _utc_start = field_validator("start")(_require_utc)
    _utc_end = field_validator("end")(_require_utc)

    @model_validator(mode="after")
    def _ordered(self) -> Phase9BInterval:
        if self.start >= self.end:
            raise ValueError("interval start must precede end")
        return self


class Phase9BCandidate(_Phase9BModel):
    candidate_id: str
    family: Phase9BFamily
    parameters: CandidateParameters

    @model_validator(mode="after")
    def _canonical_definition(self) -> Phase9BCandidate:
        if self.family is Phase9BFamily.B0:
            expected_id = "B0"
            expected_parameters: CandidateParameters = ()
        elif self.family is Phase9BFamily.H1:
            if tuple(name for name, _ in self.parameters) != (
                "lifetime_bars",
                "neutral_rearm_bars",
            ):
                raise ValueError("H1 parameters must use the canonical ordered vocabulary")
            values = dict(self.parameters)
            if values["lifetime_bars"] not in {"8", "16", "32"}:
                raise ValueError("H1 lifetime_bars is outside the approved grid")
            if values["neutral_rearm_bars"] not in {"1", "2", "3"}:
                raise ValueError("H1 neutral_rearm_bars is outside the approved grid")
            expected_id = f"H1-L{int(values['lifetime_bars']):03d}-R{values['neutral_rearm_bars']}"
            expected_parameters = self.parameters
        else:
            if tuple(name for name, _ in self.parameters) != ("entry_threshold", "window"):
                raise ValueError("H2 parameters must use the canonical ordered vocabulary")
            values = dict(self.parameters)
            if values["entry_threshold"] not in {"1.0", "1.5", "2.0"}:
                raise ValueError("H2 entry_threshold is outside the approved grid")
            if values["window"] not in {"20", "40", "80"}:
                raise ValueError("H2 window is outside the approved grid")
            code = phase9b_h2_threshold_code(values["entry_threshold"])
            expected_id = f"H2-N{int(values['window']):03d}-K{code:03d}"
            expected_parameters = self.parameters
        if self.candidate_id != expected_id or self.parameters != expected_parameters:
            raise ValueError(
                "candidate ID and canonical parameters must describe the same definition"
            )
        return self


class Phase9BOuterFold(_Phase9BModel):
    fold_id: Annotated[str, Field(pattern=r"^O[1-5]$")]
    training: Phase9BInterval
    score: Phase9BInterval

    @model_validator(mode="after")
    def _contiguous(self) -> Phase9BOuterFold:
        if self.training.end != self.score.start:
            raise ValueError("outer training must end where scoring begins")
        return self


class Phase9BInnerFold(_Phase9BModel):
    outer_fold_id: Annotated[str, Field(pattern=r"^O[1-5]$")]
    inner_fold_id: Annotated[str, Field(pattern=r"^I[1-3]$")]
    training: Phase9BInterval
    score: Phase9BInterval

    @model_validator(mode="after")
    def _contiguous(self) -> Phase9BInnerFold:
        if self.training.end != self.score.start:
            raise ValueError("inner training must end where scoring begins")
        return self


class Phase9BDatasetFile(_Phase9BModel):
    relative_path: str
    byte_length: Annotated[int, Field(ge=0)]
    content_sha256: Sha256
    row_count: Annotated[int, Field(ge=0)]
    complete_row_count: Annotated[int, Field(ge=0)]
    partial_row_count: Annotated[int, Field(ge=0)]
    first_timestamp: datetime
    last_timestamp: datetime
    symbol: Literal["SPY"]
    timeframe: Literal["15min"]
    provenance: Mapping[str, str]

    _utc_first = field_validator("first_timestamp")(_require_utc)
    _utc_last = field_validator("last_timestamp")(_require_utc)

    @field_validator("provenance")
    @classmethod
    def _immutable_provenance(cls, value: Mapping[str, str]) -> Mapping[str, str]:
        return FrozenMapping(value)

    @field_serializer("provenance")
    def _serialize_provenance(self, value: Mapping[str, str]) -> object:
        return _thaw_value(value)

    @model_validator(mode="after")
    def _counts_and_bounds(self) -> Phase9BDatasetFile:
        if self.complete_row_count + self.partial_row_count != self.row_count:
            raise ValueError("complete and partial row counts must equal row_count")
        if self.row_count == 0 or self.first_timestamp > self.last_timestamp:
            raise ValueError("dataset file must contain ordered rows")
        return self


class Phase9BDatasetManifest(_Phase9BSchemaModel):
    symbol: Literal["SPY"]
    timeframe: Literal["15min"]
    start: datetime
    end: datetime
    files: tuple[Phase9BDatasetFile, ...]
    allowed_relative_paths: tuple[str, ...]
    adjustment_lineage: Mapping[str, str]
    calendar_identity: Mapping[str, str]
    coverage: Mapping[str, int | str]
    excluded_partial_bars: tuple[Mapping[str, object], ...]
    custody_authority_sha256: Sha256

    _utc_start = field_validator("start")(_require_utc)
    _utc_end = field_validator("end")(_require_utc)

    @field_validator("adjustment_lineage", "calendar_identity", "coverage")
    @classmethod
    def _immutable_metadata(cls, value: Mapping[str, object]) -> Mapping[str, object]:
        return FrozenMapping(value)

    @field_validator("excluded_partial_bars")
    @classmethod
    def _immutable_partial_bars(
        cls, value: tuple[Mapping[str, object], ...]
    ) -> tuple[Mapping[str, object], ...]:
        return tuple(FrozenMapping(item) for item in value)

    @field_serializer(
        "adjustment_lineage",
        "calendar_identity",
        "coverage",
        "excluded_partial_bars",
    )
    def _serialize_manifest_mapping(self, value: object) -> object:
        return _thaw_value(value)

    @model_validator(mode="after")
    def _ordered_manifest(self) -> Phase9BDatasetManifest:
        if self.start >= self.end:
            raise ValueError("manifest start must precede end")
        paths = tuple(item.relative_path for item in self.files)
        if paths != self.allowed_relative_paths or len(paths) != len(set(paths)):
            raise ValueError("manifest file paths must equal the exact ordered allowlist")
        return self


class Phase9BRunKey(_Phase9BSchemaModel):
    namespace: Literal["phase9b-spy-redesign-v1"]
    policy_sha256: Sha256
    plan_sha256: Sha256
    candidate: Phase9BCandidate
    code_closure_sha256: Sha256
    engine_sha256: Sha256
    risk_sha256: Sha256
    config_sha256: Sha256
    cost_sha256: Sha256
    dataset_sha256: Sha256
    transform_sha256: Sha256
    calendar_sha256: Sha256
    fold: Phase9BInnerFold | Phase9BOuterFold
    role: Phase9BRunRole
    cost_multiplier: Literal[1, 2, 3]
    environment_sha256: Sha256
    seed: Literal[0]
    digest: Sha256


class Phase9BFileBinding(_Phase9BModel):
    relative_path: str
    byte_length: Annotated[int, Field(ge=0)]
    sha256: Sha256


class Phase9BTrialRecord(_Phase9BSchemaModel):
    run_key: Phase9BRunKey
    attempt_id: str
    parent_retry_id: str | None
    creation_reason: str
    selection_visible: bool
    result: str
    primary_classification: Phase9BPrimaryClassification
    failure_reasons: tuple[str, ...]
    artifact_sha256s: tuple[tuple[str, Sha256], ...]
    disposition: str
    started_at: datetime | None = None
    finished_at: datetime | None = None

    @field_validator("started_at", "finished_at")
    @classmethod
    def _optional_utc(cls, value: datetime | None) -> datetime | None:
        return None if value is None else _require_utc(value)


class Phase9BRunReceipt(_Phase9BSchemaModel):
    run_key: Phase9BRunKey
    attempt_id: str
    output_files: tuple[Phase9BFileBinding, ...]
    status: Literal["complete"]

    @model_validator(mode="after")
    def _ordered_unique_outputs(self) -> Phase9BRunReceipt:
        paths = tuple(item.relative_path for item in self.output_files)
        if paths != tuple(sorted(paths)) or len(paths) != len(set(paths)):
            raise ValueError("receipt output files must be sorted and unique")
        return self


class Phase9BProfitFactor(_Phase9BModel):
    kind: Literal["finite", "positive_infinity", "undefined"]
    value: Decimal | None

    @model_validator(mode="after")
    def _tag_matches_value(self) -> Phase9BProfitFactor:
        if self.kind == "finite":
            if self.value is None or not self.value.is_finite() or self.value < 0:
                raise ValueError("finite profit factor requires a finite nonnegative value")
        elif self.value is not None:
            raise ValueError("nonfinite profit factor tags require a null value")
        return self

    @property
    def order_value(self) -> Decimal:
        if self.kind == "positive_infinity":
            return Decimal("Infinity")
        if self.kind == "finite" and self.value is not None:
            return self.value
        return Decimal("-Infinity")


class Phase9BEpisode(_Phase9BModel):
    episode_id: str
    run_key: Phase9BRunKey
    entry_at: datetime
    exit_at: datetime
    entry_quantity: Decimal
    exit_quantity: Decimal
    gross: Decimal
    costs: Decimal
    net: Decimal
    fifo_record_ids: tuple[str, ...]

    _utc_entry = field_validator("entry_at")(_require_utc)
    _utc_exit = field_validator("exit_at")(_require_utc)
    _finite_decimals = field_validator("entry_quantity", "exit_quantity", "gross", "costs", "net")(
        _require_finite
    )

    @model_validator(mode="after")
    def _complete_and_balanced(self) -> Phase9BEpisode:
        if self.entry_at > self.exit_at:
            raise ValueError("episode exit cannot precede entry")
        if self.entry_quantity <= 0 or self.entry_quantity != self.exit_quantity:
            raise ValueError("completed episode quantities must be positive and equal")
        if self.costs < 0 or self.gross - self.costs != self.net:
            raise ValueError("episode gross, costs, and net must reconcile")
        return self


class Phase9BFoldMetrics(_Phase9BModel):
    candidate_id: str
    family: Phase9BFamily
    fold_id: str
    cost_multiplier: Literal[1, 2, 3]
    completed_episode_count: Annotated[int, Field(ge=0)]
    episode_net: Decimal
    equity_change: Decimal
    profit_factor: Phase9BProfitFactor
    maximum_drawdown_pct: Decimal
    episode_return_fraction: Decimal
    engineering_valid: bool

    _finite_metrics = field_validator(
        "episode_net", "equity_change", "maximum_drawdown_pct", "episode_return_fraction"
    )(_require_finite)

    @field_validator("maximum_drawdown_pct")
    @classmethod
    def _nonnegative_drawdown(cls, value: Decimal) -> Decimal:
        if value < 0:
            raise ValueError("drawdown cannot be negative")
        return value


class Phase9BSelection(_Phase9BModel):
    outer_fold_id: Annotated[str, Field(pattern=r"^O[1-5]$")]
    family: Literal[Phase9BFamily.H1, Phase9BFamily.H2]
    candidate_id: str
    immediate_neighbor_ids: tuple[str, ...]
    minimum_2x_profit_factor: Phase9BProfitFactor
    minimum_2x_episode_return_fraction: Decimal
    maximum_2x_drawdown_pct: Decimal

    _finite_selection_metrics = field_validator(
        "minimum_2x_episode_return_fraction", "maximum_2x_drawdown_pct"
    )(_require_finite)


class Phase9BDisposition(_Phase9BModel):
    family: Literal[Phase9BFamily.H1, Phase9BFamily.H2]
    primary_classification: Phase9BPrimaryClassification
    reason_codes: tuple[str, ...]
    engineering_valid: bool
    development_eligible: bool
    gate_a_eligible: Literal[False]
    execution_authorized: Literal[False]

    @model_validator(mode="after")
    def _ordered_reasons(self) -> Phase9BDisposition:
        if self.reason_codes != tuple(sorted(set(self.reason_codes))):
            raise ValueError("reason codes must be sorted and unique")
        return self

    @property
    def classification(self) -> Phase9BPrimaryClassification:
        return self.primary_classification

    @property
    def is_valid_economic_rejection(self) -> bool:
        return self.engineering_valid and self.primary_classification in {
            Phase9BPrimaryClassification.REJECT_INNER_SELECTION,
            Phase9BPrimaryClassification.REJECT_SAMPLE_SIZE,
            Phase9BPrimaryClassification.REJECT_ECONOMICS,
            Phase9BPrimaryClassification.REJECT_DRAWDOWN,
            Phase9BPrimaryClassification.REJECT_NEIGHBOR_STABILITY,
            Phase9BPrimaryClassification.REJECT_RISK_VISIBILITY,
        }


class H1Grid(_Phase9BModel):
    lifetime_bars: tuple[StrictInt, ...]
    neutral_rearm_bars: tuple[StrictInt, ...]


class H2Grid(_Phase9BModel):
    windows: tuple[StrictInt, ...]
    entry_thresholds: tuple[StrictStr, ...]


class Phase9BPolicy(_Phase9BSchemaModel):
    namespace: Literal["phase9b-spy-redesign-v1"]
    instrument: Literal["SPY"]
    timeframe: Literal["15min"]
    development: Phase9BInterval
    permanently_forbidden: Phase9BInterval
    reserved_from: datetime
    h1: H1Grid
    h2: H2Grid
    baseline_candidate_id: str
    hypothesis_ids: tuple[str, ...]
    required_cost_multipliers: tuple[StrictInt, ...]
    diagnostic_cost_multipliers: tuple[StrictInt, ...]
    minimum_total_episodes: StrictInt
    minimum_fold_episodes: StrictInt
    minimum_profit_factor: Decimal
    maximum_drawdown_pct: Decimal
    seed: StrictInt
    instrument_dispositions: Mapping[str, str]

    _utc_reserved = field_validator("reserved_from")(_require_utc)
    _finite_thresholds = field_validator("minimum_profit_factor", "maximum_drawdown_pct")(
        _require_finite
    )

    @field_validator("instrument_dispositions")
    @classmethod
    def _immutable_dispositions(cls, value: Mapping[str, str]) -> Mapping[str, str]:
        return FrozenMapping(value)

    @field_serializer("instrument_dispositions")
    def _serialize_dispositions(self, value: Mapping[str, str]) -> object:
        return _thaw_value(value)

    @model_validator(mode="before")
    @classmethod
    def _exact_ordered_raw_map(cls, raw: object) -> object:
        if not isinstance(raw, dict):
            raise ValueError("Phase 9B policy must be a mapping")
        dispositions = raw.get("instrument_dispositions")
        if dispositions is not None and (
            not isinstance(dispositions, Mapping)
            or tuple(dispositions.items())
            != (
                ("SPY", "redesign"),
                ("QQQ", "frozen"),
                ("GLD", "parked"),
                ("BTC/USD", "parked"),
                ("USO", "unchanged_disabled_control"),
            )
        ):
            raise ValueError("instrument_dispositions must equal the approved exact ordered map")
        return raw

    @model_validator(mode="after")
    def _exact_fixed_values(self) -> Phase9BPolicy:
        exact_sequences = (
            ("H1 lifetime_bars", self.h1.lifetime_bars, (8, 16, 32)),
            ("H1 neutral_rearm_bars", self.h1.neutral_rearm_bars, (1, 2, 3)),
            ("H2 windows", self.h2.windows, (20, 40, 80)),
            (
                "H2 entry_thresholds",
                self.h2.entry_thresholds,
                tuple(value for value, _ in PHASE9B_H2_ENTRY_THRESHOLD_CODES),
            ),
            ("hypothesis_ids", self.hypothesis_ids, ("H1", "H2")),
        )
        for name, actual, approved in exact_sequences:
            if actual != approved:
                raise ValueError(f"{name} must equal the approved exact ordered sequence")
        if self.baseline_candidate_id != "B0":
            raise ValueError("baseline_candidate_id must equal B0")
        if self.required_cost_multipliers != (1, 2):
            raise ValueError("required_cost_multipliers must equal exactly (1, 2)")
        if self.diagnostic_cost_multipliers != (3,):
            raise ValueError("diagnostic_cost_multipliers must equal exactly (3,)")
        exact_values = (
            ("minimum_total_episodes", self.minimum_total_episodes, 100),
            ("minimum_fold_episodes", self.minimum_fold_episodes, 20),
            ("minimum_profit_factor", self.minimum_profit_factor, Decimal("1.2")),
            ("maximum_drawdown_pct", self.maximum_drawdown_pct, Decimal("10")),
            ("seed", self.seed, 0),
        )
        for name, actual, approved in exact_values:
            if actual != approved:
                raise ValueError(f"{name} must equal the exact approved value")
        exact_development = Phase9BInterval(
            start=datetime(2021, 1, 4, tzinfo=UTC),
            end=datetime(2025, 8, 1, tzinfo=UTC),
        )
        exact_forbidden = Phase9BInterval(
            start=datetime(2025, 8, 1, tzinfo=UTC),
            end=datetime(2026, 8, 1, tzinfo=UTC),
        )
        if self.development != exact_development:
            raise ValueError("development must equal the exact approved interval")
        if self.permanently_forbidden != exact_forbidden:
            raise ValueError("permanently_forbidden must equal the exact approved interval")
        if self.reserved_from != datetime(2026, 8, 1, tzinfo=UTC):
            raise ValueError("reserved_from must equal the exact approved boundary")
        return self
