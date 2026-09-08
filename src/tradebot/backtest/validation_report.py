"""Phase 9 Task 6: exact technical classification and canonical evidence
reports.

`classify_strategy` is a pure, total function of one `StrategyValidationEvidence`
(never a separately-imported `ValidationConfig` -- every threshold it checks
against is already carried on that evidence, see that model's own
docstring): it applies every eligibility predicate from the design doc's
"Walk-forward scoring" section in a fixed, exhaustive order and always
returns a non-empty, sorted, duplicate-free set of exact reason codes,
whether the verdict is `eligible_for_gate_a_review`, `insufficient_evidence`,
or `park`. A strategy can never become eligible with an undefined profit
factor, fewer than the required aggregate OOS round trips, a drawdown at or
above the configured ceiling (including exact equality), a hidden risk-
control activation, or a missing/non-profitable parameter neighborhood.

`write_phase9_reports` writes the canonical, atomic, sorted-by-stable-
identity JSON/JSONL evidence set into a caller-supplied `output_dir` --
never a fixed path of its own choosing, so this module never decides where
Phase 9 evidence is actually published; that remains an explicit caller
decision (design doc, "Canonical outputs").
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import tempfile
from collections.abc import Mapping
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path, PosixPath, WindowsPath

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from tradebot.backtest.artifact_reader import (
    ArtifactIntegrityError,
    VerifiedBacktestArtifacts,
    read_verified_backtest_artifacts,
)
from tradebot.backtest.artifacts import (
    BacktestRunProvenance,
    _atomic_write,
    _canonical_json_bytes,
    build_run_id,
)
from tradebot.backtest.config import BacktestConfig, CanonicalDecimal
from tradebot.backtest.dataset import DatasetIntegrityError, _checked_file, _checked_root
from tradebot.backtest.folds import _months_between, _shift_months
from tradebot.backtest.optimizer import (
    _baseline_field_values,
    _tunable_fields_for,
    build_one_factor_candidates,
    grid_step_distance,
    is_adjacent_grid_neighbor,
    select_interaction_candidates,
)
from tradebot.backtest.runner import (
    RunBacktestInputError,
    _copy_exact_bytes,
    _snapshot_data_paths,
    _snapshot_runtime_config_dir,
)
from tradebot.backtest.validation_models import (
    DatasetManifest,
    InnerValidationEvidence,
    ParameterCandidate,
    StrategyTechnicalClassification,
    StrategyValidationEvidence,
    StrategyValidationVerdict,
    ValidationCandidateIneligibility,
    ValidationConfig,
    ValidationFold,
    ValidationRunKey,
    ValidationRunReceipt,
    _exact_model_fields,
    _revalidate_dataset_manifest,
    _revalidate_validation_config,
    validation_candidate_scope_digest,
)
from tradebot.backtest.validation_runner import (
    ValidationRunRequest,
    hash_config_file,
    hash_materialized_data,
    hash_runtime_config_dir,
    validation_terminal_authority_sha256,
)
from tradebot.core.config import (
    StrategyConfig,
    load_risk_config,
    load_settings,
    load_strategy_configs,
)
from tradebot.core.scaled_decimal import MAX_SUPPORTED_SCALE

__all__ = ["classify_strategy", "write_phase9_reports"]

_CONCRETE_PATH_TYPES = (PosixPath, WindowsPath)
_VALID_RUN_STAGES = frozenset({"training", "inner_validation", "outer_oos", "final_holdout"})
_STRATEGY_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
_TIMEFRAME_TEXT_PATTERN = re.compile(r"^[1-9]\d*(?:minute|hour):(?:session_open|calendar)$")
_METRIC_DECIMAL_QUANTUM = Decimal(1).scaleb(-MAX_SUPPORTED_SCALE)


def _quantize_metric_decimal(value: float, *, strictly_positive: bool = False) -> Decimal:
    """Converts one Phase 8 float-typed metric value (`metrics.py`'s own
    `TradeMetrics.net_profit`/`RatioResult.value` -- deliberately plain
    `float`, never a `Decimal`, since a ratio/percentage/profit figure is
    inherently approximate) into a `CanonicalDecimal`-compliant `Decimal`,
    quantized to at most `MAX_SUPPORTED_SCALE` (8) fractional digits via
    explicit `ROUND_HALF_EVEN` -- never the ambient decimal context's own
    rounding mode. `str(float)` can legitimately carry more significant
    digits than any `CanonicalDecimal` field accepts (a genuine binary-
    floating-point representation artifact of the underlying value, not a
    bug in it -- e.g. a real ATR-trailing-stop-derived drawdown fraction
    like `0.0551853150970796300`), so every float-sourced metric must be
    quantized here before it is ever assigned to a `CanonicalDecimal`
    field.

    `strictly_positive=True` (profit-factor-shaped fields only --
    `RatioResult.defined(gross_win / abs(gross_loss))`, mathematically
    always > 0 whenever `metrics.py` itself defines it at all, since the
    `gross_loss == 0` case is always routed to `undefined` first) floors
    an extremely lopsided ratio at the smallest representable positive
    quantum instead of letting it silently round down to exactly `0`,
    which would otherwise violate every profit-factor field's own
    "positive when defined" domain invariant."""
    quantized = Decimal(str(value)).quantize(_METRIC_DECIMAL_QUANTUM, rounding=ROUND_HALF_EVEN)
    if strictly_positive and quantized <= 0:
        return _METRIC_DECIMAL_QUANTUM
    return quantized


def _require_canonical_strategy_name(value: object) -> str:
    if type(value) is not str or _STRATEGY_NAME_PATTERN.fullmatch(value) is None:
        raise ValueError(f"write_phase9_reports: expected a canonical strategy name, got {value!r}")
    return value


def _require_canonical_timeframe_text(strategy_name: str, value: object) -> str:
    """Validates `value` is a full anchor-qualified canonical timeframe text
    (`"{amount}{unit}:{anchor}"`, e.g. `"15minute:session_open"`) -- the
    exact shape `runner._timeframe_text` produces and
    `CapitalSafetyIneligibilityEvidence.timeframe` carries (Phase 9 P1
    remediation). Never accepts an empty anchor suffix or any other
    malformed text as a trusted `enabled_strategy_timeframes` entry."""
    if type(value) is not str or _TIMEFRAME_TEXT_PATTERN.fullmatch(value) is None:
        raise ValueError(
            "write_phase9_reports: enabled_strategy_timeframes entry for strategy "
            f'{strategy_name!r} must be a canonical "{{amount}}{{unit}}:{{anchor}}" timeframe '
            f"text, got {value!r}"
        )
    return value


class SelectionCandidateTrace(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    candidate_hash: str
    parameter_values: tuple[tuple[str, str], ...]
    net_profit: CanonicalDecimal
    profit_factor: CanonicalDecimal | None
    max_drawdown_pct: CanonicalDecimal | None
    round_trip_count: int = Field(ge=0, strict=True)
    distance_to_baseline: CanonicalDecimal
    inner_run_key_digests: tuple[str, ...] = ()

    @model_validator(mode="after")
    def _validate(self) -> SelectionCandidateTrace:
        if len(self.candidate_hash) != 64 or any(
            c not in "0123456789abcdef" for c in self.candidate_hash
        ):
            raise ValueError("candidate_hash must be a canonical SHA-256")
        if tuple(sorted(self.parameter_values)) != self.parameter_values:
            raise ValueError("parameter_values must be sorted")
        if self.distance_to_baseline < 0:
            raise ValueError("distance_to_baseline must be non-negative")
        if self.inner_run_key_digests != tuple(sorted(self.inner_run_key_digests)) or len(
            set(self.inner_run_key_digests)
        ) != len(self.inner_run_key_digests):
            raise ValueError("inner_run_key_digests must be unique and sorted")
        if any(
            len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest)
            for digest in self.inner_run_key_digests
        ):
            raise ValueError("inner_run_key_digests entries must be canonical SHA-256 values")
        return self


class OuterFoldSelectionTrace(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    fold_index: int = Field(ge=0, strict=True)
    selected_candidate_hash: str
    has_profitable_neighborhood: bool
    candidates: tuple[SelectionCandidateTrace, ...]

    @model_validator(mode="after")
    def _validate(self) -> OuterFoldSelectionTrace:
        if not self.candidates:
            raise ValueError("candidates must not be empty")
        hashes = tuple(candidate.candidate_hash for candidate in self.candidates)
        if hashes != tuple(sorted(hashes)) or len(set(hashes)) != len(hashes):
            raise ValueError("candidates must be unique and sorted by candidate_hash")
        winner = min(
            self.candidates,
            key=lambda candidate: (
                -candidate.net_profit,
                -(candidate.profit_factor or Decimal("-Infinity")),
                (
                    candidate.max_drawdown_pct
                    if candidate.max_drawdown_pct is not None
                    else Decimal("Infinity")
                ),
                candidate.distance_to_baseline,
                candidate.candidate_hash,
            ),
        )
        if self.selected_candidate_hash != winner.candidate_hash:
            raise ValueError("selected_candidate_hash does not match canonical candidate ranking")
        return self


class CostAggregateTrace(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    net_profit: CanonicalDecimal
    round_trip_count: int = Field(ge=0, strict=True)
    profit_factor: CanonicalDecimal | None
    max_drawdown_pct: CanonicalDecimal | None


class TraceVerdict(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    classification: StrategyTechnicalClassification
    reasons: tuple[str, ...]


class StrategySelectionTrace(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    strategy_name: str
    outer_folds: tuple[OuterFoldSelectionTrace, ...]
    frozen_fold_index: int = Field(ge=0, strict=True)
    selected_finalist_candidate_hash: str
    holdout_seal_sha256: str
    required_aggregates: dict[str, dict[str, CostAggregateTrace]]
    diagnostic_aggregates: dict[str, dict[str, CostAggregateTrace]]
    verdict: TraceVerdict

    @model_validator(mode="after")
    def _validate(self) -> StrategySelectionTrace:
        _require_canonical_strategy_name(self.strategy_name)
        indexes = tuple(fold.fold_index for fold in self.outer_folds)
        if indexes != tuple(sorted(indexes)) or len(set(indexes)) != len(indexes):
            raise ValueError("outer_folds must be unique and sorted by fold_index")
        frozen = next(
            (fold for fold in self.outer_folds if fold.fold_index == self.frozen_fold_index), None
        )
        if (
            frozen is None
            or frozen.selected_candidate_hash != self.selected_finalist_candidate_hash
        ):
            raise ValueError("selected finalist must be the frozen fold's selected candidate")
        if len(self.holdout_seal_sha256) != 64 or any(
            c not in "0123456789abcdef" for c in self.holdout_seal_sha256
        ):
            raise ValueError("holdout_seal_sha256 must be a canonical SHA-256")
        for label, aggregates in (
            ("required_aggregates", self.required_aggregates),
            ("diagnostic_aggregates", self.diagnostic_aggregates),
        ):
            if set(aggregates) != {"outer_oos", "holdout"}:
                raise ValueError(f"{label} must contain exactly outer_oos/holdout")
        return self


def _revalidate_evidence(value: object) -> StrategyValidationEvidence:
    return StrategyValidationEvidence.model_validate(
        _exact_model_fields(value, StrategyValidationEvidence)
    )


def classify_strategy(evidence: StrategyValidationEvidence) -> StrategyValidationVerdict:
    """Applies every Phase 9 eligibility predicate to `evidence`, in a
    fixed exhaustive order, and returns the exact technical verdict --
    never a Gate A decision (design doc, "Objective")."""
    canonical = _revalidate_evidence(evidence)
    reasons: list[str] = []

    if not canonical.has_sufficient_history:
        reasons.append("insufficient_evidence:required_history_unavailable")
    if canonical.outer_oos_round_trip_count < canonical.minimum_oos_round_trips:
        reasons.append("insufficient_evidence:outer_oos_round_trip_count_below_minimum")
    if canonical.holdout_round_trip_count == 0:
        reasons.append("insufficient_evidence:holdout_has_no_completed_round_trips")

    if reasons:
        return StrategyValidationVerdict(
            strategy_name=canonical.strategy_name,
            classification=StrategyTechnicalClassification.INSUFFICIENT_EVIDENCE,
            selected_candidate=None,
            reasons=tuple(sorted(set(reasons))),
        )

    park_reasons: list[str] = []
    if canonical.selected_candidate is None:
        park_reasons.append("park:no_selected_candidate")
    if canonical.outer_oos_net_profit_1x <= 0:
        park_reasons.append("park:outer_oos_net_profit_1x_not_positive")
    if 2 in canonical.required_cost_multipliers and canonical.outer_oos_net_profit_2x <= 0:
        park_reasons.append("park:outer_oos_net_profit_2x_not_positive")
    if canonical.holdout_net_profit_1x <= 0:
        park_reasons.append("park:holdout_net_profit_1x_not_positive")
    if 2 in canonical.required_cost_multipliers and canonical.holdout_net_profit_2x <= 0:
        park_reasons.append("park:holdout_net_profit_2x_not_positive")
    if (
        canonical.outer_oos_profit_factor_1x is None
        or canonical.outer_oos_profit_factor_1x < canonical.minimum_profit_factor
    ):
        park_reasons.append("park:outer_oos_profit_factor_1x_below_minimum_or_undefined")
    if 2 in canonical.required_cost_multipliers and (
        canonical.outer_oos_profit_factor_2x is None
        or canonical.outer_oos_profit_factor_2x < canonical.minimum_profit_factor
    ):
        park_reasons.append("park:outer_oos_profit_factor_2x_below_minimum_or_undefined")
    if (
        canonical.holdout_profit_factor_1x is None
        or canonical.holdout_profit_factor_1x < canonical.minimum_profit_factor
    ):
        park_reasons.append("park:holdout_profit_factor_1x_below_minimum_or_undefined")
    if 2 in canonical.required_cost_multipliers and (
        canonical.holdout_profit_factor_2x is None
        or canonical.holdout_profit_factor_2x < canonical.minimum_profit_factor
    ):
        park_reasons.append("park:holdout_profit_factor_2x_below_minimum_or_undefined")
    if (
        canonical.outer_oos_max_drawdown_pct is None
        or canonical.outer_oos_max_drawdown_pct >= canonical.maximum_drawdown_pct
    ):
        park_reasons.append("park:outer_oos_max_drawdown_pct_at_or_above_maximum_or_undefined")
    if (
        canonical.holdout_max_drawdown_pct is None
        or canonical.holdout_max_drawdown_pct >= canonical.maximum_drawdown_pct
    ):
        park_reasons.append("park:holdout_max_drawdown_pct_at_or_above_maximum_or_undefined")
    if canonical.has_hidden_control_activation:
        park_reasons.append("park:control_activation_hidden_by_recovery")
    if not canonical.has_profitable_neighborhood:
        park_reasons.append("park:parameter_neighborhood_not_profitable_or_isolated")

    if park_reasons:
        return StrategyValidationVerdict(
            strategy_name=canonical.strategy_name,
            classification=StrategyTechnicalClassification.PARK,
            # Phase 9 Packet B v5 remediation, invariant (C): a parked
            # strategy still had a real candidate selected and evaluated --
            # retain it (`None` only when evidence itself never carried one,
            # e.g. "park:no_selected_candidate") so reports can show
            # reviewers exactly which candidate failed and why.
            selected_candidate=canonical.selected_candidate,
            reasons=tuple(sorted(set(park_reasons))),
        )

    return StrategyValidationVerdict(
        strategy_name=canonical.strategy_name,
        classification=StrategyTechnicalClassification.ELIGIBLE_FOR_GATE_A_REVIEW,
        selected_candidate=canonical.selected_candidate,
        reasons=("eligible:all_technical_predicates_satisfied",),
    )


def _model_identity_sha256(value: BaseModel) -> str:
    """The exact canonical-JSON SHA-256 of `value`'s own `model_dump(mode=
    "json")` -- byte-identical to `scripts/run_validation.py`'s own
    `_policy_sha256`/`_manifest_sha256` helpers, so a receipt's
    `run_key.validation_policy_sha256`/`dataset_manifest_sha256` (computed
    there) can be authenticated here against the exact `validation_config`/
    `dataset_manifest` this call was supplied, without either module
    importing the other."""
    payload = json.dumps(value.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _fold_identity_sha256(fold: ValidationFold) -> str:
    """Byte-identical to `scripts/run_validation.py`'s own `_fold_sha256`."""
    payload = json.dumps(fold.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _authenticate_receipts(
    *,
    receipts: tuple[ValidationRunReceipt, ...],
    canonical_policy: ValidationConfig,
    canonical_manifest: DatasetManifest,
    canonical_folds: tuple[ValidationFold, ...],
    candidates_by_strategy: Mapping[str, tuple[ParameterCandidate, ...]],
    verdicts: tuple[StrategyValidationVerdict, ...],
    finalist_hash_by_strategy: Mapping[str, str],
) -> None:
    """Bottom-up reconstructs and authenticates every one of `receipts`
    against the exact `canonical_policy`/`canonical_manifest`/
    `canonical_folds`/`candidates_by_strategy`/`verdicts` this call was
    supplied -- before `write_phase9_reports` ever creates its output
    directory or writes a single report file (Phase 9 Packet B remediation:
    canonical report authentication). Rejects, one binding at a time: a
    receipt whose own `run_key.validation_policy_sha256`/
    `dataset_manifest_sha256` disagrees with the supplied policy/manifest
    (cached evidence from a different plan); a receipt referencing an
    unknown fold, strategy, or candidate (an unexpected receipt); an
    outer-OOS/final-holdout receipt at a cost multiplier that is neither a
    configured required nor diagnostic multiplier, or whose own `run_stage`
    disagrees with its fold's own `kind`; two receipts sharing one
    `run_key.digest` (an exact duplicate) or one logical (strategy, fold,
    stage, cost multiplier, candidate) slot with disagreeing content (a
    stage/window collision); and, for every strategy that carries at least
    one outer-OOS/final-holdout receipt, a missing required (fold, cost
    multiplier) combination for that same strategy (an incomplete required
    fold/cost receipt set)."""
    policy_sha256 = _model_identity_sha256(canonical_policy)
    manifest_sha256 = _model_identity_sha256(canonical_manifest)
    known_fold_shas: dict[str, ValidationFold] = {
        _fold_identity_sha256(fold): fold for fold in canonical_folds
    }
    known_candidate_hashes_by_strategy = {
        name: {c.candidate_hash for c in candidates}
        for name, candidates in candidates_by_strategy.items()
    }
    known_strategy_names = set(candidates_by_strategy) | {v.strategy_name for v in verdicts}
    cost_multipliers = frozenset(canonical_policy.required_cost_multipliers) | frozenset(
        canonical_policy.diagnostic_cost_multipliers
    )

    seen_digests: set[str] = set()
    seen_logical: dict[tuple[object, ...], str] = {}
    seen_protected: dict[tuple[str, str, str, int], tuple[str, str]] = {}
    coverage: dict[str, set[tuple[str, int, int]]] = {}
    for receipt in receipts:
        canonical_receipt = ValidationRunReceipt.model_validate(
            _exact_model_fields(receipt, ValidationRunReceipt)
        )
        key = canonical_receipt.run_key

        if key.digest in seen_digests:
            raise ValueError(
                f"write_phase9_reports: duplicate receipt for run_key digest {key.digest}"
            )
        seen_digests.add(key.digest)

        if key.validation_policy_sha256 != policy_sha256:
            raise ValueError(
                f"write_phase9_reports: receipt {key.digest} carries "
                f"validation_policy_sha256 {key.validation_policy_sha256!r}, which does not "
                f"match the supplied validation_config's own hash {policy_sha256!r} -- cached "
                "evidence from a different plan"
            )
        if key.dataset_manifest_sha256 != manifest_sha256:
            raise ValueError(
                f"write_phase9_reports: receipt {key.digest} carries dataset_manifest_sha256 "
                f"{key.dataset_manifest_sha256!r}, which does not match the supplied "
                f"dataset_manifest's own hash {manifest_sha256!r} -- cached evidence from a "
                "different plan"
            )
        fold = known_fold_shas.get(key.fold_sha256)
        if fold is None:
            raise ValueError(
                f"write_phase9_reports: receipt {key.digest} references fold_sha256 "
                f"{key.fold_sha256!r}, which is not present in the supplied fold plan -- "
                "unexpected receipt"
            )
        if key.strategy_name not in known_strategy_names:
            raise ValueError(
                f"write_phase9_reports: receipt {key.digest} references unexpected strategy "
                f"{key.strategy_name!r}"
            )
        allowed_candidate_hashes = known_candidate_hashes_by_strategy.get(key.strategy_name)
        if (
            allowed_candidate_hashes is not None
            and key.candidate_hash not in allowed_candidate_hashes
        ):
            raise ValueError(
                f"write_phase9_reports: receipt {key.digest} references candidate_hash "
                f"{key.candidate_hash!r}, which is not in strategy {key.strategy_name!r}'s own "
                "supplied candidate catalog -- unexpected receipt"
            )
        if key.run_stage not in _VALID_RUN_STAGES:
            raise ValueError(
                f"write_phase9_reports: receipt {key.digest} carries unknown run_stage "
                f"{key.run_stage!r}"
            )
        if key.run_stage == "training":
            raise ValueError(
                "write_phase9_reports: training receipts are not canonical Phase 9 evidence; "
                "candidate selection must be represented only by authenticated inner-validation "
                "slots"
            )
        if key.run_stage == "inner_validation":
            if fold.kind != "outer_oos" or key.cost_multiplier != 1:
                raise ValueError(
                    f"write_phase9_reports: inner-validation receipt {key.digest} must bind an "
                    "outer fold at cost multiplier 1"
                )
            if (
                key.replay_start != fold.train_start
                or key.score_start is None
                or key.score_end is None
                or key.replay_end != key.score_end
                or key.score_start < fold.train_start
                or key.score_end > fold.train_end
            ):
                raise ValueError(
                    f"write_phase9_reports: inner-validation receipt {key.digest} has a window "
                    "outside its authenticated outer-fold training interval"
                )
        if key.run_stage in ("outer_oos", "final_holdout"):
            if key.run_stage != fold.kind:
                raise ValueError(
                    f"write_phase9_reports: receipt {key.digest} carries run_stage "
                    f"{key.run_stage!r} but its own fold {fold.index} is kind {fold.kind!r}"
                )
            if (key.score_start, key.score_end) != (fold.score_start, fold.score_end):
                raise ValueError(
                    f"write_phase9_reports: receipt {key.digest} carries score window "
                    f"({key.score_start!r}, {key.score_end!r}), which does not match its own "
                    f"fold {fold.index}'s own score window ({fold.score_start!r}, "
                    f"{fold.score_end!r})"
                )
            if key.replay_start != canonical_policy.canonical_anchor:
                raise ValueError(
                    f"write_phase9_reports: receipt {key.digest} replay starts at "
                    f"{key.replay_start!r}, not the canonical anchor "
                    f"{canonical_policy.canonical_anchor!r}"
                )
            if key.replay_end != fold.score_end:
                raise ValueError(
                    f"write_phase9_reports: receipt {key.digest} replay ends at "
                    f"{key.replay_end!r}, not fold {fold.index}'s score_end "
                    f"{fold.score_end!r}"
                )
            if key.cost_multiplier not in cost_multipliers:
                raise ValueError(
                    f"write_phase9_reports: receipt {key.digest} carries cost_multiplier "
                    f"{key.cost_multiplier!r}, which is neither a configured required nor "
                    "diagnostic cost multiplier"
                )
            if (
                key.run_stage == "final_holdout"
                and key.candidate_hash != finalist_hash_by_strategy.get(key.strategy_name)
            ):
                raise ValueError(
                    f"write_phase9_reports: final-holdout receipt {key.digest} does not use "
                    f"strategy {key.strategy_name!r}'s selected finalist candidate"
                )
            protected_slot = (
                key.strategy_name,
                key.fold_sha256,
                key.run_stage,
                key.cost_multiplier,
            )
            prior_protected = seen_protected.get(protected_slot)
            if prior_protected is not None:
                raise ValueError(
                    f"write_phase9_reports: receipts {prior_protected[1]} and {key.digest} "
                    f"claim the identical protected slot {protected_slot!r} with candidates "
                    f"{prior_protected[0]!r} and {key.candidate_hash!r}"
                )
            seen_protected[protected_slot] = (key.candidate_hash, key.digest)
            coverage.setdefault(key.strategy_name, set()).add(
                (key.run_stage, fold.index, key.cost_multiplier)
            )

        logical_key = (
            key.strategy_name,
            key.fold_sha256,
            key.run_stage,
            key.cost_multiplier,
            key.candidate_hash,
            key.replay_start,
            key.replay_end,
            key.score_start,
            key.score_end,
        )
        existing_digest = seen_logical.get(logical_key)
        if existing_digest is not None and existing_digest != key.digest:
            raise ValueError(
                f"write_phase9_reports: receipts {existing_digest} and {key.digest} both claim "
                f"the identical logical slot {logical_key!r} with disagreeing content"
            )
        seen_logical[logical_key] = key.digest

    outer_fold_indexes = tuple(sorted(f.index for f in canonical_folds if f.kind == "outer_oos"))
    holdout_fold_indexes = tuple(
        sorted(f.index for f in canonical_folds if f.kind == "final_holdout")
    )
    protected_strategy_names = set(finalist_hash_by_strategy)
    for strategy_name in sorted(protected_strategy_names):
        covered = coverage.get(strategy_name, set())
        expected = {
            ("outer_oos", index, cost_multiplier)
            for index in outer_fold_indexes
            for cost_multiplier in cost_multipliers
        } | {
            ("final_holdout", index, cost_multiplier)
            for index in holdout_fold_indexes
            for cost_multiplier in cost_multipliers
        }
        missing = expected - covered
        if missing:
            raise ValueError(
                f"write_phase9_reports: strategy {strategy_name!r} is missing required "
                f"outer-OOS/final-holdout receipts for (stage, fold_index, cost_multiplier) "
                f"{sorted(missing)!r}"
            )


def _revalidate_ineligibility(value: object) -> ValidationCandidateIneligibility:
    return ValidationCandidateIneligibility.model_validate(
        _exact_model_fields(value, ValidationCandidateIneligibility)
    )


def _authenticate_ineligibilities(
    *,
    ineligibilities: tuple[ValidationCandidateIneligibility, ...],
    canonical_policy: ValidationConfig,
    canonical_manifest: DatasetManifest,
    canonical_folds: tuple[ValidationFold, ...],
    verdicts: tuple[StrategyValidationVerdict, ...],
    submitted_run_keys_by_digest: Mapping[str, ValidationRunKey] | None,
    enabled_strategy_configs: Mapping[str, StrategyConfig] | None,
    enabled_strategy_timeframes: Mapping[str, str] | None,
) -> tuple[ValidationCandidateIneligibility, ...]:
    """Bottom-up reconstructs and authenticates every one of
    `ineligibilities` against every externally knowable scope authority this
    call was supplied, or that this exact runtime can independently
    recompute, before `write_phase9_reports` ever creates its output
    directory or writes a single report file: the supplied
    `canonical_policy`/`canonical_manifest`/`canonical_folds` (never an
    unknown fold), the current process's own `validation_terminal_authority_
    sha256()` (Phase 9 Packet B v6c terminal-authority binding -- never an
    arbitrary caller-supplied digest, and never a stale one from an earlier
    orchestration/protocol version), `run_key.strategy_name` against the
    evidence's own re-verified `strategy_id`, `evidence.symbol`/
    `evidence.timeframe` against `enabled_strategy_configs`/
    `enabled_strategy_timeframes` (Phase 9 P1 remediation: `enabled_strategy_
    timeframes` carries the exact full anchor/session/calendar-qualified
    canonical timeframe text for `run_key.strategy_name` -- built by the
    caller's own orchestration the identical way `ValidationRunner`'s sidecar
    verification derives it (`runner._timeframe_text` of a `Timeframe`
    resolved via that strategy's own configured `market_type`), never a
    same-prefix/different-anchor value and never derived from the
    evidence's own say-so), and -- via
    `submitted_run_keys_by_digest` -- the exact already-materialized
    `ValidationRunKey` this call's own orchestration built and submitted for
    the triggering run (binding its `runtime_config_sha256`/
    `engine_version`/`provenance_version`/`data_sha256`/`config_sha256` to a
    value fixed at request-construction time, strictly before any subprocess
    ever ran, never merely trusted from the ineligibility record's own
    say-so alone).

    A permanently disqualified candidate is never selected, ranked, or used
    as a verdict's own `selected_candidate` (design doc: "contributes no
    performance metrics, cannot be ranked, selected, used as fallback, or
    satisfy/reach Gate A") -- enforced here by rejecting any verdict whose
    own `(strategy_name, selected_candidate.candidate_hash)` matches a
    disqualified candidate's exact strategy/candidate scope (Phase 9 P1-1
    remediation: `candidate_hash` alone is only a function of
    `strategy_type`/`parameter_values`, never `strategy_name` -- two
    different strategies of the identical type sharing identical parameters
    legitimately share one `candidate_hash`, so filtering on that field
    alone would falsely reject an unrelated strategy's own genuinely safe
    verdict). `validation_candidate_scope_digest` (the authoritative,
    already-shared scope-identity helper -- never a hand-rolled duplicate)
    additionally binds each disqualification to its own exact validated
    campaign scope for defense-in-depth consistency checking."""
    policy_sha256 = _model_identity_sha256(canonical_policy)
    manifest_sha256 = _model_identity_sha256(canonical_manifest)
    known_fold_shas = {_fold_identity_sha256(fold) for fold in canonical_folds}
    current_terminal_authority_sha256 = validation_terminal_authority_sha256()
    canonical = tuple(_revalidate_ineligibility(item) for item in ineligibilities)
    digests = tuple(item.triggering_run_digest for item in canonical)
    if len(set(digests)) != len(digests):
        raise ValueError(
            f"write_phase9_reports: ineligibilities must not contain duplicate "
            f"triggering_run_digest values, got {digests!r}"
        )
    if tuple(sorted(digests)) != digests:
        raise ValueError(
            f"write_phase9_reports: ineligibilities must be sorted ascending by "
            f"triggering_run_digest, got {digests!r}"
        )
    scope_digest_by_key: dict[tuple[str, str], str] = {}
    for item in canonical:
        _require_canonical_strategy_name(item.run_key.strategy_name)
        if item.run_key.strategy_name != item.evidence.strategy_id:
            raise ValueError(
                f"write_phase9_reports: ineligibility {item.triggering_run_digest} carries "
                f"run_key.strategy_name {item.run_key.strategy_name!r}, which does not match its "
                f"own re-verified evidence.strategy_id {item.evidence.strategy_id!r}"
            )
        # Phase 9 P1-1 remediation: `evidence.strategy_id` alone is only
        # ever checked against `run_key.strategy_name` above -- both fields
        # come from the identical self-reported evidence record, so that
        # check alone never authenticates against anything external.
        # `evidence.symbol`/`evidence.timeframe` are authenticated here
        # against `enabled_strategy_configs` -- the exact enabled strategy
        # configuration this call's own orchestration (never the evidence's
        # own say-so) knows for `run_key.strategy_name`. Deliberately never
        # `source_strategy_configs` (whose own coverage is exactly
        # `candidates_by_strategy`, structurally excluding a disqualified
        # strategy) and never merely "some entry with a matching name" --
        # `enabled_strategy_configs` is orchestration's own complete,
        # terminal-status-independent enabled-strategy roster.
        authoritative_config = (
            enabled_strategy_configs.get(item.run_key.strategy_name)
            if enabled_strategy_configs is not None
            else None
        )
        if authoritative_config is None:
            raise ValueError(
                f"write_phase9_reports: ineligibility {item.triggering_run_digest} requires an "
                "authoritative enabled_strategy_configs entry for strategy "
                f"{item.run_key.strategy_name!r} -- never authenticated from the evidence's own "
                "say-so alone"
            )
        if item.evidence.symbol != authoritative_config.symbol:
            raise ValueError(
                f"write_phase9_reports: ineligibility {item.triggering_run_digest} carries "
                f"evidence.symbol {item.evidence.symbol!r}, which does not match strategy "
                f"{item.run_key.strategy_name!r}'s own authoritative enabled_strategy_configs "
                f"symbol {authoritative_config.symbol!r}"
            )
        # Phase 9 P1 remediation: `evidence.timeframe` is a full anchor-
        # qualified canonical text (`"{amount}{unit}:{anchor}"`, e.g.
        # `"15minute:session_open"`), and this module never re-derives the
        # anchor half itself -- doing so would require re-implementing
        # `Timeframe.from_config`'s own per-symbol `market_type` resolution
        # here, a second, divergence-prone copy of orchestration's own
        # authority. `enabled_strategy_timeframes` is instead the caller's
        # own exact, already-resolved value for this strategy, built the
        # identical way `ValidationRunner`'s sidecar verification builds it
        # -- an exact equality check, never a prefix/suffix-tolerant one, so
        # a wrong anchor, an empty suffix, or any other non-identical
        # canonical text is always rejected.
        authoritative_timeframe = (
            enabled_strategy_timeframes.get(item.run_key.strategy_name)
            if enabled_strategy_timeframes is not None
            else None
        )
        if authoritative_timeframe is None:
            raise ValueError(
                f"write_phase9_reports: ineligibility {item.triggering_run_digest} requires an "
                "authoritative enabled_strategy_timeframes entry for strategy "
                f"{item.run_key.strategy_name!r} -- never authenticated from the evidence's own "
                "say-so alone"
            )
        if item.evidence.timeframe != authoritative_timeframe:
            raise ValueError(
                f"write_phase9_reports: ineligibility {item.triggering_run_digest} carries "
                f"evidence.timeframe {item.evidence.timeframe!r}, which does not match strategy "
                f"{item.run_key.strategy_name!r}'s own authoritative enabled_strategy_timeframes "
                f"value {authoritative_timeframe!r}"
            )
        if item.run_key.fold_sha256 not in known_fold_shas:
            raise ValueError(
                f"write_phase9_reports: ineligibility {item.triggering_run_digest} references "
                f"fold_sha256 {item.run_key.fold_sha256!r}, which is not present in the supplied "
                "fold plan -- unexpected ineligibility"
            )
        if item.terminal_authority_sha256 != current_terminal_authority_sha256:
            raise ValueError(
                f"write_phase9_reports: ineligibility {item.triggering_run_digest} carries "
                f"terminal_authority_sha256 {item.terminal_authority_sha256!r}, which does not "
                f"match this runtime's own current validation_terminal_authority_sha256 "
                f"{current_terminal_authority_sha256!r} -- never accepted as an arbitrary or "
                "stale authority digest"
            )
        if item.run_key.validation_policy_sha256 != policy_sha256:
            raise ValueError(
                f"write_phase9_reports: ineligibility {item.triggering_run_digest} carries "
                f"validation_policy_sha256 {item.run_key.validation_policy_sha256!r}, which does "
                f"not match the supplied validation_config's own hash {policy_sha256!r} -- cached "
                "evidence from a different plan"
            )
        if item.run_key.dataset_manifest_sha256 != manifest_sha256:
            raise ValueError(
                f"write_phase9_reports: ineligibility {item.triggering_run_digest} carries "
                f"dataset_manifest_sha256 {item.run_key.dataset_manifest_sha256!r}, which does "
                f"not match the supplied dataset_manifest's own hash {manifest_sha256!r} -- "
                "cached evidence from a different plan"
            )
        if (
            submitted_run_keys_by_digest is None
            or item.triggering_run_digest not in submitted_run_keys_by_digest
        ):
            raise ValueError(
                f"write_phase9_reports: ineligibility {item.triggering_run_digest} requires the "
                "exact already-materialized ValidationRunKey this call's own orchestration "
                "submitted for it -- never accepted on the ineligibility record's own say-so alone"
            )
        submitted_run_key = submitted_run_keys_by_digest[item.triggering_run_digest]
        if submitted_run_key != item.run_key:
            raise ValueError(
                f"write_phase9_reports: ineligibility {item.triggering_run_digest} run_key does "
                "not match the exact submitted ValidationRunKey this call's own orchestration "
                "built for it -- runtime config/engine/provenance identity mismatch"
            )
        scope_key = (item.run_key.strategy_name, item.candidate_hash)
        scope_digest = validation_candidate_scope_digest(item.run_key)
        existing_scope_digest = scope_digest_by_key.get(scope_key)
        if existing_scope_digest is not None and existing_scope_digest != scope_digest:
            raise ValueError(
                f"write_phase9_reports: strategy/candidate scope {scope_key!r} carries two "
                "ineligibilities with disagreeing campaign scope digests "
                f"({existing_scope_digest!r} vs {scope_digest!r}) -- never treated as the "
                "identical disqualification scope"
            )
        scope_digest_by_key[scope_key] = scope_digest
    disqualified_scope_keys = {
        (item.run_key.strategy_name, item.candidate_hash) for item in canonical
    }
    for verdict in verdicts:
        if verdict.selected_candidate is None:
            continue
        verdict_scope_key = (verdict.strategy_name, verdict.selected_candidate.candidate_hash)
        if verdict_scope_key in disqualified_scope_keys:
            raise ValueError(
                f"write_phase9_reports: strategy {verdict.strategy_name!r} verdict selects "
                f"candidate {verdict.selected_candidate.candidate_hash}, which is permanently "
                "capital-safety disqualified -- a disqualified candidate can never be selected, "
                "ranked, or used as a fallback"
            )
    return canonical


def _canonical_selection_trace_entry(entry: object) -> StrategySelectionTrace:
    if not isinstance(entry, Mapping):
        raise ValueError(
            f"write_phase9_reports: selection_trace entries must be mappings, got {type(entry)!r}"
        )
    return StrategySelectionTrace.model_validate(dict(entry))


def _canonical_source_strategy(name: str, value: object) -> StrategyConfig:
    if type(value) is not StrategyConfig:
        raise ValueError(
            "write_phase9_reports: source strategy configurations must be exact "
            "StrategyConfig values"
        )
    canonical = StrategyConfig.model_validate(value.model_dump(mode="python"))
    if canonical.name != name:
        raise ValueError(
            f"write_phase9_reports: source_strategy_configs key {name!r} does not equal that "
            f"value's own StrategyConfig.name {canonical.name!r}"
        )
    return canonical


def _authenticate_selection_trace(
    *,
    trace: tuple[StrategySelectionTrace, ...],
    policy: ValidationConfig,
    folds: tuple[ValidationFold, ...],
    candidates_by_strategy: Mapping[str, tuple[ParameterCandidate, ...]],
    receipts: tuple[ValidationRunReceipt, ...],
    verdicts: tuple[StrategyValidationVerdict, ...],
    source_strategy_configs: Mapping[str, StrategyConfig] | None = None,
    holdout_seal_sha256: str | None = None,
) -> None:
    def _expected_inner_windows(
        outer_fold: ValidationFold,
    ) -> tuple[tuple[object, object, object], ...]:
        anchor = outer_fold.train_start
        first_boundary = _shift_months(anchor, policy.fold_months)
        if first_boundary >= outer_fold.train_end:
            return ()
        count = _months_between(first_boundary, outer_fold.train_end) // policy.fold_months
        if count < 1:
            return ()
        score_start = _shift_months(outer_fold.train_end, -(count * policy.fold_months))
        windows = []
        for _ in range(count):
            score_end = _shift_months(score_start, policy.fold_months)
            windows.append((anchor, score_start, score_end))
            score_start = score_end
        return tuple(windows)

    verdict_by_strategy = {verdict.strategy_name: verdict for verdict in verdicts}
    trace_by_strategy = {entry.strategy_name: entry for entry in trace}
    if len(trace_by_strategy) != len(trace):
        raise ValueError("write_phase9_reports: duplicate strategy in selection_trace")
    expected_strategies = set(verdict_by_strategy)
    if (
        set(candidates_by_strategy) != expected_strategies
        or set(trace_by_strategy) != expected_strategies
    ):
        raise ValueError(
            "write_phase9_reports: candidate catalog, verdicts, and selection_trace must carry "
            "the exact same strategy set"
        )
    expected_outer_indexes = tuple(fold.index for fold in folds if fold.kind == "outer_oos")
    required_costs = {str(value) for value in policy.required_cost_multipliers}
    diagnostic_costs = {str(value) for value in policy.diagnostic_cost_multipliers}
    protected_candidates_by_fold: dict[tuple[str, str, int], set[str]] = {}
    for receipt in receipts:
        if receipt.run_key.run_stage not in ("outer_oos", "final_holdout"):
            continue
        fold_index = next(
            fold.index
            for fold in folds
            if _fold_identity_sha256(fold) == receipt.run_key.fold_sha256
        )
        protected_candidates_by_fold.setdefault(
            (receipt.run_key.strategy_name, receipt.run_key.run_stage, fold_index), set()
        ).add(receipt.run_key.candidate_hash)
    fold_index_by_sha = {_fold_identity_sha256(fold): fold.index for fold in folds}
    actual_inner_slots = {
        receipt.run_key.digest: (
            receipt.run_key.strategy_name,
            fold_index_by_sha[receipt.run_key.fold_sha256],
            receipt.run_key.candidate_hash,
            receipt.run_key.replay_start,
            receipt.run_key.score_start,
            receipt.run_key.score_end,
        )
        for receipt in receipts
        if receipt.run_key.run_stage == "inner_validation"
    }
    traced_inner_slots: dict[str, tuple[str, int, str]] = {}
    seal_hashes: set[str] = set()
    for strategy_name in sorted(expected_strategies):
        entry = trace_by_strategy[strategy_name]
        verdict = verdict_by_strategy[strategy_name]
        catalog_by_hash = {
            candidate.candidate_hash: candidate
            for candidate in candidates_by_strategy[strategy_name]
        }
        source_strategy = (
            source_strategy_configs[strategy_name] if source_strategy_configs is not None else None
        )
        mandatory_hashes = (
            {
                candidate.candidate_hash
                for candidate in build_one_factor_candidates(source_strategy, policy)
            }
            if source_strategy is not None
            else None
        )
        if tuple(fold.fold_index for fold in entry.outer_folds) != expected_outer_indexes:
            raise ValueError(
                f"write_phase9_reports: strategy {strategy_name!r} selection_trace does not "
                "cover the exact outer fold plan"
            )
        traced_catalog_hashes: set[str] = set()
        for fold_trace in entry.outer_folds:
            traced_hashes = {candidate.candidate_hash for candidate in fold_trace.candidates}
            traced_catalog_hashes.update(traced_hashes)
            if not traced_hashes <= set(catalog_by_hash):
                raise ValueError(
                    f"write_phase9_reports: strategy {strategy_name!r} selection_trace contains "
                    "a candidate outside its authenticated catalog"
                )
            if source_strategy is not None and mandatory_hashes is not None:
                candidate_trace_by_hash = {
                    candidate.candidate_hash: candidate for candidate in fold_trace.candidates
                }
                if not mandatory_hashes <= traced_hashes:
                    raise ValueError(
                        f"write_phase9_reports: strategy {strategy_name!r} fold "
                        f"{fold_trace.fold_index} omits a mandatory one-factor candidate"
                    )
                mandatory_evidence = {
                    candidate_hash: InnerValidationEvidence(
                        candidate=catalog_by_hash[candidate_hash],
                        net_profit=candidate_trace_by_hash[candidate_hash].net_profit,
                        profit_factor=candidate_trace_by_hash[candidate_hash].profit_factor,
                        max_drawdown_pct=(candidate_trace_by_hash[candidate_hash].max_drawdown_pct),
                        round_trip_count=(candidate_trace_by_hash[candidate_hash].round_trip_count),
                        distance_to_baseline=(
                            candidate_trace_by_hash[candidate_hash].distance_to_baseline
                        ),
                    )
                    for candidate_hash in mandatory_hashes
                }
                interaction_hashes = {
                    candidate.candidate_hash
                    for candidate in select_interaction_candidates(
                        source_strategy, policy, mandatory_evidence
                    )
                }
                if traced_hashes != mandatory_hashes | interaction_hashes:
                    raise ValueError(
                        f"write_phase9_reports: strategy {strategy_name!r} fold "
                        f"{fold_trace.fold_index} candidate pool does not equal the exact "
                        "mandatory one-factor plus metric-derived interaction set"
                    )
            for candidate in fold_trace.candidates:
                if (
                    candidate.parameter_values
                    != catalog_by_hash[candidate.candidate_hash].parameter_values
                ):
                    raise ValueError(
                        f"write_phase9_reports: strategy {strategy_name!r} trace parameter "
                        "values do not match its authenticated candidate catalog"
                    )
                if source_strategy is not None:
                    tunable_fields = _tunable_fields_for(source_strategy.strategy_type)
                    baseline = _baseline_field_values(source_strategy, tunable_fields)
                    expected_distance = grid_step_distance(
                        source_strategy.strategy_type,
                        policy,
                        baseline,
                        dict(candidate.parameter_values),
                    )
                    if candidate.distance_to_baseline != expected_distance:
                        raise ValueError(
                            f"write_phase9_reports: strategy {strategy_name!r} candidate "
                            "distance does not match its authenticated source configuration"
                        )
            slot_hashes = protected_candidates_by_fold.get(
                (strategy_name, "outer_oos", fold_trace.fold_index)
            )
            if slot_hashes != {fold_trace.selected_candidate_hash}:
                raise ValueError(
                    f"write_phase9_reports: strategy {strategy_name!r} outer-OOS receipt does "
                    "not match its authenticated fold winner"
                )
            outer_fold = next(fold for fold in folds if fold.index == fold_trace.fold_index)
            expected_windows = set(_expected_inner_windows(outer_fold))
            for candidate in fold_trace.candidates:
                candidate_windows: set[tuple[object, object, object]] = set()
                for digest in candidate.inner_run_key_digests:
                    if digest in traced_inner_slots:
                        raise ValueError(
                            "write_phase9_reports: duplicate inner-validation digest in "
                            "selection_trace"
                        )
                    actual_slot = actual_inner_slots.get(digest)
                    if actual_slot is None:
                        raise ValueError(
                            "write_phase9_reports: selection_trace references an unknown "
                            "inner-validation receipt"
                        )
                    candidate_windows.add(actual_slot[3:])
                    traced_inner_slots[digest] = (
                        strategy_name,
                        fold_trace.fold_index,
                        candidate.candidate_hash,
                        *actual_slot[3:],
                    )
                if candidate_windows != expected_windows:
                    raise ValueError(
                        "write_phase9_reports: inner-validation receipt windows do not match "
                        "the exact policy-derived nested fold plan"
                    )
        if traced_catalog_hashes != set(catalog_by_hash):
            raise ValueError(
                f"write_phase9_reports: strategy {strategy_name!r} candidate catalog must "
                "exactly equal the union of evaluated trace candidates"
            )
        verdict_candidate_hash = (
            verdict.selected_candidate.candidate_hash
            if verdict.selected_candidate is not None
            else None
        )
        if (
            verdict_candidate_hash is not None
            and entry.selected_finalist_candidate_hash != verdict_candidate_hash
        ):
            raise ValueError(
                f"write_phase9_reports: strategy {strategy_name!r} trace finalist does not "
                "match its verdict"
            )
        if (
            set(entry.required_aggregates["outer_oos"]) != required_costs
            or set(entry.required_aggregates["holdout"]) != required_costs
        ):
            raise ValueError("write_phase9_reports: required aggregate multipliers mismatch policy")
        if (
            set(entry.diagnostic_aggregates["outer_oos"]) != diagnostic_costs
            or set(entry.diagnostic_aggregates["holdout"]) != diagnostic_costs
        ):
            raise ValueError(
                "write_phase9_reports: diagnostic aggregate multipliers mismatch policy"
            )
        if (
            entry.verdict.classification != verdict.classification
            or entry.verdict.reasons != verdict.reasons
        ):
            raise ValueError(
                f"write_phase9_reports: strategy {strategy_name!r} trace verdict mismatch"
            )
        seal_hashes.add(entry.holdout_seal_sha256)
    if expected_strategies:
        # Task 8: when every configured strategy has become candidate-wide
        # capital-safety terminal (or, pre-existing, no strategy is
        # configured at all), `expected_strategies` -- and therefore `trace`
        # -- is legitimately empty; `seal_hashes` is then empty too, which
        # must never be treated as "every trace disagrees on its own seal".
        if len(seal_hashes) != 1:
            raise ValueError(
                "write_phase9_reports: every strategy trace must bind one identical seal"
            )
        if (
            holdout_seal_sha256 is None
            or len(holdout_seal_sha256) != 64
            or any(c not in "0123456789abcdef" for c in holdout_seal_sha256)
        ):
            raise ValueError(
                "write_phase9_reports: holdout_seal_sha256 is required and must be a canonical "
                "SHA-256 whenever selection_trace is present"
            )
        if seal_hashes != {holdout_seal_sha256}:
            raise ValueError(
                "write_phase9_reports: every strategy trace's own holdout_seal_sha256 must "
                f"exactly equal the authoritative holdout_seal_sha256 {holdout_seal_sha256!r}, "
                f"got {sorted(seal_hashes)!r}"
            )
    if traced_inner_slots != actual_inner_slots:
        raise ValueError(
            "write_phase9_reports: authenticated selection_trace inner-validation slots do not "
            "exactly match the supplied inner-validation receipts"
        )


def _artifact_metrics(
    verified: VerifiedBacktestArtifacts,
) -> tuple[Decimal, int, Decimal | None, Decimal | None]:
    net_profit = _quantize_metric_decimal(verified.metrics.trades.net_profit)
    round_trips = verified.metrics.trades.trade_count
    profit_factor_value = verified.metrics.trades.profit_factor.value
    drawdown_value = verified.metrics.equity.max_drawdown.percent.value
    return (
        net_profit,
        round_trips,
        (
            _quantize_metric_decimal(profit_factor_value, strictly_positive=True)
            if profit_factor_value is not None
            else None
        ),
        (_quantize_metric_decimal(drawdown_value * 100) if drawdown_value is not None else None),
    )


def _aggregate_verified_metrics(
    values: tuple[VerifiedBacktestArtifacts, ...],
) -> CostAggregateTrace:
    if not values:
        raise ValueError("write_phase9_reports: cannot aggregate an empty artifact slot")
    metrics = tuple(_artifact_metrics(value) for value in values)
    profit_factors = tuple(value[2] for value in metrics)
    drawdowns = tuple(value[3] for value in metrics)
    return CostAggregateTrace(
        net_profit=sum((value[0] for value in metrics), Decimal(0)),
        round_trip_count=sum(value[1] for value in metrics),
        profit_factor=(
            min(value for value in profit_factors if value is not None)
            if all(value is not None for value in profit_factors)
            else None
        ),
        max_drawdown_pct=(
            max(value for value in drawdowns if value is not None)
            if all(value is not None for value in drawdowns)
            else None
        ),
    )


def _load_request_provenance(runtime_config_dir: Path) -> BacktestRunProvenance:
    try:
        return BacktestRunProvenance(
            settings=load_settings(runtime_config_dir),
            risk_config=load_risk_config(runtime_config_dir),
            strategy_configs=tuple(
                sorted(load_strategy_configs(runtime_config_dir), key=lambda value: value.name)
            ),
        )
    except (OSError, ValueError, yaml.YAMLError) as exc:
        raise ValueError(
            "write_phase9_reports: could not reconstruct a receipt request's runtime provenance: "
            f"{exc}"
        ) from exc


def _snapshot_closed_run_dir(run_dir: Path, destination_root: Path) -> Path:
    """Snapshots one complete closed run directory's exact bytes into
    `destination_root` in a single pass (Phase 9 Packet B remediation:
    eliminate TOCTOU double reads). `run_dir` lives beneath the shared
    `runs-store` -- a location this call never has exclusive ownership of --
    so every one of its files is read here exactly once, verified against
    `manifest.json`'s own recorded `content_sha256` at the exact moment of
    that read, and copied into the containment-checked, immutable
    `destination_root`. Every later manifest/result/run_id/config/data/
    provenance/metrics/control check performed by `_authenticate_artifact_
    evidence` (or by a frozen-holdout materialization caller) reads
    *only* this snapshot, never `run_dir` again -- so two reads of the
    identical logical run can never observe two different sets of bytes
    (the classic verify-then-reread TOCTOU defect this module's own
    `_authenticate_receipts`/dataset-snapshot code already closes for every
    other input surface)."""
    checked_run_dir = _checked_root(run_dir)
    manifest_path, _relative = _checked_file(checked_run_dir, checked_run_dir / "manifest.json")
    manifest_bytes = manifest_path.read_bytes()
    try:
        manifest_payload = json.loads(manifest_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ArtifactIntegrityError(f"manifest.json: invalid JSON: {exc}") from exc
    if not isinstance(manifest_payload, dict) or not isinstance(
        manifest_payload.get("files"), list
    ):
        raise ArtifactIntegrityError("manifest.json must be a JSON object with a files array")

    destination_root.mkdir(parents=True, exist_ok=True)
    destination_manifest = destination_root / "manifest.json"
    destination_manifest.write_bytes(manifest_bytes)
    if destination_manifest.read_bytes() != manifest_bytes:
        raise ArtifactIntegrityError("manifest.json snapshot bytes drifted immediately after write")

    for entry in manifest_payload["files"]:
        if (
            not isinstance(entry, dict)
            or type(entry.get("name")) is not str
            or type(entry.get("sha256")) is not str
        ):
            raise ArtifactIntegrityError(f"manifest.json malformed file entry: {entry!r}")
        name, expected_sha256 = entry["name"], entry["sha256"]
        if Path(name).name != name:
            raise ArtifactIntegrityError(f"manifest.json malformed file entry: {entry!r}")
        checked_source, _relative = _checked_file(checked_run_dir, checked_run_dir / name)
        data = checked_source.read_bytes()
        if hashlib.sha256(data).hexdigest() != expected_sha256:
            raise ArtifactIntegrityError(
                f"{name}: checksum drift between manifest and source read during snapshot"
            )
        destination = destination_root / name
        destination.write_bytes(data)
        if destination.read_bytes() != data:
            raise ArtifactIntegrityError(
                f"{name}: snapshot copy bytes disagree immediately after write"
            )
    return _checked_root(destination_root)


def _load_request_config(config_path: Path) -> BacktestConfig:
    try:
        payload = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        return BacktestConfig.model_validate(payload)
    except (OSError, ValueError, yaml.YAMLError) as exc:
        raise ValueError(
            "write_phase9_reports: could not reconstruct a receipt request's backtest config: "
            f"{exc}"
        ) from exc


def _authenticate_artifact_evidence(
    *,
    output_dir: Path,
    requests_by_digest: Mapping[str, ValidationRunRequest] | None,
    policy: ValidationConfig,
    candidates_by_strategy: Mapping[str, tuple[ParameterCandidate, ...]],
    receipts: tuple[ValidationRunReceipt, ...],
    trace: tuple[StrategySelectionTrace, ...],
    verdicts: tuple[StrategyValidationVerdict, ...],
    source_strategy_configs: Mapping[str, StrategyConfig] | None,
) -> None:
    """Reconstruct every trace aggregate and verdict from closed artifacts.

    Receipts and typed trace values describe *where* evidence should be, but
    neither is itself an authority for profitability, drawdown, trade count,
    controls, or ranking.  This boundary reopens every fixed receipt path,
    checks its manifest/result hash, transitively binds the artifact run id to
    the exact planned request inputs, then recomputes all selection and
    protected aggregates.  No report bytes are constructed or published until
    these independently derived values exactly match the submitted trace and
    verdict.
    """
    if requests_by_digest is None:
        raise ValueError(
            "write_phase9_reports: exact ValidationRunRequest evidence is required for every "
            "receipt"
        )
    if source_strategy_configs is None:
        raise ValueError(
            "write_phase9_reports: authenticated source strategy configurations are required"
        )
    receipt_by_digest = {receipt.run_key.digest: receipt for receipt in receipts}
    if set(requests_by_digest) != set(receipt_by_digest):
        raise ValueError(
            "write_phase9_reports: request coverage must exactly equal receipt digest coverage"
        )

    try:
        runs_store = _checked_root(output_dir / "runs-store")
    except (DatasetIntegrityError, OSError) as exc:
        raise ValueError(f"write_phase9_reports: unsafe or missing runs-store: {exc}") from exc

    verified_by_digest: dict[str, VerifiedBacktestArtifacts] = {}
    for digest in sorted(receipt_by_digest):
        receipt = receipt_by_digest[digest]
        request = requests_by_digest[digest]
        try:
            canonical_request = ValidationRunRequest.model_validate(
                {
                    "run_key": request.run_key.model_dump(mode="json"),
                    "config_path": request.config_path,
                    "data_paths": request.data_paths,
                    "runtime_config_dir": request.runtime_config_dir,
                    "score_start": request.score_start,
                    "score_end": request.score_end,
                }
            )
        except (AttributeError, TypeError, ValueError) as exc:
            raise ValueError(
                f"write_phase9_reports: invalid exact request for receipt {digest}: {exc}"
            ) from exc
        if canonical_request.run_key != receipt.run_key:
            raise ValueError(f"write_phase9_reports: request/run-key mismatch for receipt {digest}")
        try:
            run_dir = _checked_root(runs_store / receipt.run_dir)
            with tempfile.TemporaryDirectory(prefix="phase9-run-snapshot-") as run_snapshot_name:
                run_snapshot_root = _snapshot_closed_run_dir(
                    run_dir, Path(run_snapshot_name) / "run"
                )
                manifest_bytes = (run_snapshot_root / "manifest.json").read_bytes()
                if hashlib.sha256(manifest_bytes).hexdigest() != receipt.result_hash:
                    raise ValueError(
                        f"write_phase9_reports: receipt {digest} result_hash does not match "
                        "manifest"
                    )
                verified = read_verified_backtest_artifacts(run_snapshot_root)
        except (ArtifactIntegrityError, DatasetIntegrityError, OSError) as exc:
            raise ValueError(
                f"write_phase9_reports: receipt {digest} artifacts failed verification: {exc}"
            ) from exc
        with tempfile.TemporaryDirectory(prefix="phase9-report-input-snapshot-") as temp_name:
            snapshot_root = Path(temp_name)
            snapshot_config = snapshot_root / "config" / canonical_request.config_path.name
            try:
                _copy_exact_bytes(
                    canonical_request.config_path,
                    snapshot_config,
                    "validation report config_path",
                )
                snapshot_data = _snapshot_data_paths(
                    canonical_request.data_paths, snapshot_root / "data"
                )
                snapshot_runtime = _snapshot_runtime_config_dir(
                    canonical_request.runtime_config_dir, snapshot_root / "runtime"
                )
            except RunBacktestInputError as exc:
                raise ValueError(
                    f"write_phase9_reports: could not snapshot request {digest}: {exc}"
                ) from exc
            if (
                hash_config_file(snapshot_config) != canonical_request.run_key.config_sha256
                or hash_materialized_data(snapshot_data) != canonical_request.run_key.data_sha256
                or hash_runtime_config_dir(snapshot_runtime)
                != canonical_request.run_key.runtime_config_sha256
            ):
                raise ValueError(
                    f"write_phase9_reports: snapshotted request inputs drifted for {digest}"
                )
            expected_run_id = build_run_id(
                config=_load_request_config(snapshot_config),
                data_paths=snapshot_data,
                provenance=_load_request_provenance(snapshot_runtime),
                score_start=canonical_request.score_start,
                score_end=canonical_request.score_end,
            )
        if verified.run_id != expected_run_id:
            raise ValueError(
                f"write_phase9_reports: receipt {digest} artifacts do not match planned inputs"
            )
        verified_by_digest[digest] = verified

    trace_by_strategy = {entry.strategy_name: entry for entry in trace}
    verdict_by_strategy = {entry.strategy_name: entry for entry in verdicts}
    receipt_groups: dict[tuple[str, str, int], list[VerifiedBacktestArtifacts]] = {}
    for digest, receipt in receipt_by_digest.items():
        key = receipt.run_key
        receipt_groups.setdefault(
            (key.strategy_name, key.run_stage, key.cost_multiplier), []
        ).append(verified_by_digest[digest])

    for strategy_name in sorted(trace_by_strategy):
        entry = trace_by_strategy[strategy_name]
        catalog_by_hash = {
            candidate.candidate_hash: candidate
            for candidate in candidates_by_strategy[strategy_name]
        }
        strategy_type = next(iter(catalog_by_hash.values())).strategy_type
        source_strategy = source_strategy_configs[strategy_name]
        fixed_parameter_fields = tuple(
            field
            for field in type(source_strategy.parameters).model_fields
            if field not in _tunable_fields_for(strategy_type)
        )
        for digest, receipt in receipt_by_digest.items():
            if receipt.run_key.strategy_name != strategy_name:
                continue
            provenance_strategies = verified_by_digest[digest].provenance.strategy_configs
            if len(provenance_strategies) != 1:
                raise ValueError(
                    f"write_phase9_reports: receipt {digest} artifacts carry provenance with "
                    f"{len(provenance_strategies)} strategy configurations -- exactly one is "
                    "required"
                )
            matches = tuple(
                config for config in provenance_strategies if config.name == strategy_name
            )
            if len(matches) != 1:
                raise ValueError(
                    f"write_phase9_reports: artifacts for {strategy_name!r} do not carry one "
                    "matching strategy provenance"
                )
            artifact_config = matches[0]
            # `enabled` is deliberately excluded from this fixed-field
            # binding: `optimizer.materialize_candidate_runtime_config`
            # always writes each candidate's own isolated runtime config
            # with `enabled: true` (its own docstring), regardless of the
            # source strategy's own committed `enabled: false` -- a real,
            # intentional divergence (the backtest engine only replays an
            # enabled strategy instance), never evidence of a wrong
            # artifact. name/symbol/strategy_type/timeframe are this
            # strategy's own genuine, never-candidate-varied identity.
            if (
                artifact_config.name != source_strategy.name
                or artifact_config.symbol != source_strategy.symbol
                or artifact_config.strategy_type != source_strategy.strategy_type
                or artifact_config.timeframe != source_strategy.timeframe
            ):
                raise ValueError(
                    f"write_phase9_reports: artifact provenance for receipt {digest} disagrees "
                    f"with strategy {strategy_name!r}'s authenticated source configuration's "
                    "fixed fields (name/symbol/strategy_type/timeframe)"
                )
            for field_name in fixed_parameter_fields:
                if getattr(artifact_config.parameters, field_name, None) != getattr(
                    source_strategy.parameters, field_name
                ):
                    raise ValueError(
                        f"write_phase9_reports: artifact provenance for receipt {digest} "
                        f"disagrees with strategy {strategy_name!r}'s authenticated source "
                        f"configuration's fixed parameter {field_name!r}"
                    )
            candidate = catalog_by_hash[receipt.run_key.candidate_hash]
            parameters = artifact_config.parameters
            if any(
                not hasattr(parameters, name) or str(getattr(parameters, name)) != value
                for name, value in candidate.parameter_values
            ):
                raise ValueError(
                    f"write_phase9_reports: artifact provenance for receipt {digest} does not "
                    "match its candidate parameters"
                )

        neighborhood_by_fold: dict[int, bool] = {}
        for fold_entry in entry.outer_folds:
            recomputed_candidates: dict[str, CostAggregateTrace] = {}
            for candidate_entry in fold_entry.candidates:
                values = tuple(
                    verified_by_digest[digest] for digest in candidate_entry.inner_run_key_digests
                )
                recomputed = _aggregate_verified_metrics(values)
                recomputed_candidates[candidate_entry.candidate_hash] = recomputed
                if (
                    candidate_entry.net_profit != recomputed.net_profit
                    or candidate_entry.round_trip_count != recomputed.round_trip_count
                    or candidate_entry.profit_factor != recomputed.profit_factor
                    or candidate_entry.max_drawdown_pct != recomputed.max_drawdown_pct
                ):
                    raise ValueError(
                        "write_phase9_reports: selection candidate metrics disagree with "
                        f"authenticated artifacts for {candidate_entry.candidate_hash}"
                    )
            selected = catalog_by_hash[fold_entry.selected_candidate_hash]
            neighborhood = any(
                metrics.net_profit > 0
                and candidate_hash != selected.candidate_hash
                and is_adjacent_grid_neighbor(
                    strategy_type,
                    policy,
                    dict(selected.parameter_values),
                    dict(catalog_by_hash[candidate_hash].parameter_values),
                )
                for candidate_hash, metrics in recomputed_candidates.items()
            )
            if fold_entry.has_profitable_neighborhood != neighborhood:
                raise ValueError(
                    f"write_phase9_reports: fold {fold_entry.fold_index} profitable-neighborhood "
                    "claim disagrees with authenticated candidate evidence"
                )
            neighborhood_by_fold[fold_entry.fold_index] = neighborhood

        recomputed_aggregates: dict[str, dict[str, CostAggregateTrace]] = {
            "outer_oos": {},
            "holdout": {},
        }
        for label, run_stage in (("outer_oos", "outer_oos"), ("holdout", "final_holdout")):
            for multiplier in tuple(policy.required_cost_multipliers) + tuple(
                policy.diagnostic_cost_multipliers
            ):
                recomputed_aggregates[label][str(multiplier)] = _aggregate_verified_metrics(
                    tuple(receipt_groups[(strategy_name, run_stage, multiplier)])
                )
        for label, configured in (
            ("required_aggregates", entry.required_aggregates),
            ("diagnostic_aggregates", entry.diagnostic_aggregates),
        ):
            for stage, by_multiplier in configured.items():
                for multiplier, aggregate in by_multiplier.items():
                    if aggregate != recomputed_aggregates[stage][multiplier]:
                        raise ValueError(
                            f"write_phase9_reports: {label} {stage}/{multiplier} disagrees "
                            "with authenticated artifacts"
                        )

        required = tuple(policy.required_cost_multipliers)
        has_control_activation = any(
            verified_by_digest[digest].metrics.control_activations
            for digest, receipt in receipt_by_digest.items()
            if receipt.run_key.strategy_name == strategy_name
            and receipt.run_key.run_stage in ("outer_oos", "final_holdout")
            and receipt.run_key.cost_multiplier in required
        )
        outer = recomputed_aggregates["outer_oos"]
        holdout = recomputed_aggregates["holdout"]
        one = "1"
        two = "2" if 2 in required else one
        finalist = catalog_by_hash[entry.selected_finalist_candidate_hash]
        evidence = StrategyValidationEvidence(
            strategy_name=strategy_name,
            strategy_type=finalist.strategy_type,
            selected_candidate=finalist,
            has_sufficient_history=True,
            has_profitable_neighborhood=neighborhood_by_fold[entry.frozen_fold_index],
            has_hidden_control_activation=bool(has_control_activation),
            minimum_oos_round_trips=policy.minimum_oos_round_trips,
            minimum_profit_factor=policy.minimum_oos_profit_factor,
            maximum_drawdown_pct=policy.maximum_drawdown_pct,
            required_cost_multipliers=required,
            outer_oos_round_trip_count=outer[one].round_trip_count,
            outer_oos_net_profit_1x=outer[one].net_profit,
            outer_oos_net_profit_2x=outer[two].net_profit,
            outer_oos_profit_factor_1x=outer[one].profit_factor,
            outer_oos_profit_factor_2x=outer[two].profit_factor,
            outer_oos_max_drawdown_pct=outer[one].max_drawdown_pct,
            holdout_round_trip_count=holdout[one].round_trip_count,
            holdout_net_profit_1x=holdout[one].net_profit,
            holdout_net_profit_2x=holdout[two].net_profit,
            holdout_profit_factor_1x=holdout[one].profit_factor,
            holdout_profit_factor_2x=holdout[two].profit_factor,
            holdout_max_drawdown_pct=holdout[one].max_drawdown_pct,
        )
        recomputed_verdict = classify_strategy(evidence)
        if recomputed_verdict != verdict_by_strategy[strategy_name]:
            raise ValueError(
                f"write_phase9_reports: verdict for {strategy_name!r} disagrees with "
                "authenticated artifact evidence"
            )


def _checked_output_dir(output_dir: Path) -> Path:
    if type(output_dir) not in _CONCRETE_PATH_TYPES:
        raise ValueError(
            f"write_phase9_reports: output_dir must be a concrete Path, got {output_dir!r}"
        )
    output_dir.mkdir(parents=True, exist_ok=True)
    return output_dir


def write_phase9_reports(
    output_dir: Path,
    *,
    validation_config: ValidationConfig,
    dataset_manifest: DatasetManifest,
    folds: tuple[ValidationFold, ...],
    candidates_by_strategy: Mapping[str, tuple[ParameterCandidate, ...]],
    receipts: tuple[ValidationRunReceipt, ...],
    verdicts: tuple[StrategyValidationVerdict, ...],
    selection_trace: tuple[Mapping[str, object], ...] = (),
    requests_by_digest: Mapping[str, ValidationRunRequest] | None = None,
    source_strategy_configs: Mapping[str, StrategyConfig] | None = None,
    holdout_seal_sha256: str | None = None,
    ineligibilities: tuple[ValidationCandidateIneligibility, ...] = (),
    submitted_run_keys_by_digest: Mapping[str, ValidationRunKey] | None = None,
    enabled_strategy_configs: Mapping[str, StrategyConfig] | None = None,
    enabled_strategy_timeframes: Mapping[str, str] | None = None,
) -> tuple[Path, ...]:
    """Writes the canonical, atomic, sorted-by-stable-identity Phase 9
    evidence set into `output_dir` and returns the exact sorted tuple of
    paths written. Every input is revalidated through ordinary model
    construction before it is ever serialized.

    Every one of `receipts` is bottom-up reconstructed and authenticated
    against `validation_config`/`dataset_manifest`/`folds`/
    `candidates_by_strategy`/`verdicts` (`_authenticate_receipts`) *before*
    this call ever creates `output_dir` or writes a single report file
    (Phase 9 Packet B remediation: canonical report authentication) -- a
    refusal here leaves no partial report output behind. `selection_trace`
    (Phase 9 Packet B remediation: durable selection-trace evidence) is
    written verbatim, canonically sorted by its own `strategy_name`, to
    `selection_trace.jsonl`. Whenever `selection_trace` is non-empty,
    `holdout_seal_sha256` is required and every trace entry's own
    `holdout_seal_sha256` must exactly equal it -- this is the caller's
    already-registry-sealed final-holdout identity (`scripts/run_validation.
    py`'s own `seal_sha256`, verified there by read-back against the
    immutable on-disk seal registry), never merely checked for internal
    agreement across strategies, so a wrong or forged seal value that
    happens to be repeated consistently across every trace entry can never
    slip through undetected.

    `ineligibilities` (Task 8: candidate-wide capital-safety terminal
    disqualification) is authenticated (`_authenticate_ineligibilities`) and
    written verbatim, canonically sorted by `triggering_run_digest`, to
    `capital_safety_ineligible.jsonl`, and surfaced in
    `phase9_verification_summary.json`. Every ineligibility's own scope is
    authenticated against the exact strategy/candidate scope it disqualifies
    (`(strategy_name, candidate_hash)`, never `candidate_hash` alone -- Phase
    9 P1-1 remediation), the supplied fold plan, this runtime's own current
    `validation_terminal_authority_sha256`, its own evidence's
    `strategy_id`/`symbol` against `enabled_strategy_configs` and its own
    evidence's `timeframe` against `enabled_strategy_timeframes` (both
    orchestration's own complete, terminal-status-independent enabled-
    strategy roster -- deliberately never `source_strategy_configs`, whose
    own coverage is exactly `candidates_by_strategy` and therefore
    structurally excludes a disqualified strategy; required whenever
    `ineligibilities` is non-empty -- Phase 9 P1-1/P1 remediation: never
    authenticated from the evidence's own self-reported say-so alone).
    `enabled_strategy_timeframes` must carry the exact full anchor-qualified
    canonical timeframe text for every strategy in `enabled_strategy_configs`
    -- an exact equality check, never a prefix match, so a wrong anchor or
    empty suffix is always rejected. And -- via `submitted_run_keys_by_digest`
    (required whenever `ineligibilities` is non-empty) -- the exact `ValidationRunKey`
    this call's own orchestration already built and submitted for it. A
    disqualified candidate never contributes a performance metric, is never
    ranked or selected, and can never satisfy or reach Gate A eligibility:
    it is structurally absent from `candidates_by_strategy`/`receipts`/
    `verdicts` (the caller's own responsibility -- this call only
    authenticates that no verdict's own `selected_candidate` resurrects a
    disqualified strategy/candidate scope), and its own classification is
    never one of `StrategyTechnicalClassification`'s members."""
    if type(output_dir) not in _CONCRETE_PATH_TYPES:
        raise ValueError(
            f"write_phase9_reports: output_dir must be a concrete Path, got {output_dir!r}"
        )
    canonical_policy = _revalidate_validation_config(validation_config)
    canonical_manifest = _revalidate_dataset_manifest(dataset_manifest)
    canonical_folds = tuple(
        ValidationFold.model_validate(_exact_model_fields(f, ValidationFold)) for f in folds
    )
    if tuple(sorted(canonical_folds, key=lambda f: f.index)) != canonical_folds:
        raise ValueError("write_phase9_reports: folds must already be sorted by index")
    if len({fold.index for fold in canonical_folds}) != len(canonical_folds):
        raise ValueError("write_phase9_reports: fold indexes must be unique")

    canonical_candidates_by_strategy: dict[str, tuple[ParameterCandidate, ...]] = {}
    for strategy_name in sorted(candidates_by_strategy):
        candidates = candidates_by_strategy[strategy_name]
        canonical_candidates = tuple(
            ParameterCandidate.model_validate(_exact_model_fields(c, ParameterCandidate))
            for c in candidates
        )
        canonical_candidates_by_strategy[strategy_name] = tuple(
            sorted(canonical_candidates, key=lambda c: c.candidate_hash)
        )
        if len({candidate.candidate_hash for candidate in canonical_candidates}) != len(
            canonical_candidates
        ):
            raise ValueError(
                f"write_phase9_reports: strategy {strategy_name!r} candidate hashes must be unique"
            )

    canonical_receipts = tuple(
        ValidationRunReceipt.model_validate(_exact_model_fields(r, ValidationRunReceipt))
        for r in receipts
    )
    canonical_verdicts = tuple(
        StrategyValidationVerdict.model_validate(_exact_model_fields(v, StrategyValidationVerdict))
        for v in verdicts
    )
    if len({verdict.strategy_name for verdict in canonical_verdicts}) != len(canonical_verdicts):
        raise ValueError("write_phase9_reports: verdict strategy names must be unique")
    for strategy_name in canonical_candidates_by_strategy:
        _require_canonical_strategy_name(strategy_name)
    for verdict in canonical_verdicts:
        _require_canonical_strategy_name(verdict.strategy_name)
    for receipt in canonical_receipts:
        _require_canonical_strategy_name(receipt.run_key.strategy_name)
    canonical_trace = tuple(
        sorted(
            (_canonical_selection_trace_entry(entry) for entry in selection_trace),
            key=lambda entry: entry.strategy_name,
        )
    )
    canonical_source_strategies = (
        {
            name: _canonical_source_strategy(name, config)
            for name, config in source_strategy_configs.items()
        }
        if source_strategy_configs is not None
        else None
    )
    canonical_enabled_strategies = (
        {
            name: _canonical_source_strategy(name, config)
            for name, config in enabled_strategy_configs.items()
        }
        if enabled_strategy_configs is not None
        else None
    )
    if canonical_source_strategies is not None and set(canonical_source_strategies) != set(
        canonical_candidates_by_strategy
    ):
        raise ValueError(
            "write_phase9_reports: source strategy configurations must exactly cover report "
            "strategies"
        )
    canonical_enabled_timeframes = (
        {
            _require_canonical_strategy_name(name): _require_canonical_timeframe_text(
                name, timeframe
            )
            for name, timeframe in enabled_strategy_timeframes.items()
        }
        if enabled_strategy_timeframes is not None
        else None
    )
    if canonical_enabled_strategies is not None and (
        canonical_enabled_timeframes is None
        or set(canonical_enabled_timeframes) != set(canonical_enabled_strategies)
    ):
        raise ValueError(
            "write_phase9_reports: enabled_strategy_timeframes must be supplied and exactly "
            "cover enabled_strategy_configs' own strategy set whenever enabled_strategy_configs "
            "is supplied"
        )

    _authenticate_receipts(
        receipts=canonical_receipts,
        canonical_policy=canonical_policy,
        canonical_manifest=canonical_manifest,
        canonical_folds=canonical_folds,
        candidates_by_strategy=canonical_candidates_by_strategy,
        verdicts=canonical_verdicts,
        finalist_hash_by_strategy=(
            {
                entry.strategy_name: entry.selected_finalist_candidate_hash
                for entry in canonical_trace
            }
            or {
                verdict.strategy_name: verdict.selected_candidate.candidate_hash
                for verdict in canonical_verdicts
                if verdict.selected_candidate is not None
            }
        ),
    )
    _authenticate_selection_trace(
        trace=canonical_trace,
        policy=canonical_policy,
        folds=canonical_folds,
        candidates_by_strategy=canonical_candidates_by_strategy,
        receipts=canonical_receipts,
        verdicts=canonical_verdicts,
        source_strategy_configs=canonical_source_strategies,
        holdout_seal_sha256=holdout_seal_sha256,
    )
    canonical_ineligibilities = _authenticate_ineligibilities(
        ineligibilities=ineligibilities,
        canonical_policy=canonical_policy,
        canonical_manifest=canonical_manifest,
        canonical_folds=canonical_folds,
        verdicts=canonical_verdicts,
        submitted_run_keys_by_digest=submitted_run_keys_by_digest,
        enabled_strategy_configs=canonical_enabled_strategies,
        enabled_strategy_timeframes=canonical_enabled_timeframes,
    )
    _authenticate_artifact_evidence(
        output_dir=output_dir,
        requests_by_digest=requests_by_digest,
        policy=canonical_policy,
        candidates_by_strategy=canonical_candidates_by_strategy,
        receipts=canonical_receipts,
        trace=canonical_trace,
        verdicts=canonical_verdicts,
        source_strategy_configs=canonical_source_strategies,
    )

    catalog = {
        strategy_name: [c.model_dump(mode="json") for c in candidates]
        for strategy_name, candidates in canonical_candidates_by_strategy.items()
    }
    ordered_receipts = tuple(sorted(canonical_receipts, key=lambda r: r.run_key.digest))
    receipt_lines = [
        json.dumps(r.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        for r in ordered_receipts
    ]
    receipts_body = ("\n".join(receipt_lines) + "\n") if receipt_lines else ""
    ordered_verdicts = tuple(sorted(canonical_verdicts, key=lambda v: v.strategy_name))
    trace_lines = [
        json.dumps(entry.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        for entry in canonical_trace
    ]
    trace_body = ("\n".join(trace_lines) + "\n") if trace_lines else ""
    ordered_ineligibilities = tuple(
        sorted(canonical_ineligibilities, key=lambda i: i.triggering_run_digest)
    )
    ineligibility_lines = [
        json.dumps(i.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        for i in ordered_ineligibilities
    ]
    ineligibilities_body = ("\n".join(ineligibility_lines) + "\n") if ineligibility_lines else ""
    summary = {
        "schema_version": 1,
        "strategy_count": len(ordered_verdicts),
        "classifications": {v.strategy_name: v.classification.value for v in ordered_verdicts},
        "eligible_strategy_names": sorted(
            v.strategy_name
            for v in ordered_verdicts
            if v.classification is StrategyTechnicalClassification.ELIGIBLE_FOR_GATE_A_REVIEW
        ),
        # Task 8: a candidate-wide capital-safety terminal disqualification
        # is never one of StrategyTechnicalClassification's own members and
        # never counted in classifications/eligible_strategy_names above --
        # surfaced here instead, prominently and deterministically, keyed by
        # its own candidate_hash/strategy_name identity.
        "capital_safety_ineligible_count": len(ordered_ineligibilities),
        "capital_safety_ineligible_candidate_hashes": sorted(
            {i.candidate_hash for i in ordered_ineligibilities}
        ),
        "capital_safety_ineligible_strategy_names": sorted(
            {i.run_key.strategy_name for i in ordered_ineligibilities}
        ),
    }
    payloads: dict[str, bytes] = {
        "candidate_catalog.json": _canonical_json_bytes(catalog),
        "capital_safety_ineligible.jsonl": ineligibilities_body.encode("utf-8"),
        "dataset_manifest.json": _canonical_json_bytes(canonical_manifest.model_dump(mode="json")),
        "fold_plan.json": _canonical_json_bytes(
            [fold.model_dump(mode="json") for fold in canonical_folds]
        ),
        "phase9_verification_summary.json": _canonical_json_bytes(summary),
        "run_receipts.jsonl": receipts_body.encode("utf-8"),
        "selection_trace.jsonl": trace_body.encode("utf-8"),
        "validation_protocol.json": _canonical_json_bytes(canonical_policy.model_dump(mode="json")),
    }
    payloads.update(
        {
            f"verdicts/{verdict.strategy_name}.json": _canonical_json_bytes(
                verdict.model_dump(mode="json")
            )
            for verdict in ordered_verdicts
        }
    )

    if type(output_dir) not in _CONCRETE_PATH_TYPES:
        raise ValueError(
            f"write_phase9_reports: output_dir must be a concrete Path, got {output_dir!r}"
        )
    root = output_dir.absolute()
    root.parent.mkdir(parents=True, exist_ok=True)
    try:
        checked_parent = _checked_root(root.parent)
        root = checked_parent / root.name
        # Phase 9 Packet B remediation: dangling symlink/Windows
        # reparse-point containment. `Path.exists` follows the final
        # component and silently reports False for a *dangling* symlink or
        # reparse point -- indistinguishable, to that check alone, from a
        # genuinely absent output_dir. `os.path.lexists` (never
        # dereferencing the final component) tells the two apart: every
        # later branch below treats "doesn't exist" as license to stage and
        # publish straight over `root`, so a dangling entry must be refused
        # here, explicitly and by name, before any staging directory or
        # report byte is ever written.
        if os.path.lexists(root) and not root.exists():
            raise DatasetIntegrityError(
                f"output_dir is a dangling symlink or reparse point: {root}"
            )
        if root.exists():
            root = _checked_root(root)
    except (DatasetIntegrityError, OSError) as exc:
        raise ValueError(f"write_phase9_reports: unsafe output directory: {exc}") from exc

    # Phase 9 Packet B remediation: crash-safe report publication. Publishing
    # never keeps the sole authoritative runs-store reachable only from a
    # randomly-named staging directory this call could never rediscover --
    # any relocation of an already-existing root's own runs-store passes
    # through two fixed, deterministic sibling paths: this call's own
    # report stage, then a fixed backup. A prior call's true process death
    # (never caught by any Python exception handler, unlike an injected/
    # ordinary failure) can therefore leave the runs-store stranded at
    # either fixed sibling path with root itself missing its own
    # runs-store; reconciling both now, stage before backup, before this
    # call ever inspects root's other content, means the expensive,
    # already-completed real backtest artifacts a crash interrupted
    # mid-publish are never silently orphaned or lost.
    stage_root = root.parent / f".{root.name}-reports-stage"
    backup_runs_store = root.parent / f".{root.name}.runs-store-backup"

    if os.path.lexists(stage_root):
        try:
            checked_stage_root = _checked_root(stage_root)
        except (DatasetIntegrityError, OSError) as exc:
            raise ValueError(
                f"write_phase9_reports: unsafe report stage {stage_root}: {exc}"
            ) from exc
        stranded_runs_store = checked_stage_root / "runs-store"
        if stranded_runs_store.is_dir():
            checked_stranded_runs_store = _checked_root(stranded_runs_store)
            if os.path.lexists(backup_runs_store):
                # Both fixed sibling paths hold a runs-store -- the stage is
                # strictly later in this function's own move pipeline
                # (root -> backup -> stage) than the backup, so it is the
                # more advanced, authoritative copy; the backup is stale.
                shutil.rmtree(_checked_root(backup_runs_store))
            os.replace(checked_stranded_runs_store, backup_runs_store)
        # Every other file the stage may hold is an ordinary report payload
        # -- always cheaply, deterministically reproducible by this same
        # call below -- so nothing else here is ever worth rescuing.
        shutil.rmtree(checked_stage_root)

    if os.path.lexists(backup_runs_store):
        try:
            checked_backup = _checked_root(backup_runs_store)
        except (DatasetIntegrityError, OSError) as exc:
            raise ValueError(
                f"write_phase9_reports: unsafe runs-store backup {backup_runs_store}: {exc}"
            ) from exc
        if root.exists() and (root / "runs-store").is_dir():
            # root's own runs-store is already present and authoritative --
            # the backup is a stale leftover from an interrupted attempt
            # that never got far enough to remove it.
            shutil.rmtree(checked_backup)
        else:
            # root is missing its own runs-store (or is missing entirely --
            # a crash can remove root itself between its own rmdir() and
            # the stage's promotion onto it) -- the backup is the sole
            # authoritative copy either way and must always be restored,
            # never deleted.
            root.mkdir(parents=True, exist_ok=True)
            root = _checked_root(root)
            os.replace(checked_backup, root / "runs-store")

    if root.exists():
        existing_runs_store = root / "runs-store"
        if existing_runs_store.exists() or existing_runs_store.is_symlink():
            try:
                existing_runs_store = _checked_root(existing_runs_store)
            except (DatasetIntegrityError, OSError) as exc:
                raise ValueError(
                    f"write_phase9_reports: unsafe existing runs-store: {exc}"
                ) from exc
        existing_files: dict[str, bytes] = {}
        for path in root.rglob("*"):
            relative = path.relative_to(root)
            if relative.parts[0] == "runs-store" or not path.is_file():
                continue
            try:
                checked_path, checked_relative = _checked_file(root, path)
            except DatasetIntegrityError as exc:
                raise ValueError(
                    f"write_phase9_reports: unsafe existing report path: {exc}"
                ) from exc
            existing_files[checked_relative] = checked_path.read_bytes()
        unexpected_dirs = {
            path.relative_to(root).as_posix()
            for path in root.iterdir()
            if path.is_dir() and path.name not in {"runs-store", "verdicts"}
        }
        if existing_files:
            if unexpected_dirs or existing_files != payloads:
                raise ValueError(
                    "write_phase9_reports: existing report directory is divergent or contains "
                    "stale/extra files"
                )
            return tuple(sorted(root / relative for relative in payloads))
        if unexpected_dirs or any(path.is_file() for path in root.iterdir()):
            raise ValueError(
                "write_phase9_reports: existing output directory contains unexpected entries"
            )

    # Fixed and deterministic -- never a randomly-named directory this
    # function's own top-of-call reconciliation (above) could never
    # rediscover after a true process death striking between this call's
    # own runs-store move into it and its own promotion onto root.
    try:
        stage_root.mkdir(parents=True, exist_ok=False)
        stage = _checked_root(stage_root)
    except (DatasetIntegrityError, OSError) as exc:
        raise ValueError(f"write_phase9_reports: unsafe staging directory: {exc}") from exc
    moved_runs_store = False
    try:
        for relative, data in sorted(payloads.items()):
            target = stage / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            _atomic_write(target, data)
            checked_target, _relative = _checked_file(stage, target)
            if checked_target.read_bytes() != data:
                raise ValueError(
                    f"write_phase9_reports: staged report bytes drifted for {relative!r}"
                )
        if root.exists() and (root / "runs-store").is_dir():
            # Relocate through the fixed, deterministic sibling backup path
            # before this call's own equally fixed `stage` -- see this
            # function's own top-of-call recovery logic, which is the only
            # code that can ever rediscover and restore either path after a
            # true process death.
            checked_runs_store = _checked_root(root / "runs-store")
            os.replace(checked_runs_store, backup_runs_store)
            try:
                checked_backup = _checked_root(backup_runs_store)
                os.replace(checked_backup, stage / "runs-store")
            except BaseException:
                if backup_runs_store.exists():
                    os.replace(backup_runs_store, root / "runs-store")
                raise
            moved_runs_store = True
        try:
            if root.exists():
                root.rmdir()
            os.replace(stage, root)
        except BaseException:
            if moved_runs_store:
                root.mkdir(parents=True, exist_ok=True)
                checked_stage_runs = _checked_root(stage / "runs-store")
                os.replace(checked_stage_runs, root / "runs-store")
            raise
    finally:
        if stage.exists():
            try:
                checked_stage = _checked_root(stage)
                checked_stage.relative_to(root.parent)
            except (DatasetIntegrityError, OSError, ValueError):
                pass
            else:
                shutil.rmtree(checked_stage)

    return tuple(sorted(root / relative for relative in payloads))
