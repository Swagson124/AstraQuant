"""Phase 9 Task 6: baseline-first, bounded one-factor/interaction parameter
search.

`build_one_factor_candidates` always includes the committed baseline
candidate plus, for every strategy-type tunable field
(`ValidationConfig.parameter_spaces`), one candidate per configured value
for that field alone -- every other field held at its own committed
baseline value. `select_interaction_candidates` consumes only
`InnerValidationEvidence` (never an outer-OOS/holdout-carrying type) to rank
each field's own one-factor candidates, keeps the top two stable values per
field (net profit, profit factor, drawdown, distance to baseline, then
candidate hash -- design doc, "Fast-track execution strategy"), and returns
the deterministic, hash-sorted cartesian product of those choices, capped at
`ValidationConfig.maximum_interaction_candidates_per_strategy`.

`materialize_candidate_runtime_config` writes one candidate's own isolated
local `runtime_config_dir` (`settings.yaml`/`risk.yaml` copied verbatim,
`strategies/<name>.yaml` with the candidate's parameters and `enabled:
true`) -- never the committed `config/strategies/*.yaml` files themselves,
and never any other strategy's file, so `build_strategies_from_config`
composes exactly one strategy for that candidate's own run.

Pure-of-network module: no broker SDK, no `os.environ`/`os.getenv`, no
network -- its only I/O is copying already-local, already-committed
`config/settings.yaml`/`config/risk.yaml` bytes plus writing one small local
strategy YAML file.
"""

from __future__ import annotations

import itertools
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path

import yaml
from pydantic import BaseModel

from tradebot.backtest.validation_models import (
    InnerValidationEvidence,
    ParameterCandidate,
    ValidationConfig,
    _parameter_candidate_hash,
    _revalidate_validation_config,
)
from tradebot.core.config import (
    DEFAULT_CONFIG_DIR,
    MeanReversionParameters,
    MomentumBreakoutParameters,
    StrategyConfig,
    TrendFollowingParameters,
)

__all__ = [
    "build_one_factor_candidates",
    "grid_step_distance",
    "is_adjacent_grid_neighbor",
    "materialize_candidate_runtime_config",
    "select_interaction_candidates",
]

_TUNABLE_FIELDS: dict[str, tuple[str, ...]] = {
    "mean_reversion": (
        "moving_average_period",
        "entry_threshold_sigma",
        "stop_atr_multiple",
        "stop_atr_period",
    ),
    "momentum_breakout": (
        "breakout_period",
        "volume_multiple",
        "volume_period",
        "atr_trail_multiple",
        "atr_period",
    ),
    "trend_following": (
        "fast_ema_period",
        "slow_ema_period",
        "atr_trail_multiple",
        "atr_period",
    ),
}
"""The exact one-factor tunable fields per strategy type -- matches
`ValidationConfig.parameter_spaces`'s own
MeanReversion/MomentumBreakout/TrendFollowing ParameterSpace field sets
exactly (`exit_target` is a fixed `Literal`, never varied)."""

_INTEGER_FIELDS: dict[str, frozenset[str]] = {
    "mean_reversion": frozenset({"moving_average_period", "stop_atr_period"}),
    "momentum_breakout": frozenset({"breakout_period", "volume_period", "atr_period"}),
    "trend_following": frozenset({"fast_ema_period", "slow_ema_period", "atr_period"}),
}

_STRATEGY_TYPE_TO_PARAMETERS: dict[str, type[BaseModel]] = {
    "mean_reversion": MeanReversionParameters,
    "momentum_breakout": MomentumBreakoutParameters,
    "trend_following": TrendFollowingParameters,
}


def _exact_model_fields(value: object, expected_type: type[BaseModel]) -> dict[str, object]:
    if type(value) is not expected_type:
        raise ValueError(f"expected exact {expected_type.__name__}, got {type(value).__name__}")
    fields = vars(value)
    if set(fields) != set(expected_type.model_fields):
        raise ValueError(f"{expected_type.__name__} has an invalid field shape")
    return {name: getattr(value, name) for name in expected_type.model_fields}


def _revalidate_strategy_config(value: object) -> StrategyConfig:
    fields = _exact_model_fields(value, StrategyConfig)
    parameter_type = _STRATEGY_TYPE_TO_PARAMETERS.get(fields["strategy_type"])
    if parameter_type is None:
        raise ValueError(f"unsupported strategy_type {fields['strategy_type']!r}")
    fields["parameters"] = _exact_model_fields(fields["parameters"], parameter_type)
    return StrategyConfig.model_validate(fields)


def _revalidate_parameter_candidate(value: object) -> ParameterCandidate:
    return ParameterCandidate.model_validate(_exact_model_fields(value, ParameterCandidate))


def _canonical_field_value(value: object) -> str:
    return str(value)


def _baseline_field_values(
    strategy: StrategyConfig, tunable_fields: tuple[str, ...]
) -> dict[str, str]:
    values: dict[str, str] = {}
    for field in tunable_fields:
        raw = getattr(strategy.parameters, field)
        if isinstance(raw, int) and not isinstance(raw, bool):
            values[field] = str(raw)
        else:
            values[field] = str(Decimal(str(raw)))
    return values


def _build_candidate(strategy_type: str, values: Mapping[str, str]) -> ParameterCandidate:
    parameter_values = tuple(sorted(values.items()))
    candidate_hash = _parameter_candidate_hash(strategy_type, parameter_values)
    return ParameterCandidate(
        strategy_type=strategy_type,
        parameter_values=parameter_values,
        candidate_hash=candidate_hash,
    )


_ATR_GATING_FIELDS: dict[str, tuple[tuple[str, ...], str]] = {
    "mean_reversion": (("moving_average_period",), "stop_atr_period"),
    "momentum_breakout": (("breakout_period", "volume_period"), "atr_period"),
    "trend_following": (("fast_ema_period", "slow_ema_period"), "atr_period"),
}
"""Every strategy's own earliest possible entry signal requires its own
primary indicator(s) to have already warmed up -- but replay always starts
exactly at the canonical anchor with no pre-anchor warm-up buffer, so an ATR
period longer than that primary warm-up would let a real
`RunBacktestUnsupportedError` ("ATR has not yet seeded") abort an otherwise
legitimate candidate replay. A one-factor/interaction candidate is only
ever runnable if every signal-driving field listed here is at least as
large as its own strategy type's ATR-period field."""


def _is_valid_combo(strategy_type: str, values: Mapping[str, str]) -> bool:
    if strategy_type == "trend_following" and Decimal(values["slow_ema_period"]) <= Decimal(
        values["fast_ema_period"]
    ):
        return False
    signal_fields, atr_field = _ATR_GATING_FIELDS[strategy_type]
    atr_period = Decimal(values[atr_field])
    return all(Decimal(values[field]) >= atr_period for field in signal_fields)


def _tunable_fields_for(strategy_type: str) -> tuple[str, ...]:
    fields = _TUNABLE_FIELDS.get(strategy_type)
    if fields is None:
        raise ValueError(f"unsupported strategy_type {strategy_type!r}")
    return fields


def _field_grid_step_distance(
    configured_values: tuple[str, ...], value_a: str, value_b: str
) -> Decimal:
    """The number of configured grid positions between `value_a`/`value_b`
    in a field's own committed, sorted grid -- 0 if they are equal, 1 for
    the immediately adjacent configured value in either direction, and so
    on. Never a raw Decimal subtraction: `configured_values` may be
    deliberately unevenly spaced (e.g. `entry_threshold_sigma`'s own
    committed `"...", "1.75", "1.8", "2.0", ...` grid), so two adjacent
    configured values always measure as exactly one step apart regardless
    of their own numeric gap. `value_a`/`value_b` are always merged into the
    ordered grid before indexing (never assumed to already be members of
    it), since a caller's own baseline value is not guaranteed to be a
    configured grid point."""
    if value_a == value_b:
        return Decimal(0)
    ordered = sorted({*configured_values, value_a, value_b}, key=Decimal)
    return Decimal(abs(ordered.index(value_a) - ordered.index(value_b)))


def grid_step_distance(
    strategy_type: str,
    policy: ValidationConfig,
    values_a: Mapping[str, str],
    values_b: Mapping[str, str],
) -> Decimal:
    """The exact, deterministic Decimal grid-step distance between two
    complete parameter-value mappings for `strategy_type`, summed
    field-by-field across every tunable field (Phase 9 Packet B v6c
    remediation) -- each field's own contribution is `_field_grid_step_
    distance` against that field's own committed, configured grid, never a
    bare Hamming "differs/doesn't" count and never a raw numeric magnitude.
    Symmetric: `grid_step_distance(a, b) == grid_step_distance(b, a)`."""
    canonical_policy = _revalidate_validation_config(policy)
    space = getattr(canonical_policy.parameter_spaces, strategy_type)
    total = Decimal(0)
    for field in _tunable_fields_for(strategy_type):
        configured_values = tuple(_canonical_field_value(v) for v in getattr(space, field))
        total += _field_grid_step_distance(configured_values, values_a[field], values_b[field])
    return total


def is_adjacent_grid_neighbor(
    strategy_type: str,
    policy: ValidationConfig,
    values_a: Mapping[str, str],
    values_b: Mapping[str, str],
) -> bool:
    """True iff `values_a`/`values_b` differ in exactly one tunable field
    and that field's own configured-grid step distance between them is
    exactly one adjacent step (design doc, "Fast-track execution strategy":
    "a profitable neighborhood requires the selected candidate plus an
    evaluated profitable candidate differing in exactly one field by one
    adjacent configured step; distant candidates never qualify"). Two or
    more differing fields, a zero-field (identical) comparison, or a
    single-field distance other than exactly one all return `False`."""
    canonical_policy = _revalidate_validation_config(policy)
    space = getattr(canonical_policy.parameter_spaces, strategy_type)
    tunable_fields = _tunable_fields_for(strategy_type)
    differing_fields = [field for field in tunable_fields if values_a[field] != values_b[field]]
    if len(differing_fields) != 1:
        return False
    field = differing_fields[0]
    configured_values = tuple(_canonical_field_value(v) for v in getattr(space, field))
    return _field_grid_step_distance(
        configured_values, values_a[field], values_b[field]
    ) == Decimal(1)


def build_one_factor_candidates(
    strategy: StrategyConfig, policy: ValidationConfig
) -> tuple[ParameterCandidate, ...]:
    """The committed baseline candidate plus, for every strategy-type
    tunable field, one candidate per configured `policy` value for that
    field alone -- every other field held at `strategy`'s own committed
    baseline value. Deterministically ordered by `candidate_hash`
    (duplicate parameter sets -- e.g. a configured value equal to the
    baseline -- collapse to one candidate)."""
    canonical_strategy = _revalidate_strategy_config(strategy)
    canonical_policy = _revalidate_validation_config(policy)
    strategy_type = canonical_strategy.strategy_type
    tunable_fields = _tunable_fields_for(strategy_type)
    space = getattr(canonical_policy.parameter_spaces, strategy_type)
    baseline_values = _baseline_field_values(canonical_strategy, tunable_fields)

    candidates: dict[str, ParameterCandidate] = {}
    baseline_candidate = _build_candidate(strategy_type, baseline_values)
    candidates[baseline_candidate.candidate_hash] = baseline_candidate
    for field in tunable_fields:
        for value in getattr(space, field):
            overridden = dict(baseline_values)
            overridden[field] = _canonical_field_value(value)
            if not _is_valid_combo(strategy_type, overridden):
                continue
            candidate = _build_candidate(strategy_type, overridden)
            candidates[candidate.candidate_hash] = candidate
    return tuple(sorted(candidates.values(), key=lambda c: c.candidate_hash))


def _evidence_sort_key(
    evidence: InnerValidationEvidence,
) -> tuple[Decimal, Decimal, Decimal, Decimal, str]:
    profit_factor = (
        evidence.profit_factor if evidence.profit_factor is not None else Decimal("-Infinity")
    )
    drawdown = (
        evidence.max_drawdown_pct if evidence.max_drawdown_pct is not None else Decimal("Infinity")
    )
    return (
        -evidence.net_profit,
        -profit_factor,
        drawdown,
        evidence.distance_to_baseline,
        evidence.candidate.candidate_hash,
    )


def select_interaction_candidates(
    strategy: StrategyConfig,
    policy: ValidationConfig,
    inner_evidence_by_candidate_hash: Mapping[str, InnerValidationEvidence],
) -> tuple[ParameterCandidate, ...]:
    """Ranks each tunable field's own one-factor candidates using only
    `inner_evidence_by_candidate_hash` (an `InnerValidationEvidence`
    mapping -- structurally incapable of carrying an outer-OOS/holdout
    figure), keeps each field's top two stable values (net profit desc,
    profit factor desc, drawdown asc, distance-to-baseline asc, then
    candidate hash -- design doc, "Fast-track execution strategy"), and
    returns the deterministic, hash-sorted cartesian product of those
    choices, capped at `policy.maximum_interaction_candidates_per_strategy`.
    A field with no matching evidence entry falls back to its own committed
    baseline value alone."""
    canonical_strategy = _revalidate_strategy_config(strategy)
    canonical_policy = _revalidate_validation_config(policy)
    strategy_type = canonical_strategy.strategy_type
    tunable_fields = _tunable_fields_for(strategy_type)
    space = getattr(canonical_policy.parameter_spaces, strategy_type)
    baseline_values = _baseline_field_values(canonical_strategy, tunable_fields)

    field_top_values: dict[str, tuple[str, ...]] = {}
    for field in tunable_fields:
        scored: list[tuple[tuple[Decimal, Decimal, Decimal, Decimal, str], str]] = []
        for value in getattr(space, field):
            overridden = dict(baseline_values)
            overridden[field] = _canonical_field_value(value)
            if not _is_valid_combo(strategy_type, overridden):
                continue
            candidate = _build_candidate(strategy_type, overridden)
            evidence = inner_evidence_by_candidate_hash.get(candidate.candidate_hash)
            if evidence is None:
                continue
            # Canonically reconstructs `evidence` through ordinary Pydantic
            # validation (never a bare `type() is InnerValidationEvidence`
            # check) -- exactly like `artifacts.py`'s own
            # `_reconstruct_canonical_provenance` -- so a same-class value
            # built via `model_construct`/`model_copy(update=...)` (which a
            # naive type check cannot distinguish from a genuinely
            # validated instance) can never silently bypass this model's
            # own field/positivity invariants and reach candidate
            # selection.
            canonical_evidence = InnerValidationEvidence.model_validate(
                _exact_model_fields(evidence, InnerValidationEvidence)
            )
            scored.append((_evidence_sort_key(canonical_evidence), overridden[field]))
        scored.sort(key=lambda item: item[0])
        top_values: list[str] = []
        for _key, value_str in scored:
            if value_str not in top_values:
                top_values.append(value_str)
            if len(top_values) == 2:
                break
        if not top_values:
            top_values = [baseline_values[field]]
        field_top_values[field] = tuple(top_values)

    value_options = [field_top_values[field] for field in tunable_fields]
    grid: dict[str, ParameterCandidate] = {}
    for combo in itertools.product(*value_options):
        overridden = dict(baseline_values)
        for field, value in zip(tunable_fields, combo, strict=True):
            overridden[field] = value
        if not _is_valid_combo(strategy_type, overridden):
            continue
        candidate = _build_candidate(strategy_type, overridden)
        grid[candidate.candidate_hash] = candidate

    ordered = tuple(sorted(grid.values(), key=lambda c: c.candidate_hash))
    return ordered[: canonical_policy.maximum_interaction_candidates_per_strategy]


def _parameters_payload(strategy_type: str, values: Mapping[str, str]) -> dict[str, object]:
    integer_fields = _INTEGER_FIELDS[strategy_type]
    payload: dict[str, object] = {}
    for key, raw in values.items():
        payload[key] = int(raw) if key in integer_fields else float(raw)
    if strategy_type == "mean_reversion":
        payload["exit_target"] = "mean"
    return payload


def materialize_candidate_runtime_config(
    strategy: StrategyConfig,
    candidate: ParameterCandidate,
    destination_dir: Path,
    *,
    source_config_dir: Path = DEFAULT_CONFIG_DIR,
) -> Path:
    """Writes one candidate's own isolated `runtime_config_dir` under
    `destination_dir`: `settings.yaml`/`risk.yaml` copied verbatim from
    `source_config_dir`, and `strategies/<name>.yaml` holding exactly
    `strategy`'s own name/symbol/timeframe with `candidate`'s parameters
    and `enabled: true`. No other strategy file is ever written here, so
    `build_strategies_from_config(destination_dir)` composes exactly one
    strategy. Returns `destination_dir`."""
    canonical_strategy = _revalidate_strategy_config(strategy)
    canonical_candidate = _revalidate_parameter_candidate(candidate)
    if canonical_candidate.strategy_type != canonical_strategy.strategy_type:
        raise ValueError(
            "materialize_candidate_runtime_config: candidate.strategy_type does not match "
            "strategy.strategy_type"
        )
    values = dict(canonical_candidate.parameter_values)
    tunable_fields = _tunable_fields_for(canonical_strategy.strategy_type)
    if set(values) != set(tunable_fields):
        raise ValueError(
            "materialize_candidate_runtime_config: candidate.parameter_values does not cover "
            f"exactly this strategy_type's tunable fields {sorted(tunable_fields)!r}"
        )
    parameters_payload = _parameters_payload(canonical_strategy.strategy_type, values)
    # Round-trip every parameter through the real typed parameter model
    # before ever writing it to disk -- fails closed (never emits an
    # unrunnable candidate YAML) if `candidate`'s own content cannot
    # actually construct a valid strategy configuration.
    parameter_type = _STRATEGY_TYPE_TO_PARAMETERS[canonical_strategy.strategy_type]
    parameter_type.model_validate(parameters_payload)

    payload = {
        "name": canonical_strategy.name,
        "symbol": canonical_strategy.symbol,
        "strategy_type": canonical_strategy.strategy_type,
        "timeframe": canonical_strategy.timeframe,
        "enabled": True,
        "parameters": parameters_payload,
    }

    strategies_dir = destination_dir / "strategies"
    strategies_dir.mkdir(parents=True, exist_ok=True)
    (destination_dir / "settings.yaml").write_text(
        (source_config_dir / "settings.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    (destination_dir / "risk.yaml").write_text(
        (source_config_dir / "risk.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    (strategies_dir / f"{canonical_strategy.name}.yaml").write_text(
        yaml.safe_dump(payload, sort_keys=True), encoding="utf-8"
    )
    return destination_dir
