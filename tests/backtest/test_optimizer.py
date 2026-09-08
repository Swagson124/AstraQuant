"""Tests for tradebot.backtest.optimizer (Phase 9 Task 6)."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

import scripts.run_validation as run_validation_module
from tradebot.backtest.optimizer import (
    build_one_factor_candidates,
    grid_step_distance,
    is_adjacent_grid_neighbor,
    materialize_candidate_runtime_config,
    select_interaction_candidates,
)
from tradebot.backtest.validation_models import InnerValidationEvidence, load_validation_config
from tradebot.core.config import DEFAULT_CONFIG_DIR, StrategyConfig
from tradebot.strategies.base import build_strategies_from_config


def _strategy(name: str) -> StrategyConfig:
    return StrategyConfig.model_validate(
        yaml.safe_load(
            (DEFAULT_CONFIG_DIR / "strategies" / f"{name}.yaml").read_text(encoding="utf-8")
        )
    )


def _policy():
    return load_validation_config(DEFAULT_CONFIG_DIR)


class TestBuildOneFactorCandidates:
    def test_includes_the_committed_baseline_candidate(self) -> None:
        strategy = _strategy("spy_mean_reversion")
        candidates = build_one_factor_candidates(strategy, _policy())

        baseline_values = {
            "moving_average_period": "20",
            "entry_threshold_sigma": "1.5",
            "stop_atr_multiple": "2.0",
            "stop_atr_period": "14",
        }
        baseline_keys = tuple(sorted(baseline_values.items()))
        assert any(c.parameter_values == baseline_keys for c in candidates)

    def test_every_candidate_differs_from_baseline_by_at_most_one_field(self) -> None:
        strategy = _strategy("spy_mean_reversion")
        candidates = build_one_factor_candidates(strategy, _policy())
        baseline = dict(candidates[0].parameter_values)
        # Recompute the true baseline explicitly (candidates[0] is just
        # whichever sorts first by hash, not necessarily the baseline).
        baseline = {
            "moving_average_period": "20",
            "entry_threshold_sigma": "1.5",
            "stop_atr_multiple": "2.0",
            "stop_atr_period": "14",
        }
        for candidate in candidates:
            values = dict(candidate.parameter_values)
            differing = [k for k in values if values[k] != baseline[k]]
            assert len(differing) <= 1, f"{candidate} differs in more than one field: {differing}"

    def test_deterministic_and_sorted_by_hash(self) -> None:
        strategy = _strategy("qqq_mean_reversion")
        first = build_one_factor_candidates(strategy, _policy())
        second = build_one_factor_candidates(strategy, _policy())
        assert first == second
        hashes = [c.candidate_hash for c in first]
        assert hashes == sorted(hashes)
        assert len(hashes) == len(set(hashes))

    def test_covers_every_configured_value_for_a_non_atr_gated_field(self) -> None:
        strategy = _strategy("btc_momentum_breakout")
        policy = _policy()
        candidates = build_one_factor_candidates(strategy, policy)
        space = policy.parameter_spaces.momentum_breakout
        seen_volume_multiples = {dict(c.parameter_values)["volume_multiple"] for c in candidates}
        expected = {str(v) for v in space.volume_multiple}
        assert expected <= seen_volume_multiples

    def test_excludes_atr_gated_candidates_that_would_never_seed_atr_in_time(self) -> None:
        """A candidate whose own signal-driving field is smaller than its
        own ATR period would raise `RunBacktestUnsupportedError` ("ATR has
        not yet seeded") on a real replay starting exactly at the canonical
        anchor -- proven directly against the real subprocess-isolated
        engine in test_phase9_e2e.py; this is the fast, structural
        regression test for that same constraint."""
        strategy = _strategy("btc_momentum_breakout")
        policy = _policy()
        candidates = build_one_factor_candidates(strategy, policy)
        for candidate in candidates:
            values = dict(candidate.parameter_values)
            assert Decimal(values["breakout_period"]) >= Decimal(values["atr_period"])
            assert Decimal(values["volume_period"]) >= Decimal(values["atr_period"])

    def test_trend_following_never_produces_invalid_fast_slow_combo(self) -> None:
        strategy = _strategy("gld_trend_following")
        candidates = build_one_factor_candidates(strategy, _policy())
        for candidate in candidates:
            values = dict(candidate.parameter_values)
            assert Decimal(values["slow_ema_period"]) > Decimal(values["fast_ema_period"])


def _make_evidence(
    candidate,
    *,
    net_profit,
    profit_factor=None,
    max_drawdown_pct=None,
    distance=0,
    round_trip_count=10,
):
    return InnerValidationEvidence(
        candidate=candidate,
        net_profit=Decimal(str(net_profit)),
        profit_factor=None if profit_factor is None else Decimal(str(profit_factor)),
        max_drawdown_pct=None if max_drawdown_pct is None else Decimal(str(max_drawdown_pct)),
        round_trip_count=round_trip_count,
        distance_to_baseline=Decimal(str(distance)),
    )


class TestSelectInteractionCandidates:
    def test_returns_only_from_inner_validation_evidence_type(self) -> None:
        """Structural proof (design doc, "Fast-track execution strategy"):
        the mapping this function accepts is typed `InnerValidationEvidence`
        -- a type with no outer-OOS/holdout field at all -- so this
        function can never have been handed an outer-OOS-influenced input
        in the first place."""
        assert "outer_oos" not in " ".join(InnerValidationEvidence.model_fields).lower()
        assert "holdout" not in " ".join(InnerValidationEvidence.model_fields).lower()

    def test_selection_is_deterministic_regardless_of_evidence_dict_order(self) -> None:
        strategy = _strategy("spy_mean_reversion")
        policy = _policy()
        one_factor = build_one_factor_candidates(strategy, policy)
        evidence = {
            c.candidate_hash: _make_evidence(c, net_profit=i, distance=i)
            for i, c in enumerate(one_factor)
        }
        forward = select_interaction_candidates(strategy, policy, evidence)
        reversed_evidence = dict(reversed(list(evidence.items())))
        backward = select_interaction_candidates(strategy, policy, reversed_evidence)
        assert forward == backward

    def test_caps_at_the_policy_maximum(self) -> None:
        strategy = _strategy("btc_momentum_breakout")
        policy = _policy()
        one_factor = build_one_factor_candidates(strategy, policy)
        evidence = {
            c.candidate_hash: _make_evidence(c, net_profit=i, profit_factor=1.5, max_drawdown_pct=1)
            for i, c in enumerate(one_factor)
        }
        selected = select_interaction_candidates(strategy, policy, evidence)
        assert len(selected) <= policy.maximum_interaction_candidates_per_strategy

    def test_prefers_higher_net_profit_field_values(self) -> None:
        strategy = _strategy("spy_mean_reversion")
        policy = _policy()
        one_factor = build_one_factor_candidates(strategy, policy)
        evidence = {}
        for c in one_factor:
            values = dict(c.parameter_values)
            # Favor a specific non-baseline moving_average_period value.
            profit = 100 if values["moving_average_period"] == "30" else 0
            evidence[c.candidate_hash] = _make_evidence(c, net_profit=profit)
        selected = select_interaction_candidates(strategy, policy, evidence)
        seen_periods = {dict(c.parameter_values)["moving_average_period"] for c in selected}
        assert "30" in seen_periods

    def test_rejects_a_model_construct_bypassed_evidence_value(self) -> None:
        """select_interaction_candidates must canonically reconstruct every
        InnerValidationEvidence value (model_validate(_exact_model_fields
        (...))), never a bare `type() is InnerValidationEvidence` check --
        a `model_construct`-built instance carries the exact same runtime
        type but skips every field validator (e.g. a negative
        distance_to_baseline, which InnerValidationEvidence's own
        model_validator rejects), so a naive type check alone would let it
        silently reach candidate selection."""
        strategy = _strategy("spy_mean_reversion")
        policy = _policy()
        one_factor = build_one_factor_candidates(strategy, policy)
        bypassed = InnerValidationEvidence.model_construct(
            candidate=one_factor[0],
            net_profit=Decimal("100"),
            profit_factor=Decimal("1.5"),
            max_drawdown_pct=Decimal("5"),
            round_trip_count=10,
            distance_to_baseline=Decimal("-1"),
        )
        evidence = {one_factor[0].candidate_hash: bypassed}

        with pytest.raises((ValueError, TypeError)):
            select_interaction_candidates(strategy, policy, evidence)

    def test_missing_evidence_falls_back_to_baseline_value(self) -> None:
        strategy = _strategy("spy_mean_reversion")
        policy = _policy()
        selected = select_interaction_candidates(strategy, policy, {})
        baseline = {
            "moving_average_period": "20",
            "entry_threshold_sigma": "1.5",
            "stop_atr_multiple": "2.0",
            "stop_atr_period": "14",
        }
        assert len(selected) == 1
        assert dict(selected[0].parameter_values) == baseline


class TestMaterializeCandidateRuntimeConfig:
    def test_writes_a_runnable_single_strategy_runtime_config(self, tmp_path: Path) -> None:
        strategy = _strategy("spy_mean_reversion")
        policy = _policy()
        candidates = build_one_factor_candidates(strategy, policy)
        candidate = next(
            c for c in candidates if dict(c.parameter_values)["moving_average_period"] == "30"
        )

        destination = materialize_candidate_runtime_config(strategy, candidate, tmp_path / "cand")

        strategies = build_strategies_from_config(destination)
        assert len(strategies) == 1
        assert strategies[0].strategy_id == "spy_mean_reversion"
        assert strategies[0].symbol == "SPY"

    def test_rejects_a_candidate_from_a_different_strategy_type(self, tmp_path: Path) -> None:
        strategy = _strategy("spy_mean_reversion")
        other_strategy = _strategy("btc_momentum_breakout")
        candidates = build_one_factor_candidates(other_strategy, _policy())

        with pytest.raises(ValueError):
            materialize_candidate_runtime_config(strategy, candidates[0], tmp_path / "cand")

    def test_writes_only_one_strategy_file(self, tmp_path: Path) -> None:
        strategy = _strategy("gld_trend_following")
        policy = _policy()
        candidate = build_one_factor_candidates(strategy, policy)[0]

        destination = materialize_candidate_runtime_config(strategy, candidate, tmp_path / "cand")

        files = list((destination / "strategies").iterdir())
        assert [f.name for f in files] == ["gld_trend_following.yaml"]


_MEAN_REVERSION_BASELINE = {
    "moving_average_period": "20",
    "entry_threshold_sigma": "1.5",
    "stop_atr_multiple": "2.0",
    "stop_atr_period": "14",
}
"""The committed `spy_mean_reversion.yaml` baseline. Committed
`config/validation.yaml` grids (Phase 9 Packet B v6c remediation fixtures):
`moving_average_period` [10, 15, 20, 30, 40] (baseline index 2),
`entry_threshold_sigma` ["1.0", "1.25", "1.5", "1.75", "1.8", "2.0", "2.25"]
(baseline index 2 -- deliberately *uneven* spacing around "1.8", so a test
using it proves grid-position distance, never raw numeric magnitude),
`stop_atr_multiple` ["1.5", "2.0", "2.5", "3.0"] (baseline index 1),
`stop_atr_period` [10, 14, 20] (baseline index 1)."""


class TestGridStepDistance:
    def test_identical_values_are_zero_distance(self) -> None:
        assert grid_step_distance(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, _MEAN_REVERSION_BASELINE
        ) == Decimal(0)

    def test_one_adjacent_integer_field_step_is_distance_one(self) -> None:
        candidate = {**_MEAN_REVERSION_BASELINE, "moving_average_period": "15"}
        assert grid_step_distance(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, candidate
        ) == Decimal(1)

    def test_two_integer_grid_steps_away_is_distance_two(self) -> None:
        candidate = {**_MEAN_REVERSION_BASELINE, "moving_average_period": "10"}
        assert grid_step_distance(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, candidate
        ) == Decimal(2)

    def test_distance_is_symmetric(self) -> None:
        candidate = {**_MEAN_REVERSION_BASELINE, "moving_average_period": "40"}
        forward = grid_step_distance(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, candidate
        )
        backward = grid_step_distance(
            "mean_reversion", _policy(), candidate, _MEAN_REVERSION_BASELINE
        )
        assert forward == backward == Decimal(2)

    def test_uneven_decimal_grid_spacing_counts_positions_not_magnitude(self) -> None:
        """`entry_threshold_sigma`'s own committed grid is deliberately
        uneven around "1.8" -- "1.75"->"1.8" is a real 0.05 numeric gap while
        every neighboring step is 0.25/0.2; both must still measure as
        exactly one grid step, proving position-based distance, never a raw
        Decimal subtraction."""
        near = {**_MEAN_REVERSION_BASELINE, "entry_threshold_sigma": "1.75"}
        far = {**_MEAN_REVERSION_BASELINE, "entry_threshold_sigma": "1.8"}
        assert grid_step_distance("mean_reversion", _policy(), near, far) == Decimal(1)
        # "1.5" (baseline, index 2) -> "1.8" (index 4) is two grid steps,
        # despite the 0.3 numeric gap being smaller than the one-grid-step
        # "1.0"->"1.25" (0.25) or "1.8"->"2.0" (0.2) gaps elsewhere in the
        # same grid.
        assert grid_step_distance(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, far
        ) == Decimal(2)

    def test_interaction_of_two_differing_fields_sums_each_fields_own_distance(self) -> None:
        candidate = {
            **_MEAN_REVERSION_BASELINE,
            "moving_average_period": "15",  # one step
            "stop_atr_period": "10",  # one step
        }
        assert grid_step_distance(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, candidate
        ) == Decimal(2)

    def test_extreme_grid_endpoints_measure_the_full_span(self) -> None:
        candidate = {**_MEAN_REVERSION_BASELINE, "moving_average_period": "40"}
        # index 4 (40) vs index 0 (10, the opposite extreme) is 4 steps.
        opposite_extreme = {**_MEAN_REVERSION_BASELINE, "moving_average_period": "10"}
        assert grid_step_distance(
            "mean_reversion", _policy(), candidate, opposite_extreme
        ) == Decimal(4)

    def test_tie_between_two_equally_distant_candidates(self) -> None:
        left = {**_MEAN_REVERSION_BASELINE, "moving_average_period": "15"}
        right = {**_MEAN_REVERSION_BASELINE, "moving_average_period": "30"}
        assert grid_step_distance(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, left
        ) == grid_step_distance("mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, right)


class TestIsAdjacentGridNeighbor:
    def test_one_field_one_step_is_a_neighbor(self) -> None:
        candidate = {**_MEAN_REVERSION_BASELINE, "moving_average_period": "15"}
        assert is_adjacent_grid_neighbor(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, candidate
        )

    def test_one_field_two_steps_away_is_not_a_neighbor(self) -> None:
        candidate = {**_MEAN_REVERSION_BASELINE, "moving_average_period": "10"}
        assert not is_adjacent_grid_neighbor(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, candidate
        )

    def test_two_differing_fields_is_never_a_neighbor_even_if_each_is_one_step(self) -> None:
        candidate = {
            **_MEAN_REVERSION_BASELINE,
            "moving_average_period": "15",
            "stop_atr_period": "10",
        }
        assert not is_adjacent_grid_neighbor(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, candidate
        )

    def test_identical_candidates_are_never_a_neighbor(self) -> None:
        assert not is_adjacent_grid_neighbor(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, _MEAN_REVERSION_BASELINE
        )

    def test_decimal_field_adjacent_step_is_a_neighbor(self) -> None:
        candidate = {**_MEAN_REVERSION_BASELINE, "entry_threshold_sigma": "1.75"}
        assert is_adjacent_grid_neighbor(
            "mean_reversion", _policy(), _MEAN_REVERSION_BASELINE, candidate
        )


_QQQ_MEAN_REVERSION_BASELINE = {
    "moving_average_period": "20",
    "entry_threshold_sigma": "1.8",
    "stop_atr_multiple": "2.0",
    "stop_atr_period": "14",
}
"""The committed `config/strategies/qqq_mean_reversion.yaml` baseline."""

_MEAN_REVERSION_FREQUENCY_FIELDS = ("moving_average_period", "entry_threshold_sigma")
"""Phase 9 baseline-first fold planning (next production increment,
scripts/run_validation.py): the fields that most directly drive
mean_reversion trade frequency -- a shorter moving_average_period or a
lower entry_threshold_sigma both produce more frequent entries. An
insufficient-sample or clearly-unviable baseline is only ever expanded
through these fields, one at a time, never a full one-factor sweep and
never an interaction candidate."""


def _spy_baseline_candidate(policy):
    strategy = _strategy("spy_mean_reversion")
    baseline = next(
        c
        for c in build_one_factor_candidates(strategy, policy)
        if dict(c.parameter_values) == _MEAN_REVERSION_BASELINE
    )
    return strategy, baseline


class TestClassifyBaselineResult:
    """RED: `run_validation_module._classify_baseline_result` does not exist
    yet. Phase 9's next production increment (scripts/run_validation.py)
    must classify a fold's already-evaluated baseline
    `InnerValidationEvidence` into exactly one of "qualified" /
    "insufficient_sample" / "unviable" / "borderline" before planning that
    fold's own expansion wave -- see TestPlanFoldExpansionWave below for
    the wave each classification produces."""

    def test_qualified_requires_sample_profit_pf_and_dd_all_within_policy(self) -> None:
        policy = _policy()
        _strategy_obj, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=100,
            profit_factor="1.5",
            max_drawdown_pct="5",
            round_trip_count=150,
        )
        assert run_validation_module._classify_baseline_result(evidence, policy) == "qualified"

    def test_insufficient_sample_when_round_trips_below_policy_minimum(self) -> None:
        policy = _policy()
        _strategy_obj, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=100,
            profit_factor="1.5",
            max_drawdown_pct="5",
            round_trip_count=10,
        )
        assert (
            run_validation_module._classify_baseline_result(evidence, policy)
            == "insufficient_sample"
        )

    def test_unviable_when_sample_sufficient_but_profit_nonpositive_and_pf_fails(self) -> None:
        policy = _policy()
        _strategy_obj, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=-10,
            profit_factor="0.8",
            max_drawdown_pct="5",
            round_trip_count=150,
        )
        assert run_validation_module._classify_baseline_result(evidence, policy) == "unviable"

    def test_borderline_when_sample_sufficient_profit_positive_but_pf_below_minimum(self) -> None:
        policy = _policy()
        _strategy_obj, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=50,
            profit_factor="1.0",
            max_drawdown_pct="5",
            round_trip_count=150,
        )
        assert run_validation_module._classify_baseline_result(evidence, policy) == "borderline"

    def test_max_drawdown_exactly_at_policy_maximum_is_borderline_not_qualified(self) -> None:
        """Phase 9 Packet B remediation, Item 2: eligibility requires the
        max drawdown to be *strictly below* `policy.maximum_drawdown_pct`
        (a `<=` here would silently accept the exact 10% boundary as
        "qualified"). At the exact boundary, net_profit/profit_factor/
        round_trip_count all otherwise clear every "qualified" threshold,
        so a wrong `<=` would return "qualified"; the correct strict `<`
        falls through to "borderline" (drawdown alone is neither strictly
        under the maximum nor over it)."""
        policy = _policy()
        _strategy_obj, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=100,
            profit_factor="1.5",
            max_drawdown_pct=str(policy.maximum_drawdown_pct),
            round_trip_count=150,
        )
        assert run_validation_module._classify_baseline_result(evidence, policy) == "borderline"

    def test_rejects_a_model_copy_bypassed_evidence_value(self) -> None:
        """Phase 9 Packet B remediation, Item 3: a `model_copy(update=...)`
        value carries the exact same runtime type as a genuine
        `InnerValidationEvidence` but was never re-run through its own
        field validators -- e.g. a negative `round_trip_count`/
        `distance_to_baseline`, which `InnerValidationEvidence`'s own
        validators reject -- so a naive attribute read alone would let it
        silently reach baseline classification."""
        policy = _policy()
        _strategy_obj, baseline = _spy_baseline_candidate(policy)
        valid_evidence = _make_evidence(
            baseline,
            net_profit=100,
            profit_factor="1.5",
            max_drawdown_pct="5",
            round_trip_count=150,
        )
        bypassed = valid_evidence.model_copy(
            update={"round_trip_count": -1, "distance_to_baseline": Decimal("-1")}
        )
        with pytest.raises((ValueError, TypeError)):
            run_validation_module._classify_baseline_result(bypassed, policy)


class TestClassifyBaselineResultControlActivationFailClosed:
    """RED: `_classify_baseline_result` does not yet accept
    `has_control_activation`. PROJECT.md §79 remediation: a baseline whose
    own inner-validation runs recorded a real risk-control activation must
    never classify "qualified" (the only classification `_plan_fold_
    expansion_wave` expands through nothing but the baseline's immediate
    neighbor-only candidates) -- it must fail closed to "borderline" instead,
    so the fold's own second wave still evaluates the full one-factor pool
    rather than the neighbor-only slice."""

    def test_a_would_be_qualified_baseline_with_activation_is_borderline_not_qualified(
        self,
    ) -> None:
        policy = _policy()
        _strategy_obj, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=100,
            profit_factor="1.5",
            max_drawdown_pct="5",
            round_trip_count=150,
        )
        assert (
            run_validation_module._classify_baseline_result(
                evidence, policy, has_control_activation=True
            )
            == "borderline"
        )

    def test_the_identical_evidence_without_activation_is_still_qualified(self) -> None:
        policy = _policy()
        _strategy_obj, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=100,
            profit_factor="1.5",
            max_drawdown_pct="5",
            round_trip_count=150,
        )
        assert (
            run_validation_module._classify_baseline_result(
                evidence, policy, has_control_activation=False
            )
            == "qualified"
        )
        # the default (no caller-supplied activation flag at all) must match
        # the explicit `has_control_activation=False` case exactly, so every
        # pre-existing call site (none of which passes this new keyword)
        # keeps its original behavior.
        assert run_validation_module._classify_baseline_result(evidence, policy) == "qualified"

    def test_an_already_non_qualified_classification_is_unaffected_by_activation(self) -> None:
        """A control activation only ever intercepts the "qualified"
        outcome -- it must never turn one already-non-qualified
        classification into a different non-qualified one."""
        policy = _policy()
        _strategy_obj, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=-10,
            profit_factor="0.8",
            max_drawdown_pct="5",
            round_trip_count=150,
        )
        assert (
            run_validation_module._classify_baseline_result(
                evidence, policy, has_control_activation=True
            )
            == "unviable"
        )


class TestPlanFoldBaselineWave:
    """RED: `run_validation_module._plan_fold_baseline_wave` does not exist
    yet. Every configured strategy's own baseline candidate must be
    planned together as the fold's first wave, strictly before any
    nonbaseline candidate for any strategy is ever planned."""

    def test_every_strategys_baseline_is_planned_in_the_first_wave(self) -> None:
        spy = _strategy("spy_mean_reversion")
        qqq = _strategy("qqq_mean_reversion")
        policy = _policy()

        wave = run_validation_module._plan_fold_baseline_wave((spy, qqq), policy)

        assert len(wave) == 2
        planned = {name: dict(candidate.parameter_values) for name, candidate in wave}
        assert planned == {
            "spy_mean_reversion": _MEAN_REVERSION_BASELINE,
            "qqq_mean_reversion": _QQQ_MEAN_REVERSION_BASELINE,
        }


class TestPlanFoldExpansionWave:
    """RED: `run_validation_module._plan_fold_expansion_wave` does not exist
    yet. It plans a fold's own second wave from exactly one strategy's own
    already-classified baseline `InnerValidationEvidence` -- never any
    other strategy's, never outer-OOS/holdout evidence."""

    def test_qualified_baseline_plans_only_immediate_one_step_neighbors(self) -> None:
        policy = _policy()
        strategy, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=100,
            profit_factor="1.5",
            max_drawdown_pct="5",
            round_trip_count=150,
        )

        wave = run_validation_module._plan_fold_expansion_wave(strategy, policy, evidence)

        assert wave, "qualified baseline must still expand to its adjacent neighbors"
        baseline_values = _MEAN_REVERSION_BASELINE
        for candidate in wave:
            values = dict(candidate.parameter_values)
            assert values != baseline_values
            assert is_adjacent_grid_neighbor("mean_reversion", policy, baseline_values, values)

    def test_insufficient_sample_baseline_plans_only_frequency_field_one_factor_candidates(
        self,
    ) -> None:
        policy = _policy()
        strategy, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=100,
            profit_factor="1.5",
            max_drawdown_pct="5",
            round_trip_count=10,
        )

        wave = run_validation_module._plan_fold_expansion_wave(strategy, policy, evidence)

        assert wave, "insufficient-sample baseline must still probe frequency-driving fields"
        baseline_values = _MEAN_REVERSION_BASELINE
        for candidate in wave:
            values = dict(candidate.parameter_values)
            differing = [field for field in values if values[field] != baseline_values[field]]
            assert len(differing) == 1, f"expected a one-factor candidate, got {differing}"
            assert differing[0] in _MEAN_REVERSION_FREQUENCY_FIELDS

    def test_clearly_unviable_baseline_plans_only_frequency_field_one_factor_candidates(
        self,
    ) -> None:
        policy = _policy()
        strategy, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=-10,
            profit_factor="0.8",
            max_drawdown_pct="15",
            round_trip_count=150,
        )

        wave = run_validation_module._plan_fold_expansion_wave(strategy, policy, evidence)

        assert wave, "a clearly unviable baseline must still probe frequency-driving fields"
        baseline_values = _MEAN_REVERSION_BASELINE
        for candidate in wave:
            values = dict(candidate.parameter_values)
            differing = [field for field in values if values[field] != baseline_values[field]]
            assert len(differing) == 1, f"expected a one-factor candidate, got {differing}"
            assert differing[0] in _MEAN_REVERSION_FREQUENCY_FIELDS

    def test_borderline_baseline_plans_exactly_the_nonbaseline_one_factor_pool(self) -> None:
        """A "borderline" baseline plans exactly the full bounded
        non-baseline one-factor pool -- and nothing else. It never plans an
        interaction candidate here: ranking an interaction grid would
        require some other candidate's own real inner evidence, which does
        not exist yet at this wave (only the baseline's own). Interaction
        candidates are planned separately, only once real one-factor
        evidence exists, by `_plan_fold_interaction_wave` (see
        `TestPlanFoldInteractionWave` below)."""
        policy = _policy()
        strategy, baseline = _spy_baseline_candidate(policy)
        evidence = _make_evidence(
            baseline,
            net_profit=50,
            profit_factor="1.0",
            max_drawdown_pct="5",
            round_trip_count=150,
        )

        wave = run_validation_module._plan_fold_expansion_wave(strategy, policy, evidence)

        baseline_values = _MEAN_REVERSION_BASELINE
        one_factor_hashes = {
            c.candidate_hash
            for c in build_one_factor_candidates(strategy, policy)
            if dict(c.parameter_values) != baseline_values
        }
        planned_hashes = {c.candidate_hash for c in wave}
        assert planned_hashes == one_factor_hashes, (
            "borderline baseline must plan exactly the full bounded non-baseline one-factor "
            "pool, not a subset, superset, or any interaction candidate"
        )

        interaction_candidates = [
            c
            for c in wave
            if sum(1 for field, value in c.parameter_values if baseline_values[field] != value) >= 2
        ]
        assert interaction_candidates == [], (
            "a borderline expansion wave must never plan an interaction candidate -- it has no "
            "real evidence to rank one from"
        )

    def test_rejects_a_model_copy_bypassed_baseline_evidence_value(self) -> None:
        """Phase 9 Packet B remediation, Item 3: matching
        `TestPlanFoldInteractionWave.test_rejects_a_model_copy_bypassed_
        evidence_value`'s own hostile-input defense, a `model_copy(
        update=...)`-bypassed `InnerValidationEvidence` (identical runtime
        type, unvalidated content -- here a negative `round_trip_count`/
        `distance_to_baseline`) must be refused before classification or
        wave planning ever runs."""
        policy = _policy()
        strategy, baseline = _spy_baseline_candidate(policy)
        valid_evidence = _make_evidence(
            baseline,
            net_profit=100,
            profit_factor="1.5",
            max_drawdown_pct="5",
            round_trip_count=150,
        )
        bypassed = valid_evidence.model_copy(
            update={"round_trip_count": -1, "distance_to_baseline": Decimal("-1")}
        )

        with pytest.raises((ValueError, TypeError)):
            run_validation_module._plan_fold_expansion_wave(strategy, policy, bypassed)

    def test_rejects_baseline_evidence_for_a_non_baseline_candidate(self) -> None:
        """Phase 9 Packet B remediation, Item 3: `baseline_evidence` must be
        authenticated as exactly this `strategy`'s own true baseline
        candidate's evidence -- never a caller-supplied mismatch, e.g. a
        non-baseline one-factor candidate's own evidence passed in by
        mistake -- before it is trusted for baseline classification."""
        policy = _policy()
        strategy, _baseline = _spy_baseline_candidate(policy)
        non_baseline_candidate = next(
            c
            for c in build_one_factor_candidates(strategy, policy)
            if dict(c.parameter_values) != _MEAN_REVERSION_BASELINE
        )
        mismatched_evidence = _make_evidence(
            non_baseline_candidate,
            net_profit=100,
            profit_factor="1.5",
            max_drawdown_pct="5",
            round_trip_count=150,
        )

        with pytest.raises(ValueError):
            run_validation_module._plan_fold_expansion_wave(strategy, policy, mismatched_evidence)


class TestPlanFoldInteractionWave:
    """RED: `run_validation_module._plan_fold_interaction_wave` does not
    exist yet. It plans a fold's own third wave -- the real,
    evidence-driven interaction grid -- from exactly one strategy's own
    already-replayed one-factor `InnerValidationEvidence` (never the
    synthetic baseline-derived surrogate `_plan_fold_expansion_wave`'s own
    "borderline" wave used to build)."""

    def test_plans_the_real_evidence_driven_interaction_grid(self) -> None:
        strategy = _strategy("spy_mean_reversion")
        policy = _policy()
        one_factor = build_one_factor_candidates(strategy, policy)
        baseline_values = _MEAN_REVERSION_BASELINE
        non_baseline = [c for c in one_factor if dict(c.parameter_values) != baseline_values]
        evidence = {
            c.candidate_hash: _make_evidence(
                c,
                net_profit=(
                    100 if dict(c.parameter_values)["moving_average_period"] == "30" else 0
                ),
                profit_factor="1.5",
                max_drawdown_pct="5",
                round_trip_count=150,
            )
            for c in non_baseline
        }

        wave = run_validation_module._plan_fold_interaction_wave(strategy, policy, evidence)

        # Oracle: the exact same real, canonical `select_interaction_
        # candidates` call `_plan_fold_interaction_wave` must itself make on
        # this identical evidence, minus the baseline and every already-
        # evaluated one-factor candidate.
        ranked = select_interaction_candidates(strategy, policy, evidence)
        already_evaluated = set(evidence) | {
            c.candidate_hash for c in one_factor if dict(c.parameter_values) == baseline_values
        }
        expected_hashes = {
            c.candidate_hash for c in ranked if c.candidate_hash not in already_evaluated
        }
        assert expected_hashes, "the fixture must exercise at least one genuine interaction"

        planned_hashes = {c.candidate_hash for c in wave}
        assert planned_hashes == expected_hashes
        for candidate in wave:
            assert dict(candidate.parameter_values) != baseline_values
            assert candidate.candidate_hash not in evidence
            differing = sum(
                1 for field, value in candidate.parameter_values if baseline_values[field] != value
            )
            assert differing >= 2, "a genuine interaction candidate differs in 2+ fields"
        hashes = [c.candidate_hash for c in wave]
        assert hashes == sorted(hashes), "must return deterministic candidate_hash order"

    def test_rejects_an_empty_evidence_mapping(self) -> None:
        strategy = _strategy("spy_mean_reversion")
        policy = _policy()

        with pytest.raises(ValueError):
            run_validation_module._plan_fold_interaction_wave(strategy, policy, {})

    def test_rejects_a_candidate_not_from_build_one_factor_candidates(self) -> None:
        """A candidate from a different strategy type's own
        `build_one_factor_candidates` pool was never legitimately produced
        for this `strategy`/`policy` and must be refused before
        `select_interaction_candidates` is ever invoked."""
        strategy = _strategy("spy_mean_reversion")
        policy = _policy()
        other_strategy = _strategy("btc_momentum_breakout")
        foreign_candidate = build_one_factor_candidates(other_strategy, policy)[0]
        evidence = {
            foreign_candidate.candidate_hash: _make_evidence(
                foreign_candidate, net_profit=100, profit_factor="1.5", max_drawdown_pct="5"
            )
        }

        with pytest.raises(ValueError):
            run_validation_module._plan_fold_interaction_wave(strategy, policy, evidence)

    def test_rejects_a_model_copy_bypassed_evidence_value(self) -> None:
        """A `model_copy(update=...)` value carries the exact same runtime
        type as a genuine `InnerValidationEvidence` but was never re-run
        through its own field validators -- e.g. a negative
        `distance_to_baseline`, which `InnerValidationEvidence`'s own
        `model_validator` rejects -- so a naive `type() is
        InnerValidationEvidence` check alone would let it silently reach
        candidate selection."""
        strategy = _strategy("spy_mean_reversion")
        policy = _policy()
        one_factor = build_one_factor_candidates(strategy, policy)
        baseline_values = _MEAN_REVERSION_BASELINE
        candidate = next(c for c in one_factor if dict(c.parameter_values) != baseline_values)
        valid_evidence = _make_evidence(
            candidate, net_profit=100, profit_factor="1.5", max_drawdown_pct="5"
        )
        bypassed = valid_evidence.model_copy(update={"distance_to_baseline": Decimal("-1")})
        evidence = {candidate.candidate_hash: bypassed}

        with pytest.raises((ValueError, TypeError)):
            run_validation_module._plan_fold_interaction_wave(strategy, policy, evidence)

    def test_rejects_a_hash_mismatched_key(self) -> None:
        """`one_factor_evidence` must be keyed by each entry's own
        canonical `candidate.candidate_hash` -- a caller bug that keys one
        candidate's evidence under a *different* candidate's own hash must
        never silently let that evidence masquerade as the other's."""
        strategy = _strategy("spy_mean_reversion")
        policy = _policy()
        one_factor = build_one_factor_candidates(strategy, policy)
        baseline_values = _MEAN_REVERSION_BASELINE
        non_baseline = [c for c in one_factor if dict(c.parameter_values) != baseline_values]
        candidate_a, candidate_b = non_baseline[0], non_baseline[1]
        evidence_a = _make_evidence(
            candidate_a, net_profit=100, profit_factor="1.5", max_drawdown_pct="5"
        )
        evidence = {candidate_b.candidate_hash: evidence_a}

        with pytest.raises(ValueError):
            run_validation_module._plan_fold_interaction_wave(strategy, policy, evidence)


# ---------------------------------------------------------------------------
# Phase 9 §79: production baseline-first cross-strategy scheduler
# (`run_validation_module._select_candidates_for_fold`). These are pure,
# request-recording proofs: `_run_batch` (the expensive real-subprocess
# replay) and `_build_request` (real dataset/runtime-config materialization)
# are both monkeypatched out with tiny SimpleNamespace-shaped stand-ins --
# never a real dataset manifest or runtime-config-dir fixture -- so only the
# real wave-scheduling/classification/expansion/interaction-planning/
# selection logic itself is exercised, exactly like TestClassifyBaselineResult/
# TestPlanFoldBaselineWave/TestPlanFoldExpansionWave/TestPlanFoldInteractionWave
# above already exercise the individual wave-planning helpers this scheduler
# composes.
# ---------------------------------------------------------------------------


def _fold(index: int, policy) -> object:
    """A minimal real `ValidationFold` whose training window
    (`policy.canonical_anchor` .. +24 months) yields exactly 3 non-
    overlapping nested inner-OOS folds under the committed 6-month
    `fold_months` cadence (`_plan_inner_folds`'s own docstring)."""
    train_start = policy.canonical_anchor
    train_end = run_validation_module._shift_months(train_start, 24)
    score_start = train_end
    score_end = run_validation_module._shift_months(train_end, 6)
    return run_validation_module.ValidationFold(
        index=index,
        kind="outer_oos",
        train_start=train_start,
        train_end=train_end,
        score_start=score_start,
        score_end=score_end,
    )


def _fake_verified(
    *, net_profit, trade_count, profit_factor, drawdown_fraction, control_activations=()
):
    """A tiny SimpleNamespace stand-in for `VerifiedBacktestArtifacts`,
    carrying only the fields `_fold_scoped_metrics`/`_has_control_activation`
    themselves read. `control_activations` defaults to empty (no real
    control activation) -- a test that wants to prove the baseline-inner-
    control-activation fail-closed routing passes a non-empty placeholder
    tuple; only `len(...)` of it is ever read."""
    return SimpleNamespace(
        metrics=SimpleNamespace(
            trades=SimpleNamespace(
                net_profit=Decimal(str(net_profit)),
                trade_count=trade_count,
                profit_factor=SimpleNamespace(value=Decimal(str(profit_factor))),
            ),
            equity=SimpleNamespace(
                max_drawdown=SimpleNamespace(
                    percent=SimpleNamespace(value=Decimal(str(drawdown_fraction)))
                )
            ),
            control_activations=control_activations,
        )
    )


def _stub_build_request(**kwargs):
    """A minimal stand-in for `run_validation_module._build_request`:
    builds only a `SimpleNamespace(run_key=...)` carrying the exact
    `run_key` fields the scheduler and these tests read (`strategy_name`,
    `candidate_hash`, `run_stage`, `digest`, `fold_index`) -- never a real
    dataset slice, runtime-config materialization, or `ValidationRunKey`.
    `digest` is unique per (strategy, candidate, run_stage, fold, window) --
    `fold.index` is included because two structurally different outer
    folds can otherwise share an identical nested inner-fold window (e.g.
    a longer fold's own leading inner windows exactly matching a shorter
    fold's own full set), the same way real `ValidationRunKey.digest`
    stays unique across folds by also binding `fold_sha256`. `fold_index`
    is additionally exposed as its own `run_key` field (not just folded
    into `digest`) so a cross-fold scheduler proof can identify which
    outer fold a given stubbed request belongs to without decoding the
    digest string."""
    digest = "|".join(
        [
            kwargs["strategy_name"],
            kwargs["candidate"].candidate_hash,
            kwargs["run_stage"],
            str(kwargs["fold"].index),
            kwargs["window_start"].isoformat(),
            kwargs["window_end"].isoformat(),
        ]
    )
    run_key = SimpleNamespace(
        strategy_name=kwargs["strategy_name"],
        candidate_hash=kwargs["candidate"].candidate_hash,
        run_stage=kwargs["run_stage"],
        fold_index=kwargs["fold"].index,
        digest=digest,
    )
    return SimpleNamespace(run_key=run_key)


def _fake_ineligibility(triggering_run_digest: str) -> object:
    """A tiny `SimpleNamespace` stand-in for `ValidationCandidateIneligibility`
    -- matching `_fake_verified`/`_stub_build_request`'s own stand-in style
    -- carrying only the field the scheduler itself ever reads off an
    ineligibility (`triggering_run_digest`, used both as its own dedup key
    and its own final sort key)."""
    return SimpleNamespace(triggering_run_digest=triggering_run_digest)


def _run_scheduler(monkeypatch, strategies, policy, fold, metrics_for, *, ineligibilities_for=None):
    """Runs the real `_select_candidates_for_fold` with `_run_batch`/
    `_build_request` stubbed out, and returns `(per_strategy, receipts,
    ineligibilities, calls)`, where `calls` is every batch of requests
    submitted to `_run_batch`, in submission order (one entry per wave
    actually run). `ineligibilities_for(requests)` optionally supplies this
    batch's own `ValidationCandidateIneligibility` tuple -- the stubbed
    stand-in for `_run_batch`'s own third return value -- defaulting to none,
    so a caller that never exercises capital-safety terminal candidates never
    has to think about it."""
    calls: list[tuple] = []

    def _fake_run_batch(runner, output_dir, requests):
        calls.append(tuple(requests))
        verified = {
            request.run_key.digest: _fake_verified(**metrics_for(request)) for request in requests
        }
        ineligibilities = () if ineligibilities_for is None else ineligibilities_for(requests)
        return (), verified, ineligibilities

    monkeypatch.setattr(run_validation_module, "_run_batch", _fake_run_batch)
    monkeypatch.setattr(run_validation_module, "_build_request", _stub_build_request)

    per_strategy, receipts, ineligibilities, _run_keys_by_digest = (
        run_validation_module._select_candidates_for_fold(
            tuple(strategies),
            policy,
            fold,
            base_backtest_config=run_validation_module.BacktestConfig(),
            dataset_manifest=None,
            policy_sha256="a" * 64,
            manifest_sha256="b" * 64,
            source_config_dir=DEFAULT_CONFIG_DIR,
            work_root=Path("unused-work-root"),
            runner=None,
            output_dir=Path("unused-output-dir"),
        )
    )
    return per_strategy, receipts, ineligibilities, calls


def _one_factor_frequency_field_hashes(strategy, policy) -> set[str]:
    expected = set()
    for candidate in build_one_factor_candidates(strategy, policy):
        values = dict(candidate.parameter_values)
        differing = [field for field in values if values[field] != _MEAN_REVERSION_BASELINE[field]]
        if len(differing) == 1 and differing[0] in _MEAN_REVERSION_FREQUENCY_FIELDS:
            expected.add(candidate.candidate_hash)
    return expected


_GOOD_METRICS = {
    "net_profit": "100",
    "trade_count": 40,
    "profit_factor": "1.5",
    "drawdown_fraction": "0.02",
}
"""Uniform metrics comfortably clear of every committed policy threshold
(`minimum_oos_round_trips=100`, `minimum_oos_profit_factor="1.2"`,
`maximum_drawdown_pct="10.0"`) -- summed across the 3 nested inner folds
`_fold` yields, 40 round trips/window clears the 100-round-trip minimum
(120 >= 100)."""


class TestSelectCandidatesForFoldScheduler:
    """RED: `run_validation_module._select_candidates_for_fold` does not
    exist yet. It must submit exactly one initial inner-validation baseline
    wave containing every configured strategy's own true baseline candidate
    -- and no strategy's own nonbaseline request -- before branching each
    strategy independently, from its own real aggregated baseline
    `InnerValidationEvidence`, through `_plan_fold_expansion_wave`, and only
    a "borderline" strategy with real full one-factor evidence ever reaches
    a third, `_plan_fold_interaction_wave`-planned, batch."""

    def test_first_wave_mixes_every_strategys_baseline_and_no_nonbaseline(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        policy = _policy()
        spy = _strategy("spy_mean_reversion")
        qqq = _strategy("qqq_mean_reversion")
        fold = _fold(0, policy)

        spy_baseline_hash = next(
            c.candidate_hash
            for c in build_one_factor_candidates(spy, policy)
            if dict(c.parameter_values) == _MEAN_REVERSION_BASELINE
        )
        qqq_baseline_hash = next(
            c.candidate_hash
            for c in build_one_factor_candidates(qqq, policy)
            if dict(c.parameter_values) == _QQQ_MEAN_REVERSION_BASELINE
        )

        _per_strategy, _receipts, _ineligibilities, calls = _run_scheduler(
            monkeypatch, (spy, qqq), policy, fold, lambda request: _GOOD_METRICS
        )

        assert calls, "the scheduler must submit at least the baseline wave"
        first_wave = calls[0]
        assert first_wave, "the first wave must not be empty"
        assert all(request.run_key.run_stage == "inner_validation" for request in first_wave)
        assert {request.run_key.candidate_hash for request in first_wave} == {
            spy_baseline_hash,
            qqq_baseline_hash,
        }
        assert {request.run_key.strategy_name for request in first_wave} == {
            "spy_mean_reversion",
            "qqq_mean_reversion",
        }

    def test_qualified_baseline_stops_after_adjacent_second_wave_with_no_interactions(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        policy = _policy()
        strategy, baseline = _spy_baseline_candidate(policy)
        fold = _fold(0, policy)

        per_strategy, _receipts, _ineligibilities, calls = _run_scheduler(
            monkeypatch, (strategy,), policy, fold, lambda request: _GOOD_METRICS
        )

        assert len(calls) == 2, "a qualified baseline must never reach a third (interaction) wave"
        second_wave_hashes = {request.run_key.candidate_hash for request in calls[1]}
        expected = {
            c.candidate_hash
            for c in build_one_factor_candidates(strategy, policy)
            if dict(c.parameter_values) != _MEAN_REVERSION_BASELINE
            and is_adjacent_grid_neighbor(
                "mean_reversion", policy, _MEAN_REVERSION_BASELINE, dict(c.parameter_values)
            )
        }
        assert expected, "fixture must exercise at least one adjacent neighbor"
        assert second_wave_hashes == expected
        assert baseline.candidate_hash not in second_wave_hashes

        candidate_pool, selected_candidate, _has_neighborhood, _trace, _requests = per_strategy[
            strategy.name
        ]
        assert selected_candidate.candidate_hash in {c.candidate_hash for c in candidate_pool}

    def test_qualified_baseline_with_real_control_activation_runs_full_pool_not_just_neighbors(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """RED (PROJECT.md §79 remediation): a real control activation
        recorded on the baseline's own inner-validation artifacts must be
        derived/aggregated by the scheduler itself and fail-closed the
        baseline's own classification to "borderline" -- so the second wave
        it plans is the full one-factor pool, never `_plan_fold_expansion_
        wave`'s narrower "qualified" neighbor-only slice."""
        policy = _policy()
        strategy, baseline = _spy_baseline_candidate(policy)
        fold = _fold(0, policy)

        def _metrics_for(request):
            if request.run_key.candidate_hash == baseline.candidate_hash:
                return {**_GOOD_METRICS, "control_activations": ("drawdown_breach",)}
            return _GOOD_METRICS

        _per_strategy, _receipts, _ineligibilities, calls = _run_scheduler(
            monkeypatch, (strategy,), policy, fold, _metrics_for
        )

        # Every candidate's own metrics comfortably clear "qualified"'s own
        # thresholds (only the baseline's own activation flag differs), so
        # the fail-closed "borderline" second wave's own full-pool evidence
        # may genuinely qualify further evidence-derived interaction
        # candidates -- `_plan_fold_interaction_wave`'s own third wave, not
        # this proof's concern. The defect this proves is the *second*
        # wave's own shape: the full one-factor pool, never "qualified"'s
        # narrower neighbor-only slice.
        assert len(calls) >= 2
        second_wave_hashes = {request.run_key.candidate_hash for request in calls[1]}
        expected_full_pool = {
            c.candidate_hash
            for c in build_one_factor_candidates(strategy, policy)
            if dict(c.parameter_values) != _MEAN_REVERSION_BASELINE
        }
        assert expected_full_pool, "fixture must exercise the full one-factor pool"
        assert second_wave_hashes == expected_full_pool

    def test_insufficient_sample_baseline_stops_after_frequency_field_wave(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        policy = _policy()
        strategy, baseline = _spy_baseline_candidate(policy)
        fold = _fold(0, policy)
        metrics = {**_GOOD_METRICS, "trade_count": 5}  # 5 * 3 windows = 15 < minimum (100)

        _per_strategy, _receipts, _ineligibilities, calls = _run_scheduler(
            monkeypatch, (strategy,), policy, fold, lambda request: metrics
        )

        assert (
            len(calls) == 2
        ), "an insufficient-sample baseline must never reach a third (interaction) wave"
        second_wave_hashes = {request.run_key.candidate_hash for request in calls[1]}
        expected = _one_factor_frequency_field_hashes(strategy, policy)
        assert expected, "fixture must exercise at least one frequency-driving one-factor field"
        assert second_wave_hashes == expected
        assert baseline.candidate_hash not in second_wave_hashes

    def test_unviable_baseline_stops_after_frequency_field_wave(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        policy = _policy()
        strategy, baseline = _spy_baseline_candidate(policy)
        fold = _fold(0, policy)
        metrics = {
            "net_profit": "-10",
            "trade_count": 40,
            "profit_factor": "0.8",
            "drawdown_fraction": "0.05",
        }

        _per_strategy, _receipts, _ineligibilities, calls = _run_scheduler(
            monkeypatch, (strategy,), policy, fold, lambda request: metrics
        )

        assert len(calls) == 2, "a clearly unviable baseline must never reach a third wave"
        second_wave_hashes = {request.run_key.candidate_hash for request in calls[1]}
        expected = _one_factor_frequency_field_hashes(strategy, policy)
        assert expected
        assert second_wave_hashes == expected
        assert baseline.candidate_hash not in second_wave_hashes

    def test_borderline_baseline_evaluates_full_one_factor_then_evidence_derived_interaction_wave(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        policy = _policy()
        strategy, baseline = _spy_baseline_candidate(policy)
        fold = _fold(0, policy)
        one_factor = build_one_factor_candidates(strategy, policy)
        favored = next(
            c for c in one_factor if dict(c.parameter_values)["moving_average_period"] == "30"
        )
        assert favored.candidate_hash != baseline.candidate_hash

        def _metrics_for(request):
            candidate_hash = request.run_key.candidate_hash
            if candidate_hash == baseline.candidate_hash:
                return {
                    "net_profit": "50",
                    "trade_count": 50,
                    "profit_factor": "1.0",
                    "drawdown_fraction": "0.05",
                }
            if candidate_hash == favored.candidate_hash:
                return {
                    "net_profit": "100",
                    "trade_count": 50,
                    "profit_factor": "1.5",
                    "drawdown_fraction": "0.05",
                }
            return {
                "net_profit": "0",
                "trade_count": 50,
                "profit_factor": "1.5",
                "drawdown_fraction": "0.05",
            }

        per_strategy, _receipts, _ineligibilities, calls = _run_scheduler(
            monkeypatch, (strategy,), policy, fold, _metrics_for
        )

        assert (
            len(calls) == 3
        ), "a borderline baseline must run baseline, full one-factor, then interaction waves"

        second_wave_hashes = {request.run_key.candidate_hash for request in calls[1]}
        expected_one_factor = {
            c.candidate_hash
            for c in one_factor
            if dict(c.parameter_values) != _MEAN_REVERSION_BASELINE
        }
        assert second_wave_hashes == expected_one_factor

        inner_fold_count = len(run_validation_module._plan_inner_folds(fold, policy))
        assert inner_fold_count >= 1

        def _per_window_profile(candidate_hash):
            if candidate_hash == baseline.candidate_hash:
                return Decimal("50"), Decimal("1.0"), Decimal("5")
            if candidate_hash == favored.candidate_hash:
                return Decimal("100"), Decimal("1.5"), Decimal("5")
            return Decimal("0"), Decimal("1.5"), Decimal("5")

        oracle_evidence = {}
        for candidate in one_factor:
            per_window_profit, profit_factor, drawdown = _per_window_profile(
                candidate.candidate_hash
            )
            oracle_evidence[candidate.candidate_hash] = _make_evidence(
                candidate,
                net_profit=per_window_profit * inner_fold_count,
                profit_factor=profit_factor,
                max_drawdown_pct=drawdown,
                round_trip_count=50 * inner_fold_count,
                distance=grid_step_distance(
                    "mean_reversion",
                    policy,
                    _MEAN_REVERSION_BASELINE,
                    dict(candidate.parameter_values),
                ),
            )

        expected_interaction_hashes = {
            c.candidate_hash
            for c in run_validation_module._plan_fold_interaction_wave(
                strategy, policy, oracle_evidence
            )
        }
        assert expected_interaction_hashes, "fixture must exercise a genuine interaction candidate"

        third_wave_hashes = {request.run_key.candidate_hash for request in calls[2]}
        assert third_wave_hashes == expected_interaction_hashes

        candidate_pool, selected_candidate, _has_neighborhood, _trace, _requests = per_strategy[
            strategy.name
        ]
        assert favored.candidate_hash in {c.candidate_hash for c in candidate_pool}
        assert selected_candidate.candidate_hash in {c.candidate_hash for c in candidate_pool}


class TestSelectCandidatesForFoldSchedulerIneligibilityPreservation:
    """Phase 9 Task 8: `_select_candidates_for_fold`'s own docstring promises
    its third return value carries every unique candidate-wide terminal
    disqualification `_run_batch` discovers across every wave this fold
    actually runs -- deduplicated by `triggering_run_digest`, canonically
    sorted. A stale two-value stand-in for `_run_batch`'s real three-value
    `(receipts, verified_by_digest, ineligibilities)` contract would violate
    that contract and fail unpacking (`ValueError: not enough values to
    unpack`) the moment the real scheduler tries to assign its own third
    name -- so this proves the real, positive preservation behavior, not
    just that unpacking succeeds."""

    def test_ineligibilities_from_every_wave_are_merged_deduped_and_sorted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        policy = _policy()
        strategy, baseline = _spy_baseline_candidate(policy)
        fold = _fold(0, policy)
        wave_digests = iter([("d" * 64,), ("d" * 64, "e" * 64)])

        def _ineligibilities_for(requests):
            return tuple(_fake_ineligibility(digest) for digest in next(wave_digests))

        _per_strategy, _receipts, ineligibilities, calls = _run_scheduler(
            monkeypatch,
            (strategy,),
            policy,
            fold,
            lambda request: _GOOD_METRICS,
            ineligibilities_for=_ineligibilities_for,
        )

        assert (
            len(calls) == 2
        ), "fixture assumes a qualified baseline (baseline wave + one expansion wave)"
        digests = [item.triggering_run_digest for item in ineligibilities]
        assert set(digests) == {"d" * 64, "e" * 64}
        assert len(digests) == 2, "the digest reported by both waves must be deduplicated"
        assert digests == sorted(digests)


def _fold_with_training_offset(index: int, policy, extra_months: int) -> object:
    """A real `ValidationFold` on the same shape `_fold` above builds, but
    with `extra_months` added to the 24-month training window -- so two
    folds built with different `extra_months` values genuinely differ in
    their own training/score windows (never share a `fold_sha256`/nested
    inner-fold window), exactly like production's own expanding-window
    outer folds always do."""
    train_start = policy.canonical_anchor
    train_end = run_validation_module._shift_months(train_start, 24 + extra_months)
    score_start = train_end
    score_end = run_validation_module._shift_months(train_end, 6)
    return run_validation_module.ValidationFold(
        index=index,
        kind="outer_oos",
        train_start=train_start,
        train_end=train_end,
        score_start=score_start,
        score_end=score_end,
    )


class TestSelectCandidatesForAllFoldsBaselineFirstOrdering:
    """RED: `run_validation_module._select_candidates_for_all_folds` does
    not exist yet. PROJECT.md §79 baseline-first cross-fold scheduler: every
    outer fold's own baseline wave, across every configured strategy, must
    be constructed, submitted, and completed together -- strictly before any
    fold's own nonbaseline (wave 2/3) request is ever built, for *any*
    fold. A scheduler that instead loops one whole fold at a time (running
    `_select_candidates_for_fold` to completion, nonbaseline waves
    included, before even planning the next fold's own baseline wave) would
    violate this: fold 0's own nonbaseline wave would be submitted before
    fold 1's own baseline wave is ever built."""

    def test_first_nonbaseline_request_occurs_only_after_every_baseline_slot(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        policy = _policy()
        spy = _strategy("spy_mean_reversion")
        qqq = _strategy("qqq_mean_reversion")
        fold_a = _fold_with_training_offset(0, policy, 0)
        fold_b = _fold_with_training_offset(1, policy, 6)
        assert run_validation_module._fold_sha256(fold_a) != run_validation_module._fold_sha256(
            fold_b
        ), "the fixture must exercise two genuinely distinct outer folds"

        spy_baseline_hash = next(
            c.candidate_hash
            for c in build_one_factor_candidates(spy, policy)
            if dict(c.parameter_values) == _MEAN_REVERSION_BASELINE
        )
        qqq_baseline_hash = next(
            c.candidate_hash
            for c in build_one_factor_candidates(qqq, policy)
            if dict(c.parameter_values) == _QQQ_MEAN_REVERSION_BASELINE
        )
        baseline_hash_by_strategy = {
            "spy_mean_reversion": spy_baseline_hash,
            "qqq_mean_reversion": qqq_baseline_hash,
        }
        expected_baseline_slots = {
            (fold_a.index, "spy_mean_reversion", spy_baseline_hash),
            (fold_a.index, "qqq_mean_reversion", qqq_baseline_hash),
            (fold_b.index, "spy_mean_reversion", spy_baseline_hash),
            (fold_b.index, "qqq_mean_reversion", qqq_baseline_hash),
        }

        def _is_baseline_request(request) -> bool:
            key = request.run_key
            return key.candidate_hash == baseline_hash_by_strategy[key.strategy_name]

        calls: list[tuple] = []

        def _fake_run_batch(runner, output_dir, requests):
            calls.append(tuple(requests))
            verified = {
                request.run_key.digest: _fake_verified(**_GOOD_METRICS) for request in requests
            }
            return (), verified, ()

        monkeypatch.setattr(run_validation_module, "_run_batch", _fake_run_batch)
        monkeypatch.setattr(run_validation_module, "_build_request", _stub_build_request)

        fold_results, _receipts, _ineligibilities, _run_keys_by_digest = (
            run_validation_module._select_candidates_for_all_folds(
                (spy, qqq),
                policy,
                (fold_a, fold_b),
                base_backtest_config=run_validation_module.BacktestConfig(),
                dataset_manifest=None,
                policy_sha256="a" * 64,
                manifest_sha256="b" * 64,
                source_config_dir=DEFAULT_CONFIG_DIR,
                work_root=Path("unused-work-root"),
                runner=None,
                output_dir=Path("unused-output-dir"),
            )
        )

        assert calls, "the scheduler must submit at least the combined baseline wave"
        call_has_nonbaseline = [
            any(not _is_baseline_request(request) for request in call) for call in calls
        ]
        assert any(call_has_nonbaseline), "fixture must exercise at least one nonbaseline request"
        first_nonbaseline_index = call_has_nonbaseline.index(True)

        seen_baseline_slots = {
            (
                request.run_key.fold_index,
                request.run_key.strategy_name,
                request.run_key.candidate_hash,
            )
            for call in calls[:first_nonbaseline_index]
            for request in call
            if _is_baseline_request(request)
        }
        missing = expected_baseline_slots - seen_baseline_slots
        assert seen_baseline_slots == expected_baseline_slots, (
            "every outer-fold x strategy baseline slot must be submitted and completed before "
            f"the first nonbaseline request; missing {missing}"
        )

        # Each fold's own winner is still selected from its own evaluated
        # pool alone (per-fold evidence isolation preserved).
        for fold in (fold_a, fold_b):
            per_strategy = fold_results[fold.index]
            for strategy_name in ("spy_mean_reversion", "qqq_mean_reversion"):
                candidate_pool, selected_candidate, _has_neighborhood, _trace, _requests = (
                    per_strategy[strategy_name]
                )
                assert selected_candidate.candidate_hash in {
                    c.candidate_hash for c in candidate_pool
                }


class TestSelectCandidatesForAllFoldsIneligibilityPreservation:
    """Phase 9 Task 8: `_select_candidates_for_all_folds`'s own docstring
    promises its third return value carries every unique candidate-wide
    terminal disqualification known after the combined baseline batch and
    every outer fold's own later waves -- deduplicated by `triggering_run_
    digest`, canonically sorted. A stale two-value stand-in for `_run_
    batch`'s real three-value `(receipts, verified_by_digest,
    ineligibilities)` contract would violate that contract and fail
    unpacking (`ValueError: not enough values to unpack`) the moment the
    real scheduler tries to assign its own third name -- so this proves the
    real, positive preservation behavior, not just that unpacking
    succeeds."""

    def test_ineligibilities_across_baseline_and_fold_waves_are_merged_deduped_sorted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        policy = _policy()
        spy = _strategy("spy_mean_reversion")
        qqq = _strategy("qqq_mean_reversion")
        fold_a = _fold_with_training_offset(0, policy, 0)
        fold_b = _fold_with_training_offset(1, policy, 6)

        calls: list[tuple] = []
        wave_digests = iter([("d" * 64,), (), ("d" * 64, "e" * 64)])

        def _fake_run_batch(runner, output_dir, requests):
            calls.append(tuple(requests))
            verified = {
                request.run_key.digest: _fake_verified(**_GOOD_METRICS) for request in requests
            }
            ineligibilities = tuple(
                _fake_ineligibility(digest) for digest in next(wave_digests, ())
            )
            return (), verified, ineligibilities

        monkeypatch.setattr(run_validation_module, "_run_batch", _fake_run_batch)
        monkeypatch.setattr(run_validation_module, "_build_request", _stub_build_request)

        _fold_results, _receipts, ineligibilities, _run_keys_by_digest = (
            run_validation_module._select_candidates_for_all_folds(
                (spy, qqq),
                policy,
                (fold_a, fold_b),
                base_backtest_config=run_validation_module.BacktestConfig(),
                dataset_manifest=None,
                policy_sha256="a" * 64,
                manifest_sha256="b" * 64,
                source_config_dir=DEFAULT_CONFIG_DIR,
                work_root=Path("unused-work-root"),
                runner=None,
                output_dir=Path("unused-output-dir"),
            )
        )

        assert (
            len(calls) == 3
        ), "fixture assumes the combined baseline batch plus one qualified expansion wave per fold"
        digests = [item.triggering_run_digest for item in ineligibilities]
        assert set(digests) == {"d" * 64, "e" * 64}
        assert len(digests) == 2, "the digest reported by more than one batch must be deduplicated"
        assert digests == sorted(digests)
