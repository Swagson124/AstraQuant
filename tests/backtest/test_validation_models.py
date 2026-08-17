"""Tests for tradebot.backtest.validation_models: ValidationConfig and the
Phase 9 Task 2 evidence-record shapes it defines alongside it.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from tradebot.backtest.validation_models import (
    DEFAULT_CONFIG_DIR,
    DatasetFileEvidence,
    DatasetManifest,
    MeanReversionParameterSpace,
    ParameterCandidate,
    ParameterSpaces,
    StrategyTechnicalClassification,
    StrategyValidationVerdict,
    TrendFollowingParameterSpace,
    ValidationConfig,
    ValidationFold,
    ValidationRunKey,
    ValidationRunReceipt,
    load_validation_config,
)
from tradebot.core.timeframe import Timeframe

CONFIG_DIR = DEFAULT_CONFIG_DIR

_VALID_HASH = "a" * 64
_OTHER_HASH = "b" * 64


def _mean_reversion_space(**overrides: object) -> dict:
    data = {
        "moving_average_period": (10, 15, 20, 30, 40),
        "entry_threshold_sigma": ("1.0", "1.25", "1.5", "1.75", "1.8", "2.0", "2.25"),
        "stop_atr_multiple": ("1.5", "2.0", "2.5", "3.0"),
        "stop_atr_period": (10, 14, 20),
        "exit_target": "mean",
    }
    data.update(overrides)
    return data


def _momentum_breakout_space() -> dict:
    return {
        "breakout_period": (10, 15, 20, 30, 40, 60),
        "volume_multiple": ("1.0", "1.25", "1.5", "1.75", "2.0"),
        "volume_period": (10, 20, 30, 40),
        "atr_trail_multiple": ("1.5", "2.0", "2.5", "3.0", "4.0"),
        "atr_period": (10, 14, 20),
    }


def _trend_following_space() -> dict:
    return {
        "fast_ema_period": (20, 35, 50, 75),
        "slow_ema_period": (100, 150, 200, 250),
        "atr_trail_multiple": ("2.0", "2.5", "3.0", "4.0"),
        "atr_period": (10, 14, 20),
    }


def valid_policy() -> dict:
    return {
        "schema_version": 1,
        "canonical_anchor": "2021-01-04T00:00:00Z",
        "minimum_training_months": 24,
        "fold_months": 6,
        "final_holdout_months": 12,
        "minimum_oos_round_trips": 100,
        "minimum_oos_profit_factor": "1.2",
        "maximum_drawdown_pct": "10.0",
        "required_cost_multipliers": (1, 2),
        "diagnostic_cost_multipliers": (3,),
        "maximum_interaction_candidates_per_strategy": 32,
        "worker_count": None,
        "risk_per_trade_pct_candidates": ("0.25", "0.5", "1.0"),
        "parameter_spaces": {
            "mean_reversion": _mean_reversion_space(),
            "momentum_breakout": _momentum_breakout_space(),
            "trend_following": _trend_following_space(),
        },
    }


def _candidate_data(
    *,
    strategy_type: str = "mean_reversion",
    parameter_values: tuple[tuple[str, str], ...] = (("moving_average_period", "20"),),
    candidate_hash: str | None = None,
) -> dict[str, object]:
    canonical = json.dumps(
        {"parameter_values": parameter_values, "strategy_type": strategy_type},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return {
        "strategy_type": strategy_type,
        "parameter_values": parameter_values,
        "candidate_hash": candidate_hash or hashlib.sha256(canonical).hexdigest(),
    }


# --- load_validation_config: the real config/validation.yaml ---


def test_validation_config_loads_committed_policy() -> None:
    config = load_validation_config(CONFIG_DIR)
    assert config.minimum_training_months == 24
    assert config.minimum_oos_round_trips == 100
    assert config.required_cost_multipliers == (1, 2)
    assert config.diagnostic_cost_multipliers == (3,)
    assert config.fold_months == 6
    assert config.final_holdout_months == 12
    assert config.minimum_oos_profit_factor == Decimal("1.2")
    assert config.maximum_drawdown_pct == Decimal("10.0")
    assert config.canonical_anchor == datetime(2021, 1, 4, tzinfo=UTC)
    assert config.maximum_interaction_candidates_per_strategy == 32
    assert config.worker_count is None
    assert config.risk_per_trade_pct_candidates == (Decimal("0.25"), Decimal("0.5"), Decimal("1.0"))
    assert config.parameter_spaces.mean_reversion.moving_average_period == (10, 15, 20, 30, 40)
    assert config.parameter_spaces.trend_following.slow_ema_period == (100, 150, 200, 250)


def test_validation_config_direct_construction_matches_committed_policy() -> None:
    config = ValidationConfig.model_validate(valid_policy())
    assert config == load_validation_config(CONFIG_DIR)


def test_load_validation_config_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        load_validation_config(config_dir=tmp_path)


def test_load_validation_config_rejects_malformed_yaml(tmp_path: Path) -> None:
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "validation.yaml").write_text("schema_version: [unterminated", encoding="utf-8")
    with pytest.raises(ValueError):
        load_validation_config(config_dir=config_dir)


def test_load_validation_config_rejects_unknown_field(tmp_path: Path) -> None:
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    data = valid_policy() | {"bogus": 1}
    (config_dir / "validation.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")
    with pytest.raises(ValidationError):
        load_validation_config(config_dir=config_dir)


# --- strict typing: coercion and nonpositive rejection ---


@pytest.mark.parametrize("unsafe", [True, 1.0, "24", 0, -1])
def test_training_months_rejects_coercion_and_nonpositive_values(unsafe: object) -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(valid_policy() | {"minimum_training_months": unsafe})


@pytest.mark.parametrize(
    "field_name",
    [
        "fold_months",
        "final_holdout_months",
        "minimum_oos_round_trips",
        "maximum_interaction_candidates_per_strategy",
    ],
)
@pytest.mark.parametrize("unsafe", [True, 1.0, "1", 0, -1])
def test_other_strict_positive_int_fields_reject_coercion_and_nonpositive(
    field_name: str, unsafe: object
) -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(valid_policy() | {field_name: unsafe})


def test_worker_count_accepts_null_or_positive_int() -> None:
    config = ValidationConfig.model_validate(valid_policy() | {"worker_count": 5})
    assert config.worker_count == 5


@pytest.mark.parametrize("unsafe", [0, -1, True, 1.0, "5"])
def test_worker_count_rejects_nonpositive_or_coerced_values(unsafe: object) -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(valid_policy() | {"worker_count": unsafe})


def test_validation_config_frozen_rejects_mutation() -> None:
    config = ValidationConfig.model_validate(valid_policy())
    with pytest.raises(ValidationError):
        config.minimum_training_months = 1


def test_validation_config_rejects_unknown_field() -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(valid_policy() | {"bogus": 1})


def test_validation_config_rejects_non_canonical_anchor() -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(
            valid_policy() | {"canonical_anchor": "2021-01-05T00:00:00Z"}
        )


def test_validation_config_rejects_naive_canonical_anchor() -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(
            valid_policy() | {"canonical_anchor": "2021-01-04T00:00:00"}
        )


def test_validation_config_rejects_unsorted_required_cost_multipliers() -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(valid_policy() | {"required_cost_multipliers": (2, 1)})


def test_validation_config_rejects_duplicate_required_cost_multipliers() -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(valid_policy() | {"required_cost_multipliers": (1, 1)})


def test_validation_config_rejects_diagnostic_multiplier_not_exceeding_required() -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(valid_policy() | {"diagnostic_cost_multipliers": (2,)})


def test_validation_config_rejects_risk_per_trade_above_one_percent() -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(
            valid_policy() | {"risk_per_trade_pct_candidates": ("0.25", "1.5")}
        )


def test_validation_config_rejects_nonpositive_profit_factor() -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(valid_policy() | {"minimum_oos_profit_factor": "0"})


def test_validation_config_rejects_drawdown_above_100() -> None:
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(valid_policy() | {"maximum_drawdown_pct": "150"})


# --- parameter spaces ---


def test_mean_reversion_space_rejects_unsorted_period() -> None:
    with pytest.raises(ValidationError):
        MeanReversionParameterSpace.model_validate(
            _mean_reversion_space(moving_average_period=(40, 10, 20, 30, 15))
        )


def test_trend_following_space_requires_slow_exceeds_every_fast() -> None:
    with pytest.raises(ValidationError):
        TrendFollowingParameterSpace.model_validate(
            _trend_following_space() | {"slow_ema_period": (75, 150, 200, 250)}
        )


def test_trend_following_space_accepts_committed_values() -> None:
    space = TrendFollowingParameterSpace.model_validate(_trend_following_space())
    assert space.atr_trail_multiple == (
        Decimal("2.0"),
        Decimal("2.5"),
        Decimal("3.0"),
        Decimal("4.0"),
    )


# --- DatasetFileEvidence / DatasetManifest shapes ---


def _file_evidence(**overrides: object) -> dict:
    from tradebot.core.timeframe import Timeframe

    data = {
        "path": "data/spy_1min.jsonl",
        "source": "alpaca",
        "feed_or_venue": "sip",
        "adjustment": "all",
        "symbol": "SPY",
        "timeframe": Timeframe.from_config("15min", "equity"),
        "first_bar": datetime(2021, 1, 4, tzinfo=UTC),
        "last_bar": datetime(2023, 1, 1, tzinfo=UTC),
        "row_count": 1000,
        "content_sha256": _VALID_HASH,
        "gap_summary": (),
        "aggregation_policy": "exclude_partial",
    }
    data.update(overrides)
    return data


def test_dataset_file_evidence_rejects_last_before_first() -> None:
    with pytest.raises(ValidationError):
        DatasetFileEvidence.model_validate(
            _file_evidence(
                first_bar=datetime(2023, 1, 1, tzinfo=UTC),
                last_bar=datetime(2021, 1, 1, tzinfo=UTC),
            )
        )


def test_dataset_file_evidence_rejects_naive_bar_timestamps() -> None:
    with pytest.raises(ValidationError):
        DatasetFileEvidence.model_validate(_file_evidence(first_bar=datetime(2021, 1, 4)))


def test_dataset_file_evidence_rejects_bad_sha256() -> None:
    with pytest.raises(ValidationError):
        DatasetFileEvidence.model_validate(_file_evidence(content_sha256="not-a-hash"))


def test_dataset_file_evidence_rejects_generic_btc_location() -> None:
    with pytest.raises(ValidationError):
        DatasetFileEvidence.model_validate(
            _file_evidence(
                path="series/btc.jsonl",
                feed_or_venue="alpaca_crypto",
                adjustment="none",
                symbol="BTC/USD",
                timeframe=Timeframe.from_config("1hour", "crypto"),
            )
        )


def test_sha256_rejects_trailing_newline() -> None:
    with pytest.raises(ValidationError):
        DatasetFileEvidence.model_validate(_file_evidence(content_sha256=_VALID_HASH + "\n"))


@pytest.mark.parametrize(
    "gap_summary",
    [("z_gap", "a_gap"), ("same_gap", "same_gap")],
)
def test_dataset_file_evidence_requires_sorted_unique_gap_summary(
    gap_summary: tuple[str, ...],
) -> None:
    with pytest.raises(ValidationError):
        DatasetFileEvidence.model_validate(_file_evidence(gap_summary=gap_summary))


def test_dataset_file_evidence_revalidates_constructed_timeframe() -> None:
    invalid_timeframe = Timeframe.model_construct(amount=0, unit="hour", anchor="calendar")
    with pytest.raises(ValidationError):
        DatasetFileEvidence.model_validate(_file_evidence(timeframe=invalid_timeframe))


def test_dataset_manifest_requires_nonempty_files() -> None:
    with pytest.raises(ValidationError):
        DatasetManifest.model_validate(
            {
                "schema_version": 1,
                "creation_boundary": datetime(2023, 1, 1, tzinfo=UTC),
                "files": (),
            }
        )


def test_dataset_manifest_rejects_creation_boundary_before_last_bar() -> None:
    with pytest.raises(ValidationError):
        DatasetManifest.model_validate(
            {
                "schema_version": 1,
                "creation_boundary": datetime(2022, 1, 1, tzinfo=UTC),
                "files": (_file_evidence(),),
            }
        )


def test_dataset_manifest_rejects_duplicate_symbol_timeframe() -> None:
    with pytest.raises(ValidationError):
        DatasetManifest.model_validate(
            {
                "schema_version": 1,
                "creation_boundary": datetime(2023, 1, 1, tzinfo=UTC),
                "files": (_file_evidence(), _file_evidence()),
            }
        )


def test_dataset_manifest_accepts_well_formed_content() -> None:
    manifest = DatasetManifest.model_validate(
        {
            "schema_version": 1,
            "creation_boundary": datetime(2023, 1, 1, tzinfo=UTC),
            "files": (_file_evidence(),),
        }
    )
    assert manifest.files[0].symbol == "SPY"


def test_dataset_manifest_revalidates_constructed_file_evidence() -> None:
    invalid_file = DatasetFileEvidence.model_construct(**_file_evidence(row_count=0))
    with pytest.raises(ValidationError):
        DatasetManifest.model_validate(
            {
                "schema_version": 1,
                "creation_boundary": datetime(2023, 1, 1, tzinfo=UTC),
                "files": (invalid_file,),
            }
        )


def test_validation_config_revalidates_constructed_nested_parameter_spaces() -> None:
    policy = ValidationConfig.model_validate(valid_policy())
    invalid_mean_reversion = policy.parameter_spaces.mean_reversion.model_copy(
        update={"moving_average_period": (0,)}
    )
    invalid_spaces = ParameterSpaces.model_construct(
        mean_reversion=invalid_mean_reversion,
        momentum_breakout=policy.parameter_spaces.momentum_breakout,
        trend_following=policy.parameter_spaces.trend_following,
    )
    with pytest.raises(ValidationError):
        ValidationConfig.model_validate(valid_policy() | {"parameter_spaces": invalid_spaces})


def test_validation_config_canonicalizes_constructed_nested_decimal_strings() -> None:
    policy = ValidationConfig.model_validate(valid_policy())
    unsafe_mean_reversion = policy.parameter_spaces.mean_reversion.model_copy(
        update={"entry_threshold_sigma": ("1.0", "2.0")}
    )
    unsafe_spaces = ParameterSpaces.model_construct(
        mean_reversion=unsafe_mean_reversion,
        momentum_breakout=policy.parameter_spaces.momentum_breakout,
        trend_following=policy.parameter_spaces.trend_following,
    )
    canonical = ValidationConfig.model_validate(
        valid_policy() | {"parameter_spaces": unsafe_spaces}
    )
    assert canonical.parameter_spaces.mean_reversion.entry_threshold_sigma == (
        Decimal("1.0"),
        Decimal("2.0"),
    )
    assert all(
        type(value) is Decimal
        for value in canonical.parameter_spaces.mean_reversion.entry_threshold_sigma
    )


def test_validation_config_canonicalizes_copied_top_level_decimal_string() -> None:
    policy = ValidationConfig.model_validate(valid_policy())
    unsafe = policy.model_copy(update={"minimum_oos_profit_factor": "1.2"})
    canonical = ValidationConfig.model_validate(unsafe)
    assert canonical.minimum_oos_profit_factor == Decimal("1.2")
    assert type(canonical.minimum_oos_profit_factor) is Decimal


# --- ValidationFold ---


def _fold(**overrides: object) -> dict:
    data = {
        "index": 0,
        "kind": "outer_oos",
        "train_start": datetime(2021, 1, 4, tzinfo=UTC),
        "train_end": datetime(2023, 1, 4, tzinfo=UTC),
        "score_start": datetime(2023, 1, 4, tzinfo=UTC),
        "score_end": datetime(2023, 7, 4, tzinfo=UTC),
    }
    data.update(overrides)
    return data


def test_validation_fold_rejects_score_start_before_train_end() -> None:
    with pytest.raises(ValidationError):
        ValidationFold.model_validate(_fold(score_start=datetime(2022, 1, 1, tzinfo=UTC)))


def test_validation_fold_rejects_nonpositive_train_interval() -> None:
    with pytest.raises(ValidationError):
        ValidationFold.model_validate(_fold(train_end=datetime(2021, 1, 4, tzinfo=UTC)))


def test_validation_fold_accepts_final_holdout_kind() -> None:
    fold = ValidationFold.model_validate(_fold(kind="final_holdout", index=5))
    assert fold.kind == "final_holdout"


# --- ParameterCandidate / ValidationRunKey / ValidationRunReceipt ---


_RUN_KEY_REPLAY_START = datetime(2020, 1, 1, tzinfo=UTC)
_RUN_KEY_REPLAY_END = datetime(2020, 6, 1, tzinfo=UTC)


def _run_key(**overrides: object) -> dict:
    payload = {
        "strategy_name": "spy_mean_reversion",
        "validation_policy_sha256": "1" * 64,
        "dataset_manifest_sha256": "2" * 64,
        "fold_sha256": "3" * 64,
        "candidate_hash": "4" * 64,
        "backtest_config_sha256": "5" * 64,
        "config_sha256": "8" * 64,
        "data_sha256": "6" * 64,
        "runtime_config_sha256": "7" * 64,
        "cost_multiplier": 1,
        "engine_version": "phase8-engine-v1",
        "provenance_version": "phase8-provenance-v1",
        "run_stage": "training",
        "replay_start": _RUN_KEY_REPLAY_START,
        "replay_end": _RUN_KEY_REPLAY_END,
        "score_start": None,
        "score_end": None,
    }
    payload.update(overrides)

    def _json_value(name: str) -> bytes:
        value = payload[name]
        if name in ("replay_start", "replay_end"):
            return b'"' + value.isoformat().encode() + b'"'
        if name in ("score_start", "score_end"):
            return b"null" if value is None else b'"' + value.isoformat().encode() + b'"'
        if name == "cost_multiplier":
            return str(value).encode()
        return b'"' + str(value).encode() + b'"'

    ordered_fields = (
        "backtest_config_sha256",
        "candidate_hash",
        "config_sha256",
        "cost_multiplier",
        "data_sha256",
        "dataset_manifest_sha256",
        "engine_version",
        "fold_sha256",
        "provenance_version",
        "replay_end",
        "replay_start",
        "run_stage",
        "runtime_config_sha256",
        "score_end",
        "score_start",
        "strategy_name",
        "validation_policy_sha256",
    )
    canonical = (
        b"{"
        + b",".join(b'"' + name.encode() + b'":' + _json_value(name) for name in ordered_fields)
        + b"}"
    )
    payload["digest"] = hashlib.sha256(canonical).hexdigest()
    return payload


def test_parameter_candidate_requires_canonical_sorted_keys() -> None:
    with pytest.raises(ValidationError):
        ParameterCandidate.model_validate(
            _candidate_data(
                parameter_values=(
                    ("moving_average_period", "20"),
                    ("entry_threshold_sigma", "1.5"),
                )
            )
        )


def test_parameter_candidate_accepts_canonical_sorted_keys() -> None:
    candidate = ParameterCandidate.model_validate(
        _candidate_data(
            parameter_values=(
                ("entry_threshold_sigma", "1.5"),
                ("moving_average_period", "20"),
            )
        )
    )
    assert len(candidate.candidate_hash) == 64


def test_parameter_candidate_rejects_alternate_well_formed_digest() -> None:
    with pytest.raises(ValidationError):
        ParameterCandidate.model_validate(_candidate_data(candidate_hash=_VALID_HASH))


def test_validation_run_key_rejects_bad_hash() -> None:
    with pytest.raises(ValidationError):
        ValidationRunKey.model_validate(_run_key(candidate_hash="short"))


def test_validation_run_key_binds_every_authoritative_input() -> None:
    run_key = ValidationRunKey.model_validate(_run_key())
    assert run_key.validation_policy_sha256 == "1" * 64
    assert run_key.dataset_manifest_sha256 == "2" * 64
    assert run_key.fold_sha256 == "3" * 64
    assert run_key.candidate_hash == "4" * 64
    assert run_key.backtest_config_sha256 == "5" * 64
    assert run_key.config_sha256 == "8" * 64
    assert run_key.data_sha256 == "6" * 64
    assert run_key.runtime_config_sha256 == "7" * 64
    assert run_key.engine_version == "phase8-engine-v1"
    assert run_key.provenance_version == "phase8-provenance-v1"


def test_validation_run_key_rejects_noncanonical_digest() -> None:
    with pytest.raises(ValidationError):
        ValidationRunKey.model_validate(_run_key() | {"digest": _VALID_HASH})


# --- Phase 9 Packet B v6a remediation, invariant (A): ValidationRunKey
# canonically binds run_stage/replay_start/replay_end/score_start/score_end
# so a training/inner-validation replay and a protected outer-OOS/final-
# holdout replay of the identical candidate/fold/cost-multiplier can never
# alias on the same digest. ---


def _scored_run_key(**overrides: object) -> dict:
    fields: dict[str, object] = {
        "run_stage": "outer_oos",
        "score_start": _RUN_KEY_REPLAY_START + timedelta(days=30),
        "score_end": _RUN_KEY_REPLAY_END,
    }
    fields.update(overrides)
    return _run_key(**fields)


def test_validation_run_key_binds_run_stage_and_replay_window() -> None:
    run_key = ValidationRunKey.model_validate(_run_key())
    assert run_key.run_stage == "training"
    assert run_key.replay_start == _RUN_KEY_REPLAY_START
    assert run_key.replay_end == _RUN_KEY_REPLAY_END
    assert run_key.score_start is None
    assert run_key.score_end is None


def test_training_and_outer_oos_run_keys_never_alias_on_identical_other_fields() -> None:
    """A training-window-only replay and a protected outer-OOS replay of the
    exact same candidate/fold/cost-multiplier/engine/provenance must never
    collide on the same digest -- without run_stage/replay/score binding,
    every other ValidationRunKey field would be identical between them."""
    training_key = ValidationRunKey.model_validate(_run_key())
    outer_oos_key = ValidationRunKey.model_validate(_scored_run_key())
    assert training_key.digest != outer_oos_key.digest


def test_outer_oos_and_final_holdout_run_keys_never_alias() -> None:
    outer_oos_key = ValidationRunKey.model_validate(_scored_run_key())
    holdout_key = ValidationRunKey.model_validate(_scored_run_key(run_stage="final_holdout"))
    assert outer_oos_key.digest != holdout_key.digest


def test_different_score_windows_never_alias_on_the_same_replay_window() -> None:
    first = ValidationRunKey.model_validate(_scored_run_key())
    second = ValidationRunKey.model_validate(
        _scored_run_key(score_start=_RUN_KEY_REPLAY_START + timedelta(days=60))
    )
    assert first.digest != second.digest


def test_validation_run_key_rejects_score_window_on_training_stage() -> None:
    with pytest.raises(ValidationError):
        ValidationRunKey.model_validate(
            _run_key(
                score_start=_RUN_KEY_REPLAY_START + timedelta(days=30),
                score_end=_RUN_KEY_REPLAY_END,
            )
        )


def test_validation_run_key_requires_score_window_on_outer_oos_stage() -> None:
    with pytest.raises(ValidationError):
        ValidationRunKey.model_validate(_run_key(run_stage="outer_oos"))


def test_validation_run_key_requires_score_window_on_final_holdout_stage() -> None:
    with pytest.raises(ValidationError):
        ValidationRunKey.model_validate(_run_key(run_stage="final_holdout"))


def test_validation_run_key_rejects_score_window_outside_replay_window() -> None:
    with pytest.raises(ValidationError):
        ValidationRunKey.model_validate(
            _scored_run_key(score_end=_RUN_KEY_REPLAY_END + timedelta(days=1))
        )


def test_validation_run_key_rejects_half_open_score_window() -> None:
    with pytest.raises(ValidationError):
        ValidationRunKey.model_validate(_scored_run_key(score_end=None))


def test_validation_run_key_rejects_replay_end_not_after_replay_start() -> None:
    with pytest.raises(ValidationError):
        ValidationRunKey.model_validate(_run_key(replay_end=_RUN_KEY_REPLAY_START))


def test_validation_run_key_rejects_naive_replay_start() -> None:
    with pytest.raises(ValidationError):
        ValidationRunKey.model_validate(
            _run_key(replay_start=_RUN_KEY_REPLAY_START.replace(tzinfo=None))
        )


def test_validation_run_receipt_uses_digest_derived_relative_run_dir() -> None:
    run_key = ValidationRunKey.model_validate(_run_key())
    receipt = ValidationRunReceipt.model_validate(
        {
            "run_key": run_key,
            "run_dir": Path("runs") / run_key.digest,
            "result_hash": _VALID_HASH,
        }
    )
    assert receipt.run_dir == Path("runs") / run_key.digest
    assert receipt.model_dump(mode="json")["run_dir"] == f"runs/{run_key.digest}"


def test_validation_run_receipt_rejects_nondeterministic_run_dir() -> None:
    run_key = ValidationRunKey.model_validate(_run_key())
    with pytest.raises(ValidationError):
        ValidationRunReceipt.model_validate(
            {
                "run_key": run_key,
                "run_dir": Path("machine-specific") / run_key.digest,
                "result_hash": _VALID_HASH,
            }
        )


def test_validation_run_receipt_revalidates_constructed_run_key() -> None:
    valid_run_key = ValidationRunKey.model_validate(_run_key())
    invalid_run_key = valid_run_key.model_copy(update={"cost_multiplier": 0})
    with pytest.raises(ValidationError):
        ValidationRunReceipt.model_validate(
            {
                "run_key": invalid_run_key,
                "run_dir": Path("runs") / valid_run_key.digest,
                "result_hash": _VALID_HASH,
            }
        )


# --- StrategyValidationVerdict ---


def _verdict(**overrides: object) -> dict:
    data = {
        "strategy_name": "spy_mean_reversion",
        "classification": "insufficient_evidence",
        "selected_candidate": None,
        "reasons": ("fewer than 100 OOS round trips",),
    }
    data.update(overrides)
    return data


def test_verdict_requires_candidate_when_eligible() -> None:
    with pytest.raises(ValidationError):
        StrategyValidationVerdict.model_validate(
            _verdict(classification="eligible_for_gate_a_review")
        )


def test_verdict_rejects_candidate_when_not_eligible() -> None:
    candidate = ParameterCandidate.model_validate(_candidate_data())
    with pytest.raises(ValidationError):
        StrategyValidationVerdict.model_validate(
            _verdict(classification="insufficient_evidence", selected_candidate=candidate)
        )


def test_verdict_accepts_park_with_no_candidate() -> None:
    verdict = StrategyValidationVerdict.model_validate(_verdict(classification="park"))
    assert verdict.classification is StrategyTechnicalClassification.PARK


def test_verdict_accepts_park_with_selected_candidate() -> None:
    candidate = ParameterCandidate.model_validate(_candidate_data())
    verdict = StrategyValidationVerdict.model_validate(
        _verdict(classification="park", selected_candidate=candidate)
    )
    assert verdict.selected_candidate == candidate


@pytest.mark.parametrize(
    "reasons",
    [("z_reason", "a_reason"), ("same_reason", "same_reason")],
)
def test_verdict_requires_sorted_unique_reasons(reasons: tuple[str, ...]) -> None:
    with pytest.raises(ValidationError):
        StrategyValidationVerdict.model_validate(_verdict(reasons=reasons))


def test_verdict_revalidates_constructed_selected_candidate() -> None:
    invalid_candidate = ParameterCandidate.model_construct(
        strategy_type="mean_reversion",
        parameter_values=(("moving_average_period", "20"),),
        candidate_hash="short",
    )
    with pytest.raises(ValidationError):
        StrategyValidationVerdict.model_validate(
            _verdict(classification="park", selected_candidate=invalid_candidate)
        )


def test_verdict_has_no_wall_clock_field_in_canonical_bytes() -> None:
    verdict = StrategyValidationVerdict.model_validate(_verdict(classification="park"))
    assert "evaluated_at" not in verdict.model_dump(mode="json")
    with pytest.raises(ValidationError):
        StrategyValidationVerdict.model_validate(
            _verdict(classification="park") | {"evaluated_at": datetime(2030, 1, 1, tzinfo=UTC)}
        )


# --- purity: no broker/env/network/sqlite/risk/execution import ---


def test_validation_models_module_has_no_forbidden_import_surface() -> None:
    import ast

    path = (
        Path(__file__).resolve().parents[2]
        / "src"
        / "tradebot"
        / "backtest"
        / "validation_models.py"
    )
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
    forbidden_roots = {
        "alpaca",
        "os",
        "socket",
        "sqlite3",
        "requests",
        "httpx",
        "urllib",
        "tradebot.brokers",
        "tradebot.execution",
        "tradebot.risk",
    }
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert offenders == [], f"validation_models.py has a forbidden import: {offenders}"


# --- python -O: validation must not rely on stripped assert statements ---


def test_validation_config_semantic_validation_survives_python_optimized_mode() -> None:
    import subprocess
    import sys
    import textwrap

    script = textwrap.dedent(f"""
        import sys
        sys.path.insert(0, {str(Path(__file__).resolve().parents[2] / "src")!r})
        from pathlib import Path
        from pydantic import ValidationError
        from tradebot.backtest.validation_models import ValidationConfig, load_validation_config

        config = load_validation_config(Path({str(CONFIG_DIR)!r}))
        assert config.minimum_training_months == 24

        try:
            ValidationConfig.model_validate(config.model_dump() | {{"minimum_training_months": 0}})
        except ValidationError:
            print("OK")
        else:
            raise SystemExit("nonpositive minimum_training_months was accepted")
        """)
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


# --- Task 6 (Packet B): InnerValidationEvidence/StrategyValidationEvidence
# additive evidence DTOs ---

from tradebot.backtest.validation_models import (  # noqa: E402
    InnerValidationEvidence,
    StrategyValidationEvidence,
)


def _inner_candidate() -> ParameterCandidate:
    return ParameterCandidate(
        strategy_type="mean_reversion",
        parameter_values=(("moving_average_period", "20"),),
        candidate_hash=hashlib.sha256(
            json.dumps(
                {
                    "parameter_values": [["moving_average_period", "20"]],
                    "strategy_type": "mean_reversion",
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest(),
    )


def test_inner_validation_evidence_has_no_outer_oos_or_holdout_field() -> None:
    field_names = " ".join(InnerValidationEvidence.model_fields).lower()
    assert "outer_oos" not in field_names
    assert "holdout" not in field_names


def test_inner_validation_evidence_accepts_valid_evidence() -> None:
    evidence = InnerValidationEvidence(
        candidate=_inner_candidate(),
        net_profit=Decimal("100"),
        profit_factor=Decimal("1.4"),
        max_drawdown_pct=Decimal("5.0"),
        round_trip_count=42,
        distance_to_baseline=Decimal("1"),
    )
    assert evidence.round_trip_count == 42


def test_inner_validation_evidence_rejects_nonpositive_profit_factor() -> None:
    with pytest.raises(ValidationError):
        InnerValidationEvidence(
            candidate=_inner_candidate(),
            net_profit=Decimal("100"),
            profit_factor=Decimal("0"),
            max_drawdown_pct=None,
            round_trip_count=1,
            distance_to_baseline=Decimal("0"),
        )


def test_inner_validation_evidence_rejects_negative_distance() -> None:
    with pytest.raises(ValidationError):
        InnerValidationEvidence(
            candidate=_inner_candidate(),
            net_profit=Decimal("100"),
            profit_factor=None,
            max_drawdown_pct=None,
            round_trip_count=1,
            distance_to_baseline=Decimal("-1"),
        )


def _strategy_validation_evidence(**overrides: object) -> StrategyValidationEvidence:
    fields: dict[str, object] = dict(
        strategy_name="spy_mean_reversion",
        strategy_type="mean_reversion",
        selected_candidate=_inner_candidate(),
        has_sufficient_history=True,
        has_profitable_neighborhood=True,
        has_hidden_control_activation=False,
        minimum_oos_round_trips=100,
        minimum_profit_factor=Decimal("1.2"),
        maximum_drawdown_pct=Decimal("10.0"),
        outer_oos_round_trip_count=150,
        outer_oos_net_profit_1x=Decimal("1000"),
        outer_oos_net_profit_2x=Decimal("500"),
        outer_oos_profit_factor_1x=Decimal("1.5"),
        outer_oos_profit_factor_2x=Decimal("1.3"),
        outer_oos_max_drawdown_pct=Decimal("5.0"),
        holdout_round_trip_count=50,
        holdout_net_profit_1x=Decimal("300"),
        holdout_net_profit_2x=Decimal("150"),
        holdout_profit_factor_1x=Decimal("1.4"),
        holdout_profit_factor_2x=Decimal("1.25"),
        holdout_max_drawdown_pct=Decimal("4.0"),
    )
    fields.update(overrides)
    return StrategyValidationEvidence(**fields)


def test_strategy_validation_evidence_accepts_valid_content() -> None:
    evidence = _strategy_validation_evidence()
    assert evidence.strategy_name == "spy_mean_reversion"


def test_strategy_validation_evidence_rejects_mismatched_candidate_strategy_type() -> None:
    mismatched = ParameterCandidate(
        strategy_type="momentum_breakout",
        parameter_values=(("breakout_period", "20"),),
        candidate_hash=hashlib.sha256(
            json.dumps(
                {
                    "parameter_values": [["breakout_period", "20"]],
                    "strategy_type": "momentum_breakout",
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest(),
    )
    with pytest.raises(ValidationError):
        _strategy_validation_evidence(selected_candidate=mismatched)


def test_strategy_validation_evidence_rejects_drawdown_ceiling_above_100() -> None:
    with pytest.raises(ValidationError):
        _strategy_validation_evidence(maximum_drawdown_pct=Decimal("150"))


def test_strategy_validation_evidence_rejects_nonpositive_min_profit_factor() -> None:
    with pytest.raises(ValidationError):
        _strategy_validation_evidence(minimum_profit_factor=Decimal("0"))


def test_strategy_validation_evidence_allows_undefined_profit_factor_and_drawdown() -> None:
    evidence = _strategy_validation_evidence(
        outer_oos_profit_factor_1x=None, holdout_max_drawdown_pct=None
    )
    assert evidence.outer_oos_profit_factor_1x is None
    assert evidence.holdout_max_drawdown_pct is None


# --- Phase 9 Packet B remediation: strictly-additive *_3x diagnostic fields ---


def test_strategy_validation_evidence_3x_fields_default_to_none() -> None:
    evidence = _strategy_validation_evidence()
    assert evidence.outer_oos_net_profit_3x is None
    assert evidence.outer_oos_profit_factor_3x is None
    assert evidence.holdout_net_profit_3x is None
    assert evidence.holdout_profit_factor_3x is None


def test_strategy_validation_evidence_accepts_defined_3x_diagnostics() -> None:
    evidence = _strategy_validation_evidence(
        outer_oos_net_profit_3x=Decimal("10"),
        outer_oos_profit_factor_3x=Decimal("1.1"),
        holdout_net_profit_3x=Decimal("-5"),
        holdout_profit_factor_3x=Decimal("0.9"),
    )
    assert evidence.outer_oos_net_profit_3x == Decimal("10")
    assert evidence.holdout_profit_factor_3x == Decimal("0.9")


def test_strategy_validation_evidence_rejects_nonpositive_3x_profit_factor() -> None:
    with pytest.raises(ValidationError):
        _strategy_validation_evidence(outer_oos_profit_factor_3x=Decimal("0"))
    with pytest.raises(ValidationError):
        _strategy_validation_evidence(holdout_profit_factor_3x=Decimal("-1"))


def test_classify_strategy_ignores_3x_diagnostics_entirely() -> None:
    """The design doc's diagnostic-cost-multiplier policy: 3x figures are
    purely informational and must never change a technical verdict --
    proven directly against the real classify_strategy call path, not
    merely by field-shape inspection."""
    from tradebot.backtest.validation_report import classify_strategy

    baseline = classify_strategy(_strategy_validation_evidence())
    with_bad_3x = classify_strategy(
        _strategy_validation_evidence(
            outer_oos_net_profit_3x=Decimal("-999999"),
            outer_oos_profit_factor_3x=Decimal("0.01"),
            holdout_net_profit_3x=Decimal("-999999"),
            holdout_profit_factor_3x=Decimal("0.01"),
        )
    )
    assert baseline.classification == with_bad_3x.classification
    assert baseline.reasons == with_bad_3x.reasons
