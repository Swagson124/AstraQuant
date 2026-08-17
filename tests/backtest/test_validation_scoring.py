"""Phase 9 Packet B v6a/v6c remediation: focused scoring/cache/control-
evidence/selection tests that exercise real production seams across module
boundaries (never touching `tests/backtest/test_phase9_e2e.py`, the broad
all-five E2E proof, which remains out of this packet's scope).

Covers:
- invariant (A): `ValidationRunKey`/`ValidationRunner` never alias a
  training-window replay and a protected outer-OOS replay of the identical
  candidate/fold/cost-multiplier onto the same cached run directory --
  proven against the real `ValidationRunner` + a genuine
  `scripts/run_backtest.py` subprocess, not merely at the model layer
  (`test_validation_models.py` already covers the model layer directly).
- invariant (E): `scripts.run_validation._aggregate_has_hidden_control_
  activation` gates on every required cost multiplier (never only the base
  1x scenario) while a purely diagnostic multiplier never gates.
- Phase 9 Packet B v6c remediation, invariant (3): `_plan_inner_folds`
  produces a genuine, deterministic, non-overlapping nested inner
  walk-forward split wholly inside one outer fold's own training window,
  and fails closed (returns empty) when no valid inner split exists.
"""

from __future__ import annotations

import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from scripts.run_validation import _aggregate_has_hidden_control_activation, _plan_inner_folds
from tradebot.backtest.artifacts import BacktestRunProvenance
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.folds import _shift_months
from tradebot.backtest.validation_models import ValidationFold
from tradebot.backtest.validation_runner import (
    ValidationRunner,
    ValidationRunRequest,
    build_validation_run_key,
    hash_config_file,
    hash_materialized_data,
    hash_runtime_config_dir,
)
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config, load_settings

NOW = datetime(2026, 1, 2, 14, 30, tzinfo=UTC)


def _default_provenance() -> BacktestRunProvenance:
    return BacktestRunProvenance(
        settings=load_settings(DEFAULT_CONFIG_DIR),
        risk_config=load_risk_config(DEFAULT_CONFIG_DIR),
        strategy_configs=(),
    )


def _bar_payload(symbol: str, index: int) -> dict:
    start = NOW + timedelta(minutes=index)
    return {
        "symbol": symbol,
        "timeframe": {"amount": 1, "unit": "minute", "anchor": "calendar"},
        "start": start.isoformat(),
        "end": (start + timedelta(minutes=1)).isoformat(),
        "open": 100.0,
        "high": 101.0,
        "low": 99.0,
        "close": 100.5,
        "volume": 1000.0,
    }


def _write_bars(tmp_path: Path, name: str, count: int, symbol: str = "SPY") -> Path:
    path = tmp_path / name
    payloads = [_bar_payload(symbol, i) for i in range(count)]
    path.write_text("\n".join(json.dumps(p) for p in payloads) + "\n", encoding="utf-8")
    return path


def _runtime_config_dir(tmp_path: Path, name: str = "runtime-config") -> Path:
    config_dir = tmp_path / name
    (config_dir / "strategies").mkdir(parents=True)
    (config_dir / "settings.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    (config_dir / "risk.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    return config_dir


class TestTrainingAndOuterOosRunsNeverAlias:
    """Phase 9 Packet B v6a remediation, invariant (A): a training-window-
    only replay and a protected outer-OOS replay of the identical
    candidate/fold/cost-multiplier must be scheduled, cached, and reported
    as two genuinely distinct runs -- proven end to end against the real
    `ValidationRunner` + a genuine `scripts/run_backtest.py` subprocess."""

    def test_real_runner_produces_two_distinct_run_dirs_never_one_aliased_run(
        self, tmp_path: Path
    ) -> None:
        inputs_dir = tmp_path / "inputs"
        inputs_dir.mkdir()
        config_path = inputs_dir / "config.yaml"
        config_path.write_text(yaml.safe_dump({"starting_cash": "10000.00"}), encoding="utf-8")
        data_path = _write_bars(inputs_dir, "data.jsonl", 5)
        runtime_dir = _runtime_config_dir(inputs_dir)
        backtest_config = BacktestConfig.model_validate(
            yaml.safe_load(config_path.read_text(encoding="utf-8"))
        )
        provenance = _default_provenance()

        replay_start = NOW
        replay_end = NOW + timedelta(minutes=5)
        score_start = NOW + timedelta(minutes=1)
        score_end = NOW + timedelta(minutes=4)
        config_sha256 = hash_config_file(config_path)
        data_sha256 = hash_materialized_data((data_path,))
        runtime_config_sha256 = hash_runtime_config_dir(runtime_dir)

        training_key = build_validation_run_key(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=backtest_config,
            config_sha256=config_sha256,
            data_sha256=data_sha256,
            runtime_config_sha256=runtime_config_sha256,
            cost_multiplier=1,
            provenance=provenance,
            run_stage="training",
            replay_start=replay_start,
            replay_end=replay_end,
        )
        outer_oos_key = build_validation_run_key(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=backtest_config,
            config_sha256=config_sha256,
            data_sha256=data_sha256,
            runtime_config_sha256=runtime_config_sha256,
            cost_multiplier=1,
            provenance=provenance,
            run_stage="outer_oos",
            replay_start=replay_start,
            replay_end=replay_end,
            score_start=score_start,
            score_end=score_end,
        )
        assert training_key.digest != outer_oos_key.digest

        training_request = ValidationRunRequest(
            run_key=training_key,
            config_path=config_path,
            data_paths=(data_path,),
            runtime_config_dir=runtime_dir,
        )
        outer_oos_request = ValidationRunRequest(
            run_key=outer_oos_key,
            config_path=config_path,
            data_paths=(data_path,),
            runtime_config_dir=runtime_dir,
            score_start=score_start,
            score_end=score_end,
        )

        runner = ValidationRunner(
            tmp_path / "out", max_workers=2, executor_factory=lambda: ThreadPoolExecutor(2)
        )
        receipts = runner.run((training_request, outer_oos_request))

        assert len(receipts) == 2
        run_dirs = {receipt.run_dir for receipt in receipts}
        assert len(run_dirs) == 2

        training_receipt = next(r for r in receipts if r.run_key.digest == training_key.digest)
        outer_oos_receipt = next(r for r in receipts if r.run_key.digest == outer_oos_key.digest)

        def _equity_count(receipt) -> int:
            run_dir = tmp_path / "out" / receipt.run_dir
            lines = (run_dir / "equity_curve.jsonl").read_text(encoding="utf-8").splitlines()
            return len([line for line in lines if line.strip()])

        # The training run's own equity curve spans the full replay window;
        # the outer-OOS run's own equity curve is scoped to the narrower
        # score window -- genuinely different evidence, never one run's
        # output silently masquerading as the other's.
        assert _equity_count(training_receipt) > _equity_count(outer_oos_receipt) > 0


class TestAggregateHasHiddenControlActivation:
    """Phase 9 Packet B v6a remediation, invariant (E): a genuine control
    activation at *any* required cost multiplier must gate eligibility --
    never only the base 1x scenario -- while a purely diagnostic multiplier
    never gates."""

    def _fold(self, index: int) -> ValidationFold:
        return ValidationFold(
            index=index,
            kind="outer_oos",
            train_start=NOW - timedelta(days=60),
            train_end=NOW - timedelta(days=30),
            score_start=NOW - timedelta(days=30),
            score_end=NOW,
        )

    def _verified(self, *, has_activation: bool) -> SimpleNamespace:
        activations = ("some-activation",) if has_activation else ()
        return SimpleNamespace(metrics=SimpleNamespace(control_activations=activations))

    def test_activation_only_at_2x_still_gates_when_2x_is_required(self) -> None:
        fold = self._fold(0)
        request_1x = SimpleNamespace(run_key=SimpleNamespace(digest="digest-1x"))
        request_2x = SimpleNamespace(run_key=SimpleNamespace(digest="digest-2x"))
        outer_holdout_requests = {
            ("outer_oos", 1, fold.index): request_1x,
            ("outer_oos", 2, fold.index): request_2x,
        }
        batch_verified = {
            "digest-1x": self._verified(has_activation=False),
            "digest-2x": self._verified(has_activation=True),
        }
        assert _aggregate_has_hidden_control_activation(
            outer_folds=(fold,),
            holdout_folds=(),
            outer_holdout_requests=outer_holdout_requests,
            batch_verified=batch_verified,
            required_cost_multipliers=(1, 2),
        )

    def test_no_activation_at_any_required_multiplier_does_not_gate(self) -> None:
        fold = self._fold(0)
        request_1x = SimpleNamespace(run_key=SimpleNamespace(digest="digest-1x"))
        request_2x = SimpleNamespace(run_key=SimpleNamespace(digest="digest-2x"))
        outer_holdout_requests = {
            ("outer_oos", 1, fold.index): request_1x,
            ("outer_oos", 2, fold.index): request_2x,
        }
        batch_verified = {
            "digest-1x": self._verified(has_activation=False),
            "digest-2x": self._verified(has_activation=False),
        }
        assert not _aggregate_has_hidden_control_activation(
            outer_folds=(fold,),
            holdout_folds=(),
            outer_holdout_requests=outer_holdout_requests,
            batch_verified=batch_verified,
            required_cost_multipliers=(1, 2),
        )

    def test_activation_only_at_a_diagnostic_multiplier_never_gates(self) -> None:
        """A purely diagnostic multiplier (e.g. 3x) is never inspected --
        only `required_cost_multipliers` gates, matching the design doc's
        diagnostic-cost-multiplier policy."""
        fold = self._fold(0)
        request_1x = SimpleNamespace(run_key=SimpleNamespace(digest="digest-1x"))
        request_3x = SimpleNamespace(run_key=SimpleNamespace(digest="digest-3x"))
        outer_holdout_requests = {
            ("outer_oos", 1, fold.index): request_1x,
            ("outer_oos", 3, fold.index): request_3x,
        }
        batch_verified = {
            "digest-1x": self._verified(has_activation=False),
            "digest-3x": self._verified(has_activation=True),
        }
        assert not _aggregate_has_hidden_control_activation(
            outer_folds=(fold,),
            holdout_folds=(),
            outer_holdout_requests=outer_holdout_requests,
            batch_verified=batch_verified,
            required_cost_multipliers=(1,),
        )

    def test_holdout_folds_are_also_inspected(self) -> None:
        outer_fold = self._fold(0)
        holdout_fold = ValidationFold(
            index=1,
            kind="final_holdout",
            train_start=NOW - timedelta(days=90),
            train_end=NOW - timedelta(days=60),
            score_start=NOW - timedelta(days=60),
            score_end=NOW - timedelta(days=30),
        )
        outer_request = SimpleNamespace(run_key=SimpleNamespace(digest="digest-outer"))
        holdout_request = SimpleNamespace(run_key=SimpleNamespace(digest="digest-holdout"))
        outer_holdout_requests = {
            ("outer_oos", 1, outer_fold.index): outer_request,
            ("holdout", 1, holdout_fold.index): holdout_request,
        }
        batch_verified = {
            "digest-outer": self._verified(has_activation=False),
            "digest-holdout": self._verified(has_activation=True),
        }
        assert _aggregate_has_hidden_control_activation(
            outer_folds=(outer_fold,),
            holdout_folds=(holdout_fold,),
            outer_holdout_requests=outer_holdout_requests,
            batch_verified=batch_verified,
            required_cost_multipliers=(1,),
        )


_ANCHOR = datetime(2021, 1, 4, tzinfo=UTC)


def _outer_fold(*, train_end: datetime) -> ValidationFold:
    return ValidationFold(
        index=0,
        kind="outer_oos",
        train_start=_ANCHOR,
        train_end=train_end,
        score_start=train_end,
        score_end=_shift_months(train_end, 1),
    )


class TestPlanInnerFolds:
    """Phase 9 Packet B v6c remediation, invariant (3)."""

    def _policy(self, **overrides: object):
        from tradebot.backtest.validation_models import ValidationConfig

        payload = yaml.safe_load(
            (DEFAULT_CONFIG_DIR / "validation.yaml").read_text(encoding="utf-8")
        )
        payload.update(overrides)
        return ValidationConfig.model_validate(payload)

    def test_committed_cadence_yields_three_non_overlapping_inner_folds(self) -> None:
        """Committed 24-month minimum training / 6-month fold cadence: the
        first outer fold's own training window (~24 months) yields exactly
        3 non-overlapping 6-month inner-OOS folds after reserving the first
        6 months as inner-training."""
        fold = _outer_fold(train_end=_shift_months(_ANCHOR, 25))
        windows = _plan_inner_folds(fold, self._policy())
        assert len(windows) == 3
        for inner_anchor, score_start, score_end in windows:
            assert inner_anchor == fold.train_start
        # Non-overlapping and contiguous: each window's own score_end is
        # the next window's own score_start.
        score_starts = [w[1] for w in windows]
        score_ends = [w[2] for w in windows]
        assert score_starts[1:] == score_ends[:-1]
        assert score_ends[-1] <= fold.train_end

    def test_every_inner_window_shares_the_identical_anchor(self) -> None:
        fold = _outer_fold(train_end=_shift_months(_ANCHOR, 25))
        windows = _plan_inner_folds(fold, self._policy())
        anchors = {w[0] for w in windows}
        assert anchors == {fold.train_start}

    def test_empty_when_outer_window_cannot_fit_one_inner_split(self) -> None:
        """A training window narrower than 2*fold_months (one inner-
        training interval plus one inner-score interval) cannot support
        even one nested inner split -- callers must fail closed."""
        fold = _outer_fold(train_end=_shift_months(_ANCHOR, 1))
        windows = _plan_inner_folds(fold, self._policy())
        assert windows == ()

    def test_scored_intervals_never_overlap_across_windows(self) -> None:
        fold = _outer_fold(train_end=_shift_months(_ANCHOR, 25))
        windows = _plan_inner_folds(fold, self._policy())
        for (_, _, end_a), (_, start_b, _) in zip(windows, windows[1:]):
            assert end_a <= start_b

    def test_deterministic_across_repeated_calls(self) -> None:
        fold = _outer_fold(train_end=_shift_months(_ANCHOR, 25))
        policy = self._policy()
        assert _plan_inner_folds(fold, policy) == _plan_inner_folds(fold, policy)


class TestBuildRequestSourceConfigDir:
    """Phase 9 Packet B v6c remediation: `_build_request` must materialize
    `settings.yaml`/`risk.yaml` from the caller-supplied `source_config_dir`
    (never silently falling back to `DEFAULT_CONFIG_DIR`), and must derive
    this request's own `BacktestRunProvenance`/`run_key` identity from the
    actual generated per-candidate `runtime_dir` -- never a single shared
    provenance loaded once from the outer `source_config_dir`, which would
    carry every strategy config found there instead of only this one
    candidate's own materialized strategy."""

    def _custom_source_config_dir(self, tmp_path: Path) -> Path:
        """A local runtime-config root distinct from `DEFAULT_CONFIG_DIR`:
        its own `settings.yaml` carries one byte of drift, and its own
        `strategies/` directory carries every real committed strategy file
        (never just `spy_mean_reversion`'s own) -- proving both that
        materialization pulls from *this* directory and that provenance/
        identity is never polluted by its extra strategies."""
        source_dir = tmp_path / "custom-source"
        source_dir.mkdir()
        (source_dir / "settings.yaml").write_text(
            (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8")
            + "\n# custom-source-marker\n",
            encoding="utf-8",
        )
        (source_dir / "risk.yaml").write_text(
            (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8"), encoding="utf-8"
        )
        strategies_dir = source_dir / "strategies"
        strategies_dir.mkdir()
        for strategy_path in (DEFAULT_CONFIG_DIR / "strategies").glob("*.yaml"):
            (strategies_dir / strategy_path.name).write_text(
                strategy_path.read_text(encoding="utf-8"), encoding="utf-8"
            )
        return source_dir

    def _request(self, tmp_path: Path, *, source_config_dir: Path):
        from scripts.run_validation import _build_request
        from tradebot.backtest.optimizer import build_one_factor_candidates
        from tradebot.backtest.validation_models import (
            DatasetFileEvidence,
            DatasetManifest,
            ValidationConfig,
        )
        from tradebot.core.config import StrategyConfig
        from tradebot.core.timeframe import Timeframe

        policy = ValidationConfig.model_validate(
            yaml.safe_load((DEFAULT_CONFIG_DIR / "validation.yaml").read_text(encoding="utf-8"))
        )
        strategy_config = StrategyConfig.model_validate(
            yaml.safe_load(
                (DEFAULT_CONFIG_DIR / "strategies" / "spy_mean_reversion.yaml").read_text(
                    encoding="utf-8"
                )
            )
        )
        candidate = build_one_factor_candidates(strategy_config, policy)[0]
        fold = ValidationFold(
            index=0,
            kind="outer_oos",
            train_start=NOW - timedelta(days=60),
            train_end=NOW - timedelta(days=30),
            score_start=NOW - timedelta(days=30),
            score_end=NOW,
        )
        data_path = _write_bars(tmp_path, "spy-data.jsonl", 1, symbol="SPY")
        manifest = DatasetManifest.model_validate(
            {
                "schema_version": 1,
                "creation_boundary": (NOW + timedelta(days=1)).isoformat(),
                "local_root": tmp_path,
                "files": [
                    DatasetFileEvidence(
                        path="spy-data.jsonl",
                        source="alpaca",
                        feed_or_venue="sip",
                        adjustment="all",
                        symbol="SPY",
                        timeframe=Timeframe.from_config("15min", "equity"),
                        first_bar=NOW,
                        last_bar=NOW + timedelta(minutes=1),
                        row_count=1,
                        content_sha256=hash_materialized_data((data_path,)),
                        gap_summary=(),
                        aggregation_policy="exclude_partial",
                    ).model_dump(mode="json")
                ],
            }
        )
        base_backtest_config = BacktestConfig()
        work_dir = tmp_path / "work"
        work_dir.mkdir()
        return _build_request(
            strategy_name=strategy_config.name,
            candidate=candidate,
            fold=fold,
            run_stage="training",
            window_start=fold.train_start,
            window_end=fold.train_end,
            cost_multiplier=1,
            base_backtest_config=base_backtest_config,
            strategy_config=strategy_config,
            dataset_manifest=manifest,
            policy_sha256="a" * 64,
            manifest_sha256="b" * 64,
            source_config_dir=source_config_dir,
            work_dir=work_dir,
        )

    def test_materializes_settings_from_the_supplied_source_config_dir(
        self, tmp_path: Path
    ) -> None:
        source_dir = self._custom_source_config_dir(tmp_path)
        request = self._request(tmp_path, source_config_dir=source_dir)

        materialized_settings = (request.runtime_config_dir / "settings.yaml").read_text(
            encoding="utf-8"
        )
        assert materialized_settings == (source_dir / "settings.yaml").read_text(encoding="utf-8")
        assert materialized_settings != (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(
            encoding="utf-8"
        )

    def test_derives_provenance_from_the_generated_runtime_dir_not_the_outer_source_dir(
        self, tmp_path: Path
    ) -> None:
        """`source_dir`'s own `strategies/` carries every real committed
        strategy file, but the generated per-candidate `runtime_dir` only
        ever carries one -- proven by showing this request's own
        `provenance_version` matches `_load_provenance` on the actual
        generated `runtime_config_dir`, never `_load_provenance` on the
        outer `source_dir` itself (which would carry every strategy config
        found there instead)."""
        from scripts.run_validation import _load_provenance
        from tradebot.backtest.validation_runner import _provenance_version

        source_dir = self._custom_source_config_dir(tmp_path)
        request = self._request(tmp_path, source_config_dir=source_dir)

        generated_provenance = _load_provenance(request.runtime_config_dir)
        outer_provenance = _load_provenance(source_dir)
        assert request.run_key.provenance_version == _provenance_version(generated_provenance)
        assert request.run_key.provenance_version != _provenance_version(outer_provenance)


class TestSnapshotDatasetSourceFiles:
    """Phase 9 Packet B v6c remediation: `_snapshot_dataset_source_files`
    must independently re-verify each authoritative source file's own
    content_sha256 at the exact moment it is read for snapshotting -- never
    trusting `verify_dataset_manifest`'s own earlier pass alone -- so a
    source mutation landing between that earlier verification and this
    snapshot copy is rejected, never silently accepted into the immutable
    per-run snapshot every fold-scoped slice is later cut from."""

    def _manifest(self, tmp_path: Path) -> tuple:
        from tradebot.backtest.validation_models import DatasetFileEvidence, DatasetManifest
        from tradebot.core.timeframe import Timeframe

        source_root = tmp_path / "source"
        (source_root / "series").mkdir(parents=True)
        data_path = source_root / "series" / "spy.jsonl"
        data_path.write_text('{"symbol": "SPY"}\n', encoding="utf-8")
        content_sha256 = hashlib.sha256(data_path.read_bytes()).hexdigest()
        manifest = DatasetManifest.model_validate(
            {
                "schema_version": 1,
                "creation_boundary": (NOW + timedelta(days=1)).isoformat(),
                "local_root": source_root,
                "files": [
                    DatasetFileEvidence(
                        path="series/spy.jsonl",
                        source="alpaca",
                        feed_or_venue="sip",
                        adjustment="all",
                        symbol="SPY",
                        timeframe=Timeframe.from_config("15min", "equity"),
                        first_bar=NOW,
                        last_bar=NOW + timedelta(minutes=1),
                        row_count=1,
                        content_sha256=content_sha256,
                        gap_summary=(),
                        aggregation_policy="exclude_partial",
                    ).model_dump(mode="json")
                ],
            }
        )
        return manifest, data_path

    def test_snapshots_verified_bytes_into_the_destination_root(self, tmp_path: Path) -> None:
        from scripts.run_validation import _snapshot_dataset_source_files

        manifest, data_path = self._manifest(tmp_path)
        destination_root = tmp_path / "snapshot"

        snapshotted = _snapshot_dataset_source_files(manifest, destination_root)

        snapshot_path = destination_root / "series" / "spy.jsonl"
        assert snapshot_path.read_bytes() == data_path.read_bytes()
        assert snapshotted.local_root == destination_root

    def test_rejects_a_source_file_mutated_after_manifest_construction(
        self, tmp_path: Path
    ) -> None:
        """A source mutation landing between `verify_dataset_manifest`'s own
        earlier pass and this snapshot copy -- the exact TOCTOU window this
        remediation closes -- must be rejected, never silently copied into
        the immutable per-run snapshot."""
        from scripts.run_validation import _snapshot_dataset_source_files
        from tradebot.backtest.dataset import DatasetIntegrityError

        manifest, data_path = self._manifest(tmp_path)
        data_path.write_text('{"symbol": "SPY", "tampered": true}\n', encoding="utf-8")
        destination_root = tmp_path / "snapshot"

        with pytest.raises(DatasetIntegrityError, match="content_sha256"):
            _snapshot_dataset_source_files(manifest, destination_root)
        assert not (destination_root / "series" / "spy.jsonl").exists()
