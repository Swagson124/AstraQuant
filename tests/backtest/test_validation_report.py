"""Tests for tradebot.backtest.validation_report (Phase 9 Task 6, Phase 9
Packet B: canonical report authentication, canonical selection_trace.jsonl,
and the durable content-addressed final-holdout seal)."""

from __future__ import annotations

import hashlib
import json
import multiprocessing
from decimal import Decimal
from pathlib import Path

import pytest

from tradebot.backtest.artifact_reader import ArtifactIntegrityError
from tradebot.backtest.validation_models import (
    DatasetManifest,
    ParameterCandidate,
    StrategyTechnicalClassification,
    StrategyValidationEvidence,
    ValidationConfig,
    ValidationFold,
    ValidationRunKey,
    ValidationRunReceipt,
    _validation_run_key_digest,
    load_validation_config,
)
from tradebot.backtest.validation_report import (
    _fold_identity_sha256,
    _model_identity_sha256,
    classify_strategy,
    write_phase9_reports,
)
from tradebot.backtest.validation_runner import validation_terminal_authority_sha256
from tradebot.core.config import DEFAULT_CONFIG_DIR


@pytest.fixture(autouse=True)
def _structural_report_tests_do_not_require_phase8_artifact_fixtures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep DTO/report-shape tests focused; real E2E exercises byte authority."""
    import tradebot.backtest.validation_report as report_module

    monkeypatch.setattr(report_module, "_authenticate_artifact_evidence", lambda **_kwargs: None)


def _build_candidate() -> ParameterCandidate:
    from tradebot.backtest.validation_models import _parameter_candidate_hash

    parameter_values = (
        ("entry_threshold_sigma", "1.5"),
        ("moving_average_period", "20"),
        ("stop_atr_multiple", "2.0"),
        ("stop_atr_period", "14"),
    )
    candidate_hash = _parameter_candidate_hash("mean_reversion", parameter_values)
    return ParameterCandidate(
        strategy_type="mean_reversion",
        parameter_values=parameter_values,
        candidate_hash=candidate_hash,
    )


_CANDIDATE = _build_candidate()


def _build_alternate_candidate() -> ParameterCandidate:
    from tradebot.backtest.validation_models import _parameter_candidate_hash

    parameter_values = (
        ("entry_threshold_sigma", "1.6"),
        ("moving_average_period", "20"),
        ("stop_atr_multiple", "2.0"),
        ("stop_atr_period", "14"),
    )
    return ParameterCandidate(
        strategy_type="mean_reversion",
        parameter_values=parameter_values,
        candidate_hash=_parameter_candidate_hash("mean_reversion", parameter_values),
    )


_ALTERNATE_CANDIDATE = _build_alternate_candidate()

_HOLDOUT_SEAL_SHA256 = "a" * 64


def _eligible_evidence(**overrides: object) -> StrategyValidationEvidence:
    fields: dict[str, object] = dict(
        strategy_name="spy_mean_reversion",
        strategy_type="mean_reversion",
        selected_candidate=_CANDIDATE,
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


class TestClassifyStrategyEligible:
    def test_fully_qualifying_evidence_is_eligible(self) -> None:
        verdict = classify_strategy(_eligible_evidence())
        assert verdict.classification is StrategyTechnicalClassification.ELIGIBLE_FOR_GATE_A_REVIEW
        assert verdict.selected_candidate == _CANDIDATE
        assert verdict.reasons


class TestClassifyStrategyInsufficientEvidence:
    def test_missing_history_is_insufficient_evidence(self) -> None:
        verdict = classify_strategy(_eligible_evidence(has_sufficient_history=False))
        assert verdict.classification is StrategyTechnicalClassification.INSUFFICIENT_EVIDENCE
        assert verdict.selected_candidate is None
        assert "insufficient_evidence:required_history_unavailable" in verdict.reasons

    def test_below_minimum_round_trips_is_insufficient_evidence(self) -> None:
        verdict = classify_strategy(
            _eligible_evidence(outer_oos_round_trip_count=10, minimum_oos_round_trips=100)
        )
        assert verdict.classification is StrategyTechnicalClassification.INSUFFICIENT_EVIDENCE
        assert "insufficient_evidence:outer_oos_round_trip_count_below_minimum" in verdict.reasons

    def test_zero_holdout_round_trips_is_insufficient_evidence(self) -> None:
        verdict = classify_strategy(_eligible_evidence(holdout_round_trip_count=0))
        assert verdict.classification is StrategyTechnicalClassification.INSUFFICIENT_EVIDENCE


class TestClassifyStrategyPark:
    def test_eligible_requires_positive_holdout_at_two_times_cost(self) -> None:
        verdict = classify_strategy(_eligible_evidence(holdout_net_profit_2x=Decimal("-0.01")))
        assert verdict.classification is StrategyTechnicalClassification.PARK
        assert "park:holdout_net_profit_2x_not_positive" in verdict.reasons

    def test_eligible_requires_positive_outer_oos_at_one_times_cost(self) -> None:
        verdict = classify_strategy(_eligible_evidence(outer_oos_net_profit_1x=Decimal("0")))
        assert verdict.classification is StrategyTechnicalClassification.PARK
        assert "park:outer_oos_net_profit_1x_not_positive" in verdict.reasons

    def test_undefined_profit_factor_cannot_be_eligible(self) -> None:
        verdict = classify_strategy(_eligible_evidence(outer_oos_profit_factor_1x=None))
        assert verdict.classification is StrategyTechnicalClassification.PARK
        assert "park:outer_oos_profit_factor_1x_below_minimum_or_undefined" in verdict.reasons

    def test_profit_factor_below_minimum_is_park(self) -> None:
        verdict = classify_strategy(_eligible_evidence(holdout_profit_factor_1x=Decimal("1.0")))
        assert verdict.classification is StrategyTechnicalClassification.PARK

    def test_drawdown_exactly_at_ceiling_is_park_not_eligible(self) -> None:
        verdict = classify_strategy(
            _eligible_evidence(
                outer_oos_max_drawdown_pct=Decimal("10.0"), maximum_drawdown_pct=Decimal("10.0")
            )
        )
        assert verdict.classification is StrategyTechnicalClassification.PARK
        assert "park:outer_oos_max_drawdown_pct_at_or_above_maximum_or_undefined" in verdict.reasons

    def test_undefined_drawdown_cannot_be_eligible(self) -> None:
        verdict = classify_strategy(_eligible_evidence(holdout_max_drawdown_pct=None))
        assert verdict.classification is StrategyTechnicalClassification.PARK

    def test_hidden_control_activation_is_park(self) -> None:
        verdict = classify_strategy(_eligible_evidence(has_hidden_control_activation=True))
        assert verdict.classification is StrategyTechnicalClassification.PARK
        assert "park:control_activation_hidden_by_recovery" in verdict.reasons

    def test_missing_neighborhood_evidence_is_park(self) -> None:
        verdict = classify_strategy(_eligible_evidence(has_profitable_neighborhood=False))
        assert verdict.classification is StrategyTechnicalClassification.PARK
        assert "park:parameter_neighborhood_not_profitable_or_isolated" in verdict.reasons

    def test_park_verdict_retains_the_selected_failed_candidate(self) -> None:
        """Phase 9 Packet B v5 remediation, invariant (C): a park verdict
        must still report which candidate was actually selected and failed
        -- never discard it as if no selection had ever happened -- so
        reports (candidate_catalog.json / the strategy's own verdict file)
        can show reviewers the exact parked candidate."""
        verdict = classify_strategy(_eligible_evidence(has_profitable_neighborhood=False))
        assert verdict.classification is StrategyTechnicalClassification.PARK
        assert verdict.selected_candidate == _CANDIDATE


def _make_fold(index: int, kind: str = "outer_oos") -> ValidationFold:
    from datetime import UTC, datetime

    return ValidationFold(
        index=index,
        kind=kind,
        train_start=datetime(2021, 1, 4, tzinfo=UTC),
        train_end=datetime(2023, 1, 4 + index, tzinfo=UTC),
        score_start=datetime(2023, 1, 4 + index, tzinfo=UTC),
        score_end=datetime(2023, 7, 4 + index, tzinfo=UTC),
    )


def _make_run_key(
    *,
    strategy_name: str,
    validation_policy_sha256: str,
    dataset_manifest_sha256: str,
    fold_sha256: str,
    candidate_hash: str,
    cost_multiplier: int,
    run_stage: str,
    replay_start,
    replay_end,
    score_start=None,
    score_end=None,
    engine_version: str = "v1",
) -> ValidationRunKey:
    """Builds one internally self-consistent (correct `digest`)
    `ValidationRunKey` from raw identity fields -- every field defaults to
    genuine, matching content unless a test deliberately overrides exactly
    one to prove `_authenticate_receipts` rejects that one mismatch."""
    provisional = ValidationRunKey.model_construct(
        strategy_name=strategy_name,
        validation_policy_sha256=validation_policy_sha256,
        dataset_manifest_sha256=dataset_manifest_sha256,
        fold_sha256=fold_sha256,
        candidate_hash=candidate_hash,
        backtest_config_sha256="e" * 64,
        config_sha256="f" * 64,
        data_sha256="1" * 64,
        runtime_config_sha256="2" * 64,
        cost_multiplier=cost_multiplier,
        engine_version=engine_version,
        provenance_version="v1",
        run_stage=run_stage,
        replay_start=replay_start,
        replay_end=replay_end,
        score_start=score_start,
        score_end=score_end,
        digest="0" * 64,
    )
    real_digest = _validation_run_key_digest(provisional)
    return ValidationRunKey.model_validate(
        {**provisional.model_dump(mode="json"), "digest": real_digest}
    )


def _make_receipt(**kwargs) -> ValidationRunReceipt:
    run_key = _make_run_key(**kwargs)
    return ValidationRunReceipt(
        run_key=run_key, run_dir=Path("runs") / run_key.digest, result_hash="f" * 64
    )


_UNSET = object()


def _baseline_receipt_kwargs(
    *,
    policy: ValidationConfig,
    manifest: DatasetManifest,
    fold: ValidationFold,
    candidate: ParameterCandidate,
    strategy_name: str = "spy_mean_reversion",
    cost_multiplier: int = 1,
    run_stage: str | None = None,
    score_start=_UNSET,
    score_end=_UNSET,
) -> dict[str, object]:
    """Every field genuinely matching `policy`/`manifest`/`fold`/
    `candidate` -- the exact identity `scripts/run_validation.py`'s own
    orchestration would have produced for this (strategy, fold, cost
    multiplier) combination. `run_stage` defaults to `fold.kind`;
    `score_start`/`score_end` default to `fold.score_start`/`score_end`
    (pass `None` explicitly for a `"training"`-stage receipt, which carries
    no score window)."""
    return dict(
        strategy_name=strategy_name,
        validation_policy_sha256=_model_identity_sha256(policy),
        dataset_manifest_sha256=_model_identity_sha256(manifest),
        fold_sha256=_fold_identity_sha256(fold),
        candidate_hash=candidate.candidate_hash,
        cost_multiplier=cost_multiplier,
        run_stage=run_stage or fold.kind,
        replay_start=fold.train_start,
        replay_end=fold.score_end,
        score_start=fold.score_start if score_start is _UNSET else score_start,
        score_end=fold.score_end if score_end is _UNSET else score_end,
    )


def _full_coverage_receipts(
    *,
    policy: ValidationConfig,
    manifest: DatasetManifest,
    folds: tuple[ValidationFold, ...],
    candidate: ParameterCandidate,
    strategy_name: str = "spy_mean_reversion",
) -> tuple[ValidationRunReceipt, ...]:
    """One genuine outer-OOS/final-holdout receipt for every (fold, cost
    multiplier) combination `policy` requires -- the complete real coverage
    grid a genuine `run_validation()` pass produces for one strategy."""
    cost_multipliers = tuple(policy.required_cost_multipliers) + tuple(
        policy.diagnostic_cost_multipliers
    )
    from tradebot.backtest.folds import _months_between, _shift_months

    inner_receipts: list[ValidationRunReceipt] = []
    for fold in folds:
        if fold.kind != "outer_oos":
            continue
        first = _shift_months(fold.train_start, policy.fold_months)
        count = _months_between(first, fold.train_end) // policy.fold_months
        score_start = _shift_months(fold.train_end, -(count * policy.fold_months))
        for _ in range(count):
            score_end = _shift_months(score_start, policy.fold_months)
            kwargs = _baseline_receipt_kwargs(
                policy=policy,
                manifest=manifest,
                fold=fold,
                candidate=candidate,
                strategy_name=strategy_name,
                cost_multiplier=1,
                run_stage="inner_validation",
                score_start=score_start,
                score_end=score_end,
            )
            kwargs["replay_start"] = fold.train_start
            kwargs["replay_end"] = score_end
            inner_receipts.append(_make_receipt(**kwargs))
            score_start = score_end
    protected = tuple(
        _make_receipt(
            **_baseline_receipt_kwargs(
                policy=policy,
                manifest=manifest,
                fold=fold,
                candidate=candidate,
                strategy_name=strategy_name,
                cost_multiplier=cost_multiplier,
            )
        )
        for fold in folds
        for cost_multiplier in cost_multipliers
    )
    return tuple(inner_receipts) + protected


class TestWritePhase9Reports:
    def test_root_removal_failure_restores_runs_store_and_leaves_no_reports(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        output_dir = tmp_path / "evidence"
        runs_store = output_dir / "runs-store"
        runs_store.mkdir(parents=True)
        marker = runs_store / "owned.marker"
        marker.write_bytes(b"unchanged")
        real_rmdir = Path.rmdir

        def _failing_root_rmdir(path: Path) -> None:
            if path == output_dir:
                raise OSError("injected root removal failure")
            real_rmdir(path)

        monkeypatch.setattr(Path, "rmdir", _failing_root_rmdir)
        with pytest.raises(OSError, match="injected root removal failure"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
            )
        assert marker.read_bytes() == b"unchanged"
        assert not (output_dir / "dataset_manifest.json").exists()
        assert not list(tmp_path.glob(".evidence-reports-*"))

    def test_deterministic_backup_is_restored_when_root_is_missing_runs_store(
        self, tmp_path: Path
    ) -> None:
        """Phase 9 Packet B remediation: crash-safe report publication. A
        true process death (never caught by any Python exception handler)
        can leave the sole authoritative runs-store relocated to
        write_phase9_reports's own deterministic sibling backup path --
        never a randomly-named staging directory this call could never
        rediscover -- with root's own runs-store already gone. The *next*
        write_phase9_reports call for the identical root must reconcile
        that leftover backup, restoring it to root/runs-store, before it
        ever inspects root's existing content -- so the expensive,
        already-completed real backtest artifacts a crash interrupted
        mid-publish are never silently orphaned or lost."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        output_dir = tmp_path / "evidence"
        # Reproduces the exact on-disk state immediately after the first of
        # write_phase9_reports's own two deterministic-backup renames
        # succeeds (root/runs-store -> backup) but a crash strikes before
        # the second (backup -> stage/runs-store) ever starts: root itself
        # still exists (now empty), and the backup alone holds the real
        # data.
        output_dir.mkdir(parents=True)
        backup = tmp_path / ".evidence.runs-store-backup"
        backup.mkdir(parents=True)
        marker = backup / "owned.marker"
        marker.write_bytes(b"unchanged")

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(trace,),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        assert written
        assert not backup.exists()
        restored_marker = output_dir / "runs-store" / "owned.marker"
        assert restored_marker.read_bytes() == b"unchanged"

    def test_late_stage_write_failure_leaves_no_partial_report_set(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import tradebot.backtest.validation_report as report_module

        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        real_write = report_module._atomic_write
        calls = 0

        def _fail_third(path: Path, data: bytes) -> None:
            nonlocal calls
            calls += 1
            if calls == 3:
                raise OSError("injected late stage failure")
            real_write(path, data)

        monkeypatch.setattr(report_module, "_atomic_write", _fail_third)
        output_dir = tmp_path / "evidence"
        with pytest.raises(OSError, match="injected"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
            )
        assert not output_dir.exists()
        assert not list(tmp_path.glob(".evidence-reports-*"))

    def test_existing_stale_extra_is_refused_without_mutation(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        kwargs = {
            "validation_config": policy,
            "dataset_manifest": manifest,
            "folds": folds,
            "candidates_by_strategy": {"spy_mean_reversion": (_CANDIDATE,)},
            "receipts": receipts,
            "verdicts": (verdict,),
            "selection_trace": (trace,),
            "holdout_seal_sha256": _HOLDOUT_SEAL_SHA256,
        }
        output_dir = tmp_path / "evidence"
        write_phase9_reports(output_dir, **kwargs)
        stale = output_dir / "verdicts" / "stale.json"
        stale.write_text("stale", encoding="utf-8")
        before = {
            path.relative_to(output_dir): path.read_bytes()
            for path in output_dir.rglob("*")
            if path.is_file()
        }

        with pytest.raises(ValueError, match="stale/extra"):
            write_phase9_reports(output_dir, **kwargs)
        after = {
            path.relative_to(output_dir): path.read_bytes()
            for path in output_dir.rglob("*")
            if path.is_file()
        }
        assert after == before

    def test_strategy_name_path_traversal_is_refused_before_output(self, tmp_path: Path) -> None:
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
        manifest = _minimal_manifest(tmp_path)
        malicious_name = "../../escaped"
        verdict = classify_strategy(_eligible_evidence(strategy_name=malicious_name))
        receipts = _full_coverage_receipts(
            policy=policy,
            manifest=manifest,
            folds=folds,
            candidate=_CANDIDATE,
            strategy_name=malicious_name,
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="canonical strategy name"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={malicious_name: (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(
                    _authenticated_trace(
                        policy=policy, folds=folds, verdict=verdict, receipts=receipts
                    ),
                ),
            )
        assert not output_dir.exists()
        assert not (tmp_path / "escaped.json").exists()

    def test_dangling_symlink_at_output_dir_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Phase 9 Packet B remediation: dangling symlink/Windows
        reparse-point containment. `output_dir` itself must be refused,
        before any staging directory or report byte is ever written, when
        it `os.path.lexists` (a symlink or reparse-point entry is present)
        but does not `Path.exists` (its target is missing/broken) --
        otherwise it is silently treated as "doesn't exist yet" and later
        published straight over. Real symlink creation needs elevated
        Windows privileges this environment lacks, so the dangling
        condition is simulated directly at the `os.path.lexists` boundary
        this containment check reads."""
        import os

        import tradebot.backtest.validation_report as report_module

        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        output_dir = tmp_path / "evidence"
        real_lexists = os.path.lexists

        def _fake_lexists(path: object) -> bool:
            if Path(path) == output_dir:
                return True
            return real_lexists(path)

        monkeypatch.setattr(report_module.os.path, "lexists", _fake_lexists)
        with pytest.raises(ValueError, match="dangling symlink"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
            )
        assert not output_dir.exists()

    def test_writes_the_expected_files(self, tmp_path: Path) -> None:
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
        manifest = _minimal_manifest(tmp_path)
        verdict = classify_strategy(_eligible_evidence())
        receipts = _full_coverage_receipts(
            policy=policy, manifest=manifest, folds=folds, candidate=_CANDIDATE
        )

        written = write_phase9_reports(
            tmp_path / "evidence",
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(
                _authenticated_trace(
                    policy=policy, folds=folds, verdict=verdict, receipts=receipts
                ),
            ),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )

        names = {p.name for p in written}
        assert "validation_protocol.json" in names
        assert "dataset_manifest.json" in names
        assert "fold_plan.json" in names
        assert "candidate_catalog.json" in names
        assert "run_receipts.jsonl" in names
        assert "selection_trace.jsonl" in names
        assert "spy_mean_reversion.json" in names
        assert "phase9_verification_summary.json" in names
        for path in written:
            assert path.is_file()

    def test_deterministic_bytes_regardless_of_input_order(self, tmp_path: Path) -> None:
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
        manifest = _minimal_manifest(tmp_path)
        verdict = classify_strategy(_eligible_evidence())
        receipts = _full_coverage_receipts(
            policy=policy, manifest=manifest, folds=folds, candidate=_CANDIDATE
        )
        trace = (
            _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts),
        )

        first = write_phase9_reports(
            tmp_path / "evidence_a",
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=trace,
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        second = write_phase9_reports(
            tmp_path / "evidence_b",
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=trace,
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        for path_a, path_b in zip(sorted(first), sorted(second)):
            assert path_a.name == path_b.name
            assert path_a.read_bytes() == path_b.read_bytes()

    def test_summary_lists_eligible_strategy_names(self, tmp_path: Path) -> None:
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
        manifest = _minimal_manifest(tmp_path)
        eligible_verdict = classify_strategy(_eligible_evidence())
        parked_verdict = classify_strategy(
            _eligible_evidence(
                strategy_name="qqq_mean_reversion", has_profitable_neighborhood=False
            )
        )
        spy_receipts = _full_coverage_receipts(
            policy=policy, manifest=manifest, folds=folds, candidate=_CANDIDATE
        )
        qqq_receipts = _full_coverage_receipts(
            policy=policy,
            manifest=manifest,
            folds=folds,
            candidate=_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )

        written = write_phase9_reports(
            tmp_path / "evidence",
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={
                "qqq_mean_reversion": (_CANDIDATE,),
                "spy_mean_reversion": (_CANDIDATE,),
            },
            receipts=spy_receipts + qqq_receipts,
            verdicts=(eligible_verdict, parked_verdict),
            selection_trace=(
                _authenticated_trace(
                    policy=policy,
                    folds=folds,
                    verdict=eligible_verdict,
                    receipts=spy_receipts,
                ),
                _authenticated_trace(
                    policy=policy,
                    folds=folds,
                    verdict=parked_verdict,
                    receipts=qqq_receipts,
                ),
            ),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        summary_path = next(p for p in written if p.name == "phase9_verification_summary.json")
        payload = json.loads(summary_path.read_text(encoding="utf-8"))
        assert payload["eligible_strategy_names"] == ["spy_mean_reversion"]
        assert payload["classifications"]["qqq_mean_reversion"] == "park"


def _minimal_manifest(tmp_path: Path):
    from datetime import UTC, datetime

    from tradebot.backtest.validation_models import DatasetFileEvidence, DatasetManifest
    from tradebot.core.timeframe import Timeframe

    return DatasetManifest(
        schema_version=1,
        creation_boundary=datetime(2023, 1, 1, tzinfo=UTC),
        local_root=tmp_path,
        calendar_files=(),
        files=(
            DatasetFileEvidence(
                path="series/spy-15-minute-session_open-sip.jsonl",
                source="alpaca",
                feed_or_venue="sip",
                adjustment="all",
                symbol="SPY",
                timeframe=Timeframe.from_config("15min", "equity"),
                first_bar=datetime(2021, 1, 4, tzinfo=UTC),
                last_bar=datetime(2023, 1, 1, tzinfo=UTC),
                row_count=10,
                content_sha256="a" * 64,
                gap_summary=(),
                aggregation_policy="exclude_partial",
            ),
        ),
    )


# ---------------------------------------------------------------------------
# Phase 9 Packet B remediation: canonical report authentication -- every
# receipt is bottom-up reconstructed and authenticated against the exact
# supplied policy/dataset/fold plan/candidate catalog/strategy/cost
# multiplier/stage/window/run key before write_phase9_reports ever creates
# its output directory or writes a single report file.
# ---------------------------------------------------------------------------


def _authentication_baseline(tmp_path: Path):
    policy = load_validation_config(DEFAULT_CONFIG_DIR)
    folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
    manifest = _minimal_manifest(tmp_path)
    verdict = classify_strategy(_eligible_evidence())
    receipts = _full_coverage_receipts(
        policy=policy, manifest=manifest, folds=folds, candidate=_CANDIDATE
    )
    return policy, manifest, folds, verdict, receipts


def _authenticated_trace(
    *,
    policy: ValidationConfig,
    folds: tuple[ValidationFold, ...],
    verdict,
    candidate: ParameterCandidate = _CANDIDATE,
    receipts: tuple[ValidationRunReceipt, ...] = (),
) -> dict[str, object]:
    aggregate = {
        str(multiplier): {
            "net_profit": "100",
            "round_trip_count": 10,
            "profit_factor": "1.5",
            "max_drawdown_pct": "2",
        }
        for multiplier in (
            tuple(policy.required_cost_multipliers) + tuple(policy.diagnostic_cost_multipliers)
        )
    }
    candidate_trace = {
        "candidate_hash": candidate.candidate_hash,
        "parameter_values": [list(pair) for pair in candidate.parameter_values],
        "net_profit": "100",
        "profit_factor": "1.5",
        "max_drawdown_pct": "2",
        "round_trip_count": 10,
        "distance_to_baseline": "0",
    }
    return {
        "strategy_name": verdict.strategy_name,
        "outer_folds": [
            {
                "fold_index": fold.index,
                "selected_candidate_hash": candidate.candidate_hash,
                "has_profitable_neighborhood": True,
                "candidates": [
                    {
                        **candidate_trace,
                        "inner_run_key_digests": sorted(
                            receipt.run_key.digest
                            for receipt in receipts
                            if receipt.run_key.run_stage == "inner_validation"
                            and receipt.run_key.strategy_name == verdict.strategy_name
                            and receipt.run_key.fold_sha256 == _fold_identity_sha256(fold)
                            and receipt.run_key.candidate_hash == candidate.candidate_hash
                        ),
                    }
                ],
            }
            for fold in folds
            if fold.kind == "outer_oos"
        ],
        "frozen_fold_index": max(f.index for f in folds if f.kind == "outer_oos"),
        "selected_finalist_candidate_hash": candidate.candidate_hash,
        "holdout_seal_sha256": _HOLDOUT_SEAL_SHA256,
        "required_aggregates": {
            stage: {str(value): aggregate[str(value)] for value in policy.required_cost_multipliers}
            for stage in ("outer_oos", "holdout")
        },
        "diagnostic_aggregates": {
            stage: {
                str(value): aggregate[str(value)] for value in policy.diagnostic_cost_multipliers
            }
            for stage in ("outer_oos", "holdout")
        },
        "verdict": {
            "classification": verdict.classification.value,
            "reasons": list(verdict.reasons),
        },
    }


class TestReceiptAuthentication:
    def test_source_strategy_configs_key_must_equal_config_own_name(self, tmp_path: Path) -> None:
        """Phase 9 Packet B remediation: `source_strategy_configs`' own
        dict key must equal that same value's own `StrategyConfig.name` --
        never merely trusted as an unchecked caller-supplied label. Without
        this, a caller could bind one strategy's authenticated source
        configuration (symbol/type/timeframe/fixed fields, and the mandatory
        one-factor candidate pool it implies) under a *different* strategy's
        own name, silently swapping which real committed configuration a
        report's evidence is actually authenticated against."""
        from tradebot.core.config import load_strategy_configs

        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        spy_config = next(
            config
            for config in load_strategy_configs(DEFAULT_CONFIG_DIR)
            if config.name == "spy_mean_reversion"
        )
        mislabeled = spy_config.model_copy(update={"name": "qqq_mean_reversion"})
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="name"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                source_strategy_configs={"spy_mean_reversion": mislabeled},
            )
        assert not output_dir.exists()

    def test_each_fold_requires_the_exact_mandatory_candidate_pool(self, tmp_path: Path) -> None:
        from tradebot.core.config import load_strategy_configs

        base_policy = load_validation_config(DEFAULT_CONFIG_DIR)
        policy_payload = base_policy.model_dump(mode="json")
        policy_payload["parameter_spaces"]["mean_reversion"] = {
            "moving_average_period": [20],
            "entry_threshold_sigma": ["1.5", "1.6"],
            "stop_atr_multiple": ["2.0"],
            "stop_atr_period": [14],
            "exit_target": "mean",
        }
        policy = ValidationConfig.model_validate(policy_payload)
        folds = (_make_fold(0), _make_fold(1), _make_fold(2, kind="final_holdout"))
        manifest = _minimal_manifest(tmp_path)
        verdict = classify_strategy(_eligible_evidence())
        baseline_receipts = _full_coverage_receipts(
            policy=policy, manifest=manifest, folds=folds, candidate=_CANDIDATE
        )
        alternate_receipts = tuple(
            receipt
            for receipt in _full_coverage_receipts(
                policy=policy,
                manifest=manifest,
                folds=folds,
                candidate=_ALTERNATE_CANDIDATE,
            )
            if receipt.run_key.run_stage == "inner_validation"
            and receipt.run_key.fold_sha256 == _fold_identity_sha256(folds[1])
        )
        receipts = baseline_receipts + alternate_receipts
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        alternate_trace = {
            "candidate_hash": _ALTERNATE_CANDIDATE.candidate_hash,
            "parameter_values": [list(pair) for pair in _ALTERNATE_CANDIDATE.parameter_values],
            "net_profit": "100",
            "profit_factor": "1.5",
            "max_drawdown_pct": "2",
            "round_trip_count": 10,
            "distance_to_baseline": "1",
            "inner_run_key_digests": sorted(
                receipt.run_key.digest for receipt in alternate_receipts
            ),
        }
        trace["outer_folds"][1]["candidates"].append(alternate_trace)
        spy_config = next(
            config
            for config in load_strategy_configs(DEFAULT_CONFIG_DIR)
            if config.name == "spy_mean_reversion"
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="omits a mandatory one-factor candidate"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE, _ALTERNATE_CANDIDATE)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                source_strategy_configs={"spy_mean_reversion": spy_config},
            )
        assert not output_dir.exists()

    def test_full_coverage_baseline_succeeds(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        written = write_phase9_reports(
            tmp_path / "evidence",
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(
                _authenticated_trace(
                    policy=policy, folds=folds, verdict=verdict, receipts=receipts
                ),
            ),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        assert written

    def test_untraced_training_receipt_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        extra = _make_receipt(
            **_baseline_receipt_kwargs(
                policy=policy,
                manifest=manifest,
                fold=folds[0],
                candidate=_CANDIDATE,
                run_stage="training",
                score_start=None,
                score_end=None,
            )
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="training receipts are not canonical"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts + (extra,),
                verdicts=(verdict,),
                selection_trace=(
                    _authenticated_trace(
                        policy=policy,
                        folds=folds,
                        verdict=verdict,
                        receipts=receipts,
                    ),
                ),
            )
        assert not output_dir.exists()

    def test_strategy_with_verdict_cannot_omit_all_protected_receipts(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, _receipts = _authentication_baseline(tmp_path)
        output_dir = tmp_path / "evidence"

        with pytest.raises(ValueError, match="missing required"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=(),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_final_holdout_receipts_must_use_the_verdict_finalist(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        holdout_fold = next(fold for fold in folds if fold.kind == "final_holdout")
        altered = tuple(
            receipt for receipt in receipts if receipt.run_key.run_stage != "final_holdout"
        )
        altered += tuple(
            _make_receipt(
                **_baseline_receipt_kwargs(
                    policy=policy,
                    manifest=manifest,
                    fold=holdout_fold,
                    candidate=_ALTERNATE_CANDIDATE,
                    cost_multiplier=cost_multiplier,
                )
            )
            for cost_multiplier in (
                tuple(policy.required_cost_multipliers) + tuple(policy.diagnostic_cost_multipliers)
            )
        )
        output_dir = tmp_path / "evidence"

        with pytest.raises(ValueError, match="selected finalist"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE, _ALTERNATE_CANDIDATE)},
                receipts=altered,
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_protected_slot_cannot_be_claimed_by_two_candidates(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        outer_fold = next(fold for fold in folds if fold.kind == "outer_oos")
        conflicting = _make_receipt(
            **_baseline_receipt_kwargs(
                policy=policy,
                manifest=manifest,
                fold=outer_fold,
                candidate=_ALTERNATE_CANDIDATE,
                cost_multiplier=policy.required_cost_multipliers[0],
            )
        )
        output_dir = tmp_path / "evidence"

        with pytest.raises(ValueError, match="identical protected slot"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE, _ALTERNATE_CANDIDATE)},
                receipts=receipts + (conflicting,),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_protected_replay_must_start_at_canonical_anchor(self, tmp_path: Path) -> None:
        from datetime import timedelta

        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        target = receipts[0]
        bad_kwargs = _baseline_receipt_kwargs(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_CANDIDATE,
            cost_multiplier=target.run_key.cost_multiplier,
        )
        bad_kwargs["replay_start"] = policy.canonical_anchor + timedelta(days=1)
        shifted = _make_receipt(**bad_kwargs)
        altered = (shifted,) + receipts[1:]
        output_dir = tmp_path / "evidence"

        with pytest.raises(ValueError, match="canonical anchor"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=altered,
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_receipt_with_wrong_policy_hash_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        extra_kwargs = {
            **_baseline_receipt_kwargs(
                policy=policy, manifest=manifest, fold=folds[0], candidate=_CANDIDATE
            ),
            "validation_policy_sha256": "9" * 64,
        }
        bad = _make_receipt(**extra_kwargs)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="validation_policy_sha256"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts + (bad,),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_receipt_with_wrong_dataset_hash_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        extra_kwargs = {
            **_baseline_receipt_kwargs(
                policy=policy, manifest=manifest, fold=folds[0], candidate=_CANDIDATE
            ),
            "dataset_manifest_sha256": "9" * 64,
        }
        bad = _make_receipt(**extra_kwargs)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="dataset_manifest_sha256"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts + (bad,),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_receipt_referencing_unknown_fold_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        extra_kwargs = {
            **_baseline_receipt_kwargs(
                policy=policy, manifest=manifest, fold=folds[0], candidate=_CANDIDATE
            ),
            "fold_sha256": "9" * 64,
        }
        bad = _make_receipt(**extra_kwargs)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="fold plan"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts + (bad,),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_receipt_referencing_unknown_strategy_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        extra_kwargs = {
            **_baseline_receipt_kwargs(
                policy=policy, manifest=manifest, fold=folds[0], candidate=_CANDIDATE
            ),
            "strategy_name": "unknown_strategy",
        }
        bad = _make_receipt(**extra_kwargs)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="unexpected strategy"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts + (bad,),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_receipt_referencing_unknown_candidate_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        extra_kwargs = {
            **_baseline_receipt_kwargs(
                policy=policy, manifest=manifest, fold=folds[0], candidate=_CANDIDATE
            ),
            "candidate_hash": "9" * 64,
        }
        bad = _make_receipt(**extra_kwargs)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="candidate catalog"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts + (bad,),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_receipt_with_unconfigured_cost_multiplier_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        extra_kwargs = {
            **_baseline_receipt_kwargs(
                policy=policy, manifest=manifest, fold=folds[0], candidate=_CANDIDATE
            ),
            "cost_multiplier": 99,
        }
        bad = _make_receipt(**extra_kwargs)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="cost_multiplier"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts + (bad,),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_receipt_with_stage_disagreeing_with_fold_kind_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        outer_fold = folds[0]
        extra_kwargs = {
            **_baseline_receipt_kwargs(
                policy=policy,
                manifest=manifest,
                fold=outer_fold,
                candidate=_CANDIDATE,
                run_stage="final_holdout",
            ),
        }
        bad = _make_receipt(**extra_kwargs)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="is kind"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts + (bad,),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_receipt_with_score_window_disagreeing_with_fold_is_refused(
        self, tmp_path: Path
    ) -> None:
        from datetime import timedelta

        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        outer_fold = folds[0]
        shifted_kwargs = _baseline_receipt_kwargs(
            policy=policy, manifest=manifest, fold=outer_fold, candidate=_CANDIDATE
        )
        shifted_kwargs["score_start"] = outer_fold.score_start - timedelta(days=1)
        shifted_kwargs["score_end"] = outer_fold.score_end - timedelta(days=1)
        bad = _make_receipt(**shifted_kwargs)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="score window"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts + (bad,),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_duplicate_receipt_digest_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="duplicate receipt"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts + (receipts[0],),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()


# ---------------------------------------------------------------------------
# Task 8: candidate-wide capital-safety terminal disqualification reporting.
# ---------------------------------------------------------------------------


# Phase 9 P1-1 remediation: the exact real (symbol, canonical timeframe
# text) `write_phase9_reports` authenticates a strategy's own ineligibility
# evidence against -- genuine `config/strategies/*.yaml` content, never an
# arbitrary test fixture, so a mismatched test helper default (e.g. a QQQ
# ineligibility silently defaulting to SPY's own symbol/timeframe) can never
# hide behind an unauthenticated evidence field.
_REAL_STRATEGY_SYMBOL_AND_TIMEFRAME = {
    "spy_mean_reversion": ("SPY", "15minute:session_open"),
    "qqq_mean_reversion": ("QQQ", "15minute:session_open"),
    "gld_trend_following": ("GLD", "4hour:session_open"),
    "btc_momentum_breakout": ("BTC/USD", "1hour:calendar"),
}


def _real_source_strategy_configs(*names: str) -> dict[str, object]:
    from tradebot.core.config import load_strategy_configs

    configs = {config.name: config for config in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    return {name: configs[name] for name in names}


def _real_source_strategy_timeframes(*names: str) -> dict[str, str]:
    """The exact full anchor-qualified canonical timeframe text a real
    committed strategy's own configuration resolves to -- the trusted
    `enabled_strategy_timeframes` companion to `_real_source_strategy_configs`
    (Phase 9 P1 remediation: exact-timeframe authentication, never a prefix
    match)."""
    return {name: _REAL_STRATEGY_SYMBOL_AND_TIMEFRAME[name][1] for name in names}


def _build_capital_safety_evidence(**overrides: object):
    from datetime import UTC, datetime, timedelta

    from tradebot.backtest.capital_safety_protocol import (
        CapitalSafetyIneligibilityEvidence,
        _capital_safety_evidence_digest,
    )

    strategy_id = overrides.get("strategy_id", "spy_mean_reversion")
    default_symbol, default_timeframe = _REAL_STRATEGY_SYMBOL_AND_TIMEFRAME.get(
        strategy_id, ("SPY", "15minute:session_open")
    )
    entry_decision_time = datetime(2026, 1, 2, tzinfo=UTC)
    fields = dict(
        reason_code="partial_fill_entry_no_episode_protective_exit_relationship_mismatch",
        strategy_id="spy_mean_reversion",
        symbol=default_symbol,
        timeframe=default_timeframe,
        exit_trigger_key="trg-exit",
        exit_decision_time=entry_decision_time + timedelta(hours=2),
        entry_trigger_key="trg-enter",
        entry_reservation_id="er-1",
        entry_decision_time=entry_decision_time,
        parent_client_order_id="tb-1",
        quantity_scale=8,
        requested_quantity=100,
        filled_quantity=20,
        remaining_quantity=80,
        released_quantity=0,
        closure_position_episode_id="pe-1",
        closure_closed_at=entry_decision_time - timedelta(hours=1),
    )
    fields.update(overrides)
    digest = _capital_safety_evidence_digest(
        CapitalSafetyIneligibilityEvidence.model_construct(evidence_digest="0" * 64, **fields)
    )
    return CapitalSafetyIneligibilityEvidence(evidence_digest=digest, **fields)


def _build_ineligibility(
    *,
    policy: ValidationConfig,
    manifest: DatasetManifest,
    fold: ValidationFold,
    candidate: ParameterCandidate,
    strategy_name: str = "spy_mean_reversion",
):
    from datetime import UTC, datetime

    from tradebot.backtest.validation_models import build_validation_candidate_ineligibility

    run_key_kwargs = _baseline_receipt_kwargs(
        policy=policy,
        manifest=manifest,
        fold=fold,
        candidate=candidate,
        strategy_name=strategy_name,
        run_stage="inner_validation",
        score_start=fold.train_start,
        score_end=fold.score_start,
    )
    run_key_kwargs.update(replay_start=fold.train_start, replay_end=fold.score_start)
    run_key = _make_run_key(**run_key_kwargs)
    evidence = _build_capital_safety_evidence(strategy_id=strategy_name)
    return build_validation_candidate_ineligibility(
        run_key=run_key,
        run_id="run-1",
        sidecar_content_hash="a" * 64,
        evidence=evidence,
        captured_at=datetime(2026, 1, 2, tzinfo=UTC),
        terminal_authority_sha256=validation_terminal_authority_sha256(),
    )


def _submitted_run_keys(*run_keys: ValidationRunKey) -> dict[str, ValidationRunKey]:
    """The `submitted_run_keys_by_digest` mapping every authenticated
    ineligibility must now bind against (Phase 9 P1-2 remediation) -- the
    exact `ValidationRunKey` this call's own orchestration already built and
    submitted for the triggering run, keyed by its own digest."""
    return {run_key.digest: run_key for run_key in run_keys}


class TestCapitalSafetyIneligibilityReporting:
    def test_ineligibility_is_written_and_surfaced_in_summary(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        ineligibility = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )
        output_dir = tmp_path / "evidence"

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(trace,),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
            ineligibilities=(ineligibility,),
            submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
            enabled_strategy_configs=_real_source_strategy_configs("qqq_mean_reversion"),
            enabled_strategy_timeframes=_real_source_strategy_timeframes("qqq_mean_reversion"),
        )

        names = {p.name for p in written}
        assert "capital_safety_ineligible.jsonl" in names
        ineligible_path = next(p for p in written if p.name == "capital_safety_ineligible.jsonl")
        lines = [line for line in ineligible_path.read_text(encoding="utf-8").splitlines() if line]
        assert len(lines) == 1
        payload = json.loads(lines[0])
        assert payload["candidate_hash"] == _ALTERNATE_CANDIDATE.candidate_hash
        assert payload["run_key"]["strategy_name"] == "qqq_mean_reversion"

        summary_path = next(p for p in written if p.name == "phase9_verification_summary.json")
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        assert summary["capital_safety_ineligible_count"] == 1
        assert summary["capital_safety_ineligible_candidate_hashes"] == [
            _ALTERNATE_CANDIDATE.candidate_hash
        ]
        assert summary["capital_safety_ineligible_strategy_names"] == ["qqq_mean_reversion"]
        # Never counted as an ordinary technical classification/eligible
        # strategy -- a disqualified candidate structurally cannot reach
        # eligible_strategy_names or classifications.
        assert "qqq_mean_reversion" not in summary["classifications"]
        assert "qqq_mean_reversion" not in summary["eligible_strategy_names"]

    def test_no_ineligibilities_still_writes_an_empty_deterministic_file(
        self, tmp_path: Path
    ) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        output_dir = tmp_path / "evidence"
        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(trace,),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        ineligible_path = next(p for p in written if p.name == "capital_safety_ineligible.jsonl")
        assert ineligible_path.read_text(encoding="utf-8") == ""
        summary = json.loads(
            next(p for p in written if p.name == "phase9_verification_summary.json").read_text(
                encoding="utf-8"
            )
        )
        assert summary["capital_safety_ineligible_count"] == 0
        assert summary["capital_safety_ineligible_candidate_hashes"] == []

    def test_verdict_selecting_a_disqualified_candidate_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        ineligibility = _build_ineligibility(
            policy=policy, manifest=manifest, fold=folds[0], candidate=_CANDIDATE
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="permanently capital-safety disqualified"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(ineligibility,),
                submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
                enabled_strategy_configs=_real_source_strategy_configs("spy_mean_reversion"),
                enabled_strategy_timeframes=_real_source_strategy_timeframes("spy_mean_reversion"),
            )
        assert not output_dir.exists()

    def test_duplicate_triggering_run_digest_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        ineligibility = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="duplicate"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(ineligibility, ineligibility),
            )
        assert not output_dir.exists()

    def test_unsorted_ineligibilities_are_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        first = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )
        second = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="rrr_mean_reversion",
        )
        ordered = tuple(
            sorted((first, second), key=lambda item: item.triggering_run_digest, reverse=True)
        )
        assert ordered[0].triggering_run_digest != ordered[1].triggering_run_digest
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="sorted ascending"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=ordered,
                submitted_run_keys_by_digest=_submitted_run_keys(first.run_key, second.run_key),
            )
        assert not output_dir.exists()

    def test_all_strategies_terminal_still_writes_a_clean_report(self, tmp_path: Path) -> None:
        """Task 8, pre-freeze: when every configured strategy has become
        candidate-wide capital-safety terminal, `write_phase9_reports`
        receives empty receipts/candidates/verdicts/selection_trace -- it
        must still succeed and surface the ineligibility, never treat an
        empty selection_trace as "every trace disagrees on its own seal"."""
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        manifest = _minimal_manifest(tmp_path)
        ineligibility = _build_ineligibility(
            policy=policy, manifest=manifest, fold=_make_fold(0), candidate=_CANDIDATE
        )
        output_dir = tmp_path / "evidence"

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=(_make_fold(0), _make_fold(1, kind="final_holdout")),
            candidates_by_strategy={},
            receipts=(),
            verdicts=(),
            selection_trace=(),
            requests_by_digest={},
            source_strategy_configs={},
            ineligibilities=(ineligibility,),
            submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
            enabled_strategy_configs=_real_source_strategy_configs("spy_mean_reversion"),
            enabled_strategy_timeframes=_real_source_strategy_timeframes("spy_mean_reversion"),
        )

        summary_path = next(p for p in written if p.name == "phase9_verification_summary.json")
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        assert summary["strategy_count"] == 0
        assert summary["capital_safety_ineligible_count"] == 1
        assert summary["eligible_strategy_names"] == []

    def test_ineligibility_with_wrong_policy_hash_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        ineligibility = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )
        original = ineligibility.run_key
        from tradebot.backtest.validation_models import build_validation_candidate_ineligibility

        tampered = build_validation_candidate_ineligibility(
            run_key=_make_run_key(
                strategy_name=original.strategy_name,
                validation_policy_sha256="9" * 64,
                dataset_manifest_sha256=original.dataset_manifest_sha256,
                fold_sha256=original.fold_sha256,
                candidate_hash=original.candidate_hash,
                cost_multiplier=original.cost_multiplier,
                run_stage=original.run_stage,
                replay_start=original.replay_start,
                replay_end=original.replay_end,
                score_start=original.score_start,
                score_end=original.score_end,
                engine_version=original.engine_version,
            ),
            run_id=ineligibility.run_id,
            sidecar_content_hash=ineligibility.sidecar_content_hash,
            evidence=ineligibility.evidence,
            captured_at=ineligibility.captured_at,
            terminal_authority_sha256=ineligibility.terminal_authority_sha256,
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="validation_policy_sha256"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(tampered,),
                enabled_strategy_configs=_real_source_strategy_configs("qqq_mean_reversion"),
                enabled_strategy_timeframes=_real_source_strategy_timeframes("qqq_mean_reversion"),
            )
        assert not output_dir.exists()

    def test_disqualification_never_leaks_to_an_unrelated_strategy_with_identical_candidate_hash(
        self, tmp_path: Path
    ) -> None:
        """Phase 9 P1-1 remediation: `candidate_hash` alone is only a
        function of `strategy_type`/`parameter_values` -- two different
        strategies of the identical type sharing identical parameters
        legitimately share one `candidate_hash`. A capital-safety
        disqualification proven for one strategy (spy_mean_reversion) must
        never falsely reject an unrelated strategy (qqq_mean_reversion)
        whose own verdict happens to select the identical candidate_hash."""
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
        manifest = _minimal_manifest(tmp_path)

        qqq_verdict = classify_strategy(_eligible_evidence(strategy_name="qqq_mean_reversion"))
        qqq_receipts = _full_coverage_receipts(
            policy=policy,
            manifest=manifest,
            folds=folds,
            candidate=_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )
        qqq_trace = _authenticated_trace(
            policy=policy,
            folds=folds,
            verdict=qqq_verdict,
            candidate=_CANDIDATE,
            receipts=qqq_receipts,
        )

        # The identical candidate_hash (same strategy_type/parameter_values)
        # is proven capital-safety disqualified for a *different* strategy.
        spy_ineligibility = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_CANDIDATE,
            strategy_name="spy_mean_reversion",
        )
        output_dir = tmp_path / "evidence"

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"qqq_mean_reversion": (_CANDIDATE,)},
            receipts=qqq_receipts,
            verdicts=(qqq_verdict,),
            selection_trace=(qqq_trace,),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
            ineligibilities=(spy_ineligibility,),
            submitted_run_keys_by_digest=_submitted_run_keys(spy_ineligibility.run_key),
            enabled_strategy_configs=_real_source_strategy_configs("spy_mean_reversion"),
            enabled_strategy_timeframes=_real_source_strategy_timeframes("spy_mean_reversion"),
        )

        summary_path = next(p for p in written if p.name == "phase9_verification_summary.json")
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        assert summary["eligible_strategy_names"] == ["qqq_mean_reversion"]
        assert summary["capital_safety_ineligible_strategy_names"] == ["spy_mean_reversion"]

    def test_ineligibility_with_wrong_terminal_authority_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        ineligibility = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )
        from tradebot.backtest.validation_models import build_validation_candidate_ineligibility

        stale = build_validation_candidate_ineligibility(
            run_key=ineligibility.run_key,
            run_id=ineligibility.run_id,
            sidecar_content_hash=ineligibility.sidecar_content_hash,
            evidence=ineligibility.evidence,
            captured_at=ineligibility.captured_at,
            terminal_authority_sha256="c" * 64,
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="terminal_authority_sha256"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(stale,),
                submitted_run_keys_by_digest=_submitted_run_keys(stale.run_key),
                enabled_strategy_configs=_real_source_strategy_configs("qqq_mean_reversion"),
                enabled_strategy_timeframes=_real_source_strategy_timeframes("qqq_mean_reversion"),
            )
        assert not output_dir.exists()

    def test_ineligibility_referencing_an_unknown_fold_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        unknown_fold = _make_fold(9)
        ineligibility = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=unknown_fold,
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="fold plan"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(ineligibility,),
                submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
                enabled_strategy_configs=_real_source_strategy_configs("qqq_mean_reversion"),
                enabled_strategy_timeframes=_real_source_strategy_timeframes("qqq_mean_reversion"),
            )
        assert not output_dir.exists()

    def test_ineligibility_with_mismatched_evidence_strategy_id_is_refused(
        self, tmp_path: Path
    ) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        run_key_kwargs = _baseline_receipt_kwargs(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
            run_stage="inner_validation",
            score_start=folds[0].train_start,
            score_end=folds[0].score_start,
        )
        run_key_kwargs.update(replay_start=folds[0].train_start, replay_end=folds[0].score_start)
        run_key = _make_run_key(**run_key_kwargs)
        from datetime import UTC, datetime

        from tradebot.backtest.validation_models import build_validation_candidate_ineligibility

        mismatched_evidence = _build_capital_safety_evidence(strategy_id="spy_mean_reversion")
        ineligibility = build_validation_candidate_ineligibility(
            run_key=run_key,
            run_id="run-1",
            sidecar_content_hash="a" * 64,
            evidence=mismatched_evidence,
            captured_at=datetime(2026, 1, 2, tzinfo=UTC),
            terminal_authority_sha256=validation_terminal_authority_sha256(),
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="evidence.strategy_id"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(ineligibility,),
                submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
            )
        assert not output_dir.exists()

    def test_ineligibility_with_wrong_symbol_is_refused(self, tmp_path: Path) -> None:
        """Phase 9 P1-1 remediation: `evidence.strategy_id` matching
        `run_key.strategy_name` alone never proves `evidence.symbol` is
        genuine -- a qqq_mean_reversion ineligibility whose own evidence
        still carries SPY's real symbol must never authenticate."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        run_key_kwargs = _baseline_receipt_kwargs(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
            run_stage="inner_validation",
            score_start=folds[0].train_start,
            score_end=folds[0].score_start,
        )
        run_key_kwargs.update(replay_start=folds[0].train_start, replay_end=folds[0].score_start)
        run_key = _make_run_key(**run_key_kwargs)
        from datetime import UTC, datetime

        from tradebot.backtest.validation_models import build_validation_candidate_ineligibility

        wrong_symbol_evidence = _build_capital_safety_evidence(
            strategy_id="qqq_mean_reversion", symbol="SPY"
        )
        ineligibility = build_validation_candidate_ineligibility(
            run_key=run_key,
            run_id="run-1",
            sidecar_content_hash="a" * 64,
            evidence=wrong_symbol_evidence,
            captured_at=datetime(2026, 1, 2, tzinfo=UTC),
            terminal_authority_sha256=validation_terminal_authority_sha256(),
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="evidence.symbol"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(ineligibility,),
                submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
                enabled_strategy_configs=_real_source_strategy_configs("qqq_mean_reversion"),
                enabled_strategy_timeframes=_real_source_strategy_timeframes("qqq_mean_reversion"),
            )
        assert not output_dir.exists()

    def test_ineligibility_with_wrong_timeframe_is_refused(self, tmp_path: Path) -> None:
        """Phase 9 P1-1 remediation: a strategy's own real, longer bar
        timeframe (gld_trend_following's real "4hour") must never
        authenticate against evidence still carrying a shorter timeframe
        (e.g. SPY/QQQ's real "15min")."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        run_key_kwargs = _baseline_receipt_kwargs(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="gld_trend_following",
            run_stage="inner_validation",
            score_start=folds[0].train_start,
            score_end=folds[0].score_start,
        )
        run_key_kwargs.update(replay_start=folds[0].train_start, replay_end=folds[0].score_start)
        run_key = _make_run_key(**run_key_kwargs)
        from datetime import UTC, datetime

        from tradebot.backtest.validation_models import build_validation_candidate_ineligibility

        wrong_timeframe_evidence = _build_capital_safety_evidence(
            strategy_id="gld_trend_following",
            symbol="GLD",
            timeframe="15minute:session_open",
        )
        ineligibility = build_validation_candidate_ineligibility(
            run_key=run_key,
            run_id="run-1",
            sidecar_content_hash="a" * 64,
            evidence=wrong_timeframe_evidence,
            captured_at=datetime(2026, 1, 2, tzinfo=UTC),
            terminal_authority_sha256=validation_terminal_authority_sha256(),
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="evidence.timeframe"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(ineligibility,),
                submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
                enabled_strategy_configs=_real_source_strategy_configs("gld_trend_following"),
                enabled_strategy_timeframes=_real_source_strategy_timeframes("gld_trend_following"),
            )
        assert not output_dir.exists()

    def test_ineligibility_with_wrong_anchor_is_refused(self, tmp_path: Path) -> None:
        """Phase 9 P1 remediation: `evidence.timeframe` must authenticate
        exactly, including the anchor half of the text -- a real session-
        anchored 4-hour strategy's own evidence carrying the identical
        amount/unit but a calendar anchor (the shape a 24/7 crypto
        instrument's own timeframe would carry) must never authenticate as
        if it were the identical timeframe."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        run_key_kwargs = _baseline_receipt_kwargs(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="gld_trend_following",
            run_stage="inner_validation",
            score_start=folds[0].train_start,
            score_end=folds[0].score_start,
        )
        run_key_kwargs.update(replay_start=folds[0].train_start, replay_end=folds[0].score_start)
        run_key = _make_run_key(**run_key_kwargs)
        from datetime import UTC, datetime

        from tradebot.backtest.validation_models import build_validation_candidate_ineligibility

        wrong_anchor_evidence = _build_capital_safety_evidence(
            strategy_id="gld_trend_following",
            symbol="GLD",
            timeframe="4hour:calendar",
        )
        ineligibility = build_validation_candidate_ineligibility(
            run_key=run_key,
            run_id="run-1",
            sidecar_content_hash="a" * 64,
            evidence=wrong_anchor_evidence,
            captured_at=datetime(2026, 1, 2, tzinfo=UTC),
            terminal_authority_sha256=validation_terminal_authority_sha256(),
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="evidence.timeframe"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(ineligibility,),
                submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
                enabled_strategy_configs=_real_source_strategy_configs("gld_trend_following"),
                enabled_strategy_timeframes=_real_source_strategy_timeframes("gld_trend_following"),
            )
        assert not output_dir.exists()

    def test_ineligibility_with_empty_timeframe_anchor_suffix_is_refused(
        self, tmp_path: Path
    ) -> None:
        """Phase 9 P1 remediation regression: the prior authentication only
        checked the "{amount}{unit}:" prefix and never authenticated
        anything after it, so an evidence timeframe carrying no anchor at
        all (an empty suffix) would previously have passed. Exact-value
        authentication must reject it like any other wrong value."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        run_key_kwargs = _baseline_receipt_kwargs(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="gld_trend_following",
            run_stage="inner_validation",
            score_start=folds[0].train_start,
            score_end=folds[0].score_start,
        )
        run_key_kwargs.update(replay_start=folds[0].train_start, replay_end=folds[0].score_start)
        run_key = _make_run_key(**run_key_kwargs)
        from datetime import UTC, datetime

        from tradebot.backtest.validation_models import build_validation_candidate_ineligibility

        empty_suffix_evidence = _build_capital_safety_evidence(
            strategy_id="gld_trend_following",
            symbol="GLD",
            timeframe="4hour:",
        )
        ineligibility = build_validation_candidate_ineligibility(
            run_key=run_key,
            run_id="run-1",
            sidecar_content_hash="a" * 64,
            evidence=empty_suffix_evidence,
            captured_at=datetime(2026, 1, 2, tzinfo=UTC),
            terminal_authority_sha256=validation_terminal_authority_sha256(),
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="evidence.timeframe"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(ineligibility,),
                submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
                enabled_strategy_configs=_real_source_strategy_configs("gld_trend_following"),
                enabled_strategy_timeframes=_real_source_strategy_timeframes("gld_trend_following"),
            )
        assert not output_dir.exists()

    def test_ineligibility_with_same_prefix_different_anchor_suffix_is_refused(
        self, tmp_path: Path
    ) -> None:
        """Phase 9 P1 remediation regression: the prior prefix-only check
        accepted *any* suffix after the authenticated "{amount}{unit}:"
        prefix, including an arbitrary, non-anchor value. Exact-value
        authentication must reject a same-prefix, different-suffix
        timeframe just like an outright wrong one."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        run_key_kwargs = _baseline_receipt_kwargs(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="gld_trend_following",
            run_stage="inner_validation",
            score_start=folds[0].train_start,
            score_end=folds[0].score_start,
        )
        run_key_kwargs.update(replay_start=folds[0].train_start, replay_end=folds[0].score_start)
        run_key = _make_run_key(**run_key_kwargs)
        from datetime import UTC, datetime

        from tradebot.backtest.validation_models import build_validation_candidate_ineligibility

        arbitrary_suffix_evidence = _build_capital_safety_evidence(
            strategy_id="gld_trend_following",
            symbol="GLD",
            timeframe="4hour:not_a_real_anchor",
        )
        ineligibility = build_validation_candidate_ineligibility(
            run_key=run_key,
            run_id="run-1",
            sidecar_content_hash="a" * 64,
            evidence=arbitrary_suffix_evidence,
            captured_at=datetime(2026, 1, 2, tzinfo=UTC),
            terminal_authority_sha256=validation_terminal_authority_sha256(),
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="evidence.timeframe"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(ineligibility,),
                submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
                enabled_strategy_configs=_real_source_strategy_configs("gld_trend_following"),
                enabled_strategy_timeframes=_real_source_strategy_timeframes("gld_trend_following"),
            )
        assert not output_dir.exists()

    def test_ineligibility_accepts_exact_equity_15_minute_session_open_timeframe(
        self, tmp_path: Path
    ) -> None:
        """Phase 9 P1 remediation: the exact real canonical timeframe text
        for an equity 15-minute, session-anchored strategy authenticates
        successfully -- exact-value authentication must never reject a
        genuinely matching value."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        ineligibility = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )
        output_dir = tmp_path / "evidence"

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(trace,),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
            ineligibilities=(ineligibility,),
            submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
            enabled_strategy_configs=_real_source_strategy_configs("qqq_mean_reversion"),
            enabled_strategy_timeframes=_real_source_strategy_timeframes("qqq_mean_reversion"),
        )
        summary = json.loads(
            next(p for p in written if p.name == "phase9_verification_summary.json").read_text(
                encoding="utf-8"
            )
        )
        assert summary["capital_safety_ineligible_count"] == 1

    def test_ineligibility_accepts_exact_session_anchored_4_hour_timeframe(
        self, tmp_path: Path
    ) -> None:
        """Phase 9 P1 remediation: the exact real canonical timeframe text
        for an equity 4-hour, session-anchored strategy authenticates
        successfully."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        ineligibility = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="gld_trend_following",
        )
        output_dir = tmp_path / "evidence"

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(trace,),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
            ineligibilities=(ineligibility,),
            submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
            enabled_strategy_configs=_real_source_strategy_configs("gld_trend_following"),
            enabled_strategy_timeframes=_real_source_strategy_timeframes("gld_trend_following"),
        )
        summary = json.loads(
            next(p for p in written if p.name == "phase9_verification_summary.json").read_text(
                encoding="utf-8"
            )
        )
        assert summary["capital_safety_ineligible_count"] == 1

    def test_ineligibility_accepts_exact_btc_calendar_1_hour_timeframe(
        self, tmp_path: Path
    ) -> None:
        """Phase 9 P1 remediation: the exact real canonical timeframe text
        for a crypto 1-hour, calendar-anchored strategy authenticates
        successfully -- proving this exact-match authentication is not
        equity/session-anchor-specific."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        ineligibility = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="btc_momentum_breakout",
        )
        output_dir = tmp_path / "evidence"

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(trace,),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
            ineligibilities=(ineligibility,),
            submitted_run_keys_by_digest=_submitted_run_keys(ineligibility.run_key),
            enabled_strategy_configs=_real_source_strategy_configs("btc_momentum_breakout"),
            enabled_strategy_timeframes=_real_source_strategy_timeframes("btc_momentum_breakout"),
        )
        summary = json.loads(
            next(p for p in written if p.name == "phase9_verification_summary.json").read_text(
                encoding="utf-8"
            )
        )
        assert summary["capital_safety_ineligible_count"] == 1

    def test_ineligibility_missing_its_submitted_request_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        ineligibility = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="already-materialized ValidationRunKey"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(ineligibility,),
                submitted_run_keys_by_digest={},
                enabled_strategy_configs=_real_source_strategy_configs("qqq_mean_reversion"),
                enabled_strategy_timeframes=_real_source_strategy_timeframes("qqq_mean_reversion"),
            )
        assert not output_dir.exists()

    def test_ineligibility_with_request_run_key_mismatch_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        ineligibility = _build_ineligibility(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )
        wrong_kwargs = _baseline_receipt_kwargs(
            policy=policy,
            manifest=manifest,
            fold=folds[0],
            candidate=_ALTERNATE_CANDIDATE,
            strategy_name="qqq_mean_reversion",
            cost_multiplier=2,
            run_stage="inner_validation",
            score_start=folds[0].train_start,
            score_end=folds[0].score_start,
        )
        wrong_kwargs.update(replay_start=folds[0].train_start, replay_end=folds[0].score_start)
        wrong_run_key = _make_run_key(**wrong_kwargs)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="does not match the exact submitted"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
                ineligibilities=(ineligibility,),
                submitted_run_keys_by_digest={ineligibility.triggering_run_digest: wrong_run_key},
                enabled_strategy_configs=_real_source_strategy_configs("qqq_mean_reversion"),
                enabled_strategy_timeframes=_real_source_strategy_timeframes("qqq_mean_reversion"),
            )
        assert not output_dir.exists()

    def test_disagreeing_receipt_in_the_identical_logical_slot_is_refused(
        self, tmp_path: Path
    ) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        extra_kwargs = {
            **_baseline_receipt_kwargs(
                policy=policy, manifest=manifest, fold=folds[0], candidate=_CANDIDATE
            ),
            "engine_version": "v2-different-engine",
        }
        colliding = _make_receipt(**extra_kwargs)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="identical (?:logical|protected) slot"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts + (colliding,),
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_missing_required_fold_cost_receipt_is_refused(self, tmp_path: Path) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        incomplete = receipts[:-1]
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="missing required"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=incomplete,
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_configured_diagnostic_multiplier_other_than_three_is_authenticated(
        self, tmp_path: Path
    ) -> None:
        """The required adversarial proof that authentication (and
        write_phase9_reports generally) never hardcodes the diagnostic cost
        multiplier at 3 -- a policy configuring a different diagnostic
        multiplier still authenticates and writes cleanly."""
        base_policy = load_validation_config(DEFAULT_CONFIG_DIR)
        policy = ValidationConfig.model_validate(
            {**base_policy.model_dump(mode="json"), "diagnostic_cost_multipliers": [5]}
        )
        folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
        manifest = _minimal_manifest(tmp_path)
        verdict = classify_strategy(_eligible_evidence())
        receipts = _full_coverage_receipts(
            policy=policy, manifest=manifest, folds=folds, candidate=_CANDIDATE
        )
        assert any(r.run_key.cost_multiplier == 5 for r in receipts)
        assert not any(r.run_key.cost_multiplier == 3 for r in receipts)

        written = write_phase9_reports(
            tmp_path / "evidence",
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(
                _authenticated_trace(
                    policy=policy, folds=folds, verdict=verdict, receipts=receipts
                ),
            ),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        assert written


# ---------------------------------------------------------------------------
# Phase 9 Packet B remediation: canonical selection_trace.jsonl.
# ---------------------------------------------------------------------------


class TestSelectionTraceWriting:
    def test_selection_trace_entries_are_written_sorted_by_strategy_name(
        self, tmp_path: Path
    ) -> None:
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
        manifest = _minimal_manifest(tmp_path)
        eligible_verdict = classify_strategy(_eligible_evidence())
        parked_verdict = classify_strategy(
            _eligible_evidence(
                strategy_name="qqq_mean_reversion", has_profitable_neighborhood=False
            )
        )
        spy_receipts = _full_coverage_receipts(
            policy=policy, manifest=manifest, folds=folds, candidate=_CANDIDATE
        )
        qqq_receipts = _full_coverage_receipts(
            policy=policy,
            manifest=manifest,
            folds=folds,
            candidate=_CANDIDATE,
            strategy_name="qqq_mean_reversion",
        )

        written = write_phase9_reports(
            tmp_path / "evidence",
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={
                "qqq_mean_reversion": (_CANDIDATE,),
                "spy_mean_reversion": (_CANDIDATE,),
            },
            receipts=spy_receipts + qqq_receipts,
            verdicts=(eligible_verdict, parked_verdict),
            selection_trace=(
                _authenticated_trace(
                    policy=policy,
                    folds=folds,
                    verdict=eligible_verdict,
                    receipts=spy_receipts,
                ),
                _authenticated_trace(
                    policy=policy,
                    folds=folds,
                    verdict=parked_verdict,
                    receipts=qqq_receipts,
                ),
            ),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        trace_path = next(p for p in written if p.name == "selection_trace.jsonl")
        lines = trace_path.read_text(encoding="utf-8").splitlines()
        assert len(lines) == 2
        entries = [json.loads(line) for line in lines]
        assert [e["strategy_name"] for e in entries] == ["qqq_mean_reversion", "spy_mean_reversion"]

    def test_empty_selection_trace_is_refused_before_output(self, tmp_path: Path) -> None:
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
        manifest = _minimal_manifest(tmp_path)
        verdict = classify_strategy(_eligible_evidence())

        receipts = _full_coverage_receipts(
            policy=policy, manifest=manifest, folds=folds, candidate=_CANDIDATE
        )
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="exact same strategy set"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
            )
        assert not output_dir.exists()

    def test_holdout_seal_sha256_must_match_the_authoritative_value(self, tmp_path: Path) -> None:
        """Phase 9 Packet B remediation: write_phase9_reports must never
        merely check that every strategy trace *agrees with itself* on
        holdout_seal_sha256 -- it must independently require that shared
        value to equal the caller's own already-registry-sealed
        holdout_seal_sha256, so a wrong (or forged) seal value embedded in
        every trace entry can never slip through just because it is
        internally consistent."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="holdout_seal_sha256"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
                holdout_seal_sha256="b" * 64,
            )
        assert not output_dir.exists()

    def test_holdout_seal_sha256_is_required_when_selection_trace_is_present(
        self, tmp_path: Path
    ) -> None:
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        output_dir = tmp_path / "evidence"
        with pytest.raises(ValueError, match="holdout_seal_sha256"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=(trace,),
            )
        assert not output_dir.exists()

    def test_selection_trace_entry_missing_strategy_name_is_refused(self, tmp_path: Path) -> None:
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
        manifest = _minimal_manifest(tmp_path)
        verdict = classify_strategy(_eligible_evidence())
        receipts = _full_coverage_receipts(
            policy=policy, manifest=manifest, folds=folds, candidate=_CANDIDATE
        )
        output_dir = tmp_path / "evidence"

        with pytest.raises(ValueError, match="strategy_name"):
            write_phase9_reports(
                output_dir,
                validation_config=policy,
                dataset_manifest=manifest,
                folds=folds,
                candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
                receipts=receipts,
                verdicts=(verdict,),
                selection_trace=({"note": "no strategy name"},),
            )
        assert not output_dir.exists()


class TestQuantizeMetricDecimal:
    def test_high_precision_float_is_quantized_to_the_canonical_decimal_scale(self) -> None:
        """Phase 8's own `metrics.py` (`RatioResult.value`, `TradeMetrics.
        net_profit`) deliberately types every ratio/percentage/profit
        figure as a plain `float` -- `str(float)` can legitimately carry
        more significant digits than any `CanonicalDecimal` field accepts
        (a genuine binary-floating-point representation artifact, not a
        bug in the underlying value; discovered via a real ATR-trailing-
        stop-derived drawdown of `5.51853150970796300`, which crashed
        `InnerValidationEvidence` construction with "expected at most 8
        fractional digits" before this fix). Every float-sourced metric
        must be quantized before it is ever assigned to a CanonicalDecimal
        field."""
        from tradebot.backtest.validation_report import _quantize_metric_decimal

        quantized = _quantize_metric_decimal(5.51853150970796300)
        assert quantized == Decimal("5.51853151")
        # CanonicalDecimal's own MAX_SUPPORTED_SCALE=8 boundary check.
        assert -quantized.as_tuple().exponent <= 8

    def test_quantization_uses_round_half_even_never_ambient_context(self) -> None:
        from tradebot.backtest.validation_report import _quantize_metric_decimal

        # Exactly halfway at the 9th fractional digit -- ROUND_HALF_EVEN
        # rounds to the nearest *even* 8th digit, deterministically,
        # regardless of the ambient decimal context's own rounding mode.
        assert _quantize_metric_decimal(1.000000015) == Decimal("1.00000002")
        assert _quantize_metric_decimal(1.000000025) == Decimal("1.00000002")

    def test_strictly_positive_floors_an_extremely_small_ratio_instead_of_rounding_to_zero(
        self,
    ) -> None:
        """`RatioResult.defined(gross_win / abs(gross_loss))` (metrics.py)
        can never produce a non-positive *defined* profit factor -- the
        `gross_loss == 0` branch is always routed to `undefined` first --
        but an extremely lopsided real win/loss ratio can still be smaller
        than the smallest representable `CanonicalDecimal` quantum
        (`1e-8`). Naive ROUND_HALF_EVEN quantization would round such a
        value down to exactly `0`, silently violating every profit-factor
        field's own "positive when defined" domain invariant (discovered
        as a real `InnerValidationEvidence` construction crash). `strictly_
        positive=True` floors at the smallest positive quantum instead."""
        from tradebot.backtest.validation_report import _quantize_metric_decimal

        assert _quantize_metric_decimal(1e-12, strictly_positive=True) == Decimal("0.00000001")
        # A genuinely representable positive value is never altered.
        assert _quantize_metric_decimal(0.5, strictly_positive=True) == Decimal("0.5")
        # strictly_positive is a no-op for a value that already quantizes
        # to something at or above the smallest positive quantum.
        assert _quantize_metric_decimal(5.51853150970796300, strictly_positive=True) == Decimal(
            "5.51853151"
        )


class TestSnapshotClosedRunDirEliminatesToctou:
    def test_live_run_dir_mutation_after_snapshot_never_affects_the_snapshot(
        self, tmp_path: Path
    ) -> None:
        """Phase 9 Packet B remediation: eliminate TOCTOU double reads.
        `_snapshot_closed_run_dir` copies real bytes into `destination_root`
        -- a full byte-for-byte copy, never a hardlink or other
        shared-inode/shared-storage reference -- so a live mutation of
        `run_dir`'s own files (a concurrent writer, or a hostile actor with
        access to the shared `runs-store`) occurring *after* the snapshot
        has already completed can never be observed through the snapshot.
        This is the regression proof for the classic "verify manifest.json,
        then separately re-open it inside `read_verified_backtest_
        artifacts`" TOCTOU window this one-pass snapshot closes: every
        later manifest/result/run_id/config/data/provenance/metrics/control
        check reads only the frozen snapshot, never `run_dir` again."""
        from tradebot.backtest.validation_report import _snapshot_closed_run_dir

        run_dir = tmp_path / "run"
        run_dir.mkdir()
        original_data = b"original-content"
        original_sha256 = hashlib.sha256(original_data).hexdigest()
        (run_dir / "config.json").write_bytes(original_data)
        manifest_payload = {
            "schema_version": 1,
            "run_id": "a" * 64,
            "files": [{"name": "config.json", "sha256": original_sha256}],
        }
        manifest_bytes = json.dumps(manifest_payload).encode("utf-8")
        (run_dir / "manifest.json").write_bytes(manifest_bytes)

        snapshot_root = _snapshot_closed_run_dir(run_dir, tmp_path / "snapshot")

        # A concurrent mutation of the *live* run_dir, strictly after the
        # snapshot above has already read and copied every byte.
        (run_dir / "config.json").write_bytes(b"mutated-live-content")
        (run_dir / "manifest.json").write_bytes(
            json.dumps({**manifest_payload, "run_id": "b" * 64}).encode("utf-8")
        )

        assert (snapshot_root / "config.json").read_bytes() == original_data
        assert (snapshot_root / "manifest.json").read_bytes() == manifest_bytes

    def test_content_drifted_between_manifest_and_source_read_is_refused(
        self, tmp_path: Path
    ) -> None:
        """A run_dir whose manifest.json disagrees with a source file's own
        bytes *at the exact moment of the snapshot read* (a genuinely
        corrupt/tampered closed run, as opposed to a later live mutation)
        must still fail closed, never silently snapshot the drifted bytes
        as if they were verified."""
        from tradebot.backtest.validation_report import _snapshot_closed_run_dir

        run_dir = tmp_path / "run"
        run_dir.mkdir()
        (run_dir / "config.json").write_bytes(b"actual-content")
        manifest_payload = {
            "schema_version": 1,
            "run_id": "a" * 64,
            "files": [{"name": "config.json", "sha256": "0" * 64}],
        }
        (run_dir / "manifest.json").write_text(json.dumps(manifest_payload), encoding="utf-8")

        with pytest.raises(ArtifactIntegrityError, match="checksum drift"):
            _snapshot_closed_run_dir(run_dir, tmp_path / "snapshot")


# ---------------------------------------------------------------------------
# Phase 9 Packet B remediation: diagnostic evidence is durably reported but
# structurally cannot influence selection/classification -- classify_strategy
# is a pure function of StrategyValidationEvidence, and its own eligibility
# predicates never read a `_3x`-suffixed field (see validation_report.py's
# classify_strategy, which this test asserts by direct inspection: two
# evidences differing *only* in their `_3x` diagnostic fields always produce
# the identical verdict).
# ---------------------------------------------------------------------------


class TestDiagnosticEvidenceNeverInfluencesSelection:
    def test_changing_only_diagnostic_fields_leaves_verdict_unchanged(self) -> None:
        baseline = _eligible_evidence()
        diagnostic_only_change = _eligible_evidence(
            outer_oos_net_profit_3x=Decimal("-999"),
            outer_oos_profit_factor_3x=Decimal("0.01"),
            holdout_net_profit_3x=Decimal("-999"),
            holdout_profit_factor_3x=Decimal("0.01"),
        )
        verdict_baseline = classify_strategy(baseline)
        verdict_changed = classify_strategy(diagnostic_only_change)
        assert verdict_baseline.classification == verdict_changed.classification
        assert verdict_baseline.selected_candidate == verdict_changed.selected_candidate
        assert verdict_baseline.reasons == verdict_changed.reasons


# ---------------------------------------------------------------------------
# Confirmed Critical remediation: write_phase9_reports's own two-phase
# runs-store relocation (root/runs-store -> fixed backup -> report stage ->
# root) must never strand the sole authoritative runs-store at an
# undiscoverable path. Before this remediation the final leg moved the
# backup into a *randomly*-named stage directory; a true process death
# between that move and the stage's own promotion onto root left the
# runs-store reachable only from a path no later call could ever
# rediscover. Every fixed sibling path (backup, report stage) must always
# be reconcilable back onto root/runs-store by the *next* call, before that
# call inspects root's other content or does any of its own normal work.
# ---------------------------------------------------------------------------


def _spawn_target_crash_after_stage_runs_store_move(output_dir_str: str, tmp_path_str: str) -> None:
    """`multiprocessing.Process` target (spawn context, module-level so it
    is picklable by reference): reproduces true, uncatchable process death
    -- `os._exit`, never caught by any Python exception handler, and so
    none of `write_phase9_reports`'s own except/finally recovery blocks
    ever run for it -- striking exactly at this function's own confirmed-
    critical crash point: after its two-phase runs-store move has already
    relocated the sole authoritative runs-store into its own fixed report
    stage (`moved_runs_store` is True), but strictly before that stage is
    ever renamed onto `root`. Only the *next* call's own top-of-call
    reconciliation can ever recover it afterward."""
    import os
    from pathlib import Path

    import tradebot.backtest.validation_report as report_module

    output_dir = Path(output_dir_str)
    tmp_path = Path(tmp_path_str)
    report_module._authenticate_artifact_evidence = lambda **_kwargs: None

    policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
    trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)

    real_rmdir = Path.rmdir

    def _exit_on_root_rmdir(self: Path) -> None:
        if self == output_dir:
            os._exit(137)
        real_rmdir(self)

    Path.rmdir = _exit_on_root_rmdir

    report_module.write_phase9_reports(
        output_dir,
        validation_config=policy,
        dataset_manifest=manifest,
        folds=folds,
        candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
        receipts=receipts,
        verdicts=(verdict,),
        selection_trace=(trace,),
        holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
    )


class TestStageStrandCrashRecovery:
    def test_true_process_death_after_stage_runs_store_move_is_recovered_by_next_call(
        self, tmp_path: Path
    ) -> None:
        """Confirmed Critical regression proof. See the module for the exact
        crash point this reproduces."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        output_dir = tmp_path / "evidence"
        runs_store = output_dir / "runs-store"
        runs_store.mkdir(parents=True)
        marker = runs_store / "owned.marker"
        marker.write_bytes(b"precious-backtest-artifacts")

        ctx = multiprocessing.get_context("spawn")
        process = ctx.Process(
            target=_spawn_target_crash_after_stage_runs_store_move,
            args=(str(output_dir), str(tmp_path)),
        )
        process.start()
        process.join(timeout=60)
        assert process.exitcode == 137, f"child did not hard-exit as expected: {process.exitcode!r}"

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(trace,),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        assert written
        recovered_marker = output_dir / "runs-store" / "owned.marker"
        assert recovered_marker.read_bytes() == b"precious-backtest-artifacts"
        names = {p.name for p in written}
        assert "spy_mean_reversion.json" in names
        assert "phase9_verification_summary.json" in names
        assert not list(tmp_path.glob(".evidence-reports-*"))
        assert not list(tmp_path.glob(".evidence.runs-store-backup"))

    def test_stranded_fixed_stage_with_root_absent_is_restored_not_deleted(
        self, tmp_path: Path
    ) -> None:
        """A fixed report stage holding a stranded runs-store, discovered
        when `root` does not exist at all (the crash struck after root's
        own `rmdir()` succeeded but before `stage` was ever renamed onto
        it), must still be rescued -- never silently discarded -- because
        it is the sole authoritative copy of expensive backtest artifacts."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        output_dir = tmp_path / "evidence"
        stage = tmp_path / ".evidence-reports-stage"
        stage_runs_store = stage / "runs-store"
        stage_runs_store.mkdir(parents=True)
        marker = stage_runs_store / "owned.marker"
        marker.write_bytes(b"stranded-in-stage")
        (stage / "candidate_catalog.json").write_bytes(b"leftover-partial-write")

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(trace,),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        assert written
        assert (output_dir / "runs-store" / "owned.marker").read_bytes() == b"stranded-in-stage"
        assert not stage.exists()
        assert not (tmp_path / ".evidence.runs-store-backup").exists()

    def test_root_present_without_runs_store_backup_or_stage_writes_normally(
        self, tmp_path: Path
    ) -> None:
        """No stranded stage or backup, and root exists but genuinely has
        no runs-store of its own (an ordinary first publish over an
        already-created, still-empty output directory) -- the new
        reconciliation must be a pure no-op here and every report must
        still be written normally."""
        policy = load_validation_config(DEFAULT_CONFIG_DIR)
        folds = (_make_fold(0), _make_fold(1, kind="final_holdout"))
        manifest = _minimal_manifest(tmp_path)
        verdict = classify_strategy(_eligible_evidence())
        receipts = _full_coverage_receipts(
            policy=policy, manifest=manifest, folds=folds, candidate=_CANDIDATE
        )
        output_dir = tmp_path / "evidence"
        output_dir.mkdir(parents=True)

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(
                _authenticated_trace(
                    policy=policy, folds=folds, verdict=verdict, receipts=receipts
                ),
            ),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        names = {p.name for p in written}
        assert "spy_mean_reversion.json" in names
        assert not (output_dir / "runs-store").exists()

    def test_stage_and_backup_both_present_stage_takes_deterministic_precedence(
        self, tmp_path: Path
    ) -> None:
        """A fixed stage and a fixed backup can never both hold a genuine
        runs-store under this function's own single-writer move pipeline
        (root -> backup -> stage) except as a defensive/adversarial
        state -- the stage is strictly later in that pipeline than the
        backup, so it must always win deterministically over a stale
        backup, never the reverse and never an ambiguous failure."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        output_dir = tmp_path / "evidence"
        output_dir.mkdir(parents=True)
        stage = tmp_path / ".evidence-reports-stage"
        (stage / "runs-store").mkdir(parents=True)
        (stage / "runs-store" / "owned.marker").write_bytes(b"from-stage")
        backup = tmp_path / ".evidence.runs-store-backup"
        backup.mkdir(parents=True)
        (backup / "owned.marker").write_bytes(b"from-backup")

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(trace,),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        assert written
        assert (output_dir / "runs-store" / "owned.marker").read_bytes() == b"from-stage"
        assert not stage.exists()
        assert not backup.exists()

    def test_stranded_stage_without_runs_store_is_discarded_and_root_runs_store_preserved(
        self, tmp_path: Path
    ) -> None:
        """A fixed stage stranded from a crash *before* the runs-store move
        even started (only ordinary report payload files, no `runs-store`
        subdirectory) carries nothing worth rescuing -- every report file
        it holds is always cheaply, deterministically reproducible -- and
        must simply be discarded, leaving root's own already-authoritative
        runs-store completely untouched."""
        policy, manifest, folds, verdict, receipts = _authentication_baseline(tmp_path)
        trace = _authenticated_trace(policy=policy, folds=folds, verdict=verdict, receipts=receipts)
        output_dir = tmp_path / "evidence"
        runs_store = output_dir / "runs-store"
        runs_store.mkdir(parents=True)
        marker = runs_store / "owned.marker"
        marker.write_bytes(b"authoritative-in-root")
        stage = tmp_path / ".evidence-reports-stage"
        stage.mkdir(parents=True)
        (stage / "candidate_catalog.json").write_bytes(b"leftover-partial-write")

        written = write_phase9_reports(
            output_dir,
            validation_config=policy,
            dataset_manifest=manifest,
            folds=folds,
            candidates_by_strategy={"spy_mean_reversion": (_CANDIDATE,)},
            receipts=receipts,
            verdicts=(verdict,),
            selection_trace=(trace,),
            holdout_seal_sha256=_HOLDOUT_SEAL_SHA256,
        )
        assert written
        assert marker.read_bytes() == b"authoritative-in-root"
        assert not stage.exists()
        assert not (tmp_path / ".evidence.runs-store-backup").exists()
