"""Tests for tradebot.backtest.validation_runner (Phase 9 Task 5)."""

from __future__ import annotations

import hashlib
import inspect
import json
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from tradebot.backtest.artifact_reader import ArtifactIntegrityError
from tradebot.backtest.artifacts import BacktestRunProvenance
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.validation_runner import (
    ValidationRunError,
    ValidationRunner,
    ValidationRunRequest,
    build_validation_run_key,
    hash_config_file,
    hash_materialized_data,
    hash_runtime_config_dir,
)
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config, load_settings
from tradebot.execution.admission.risk_context_service import RiskContextService

NOW = datetime(2026, 1, 2, 14, 30, tzinfo=UTC)
_REPLAY_START = NOW - timedelta(days=1)
_REPLAY_END = NOW + timedelta(days=1)


@pytest.fixture(autouse=True)
def _reset_risk_context_service():
    yield
    RiskContextService._reset_for_testing()


def _default_provenance() -> BacktestRunProvenance:
    return BacktestRunProvenance(
        settings=load_settings(DEFAULT_CONFIG_DIR),
        risk_config=load_risk_config(DEFAULT_CONFIG_DIR),
        strategy_configs=(),
    )


def _write_backtest_config(tmp_path: Path, name: str, **fields: object) -> Path:
    path = tmp_path / name
    path.write_text(yaml.safe_dump(fields) if fields else "{}\n", encoding="utf-8")
    return path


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
    """A local runtime config dir copying the real committed
    settings.yaml/risk.yaml verbatim with an empty strategies/ subdirectory
    -- every real committed strategy remains `enabled: false`, so
    run_backtest composes zero strategies and completes almost instantly."""
    config_dir = tmp_path / name
    (config_dir / "strategies").mkdir(parents=True)
    (config_dir / "settings.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "settings.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    (config_dir / "risk.yaml").write_text(
        (DEFAULT_CONFIG_DIR / "risk.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    return config_dir


def _make_request(
    tmp_path: Path,
    *,
    name_suffix: str,
    symbol: str = "SPY",
    bar_count: int = 2,
    score_start: datetime | None = None,
    score_end: datetime | None = None,
) -> ValidationRunRequest:
    inputs_dir = tmp_path / f"inputs-{name_suffix}"
    inputs_dir.mkdir()
    config_path = _write_backtest_config(inputs_dir, "config.yaml", starting_cash="10000.00")
    data_path = _write_bars(inputs_dir, "data.jsonl", bar_count, symbol=symbol)
    runtime_dir = _runtime_config_dir(inputs_dir)
    run_key = build_validation_run_key(
        strategy_name=f"strategy-{name_suffix}",
        validation_policy_sha256="a" * 64,
        dataset_manifest_sha256="b" * 64,
        fold_sha256="c" * 64,
        candidate_hash="d" * 64,
        backtest_config=BacktestConfig.model_validate(
            yaml.safe_load(config_path.read_text(encoding="utf-8"))
        ),
        config_sha256=hash_config_file(config_path),
        data_sha256=hash_materialized_data((data_path,)),
        runtime_config_sha256=hash_runtime_config_dir(runtime_dir),
        cost_multiplier=1,
        provenance=_default_provenance(),
        run_stage="training" if score_start is None else "outer_oos",
        replay_start=_REPLAY_START,
        replay_end=_REPLAY_END,
        score_start=score_start,
        score_end=score_end,
    )
    return ValidationRunRequest(
        run_key=run_key,
        config_path=config_path,
        data_paths=(data_path,),
        runtime_config_dir=runtime_dir,
        score_start=score_start,
        score_end=score_end,
    )


def _thread_runner(tmp_path: Path, output_name: str = "out") -> ValidationRunner:
    """A ValidationRunner backed by a ThreadPoolExecutor -- still launches
    every candidate as a genuine `scripts/run_backtest.py` subprocess (see
    `_run_candidate_subprocess`), but keeps tests fast and lets tests
    monkeypatch/instrument that module-level function directly, since
    threads (unlike ProcessPoolExecutor workers) share this test process."""
    return ValidationRunner(
        tmp_path / output_name, max_workers=2, executor_factory=lambda: ThreadPoolExecutor(2)
    )


class TestBuildValidationRunKey:
    def test_deterministic_for_identical_inputs(self) -> None:
        config = BacktestConfig()
        provenance = _default_provenance()
        first = build_validation_run_key(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=config,
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=provenance,
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        second = build_validation_run_key(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=config,
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=provenance,
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        assert first == second
        assert first.digest == second.digest

    @pytest.mark.parametrize(
        "field,value",
        [
            ("candidate_hash", "e" * 64),
            ("fold_sha256", "f" * 64),
            ("cost_multiplier", 2),
            ("strategy_name", "other_strategy"),
            ("config_sha256", "6" * 64),
            ("data_sha256", "3" * 64),
            ("runtime_config_sha256", "4" * 64),
        ],
    )
    def test_changing_any_identity_field_changes_the_digest(self, field, value) -> None:
        base_kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**base_kwargs)
        base_kwargs[field] = value
        changed = build_validation_run_key(**base_kwargs)
        assert baseline.digest != changed.digest

    def test_provenance_content_change_changes_the_digest(self) -> None:
        base_kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        settings = load_settings(DEFAULT_CONFIG_DIR)
        risk_config = load_risk_config(DEFAULT_CONFIG_DIR)
        baseline = build_validation_run_key(
            provenance=BacktestRunProvenance(
                settings=settings, risk_config=risk_config, strategy_configs=()
            ),
            **base_kwargs,
        )
        from tradebot.core.config import StrategyConfig

        strategy = StrategyConfig.model_validate(
            yaml.safe_load(
                (DEFAULT_CONFIG_DIR / "strategies" / "spy_mean_reversion.yaml").read_text(
                    encoding="utf-8"
                )
            )
        )
        changed = build_validation_run_key(
            provenance=BacktestRunProvenance(
                settings=settings, risk_config=risk_config, strategy_configs=(strategy,)
            ),
            **base_kwargs,
        )
        assert baseline.digest != changed.digest
        assert baseline.provenance_version != changed.provenance_version
        assert baseline.engine_version == changed.engine_version

    def test_engine_version_changes_when_a_strategy_file_changes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """ValidationRunKey.engine_version must hash the full transitive
        shared-path source, including every tradebot/strategies/*.py file
        -- proven by perturbing exactly one strategy file's own bytes
        (through a Path.read_bytes monkeypatch, never a real edit to a
        forbidden-path file) and showing the digest moves, independent of
        any schema-version constant."""
        import pathlib

        import tradebot.strategies.mean_reversion as mean_reversion_module

        target = Path(inspect.getsourcefile(mean_reversion_module)).resolve()
        original_read_bytes = pathlib.Path.read_bytes

        def _maybe_perturbed(self: pathlib.Path) -> bytes:
            data = original_read_bytes(self)
            if self.resolve() == target:
                return data + b"\n# perturbed-for-test\n"
            return data

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(pathlib.Path, "read_bytes", _maybe_perturbed)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest

    def test_engine_version_changes_when_a_risk_submodule_changes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """engine_version must hash every tradebot/risk/*.py submodule
        risk_context_service actually imports -- proven by perturbing
        exactly one risk submodule's own bytes (through a Path.read_bytes
        monkeypatch, never a real edit to a forbidden-path file)."""
        import pathlib

        import tradebot.risk.daily_loss_guard as daily_loss_guard_module

        target = Path(inspect.getsourcefile(daily_loss_guard_module)).resolve()
        original_read_bytes = pathlib.Path.read_bytes

        def _maybe_perturbed(self: pathlib.Path) -> bytes:
            data = original_read_bytes(self)
            if self.resolve() == target:
                return data + b"\n# perturbed-for-test\n"
            return data

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(pathlib.Path, "read_bytes", _maybe_perturbed)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest

    def test_risk_submodules_imported_by_is_discovered_never_hardcoded(self) -> None:
        """The exact 9 tradebot/risk/*.py submodules the v1 audit named
        (daily_loss_guard, drawdown_guard, control_state, atr_stop_sizing,
        position_limits, spy_qqq_open_risk_guard, account_exclusivity,
        atr_evidence_authority, broker_snapshot_authority) must each be
        discovered by parsing risk_context_service's own real imports --
        never a hand-picked literal list this test could drift from."""
        import tradebot.backtest.validation_runner as validation_runner_module

        discovered = validation_runner_module._risk_submodules_imported_by(
            "tradebot.execution.admission.risk_context_service"
        )
        expected_minimum = {
            "tradebot.risk.daily_loss_guard",
            "tradebot.risk.drawdown_guard",
            "tradebot.risk.control_state",
            "tradebot.risk.atr_stop_sizing",
            "tradebot.risk.position_limits",
            "tradebot.risk.spy_qqq_open_risk_guard",
            "tradebot.risk.account_exclusivity",
            "tradebot.risk.atr_evidence_authority",
            "tradebot.risk.broker_snapshot_authority",
        }
        assert expected_minimum <= set(discovered)

    def test_strategy_source_module_names_covers_every_committed_strategy_file(self) -> None:
        import tradebot.backtest.validation_runner as validation_runner_module

        discovered = set(validation_runner_module._strategy_source_module_names())
        assert "tradebot.strategies.mean_reversion" in discovered
        assert "tradebot.strategies.momentum_breakout" in discovered
        assert "tradebot.strategies.trend_following" in discovered
        assert "tradebot.strategies.base" in discovered
        assert not any(name.endswith(".__init__") for name in discovered)

    def test_engine_version_is_never_a_fixed_literal(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """engine_version must be derived from actual content (this
        module's own RUN_ID_SCHEMA_VERSION/ARTIFACT_SCHEMA_VERSION import),
        never a hand-picked string -- proven by showing it moves when that
        underlying content moves."""
        import tradebot.backtest.validation_runner as validation_runner_module

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(validation_runner_module, "RUN_ID_SCHEMA_VERSION", 999999)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest

    def test_engine_version_is_not_aliased_by_swapping_two_modules_own_bytes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Phase 9 Packet B v5 remediation, invariant (B): engine_version
        must hash ordered (source identity, bytes) pairs -- never a bare
        sorted list of digests alone -- so swapping two already-hashed
        modules' own byte content between their two distinct paths must
        still change engine_version, even though the exact same multiset
        of digests would otherwise reappear under a naive "sort the
        digests" scheme."""
        import pathlib

        import tradebot.core.engine as engine_module
        import tradebot.execution.admission_gateway as gateway_module

        engine_path = Path(inspect.getsourcefile(engine_module)).resolve()
        gateway_path = Path(inspect.getsourcefile(gateway_module)).resolve()
        original_read_bytes = pathlib.Path.read_bytes
        engine_bytes = original_read_bytes(engine_path)
        gateway_bytes = original_read_bytes(gateway_path)

        def _swapped(self: pathlib.Path) -> bytes:
            resolved = self.resolve()
            if resolved == engine_path:
                return gateway_bytes
            if resolved == gateway_path:
                return engine_bytes
            return original_read_bytes(self)

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(pathlib.Path, "read_bytes", _swapped)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest

    def test_engine_version_changes_when_run_backtest_script_changes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """engine_version must cover scripts/run_backtest.py itself (design
        doc's authoritative closure list), proven by perturbing exactly its
        own bytes (through a Path.read_bytes monkeypatch)."""
        import pathlib

        import tradebot.backtest.validation_runner as validation_runner_module

        target = validation_runner_module._DEFAULT_RUN_BACKTEST_SCRIPT.resolve()
        original_read_bytes = pathlib.Path.read_bytes

        def _maybe_perturbed(self: pathlib.Path) -> bytes:
            data = original_read_bytes(self)
            if self.resolve() == target:
                return data + b"\n# perturbed-for-test\n"
            return data

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(pathlib.Path, "read_bytes", _maybe_perturbed)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest

    def test_engine_version_changes_when_a_transitive_control_adapter_changes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """engine_version's closure must reach genuinely-imported
        execution/control adapters and stores that are neither directly
        listed nor under tradebot/risk/*.py -- e.g.
        ProtectiveExitHandoffStore, imported transitively via
        tradebot.execution.admission_gateway -- proven by perturbing
        exactly that one store module's own bytes."""
        import pathlib

        import tradebot.execution.admission.protective_exit_handoff_store as store_module

        target = Path(inspect.getsourcefile(store_module)).resolve()
        original_read_bytes = pathlib.Path.read_bytes

        def _maybe_perturbed(self: pathlib.Path) -> bytes:
            data = original_read_bytes(self)
            if self.resolve() == target:
                return data + b"\n# perturbed-for-test\n"
            return data

        kwargs = dict(
            strategy_name="spy_mean_reversion",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256="5" * 64,
            data_sha256="1" * 64,
            runtime_config_sha256="2" * 64,
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        baseline = build_validation_run_key(**kwargs)
        monkeypatch.setattr(pathlib.Path, "read_bytes", _maybe_perturbed)
        changed = build_validation_run_key(**kwargs)
        assert baseline.engine_version != changed.engine_version
        assert baseline.digest != changed.digest


class TestValidationRunRequestMaterializedInputBinding:
    """Phase 9 Packet B v6c remediation: `ValidationRunRequest` re-hashes
    its own already-materialized `config_path`/`data_paths`/
    `runtime_config_dir` bytes from disk on every ordinary reconstruction,
    and fails closed when any of them disagrees with what `run_key` itself
    already records."""

    def test_rejects_a_config_path_mutated_after_run_key_construction(self, tmp_path: Path) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        request.config_path.write_text(
            yaml.safe_dump({"starting_cash": "20000.00"}), encoding="utf-8"
        )

        with pytest.raises(ValueError, match="config_sha256"):
            ValidationRunRequest.model_validate(request.model_dump(mode="python"))

    def test_rejects_a_data_path_mutated_after_run_key_construction(self, tmp_path: Path) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        request.data_paths[0].write_text(
            request.data_paths[0].read_text(encoding="utf-8") + "\n", encoding="utf-8"
        )

        with pytest.raises(ValueError, match="data_sha256"):
            ValidationRunRequest.model_validate(request.model_dump(mode="python"))

    def test_rejects_a_runtime_config_dir_mutated_after_run_key_construction(
        self, tmp_path: Path
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        settings_path = request.runtime_config_dir / "settings.yaml"
        settings_path.write_text(settings_path.read_text(encoding="utf-8") + "\n", encoding="utf-8")

        with pytest.raises(ValueError, match="runtime_config_sha256"):
            ValidationRunRequest.model_validate(request.model_dump(mode="python"))


class TestRunCandidateSubprocessWorkerSideToctouGuard:
    """Phase 9 Packet B v6c remediation: `_run_candidate_subprocess` itself
    (the code that actually runs inside a `ProcessPoolExecutor` worker) must
    re-verify `request`'s own materialized inputs immediately before
    launching the real subprocess -- closing the TOCTOU window between
    `ValidationRunRequest`'s own parent-process, construction-time re-hash
    and this worker's own later read of the identical paths, which a
    request already validated once (and therefore never re-validated again
    by `ValidationRunRequest`'s own model validators) could otherwise slip
    through unnoticed."""

    def _call_run_candidate_subprocess(self, tmp_path: Path, request: ValidationRunRequest):
        import tradebot.backtest.validation_runner as validation_runner_module

        return validation_runner_module._run_candidate_subprocess(
            request,
            output_root=tmp_path / "out",
            python_executable=validation_runner_module.sys.executable,
            run_backtest_script=validation_runner_module._DEFAULT_RUN_BACKTEST_SCRIPT,
            repo_root=validation_runner_module._REPO_ROOT,
        )

    def test_rejects_a_config_path_mutated_after_request_construction(self, tmp_path: Path) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        request.config_path.write_text(
            yaml.safe_dump({"starting_cash": "20000.00"}), encoding="utf-8"
        )

        with pytest.raises(ValidationRunError, match="config_sha256"):
            self._call_run_candidate_subprocess(tmp_path, request)

    def test_rejects_a_data_path_mutated_after_request_construction(self, tmp_path: Path) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        request.data_paths[0].write_text(
            request.data_paths[0].read_text(encoding="utf-8") + "\n", encoding="utf-8"
        )

        with pytest.raises(ValidationRunError, match="data_sha256"):
            self._call_run_candidate_subprocess(tmp_path, request)

    def test_rejects_a_runtime_config_dir_mutated_after_request_construction(
        self, tmp_path: Path
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        settings_path = request.runtime_config_dir / "settings.yaml"
        settings_path.write_text(settings_path.read_text(encoding="utf-8") + "\n", encoding="utf-8")

        with pytest.raises(ValidationRunError, match="runtime_config_sha256"):
            self._call_run_candidate_subprocess(tmp_path, request)


class TestRunCandidateSubprocessSnapshotsInputsBeforeLaunch:
    """Phase 9 Packet B remediation, Important finding 1: a pre-launch hash
    check alone (`TestRunCandidateSubprocessWorkerSideToctouGuard` above)
    does not close the real race -- arbitrary wall-clock time passes
    between that check and the real child process's own independent read
    of the identical `config_path`/`data_paths`/`runtime_config_dir` paths
    (subprocess spawn overhead alone is enough). `_run_candidate_subprocess`
    must instead copy every input's exact bytes into its own worker-owned
    snapshot *before* ever launching the child, verify the snapshot against
    `request.run_key`'s own bound hashes, and pass only the snapshot paths
    as argv -- so a mutation landing on any original path after the
    snapshot copy can never reach the child, regardless of timing. Each
    test below patches `subprocess.run` to act as a Popen-boundary probe:
    it mutates every original input at the exact instant the real child
    would be launched, then delegates to the real `subprocess.run` with
    the intercepted argv completely unmodified."""

    def _call_run_candidate_subprocess(self, tmp_path: Path, request: ValidationRunRequest):
        import tradebot.backtest.validation_runner as validation_runner_module

        return validation_runner_module._run_candidate_subprocess(
            request,
            output_root=tmp_path / "out",
            python_executable=validation_runner_module.sys.executable,
            run_backtest_script=validation_runner_module._DEFAULT_RUN_BACKTEST_SCRIPT,
            repo_root=validation_runner_module._REPO_ROOT,
        )

    def test_argv_never_contains_original_mutable_paths(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        import tradebot.backtest.validation_runner as validation_runner_module

        real_run = validation_runner_module.subprocess.run
        captured: dict[str, list[str]] = {}

        def _capturing(argv, **kwargs):
            captured["argv"] = list(argv)
            return real_run(argv, **kwargs)

        monkeypatch.setattr(validation_runner_module.subprocess, "run", _capturing)

        self._call_run_candidate_subprocess(tmp_path, request)

        argv = captured["argv"]
        original_paths = {
            str(request.config_path),
            *(str(p) for p in request.data_paths),
            str(request.runtime_config_dir),
        }
        assert not (set(argv) & original_paths), (
            f"argv must never carry an original mutable path: argv={argv!r}, "
            f"original_paths={original_paths!r}"
        )

    def test_child_process_receives_only_pre_mutation_snapshot_bytes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request = _make_request(tmp_path, name_suffix="a")
        original_config_bytes = request.config_path.read_bytes()
        original_data_bytes = request.data_paths[0].read_bytes()
        settings_path = request.runtime_config_dir / "settings.yaml"
        original_settings_bytes = settings_path.read_bytes()

        import tradebot.backtest.validation_runner as validation_runner_module

        real_run = validation_runner_module.subprocess.run
        state = {"mutated": False, "verified": False}

        def _mutating_run(argv, **kwargs):
            # Popen-boundary probe: mutate every original input at the
            # exact moment the real child process would be launched --
            # strictly after any pre-launch hash check has already run.
            request.config_path.write_text(
                yaml.safe_dump({"starting_cash": "999999.00"}), encoding="utf-8"
            )
            request.data_paths[0].write_text(
                request.data_paths[0].read_text(encoding="utf-8") + "\n", encoding="utf-8"
            )
            settings_path.write_text(
                settings_path.read_text(encoding="utf-8") + "\n# tampered\n", encoding="utf-8"
            )
            state["mutated"] = True

            config_arg = Path(argv[argv.index("--config") + 1])
            data_start = argv.index("--data") + 1
            output_index = argv.index("--output")
            data_args = [Path(p) for p in argv[data_start:output_index]]
            runtime_dir_arg = Path(argv[argv.index("--runtime-config-dir") + 1])

            assert config_arg.read_bytes() == original_config_bytes
            assert data_args[0].read_bytes() == original_data_bytes
            assert (runtime_dir_arg / "settings.yaml").read_bytes() == original_settings_bytes
            state["verified"] = True

            return real_run(argv, **kwargs)

        monkeypatch.setattr(validation_runner_module.subprocess, "run", _mutating_run)

        receipt = self._call_run_candidate_subprocess(tmp_path, request)

        assert state["mutated"]
        assert state["verified"]
        assert receipt.run_key.digest == request.run_key.digest
        # The originals were genuinely mutated -- this proves the probe is a
        # real race, never a no-op.
        assert request.config_path.read_bytes() != original_config_bytes
        assert request.data_paths[0].read_bytes() != original_data_bytes
        assert settings_path.read_bytes() != original_settings_bytes


class TestValidationRunRequestScoreWindow:
    """Phase 9 Packet B focused Critical remediation, blocker (A):
    `ValidationRunRequest.score_start`/`score_end` (both-or-neither) --
    forwarded verbatim to `scripts/run_backtest.py`'s own `--score-start`/
    `--score-end` flags."""

    def test_accepts_a_valid_score_window(self, tmp_path: Path) -> None:
        request = _make_request(
            tmp_path,
            name_suffix="a",
            score_start=NOW,
            score_end=NOW + timedelta(hours=1),
        )
        assert request.score_start == NOW

    def test_rejects_score_start_without_score_end(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="score_start"):
            _make_request(tmp_path, name_suffix="a", score_start=NOW)

    def test_rejects_naive_score_start(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="UTC"):
            _make_request(
                tmp_path,
                name_suffix="a",
                score_start=datetime(2026, 1, 2, 14, 30),
                score_end=NOW + timedelta(hours=1),
            )

    def test_rejects_score_end_at_or_before_score_start(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="score_end"):
            _make_request(tmp_path, name_suffix="a", score_start=NOW, score_end=NOW)

    def test_real_subprocess_scopes_written_evidence_to_the_score_window(
        self, tmp_path: Path
    ) -> None:
        """A genuine `scripts/run_backtest.py` subprocess, launched with
        `--score-start`/`--score-end`, writes a scoped `equity_curve.jsonl`
        -- proves the flags genuinely reach and are honored by the real
        CLI, not merely stored on the request."""
        score_start = NOW + timedelta(minutes=3)
        score_end = NOW + timedelta(minutes=10)
        unscoped_request = _make_request(tmp_path, name_suffix="unscoped", bar_count=5)
        scoped_request = _make_request(
            tmp_path,
            name_suffix="scoped",
            bar_count=5,
            score_start=score_start,
            score_end=score_end,
        )
        runner = _thread_runner(tmp_path)

        (unscoped_receipt,) = runner.run((unscoped_request,))
        (scoped_receipt,) = runner.run((scoped_request,))

        def _equity_count(receipt) -> int:
            run_dir = tmp_path / "out" / receipt.run_dir
            lines = (run_dir / "equity_curve.jsonl").read_text(encoding="utf-8").splitlines()
            return len([line for line in lines if line.strip()])

        unscoped_count = _equity_count(unscoped_receipt)
        scoped_count = _equity_count(scoped_receipt)
        assert unscoped_count == 5
        assert 0 < scoped_count < unscoped_count


class TestValidationRunnerHappyPath:
    def test_runs_and_returns_a_receipt_for_each_unique_request(self, tmp_path: Path) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        request_b = _make_request(tmp_path, name_suffix="b", symbol="QQQ")
        runner = _thread_runner(tmp_path)

        receipts = runner.run((request_a, request_b))

        digests = {r.run_key.digest for r in receipts}
        assert digests == {request_a.run_key.digest, request_b.run_key.digest}
        for receipt in receipts:
            run_dir = tmp_path / "out" / receipt.run_dir
            assert (run_dir / "manifest.json").is_file()

    def test_receipts_are_always_sorted_by_digest_never_by_completion_order(
        self, tmp_path: Path
    ) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        request_b = _make_request(tmp_path, name_suffix="b", symbol="QQQ")
        request_c = _make_request(tmp_path, name_suffix="c", symbol="GLD")
        runner = _thread_runner(tmp_path)

        receipts = runner.run((request_c, request_a, request_b))

        digests = [r.run_key.digest for r in receipts]
        assert digests == sorted(digests)

    def test_deduplicates_identical_requests(self, tmp_path: Path) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)

        receipts = runner.run((request_a, request_a, request_a))

        assert len(receipts) == 1

    def test_run_with_no_requests_returns_empty_tuple(self, tmp_path: Path) -> None:
        runner = _thread_runner(tmp_path)
        assert runner.run(()) == ()


class TestValidationRunnerResume:
    def test_second_call_reuses_the_already_verified_receipt_without_relaunching(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)
        first_receipts = runner.run((request_a,))
        assert len(first_receipts) == 1

        import tradebot.backtest.validation_runner as validation_runner_module

        call_count = {"n": 0}
        original = validation_runner_module._run_candidate_subprocess

        def _counting(*args, **kwargs):
            call_count["n"] += 1
            return original(*args, **kwargs)

        monkeypatch.setattr(validation_runner_module, "_run_candidate_subprocess", _counting)

        request_b = _make_request(tmp_path, name_suffix="b", symbol="QQQ")
        second_receipts = runner.run((request_a, request_b))

        assert call_count["n"] == 1, "only the new request should have launched a subprocess"
        assert {r.run_key.digest for r in second_receipts} == {
            request_a.run_key.digest,
            request_b.run_key.digest,
        }
        assert first_receipts[0] in second_receipts

    def test_a_receipt_pointing_at_a_corrupted_run_directory_fails_closed(
        self, tmp_path: Path
    ) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)
        (receipt,) = runner.run((request_a,))

        run_dir = tmp_path / "out" / receipt.run_dir
        metrics_path = run_dir / "metrics.json"
        metrics_path.write_bytes(metrics_path.read_bytes() + b" ")

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request_a,))

    def test_malformed_receipt_file_fails_closed(self, tmp_path: Path) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)
        (receipt,) = runner.run((request_a,))

        receipt_path = tmp_path / "out" / receipt.run_dir / "receipt.json"
        receipt_path.write_text("not json", encoding="utf-8")

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request_a,))

    def test_a_receipt_pointing_at_another_runs_substituted_evidence_fails_closed(
        self, tmp_path: Path
    ) -> None:
        """Cache-authority regression: `receipt.run_key.digest` matching the
        requested digest, the run_dir's own artifacts re-verifying
        internally, and `receipt.result_hash` matching the run_dir's current
        `manifest.json` are each individually satisfiable by copying a
        *different* (but genuinely, internally self-consistent) run B's
        entire artifact set on top of run A's run_dir and refreshing only
        `result_hash` to match the swapped-in `manifest.json` -- run_key
        itself is left untouched (forging it to still claim digest A while
        holding different content is infeasible: `ValidationRunKey`'s own
        validator recomputes `digest` from its other fields). None of the
        three existing checks alone proves the run_dir's actual evidence is
        what request A's own config/data/provenance/score-window identity
        implies -- this must fail closed instead of silently returning B's
        economics labeled as A's."""
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        request_b = _make_request(tmp_path, name_suffix="b", symbol="QQQ")
        runner = _thread_runner(tmp_path)
        (receipt_a,) = runner.run((request_a,))
        (receipt_b,) = runner.run((request_b,))

        run_dir_a = tmp_path / "out" / receipt_a.run_dir
        run_dir_b = tmp_path / "out" / receipt_b.run_dir
        for path in run_dir_b.iterdir():
            if path.name == "receipt.json":
                continue
            (run_dir_a / path.name).write_bytes(path.read_bytes())

        receipt_path_a = run_dir_a / "receipt.json"
        payload = json.loads(receipt_path_a.read_text(encoding="utf-8"))
        payload["result_hash"] = hashlib.sha256(
            (run_dir_a / "manifest.json").read_bytes()
        ).hexdigest()
        receipt_path_a.write_text(json.dumps(payload), encoding="utf-8")

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request_a,))

    def test_a_validation_run_key_artifact_disagreeing_with_the_request_fails_closed(
        self, tmp_path: Path
    ) -> None:
        """Stage/replay-authority regression: `run_stage`/`replay_start`/
        `replay_end` never reach the child `run_backtest.py` process (see
        `_run_candidate_subprocess`'s own argv), so no Phase 8 artifact
        (`manifest.json`'s `run_id` included) can ever attest to them --
        only the child-produced `validation_run_key.json` sidecar can. A
        sidecar rewritten to a *different*, internally self-consistent
        `ValidationRunKey` (identical strategy/policy/dataset/fold/
        candidate/config/data/runtime-config/cost identity, but a scored
        `outer_oos` stage/window in place of the genuine unscored
        `training` stage this run_dir was actually produced under) must
        fail closed rather than silently letting a request's own protected-
        stage identity be satisfied by an unscored replay's evidence."""
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)
        (receipt_a,) = runner.run((request_a,))

        tampered_run_key = build_validation_run_key(
            strategy_name=request_a.run_key.strategy_name,
            validation_policy_sha256=request_a.run_key.validation_policy_sha256,
            dataset_manifest_sha256=request_a.run_key.dataset_manifest_sha256,
            fold_sha256=request_a.run_key.fold_sha256,
            candidate_hash=request_a.run_key.candidate_hash,
            backtest_config=BacktestConfig.model_validate(
                yaml.safe_load(request_a.config_path.read_text(encoding="utf-8"))
            ),
            config_sha256=request_a.run_key.config_sha256,
            data_sha256=request_a.run_key.data_sha256,
            runtime_config_sha256=request_a.run_key.runtime_config_sha256,
            cost_multiplier=request_a.run_key.cost_multiplier,
            provenance=_default_provenance(),
            run_stage="outer_oos",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
            score_start=NOW + timedelta(minutes=1),
            score_end=NOW + timedelta(minutes=2),
        )

        sidecar_path = tmp_path / "out" / receipt_a.run_dir / "validation_run_key.json"
        sidecar_path.write_text(
            json.dumps(tampered_run_key.model_dump(mode="json")), encoding="utf-8"
        )

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request_a,))

    def test_a_missing_validation_run_key_artifact_fails_closed(self, tmp_path: Path) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = _thread_runner(tmp_path)
        (receipt_a,) = runner.run((request_a,))

        sidecar_path = tmp_path / "out" / receipt_a.run_dir / "validation_run_key.json"
        sidecar_path.unlink()

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request_a,))


class TestValidationRunnerFreshRunCacheAuthority:
    """Fresh-run cache-authority regression: `ValidationRunRequest`'s own
    construction-time validator only re-hashes `config_path`'s raw *bytes*
    against `run_key.config_sha256`, and `runtime_config_dir`'s raw bytes
    against `run_key.runtime_config_sha256` -- it never re-parses either
    into the exact `BacktestConfig`/`BacktestRunProvenance` semantics
    `run_key.backtest_config_sha256`/`provenance_version` were actually
    hashed from. A caller that supplies a `backtest_config`/`provenance`
    object to `build_validation_run_key` that disagrees in *semantic*
    content with what genuinely parsing `config_path`/`runtime_config_dir`
    would yield (a caller bug, never legitimate) previously sailed straight
    through a *first*, fresh `_run_candidate_subprocess` launch -- the
    mismatch was only ever caught on a *second* request for the same
    digest, by `_verified_cached_receipt`'s own equivalent checks. The very
    first run must fail exactly the same way, before ever writing the
    sidecar/receipt or returning."""

    def test_a_fresh_run_rejects_config_semantics_disagreeing_with_backtest_config_sha256(
        self, tmp_path: Path
    ) -> None:
        inputs_dir = tmp_path / "inputs-config-mismatch"
        inputs_dir.mkdir()
        config_path = _write_backtest_config(inputs_dir, "config.yaml", starting_cash="10000.00")
        data_path = _write_bars(inputs_dir, "data.jsonl", 2, symbol="SPY")
        runtime_dir = _runtime_config_dir(inputs_dir)
        # `config_path` genuinely parses to `starting_cash=10000.00`, but
        # the `backtest_config` handed to `build_validation_run_key` (and
        # therefore `backtest_config_sha256`) claims a different value --
        # `config_sha256` (raw bytes) still matches, so
        # `ValidationRunRequest`'s own construction-time validator has no
        # way to catch this on its own.
        mismatched_backtest_config = BacktestConfig(starting_cash=Decimal("99999.00"))
        run_key = build_validation_run_key(
            strategy_name="strategy-config-mismatch",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=mismatched_backtest_config,
            config_sha256=hash_config_file(config_path),
            data_sha256=hash_materialized_data((data_path,)),
            runtime_config_sha256=hash_runtime_config_dir(runtime_dir),
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        request = ValidationRunRequest(
            run_key=run_key,
            config_path=config_path,
            data_paths=(data_path,),
            runtime_config_dir=runtime_dir,
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request,))

    def test_a_fresh_run_rejects_runtime_provenance_disagreeing_with_provenance_version(
        self, tmp_path: Path
    ) -> None:
        from tradebot.core.config import StrategyConfig

        inputs_dir = tmp_path / "inputs-provenance-mismatch"
        inputs_dir.mkdir()
        config_path = _write_backtest_config(inputs_dir, "config.yaml", starting_cash="10000.00")
        data_path = _write_bars(inputs_dir, "data.jsonl", 2, symbol="SPY")
        # `runtime_dir`'s own `strategies/` subdirectory is genuinely empty
        # (`_runtime_config_dir`'s own committed contract), so the real
        # `run_backtest.py` process will compose a `BacktestRunProvenance`
        # with `strategy_configs=()` -- but the `provenance` handed to
        # `build_validation_run_key` (and therefore `provenance_version`)
        # claims one enabled strategy. `runtime_config_sha256` (raw bytes)
        # still matches, so `ValidationRunRequest`'s own construction-time
        # validator has no way to catch this on its own either.
        runtime_dir = _runtime_config_dir(inputs_dir)
        strategy = StrategyConfig.model_validate(
            yaml.safe_load(
                (DEFAULT_CONFIG_DIR / "strategies" / "spy_mean_reversion.yaml").read_text(
                    encoding="utf-8"
                )
            )
        )
        mismatched_provenance = BacktestRunProvenance(
            settings=load_settings(DEFAULT_CONFIG_DIR),
            risk_config=load_risk_config(DEFAULT_CONFIG_DIR),
            strategy_configs=(strategy,),
        )
        run_key = build_validation_run_key(
            strategy_name="strategy-provenance-mismatch",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig.model_validate(
                yaml.safe_load(config_path.read_text(encoding="utf-8"))
            ),
            config_sha256=hash_config_file(config_path),
            data_sha256=hash_materialized_data((data_path,)),
            runtime_config_sha256=hash_runtime_config_dir(runtime_dir),
            cost_multiplier=1,
            provenance=mismatched_provenance,
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        request = ValidationRunRequest(
            run_key=run_key,
            config_path=config_path,
            data_paths=(data_path,),
            runtime_config_dir=runtime_dir,
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ArtifactIntegrityError):
            runner.run((request,))


class TestValidationRunnerSemanticFailure:
    def test_a_failing_candidate_raises_and_is_never_silently_retried(self, tmp_path: Path) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        # A config file that exists and whose bytes genuinely match
        # run_key.config_sha256 (so this request's own construction-time
        # re-hash succeeds), but whose content is not valid YAML, makes
        # run_backtest.py itself refuse (exit 1) -- a genuine semantic
        # failure, not a scheduler bug.
        broken_config = tmp_path / "broken-config.yaml"
        broken_config.write_text("not: valid: backtest: config\n", encoding="utf-8")
        broken_run_key = build_validation_run_key(
            strategy_name="strategy-broken",
            validation_policy_sha256="a" * 64,
            dataset_manifest_sha256="b" * 64,
            fold_sha256="c" * 64,
            candidate_hash="d" * 64,
            backtest_config=BacktestConfig(),
            config_sha256=hash_config_file(broken_config),
            data_sha256=hash_materialized_data(request_a.data_paths),
            runtime_config_sha256=hash_runtime_config_dir(request_a.runtime_config_dir),
            cost_multiplier=1,
            provenance=_default_provenance(),
            run_stage="training",
            replay_start=_REPLAY_START,
            replay_end=_REPLAY_END,
        )
        broken_request = ValidationRunRequest(
            run_key=broken_run_key,
            config_path=broken_config,
            data_paths=request_a.data_paths,
            runtime_config_dir=request_a.runtime_config_dir,
        )
        runner = _thread_runner(tmp_path)

        with pytest.raises(ValidationRunError):
            runner.run((broken_request,))


class TestValidationRunnerRealProcessPool:
    def test_default_executor_is_a_process_pool_and_a_real_run_completes(
        self, tmp_path: Path
    ) -> None:
        request_a = _make_request(tmp_path, name_suffix="a", symbol="SPY")
        runner = ValidationRunner(tmp_path / "out", max_workers=1)
        probe_executor = runner._executor_factory()
        try:
            assert isinstance(probe_executor, ProcessPoolExecutor)
        finally:
            probe_executor.shutdown(wait=True)

        receipts = runner.run((request_a,))

        assert len(receipts) == 1
        run_dir = tmp_path / "out" / receipts[0].run_dir
        assert (run_dir / "manifest.json").is_file()
