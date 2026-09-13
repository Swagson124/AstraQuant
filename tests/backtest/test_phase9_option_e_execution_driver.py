"""Synthetic, offline integration coverage for the fixed Option E driver."""

from __future__ import annotations

import ast
import builtins
import copy
import hashlib
import inspect
import json
import runpy
import shutil
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any

import pytest

from scripts import run_phase9_option_e_supersession as driver
from scripts import run_validation as rv
from tests.backtest.test_dataset import _build_authoritative_manifest

PROJECT = Path(__file__).absolute().parents[2]
GOOD_SHA = "5dd548bd6661ef4f5bf91e7d212b9cecc8e321da34c490282ba4ac77e46a9ca6"
MANIFEST = "data/task8-authorized-2026-08-22-v2/dataset_manifest.json"
OUTPUT = "data/phase9-option-e-output"
WORK = "data/phase9-option-e-work"
START = datetime(2021, 1, 15, tzinfo=UTC)
END = datetime(2021, 2, 1, tzinfo=UTC)


def _blocked(*args: object, **kwargs: object) -> Any:
    """Fail at an external boundary rather than touching production authority."""
    raise AssertionError("production authority or execution boundary reached")


@pytest.fixture(autouse=True)
def offline_boundaries(monkeypatch: pytest.MonkeyPatch) -> None:
    """Block production authority reads and execution for every test."""
    monkeypatch.setattr(rv, "authorize_holdout_supersession_execution", _blocked)
    monkeypatch.setattr(rv, "execute_holdout_supersession", _blocked)
    monkeypatch.setattr(rv, "_supersession_seal_bytes", _blocked)
    monkeypatch.setattr(rv, "_supersession_git_run", _blocked)
    if hasattr(driver, "execute_holdout_supersession"):
        monkeypatch.setattr(driver, "execute_holdout_supersession", _blocked)
    real_stat = Path.stat
    real_lstat = Path.lstat

    def guard(path: Path) -> None:
        if path.absolute().is_relative_to(PROJECT / "data"):
            raise AssertionError("attempted production data namespace access")

    def checked_stat(path: Path, *args: Any, **kwargs: Any) -> Any:
        guard(path)
        return real_stat(path, *args, **kwargs)

    def checked_lstat(path: Path, *args: Any, **kwargs: Any) -> Any:
        guard(path)
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", checked_stat)
    monkeypatch.setattr(Path, "lstat", checked_lstat)


@pytest.fixture(scope="module")
def synthetic_seed(tmp_path_factory: pytest.TempPathFactory) -> SimpleNamespace:
    """Build a real all-five dataset and independent frozen 15-request authority."""
    root = tmp_path_factory.mktemp("option-e-seed")
    shutil.copytree(PROJECT / "config", root / "config")
    dataset_parent = (root / MANIFEST).parent
    dataset_parent.mkdir(parents=True)
    manifest = _build_authoritative_manifest(dataset_parent)
    (root / MANIFEST).write_text(manifest.model_dump_json(), encoding="utf-8")
    policy = rv._load_validation_config(root / "config/validation.yaml")
    policy_hash = rv._policy_sha256(policy)
    manifest_hash = rv._manifest_sha256(manifest)
    provenance = rv._load_provenance(root / "config")
    base = rv._load_backtest_config(root / "config/backtest.yaml")
    fold = rv.ValidationFold(
        index=5,
        kind="final_holdout",
        train_start=policy.canonical_anchor,
        train_end=START,
        score_start=START,
        score_end=END,
    )
    seal: dict[str, Any] = {
        "fold_plan": [fold.model_dump(mode="json")],
        "strategies": {},
        "validation_policy_sha256": policy_hash,
        "dataset_manifest_sha256": manifest_hash,
        "required_cost_multipliers": [1, 2],
        "diagnostic_cost_multipliers": [3],
    }
    reconstructed = []
    prepared_entries = []
    expected = {}
    for strategy in provenance.strategy_configs:
        values = rv._baseline_field_values(strategy, rv._tunable_fields_for(strategy.strategy_type))
        if strategy.strategy_type == "mean_reversion":
            values["stop_atr_multiple"] = "2.5"
        else:
            values["atr_trail_multiple"] = "3.0"
        candidate_payload = {
            "strategy_type": strategy.strategy_type,
            "parameter_values": sorted(values.items()),
        }
        candidate = rv.ParameterCandidate.model_validate(
            candidate_payload
            | {
                "candidate_hash": hashlib.sha256(
                    json.dumps(candidate_payload, sort_keys=True, separators=(",", ":")).encode()
                ).hexdigest()
            }
        )
        seal["strategies"][strategy.name] = {
            "selected_candidate": candidate.model_dump(mode="json")
        }
        for cost in (1, 2, 3):
            request = rv._build_request(
                strategy_name=strategy.name,
                candidate=candidate,
                fold=fold,
                run_stage="final_holdout",
                window_start=policy.canonical_anchor,
                window_end=END,
                cost_multiplier=cost,
                base_backtest_config=base,
                strategy_config=strategy,
                dataset_manifest=manifest,
                policy_sha256=policy_hash,
                manifest_sha256=manifest_hash,
                source_config_dir=root / "config",
                work_dir=root / "expected",
                score_start=START,
                score_end=END,
            )
            key = request.run_key
            original = rv._validation_run_key_digest(
                key.model_copy(
                    update={
                        "engine_version": rv._SUPERSESSION_SEALED_ENGINE_VERSION,
                        "digest": "0" * 64,
                    }
                )
            )
            reconstructed.append(rv.ReconstructedHoldoutRunKey(original, 5, key))
            prepared_entries.append(
                {
                    "sealed_run_key_digest": original,
                    "strategy_name": key.strategy_name,
                    "cost_multiplier": cost,
                    "fold_index": 5,
                    "run_stage": "final_holdout",
                    "candidate_hash": key.candidate_hash,
                    "score_start": START.isoformat(),
                    "score_end": END.isoformat(),
                }
            )
            expected[key.digest] = request
    authority = rv.HoldoutSupersessionExecutionAuthority(
        seal,
        tuple(reconstructed),
        {"run_keys": prepared_entries},
        "a" * 64,
        {},
        "b" * 64,
        {},
        "c" * 64,
        "d" * 40,
        "e" * 40,
    )
    return SimpleNamespace(
        root=root,
        authority=authority,
        expected=expected,
        policy_hash=policy_hash,
        manifest_hash=manifest_hash,
    )


@pytest.fixture
def world(
    synthetic_seed: SimpleNamespace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> SimpleNamespace:
    """Relocate only filesystem/authority boundaries; preparation stays real."""
    root = tmp_path / "repo"
    shutil.copytree(synthetic_seed.root / "config", root / "config")
    shutil.copytree(synthetic_seed.root / "data", root / "data")
    monkeypatch.setattr(driver, "_ROOT", root)
    monkeypatch.setattr(rv, "_SUPERSESSION_DATASET_MANIFEST_SHA256", synthetic_seed.manifest_hash)
    monkeypatch.setattr(rv, "_SUPERSESSION_VALIDATION_POLICY_SHA256", synthetic_seed.policy_hash)
    authority = copy.deepcopy(synthetic_seed.authority)
    monkeypatch.setattr(
        rv, "_SUPERSESSION_TARGET_ENGINE_VERSION", authority.reconstructed[0].run_key.engine_version
    )
    monkeypatch.setattr(
        rv,
        "_SUPERSESSION_APPROVED_RUN_KEY_DIGESTS",
        frozenset(item.original_digest for item in authority.reconstructed),
    )
    monkeypatch.setattr(
        driver,
        "_MANIFEST_FILE_SHA256",
        hashlib.sha256((root / MANIFEST).read_bytes()).hexdigest(),
        raising=False,
    )
    events: list[str] = []
    result = SimpleNamespace(
        root=root,
        authority=authority,
        events=events,
        expected=synthetic_seed.expected,
        calls=[],
        failure=None,
    )

    def authorize(**kwargs: Any) -> rv.HoldoutSupersessionExecutionAuthority:
        events.append("authority")
        assert kwargs == {
            "manifest_sha256": synthetic_seed.manifest_hash,
            "validation_policy_sha256": synthetic_seed.policy_hash,
            "worker_count": 14,
            "current_engine_version": authority.reconstructed[0].run_key.engine_version,
            "holdout_supersession_record_path": root
            / "reports/phase9/task8_option_e_supersession_record.json",
            "expected_rebind_artifact_sha256": GOOD_SHA,
        }
        assert not (root / WORK).exists()
        return result.authority

    def execute(**kwargs: Any) -> tuple[rv.SupersessionRunResult, ...]:
        events.append("executor")
        result.calls.append(kwargs)
        assert events[0] == "authority"
        assert not (root / OUTPUT).exists(), "output must still be absent on entry"
        assert kwargs["output_dir"] == root / OUTPUT
        runner = kwargs["runner"]
        assert type(runner) is rv.ValidationRunner
        assert runner._output_root == root / OUTPUT / "runs-store"
        assert runner._max_workers == kwargs["worker_count"] == 14
        lookup: Callable[[rv.ValidationRunKey], rv.ValidationRunRequest] = kwargs["build_request"]
        mappings = [
            cell.cell_contents
            for cell in lookup.__closure__ or ()
            if isinstance(cell.cell_contents, MappingProxyType)
        ]
        assert len(mappings) == 1 and len(mappings[0]) == 15
        with pytest.raises(TypeError):
            mappings[0]["foreign"] = None
        assert len(tuple((root / WORK).rglob("backtest_config.yaml"))) == 15
        for item in result.authority.reconstructed:
            request = lookup(item.run_key)
            assert type(request) is rv.ValidationRunRequest
            assert request.run_key == item.run_key
            assert (request.score_start, request.score_end) == (START, END)
            assert request.config_path.is_relative_to(root / WORK)
            assert request.runtime_config_dir.is_relative_to(root / WORK)
            assert request.data_paths[0].is_relative_to(root / WORK)
            assert (
                request.config_path.read_bytes()
                == result.expected[item.run_key.digest].config_path.read_bytes()
            )
            rv.ValidationRunRequest.model_validate(
                rv._exact_model_fields(request, rv.ValidationRunRequest)
            )
        forged = result.authority.reconstructed[0].run_key.model_copy(
            update={"cost_multiplier": 99}
        )
        with pytest.raises(rv.HoldoutSupersessionError):
            lookup(forged)
        if result.failure:
            raise result.failure
        return ()

    monkeypatch.setattr(rv, "authorize_holdout_supersession_execution", authorize)
    monkeypatch.setattr(rv, "execute_holdout_supersession", execute)
    return result


def test_real_materialization_complete_before_one_executor_call(world: SimpleNamespace) -> None:
    """Omitting materialization, scoring, immutable scope, or runner wiring fails."""
    assert driver.run_once(GOOD_SHA) == ()
    assert world.events == ["authority", "executor"]
    assert len(world.calls) == 1
    assert len(tuple((world.root / WORK / "dataset-snapshot").rglob("*.jsonl"))) == 5


def test_authority_refusal_precedes_all_seal_preparation(
    world: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The old private reconstruction bypass must never precede authentication."""
    failure = rv.HoldoutSupersessionError("rebind rejected")

    def reject(**kwargs: Any) -> Any:
        raise failure

    monkeypatch.setattr(rv, "authorize_holdout_supersession_execution", reject)
    (world.root / "config/validation.yaml").unlink()
    with pytest.raises(rv.HoldoutSupersessionError) as caught:
        driver.run_once(GOOD_SHA)
    assert caught.value is failure
    assert not (world.root / WORK).exists() and world.calls == []


def test_fifteenth_identity_mismatch_never_enters_executor(world: SimpleNamespace) -> None:
    """A late materialization mismatch must not spend an execution marker."""
    last = world.authority.reconstructed[-1]
    payload = last.run_key.model_dump(mode="python") | {"config_sha256": "f" * 64}
    provisional = rv.ValidationRunKey.model_construct(**payload)
    payload["digest"] = rv._validation_run_key_digest(provisional)
    wrong = rv.ValidationRunKey.model_validate(payload)
    old_digest = rv._validation_run_key_digest(
        wrong.model_copy(
            update={
                "engine_version": rv._SUPERSESSION_SEALED_ENGINE_VERSION,
                "digest": "0" * 64,
            }
        )
    )
    replacement = rv.ReconstructedHoldoutRunKey(old_digest, last.fold_index, wrong)
    world.authority = world.authority._replace(
        reconstructed=world.authority.reconstructed[:-1] + (replacement,)
    )
    world.authority.prepared_record["run_keys"][-1]["sealed_run_key_digest"] = old_digest
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            rv,
            "_SUPERSESSION_APPROVED_RUN_KEY_DIGESTS",
            frozenset(item.original_digest for item in world.authority.reconstructed),
        )
        with pytest.raises(rv.HoldoutSupersessionError, match="materialized.*exact"):
            driver.run_once(GOOD_SHA)
    assert len(tuple((world.root / WORK).rglob("backtest_config.yaml"))) == 15
    assert world.calls == [] and not (world.root / OUTPUT).exists()


@pytest.mark.parametrize(
    "namespace,leaf",
    [
        (OUTPUT, None),
        (WORK, None),
        (OUTPUT, "runs-store/runs/old/receipt.json"),
        (OUTPUT, "runs-store/terminal-candidates/old.json"),
    ],
)
def test_existing_namespace_refuses_even_empty_or_cached(
    world: SimpleNamespace,
    namespace: str,
    leaf: str | None,
) -> None:
    """Existing output, work, receipt, and terminal evidence cannot count as fresh."""
    path = world.root / namespace
    path.mkdir()
    if leaf:
        child = path / leaf
        child.parent.mkdir(parents=True)
        child.write_text("{}", encoding="utf-8")
    with pytest.raises(rv.HoldoutSupersessionError, match="fresh|absent"):
        driver.run_once(GOOD_SHA)
    assert world.calls == []


@pytest.mark.parametrize("target", ["config/validation.yaml", MANIFEST])
def test_input_hash_mismatch_refuses_before_executor(world: SimpleNamespace, target: str) -> None:
    """Fixed policy/manifest identities must be checked before work is launched."""
    path = world.root / target
    if target == MANIFEST:
        path.write_bytes(path.read_bytes() + b"\n")
    else:
        path.write_text(path.read_text().replace("worker_count: 14", "worker_count: 13"))
    with pytest.raises(rv.HoldoutSupersessionError):
        driver.run_once(GOOD_SHA)
    assert world.calls == [] and not (world.root / WORK).exists()


def test_failure_propagates_once_and_cannot_resume(world: SimpleNamespace) -> None:
    """The executor exception is preserved and retained work prevents a second pass."""
    failure = RuntimeError("one pass failed")
    world.failure = failure
    with pytest.raises(RuntimeError) as caught:
        driver.run_once(GOOD_SHA)
    assert caught.value is failure
    assert len(world.calls) == 1
    with pytest.raises(rv.HoldoutSupersessionError):
        driver.run_once(GOOD_SHA)
    assert len(world.calls) == 1


@pytest.mark.parametrize("relative", [".", "data", "config/strategies", OUTPUT, WORK])
def test_windows_reparse_components_refuse_before_executor(
    world: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
    relative: str,
) -> None:
    """A Windows junction cannot redirect fixed paths or generated inputs."""
    target = world.root / relative
    real_lstat = Path.lstat

    def reparse(path: Path, *args: Any, **kwargs: Any) -> Any:
        if path == target:
            return SimpleNamespace(st_mode=0o40755, st_file_attributes=0x400)
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(Path, "lstat", reparse)
    with pytest.raises(rv.HoldoutSupersessionError, match="reparse"):
        driver.run_once(GOOD_SHA)
    assert world.calls == []


@pytest.mark.parametrize("change", ["missing", "duplicate", "fold", "candidate"])
def test_invalid_authenticated_preparation_refuses_before_materialization(
    world: SimpleNamespace,
    change: str,
) -> None:
    """A missing key or inconsistent sealed DTO cannot reach request building."""
    if change == "missing":
        world.authority = world.authority._replace(reconstructed=world.authority.reconstructed[:-1])
    elif change == "duplicate":
        world.authority = world.authority._replace(
            reconstructed=(world.authority.reconstructed[0],) * 15
        )
    elif change == "fold":
        world.authority.seal_payload["fold_plan"][0]["score_start"] = "2021-01-16T00:00:00Z"
    else:
        name = world.authority.reconstructed[0].run_key.strategy_name
        world.authority.seal_payload["strategies"][name]["selected_candidate"]["candidate_hash"] = (
            "f" * 64
        )
    with pytest.raises((rv.RunValidationInputError, ValueError)):
        driver.run_once(GOOD_SHA)
    assert world.calls == [] and not (world.root / WORK).exists()


def test_tampered_source_checksum_refuses_before_snapshot(world: SimpleNamespace) -> None:
    """The actual verified dataset, not merely manifest JSON, controls preparation."""
    source = next((world.root / MANIFEST).parent.glob("phase9-dataset/**/*.jsonl"))
    source.write_bytes(source.read_bytes() + b"\n")
    with pytest.raises(rv.RunValidationInputError, match="checksum"):
        driver.run_once(GOOD_SHA)
    assert world.calls == [] and not (world.root / WORK).exists()


@pytest.mark.parametrize("value", ["", "0" * 64, GOOD_SHA.upper(), GOOD_SHA + " "])
def test_wrong_rebind_digest_never_reaches_authority(value: str) -> None:
    """The CLI cannot substitute an alternative approval digest."""
    with pytest.raises(rv.HoldoutSupersessionError):
        driver.run_once(value)


def test_closed_callable_surface() -> None:
    """No path, worker, candidate, runner, record, or retry override is accepted."""
    assert tuple(inspect.signature(driver.run_once).parameters) == ("rebind_sha256",)
    for args in (
        [],
        ["--retry"],
        [GOOD_SHA, "--workers", "1"],
        ["--holdout-supersession-rebind-sha256", GOOD_SHA, "--output", "elsewhere"],
    ):
        with pytest.raises(SystemExit) as caught:
            driver.main(args)
        assert caught.value.code == 2


def test_authority_call_graph_and_forbidden_import_boundary() -> None:
    """AST guards the actual import/call surfaces, not words in prose."""
    tree = ast.parse(Path(driver.__file__).read_text(encoding="utf-8"))
    forbidden = {
        "os",
        "subprocess",
        "socket",
        "requests",
        "httpx",
        "urllib",
        "dotenv",
        "alpaca",
        "broker",
        "account",
        "order",
        "paper",
        "live",
    }
    called = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            assert all(not (set(alias.name.split(".")) & forbidden) for alias in node.names)
        if isinstance(node, ast.ImportFrom):
            assert not (set((node.module or "").split(".")) & forbidden)
        if isinstance(node, ast.Call):
            name = (
                node.func.attr
                if isinstance(node.func, ast.Attribute)
                else getattr(node.func, "id", "")
            )
            assert name not in {
                "_reconstruct_authorized_holdout_supersession",
                "verify_and_reconstruct_holdout_supersession",
                "run_validation",
                "getenv",
                "eval",
                "exec",
                "_select_candidates_for_fold",
                "plan_walk_forward_folds",
            }
            called.append(name)
    assert called.count("execute_holdout_supersession") == 1
    assert "authorize_holdout_supersession_execution" in called
    assert not any(
        isinstance(node, ast.Attribute) and node.attr == "environ" for node in ast.walk(tree)
    )


def test_windows_import_and_entry_are_inert_without_required_argument(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spawn import and direct-script entry cannot spend a pass implicitly."""
    real_import = builtins.__import__

    def guarded_import(name: str, *args: Any, **kwargs: Any) -> Any:
        assert not set(name.split(".")) & {"broker", "alpaca", "requests", "socket", "dotenv"}
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", guarded_import)
    path = str(Path(driver.__file__).absolute())
    runpy.run_path(path, run_name="__mp_main__")
    monkeypatch.setattr(sys, "argv", [path])
    with pytest.raises(SystemExit) as caught:
        runpy.run_path(path, run_name="__main__")
    assert caught.value.code == 2
