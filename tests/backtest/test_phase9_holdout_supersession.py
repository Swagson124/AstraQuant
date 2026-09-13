"""Phase 9 Task 8 Option E: append-only dual-authority final-holdout
supersession -- hostile TDD coverage for the closed-scope, hash-bound
reconstruction/execution API added to `scripts/run_validation.py`.

Bound to Cowork's approval `reports/phase9/task8_option_e_cowork_
adjudication_approval.json` (sha256 e37a3515dc8c1553ebf5d153b8fa96bfd593616a1
c015c944d67ba27e757db9e). Every test here builds its own entirely synthetic
seal under an isolated, monkeypatched holdout-seal registry root and its own
synthetic "sealed"/"target" engine identities -- never the real production
seal under `data/phase9/holdout-seals/`, never a real `DatasetManifest`, and
never a real subprocess/backtest run.
"""

from __future__ import annotations

import ast
import hashlib
import json
import os
import re
import subprocess
from datetime import UTC, datetime, timedelta
from functools import cache
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts.run_validation import (
    HoldoutSupersessionError,
    _git_trusted_artifact_provenance,
    _refuse_if_any_supersession_marker_or_completion_exists,
    _supersession_completion_path,
    _supersession_fixed_repo_path,
    _supersession_git_tree_entry,
    _supersession_pre_execution_marker_path,
    build_holdout_supersession_record,
    build_pre_preflight_supersession_authority_record,
    execute_holdout_supersession,
    holdout_supersession_payload_sha256,
    pre_preflight_supersession_authority_payload_sha256,
    render_pre_preflight_supersession_authority_record,
    verify_and_reconstruct_holdout_supersession,
    verify_holdout_supersession_rebind_approval,
)
from tradebot.backtest.artifact_reader import VerifiedBacktestArtifacts
from tradebot.backtest.artifacts import BacktestRunProvenance
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.metrics import compare_strategies, compute_metrics
from tradebot.backtest.models import BacktestResult
from tradebot.backtest.validation_models import (
    ValidationFold,
    ValidationRunKey,
    ValidationRunReceipt,
)
from tradebot.backtest.validation_runner import (
    ValidationRunRequest,
    _validation_run_key_digest,
    build_validation_run_key,
)
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config, load_settings

_REPO_ROOT = Path(__file__).resolve().parents[2]

_ANCHOR = datetime(2021, 1, 4, tzinfo=UTC)

_TEST_DATASET_MANIFEST_SHA256 = "1" * 64
_TEST_VALIDATION_POLICY_SHA256 = "2" * 64
_TEST_SEALED_ENGINE_VERSION = "3" * 64
_TEST_TARGET_ENGINE_VERSION = "4" * 64
_TEST_WORKER_COUNT = 7
_TEST_FOLD_SHA256 = "5" * 64
_TEST_CONFIG_SHA256 = "7" * 64
_TEST_DATA_SHA256 = "8" * 64
_TEST_RUNTIME_CONFIG_SHA256 = "9" * 64
_STRATEGY_NAMES = ("alpha", "bravo", "charlie", "delta", "echo")
_COST_MULTIPLIERS = (1, 2, 3)

_TEST_HEAD_COMMIT = "0123456789abcdef0123456789abcdef01234567"
"""The repository HEAD a rebind artifact is verified against -- the commit
that *contains* that artifact."""

_TEST_IMPLEMENTATION_COMMIT = "89abcdef0123456789abcdef0123456789abcdef"
"""The already-existing predecessor commit a rebind names: the one that
already contains the final runner bytes and the final prepared record.
Deliberately never `_TEST_HEAD_COMMIT` -- the commit that contains the
rebind artifact itself can never be the commit the artifact asserts."""

_TEST_BACKTEST_CONFIG = BacktestConfig.model_validate({"starting_cash": "10000.00"})
_TEST_PROVENANCE = BacktestRunProvenance(
    settings=load_settings(DEFAULT_CONFIG_DIR),
    risk_config=load_risk_config(DEFAULT_CONFIG_DIR),
    strategy_configs=(),
)


def _build_verified_artifacts(run_dir: Path) -> VerifiedBacktestArtifacts:
    """Builds one genuine, empty-but-real `VerifiedBacktestArtifacts` --
    never a stand-in `object()` -- so executor tests exercise
    `execute_holdout_supersession`'s own `type(verified) is not
    VerifiedBacktestArtifacts` check against the exact real type it
    enforces in production."""
    result = BacktestResult(
        config=_TEST_BACKTEST_CONFIG,
        equity_curve=(),
        execution_results=(),
        round_trip_trades=(),
    )
    metrics = compute_metrics(result)
    comparison = compare_strategies(metrics)
    return VerifiedBacktestArtifacts(
        run_dir=run_dir,
        run_id="f" * 64,
        result=result,
        metrics=metrics,
        comparison=comparison,
        provenance=_TEST_PROVENANCE,
    )


def _run_key_with_engine_version(base: ValidationRunKey, engine_version: str) -> ValidationRunKey:
    """Rebuilds `base` under a caller-chosen `engine_version`, recomputing
    its digest -- the same two-step provisional/digest pattern
    `build_validation_run_key` itself uses -- so tests can construct
    self-consistent sealed run keys under an arbitrary synthetic engine
    identity without ever depending on the real, currently-installed
    engine's own `_engine_version()`."""
    provisional = base.model_copy(update={"engine_version": engine_version, "digest": "0" * 64})
    new_digest = _validation_run_key_digest(provisional)
    return base.model_copy(update={"engine_version": engine_version, "digest": new_digest})


def _candidate_hash_for(strategy_name: str) -> str:
    return hashlib.sha256(strategy_name.encode("utf-8")).hexdigest()


@cache
def _sealed_run_key(
    strategy_name: str,
    cost_multiplier: int,
    *,
    engine_version: str = _TEST_SEALED_ENGINE_VERSION,
    dataset_manifest_sha256: str = _TEST_DATASET_MANIFEST_SHA256,
    validation_policy_sha256: str = _TEST_VALIDATION_POLICY_SHA256,
    fold_sha256: str = _TEST_FOLD_SHA256,
) -> ValidationRunKey:
    """Memoized deliberately: `build_validation_run_key` re-derives the
    installed engine identity from transitive source digests on every call
    (~0.8s), and this suite asks for the same handful of synthetic sealed
    identities hundreds of times. `ValidationRunKey` is a frozen pydantic
    model, so a shared instance can never be mutated by one test and seen by
    another; every test still exercises the real key-construction and
    digest code path for each distinct identity it asks for."""
    base = build_validation_run_key(
        strategy_name=strategy_name,
        validation_policy_sha256=validation_policy_sha256,
        dataset_manifest_sha256=dataset_manifest_sha256,
        fold_sha256=fold_sha256,
        candidate_hash=_candidate_hash_for(strategy_name),
        backtest_config=_TEST_BACKTEST_CONFIG,
        config_sha256=_TEST_CONFIG_SHA256,
        data_sha256=_TEST_DATA_SHA256,
        runtime_config_sha256=_TEST_RUNTIME_CONFIG_SHA256,
        cost_multiplier=cost_multiplier,
        provenance=_TEST_PROVENANCE,
        run_stage="final_holdout",
        replay_start=_ANCHOR,
        replay_end=_ANCHOR + timedelta(days=400),
        score_start=_ANCHOR + timedelta(days=300),
        score_end=_ANCHOR + timedelta(days=365),
    )
    return _run_key_with_engine_version(base, engine_version)


def _seal_entry_for(run_key: ValidationRunKey) -> dict:
    return {
        "candidate_hash": run_key.candidate_hash,
        "cost_multiplier": run_key.cost_multiplier,
        "fold_index": 5,
        "fold_sha256": run_key.fold_sha256,
        "run_key": json.loads(run_key.model_dump_json()),
        "run_key_digest": run_key.digest,
        "score_start": run_key.score_start.isoformat(),
        "score_end": run_key.score_end.isoformat(),
        "window_start": run_key.replay_start.isoformat(),
        "window_end": run_key.replay_end.isoformat(),
        "backtest_config_sha256": run_key.backtest_config_sha256,
    }


def _build_synthetic_seal(
    *,
    engine_version: str = _TEST_SEALED_ENGINE_VERSION,
    dataset_manifest_sha256: str = _TEST_DATASET_MANIFEST_SHA256,
    validation_policy_sha256: str = _TEST_VALIDATION_POLICY_SHA256,
    strategy_names: tuple[str, ...] = _STRATEGY_NAMES,
    cost_multipliers: tuple[int, ...] = _COST_MULTIPLIERS,
) -> tuple[dict, dict[str, dict[int, ValidationRunKey]]]:
    strategies: dict = {}
    keys_by_strategy: dict[str, dict[int, ValidationRunKey]] = {}
    for name in strategy_names:
        keys_by_strategy[name] = {}
        planned = []
        for cost in cost_multipliers:
            run_key = _sealed_run_key(
                name,
                cost,
                engine_version=engine_version,
                dataset_manifest_sha256=dataset_manifest_sha256,
                validation_policy_sha256=validation_policy_sha256,
            )
            keys_by_strategy[name][cost] = run_key
            planned.append(_seal_entry_for(run_key))
        strategies[name] = {
            "planned_holdout_runs": planned,
            "selected_candidate": {
                "candidate_hash": _candidate_hash_for(name),
                "parameter_values": [],
                "strategy_type": "mean_reversion",
            },
            "runtime_config_sha256": _TEST_RUNTIME_CONFIG_SHA256,
            "provenance_version": planned[0]["run_key"]["provenance_version"],
        }
    payload = {
        "schema_version": 1,
        "dataset_manifest_sha256": dataset_manifest_sha256,
        "validation_policy_sha256": validation_policy_sha256,
        "required_cost_multipliers": [1, 2],
        "diagnostic_cost_multipliers": [3],
        "engine_version": engine_version,
        "preflight_identities": {},
        "fold_plan": [],
        "strategies": strategies,
    }
    return payload, keys_by_strategy


def _canonical_bytes(payload: dict) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _write_seal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, payload: dict) -> str:
    import scripts.run_validation as run_validation_module

    registry_root = tmp_path / "isolated-holdout-seal-registry"
    monkeypatch.setattr(run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", registry_root)
    registry_root.mkdir(parents=True, exist_ok=True)
    manifest_sha256 = payload["dataset_manifest_sha256"]
    seal_path = registry_root / f"{manifest_sha256}.json"
    seal_path.write_bytes(_canonical_bytes(payload))
    return hashlib.sha256(_canonical_bytes(payload)).hexdigest()


@pytest.fixture
def isolated_registry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    import scripts.run_validation as run_validation_module

    registry_root = tmp_path / "isolated-holdout-seal-registry"
    registry_root.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", registry_root)
    return registry_root


def _expected_digests_for(payload: dict) -> frozenset[str]:
    digests: set[str] = set()
    for entry in payload["strategies"].values():
        for planned in entry["planned_holdout_runs"]:
            digests.add(planned["run_key_digest"])
    return frozenset(digests)


def _reconstruct(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    payload: dict,
    **overrides,
):
    seal_sha256 = _write_seal(tmp_path, monkeypatch, payload)
    kwargs = dict(
        manifest_sha256=payload["dataset_manifest_sha256"],
        validation_policy_sha256=payload["validation_policy_sha256"],
        worker_count=_TEST_WORKER_COUNT,
        current_engine_version=_TEST_TARGET_ENGINE_VERSION,
        expected_dataset_manifest_sha256=_TEST_DATASET_MANIFEST_SHA256,
        expected_original_seal_payload_sha256=seal_sha256,
        expected_sealed_engine_version=_TEST_SEALED_ENGINE_VERSION,
        expected_target_engine_version=_TEST_TARGET_ENGINE_VERSION,
        expected_validation_policy_sha256=_TEST_VALIDATION_POLICY_SHA256,
        expected_worker_count=_TEST_WORKER_COUNT,
        expected_run_key_digests=_expected_digests_for(payload),
    )
    kwargs.update(overrides)
    return verify_and_reconstruct_holdout_supersession(**kwargs)


def _stub_successful_execution(monkeypatch: pytest.MonkeyPatch, reconstructed: tuple) -> tuple:
    """Monkeypatches `_run_batch` and `_holdout_completion_payload` to a
    synthetic, entirely-local success path -- this suite never runs a real
    subprocess/backtest, but exercises the exact real `VerifiedBacktestArtifacts`
    type contract (never a stand-in `object()`); the completion payload is a
    small canned dict shaped like the real one. Returns the canned receipts."""
    import scripts.run_validation as run_validation_module

    receipts = tuple(
        ValidationRunReceipt(
            run_key=item.run_key,
            run_dir=Path("runs") / item.run_key.digest,
            result_hash="f" * 64,
        )
        for item in reconstructed
    )
    verified_sentinel = _build_verified_artifacts(Path("runs") / "verified")

    def _stub_run_batch(runner, output_dir, requests):
        return receipts, {r.run_key.digest: verified_sentinel for r in receipts}, ()

    def _stub_holdout_completion_payload(receipt, verified, *, seal_sha256):
        assert verified is verified_sentinel
        return {
            "schema_version": 1,
            "seal_sha256": seal_sha256,
            "receipt": receipt.model_dump(mode="json"),
            "metrics": {},
            "metrics_sha256": "0" * 64,
            "artifact_files": {"stub.json": "e30="},
        }

    monkeypatch.setattr(run_validation_module, "_run_batch", _stub_run_batch)
    monkeypatch.setattr(
        run_validation_module, "_holdout_completion_payload", _stub_holdout_completion_payload
    )
    return receipts


_PROTECTED_DISCLOSURE_REQUIRED_PHRASES = (
    "engine-level, not selection-level or parameter-level",
    "Freezing candidate hashes before execution binds and forecloses SELECTION contamination "
    "but does not, and cannot, erase or bound ENGINE-level exposure",
    "Its magnitude is unquantifiable and must never be described",
    "as zero, absent, uncontaminated, clean, harmless, or otherwise downgraded",
    "This protection is non-downgradeable",
    "holdout_consumption_status.may_be_asserted_never_opened_or_never_consumed",
    "only additive findings are ever permitted",
)
"""Every clause that makes the engine-level exposure disclosure a real,
non-downgradeable protection rather than a paragraph of prose. Asserting the
exact statement alone would still pass if the module constant itself were
silently weakened, so both the exact identity and these clauses are checked."""


def _assert_exact_protected_disclosure(disclosure: object) -> None:
    """Asserts one persisted/returned disclosure block is the exact, full,
    protected disclosure -- never merely nonempty text: exact key set, both
    protection flags in their only permitted states, byte-exact equality
    with the module's own bound statement, and every non-downgradeability
    clause present."""
    import scripts.run_validation as run_validation_module

    assert isinstance(disclosure, dict)
    assert set(disclosure) == {
        "non_downgradeable",
        "may_be_asserted_zero_absent_or_downgraded",
        "statement",
    }
    assert disclosure["non_downgradeable"] is True
    assert disclosure["may_be_asserted_zero_absent_or_downgraded"] is False
    statement = disclosure["statement"]
    assert statement == run_validation_module._SUPERSESSION_ENGINE_LEVEL_DISCLOSURE_STATEMENT
    for phrase in _PROTECTED_DISCLOSURE_REQUIRED_PHRASES:
        assert phrase in statement


class TestAllowedAndWrongEnginePair:
    def test_sealed_to_target_pair_reconstructs_cleanly(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, sealed_keys = _build_synthetic_seal()
        seal_payload, reconstructed = _reconstruct(tmp_path, monkeypatch, payload)
        assert len(reconstructed) == 15
        for item in reconstructed:
            assert item.run_key.engine_version == _TEST_TARGET_ENGINE_VERSION
            sealed = sealed_keys[item.run_key.strategy_name][item.run_key.cost_multiplier]
            assert item.original_digest == sealed.digest
            assert item.run_key.candidate_hash == sealed.candidate_hash
            assert item.run_key.fold_sha256 == sealed.fold_sha256
            assert item.run_key.score_start == sealed.score_start
            assert item.run_key.score_end == sealed.score_end

    def test_wrong_current_engine_version_refuses_before_reading_seal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, _ = _build_synthetic_seal()
        with pytest.raises(HoldoutSupersessionError, match="engine"):
            _reconstruct(
                tmp_path,
                monkeypatch,
                payload,
                current_engine_version="f" * 64,
            )

    def test_seal_sealed_under_wrong_engine_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, _ = _build_synthetic_seal(engine_version="e" * 64)
        with pytest.raises(HoldoutSupersessionError):
            _reconstruct(tmp_path, monkeypatch, payload)

    def test_any_other_engine_pair_besides_the_one_bound_pair_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # A seal genuinely sealed under the *target* engine version (i.e. no
        # engine change at all) is still refused: the bound pair is exactly
        # sealed->target, never target->target or any other pairing.
        payload, _ = _build_synthetic_seal(engine_version=_TEST_TARGET_ENGINE_VERSION)
        with pytest.raises(HoldoutSupersessionError):
            _reconstruct(tmp_path, monkeypatch, payload)


class TestAlteredIdentityRefuses:
    def test_altered_dataset_manifest_sha256_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, _ = _build_synthetic_seal()
        with pytest.raises(HoldoutSupersessionError):
            _reconstruct(
                tmp_path,
                monkeypatch,
                payload,
                manifest_sha256="a" * 64,
                expected_dataset_manifest_sha256="a" * 64,
            )
            # even a self-consistent alternate dataset identity must not
            # coincide with a seal sealed under the bound identity
        # Sanity: an internally-consistent alternate dataset identity still
        # refuses because the seal's own sha256 no longer matches the bound
        # original seal payload sha256 computed from the *original* payload.

    def test_altered_worker_count_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, _ = _build_synthetic_seal()
        with pytest.raises(HoldoutSupersessionError, match="worker_count"):
            _reconstruct(tmp_path, monkeypatch, payload, worker_count=1)

    def test_altered_validation_policy_sha256_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, _ = _build_synthetic_seal()
        with pytest.raises(HoldoutSupersessionError):
            _reconstruct(
                tmp_path,
                monkeypatch,
                payload,
                validation_policy_sha256="b" * 64,
            )

    def test_seal_payload_byte_tamper_after_write_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        payload, _ = _build_synthetic_seal()
        seal_sha256 = _write_seal(tmp_path, monkeypatch, payload)
        # Tamper one field of the on-disk seal after writing (e.g. flip a
        # candidate_hash) without touching `seal_sha256` bound above.
        tampered = json.loads(json.dumps(payload))
        tampered["strategies"]["alpha"]["selected_candidate"]["candidate_hash"] = "c" * 64
        seal_path = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT / (
            f"{payload['dataset_manifest_sha256']}.json"
        )
        seal_path.write_bytes(_canonical_bytes(tampered))
        with pytest.raises(HoldoutSupersessionError):
            verify_and_reconstruct_holdout_supersession(
                manifest_sha256=payload["dataset_manifest_sha256"],
                validation_policy_sha256=payload["validation_policy_sha256"],
                worker_count=_TEST_WORKER_COUNT,
                current_engine_version=_TEST_TARGET_ENGINE_VERSION,
                expected_dataset_manifest_sha256=_TEST_DATASET_MANIFEST_SHA256,
                expected_original_seal_payload_sha256=seal_sha256,
                expected_sealed_engine_version=_TEST_SEALED_ENGINE_VERSION,
                expected_target_engine_version=_TEST_TARGET_ENGINE_VERSION,
                expected_validation_policy_sha256=_TEST_VALIDATION_POLICY_SHA256,
                expected_worker_count=_TEST_WORKER_COUNT,
            )

    def test_altered_single_run_key_field_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        payload, _ = _build_synthetic_seal()
        seal_sha256 = _write_seal(tmp_path, monkeypatch, payload)
        tampered = json.loads(json.dumps(payload))
        # Change the embedded run_key's own cost_multiplier without
        # updating its own run_key_digest -- the embedded run_key must fail
        # its own self-consistency (digest) check.
        tampered["strategies"]["alpha"]["planned_holdout_runs"][0]["run_key"]["cost_multiplier"] = 2
        seal_path = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT / (
            f"{payload['dataset_manifest_sha256']}.json"
        )
        seal_path.write_bytes(_canonical_bytes(tampered))
        with pytest.raises(HoldoutSupersessionError):
            verify_and_reconstruct_holdout_supersession(
                manifest_sha256=payload["dataset_manifest_sha256"],
                validation_policy_sha256=payload["validation_policy_sha256"],
                worker_count=_TEST_WORKER_COUNT,
                current_engine_version=_TEST_TARGET_ENGINE_VERSION,
                expected_dataset_manifest_sha256=_TEST_DATASET_MANIFEST_SHA256,
                expected_original_seal_payload_sha256=seal_sha256,
                expected_sealed_engine_version=_TEST_SEALED_ENGINE_VERSION,
                expected_target_engine_version=_TEST_TARGET_ENGINE_VERSION,
                expected_validation_policy_sha256=_TEST_VALIDATION_POLICY_SHA256,
                expected_worker_count=_TEST_WORKER_COUNT,
            )


class TestExactFifteenOnlyReconstruction:
    def test_sixteenth_run_refuses(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        payload, _ = _build_synthetic_seal(cost_multipliers=(1, 2, 3, 4))
        with pytest.raises(HoldoutSupersessionError, match="15"):
            _reconstruct(tmp_path, monkeypatch, payload)

    def test_fourteenth_run_missing_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, _ = _build_synthetic_seal(strategy_names=_STRATEGY_NAMES[:4])
        with pytest.raises(HoldoutSupersessionError):
            _reconstruct(tmp_path, monkeypatch, payload)

    def test_duplicate_run_key_digest_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Duplicate alpha's own first planned run into bravo's own slot,
        # replacing bravo's own distinct run, *at construction time* -- 15
        # entries, but only 14 unique digests exist across the whole plan.
        # The seal is written and hashed with the duplicate already present,
        # so `expected_original_seal_payload_sha256` matches exactly and
        # this test genuinely exercises the duplicate-specific refusal
        # rather than the coarser whole-seal-hash mismatch every other
        # tamper test relies on.
        payload, _ = _build_synthetic_seal()
        payload["strategies"]["bravo"]["planned_holdout_runs"][0] = payload["strategies"]["alpha"][
            "planned_holdout_runs"
        ][0]
        with pytest.raises(HoldoutSupersessionError, match="duplicat"):
            _reconstruct(tmp_path, monkeypatch, payload)


class TestOrdinaryPathUnchanged:
    def test_ordinary_preflight_still_accepts_an_exact_resubmission(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module

        registry_root = tmp_path / "isolated-holdout-seal-registry"
        monkeypatch.setattr(run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", registry_root)
        registry_root.mkdir(parents=True)
        manifest_sha256 = "a" * 64
        fold = ValidationFold(
            index=5,
            kind="final_holdout",
            train_start=_ANCHOR,
            train_end=_ANCHOR + timedelta(days=100),
            score_start=_ANCHOR + timedelta(days=100),
            score_end=_ANCHOR + timedelta(days=200),
        )
        seal_payload = {
            "dataset_manifest_sha256": manifest_sha256,
            "validation_policy_sha256": "b" * 64,
            "required_cost_multipliers": [1],
            "diagnostic_cost_multipliers": [],
            "engine_version": "c" * 64,
            "preflight_identities": {"x": 1},
            "fold_plan": [fold.model_dump(mode="json")],
        }
        seal_path = registry_root / f"{manifest_sha256}.json"
        seal_path.write_bytes(_canonical_bytes(seal_payload))

        # Matches exactly: no exception.
        run_validation_module._preflight_existing_holdout_seal_locked(
            manifest_sha256=manifest_sha256,
            policy_sha256="b" * 64,
            policy=_FakePolicy(required=(1,), diagnostic=()),
            folds=(fold,),
            engine_version="c" * 64,
            preflight_identities={"x": 1},
        )

    def test_ordinary_preflight_still_refuses_on_mismatch(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as run_validation_module
        from scripts.run_validation import RunValidationInputError

        registry_root = tmp_path / "isolated-holdout-seal-registry"
        monkeypatch.setattr(run_validation_module, "_HOLDOUT_SEAL_REGISTRY_ROOT", registry_root)
        registry_root.mkdir(parents=True)
        manifest_sha256 = "a" * 64
        fold = ValidationFold(
            index=5,
            kind="final_holdout",
            train_start=_ANCHOR,
            train_end=_ANCHOR + timedelta(days=100),
            score_start=_ANCHOR + timedelta(days=100),
            score_end=_ANCHOR + timedelta(days=200),
        )
        seal_payload = {
            "dataset_manifest_sha256": manifest_sha256,
            "validation_policy_sha256": "b" * 64,
            "required_cost_multipliers": [1],
            "diagnostic_cost_multipliers": [],
            "engine_version": "c" * 64,
            "preflight_identities": {"x": 1},
            "fold_plan": [fold.model_dump(mode="json")],
        }
        seal_path = registry_root / f"{manifest_sha256}.json"
        seal_path.write_bytes(_canonical_bytes(seal_payload))

        with pytest.raises(RunValidationInputError):
            run_validation_module._preflight_existing_holdout_seal_locked(
                manifest_sha256=manifest_sha256,
                policy_sha256="b" * 64,
                policy=_FakePolicy(required=(1,), diagnostic=()),
                folds=(fold,),
                engine_version="DIFFERENT" + "c" * 55,
                preflight_identities={"x": 1},
            )


class _FakePolicy:
    def __init__(self, *, required: tuple[int, ...], diagnostic: tuple[int, ...]) -> None:
        self.required_cost_multipliers = required
        self.diagnostic_cost_multipliers = diagnostic


class TestPreflightOnlyZeroWrites:
    def test_reconstruction_alone_creates_no_files_under_the_registry_root(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, _ = _build_synthetic_seal()
        seal_sha256 = _write_seal(tmp_path, monkeypatch, payload)
        import scripts.run_validation as run_validation_module

        before = sorted(run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT.rglob("*"))
        verify_and_reconstruct_holdout_supersession(
            manifest_sha256=payload["dataset_manifest_sha256"],
            validation_policy_sha256=payload["validation_policy_sha256"],
            worker_count=_TEST_WORKER_COUNT,
            current_engine_version=_TEST_TARGET_ENGINE_VERSION,
            expected_dataset_manifest_sha256=_TEST_DATASET_MANIFEST_SHA256,
            expected_original_seal_payload_sha256=seal_sha256,
            expected_sealed_engine_version=_TEST_SEALED_ENGINE_VERSION,
            expected_target_engine_version=_TEST_TARGET_ENGINE_VERSION,
            expected_validation_policy_sha256=_TEST_VALIDATION_POLICY_SHA256,
            expected_worker_count=_TEST_WORKER_COUNT,
            expected_run_key_digests=_expected_digests_for(payload),
        )
        after = sorted(run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT.rglob("*"))
        assert before == after


class TestNamespaceIsolation:
    def test_supersession_paths_never_equal_ordinary_holdout_paths(self) -> None:
        import scripts.run_validation as run_validation_module

        manifest_sha256 = "a" * 64
        run_key_digest = "b" * 64
        seal_sha256 = "c" * 64
        ordinary_marker = run_validation_module._holdout_pre_execution_marker_path(
            manifest_sha256, seal_sha256, run_key_digest
        )
        ordinary_completion = run_validation_module._holdout_completion_path(
            manifest_sha256, seal_sha256, run_key_digest
        )
        supersession_marker = _supersession_pre_execution_marker_path(seal_sha256, run_key_digest)
        supersession_completion = _supersession_completion_path(seal_sha256, run_key_digest)
        assert supersession_marker != ordinary_marker
        assert supersession_completion != ordinary_completion
        assert supersession_marker.parent != ordinary_marker.parent
        assert supersession_completion.parent != ordinary_completion.parent

    def test_publishing_a_supersession_marker_never_creates_an_ordinary_marker_file(
        self, isolated_registry: Path
    ) -> None:
        import scripts.run_validation as run_validation_module

        payload_sha256 = "d" * 64
        run_key = _sealed_run_key("alpha", 1, engine_version=_TEST_TARGET_ENGINE_VERSION)
        run_validation_module._publish_supersession_pre_execution_marker(payload_sha256, run_key)
        ordinary_marker_root = (
            isolated_registry / f"{run_key.dataset_manifest_sha256}.pre-execution"
        )
        assert not ordinary_marker_root.exists()
        supersession_marker = _supersession_pre_execution_marker_path(
            payload_sha256, run_key.digest
        )
        assert supersession_marker.is_file()


class TestOnePassNoRetry:
    def test_preexisting_marker_refuses_before_any_publication(
        self, isolated_registry: Path
    ) -> None:
        import scripts.run_validation as run_validation_module

        payload_sha256 = "d" * 64
        run_key = _sealed_run_key("alpha", 1, engine_version=_TEST_TARGET_ENGINE_VERSION)
        run_validation_module._publish_supersession_pre_execution_marker(payload_sha256, run_key)
        with pytest.raises(HoldoutSupersessionError, match="retry"):
            _refuse_if_any_supersession_marker_or_completion_exists(payload_sha256, (run_key,))

    def test_preexisting_completion_refuses_before_any_publication(
        self, isolated_registry: Path
    ) -> None:
        import scripts.run_validation as run_validation_module

        payload_sha256 = "d" * 64
        run_key = _sealed_run_key("alpha", 1, engine_version=_TEST_TARGET_ENGINE_VERSION)
        completion_path = run_validation_module._checked_registry_file_path(
            _supersession_completion_path(payload_sha256, run_key.digest), create_parents=True
        )
        completion_path.write_bytes(b"{}")
        with pytest.raises(HoldoutSupersessionError, match="retry"):
            _refuse_if_any_supersession_marker_or_completion_exists(payload_sha256, (run_key,))

    def test_second_marker_publication_attempt_refuses_not_resumes(
        self, isolated_registry: Path
    ) -> None:
        import scripts.run_validation as run_validation_module

        payload_sha256 = "d" * 64
        run_key = _sealed_run_key("alpha", 1, engine_version=_TEST_TARGET_ENGINE_VERSION)
        run_validation_module._publish_supersession_pre_execution_marker(payload_sha256, run_key)
        with pytest.raises(HoldoutSupersessionError):
            run_validation_module._publish_supersession_pre_execution_marker(
                payload_sha256, run_key
            )

    def test_execute_refuses_the_whole_pass_when_one_run_already_has_a_marker(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        reconstructed = _reconstructed_for_env(env)
        env.module._publish_supersession_pre_execution_marker(
            env.namespace_digest, reconstructed[0].run_key
        )

        called = []

        def _build_request(run_key: ValidationRunKey) -> ValidationRunRequest:
            called.append(run_key)
            raise AssertionError("must never materialize a request once refused")

        with pytest.raises(HoldoutSupersessionError, match="retry"):
            _execute(env, tmp_path, build_request=_build_request)
        assert called == []


class TestExecutorAuthorityBoundary:
    """`execute_holdout_supersession` never trusts a caller-supplied
    namespace digest, scope, or rebind mapping -- it authenticates the
    immutable prepared record, re-derives the reconstruction from the real
    seal, and re-verifies the exact-15/engine-substitution invariants plus a
    committed, provenance-checked Cowork rebind artifact before ever
    publishing a marker."""

    def test_refuses_when_the_prepared_record_is_short_of_fifteen(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path, monkeypatch, seal_overrides={"strategy_names": _STRATEGY_NAMES[:4]}
        )
        with pytest.raises(HoldoutSupersessionError, match="15"):
            _execute(env, tmp_path)

    def test_refuses_a_seal_carrying_a_duplicate_sealed_run_key(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        env = _prepare_execution_environment(tmp_path, monkeypatch)
        tampered = json.loads(json.dumps(env.seal_payload))
        tampered["strategies"]["bravo"]["planned_holdout_runs"][0] = tampered["strategies"][
            "alpha"
        ]["planned_holdout_runs"][0]
        seal_path = m._HOLDOUT_SEAL_REGISTRY_ROOT / (
            f"{env.seal_payload['dataset_manifest_sha256']}.json"
        )
        seal_path.write_bytes(_canonical_bytes(tampered))
        with pytest.raises(HoldoutSupersessionError):
            _execute(env, tmp_path)

    def test_refuses_rebind_with_wrong_governing_record_digest(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path,
            monkeypatch,
            rebind_overrides={"governing_record_payload_sha256": "0" * 64},
        )
        with pytest.raises(HoldoutSupersessionError, match="governing_record_payload_sha256"):
            _execute(env, tmp_path)

    def test_refuses_rebind_with_stale_runner_sha256(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path, monkeypatch, rebind_overrides={"runner_sha256": "9" * 64}
        )
        with pytest.raises(HoldoutSupersessionError, match="stale"):
            _execute(env, tmp_path)

    def test_refuses_scope_mismatched_rebind(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path, monkeypatch, rebind_overrides={"worker_count": 1}
        )
        with pytest.raises(HoldoutSupersessionError, match="bound scope"):
            _execute(env, tmp_path)

    def test_refuses_without_explicit_one_pass_authorization(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path, monkeypatch, rebind_overrides={"authorizes_one_execution_pass": False}
        )
        with pytest.raises(HoldoutSupersessionError, match="authorizes_one_execution_pass"):
            _execute(env, tmp_path)

    def test_refuses_rebind_with_extra_or_missing_keys(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path, monkeypatch, rebind_overrides={"unexpected_field": "x"}
        )
        with pytest.raises(HoldoutSupersessionError, match="extra or missing"):
            _execute(env, tmp_path)

    def test_refuses_rebind_missing_a_required_key(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path, monkeypatch, rebind_overrides={"worker_count": _REMOVE}
        )
        with pytest.raises(HoldoutSupersessionError, match="extra or missing"):
            _execute(env, tmp_path)

    def test_refuses_a_materialized_request_for_a_different_run_key(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        other = _sealed_run_key("alpha", 1, engine_version="d" * 64)
        with pytest.raises(HoldoutSupersessionError, match="does not match the exact"):
            _execute(env, tmp_path, build_request=lambda run_key: SimpleNamespace(run_key=other))


class TestExecutorSuccessfulExecution:
    """Real-path executor coverage: a stub `_run_batch`/`_holdout_
    completion_payload` (never a real subprocess or backtest -- module
    docstring) exercises `execute_holdout_supersession`'s own orchestration:
    marker-before-run ordering, completion publication under the disjoint
    supersession namespace, disclosure/execution_status propagation into
    every returned result, and one-pass-no-retry replay refusal."""

    def test_successful_exact_fifteen_case(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        reconstructed = _reconstructed_for_env(env)
        receipts = _stub_successful_execution(monkeypatch, reconstructed)

        results = _execute(env, tmp_path)

        assert len(results) == 15
        assert {result.receipt.run_key.digest for result in results} == {
            r.run_key.digest for r in receipts
        }
        for result in results:
            assert isinstance(result, env.module.SupersessionRunResult)
            assert result.completion_payload["execution_status"] == "performed"
            _assert_exact_protected_disclosure(
                result.completion_payload["engine_level_holdout_exposure_disclosure"]
            )
            authority = result.completion_payload["supersession_authority"]
            assert authority["prepared_record_payload_sha256"] == env.namespace_digest
            assert (
                authority["rebind_artifact_path"] == env.module._SUPERSESSION_REBIND_ARTIFACT_PATH
            )
            assert authority["rebind_head_commit"] == _TEST_HEAD_COMMIT
            assert authority["rebind_implementation_commit"] == _TEST_IMPLEMENTATION_COMMIT

    def test_marker_published_before_batch_runs_for_every_run_key(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        reconstructed = _reconstructed_for_env(env)
        m = env.module

        receipts = tuple(
            ValidationRunReceipt(
                run_key=item.run_key,
                run_dir=Path("runs") / item.run_key.digest,
                result_hash="f" * 64,
            )
            for item in reconstructed
        )
        verified_sentinel = _build_verified_artifacts(Path("runs") / "verified")
        marker_seen_before_run: list = []

        def _stub_run_batch(runner, output_dir, requests):
            for request in requests:
                marker_path = m._supersession_pre_execution_marker_path(
                    env.namespace_digest, request.run_key.digest
                )
                marker_seen_before_run.append(marker_path.is_file())
            return receipts, {r.run_key.digest: verified_sentinel for r in receipts}, ()

        def _stub_holdout_completion_payload(receipt, verified, *, seal_sha256):
            assert verified is verified_sentinel
            return {
                "schema_version": 1,
                "seal_sha256": seal_sha256,
                "receipt": receipt.model_dump(mode="json"),
                "metrics": {},
                "metrics_sha256": "0" * 64,
                "artifact_files": {"stub.json": "e30="},
            }

        monkeypatch.setattr(m, "_run_batch", _stub_run_batch)
        monkeypatch.setattr(m, "_holdout_completion_payload", _stub_holdout_completion_payload)

        _execute(env, tmp_path)
        assert marker_seen_before_run == [True] * 15

    def test_completion_files_written_under_supersession_namespace(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        _stub_successful_execution(monkeypatch, _reconstructed_for_env(env))

        results = _execute(env, tmp_path)
        for result in results:
            completion_path = env.module._supersession_completion_path(
                env.namespace_digest, result.receipt.run_key.digest
            )
            assert completion_path.is_file()
            on_disk = json.loads(completion_path.read_text(encoding="utf-8"))
            assert on_disk == result.completion_payload
            assert on_disk["execution_status"] == "performed"
            _assert_exact_protected_disclosure(on_disk["engine_level_holdout_exposure_disclosure"])

    def test_second_execution_attempt_with_identical_inputs_refuses_as_replay(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        _stub_successful_execution(monkeypatch, _reconstructed_for_env(env))

        _execute(env, tmp_path)

        def _build_request_must_not_be_called(run_key: ValidationRunKey) -> ValidationRunRequest:
            raise AssertionError("must never materialize a request on a replay attempt")

        with pytest.raises(HoldoutSupersessionError, match="retry"):
            _execute(env, tmp_path, build_request=_build_request_must_not_be_called)


class TestRebindApprovalVerification:
    """`verify_holdout_supersession_rebind_approval` in isolation -- the
    semantic half of the execution boundary's rebind enforcement, entirely
    apart from the executor's own plumbing and from the bytes/path/hash/
    provenance half (`load_and_verify_holdout_supersession_rebind_
    artifact`)."""

    def _valid_kwargs(self) -> dict:
        return dict(
            governing_record_payload_sha256="a" * 64,
            current_runner_sha256="b" * 64,
            captured_head_commit=_TEST_HEAD_COMMIT,
            expected_mark_authorization_sha256="1" * 64,
            expected_cowork_approval_sha256="2" * 64,
            expected_sealed_engine_version="3" * 64,
            expected_target_engine_version="c" * 64,
            expected_validation_policy_sha256="d" * 64,
            expected_dataset_manifest_sha256="e" * 64,
            expected_original_seal_payload_sha256="f" * 64,
            expected_worker_count=14,
            expected_run_key_digests=frozenset(f"{n:064x}" for n in range(1, 16)),
        )

    def _valid_approval(self) -> dict:
        import scripts.run_validation as run_validation_module

        kwargs = self._valid_kwargs()
        return {
            "schema_version": 1,
            "kind": run_validation_module._SUPERSESSION_REBIND_KIND,
            "rebind_artifact_path": run_validation_module._SUPERSESSION_REBIND_ARTIFACT_PATH,
            "governing_record_payload_sha256": kwargs["governing_record_payload_sha256"],
            "runner_sha256": kwargs["current_runner_sha256"],
            "implementation_commit": _TEST_IMPLEMENTATION_COMMIT,
            "mark_authorization_sha256": kwargs["expected_mark_authorization_sha256"],
            "cowork_adjudication_approval_sha256": kwargs["expected_cowork_approval_sha256"],
            "sealed_engine_version": kwargs["expected_sealed_engine_version"],
            "target_engine_version": kwargs["expected_target_engine_version"],
            "validation_policy_sha256": kwargs["expected_validation_policy_sha256"],
            "dataset_manifest_sha256": kwargs["expected_dataset_manifest_sha256"],
            "original_seal_payload_sha256": kwargs["expected_original_seal_payload_sha256"],
            "worker_count": kwargs["expected_worker_count"],
            "run_key_digests": sorted(kwargs["expected_run_key_digests"]),
            "authorizes_one_execution_pass": True,
        }

    def test_exact_match_succeeds(self) -> None:
        verify_holdout_supersession_rebind_approval(self._valid_approval(), **self._valid_kwargs())

    def test_non_dict_refuses(self) -> None:
        with pytest.raises(HoldoutSupersessionError, match="JSON object"):
            verify_holdout_supersession_rebind_approval(
                ["not", "a", "dict"], **self._valid_kwargs()
            )

    def test_extra_key_refuses(self) -> None:
        approval = dict(self._valid_approval())
        approval["extra"] = "x"
        with pytest.raises(HoldoutSupersessionError, match="extra or missing"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_missing_key_refuses(self) -> None:
        approval = dict(self._valid_approval())
        del approval["worker_count"]
        with pytest.raises(HoldoutSupersessionError, match="extra or missing"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_wrong_schema_version_refuses(self) -> None:
        approval = dict(self._valid_approval())
        approval["schema_version"] = 2
        with pytest.raises(HoldoutSupersessionError, match="schema_version"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_wrong_kind_refuses(self) -> None:
        approval = dict(self._valid_approval())
        approval["kind"] = "something_else"
        with pytest.raises(HoldoutSupersessionError, match="kind"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_wrong_artifact_path_refuses(self) -> None:
        approval = dict(self._valid_approval())
        approval["rebind_artifact_path"] = "reports/phase9/somewhere_else.json"
        with pytest.raises(HoldoutSupersessionError, match="rebind_artifact_path"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_implementation_commit_naming_its_own_containing_commit_refuses(self) -> None:
        """The impossible self-reference: the rebind artifact is itself
        committed in the captured HEAD, so it can never also assert that
        HEAD as the commit whose runner/prepared-record blobs it binds. It
        must name the already-existing predecessor implementation commit."""
        approval = dict(self._valid_approval())
        approval["implementation_commit"] = _TEST_HEAD_COMMIT
        with pytest.raises(HoldoutSupersessionError, match="own containing commit"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_a_different_predecessor_implementation_commit_is_accepted(self) -> None:
        """The positive half of the same rule: any full 40-hex commit that
        is not the artifact's own containing HEAD passes the *semantic*
        half; whether it is really an ancestor carrying byte-identical
        blobs is the bytes half's job, never a value the artifact asserts
        about itself."""
        approval = dict(self._valid_approval())
        approval["implementation_commit"] = "b" * 40
        verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    @pytest.mark.parametrize(
        "value",
        [
            _TEST_IMPLEMENTATION_COMMIT[:12],
            _TEST_IMPLEMENTATION_COMMIT.upper(),
            _TEST_IMPLEMENTATION_COMMIT + "ab",
            "z" * 40,
            "",
            None,
            123,
        ],
    )
    def test_malformed_implementation_commit_refuses(self, value: object) -> None:
        approval = dict(self._valid_approval())
        approval["implementation_commit"] = value
        with pytest.raises(HoldoutSupersessionError, match="implementation_commit"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_head_commit_is_not_an_accepted_artifact_key_at_all(self) -> None:
        """The old self-referential `head_commit` field is gone from the
        exact key set, so an artifact minted against the old contract
        refuses rather than silently binding nothing."""
        import scripts.run_validation as run_validation_module

        assert "head_commit" not in run_validation_module._SUPERSESSION_REBIND_REQUIRED_KEYS
        assert "implementation_commit" in run_validation_module._SUPERSESSION_REBIND_REQUIRED_KEYS
        approval = dict(self._valid_approval())
        approval["head_commit"] = approval.pop("implementation_commit")
        with pytest.raises(HoldoutSupersessionError, match="extra or missing"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_governing_record_payload_sha256_mismatch_refuses(self) -> None:
        approval = dict(self._valid_approval())
        approval["governing_record_payload_sha256"] = "0" * 64
        with pytest.raises(HoldoutSupersessionError, match="governing_record_payload_sha256"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_runner_sha256_mismatch_refuses(self) -> None:
        approval = dict(self._valid_approval())
        approval["runner_sha256"] = "0" * 64
        with pytest.raises(HoldoutSupersessionError, match="stale"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    @pytest.mark.parametrize(
        "field",
        [
            "mark_authorization_sha256",
            "cowork_adjudication_approval_sha256",
            "sealed_engine_version",
            "target_engine_version",
            "validation_policy_sha256",
            "dataset_manifest_sha256",
            "original_seal_payload_sha256",
            "worker_count",
        ],
    )
    def test_scope_field_mismatch_refuses(self, field: str) -> None:
        approval = dict(self._valid_approval())
        approval[field] = "0" * 64 if field != "worker_count" else 1
        with pytest.raises(HoldoutSupersessionError, match="bound scope"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_run_key_digests_wrong_count_refuses(self) -> None:
        approval = dict(self._valid_approval())
        approval["run_key_digests"] = approval["run_key_digests"][:14]
        with pytest.raises(HoldoutSupersessionError, match="exactly 15"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_run_key_digests_duplicate_refuses(self) -> None:
        approval = dict(self._valid_approval())
        digests = list(approval["run_key_digests"])
        digests[1] = digests[0]
        approval["run_key_digests"] = digests
        with pytest.raises(HoldoutSupersessionError, match="exactly 15"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_run_key_digests_wrong_scope_refuses(self) -> None:
        approval = dict(self._valid_approval())
        digests = list(approval["run_key_digests"])
        # "0" * 64 is not among the 15 approved digests ("1"*64.."15"*64) and
        # introduces no duplicate, so this genuinely exercises the exact-set
        # scope-mismatch refusal rather than the coarser cardinality check.
        digests[0] = "0" * 64
        approval["run_key_digests"] = digests
        with pytest.raises(HoldoutSupersessionError, match="approved run key"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_run_key_digests_with_unhashable_element_refuses_cleanly(self) -> None:
        """A malformed `run_key_digests` entry that is itself a list (not a
        string) is unhashable -- naively building `set(run_key_digests)`
        before checking element types would raise a bare `TypeError` instead
        of the clean, fail-closed `HoldoutSupersessionError` every other
        malformed-input path in this function produces. Every element must
        be validated as a 64-hex string before any set/frozenset is ever
        constructed from the list."""
        approval = dict(self._valid_approval())
        digests = list(approval["run_key_digests"])
        digests[0] = ["not", "a", "string"]
        approval["run_key_digests"] = digests
        with pytest.raises(HoldoutSupersessionError, match="64-hex"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_run_key_digests_with_non_hex_string_element_refuses_cleanly(self) -> None:
        approval = dict(self._valid_approval())
        digests = list(approval["run_key_digests"])
        digests[0] = "z" * 64
        approval["run_key_digests"] = digests
        with pytest.raises(HoldoutSupersessionError, match="64-hex"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())

    def test_missing_one_execution_pass_authorization_refuses(self) -> None:
        approval = dict(self._valid_approval())
        approval["authorizes_one_execution_pass"] = False
        with pytest.raises(HoldoutSupersessionError, match="authorizes_one_execution_pass"):
            verify_holdout_supersession_rebind_approval(approval, **self._valid_kwargs())


class TestHoldoutSupersessionRecordAndDigest:
    def test_record_carries_disclosure_and_dual_authority_and_all_fifteen_keys(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, _ = _build_synthetic_seal()
        seal_payload, reconstructed = _reconstruct(tmp_path, monkeypatch, payload)
        record_core = build_holdout_supersession_record(
            seal_payload,
            reconstructed,
            approval_time_runner_sha256="a" * 64,
            post_implementation_runner_sha256="b" * 64,
        )
        assert record_core["engine_level_holdout_exposure_disclosure"]["non_downgradeable"] is True
        assert "cowork_adjudication_approval" in record_core["dual_authority"]
        assert "mark_authorization" in record_core["dual_authority"]
        assert len(record_core["run_keys"]) == 15
        assert {entry["id"] for entry in record_core["binding_conditions"]} == {
            f"C-{n}" for n in range(1, 8)
        }
        assert "supersession_payload_sha256" not in record_core

    def test_digest_changes_when_any_field_is_tampered(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, _ = _build_synthetic_seal()
        seal_payload, reconstructed = _reconstruct(tmp_path, monkeypatch, payload)
        record_core = build_holdout_supersession_record(
            seal_payload,
            reconstructed,
            approval_time_runner_sha256="a" * 64,
            post_implementation_runner_sha256="b" * 64,
        )
        original_digest = holdout_supersession_payload_sha256(record_core)
        tampered = json.loads(json.dumps(record_core))
        tampered["run_keys"][0]["sealed_run_key_digest"] = "f" * 64
        tampered_digest = holdout_supersession_payload_sha256(tampered)
        assert tampered_digest != original_digest

    def test_digest_is_stable_for_byte_identical_input(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, _ = _build_synthetic_seal()
        seal_payload, reconstructed = _reconstruct(tmp_path, monkeypatch, payload)
        record_core = build_holdout_supersession_record(
            seal_payload,
            reconstructed,
            approval_time_runner_sha256="a" * 64,
            post_implementation_runner_sha256="b" * 64,
        )
        first = holdout_supersession_payload_sha256(record_core)
        second = holdout_supersession_payload_sha256(json.loads(json.dumps(record_core)))
        assert first == second


class TestPrePreflightSupersessionAuthorityRecord:
    """Schema-A: the append-only PRE-PREFLIGHT supersession authority
    record, reproducible entirely from committed Mark/Cowork approvals and
    the exact 15 bound sealed run keys -- never from the real final-holdout
    seal, never with a fabricated reconstructed digest."""

    def test_bound_run_key_entries_agree_with_approved_digest_set(self) -> None:
        import scripts.run_validation as run_validation_module

        entry_digests = frozenset(
            entry["sealed_run_key_digest"]
            for entry in run_validation_module._SUPERSESSION_BOUND_RUN_KEY_ENTRIES
        )
        assert entry_digests == run_validation_module._SUPERSESSION_APPROVED_RUN_KEY_DIGESTS
        assert len(run_validation_module._SUPERSESSION_BOUND_RUN_KEY_ENTRIES) == 15

    def test_record_carries_exact_fifteen_keys_with_null_reconstructed_digest(self) -> None:
        record_core = build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256="b" * 64
        )
        assert len(record_core["run_keys"]) == 15
        assert all(
            entry["reconstructed_run_key_digest"] is None for entry in record_core["run_keys"]
        )
        assert {entry["sealed_run_key_digest"] for entry in record_core["run_keys"]} == {
            entry["sealed_run_key_digest"]
            for entry in record_core["run_keys"]
            if isinstance(entry["sealed_run_key_digest"], str)
        }
        assert record_core["engine_level_holdout_exposure_disclosure"]["non_downgradeable"] is True
        assert "cowork_adjudication_approval" in record_core["dual_authority"]
        assert "mark_authorization" in record_core["dual_authority"]
        assert record_core["dual_authority"]["mark_authorization"]["sha256"]
        assert {entry["id"] for entry in record_core["binding_conditions"]} == {
            f"C-{n}" for n in range(1, 8)
        }
        assert "supersession_payload_sha256" not in record_core

    def test_digest_changes_on_tamper(self) -> None:
        record_core = build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256="b" * 64
        )
        original = pre_preflight_supersession_authority_payload_sha256(record_core)
        tampered = json.loads(json.dumps(record_core))
        tampered["run_keys"][0]["candidate_hash"] = "f" * 64
        assert pre_preflight_supersession_authority_payload_sha256(tampered) != original

    def test_digest_stable_for_byte_identical_input(self) -> None:
        record_core = build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256="b" * 64
        )
        first = pre_preflight_supersession_authority_payload_sha256(record_core)
        second = pre_preflight_supersession_authority_payload_sha256(
            json.loads(json.dumps(record_core))
        )
        assert first == second

    def test_regeneration_matches_committed_record_file(self) -> None:
        """Proves the checked-in record is byte-for-byte reproducible by the
        production record-builder from synthetic/no-real-seal inputs (the
        committed constants alone) -- never a scratch/hand-authored
        schema."""
        checked_in_path = (
            _REPO_ROOT / "reports" / "phase9" / "task8_option_e_supersession_record.json"
        )
        checked_in = json.loads(checked_in_path.read_text(encoding="utf-8"))
        post_implementation_runner_sha256 = checked_in["runner_sha256"]["post_implementation"]
        record_core = build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256=post_implementation_runner_sha256
        )
        regenerated_bytes = render_pre_preflight_supersession_authority_record(record_core)
        assert json.loads(regenerated_bytes.decode("utf-8")) == checked_in
        assert regenerated_bytes == checked_in_path.read_bytes()

    def test_committed_record_binds_the_runner_that_is_actually_on_disk(self) -> None:
        """The record is only usable if the runner sha256 it names is the
        runner's own: `_authenticate_supersession_prepared_record` rebuilds
        the expected record from `_current_runner_sha256()` and refuses on
        any byte difference. A record left bound to a superseded runner is a
        record that can never pass preflight, so editing the runner without
        regenerating this file must fail here rather than at execution
        time."""
        import scripts.run_validation as m

        checked_in_path = (
            _REPO_ROOT / "reports" / "phase9" / "task8_option_e_supersession_record.json"
        )
        checked_in = json.loads(checked_in_path.read_text(encoding="utf-8"))
        assert checked_in["runner_sha256"]["post_implementation"] == m._current_runner_sha256()
        freshly_rendered = render_pre_preflight_supersession_authority_record(
            build_pre_preflight_supersession_authority_record(
                post_implementation_runner_sha256=m._current_runner_sha256()
            )
        )
        assert freshly_rendered == checked_in_path.read_bytes()

    def test_the_runner_hashes_the_same_bytes_git_will_commit(self) -> None:
        """`_current_runner_sha256` digests the *working tree* file, while
        every downstream binding is checked against the committed blob. This
        repository's `.gitattributes` normalises all text to LF
        (`* text=auto eol=lf`), so a CRLF working copy would bind a digest
        that stops being true the moment the file is committed and checked
        out again -- a provenance record accurate only inside one dirty
        checkout. Keeping the working bytes LF is what makes the two the
        same bytes."""
        import scripts.run_validation as m

        runner_bytes = Path(m.__file__).read_bytes()
        assert b"\r\n" not in runner_bytes, (
            "scripts/run_validation.py has CRLF line endings in the working tree; its "
            "self-hash would not survive the repository's eol=lf normalisation"
        )
        assert hashlib.sha256(runner_bytes).hexdigest() == m._current_runner_sha256()

    def test_the_record_remains_pre_execution_with_no_authorization_artifact(self) -> None:
        """Nothing in this remediation may advance the record's state: no
        run has been performed, no reconstructed digest has been derived,
        and the Cowork rebind artifact the execution boundary demands does
        not exist."""
        checked_in_path = (
            _REPO_ROOT / "reports" / "phase9" / "task8_option_e_supersession_record.json"
        )
        checked_in = json.loads(checked_in_path.read_text(encoding="utf-8"))
        assert checked_in["execution_status"] == "not_yet_performed"
        assert checked_in["record_schema"] == "A_pre_preflight_authority"
        assert all(
            entry["reconstructed_run_key_digest"] is None for entry in checked_in["run_keys"]
        )
        assert checked_in["reconstruction_status"]["execution_performed_this_session"] is False
        assert checked_in["reconstruction_status"]["reconstruction_performed_this_session"] is False
        rebind_artifact = _REPO_ROOT / checked_in["rebind_requirement"]["artifact_path"]
        assert not rebind_artifact.exists(), (
            "the Cowork rebind approval artifact must not exist -- creating one here would "
            "manufacture the authorization this record is waiting for"
        )


class TestMainCLIPreflightBoundary:
    """CLI-level (`main()`) coverage for `--preflight-only` +
    `--holdout-supersession-record`, entirely against a synthetic seal and
    monkeypatched `_SUPERSESSION_*` bound identities -- never the real
    production seal, dataset, Cowork/Mark approval files, or a real
    subprocess."""

    def _cli_args(self, tmp_path: Path) -> list:
        validation_config = tmp_path / "validation.yaml"
        validation_config.write_text("schema_version: 1\n", encoding="utf-8")
        dataset_manifest = tmp_path / "dataset-manifest.json"
        dataset_manifest.write_text("{}", encoding="utf-8")
        backtest_config = tmp_path / "backtest.yaml"
        backtest_config.write_text("starting_cash: '10000.00'\n", encoding="utf-8")
        return [
            "--validation-config",
            str(validation_config),
            "--dataset-manifest",
            str(dataset_manifest),
            "--runtime-config-dir",
            str(DEFAULT_CONFIG_DIR),
            "--backtest-config",
            str(backtest_config),
            "--output",
            str(tmp_path / "output"),
        ]

    def _prepare_synthetic_environment(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **overrides
    ):
        """The full synthetic execution-authority world (isolated seal,
        monkeypatched bound identities, generated authority record, and a
        rebind artifact at the fixed relative path beneath a redirected
        root) plus the CLI-level seams `main()` itself needs.

        Since Codex Astra I-4, `--preflight-only` is gated on the same fresh
        Cowork rebind execution is -- reading the sealed final-holdout
        window is itself privileged -- so every CLI preflight test needs the
        rebind world, not merely a bound-identity world."""
        env = _prepare_execution_environment(tmp_path, monkeypatch, **overrides)
        run_validation_module = env.module
        monkeypatch.setattr(
            run_validation_module,
            "_load_validation_config",
            lambda path: SimpleNamespace(worker_count=_TEST_WORKER_COUNT),
        )
        monkeypatch.setattr(run_validation_module, "_load_dataset_manifest", lambda path: object())
        monkeypatch.setattr(
            run_validation_module, "_policy_sha256", lambda policy: _TEST_VALIDATION_POLICY_SHA256
        )
        monkeypatch.setattr(
            run_validation_module,
            "_manifest_sha256",
            lambda manifest: _TEST_DATASET_MANIFEST_SHA256,
        )
        monkeypatch.setattr(
            run_validation_module, "_engine_version", lambda: _TEST_TARGET_ENGINE_VERSION
        )
        return env

    def _write_record(
        self, run_validation_module, path: Path, *, post_implementation_runner_sha256: str
    ) -> None:
        record_core = run_validation_module.build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256=post_implementation_runner_sha256
        )
        path.write_bytes(
            run_validation_module.render_pre_preflight_supersession_authority_record(record_core)
        )

    def test_generated_pre_preflight_record_accepted_for_preflight_only(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module
        current_hash = hashlib.sha256(Path(run_validation_module.__file__).read_bytes()).hexdigest()
        record_path = tmp_path / "authority-record.json"
        self._write_record(
            run_validation_module, record_path, post_implementation_runner_sha256=current_hash
        )

        exit_code = run_validation_module.main(
            [
                *self._cli_args(tmp_path),
                "--preflight-only",
                "--holdout-supersession-record",
                str(record_path),
                "--holdout-supersession-rebind-sha256",
                env.artifact_sha256,
            ]
        )
        assert exit_code == 0
        assert "preflight succeeded" in capsys.readouterr().out

    def test_preflight_only_writes_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module
        current_hash = hashlib.sha256(Path(run_validation_module.__file__).read_bytes()).hexdigest()
        record_path = tmp_path / "authority-record.json"
        self._write_record(
            run_validation_module, record_path, post_implementation_runner_sha256=current_hash
        )
        registry_root = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT
        before = sorted(registry_root.rglob("*"))

        exit_code = run_validation_module.main(
            [
                *self._cli_args(tmp_path),
                "--preflight-only",
                "--holdout-supersession-record",
                str(record_path),
                "--holdout-supersession-rebind-sha256",
                env.artifact_sha256,
            ]
        )
        assert exit_code == 0
        assert sorted(registry_root.rglob("*")) == before

    def test_altered_record_bytes_refuse(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module
        current_hash = hashlib.sha256(Path(run_validation_module.__file__).read_bytes()).hexdigest()
        record_core = run_validation_module.build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256=current_hash
        )
        tampered = json.loads(
            run_validation_module.render_pre_preflight_supersession_authority_record(
                record_core
            ).decode("utf-8")
        )
        tampered["run_keys"][0]["candidate_hash"] = "f" * 64
        record_path = tmp_path / "authority-record.json"
        record_path.write_text(
            json.dumps(tampered, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )

        exit_code = run_validation_module.main(
            [
                *self._cli_args(tmp_path),
                "--preflight-only",
                "--holdout-supersession-record",
                str(record_path),
                "--holdout-supersession-rebind-sha256",
                env.artifact_sha256,
            ]
        )
        assert exit_code == 1
        assert "run_validation refused" in capsys.readouterr().err

    def test_altered_digest_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module
        current_hash = hashlib.sha256(Path(run_validation_module.__file__).read_bytes()).hexdigest()
        record_core = run_validation_module.build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256=current_hash
        )
        tampered = json.loads(
            run_validation_module.render_pre_preflight_supersession_authority_record(
                record_core
            ).decode("utf-8")
        )
        tampered["supersession_payload_sha256"] = "0" * 64
        record_path = tmp_path / "authority-record.json"
        record_path.write_text(
            json.dumps(tampered, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )

        exit_code = run_validation_module.main(
            [
                *self._cli_args(tmp_path),
                "--preflight-only",
                "--holdout-supersession-record",
                str(record_path),
                "--holdout-supersession-rebind-sha256",
                env.artifact_sha256,
            ]
        )
        assert exit_code == 1

    def test_preflight_only_without_record_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module

        exit_code = run_validation_module.main([*self._cli_args(tmp_path), "--preflight-only"])
        assert exit_code == 1
        assert "together" in capsys.readouterr().err

    def test_execution_blocked_when_harness_not_freshly_rebound(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module
        stale_hash = "9" * 64
        record_path = tmp_path / "authority-record.json"
        self._write_record(
            run_validation_module, record_path, post_implementation_runner_sha256=stale_hash
        )

        exit_code = run_validation_module.main(
            [
                *self._cli_args(tmp_path),
                "--preflight-only",
                "--holdout-supersession-record",
                str(record_path),
                "--holdout-supersession-rebind-sha256",
                env.artifact_sha256,
            ]
        )
        assert exit_code == 1
        assert "freshly rebound" in capsys.readouterr().err

    def test_actual_execution_attempt_without_rebind_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module
        current_hash = hashlib.sha256(Path(run_validation_module.__file__).read_bytes()).hexdigest()
        record_path = tmp_path / "authority-record.json"
        self._write_record(
            run_validation_module, record_path, post_implementation_runner_sha256=current_hash
        )
        registry_root = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT
        before = sorted(registry_root.rglob("*"))

        exit_code = run_validation_module.main(
            [*self._cli_args(tmp_path), "--holdout-supersession-record", str(record_path)]
        )
        assert exit_code == 1
        assert "--holdout-supersession-rebind" in capsys.readouterr().err
        assert sorted(registry_root.rglob("*")) == before

    def test_rebind_sha256_without_record_refuses_immediately(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        """`--holdout-supersession-rebind-sha256` given alone (no
        `--preflight-only`, no `--holdout-supersession-record`) must refuse
        before ever touching a record path, and must never fall through to
        the ordinary Pass A1/A2 `run_validation` pipeline -- proven here by
        making that pipeline raise if it is ever called."""
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module

        def _fail_if_called(*_args, **_kwargs):
            raise AssertionError("ordinary run_validation must never be called")

        monkeypatch.setattr(run_validation_module, "run_validation", _fail_if_called)
        registry_root = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT
        before = sorted(registry_root.rglob("*"))

        exit_code = run_validation_module.main(
            [
                *self._cli_args(tmp_path),
                "--holdout-supersession-rebind-sha256",
                "0" * 64,
            ]
        )
        assert exit_code == 1
        assert "--holdout-supersession-record" in capsys.readouterr().err
        assert sorted(registry_root.rglob("*")) == before

    def test_preflight_only_without_rebind_sha256_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        """Codex Astra I-4 inverted this rule. `--preflight-only` used to
        *refuse* a rebind digest, which meant a real preflight could open
        the production final-holdout seal and reconstruct from it with no
        Cowork rebind at all -- exactly what the prepared record forbids
        ("fresh Cowork adjudication/rebind is required before ANY real
        preflight or execution"). The digest is now mandatory."""
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module
        current_hash = hashlib.sha256(Path(run_validation_module.__file__).read_bytes()).hexdigest()
        record_path = tmp_path / "authority-record.json"
        self._write_record(
            run_validation_module, record_path, post_implementation_runner_sha256=current_hash
        )
        seal_reads: list[str] = []
        _forbid_seal_reads(monkeypatch, run_validation_module, seal_reads)

        exit_code = run_validation_module.main(
            [
                *self._cli_args(tmp_path),
                "--preflight-only",
                "--holdout-supersession-record",
                str(record_path),
            ]
        )
        assert exit_code == 1
        assert "requires --holdout-supersession-rebind-sha256" in capsys.readouterr().err
        assert seal_reads == []

    def test_actual_execution_attempt_with_absent_rebind_artifact_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module
        current_hash = hashlib.sha256(Path(run_validation_module.__file__).read_bytes()).hexdigest()
        record_path = tmp_path / "authority-record.json"
        self._write_record(
            run_validation_module, record_path, post_implementation_runner_sha256=current_hash
        )
        monkeypatch.setattr(
            run_validation_module, "_SUPERSESSION_REBIND_ARTIFACT_ROOT", tmp_path / "empty-root"
        )
        registry_root = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT
        before = sorted(registry_root.rglob("*"))

        exit_code = run_validation_module.main(
            [
                *self._cli_args(tmp_path),
                "--holdout-supersession-record",
                str(record_path),
                "--holdout-supersession-rebind-sha256",
                "0" * 64,
            ]
        )
        assert exit_code == 1
        assert "no Cowork rebind artifact" in capsys.readouterr().err
        assert sorted(registry_root.rglob("*")) == before

    def test_actual_execution_attempt_with_malformed_rebind_content_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module
        current_hash = hashlib.sha256(Path(run_validation_module.__file__).read_bytes()).hexdigest()
        record_path = tmp_path / "authority-record.json"
        self._write_record(
            run_validation_module, record_path, post_implementation_runner_sha256=current_hash
        )
        artifact_root = tmp_path / "artifact-root"
        artifact_path = artifact_root / run_validation_module._SUPERSESSION_REBIND_ARTIFACT_PATH
        artifact_path.parent.mkdir(parents=True, exist_ok=True)
        raw = json.dumps({"authorizes_one_execution_pass": False}).encode("utf-8")
        artifact_path.write_bytes(raw)
        monkeypatch.setattr(
            run_validation_module, "_SUPERSESSION_REBIND_ARTIFACT_ROOT", artifact_root
        )
        monkeypatch.setattr(
            run_validation_module,
            "_SUPERSESSION_TRUSTED_ARTIFACT_PROVENANCE",
            _stub_provenance_factory(),
        )

        exit_code = run_validation_module.main(
            [
                *self._cli_args(tmp_path),
                "--holdout-supersession-record",
                str(record_path),
                "--holdout-supersession-rebind-sha256",
                hashlib.sha256(raw).hexdigest(),
            ]
        )
        assert exit_code == 1
        assert "extra or missing" in capsys.readouterr().err

    def test_preflight_refuses_when_bound_entries_diverge_from_approved_digests(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        """The zero-write preflight must treat
        `_SUPERSESSION_APPROVED_RUN_KEY_DIGESTS` as the authoritative
        expected set, not a set merely re-derived from
        `_SUPERSESSION_BOUND_RUN_KEY_ENTRIES` -- closing the asymmetry where
        a drifted `_SUPERSESSION_BOUND_RUN_KEY_ENTRIES` would silently become
        the ground truth used to reconstruct run keys instead of triggering
        an explicit refusal."""
        env = self._prepare_synthetic_environment(tmp_path, monkeypatch)
        run_validation_module = env.module
        tampered_entries = tuple(
            {**entry, "sealed_run_key_digest": "f" * 64} if index == 0 else dict(entry)
            for index, entry in enumerate(run_validation_module._SUPERSESSION_BOUND_RUN_KEY_ENTRIES)
        )
        monkeypatch.setattr(
            run_validation_module, "_SUPERSESSION_BOUND_RUN_KEY_ENTRIES", tampered_entries
        )
        current_hash = hashlib.sha256(Path(run_validation_module.__file__).read_bytes()).hexdigest()
        record_path = tmp_path / "authority-record.json"
        self._write_record(
            run_validation_module, record_path, post_implementation_runner_sha256=current_hash
        )

        exit_code = run_validation_module.main(
            [
                *self._cli_args(tmp_path),
                "--preflight-only",
                "--holdout-supersession-record",
                str(record_path),
                "--holdout-supersession-rebind-sha256",
                env.artifact_sha256,
            ]
        )
        assert exit_code == 1
        assert "_SUPERSESSION_BOUND_RUN_KEY_ENTRIES" in capsys.readouterr().err

    def test_actual_execution_attempt_with_fully_authorized_rebind_still_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        """Even a genuinely, fully authorized rebind artifact must not
        perform real execution yet -- this CLI's real execution wiring (a
        real `ValidationRunner`/`build_request` over real historical data)
        does not exist here. Proves the terminal refusal is the deliberate
        fail-closed guard, never an authority failure: the artifact is
        reconstructed to exactly what `main()` itself derives."""
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        run_validation_module = env.module
        monkeypatch.setattr(
            run_validation_module,
            "_load_validation_config",
            lambda path: SimpleNamespace(worker_count=_TEST_WORKER_COUNT),
        )
        monkeypatch.setattr(run_validation_module, "_load_dataset_manifest", lambda path: object())
        monkeypatch.setattr(
            run_validation_module, "_policy_sha256", lambda policy: _TEST_VALIDATION_POLICY_SHA256
        )
        monkeypatch.setattr(
            run_validation_module,
            "_manifest_sha256",
            lambda manifest: _TEST_DATASET_MANIFEST_SHA256,
        )
        monkeypatch.setattr(
            run_validation_module, "_engine_version", lambda: _TEST_TARGET_ENGINE_VERSION
        )
        registry_root = run_validation_module._HOLDOUT_SEAL_REGISTRY_ROOT
        before = sorted(registry_root.rglob("*"))

        exit_code = run_validation_module.main(
            [
                *self._cli_args(tmp_path),
                "--holdout-supersession-record",
                str(env.record_path),
                "--holdout-supersession-rebind-sha256",
                env.artifact_sha256,
            ]
        )
        assert exit_code == 1
        assert "not yet implemented" in capsys.readouterr().err
        assert sorted(registry_root.rglob("*")) == before


class TestProtectedDisclosureIsExactAndNonDowngradeable:
    """MINOR closure: every place the engine-level exposure disclosure
    travels must carry the exact, full, protected text -- never merely
    nonempty prose."""

    def test_pre_preflight_authority_record_carries_the_exact_disclosure(self) -> None:
        record_core = build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256="b" * 64
        )
        _assert_exact_protected_disclosure(record_core["engine_level_holdout_exposure_disclosure"])

    def test_execution_evidence_record_carries_the_exact_disclosure(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        payload, _ = _build_synthetic_seal()
        seal_payload, reconstructed = _reconstruct(tmp_path, monkeypatch, payload)
        record_core = build_holdout_supersession_record(
            seal_payload,
            reconstructed,
            approval_time_runner_sha256="a" * 64,
            post_implementation_runner_sha256="b" * 64,
        )
        _assert_exact_protected_disclosure(record_core["engine_level_holdout_exposure_disclosure"])

    def test_committed_record_file_carries_the_exact_disclosure(self) -> None:
        checked_in = json.loads(
            (
                _REPO_ROOT / "reports" / "phase9" / "task8_option_e_supersession_record.json"
            ).read_text(encoding="utf-8")
        )
        _assert_exact_protected_disclosure(checked_in["engine_level_holdout_exposure_disclosure"])
        assert checked_in["execution_status"] == "not_yet_performed"


# ---------------------------------------------------------------------------
# Fix round 4: execution-authority architecture (Codex REJECT findings 1-3).
# ---------------------------------------------------------------------------

_REMOVE = object()


def _stub_provenance_factory(
    *, head_commit: str = _TEST_HEAD_COMMIT, tracked: bool = True, identical: bool = True
):
    """A temporary, git-independent trusted-artifact verifier seam -- the
    module-level production default really does capture HEAD once and
    compare the artifact's raw HEAD blob bytes to the exact on-disk bytes
    the caller already hashed; only the test suite ever replaces it (never a
    caller-supplied parameter)."""
    from scripts.run_validation import TrustedArtifactProvenance

    def _stub(relative_posix: str, on_disk_bytes: bytes) -> TrustedArtifactProvenance:
        assert isinstance(relative_posix, str)
        assert isinstance(on_disk_bytes, bytes)
        return TrustedArtifactProvenance(
            head_commit=head_commit,
            tracked_at_head=tracked,
            identical_to_head=identical,
        )

    return _stub


def _stub_implementation_provenance_factory(
    *,
    is_ancestor: bool = True,
    runner_identical: bool = True,
    prepared_record_identical: bool = True,
):
    """A git-independent stand-in for the predecessor-implementation-commit
    verifier seam. The production default really does run `git merge-base
    --is-ancestor` and compare raw `git cat-file blob` bytes for the runner
    and the prepared record at that commit, at the captured HEAD, on disk,
    and -- for the record -- against the exact authenticated record bytes
    threaded in by the caller; only the test suite ever replaces it."""
    from scripts.run_validation import ImplementationCommitProvenance

    calls: list[tuple[str, str]] = []
    record_bytes_seen: list[bytes] = []

    def _stub(
        implementation_commit: str, head_commit: str, prepared_record_bytes: bytes
    ) -> ImplementationCommitProvenance:
        calls.append((implementation_commit, head_commit))
        record_bytes_seen.append(prepared_record_bytes)
        return ImplementationCommitProvenance(
            is_ancestor=is_ancestor,
            runner_blob_identical=runner_identical,
            prepared_record_blob_identical=prepared_record_identical,
        )

    _stub.calls = calls
    _stub.record_bytes_seen = record_bytes_seen
    return _stub


def _prepare_execution_environment(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    seal_overrides: dict | None = None,
    write_rebind_artifact: bool = True,
    rebind_overrides: dict | None = None,
    provenance=None,
    implementation_provenance=None,
    dual_authority_overrides: dict | None = None,
):
    """Builds the entire synthetic execution-authority world: an isolated
    seal registry, monkeypatched `_SUPERSESSION_*` bound identities, a
    freshly-generated pre-preflight authority record file, and a rebind
    artifact at the fixed relative path beneath a redirected artifact root.
    Nothing here is a caller-injected trusted mapping -- every value the
    executor uses it reconstructs and authenticates itself from these
    files."""
    import scripts.run_validation as m

    # Applied *before* anything is generated, so the prepared authority
    # record and the rebind artifact are both internally consistent with the
    # (deliberately wrong) bound digest -- isolating the dual-authority
    # byte-verification refusal from the coarser record-bytes refusal.
    for name, value in (dual_authority_overrides or {}).items():
        monkeypatch.setattr(m, name, value)

    payload, sealed_keys = _build_synthetic_seal(**(seal_overrides or {}))
    seal_sha256 = _write_seal(tmp_path, monkeypatch, payload)
    entries = tuple(
        {
            "strategy_name": run_key.strategy_name,
            "cost_multiplier": run_key.cost_multiplier,
            "fold_index": 5,
            "run_stage": run_key.run_stage,
            "score_start": run_key.score_start.isoformat(),
            "score_end": run_key.score_end.isoformat(),
            "candidate_hash": run_key.candidate_hash,
            "sealed_run_key_digest": run_key.digest,
        }
        for strategy_keys in sealed_keys.values()
        for run_key in strategy_keys.values()
    )
    for name, value in (
        ("_SUPERSESSION_DATASET_MANIFEST_SHA256", _TEST_DATASET_MANIFEST_SHA256),
        ("_SUPERSESSION_VALIDATION_POLICY_SHA256", _TEST_VALIDATION_POLICY_SHA256),
        ("_SUPERSESSION_WORKER_COUNT", _TEST_WORKER_COUNT),
        ("_SUPERSESSION_SEALED_ENGINE_VERSION", _TEST_SEALED_ENGINE_VERSION),
        ("_SUPERSESSION_TARGET_ENGINE_VERSION", _TEST_TARGET_ENGINE_VERSION),
        ("_SUPERSESSION_ORIGINAL_SEAL_PAYLOAD_SHA256", seal_sha256),
        ("_SUPERSESSION_BOUND_RUN_KEY_ENTRIES", entries),
        ("_SUPERSESSION_APPROVED_RUN_KEY_DIGESTS", _expected_digests_for(payload)),
    ):
        monkeypatch.setattr(m, name, value)

    runner_sha256 = m._current_runner_sha256()
    record_path = tmp_path / "authority-record.json"
    try:
        record_core = m.build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256=runner_sha256
        )
    except HoldoutSupersessionError:
        # A deliberately out-of-scope bound set (e.g. a sixteenth run key):
        # the production builder itself refuses, so there is no authority
        # record to write and the execution boundary must refuse too.
        record_core = None
        record_path.write_bytes(b"{}\n")
        namespace_digest = "0" * 64
    else:
        record_path.write_bytes(m.render_pre_preflight_supersession_authority_record(record_core))
        namespace_digest = m.pre_preflight_supersession_authority_payload_sha256(record_core)

    artifact_root = tmp_path / "artifact-root"
    monkeypatch.setattr(m, "_SUPERSESSION_REBIND_ARTIFACT_ROOT", artifact_root)
    monkeypatch.setattr(
        m,
        "_SUPERSESSION_TRUSTED_ARTIFACT_PROVENANCE",
        provenance if provenance is not None else _stub_provenance_factory(),
    )
    implementation_stub = (
        implementation_provenance
        if implementation_provenance is not None
        else _stub_implementation_provenance_factory()
    )
    monkeypatch.setattr(m, "_SUPERSESSION_IMPLEMENTATION_COMMIT_PROVENANCE", implementation_stub)

    approval = {
        "schema_version": 1,
        "kind": m._SUPERSESSION_REBIND_KIND,
        "rebind_artifact_path": m._SUPERSESSION_REBIND_ARTIFACT_PATH,
        "governing_record_payload_sha256": namespace_digest,
        "runner_sha256": runner_sha256,
        "implementation_commit": _TEST_IMPLEMENTATION_COMMIT,
        "mark_authorization_sha256": m._SUPERSESSION_MARK_AUTHORIZATION_SHA256,
        "cowork_adjudication_approval_sha256": m._SUPERSESSION_COWORK_APPROVAL_SHA256,
        "sealed_engine_version": _TEST_SEALED_ENGINE_VERSION,
        "target_engine_version": _TEST_TARGET_ENGINE_VERSION,
        "validation_policy_sha256": _TEST_VALIDATION_POLICY_SHA256,
        "dataset_manifest_sha256": _TEST_DATASET_MANIFEST_SHA256,
        "original_seal_payload_sha256": seal_sha256,
        "worker_count": _TEST_WORKER_COUNT,
        "run_key_digests": sorted(_expected_digests_for(payload)),
        "authorizes_one_execution_pass": True,
    }
    if rebind_overrides:
        approval = {**approval, **rebind_overrides}
        for key, value in list(approval.items()):
            if value is _REMOVE:
                del approval[key]
    raw = (json.dumps(approval, indent=2, sort_keys=True) + "\n").encode("utf-8")
    artifact_path = artifact_root / m._SUPERSESSION_REBIND_ARTIFACT_PATH
    if write_rebind_artifact:
        artifact_path.parent.mkdir(parents=True, exist_ok=True)
        artifact_path.write_bytes(raw)

    return SimpleNamespace(
        module=m,
        seal_payload=payload,
        seal_sha256=seal_sha256,
        sealed_keys=sealed_keys,
        record_path=record_path,
        record_core=record_core,
        namespace_digest=namespace_digest,
        runner_sha256=runner_sha256,
        artifact_root=artifact_root,
        artifact_path=artifact_path,
        artifact_bytes=raw,
        artifact_sha256=hashlib.sha256(raw).hexdigest(),
        approval=approval,
        implementation_stub=implementation_stub,
    )


def _reconstructed_for_env(env):
    """The exact 15 reconstructed run keys the executor itself will derive
    for `env` -- used only to canned-stub `_run_batch`, never handed to
    `execute_holdout_supersession` (which has no such parameter)."""
    _, reconstructed = env.module.verify_and_reconstruct_holdout_supersession(
        manifest_sha256=_TEST_DATASET_MANIFEST_SHA256,
        validation_policy_sha256=_TEST_VALIDATION_POLICY_SHA256,
        worker_count=_TEST_WORKER_COUNT,
        current_engine_version=_TEST_TARGET_ENGINE_VERSION,
        expected_dataset_manifest_sha256=_TEST_DATASET_MANIFEST_SHA256,
        expected_original_seal_payload_sha256=env.seal_sha256,
        expected_sealed_engine_version=_TEST_SEALED_ENGINE_VERSION,
        expected_target_engine_version=_TEST_TARGET_ENGINE_VERSION,
        expected_validation_policy_sha256=_TEST_VALIDATION_POLICY_SHA256,
        expected_worker_count=_TEST_WORKER_COUNT,
        expected_run_key_digests=_expected_digests_for(env.seal_payload),
    )
    return reconstructed


def _execute(env, tmp_path: Path, **overrides):
    kwargs = dict(
        holdout_supersession_record_path=env.record_path,
        expected_rebind_artifact_sha256=env.artifact_sha256,
        manifest_sha256=_TEST_DATASET_MANIFEST_SHA256,
        validation_policy_sha256=_TEST_VALIDATION_POLICY_SHA256,
        worker_count=_TEST_WORKER_COUNT,
        current_engine_version=_TEST_TARGET_ENGINE_VERSION,
        build_request=lambda run_key: SimpleNamespace(run_key=run_key),
        runner=None,
        output_dir=tmp_path / "out",
    )
    kwargs.update(overrides)
    return execute_holdout_supersession(**kwargs)


# ---------------------------------------------------------------------------
# Codex Astra I-4: the Cowork rebind gate must precede *any* production
# final-holdout seal access -- read-only preflight included.
# ---------------------------------------------------------------------------


def _forbid_seal_reads(monkeypatch: pytest.MonkeyPatch, module, log: list[str]) -> None:
    """Arms a hard sentinel over the one function that actually opens the
    sealed final-holdout plan (`_supersession_seal_bytes`): any attempt to
    read it records itself and then fails the test outright.

    This is what makes "refuses *before* any production seal access" a
    proven property rather than an ordering read off the source: a refusal
    that happened to occur after a seal read would fail here even though
    the CLI still exited 1."""

    def _never(*_args, **_kwargs):
        log.append("seal-read")
        raise AssertionError(
            "the production final-holdout seal must not be read before rebind authority"
        )

    monkeypatch.setattr(module, "_supersession_seal_bytes", _never)


def _record_authority_order(monkeypatch: pytest.MonkeyPatch, module) -> list[str]:
    """Wraps -- never replaces -- the rebind gate and the seal read so their
    relative order is directly observable. Both wrappers delegate to the
    real implementation, so the authority chain still runs for real."""
    order: list[str] = []
    real_rebind = module.load_and_verify_holdout_supersession_rebind_artifact
    real_seal_bytes = module._supersession_seal_bytes

    def _rebind(*args, **kwargs):
        order.append("rebind")
        return real_rebind(*args, **kwargs)

    def _seal(*args, **kwargs):
        order.append("seal")
        return real_seal_bytes(*args, **kwargs)

    monkeypatch.setattr(module, "load_and_verify_holdout_supersession_rebind_artifact", _rebind)
    monkeypatch.setattr(module, "_supersession_seal_bytes", _seal)
    return order


def _preflight(env, **overrides):
    kwargs = dict(
        manifest_sha256=_TEST_DATASET_MANIFEST_SHA256,
        validation_policy_sha256=_TEST_VALIDATION_POLICY_SHA256,
        worker_count=_TEST_WORKER_COUNT,
        current_engine_version=_TEST_TARGET_ENGINE_VERSION,
        holdout_supersession_record_path=env.record_path,
        expected_rebind_artifact_sha256=env.artifact_sha256,
    )
    kwargs.update(overrides)
    return env.module._run_holdout_supersession_preflight(**kwargs)


def _authorize(env, **overrides):
    kwargs = dict(
        manifest_sha256=_TEST_DATASET_MANIFEST_SHA256,
        validation_policy_sha256=_TEST_VALIDATION_POLICY_SHA256,
        worker_count=_TEST_WORKER_COUNT,
        current_engine_version=_TEST_TARGET_ENGINE_VERSION,
        holdout_supersession_record_path=env.record_path,
        expected_rebind_artifact_sha256=env.artifact_sha256,
    )
    kwargs.update(overrides)
    return env.module.authorize_holdout_supersession_execution(**kwargs)


# (label, _prepare_execution_environment kwargs, expected-digest override, message fragment)
_REBIND_REFUSAL_CASES = (
    ("absent_artifact", {"write_rebind_artifact": False}, None, "no Cowork rebind artifact"),
    (
        "wrong_expected_digest",
        {},
        "0" * 64,
        "does not match the independently supplied expected artifact sha256",
    ),
    ("malformed_expected_digest", {}, "not-a-sha256", "malformed"),
    ("untracked_at_head", {"provenance": None}, None, "not tracked in this repository"),
    ("bytes_differ_from_head_blob", {"provenance": None}, None, "differ from its raw"),
    ("missing_keys", {"rebind_overrides": {"kind": _REMOVE}}, None, "extra or missing keys"),
    (
        "extra_keys",
        {"rebind_overrides": {"unexpected_field": True}},
        None,
        "extra or missing keys",
    ),
    (
        "wrong_schema_version",
        {"rebind_overrides": {"schema_version": 2}},
        None,
        "schema_version mismatch",
    ),
    ("wrong_kind", {"rebind_overrides": {"kind": "something_else"}}, None, "kind mismatch"),
    (
        "wrong_artifact_path_binding",
        {"rebind_overrides": {"rebind_artifact_path": "reports/phase9/elsewhere.json"}},
        None,
        "does not name the one fixed append-only",
    ),
    (
        "stale_runner_binding",
        {"rebind_overrides": {"runner_sha256": "9" * 64}},
        None,
        "this rebind is stale",
    ),
    (
        "wrong_governing_record_binding",
        {"rebind_overrides": {"governing_record_payload_sha256": "0" * 64}},
        None,
        "governing_record_payload_sha256 does not match",
    ),
    (
        "wrong_dual_authority_binding",
        {"rebind_overrides": {"mark_authorization_sha256": "0" * 64}},
        None,
        "does not match the exact bound scope",
    ),
    (
        "wrong_scope_worker_count",
        {"rebind_overrides": {"worker_count": _TEST_WORKER_COUNT + 1}},
        None,
        "does not match the exact bound scope",
    ),
    (
        "wrong_scope_target_engine",
        {"rebind_overrides": {"target_engine_version": "0" * 64}},
        None,
        "does not match the exact bound scope",
    ),
    (
        "wrong_run_key_digests",
        {"rebind_overrides": {"run_key_digests": sorted({f"{index:064x}" for index in range(15)})}},
        None,
        "do not exactly equal the bound approved run key",
    ),
    (
        "not_one_execution_pass",
        {"rebind_overrides": {"authorizes_one_execution_pass": False}},
        None,
        "authorizes_one_execution_pass",
    ),
    (
        "implementation_commit_is_its_own_containing_commit",
        {"rebind_overrides": {"implementation_commit": _TEST_HEAD_COMMIT}},
        None,
        "names the very commit that contains this",
    ),
    (
        "malformed_implementation_commit",
        {"rebind_overrides": {"implementation_commit": "abc"}},
        None,
        "is not a full",
    ),
    (
        "non_predecessor_implementation_commit",
        {"implementation_provenance": None},
        None,
        "not an ancestor of the verified HEAD",
    ),
    (
        "predecessor_runner_blob_differs",
        {"implementation_provenance": None},
        None,
        "is not byte-identical to this runner's current",
    ),
    (
        "predecessor_prepared_record_blob_differs",
        {"implementation_provenance": None},
        None,
        "authenticated prepared-record bytes",
    ),
)

_REBIND_REFUSAL_STUBS = {
    "untracked_at_head": {"provenance": lambda: _stub_provenance_factory(tracked=False)},
    "bytes_differ_from_head_blob": {
        "provenance": lambda: _stub_provenance_factory(identical=False)
    },
    "non_predecessor_implementation_commit": {
        "implementation_provenance": lambda: _stub_implementation_provenance_factory(
            is_ancestor=False
        )
    },
    "predecessor_runner_blob_differs": {
        "implementation_provenance": lambda: _stub_implementation_provenance_factory(
            runner_identical=False
        )
    },
    "predecessor_prepared_record_blob_differs": {
        "implementation_provenance": lambda: _stub_implementation_provenance_factory(
            prepared_record_identical=False
        )
    },
}


def _rebind_refusal_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, label: str, kwargs: dict):
    resolved = dict(kwargs)
    for name, factory in _REBIND_REFUSAL_STUBS.get(label, {}).items():
        resolved[name] = factory()
    return _prepare_execution_environment(tmp_path, monkeypatch, **resolved)


class TestRebindAuthorityPrecedesAnyProductionSealAccess:
    """Codex Astra I-4. The prepared authority record states plainly that
    because this runner's bytes differ from the bytes Cowork's approval
    bound, a fresh Cowork adjudication/rebind is required before ANY real
    preflight or execution. Reading and reconstructing from the sealed
    final-holdout window is itself a privileged act against a
    capital-safety-sealed artifact, so the rebind gate now runs first on
    both the read-only preflight path and the execution path.

    Everything below is synthetic: a synthetic seal under an isolated
    registry root, a synthetic rebind artifact beneath a redirected root,
    and stubbed git-provenance seams. The real production seal and the real
    Cowork rebind artifact are never read, written, or reconstructed here --
    the real rebind artifact deliberately does not exist at all."""

    @pytest.mark.parametrize(
        ("label", "env_kwargs", "digest_override", "match"),
        _REBIND_REFUSAL_CASES,
        ids=[case[0] for case in _REBIND_REFUSAL_CASES],
    )
    def test_invalid_rebind_refuses_preflight_before_any_seal_read(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        label: str,
        env_kwargs: dict,
        digest_override: str | None,
        match: str,
    ) -> None:
        env = _rebind_refusal_env(tmp_path, monkeypatch, label, env_kwargs)
        seal_reads: list[str] = []
        _forbid_seal_reads(monkeypatch, env.module, seal_reads)
        overrides = (
            {} if digest_override is None else {"expected_rebind_artifact_sha256": digest_override}
        )

        with pytest.raises(HoldoutSupersessionError, match=re.escape(match)):
            _preflight(env, **overrides)
        assert seal_reads == []

    @pytest.mark.parametrize(
        ("label", "env_kwargs", "digest_override", "match"),
        _REBIND_REFUSAL_CASES,
        ids=[case[0] for case in _REBIND_REFUSAL_CASES],
    )
    def test_invalid_rebind_refuses_execution_before_any_seal_read(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        label: str,
        env_kwargs: dict,
        digest_override: str | None,
        match: str,
    ) -> None:
        env = _rebind_refusal_env(tmp_path, monkeypatch, label, env_kwargs)
        seal_reads: list[str] = []
        _forbid_seal_reads(monkeypatch, env.module, seal_reads)
        overrides = (
            {} if digest_override is None else {"expected_rebind_artifact_sha256": digest_override}
        )

        with pytest.raises(HoldoutSupersessionError, match=re.escape(match)):
            _authorize(env, **overrides)
        assert seal_reads == []

    def test_corrupt_rebind_artifact_bytes_refuse_before_any_seal_read(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        raw = b"{not json at all"
        env.artifact_path.write_bytes(raw)
        seal_reads: list[str] = []
        _forbid_seal_reads(monkeypatch, env.module, seal_reads)

        with pytest.raises(HoldoutSupersessionError, match="corrupt Cowork rebind artifact"):
            _preflight(env, expected_rebind_artifact_sha256=hashlib.sha256(raw).hexdigest())
        assert seal_reads == []

    def test_stale_rebind_for_a_superseded_record_refuses_before_any_seal_read(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A rebind issued against an earlier prepared record: its bytes,
        digest, provenance and predecessor commit are all internally
        consistent, but the record it governs is not the one on disk."""
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        superseded_record = tmp_path / "superseded-authority-record.json"
        superseded_record.write_bytes(env.record_path.read_bytes()[:-1] + b" \n")
        seal_reads: list[str] = []
        _forbid_seal_reads(monkeypatch, env.module, seal_reads)

        with pytest.raises(HoldoutSupersessionError, match="freshly rebound"):
            _preflight(env, holdout_supersession_record_path=superseded_record)
        assert seal_reads == []

    def test_valid_rebind_then_permits_synthetic_reconstruction(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The positive half: a genuinely valid synthetic rebind lets the
        preflight reconstruct exactly the 15 approved synthetic run keys."""
        env = _prepare_execution_environment(tmp_path, monkeypatch)

        seal_payload, reconstructed, authority = _preflight(env)

        assert len(reconstructed) == 15
        assert seal_payload["engine_version"] == _TEST_SEALED_ENGINE_VERSION
        assert all(
            item.run_key.engine_version == _TEST_TARGET_ENGINE_VERSION for item in reconstructed
        )
        assert authority.payload_sha256 == env.namespace_digest
        assert authority.current_runner_sha256 == env.runner_sha256
        assert authority.head_commit == _TEST_HEAD_COMMIT
        assert authority.implementation_commit == _TEST_IMPLEMENTATION_COMMIT
        assert authority.rebind_approval["authorizes_one_execution_pass"] is True

    def test_preflight_runs_the_rebind_gate_strictly_before_the_seal_read(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        order = _record_authority_order(monkeypatch, env.module)

        _preflight(env)

        assert order == ["rebind", "seal"]

    def test_execution_authority_runs_the_rebind_gate_strictly_before_the_seal_read(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        order = _record_authority_order(monkeypatch, env.module)

        authority = _authorize(env)

        assert order == ["rebind", "seal"]
        assert len(authority.reconstructed) == 15
        assert authority.payload_sha256 == env.namespace_digest

    def test_the_standalone_rebind_gate_never_touches_the_seal_at_all(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """`authorize_holdout_supersession_rebind` is the whole gate and
        nothing more: it succeeds with the seal sentinel armed, proving it
        derives its authority entirely from committed repository bytes."""
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        seal_reads: list[str] = []
        _forbid_seal_reads(monkeypatch, env.module, seal_reads)

        authority = env.module.authorize_holdout_supersession_rebind(
            holdout_supersession_record_path=env.record_path,
            expected_rebind_artifact_sha256=env.artifact_sha256,
        )

        assert seal_reads == []
        assert authority.payload_sha256 == env.namespace_digest
        assert authority.authenticated_record_bytes == env.record_path.read_bytes()

    def test_the_seal_reader_takes_no_authority_arguments(self) -> None:
        """The one production seal read is reachable only downstream of the
        gate: it has no rebind/record/authority parameter a caller could use
        to satisfy authority itself."""
        import inspect

        import scripts.run_validation as m

        params = inspect.signature(m._reconstruct_authorized_holdout_supersession).parameters
        assert set(params) == {
            "manifest_sha256",
            "validation_policy_sha256",
            "worker_count",
            "current_engine_version",
        }

    def test_preflight_requires_a_rebind_digest_parameter(self) -> None:
        """The preflight entry point cannot be called without one."""
        import inspect

        import scripts.run_validation as m

        parameter = inspect.signature(m._run_holdout_supersession_preflight).parameters[
            "expected_rebind_artifact_sha256"
        ]
        assert parameter.default is inspect.Parameter.empty


class TestPreflightOnlyRemainsReadOnlyUnderRebindAuthority:
    """The I-4 reordering must not have turned the read-only path into a
    writing or runner-launching one."""

    def _cli_args(self, tmp_path: Path) -> list:
        return TestMainCLIPreflightBoundary()._cli_args(tmp_path)

    def _prepare(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        return TestMainCLIPreflightBoundary()._prepare_synthetic_environment(tmp_path, monkeypatch)

    def test_authorized_preflight_only_writes_nothing_and_launches_no_runner(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = self._prepare(tmp_path, monkeypatch)
        module = env.module

        def _fail_if_called(*_args, **_kwargs):
            raise AssertionError("preflight-only must never launch a validation runner")

        monkeypatch.setattr(module, "run_validation", _fail_if_called)
        monkeypatch.setattr(module, "_run_batch", _fail_if_called)
        monkeypatch.setattr(module, "execute_holdout_supersession", _fail_if_called)
        registry_root = module._HOLDOUT_SEAL_REGISTRY_ROOT
        before = sorted(registry_root.rglob("*"))
        artifact_root_before = sorted(env.artifact_root.rglob("*"))

        exit_code = module.main(
            [
                *self._cli_args(tmp_path),
                "--preflight-only",
                "--holdout-supersession-record",
                str(env.record_path),
                "--holdout-supersession-rebind-sha256",
                env.artifact_sha256,
            ]
        )

        assert exit_code == 0
        assert "preflight succeeded" in capsys.readouterr().out
        assert sorted(registry_root.rglob("*")) == before
        assert sorted(env.artifact_root.rglob("*")) == artifact_root_before

    def test_preflight_only_with_an_absent_rebind_artifact_refuses_before_any_seal_read(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = TestMainCLIPreflightBoundary()._prepare_synthetic_environment(
            tmp_path, monkeypatch, write_rebind_artifact=False
        )
        module = env.module
        seal_reads: list[str] = []
        _forbid_seal_reads(monkeypatch, module, seal_reads)
        registry_root = module._HOLDOUT_SEAL_REGISTRY_ROOT
        before = sorted(registry_root.rglob("*"))

        exit_code = module.main(
            [
                *self._cli_args(tmp_path),
                "--preflight-only",
                "--holdout-supersession-record",
                str(env.record_path),
                "--holdout-supersession-rebind-sha256",
                env.artifact_sha256,
            ]
        )

        assert exit_code == 1
        assert "no Cowork rebind artifact" in capsys.readouterr().err
        assert seal_reads == []
        assert sorted(registry_root.rglob("*")) == before

    def test_preflight_only_with_a_stale_rebind_refuses_before_any_seal_read(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        env = TestMainCLIPreflightBoundary()._prepare_synthetic_environment(
            tmp_path, monkeypatch, rebind_overrides={"runner_sha256": "9" * 64}
        )
        module = env.module
        seal_reads: list[str] = []
        _forbid_seal_reads(monkeypatch, module, seal_reads)

        exit_code = module.main(
            [
                *self._cli_args(tmp_path),
                "--preflight-only",
                "--holdout-supersession-record",
                str(env.record_path),
                "--holdout-supersession-rebind-sha256",
                env.artifact_sha256,
            ]
        )

        assert exit_code == 1
        assert "this rebind is stale" in capsys.readouterr().err
        assert seal_reads == []

    def test_authorized_cli_execution_still_hard_blocks_after_full_authority(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
    ) -> None:
        """The terminal fail-closed refusal is preserved: this pass neither
        wires nor runs real execution, so even a fully authorized rebind
        stops at the CLI's own guard, with nothing written."""
        env = self._prepare(tmp_path, monkeypatch)
        module = env.module

        def _fail_if_called(*_args, **_kwargs):
            raise AssertionError("real execution must never be launched here")

        monkeypatch.setattr(module, "execute_holdout_supersession", _fail_if_called)
        monkeypatch.setattr(module, "_run_batch", _fail_if_called)
        registry_root = module._HOLDOUT_SEAL_REGISTRY_ROOT
        before = sorted(registry_root.rglob("*"))

        exit_code = module.main(
            [
                *self._cli_args(tmp_path),
                "--holdout-supersession-record",
                str(env.record_path),
                "--holdout-supersession-rebind-sha256",
                env.artifact_sha256,
            ]
        )

        assert exit_code == 1
        assert "not yet implemented" in capsys.readouterr().err
        assert sorted(registry_root.rglob("*")) == before


class TestExecutionAuthorityArchitecture:
    """Finding 1: the callable execution boundary accepts paths only and
    reconstructs/authenticates its own scope and namespace; it never takes a
    caller-supplied seal payload, reconstructed set, or rebind mapping."""

    def test_no_caller_supplied_authority_parameters_exist(self) -> None:
        import inspect

        params = inspect.signature(execute_holdout_supersession).parameters
        for forbidden in (
            "seal_payload",
            "reconstructed",
            "rebind_approval",
            "payload_sha256",
            "governing_record",
        ):
            assert forbidden not in params
        assert "holdout_supersession_record_path" in params
        assert "expected_rebind_artifact_sha256" in params

    def test_namespace_is_derived_from_the_authenticated_prepared_record(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        _stub_successful_execution(monkeypatch, _reconstructed_for_env(env))
        results = _execute(env, tmp_path)
        assert len(results) == 15
        for result in results:
            completion_path = env.module._supersession_completion_path(
                env.namespace_digest, result.receipt.run_key.digest
            )
            assert completion_path.is_file()

    def test_tampered_prepared_record_refuses_before_any_write(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        tampered = json.loads(env.record_path.read_text(encoding="utf-8"))
        tampered["run_keys"][0]["candidate_hash"] = "f" * 64
        env.record_path.write_text(
            json.dumps(tampered, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        before = sorted(env.module._HOLDOUT_SEAL_REGISTRY_ROOT.rglob("*"))
        with pytest.raises(HoldoutSupersessionError):
            _execute(env, tmp_path)
        assert sorted(env.module._HOLDOUT_SEAL_REGISTRY_ROOT.rglob("*")) == before

    def test_sixteenth_sealed_run_key_refuses_at_the_execution_boundary(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path, monkeypatch, seal_overrides={"cost_multipliers": (1, 2, 3, 4)}
        )
        with pytest.raises(HoldoutSupersessionError, match="15"):
            _execute(env, tmp_path)


class TestRebindArtifactTrustRoot:
    """Finding 2: no mapping-only execution API -- the rebind must be a
    committed, repository-tracked artifact at a fixed path whose exact bytes
    hash to an independently supplied expected sha256."""

    def test_absent_artifact_refuses(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch, write_rebind_artifact=False)
        with pytest.raises(HoldoutSupersessionError, match="no Cowork rebind artifact"):
            _execute(env, tmp_path)

    def test_wrong_expected_artifact_sha256_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        with pytest.raises(HoldoutSupersessionError, match="artifact sha256"):
            _execute(env, tmp_path, expected_rebind_artifact_sha256="0" * 64)

    def test_untracked_artifact_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path, monkeypatch, provenance=_stub_provenance_factory(tracked=False)
        )
        with pytest.raises(HoldoutSupersessionError, match="tracked"):
            _execute(env, tmp_path)

    def test_artifact_not_identical_to_head_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path, monkeypatch, provenance=_stub_provenance_factory(identical=False)
        )
        with pytest.raises(HoldoutSupersessionError, match="HEAD"):
            _execute(env, tmp_path)

    def test_artifact_naming_its_own_containing_head_commit_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The impossible self-reference, at the real execution boundary."""
        env = _prepare_execution_environment(
            tmp_path,
            monkeypatch,
            rebind_overrides={"implementation_commit": _TEST_HEAD_COMMIT},
        )
        with pytest.raises(HoldoutSupersessionError, match="own containing commit"):
            _execute(env, tmp_path)

    def test_artifact_self_declared_path_mismatch_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path, monkeypatch, rebind_overrides={"rebind_artifact_path": "somewhere/else.json"}
        )
        with pytest.raises(HoldoutSupersessionError, match="rebind_artifact_path"):
            _execute(env, tmp_path)

    def test_production_default_verifier_is_the_git_provenance_check(self) -> None:
        import scripts.run_validation as m

        assert m._SUPERSESSION_TRUSTED_ARTIFACT_PROVENANCE is m._git_trusted_artifact_provenance
        assert (
            m._SUPERSESSION_IMPLEMENTATION_COMMIT_PROVENANCE
            is m._git_implementation_commit_provenance
        )
        assert (
            m._SUPERSESSION_REBIND_ARTIFACT_PATH
            == "reports/phase9/task8_option_e_cowork_rebind_approval.json"
        )
        assert m._SUPERSESSION_RUNNER_REPO_RELATIVE_PATH == "scripts/run_validation.py"
        assert (
            m._SUPERSESSION_PREPARED_RECORD_REPO_RELATIVE_PATH
            == "reports/phase9/task8_option_e_supersession_record.json"
        )
        assert m._SUPERSESSION_REBIND_ARTIFACT_ROOT == m._REPO_ROOT


class TestDualAuthorityByteVerification:
    """Finding 3: Mark's authorization and Cowork's original approval are
    bound by sha256 and their exact bytes are verified at the execution
    boundary -- never merely referenced by path."""

    def test_mark_authorization_sha256_is_bound_in_both_record_schemas(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        schema_a = build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256="b" * 64
        )
        assert (
            schema_a["dual_authority"]["mark_authorization"]["sha256"]
            == "4e45f94ad7a4cfc8542bb41110654667c71a01ee6bd70512e525759cb54e4fa1"
        )
        payload, _ = _build_synthetic_seal()
        seal_payload, reconstructed = _reconstruct(tmp_path, monkeypatch, payload)
        schema_b = build_holdout_supersession_record(
            seal_payload,
            reconstructed,
            approval_time_runner_sha256="a" * 64,
            post_implementation_runner_sha256="b" * 64,
        )
        assert (
            schema_b["dual_authority"]["mark_authorization"]["sha256"]
            == m._SUPERSESSION_MARK_AUTHORIZATION_SHA256
        )
        assert (
            schema_b["dual_authority"]["cowork_adjudication_approval"]["sha256"]
            == m._SUPERSESSION_COWORK_APPROVAL_SHA256
        )

    def test_execution_verifies_the_real_authorizing_bytes(self) -> None:
        import scripts.run_validation as m

        mark_sha256, cowork_sha256 = m._verify_supersession_dual_authority_bytes()
        assert mark_sha256 == "4e45f94ad7a4cfc8542bb41110654667c71a01ee6bd70512e525759cb54e4fa1"
        assert cowork_sha256 == "e37a3515dc8c1553ebf5d153b8fa96bfd593616a1c015c944d67ba27e757db9e"

    def test_mark_authorization_byte_mismatch_refuses_execution(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path,
            monkeypatch,
            dual_authority_overrides={"_SUPERSESSION_MARK_AUTHORIZATION_SHA256": "0" * 64},
        )
        with pytest.raises(HoldoutSupersessionError) as excinfo:
            _execute(env, tmp_path)
        message = str(excinfo.value)
        assert message.startswith(
            "mark_authorization: reports/phase9/task8_option_e_mark_authorization.json sha256"
        )
        assert "does not match the exact bound authorizing identity" in message

    def test_cowork_approval_byte_mismatch_refuses_execution(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path,
            monkeypatch,
            dual_authority_overrides={"_SUPERSESSION_COWORK_APPROVAL_SHA256": "0" * 64},
        )
        with pytest.raises(HoldoutSupersessionError) as excinfo:
            _execute(env, tmp_path)
        message = str(excinfo.value)
        assert message.startswith(
            "cowork_adjudication_approval: "
            "reports/phase9/task8_option_e_cowork_adjudication_approval.json sha256"
        )
        assert "does not match the exact bound authorizing identity" in message


# ---------------------------------------------------------------------------
# Fix round 5: the rebind artifact binds an already-existing *predecessor*
# implementation commit (never the impossible self-reference to its own
# containing commit), and the provenance check reads exact raw blob bytes
# through a fixed lexical path rather than `git diff` over a resolved one.
# ---------------------------------------------------------------------------


_STALE_FIXED_RECORD_BYTES = b'{"kind": "stale-but-perfectly-stable", "record_schema": "A"}\n'
"""A fixed on-disk prepared record that is *internally* beyond reproach --
committed, unmodified, and identical at the implementation commit, at the
captured HEAD, and on disk -- but is simply not the record the current
invocation authenticated."""


def _pin_fixed_repo_with_stable_blobs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, fixed_record_bytes: bytes
) -> dict[str, bytes]:
    """A synthetic repository root in which both fixed bound paths exist on
    disk and git reports byte-identical blobs for them at the implementation
    commit and at the captured HEAD -- so every git/disk term the predecessor
    check ever had agrees. Only the authenticated-record-bytes term can tell
    a stale record apart from the governing one."""
    import scripts.run_validation as m

    root = tmp_path / "fixed-repo"
    on_disk: dict[str, bytes] = {
        m._SUPERSESSION_RUNNER_REPO_RELATIVE_PATH: b"# the final runner bytes\n",
        m._SUPERSESSION_PREPARED_RECORD_REPO_RELATIVE_PATH: fixed_record_bytes,
    }
    for relative, raw in on_disk.items():
        path = root.joinpath(*relative.split("/"))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
    monkeypatch.setattr(m, "_SUPERSESSION_REBIND_ARTIFACT_ROOT", root)
    monkeypatch.setattr(
        m,
        "_supersession_git_run",
        lambda repo_root, *args, context: subprocess.CompletedProcess(
            args=["git", *args], returncode=0, stdout=b"", stderr=b""
        ),
    )
    monkeypatch.setattr(
        m,
        "_supersession_git_blob",
        lambda repo_root, commit, relative_posix, *, context: on_disk[relative_posix],
    )
    return on_disk


class TestPredecessorRecordBytesAreTheAuthenticatedOnes:
    """Final provenance remediation (record half): the predecessor check's
    prepared-record leg is bound to the *exact authenticated prepared-record
    bytes of the current invocation*, not merely to whatever stable bytes sit
    at the fixed repository path.

    Without that fourth term, a caller who points
    `--holdout-supersession-record` at a different -- even separately valid
    -- record still passes, because the three original terms (blob at the
    implementation commit, blob at the captured HEAD, fixed on-disk file) can
    all agree on a stale record that this pass never ran under."""

    def test_a_stale_but_stable_fixed_record_cannot_stand_in_for_the_governing_record(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        _pin_fixed_repo_with_stable_blobs(
            tmp_path, monkeypatch, fixed_record_bytes=_STALE_FIXED_RECORD_BYTES
        )
        provenance = m._git_implementation_commit_provenance(
            _TEST_IMPLEMENTATION_COMMIT,
            _TEST_HEAD_COMMIT,
            b'{"kind": "a different, separately valid authenticated record"}\n',
        )
        assert provenance.is_ancestor is True
        assert provenance.runner_blob_identical is True
        assert provenance.prepared_record_blob_identical is False

    def test_the_same_stable_fixed_record_passes_only_as_its_own_authenticated_bytes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        _pin_fixed_repo_with_stable_blobs(
            tmp_path, monkeypatch, fixed_record_bytes=_STALE_FIXED_RECORD_BYTES
        )
        provenance = m._git_implementation_commit_provenance(
            _TEST_IMPLEMENTATION_COMMIT, _TEST_HEAD_COMMIT, _STALE_FIXED_RECORD_BYTES
        )
        assert provenance.prepared_record_blob_identical is True

    def test_a_one_byte_difference_is_enough_to_refuse(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        _pin_fixed_repo_with_stable_blobs(
            tmp_path, monkeypatch, fixed_record_bytes=_STALE_FIXED_RECORD_BYTES
        )
        provenance = m._git_implementation_commit_provenance(
            _TEST_IMPLEMENTATION_COMMIT,
            _TEST_HEAD_COMMIT,
            _STALE_FIXED_RECORD_BYTES.replace(b"stable", b"stabl3"),
        )
        assert provenance.prepared_record_blob_identical is False

    @pytest.mark.parametrize("missing", [b"", None, "not bytes at all"])
    def test_absent_or_non_bytes_authenticated_record_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, missing: object
    ) -> None:
        import scripts.run_validation as m

        _pin_fixed_repo_with_stable_blobs(
            tmp_path, monkeypatch, fixed_record_bytes=_STALE_FIXED_RECORD_BYTES
        )
        with pytest.raises(HoldoutSupersessionError, match="authenticated prepared-record bytes"):
            m._git_implementation_commit_provenance(
                _TEST_IMPLEMENTATION_COMMIT, _TEST_HEAD_COMMIT, missing
            )

    def test_the_execution_boundary_threads_the_authenticated_record_bytes_through(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """End to end: the bytes the verifier is handed are byte-for-byte the
        record file preflight actually authenticated for this pass."""
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        _stub_successful_execution(monkeypatch, _reconstructed_for_env(env))
        _execute(env, tmp_path)
        assert env.implementation_stub.record_bytes_seen == [env.record_path.read_bytes()]

    def test_the_seam_signature_requires_the_authenticated_record_bytes(self) -> None:
        import inspect

        import scripts.run_validation as m

        parameters = list(inspect.signature(m._git_implementation_commit_provenance).parameters)
        assert parameters == ["implementation_commit", "head_commit", "prepared_record_bytes"]


class TestPredecessorImplementationCommitBinding:
    """Blocker 1: the artifact must be committed *in* the captured HEAD, so
    requiring it to also name that HEAD was an impossible self-reference.
    It now names the already-existing implementation commit that already
    contains the final runner and the final prepared record, and the
    execution boundary independently proves ancestry and blob identity."""

    def test_the_verifier_receives_the_artifact_commit_and_the_captured_head(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        _stub_successful_execution(monkeypatch, _reconstructed_for_env(env))
        _execute(env, tmp_path)
        assert env.implementation_stub.calls == [(_TEST_IMPLEMENTATION_COMMIT, _TEST_HEAD_COMMIT)]

    def test_non_ancestor_implementation_commit_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path,
            monkeypatch,
            implementation_provenance=_stub_implementation_provenance_factory(is_ancestor=False),
        )
        with pytest.raises(HoldoutSupersessionError, match="ancestor"):
            _execute(env, tmp_path)

    def test_runner_blob_mismatch_at_the_implementation_commit_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path,
            monkeypatch,
            implementation_provenance=_stub_implementation_provenance_factory(
                runner_identical=False
            ),
        )
        with pytest.raises(HoldoutSupersessionError, match="scripts/run_validation.py"):
            _execute(env, tmp_path)

    def test_prepared_record_blob_mismatch_at_the_implementation_commit_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path,
            monkeypatch,
            implementation_provenance=_stub_implementation_provenance_factory(
                prepared_record_identical=False
            ),
        )
        with pytest.raises(
            HoldoutSupersessionError, match="task8_option_e_supersession_record.json"
        ):
            _execute(env, tmp_path)

    def test_non_provenance_return_value_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(
            tmp_path,
            monkeypatch,
            implementation_provenance=(
                lambda implementation_commit, head_commit, prepared_record_bytes: True
            ),
        )
        with pytest.raises(HoldoutSupersessionError, match="non-provenance value"):
            _execute(env, tmp_path)

    def test_completion_evidence_records_both_commits_distinctly(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch)
        _stub_successful_execution(monkeypatch, _reconstructed_for_env(env))
        for result in _execute(env, tmp_path):
            authority = result.completion_payload["supersession_authority"]
            assert authority["rebind_head_commit"] == _TEST_HEAD_COMMIT
            assert authority["rebind_implementation_commit"] == _TEST_IMPLEMENTATION_COMMIT
            assert authority["rebind_head_commit"] != authority["rebind_implementation_commit"]

    def test_the_prepared_record_never_asserts_its_own_containing_commit(self) -> None:
        """The record schema itself must stay free of any field that would
        reintroduce the self-reference."""
        record_core = build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256="b" * 64
        )
        rendered = render_pre_preflight_supersession_authority_record(record_core).decode("utf-8")
        assert "head_commit" not in json.dumps(record_core)
        assert "never asserts the digest of the commit that contains it" in rendered
        assert record_core["rebind_requirement"]["predecessor_implementation_commit_required"] is (
            True
        )
        assert record_core["rebind_requirement"][
            "predecessor_implementation_commit_bound_paths"
        ] == [
            "scripts/run_validation.py",
            "reports/phase9/task8_option_e_supersession_record.json",
        ]


class TestFixedLexicalPathResolution:
    """Blocker 2 (path half): a fixed lexical repository-relative join that
    never resolves, and refuses any symlink or Windows reparse-point
    component."""

    def test_plain_relative_path_joins_without_resolving(self, tmp_path: Path) -> None:
        target = tmp_path / "reports" / "phase9" / "artifact.json"
        target.parent.mkdir(parents=True)
        target.write_bytes(b"{}\n")
        assert _supersession_fixed_repo_path(tmp_path, "reports/phase9/artifact.json") == target

    def test_absent_path_is_not_an_error_here(self, tmp_path: Path) -> None:
        """Absence is the caller's own refusal, not this helper's."""
        assert _supersession_fixed_repo_path(tmp_path, "reports/nope.json") == (
            tmp_path / "reports" / "nope.json"
        )

    @pytest.mark.parametrize(
        "relative",
        [
            "",
            "/reports/artifact.json",
            "reports/../artifact.json",
            "reports/./artifact.json",
            "reports//artifact.json",
            "reports\\phase9\\artifact.json",
            "..",
            "C:/reports/artifact.json",
        ],
    )
    def test_non_lexical_relative_paths_refuse(self, tmp_path: Path, relative: str) -> None:
        with pytest.raises(HoldoutSupersessionError, match="fixed lexical"):
            _supersession_fixed_repo_path(tmp_path, relative)

    def _symlink(self, link: Path, target: Path, *, directory: bool) -> None:
        _plant_redirection(link, target, directory=directory)

    def test_symlinked_directory_component_refuses(self, tmp_path: Path) -> None:
        elsewhere = tmp_path / "elsewhere"
        (elsewhere / "phase9").mkdir(parents=True)
        (elsewhere / "phase9" / "artifact.json").write_bytes(b"{}\n")
        root = tmp_path / "root"
        root.mkdir()
        self._symlink(root / "reports", elsewhere, directory=True)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            _supersession_fixed_repo_path(root, "reports/phase9/artifact.json")

    def test_symlinked_leaf_component_refuses(self, tmp_path: Path) -> None:
        elsewhere = tmp_path / "elsewhere.json"
        elsewhere.write_bytes(b"{}\n")
        root = tmp_path / "root"
        (root / "reports").mkdir(parents=True)
        self._symlink(root / "reports" / "artifact.json", elsewhere, directory=False)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            _supersession_fixed_repo_path(root, "reports/artifact.json")

    def test_windows_junction_component_refuses(self, tmp_path: Path) -> None:
        if os.name != "nt":  # pragma: no cover - platform dependent
            pytest.skip("reparse points are a Windows concept")
        elsewhere = tmp_path / "elsewhere"
        (elsewhere / "phase9").mkdir(parents=True)
        (elsewhere / "phase9" / "artifact.json").write_bytes(b"{}\n")
        root = tmp_path / "root"
        root.mkdir()
        completed = subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(root / "reports"), str(elsewhere)],
            capture_output=True,
            check=False,
        )
        if completed.returncode != 0:  # pragma: no cover - platform dependent
            pytest.skip("junction creation unavailable in this environment")
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            _supersession_fixed_repo_path(root, "reports/phase9/artifact.json")

    def test_execution_boundary_refuses_a_redirected_artifact_path(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = _prepare_execution_environment(tmp_path, monkeypatch, write_rebind_artifact=False)
        elsewhere = tmp_path / "planted"
        elsewhere.mkdir(parents=True)
        (elsewhere / "task8_option_e_cowork_rebind_approval.json").write_bytes(env.artifact_bytes)
        (env.artifact_root / "reports").mkdir(parents=True)
        self._symlink(env.artifact_root / "reports" / "phase9", elsewhere, directory=True)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            _execute(env, tmp_path)


def _tracked_unmodified_relative_path() -> str:
    """One repository path that is tracked at HEAD, unmodified in the
    working tree, and contains LF bytes but no CRLF -- discovered from the
    repository rather than hardcoded, so this test cannot rot as the
    branch's own dirty set changes."""

    def _git(*args: str) -> bytes:
        completed = subprocess.run(
            ["git", "-C", str(_REPO_ROOT), *args], capture_output=True, check=False
        )
        if completed.returncode != 0:  # pragma: no cover - environment dependent
            pytest.skip("read-only git plumbing is unavailable in this environment")
        return completed.stdout

    modified = {entry for entry in _git("ls-files", "-mz").split(b"\x00") if entry}
    for entry in _git("ls-files", "-z").split(b"\x00"):
        if not entry or entry in modified:
            continue
        relative = entry.decode("utf-8")
        path = _REPO_ROOT / relative
        try:
            raw = path.read_bytes()
        except OSError:  # pragma: no cover - environment dependent
            continue
        if 0 < len(raw) < 200_000 and b"\n" in raw and b"\r\n" not in raw:
            return relative
    pytest.skip("no tracked, unmodified, LF-only file available in this worktree")


class TestRawHeadBlobByteProvenance:
    """Blocker 2 (bytes half): HEAD is captured once, the blob mode must be
    a regular file, and the comparison is byte-for-byte against the raw
    `git cat-file blob` bytes -- never `git diff`, never a resolved path,
    never an eol/clean filter or index flag."""

    def test_tracked_and_byte_identical_working_tree_file(self) -> None:
        relative = _tracked_unmodified_relative_path()
        provenance = _git_trusted_artifact_provenance(
            relative, (_REPO_ROOT / relative).read_bytes()
        )
        assert provenance.tracked_at_head is True
        assert provenance.identical_to_head is True
        assert len(provenance.head_commit) == 40

    def test_raw_bytes_differ_even_when_normalized_content_would_match(self) -> None:
        """The exact defect `git diff --quiet` hides: a CRLF-for-LF rewrite
        is content-identical after eol normalization but is not the same
        bytes, and a hash-bound identity is about bytes."""
        relative = _tracked_unmodified_relative_path()
        raw = (_REPO_ROOT / relative).read_bytes()
        crlf = raw.replace(b"\n", b"\r\n")
        assert crlf != raw
        provenance = _git_trusted_artifact_provenance(relative, crlf)
        assert provenance.tracked_at_head is True
        assert provenance.identical_to_head is False

    def test_modified_tracked_file_is_tracked_but_not_identical(self) -> None:
        provenance = _git_trusted_artifact_provenance(
            "scripts/run_validation.py", b"deliberately not this file's HEAD blob"
        )
        assert provenance.tracked_at_head is True
        assert provenance.identical_to_head is False

    def test_untracked_path_is_reported_untracked(self) -> None:
        provenance = _git_trusted_artifact_provenance(
            "reports/phase9/never_tracked_probe_path.json", b"{}"
        )
        assert provenance.tracked_at_head is False
        assert provenance.identical_to_head is False
        assert len(provenance.head_commit) == 40

    def test_provenance_never_uses_git_diff_or_path_resolution(self) -> None:
        import inspect

        import scripts.run_validation as m

        source = "".join(
            inspect.getsource(function)
            for function in (
                m._git_trusted_artifact_provenance,
                m._git_implementation_commit_provenance,
                m._supersession_git_tree_entry,
                m._supersession_git_blob,
                m._supersession_fixed_repo_path,
            )
        )
        for forbidden in ('"diff"', ".resolve()", "--cached", "--index", "textconv"):
            assert forbidden not in source


def _stub_ls_tree_output(record: bytes):
    def _stub(repo_root, *args, context):
        assert args[0] == "ls-tree"
        return record

    return _stub


class TestGitTreeEntryModeEnforcement:
    """Only a regular-file blob is ever read: a 120000 symlink entry, a
    160000 gitlink, and a subtree all refuse."""

    def _entry(self, monkeypatch: pytest.MonkeyPatch, record: bytes):
        import scripts.run_validation as m

        monkeypatch.setattr(m, "_supersession_git", _stub_ls_tree_output(record))
        return _supersession_git_tree_entry(
            _REPO_ROOT, "a" * 40, "reports/phase9/x.json", context="probe"
        )

    def test_regular_blob_returns_its_object_id(self, monkeypatch: pytest.MonkeyPatch) -> None:
        oid = "c" * 40
        record = b"100644 blob " + oid.encode() + b"\treports/phase9/x.json\x00"
        assert self._entry(monkeypatch, record) == oid

    def test_executable_blob_is_still_a_regular_file(self, monkeypatch: pytest.MonkeyPatch) -> None:
        oid = "d" * 40
        record = b"100755 blob " + oid.encode() + b"\treports/phase9/x.json\x00"
        assert self._entry(monkeypatch, record) == oid

    def test_untracked_path_returns_none(self, monkeypatch: pytest.MonkeyPatch) -> None:
        assert self._entry(monkeypatch, b"") is None

    @pytest.mark.parametrize(
        "record",
        [
            b"120000 blob " + b"c" * 40 + b"\treports/phase9/x.json\x00",
            b"160000 commit " + b"c" * 40 + b"\treports/phase9/x.json\x00",
            b"040000 tree " + b"c" * 40 + b"\treports/phase9\x00",
        ],
    )
    def test_non_regular_modes_refuse(self, monkeypatch: pytest.MonkeyPatch, record: bytes) -> None:
        with pytest.raises(HoldoutSupersessionError, match="regular file blob"):
            self._entry(monkeypatch, record)

    def test_multiple_records_refuse(self, monkeypatch: pytest.MonkeyPatch) -> None:
        record = (
            b"100644 blob " + b"c" * 40 + b"\treports/phase9/x.json\x00"
            b"100644 blob " + b"d" * 40 + b"\treports/phase9/y.json\x00"
        )
        with pytest.raises(HoldoutSupersessionError, match="single tracked entry"):
            self._entry(monkeypatch, record)

    def test_malformed_record_refuses(self, monkeypatch: pytest.MonkeyPatch) -> None:
        with pytest.raises(HoldoutSupersessionError, match="malformed"):
            self._entry(monkeypatch, b"100644 blob\treports/phase9/x.json\x00")


class TestGitFailureIsWrappedFailClosed:
    """Every git failure mode -- timeout, OS error, nonzero exit -- leaves
    the module through `HoldoutSupersessionError`, never as a bare
    subprocess exception the CLI's own clean-refusal contract would miss."""

    def _patch_run(self, monkeypatch: pytest.MonkeyPatch, behaviour) -> None:
        import scripts.run_validation as m

        monkeypatch.setattr(m.subprocess, "run", behaviour)

    def test_timeout_is_wrapped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def _raise(*args, **kwargs):
            raise subprocess.TimeoutExpired(cmd=["git"], timeout=60)

        self._patch_run(monkeypatch, _raise)
        with pytest.raises(HoldoutSupersessionError, match="timed out"):
            _git_trusted_artifact_provenance("scripts/run_validation.py", b"x")

    def test_os_error_is_wrapped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def _raise(*args, **kwargs):
            raise OSError("git is not installed")

        self._patch_run(monkeypatch, _raise)
        with pytest.raises(HoldoutSupersessionError, match="could not run git"):
            _git_trusted_artifact_provenance("scripts/run_validation.py", b"x")

    def test_nonzero_exit_is_wrapped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def _fail(*args, **kwargs):
            return subprocess.CompletedProcess(args=["git"], returncode=128, stdout=b"", stderr=b"")

        self._patch_run(monkeypatch, _fail)
        with pytest.raises(HoldoutSupersessionError, match="exited 128"):
            _git_trusted_artifact_provenance("scripts/run_validation.py", b"x")

    def test_malformed_head_commit_is_wrapped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def _short(*args, **kwargs):
            return subprocess.CompletedProcess(
                args=["git"], returncode=0, stdout=b"abc123\n", stderr=b""
            )

        self._patch_run(monkeypatch, _short)
        with pytest.raises(HoldoutSupersessionError, match="40-hex commit"):
            _git_trusted_artifact_provenance("scripts/run_validation.py", b"x")

    def test_timeout_during_implementation_commit_check_is_wrapped(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        def _raise(*args, **kwargs):
            raise subprocess.TimeoutExpired(cmd=["git"], timeout=60)

        self._patch_run(monkeypatch, _raise)
        with pytest.raises(HoldoutSupersessionError, match="timed out"):
            m._git_implementation_commit_provenance("a" * 40, "b" * 40, b"{}\n")


_HOSTILE_GIT_ENVIRONMENT: dict[str, str] = {
    "GIT_DIR": "/tmp/attacker/repo.git",
    "GIT_COMMON_DIR": "/tmp/attacker/common.git",
    "GIT_WORK_TREE": "/tmp/attacker/worktree",
    "GIT_OBJECT_DIRECTORY": "/tmp/attacker/objects",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES": "/tmp/attacker/alt-objects",
    "GIT_INDEX_FILE": "/tmp/attacker/index",
    "GIT_NAMESPACE": "attacker",
    "GIT_REPLACE_REF_BASE": "refs/attacker-replace",
    "GIT_CONFIG": "/tmp/attacker/gitconfig",
    "GIT_CONFIG_GLOBAL": "/tmp/attacker/gitconfig",
    "GIT_CONFIG_SYSTEM": "/tmp/attacker/gitconfig",
    "GIT_CONFIG_COUNT": "1",
    "GIT_CONFIG_KEY_0": "core.alternateRefsCommand",
    "GIT_CONFIG_VALUE_0": "attacker-command",
    "GIT_CEILING_DIRECTORIES": "/tmp/attacker",
    "GIT_ATTR_NOSYSTEM": "0",
    "GITHUB_TOKEN": "not-a-real-token",
}
"""Every ambient way a hostile environment can repoint git at another
repository, another object store, another index, another ref namespace, or
another configuration file. None of these may reach a supersession git
subprocess."""


def _capture_git_invocations(monkeypatch: pytest.MonkeyPatch, responder=None) -> list[dict]:
    """Captures every `subprocess.run` a supersession git call makes --
    command list, env, and cwd -- without launching anything."""
    import scripts.run_validation as m

    calls: list[dict] = []

    def _capture(cmd, **kwargs):
        cmd = list(cmd)
        calls.append({"cmd": cmd, "env": kwargs.get("env"), "cwd": kwargs.get("cwd")})
        stdout = responder(cmd) if responder is not None else b""
        return subprocess.CompletedProcess(args=cmd, returncode=0, stdout=stdout, stderr=b"")

    monkeypatch.setattr(m.subprocess, "run", _capture)
    return calls


def _apply_hostile_git_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in _HOSTILE_GIT_ENVIRONMENT.items():
        monkeypatch.setenv(name, value)


def _worktree_git_dir() -> Path:
    """This worktree's own pinned git metadata directory, derived here
    independently of the implementation under test."""
    dot_git = _REPO_ROOT / ".git"
    if dot_git.is_dir():
        return dot_git
    pointer = dot_git.read_text(encoding="utf-8").strip()
    assert pointer.startswith("gitdir: ")
    return Path(os.path.normpath(str(_REPO_ROOT / Path(pointer[len("gitdir: ") :].strip()))))


class TestSupersessionGitEnvironmentHermeticity:
    """Final provenance remediation (environment half): a supersession git
    subprocess inherits an explicit allowlist and nothing else, so no
    ambient `GIT_*` setting can repoint the repository, add an object store,
    substitute an index, swap a ref namespace, or inject configuration
    behind a hash-bound identity check."""

    def test_no_ambient_git_variable_reaches_the_subprocess(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        _apply_hostile_git_environment(monkeypatch)
        calls = _capture_git_invocations(monkeypatch)
        m._supersession_git_run(_REPO_ROOT, "rev-parse", "HEAD", context="probe")
        env = calls[0]["env"]
        assert isinstance(env, dict)
        git_names = {name for name in env if name.upper().startswith("GIT")}
        assert git_names == set(m._SUPERSESSION_GIT_HERMETIC_ENV)
        assert set(env) - git_names <= set(m._SUPERSESSION_GIT_ENV_ALLOWLIST)
        for name, hostile in _HOSTILE_GIT_ENVIRONMENT.items():
            assert env.get(name) != hostile

    def test_the_environment_is_built_from_the_allowlist_not_from_os_environ(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        monkeypatch.setenv("TOTALLY_UNRELATED_AMBIENT_NAME", "leaked")
        _apply_hostile_git_environment(monkeypatch)
        env = m._supersession_git_env()
        assert "TOTALLY_UNRELATED_AMBIENT_NAME" not in env
        assert "PATH" in env
        assert env["PATH"] == os.environ["PATH"]

    def test_a_git_name_added_to_the_allowlist_is_still_filtered_out(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Belt and braces: even a future edit that mistakenly allowlists a
        git name cannot reintroduce *ambient* git influence -- the only
        `GIT_*` values that survive are the constructed hermetic ones."""
        import scripts.run_validation as m

        _apply_hostile_git_environment(monkeypatch)
        monkeypatch.setattr(
            m,
            "_SUPERSESSION_GIT_ENV_ALLOWLIST",
            ("PATH", "GIT_DIR", "GIT_OBJECT_DIRECTORY", "GIT_CONFIG_GLOBAL"),
        )
        env = m._supersession_git_env()
        assert env == {"PATH": os.environ["PATH"], **m._SUPERSESSION_GIT_HERMETIC_ENV}

    def test_the_allowlist_itself_names_nothing_git_related(self) -> None:
        import scripts.run_validation as m

        for name in m._SUPERSESSION_GIT_ENV_ALLOWLIST:
            assert not name.upper().startswith("GIT")
        for name in ("HOME", "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "XDG_CONFIG_HOME"):
            assert name not in m._SUPERSESSION_GIT_ENV_ALLOWLIST

    def test_command_arguments_are_pinned_and_never_ambient(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        _apply_hostile_git_environment(monkeypatch)
        calls = _capture_git_invocations(monkeypatch)
        m._supersession_git_run(
            _REPO_ROOT, "ls-tree", "-z", "--full-tree", "a" * 40, context="probe"
        )
        assert calls[0]["cmd"] == [
            "git",
            "--git-dir",
            str(_worktree_git_dir()),
            "--work-tree",
            str(_REPO_ROOT),
            *m._SUPERSESSION_GIT_GLOBAL_ARGS,
            "ls-tree",
            "-z",
            "--full-tree",
            "a" * 40,
        ]
        assert calls[0]["cwd"] == str(_REPO_ROOT)
        assert "-C" not in calls[0]["cmd"]

    def test_every_invocation_of_a_full_provenance_check_pins_and_disables_replacement(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        _apply_hostile_git_environment(monkeypatch)
        blob = b"whatever bytes\n"
        framed = b"blob " + str(len(blob)).encode("ascii") + b"\x00" + blob
        oid = hashlib.sha1(framed).hexdigest().encode("ascii")  # noqa: S324
        prefix_length = 5 + len(m._SUPERSESSION_GIT_GLOBAL_ARGS)

        def _responder(cmd: list[str]) -> bytes:
            subcommand = cmd[prefix_length]
            if subcommand == "rev-parse":
                return _TEST_HEAD_COMMIT.encode() + b"\n"
            if subcommand == "ls-tree":
                return b"100644 blob " + oid + b"\tscripts/run_validation.py\x00"
            if subcommand == "cat-file":
                return blob
            raise AssertionError(f"unexpected git subcommand {subcommand!r}")

        calls = _capture_git_invocations(monkeypatch, responder=_responder)
        provenance = m._git_trusted_artifact_provenance("scripts/run_validation.py", blob)
        assert provenance.identical_to_head is True
        assert len(calls) == 3
        for call in calls:
            assert call["cmd"][:prefix_length] == [
                "git",
                "--git-dir",
                str(_worktree_git_dir()),
                "--work-tree",
                str(_REPO_ROOT),
                *m._SUPERSESSION_GIT_GLOBAL_ARGS,
            ]
            git_names = {name for name in call["env"] if name.upper().startswith("GIT")}
            assert git_names == set(m._SUPERSESSION_GIT_HERMETIC_ENV)

    def test_hostile_environment_cannot_change_the_pinned_git_dir(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        pinned = m._supersession_fixed_git_dir(_REPO_ROOT)
        _apply_hostile_git_environment(monkeypatch)
        assert m._supersession_fixed_git_dir(_REPO_ROOT) == pinned == _worktree_git_dir()


def _plant_redirection(link: Path, target: Path, *, directory: bool) -> None:
    """Plants one redirecting path component, however this platform will let
    us. Windows refuses unprivileged symlinks but allows directory junctions
    -- a different reparse point that redirects identically, so every refusal
    must cover both."""
    try:
        link.symlink_to(target, target_is_directory=directory)
        return
    except (OSError, NotImplementedError) as exc:  # pragma: no cover - platform dependent
        if not (directory and os.name == "nt"):
            pytest.skip(f"symlink creation unavailable in this environment: {exc}")
    completed = subprocess.run(  # pragma: no cover - platform dependent
        ["cmd", "/c", "mklink", "/J", str(link), str(target)],
        capture_output=True,
        check=False,
    )
    if completed.returncode != 0:  # pragma: no cover - platform dependent
        pytest.skip("neither a symlink nor a junction can be created in this environment")


def _remove_tree(path: Path) -> None:
    """Deletes one existing metadata/object path (file or whole directory)
    so a test can plant a redirection in its place."""
    if not path.exists():
        return
    if path.is_dir():
        for child in sorted(path.rglob("*"), key=lambda entry: -len(entry.parts)):
            child.rmdir() if child.is_dir() else child.unlink()
        path.rmdir()
        return
    path.unlink()


def _make_common_git_dir(project: Path) -> Path:
    """One valid *common* metadata directory for `project`."""
    common = project / ".git"
    (common / "objects").mkdir(parents=True, exist_ok=True)
    (common / "worktrees").mkdir(parents=True, exist_ok=True)
    (common / "HEAD").write_bytes(b"ref: refs/heads/main\n")
    return common


def _make_linked_worktree(
    project: Path,
    name: str = "wt",
    *,
    common: Path | None = None,
    head: bool = True,
    write_commondir: bool = True,
    commondir: str | None = None,
    write_reciprocal: bool = True,
    reciprocal: str | None = None,
    pointer: str | None = None,
) -> tuple[Path, Path]:
    """Builds one linked worktree that is *valid by default* -- every
    keyword exists so a single test can spoil exactly one leg of the
    agreement and nothing else. Returns `(repo_root, git_dir)`."""
    if common is None:
        common = _make_common_git_dir(project)
    root = project / ".worktrees" / name
    root.mkdir(parents=True, exist_ok=True)
    git_dir = common / "worktrees" / name
    git_dir.mkdir(parents=True, exist_ok=True)
    if head:
        (git_dir / "HEAD").write_bytes(b"ref: refs/heads/main\n")
    if write_commondir:
        named_common = "../.." if commondir is None else commondir
        (git_dir / "commondir").write_bytes(f"{named_common}\n".encode())
    if write_reciprocal:
        named_worktree = str(root / ".git") if reciprocal is None else reciprocal
        (git_dir / "gitdir").write_bytes(f"{named_worktree}\n".encode())
    named_target = str(git_dir) if pointer is None else pointer
    (root / ".git").write_bytes(f"gitdir: {named_target}\n".encode())
    return root, git_dir


def _populate_object_store(objects: Path) -> Path:
    """One ordinary, fully shaped git object store: a loose-object fanout
    directory, a pack directory with an index/pack/multi-pack-index, and an
    `info` directory with a packs list and a commit-graph chain -- every kind
    of nested path git may consume when answering a provenance question."""
    (objects / "ab").mkdir(parents=True, exist_ok=True)
    (objects / "ab" / ("c" * 38)).write_bytes(b"loose-object\n")
    (objects / "pack").mkdir(parents=True, exist_ok=True)
    (objects / "pack" / "pack-1.pack").write_bytes(b"PACK\n")
    (objects / "pack" / "pack-1.idx").write_bytes(b"IDX\n")
    (objects / "pack" / "multi-pack-index").write_bytes(b"MIDX\n")
    (objects / "info").mkdir(parents=True, exist_ok=True)
    (objects / "info" / "packs").write_bytes(b"P pack-1.pack\n")
    (objects / "info" / "commit-graphs").mkdir(parents=True, exist_ok=True)
    (objects / "info" / "commit-graphs" / "graph-1.graph").write_bytes(b"CGPH\n")
    return objects


def _make_plain_checkout(root: Path) -> Path:
    """One valid *plain* checkout `.git` directory: its own real object
    store, no `commondir`, and the ordinary metadata children git reads."""
    git_dir = root / ".git"
    git_dir.mkdir(parents=True, exist_ok=True)
    (git_dir / "HEAD").write_bytes(b"ref: refs/heads/main\n")
    (git_dir / "config").write_bytes(b"[core]\n\trepositoryformatversion = 0\n")
    (git_dir / "packed-refs").write_bytes(b"# pack-refs with: peeled fully-peeled sorted \n")
    (git_dir / "index").write_bytes(b"DIRC\n")
    (git_dir / "refs" / "heads").mkdir(parents=True, exist_ok=True)
    (git_dir / "refs" / "heads" / "main").write_bytes(b"a" * 40 + b"\n")
    (git_dir / "info").mkdir(parents=True, exist_ok=True)
    (git_dir / "info" / "exclude").write_bytes(b"# exclude\n")
    _populate_object_store(git_dir / "objects")
    return git_dir


class TestFixedGitDirPinning:
    """Final provenance remediation (repository half): the git metadata that
    answers a hash-bound provenance check is confined to *this exact
    repository*. A normal checkout is pinned to its own real `.git`
    directory; a linked worktree -- which this Phase 9 worktree is -- lives
    at `<project>/.worktrees/<name>`, so its common metadata root is derived
    lexically as `<project>/.git` and its pointer target must be exactly one
    direct child of `<project>/.git/worktrees/`, whose `commondir` names that
    same `<project>/.git` and whose reciprocal `gitdir` file names this
    worktree's own fixed lexical `.git` file. Never git's parent-directory
    discovery, never the environment, never a merely structurally-valid
    foreign `.git` store, and never a chain carrying a symlink or Windows
    reparse point at any component."""

    def test_this_worktree_pins_its_own_real_metadata_directory(self) -> None:
        import scripts.run_validation as m

        pinned = m._supersession_fixed_git_dir(_REPO_ROOT)
        assert pinned == _worktree_git_dir()
        assert (pinned / "HEAD").is_file()

    def test_a_plain_git_directory_is_used_directly(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = root / ".git"
        (git_dir / "objects").mkdir(parents=True)
        (git_dir / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        assert m._supersession_fixed_git_dir(root) == git_dir

    def test_a_plain_git_directory_without_an_object_store_refuses(self, tmp_path: Path) -> None:
        """A normal checkout's own `.git` directory *is* the common metadata
        directory, so it must carry a real object store -- not a `commondir`
        naming somewhere this runner never confined."""
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = root / ".git"
        git_dir.mkdir(parents=True)
        (git_dir / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        (git_dir / "commondir").write_bytes(b"../../elsewhere/.git\n")
        with pytest.raises(HoldoutSupersessionError, match="objects directory"):
            m._supersession_fixed_git_dir(root)

    def test_an_absolute_pointer_file_is_followed_lexically(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        root, git_dir = _make_linked_worktree(tmp_path / "project")
        assert m._supersession_fixed_git_dir(root) == git_dir

    def test_a_relative_pointer_is_joined_onto_the_repo_root_and_normalised(
        self, tmp_path: Path
    ) -> None:
        import scripts.run_validation as m

        root, git_dir = _make_linked_worktree(
            tmp_path / "project", pointer="../../.git/worktrees/wt"
        )
        assert m._supersession_fixed_git_dir(root) == git_dir

    def test_a_valid_linked_worktree_requires_a_three_way_agreement(self, tmp_path: Path) -> None:
        """The accepted case is exactly the one where the `.git` pointer, the
        target's `commondir`, and the target's reciprocal `gitdir` all name
        each other inside this one project."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        root, git_dir = _make_linked_worktree(project)
        assert m._supersession_fixed_git_dir(root) == git_dir
        assert git_dir.parent == project / ".git" / "worktrees"
        named_common = (git_dir / "commondir").read_text(encoding="utf-8").strip()
        assert Path(os.path.normpath(str(git_dir / named_common))) == project / ".git"
        named_worktree = (git_dir / "gitdir").read_text(encoding="utf-8").strip()
        assert Path(named_worktree) == root / ".git"

    def test_a_missing_git_entry_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        root = tmp_path / "no-repo"
        root.mkdir()
        with pytest.raises(HoldoutSupersessionError, match="no .git directory or pointer file"):
            m._supersession_fixed_git_dir(root)

    def test_parent_discovery_is_never_used(self, tmp_path: Path) -> None:
        """A subdirectory of a perfectly real repository still refuses:
        discovery would have silently answered with the parent's git dir."""
        import scripts.run_validation as m

        root = tmp_path / "repo"
        (root / ".git" / "objects").mkdir(parents=True)
        (root / ".git" / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        nested = root / "nested" / "deeper"
        nested.mkdir(parents=True)
        with pytest.raises(HoldoutSupersessionError, match="no .git directory or pointer file"):
            m._supersession_fixed_git_dir(nested)

    @pytest.mark.parametrize(
        "pointer",
        [
            b"gitdir: one\ngitdir: two\n",
            b"not-a-pointer-at-all\n",
            b"GITDIR: /somewhere\n",
            b"",
        ],
    )
    def test_a_malformed_pointer_file_refuses(self, tmp_path: Path, pointer: bytes) -> None:
        import scripts.run_validation as m

        root = tmp_path / "worktree"
        root.mkdir()
        (root / ".git").write_bytes(pointer)
        with pytest.raises(HoldoutSupersessionError, match="pointer"):
            m._supersession_fixed_git_dir(root)

    def test_an_empty_pointer_target_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        root = tmp_path / "worktree"
        root.mkdir()
        (root / ".git").write_bytes(b"gitdir:    \n")
        with pytest.raises(HoldoutSupersessionError, match="pointer"):
            m._supersession_fixed_git_dir(root)

    def test_a_non_utf8_pointer_file_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        root = tmp_path / "worktree"
        root.mkdir()
        (root / ".git").write_bytes(b"gitdir: \xff\xfe\n")
        with pytest.raises(HoldoutSupersessionError, match="unreadable .git pointer file"):
            m._supersession_fixed_git_dir(root)

    def test_a_repo_root_outside_the_worktrees_container_refuses(self, tmp_path: Path) -> None:
        """A `.git` *pointer file* is only ever honoured for a linked
        worktree of this project, at `<project>/.worktrees/<name>` -- there is
        no parent search for whatever project a loose pointer happens to
        name."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        git_dir = common / "worktrees" / "wt"
        git_dir.mkdir(parents=True)
        (git_dir / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        (git_dir / "commondir").write_bytes(b"../..\n")
        root = tmp_path / "loose-checkout"
        root.mkdir()
        (git_dir / "gitdir").write_bytes(f"{root / '.git'}\n".encode())
        (root / ".git").write_bytes(f"gitdir: {git_dir}\n".encode())
        with pytest.raises(HoldoutSupersessionError, match="linked worktree"):
            m._supersession_fixed_git_dir(root)

    def test_a_missing_common_metadata_directory_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        root = project / ".worktrees" / "wt"
        root.mkdir(parents=True)
        target = project / ".git" / "worktrees" / "wt"
        (root / ".git").write_bytes(f"gitdir: {target}\n".encode())
        with pytest.raises(HoldoutSupersessionError, match="common git metadata directory"):
            m._supersession_fixed_git_dir(root)

    def test_a_target_outside_any_dot_git_directory_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        _make_common_git_dir(project)
        root = project / ".worktrees" / "wt"
        root.mkdir(parents=True)
        elsewhere = tmp_path / "attacker-store"
        (elsewhere / "objects").mkdir(parents=True)
        (elsewhere / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        (root / ".git").write_bytes(f"gitdir: {elsewhere}\n".encode())
        with pytest.raises(HoldoutSupersessionError, match="direct child"):
            m._supersession_fixed_git_dir(root)

    def test_an_external_attacker_git_store_refuses_even_when_structurally_valid(
        self, tmp_path: Path
    ) -> None:
        """The attacker plants a complete, internally consistent repository:
        `<attacker>/.git/worktrees/wt` with a HEAD, a `commondir` naming
        `<attacker>/.git`, and a reciprocal `gitdir` naming this worktree's
        own `.git` file. Every structural invariant holds; it is still not
        *this* repository's metadata, so it refuses."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        _make_common_git_dir(project)
        root = project / ".worktrees" / "wt"
        root.mkdir(parents=True)
        attacker_common = _make_common_git_dir(tmp_path / "attacker")
        attacker_git_dir = attacker_common / "worktrees" / "wt"
        attacker_git_dir.mkdir(parents=True)
        (attacker_git_dir / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        (attacker_git_dir / "commondir").write_bytes(b"../..\n")
        (attacker_git_dir / "gitdir").write_bytes(f"{root / '.git'}\n".encode())
        (root / ".git").write_bytes(f"gitdir: {attacker_git_dir}\n".encode())
        with pytest.raises(HoldoutSupersessionError, match="direct child"):
            m._supersession_fixed_git_dir(root)

    def test_a_relative_pointer_escaping_the_project_refuses(self, tmp_path: Path) -> None:
        """Lexical normalisation must not become a way out: a `..` chain that
        lands in a foreign `.git/worktrees` is exactly as foreign as an
        absolute path there."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        _make_common_git_dir(project)
        root = project / ".worktrees" / "wt"
        root.mkdir(parents=True)
        attacker_common = _make_common_git_dir(tmp_path / "attacker")
        attacker_git_dir = attacker_common / "worktrees" / "wt"
        attacker_git_dir.mkdir(parents=True)
        (attacker_git_dir / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        (root / ".git").write_bytes(
            b"gitdir: ../../.git/worktrees/../../../attacker/.git/worktrees/wt\n"
        )
        with pytest.raises(HoldoutSupersessionError, match="direct child"):
            m._supersession_fixed_git_dir(root)

    def test_a_grandchild_of_the_worktrees_directory_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        root = project / ".worktrees" / "wt"
        root.mkdir(parents=True)
        nested = common / "worktrees" / "wt" / "nested"
        nested.mkdir(parents=True)
        (nested / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        (nested / "commondir").write_bytes(b"../../..\n")
        (nested / "gitdir").write_bytes(f"{root / '.git'}\n".encode())
        (root / ".git").write_bytes(f"gitdir: {nested}\n".encode())
        with pytest.raises(HoldoutSupersessionError, match="direct child"):
            m._supersession_fixed_git_dir(root)

    def test_the_common_metadata_directory_is_never_its_own_worktree_target(
        self, tmp_path: Path
    ) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        root = project / ".worktrees" / "wt"
        root.mkdir(parents=True)
        (root / ".git").write_bytes(f"gitdir: {common}\n".encode())
        with pytest.raises(HoldoutSupersessionError, match="direct child"):
            m._supersession_fixed_git_dir(root)

    def test_a_target_without_head_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        root, _ = _make_linked_worktree(tmp_path / "project", head=False)
        with pytest.raises(HoldoutSupersessionError, match="containing HEAD"):
            m._supersession_fixed_git_dir(root)

    def test_a_target_that_is_not_a_directory_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        root = project / ".worktrees" / "wt"
        root.mkdir(parents=True)
        target = common / "worktrees" / "wt"
        target.write_bytes(b"not a directory\n")
        (root / ".git").write_bytes(f"gitdir: {target}\n".encode())
        with pytest.raises(HoldoutSupersessionError, match="containing HEAD"):
            m._supersession_fixed_git_dir(root)

    def test_a_target_without_a_commondir_file_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        root, _ = _make_linked_worktree(tmp_path / "project", write_commondir=False)
        with pytest.raises(HoldoutSupersessionError, match="commondir"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize("commondir", ["../../../attacker/.git", "..", "../../.git/worktrees"])
    def test_a_commondir_that_escapes_this_project_refuses(
        self, tmp_path: Path, commondir: str
    ) -> None:
        import scripts.run_validation as m

        _make_common_git_dir(tmp_path / "attacker")
        root, _ = _make_linked_worktree(tmp_path / "project", commondir=commondir)
        with pytest.raises(HoldoutSupersessionError, match="commondir"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize("commondir", ["", "   ", "../..\n../../.."])
    def test_a_malformed_commondir_file_refuses(self, tmp_path: Path, commondir: str) -> None:
        import scripts.run_validation as m

        root, _ = _make_linked_worktree(tmp_path / "project", commondir=commondir)
        with pytest.raises(HoldoutSupersessionError, match="commondir"):
            m._supersession_fixed_git_dir(root)

    def test_a_missing_reciprocal_gitdir_file_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        root, _ = _make_linked_worktree(tmp_path / "project", write_reciprocal=False)
        with pytest.raises(HoldoutSupersessionError, match="reciprocal"):
            m._supersession_fixed_git_dir(root)

    def test_a_reciprocal_gitdir_naming_another_worktree_refuses(self, tmp_path: Path) -> None:
        """A metadata directory belonging to a *different* worktree of this
        same project is still not this worktree's own metadata."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        other_root, _ = _make_linked_worktree(project, "other")
        root, _ = _make_linked_worktree(project, "wt", reciprocal=str(other_root / ".git"))
        with pytest.raises(HoldoutSupersessionError, match="reciprocal"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize("reciprocal", ["", "   ", "one\ntwo"])
    def test_a_malformed_reciprocal_gitdir_file_refuses(
        self, tmp_path: Path, reciprocal: str
    ) -> None:
        import scripts.run_validation as m

        root, _ = _make_linked_worktree(tmp_path / "project", reciprocal=reciprocal)
        with pytest.raises(HoldoutSupersessionError, match="reciprocal"):
            m._supersession_fixed_git_dir(root)

    def test_a_redirection_in_the_pointer_target_chain_refuses(self, tmp_path: Path) -> None:
        """`<project>/.git/worktrees` is replaced by a junction/symlink to an
        attacker-controlled directory. Lexically the target is still a direct
        child of the expected worktrees directory, so only a per-component
        redirection check catches it."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = project / ".git"
        (common / "objects").mkdir(parents=True)
        (common / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        planted = tmp_path / "planted-worktrees"
        planted.mkdir()
        root = project / ".worktrees" / "wt"
        root.mkdir(parents=True)
        git_dir = planted / "wt"
        git_dir.mkdir()
        (git_dir / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        (git_dir / "commondir").write_bytes(b"../..\n")
        (git_dir / "gitdir").write_bytes(f"{root / '.git'}\n".encode())
        _plant_redirection(common / "worktrees", planted, directory=True)
        (root / ".git").write_bytes(f"gitdir: {common / 'worktrees' / 'wt'}\n".encode())
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    def test_a_redirection_in_the_common_metadata_chain_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        project.mkdir()
        planted = _make_common_git_dir(tmp_path / "planted")
        root = project / ".worktrees" / "wt"
        root.mkdir(parents=True)
        _plant_redirection(project / ".git", planted, directory=True)
        target = project / ".git" / "worktrees" / "wt"
        (root / ".git").write_bytes(f"gitdir: {target}\n".encode())
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    def test_a_redirection_in_the_commondir_chain_refuses(self, tmp_path: Path) -> None:
        """A `commondir` naming a path whose own components redirect refuses.

        It now refuses one step earlier and for a strictly stronger reason:
        since Codex Astra I-1 the only accepted raw spelling is the one
        canonical `../..`, so a commondir naming any other path never
        reaches the point of having its components checked. Refusing the
        spelling subsumes refusing the redirection it could have carried."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        planted = tmp_path / "planted"
        planted.mkdir()
        _plant_redirection(project / "redirected", planted, directory=True)
        root, _ = _make_linked_worktree(project, commondir="../../../redirected/.git")
        assert common.is_dir()
        with pytest.raises(HoldoutSupersessionError, match="canonical raw form"):
            m._supersession_fixed_git_dir(root)

    def test_a_redirection_in_the_reciprocal_chain_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        _make_common_git_dir(project)
        planted = tmp_path / "planted"
        planted.mkdir()
        _plant_redirection(project / "redirected", planted, directory=True)
        root, _ = _make_linked_worktree(project, reciprocal=str(project / "redirected" / ".git"))
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    def test_a_redirection_above_a_plain_git_directory_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        real = tmp_path / "real" / "repo"
        (real / ".git" / "objects").mkdir(parents=True)
        (real / ".git" / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        _plant_redirection(tmp_path / "link", tmp_path / "real", directory=True)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(tmp_path / "link" / "repo")

    def test_a_malformed_repository_fails_closed_through_the_runner(self, tmp_path: Path) -> None:
        """The refusal reaches callers as a clean `HoldoutSupersessionError`,
        never as a bare subprocess or OS exception -- and no subprocess is
        launched at all."""
        import scripts.run_validation as m

        root = tmp_path / "no-repo"
        root.mkdir()
        with pytest.raises(HoldoutSupersessionError, match="fixed git metadata"):
            m._supersession_git_run(root, "rev-parse", "HEAD", context="probe")

    def test_pinning_never_resolves_or_discovers(self) -> None:
        import inspect

        import scripts.run_validation as m

        source = "".join(
            inspect.getsource(function)
            for function in (
                m._supersession_fixed_git_dir,
                m._supersession_plain_checkout_git_dir,
                m._supersession_linked_worktree_git_dir,
                m._supersession_expected_common_git_dir,
                m._supersession_single_pointer_line,
                m._supersession_lexical_metadata_path,
                m._refuse_redirection_in_every_component,
                m._supersession_git_run,
            )
        )
        for forbidden in (".resolve()", "rev-parse --git-dir", "--git-common-dir", "os.environ"):
            assert forbidden not in source
        assert "--no-replace-objects" in source


class TestGitObjectStoreAndMetadataConfinement:
    """Final provenance remediation (object-store half): pinning the git
    metadata *directory* is not enough on its own. Everything git actually
    reads to answer a provenance question -- HEAD, the configuration it
    honours, the refs and `packed-refs` it resolves through, and above all
    the common object store and every nested path beneath it (loose-object
    fanout directories, `pack/`, its `.pack`/`.idx`/multi-pack-index files,
    and `info/` with its packs list and commit-graph chain) -- must itself
    be local, so a junction planted at `objects`, at `objects/pack`, or at a
    single pack file cannot answer a verified object id from bytes this
    runner never confined. `objects/info/alternates` and its
    `http-alternates` sibling name further object stores by content alone,
    so their mere existence refuses regardless of what they contain, and a
    plain checkout's `.git` may never carry a `commondir` file even when it
    does have a local object store of its own."""

    def test_a_populated_plain_checkout_is_accepted(self, tmp_path: Path) -> None:
        """The positive shape: every metadata child and every nested object
        store path exists, is real, and is local."""
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        assert m._supersession_fixed_git_dir(root) == git_dir

    def test_a_populated_linked_worktree_is_accepted(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        (common / "config").write_bytes(b"[core]\n\tbare = false\n")
        (common / "packed-refs").write_bytes(b"# pack-refs with: peeled \n")
        (common / "refs" / "heads").mkdir(parents=True, exist_ok=True)
        (common / "refs" / "heads" / "main").write_bytes(b"b" * 40 + b"\n")
        root, git_dir = _make_linked_worktree(project, common=common)
        (git_dir / "config.worktree").write_bytes(b"[core]\n\tbare = false\n")
        (git_dir / "index").write_bytes(b"DIRC\n")
        assert m._supersession_fixed_git_dir(root) == git_dir

    def test_this_repository_carries_no_object_store_alternates(self) -> None:
        """The real repository this runner lives in passes the object-store
        confinement checks, and does so because it genuinely has no
        alternates file -- not because the check was never reached."""
        import scripts.run_validation as m

        pinned = m._supersession_fixed_git_dir(_REPO_ROOT)
        assert pinned == _worktree_git_dir()
        common = Path(os.path.normpath(str(pinned.parent.parent)))
        assert (common / "objects").is_dir()
        for name in ("alternates", "http-alternates"):
            assert not (common / "objects" / "info" / name).exists()

    def test_a_plain_checkout_refuses_a_commondir_file_despite_a_local_object_store(
        self, tmp_path: Path
    ) -> None:
        """A `commondir` in a plain `.git` hands the object store to a path
        named by on-disk content. Git honours it *in preference to* the
        local `objects` directory sitting right beside it, so the presence
        of a real local store is no reason to tolerate it."""
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        elsewhere = _make_common_git_dir(tmp_path / "attacker")
        _populate_object_store(elsewhere / "objects")
        (git_dir / "commondir").write_bytes(f"{elsewhere}\n".encode())
        with pytest.raises(HoldoutSupersessionError, match="commondir"):
            m._supersession_fixed_git_dir(root)

    def test_a_plain_checkout_object_root_redirection_refuses(self, tmp_path: Path) -> None:
        """`.git/objects` itself is a junction/symlink to an attacker store:
        lexically it is still this repository's own object root."""
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = root / ".git"
        git_dir.mkdir(parents=True)
        (git_dir / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        planted = _populate_object_store(tmp_path / "planted-objects")
        _plant_redirection(git_dir / "objects", planted, directory=True)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    def test_a_linked_worktree_common_object_root_redirection_refuses(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = project / ".git"
        (common / "worktrees").mkdir(parents=True)
        (common / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        planted = _populate_object_store(tmp_path / "planted-objects")
        _plant_redirection(common / "objects", planted, directory=True)
        root, _ = _make_linked_worktree(project, common=common)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize("nested", ["pack", "ab", "info", "info/commit-graphs"])
    def test_a_nested_object_store_directory_redirection_refuses(
        self, tmp_path: Path, nested: str
    ) -> None:
        """The object root is real and local; one directory *beneath* it is
        not. Every object git reads through that directory comes from bytes
        this runner never confined."""
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        victim = git_dir / "objects" / nested
        _remove_tree(victim)
        planted = tmp_path / "planted"
        planted.mkdir(exist_ok=True)
        _plant_redirection(victim, planted, directory=True)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize(
        "nested", ["pack/pack-1.pack", "pack/pack-1.idx", "pack/multi-pack-index", "info/packs"]
    )
    def test_a_nested_object_store_file_redirection_refuses(
        self, tmp_path: Path, nested: str
    ) -> None:
        """A single pack, its index, the multi-pack-index, or the packs list
        replaced by a redirection is enough to answer a verified object id
        from elsewhere."""
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        victim = git_dir / "objects" / nested
        _remove_tree(victim)
        planted = tmp_path / "planted"
        planted.mkdir(exist_ok=True)
        _plant_redirection(victim, planted, directory=True)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize("name", ["alternates", "http-alternates"])
    @pytest.mark.parametrize("content", [b"", b"\n", b"/attacker/objects\n"])
    def test_a_plain_object_store_alternates_file_refuses(
        self, tmp_path: Path, name: str, content: bytes
    ) -> None:
        """Contents are never consulted: the file exists, so the object
        store this runner would authenticate through is no longer the only
        one git may answer from."""
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        (git_dir / "objects" / "info" / name).write_bytes(content)
        with pytest.raises(HoldoutSupersessionError, match="alternates"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize("name", ["alternates", "http-alternates"])
    def test_a_linked_worktree_common_object_store_alternates_file_refuses(
        self, tmp_path: Path, name: str
    ) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        (common / "objects" / "info" / name).write_bytes(b"/attacker/objects\n")
        root, _ = _make_linked_worktree(project, common=common)
        with pytest.raises(HoldoutSupersessionError, match="alternates"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize(
        "child", ["HEAD", "config", "packed-refs", "index", "refs", "refs/heads", "info"]
    )
    def test_a_plain_checkout_metadata_child_redirection_refuses(
        self, tmp_path: Path, child: str
    ) -> None:
        """HEAD, the configuration git honours, the index, and the refs it
        resolves through are all read *before* any object is; a redirection
        at any of them decides the answer just as completely as one inside
        the object store."""
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        victim = git_dir / child
        _remove_tree(victim)
        planted = tmp_path / "planted"
        planted.mkdir(exist_ok=True)
        _plant_redirection(victim, planted, directory=True)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize("child", ["HEAD", "config", "packed-refs", "refs"])
    def test_a_linked_worktree_common_metadata_child_redirection_refuses(
        self, tmp_path: Path, child: str
    ) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        _remove_tree(common / child)
        planted = tmp_path / "planted"
        planted.mkdir(exist_ok=True)
        _plant_redirection(common / child, planted, directory=True)
        root, _ = _make_linked_worktree(project, common=common)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize("child", ["HEAD", "config", "config.worktree", "index", "refs"])
    def test_a_worktree_gitdir_metadata_child_redirection_refuses(
        self, tmp_path: Path, child: str
    ) -> None:
        """The linked worktree's own metadata directory supplies HEAD and
        its per-worktree configuration -- the common store being clean does
        not make those local."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, git_dir = _make_linked_worktree(project, common=common, head=child != "HEAD")
        planted = tmp_path / "planted"
        planted.mkdir(exist_ok=True)
        _plant_redirection(git_dir / child, planted, directory=True)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    def test_the_common_object_store_is_walked_only_after_the_agreement_holds(
        self, tmp_path: Path
    ) -> None:
        """Ordering is part of the refusal, not an optimisation. A store
        reached through a worktree whose reciprocal `gitdir` does not name
        this repository back is not this repository's store at all, so the
        identity refusal is the honest one -- and the filesystem walk of a
        store that may belong to somebody else never happens."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = project / ".git"
        (common / "worktrees").mkdir(parents=True)
        (common / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        planted = _populate_object_store(tmp_path / "planted-objects")
        _plant_redirection(common / "objects", planted, directory=True)
        root, _ = _make_linked_worktree(
            project, common=common, reciprocal=str(tmp_path / "other" / ".git")
        )
        with pytest.raises(HoldoutSupersessionError, match="names the worktree"):
            m._supersession_fixed_git_dir(root)

    def test_the_real_object_store_is_far_inside_both_walk_bounds(self) -> None:
        """The bounds are a fail-closed backstop, not a working limit: this
        repository's own store must pass with room to spare, or the backstop
        would be refusing reality rather than an attack."""
        import scripts.run_validation as m

        assert m._SUPERSESSION_REDIRECTION_WALK_MAX_DEPTH >= 16
        assert m._SUPERSESSION_REDIRECTION_WALK_MAX_ENTRIES >= 100_000
        pinned = m._supersession_fixed_git_dir(_REPO_ROOT)
        common = Path(os.path.normpath(str(pinned.parent.parent)))
        m._refuse_redirecting_object_store(common / "objects", context="probe")

    def test_an_object_store_nested_past_the_depth_bound_refuses_cleanly(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A store nested past the bound refuses as a `HoldoutSupersessionError`
        -- never as a `RecursionError` or any other bare exception escaping
        `main()`'s clean-refusal contract."""
        import scripts.run_validation as m

        monkeypatch.setattr(m, "_SUPERSESSION_REDIRECTION_WALK_MAX_DEPTH", 4)
        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        deep = git_dir / "objects"
        for _ in range(6):
            deep = deep / "d"
        deep.mkdir(parents=True)
        with pytest.raises(HoldoutSupersessionError, match="too deep"):
            m._supersession_fixed_git_dir(root)

    def test_an_object_store_wider_than_the_entry_bound_refuses_cleanly(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unbounded walk is a denial-of-service waiting to be pointed at
        the runner; the bound is enforced by refusing, never by giving up
        partway through and reporting the part it did check as clean."""
        import scripts.run_validation as m

        monkeypatch.setattr(m, "_SUPERSESSION_REDIRECTION_WALK_MAX_ENTRIES", 5)
        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        for index in range(12):
            (git_dir / "objects" / "ab" / f"{index:038x}").write_bytes(b"loose\n")
        with pytest.raises(HoldoutSupersessionError, match="too many entries"):
            m._supersession_fixed_git_dir(root)

    def test_the_metadata_children_walk_is_bounded_the_same_way(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The same bounded walk guards `refs/` and `info/`, not only the
        object store."""
        import scripts.run_validation as m

        monkeypatch.setattr(m, "_SUPERSESSION_REDIRECTION_WALK_MAX_DEPTH", 3)
        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        deep = git_dir / "refs" / "heads"
        for _ in range(5):
            deep = deep / "d"
        deep.mkdir(parents=True)
        with pytest.raises(HoldoutSupersessionError, match="too deep"):
            m._supersession_fixed_git_dir(root)

    def test_the_bounded_walk_still_refuses_a_redirection_it_reaches_first(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Bounding the walk must not become a way past it: a redirection
        inside the bound is still refused as a redirection."""
        import scripts.run_validation as m

        monkeypatch.setattr(m, "_SUPERSESSION_REDIRECTION_WALK_MAX_ENTRIES", 4)
        root = tmp_path / "repo"
        git_dir = root / ".git"
        git_dir.mkdir(parents=True)
        (git_dir / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        (git_dir / "objects" / "pack").mkdir(parents=True)
        planted = tmp_path / "planted"
        planted.mkdir()
        _plant_redirection(git_dir / "objects" / "pack" / "pack-1.pack", planted, directory=True)
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    def test_object_store_confinement_never_resolves_or_follows(self) -> None:
        """The confinement walk is `lstat`-based throughout: nothing on it
        may resolve a path, follow a link, or ask the filesystem to do so on
        its behalf."""
        import inspect

        import scripts.run_validation as m

        source = "".join(
            inspect.getsource(function)
            for function in (
                m._refuse_redirection_in_tree,
                m._refuse_redirecting_git_metadata_children,
                m._refuse_redirecting_object_store,
            )
        )
        for forbidden in (".resolve()", "os.walk", "follow_symlinks=True", "os.environ"):
            assert forbidden not in source


class TestRecordSchemaDiscriminators:
    """The pre-preflight authority record (schema A) and the reconstructed
    execution evidence record (schema B) are never interchangeable, so they
    carry distinct `kind` and `record_schema` discriminators."""

    def _schema_b(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict:
        payload, _ = _build_synthetic_seal()
        seal_payload, reconstructed = _reconstruct(tmp_path, monkeypatch, payload)
        return build_holdout_supersession_record(
            seal_payload,
            reconstructed,
            approval_time_runner_sha256="a" * 64,
            post_implementation_runner_sha256="b" * 64,
        )

    def test_schema_a_discriminators(self) -> None:
        import scripts.run_validation as m

        record = build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256="b" * 64
        )
        assert record["kind"] == m._SUPERSESSION_PRE_PREFLIGHT_RECORD_KIND
        assert record["record_schema"] == m._SUPERSESSION_PRE_PREFLIGHT_RECORD_SCHEMA
        assert record["kind"].endswith("pre_preflight_authority_record")
        assert record["record_schema"] == "A_pre_preflight_authority"

    def test_schema_b_discriminators(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        import scripts.run_validation as m

        record = self._schema_b(tmp_path, monkeypatch)
        assert record["kind"] == m._SUPERSESSION_EXECUTION_EVIDENCE_RECORD_KIND
        assert record["record_schema"] == m._SUPERSESSION_EXECUTION_EVIDENCE_RECORD_SCHEMA
        assert record["kind"].endswith("execution_evidence_record")
        assert record["record_schema"] == "B_execution_evidence"

    def test_the_two_schemas_never_share_a_discriminator(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        schema_a = build_pre_preflight_supersession_authority_record(
            post_implementation_runner_sha256="b" * 64
        )
        schema_b = self._schema_b(tmp_path, monkeypatch)
        assert schema_a["kind"] != schema_b["kind"]
        assert schema_a["record_schema"] != schema_b["record_schema"]
        assert pre_preflight_supersession_authority_payload_sha256(
            schema_a
        ) != holdout_supersession_payload_sha256(schema_b)

    def test_a_schema_b_record_can_never_pass_the_schema_a_preflight(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The preflight compares bytes, and the discriminators guarantee
        the two renderings can never collide even if every other field were
        somehow made to agree."""
        import scripts.run_validation as m

        schema_b = self._schema_b(tmp_path, monkeypatch)
        record_path = tmp_path / "wrong-schema.json"
        record_path.write_bytes(
            (json.dumps(schema_b, indent=2, sort_keys=True) + "\n").encode("utf-8")
        )
        with pytest.raises(HoldoutSupersessionError, match="pre-preflight"):
            m._run_holdout_supersession_preflight(
                manifest_sha256=_TEST_DATASET_MANIFEST_SHA256,
                validation_policy_sha256=_TEST_VALIDATION_POLICY_SHA256,
                worker_count=_TEST_WORKER_COUNT,
                current_engine_version=_TEST_TARGET_ENGINE_VERSION,
                holdout_supersession_record_path=record_path,
                # Never reached: the schema-A byte comparison refuses first,
                # strictly before the rebind gate and the seal alike.
                expected_rebind_artifact_sha256="0" * 64,
            )


class TestLinkedWorktreeCommondirCanonicalForm:
    """Codex Astra I-1: a linked worktree's `commondir` is accepted in
    exactly *one* raw spelling and is never lexically normalised.

    Collapsing `..` before inspection is not a containment check, it is a
    way past one. The raw value `../../redirect/..` normalises to this
    repository's own `<project>/.git`, so every per-component redirection
    check is then run against a path from which the `redirect` component has
    already vanished -- while git, which resolves the *original* path
    through the filesystem, would read whatever `redirect` points at. This
    project's layout is fixed, so the runner accepts the one canonical form
    git itself writes and refuses every equivalent spelling."""

    def test_this_repository_uses_the_one_canonical_form(self) -> None:
        """The restriction must match reality, or it is refusing this
        project rather than an attack."""
        import scripts.run_validation as m

        assert m._SUPERSESSION_GIT_CANONICAL_COMMONDIR_LINE == "../.."
        pinned = m._supersession_fixed_git_dir(_REPO_ROOT)
        commondir = pinned / "commondir"
        if not commondir.is_file():
            pytest.skip("this checkout is not a linked worktree")
        assert commondir.read_bytes() == b"../..\n"

    @pytest.mark.parametrize(
        "commondir",
        [
            "../../redirect/..",
            "../../.git/..",
            "../..//",
            "../../.",
            "./../..",
            "..\\..",
            "../../worktrees/..",
            "../../../TradingBot/.git",
        ],
    )
    def test_every_equivalent_spelling_refuses(self, tmp_path: Path, commondir: str) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, _ = _make_linked_worktree(project, common=common, commondir=commondir)
        with pytest.raises(HoldoutSupersessionError, match="commondir"):
            m._supersession_fixed_git_dir(root)

    def test_an_absolute_commondir_naming_the_right_directory_still_refuses(
        self, tmp_path: Path
    ) -> None:
        """Even a commondir that *is* this repository's own common directory
        refuses unless it is spelled the one canonical way: an accepted
        second spelling is a second parser, and a second parser is where a
        divergence from git's own resolution lives."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, _ = _make_linked_worktree(project, common=common, commondir=str(common))
        with pytest.raises(HoldoutSupersessionError, match="commondir"):
            m._supersession_fixed_git_dir(root)

    def test_a_redirecting_component_collapsed_by_normalisation_refuses(
        self, tmp_path: Path
    ) -> None:
        """The exact counterexample: `redirect` is a real redirection git
        would resolve, and lexical normalisation erases it before any
        component is ever inspected."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        elsewhere = project.parent / "elsewhere"
        (elsewhere / "objects").mkdir(parents=True)
        (elsewhere / "HEAD").write_bytes(b"ref: refs/heads/main\n")
        _plant_redirection(common / "redirect", elsewhere, directory=True)
        root, _ = _make_linked_worktree(project, common=common, commondir="../../redirect/..")
        with pytest.raises(HoldoutSupersessionError, match="commondir"):
            m._supersession_fixed_git_dir(root)

    def test_the_canonical_commondir_is_still_accepted(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, git_dir = _make_linked_worktree(project, common=common)
        assert m._supersession_fixed_git_dir(root) == git_dir

    def test_a_redirecting_raw_component_of_the_pointer_target_refuses(
        self, tmp_path: Path
    ) -> None:
        """The same class of defect on the `.git` pointer file, answered the
        review's other way: the pointer may still be spelled relatively, but
        every component the *raw* path traverses is checked before any
        parent component is collapsed. `<common>/redirect/../worktrees/wt`
        normalises to the correct target while stepping through a junction,
        so it must refuse at `redirect`, not be normalised into innocence."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        planted = tmp_path / "planted"
        planted.mkdir()
        _plant_redirection(common / "redirect", planted, directory=True)
        root, _ = _make_linked_worktree(
            project, common=common, pointer=str(common / "redirect" / ".." / "worktrees" / "wt")
        )
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    def test_a_redirecting_raw_component_of_the_reciprocal_gitdir_refuses(
        self, tmp_path: Path
    ) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        planted = tmp_path / "planted"
        planted.mkdir()
        _plant_redirection(project / "redirect", planted, directory=True)
        root, _ = _make_linked_worktree(
            project,
            common=common,
            reciprocal=str(project / "redirect" / ".." / ".worktrees" / "wt" / ".git"),
        )
        with pytest.raises(HoldoutSupersessionError, match="symlink|reparse point"):
            m._supersession_fixed_git_dir(root)

    def test_a_relative_pointer_spelling_is_still_supported(self, tmp_path: Path) -> None:
        """Checking raw components rather than banning them keeps a
        relative `.git` pointer -- which `git worktree add --relative-paths`
        writes -- working."""
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, git_dir = _make_linked_worktree(
            project, common=common, pointer="../../.git/worktrees/wt"
        )
        assert m._supersession_fixed_git_dir(root) == git_dir


class TestPointerFileByteParserMatchesGit:
    """Codex Astra I-1 (reopened): a git pointer file is parsed the way git
    itself parses one -- on raw bytes, stripping only trailing CR/LF -- and
    never through `str.splitlines()`.

    Python's `str.splitlines()` also breaks on `\\v`, `\\f`, `\\x1c`,
    `\\x1d`, `\\x1e`, `\\x85`, `U+2028` and `U+2029`; git breaks on none of
    them. The counterexample is exact: a `commondir` holding the raw bytes
    ``b"../..\\xe2\\x80\\xa8\\n"`` decodes to ``"../..\\u2028\\n"``, whose
    `splitlines()` yields ``["../..", ""]`` -- so the blank-line filter hands
    the checker the canonical ``"../.."`` and every confinement check runs
    against ``<project>/.git``. Git strips only the trailing ``\\n`` and
    resolves ``"../..\\u2028"``, a *different* directory nothing verified.

    A second parser is a differential, so the pointer parser has exactly
    git's trailing-CR/LF behaviour and refuses -- rather than silently
    dropping -- every other break character, blank line and embedded
    newline. The `commondir` file is additionally matched against its
    explicitly enumerated canonical *byte* spellings before any decoding,
    splitting or whitespace filtering happens at all."""

    HOSTILE_COMMONDIR_BYTES = {
        "u2028_line_separator": b"../..\xe2\x80\xa8\n",
        "u2029_paragraph_separator": b"../..\xe2\x80\xa9\n",
        "u0085_next_line": b"../..\xc2\x85\n",
        "vertical_tab": b"../..\x0b\n",
        "form_feed": b"../..\x0c\n",
        "file_separator": b"../..\x1c\n",
        "group_separator": b"../..\x1d\n",
        "record_separator": b"../..\x1e\n",
        "leading_u2028": b"\xe2\x80\xa8../..\n",
        "leading_blank_line": b"\n../..\n",
        "two_leading_blank_lines": b"\n\n../..\n",
        "blank_line_then_value": b"   \n../..\n",
        "value_then_blank_line_then_junk": b"../..\n\n../../../attacker/.git\n",
        "trailing_space_before_newline": b"../.. \n",
        "empty": b"",
        "only_a_newline": b"\n",
        "only_whitespace": b"   \n",
    }

    @staticmethod
    def _forbid_subprocess(monkeypatch: pytest.MonkeyPatch) -> None:
        """Any git subprocess launch during these checks is itself the
        failure: a pointer file is confined entirely on disk, before git is
        ever told which repository to answer for."""
        import scripts.run_validation as m

        def _boom(*args: object, **kwargs: object) -> None:
            raise AssertionError("a git subprocess was launched before the pointer was confined")

        monkeypatch.setattr(m.subprocess, "run", _boom)

    @pytest.mark.parametrize("case", sorted(HOSTILE_COMMONDIR_BYTES))
    def test_a_hostile_commondir_byte_spelling_refuses_before_any_git_subprocess(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
    ) -> None:
        import scripts.run_validation as m

        self._forbid_subprocess(monkeypatch)
        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, git_dir = _make_linked_worktree(project, common=common)
        (git_dir / "commondir").write_bytes(self.HOSTILE_COMMONDIR_BYTES[case])
        with pytest.raises(HoldoutSupersessionError, match="commondir"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize("raw", [b"../..", b"../..\n", b"../..\r\n"])
    def test_the_enumerated_canonical_commondir_byte_spellings_are_accepted(
        self, tmp_path: Path, raw: bytes
    ) -> None:
        """Git strips every trailing CR/LF and requires a non-empty
        remainder, so these three raw spellings -- and only these -- name
        `../..` under git's own parser as well as this one."""
        import scripts.run_validation as m

        assert raw in m._SUPERSESSION_GIT_CANONICAL_COMMONDIR_FILE_BYTES
        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, git_dir = _make_linked_worktree(project, common=common)
        (git_dir / "commondir").write_bytes(raw)
        assert m._supersession_fixed_git_dir(root) == git_dir

    def test_the_canonical_commondir_bytes_are_checked_before_any_decoding(self) -> None:
        """The byte comparison is the *first* thing done with the file, so
        no decoding, splitting or whitespace filtering can normalise a
        hostile spelling into the canonical one on the way to it."""
        import inspect

        import scripts.run_validation as m

        whole = inspect.getsource(m._supersession_linked_worktree_git_dir)
        source = whole[whole.index("commondir_file = git_dir /") :]
        raw_read = source.index("_supersession_pointer_file_bytes(")
        byte_check = source.index("_SUPERSESSION_GIT_CANONICAL_COMMONDIR_FILE_BYTES")
        line_parse = source.index("_supersession_single_pointer_line(")
        assert raw_read < byte_check < line_parse
        assert m._SUPERSESSION_GIT_CANONICAL_COMMONDIR_FILE_BYTES == (
            b"../..",
            b"../..\n",
            b"../..\r\n",
        )

    @pytest.mark.parametrize(
        "suffix",
        [
            b"\xe2\x80\xa8",
            b"\xe2\x80\xa9",
            b"\xc2\x85",
            b"\x0b",
            b"\x0c",
            b"\x1c",
            b"\x1d",
            b"\x1e",
        ],
    )
    def test_a_unicode_separator_in_the_dot_git_pointer_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suffix: bytes
    ) -> None:
        """The same differential on the `.git` pointer: `splitlines()` would
        drop the separator and hand back the real worktree metadata
        directory, while git would resolve a sibling path carrying it."""
        import scripts.run_validation as m

        self._forbid_subprocess(monkeypatch)
        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, git_dir = _make_linked_worktree(project, common=common)
        (root / ".git").write_bytes(b"gitdir: " + str(git_dir).encode() + suffix + b"\n")
        with pytest.raises(HoldoutSupersessionError, match="pointer"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize(
        "suffix",
        [
            b"\xe2\x80\xa8",
            b"\xe2\x80\xa9",
            b"\xc2\x85",
            b"\x0b",
            b"\x0c",
            b"\x1c",
            b"\x1d",
            b"\x1e",
        ],
    )
    def test_a_unicode_separator_in_the_reciprocal_gitdir_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suffix: bytes
    ) -> None:
        import scripts.run_validation as m

        self._forbid_subprocess(monkeypatch)
        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, git_dir = _make_linked_worktree(project, common=common)
        (git_dir / "gitdir").write_bytes(str(root / ".git").encode() + suffix + b"\n")
        with pytest.raises(HoldoutSupersessionError, match="gitdir"):
            m._supersession_fixed_git_dir(root)

    @pytest.mark.parametrize(
        "raw",
        [
            b"\ngitdir: {target}\n",
            b"\n\ngitdir: {target}\n",
            b"   \ngitdir: {target}\n",
            b"gitdir: {target}\n\ngitdir: {target}\n",
        ],
    )
    def test_a_blank_line_differential_in_the_dot_git_pointer_refuses(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raw: bytes
    ) -> None:
        """Git reads a `.git` file whole and requires it to *begin* with
        `gitdir: `; a leading blank line makes it refuse. Filtering blank
        lines out would accept a file git rejects, which is the same
        divergence pointing the other way."""
        import scripts.run_validation as m

        self._forbid_subprocess(monkeypatch)
        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, git_dir = _make_linked_worktree(project, common=common)
        (root / ".git").write_bytes(raw.replace(b"{target}", str(git_dir).encode()))
        with pytest.raises(HoldoutSupersessionError, match="pointer"):
            m._supersession_fixed_git_dir(root)

    def test_the_pointer_parser_never_uses_splitlines(self) -> None:
        """A structural guard, asserted on the parsed syntax rather than on
        the prose: `splitlines()` is precisely the Unicode-aware parser this
        finding is about, so no *call* to it may reappear in the pointer read
        path under any later edit, and the trailing-CR/LF strip that replaced
        it must still be the one performed."""
        import inspect
        import textwrap

        import scripts.run_validation as m

        for function in (
            m._supersession_pointer_file_bytes,
            m._supersession_single_pointer_line,
        ):
            tree = ast.parse(textwrap.dedent(inspect.getsource(function)))
            called = {
                node.func.attr
                for node in ast.walk(tree)
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            }
            assert "splitlines" not in called, f"{function.__name__} calls splitlines()"
            assert (
                "strip" not in called and "lstrip" not in called
            ), f"{function.__name__} whitespace-strips a pointer file, which git does not"
        parser_source = inspect.getsource(m._supersession_single_pointer_line)
        assert "_SUPERSESSION_POINTER_TRAILING_LINE_END_BYTES" in parser_source
        assert "_SUPERSESSION_POINTER_REFUSED_TEXT_CHARS" in parser_source

    @pytest.mark.parametrize(
        "raw, expected",
        [
            (b"gitdir: x", "gitdir: x"),
            (b"gitdir: x\n", "gitdir: x"),
            (b"gitdir: x\r\n", "gitdir: x"),
            (b"gitdir: x\n\n", "gitdir: x"),
            (b"gitdir: x\r\r\n\n", "gitdir: x"),
        ],
    )
    def test_only_trailing_cr_and_lf_are_stripped(
        self, tmp_path: Path, raw: bytes, expected: str
    ) -> None:
        """Git's own loop strips every trailing `\\n`/`\\r` and nothing
        else, so this parser does exactly that -- no more (which would
        accept a path git reads differently) and no less."""
        import scripts.run_validation as m

        pointer = tmp_path / "pointer"
        pointer.write_bytes(raw)
        assert (
            m._supersession_single_pointer_line(pointer, context="probe", what="probe pointer")
            == expected
        )

    @pytest.mark.parametrize(
        "raw",
        [
            b"a\xe2\x80\xa8b\n",
            b"a\xe2\x80\xa9b\n",
            b"a\xc2\x85b\n",
            b"a\x0bb\n",
            b"a\x0cb\n",
            b"a\x1cb\n",
            b"a\x1db\n",
            b"a\x1eb\n",
            b"a\nb\n",
            b"a\r\nb\n",
            b"\na\n",
            b"",
            b"\n",
            b"\r\n",
            b"a\x00b\n",
            b"\xff\xfe\n",
        ],
    )
    def test_every_parser_differential_refuses(self, tmp_path: Path, raw: bytes) -> None:
        """Every payload whose meaning could differ between git's parser and
        Python's -- embedded break of any kind, blank content, an interior
        NUL, or bytes that are not UTF-8 at all -- refuses rather than being
        silently repaired into one reading."""
        import scripts.run_validation as m

        pointer = tmp_path / "pointer"
        pointer.write_bytes(raw)
        with pytest.raises(HoldoutSupersessionError, match="probe pointer"):
            m._supersession_single_pointer_line(pointer, context="probe", what="probe pointer")


def _git_config_origins(output: bytes) -> list[str]:
    """The origin of every configuration entry `git config --list
    --show-origin -z` reported, in the order git loaded them.

    `-z` frames each entry as `<origin>\\0<key>\\n<value>\\0`, so the
    origins are every other NUL-separated record."""
    records = [record for record in output.split(b"\x00") if record]
    return [record.decode("utf-8", "replace") for record in records[::2]]


class TestSupersessionGitHermeticConfiguration:
    """Codex Astra I-2: a supersession git subprocess is hermetic *by
    construction*, not merely free of ambient `GIT_*` names.

    Deleting `GIT_CONFIG_GLOBAL` from the environment does not stop git
    reading `C:/Program Files/Git/etc/gitconfig` or a user's
    `~/.gitconfig`; it only stops the operator choosing *which* file it
    reads. Those files can define filters, `core.alternateRefsCommand`, a
    partial-clone promisor, or an `include.path` pulling in anything at
    all. Hermeticity therefore comes from constructed, trusted values --
    `GIT_CONFIG_NOSYSTEM` and a null system/global configuration file --
    plus `--no-lazy-fetch` and a protocol denial on every invocation, and a
    refusal of any `include`/`includeIf` directive in the repository's own
    configuration, which is never followed."""

    def test_the_constructed_environment_disables_system_and_global_configuration(self) -> None:
        import scripts.run_validation as m

        env = m._supersession_git_env()
        assert env["GIT_CONFIG_NOSYSTEM"] == "1"
        assert env["GIT_CONFIG_SYSTEM"] == os.devnull
        assert env["GIT_CONFIG_GLOBAL"] == os.devnull

    def test_hostile_ambient_configuration_values_are_replaced_not_inherited(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        _apply_hostile_git_environment(monkeypatch)
        env = m._supersession_git_env()
        for name, value in env.items():
            if name.upper().startswith("GIT"):
                assert value == m._SUPERSESSION_GIT_HERMETIC_ENV[name]
                assert value != _HOSTILE_GIT_ENVIRONMENT.get(name)

    def test_every_git_name_present_is_a_constructed_hermetic_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        _apply_hostile_git_environment(monkeypatch)
        env = m._supersession_git_env()
        git_names = {name for name in env if name.upper().startswith("GIT")}
        assert git_names == set(m._SUPERSESSION_GIT_HERMETIC_ENV)
        assert set(env) - git_names <= set(m._SUPERSESSION_GIT_ENV_ALLOWLIST)

    def test_the_hermetic_values_are_constants_never_read_from_the_environment(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A hermetic value taken from `os.environ` would be the operator's
        value wearing a trusted name."""
        import scripts.run_validation as m

        for name in m._SUPERSESSION_GIT_HERMETIC_ENV:
            monkeypatch.setenv(name, "attacker-supplied")
        env = m._supersession_git_env()
        for name, value in m._SUPERSESSION_GIT_HERMETIC_ENV.items():
            assert env[name] == value
            assert env[name] != "attacker-supplied"

    def test_every_invocation_carries_the_hermetic_global_arguments(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        _apply_hostile_git_environment(monkeypatch)
        calls = _capture_git_invocations(monkeypatch)
        m._supersession_git_run(_REPO_ROOT, "rev-parse", "HEAD", context="probe")
        cmd = calls[0]["cmd"]
        assert "--no-replace-objects" in cmd
        assert "--no-lazy-fetch" in cmd
        assert cmd[cmd.index("-c") + 1] == "protocol.allow=never"
        assert cmd.index("rev-parse") == len(cmd) - 2

    def test_the_global_arguments_precede_the_subcommand(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        calls = _capture_git_invocations(monkeypatch)
        m._supersession_git_run(_REPO_ROOT, "rev-parse", "HEAD", context="probe")
        cmd = calls[0]["cmd"]
        assert cmd[:5] == [
            "git",
            "--git-dir",
            str(_worktree_git_dir()),
            "--work-tree",
            str(_REPO_ROOT),
        ]
        assert tuple(cmd[5 : 5 + len(m._SUPERSESSION_GIT_GLOBAL_ARGS)]) == (
            m._SUPERSESSION_GIT_GLOBAL_ARGS
        )

    def test_a_real_subprocess_loads_no_system_or_global_configuration(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Not a mock: a real, read-only `git config --list` under the real
        constructed environment must report configuration from this
        repository's own metadata and from nowhere else. The probe that
        raised this finding showed `C:/Program Files/Git/etc/gitconfig`
        loading; it must not appear here."""
        import scripts.run_validation as m

        _apply_hostile_git_environment(monkeypatch)
        pinned = m._supersession_fixed_git_dir(_REPO_ROOT)
        common = Path(os.path.normpath(str(pinned.parent.parent)))
        completed = m._supersession_git_run(
            _REPO_ROOT, "config", "--list", "--show-origin", "-z", context="probe"
        )
        assert completed.returncode == 0
        origins = _git_config_origins(completed.stdout)
        assert origins, "git reported no configuration at all -- the probe proves nothing"
        files = [origin for origin in origins if origin != "command line:"]
        assert files, "git reported no file-backed configuration -- the probe proves nothing"
        for origin in files:
            assert origin.startswith("file:"), origin
            resolved = Path(os.path.normpath(origin[len("file:") :]))
            assert resolved.is_relative_to(common) or resolved.is_relative_to(pinned), origin

    def test_a_real_subprocess_accepts_the_hermetic_global_arguments(self) -> None:
        """`--no-lazy-fetch` and `-c protocol.allow=never` must be understood
        by the git actually installed here; an unknown option refuses every
        provenance check fail-closed, which is safe but is not a working
        runner."""
        import scripts.run_validation as m

        completed = m._supersession_git_run(_REPO_ROOT, "rev-parse", "HEAD", context="probe")
        assert completed.returncode == 0
        assert len(completed.stdout.decode("ascii", "replace").strip()) == 40

    def test_this_repository_carries_no_refused_configuration_directive(self) -> None:
        import scripts.run_validation as m

        pinned = m._supersession_fixed_git_dir(_REPO_ROOT)
        common = Path(os.path.normpath(str(pinned.parent.parent)))
        m._refuse_redirecting_git_config(pinned, context="probe")
        m._refuse_redirecting_git_config(common, context="probe")

    @pytest.mark.parametrize(
        "body",
        [
            b"[include]\n\tpath = C:/attacker/evil.cfg\n",
            b'[includeIf "gitdir:**"]\n\tpath = C:/attacker/evil.cfg\n',
            b"[ include ]\n\tpath = ../../../attacker.cfg\n",
            b"[INCLUDE]\n\tpath = attacker.cfg\n",
            b"[include] path = attacker.cfg\n",
        ],
    )
    def test_an_include_directive_refuses_without_being_followed(
        self, tmp_path: Path, body: bytes
    ) -> None:
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        (git_dir / "config").write_bytes(body)
        with pytest.raises(HoldoutSupersessionError, match="include"):
            m._supersession_fixed_git_dir(root)

    def test_an_include_directive_is_never_read_from_the_named_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The refusal is on sight. Following the named path -- even to
        report what it holds -- would be the redirection itself."""
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        included = tmp_path / "attacker.cfg"
        included.write_bytes(b"[core]\n\talternateRefsCommand = attacker\n")
        (git_dir / "config").write_bytes(f"[include]\n\tpath = {included}\n".encode())
        opened: list[Path] = []
        real_read_bytes = Path.read_bytes

        def _spy(self: Path) -> bytes:
            opened.append(Path(os.path.normpath(str(self))))
            return real_read_bytes(self)

        monkeypatch.setattr(Path, "read_bytes", _spy)
        with pytest.raises(HoldoutSupersessionError, match="include"):
            m._supersession_fixed_git_dir(root)
        assert Path(os.path.normpath(str(included))) not in opened

    @pytest.mark.parametrize(
        "body",
        [
            b"[core]\n\talternateRefsCommand = attacker\n",
            b"[core]\n\tfsmonitor = C:/attacker/hook.exe\n",
            b"[core]\n\tsshCommand = attacker\n",
            b"[uploadpack]\n\tpackObjectsHook = attacker\n",
            b'[remote "origin"]\n\tpromisor = true\n',
            b"[extensions]\n\tpartialClone = origin\n",
        ],
    )
    def test_a_redirecting_configuration_key_refuses(self, tmp_path: Path, body: bytes) -> None:
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        (git_dir / "config").write_bytes(body)
        with pytest.raises(HoldoutSupersessionError, match="configuration"):
            m._supersession_fixed_git_dir(root)

    def test_an_ordinary_repository_configuration_is_accepted(self, tmp_path: Path) -> None:
        """The refusals must be narrow enough to accept this project's own
        shape of configuration."""
        import scripts.run_validation as m

        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        (git_dir / "config").write_bytes(
            b"[core]\n\trepositoryformatversion = 0\n\tautocrlf = false\n"
            b'[remote "origin"]\n\turl = https://example.invalid/repo.git\n'
            b'[branch "master"]\n\tremote = origin\n'
        )
        assert m._supersession_fixed_git_dir(root) == git_dir

    def test_a_linked_worktree_per_worktree_configuration_is_checked_too(
        self, tmp_path: Path
    ) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, git_dir = _make_linked_worktree(project, common=common)
        (git_dir / "config.worktree").write_bytes(b"[include]\n\tpath = attacker.cfg\n")
        with pytest.raises(HoldoutSupersessionError, match="include"):
            m._supersession_fixed_git_dir(root)

    def test_the_common_configuration_of_a_linked_worktree_is_checked_too(
        self, tmp_path: Path
    ) -> None:
        import scripts.run_validation as m

        project = tmp_path / "project"
        common = _make_common_git_dir(project)
        _populate_object_store(common / "objects")
        root, _ = _make_linked_worktree(project, common=common)
        (common / "config").write_bytes(b"[core]\n\talternateRefsCommand = attacker\n")
        with pytest.raises(HoldoutSupersessionError, match="configuration"):
            m._supersession_fixed_git_dir(root)


def _count_lstat_calls(monkeypatch: pytest.MonkeyPatch) -> dict[str, int]:
    """Counts every non-following stat the confinement walk takes, keyed by
    the normalised path it was taken of."""
    counts: dict[str, int] = {}
    real_lstat = Path.lstat

    def _counting(self: Path) -> os.stat_result:
        key = os.path.normpath(str(self))
        counts[key] = counts.get(key, 0) + 1
        return real_lstat(self)

    monkeypatch.setattr(Path, "lstat", _counting)
    return counts


class TestRedirectionWalkObservationCoherence:
    """Codex Astra I-3 (the half that *is* closable): every path the
    confinement walk judges is judged from one single non-following
    observation.

    The defect was two: the first `lstat` decided "not a redirection" and a
    second, later `lstat` decided "this is a directory, enumerate it" while
    looking only at the mode. A directory swapped for a junction between the
    two satisfied both -- a junction reports `S_ISDIR` -- and the
    enumeration then followed it. One observation cannot disagree with
    itself."""

    def test_each_walked_path_is_observed_exactly_once(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        objects = _populate_object_store(tmp_path / "objects")
        counts = _count_lstat_calls(monkeypatch)
        m._refuse_redirection_in_tree(objects, context="probe", what="git object store")
        assert counts, "the walk observed nothing at all"
        assert max(counts.values()) == 1, {
            path: count for path, count in counts.items() if count > 1
        }

    def test_the_directory_decision_comes_from_the_checked_observation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A stat result carrying the reparse attribute is refused even when
        its mode says `S_ISDIR` -- which is exactly what a Windows directory
        junction reports. If the directory decision were taken from a later,
        unchecked stat, this tree would be enumerated instead."""
        import scripts.run_validation as m

        objects = tmp_path / "objects"
        (objects / "pack").mkdir(parents=True)
        target = objects / "pack"
        real_lstat = Path.lstat

        def _reparse_for_target(self: Path) -> os.stat_result:
            info = real_lstat(self)
            if os.path.normpath(str(self)) != os.path.normpath(str(target)):
                return info
            fields = list(info)
            return os.stat_result(
                fields,
                {
                    "st_file_attributes": (
                        getattr(info, "st_file_attributes", 0) | m._FILE_ATTRIBUTE_REPARSE_POINT
                    ),
                    "st_reparse_tag": 0,
                },
            )

        monkeypatch.setattr(Path, "lstat", _reparse_for_target)
        with pytest.raises(HoldoutSupersessionError, match="reparse point"):
            m._refuse_redirection_in_tree(objects, context="probe", what="git object store")

    def test_the_walk_never_enumerates_a_path_it_did_not_observe(self) -> None:
        import inspect

        import scripts.run_validation as m

        source = inspect.getsource(m._refuse_redirection_in_tree)
        assert "os.listdir" not in source
        assert ".resolve()" not in source
        assert "follow_symlinks=True" not in source

    def test_the_residual_concurrent_replacement_boundary_is_stated(self) -> None:
        """The gap between a completed walk and the git subprocess that
        consumes the same paths cannot be closed in portable Python, so it is
        named in the module rather than papered over."""
        import scripts.run_validation as m

        boundary = m._SUPERSESSION_CONFINEMENT_THREAT_BOUNDARY
        assert isinstance(boundary, str)
        lowered = boundary.lower()
        for phrase in ("concurrent", "same-user", "object id", "not closed"):
            assert phrase in lowered, phrase


class TestSupersessionBlobObjectIdAuthentication:
    """Codex Astra I-3 (the mitigation that *is* sound): the runner hashes
    every blob it reads and refuses unless the bytes hash to the object id
    it asked for.

    Git does not do this for the caller. A `git cat-file blob <oid>` against
    a loose object whose content has been replaced returns the replacement
    without complaint, so "git authenticates the object id" is not a claim
    this runner may rest on. Hashing the answer here makes an object store
    that was redirected *after* the confinement walk unable to answer a
    verified object id with anything but that object id's real bytes."""

    @staticmethod
    def _oid(payload: bytes, *, sha256: bool = False) -> str:
        framed = b"blob " + str(len(payload)).encode("ascii") + b"\x00" + payload
        return (
            hashlib.sha256(framed).hexdigest()
            if sha256
            else hashlib.sha1(framed).hexdigest()  # noqa: S324
        )

    def test_authentic_blob_bytes_are_returned(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import scripts.run_validation as m

        payload = b"authentic bytes\n"
        oid = self._oid(payload)
        monkeypatch.setattr(m, "_supersession_git", lambda *a, **k: payload)
        assert m._supersession_git_cat_blob(_REPO_ROOT, oid, context="probe") == payload

    def test_a_sha256_object_id_is_authenticated_too(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import scripts.run_validation as m

        payload = b"authentic bytes\n"
        oid = self._oid(payload, sha256=True)
        monkeypatch.setattr(m, "_supersession_git", lambda *a, **k: payload)
        assert m._supersession_git_cat_blob(_REPO_ROOT, oid, context="probe") == payload

    def test_bytes_that_do_not_hash_to_the_requested_object_id_refuse(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The exact tampered-object-store answer git itself hands back
        without complaint."""
        import scripts.run_validation as m

        oid = self._oid(b"authentic bytes\n")
        monkeypatch.setattr(m, "_supersession_git", lambda *a, **k: b"TAMPERED\n")
        with pytest.raises(HoldoutSupersessionError, match="hash to that object id"):
            m._supersession_git_cat_blob(_REPO_ROOT, oid, context="probe")

    def test_an_object_id_of_an_unknown_width_refuses(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        monkeypatch.setattr(m, "_supersession_git", lambda *a, **k: b"x")
        with pytest.raises(HoldoutSupersessionError, match="object id"):
            m._supersession_git_cat_blob(_REPO_ROOT, "a" * 50, context="probe")

    def test_the_artifact_provenance_check_authenticates_its_blob(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        blob = b"whatever bytes\n"
        oid = self._oid(blob)

        def _responder(cmd: list[str]) -> bytes:
            subcommand = cmd[len(m._SUPERSESSION_GIT_GLOBAL_ARGS) + 5]
            if subcommand == "rev-parse":
                return _TEST_HEAD_COMMIT.encode() + b"\n"
            if subcommand == "ls-tree":
                return b"100644 blob " + oid.encode() + b"\tscripts/run_validation.py\x00"
            if subcommand == "cat-file":
                return b"NOT THE AUTHENTIC BYTES\n"
            raise AssertionError(f"unexpected git subcommand {subcommand!r}")

        _capture_git_invocations(monkeypatch, responder=_responder)
        with pytest.raises(HoldoutSupersessionError, match="hash to that object id"):
            m._git_trusted_artifact_provenance("scripts/run_validation.py", blob)

    def test_the_real_repository_blob_authenticates(self) -> None:
        """Reality check: this repository's own tracked blobs must pass, or
        the authentication is refusing the project rather than an attack."""
        relative = _tracked_unmodified_relative_path()
        provenance = _git_trusted_artifact_provenance(
            relative, (_REPO_ROOT / relative).read_bytes()
        )
        assert provenance.tracked_at_head is True
        assert provenance.identical_to_head is True


class TestRedirectionWalkBoundedEnumeration:
    """Codex Astra M-1: the entry budget is enforced *during* enumeration.

    `sorted(os.listdir(current))` reads and sorts a whole directory before
    the counter ever sees it, so a directory with a hundred million entries
    is fully materialised by the very check whose bound exists to refuse
    it. The walk streams instead, and refuses the moment the remaining
    budget is exceeded."""

    def test_the_walk_never_materialises_a_directory_with_os_listdir(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        def _forbidden(*args: object, **kwargs: object) -> list[str]:
            raise AssertionError("the confinement walk must never call os.listdir")

        monkeypatch.setattr(m.os, "listdir", _forbidden)
        objects = _populate_object_store(tmp_path / "objects")
        m._refuse_redirection_in_tree(objects, context="probe", what="git object store")

    def test_enumeration_stops_as_soon_as_the_budget_is_exceeded(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The bound is not allowed to be reached by first reading the whole
        directory: the number of entries actually pulled from the filesystem
        stays within a small constant of the budget itself."""
        import scripts.run_validation as m

        monkeypatch.setattr(m, "_SUPERSESSION_REDIRECTION_WALK_MAX_ENTRIES", 8)
        wide = tmp_path / "objects" / "ab"
        wide.mkdir(parents=True)
        for index in range(400):
            (wide / f"{index:038x}").write_bytes(b"loose\n")
        pulled = 0
        real_scandir = m.os.scandir

        def _counting_scandir(path):
            nonlocal pulled
            for entry in real_scandir(path):
                pulled += 1
                yield entry

        monkeypatch.setattr(m.os, "scandir", _counting_scandir)
        with pytest.raises(HoldoutSupersessionError, match="too many entries"):
            m._refuse_redirection_in_tree(
                tmp_path / "objects", context="probe", what="git object store"
            )
        assert pulled > 0, "the walk never enumerated anything -- the bound proves nothing"
        assert pulled <= m._SUPERSESSION_REDIRECTION_WALK_MAX_ENTRIES + 2, pulled

    def test_the_budget_still_refuses_rather_than_truncating(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import scripts.run_validation as m

        monkeypatch.setattr(m, "_SUPERSESSION_REDIRECTION_WALK_MAX_ENTRIES", 5)
        root = tmp_path / "repo"
        git_dir = _make_plain_checkout(root)
        for index in range(12):
            (git_dir / "objects" / "ab" / f"{index:038x}").write_bytes(b"loose\n")
        with pytest.raises(HoldoutSupersessionError, match="too many entries"):
            m._supersession_fixed_git_dir(root)

    def test_a_clean_store_well_inside_the_budget_is_still_accepted(self, tmp_path: Path) -> None:
        import scripts.run_validation as m

        objects = _populate_object_store(tmp_path / "objects")
        m._refuse_redirection_in_tree(objects, context="probe", what="git object store")
