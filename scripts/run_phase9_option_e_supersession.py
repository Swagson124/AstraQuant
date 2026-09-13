"""Execute the fixed Option E local simulated backtests once, after authentication.

Preparation preserves its fixed scratch directory on every failure. An existing
scratch or output directory refuses a new invocation. The authenticated executor
owns the durable one-pass markers and independently repeats authority checks.
Path checks use the bound runner's non-following guards; its documented residual
concurrent same-user directory-replacement boundary also applies here.
"""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from types import MappingProxyType
from typing import Any, NamedTuple

# Direct Windows script execution and multiprocessing spawn both need the
# repository package on sys.path. Importing this module never starts a pass.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).absolute().parents[1]))

from scripts import run_validation as rv

EXPECTED_REBIND_SHA256 = "5dd548bd6661ef4f5bf91e7d212b9cecc8e321da34c490282ba4ac77e46a9ca6"
_MANIFEST_FILE_SHA256 = "bd01cbe0ea85a61ab8aed94eaa3de06297de52cb7330473c1fcc723187d8e5bd"
_ROOT = Path(__file__).absolute().parents[1]
_RECORD = "reports/phase9/task8_option_e_supersession_record.json"
_MANIFEST = "data/task8-authorized-2026-08-22-v2/dataset_manifest.json"
_OUTPUT = "data/phase9-option-e-output"
_WORK = "data/phase9-option-e-work"


class DriverError(rv.HoldoutSupersessionError):
    """A fixed input, scope, or freshness check refused preparation."""


class _PlannedRun(NamedTuple):
    """One authenticated identity and its frozen materialization DTOs."""

    key: rv.ValidationRunKey
    candidate: rv.ParameterCandidate
    strategy: rv.StrategyConfig
    fold: rv.ValidationFold


def _path(relative: str) -> Path:
    """Confine a fixed lexical path, including every repository ancestor."""
    rv._refuse_redirection_in_every_component(_ROOT)
    return rv._supersession_fixed_repo_path(_ROOT, relative)


def _require_absent(path: Path) -> None:
    """Refuse every existing leaf, including empty directories and links."""
    rv._refuse_redirection_in_every_component(path)
    if rv._refuse_symlink_or_reparse_component(path) is not None:
        raise DriverError(f"{path}: namespace must be absent for a fresh one-pass execution")


def _mapping(value: object, label: str) -> Mapping[str, Any]:
    """Require an authenticated seal subsection to be a mapping."""
    if not isinstance(value, Mapping):
        raise DriverError(f"{label}: malformed authenticated seal mapping")
    return value


def _plan(
    authority: rv.HoldoutSupersessionExecutionAuthority,
    policy: rv.ValidationConfig,
    provenance: rv.BacktestRunProvenance,
) -> tuple[_PlannedRun, ...]:
    """Rebuild only sealed candidates and folds; never select or optimize."""
    rv._verify_reconstruction_matches_prepared_record(
        authority.prepared_record, authority.reconstructed
    )
    seal = authority.seal_payload
    if (
        seal.get("validation_policy_sha256") != rv._SUPERSESSION_VALIDATION_POLICY_SHA256
        or seal.get("dataset_manifest_sha256") != rv._SUPERSESSION_DATASET_MANIFEST_SHA256
        or seal.get("required_cost_multipliers") != list(policy.required_cost_multipliers)
        or seal.get("diagnostic_cost_multipliers") != list(policy.diagnostic_cost_multipliers)
    ):
        raise DriverError("authenticated seal and fixed input identities disagree")
    raw_folds = seal.get("fold_plan")
    if not isinstance(raw_folds, list) or not raw_folds:
        raise DriverError("authenticated seal has no fold DTOs")
    folds = tuple(rv.ValidationFold.model_validate(value) for value in raw_folds)
    folds_by_index = {fold.index: fold for fold in folds}
    if len(folds_by_index) != len(folds):
        raise DriverError("authenticated fold indices must be unique")
    entries = _mapping(seal.get("strategies"), "strategies")
    strategies = {strategy.name: strategy for strategy in provenance.strategy_configs}
    required_names = {item.run_key.strategy_name for item in authority.reconstructed}
    if (
        set(strategies) != required_names
        or set(entries) != required_names
        or len(strategies) != len(provenance.strategy_configs)
    ):
        raise DriverError("runtime strategies must match the exact authenticated scope")
    candidates = {
        name: rv.ParameterCandidate.model_validate(_mapping(entry, name).get("selected_candidate"))
        for name, entry in entries.items()
    }
    planned: list[_PlannedRun] = []
    for item in authority.reconstructed:
        key = rv.ValidationRunKey.model_validate(item.run_key.model_dump(mode="python"))
        candidate = candidates[key.strategy_name]
        strategy = strategies[key.strategy_name]
        fold = folds_by_index.get(item.fold_index)
        if not re.fullmatch(r"[a-z][a-z0-9_]*", strategy.name):
            raise DriverError("strategy name must be a confined filename component")
        if (
            fold is None
            or fold.kind != "final_holdout"
            or rv._fold_sha256(fold) != key.fold_sha256
            or fold.train_start != policy.canonical_anchor
            or (fold.score_start, fold.score_end) != (key.score_start, key.score_end)
            or (key.replay_start, key.replay_end) != (policy.canonical_anchor, fold.score_end)
            or candidate.candidate_hash != key.candidate_hash
            or candidate.strategy_type != strategy.strategy_type
            or key.run_stage != "final_holdout"
            or key.cost_multiplier not in (1, 2, 3)
            or key.validation_policy_sha256 != rv._SUPERSESSION_VALIDATION_POLICY_SHA256
            or key.dataset_manifest_sha256 != rv._SUPERSESSION_DATASET_MANIFEST_SHA256
        ):
            raise DriverError(
                "sealed candidate, fold, window, or identity disagrees with exact key"
            )
        planned.append(_PlannedRun(key, candidate, strategy, fold))
    if len(planned) != 15 or len({item.key.digest for item in planned}) != 15:
        raise DriverError("preparation requires exactly 15 unique authenticated run keys")
    return tuple(planned)


def run_once(rebind_sha256: str) -> tuple[rv.SupersessionRunResult, ...]:
    """Authenticate, materialize and validate all 15 inputs, then execute once.

    No caller can change paths, scope, workers, or execution semantics. The
    returned results retain the executor's authority and exposure disclosure.
    """
    if rebind_sha256 != EXPECTED_REBIND_SHA256:
        raise DriverError("independently delivered rebind SHA256 must match the fixed approval")
    output_root = _path(_OUTPUT)
    work_root = _path(_WORK)
    _require_absent(output_root)
    _require_absent(work_root)
    record_path = _path(_RECORD)
    authority = rv.authorize_holdout_supersession_execution(
        holdout_supersession_record_path=record_path,
        expected_rebind_artifact_sha256=rebind_sha256,
        manifest_sha256=rv._SUPERSESSION_DATASET_MANIFEST_SHA256,
        validation_policy_sha256=rv._SUPERSESSION_VALIDATION_POLICY_SHA256,
        worker_count=14,
        current_engine_version=rv._SUPERSESSION_TARGET_ENGINE_VERSION,
    )

    # Everything below is downstream of authenticated authority, including
    # every access to seal-derived DTOs and to the fixed historical inputs.
    policy_path = _path("config/validation.yaml")
    manifest_path = _path(_MANIFEST)
    runtime_dir = _path("config")
    backtest_path = _path("config/backtest.yaml")
    rv._refuse_redirection_in_tree(runtime_dir, context="Option E", what="runtime configuration")
    policy = rv._load_validation_config(policy_path)
    if (
        rv._policy_sha256(policy) != rv._SUPERSESSION_VALIDATION_POLICY_SHA256
        or policy.worker_count != 14
        or tuple(policy.required_cost_multipliers) != (1, 2)
        or tuple(policy.diagnostic_cost_multipliers) != (3,)
        or rv._engine_version() != rv._SUPERSESSION_TARGET_ENGINE_VERSION
    ):
        raise DriverError("fixed validation policy, workers, costs, or engine identity mismatch")
    if hashlib.sha256(manifest_path.read_bytes()).hexdigest() != _MANIFEST_FILE_SHA256:
        raise DriverError("fixed canonical v2 manifest file hash mismatch")
    manifest = rv._load_dataset_manifest(manifest_path)
    if rv._manifest_sha256(manifest) != rv._SUPERSESSION_DATASET_MANIFEST_SHA256:
        raise DriverError("fixed canonical v2 dataset identity mismatch")
    base = rv._load_backtest_config(backtest_path)
    provenance = rv._load_provenance(runtime_dir)
    planned = _plan(authority, policy, provenance)

    _require_absent(work_root)
    work_root.mkdir(parents=True, exist_ok=False)
    manifest = rv._snapshot_dataset_source_files(manifest, work_root / "dataset-snapshot")
    requests: dict[str, rv.ValidationRunRequest] = {}
    for item in planned:
        request = rv._build_request(
            strategy_name=item.strategy.name,
            candidate=item.candidate,
            fold=item.fold,
            run_stage="final_holdout",
            window_start=policy.canonical_anchor,
            window_end=item.fold.score_end,
            cost_multiplier=item.key.cost_multiplier,
            base_backtest_config=base,
            strategy_config=item.strategy,
            dataset_manifest=manifest,
            policy_sha256=rv._SUPERSESSION_VALIDATION_POLICY_SHA256,
            manifest_sha256=rv._SUPERSESSION_DATASET_MANIFEST_SHA256,
            source_config_dir=runtime_dir,
            work_dir=work_root,
            score_start=item.fold.score_start,
            score_end=item.fold.score_end,
        )
        if request.run_key != item.key:
            raise DriverError("materialized request differs from the exact authenticated run key")
        requests[item.key.digest] = request

    # Revalidate the whole completed batch before the first marker-capable
    # call, catching earlier input drift during later materialization too.
    rv._refuse_redirection_in_tree(work_root, context="Option E", what="materialized inputs")
    complete = MappingProxyType(
        {
            digest: rv.ValidationRunRequest.model_validate(
                rv._exact_model_fields(request, rv.ValidationRunRequest)
            )
            for digest, request in requests.items()
        }
    )

    def lookup(key: rv.ValidationRunKey) -> rv.ValidationRunRequest:
        """Return an already-complete exact request; perform no I/O or building."""
        request = complete.get(key.digest)
        if request is None or request.run_key != key:
            raise DriverError("executor requested an identity outside the exact prepared set")
        return request

    _require_absent(output_root)
    runner = rv.ValidationRunner(output_root / "runs-store", max_workers=14)
    return rv.execute_holdout_supersession(
        holdout_supersession_record_path=record_path,
        expected_rebind_artifact_sha256=rebind_sha256,
        manifest_sha256=rv._SUPERSESSION_DATASET_MANIFEST_SHA256,
        validation_policy_sha256=rv._SUPERSESSION_VALIDATION_POLICY_SHA256,
        worker_count=14,
        current_engine_version=rv._SUPERSESSION_TARGET_ENGINE_VERSION,
        build_request=lookup,
        runner=runner,
        output_dir=output_root,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Require the independently supplied exact digest; expose no other options."""
    parser = argparse.ArgumentParser(prog="run_phase9_option_e_supersession", allow_abbrev=False)
    parser.add_argument(
        "--holdout-supersession-rebind-sha256", required=True, choices=(EXPECTED_REBIND_SHA256,)
    )
    args = parser.parse_args(argv)
    run_once(args.holdout_supersession_rebind_sha256)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
