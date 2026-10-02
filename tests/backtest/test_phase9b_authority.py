"""Synthetic authority fixtures and boundary-local, zero-I/O denial proofs."""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from pydantic import RootModel

from tests.backtest.test_phase9b_policy import committed_policy
from tradebot.automation.models import canonical_json_bytes
from tradebot.backtest.phase9b_authority import (
    Phase9BAuthorityContext,
    Phase9BDataError,
    Phase9BDevelopmentDataAuthority,
    Phase9BDevelopmentDataCapability,
    require_development_data_authority,
)
from tradebot.backtest.phase9b_custody import (
    PathOperations,
    preflight_phase9b_dataset,
    validate_manifest_metadata_and_paths,
    validate_phase9b_custody,
)
from tradebot.backtest.phase9b_dataset import (
    open_and_validate_phase9b_bars,
    seal_phase9b_dataset_manifest,
)
from tradebot.backtest.phase9b_models import Phase9BOperation as Op


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def canonical(value: object) -> bytes:
    return canonical_json_bytes(RootModel[object](value))


def utc(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


SLOTS = (
    (utc("2021-01-04T14:30:00Z"), utc("2021-01-04T14:45:00Z")),
    (utc("2025-07-31T19:45:00Z"), utc("2025-07-31T20:00:00Z")),
)
CUSTODY_OPS = (
    Op.CUSTODY_PREFLIGHT,
    Op.CUSTODY_MANIFEST_VALIDATE,
    Op.CUSTODY_OPEN_RAW,
    Op.CUSTODY_SEAL_MANIFEST,
)
EXECUTION_OPS = (Op.PREFLIGHT, Op.CUSTODY_PREFLIGHT, Op.CUSTODY_MANIFEST_VALIDATE, Op.SEAL)
TASK_3_EXECUTION_OPS = (
    Op.LEDGER_APPEND,
    Op.RECEIPT_READ,
    Op.RECEIPT_BOUND_FILES,
    Op.CACHE_READ,
)


class SyntheticCalendar:
    def __init__(self, slots: tuple = SLOTS) -> None:
        self.slots = slots
        self.calls = 0

    def expected_intervals(self, symbol, timeframe, start, end):
        self.calls += 1
        if symbol != "SPY" or timeframe.amount != 15:
            pytest.fail("wrong calendar request")
        return self.slots


def row(slot=SLOTS[0], **changes):
    return {
        "symbol": "SPY",
        "timeframe": "15min",
        "start": slot[0].strftime("%Y-%m-%dT%H:%M:%SZ"),
        "end": slot[1].strftime("%Y-%m-%dT%H:%M:%SZ"),
        "open": 100,
        "high": 102,
        "low": 98,
        "close": 101,
        "volume": 0,
        "is_partial": False,
    } | changes


def raw_rows(*rows):
    return b"".join(canonical(item) for item in rows)


class Fixture:
    """Only temporary synthetic files; no repository dataset is inspected."""

    def __init__(self, root: Path, raw: bytes | None = None, slots=SLOTS) -> None:
        self.root = root
        self.input = root / "data" / "phase9b" / "development"
        self.input.mkdir(parents=True, exist_ok=True)
        self.output = root / "reports" / "phase9b" / "development-v1"
        self.manifest_path = root / "manifest.json"
        self.path = self.input / "spy-15min.jsonl"
        self.relative = "data/phase9b/development/spy-15min.jsonl"
        self.raw = raw if raw is not None else raw_rows(*(row(slot) for slot in slots))
        self.path.write_bytes(self.raw)
        self.policy = committed_policy()
        self.calendar = SyntheticCalendar(slots)
        self.reads = []
        self.calendar_identity = {
            "name": "synthetic-session-calendar",
            "version": "1",
            "schedule_sha256": sha(canonical([[a, b] for a, b in slots])),
        }
        self.lineage = {
            "status": "known_nonconflicting",
            "provider": "synthetic",
            "export_identity": "synthetic-export-1",
            "convention": "unadjusted",
            "as_of_utc": "2025-07-31T23:59:59Z",
            "source_max_timestamp": "2025-07-31T20:00:00Z",
            "future_dependent": "false",
            "digest": "a" * 64,
        }
        self.provenance = {
            "provider": "synthetic",
            "export_identity": "synthetic-export-1",
            "acquisition": "locally-generated-test-bytes",
            "timestamp_convention": "UTC_interval_start",
            "custody_attestation": "development_only",
            "adjustment_digest": "a" * 64,
            "transform_policy": "identity-no-fill-no-resample",
            "calendar_name": self.calendar_identity["name"],
            "calendar_version": "1",
        }
        self.declared = {
            "relative_path": "spy-15min.jsonl",
            "source_repo_relative_path": self.relative,
            "symbol": "SPY",
            "timeframe": "15min",
            "start": self.policy.development.start,
            "end": self.policy.development.end,
            "first_timestamp": slots[0][0],
            "last_timestamp": slots[-1][0],
            "provenance": self.provenance,
        }
        self.custody, self.custody_context = self.authority()

    def read(self, path):
        self.reads.append(path)
        if path != self.path:
            pytest.fail(f"unexpected raw path {path}")
        return self.raw

    def authority(self, manifest=None, *, mutate=None):
        custody = manifest is None
        bindings = {
            "implementation_candidate_commit": "1" * 40,
            "implementation_tree_sha256": "2" * 64,
            "plan_sha256": "3" * 64,
            "plan_approval_sha256": "4" * 64,
            "governance_bootstrap_commit": "5" * 40,
            "policy_sha256": sha(canonical_json_bytes(self.policy)),
            "dataset_manifest_sha256": None if custody else sha(canonical_json_bytes(manifest)),
            "repository_root": str(self.root),
            "input_root": str(self.input),
            "output_root": str(self.output),
            "manifest_relative_path": "manifest.json",
            "allowed_operations": CUSTODY_OPS if custody else EXECUTION_OPS,
        }
        payload = (
            {
                "authority_kind": "CUSTODY_PREPARATION",
                "declared_inputs": (self.declared,),
                "adjustment_lineage": self.lineage,
                "calendar_identity": self.calendar_identity,
            }
            if custody
            else {
                "authority_kind": "DEVELOPMENT_EXECUTION",
                "dataset_manifest_sha256": bindings["dataset_manifest_sha256"],
                "custody_authority_sha256": manifest.custody_authority_sha256,
            }
        )
        value = {
            "schema_version": 1,
            "namespace": "phase9b-spy-redesign-v1",
            "context": bindings,
            "payload": payload,
            "status": "AUTHORIZED",
            "user_reply_verbatim": "yes",
            "expires_at_utc": "2099-01-01T00:00:00Z",
            "gate_a": False,
            "gate_b": False,
            "paper": False,
            "live": False,
        }
        if mutate:
            mutate(value)
        raw = canonical(value)
        cap = Phase9BDevelopmentDataCapability(
            raw_authority_bytes=raw, expected_artifact_sha256=sha(raw)
        )
        context = Phase9BAuthorityContext(**bindings, authority_sha256=sha(raw))
        return cap, context

    def seal(self):
        return seal_phase9b_dataset_manifest(
            authority=self.custody,
            authority_context=self.custody_context,
            policy=self.policy,
            calendar=self.calendar,
            read_data_bytes=self.read,
            path_ops=PathOperations.system(),
        )

    def prepare(self):
        manifest = self.seal()
        return self.prepare_manifest(manifest)

    def prepare_manifest(self, manifest):
        self.manifest_path.write_bytes(canonical_json_bytes(manifest))
        capability, context = self.authority(manifest)
        dataset = preflight_phase9b_dataset(
            authority=capability,
            authority_context=context,
            manifest_path=self.manifest_path,
            input_root=self.input,
            output_root=self.output,
            policy=self.policy,
            read_manifest_bytes=Path.read_bytes,
        )
        self.reads.clear()
        return capability, context, dataset


BOUNDARIES = ("custody", "preflight", "manifest_metadata", "custody_manifest_seal", "raw_loader")
FAILURES = (
    "missing",
    "forged",
    "byte_tampered",
    "expired",
    "path_mismatched",
    "implementation_candidate_mismatched",
    "policy_mismatched",
    "dataset_mismatched",
    "operation_mismatched",
    "malformed",
    "duplicate_key",
    "noncanonical",
    "plan_mismatched",
    "approval_mismatched",
    "unsafe_capability",
    "unsafe_context",
)


def invoke(boundary, fixture, capability, context, dataset, *, reader, path_ops):
    common = dict(authority=capability, authority_context=context, policy=fixture.policy)
    if boundary == "custody":
        return validate_phase9b_custody(
            **common,
            manifest_path=fixture.manifest_path,
            input_root=fixture.input,
            output_root=fixture.output,
            read_manifest_bytes=reader,
            path_ops=path_ops,
        )
    if boundary == "preflight":
        return preflight_phase9b_dataset(
            **common,
            manifest_path=fixture.manifest_path,
            input_root=fixture.input,
            output_root=fixture.output,
            read_manifest_bytes=reader,
        )
    if boundary == "manifest_metadata":
        return validate_manifest_metadata_and_paths(
            **common,
            manifest=dataset.manifest,
            input_root=fixture.input,
            path_ops=path_ops,
        )
    if boundary == "custody_manifest_seal":
        return seal_phase9b_dataset_manifest(
            **common,
            calendar=fixture.calendar,
            read_data_bytes=reader,
            path_ops=path_ops,
        )
    if boundary == "raw_loader":
        return open_and_validate_phase9b_bars(
            **common,
            dataset=dataset,
            calendar=fixture.calendar,
            read_data_bytes=reader,
        )
    pytest.fail("unknown boundary")


def corrupt(capability, context, case):
    if case == "missing":
        return None, context
    if case == "unsafe_capability":
        return capability.model_copy(update={"raw_authority_bytes": "not bytes"}), context
    if case == "unsafe_context":
        return capability, context.model_copy(update={"allowed_operations": ("RUN",)})
    value = json.loads(capability.raw_authority_bytes)
    if case == "forged":
        value["user_reply_verbatim"] = "no"
    elif case == "expired":
        value["expires_at_utc"] = "2000-01-01T00:00:00Z"
    elif case == "operation_mismatched":
        value["context"]["allowed_operations"] = ["REVIEW_IMPLEMENTATION"]
    elif case.endswith("mismatched"):
        field = {
            "path_mismatched": "input_root",
            "implementation_candidate_mismatched": "implementation_candidate_commit",
            "policy_mismatched": "policy_sha256",
            "dataset_mismatched": "dataset_manifest_sha256",
            "plan_mismatched": "plan_sha256",
            "approval_mismatched": "plan_approval_sha256",
        }[case]
        replacement = (
            str(Path(context.input_root).parent / "other")
            if field == "input_root"
            else ("f" * (40 if "commit" in field else 64))
        )
        return capability, context.model_copy(update={field: replacement})
    raw = canonical(value)
    if case == "malformed":
        raw = b"["
    elif case == "duplicate_key":
        raw = raw.replace(b'"schema_version":1', b'"schema_version":1,"schema_version":1')
    elif case == "noncanonical":
        raw += b" "
    elif case == "byte_tampered":
        raw += b"!"
    changed = Phase9BDevelopmentDataCapability(
        raw_authority_bytes=raw,
        expected_artifact_sha256=(
            capability.expected_artifact_sha256 if case == "byte_tampered" else sha(raw)
        ),
    )
    return changed, context


@pytest.mark.parametrize("boundary", BOUNDARIES)
@pytest.mark.parametrize("case", FAILURES)
def test_each_boundary_denies_before_downstream_io(tmp_path, boundary, case):
    fixture = Fixture(tmp_path)
    capability, context, dataset = fixture.prepare()
    if boundary == "custody_manifest_seal":
        capability, context = fixture.custody, fixture.custody_context
    capability, context = corrupt(capability, context, case)
    calls = Counter(
        {
            key: 0
            for key in (
                "open",
                "stat",
                "resolve",
                "hash",
                "parse",
                "lock",
                "cache",
                "subprocess",
                "runner",
                "report",
            )
        }
    )

    def denied(name):
        def call(*args, **kwargs):
            calls[name] += 1
            pytest.fail(f"unauthorized downstream {name}")

        return call

    with (
        patch.object(Path, "lstat", denied("stat")),
        patch.object(Path, "stat", denied("stat")),
        patch.object(Path, "resolve", denied("resolve")),
        patch.object(Path, "open", denied("open")),
        patch("tradebot.backtest.phase9b_custody._parse_manifest", denied("parse")),
        patch("tradebot.backtest.phase9b_dataset._parse_rows", denied("parse")),
        patch("tradebot.backtest.phase9b_dataset._source_digest", denied("hash")),
    ):
        with pytest.raises(Phase9BDataError, match="BLOCKED_AUTHORITY") as caught:
            invoke(
                boundary,
                fixture,
                capability,
                context,
                dataset,
                reader=denied("open"),
                path_ops=PathOperations.system(),
            )
        if caught.value.code != "BLOCKED_AUTHORITY" or any(calls.values()):
            pytest.fail(f"wrong denial or nonzero I/O: {caught.value.code}, {calls}")


@pytest.mark.parametrize("boundary", BOUNDARIES)
def test_each_boundary_valid_authority_positive_control(tmp_path, boundary):
    fixture = Fixture(tmp_path)
    cap, ctx, dataset = fixture.prepare()
    if boundary == "custody_manifest_seal":
        cap, ctx = fixture.custody, fixture.custody_context
    calls = []
    original = Path.lstat

    def stat(path, *args, **kwargs):
        calls.append("stat")
        return original(path, *args, **kwargs)

    def reader(path):
        calls.append("open")
        return path.read_bytes()

    with patch.object(Path, "lstat", stat):
        result = invoke(
            boundary, fixture, cap, ctx, dataset, reader=reader, path_ops=PathOperations.system()
        )
    if result is None or not calls or calls[0] != "stat":
        pytest.fail(f"missing positive downstream control: {calls}")
    if boundary == "manifest_metadata" and "open" in calls:
        pytest.fail("metadata opened bytes")


def test_forgery_with_recomputed_internal_hash_still_fails_trusted_anchor(tmp_path):
    fixture = Fixture(tmp_path)
    original = fixture.custody
    value = json.loads(original.raw_authority_bytes)
    value["expires_at_utc"] = "2098-01-01T00:00:00Z"
    raw = canonical(value)
    forged = Phase9BDevelopmentDataCapability(
        raw_authority_bytes=raw, expected_artifact_sha256=sha(raw)
    )
    with pytest.raises(Phase9BDataError, match="BLOCKED_AUTHORITY"):
        require_development_data_authority(forged, fixture.custody_context, Op.CUSTODY_PREFLIGHT)


@pytest.mark.parametrize(
    "operation",
    (Op.PREFLIGHT, Op.SEAL, Op.RUN, Op.REPORT, *TASK_3_EXECUTION_OPS),
)
def test_custody_never_grants_execution_even_with_rebound_digest(tmp_path, operation):
    fixture = Fixture(tmp_path)
    cap, ctx = fixture.authority(
        mutate=lambda v: v["context"].update(allowed_operations=(*CUSTODY_OPS, operation))
    )
    with pytest.raises(Phase9BDataError, match="BLOCKED_AUTHORITY"):
        require_development_data_authority(cap, ctx, operation)


@pytest.mark.parametrize("operation", TASK_3_EXECUTION_OPS)
def test_execution_authority_accepts_each_task_3_operation_when_explicitly_pinned(
    tmp_path, operation
):
    fixture = Fixture(tmp_path)
    manifest = fixture.prepare()[2].manifest
    capability, context = fixture.authority(
        manifest,
        mutate=lambda value: value["context"].update(
            allowed_operations=(*EXECUTION_OPS, operation)
        ),
    )

    authority = require_development_data_authority(capability, context, operation)

    assert authority.payload.authority_kind == "DEVELOPMENT_EXECUTION"
    assert operation in authority.context.allowed_operations


@pytest.mark.parametrize("operation", TASK_3_EXECUTION_OPS)
def test_execution_authority_rejects_each_omitted_task_3_operation_before_io(tmp_path, operation):
    fixture = Fixture(tmp_path)
    manifest = fixture.prepare()[2].manifest
    capability, context = fixture.authority(
        manifest,
        mutate=lambda value: value["context"].update(
            allowed_operations=tuple(op for op in EXECUTION_OPS if op != operation)
        ),
    )

    with (
        patch("builtins.open", side_effect=AssertionError("unexpected file open")),
        patch.object(Path, "open", side_effect=AssertionError("unexpected path open")),
        patch.object(Path, "stat", side_effect=AssertionError("unexpected stat")),
        patch.object(Path, "lstat", side_effect=AssertionError("unexpected lstat")),
        pytest.raises(Phase9BDataError, match="BLOCKED_AUTHORITY"),
    ):
        require_development_data_authority(capability, context, operation)


@pytest.mark.parametrize(
    "mutation",
    (
        lambda v: v.update(gate_a=True),
        lambda v: v.update(gate_b=0),
        lambda v: v.update(paper=1),
        lambda v: v.update(live=True),
        lambda v: v.update(schema_version=True),
        lambda v: v.update(expires_at_utc="2000-01-01T00:00:00Z"),
        lambda v: v.update(user_reply_verbatim="Yes"),
        lambda v: v["payload"].update(authority_kind="DEVELOPMENT_EXECUTION"),
    ),
)
def test_strict_artifact_validation_with_matching_external_digest(tmp_path, mutation):
    fixture = Fixture(tmp_path)
    cap, ctx = fixture.authority(mutate=mutation)
    with pytest.raises(Phase9BDataError, match="BLOCKED_AUTHORITY"):
        require_development_data_authority(cap, ctx, Op.CUSTODY_PREFLIGHT)


def test_authority_is_reconstructed_frozen_and_bound(tmp_path):
    fixture = Fixture(tmp_path)
    first = require_development_data_authority(
        fixture.custody, fixture.custody_context, Op.CUSTODY_PREFLIGHT
    )
    second = require_development_data_authority(
        fixture.custody, fixture.custody_context, Op.CUSTODY_PREFLIGHT
    )
    assert isinstance(first, Phase9BDevelopmentDataAuthority)
    assert first == second and first is not second
    assert first.model_config["frozen"] is True
    assert first.expires_at_utc > datetime.now(UTC) + timedelta(days=1)


@pytest.mark.parametrize("boundary", BOUNDARIES)
def test_authentic_artifact_without_requested_operation_has_zero_io(tmp_path, boundary):
    fixture = Fixture(tmp_path)
    _, _, dataset = fixture.prepare()
    requested = {
        "custody": Op.CUSTODY_PREFLIGHT,
        "preflight": Op.PREFLIGHT,
        "manifest_metadata": Op.CUSTODY_MANIFEST_VALIDATE,
        "raw_loader": Op.SEAL,
        "custody_manifest_seal": Op.CUSTODY_SEAL_MANIFEST,
    }[boundary]
    manifest = None if boundary == "custody_manifest_seal" else dataset.manifest
    cap, ctx = fixture.authority(
        manifest,
        mutate=lambda v: v["context"].update(
            allowed_operations=tuple(
                op for op in v["context"]["allowed_operations"] if op != requested
            )
        ),
    )
    with patch.object(Path, "lstat", side_effect=AssertionError("unauthorized stat")):
        with pytest.raises(Phase9BDataError, match="BLOCKED_AUTHORITY"):
            invoke(
                boundary,
                fixture,
                cap,
                ctx,
                dataset,
                reader=lambda p: pytest.fail("unauthorized open"),
                path_ops=PathOperations.system(),
            )


@pytest.mark.parametrize(
    "field",
    (
        "plan_sha256",
        "plan_approval_sha256",
        "governance_bootstrap_commit",
        "implementation_tree_sha256",
        "repository_root",
        "output_root",
    ),
)
def test_independent_context_bindings_cannot_be_replaced_by_artifact_claims(tmp_path, field):
    fixture = Fixture(tmp_path)
    value = json.loads(fixture.custody.raw_authority_bytes)
    value["context"][field] = "f" * (40 if field.endswith("commit") else 64)
    raw = canonical(value)
    cap = Phase9BDevelopmentDataCapability(
        raw_authority_bytes=raw, expected_artifact_sha256=sha(raw)
    )
    # Even an external artifact digest alone cannot replace the independently bound context.
    context = fixture.custody_context.model_copy(update={"authority_sha256": sha(raw)})
    with pytest.raises(Phase9BDataError, match="BLOCKED_AUTHORITY"):
        require_development_data_authority(cap, context, Op.CUSTODY_PREFLIGHT)


@pytest.mark.parametrize(
    "boundary,missing",
    (
        ("custody", Op.CUSTODY_MANIFEST_VALIDATE),
        ("preflight", Op.CUSTODY_PREFLIGHT),
        ("preflight", Op.CUSTODY_MANIFEST_VALIDATE),
        ("raw_loader", Op.CUSTODY_MANIFEST_VALIDATE),
        ("custody_manifest_seal", Op.CUSTODY_OPEN_RAW),
    ),
)
def test_composite_boundary_authenticates_all_required_operations_before_io(
    tmp_path, boundary, missing
):
    fixture = Fixture(tmp_path)
    _, _, dataset = fixture.prepare()
    manifest = None if boundary == "custody_manifest_seal" else dataset.manifest
    cap, ctx = fixture.authority(
        manifest,
        mutate=lambda v: v["context"].update(
            allowed_operations=tuple(
                op for op in v["context"]["allowed_operations"] if op != missing
            )
        ),
    )
    with (
        patch.object(Path, "lstat", side_effect=AssertionError("stat before full authorization")),
        patch(
            "tradebot.backtest.phase9b_custody._checked_policy",
            side_effect=AssertionError("policy hash/parse before full authorization"),
        ),
        patch(
            "tradebot.backtest.phase9b_dataset._checked_policy",
            side_effect=AssertionError("dataset policy hash/parse before full authorization"),
        ),
    ):
        with pytest.raises(Phase9BDataError, match="BLOCKED_AUTHORITY"):
            invoke(
                boundary,
                fixture,
                cap,
                ctx,
                dataset,
                reader=lambda p: pytest.fail("open before full authorization"),
                path_ops=PathOperations.system(),
            )
