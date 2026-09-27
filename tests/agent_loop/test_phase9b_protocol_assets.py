"""Task 17 governance contracts; committed plan P is the independent oracle."""

from __future__ import annotations

import ast
import hashlib
import importlib
import json
import re
import stat
import subprocess
from copy import deepcopy
from functools import lru_cache
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import RootModel, ValidationError

from tradebot.automation.artifacts import ArtifactConflictError, _write_once
from tradebot.automation.context import build_context_packet, validate_context_packet
from tradebot.automation.models import (
    ModelBudget,
    ModelRouting,
    SliceManifest,
    canonical_json_bytes,
)

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = "d8de0f4d5701b891cc504fbfd81a70b5cdd978ec"
SPECIFICATION = "e5dfa8142e3bf2c5d4dec89bdd7002da910b186a"
PLAN = "docs/superpowers/plans/2026-09-26-phase-9b-spy-redesign-validation-plan.md"
APPROVAL = "reports/phase9b/phase9b_plan_approval.json"
MANIFEST = "automation/manifests/phase-9b-implementation.json"
MODULE = "src/tradebot/automation/phase9b_governance.py"


@lru_cache
def committed(path: str) -> bytes:
    return subprocess.run(
        ["git", "show", f"{PACKAGE}:{path}"], cwd=ROOT, check=True, capture_output=True
    ).stdout


@pytest.fixture
def governance() -> Any:
    class GovernanceModule:
        def __getattr__(self, name: str) -> Any:
            assert (ROOT / MODULE).is_file(), "Task 17 production governance module is absent"
            return getattr(importlib.import_module("tradebot.automation.phase9b_governance"), name)

    return GovernanceModule()


def expected_contract() -> dict[str, Any]:
    text = committed(PLAN).decode("utf-8").split("### Task 17:", 1)[1]
    block = next(
        block
        for block in re.findall(r"```python\n(.*?)```", text, re.S)
        if "implementation_allowed_paths =" in block
    )
    assignments = {
        node.targets[0].id: node.value
        for node in ast.parse(block).body
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
    }
    allowed = list(ast.literal_eval(assignments["implementation_allowed_paths"]))
    allowed.insert(allowed.index("src/tradebot/backtest/phase9b_authority.py"), MODULE)
    manifest = assignments["manifest"]
    assert isinstance(manifest, ast.Dict)
    fields = {ast.literal_eval(key): value for key, value in zip(manifest.keys, manifest.values)}
    return {
        "allowed_paths": allowed,
        "artifact_paths": list(ast.literal_eval(assignments["gate_and_review_paths"])),
        "forbidden_paths": sorted(
            (
                ".env",
                "data/",
                "src/tradebot/brokers/",
                "config/strategies/",
                "reports/phase9/",
                "reports/phase9b/phase9b_cowork_audit.json",
            )
        ),
        **{
            name: ast.literal_eval(fields[name])
            for name in (
                "schema_version",
                "slice_id",
                "gates",
                "invariants",
                "cowork_required",
                "human_only_actions",
            )
        },
    }


def test_manifest_exact_committed_contract_and_one_authorized_path() -> None:
    assert (ROOT / MANIFEST).is_file(), "Task 17 implementation manifest is absent"
    manifest = json.loads((ROOT / MANIFEST).read_bytes())
    for key, expected in expected_contract().items():
        assert json.dumps(manifest[key], separators=(",", ":")) == json.dumps(
            expected, separators=(",", ":")
        ), key
    assert manifest["baseline_commit"] == PACKAGE
    assert manifest["reviewer_criteria"]
    routing = ModelRouting.model_validate(manifest["model_routing"])
    assert routing.claude_implementer == "sonnet"
    assert routing.claude_effort == "high"
    assert routing.codex_effort == "high"
    assert routing.cowork_effort == "max"
    for field in ("implementation_budget", "remediation_budget"):
        budget = ModelBudget.model_validate(manifest[field])
        assert budget.max_turns is None
        assert budget.max_budget_usd is None
    allowed = manifest["allowed_paths"]
    assert len(allowed) == len(set(allowed))
    assert all(not path.endswith("/") and not re.search(r"[?*\[\\]", path) for path in allowed)
    for forbidden in manifest["forbidden_paths"]:
        assert not any(
            path.startswith(forbidden) if forbidden.endswith("/") else path == forbidden
            for path in allowed
        )
    assert "src/tradebot/automation/models.py" not in allowed
    assert "reports/unrelated.json" not in allowed


def test_plan_approval_binds_prior_committed_package_and_exact_yes(governance: Any) -> None:
    approval = governance.load_verified_plan_approval(ROOT / APPROVAL, PACKAGE)
    assert approval.user_reply_verbatim == "yes"
    assert approval.specification_commit == SPECIFICATION
    assert approval.plan_sha256 == hashlib.sha256(committed(PLAN)).hexdigest()
    assert approval.plan_bytes == len(committed(PLAN))
    assert (ROOT / APPROVAL).read_bytes() == canonical_json_bytes(approval)
    assert (
        subprocess.run(
            ["git", "ls-tree", "--name-only", PACKAGE, "--", APPROVAL],
            cwd=ROOT,
            check=True,
            capture_output=True,
        ).stdout
        == b""
    )


def packet_builder(governance: Any) -> Any:
    assert hasattr(governance, "build_phase9b_slice_manifest"), "per-task adapter is missing"
    return governance.build_phase9b_slice_manifest


def task_oracle(task_id: int) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]:
    section = committed(PLAN).decode().split(f"### Task {task_id}:", 1)[1]
    section = section.split("\n### Task ", 1)[0]
    files = section.split("**Files:**", 1)[1].split("**Interfaces:**", 1)[0]
    allowed = re.findall(r"^- (?:Create|Modify)[^`]*`([^`]+)`", files, re.M)
    if task_id == 17:
        allowed.append(MODULE)
    allowed = tuple(path for path in allowed if path not in (MANIFEST, APPROVAL))
    commands = [line[6:-1] for line in section.splitlines() if line.startswith("Run: `")]
    normal = next(
        command for command in reversed(commands) if command.startswith("python -m pytest ")
    )
    optimized = next(
        (command for command in reversed(commands) if command.startswith("python -O -m pytest ")),
        normal.replace("python -m", "python -O -m", 1),
    )
    return allowed, tuple(normal.split()[3:]), tuple(optimized.split()[4:])


@pytest.mark.parametrize("task_id", range(1, 18))
def test_every_implementation_packet_is_generic_valid_exact_and_closed(
    governance: Any, task_id: int
) -> None:
    source_bytes = (ROOT / MANIFEST).read_bytes()
    source = json.loads(source_bytes)
    packet = packet_builder(governance)(task_id)
    assert SliceManifest.model_validate_json(canonical_json_bytes(packet)) == packet
    allowed, normal, optimized = task_oracle(task_id)
    assert packet.allowed_paths == allowed
    assert packet.slice_id == f"{source['slice_id']}-task-{task_id:02d}"
    assert packet.artifact_paths == (
        f"reports/agent-loop/{packet.slice_id}/cowork-audit.json",
        f"reports/agent-loop/{packet.slice_id}/final-result.json",
    )
    assert (
        packet.baseline_commit
        == subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, check=True, capture_output=True, text=True
        ).stdout.strip()
    )
    assert packet.candidate_commit is None
    assert len(packet.gates) == 5
    assert [gate.name for gate in packet.gates] == ["normal", "optimized", "ruff", "black", "diff"]
    assert packet.gates[0].argv[:2] == ("python", "-c")
    assert packet.gates[0].argv[3:] == normal
    assert packet.gates[1].argv[:3] == ("python", "-O", "-c")
    assert packet.gates[1].argv[4:] == optimized
    assert "sys.path.insert(0, 'src')" in packet.gates[0].argv[2]
    assert packet.gates[0].argv[2] == packet.gates[1].argv[3]
    python_paths = tuple(path for path in allowed if path.endswith(".py"))
    assert packet.gates[2].argv == ("python", "-m", "ruff", "check", *python_paths)
    assert packet.gates[3].argv == ("python", "-m", "black", "--check", *python_paths)
    assert packet.gates[4].argv == ("git", "diff", "--check")
    assert all(
        gate.expected_exit_code == 0 and gate.timeout_seconds == 600 for gate in packet.gates
    )
    expected_forbidden = (
        set(source["forbidden_paths"])
        | set(source["allowed_paths"])
        | set(source["artifact_paths"])
        | set(source["requirement_sources"])
        | {MANIFEST, "src/tradebot/automation/models.py"}
    ) - set(allowed)
    assert packet.forbidden_paths == tuple(sorted(expected_forbidden))
    assert not set(allowed) & set(packet.forbidden_paths)
    assert not set(packet.artifact_paths) & set(packet.forbidden_paths)
    assert set(allowed) <= set(source["allowed_paths"])
    assert not any(path.endswith("/") or re.search(r"[?*\[\\]", path) for path in allowed)
    assert packet.human_only_actions == tuple(source["human_only_actions"])
    assert packet.cowork_required is source["cowork_required"] is True
    assert packet.model_routing.model_dump(mode="json") == source["model_routing"]
    assert packet.reviewer_criteria[: len(source["reviewer_criteria"])] == tuple(
        source["reviewer_criteria"]
    )
    assert packet.invariants[: len(source["invariants"])] == tuple(source["invariants"])
    assert hashlib.sha256(source_bytes).hexdigest() in " ".join(packet.invariants)
    for name in ("implementation_budget", "remediation_budget"):
        assert getattr(packet, name).model_dump(mode="json") == source[name]
    assert packet.max_remediation_passes is None
    assert packet.same_finding_limit == source["same_finding_limit"]
    assert MANIFEST in packet.requirement_sources
    assert packet.context_sources[0].path == PLAN
    assert any(
        heading.startswith(f"### Task {task_id}:") for heading in packet.context_sources[0].headings
    )
    assert (ROOT / MANIFEST).read_bytes() == source_bytes


@pytest.mark.parametrize("task_id", range(1, 18))
def test_packet_source_equivalence_round_trip_is_deterministic(
    governance: Any, tmp_path: Path, task_id: int
) -> None:
    builder = packet_builder(governance)
    packet = builder(task_id)
    encoded = canonical_json_bytes(packet)
    assert encoded == canonical_json_bytes(builder(task_id))
    path = tmp_path / "packet.json"
    path.write_bytes(encoded)
    assert governance.load_verified_phase9b_slice_manifest(path, task_id) == packet


@pytest.mark.parametrize("task_id", range(1, 18))
def test_each_adapted_packet_builds_bounded_generic_worker_context(
    governance: Any, tmp_path: Path, task_id: int
) -> None:
    manifest = packet_builder(governance)(task_id)
    plan_path = tmp_path / PLAN
    plan_path.parent.mkdir(parents=True)
    plan_path.write_bytes(committed(PLAN))
    context = build_context_packet(
        tmp_path, manifest, output_root=tmp_path / ".agent-loop" / manifest.slice_id
    )
    validate_context_packet(tmp_path, context)
    assert context.worker_contract == manifest
    assert context.byte_count <= manifest.implementation_budget.max_context_bytes
    assert len(context.excerpts) == 2
    assert context.excerpts[0].heading == "## Global Constraints"
    assert context.excerpts[1].heading.startswith(f"### Task {task_id}:")


def test_task17_adapted_pytest_gate_preserves_args_and_worktree_import_order(
    governance: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys

    manifest = packet_builder(governance)(17)
    observed: list[Any] = []

    def capture(arguments: list[str]) -> int:
        observed.append((tuple(arguments), sys.path[0]))
        return 0

    monkeypatch.setattr(pytest, "main", capture)
    for gate in manifest.gates[:2]:
        marker = gate.argv.index("-c")
        with monkeypatch.context() as patch:
            patch.setattr(sys, "argv", ["-c", *gate.argv[marker + 2 :]])
            patch.setattr(sys, "path", list(sys.path))
            with pytest.raises(SystemExit) as result:
                exec(gate.argv[marker + 1], {})
            assert result.value.code == 0
    assert observed == [(task_oracle(17)[1], "src"), (task_oracle(17)[2], "src")]


def test_predecessor_drift_invalidates_a_previously_derived_packet(
    governance: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest = packet_builder(governance)(1)
    path = tmp_path / "packet.json"
    path.write_bytes(canonical_json_bytes(manifest))
    module = importlib.import_module("tradebot.automation.phase9b_governance")
    original = module._git

    def git(*args: str) -> bytes:
        if args == ("rev-parse", "HEAD"):
            return b"a" * 40 + b"\n"
        if args[:2] == ("merge-base", "--is-ancestor") and args[-1] == "a" * 40:
            return b""
        return original(*args)

    monkeypatch.setattr(module, "_git", git)
    with pytest.raises(governance.Phase9BGovernanceError, match="derivation"):
        governance.load_verified_phase9b_slice_manifest(path, 1)


@pytest.mark.parametrize("task_id", (0, 18, 19, 20, 21, 26, -1, True, "1", 1.0, None))
def test_nonimplementation_task_rejected_before_any_io(
    governance: Any, monkeypatch: pytest.MonkeyPatch, task_id: Any
) -> None:
    builder = packet_builder(governance)
    calls: list[Any] = []
    monkeypatch.setattr(Path, "read_bytes", lambda *args: calls.append(args))
    monkeypatch.setattr(governance.subprocess, "run", lambda *args, **kwargs: calls.append(args))
    with pytest.raises(governance.Phase9BGovernanceError, match="implementation task"):
        builder(task_id)
    assert calls == []


@pytest.mark.parametrize(
    "field,value",
    (
        ("allowed_paths", ["src/"]),
        ("allowed_paths", ["src/tradebot/brokers/adapter.py"]),
        ("allowed_paths", [MANIFEST]),
        ("allowed_paths", [APPROVAL]),
        ("allowed_paths", ["reports/phase9b/phase9b_custody_preparation_authority.json"]),
        ("forbidden_paths", [".env"]),
        ("artifact_paths", ["reports/phase9b/phase9b_cowork_audit.json"]),
        ("baseline_commit", PACKAGE),
        ("candidate_commit", PACKAGE),
        ("slice_id", "other-slice"),
        ("human_only_actions", ["live trading"]),
        ("cowork_required", False),
        ("invariants", ["data access authorized"]),
        ("reviewer_criteria", ["automatic approval"]),
        ("requirement_sources", ["README.md"]),
        ("max_remediation_passes", 1),
        ("same_finding_limit", 6),
    ),
)
def test_verified_packet_rejects_path_and_authority_mutations(
    governance: Any, tmp_path: Path, field: str, value: Any
) -> None:
    packet = packet_builder(governance)(1)
    payload = packet.model_dump(mode="json")
    payload[field] = value
    path = tmp_path / "packet.json"
    path.write_bytes(canonical_json_bytes(RootModel[dict](payload)))
    with pytest.raises(governance.Phase9BGovernanceError):
        governance.load_verified_phase9b_slice_manifest(path, 1)


@pytest.mark.parametrize(
    "change", ("command", "drop", "add", "exit", "timeout", "routing", "budget")
)
def test_verified_packet_rejects_gate_routing_and_budget_mutations(
    governance: Any, tmp_path: Path, change: str
) -> None:
    payload = packet_builder(governance)(1).model_dump(mode="json")
    if change == "command":
        payload["gates"][0]["argv"] = ["python", "scripts/run_live.py"]
    elif change == "drop":
        payload["gates"].pop(1)
    elif change == "add":
        payload["gates"].append({"name": "extra", "argv": ["python", "scripts/run_phase9b.py"]})
    elif change == "exit":
        payload["gates"][0]["expected_exit_code"] = 1
    elif change == "timeout":
        payload["gates"][0]["timeout_seconds"] = 3600
    elif change == "routing":
        payload["model_routing"]["claude_effort"] = "medium"
    else:
        payload["implementation_budget"]["max_turns"] = 1
    path = tmp_path / "packet.json"
    path.write_bytes(canonical_json_bytes(RootModel[dict](payload)))
    with pytest.raises(governance.Phase9BGovernanceError):
        governance.load_verified_phase9b_slice_manifest(path, 1)


@pytest.mark.parametrize(
    "field,value",
    (
        ("allowed_paths", ["src/"]),
        ("forbidden_paths", []),
        ("gates", ["python scripts/run_live.py"]),
        ("artifact_paths", []),
        ("human_only_actions", []),
        ("cowork_required", False),
        ("baseline_commit", "0" * 40),
        ("invariants", ["data access authorized"]),
        (
            "implementation_budget",
            {"max_turns": 1, "max_budget_usd": "1", "max_context_bytes": 80000},
        ),
    ),
)
def test_rich_source_mutation_cannot_broaden_derived_packet(
    governance: Any, monkeypatch: pytest.MonkeyPatch, field: str, value: Any
) -> None:
    builder = packet_builder(governance)
    original = Path.read_bytes
    mutated = deepcopy(json.loads(original(ROOT / MANIFEST)))
    mutated[field] = value
    raw = canonical_json_bytes(RootModel[dict](mutated))
    monkeypatch.setattr(
        Path, "read_bytes", lambda path: raw if path == ROOT / MANIFEST else original(path)
    )
    with pytest.raises(governance.Phase9BGovernanceError, match="source.*drift|source.*changed"):
        builder(1)


@pytest.mark.parametrize("kind", ("duplicate", "nan", "whitespace", "wrong-task"))
def test_packet_loader_rejects_noncanonical_or_wrong_task_bytes(
    governance: Any, tmp_path: Path, kind: str
) -> None:
    content = canonical_json_bytes(packet_builder(governance)(1))
    if kind == "duplicate":
        content = content.replace(b'"schema_version":1', b'"schema_version":1,"schema_version":1')
    elif kind == "nan":
        content = content.replace(b'"candidate_commit":null', b'"candidate_commit":NaN')
    elif kind == "whitespace":
        content += b"\n"
    path = tmp_path / "packet.json"
    path.write_bytes(content)
    with pytest.raises(governance.Phase9BGovernanceError):
        governance.load_verified_phase9b_slice_manifest(path, 2 if kind == "wrong-task" else 1)


@pytest.mark.parametrize("response", (None, "", "no", "Yes", " yes", "yes ", "yes\n", 1, True))
def test_reject_non_exact_response_before_any_read_or_write(governance: Any, response: Any) -> None:
    reads: list[Any] = []
    writes: list[Any] = []
    with pytest.raises(
        governance.Phase9BGovernanceError, match="exact human plan approval response"
    ):
        governance.record_phase9b_plan_approval(
            plan_package_commit=PACKAGE,
            human_response=response,
            git_show=lambda *args: reads.append(args),
            write_once=lambda *args: writes.append(args),
        )
    assert reads == writes == []


@pytest.mark.parametrize("commit", ("", "d8de0f4", "A" * 40, "a" * 40 + "\n", "-HEAD", None))
def test_reject_invalid_commit_before_io(governance: Any, commit: Any) -> None:
    calls: list[Any] = []
    with pytest.raises(governance.Phase9BGovernanceError, match="40-character"):
        governance.record_phase9b_plan_approval(
            plan_package_commit=commit,
            human_response="yes",
            git_show=lambda *args: calls.append(args),
            write_once=lambda *args: calls.append(args),
        )
    assert calls == []


def record_fixture(governance: Any) -> Any:
    return governance.record_phase9b_plan_approval(
        plan_package_commit=PACKAGE,
        human_response="yes",
        git_show=lambda commit, path: committed(path),
        write_once=lambda path, content: None,
    )


def test_records_received_response_and_exact_callback_bytes(governance: Any) -> None:
    received = json.loads('{"external_human_response":"yes"}')["external_human_response"]
    reads: list[Any] = []
    writes: list[Any] = []

    def git_show(commit: str, path: str) -> bytes:
        reads.append((commit, path))
        return committed(path)

    approval = governance.record_phase9b_plan_approval(
        plan_package_commit=PACKAGE,
        human_response=received,
        git_show=git_show,
        write_once=lambda *args: writes.append(args),
    )
    assert approval.user_reply_verbatim == received
    assert reads == [(PACKAGE, PLAN)]
    assert writes == [(Path(APPROVAL), canonical_json_bytes(approval))]


@pytest.mark.parametrize("blob", (b"", "not bytes", None))
def test_invalid_plan_blob_produces_zero_writes(governance: Any, blob: Any) -> None:
    writes: list[Any] = []
    with pytest.raises(governance.Phase9BGovernanceError):
        governance.record_phase9b_plan_approval(
            plan_package_commit=PACKAGE,
            human_response="yes",
            git_show=lambda *args: blob,
            write_once=lambda *args: writes.append(args),
        )
    assert writes == []


def test_real_write_once_replay_conflict_and_verified_load(governance: Any, tmp_path: Path) -> None:
    approval = record_fixture(governance)
    path = tmp_path / "approval.json"
    _write_once(path, approval)
    before = path.read_bytes()
    _write_once(path, approval)
    assert governance.load_verified_plan_approval(path, PACKAGE) == approval
    with pytest.raises(ArtifactConflictError):
        _write_once(path, approval.model_copy(update={"plan_sha256": "0" * 64}))
    assert path.read_bytes() == before


@pytest.mark.parametrize(
    "field,value",
    (
        ("schema_version", 2),
        ("schema_version", True),
        ("plan_package_commit", "0" * 40),
        ("plan_path", "README.md"),
        ("plan_sha256", "0" * 64),
        ("plan_bytes", 1),
        ("plan_bytes", True),
        ("specification_commit", "0" * 40),
        ("user_reply_verbatim", "Yes"),
        ("implementation_authorized", False),
        ("implementation_authorized", 1),
        ("data_access_authorized", True),
        ("gate_a_authorized", True),
        ("paper_authorized", True),
        ("live_authorized", True),
        ("containing_commit", PACKAGE),
    ),
)
def test_loader_rejects_changed_bindings(
    governance: Any, tmp_path: Path, field: str, value: Any
) -> None:
    payload = record_fixture(governance).model_dump(mode="json")
    payload[field] = value
    path = tmp_path / "approval.json"
    path.write_text(json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n", "utf-8")
    with pytest.raises(governance.Phase9BGovernanceError):
        governance.load_verified_plan_approval(path, PACKAGE)


@pytest.mark.parametrize(
    "content,message",
    (
        (b'{"duplicate":1,"duplicate":2}', "duplicate"),
        (b'{"nested":[{"duplicate":1,"duplicate":2}]}', "duplicate"),
        (b'{"nested":[NaN]}', "nonfinite"),
        (b'{"nested":{"value":Infinity}}', "nonfinite"),
        (b'{"nested":[-Infinity]}', "nonfinite"),
        (b'{"nested":[1e999]}', "nonfinite"),
        (b"\xef\xbb\xbf{}", "invalid"),
        (b"\xff", "invalid"),
        (b"[]", "invalid"),
        (b"{", "invalid"),
    ),
)
def test_strict_loader_fails_before_git(
    governance: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    content: bytes,
    message: str,
) -> None:
    path = tmp_path / "approval.json"
    path.write_bytes(content)
    calls: list[Any] = []
    monkeypatch.setattr(governance.subprocess, "run", lambda *args, **kwargs: calls.append(args))
    with pytest.raises(governance.Phase9BGovernanceError, match=message):
        governance.load_verified_plan_approval(path, PACKAGE)
    assert calls == []


def test_expected_commit_validated_before_file_read(governance: Any, tmp_path: Path) -> None:
    with pytest.raises(governance.Phase9BGovernanceError, match="40-character"):
        governance.load_verified_plan_approval(tmp_path / "missing.json", "HEAD")


def test_model_is_frozen_and_extra_forbidding(governance: Any) -> None:
    approval = record_fixture(governance)
    with pytest.raises(ValidationError):
        approval.data_access_authorized = True
    with pytest.raises(ValidationError):
        governance.Phase9BPlanApproval.model_validate(
            {**approval.model_dump(), "future_containing_commit": PACKAGE}
        )


def test_noncanonical_approval_bytes_rejected(governance: Any, tmp_path: Path) -> None:
    path = tmp_path / "approval.json"
    path.write_text(json.dumps(record_fixture(governance).model_dump(), indent=2), "utf-8")
    with pytest.raises(governance.Phase9BGovernanceError, match="canonical"):
        governance.load_verified_plan_approval(path, PACKAGE)


def test_duplicate_valid_field_cannot_be_silently_discarded(
    governance: Any, tmp_path: Path
) -> None:
    content = canonical_json_bytes(record_fixture(governance))
    content = content.replace(b'"schema_version":1', b'"schema_version":1,"schema_version":1')
    path = tmp_path / "approval.json"
    path.write_bytes(content)
    with pytest.raises(governance.Phase9BGovernanceError, match="duplicate"):
        governance.load_verified_plan_approval(path, PACKAGE)


@pytest.mark.parametrize("name", ("../approval.json", "//server/share/approval.json", ".env"))
def test_unsafe_path_fails_before_read(
    governance: Any, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    calls: list[Any] = []
    monkeypatch.setattr(Path, "read_bytes", lambda path: calls.append(path))
    with pytest.raises(governance.Phase9BGovernanceError, match="local|path"):
        governance.load_verified_plan_approval(Path(name), PACKAGE)
    assert calls == []


@pytest.mark.parametrize(
    "component",
    (
        "data",
        "DATA",
        "DaTa",
        "data.",
        "data ",
        "DATA..",
        "DaTa .",
        "DaTa. ",
        "data... ",
        "data . .",
        ".env",
        ".ENV",
        ".env.",
        ".EnV ",
        ".ENV .",
        ".env   ",
        "..",
        ".. ",
        "...",
        "reports.",
        "reports ",
        "report notes.",
        "report notes ",
        "folder.. ",
        "folder .",
        "ordinary..",
        "ordinary   ",
    ),
)
@pytest.mark.parametrize("nested", (False, True))
@pytest.mark.parametrize(
    "boundary", ("approval-loader", "packet-loader", "governance-reader", "publisher", "builder")
)
def test_windows_alias_components_rejected_with_zero_filesystem_io(
    governance: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    component: str,
    nested: bool,
    boundary: str,
) -> None:
    module = importlib.import_module("tradebot.automation.phase9b_governance")
    content = canonical_json_bytes(record_fixture(governance))
    parent = tmp_path / "outer" / component / "inner" if nested else tmp_path / component
    path = parent / "approval.json"
    calls = {"read": 0, "stat": 0, "write": 0, "git": 0}

    def forbid(operation: str) -> Any:
        def fail(*args: Any, **kwargs: Any) -> Any:
            calls[operation] += 1
            raise AssertionError(f"unexpected filesystem operation: {operation}")

        return fail

    with monkeypatch.context() as patch:
        for name in ("read_bytes", "read_text", "open"):
            patch.setattr(Path, name, forbid("read"))
        for name in ("stat", "lstat", "resolve"):
            patch.setattr(Path, name, forbid("stat"))
        for name in ("write_bytes", "write_text", "mkdir"):
            patch.setattr(Path, name, forbid("write"))
        patch.setattr(module, "_write_once", forbid("write"))
        patch.setattr(module, "_git", forbid("git"))
        if boundary in ("publisher", "builder"):
            patch.setattr(module, "_REPOSITORY", parent)
        with pytest.raises(module.Phase9BGovernanceError, match="path|local|noncanonical"):
            if boundary == "approval-loader":
                module.load_verified_plan_approval(path, PACKAGE)
            elif boundary == "packet-loader":
                module.load_verified_phase9b_slice_manifest(path, 1)
            elif boundary == "governance-reader":
                module._read_local_governance(path)
            elif boundary == "publisher":
                module._persist_approval(Path(APPROVAL), content)
            else:
                module.build_phase9b_slice_manifest(1)
    assert calls == {"read": 0, "stat": 0, "write": 0, "git": 0}


@pytest.mark.parametrize(
    "component", ("reports", "REPORTS", "report.v1", "review notes", "metadata", ".hidden")
)
@pytest.mark.parametrize("relative", (False, True))
def test_canonical_local_components_still_publish_replay_and_load(
    governance: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    component: str,
    relative: bool,
) -> None:
    module = importlib.import_module("tradebot.automation.phase9b_governance")
    approval = record_fixture(governance)
    content = canonical_json_bytes(approval)
    with monkeypatch.context() as patch:
        patch.setattr(module, "_REPOSITORY", tmp_path / component)
        module._persist_approval(Path(APPROVAL), content)
        module._persist_approval(Path(APPROVAL), content)
    path = tmp_path / component / APPROVAL
    with monkeypatch.context() as patch:
        if relative:
            patch.chdir(tmp_path)
            path = Path(component) / APPROVAL
        assert module.load_verified_plan_approval(path, PACKAGE) == approval
        assert path.read_bytes() == content


def test_reparse_parent_fails_before_read(
    governance: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[Any] = []
    monkeypatch.setattr(Path, "read_bytes", lambda path: calls.append(path))
    monkeypatch.setattr(
        Path,
        "lstat",
        lambda path: SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x400),
    )
    with pytest.raises(governance.Phase9BGovernanceError, match="reparse|symlink"):
        governance.load_verified_plan_approval(tmp_path / "approval.json", PACKAGE)
    assert calls == []


def test_containing_package_is_rejected_before_plan_blob_read(
    governance: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = importlib.import_module("tradebot.automation.phase9b_governance")
    calls: list[Any] = []

    def git(*args: str) -> bytes:
        calls.append(args)
        return b"commit\n" if args[0] == "cat-file" else APPROVAL.encode() + b"\n"

    monkeypatch.setattr(module, "_git", git)
    with pytest.raises(governance.Phase9BGovernanceError, match="predecessor"):
        module._git_show_committed_blob(PACKAGE, PLAN)
    assert [args[0] for args in calls] == ["cat-file", "ls-tree"]


def test_real_publisher_rejects_reparse_parent_before_write(
    governance: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = importlib.import_module("tradebot.automation.phase9b_governance")
    content = canonical_json_bytes(record_fixture(governance))
    calls: list[Any] = []
    monkeypatch.setattr(module, "_REPOSITORY", tmp_path)
    monkeypatch.setattr(module, "_write_once", lambda *args: calls.append(args))
    monkeypatch.setattr(
        Path,
        "lstat",
        lambda path: SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x400),
    )
    with pytest.raises(governance.Phase9BGovernanceError, match="reparse|symlink"):
        module._persist_approval(Path(APPROVAL), content)
    assert calls == []


def test_real_publisher_creates_missing_local_path_and_replays_identically(
    governance: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = importlib.import_module("tradebot.automation.phase9b_governance")
    content = canonical_json_bytes(record_fixture(governance))
    monkeypatch.setattr(module, "_REPOSITORY", tmp_path)
    module._persist_approval(Path(APPROVAL), content)
    module._persist_approval(Path(APPROVAL), content)
    assert (tmp_path / APPROVAL).read_bytes() == content


def test_state_updates_only_current_governance_and_preserves_history() -> None:
    prior = json.loads(committed("automation/claude/phase9-state.json"))
    state = json.loads((ROOT / "automation/claude/phase9-state.json").read_bytes())
    assert state["status"] == "in_progress"
    assert state["next_task"] == "phase9b_synthetic_candidate_review"
    assert state["phase9b"]["implementation_started"] is True
    assert state["phase9b"]["implementation_authorized"] is True
    assert state["phase9b"]["plan_human_approved"] is True
    assert state["phase9b"]["plan_package_commit"] == PACKAGE
    assert state["phase9b"]["plan_approval_path"] == APPROVAL
    assert state["phase9b"]["development_data_authorized"] is False
    assert state["phase9b"]["future_holdout_authorized"] is False
    assert state["authorizations"] == prior["authorizations"]
    assert not any(state["authorizations"].values())
    for key in prior.keys() - {"status", "next_task", "phase9b"}:
        assert state[key] == prior[key], key
    for key, value in prior["phase9b"].items():
        if key not in {
            "status",
            "authorized_action",
            "plan_human_approved",
            "implementation_started",
            "implementation_authorized",
            "project_milestone",
        }:
            assert state["phase9b"][key] == value, key


def test_docs_synchronize_bootstrap_and_preserve_project_history() -> None:
    project = (ROOT / "PROJECT.md").read_text("utf-8")
    readme = (ROOT / "README.md").read_text("utf-8")
    history = committed("PROJECT.md").decode("utf-8").split("### \u00a798", 1)[1]
    assert project.split("### \u00a798", 1)[1].startswith(history)
    for text in (project, readme):
        assert "phase9b_synthetic_candidate_review" in text
        assert APPROVAL in text
        assert "Task 17" in text
        assert "Tasks 1-16" in text
        assert "Gate A" in text and "Gate B" in text
        assert "30 scored round trips vs 100 minimum" in text
