from __future__ import annotations

import json
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import pytest

from tests.agent_loop.factories import valid_manifest_dict
from tradebot.automation.context import (
    ContextPacket,
    build_context_packet,
    validate_context_packet,
)
from tradebot.automation.git_guard import CommitEligibilityError, GitGuard, WorktreeSnapshot
from tradebot.automation.models import (
    ClaudeOutcome,
    ClaudeResult,
    CoworkVerdict,
    FinalResult,
    GateReport,
    ProjectObjective,
    ProjectRecord,
    ReviewVerdict,
    RunPhase,
    SliceManifest,
    UsageRecord,
    canonical_json_bytes,
    sha256_hex,
)
from tradebot.automation.state_store import InvalidRunTransitionError
from tradebot.automation.supervisor import (
    ActionKind,
    EvidenceIngestError,
    ProjectSupervisor,
    advance_project_record,
    ingest_project_plan,
    select_project_transition,
)

HASH = "a" * 64


def _require(condition: bool, message: str) -> None:
    if not condition:
        pytest.fail(message)


class _Clock:
    def __init__(self) -> None:
        self.value = datetime(2026, 7, 27, 2, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        self.value += timedelta(microseconds=1)
        return self.value


class _GateRunner:
    def __init__(self, *, passed: bool) -> None:
        self.passed = passed
        self.calls = 0

    def run(self, manifest: SliceManifest, *, now) -> GateReport:
        self.calls += 1
        return GateReport(
            manifest_sha256=__import__(
                "tradebot.automation.models", fromlist=["sha256_hex"]
            ).sha256_hex(canonical_json_bytes(manifest)),
            passed=self.passed,
            commands=(),
        )


class _GitGuard:
    def __init__(self) -> None:
        self.approvals = 0
        self.digest = HASH

    def assert_commit_eligible(
        self, manifest, gate_report, review, *, worktree=False, branch=None
    ) -> None:
        del manifest, gate_report, review, worktree, branch
        self.approvals += 1

    def candidate_digest(self, manifest, *, worktree=False):
        del manifest, worktree
        return ("src/example.py",), self.digest

    def assert_candidate_scope(self, manifest, *, baseline, candidate):
        del manifest, baseline, candidate
        return ("src/example.py",)

    def current_branch(self) -> str:
        return "master"


def _usage(path: Path) -> UsageRecord:
    moment = datetime(2026, 7, 27, 2, 0, tzinfo=UTC)
    return UsageRecord(
        participant="claude",
        model="sonnet",
        effort="high",
        turns=1,
        started_at=moment,
        completed_at=moment,
        packet_sha256=HASH,
        result_sha256=sha256_hex(path.read_bytes()),
    )


def _manifest(*, candidate: str | None = None, cowork: bool = True) -> SliceManifest:
    payload = valid_manifest_dict()
    payload["candidate_commit"] = candidate
    payload["cowork_required"] = cowork
    payload["remediation_budget"] = {
        "max_turns": 12,
        "max_budget_usd": "1.50",
        "max_context_bytes": 65_536,
    }
    return SliceManifest.model_validate(payload)


def _supervisor(
    repo: Path,
    manifest: SliceManifest,
    *,
    gates_pass: bool = True,
) -> ProjectSupervisor:
    return ProjectSupervisor(
        repo,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=1),
        gate_runner=_GateRunner(passed=gates_pass),
        git_guard=_GitGuard(),
        model_evidence_validator=_usage,
    )


def _write(path: Path, model) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(canonical_json_bytes(model))
    return path


def _claude_result(*, remediated: bool = False) -> ClaudeResult:
    return ClaudeResult(
        outcome="REMEDIATED" if remediated else "IMPLEMENTED",
        changed_files=("src/example.py",),
        commands=(),
        assumptions=(),
        unresolved_issues=(),
        requested_next_state="VERIFYING",
    )


def _ingest_claude(supervisor: ProjectSupervisor, result: ClaudeResult) -> None:
    record = supervisor.status()
    path = (
        supervisor.repo
        / ".agent-loop"
        / supervisor.manifest.slice_id
        / f"claude-pass-{record.claude_passes + 1}.json"
    )
    supervisor.ingest_claude(_write(path, result))


def _install_worker_context(repo: Path, manifest: SliceManifest) -> None:
    (repo / "PROJECT.md").write_text(
        "# Project\n\n## 8. Roadmap (13 phases)\n\nAuthorized test context.\n",
        encoding="utf-8",
    )
    prompt_dir = repo / "automation/prompts"
    schema_dir = repo / "automation/schemas"
    prompt_dir.mkdir(parents=True, exist_ok=True)
    schema_dir.mkdir(parents=True, exist_ok=True)
    for name in ("claude-implement.md", "claude-remediate.md"):
        (prompt_dir / name).write_text(
            Path(f"automation/prompts/{name}").read_text(encoding="utf-8"),
            encoding="utf-8",
        )
    (schema_dir / "claude-result.schema.json").write_text(
        Path("automation/schemas/claude-result.schema.json").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    build_context_packet(
        repo,
        manifest,
        output_root=repo / ".agent-loop" / manifest.slice_id,
    )


def test_new_slice_orders_writer_gates_and_review(tmp_path: Path) -> None:
    manifest = _manifest(candidate=None)
    supervisor = _supervisor(tmp_path, manifest)
    supervisor.initialize()

    assert supervisor.advance_once().kind == ActionKind.RUN_CLAUDE
    assert supervisor.status().current_state == RunPhase.IMPLEMENTING

    _ingest_claude(supervisor, _claude_result())
    assert supervisor.next_action().kind == ActionKind.RUN_GATES

    supervisor.run_gates()
    assert supervisor.status().current_state == RunPhase.REVIEWING
    assert supervisor.next_action().kind == ActionKind.CODEX_REVIEW_REQUIRED


def test_preapproved_candidate_skips_writer(tmp_path: Path) -> None:
    supervisor = _supervisor(tmp_path, _manifest(candidate="fbee3da"))
    supervisor.initialize()

    supervisor.advance_once()
    action = supervisor.advance_once()

    assert action.kind == ActionKind.RUN_GATES
    assert supervisor.status().current_state == RunPhase.VERIFYING


def test_failed_gates_go_to_remediation_without_review(tmp_path: Path) -> None:
    supervisor = _supervisor(tmp_path, _manifest(candidate="fbee3da"), gates_pass=False)
    supervisor.initialize()
    supervisor.advance_once()
    supervisor.advance_once()

    action = supervisor.run_gates()

    assert supervisor.status().current_state == RunPhase.REMEDIATING
    assert action.kind == ActionKind.RUN_CLAUDE


def test_gate_failure_remediation_prompt_binds_gate_evidence_not_review(
    tmp_path: Path,
) -> None:
    manifest = _manifest(candidate="fbee3da")
    _install_worker_context(tmp_path, manifest)
    supervisor = _supervisor(tmp_path, manifest, gates_pass=False)
    supervisor.initialize()
    supervisor.advance_once()
    supervisor.advance_once()
    supervisor.run_gates()

    spec = supervisor.prepare_claude_call()
    prompt = spec.prompt_path.read_text(encoding="utf-8")

    assert "Bound gate failure evidence" in prompt
    assert '"passed":false' in prompt


def test_candidate_drift_invalidates_gate_evidence_before_review_dispatch(
    tmp_path: Path,
) -> None:
    manifest = _manifest(candidate="fbee3da")
    guard = _GitGuard()
    supervisor = ProjectSupervisor(
        tmp_path,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=7),
        gate_runner=_GateRunner(passed=True),
        git_guard=guard,
        model_evidence_validator=_usage,
    )
    supervisor.initialize()
    supervisor.advance_once()
    supervisor.advance_once()
    supervisor.run_gates()
    guard.digest = "b" * 64

    with pytest.raises(Exception, match="candidate"):
        supervisor.next_action()


def test_remediation_reruns_gates_and_uses_pass_indexed_evidence(
    tmp_path: Path,
) -> None:
    manifest = _manifest()
    runner = _GateRunner(passed=True)
    supervisor = ProjectSupervisor(
        tmp_path,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=8),
        gate_runner=runner,
        git_guard=_GitGuard(),
        model_evidence_validator=_usage,
    )
    supervisor.initialize()
    supervisor.advance_once()
    _ingest_claude(supervisor, _claude_result())
    supervisor.run_gates()
    finding = {
        "fingerprint": HASH,
        "severity": "important",
        "requirement": "Fix replay.",
        "path": "src/example.py",
        "line": 1,
        "explanation": "Replay mismatch.",
        "remediation_criteria": "Bind replay.",
    }
    supervisor.ingest_codex(
        _write(
            tmp_path / "revise.json",
            ReviewVerdict(
                decision="REVISE",
                candidate_digest=HASH,
                findings=(finding,),
            ),
        )
    )
    _ingest_claude(supervisor, _claude_result(remediated=True))
    supervisor.run_gates()

    assert runner.calls == 2
    assert (tmp_path / ".agent-loop/phase-7b-slice-4/gate-report-1.json").exists()
    assert (tmp_path / ".agent-loop/phase-7b-slice-4/gate-report-2.json").exists()


def test_contradictory_claude_outcome_is_rejected(tmp_path: Path) -> None:
    supervisor = _supervisor(tmp_path, _manifest())
    supervisor.initialize()
    supervisor.advance_once()
    contradictory = _claude_result().model_copy(update={"requested_next_state": RunPhase.BLOCKED})

    with pytest.raises(Exception, match="contradicts"):
        _ingest_claude(supervisor, contradictory)


def test_noncanonical_claude_result_path_is_rejected(tmp_path: Path) -> None:
    supervisor = _supervisor(tmp_path, _manifest())
    supervisor.initialize()
    supervisor.advance_once()

    with pytest.raises(Exception, match="canonical"):
        supervisor.ingest_claude(_write(tmp_path / "arbitrary.json", _claude_result()))


def test_review_remediation_and_repeated_finding_limit(tmp_path: Path) -> None:
    supervisor = _supervisor(tmp_path, _manifest(candidate="fbee3da"))
    supervisor.initialize()
    supervisor.advance_once()
    supervisor.advance_once()
    supervisor.run_gates()
    finding = {
        "fingerprint": HASH,
        "severity": "important",
        "requirement": "Bound every replay.",
        "path": "src/example.py",
        "line": 1,
        "explanation": "Replay is not bound.",
        "remediation_criteria": "Bind it.",
    }
    revise = ReviewVerdict(
        decision="REVISE",
        candidate_digest=HASH,
        findings=(finding,),
    )

    supervisor.ingest_codex(_write(tmp_path / "review-1.json", revise))
    _ingest_claude(supervisor, _claude_result(remediated=True))
    supervisor.run_gates()
    supervisor.ingest_codex(_write(tmp_path / "review-2.json", revise))

    assert supervisor.status().current_state == RunPhase.NEEDS_HUMAN
    assert supervisor.next_action().kind == ActionKind.HUMAN_REQUIRED


def test_quota_wait_resumes_exact_prior_state(tmp_path: Path) -> None:
    clock = _Clock()
    manifest = _manifest()
    supervisor = ProjectSupervisor(
        tmp_path,
        manifest,
        now=clock,
        uuid_factory=lambda: UUID(int=2),
        gate_runner=_GateRunner(passed=True),
        git_guard=_GitGuard(),
        model_evidence_validator=_usage,
    )
    supervisor.initialize()
    supervisor.advance_once()
    retry_at = clock.value + timedelta(minutes=1)

    supervisor.pause_for_quota(retry_at)
    assert supervisor.next_action().kind == ActionKind.WAIT_UNTIL
    clock.value = retry_at
    supervisor.advance_once()

    assert supervisor.status().current_state == RunPhase.IMPLEMENTING


def test_cowork_cadence_and_approval(tmp_path: Path) -> None:
    supervisor = _supervisor(tmp_path, _manifest(candidate="fbee3da", cowork=True))
    supervisor.initialize()
    supervisor.advance_once()
    supervisor.advance_once()
    supervisor.run_gates()
    approve = ReviewVerdict(
        decision="APPROVE",
        candidate_digest=HASH,
        findings=(),
    )
    supervisor.ingest_codex(_write(tmp_path / "approve.json", approve))
    action = supervisor.advance_once()

    assert action.kind == ActionKind.COWORK_REQUIRED
    assert (tmp_path / "reports/agent-loop/phase-7b-slice-4/cowork-audit.json").exists()
    verdict = CoworkVerdict(
        decision="APPROVE",
        candidate_commit="fbee3da",
        findings=(),
    )
    supervisor.ingest_cowork(_write(tmp_path / "cowork.json", verdict))

    assert supervisor.status().current_state == RunPhase.APPROVED
    result_path = tmp_path / "reports/agent-loop/phase-7b-slice-4/final-result.json"
    result = FinalResult.model_validate_json(result_path.read_text(encoding="utf-8"))
    assert result.terminal_state == RunPhase.APPROVED
    assert result.candidate_commit == "fbee3da"
    assert result.cowork_verdict == verdict
    assert supervisor.next_action().kind == ActionKind.COMPLETE


def test_approved_restart_recreates_missing_final_result(tmp_path: Path) -> None:
    manifest = _manifest(candidate="fbee3da", cowork=True)
    supervisor = _supervisor(tmp_path, manifest)
    supervisor.initialize()
    supervisor.advance_once()
    supervisor.advance_once()
    supervisor.run_gates()
    supervisor.ingest_codex(
        _write(
            tmp_path / "approve.json",
            ReviewVerdict(decision="APPROVE", candidate_digest=HASH, findings=()),
        )
    )
    supervisor.advance_once()
    verdict = CoworkVerdict(
        decision="APPROVE",
        candidate_commit="fbee3da",
        findings=(),
    )
    supervisor.ingest_cowork(_write(tmp_path / "cowork.json", verdict))
    result_path = tmp_path / "reports/agent-loop/phase-7b-slice-4/final-result.json"
    result_path.unlink(missing_ok=True)

    restarted = _supervisor(tmp_path, manifest)
    action = restarted.next_action()

    assert action.kind == ActionKind.COMPLETE
    result = FinalResult.model_validate_json(result_path.read_text(encoding="utf-8"))
    assert result.candidate_commit == "fbee3da"
    assert result.cowork_verdict == verdict


def test_approved_restart_rejects_mismatched_cowork_candidate(tmp_path: Path) -> None:
    manifest = _manifest(candidate="fbee3da", cowork=True)
    supervisor = _supervisor(tmp_path, manifest)
    supervisor.initialize()
    supervisor.advance_once()
    supervisor.advance_once()
    supervisor.run_gates()
    supervisor.ingest_codex(
        _write(
            tmp_path / "approve.json",
            ReviewVerdict(decision="APPROVE", candidate_digest=HASH, findings=()),
        )
    )
    supervisor.advance_once()
    supervisor.ingest_cowork(
        _write(
            tmp_path / "cowork.json",
            CoworkVerdict(decision="APPROVE", candidate_commit="fbee3da", findings=()),
        )
    )
    result_path = tmp_path / "reports/agent-loop/phase-7b-slice-4/final-result.json"
    result_path.unlink()
    mismatched = CoworkVerdict(
        decision="APPROVE",
        candidate_commit="abcdef0",
        findings=(),
    )
    canonical_verdict = tmp_path / ".agent-loop/phase-7b-slice-4/cowork-verdict-fbee3da.json"
    canonical_verdict.write_bytes(canonical_json_bytes(mismatched))

    restarted = _supervisor(tmp_path, manifest)
    with pytest.raises(EvidenceIngestError, match="different commit"):
        restarted.next_action()

    assert not result_path.exists()


def test_restart_returns_same_external_action_without_duplicate_event(
    tmp_path: Path,
) -> None:
    manifest = _manifest()
    first = _supervisor(tmp_path, manifest)
    first.initialize()
    action = first.advance_once()
    event_count = len(first.status().events)
    restarted = _supervisor(tmp_path, manifest)

    assert restarted.next_action() == action
    assert len(restarted.status().events) == event_count


def test_project_transition_preserves_gate_a_gate_b_and_audits() -> None:
    ordinary = ProjectRecord(
        schema_version=1,
        current_phase=7,
        current_slice_id=None,
        latest_audited_commit="9b628d5",
        required_gate="NONE",
    )
    gate_a = ordinary.model_copy(update={"current_phase": 9, "required_gate": "GATE_A"})
    gate_b = ordinary.model_copy(update={"current_phase": 13, "required_gate": "GATE_B"})

    assert select_project_transition(ordinary, audits_approved=True) == ActionKind.COMPLETE
    assert select_project_transition(ordinary, audits_approved=False) == ActionKind.COWORK_REQUIRED
    assert select_project_transition(gate_a, audits_approved=True) == ActionKind.HUMAN_REQUIRED
    assert select_project_transition(gate_b, audits_approved=True) == ActionKind.HUMAN_REQUIRED


def test_project_progression_persists_next_phase_and_refuses_gate_boundaries(
    tmp_path: Path,
) -> None:
    current_manifest = _manifest(candidate="fbee3da", cowork=False)
    supervisor = _supervisor(tmp_path, current_manifest)
    supervisor.initialize()
    supervisor.advance_once()
    supervisor.advance_once()
    supervisor.run_gates()
    supervisor.ingest_codex(
        _write(
            tmp_path / "project-approve.json",
            ReviewVerdict(decision="APPROVE", candidate_digest=HASH, findings=()),
        )
    )
    supervisor.advance_once()
    next_payload = valid_manifest_dict()
    next_payload.update(
        {
            "slice_id": "phase-8-slice-1",
            "baseline_commit": "fbee3da",
            "candidate_commit": None,
            "cowork_required": False,
            "artifact_paths": [
                "reports/agent-loop/phase-8-slice-1/cowork-audit.json",
                "reports/agent-loop/phase-8-slice-1/final-result.json",
            ],
        }
    )
    next_manifest = SliceManifest.model_validate(next_payload)
    current_path = tmp_path / "automation/manifests/phase-7b-slice-4.json"
    next_path = tmp_path / "automation/manifests/phase-8-slice-1.json"
    _write(current_path, current_manifest)
    _write(next_path, next_manifest)
    current = ProjectRecord(
        schema_version=1,
        current_phase=7,
        current_slice_id="phase-7b-slice-4",
        latest_audited_commit="9b628d5",
        required_gate="NONE",
        approved_roadmap=(
            ProjectObjective(
                phase=7,
                slice_id="phase-7b-slice-4",
                manifest_path="automation/manifests/phase-7b-slice-4.json",
                manifest_sha256=sha256_hex(canonical_json_bytes(current_manifest)),
            ),
            ProjectObjective(
                phase=8,
                slice_id="phase-8-slice-1",
                manifest_path="automation/manifests/phase-8-slice-1.json",
                manifest_sha256=sha256_hex(canonical_json_bytes(next_manifest)),
            ),
        ),
    )
    planning = current.model_copy(
        update={
            "approved_roadmap": (
                current.approved_roadmap[0],
                current.approved_roadmap[1].model_copy(update={"manifest_sha256": None}),
            )
        }
    )
    terminal = current.model_copy(update={"approved_roadmap": (current.approved_roadmap[0],)})
    _write(tmp_path / ".agent-loop/project-state.json", terminal)
    completed, completed_action = advance_project_record(tmp_path, terminal)
    assert completed_action == ActionKind.COMPLETE
    assert completed.latest_audited_commit == "fbee3da"
    completed_replay, replay_action = advance_project_record(tmp_path, completed)
    assert replay_action == ActionKind.COMPLETE
    assert completed_replay == completed
    _write(tmp_path / ".agent-loop/project-state.json", planning)
    unchanged, planning_action = advance_project_record(tmp_path, planning)
    assert unchanged == planning
    assert planning_action == ActionKind.CODEX_PLAN_REQUIRED
    current = ingest_project_plan(tmp_path, planning, next_path)
    assert current.approved_roadmap[1].manifest_sha256 == sha256_hex(
        canonical_json_bytes(next_manifest)
    )
    assert (tmp_path / ".agent-loop/project-plan-1.json").is_file()
    assert ingest_project_plan(tmp_path, current, next_path) == current

    advanced, action = advance_project_record(tmp_path, current)

    assert action == ActionKind.COMPLETE
    assert advanced.current_phase == 8
    assert advanced.current_slice_id == "phase-8-slice-1"
    persisted = ProjectRecord.model_validate_json(
        (tmp_path / ".agent-loop/project-state.json").read_text(encoding="utf-8")
    )
    assert persisted == advanced


def test_blocked_state_has_explicit_nonzero_action(tmp_path: Path) -> None:
    supervisor = _supervisor(tmp_path, _manifest())
    supervisor.initialize()
    supervisor.advance_once()
    blocked = _claude_result().model_copy(
        update={"outcome": ClaudeOutcome.BLOCKED, "requested_next_state": RunPhase.BLOCKED}
    )
    _ingest_claude(supervisor, blocked)

    assert supervisor.next_action().kind == ActionKind.BLOCKED


def test_preapproved_candidate_allows_only_two_remediation_calls(
    tmp_path: Path,
) -> None:
    supervisor = _supervisor(tmp_path, _manifest(candidate="fbee3da"))
    supervisor.initialize()
    supervisor.advance_once()
    supervisor.advance_once()
    supervisor.run_gates()
    for index in range(2):
        finding = {
            "fingerprint": f"{index + 1:064x}",
            "severity": "important",
            "requirement": "Fix candidate.",
            "path": "src/example.py",
            "line": 1,
            "explanation": "Candidate defect.",
            "remediation_criteria": "Correct it.",
        }
        supervisor.ingest_codex(
            _write(
                tmp_path / f"review-{index}.json",
                ReviewVerdict(decision="REVISE", candidate_digest=HASH, findings=(finding,)),
            )
        )
        _ingest_claude(supervisor, _claude_result(remediated=True))
        supervisor.run_gates()
    third_finding = {
        "fingerprint": f"{3:064x}",
        "severity": "important",
        "requirement": "Fix final candidate.",
        "path": "src/example.py",
        "line": 1,
        "explanation": "Another defect.",
        "remediation_criteria": "Correct it.",
    }
    supervisor.ingest_codex(
        _write(
            tmp_path / "review-3.json",
            ReviewVerdict(decision="REVISE", candidate_digest=HASH, findings=(third_finding,)),
        )
    )

    action = supervisor.advance_once()

    assert action.kind == ActionKind.HUMAN_REQUIRED


def test_provider_quota_only_manifest_allows_additional_distinct_remediation_calls(
    tmp_path: Path,
) -> None:
    manifest = _manifest(candidate="fbee3da").model_copy(update={"max_remediation_passes": None})
    _install_worker_context(tmp_path, manifest)
    supervisor = _supervisor(tmp_path, manifest)
    supervisor.initialize()
    supervisor.advance_once()
    supervisor.advance_once()
    supervisor.run_gates()

    for index in range(4):
        finding = {
            "fingerprint": f"{index + 1:064x}",
            "severity": "important",
            "requirement": "Fix candidate.",
            "path": "src/example.py",
            "line": 1,
            "explanation": "Distinct candidate defect.",
            "remediation_criteria": "Correct it.",
        }
        supervisor.ingest_codex(
            _write(
                tmp_path / f"unbounded-review-{index}.json",
                ReviewVerdict(decision="REVISE", candidate_digest=HASH, findings=(finding,)),
            )
        )
        spec = supervisor.prepare_claude_call()
        assert spec.mode == "remediation"
        _ingest_claude(supervisor, _claude_result(remediated=True))
        supervisor.run_gates()

    assert supervisor.status().current_state == RunPhase.REVIEWING
    assert supervisor.status().claude_passes == 4


def test_claude_call_is_derived_from_state_and_validated_context(tmp_path: Path) -> None:
    project = tmp_path / "PROJECT.md"
    project.write_text(
        "# Project\n\n## 8. Roadmap (13 phases)\n\nOnly this section is authorized.\n",
        encoding="utf-8",
    )
    prompt_dir = tmp_path / "automation/prompts"
    schema_dir = tmp_path / "automation/schemas"
    prompt_dir.mkdir(parents=True)
    schema_dir.mkdir(parents=True)
    (prompt_dir / "claude-implement.md").write_text(
        Path("automation/prompts/claude-implement.md").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (schema_dir / "claude-result.schema.json").write_text(
        Path("automation/schemas/claude-result.schema.json").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    manifest = _manifest(candidate=None)
    supervisor = _supervisor(tmp_path, manifest)
    supervisor.initialize()
    supervisor.advance_once()
    packet = build_context_packet(
        tmp_path,
        manifest,
        output_root=tmp_path / ".agent-loop" / manifest.slice_id,
    )

    spec = supervisor.prepare_claude_call()

    assert spec.output_path == (tmp_path / ".agent-loop" / manifest.slice_id / "claude-pass-1.json")
    assert spec.schema_path == tmp_path / "automation/schemas/claude-result.schema.json"
    assert spec.budget == manifest.implementation_budget
    assert packet.markdown in spec.prompt_path.read_text(encoding="utf-8")
    assert spec.prompt_sha256 == __import__(
        "tradebot.automation.models", fromlist=["sha256_hex"]
    ).sha256_hex(spec.prompt_path.read_bytes())


def test_claude_call_builds_missing_context_before_launch(tmp_path: Path) -> None:
    project = tmp_path / "PROJECT.md"
    project.write_text(
        "# Project\n\n## 8. Roadmap (13 phases)\n\nOnly this section is authorized.\n",
        encoding="utf-8",
    )
    prompt_dir = tmp_path / "automation/prompts"
    schema_dir = tmp_path / "automation/schemas"
    prompt_dir.mkdir(parents=True)
    schema_dir.mkdir(parents=True)
    (prompt_dir / "claude-implement.md").write_text(
        Path("automation/prompts/claude-implement.md").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (schema_dir / "claude-result.schema.json").write_text(
        Path("automation/schemas/claude-result.schema.json").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    manifest = _manifest(candidate=None)
    supervisor = _supervisor(tmp_path, manifest)
    supervisor.initialize()
    supervisor.advance_once()

    spec = supervisor.prepare_claude_call()

    manifest_sha256 = sha256_hex(canonical_json_bytes(manifest))
    context_dir = tmp_path / ".agent-loop" / manifest.slice_id / "context" / manifest_sha256
    packet = ContextPacket.model_validate_json(
        (context_dir / "context.json").read_text(encoding="utf-8")
    )
    validate_context_packet(tmp_path, packet)
    prompt = spec.prompt_path.read_text(encoding="utf-8")
    _require(packet.markdown in prompt, "launch prompt omitted sealed packet Markdown")
    _require(manifest.objective in prompt, "launch prompt omitted worker objective")
    _require('"allowed_paths"' in prompt, "launch prompt omitted allowed paths")
    _require('"forbidden_paths"' in prompt, "launch prompt omitted forbidden paths")
    _require('"human_only_actions"' in prompt, "launch prompt omitted human boundaries")


def test_manifest_can_rebind_before_init_but_freezes_after_init(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text(
        "# Project\n\n## 8. Roadmap (13 phases)\n\nRebind context.\n",
        encoding="utf-8",
    )
    first = _manifest(candidate=None)
    changed_payload = first.model_dump(mode="python")
    changed_payload["baseline_commit"] = "b" * 40
    rebound = SliceManifest.model_validate(changed_payload)

    ProjectSupervisor(tmp_path, first).prepare_context()
    rebound_supervisor = ProjectSupervisor(tmp_path, rebound)
    rebound_packet = rebound_supervisor.prepare_context()

    first_hash = sha256_hex(canonical_json_bytes(first))
    rebound_hash = sha256_hex(canonical_json_bytes(rebound))
    run_root = tmp_path / ".agent-loop" / first.slice_id / "context"
    _require(
        (run_root / first_hash / "context.json").is_file(),
        "pre-rebind packet was not preserved",
    )
    _require(
        (run_root / rebound_hash / "context.json").is_file(),
        "rebound packet was not sealed",
    )
    _require(
        rebound_packet.manifest_sha256 == rebound_hash,
        "rebound packet has wrong manifest binding",
    )

    rebound_supervisor.initialize()
    action = rebound_supervisor.next_action()
    _require(action.kind == ActionKind.RUN_CLAUDE, "rebound preflight chose the wrong action")
    _require(
        action.input_path == f".agent-loop/{first.slice_id}/context/{rebound_hash}/context.md",
        "next_action did not expose the hash-namespaced context path",
    )
    after_init_payload = rebound.model_dump(mode="python")
    after_init_payload["baseline_commit"] = "c" * 40
    after_init = SliceManifest.model_validate(after_init_payload)
    with pytest.raises(InvalidRunTransitionError, match="different manifest"):
        ProjectSupervisor(tmp_path, after_init).initialize()


class _CrashGitGuard(_GitGuard):
    def __init__(self, crash_after: str) -> None:
        super().__init__()
        self.crash_after = crash_after
        self.crashed = False
        self.head = "1" * 40
        self.baseline = self.head
        self.remote_head = "1" * 40
        self.candidate = "2" * 40
        self.tree = "3" * 40
        self.branch = "master"

    def candidate_digest(self, manifest, *, worktree=False):
        if worktree and self.head != self.baseline:
            return (), "b" * 64
        return ("src/example.py",), self.digest

    def snapshot(self, manifest) -> WorktreeSnapshot:
        del manifest
        return WorktreeSnapshot(
            head_commit=self.head,
            candidate_paths=("src/example.py",),
            preserved_paths=(),
        )

    def current_head(self) -> str:
        return self.head

    def current_branch(self) -> str:
        return self.branch

    def stage_exact(self, paths) -> None:
        assert tuple(paths) == ("src/example.py",)
        if self.crash_after == "stage" and not self.crashed:
            self.crashed = True
            raise RuntimeError("crash after stage")

    def staged_tree(self) -> str:
        return self.tree

    def commit(self, message, expected_head) -> str:
        del message
        assert expected_head == "1" * 40
        self.head = self.candidate
        if self.crash_after == "commit" and not self.crashed:
            self.crashed = True
            raise RuntimeError("crash after commit")
        return self.candidate

    def commit_parent(self, commit) -> str:
        assert commit == self.candidate
        return "1" * 40

    def commit_tree(self, commit) -> str:
        assert commit == self.candidate
        return self.tree

    def remote_branch_head(self, remote, branch):
        assert (remote, branch) == ("origin", self.branch)
        return self.remote_head

    def push_fast_forward(self, remote, branch, commit_sha) -> None:
        assert (remote, branch, commit_sha) == ("origin", self.branch, self.candidate)
        self.remote_head = commit_sha
        if self.crash_after == "push" and not self.crashed:
            self.crashed = True
            raise RuntimeError("crash after push")


class _MultiCommitGitGuard(_GitGuard):
    def __init__(self) -> None:
        super().__init__()
        self.head = "1" * 40
        self.remote = self.head
        self.parents: dict[str, str] = {}
        self.trees: dict[str, str] = {}
        self.next_commits = ["2" * 40, "3" * 40]

    def snapshot(self, manifest) -> WorktreeSnapshot:
        del manifest
        return WorktreeSnapshot(self.head, ("src/example.py",), ())

    def current_head(self) -> str:
        return self.head

    def stage_exact(self, paths) -> None:
        assert tuple(paths) == ("src/example.py",)

    def staged_tree(self) -> str:
        return "4" * 40 if self.head == "1" * 40 else "5" * 40

    def commit(self, message, expected_head) -> str:
        del message
        assert expected_head == self.head
        candidate = self.next_commits.pop(0)
        self.parents[candidate] = self.head
        self.trees[candidate] = "4" * 40 if self.head == "1" * 40 else "5" * 40
        self.head = candidate
        return candidate

    def commit_parent(self, commit) -> str:
        return self.parents[commit]

    def commit_tree(self, commit) -> str:
        return self.trees[commit]

    def remote_branch_head(self, remote, branch):
        del remote, branch
        return self.remote

    def push_fast_forward(self, remote, branch, commit_sha) -> None:
        del remote, branch
        self.remote = commit_sha


@pytest.mark.parametrize("crash_after", ["stage", "commit", "push", "state"])
def test_commit_recovery_is_idempotent_at_every_crash_boundary(
    tmp_path: Path, crash_after: str, monkeypatch
) -> None:
    manifest = _manifest(candidate=None, cowork=False)
    guard = _CrashGitGuard(crash_after)
    supervisor = ProjectSupervisor(
        tmp_path,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=19),
        gate_runner=_GateRunner(passed=True),
        git_guard=guard,
        model_evidence_validator=_usage,
    )
    supervisor.initialize()
    supervisor.advance_once()
    _ingest_claude(supervisor, _claude_result())
    supervisor.run_gates()
    supervisor.ingest_codex(
        _write(
            tmp_path / "approve-crash.json",
            ReviewVerdict(decision="APPROVE", candidate_digest=HASH, findings=()),
        )
    )
    original_transition = supervisor._transition
    if crash_after == "state":
        calls = 0

        def crash_transition(*, target, reason, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("crash before state persistence")
            return original_transition(target=target, reason=reason, **kwargs)

        monkeypatch.setattr(supervisor, "_transition", crash_transition)

    with pytest.raises(RuntimeError, match="crash"):
        supervisor.advance_once()

    restarted = ProjectSupervisor(
        tmp_path,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=20),
        gate_runner=_GateRunner(passed=True),
        git_guard=guard,
        model_evidence_validator=_usage,
    )
    action = restarted.advance_once()

    assert action.kind == ActionKind.COMPLETE
    assert restarted.status().current_state == RunPhase.APPROVED
    assert restarted.status().candidate_commit == guard.candidate
    assert guard.remote_head == guard.candidate


def test_worktree_commit_builds_cowork_bundle_without_reusing_worktree_state(
    tmp_path: Path,
) -> None:
    manifest = _manifest(candidate=None, cowork=True)
    guard = _CrashGitGuard("never")
    supervisor = ProjectSupervisor(
        tmp_path,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=21),
        gate_runner=_GateRunner(passed=True),
        git_guard=guard,
        model_evidence_validator=_usage,
    )
    supervisor.initialize()
    supervisor.advance_once()
    _ingest_claude(supervisor, _claude_result())
    supervisor.run_gates()
    supervisor.ingest_codex(
        _write(
            tmp_path / "approve-worktree.json",
            ReviewVerdict(decision="APPROVE", candidate_digest=HASH, findings=()),
        )
    )

    action = supervisor.advance_once()

    assert action.kind == ActionKind.COWORK_REQUIRED
    assert (tmp_path / "reports/agent-loop/phase-7b-slice-4/cowork-audit.json").is_file()


def test_worktree_commit_targets_checked_out_feature_branch(tmp_path: Path) -> None:
    manifest = _manifest(candidate=None, cowork=False)
    guard = _CrashGitGuard("never")
    guard.branch = "codex/phase-9"
    supervisor = ProjectSupervisor(
        tmp_path,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=22),
        gate_runner=_GateRunner(passed=True),
        git_guard=guard,
        model_evidence_validator=_usage,
    )
    supervisor.initialize()
    supervisor.advance_once()
    _ingest_claude(supervisor, _claude_result())
    supervisor.run_gates()
    supervisor.ingest_codex(
        _write(
            tmp_path / "approve-feature.json",
            ReviewVerdict(decision="APPROVE", candidate_digest=HASH, findings=()),
        )
    )

    action = supervisor.advance_once()

    assert action.kind == ActionKind.COMPLETE
    intent = json.loads(next((tmp_path / ".agent-loop").rglob("commit-intent-1.json")).read_text())
    assert intent["branch"] == "codex/phase-9"


def test_commit_recovery_rejects_branch_drift_after_crash(tmp_path: Path) -> None:
    # A commit intent binds the branch that was checked out when it was
    # recorded. If the worktree's checked-out branch drifts before a crashed
    # commit is retried -- e.g. someone switches branches concurrently -- the
    # recovery path must fail closed rather than pushing the reviewed commit
    # to whatever branch happens to be checked out now.
    manifest = _manifest(candidate=None, cowork=False)
    guard = _CrashGitGuard("commit")
    supervisor = ProjectSupervisor(
        tmp_path,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=24),
        gate_runner=_GateRunner(passed=True),
        git_guard=guard,
        model_evidence_validator=_usage,
    )
    supervisor.initialize()
    supervisor.advance_once()
    _ingest_claude(supervisor, _claude_result())
    supervisor.run_gates()
    supervisor.ingest_codex(
        _write(
            tmp_path / "approve-branch-drift.json",
            ReviewVerdict(decision="APPROVE", candidate_digest=HASH, findings=()),
        )
    )

    with pytest.raises(RuntimeError, match="crash"):
        supervisor.advance_once()

    guard.branch = "codex/other-branch"
    restarted = ProjectSupervisor(
        tmp_path,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=25),
        gate_runner=_GateRunner(passed=True),
        git_guard=guard,
        model_evidence_validator=_usage,
    )

    with pytest.raises(EvidenceIngestError, match="branch drifted"):
        restarted.advance_once()


def _real_git(cwd: Path, *args: str) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        ["git", *args],
        cwd=cwd,
        text=True,
        capture_output=True,
        check=False,
        shell=False,
        stdin=subprocess.DEVNULL,
    )
    assert result.returncode == 0, f"git {args} failed: {result.stderr}"
    return result


def test_real_git_guard_rejects_branch_drift_during_staging_and_blocks_completion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Adversarial reproduction of the exact TOCTOU an independent review
    # flagged: ProjectSupervisor's own branch check only runs once, at the
    # start of _commit_candidate. A concurrent `git checkout` to a different
    # local branch pointing at the identical HEAD commit -- happening later,
    # e.g. during stage_exact -- passes every SHA-based check (HEAD, tree,
    # digest) untouched, since none of them observe branch identity. Only a
    # fresh branch recheck immediately at the Git mutation boundary can catch
    # it. This test drives the real GitGuard (not a scripted fake) against a
    # real repository, injects the checkout exactly where the review said it
    # could happen, and proves the run neither commits, nor pushes, nor
    # writes a final result, nor reports COMPLETE.
    repo = tmp_path / "repo"
    repo.mkdir()
    _real_git(repo, "init", "-b", "codex/phase-9")
    _real_git(repo, "config", "user.email", "test@example.com")
    _real_git(repo, "config", "user.name", "Test")
    # Mirrors the project's real .gitignore, which excludes the loop's own
    # runtime state directory -- without it, the supervisor's own
    # .agent-loop/<slice>/*.json bookkeeping would show up as unexpected
    # worktree changes and the test would never reach the staging boundary
    # this race targets.
    (repo / ".gitignore").write_bytes(b"/.agent-loop/\n")
    (repo / "PROJECT.md").write_bytes(b"baseline\n")
    (repo / "src").mkdir()
    (repo / "src" / "allowed.py").write_bytes(b"x = 1\n")
    _real_git(repo, "add", "-A")
    _real_git(repo, "commit", "-m", "baseline")
    baseline = _real_git(repo, "rev-parse", "HEAD").stdout.strip()
    # A second local branch, pointing at the exact same commit as the branch
    # actually under review -- the same-HEAD condition the race depends on.
    _real_git(repo, "branch", "drifted-branch")

    (repo / "src" / "allowed.py").write_bytes(b"x = 2\n")

    slice_id = "branch-drift-race"
    payload = valid_manifest_dict()
    payload.update(
        {
            "slice_id": slice_id,
            "baseline_commit": baseline,
            "candidate_commit": None,
            "allowed_paths": ["src/allowed.py"],
            "cowork_required": False,
            "artifact_paths": [
                f"reports/agent-loop/{slice_id}/cowork-audit.json",
                f"reports/agent-loop/{slice_id}/final-result.json",
            ],
        }
    )
    manifest = SliceManifest.model_validate(payload)

    guard = GitGuard(repo)
    real_stage_exact = guard.stage_exact

    def _checkout_drifted_branch_then_stage(paths: object) -> None:
        _real_git(repo, "checkout", "drifted-branch")
        real_stage_exact(paths)

    monkeypatch.setattr(guard, "stage_exact", _checkout_drifted_branch_then_stage)

    supervisor = ProjectSupervisor(
        repo,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=26),
        gate_runner=_GateRunner(passed=True),
        git_guard=guard,
        model_evidence_validator=_usage,
    )
    supervisor.initialize()
    supervisor.advance_once()
    _ingest_claude(supervisor, _claude_result())
    supervisor.run_gates()
    _, real_digest = guard.candidate_digest(manifest, worktree=True)
    supervisor.ingest_codex(
        _write(
            tmp_path / "approve-real-drift.json",
            ReviewVerdict(decision="APPROVE", candidate_digest=real_digest, findings=()),
        )
    )
    assert supervisor.status().current_state == RunPhase.COMMITTING

    with pytest.raises(CommitEligibilityError, match="branch drifted"):
        supervisor.advance_once()

    assert _real_git(repo, "rev-parse", "HEAD").stdout.strip() == baseline
    assert supervisor.status().current_state == RunPhase.COMMITTING
    run_dir = repo / ".agent-loop" / slice_id
    assert not list(run_dir.glob("commit-result-*.json"))
    result_path = repo / "reports" / "agent-loop" / slice_id / "final-result.json"
    assert not result_path.exists()


def test_cowork_revise_creates_a_new_pass_bound_commit_and_audit_bundle(
    tmp_path: Path,
) -> None:
    manifest = _manifest(candidate=None, cowork=True)
    _install_worker_context(tmp_path, manifest)
    guard = _MultiCommitGitGuard()
    supervisor = ProjectSupervisor(
        tmp_path,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=22),
        gate_runner=_GateRunner(passed=True),
        git_guard=guard,
        model_evidence_validator=_usage,
    )
    supervisor.initialize()
    supervisor.advance_once()
    _ingest_claude(supervisor, _claude_result())
    supervisor.run_gates()
    supervisor.ingest_codex(
        _write(
            tmp_path / "approve-first.json",
            ReviewVerdict(decision="APPROVE", candidate_digest=HASH, findings=()),
        )
    )
    supervisor.advance_once()
    finding = {
        "fingerprint": "6" * 64,
        "severity": "important",
        "requirement": "Remediate the committed candidate.",
        "path": "src/example.py",
        "line": 1,
        "explanation": "Simulated Cowork rejection.",
        "remediation_criteria": "Produce a second reviewed commit.",
    }
    supervisor.ingest_cowork(
        _write(
            tmp_path / "cowork-revise.json",
            CoworkVerdict(decision="REVISE", candidate_commit="2" * 40, findings=(finding,)),
        )
    )
    remediation_spec = supervisor.prepare_claude_call()
    remediation_prompt = remediation_spec.prompt_path.read_text(encoding="utf-8")
    assert "Bound Cowork audit evidence" in remediation_prompt
    assert '"fingerprint":"' + "6" * 64 in remediation_prompt
    _ingest_claude(supervisor, _claude_result(remediated=True))
    supervisor.run_gates()
    supervisor.ingest_codex(
        _write(
            tmp_path / "approve-second.json",
            ReviewVerdict(decision="APPROVE", candidate_digest=HASH, findings=()),
        )
    )

    action = supervisor.advance_once()

    assert action.kind == ActionKind.COWORK_REQUIRED
    assert supervisor.status().candidate_commit == "3" * 40
    assert (tmp_path / ".agent-loop/phase-7b-slice-4/commit-result-1.json").is_file()
    assert (tmp_path / ".agent-loop/phase-7b-slice-4/commit-result-2.json").is_file()
    assert (tmp_path / ".agent-loop/phase-7b-slice-4/cowork-audits" / f"{'2' * 40}.json").is_file()


def test_preapproved_candidate_rejection_commits_worktree_remediation(
    tmp_path: Path,
) -> None:
    manifest = _manifest(candidate="1" * 40, cowork=False)
    guard = _MultiCommitGitGuard()
    supervisor = ProjectSupervisor(
        tmp_path,
        manifest,
        now=_Clock(),
        uuid_factory=lambda: UUID(int=23),
        gate_runner=_GateRunner(passed=True),
        git_guard=guard,
        model_evidence_validator=_usage,
    )
    supervisor.initialize()
    supervisor.advance_once()
    supervisor.advance_once()
    supervisor.run_gates()
    finding = {
        "fingerprint": "7" * 64,
        "severity": "important",
        "requirement": "Remediate the adopted candidate.",
        "path": "src/example.py",
        "line": 1,
        "explanation": "Simulated Codex rejection.",
        "remediation_criteria": "Commit the worktree correction.",
    }
    supervisor.ingest_codex(
        _write(
            tmp_path / "preapproved-revise.json",
            ReviewVerdict(decision="REVISE", candidate_digest=HASH, findings=(finding,)),
        )
    )
    _ingest_claude(supervisor, _claude_result(remediated=True))
    supervisor.run_gates()
    supervisor.ingest_codex(
        _write(
            tmp_path / "preapproved-approve.json",
            ReviewVerdict(decision="APPROVE", candidate_digest=HASH, findings=()),
        )
    )

    action = supervisor.advance_once()

    assert action.kind == ActionKind.COMPLETE
    assert supervisor.status().candidate_commit == "2" * 40
    assert (tmp_path / ".agent-loop/phase-7b-slice-4/commit-result-1.json").is_file()
