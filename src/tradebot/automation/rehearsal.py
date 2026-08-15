"""Token-free end-to-end rehearsal of the deterministic project supervisor."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

from tradebot.automation.git_guard import WorktreeSnapshot
from tradebot.automation.models import (
    ClaudeResult,
    CoworkVerdict,
    GateReport,
    ProjectObjective,
    ProjectRecord,
    ReviewVerdict,
    SliceManifest,
    UsageRecord,
    canonical_json_bytes,
    sha256_hex,
)
from tradebot.automation.supervisor import (
    ProjectSupervisor,
    advance_project_record,
    select_project_transition,
)

_DIGEST = "a" * 64


class _Clock:
    def __init__(self) -> None:
        self.value = datetime(2026, 7, 27, 2, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        self.value += timedelta(microseconds=1)
        return self.value


class _Gates:
    def __init__(self, outcomes: tuple[bool, ...]) -> None:
        self.outcomes = list(outcomes)

    def run(self, manifest: SliceManifest, *, now) -> GateReport:
        del now
        if not self.outcomes:
            raise ValueError("rehearsal exhausted its gate outcomes")
        return GateReport(
            manifest_sha256=sha256_hex(canonical_json_bytes(manifest)),
            passed=self.outcomes.pop(0),
            commands=(),
        )


class _Git:
    def __init__(self, baseline: str, candidate: str, *, branch: str = "codex/phase-9") -> None:
        self.baseline = baseline
        self.head = baseline
        self.remote = baseline
        self.candidate = candidate
        self.tree = sha256_hex(candidate.encode("utf-8"))[:40]
        # Models the checked-out feature branch this rehearsal always
        # targets -- deliberately never "master", the branch this loop must
        # never push unaudited work to. Kept fixed for the fake's lifetime
        # since the rehearsal never simulates a concurrent checkout.
        self.branch = branch

    def candidate_digest(self, manifest, *, worktree=False):
        del manifest, worktree
        return ("src/example.py",), _DIGEST

    def assert_candidate_scope(self, manifest, *, baseline, candidate):
        del manifest, baseline, candidate
        return ("src/example.py",)

    def current_branch(self) -> str:
        return self.branch

    def assert_commit_eligible(
        self, manifest, gate_report, review, *, worktree=False, branch=None
    ) -> None:
        del manifest, gate_report, review, worktree
        if branch is not None and branch != self.branch:
            raise ValueError("rehearsal branch drifted")

    def snapshot(self, manifest) -> WorktreeSnapshot:
        del manifest
        return WorktreeSnapshot(self.head, ("src/example.py",), ())

    def current_head(self) -> str:
        return self.head

    def stage_exact(self, paths) -> None:
        if tuple(paths) != ("src/example.py",):
            raise ValueError("rehearsal stage scope drifted")

    def staged_tree(self) -> str:
        return self.tree

    def commit(self, message, expected_head) -> str:
        del message
        if expected_head != self.head:
            raise ValueError("rehearsal HEAD drifted")
        self.head = self.candidate
        return self.candidate

    def commit_parent(self, commit) -> str:
        if commit != self.candidate:
            raise ValueError("unexpected rehearsal commit")
        return self.baseline

    def commit_tree(self, commit) -> str:
        if commit != self.candidate:
            raise ValueError("unexpected rehearsal commit")
        return self.tree

    def remote_branch_head(self, remote, branch):
        del remote, branch
        return self.remote

    def push_fast_forward(self, remote, branch, commit_sha) -> None:
        del remote, branch
        self.remote = commit_sha


def _manifest(slice_id: str, *, cowork_required: bool) -> SliceManifest:
    return SliceManifest.model_validate(
        {
            "schema_version": 1,
            "slice_id": slice_id,
            "objective": f"Token-free rehearsal for {slice_id}.",
            "baseline_commit": "1" * 40,
            "candidate_commit": None,
            "requirement_sources": ["PROJECT.md"],
            "allowed_paths": ["src/example.py"],
            "forbidden_paths": [".env"],
            "artifact_paths": [
                f"reports/agent-loop/{slice_id}/cowork-audit.json",
                f"reports/agent-loop/{slice_id}/final-result.json",
            ],
            "gates": [{"name": "simulated", "argv": ["python", "-V"], "timeout_seconds": 5}],
            "invariants": ["No model, network, Git, broker, or secret access."],
            "reviewer_criteria": ["All deterministic transitions match the fixture."],
            "cowork_required": cowork_required,
            "human_only_actions": ["Gate A", "Gate B", "live trading"],
            "model_routing": {
                "codex_coordinator": "gpt-5.6-sol",
                "codex_effort": "xhigh",
                "claude_implementer": "sonnet",
                "claude_effort": "medium",
                "cowork_auditor": "opus",
                "cowork_effort": "max",
            },
            "context_sources": [
                {
                    "path": "PROJECT.md",
                    "headings": ["## Rehearsal"],
                    "max_bytes": 1024,
                }
            ],
            "implementation_budget": {
                "max_turns": 2,
                "max_budget_usd": "0.01",
                "max_context_bytes": 4096,
            },
            "remediation_budget": {
                "max_turns": 2,
                "max_budget_usd": "0.01",
                "max_context_bytes": 4096,
            },
            "max_remediation_passes": 2,
            "same_finding_limit": 2,
        }
    )


def _usage(path: Path) -> UsageRecord:
    moment = datetime(2026, 7, 27, 2, 0, tzinfo=UTC)
    return UsageRecord(
        participant="claude",
        model="simulated",
        effort="medium",
        turns=0,
        started_at=moment,
        completed_at=moment,
        packet_sha256=_DIGEST,
        result_sha256=sha256_hex(path.read_bytes()),
    )


def _write(path: Path, model: Any) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(canonical_json_bytes(model))
    return path


def _record(trace: list[str], slice_id: str, value: Any) -> None:
    rendered = value.value if hasattr(value, "value") else str(value)
    trace.append(f"{slice_id}:{rendered}")


def _claude(supervisor: ProjectSupervisor, *, remediated: bool) -> None:
    record = supervisor.status()
    result = ClaudeResult(
        outcome="REMEDIATED" if remediated else "IMPLEMENTED",
        changed_files=("src/example.py",),
        commands=(),
        assumptions=(),
        unresolved_issues=(),
        requested_next_state="VERIFYING",
    )
    path = (
        supervisor.repo
        / ".agent-loop"
        / supervisor.manifest.slice_id
        / f"claude-pass-{record.claude_passes + 1}.json"
    )
    supervisor.ingest_claude(_write(path, result))


def run_token_free_rehearsal(repo: Path, fixture: dict[str, Any]) -> dict[str, Any]:
    """Execute two complete supervisor paths using only deterministic fakes."""
    slices = fixture.get("slices")
    expected_trace = fixture.get("expected_trace")
    if not isinstance(slices, list) or len(slices) != 2 or not isinstance(expected_trace, list):
        raise ValueError("rehearsal fixture must define two slices and an exact trace")
    (repo / "PROJECT.md").write_text(
        "# Rehearsal\n\n## Rehearsal\n\nBounded fixture context.\n", encoding="utf-8"
    )
    trace: list[str] = []
    commits: list[str] = []
    objectives: list[ProjectObjective] = []
    for index, spec in enumerate(slices):
        slice_id = str(spec["id"])
        cowork_required = bool(spec["cowork_required"])
        outcomes = (False, True) if index == 0 else (True, True)
        manifest = _manifest(slice_id, cowork_required=cowork_required)
        if commits:
            manifest = manifest.model_copy(update={"baseline_commit": commits[-1]})
        manifest_path = repo / "automation" / "manifests" / f"{slice_id}.json"
        _write(manifest_path, manifest)
        objectives.append(
            ProjectObjective(
                phase=7,
                slice_id=slice_id,
                manifest_path=f"automation/manifests/{slice_id}.json",
                manifest_sha256=sha256_hex(canonical_json_bytes(manifest)),
            )
        )
        candidate = str(index + 2) * 40
        supervisor = ProjectSupervisor(
            repo,
            manifest,
            now=_Clock(),
            uuid_factory=lambda: UUID(int=index + 1),
            gate_runner=_Gates(outcomes),
            git_guard=_Git(manifest.baseline_commit, candidate, branch="codex/phase-9"),
            model_evidence_validator=_usage,
        )
        supervisor.initialize()
        _record(trace, slice_id, supervisor.status().current_state)
        _record(trace, slice_id, supervisor.advance_once().kind)
        _claude(supervisor, remediated=False)
        _record(trace, slice_id, supervisor.next_action().kind)
        action = supervisor.run_gates()
        _record(trace, slice_id, action.kind)
        if index == 0:
            _claude(supervisor, remediated=True)
            _record(trace, slice_id, supervisor.next_action().kind)
            _record(trace, slice_id, supervisor.run_gates().kind)
        else:
            finding = {
                "fingerprint": _DIGEST,
                "severity": "important",
                "requirement": "Exercise remediation.",
                "path": "src/example.py",
                "line": 1,
                "explanation": "Simulated review defect.",
                "remediation_criteria": "Run the bounded remediation path.",
            }
            supervisor.ingest_codex(
                _write(
                    repo / f"{slice_id}-revise.json",
                    ReviewVerdict(decision="REVISE", candidate_digest=_DIGEST, findings=(finding,)),
                )
            )
            _record(trace, slice_id, supervisor.next_action().kind)
            _claude(supervisor, remediated=True)
            _record(trace, slice_id, supervisor.next_action().kind)
            _record(trace, slice_id, supervisor.run_gates().kind)
        supervisor.ingest_codex(
            _write(
                repo / f"{slice_id}-approve.json",
                ReviewVerdict(decision="APPROVE", candidate_digest=_DIGEST, findings=()),
            )
        )
        _record(trace, slice_id, supervisor.advance_once().kind)
        if cowork_required:
            supervisor.ingest_cowork(
                _write(
                    repo / f"{slice_id}-cowork.json",
                    CoworkVerdict(decision="APPROVE", candidate_commit=candidate, findings=()),
                )
            )
            _record(trace, slice_id, supervisor.next_action().kind)
        commits.append(candidate)

    next_manifest = _manifest("phase-8-slice-1", cowork_required=False).model_copy(
        update={"baseline_commit": commits[-1]}
    )
    _write(repo / "automation/manifests/phase-8-slice-1.json", next_manifest)
    objectives.append(
        ProjectObjective(
            phase=8,
            slice_id="phase-8-slice-1",
            manifest_path="automation/manifests/phase-8-slice-1.json",
            manifest_sha256=sha256_hex(canonical_json_bytes(next_manifest)),
        )
    )
    project = ProjectRecord(
        schema_version=1,
        current_phase=7,
        current_slice_id=str(slices[-1]["id"]),
        latest_audited_commit=commits[-2],
        required_gate="NONE",
        approved_roadmap=tuple(objectives),
        objective_index=1,
    )
    _write(repo / ".agent-loop/project-state.json", project)
    advanced, action = advance_project_record(repo, project)
    _record(trace, "project", action)
    gate_a = project.model_copy(update={"current_phase": 9, "required_gate": "GATE_A"})
    gate_b = project.model_copy(update={"current_phase": 13, "required_gate": "GATE_B"})
    gate_boundaries = [
        select_project_transition(gate_a, audits_approved=True).value,
        select_project_transition(gate_b, audits_approved=True).value,
    ]
    if trace != expected_trace:
        raise ValueError(f"rehearsal trace mismatch: {trace!r}")
    return {
        "fixture": fixture.get("fixture"),
        "gate_boundaries": gate_boundaries,
        "model_calls": 0,
        "passed": True,
        "project_phase": advanced.current_phase,
        "slices": len(slices),
        "trace_sha256": sha256_hex(
            (json.dumps(trace, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")
        ),
    }
