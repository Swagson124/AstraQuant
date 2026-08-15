"""Deterministic one-transition supervisor for autonomous slice runs."""

from __future__ import annotations

import os
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import ValidationError, field_validator

from tradebot.automation.artifacts import (
    build_human_request,
    write_cowork_audit_bundle,
    write_final_result,
    write_human_request,
)
from tradebot.automation.context import (
    ContextPacket,
    ContextPacketError,
    build_context_packet,
    validate_context_packet,
)
from tradebot.automation.git_guard import GitGuard
from tradebot.automation.model_runner import validate_model_evidence
from tradebot.automation.models import (
    ClaudeOutcome,
    ClaudeResult,
    CoworkAuditBundle,
    CoworkDecision,
    CoworkVerdict,
    FinalResult,
    GateReport,
    ModelBudget,
    ProjectRecord,
    ReviewDecision,
    ReviewVerdict,
    RunPhase,
    RunRecord,
    SliceManifest,
    StrictModel,
    UsageRecord,
    canonical_json_bytes,
    sha256_hex,
)
from tradebot.automation.state_store import InvalidRunTransitionError, RunStateStore
from tradebot.automation.verification import GateRunner


class ActionKind(StrEnum):
    """External or terminal action selected by the deterministic supervisor."""

    RUN_CLAUDE = "RUN_CLAUDE"
    RUN_GATES = "RUN_GATES"
    CODEX_PLAN_REQUIRED = "CODEX_PLAN_REQUIRED"
    CODEX_REVIEW_REQUIRED = "CODEX_REVIEW_REQUIRED"
    COWORK_REQUIRED = "COWORK_REQUIRED"
    HUMAN_REQUIRED = "HUMAN_REQUIRED"
    WAIT_UNTIL = "WAIT_UNTIL"
    BLOCKED = "BLOCKED"
    COMPLETE = "COMPLETE"


class SupervisorAction(StrictModel):
    """One deterministic next action."""

    kind: ActionKind
    slice_id: str
    input_path: str | None = None
    output_path: str | None = None
    not_before: datetime | None = None

    @field_validator("not_before")
    @classmethod
    def _utc(cls, value: datetime | None) -> datetime | None:
        if value is not None and (value.tzinfo is None or value.utcoffset() != timedelta(0)):
            raise ValueError("not_before must be timezone-aware UTC")
        return value


class SupervisorError(Exception):
    """Base supervisor error."""


class EvidenceIngestError(SupervisorError):
    """External evidence is malformed, stale, or inconsistent."""


class BoundGateEvidence(StrictModel):
    """Gate outcome bound to one immutable manifest, pass, and candidate."""

    schema_version: int = 1
    slice_id: str
    manifest_sha256: str
    pass_index: int
    candidate_digest: str
    candidate_paths: tuple[str, ...]
    invocation_id: UUID
    gate_report: GateReport


class ClaudeCallSpec(StrictModel):
    """Canonical state-derived arguments for one bounded Claude invocation."""

    mode: Literal["implementation", "remediation"]
    prompt_path: Path
    schema_path: Path
    output_path: Path
    model: str
    effort: Literal["medium", "high"]
    budget: ModelBudget
    prompt_sha256: str


class CommitIntent(StrictModel):
    """Crash-safe authorization recorded before any Git mutation."""

    schema_version: int = 1
    slice_id: str
    manifest_sha256: str
    gate_evidence_sha256: str
    review_sha256: str
    pass_index: int
    expected_head: str
    candidate_paths: tuple[str, ...]
    stage_paths: tuple[str, ...]
    candidate_digest: str
    message: str
    remote: str
    branch: str


class PreparedCommit(StrictModel):
    """Index tree bound to an intent before a commit is created."""

    schema_version: int = 1
    intent_sha256: str
    tree_sha: str


class CommitResult(StrictModel):
    """Crash-safe proof that the exact authorized commit reached the remote."""

    schema_version: int = 1
    intent_sha256: str
    candidate_commit: str
    remote: str
    branch: str
    remote_commit: str


class ProjectPlanEvidence(StrictModel):
    """Hash binding for one coordinator-authored future slice manifest."""

    schema_version: int = 1
    project_sha256: str
    objective_index: int
    manifest_path: str
    manifest_sha256: str


def select_project_transition(project: ProjectRecord, *, audits_approved: bool) -> ActionKind:
    """Preserve gate/audit boundaries while allowing ordinary auto-progression."""
    if project.required_gate in ("GATE_A", "GATE_B"):
        return ActionKind.HUMAN_REQUIRED
    if not audits_approved:
        return ActionKind.COWORK_REQUIRED
    return ActionKind.COMPLETE


def _persist_project_record(
    repo: Path, expected: ProjectRecord, updated: ProjectRecord
) -> ProjectRecord:
    path = repo.resolve() / ".agent-loop/project-state.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise EvidenceIngestError("project-state path is a symlink")
    if path.exists():
        current = ProjectRecord.model_validate_json(path.read_text(encoding="utf-8"))
        if current == updated:
            return updated
        if current != expected:
            raise EvidenceIngestError("persisted project state is stale")
    content = canonical_json_bytes(updated)
    descriptor, temporary_name = tempfile.mkstemp(dir=path.parent, prefix=".project-state.")
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except OSError as exc:
        raise EvidenceIngestError("could not persist project progression") from exc
    finally:
        temporary.unlink(missing_ok=True)
    return updated


def advance_project_record(
    repo: Path,
    project: ProjectRecord,
) -> tuple[ProjectRecord, ActionKind]:
    """Derive and persist the next approved objective from terminal local evidence."""
    if not project.approved_roadmap:
        raise SupervisorError("automatic project progression requires an approved roadmap")
    if project.required_gate in ("GATE_A", "GATE_B"):
        return project, ActionKind.HUMAN_REQUIRED
    root = repo.resolve()
    path = repo.resolve() / ".agent-loop/project-state.json"
    if path.exists():
        persisted = ProjectRecord.model_validate_json(path.read_text(encoding="utf-8"))
        if persisted != project:
            raise EvidenceIngestError("persisted project state is stale")
    current = project.approved_roadmap[project.objective_index]
    manifest_path = root / current.manifest_path
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise EvidenceIngestError("current roadmap manifest is unavailable")
    manifest = SliceManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    if (
        manifest.slice_id != current.slice_id
        or current.manifest_sha256 is None
        or sha256_hex(canonical_json_bytes(manifest)) != current.manifest_sha256
    ):
        raise EvidenceIngestError("current roadmap manifest binding is invalid")
    run = RunStateStore(root / ".agent-loop").load(current.slice_id, manifest=manifest)
    if run.current_state != RunPhase.APPROVED or run.candidate_commit is None:
        raise EvidenceIngestError("current roadmap objective is not approved")
    next_index = project.objective_index + 1
    terminal_replay = (
        next_index >= len(project.approved_roadmap)
        and project.latest_audited_commit == run.candidate_commit
    )
    if manifest.baseline_commit != project.latest_audited_commit and not terminal_replay:
        raise EvidenceIngestError("project audited commit does not match the current baseline")
    if manifest.cowork_required:
        bundle_path = root / f"reports/agent-loop/{current.slice_id}/cowork-audit.json"
        bundle = CoworkAuditBundle.model_validate_json(bundle_path.read_text(encoding="utf-8"))
        verdict_path = (
            root / ".agent-loop" / current.slice_id / f"cowork-verdict-{run.candidate_commit}.json"
        )
        verdict = CoworkVerdict.model_validate_json(verdict_path.read_text(encoding="utf-8"))
        if (
            bundle.candidate_commit != run.candidate_commit
            or bundle.manifest_sha256 != run.manifest_sha256
            or verdict.decision != CoworkDecision.APPROVE
            or verdict.candidate_commit != run.candidate_commit
        ):
            raise EvidenceIngestError("Cowork approval does not bind the approved run")
    if next_index >= len(project.approved_roadmap):
        if terminal_replay:
            return project, ActionKind.COMPLETE
        completed = project.model_copy(update={"latest_audited_commit": run.candidate_commit})
        return _persist_project_record(root, project, completed), ActionKind.COMPLETE
    next_objective = project.approved_roadmap[next_index]
    if next_objective.required_gate in ("GATE_A", "GATE_B"):
        pending = project.model_copy(update={"required_gate": next_objective.required_gate})
        return (
            _persist_project_record(root, project, pending),
            ActionKind.HUMAN_REQUIRED,
        )
    next_manifest_path = root / next_objective.manifest_path
    if next_objective.manifest_sha256 is None or not next_manifest_path.is_file():
        return project, ActionKind.CODEX_PLAN_REQUIRED
    next_manifest = SliceManifest.model_validate_json(
        next_manifest_path.read_text(encoding="utf-8")
    )
    if (
        next_manifest.slice_id != next_objective.slice_id
        or sha256_hex(canonical_json_bytes(next_manifest)) != next_objective.manifest_sha256
        or next_manifest.baseline_commit != run.candidate_commit
    ):
        raise EvidenceIngestError("next roadmap manifest binding is invalid")
    advanced = project.model_copy(
        update={
            "current_phase": next_objective.phase,
            "current_slice_id": next_objective.slice_id,
            "latest_audited_commit": run.candidate_commit,
            "required_gate": "NONE",
            "objective_index": next_index,
        }
    )
    return _persist_project_record(root, project, advanced), ActionKind.COMPLETE


def ingest_project_plan(repo: Path, project: ProjectRecord, manifest_path: Path) -> ProjectRecord:
    """Bind one planned manifest to the exact next approved roadmap objective."""
    next_index = project.objective_index + 1
    if next_index >= len(project.approved_roadmap):
        raise EvidenceIngestError("project has no future objective to plan")
    objective = project.approved_roadmap[next_index]
    expected_path = repo.resolve() / objective.manifest_path
    if manifest_path.resolve() != expected_path.resolve():
        raise EvidenceIngestError("planned manifest path is not canonical")
    evidence_path = repo.resolve() / ".agent-loop" / f"project-plan-{next_index}.json"
    if objective.manifest_sha256 is not None:
        evidence = ProjectPlanEvidence.model_validate_json(
            evidence_path.read_text(encoding="utf-8")
        )
        prior_objectives = list(project.approved_roadmap)
        prior_objectives[next_index] = objective.model_copy(update={"manifest_sha256": None})
        prior_project = project.model_copy(update={"approved_roadmap": tuple(prior_objectives)})
        if (
            evidence.project_sha256 != sha256_hex(canonical_json_bytes(prior_project))
            or evidence.objective_index != next_index
            or evidence.manifest_path != objective.manifest_path
            or evidence.manifest_sha256 != objective.manifest_sha256
            or sha256_hex(
                canonical_json_bytes(
                    SliceManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))
                )
            )
            != objective.manifest_sha256
        ):
            raise EvidenceIngestError("persisted planned-manifest evidence conflicts")
        return project
    if objective.required_gate != "NONE":
        raise EvidenceIngestError("a human gate precedes the next planning action")
    _, action = advance_project_record(repo, project)
    if action != ActionKind.CODEX_PLAN_REQUIRED:
        raise EvidenceIngestError("project is not awaiting a planned manifest")
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise EvidenceIngestError("planned manifest is unavailable")
    manifest = SliceManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    current = project.approved_roadmap[project.objective_index]
    current_manifest = SliceManifest.model_validate_json(
        (repo.resolve() / current.manifest_path).read_text(encoding="utf-8")
    )
    run = RunStateStore(repo.resolve() / ".agent-loop").load(
        current.slice_id, manifest=current_manifest
    )
    if manifest.slice_id != objective.slice_id or manifest.baseline_commit != run.candidate_commit:
        raise EvidenceIngestError("planned manifest targets the wrong slice or baseline")
    manifest_hash = sha256_hex(canonical_json_bytes(manifest))
    objectives = list(project.approved_roadmap)
    objectives[next_index] = objective.model_copy(update={"manifest_sha256": manifest_hash})
    updated = project.model_copy(update={"approved_roadmap": tuple(objectives)})
    evidence = ProjectPlanEvidence(
        schema_version=1,
        project_sha256=sha256_hex(canonical_json_bytes(project)),
        objective_index=next_index,
        manifest_path=objective.manifest_path,
        manifest_sha256=manifest_hash,
    )
    _write_runtime_once(evidence_path, evidence)
    return _persist_project_record(repo, project, updated)


def _write_runtime_once(path: Path, model: StrictModel) -> Path:
    content = canonical_json_bytes(model)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise EvidenceIngestError(f"runtime evidence path is a symlink: {path}")
    if path.exists():
        if path.read_bytes() != content:
            raise EvidenceIngestError(f"runtime evidence conflicts: {path}")
        return path
    try:
        with path.open("xb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as exc:
        raise EvidenceIngestError(f"could not persist runtime evidence: {path}") from exc
    return path


def _write_bytes_once(path: Path, content: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise EvidenceIngestError(f"runtime path is a symlink: {path}")
    if path.exists():
        if not path.is_file() or path.read_bytes() != content:
            raise EvidenceIngestError(f"runtime content conflicts: {path}")
        return path
    try:
        with path.open("xb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as exc:
        raise EvidenceIngestError(f"could not persist runtime content: {path}") from exc
    return path


def _validate_claude_evidence(output_path: Path) -> UsageRecord:
    validate_model_evidence(output_path)
    usage_path = output_path.with_name(f"{output_path.name}.usage.json")
    try:
        usage = UsageRecord.model_validate_json(usage_path.read_text(encoding="utf-8"))
    except (OSError, ValidationError, ValueError) as exc:
        raise EvidenceIngestError("Claude usage evidence is missing or malformed") from exc
    pass_number = output_path.stem.removeprefix("claude-pass-")
    prompt_path = output_path.parent / f"prompts/claude-pass-{pass_number}.md"
    try:
        prompt_hash = sha256_hex(prompt_path.read_bytes())
        result_hash = sha256_hex(output_path.read_bytes())
    except OSError as exc:
        raise EvidenceIngestError("canonical Claude prompt or result is missing") from exc
    if (
        usage.participant != "claude"
        or usage.packet_sha256 != prompt_hash
        or usage.result_sha256 != result_hash
    ):
        raise EvidenceIngestError("Claude usage does not bind the canonical prompt and result")
    return usage


class ProjectSupervisor:
    """Coordinate one slice from validated local state and evidence."""

    def __init__(
        self,
        repo: Path,
        manifest: SliceManifest,
        *,
        now: Callable[[], datetime] | None = None,
        uuid_factory: Callable[[], UUID] = uuid4,
        gate_runner: GateRunner | None = None,
        git_guard: GitGuard | None = None,
        model_evidence_validator: Callable[[Path], UsageRecord] = _validate_claude_evidence,
    ) -> None:
        self.repo = repo.resolve()
        self.manifest = manifest
        self._root = self.repo / ".agent-loop"
        self._run_dir = self._root / manifest.slice_id
        self._store = RunStateStore(self._root)
        self._now = now or (lambda: datetime.now(UTC))
        self._uuid_factory = uuid_factory
        self._gate_runner = gate_runner or GateRunner(self.repo, self._root)
        self._git_guard = git_guard or GitGuard(self.repo)
        self._model_evidence_validator = model_evidence_validator

    def _timestamp(self, record: RunRecord | None = None) -> datetime:
        value = self._now()
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise SupervisorError("supervisor clock must return UTC")
        if record is not None and value <= record.updated_at:
            value = record.updated_at + timedelta(microseconds=1)
        return value

    def _event_id(self, record: RunRecord) -> UUID:
        candidate = self._uuid_factory()
        used = {event.event_id for event in record.events}
        while candidate in used:
            candidate = UUID(int=(candidate.int + len(used) + 1) % (1 << 128))
        return candidate

    def initialize(self) -> RunRecord:
        return self._store.initialize(
            self.manifest, now=self._timestamp(), run_id=self._uuid_factory()
        )

    def prepare_context(self) -> ContextPacket:
        """Build or idempotently verify this slice's immutable context packet."""
        return build_context_packet(
            self.repo,
            self.manifest,
            output_root=self._run_dir,
        )

    def status(self) -> RunRecord:
        return self._store.load(self.manifest.slice_id, manifest=self.manifest)

    def _transition(self, *, target: RunPhase, reason: str, **kwargs: Any) -> RunRecord:
        record = self.status()
        return self._store.transition(
            self.manifest.slice_id,
            manifest=self.manifest,
            expected=record.current_state,
            target=target,
            reason=reason,
            now=self._timestamp(record),
            event_id=self._event_id(record),
            **kwargs,
        )

    def _relative(self, path: Path) -> str:
        return path.relative_to(self.repo).as_posix()

    def _gate_path(self, record: RunRecord) -> Path:
        return self._run_dir / f"gate-report-{record.claude_passes}.json"

    def _review_path(self, record: RunRecord) -> Path:
        return self._run_dir / f"review-verdict-{record.claude_passes}.json"

    def _gate_evidence_path(self, record: RunRecord) -> Path:
        return self._run_dir / f"gate-evidence-{record.claude_passes}.json"

    def _manifest_hash(self) -> str:
        return sha256_hex(canonical_json_bytes(self.manifest))

    def _context_path(self, filename: str) -> Path:
        return self._run_dir / "context" / self._manifest_hash() / filename

    def _uses_worktree_candidate(self, record: RunRecord) -> bool:
        return self.manifest.candidate_commit is None or record.claude_passes > 0

    def _candidate_binding(self, record: RunRecord) -> tuple[tuple[str, ...], str]:
        return self._git_guard.candidate_digest(
            self.manifest, worktree=self._uses_worktree_candidate(record)
        )

    def _load_bound_gates(
        self, record: RunRecord, *, revalidate_candidate: bool = True
    ) -> BoundGateEvidence:
        evidence = self._load_model(self._gate_evidence_path(record), BoundGateEvidence)
        if (
            evidence.slice_id != self.manifest.slice_id
            or evidence.manifest_sha256 != self._manifest_hash()
            or evidence.pass_index != record.claude_passes
            or evidence.gate_report.manifest_sha256 != evidence.manifest_sha256
        ):
            raise EvidenceIngestError("gate evidence binding is stale")
        if revalidate_candidate:
            paths, digest = self._candidate_binding(record)
            if evidence.candidate_paths != paths or evidence.candidate_digest != digest:
                raise EvidenceIngestError("candidate or gate evidence binding is stale")
        return evidence

    def _remediation_calls(self, record: RunRecord) -> int:
        return sum(
            event.from_state == RunPhase.REMEDIATING
            and event.to_state in (RunPhase.VERIFYING, RunPhase.NEEDS_HUMAN, RunPhase.BLOCKED)
            for event in record.events
        )

    def _remediation_trigger(self, record: RunRecord) -> tuple[str, StrictModel]:
        transition = next(
            (event for event in reversed(record.events) if event.to_state == RunPhase.REMEDIATING),
            None,
        )
        if transition is None:
            raise EvidenceIngestError("remediation state has no triggering evidence")
        if transition.from_state == RunPhase.VERIFYING:
            return "gate failure", self._load_bound_gates(record)
        if transition.from_state == RunPhase.REVIEWING:
            return "Codex review", self._load_model(self._review_path(record), ReviewVerdict)
        if transition.from_state == RunPhase.AWAITING_COWORK:
            return "Cowork audit", self._load_model(
                self._cowork_verdict_path(record), CoworkVerdict
            )
        raise EvidenceIngestError("unsupported remediation trigger state")

    def _build_cowork_bundle(self, record: RunRecord) -> Path:
        if record.candidate_commit is None:
            raise EvidenceIngestError("Cowork audit requires a committed candidate")
        gates = self._load_bound_gates(
            record, revalidate_candidate=self.manifest.candidate_commit is not None
        )
        reviews: list[ReviewVerdict] = []
        review_paths = sorted(
            self._run_dir.glob("review-verdict-*.json"),
            key=lambda path: int(path.stem.rsplit("-", 1)[1]),
        )
        for path in review_paths:
            reviews.append(self._load_model(path, ReviewVerdict))
        if not reviews or reviews[-1].decision != ReviewDecision.APPROVE:
            raise EvidenceIngestError("Cowork audit requires a final Codex approval")
        bundle = CoworkAuditBundle(
            schema_version=1,
            slice_id=self.manifest.slice_id,
            manifest_sha256=self._manifest_hash(),
            baseline_commit=self.manifest.baseline_commit,
            candidate_commit=record.candidate_commit,
            requirements=self.manifest.requirement_sources,
            invariants=self.manifest.invariants,
            changed_files=gates.candidate_paths,
            gate_report=gates.gate_report,
            codex_reviews=tuple(reviews),
            prior_rejections=tuple(finding for review in reviews for finding in review.findings),
            carry_forwards=(),
            requested_verdicts=("APPROVE", "REVISE", "HUMAN_REQUIRED"),
            cowork_verdict_schema=CoworkVerdict.model_json_schema(mode="validation"),
            generated_at=record.updated_at,
        )
        canonical_path = (
            self.repo / "reports" / "agent-loop" / self.manifest.slice_id / "cowork-audit.json"
        )
        if canonical_path.exists():
            existing = self._load_model(canonical_path, CoworkAuditBundle)
            if existing == bundle:
                return canonical_path
            prior_verdict = self._load_model(
                self._cowork_verdict_path_for(existing.candidate_commit), CoworkVerdict
            )
            if (
                prior_verdict.decision != CoworkDecision.REVISE
                or prior_verdict.candidate_commit != existing.candidate_commit
            ):
                raise EvidenceIngestError(
                    "Cowork audit bundle conflicts without a prior REVISE verdict"
                )
            archive_path = self._run_dir / "cowork-audits" / f"{existing.candidate_commit}.json"
            _write_runtime_once(archive_path, existing)
            canonical_path.unlink()
        return write_cowork_audit_bundle(self.repo, bundle)

    def _write_approved_result(self, record: RunRecord) -> Path:
        """Persist the exact terminal artifact for an approved run."""
        if record.current_state != RunPhase.APPROVED or record.candidate_commit is None:
            raise EvidenceIngestError("approved result requires an approved committed candidate")
        cowork_verdict = None
        if self.manifest.cowork_required:
            cowork_verdict = self._load_model(self._cowork_verdict_path(record), CoworkVerdict)
            if cowork_verdict.candidate_commit != record.candidate_commit:
                raise EvidenceIngestError("Cowork verdict targets a different commit")
            if cowork_verdict.decision != CoworkDecision.APPROVE:
                raise EvidenceIngestError("approved result requires a Cowork approval")
        return write_final_result(
            self.repo,
            FinalResult(
                schema_version=1,
                slice_id=self.manifest.slice_id,
                manifest_sha256=self._manifest_hash(),
                terminal_state=RunPhase.APPROVED,
                candidate_commit=record.candidate_commit,
                cowork_verdict=cowork_verdict,
                completed_at=record.updated_at,
            ),
        )

    def _human_evidence(self, blocker: str) -> str:
        path = self._run_dir / "human-request.json"
        if not path.exists():
            request = build_human_request(
                blocker=blocker,
                recommendation="Accept the fail-closed supervisor boundary.",
                alternative="Reject the boundary and leave the slice stopped.",
                recommendation_risk="The slice stays paused until the action completes.",
                alternative_risk="Progress remains stopped pending a revised manifest.",
                target=self.manifest.slice_id,
                approve_response=f"approve {self.manifest.slice_id} boundary",
                disapprove_response=f"disapprove {self.manifest.slice_id} boundary",
            )
            write_human_request(self.repo, self.manifest.slice_id, request)
        return f".agent-loop/{self.manifest.slice_id}/human-request.json"

    def _commit_intent_path(self, record: RunRecord) -> Path:
        return self._run_dir / f"commit-intent-{record.claude_passes}.json"

    def _prepared_commit_path(self, record: RunRecord) -> Path:
        return self._run_dir / f"commit-prepared-{record.claude_passes}.json"

    def _commit_result_path(self, record: RunRecord) -> Path:
        return self._run_dir / f"commit-result-{record.claude_passes}.json"

    def _cowork_verdict_path_for(self, candidate_commit: str) -> Path:
        return self._run_dir / f"cowork-verdict-{candidate_commit}.json"

    def _cowork_verdict_path(self, record: RunRecord) -> Path:
        if record.candidate_commit is None:
            raise EvidenceIngestError("Cowork verdict requires a candidate commit")
        return self._cowork_verdict_path_for(record.candidate_commit)

    def _commit_candidate(self, record: RunRecord) -> str:
        if self.manifest.candidate_commit is not None and record.claude_passes == 0:
            return self.manifest.candidate_commit
        review_path = self._review_path(record)
        review = self._load_model(review_path, ReviewVerdict)
        intent_path = self._commit_intent_path(record)
        bound = self._load_bound_gates(record, revalidate_candidate=not intent_path.exists())
        message = f"feat: complete {self.manifest.slice_id}"
        current_branch = self._git_guard.current_branch()
        if intent_path.exists():
            intent = self._load_model(intent_path, CommitIntent)
            if intent.branch != current_branch:
                raise EvidenceIngestError(
                    "checked-out branch drifted since the commit intent was recorded: "
                    f"expected {intent.branch!r}, found {current_branch!r}"
                )
        else:
            self._git_guard.assert_commit_eligible(
                self.manifest,
                bound.gate_report,
                review,
                worktree=self._uses_worktree_candidate(record),
                branch=current_branch,
            )
            snapshot = self._git_guard.snapshot(self.manifest)
            intent = CommitIntent(
                schema_version=1,
                slice_id=self.manifest.slice_id,
                manifest_sha256=self._manifest_hash(),
                gate_evidence_sha256=sha256_hex(self._gate_evidence_path(record).read_bytes()),
                review_sha256=sha256_hex(review_path.read_bytes()),
                pass_index=record.claude_passes,
                expected_head=snapshot.head_commit,
                candidate_paths=bound.candidate_paths,
                stage_paths=snapshot.candidate_paths,
                candidate_digest=bound.candidate_digest,
                message=message,
                remote="origin",
                branch=current_branch,
            )
            _write_runtime_once(intent_path, intent)
        expected_intent = intent.model_copy(
            update={
                "slice_id": self.manifest.slice_id,
                "manifest_sha256": self._manifest_hash(),
                "gate_evidence_sha256": sha256_hex(self._gate_evidence_path(record).read_bytes()),
                "review_sha256": sha256_hex(review_path.read_bytes()),
                "pass_index": record.claude_passes,
                "candidate_paths": intent.candidate_paths,
                "stage_paths": intent.stage_paths,
                "candidate_digest": bound.candidate_digest,
                "message": message,
                "remote": "origin",
                "branch": current_branch,
            }
        )
        if intent != expected_intent:
            raise EvidenceIngestError("commit intent is stale or conflicts with reviewed evidence")
        intent_sha = sha256_hex(canonical_json_bytes(intent))
        result_path = self._commit_result_path(record)
        if result_path.exists():
            result = self._load_model(result_path, CommitResult)
            if (
                result.intent_sha256 != intent_sha
                or result.remote != intent.remote
                or result.branch != intent.branch
                or result.remote_commit != result.candidate_commit
                or self._git_guard.current_head() != result.candidate_commit
                or self._git_guard.remote_branch_head(intent.remote, intent.branch)
                != result.candidate_commit
            ):
                raise EvidenceIngestError("persisted commit result is stale or incomplete")
            return result.candidate_commit

        prepared_path = self._prepared_commit_path(record)
        head = self._git_guard.current_head()
        if head == intent.expected_head:
            bound = self._load_bound_gates(record)
            self._git_guard.assert_commit_eligible(
                self.manifest,
                bound.gate_report,
                review,
                worktree=self._uses_worktree_candidate(record),
                branch=intent.branch,
            )
            self._git_guard.stage_exact(intent.stage_paths)
            prepared = PreparedCommit(
                schema_version=1,
                intent_sha256=intent_sha,
                tree_sha=self._git_guard.staged_tree(),
            )
            _write_runtime_once(prepared_path, prepared)
            candidate = self._git_guard.commit(intent.message, intent.expected_head)
        else:
            prepared = self._load_model(prepared_path, PreparedCommit)
            if (
                prepared.intent_sha256 != intent_sha
                or self._git_guard.commit_parent(head) != intent.expected_head
                or self._git_guard.commit_tree(head) != prepared.tree_sha
            ):
                raise EvidenceIngestError("HEAD moved to an unauthorized commit during recovery")
            candidate = head
        prepared = self._load_model(prepared_path, PreparedCommit)
        if (
            prepared.intent_sha256 != intent_sha
            or self._git_guard.commit_parent(candidate) != intent.expected_head
            or self._git_guard.commit_tree(candidate) != prepared.tree_sha
        ):
            raise EvidenceIngestError("created commit does not match the prepared index tree")
        remote_head = self._git_guard.remote_branch_head(intent.remote, intent.branch)
        if remote_head != candidate:
            self._git_guard.push_fast_forward(intent.remote, intent.branch, candidate)
        remote_head = self._git_guard.remote_branch_head(intent.remote, intent.branch)
        if remote_head != candidate:
            raise EvidenceIngestError("remote did not record the authorized candidate commit")
        result = CommitResult(
            schema_version=1,
            intent_sha256=intent_sha,
            candidate_commit=candidate,
            remote=intent.remote,
            branch=intent.branch,
            remote_commit=remote_head,
        )
        _write_runtime_once(result_path, result)
        return candidate

    def prepare_claude_call(self) -> ClaudeCallSpec:
        """Validate current state/context and derive every worker-call argument."""
        record = self.status()
        if record.current_state not in (RunPhase.IMPLEMENTING, RunPhase.REMEDIATING):
            raise EvidenceIngestError("Claude may run only for the current worker action")
        if self.next_action().kind != ActionKind.RUN_CLAUDE:
            raise EvidenceIngestError("current state does not authorize a Claude call")
        try:
            packet = self.prepare_context()
        except ContextPacketError as exc:
            raise EvidenceIngestError("context packet preparation failed") from exc
        try:
            validate_context_packet(self.repo, packet)
        except ContextPacketError as exc:
            raise EvidenceIngestError("context packet failed freshness validation") from exc
        if (
            packet.slice_id != self.manifest.slice_id
            or packet.manifest_sha256 != self._manifest_hash()
        ):
            raise EvidenceIngestError("context packet targets a different manifest")
        mode: Literal["implementation", "remediation"] = (
            "remediation" if record.current_state == RunPhase.REMEDIATING else "implementation"
        )
        if (
            mode == "remediation"
            and self.manifest.max_remediation_passes is not None
            and self._remediation_calls(record) >= self.manifest.max_remediation_passes
        ):
            raise EvidenceIngestError("Claude remediation ceiling has already been reached")
        template_name = "claude-remediate.md" if mode == "remediation" else "claude-implement.md"
        template_path = self.repo / "automation/prompts" / template_name
        schema_path = self.repo / "automation/schemas/claude-result.schema.json"
        for label, path in (("prompt template", template_path), ("schema", schema_path)):
            if path.is_symlink() or not path.is_file():
                raise EvidenceIngestError(f"canonical {label} is unavailable: {path}")
        remediation_context = ""
        if mode == "remediation":
            trigger_label, trigger = self._remediation_trigger(record)
            remediation_context = (
                f"\n\n## Bound {trigger_label} evidence\n\n```json\n"
                + canonical_json_bytes(trigger).decode("utf-8").rstrip()
                + "\n```\n"
            )
        prompt_bytes = (
            template_path.read_text(encoding="utf-8").rstrip()
            + remediation_context
            + "\n\n"
            + packet.markdown
        ).encode("utf-8")
        number = record.claude_passes + 1
        prompt_path = self._run_dir / f"prompts/claude-pass-{number}.md"
        _write_bytes_once(prompt_path, prompt_bytes)
        return ClaudeCallSpec(
            mode=mode,
            prompt_path=prompt_path,
            schema_path=schema_path,
            output_path=self._run_dir / f"claude-pass-{number}.json",
            model=self.manifest.model_routing.claude_implementer,
            effort=self.manifest.model_routing.claude_effort,
            budget=(
                self.manifest.remediation_budget
                if mode == "remediation"
                else self.manifest.implementation_budget
            ),
            prompt_sha256=sha256_hex(prompt_bytes),
        )

    def next_action(self) -> SupervisorAction:
        record = self.status()
        state = record.current_state
        if state == RunPhase.APPROVED:
            self._write_approved_result(record)
        if state == RunPhase.PLANNING:
            return SupervisorAction(
                kind=ActionKind.CODEX_PLAN_REQUIRED,
                slice_id=self.manifest.slice_id,
                input_path=self._relative(self._context_path("context.json")),
                output_path=self._relative(self._run_dir / "planned-manifest.json"),
            )
        if state in (RunPhase.PREFLIGHT, RunPhase.IMPLEMENTING, RunPhase.REMEDIATING):
            if state == RunPhase.IMPLEMENTING and self.manifest.candidate_commit:
                return SupervisorAction(
                    kind=ActionKind.RUN_GATES,
                    slice_id=self.manifest.slice_id,
                    output_path=self._relative(self._gate_path(record)),
                )
            number = record.claude_passes + 1
            return SupervisorAction(
                kind=ActionKind.RUN_CLAUDE,
                slice_id=self.manifest.slice_id,
                input_path=self._relative(self._context_path("context.md")),
                output_path=self._relative(self._run_dir / f"claude-pass-{number}.json"),
            )
        if state == RunPhase.VERIFYING:
            return SupervisorAction(
                kind=ActionKind.RUN_GATES,
                slice_id=self.manifest.slice_id,
                output_path=self._relative(self._gate_path(record)),
            )
        if state == RunPhase.REVIEWING:
            self._load_bound_gates(record)
            return SupervisorAction(
                kind=ActionKind.CODEX_REVIEW_REQUIRED,
                slice_id=self.manifest.slice_id,
                input_path=self._relative(self._gate_evidence_path(record)),
                output_path=self._relative(self._review_path(record)),
            )
        if state == RunPhase.AWAITING_COWORK:
            if not self.manifest.cowork_required:
                return SupervisorAction(kind=ActionKind.COMPLETE, slice_id=self.manifest.slice_id)
            self._build_cowork_bundle(record)
            return SupervisorAction(
                kind=ActionKind.COWORK_REQUIRED,
                slice_id=self.manifest.slice_id,
                input_path=f"reports/agent-loop/{self.manifest.slice_id}/cowork-audit.json",
                output_path=self._relative(self._cowork_verdict_path(record)),
            )
        if state == RunPhase.NEEDS_HUMAN:
            return SupervisorAction(
                kind=ActionKind.HUMAN_REQUIRED,
                slice_id=self.manifest.slice_id,
                input_path=self._relative(self._run_dir / "human-request.json"),
            )
        if state == RunPhase.WAITING_FOR_QUOTA:
            return SupervisorAction(
                kind=ActionKind.WAIT_UNTIL,
                slice_id=self.manifest.slice_id,
                not_before=record.next_attempt_at,
            )
        if state == RunPhase.BLOCKED:
            return SupervisorAction(kind=ActionKind.BLOCKED, slice_id=self.manifest.slice_id)
        return SupervisorAction(kind=ActionKind.COMPLETE, slice_id=self.manifest.slice_id)

    def advance_once(self) -> SupervisorAction:
        record = self.status()
        state = record.current_state
        if state == RunPhase.PREFLIGHT:
            self._transition(target=RunPhase.IMPLEMENTING, reason="preflight accepted")
        elif state == RunPhase.IMPLEMENTING and self.manifest.candidate_commit:
            self._transition(
                target=RunPhase.VERIFYING,
                reason="pre-existing candidate accepted for verification",
            )
        elif (
            state == RunPhase.REMEDIATING
            and self.manifest.max_remediation_passes is not None
            and self._remediation_calls(record) >= self.manifest.max_remediation_passes
        ):
            evidence = self._human_evidence("Claude remediation ceiling reached.")
            self._transition(
                target=RunPhase.NEEDS_HUMAN,
                reason="remediation ceiling reached",
                evidence_path=evidence,
            )
        elif state == RunPhase.COMMITTING:
            candidate = self._commit_candidate(record)
            target = (
                RunPhase.AWAITING_COWORK if self.manifest.cowork_required else RunPhase.APPROVED
            )
            self._transition(
                target=target,
                reason=(
                    "candidate commit recorded for Cowork audit"
                    if self.manifest.cowork_required
                    else "candidate commit approved under Cowork-exempt cadence"
                ),
                candidate_commit=candidate,
            )
            updated = self.status()
            if self.manifest.cowork_required:
                self._build_cowork_bundle(updated)
        elif state == RunPhase.AWAITING_COWORK and not self.manifest.cowork_required:
            self._transition(
                target=RunPhase.APPROVED,
                reason="Cowork not required by manifest cadence",
            )
        elif state == RunPhase.WAITING_FOR_QUOTA:
            if (
                record.next_attempt_at is not None
                and self._timestamp(record) >= record.next_attempt_at
            ):
                if record.resume_state is None:
                    raise SupervisorError("quota state has no resume target")
                self._transition(target=record.resume_state, reason="provider quota reset reached")
        return self.next_action()

    def _load_model(self, path: Path, model_type: Any) -> Any:
        try:
            return model_type.model_validate_json(path.read_text(encoding="utf-8"))
        except (OSError, ValidationError, ValueError) as exc:
            raise EvidenceIngestError(f"invalid evidence file: {path}") from exc

    def run_gates(self) -> SupervisorAction:
        record = self.status()
        if record.current_state != RunPhase.VERIFYING:
            raise InvalidRunTransitionError("gates may run only in VERIFYING")
        path = self._gate_path(record)
        evidence_path = self._gate_evidence_path(record)
        if evidence_path.exists():
            evidence = self._load_bound_gates(record)
            report = evidence.gate_report
        else:
            before_paths, before_digest = self._candidate_binding(record)
            report = self._gate_runner.run(self.manifest, now=self._now)
            if report.manifest_sha256 != self._manifest_hash():
                raise EvidenceIngestError("gate report targets a different manifest")
            after_paths, after_digest = self._candidate_binding(record)
            if (before_paths, before_digest) != (after_paths, after_digest):
                raise EvidenceIngestError("candidate drifted while gates were running")
            evidence = BoundGateEvidence(
                schema_version=1,
                slice_id=self.manifest.slice_id,
                manifest_sha256=self._manifest_hash(),
                pass_index=record.claude_passes,
                candidate_digest=after_digest,
                candidate_paths=after_paths,
                invocation_id=self._uuid_factory(),
                gate_report=report,
            )
            _write_runtime_once(evidence_path, evidence)
        _write_runtime_once(path, report)
        target = RunPhase.REVIEWING if report.passed else RunPhase.REMEDIATING
        self._transition(
            target=target,
            reason=(
                "all deterministic gates passed"
                if report.passed
                else "deterministic gate failure requires remediation"
            ),
            evidence_path=self._relative(path),
        )
        return self.next_action()

    def ingest_claude(self, result_path: Path, *, usage: UsageRecord | None = None) -> RunRecord:
        record = self.status()
        if record.current_state not in (RunPhase.IMPLEMENTING, RunPhase.REMEDIATING):
            raise EvidenceIngestError("Claude result is stale")
        if (
            record.current_state == RunPhase.REMEDIATING
            and self.manifest.max_remediation_passes is not None
            and self._remediation_calls(record) >= self.manifest.max_remediation_passes
        ):
            raise EvidenceIngestError("Claude remediation ceiling has already been reached")
        canonical_path = self._run_dir / f"claude-pass-{record.claude_passes + 1}.json"
        if result_path.resolve() != canonical_path.resolve():
            raise EvidenceIngestError("Claude result path is not the canonical current output")
        if usage is not None:
            _write_runtime_once(
                canonical_path.with_name(f"{canonical_path.name}.usage.json"), usage
            )
        result = self._load_model(result_path, ClaudeResult)
        usage = self._model_evidence_validator(canonical_path)
        expected_next = {
            ClaudeOutcome.IMPLEMENTED: RunPhase.VERIFYING,
            ClaudeOutcome.REMEDIATED: RunPhase.VERIFYING,
            ClaudeOutcome.HUMAN_REQUIRED: RunPhase.NEEDS_HUMAN,
            ClaudeOutcome.BLOCKED: RunPhase.BLOCKED,
        }[result.outcome]
        if result.requested_next_state != expected_next:
            raise EvidenceIngestError("Claude outcome contradicts its requested next state")
        if (
            record.current_state == RunPhase.IMPLEMENTING
            and result.outcome == ClaudeOutcome.REMEDIATED
        ) or (
            record.current_state == RunPhase.REMEDIATING
            and result.outcome == ClaudeOutcome.IMPLEMENTED
        ):
            raise EvidenceIngestError("Claude outcome contradicts the active worker pass")
        _write_runtime_once(canonical_path, result)
        if result.outcome == ClaudeOutcome.HUMAN_REQUIRED:
            evidence = self._human_evidence(
                result.unresolved_issues[0]
                if result.unresolved_issues
                else "Claude reported a human-only boundary."
            )
            return self._transition(
                target=RunPhase.NEEDS_HUMAN,
                reason="Claude reported human-only boundary",
                evidence_path=evidence,
                usage=usage,
            )
        if result.outcome == ClaudeOutcome.BLOCKED:
            return self._transition(
                target=RunPhase.BLOCKED,
                reason="Claude reported a blocker",
                usage=usage,
            )
        evidence = None
        if (
            self.manifest.max_remediation_passes is not None
            and record.claude_passes + 1 > 1 + self.manifest.max_remediation_passes
        ):
            evidence = self._human_evidence("Claude remediation ceiling reached.")
        return self._transition(
            target=RunPhase.VERIFYING,
            reason="Claude pass produced a candidate",
            evidence_path=evidence,
            claude_pass_increment=1,
            usage=usage,
        )

    def pause_for_quota(self, retry_at: datetime) -> RunRecord:
        return self._transition(
            target=RunPhase.WAITING_FOR_QUOTA,
            reason="provider quota unavailable",
            retry_at=retry_at,
        )

    def ingest_codex(self, verdict_path: Path) -> RunRecord:
        record = self.status()
        if record.current_state != RunPhase.REVIEWING:
            raise EvidenceIngestError("Codex verdict is stale")
        verdict = self._load_model(verdict_path, ReviewVerdict)
        bound = self._load_bound_gates(record)
        if verdict.candidate_digest != bound.candidate_digest:
            raise EvidenceIngestError("Codex verdict targets a different candidate digest")
        canonical_path = self._review_path(record)
        _write_runtime_once(canonical_path, verdict)
        if verdict.decision == ReviewDecision.APPROVE:
            self._git_guard.assert_commit_eligible(
                self.manifest,
                bound.gate_report,
                verdict,
                worktree=self._uses_worktree_candidate(record),
            )
            return self._transition(
                target=RunPhase.COMMITTING,
                reason="independent Codex review approved candidate",
                evidence_path=self._relative(canonical_path),
            )
        if verdict.decision == ReviewDecision.HUMAN_REQUIRED:
            evidence = self._human_evidence("Codex identified a human-only boundary.")
            return self._transition(
                target=RunPhase.NEEDS_HUMAN,
                reason="Codex requested human adjudication",
                evidence_path=evidence,
            )
        fingerprints = tuple(f.fingerprint for f in verdict.findings)
        evidence = None
        if any(
            record.finding_counts.get(fingerprint, 0) + 1 >= self.manifest.same_finding_limit
            for fingerprint in fingerprints
        ):
            evidence = self._human_evidence("Review finding recurrence ceiling reached.")
        return self._transition(
            target=RunPhase.REMEDIATING,
            reason="Codex review found remediable defects",
            evidence_path=evidence,
            finding_fingerprints=fingerprints,
        )

    def ingest_cowork(self, verdict_path: Path) -> RunRecord:
        record = self.status()
        if record.current_state != RunPhase.AWAITING_COWORK:
            raise EvidenceIngestError("Cowork verdict is stale")
        self._build_cowork_bundle(record)
        verdict = self._load_model(verdict_path, CoworkVerdict)
        if verdict.candidate_commit != record.candidate_commit:
            raise EvidenceIngestError("Cowork verdict targets a different commit")
        canonical_path = self._cowork_verdict_path(record)
        _write_runtime_once(canonical_path, verdict)
        if verdict.decision == CoworkDecision.APPROVE:
            approved = self._transition(
                target=RunPhase.APPROVED,
                reason="Cowork approved candidate",
                evidence_path=self._relative(canonical_path),
            )
            self._write_approved_result(approved)
            return approved
        if verdict.decision == CoworkDecision.HUMAN_REQUIRED:
            evidence = self._human_evidence("Cowork identified a human-only boundary.")
            return self._transition(
                target=RunPhase.NEEDS_HUMAN,
                reason="Cowork requested human adjudication",
                evidence_path=evidence,
            )
        fingerprints = tuple(f.fingerprint for f in verdict.findings)
        evidence = None
        if any(
            record.finding_counts.get(fingerprint, 0) + 1 >= self.manifest.same_finding_limit
            for fingerprint in fingerprints
        ):
            evidence = self._human_evidence("Cowork finding recurrence ceiling reached.")
        return self._transition(
            target=RunPhase.REMEDIATING,
            reason="Cowork found remediable defects",
            evidence_path=evidence,
            finding_fingerprints=fingerprints,
        )
