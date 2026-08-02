"""Pydantic contracts for the autonomous slice loop.

Every exchanged object (manifest, run state, gate/review evidence, and the
Cowork/final artifacts) is a frozen, extra-forbidding model so a malformed or
out-of-scope payload from any participant (Codex, Claude, Cowork) fails fast
at validation instead of silently propagating into a commit or push decision.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class RunPhase(StrEnum):
    """Lifecycle state of one slice run, from preflight through a terminal state."""

    PREFLIGHT = "PREFLIGHT"
    PLANNING = "PLANNING"
    IMPLEMENTING = "IMPLEMENTING"
    VERIFYING = "VERIFYING"
    REVIEWING = "REVIEWING"
    REMEDIATING = "REMEDIATING"
    COMMITTING = "COMMITTING"
    AWAITING_COWORK = "AWAITING_COWORK"
    APPROVED = "APPROVED"
    NEEDS_HUMAN = "NEEDS_HUMAN"
    WAITING_FOR_QUOTA = "WAITING_FOR_QUOTA"
    BLOCKED = "BLOCKED"


class ReviewDecision(StrEnum):
    """Codex's verdict on a Claude candidate during REVIEWING."""

    APPROVE = "APPROVE"
    REVISE = "REVISE"
    HUMAN_REQUIRED = "HUMAN_REQUIRED"


class ClaudeOutcome(StrEnum):
    """Claude's self-reported outcome for one implementation or remediation pass."""

    IMPLEMENTED = "IMPLEMENTED"
    REMEDIATED = "REMEDIATED"
    HUMAN_REQUIRED = "HUMAN_REQUIRED"
    BLOCKED = "BLOCKED"


class CoworkDecision(StrEnum):
    """Cowork's independent audit verdict on the candidate commit."""

    APPROVE = "APPROVE"
    REVISE = "REVISE"
    HUMAN_REQUIRED = "HUMAN_REQUIRED"


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


def _require_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"datetime must be timezone-aware UTC, got {value!r}")
    return value


def _validate_relative_path(path: str) -> str:
    if not path:
        raise ValueError("path must not be empty")
    if "\\" in path:
        raise ValueError(f"path must not contain backslashes: {path!r}")
    if path.startswith("/"):
        raise ValueError(f"path must not be absolute: {path!r}")
    if len(path) >= 2 and path[1] == ":":
        raise ValueError(f"path must not be absolute: {path!r}")
    body = path[:-1] if path.endswith("/") and len(path) > 1 else path
    for segment in body.split("/"):
        if segment == "":
            raise ValueError(f"path must not contain empty segments: {path!r}")
        if segment == ".":
            raise ValueError(f"path must not contain '.' segments: {path!r}")
        if segment == "..":
            raise ValueError(f"path must not contain '..' segments: {path!r}")
    return path


class GateSpec(StrictModel):
    """One command a run must pass, e.g. a focused pytest invocation."""

    name: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9-]*$")
    argv: tuple[str, ...] = Field(min_length=1)
    timeout_seconds: int = Field(default=600, ge=1, le=3600)
    expected_exit_code: int = 0


class AdoptedChange(StrictModel):
    """A file path and content hash a prior slice run committed, pinned for reuse."""

    path: str = Field(min_length=1)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str) -> str:
        return _validate_relative_path(value)


class ModelRouting(StrictModel):
    """Which model and effort tier each participant in the loop must use.

    Effort tiers are provider-specific: Codex spans its full current range --
    ``medium`` for routine coordination, ``high`` for independent
    capital-sensitive review, ``xhigh`` as an escalation only when ``high``
    cannot resolve a consequential issue, and ``ultra`` only for unresolved
    capital-safety/architecture disputes, Gate A, and Gate B. Claude is the
    bounded implementer and never runs above ``high``. Cowork is the
    independent auditor and always runs at its ceiling.
    """

    codex_coordinator: str = Field(min_length=1)
    codex_effort: Literal["medium", "high", "xhigh", "ultra"]
    claude_implementer: str = Field(min_length=1)
    claude_effort: Literal["medium", "high"]
    cowork_auditor: str = Field(min_length=1)
    cowork_effort: Literal["max"]


class ContextSource(StrictModel):
    """One named excerpt source a compact context packet is built from."""

    path: str
    headings: tuple[str, ...]
    max_bytes: int = Field(gt=0)

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str) -> str:
        return _validate_relative_path(value)


class ModelBudget(StrictModel):
    """The turn, cost, and context ceilings one bounded model call must respect.

    ``max_turns`` is an explicit positive integer cap, or ``None`` for an
    intentionally uncapped call. Cost and context-byte ceilings are always
    mandatory, capped or not, and exact turn usage is always recorded.
    """

    max_turns: int | None = Field(gt=0)
    max_budget_usd: Decimal = Field(gt=Decimal("0"))
    max_context_bytes: int = Field(gt=0)


class UsageRecord(StrictModel):
    """One participant's reported/measured usage for a single bounded call."""

    participant: Literal["claude", "codex", "cowork"]
    model: str = Field(min_length=1)
    effort: str = Field(min_length=1)
    turns: int = Field(ge=0)
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    cache_read_tokens: int | None = Field(default=None, ge=0)
    cache_creation_tokens: int | None = Field(default=None, ge=0)
    cost_usd: Decimal | None = Field(default=None, ge=Decimal("0"))
    started_at: datetime
    completed_at: datetime
    packet_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    result_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")

    @field_validator("started_at", "completed_at")
    @classmethod
    def _validate_utc(cls, value: datetime) -> datetime:
        return _require_utc(value)

    @model_validator(mode="after")
    def _validate_interval(self) -> UsageRecord:
        if self.completed_at < self.started_at:
            raise ValueError("completed_at must not precede started_at")
        return self


class ProjectObjective(StrictModel):
    """One coordinator-approved, ordered roadmap objective."""

    phase: int = Field(ge=1, le=13)
    slice_id: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9-]*$")
    manifest_path: str
    manifest_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    required_gate: Literal["NONE", "GATE_A", "GATE_B"] = "NONE"

    @field_validator("manifest_path")
    @classmethod
    def _validate_manifest_path(cls, value: str) -> str:
        return _validate_relative_path(value)


class ProjectRecord(StrictModel):
    """The persisted, project-wide position of the autonomous loop across slices."""

    schema_version: Literal[1]
    current_phase: int = Field(ge=0)
    current_slice_id: str | None = Field(default=None, min_length=1)
    latest_audited_commit: str = Field(pattern=r"^[0-9a-f]{7,40}$")
    required_gate: Literal["NONE", "GATE_A", "GATE_B"]
    approved_roadmap: tuple[ProjectObjective, ...] = ()
    objective_index: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def _validate_roadmap_position(self) -> ProjectRecord:
        if not self.approved_roadmap:
            if self.objective_index != 0:
                raise ValueError("objective_index requires an approved roadmap")
            return self
        if self.objective_index >= len(self.approved_roadmap):
            raise ValueError("objective_index is outside the approved roadmap")
        current = self.approved_roadmap[self.objective_index]
        if self.current_phase != current.phase or self.current_slice_id != current.slice_id:
            raise ValueError("project position must match the indexed roadmap objective")
        for index, objective in enumerate(self.approved_roadmap):
            prior = self.approved_roadmap[index - 1] if index > 0 else None
            if prior is not None and objective.phase not in (
                prior.phase,
                prior.phase + 1,
            ):
                raise ValueError("approved roadmap phases must be ordered without skips")
            first_in_phase = prior is None or objective.phase != prior.phase
            expected_gate = (
                "GATE_A"
                if first_in_phase and objective.phase == 10
                else "GATE_B" if first_in_phase and objective.phase == 13 else "NONE"
            )
            if objective.required_gate != expected_gate:
                raise ValueError(
                    f"roadmap objective {objective.slice_id!r} must require {expected_gate}"
                )
        if self.required_gate != "NONE":
            next_index = self.objective_index + 1
            if (
                next_index >= len(self.approved_roadmap)
                or self.approved_roadmap[next_index].required_gate != self.required_gate
            ):
                raise ValueError("required_gate must bind the exact next roadmap objective")
        return self


class HumanRequest(StrictModel):
    """One complete, phone-friendly request for genuinely human-only input."""

    blocker: str = Field(min_length=1)
    recommendation: str = Field(min_length=1)
    alternative: str = Field(min_length=1)
    recommendation_risk: str = Field(min_length=1)
    alternative_risk: str = Field(min_length=1)
    target: str = Field(min_length=1)
    accepted_responses: tuple[str, ...] = Field(min_length=2)

    @model_validator(mode="after")
    def _validate_responses(self) -> HumanRequest:
        if len(set(self.accepted_responses)) != len(self.accepted_responses):
            raise ValueError("accepted_responses must be distinct")
        return self


class SliceManifest(StrictModel):
    """The coordinator-authored, immutable scope contract for one slice run."""

    schema_version: Literal[1]
    slice_id: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9-]*$")
    objective: str = Field(min_length=1)
    baseline_commit: str = Field(pattern=r"^[0-9a-f]{7,40}$")
    candidate_commit: str | None = Field(default=None, pattern=r"^[0-9a-f]{7,40}$")
    requirement_sources: tuple[str, ...] = Field(min_length=1)
    allowed_paths: tuple[str, ...] = Field(min_length=1)
    forbidden_paths: tuple[str, ...] = Field(min_length=1)
    artifact_paths: tuple[str, ...] = Field(min_length=2)
    gates: tuple[GateSpec, ...] = Field(min_length=1)
    invariants: tuple[str, ...] = Field(min_length=1)
    adopted_changes: tuple[AdoptedChange, ...] = ()
    preserved_changes: tuple[AdoptedChange, ...] = ()
    reviewer_criteria: tuple[str, ...] = Field(min_length=1)
    cowork_required: bool
    human_only_actions: tuple[str, ...] = Field(min_length=1)
    model_routing: ModelRouting
    context_sources: tuple[ContextSource, ...] = Field(min_length=1)
    implementation_budget: ModelBudget
    remediation_budget: ModelBudget
    max_remediation_passes: int = Field(default=2, ge=1, le=10)
    same_finding_limit: int = Field(default=2, ge=1, le=6)

    @field_validator("requirement_sources", "allowed_paths", "forbidden_paths", "artifact_paths")
    @classmethod
    def _validate_path_fields(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(_validate_relative_path(item) for item in value)

    @model_validator(mode="after")
    def _validate_manifest(self) -> SliceManifest:
        if len(set(self.allowed_paths)) != len(self.allowed_paths):
            raise ValueError("allowed_paths must not contain duplicates")
        gate_names = [gate.name for gate in self.gates]
        if len(set(gate_names)) != len(gate_names):
            raise ValueError("gate names must be unique")
        allowed = set(self.allowed_paths)
        forbidden = set(self.forbidden_paths)
        artifact = set(self.artifact_paths)
        if allowed & forbidden:
            raise ValueError("allowed_paths and forbidden_paths must not overlap")
        if allowed & artifact:
            raise ValueError("allowed_paths and artifact_paths must not overlap")
        if forbidden & artifact:
            raise ValueError("forbidden_paths and artifact_paths must not overlap")
        preserved_paths = [change.path for change in self.preserved_changes]
        if len(set(preserved_paths)) != len(preserved_paths):
            raise ValueError("preserved_changes paths must not contain duplicates")
        preserved = set(preserved_paths)
        adopted = {change.path for change in self.adopted_changes}
        if preserved & allowed:
            raise ValueError("preserved_changes and allowed_paths must not overlap")
        if preserved & forbidden:
            raise ValueError("preserved_changes and forbidden_paths must not overlap")
        if preserved & artifact:
            raise ValueError("preserved_changes and artifact_paths must not overlap")
        if preserved & adopted:
            raise ValueError("preserved_changes and adopted_changes must not overlap")
        expected_audit = f"reports/agent-loop/{self.slice_id}/cowork-audit.json"
        expected_final = f"reports/agent-loop/{self.slice_id}/final-result.json"
        if len(self.artifact_paths) != 2 or set(self.artifact_paths) != {
            expected_audit,
            expected_final,
        }:
            raise ValueError(
                f"artifact_paths must contain exactly {expected_audit!r} and "
                f"{expected_final!r}, with no additional entries"
            )
        return self


class ReportedCommand(StrictModel):
    """Claude's self-reported summary of one command it ran."""

    argv: tuple[str, ...] = Field(min_length=1)
    exit_code: int
    summary: str = Field(min_length=1)


class CommandEvidence(StrictModel):
    """Coordinator-captured, independently verifiable record of one command run."""

    argv: tuple[str, ...]
    exit_code: int
    started_at: datetime
    finished_at: datetime
    stdout_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    stderr_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    raw_stdout_path: str
    raw_stderr_path: str

    @field_validator("started_at", "finished_at")
    @classmethod
    def _validate_utc(cls, value: datetime) -> datetime:
        return _require_utc(value)


class GateReport(StrictModel):
    """The aggregate pass/fail outcome and evidence for a manifest's gates."""

    manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    passed: bool
    commands: tuple[CommandEvidence, ...]


class Finding(StrictModel):
    """A single reviewer-raised defect, identified by a stable fingerprint."""

    fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    severity: Literal["critical", "important", "minor"]
    requirement: str
    path: str
    line: int | None = Field(default=None, ge=1)
    explanation: str
    remediation_criteria: str


class ClaudeResult(StrictModel):
    """Claude's structured report at the end of one implementation/remediation pass."""

    outcome: ClaudeOutcome
    changed_files: tuple[str, ...]
    commands: tuple[ReportedCommand, ...]
    assumptions: tuple[str, ...]
    unresolved_issues: tuple[str, ...]
    requested_next_state: Literal[
        RunPhase.VERIFYING,
        RunPhase.NEEDS_HUMAN,
        RunPhase.BLOCKED,
    ]


class ReviewVerdict(StrictModel):
    """Codex's structured review decision and findings for one candidate."""

    decision: ReviewDecision
    candidate_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    findings: tuple[Finding, ...]

    @model_validator(mode="after")
    def _validate_findings(self) -> ReviewVerdict:
        if self.decision == ReviewDecision.APPROVE and self.findings:
            raise ValueError("APPROVE verdicts must have no findings")
        if self.decision == ReviewDecision.REVISE and not self.findings:
            raise ValueError("REVISE verdicts must have at least one finding")
        return self


class TransitionEvent(StrictModel):
    """One recorded, idempotent state-machine transition in a run's history."""

    sequence: int = Field(ge=1)
    event_id: UUID
    from_state: RunPhase | None
    to_state: RunPhase
    occurred_at: datetime
    reason: str = Field(min_length=1)
    evidence_path: str | None = None
    request_sha256: str = Field(
        pattern=r"^[0-9a-f]{64}$",
        description=(
            "SHA-256 of the canonical JSON of the originally requested transition "
            "(manifest hash, expected state, requested target -- not any "
            "ceiling-overridden actual target --, reason, timestamp, evidence path, "
            "claude_pass_increment, sorted finding fingerprints, and candidate "
            "commit). Identifies the full request behind this event for replay "
            "comparison, since to_state alone cannot distinguish a ceiling override "
            "from a genuinely different request."
        ),
    )

    @field_validator("occurred_at")
    @classmethod
    def _validate_utc(cls, value: datetime) -> datetime:
        return _require_utc(value)


class RunRecord(StrictModel):
    """The persisted, resumable state of one slice run."""

    schema_version: Literal[1]
    run_id: UUID
    slice_id: str
    manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    current_state: RunPhase
    baseline_commit: str
    candidate_commit: str | None
    claude_passes: int = Field(ge=0)
    finding_counts: dict[str, int]
    created_at: datetime
    updated_at: datetime
    events: tuple[TransitionEvent, ...]
    resume_state: RunPhase | None = None
    next_attempt_at: datetime | None = None
    usage_records: tuple[UsageRecord, ...] = ()

    @field_validator("next_attempt_at")
    @classmethod
    def _validate_next_attempt_at_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        return _require_utc(value)

    @field_validator("created_at", "updated_at")
    @classmethod
    def _validate_utc(cls, value: datetime) -> datetime:
        return _require_utc(value)


class CoworkVerdict(StrictModel):
    """Cowork's structured audit decision and findings for one candidate commit."""

    decision: CoworkDecision
    candidate_commit: str = Field(pattern=r"^[0-9a-f]{7,40}$")
    findings: tuple[Finding, ...]

    @model_validator(mode="after")
    def _validate_findings(self) -> CoworkVerdict:
        if self.decision == CoworkDecision.APPROVE and self.findings:
            raise ValueError("APPROVE verdicts must have no findings")
        if self.decision == CoworkDecision.REVISE and not self.findings:
            raise ValueError("REVISE verdicts must have at least one finding")
        return self


class CoworkAuditBundle(StrictModel):
    """The complete, self-contained evidence package handed to the Cowork auditor."""

    schema_version: Literal[1]
    slice_id: str
    manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    baseline_commit: str = Field(pattern=r"^[0-9a-f]{7,40}$")
    candidate_commit: str = Field(pattern=r"^[0-9a-f]{7,40}$")
    requirements: tuple[str, ...]
    invariants: tuple[str, ...]
    changed_files: tuple[str, ...]
    gate_report: GateReport
    codex_reviews: tuple[ReviewVerdict, ...]
    prior_rejections: tuple[Finding, ...]
    carry_forwards: tuple[str, ...]
    requested_verdicts: tuple[
        Literal["APPROVE"],
        Literal["REVISE"],
        Literal["HUMAN_REQUIRED"],
    ]
    cowork_verdict_schema: dict[str, Any]
    generated_at: datetime

    @field_validator("generated_at")
    @classmethod
    def _validate_utc(cls, value: datetime) -> datetime:
        return _require_utc(value)

    @model_validator(mode="after")
    def _validate_bundle(self) -> CoworkAuditBundle:
        if tuple(self.requested_verdicts) != ("APPROVE", "REVISE", "HUMAN_REQUIRED"):
            raise ValueError(
                "requested_verdicts must be exactly ('APPROVE', 'REVISE', 'HUMAN_REQUIRED')"
            )
        if self.cowork_verdict_schema != CoworkVerdict.model_json_schema(mode="validation"):
            raise ValueError(
                "cowork_verdict_schema must equal "
                "CoworkVerdict.model_json_schema(mode='validation')"
            )
        return self


class FinalResult(StrictModel):
    """The terminal artifact recorded when a slice run reaches a final state."""

    schema_version: Literal[1]
    slice_id: str
    manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    terminal_state: Literal[
        RunPhase.APPROVED,
        RunPhase.NEEDS_HUMAN,
        RunPhase.BLOCKED,
    ]
    candidate_commit: str | None = Field(default=None, pattern=r"^[0-9a-f]{7,40}$")
    cowork_verdict: CoworkVerdict | None
    completed_at: datetime

    @field_validator("completed_at")
    @classmethod
    def _validate_utc(cls, value: datetime) -> datetime:
        return _require_utc(value)

    @model_validator(mode="after")
    def _validate_candidate_binding(self) -> FinalResult:
        if (
            self.cowork_verdict is not None
            and self.candidate_commit != self.cowork_verdict.candidate_commit
        ):
            raise ValueError("final result candidate must match the Cowork verdict candidate")
        return self


def canonical_json_bytes(model: BaseModel) -> bytes:
    """Serialize a model to deterministic, sorted-key, newline-terminated JSON bytes."""
    payload = json.dumps(
        model.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return (payload + "\n").encode("utf-8")


def sha256_hex(data: bytes) -> str:
    """Return the hex-encoded SHA-256 digest of ``data``."""
    return hashlib.sha256(data).hexdigest()
