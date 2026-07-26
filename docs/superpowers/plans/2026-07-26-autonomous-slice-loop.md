# Autonomous Slice Loop Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Codex-coordinated, resumable, one-slice automation loop that launches Claude Code, independently verifies and reviews its work, safely commits and pushes approved changes, and emits a structured Cowork audit bundle.

**Architecture:** Codex remains the only coordinator and uses a small deterministic Python support package for contracts, state transitions, verification, Git guards, and artifact generation. A narrow PowerShell launcher invokes one headless Claude writer at a time with structured output and stripped broker credentials; versioned prompts and manifests keep model work bounded and reproducible.

**Tech Stack:** Python 3.11, Pydantic 2, pytest, PowerShell, Claude Code CLI, Git, JSON/JSON Schema, Ruff, Black

## Global Constraints

- Read `PROJECT.md`, `AGENTS.md`, `CLAUDE.md`, and `docs/superpowers/specs/2026-07-26-autonomous-slice-loop-design.md` before changing files.
- One run covers exactly one already-approved slice and never starts another slice or phase.
- Codex is the only coordinator; there is never more than one active writer.
- Claude Code is the primary implementer and cannot approve, commit, push, waive gates, or expand scope.
- Use only Python's standard library and the already-required Pydantic dependency; do not add a runtime dependency.
- All subprocess calls use argument arrays with `shell=False`; never interpolate a model response into a shell command.
- Remove Alpaca credential variables from every model and gate subprocess environment.
- Never call a broker, place a paper/live order, load `.env`, or run `scripts/run_live.py`, `scripts/run_paper.py`, `scripts/smoke_test_broker.py`, or `scripts/verify_alpaca.py`.
- Automatic commit and push require green declared gates, fresh-context Codex `APPROVE`, exact-path staging, and a fast-forward push.
- Never amend, force-push, rewrite history, tag, or publish a release.
- Phase 7 slices require a fresh Opus Cowork audit.
- Runtime state belongs under ignored `.agent-loop/`; Cowork and terminal artifacts are JSON under tracked `reports/agent-loop/`.
- Python code has full type hints and public-interface docstrings and passes Ruff and Black.
- Each task is committed and pushed only after its focused tests and formatting checks pass.
- Model routing is Codex GPT-5.6 Sol/Max, Claude Sonnet/High, and Cowork Opus/Max.

---

## File map

### Python support package

- Create `src/tradebot/automation/__init__.py`: public automation exports only; no import from the TradingBot runtime.
- Create `src/tradebot/automation/models.py`: Pydantic contracts and enums for manifests, state, gates, model results, reviews, and audit artifacts.
- Create `src/tradebot/automation/state_store.py`: atomic local state and event-history persistence with the allowed transition table.
- Create `src/tradebot/automation/verification.py`: safe gate execution with credential scrubbing and structured evidence.
- Create `src/tradebot/automation/git_guard.py`: worktree snapshots, adopted-change checks, exact staging, safe commit, and fast-forward push guards.
- Create `src/tradebot/automation/artifacts.py`: Cowork bundle and terminal-result construction.
- Create `src/tradebot/automation/cli.py`: deterministic subcommands used by the Codex coordinator.

### Project automation assets

- Create `automation/AUTONOMOUS_SLICE_LOOP.md`: authoritative operating and resumption protocol.
- Create `automation/prompts/claude-implement.md`: initial implementer contract.
- Create `automation/prompts/claude-remediate.md`: remediation contract.
- Create `automation/prompts/codex-review.md`: fresh-context review contract.
- Create `automation/schemas/*.schema.json`: generated schemas for all exchanged JSON objects.
- Create `automation/manifests/phase-7b-slice-4.json`: first pilot manifest.
- Create `.claude/loop.md`: optional one-step Claude fallback, never an approval engine.

### Tools, tests, and repository policy

- Create `tools/export_agent_loop_schemas.py`: deterministic schema exporter.
- Create `tools/run_claude_step.ps1`: safe headless Claude launcher.
- Create `tests/agent_loop/__init__.py`: make shared test helpers importable without importing a top-level `conftest` module.
- Create `tests/agent_loop/factories.py`: reusable valid manifest construction.
- Create `tests/agent_loop/conftest.py`: timestamps, validated manifests, and temporary Git fixtures.
- Create `tests/agent_loop/test_models.py`: strict contract and schema tests.
- Create `tests/agent_loop/test_state_store.py`: transition, interruption, and resume tests.
- Create `tests/agent_loop/test_verification.py`: gate safety and evidence tests.
- Create `tests/agent_loop/test_git_guard.py`: worktree and Git mutation safety tests.
- Create `tests/agent_loop/test_claude_launcher.py`: PowerShell launcher tests using a fake executable.
- Create `tests/agent_loop/test_artifacts.py`: Cowork and terminal-artifact tests.
- Create `tests/agent_loop/test_protocol_assets.py`: versioned prompt, protocol, and manifest tests.
- Create `tests/agent_loop/test_cli.py`: dry-run end-to-end tests.
- Create `tests/agent_loop/fixtures/*.json`: token-free Claude, gate, review, and Cowork results.
- Modify `.gitignore`: ignore local run state and allow tracked JSON audit artifacts.
- Modify `PROJECT.md`: record the automation milestone and Slice 4 pilot status after all gates pass.
- Create `reports/agent-loop/.gitkeep`: retain the tracked artifact root.

---

### Task 1: Strict contracts and deterministic JSON Schemas

**Files:**

- Create: `src/tradebot/automation/__init__.py`
- Create: `src/tradebot/automation/models.py`
- Create: `tools/export_agent_loop_schemas.py`
- Create: `automation/schemas/slice-manifest.schema.json`
- Create: `automation/schemas/run-state.schema.json`
- Create: `automation/schemas/claude-result.schema.json`
- Create: `automation/schemas/review-verdict.schema.json`
- Create: `automation/schemas/cowork-audit.schema.json`
- Create: `tests/agent_loop/__init__.py`
- Create: `tests/agent_loop/factories.py`
- Create: `tests/agent_loop/conftest.py`
- Create: `tests/agent_loop/test_models.py`

**Interfaces:**

- Produces: `RunPhase`, `GateSpec`, `AdoptedChange`, `ModelRouting`, `SliceManifest`, `ReportedCommand`, `CommandEvidence`, `GateReport`, `Finding`, `ClaudeResult`, `ReviewVerdict`, `TransitionEvent`, `RunRecord`, `CoworkVerdict`, `CoworkAuditBundle`, and `FinalResult`.
- Produces: `canonical_json_bytes(model: BaseModel) -> bytes` and `sha256_hex(data: bytes) -> str`.
- Consumers: every later task imports these types; no later task defines a duplicate string state or verdict.

- [ ] **Step 1: Create strict failing contract tests**

Create `tests/agent_loop/factories.py` with a `valid_manifest_dict()` helper
returning this minimum valid shape:

```python
from __future__ import annotations

from typing import Any


def valid_manifest_dict() -> dict[str, Any]:
    return {
        "schema_version": 1,
        "slice_id": "phase-7b-slice-4",
        "objective": "Verify and independently audit the Slice 4 remediation.",
        "baseline_commit": "9b628d5",
        "candidate_commit": "fbee3da",
        "requirement_sources": [
            "PROJECT.md",
            "docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md",
        ],
        "allowed_paths": [
            "PROJECT.md",
            "src/tradebot/execution/admission/phase7b_signal_intake_models.py",
            "src/tradebot/execution/admission/phase7b_signal_intake_store.py",
            "tests/test_phase7b_signal_intake.py",
        ],
        "forbidden_paths": [
            ".env",
            "config/",
            "src/tradebot/risk/",
            "src/tradebot/brokers/",
        ],
        "artifact_paths": [
            "reports/agent-loop/phase-7b-slice-4/cowork-audit.json",
            "reports/agent-loop/phase-7b-slice-4/final-result.json",
        ],
        "gates": [
            {
                "name": "focused",
                "argv": [
                    ".venv/Scripts/python.exe",
                    "-m",
                    "pytest",
                    "-q",
                    "tests/test_phase7b_signal_intake.py",
                ],
                "timeout_seconds": 300,
            }
        ],
        "invariants": [
            "No broker or trading-API operation occurs.",
            "The candidate remains within Phase 7B Slice 4.",
        ],
        "adopted_changes": [],
        "reviewer_criteria": ["Every rejection finding is closed with evidence."],
        "max_claude_passes": 6,
        "repeated_finding_limit": 3,
        "cowork_required": True,
        "human_only_actions": [
            "Start another slice or phase.",
            "Change risk policy or schema.",
            "Perform a live-trading or broker action.",
        ],
        "model_routing": {
            "codex_coordinator": "gpt-5.6-sol",
            "codex_effort": "max",
            "claude_implementer": "sonnet",
            "claude_effort": "high",
            "cowork_auditor": "opus",
            "cowork_effort": "max",
        },
    }
```

Create `tests/agent_loop/conftest.py` with only dependency-safe fixtures at this
stage:

```python
from datetime import UTC, datetime

import pytest

from tradebot.automation.models import SliceManifest

from .factories import valid_manifest_dict


@pytest.fixture
def utc_now() -> datetime:
    return datetime(2026, 7, 26, 16, 0, tzinfo=UTC)


@pytest.fixture
def manifest() -> SliceManifest:
    return SliceManifest.model_validate(valid_manifest_dict())
```

Create tests that assert:

```python
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from tradebot.automation.models import RunPhase, SliceManifest, TransitionEvent

from .factories import valid_manifest_dict


def test_manifest_rejects_unknown_fields() -> None:
    raw = valid_manifest_dict()
    raw["unreviewed_scope"] = True
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(raw)


def test_manifest_rejects_phase_advance_in_slice_id() -> None:
    raw = valid_manifest_dict()
    raw["slice_id"] = "../phase-8"
    with pytest.raises(ValidationError):
        SliceManifest.model_validate(raw)


def test_transition_event_requires_utc() -> None:
    with pytest.raises(ValidationError):
        TransitionEvent(
            sequence=1,
            event_id="11111111-1111-4111-8111-111111111111",
            from_state=RunPhase.PREFLIGHT,
            to_state=RunPhase.IMPLEMENTING,
            occurred_at=datetime(2026, 7, 26),
            reason="manifest verified",
        )
```

- [ ] **Step 2: Run the focused tests and confirm the expected import failure**

Run:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_models.py
```

Expected: collection fails because `tradebot.automation.models` does not exist.

- [ ] **Step 3: Implement the shared Pydantic contracts**

Use `ConfigDict(extra="forbid", frozen=True)` on every exchanged model. Define
`RunPhase` with exactly:

```python
class RunPhase(StrEnum):
    PREFLIGHT = "PREFLIGHT"
    IMPLEMENTING = "IMPLEMENTING"
    VERIFYING = "VERIFYING"
    REVIEWING = "REVIEWING"
    REMEDIATING = "REMEDIATING"
    COMMITTING = "COMMITTING"
    AWAITING_COWORK = "AWAITING_COWORK"
    APPROVED = "APPROVED"
    HUMAN_REQUIRED = "HUMAN_REQUIRED"
    BUDGET_EXHAUSTED = "BUDGET_EXHAUSTED"
    BLOCKED = "BLOCKED"
```

Define verdict enums with exact values:

```python
class ReviewDecision(StrEnum):
    APPROVE = "APPROVE"
    REVISE = "REVISE"
    HUMAN_REQUIRED = "HUMAN_REQUIRED"


class ClaudeOutcome(StrEnum):
    IMPLEMENTED = "IMPLEMENTED"
    REMEDIATED = "REMEDIATED"
    HUMAN_REQUIRED = "HUMAN_REQUIRED"
    BLOCKED = "BLOCKED"


class CoworkDecision(StrEnum):
    APPROVE = "APPROVE"
    REVISE = "REVISE"
    HUMAN_REQUIRED = "HUMAN_REQUIRED"
```

Use these exact field contracts:

```python
class GateSpec(StrictModel):
    name: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9-]*$")
    argv: tuple[str, ...] = Field(min_length=1)
    timeout_seconds: int = Field(default=600, ge=1, le=3600)
    expected_exit_code: int = 0


class AdoptedChange(StrictModel):
    path: str = Field(min_length=1)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class ModelRouting(StrictModel):
    codex_coordinator: str = Field(min_length=1)
    codex_effort: Literal["low", "medium", "high", "xhigh", "max"]
    claude_implementer: str = Field(min_length=1)
    claude_effort: Literal["low", "medium", "high", "xhigh", "max"]
    cowork_auditor: str = Field(min_length=1)
    cowork_effort: Literal["low", "medium", "high", "xhigh", "max"]


class SliceManifest(StrictModel):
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
    reviewer_criteria: tuple[str, ...] = Field(min_length=1)
    max_claude_passes: int = Field(default=6, ge=1, le=12)
    repeated_finding_limit: int = Field(default=3, ge=1, le=6)
    cowork_required: bool
    human_only_actions: tuple[str, ...] = Field(min_length=1)
    model_routing: ModelRouting
```

Add field validators that reject absolute paths, backslashes, empty path
segments, `.` segments, and `..` segments in every manifest path field. Add a
model validator that rejects duplicate allowed paths, duplicate gate names,
overlap between exact allowed and forbidden paths, and
`repeated_finding_limit > max_claude_passes`. Require exactly one Cowork audit
path and one final-result path under `reports/agent-loop/<slice-id>/`, and reject
overlap among implementation, forbidden, and artifact paths.

Define evidence and state fields exactly:

```python
class ReportedCommand(StrictModel):
    argv: tuple[str, ...] = Field(min_length=1)
    exit_code: int
    summary: str = Field(min_length=1)


class CommandEvidence(StrictModel):
    argv: tuple[str, ...]
    exit_code: int
    started_at: datetime
    finished_at: datetime
    stdout_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    stderr_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    raw_stdout_path: str
    raw_stderr_path: str


class GateReport(StrictModel):
    manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    passed: bool
    commands: tuple[CommandEvidence, ...]


class Finding(StrictModel):
    fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    severity: Literal["critical", "important", "minor"]
    requirement: str
    path: str
    line: int | None = Field(default=None, ge=1)
    explanation: str
    remediation_criteria: str


class ClaudeResult(StrictModel):
    outcome: ClaudeOutcome
    changed_files: tuple[str, ...]
    commands: tuple[ReportedCommand, ...]
    assumptions: tuple[str, ...]
    unresolved_issues: tuple[str, ...]
    requested_next_state: Literal[
        RunPhase.VERIFYING,
        RunPhase.HUMAN_REQUIRED,
        RunPhase.BLOCKED,
    ]


class ReviewVerdict(StrictModel):
    decision: ReviewDecision
    candidate_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    findings: tuple[Finding, ...]


class TransitionEvent(StrictModel):
    sequence: int = Field(ge=1)
    event_id: UUID
    from_state: RunPhase | None
    to_state: RunPhase
    occurred_at: datetime
    reason: str = Field(min_length=1)
    evidence_path: str | None = None


class RunRecord(StrictModel):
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


class CoworkVerdict(StrictModel):
    decision: CoworkDecision
    candidate_commit: str = Field(pattern=r"^[0-9a-f]{7,40}$")
    findings: tuple[Finding, ...]


class CoworkAuditBundle(StrictModel):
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


class FinalResult(StrictModel):
    schema_version: Literal[1]
    slice_id: str
    manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    terminal_state: Literal[
        RunPhase.APPROVED,
        RunPhase.HUMAN_REQUIRED,
        RunPhase.BUDGET_EXHAUSTED,
        RunPhase.BLOCKED,
    ]
    candidate_commit: str | None = Field(default=None, pattern=r"^[0-9a-f]{7,40}$")
    cowork_verdict: CoworkVerdict | None
    completed_at: datetime
```

All datetime validators require timezone-aware UTC and normalize no values.
Require `CoworkAuditBundle.requested_verdicts` to equal
`("APPROVE", "REVISE", "HUMAN_REQUIRED")`. Cross-field validators require
`APPROVE` verdicts to have no findings and `REVISE` verdicts to have at least one
finding. `cowork_verdict_schema` must equal
`CoworkVerdict.model_json_schema(mode="validation")`.

Canonical serialization is exactly:

```python
def canonical_json_bytes(model: BaseModel) -> bytes:
    payload = json.dumps(
        model.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return (payload + "\n").encode("utf-8")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
```

- [ ] **Step 4: Generate and pin the five schemas**

Implement `tools/export_agent_loop_schemas.py` to call
`model_json_schema(mode="validation")` for the five root models, serialize with
`sort_keys=True`, `indent=2`, a final newline, and write only when bytes differ.
Expose `--output-dir`, defaulting to `automation/schemas`, so tests can export to
`tmp_path` without modifying the worktree.

Run:

```powershell
.\.venv\Scripts\python.exe tools\export_agent_loop_schemas.py
```

Add a test that regenerates into `tmp_path` and asserts byte-for-byte equality
with every committed schema.

- [ ] **Step 5: Run contract, format, and lint checks**

Run:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_models.py
.\.venv\Scripts\python.exe -m ruff check src\tradebot\automation tests\agent_loop tools\export_agent_loop_schemas.py
.\.venv\Scripts\python.exe -m black --check src\tradebot\automation tests\agent_loop tools\export_agent_loop_schemas.py
git diff --check
```

Expected: all commands exit `0`.

- [ ] **Step 6: Commit and push the contract milestone**

Codex stages only the files listed in this task, verifies
`git diff --cached --name-only`, then runs:

```powershell
git commit -m "feat: define autonomous slice loop contracts"
git push origin master
```

---

### Task 2: Atomic state machine and resumable event history

**Files:**

- Create: `src/tradebot/automation/state_store.py`
- Create: `tests/agent_loop/test_state_store.py`
- Modify: `src/tradebot/automation/__init__.py`

**Interfaces:**

- Consumes: `RunPhase`, `RunRecord`, `SliceManifest`, and `TransitionEvent`.
- Produces: `ALLOWED_TRANSITIONS: Mapping[RunPhase, frozenset[RunPhase]]`.
- Produces: `RunStateStore(root: Path)`.
- Produces: `initialize(manifest: SliceManifest, *, now: datetime, run_id: UUID) -> RunRecord`.
- Produces: `load(slice_id: str, *, manifest: SliceManifest) -> RunRecord`.
- Produces: `transition(slice_id: str, *, manifest: SliceManifest, expected: RunPhase, target: RunPhase, reason: str, now: datetime, event_id: UUID, evidence_path: str | None = None, claude_pass_increment: int = 0, finding_fingerprints: Sequence[str] = (), candidate_commit: str | None = None) -> RunRecord`.

- [ ] **Step 1: Write failing transition and resume tests**

Pin the transition table with parametrized tests. Include these focused cases:

```python
@pytest.fixture
def state_store(tmp_path: Path) -> RunStateStore:
    return RunStateStore(tmp_path / ".agent-loop")


def test_forbidden_transition_does_not_mutate_files(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now: datetime,
) -> None:
    before = state_store.initialize(
        manifest,
        now=utc_now,
        run_id=UUID("11111111-1111-4111-8111-111111111111"),
    )
    with pytest.raises(InvalidRunTransitionError):
        state_store.transition(
            manifest.slice_id,
            manifest=manifest,
            expected=RunPhase.PREFLIGHT,
            target=RunPhase.APPROVED,
            reason="cannot skip gates",
            now=utc_now + timedelta(seconds=1),
            event_id=UUID("22222222-2222-4222-8222-222222222222"),
        )
    assert state_store.load(manifest.slice_id, manifest=manifest) == before


def test_replayed_event_id_is_idempotent(
    state_store: RunStateStore,
    manifest: SliceManifest,
    utc_now: datetime,
) -> None:
    event_id = UUID("22222222-2222-4222-8222-222222222222")
    first = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now,
        event_id=event_id,
    )
    replay = state_store.transition(
        manifest.slice_id,
        manifest=manifest,
        expected=RunPhase.PREFLIGHT,
        target=RunPhase.IMPLEMENTING,
        reason="preflight passed",
        now=utc_now,
        event_id=event_id,
    )
    assert replay == first
    assert len(replay.events) == 2
```

Also test manifest-hash mismatch, stale `expected` state, non-identical reuse of
an event ID, recovery when `events.jsonl` is missing, recovery when a stale
temporary file exists, refusal to load invalid JSON, a seventh Claude pass
becoming `HUMAN_REQUIRED`, and the third occurrence of one finding fingerprint
becoming `HUMAN_REQUIRED`.

- [ ] **Step 2: Run focused tests and confirm the missing-module failure**

Run:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_state_store.py
```

Expected: collection fails because `state_store.py` does not exist.

- [ ] **Step 3: Implement the exact transition table**

Use this table without additional edges:

```python
ALLOWED_TRANSITIONS = {
    RunPhase.PREFLIGHT: frozenset(
        {RunPhase.IMPLEMENTING, RunPhase.HUMAN_REQUIRED, RunPhase.BLOCKED}
    ),
    RunPhase.IMPLEMENTING: frozenset(
        {
            RunPhase.VERIFYING,
            RunPhase.HUMAN_REQUIRED,
            RunPhase.BUDGET_EXHAUSTED,
            RunPhase.BLOCKED,
        }
    ),
    RunPhase.VERIFYING: frozenset(
        {
            RunPhase.REVIEWING,
            RunPhase.REMEDIATING,
            RunPhase.HUMAN_REQUIRED,
            RunPhase.BLOCKED,
        }
    ),
    RunPhase.REVIEWING: frozenset(
        {RunPhase.COMMITTING, RunPhase.REMEDIATING, RunPhase.HUMAN_REQUIRED}
    ),
    RunPhase.REMEDIATING: frozenset(
        {
            RunPhase.VERIFYING,
            RunPhase.HUMAN_REQUIRED,
            RunPhase.BUDGET_EXHAUSTED,
            RunPhase.BLOCKED,
        }
    ),
    RunPhase.COMMITTING: frozenset({RunPhase.AWAITING_COWORK, RunPhase.BLOCKED}),
    RunPhase.AWAITING_COWORK: frozenset(
        {RunPhase.APPROVED, RunPhase.REMEDIATING, RunPhase.HUMAN_REQUIRED}
    ),
}
```

`initialize()` creates `.agent-loop/<slice-id>/state.json` with an initial
`PREFLIGHT` event whose `from_state` is `None`. `transition()` appends the new
event to the immutable `RunRecord`, writes `state.json.tmp`, calls `flush()` and
`os.fsync()`, then replaces `state.json` with `os.replace()`. It rewrites
`events.jsonl` from the authoritative embedded event tuple using the same atomic
pattern. `load()` repairs a missing or stale `events.jsonl` from `state.json`.

Reject a transition when the manifest hash differs, expected state is stale,
the edge is absent, a terminal state is being advanced, a timestamp is not
strictly later than `updated_at`, or counter deltas are supplied on the wrong
edge. `claude_pass_increment=1` is valid only for
`IMPLEMENTING|REMEDIATING -> VERIFYING`. Finding fingerprints are valid only for
`REVIEWING|AWAITING_COWORK -> REMEDIATING`. When the next Claude pass would
exceed `max_claude_passes`, or a fingerprint's next count would reach
`repeated_finding_limit`, record an actual transition to `HUMAN_REQUIRED`
instead of the requested target. `candidate_commit` may be added or replaced only
on `COMMITTING -> AWAITING_COWORK`, after `GitGuard` returns the exact pushed
commit; if the manifest already names that same candidate, preserve it.

- [ ] **Step 4: Run state-store and contract tests**

Run:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_models.py tests\agent_loop\test_state_store.py
.\.venv\Scripts\python.exe -m ruff check src\tradebot\automation tests\agent_loop
.\.venv\Scripts\python.exe -m black --check src\tradebot\automation tests\agent_loop
git diff --check
```

Expected: all commands exit `0`.

- [ ] **Step 5: Commit and push the resumable state milestone**

```powershell
git add -- src/tradebot/automation/__init__.py src/tradebot/automation/state_store.py tests/agent_loop/test_state_store.py
git diff --cached --check
git commit -m "feat: add resumable slice loop state machine"
git push origin master
```

---

### Task 3: Safe verification and Git mutation guards

**Files:**

- Create: `src/tradebot/automation/verification.py`
- Create: `src/tradebot/automation/git_guard.py`
- Create: `tests/agent_loop/test_verification.py`
- Create: `tests/agent_loop/test_git_guard.py`
- Modify: `src/tradebot/automation/__init__.py`

**Interfaces:**

- Produces: `scrub_broker_environment(source: Mapping[str, str]) -> dict[str, str]`.
- Produces: `GateRunner(repo: Path, raw_root: Path).run(manifest: SliceManifest, *, now: Callable[[], datetime]) -> GateReport`.
- Produces: `GitGuard(repo: Path)`.
- Produces: `snapshot(manifest: SliceManifest) -> WorktreeSnapshot`.
- Produces: `assert_candidate_scope(manifest: SliceManifest, *, baseline: str, candidate: str | None) -> tuple[str, ...]`.
- Produces: `assert_commit_eligible(manifest: SliceManifest, gate_report: GateReport, review: ReviewVerdict) -> None`.
- Produces: `stage_exact(paths: Sequence[str]) -> None`, `commit(message: str, expected_head: str) -> str`, and `push_fast_forward(remote: str, branch: str, commit_sha: str) -> None`.

- [ ] **Step 1: Write failing credential and forbidden-command tests**

Test that all of these variables are absent from the returned environment:

```python
ALPACA_ENV_KEYS = {
    "APCA_API_KEY_ID",
    "APCA_API_SECRET_KEY",
    "APCA_API_BASE_URL",
    "ALPACA_API_KEY",
    "ALPACA_SECRET_KEY",
    "ALPACA_BASE_URL",
}
```

Test that a `GateSpec.argv` containing any of these repository-relative scripts
is rejected before process creation:

```text
scripts/run_live.py
scripts/run_paper.py
scripts/smoke_test_broker.py
scripts/verify_alpaca.py
```

Use an injected fake process runner and assert it receives `shell=False` and the
scrubbed environment.

- [ ] **Step 2: Write failing temporary-repository Git tests**

Create a temporary repository and bare `origin`. Test:

- an allowed candidate diff returns the exact POSIX paths;
- an unexpected path raises `UnexpectedWorktreeChangeError`;
- an adopted worktree file with the wrong SHA-256 raises
  `AdoptedChangeMismatchError`;
- `stage_exact()` stages only named paths;
- an approved review with a mismatched candidate digest is rejected;
- `commit()` rejects a moved `HEAD`;
- `push_fast_forward()` succeeds for a descendant and rejects divergence;
- no public API accepts `--amend`, `--force`, tag, rebase, reset, or arbitrary
  user-supplied Git arguments.

- [ ] **Step 3: Run tests to verify missing implementations**

Run:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_verification.py tests\agent_loop\test_git_guard.py
```

Expected: collection fails because both production modules are missing.

- [ ] **Step 4: Implement safe gate execution**

Use `subprocess.run(argv, cwd=repo, env=scrubbed_env, shell=False,
capture_output=True, timeout=gate.timeout_seconds, check=False)`. Before launch,
resolve the repository-relative Python script token and reject the four broker
scripts. Write stdout and stderr atomically to
`.agent-loop/<slice-id>/raw/gates/<index>-<gate-name>.stdout` and `.stderr`.
Store hashes and paths in `CommandEvidence`; do not place raw command output in
the durable audit bundle.

The report passes only when every command exits with its declared expected
code. A timeout is represented as exit code `124` with a deterministic stderr
message and still produces evidence.

- [ ] **Step 5: Implement exact-scope and safe Git operations**

All Git calls use:

```python
subprocess.run(
    ["git", *args],
    cwd=self._repo,
    text=True,
    capture_output=True,
    check=False,
    shell=False,
)
```

`assert_candidate_scope()` uses `git diff --name-only <baseline>..<candidate>`
for committed candidates and `git status --porcelain=v1 -z` plus file hashes for
worktree candidates. Normalize to POSIX paths, reject absolute and parent paths,
reject every forbidden prefix, and require the changed set to be a subset of
`allowed_paths`.

`assert_commit_eligible()` requires `gate_report.passed`,
`review.decision is APPROVE`, an empty finding list, matching manifest hash, and
a candidate digest recomputed from the exact diff.

`stage_exact()` runs one `git add -- <path>` argument array, then requires
`git diff --cached --name-only` to equal the requested changed-path set.
`commit()` runs only `git commit -m <message>` after verifying `HEAD`.
`push_fast_forward()` fetches the named remote, verifies the remote branch is an
ancestor of the candidate with `git merge-base --is-ancestor`, and runs only
`git push <remote> <commit_sha>:refs/heads/<branch>`.

- [ ] **Step 6: Run focused safety checks**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_verification.py tests\agent_loop\test_git_guard.py
.\.venv\Scripts\python.exe -m ruff check src\tradebot\automation tests\agent_loop
.\.venv\Scripts\python.exe -m black --check src\tradebot\automation tests\agent_loop
git diff --check
```

Expected: all commands exit `0`.

- [ ] **Step 7: Commit and push the verification milestone**

```powershell
git add -- src/tradebot/automation/__init__.py src/tradebot/automation/verification.py src/tradebot/automation/git_guard.py tests/agent_loop/test_verification.py tests/agent_loop/test_git_guard.py
git diff --cached --check
git commit -m "feat: enforce slice verification and git safety"
git push origin master
```

---

### Task 4: Headless Claude launcher with structured output

**Files:**

- Create: `tools/run_claude_step.ps1`
- Create: `tests/agent_loop/test_claude_launcher.py`

**Interfaces:**

- Produces PowerShell parameters: `-PromptPath`, `-SchemaPath`, `-OutputPath`,
  optional `-ClaudeExecutable`, `-Model sonnet`, `-Effort high`, and
  `-MaxBudgetUsd`.
- Produces exit `0` only when Claude exits `0` and the JSON envelope contains a
  non-null `structured_output`.
- Writes the raw Claude JSON atomically to `OutputPath`; writes stderr beside it
  as `<OutputPath>.stderr`.

- [ ] **Step 1: Write failing launcher tests with a fake executable**

The test creates a fake executable that records argv and selected environment
variables, then prints:

```json
{
  "type": "result",
  "subtype": "success",
  "structured_output": {
    "outcome": "IMPLEMENTED",
    "changed_files": [],
    "commands": [],
    "assumptions": [],
    "unresolved_issues": [],
    "requested_next_state": "VERIFYING"
  }
}
```

Assert the recorded invocation includes:

```text
-p
--model sonnet
--effort high
--permission-mode auto
--output-format json
--json-schema <exact schema JSON>
--no-session-persistence
```

Assert it never includes `--dangerously-skip-permissions`. Assert the disallowed
tool list blocks Git commit, push, tag, reset, rebase, and the four broker
scripts. Assert Alpaca environment variables are absent in the fake process.
Test nonzero Claude exit, missing `structured_output`, malformed JSON, existing
output refusal, and optional budget argument forwarding.

- [ ] **Step 2: Run the launcher tests and verify the missing-script failure**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_claude_launcher.py
```

Expected: tests fail because `tools/run_claude_step.ps1` does not exist.

- [ ] **Step 3: Implement the PowerShell launcher**

Use an advanced `param()` block with `ValidateSet("sonnet")` and
`ValidateSet("high")`. Resolve every input with `Resolve-Path -LiteralPath`.
Resolve `claude` with `Get-Command` only when `-ClaudeExecutable` is omitted.
Refuse to overwrite `OutputPath`.

Read prompt and schema with `Get-Content -Raw -LiteralPath`. Save then remove the
six Alpaca environment variables listed in Task 3, invoke Claude, and restore
the parent process environment in `finally`.

Pass the prompt through standard input to avoid the Windows command-line length
limit. Redirect stdout and stderr to unique temporary files in the destination
directory. Parse stdout with `ConvertFrom-Json`, require
`structured_output -ne $null`, then move both temporary files atomically.
Return Claude's nonzero exit code unchanged; return `65` for malformed or
schema-less result JSON.

The disallowed tools are literal launcher arguments, not prompt text:

```text
Bash(git commit *)
Bash(git push *)
Bash(git tag *)
Bash(git reset *)
Bash(git rebase *)
Bash(*scripts/run_live.py*)
Bash(*scripts/run_paper.py*)
Bash(*scripts/smoke_test_broker.py*)
Bash(*scripts/verify_alpaca.py*)
```

- [ ] **Step 4: Run launcher, lint, and diff checks**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_claude_launcher.py
.\.venv\Scripts\python.exe -m ruff check tests\agent_loop\test_claude_launcher.py
.\.venv\Scripts\python.exe -m black --check tests\agent_loop\test_claude_launcher.py
git diff --check
```

Expected: all commands exit `0`.

- [ ] **Step 5: Commit and push the launcher milestone**

```powershell
git add -- tools/run_claude_step.ps1 tests/agent_loop/test_claude_launcher.py
git diff --cached --check
git commit -m "feat: add safe headless Claude launcher"
git push origin master
```

---

### Task 5: Cowork and terminal artifacts

**Files:**

- Create: `src/tradebot/automation/artifacts.py`
- Create: `tests/agent_loop/test_artifacts.py`
- Create: `reports/agent-loop/.gitkeep`
- Modify: `.gitignore`
- Modify: `src/tradebot/automation/__init__.py`

**Interfaces:**

- Produces: `build_cowork_audit(manifest: SliceManifest, run: RunRecord, gate_report: GateReport, codex_reviews: Sequence[ReviewVerdict], *, changed_files: Sequence[str], carry_forwards: Sequence[str], generated_at: datetime) -> CoworkAuditBundle`.
- Produces: `write_cowork_audit(bundle: CoworkAuditBundle, repo: Path) -> Path`.
- Produces: `build_final_result(run: RunRecord, cowork_verdict: CoworkVerdict | None, *, completed_at: datetime) -> FinalResult`.
- Produces: `write_final_result(result: FinalResult, repo: Path) -> Path`.

- [ ] **Step 1: Write failing artifact completeness tests**

Create a test that builds an audit from a rejected-then-approved Codex history
and asserts:

```python
assert bundle.slice_id == "phase-7b-slice-4"
assert bundle.baseline_commit == "9b628d5"
assert bundle.candidate_commit == "fbee3da"
assert bundle.requested_verdicts == ("APPROVE", "REVISE", "HUMAN_REQUIRED")
assert [review.decision for review in bundle.codex_reviews] == [
    ReviewDecision.REVISE,
    ReviewDecision.APPROVE,
]
assert bundle.gate_report.passed is True
assert bundle.changed_files == tuple(sorted(bundle.changed_files))
assert bundle.cowork_verdict_schema == CoworkVerdict.model_json_schema(
    mode="validation"
)
```

Test that raw stdout, raw stderr, environment values, `.env` content, and model
chain-of-thought fields have no place in the schema. Test atomic refusal to
overwrite an audit for a different manifest hash. Test identical replay writes
identical bytes.

- [ ] **Step 2: Run focused tests and verify the missing-module failure**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_artifacts.py
```

Expected: collection fails because `artifacts.py` does not exist.

- [ ] **Step 3: Implement deterministic artifact generation**

Sort path and carry-forward collections, preserve review chronology, use
`canonical_json_bytes()`, write a temporary file with `flush()` and `os.fsync()`,
embed `CoworkVerdict.model_json_schema(mode="validation")`, and use
`os.replace()`. The exact output paths are:

```text
reports/agent-loop/<slice-id>/cowork-audit.json
reports/agent-loop/<slice-id>/final-result.json
```

Reject a Cowork bundle unless the run is `AWAITING_COWORK`, the gate report
passed, the last Codex verdict is `APPROVE`, its candidate digest matches, and
the candidate commit is present. Reject a final result unless its terminal state
is one of the four approved terminal states.

- [ ] **Step 4: Update repository ignore policy**

Add:

```gitignore
/.agent-loop/
!/reports/agent-loop/
!/reports/agent-loop/**/*.json
!/reports/agent-loop/.gitkeep
```

Keep `/reports/*` in place. Verify with:

```powershell
git check-ignore -v .agent-loop/example/state.json
git check-ignore reports/agent-loop/example/cowork-audit.json
```

Expected: the first command identifies `/.agent-loop/`; the second exits `1`
because audit JSON is no longer ignored.

- [ ] **Step 5: Run artifact and policy checks**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_artifacts.py
.\.venv\Scripts\python.exe -m ruff check src\tradebot\automation tests\agent_loop
.\.venv\Scripts\python.exe -m black --check src\tradebot\automation tests\agent_loop
git diff --check
```

Expected: all commands exit `0`.

- [ ] **Step 6: Commit and push the artifact milestone**

```powershell
git add -- .gitignore reports/agent-loop/.gitkeep src/tradebot/automation/__init__.py src/tradebot/automation/artifacts.py tests/agent_loop/test_artifacts.py
git diff --cached --check
git commit -m "feat: generate structured slice audit artifacts"
git push origin master
```

---

### Task 6: Versioned protocol, prompts, and Slice 4 pilot manifest

**Files:**

- Create: `automation/AUTONOMOUS_SLICE_LOOP.md`
- Create: `automation/prompts/claude-implement.md`
- Create: `automation/prompts/claude-remediate.md`
- Create: `automation/prompts/codex-review.md`
- Create: `automation/manifests/phase-7b-slice-4.json`
- Create: `.claude/loop.md`
- Create: `tests/agent_loop/test_protocol_assets.py`

**Interfaces:**

- The Codex task consumes `automation/AUTONOMOUS_SLICE_LOOP.md` and one manifest.
- `tools/run_claude_step.ps1` consumes a fully rendered implement/remediate
  prompt and `automation/schemas/claude-result.schema.json`.
- A fresh-context reviewer consumes `automation/prompts/codex-review.md`,
  manifest JSON, candidate diff, gate report, source, and tests.

- [ ] **Step 1: Write failing asset-contract tests**

Test that every required file exists and contains its mandatory clauses. Pin
these safety strings:

```python
IMPLEMENTER_REQUIRED = (
    "Do not commit or push.",
    "Do not begin another slice or phase.",
    "Do not read .env or use broker credentials.",
    "Return only schema-valid structured output.",
)
REVIEWER_REQUIRED = (
    "Do not rely on the implementer's reasoning.",
    "APPROVE",
    "REVISE",
    "HUMAN_REQUIRED",
)
LOOP_REQUIRED = (
    "Execute exactly one implementer step.",
    "Never approve, commit, push, or advance phases.",
)
```

Load the pilot manifest through `SliceManifest.model_validate_json()`. Assert its
baseline is `9b628d5`, candidate is `fbee3da`, allowed paths exactly equal the
four files changed by `git diff --name-only 9b628d5..fbee3da`, artifact paths
equal the Cowork-audit and final-result paths for this slice, and it declares the
focused, Phase 7B preflight, full-suite, Ruff, Black, diff, and Semgrep gates.

- [ ] **Step 2: Run the asset tests and confirm they fail**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_protocol_assets.py
```

Expected: required automation assets are missing.

- [ ] **Step 3: Write the authoritative protocol**

`automation/AUTONOMOUS_SLICE_LOOP.md` must include:

1. startup read order;
2. one-slice scope;
3. preflight hashing and unexplained-change behavior;
4. the exact transition table;
5. sequential writer ownership;
6. Claude launch command construction;
7. deterministic verification;
8. fresh-context review inputs and verdicts;
9. six-pass and three-repeat ceilings;
10. automatic exact-path commit and fast-forward push;
11. Cowork pause and resume behavior;
12. the four terminal states;
13. human-only boundaries;
14. interruption recovery; and
15. concise state-transition user updates.

Include this invocation phrase:

```text
Run the autonomous slice loop for automation/manifests/<manifest>.json.
```

- [ ] **Step 4: Write self-contained model prompts**

Both Claude prompts require the worker to read `PROJECT.md` and `CLAUDE.md`,
state the exact manifest and evidence paths, preserve user-owned changes, run
the declared gates relevant to its edits, and return only `ClaudeResult`.
Its `ReportedCommand` entries are implementation context only and never satisfy
or replace a `GateReport`.

The remediation prompt includes only verified findings and their remediation
criteria, not prior conversational persuasion. The reviewer prompt forbids
writes and implementer-reasoning dependence, requires direct source/test
inspection, and returns only `ReviewVerdict`.

`.claude/loop.md` tells a manually invoked Claude `/loop` to execute one
implementer step from the active manifest, write no approval artifact, and stop
after returning its structured result.

- [ ] **Step 5: Create the exact Slice 4 pilot manifest**

Use `git rev-parse` to expand `9b628d5` and `fbee3da` to full 40-character SHAs.
Use the four changed files already pinned in `valid_manifest_dict()`. Declare
the two exact artifact paths already pinned in `valid_manifest_dict()`. Declare
these gate argv arrays:

```text
.venv/Scripts/python.exe -m pytest -q tests/test_phase7b_signal_intake.py
.venv/Scripts/python.exe -m pytest -q tests/preflight/phase7b
.venv/Scripts/python.exe -m pytest -q
.venv/Scripts/python.exe -m ruff check .
.venv/Scripts/python.exe -m black --check .
git diff --check 9b628d5ef5aeb9f84425c45046a77ee38a2f79f8..fbee3da0cafdbb68fc9add7d527f914194e0c925
semgrep scan --config p/security-audit --config p/secrets --config p/default src/tradebot/execution/admission/phase7b_signal_intake_models.py src/tradebot/execution/admission/phase7b_signal_intake_store.py tests/test_phase7b_signal_intake.py
```

The manifest's reviewer criteria must enumerate the rejected commit's payload
timeframe shape, exact DTO fields/types, base-`RiskConfig` policy hashing,
application-vs-database authority documentation, and PROJECT scope correction.

- [ ] **Step 6: Run protocol and manifest checks**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_protocol_assets.py tests\agent_loop\test_models.py
.\.venv\Scripts\python.exe -m ruff check tests\agent_loop\test_protocol_assets.py
.\.venv\Scripts\python.exe -m black --check tests\agent_loop\test_protocol_assets.py
git diff --check
```

Expected: all commands exit `0`.

- [ ] **Step 7: Commit and push the protocol milestone**

```powershell
git add -- .claude/loop.md automation/AUTONOMOUS_SLICE_LOOP.md automation/manifests/phase-7b-slice-4.json automation/prompts/claude-implement.md automation/prompts/claude-remediate.md automation/prompts/codex-review.md tests/agent_loop/test_protocol_assets.py
git diff --cached --check
git commit -m "docs: define autonomous slice loop protocol"
git push origin master
```

---

### Task 7: Coordinator CLI and token-free end-to-end dry run

**Files:**

- Create: `src/tradebot/automation/cli.py`
- Create: `tests/agent_loop/test_cli.py`
- Create: `tests/agent_loop/fixtures/claude-initial.json`
- Create: `tests/agent_loop/fixtures/gates-pass.json`
- Create: `tests/agent_loop/fixtures/review-revise.json`
- Create: `tests/agent_loop/fixtures/claude-remediated.json`
- Create: `tests/agent_loop/fixtures/review-approve.json`
- Create: `tests/agent_loop/fixtures/cowork-approve.json`
- Modify: `src/tradebot/automation/__init__.py`

**Interfaces:**

- Produces: `python -m tradebot.automation.cli init --manifest <path> --state-root .agent-loop`.
- Produces: `... start --manifest <path>`.
- Produces: `... adopt-candidate --manifest <path>`.
- Produces: `... ingest-claude --manifest <path> --result <path>`.
- Produces: `... run-gates --manifest <path>`.
- Produces: `... request-review --manifest <path> --gate-report <path>`.
- Produces: `... ingest-review --manifest <path> --verdict <path>`.
- Produces: `... package-cowork --manifest <path>`.
- Produces: `... ingest-cowork --manifest <path> --verdict <path>`.
- Produces: `... status --manifest <path>`.
- Produces: `... dry-run --manifest <path> --fixtures <directory>`.

- [ ] **Step 1: Write a failing complete dry-run test**

Use fixture Claude results, gate results, Codex `REVISE`, remediated Claude
result, Codex `APPROVE`, and Cowork `APPROVE`. Assert the phase sequence is:

```python
assert phases == [
    "PREFLIGHT",
    "IMPLEMENTING",
    "VERIFYING",
    "REVIEWING",
    "REMEDIATING",
    "VERIFYING",
    "REVIEWING",
    "COMMITTING",
    "AWAITING_COWORK",
    "APPROVED",
]
```

Assert dry run:

- invokes no Claude executable;
- performs no Git commit or push;
- consumes no network;
- creates schema-valid `cowork-audit.json` and `final-result.json`;
- resumes from `REMEDIATING` without duplicating events;
- stops at six Claude passes;
- stops when one fingerprint reaches three occurrences; and
- rejects a Cowork verdict for another candidate commit.

- [ ] **Step 2: Run the dry-run tests and confirm the missing CLI failure**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_cli.py
```

Expected: collection fails because `tradebot.automation.cli` does not exist.

- [ ] **Step 3: Implement deterministic CLI command handlers**

Use `argparse` subcommands. Each handler:

1. resolves repository and manifest paths;
2. validates the manifest;
3. loads and validates state;
4. performs no more than one transition;
5. writes schema-valid evidence atomically; and
6. prints one compact JSON object to stdout.

The exact state responsibilities are:

```text
init                 create PREFLIGHT
start                PREFLIGHT -> IMPLEMENTING
adopt-candidate      IMPLEMENTING -> VERIFYING for a pre-existing candidate commit
ingest-claude        IMPLEMENTING|REMEDIATING -> VERIFYING
run-gates            remain VERIFYING and write GateReport
request-review       VERIFYING -> REVIEWING after a passing GateReport
ingest-review        REVIEWING -> COMMITTING|REMEDIATING|HUMAN_REQUIRED
package-cowork       COMMITTING -> AWAITING_COWORK after safe commit/push evidence
ingest-cowork        AWAITING_COWORK -> APPROVED|REMEDIATING|HUMAN_REQUIRED
status               read only
dry-run              use injected fixtures to exercise the complete state machine
```

Exit codes are:

```text
0  successful transition or status
2  invalid CLI usage
3  schema or manifest failure
4  forbidden transition or retry ceiling
5  worktree or Git safety failure
6  gate failure
7  human required
8  blocked
9  budget exhausted
```

`dry-run` injects fixture readers, a fake gate runner, and a no-op Git guard. It
must not import or invoke `subprocess` from the dry-run path.

- [ ] **Step 4: Run focused and aggregate automation tests**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop
.\.venv\Scripts\python.exe -m ruff check src\tradebot\automation tests\agent_loop tools
.\.venv\Scripts\python.exe -m black --check src\tradebot\automation tests\agent_loop tools
git diff --check
```

Expected: all commands exit `0`.

- [ ] **Step 5: Commit and push the coordinator-support milestone**

```powershell
git add -- src/tradebot/automation/__init__.py src/tradebot/automation/cli.py tests/agent_loop/test_cli.py tests/agent_loop/fixtures
git diff --cached --check
git commit -m "feat: add autonomous slice loop coordinator cli"
git push origin master
```

---

### Task 8: Full verification, project milestone, and Slice 4 pilot handoff

**Files:**

- Modify: `PROJECT.md`
- Create: `reports/agent-loop/phase-7b-slice-4/cowork-audit.json`
- Create after Cowork verdict: `reports/agent-loop/phase-7b-slice-4/final-result.json`

**Interfaces:**

- Consumes: all automation components, the approved pilot manifest, candidate
  commit `fbee3da`, and a fresh-context Codex verdict.
- Produces: a pushed automation milestone, a schema-valid Slice 4 Cowork bundle,
  and an `AWAITING_COWORK` run state.
- Does not produce `APPROVED` until Mark returns a fresh Opus Cowork verdict.

- [ ] **Step 1: Run the full deterministic automation gate**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop
.\.venv\Scripts\python.exe -m pytest -q tests\preflight\phase7b
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m black --check .
git diff --check
```

Expected: every command exits `0`; no broker or network command runs.

- [ ] **Step 2: Run the token-free end-to-end fixture rehearsal**

```powershell
.\.venv\Scripts\python.exe -m tradebot.automation.cli dry-run `
  --manifest automation\manifests\phase-7b-slice-4.json `
  --fixtures tests\agent_loop\fixtures
```

Expected: exit `0`, terminal fixture state `APPROVED`, no Claude process, no Git
mutation, and schema-valid fixture artifacts.

- [ ] **Step 3: Update `PROJECT.md` with the automation milestone**

Record:

- the Codex-coordinated one-slice boundary;
- sequential Claude writer and fresh-context Codex reviewer;
- six-pass and three-repeat ceilings;
- green automation tests and full-suite count;
- automatic exact-path commit/fast-forward push rule;
- Phase 7 Cowork cadence;
- artifact locations;
- the Slice 4 pilot baseline `9b628d5` and candidate `fbee3da`; and
- that Slice 4 remains unapproved until fresh Codex and Cowork verdicts pass.

Do not mark Phase 7B or Slice 4 complete at this step.

- [ ] **Step 4: Commit and push the green automation milestone**

After rerunning the Task 8 Step 1 checks with the `PROJECT.md` edit:

```powershell
git add -- PROJECT.md
git diff --cached --check
git commit -m "docs: record autonomous slice loop milestone"
git push origin master
```

- [ ] **Step 5: Initialize the real Slice 4 pilot**

```powershell
.\.venv\Scripts\python.exe -m tradebot.automation.cli init `
  --manifest automation\manifests\phase-7b-slice-4.json `
  --state-root .agent-loop
.\.venv\Scripts\python.exe -m tradebot.automation.cli start `
  --manifest automation\manifests\phase-7b-slice-4.json
.\.venv\Scripts\python.exe -m tradebot.automation.cli adopt-candidate `
  --manifest automation\manifests\phase-7b-slice-4.json
.\.venv\Scripts\python.exe -m tradebot.automation.cli run-gates `
  --manifest automation\manifests\phase-7b-slice-4.json
.\.venv\Scripts\python.exe -m tradebot.automation.cli request-review `
  --manifest automation\manifests\phase-7b-slice-4.json `
  --gate-report .agent-loop\phase-7b-slice-4\gate-report.json
```

Expected: the manifest validates, the committed candidate scope is exactly the
four allowed files, all declared gates pass, and state reaches `REVIEWING`.

- [ ] **Step 6: Assign the fresh-context Codex re-review**

The coordinator gives a fresh GPT-5.6 Sol/Max reviewer only:

- `automation/manifests/phase-7b-slice-4.json`;
- `automation/prompts/codex-review.md`;
- `git diff 9b628d5..fbee3da`;
- the gate report;
- the four changed files;
- `PROJECT.md`;
- `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`; and
- relevant tests.

The reviewer is read-only and returns schema-valid `ReviewVerdict`. If it returns
`REVISE`, the coordinator invokes Claude Sonnet/High through
`tools/run_claude_step.ps1`, then repeats verification and fresh review. If it
returns `HUMAN_REQUIRED`, stop and present the exact decision.

- [ ] **Step 7: Package and hand off the Cowork audit**

After Codex `APPROVE`, transition through `COMMITTING` without creating a
duplicate Slice 4 commit because `fbee3da` is already pushed. Generate:

```text
reports/agent-loop/phase-7b-slice-4/cowork-audit.json
```

Validate it against `automation/schemas/cowork-audit.schema.json`, commit and
push only that audit JSON, then stop in `AWAITING_COWORK`.

Give Mark:

```text
Open a fresh Cowork chat on Opus/Max, attach
reports/agent-loop/phase-7b-slice-4/cowork-audit.json, and ask Cowork to return
only the requested structured verdict.
```

- [ ] **Step 8: Resume from Cowork's verdict**

On `APPROVE`, ingest the verdict, write `final-result.json`, update `PROJECT.md`
to mark Slice 4 approved but Phase 7B still open, rerun formatting and full
tests, then commit and push those exact files.

On `REVISE`, transition to `REMEDIATING`, pass only verified Cowork findings to
Claude, and repeat the bounded loop.

On `HUMAN_REQUIRED`, stop with the exact unresolved design decision.

---

## Completion gate

The implementation is complete only when:

- all `tests/agent_loop` tests pass;
- the full TradingBot suite passes;
- Phase 7B immutable preflight passes;
- Ruff, Black, and `git diff --check` pass;
- the dry run proves the rejection/remediation/approval path without a model
  call;
- `origin/master` equals local `HEAD`;
- the worktree contains only the pre-existing untracked `AGENTS.md` exception;
- the real Slice 4 run is at `AWAITING_COWORK` or `APPROVED`; and
- no broker, paper, or live-trading operation occurred.
