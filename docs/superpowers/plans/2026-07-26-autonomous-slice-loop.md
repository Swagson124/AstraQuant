# Token-Efficient Autonomous Project Loop Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use
> `superpowers:executing-plans` to implement this plan task-by-task. Steps use
> checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a deterministic, resumable project supervisor that spends model
tokens only on bounded Claude implementation calls, bounded Codex planning or
review calls, and required Cowork audits.

**Architecture:** A standard-library Python package owns manifests, compact
context generation, state, verification, Git safety, artifacts, and project
progression. Claude Code is a restricted writer. Codex is invoked only when the
supervisor emits a planning or review action. Cowork remains the independent
milestone auditor.

**Tech Stack:** Python 3.11, Pydantic 2, pytest, PowerShell, Claude Code CLI,
Git, JSON/JSON Schema, Ruff, Black

## Global Constraints

- Preserve the approved design in
  `docs/superpowers/specs/2026-07-26-autonomous-slice-loop-design.md`.
- Preserve all green Task 1-3 behavior; do not rebuild working safeguards.
- Exactly one writer may run at a time.
- Automated workers consume a generated context packet, not all of
  `PROJECT.md`.
- No model output may directly execute a shell command or mutate state.
- All subprocesses use argument arrays and `shell=False`.
- Every model and gate environment removes all Alpaca credential variables.
- Never load `.env` or run broker, paper, or live scripts.
- Claude runs focused tests only; the deterministic verifier owns full gates.
- Commit and push require green gates, independent Codex approval, exact-path
  staging, and fast-forward ancestry.
- Never amend, force-push, reset, rebase, tag, release, or broadly stage.
- Phase 7 and consequential risk/execution/broker/live work require Cowork.
- Gate A and Gate B remain mandatory. Live trading requires Mark's explicit
  in-session authorization.
- Runtime dependencies remain unchanged.
- Every task uses TDD, then a focused gate, then an exact green commit and push.
- Preserve the untracked `AGENTS.md` byte-for-byte through Task 1.

---

## File map

### Existing components retained

- `src/tradebot/automation/models.py`: strict exchange contracts.
- `src/tradebot/automation/state_store.py`: atomic per-slice state.
- `src/tradebot/automation/verification.py`: deterministic gate execution.
- `src/tradebot/automation/git_guard.py`: exact-scope Git mutations.

### New focused components

- `src/tradebot/automation/context.py`: hash-bound compact context packets.
- `src/tradebot/automation/model_runner.py`: bounded Claude process adapter and
  usage parsing.
- `src/tradebot/automation/artifacts.py`: Cowork, final, usage, and human-request
  artifacts.
- `src/tradebot/automation/supervisor.py`: deterministic per-slice and outer
  project decisions.
- `src/tradebot/automation/cli.py`: one-transition commands and `step`.
- `tools/run_claude_step.ps1`: thin PowerShell entry point to the Python runner.

### Protocol and policy assets

- `automation/AUTONOMOUS_PROJECT_LOOP.md`: authoritative operating protocol.
- `automation/prompts/*.md`: bounded Claude/Codex contracts.
- `automation/manifests/phase-7b-slice-4.json`: pilot manifest.
- `automation/schemas/*.json`: generated contract schemas.
- `.gitignore`: ignores `.agent-loop/`, permits structured audit JSON.
- `CLAUDE.md`: permits context-packet mode for safe-mode workers.
- `AGENTS.md`: adopted only in a separate documentation commit after its
  preserved Task 3 hash is no longer active.

---

### Task 1: Preserve and commit the green Task 3 safety checkpoint

**Files:**

- Modify: `automation/schemas/slice-manifest.schema.json`
- Modify: `src/tradebot/automation/__init__.py`
- Modify: `src/tradebot/automation/models.py`
- Create: `src/tradebot/automation/git_guard.py`
- Create: `src/tradebot/automation/verification.py`
- Create: `tests/agent_loop/test_git_guard.py`
- Create: `tests/agent_loop/test_verification.py`

**Interfaces:**

- Produces the existing `GateRunner`, `GitGuard`, `WorktreeSnapshot`, and
  `preserved_changes` contracts.
- Does not implement redesigned budgets or states; those belong to Task 2.

- [ ] **Step 1: Independently review the exact Task 3 candidate**

Review only the seven paths above against
`.superpowers/sdd/2026-07-26-autonomous-slice-loop/task-3-brief.md`, the six
recorded remediation findings in
`.superpowers/sdd/2026-07-26-autonomous-slice-loop/task-3-report.md`, and the
current tests. Require:

```text
APPROVE_TASK_3_SAFETY
```

or a structured finding with exact path, line, violated invariant, and
reproduction.

- [ ] **Step 2: Run the focused checkpoint**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop
.\.venv\Scripts\python.exe -m ruff check src\tradebot\automation tests\agent_loop
.\.venv\Scripts\python.exe -m black --check src\tradebot\automation tests\agent_loop
git diff --check
```

Expected: 113 automation tests pass; all other commands exit `0`.

- [ ] **Step 3: Run the project gate once**

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

Expected: 1064 tests pass with only the recorded `websockets.legacy` warning.

- [ ] **Step 4: Commit only the checkpoint**

```powershell
git add -- automation/schemas/slice-manifest.schema.json `
  src/tradebot/automation/__init__.py `
  src/tradebot/automation/models.py `
  src/tradebot/automation/git_guard.py `
  src/tradebot/automation/verification.py `
  tests/agent_loop/test_git_guard.py `
  tests/agent_loop/test_verification.py
git diff --cached --check
git commit -m "feat: enforce slice verification and git safety"
git push origin master
```

Expected: `AGENTS.md` remains untracked and unstaged.

---

### Task 2: Version-two contracts, quota recovery, and project state

**Files:**

- Modify: `src/tradebot/automation/models.py`
- Modify: `src/tradebot/automation/state_store.py`
- Modify: `src/tradebot/automation/__init__.py`
- Modify: `tools/export_agent_loop_schemas.py`
- Modify: `automation/schemas/*.json`
- Modify: `tests/agent_loop/factories.py`
- Modify: `tests/agent_loop/test_models.py`
- Modify: `tests/agent_loop/test_state_store.py`

**Interfaces:**

- Produces:

```python
class RunPhase(StrEnum):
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

class ContextSource(StrictModel):
    path: str
    headings: tuple[str, ...]
    max_bytes: int

class ModelBudget(StrictModel):
    max_turns: int
    max_budget_usd: Decimal
    max_context_bytes: int

class UsageRecord(StrictModel):
    participant: Literal["claude", "codex", "cowork"]
    model: str
    effort: str
    turns: int
    input_tokens: int | None
    output_tokens: int | None
    cache_read_tokens: int | None
    cache_creation_tokens: int | None
    cost_usd: Decimal | None
    started_at: datetime
    completed_at: datetime
    packet_sha256: str
    result_sha256: str

class ProjectRecord(StrictModel):
    schema_version: Literal[1]
    current_phase: int
    current_slice_id: str | None
    latest_audited_commit: str
    required_gate: Literal["NONE", "GATE_A", "GATE_B"]
```

- Extends `SliceManifest` with `context_sources`,
  `implementation_budget`, `remediation_budget`, `max_remediation_passes=2`,
  and `same_finding_limit=2`.
- Extends `RunRecord` with `resume_state`, `next_attempt_at`, and
  `usage_records`.
- Provider-specific validation permits Codex `xhigh|ultra`, Claude
  `medium|high`, and Cowork `max`.

- [ ] **Step 1: Write failing contract tests**

Add tests that reject:

```python
ModelBudget(max_turns=0, max_budget_usd="2.00", max_context_bytes=65536)
ModelBudget(max_turns=20, max_budget_usd="0", max_context_bytes=65536)
ContextSource(path="../PROJECT.md", headings=("## 8. Roadmap",), max_bytes=4096)
```

Add tests proving `WAITING_FOR_QUOTA` stores the prior state and a UTC retry
time, and proving `NEEDS_HUMAN` requires a structured human-request artifact.

- [ ] **Step 2: Verify RED**

```powershell
.\.venv\Scripts\python.exe -m pytest -q `
  tests\agent_loop\test_models.py tests\agent_loop\test_state_store.py
```

Expected: failures identify the missing v2 contracts and transitions.

- [ ] **Step 3: Implement minimal contracts and transitions**

Add these quota edges:

```text
PLANNING|IMPLEMENTING|REMEDIATING|REVIEWING -> WAITING_FOR_QUOTA
WAITING_FOR_QUOTA -> PLANNING|IMPLEMENTING|REMEDIATING|REVIEWING
```

Persist `resume_state` on entry and clear it on successful resume. A replay with
the same event UUID and payload remains byte-identical and does not duplicate
usage.

- [ ] **Step 4: Regenerate schemas and run GREEN**

```powershell
.\.venv\Scripts\python.exe tools\export_agent_loop_schemas.py
.\.venv\Scripts\python.exe -m pytest -q `
  tests\agent_loop\test_models.py tests\agent_loop\test_state_store.py
.\.venv\Scripts\python.exe -m ruff check src\tradebot\automation tests\agent_loop
.\.venv\Scripts\python.exe -m black --check src\tradebot\automation tests\agent_loop
git diff --check
```

- [ ] **Step 5: Commit**

```powershell
git add -- src/tradebot/automation/models.py `
  src/tradebot/automation/state_store.py `
  src/tradebot/automation/__init__.py `
  tools/export_agent_loop_schemas.py `
  automation/schemas/slice-manifest.schema.json `
  automation/schemas/run-state.schema.json `
  automation/schemas/claude-result.schema.json `
  automation/schemas/review-verdict.schema.json `
  automation/schemas/cowork-audit.schema.json `
  tests/agent_loop/factories.py `
  tests/agent_loop/test_models.py `
  tests/agent_loop/test_state_store.py
git commit -m "feat: add bounded model and quota contracts"
git push origin master
```

---

### Task 3: Hash-bound compact context packets

**Files:**

- Create: `src/tradebot/automation/context.py`
- Create: `tests/agent_loop/test_context.py`
- Modify: `src/tradebot/automation/__init__.py`

**Interfaces:**

- Produces:

```python
class ContextPacketError(Exception): ...
class StaleContextSourceError(ContextPacketError): ...
class ContextLimitError(ContextPacketError): ...

def build_context_packet(
    repo: Path,
    manifest: SliceManifest,
    *,
    output_root: Path,
) -> ContextPacket: ...

def validate_context_packet(
    repo: Path,
    packet: ContextPacket,
) -> None: ...
```

- `ContextPacket` contains ordered excerpts, source Git-blob or content hashes,
  UTF-8 byte count, estimated tokens `(byte_count + 3) // 4`, and packet hash.
- Markdown extraction starts at an exact declared heading and stops at the next
  heading of equal or higher level.

- [ ] **Step 1: Write failing extraction and size tests**

Use temporary Markdown files to prove:

- exact heading extraction excludes historical neighbors;
- heading absence fails closed;
- source drift invalidates an existing packet;
- output bytes are canonical and replay-identical;
- a packet over 64 KiB raises `ContextLimitError`; and
- `PROJECT.md` history after the relevant phase heading is not included.

- [ ] **Step 2: Verify RED**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_context.py
```

- [ ] **Step 3: Implement deterministic extraction**

Read files as UTF-8, reject symlinks and paths outside the repository, normalize
line endings to `\n`, sort sources by declared manifest order, and write:

```text
.agent-loop/<slice-id>/context/context.json
.agent-loop/<slice-id>/context/context.md
```

Use atomic temp-file replacement and refuse to overwrite different content.

- [ ] **Step 4: Run GREEN and commit**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop\test_context.py
.\.venv\Scripts\python.exe -m ruff check src\tradebot\automation\context.py `
  tests\agent_loop\test_context.py
.\.venv\Scripts\python.exe -m black --check src\tradebot\automation\context.py `
  tests\agent_loop\test_context.py
git diff --check
git add -- src/tradebot/automation/context.py src/tradebot/automation/__init__.py `
  tests/agent_loop/test_context.py
git commit -m "feat: generate bounded project context packets"
git push origin master
```

---

### Task 4: Bounded Claude runner with customizations disabled

**Files:**

- Create: `src/tradebot/automation/model_runner.py`
- Create: `tools/run_claude_step.ps1`
- Create: `tests/agent_loop/test_model_runner.py`
- Create: `tests/agent_loop/test_claude_launcher.py`
- Modify: `src/tradebot/automation/__init__.py`

**Interfaces:**

- Produces:

```python
class ModelQuotaError(Exception):
    retry_at: datetime | None

class ModelTurnLimitError(Exception): ...
class ModelResultError(Exception): ...

class ClaudeRunner:
    def run(
        self,
        *,
        prompt_path: Path,
        schema_path: Path,
        output_path: Path,
        model: str,
        effort: Literal["medium", "high"],
        budget: ModelBudget,
    ) -> tuple[ClaudeResult, UsageRecord]: ...
```

- Invokes this fixed CLI shape:

```text
claude -p
  --model <sonnet>
  --effort <medium|high>
  --permission-mode auto
  --safe-mode
  --strict-mcp-config
  --mcp-config {"mcpServers":{}}
  --disable-slash-commands
  --no-chrome
  --tools Read,Edit,Write,Bash,Glob,Grep
  --output-format stream-json
  --json-schema <schema-json>
  --no-session-persistence
  --max-budget-usd <budget>
```

- The Python runner counts distinct streamed assistant message IDs and
  terminates the child before accepting a result beyond `max_turns`.

- [ ] **Step 1: Write fake-process RED tests**

The fake executable must record argv/environment and emit JSONL fixtures for:

- success with schema-valid `structured_output`;
- twenty assistant messages followed by success;
- twenty-one assistant messages;
- provider quota response;
- malformed JSON;
- success without structured output;
- nonzero exit; and
- attempted overwrite.

Assert `--safe-mode`, empty strict MCP configuration, explicit tools,
`--max-budget-usd`, and no session persistence are present. Assert Alpaca
variables are absent. Assert no Git/broker command capability is granted by
the generated worker prompt.

- [ ] **Step 2: Verify RED**

```powershell
.\.venv\Scripts\python.exe -m pytest -q `
  tests\agent_loop\test_model_runner.py tests\agent_loop\test_claude_launcher.py
```

- [ ] **Step 3: Implement streaming enforcement**

Use `subprocess.Popen(..., shell=False, text=True)` with redirected streams.
Hash raw JSONL/stderr on disk, extract the final result event, and parse usage
fields when supplied. On limit, terminate then kill after a five-second grace
period. Never return partial structured output as success.

`tools/run_claude_step.ps1` resolves literal paths and delegates to:

```powershell
.\.venv\Scripts\python.exe -m tradebot.automation.cli run-claude @args
```

- [ ] **Step 4: Run GREEN and commit**

```powershell
.\.venv\Scripts\python.exe -m pytest -q `
  tests\agent_loop\test_model_runner.py tests\agent_loop\test_claude_launcher.py
.\.venv\Scripts\python.exe -m ruff check src\tradebot\automation tests\agent_loop tools
.\.venv\Scripts\python.exe -m black --check src\tradebot\automation tests\agent_loop
git diff --check
git add -- src/tradebot/automation/model_runner.py `
  src/tradebot/automation/__init__.py tools/run_claude_step.ps1 `
  tests/agent_loop/test_model_runner.py tests/agent_loop/test_claude_launcher.py
git commit -m "feat: enforce bounded Claude worker calls"
git push origin master
```

---

### Task 5: Structured artifacts, protocol, and durable delegation policy

**Files:**

- Create: `src/tradebot/automation/artifacts.py`
- Create: `tests/agent_loop/test_artifacts.py`
- Create: `automation/AUTONOMOUS_PROJECT_LOOP.md`
- Create: `automation/prompts/claude-implement.md`
- Create: `automation/prompts/claude-remediate.md`
- Create: `automation/prompts/codex-plan.md`
- Create: `automation/prompts/codex-review.md`
- Create: `tests/agent_loop/test_protocol_assets.py`
- Modify: `.gitignore`
- Modify: `CLAUDE.md`
- Modify: `AGENTS.md`
- Modify: `src/tradebot/automation/__init__.py`

**Interfaces:**

- Produces canonical writers for:

```text
reports/agent-loop/<slice-id>/cowork-audit.json
reports/agent-loop/<slice-id>/final-result.json
.agent-loop/<slice-id>/usage.jsonl
.agent-loop/<slice-id>/human-request.json
```

- `build_human_request()` requires blocker, recommendation, alternative, risks,
  exact target, and accepted responses.
- Audit bundles contain hashes and summaries, never raw model reasoning,
  credentials, `.env`, or unbounded command output.

- [ ] **Step 1: Write failing artifact/protocol tests**

Pin these worker clauses:

```text
Use only the attached context packet.
Do not read PROJECT.md unless the packet explicitly names an excerpt.
Do not commit or push.
Run focused tests only.
Do not access Alpaca, .env, paper trading, or live trading.
Return only schema-valid structured output.
```

Pin Codex review clauses:

```text
Do not rely on the implementer's reasoning.
Review the exact candidate bytes bound by the packet hash.
Return APPROVE, REVISE, or NEEDS_HUMAN.
```

Test canonical replay, different-manifest overwrite refusal, secret-field
absence, and phone-friendly human request completeness.

- [ ] **Step 2: Verify RED**

```powershell
.\.venv\Scripts\python.exe -m pytest -q `
  tests\agent_loop\test_artifacts.py tests\agent_loop\test_protocol_assets.py
```

- [ ] **Step 3: Implement artifacts and protocol**

Document the exact state machine, model budgets, gate ownership, quota resume,
automatic phase policy, Cowork cadence, and mobile notification shape in
`automation/AUTONOMOUS_PROJECT_LOOP.md`.

Update `CLAUDE.md` and `AGENTS.md` so:

- interactive onboarding still reads `PROJECT.md`;
- an automation worker marked `CONTEXT_PACKET_MODE=1` reads only the validated
  packet and exact named sources; and
- Mark's standing delegation replaces routine per-slice and per-phase prompts
  while preserving Gate A, Gate B, and live authorization.

- [ ] **Step 4: Update ignore policy**

Ensure:

```gitignore
/.agent-loop/
!/reports/agent-loop/
!/reports/agent-loop/**/*.json
!/reports/agent-loop/.gitkeep
```

- [ ] **Step 5: Run GREEN and commit**

```powershell
.\.venv\Scripts\python.exe -m pytest -q `
  tests\agent_loop\test_artifacts.py tests\agent_loop\test_protocol_assets.py
.\.venv\Scripts\python.exe -m ruff check src\tradebot\automation tests\agent_loop
.\.venv\Scripts\python.exe -m black --check src\tradebot\automation tests\agent_loop
git diff --check
git add -- .gitignore AGENTS.md CLAUDE.md `
  automation/AUTONOMOUS_PROJECT_LOOP.md `
  automation/prompts/claude-implement.md `
  automation/prompts/claude-remediate.md `
  automation/prompts/codex-plan.md `
  automation/prompts/codex-review.md `
  src/tradebot/automation/artifacts.py `
  src/tradebot/automation/__init__.py `
  tests/agent_loop/test_artifacts.py `
  tests/agent_loop/test_protocol_assets.py `
  reports/agent-loop/.gitkeep
git commit -m "feat: define autonomous project protocol and artifacts"
git push origin master
```

---

### Task 6: Deterministic supervisor and one-transition CLI

**Files:**

- Create: `src/tradebot/automation/supervisor.py`
- Create: `src/tradebot/automation/cli.py`
- Create: `tests/agent_loop/test_supervisor.py`
- Create: `tests/agent_loop/test_cli.py`
- Create: `tests/agent_loop/fixtures/two-slice-run.json`
- Modify: `src/tradebot/automation/__init__.py`

**Interfaces:**

- Produces:

```python
class ActionKind(StrEnum):
    RUN_CLAUDE = "RUN_CLAUDE"
    RUN_GATES = "RUN_GATES"
    CODEX_PLAN_REQUIRED = "CODEX_PLAN_REQUIRED"
    CODEX_REVIEW_REQUIRED = "CODEX_REVIEW_REQUIRED"
    COWORK_REQUIRED = "COWORK_REQUIRED"
    HUMAN_REQUIRED = "HUMAN_REQUIRED"
    WAIT_UNTIL = "WAIT_UNTIL"
    COMPLETE = "COMPLETE"

class SupervisorAction(StrictModel):
    kind: ActionKind
    slice_id: str
    input_path: str | None
    output_path: str | None
    not_before: datetime | None

class ProjectSupervisor:
    def next_action(self, manifest: SliceManifest) -> SupervisorAction: ...
    def ingest_claude(self, result_path: Path) -> RunRecord: ...
    def ingest_codex(self, verdict_path: Path) -> RunRecord: ...
    def ingest_cowork(self, verdict_path: Path) -> RunRecord: ...
```

- CLI:

```text
python -m tradebot.automation.cli init --manifest PATH
python -m tradebot.automation.cli step --manifest PATH
python -m tradebot.automation.cli run-gates --manifest PATH
python -m tradebot.automation.cli ingest-claude --manifest PATH --result PATH
python -m tradebot.automation.cli ingest-review --manifest PATH --verdict PATH
python -m tradebot.automation.cli ingest-cowork --manifest PATH --verdict PATH
python -m tradebot.automation.cli status --manifest PATH
python -m tradebot.automation.cli dry-run --fixtures PATH
```

- Every command performs at most one mutation and prints one compact JSON
  object. The active Codex task executes only `CODEX_*_REQUIRED` actions.

- [ ] **Step 1: Write failing supervisor tests**

Cover:

- initial planning vs pre-approved manifest;
- writer -> focused gates -> full gates -> review ordering;
- no Codex review on failed gates;
- two remediation maximum;
- repeated finding limit;
- quota pause/resume;
- Cowork cadence;
- automatic next-slice and next-phase selection;
- Gate A/Gate B refusal to bypass;
- exact human-only boundaries; and
- restart after every state with no duplicate external action.

- [ ] **Step 2: Verify RED**

```powershell
.\.venv\Scripts\python.exe -m pytest -q `
  tests\agent_loop\test_supervisor.py tests\agent_loop\test_cli.py
```

- [ ] **Step 3: Implement deterministic decisions**

`next_action()` reads validated state and evidence only. It never calls a model
or subprocess. External action results must be ingested through schema-valid,
hash-bound files before a transition occurs.

Exit codes:

```text
0  transition/status complete
2  invalid CLI usage
3  schema/manifest failure
4  forbidden transition
5  Git safety failure
6  gate failure
10 Codex action required
11 Cowork action required
12 human action required
13 waiting for quota
14 blocked
```

- [ ] **Step 4: Run GREEN and commit**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop
.\.venv\Scripts\python.exe -m ruff check src\tradebot\automation tests\agent_loop tools
.\.venv\Scripts\python.exe -m black --check src\tradebot\automation tests\agent_loop
git diff --check
git add -- src/tradebot/automation/supervisor.py `
  src/tradebot/automation/cli.py `
  src/tradebot/automation/__init__.py `
  tests/agent_loop/test_supervisor.py `
  tests/agent_loop/test_cli.py `
  tests/agent_loop/fixtures/two-slice-run.json
git commit -m "feat: add deterministic autonomous project supervisor"
git push origin master
```

---

### Task 7: Token-free two-slice rehearsal and project milestone

**Files:**

- Create: `automation/manifests/phase-7b-slice-4.json`
- Create: `reports/agent-loop/.gitkeep`
- Modify: `tests/agent_loop/fixtures/two-slice-run.json`
- Modify: `tests/agent_loop/test_cli.py`
- Modify: `PROJECT.md`

**Interfaces:**

- Produces a fixture rehearsal containing:

```text
slice A: implement -> gate fail -> remediate -> review approve -> Cowork approve
slice B: auto-plan -> implement -> review revise -> remediate -> approve
project: automatic phase transition only after required phase evidence
```

- Produces the real Slice 4 manifest with rejected baseline `9b628d5` and
  candidate `fbee3da`.

- [ ] **Step 1: Add the failing two-slice rehearsal**

Assert:

- zero real model processes;
- zero network;
- zero Git mutation;
- no broker environment;
- no full project document in either packet;
- exact expected states and usage ledger;
- automatic slice/phase progression; and
- Gate A/Gate B remain blocking gates.

- [ ] **Step 2: Verify RED, then implement fixtures**

```powershell
.\.venv\Scripts\python.exe -m pytest -q `
  tests\agent_loop\test_cli.py -k two_slice
```

Expected RED first, then GREEN after fixture and CLI support are complete.

- [ ] **Step 3: Run all deterministic gates**

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests\agent_loop
.\.venv\Scripts\python.exe -m pytest -q tests\preflight\phase7b
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m black --check .
git diff --check
```

- [ ] **Step 4: Record the milestone and commit**

Record model budgets, compact context, quota recovery, automated phase policy,
human boundaries, test counts, and pilot status in `PROJECT.md`. Do not mark
Slice 4 or Phase 7B approved.

```powershell
git add -- PROJECT.md automation/manifests/phase-7b-slice-4.json `
  reports/agent-loop/.gitkeep `
  tests/agent_loop/fixtures/two-slice-run.json `
  tests/agent_loop/test_cli.py
git commit -m "feat: complete token-efficient autonomous project loop"
git push origin master
```

---

### Task 8: Real Slice 4 pilot through Cowork handoff

**Files:**

- Create: `.agent-loop/phase-7b-slice-4/*` (ignored)
- Create:
  `reports/agent-loop/phase-7b-slice-4/cowork-audit.json`
- Create after Cowork:
  `reports/agent-loop/phase-7b-slice-4/final-result.json`
- Modify after Cowork: `PROJECT.md`

**Interfaces:**

- Consumes candidate `fbee3da`.
- Produces a fresh Codex verdict bound to the exact candidate and gate hashes.
- Produces a phone-friendly `AWAITING_COWORK` request.

- [ ] **Step 1: Initialize and run deterministic Slice 4 gates**

```powershell
.\.venv\Scripts\python.exe -m tradebot.automation.cli init `
  --manifest automation\manifests\phase-7b-slice-4.json
.\.venv\Scripts\python.exe -m tradebot.automation.cli run-gates `
  --manifest automation\manifests\phase-7b-slice-4.json
```

- [ ] **Step 2: Perform one fresh Codex review**

Use GPT-5.6 Sol Ultra because this is Phase 7 execution/admission work. Supply
only the manifest, compact context, exact `9b628d5..fbee3da` diff, gate summary,
and relevant source/tests. Ingest only a schema-valid verdict.

- [ ] **Step 3: Package and commit the Cowork audit**

On Codex approval:

```powershell
.\.venv\Scripts\python.exe -m tradebot.automation.cli package-cowork `
  --manifest automation\manifests\phase-7b-slice-4.json
```

Validate the JSON, stage only it, commit, and fast-forward push. Notify Mark's
phone with the exact Cowork attachment and requested structured verdict.

- [ ] **Step 4: Resume automatically after Cowork**

On `APPROVE`, write `final-result.json`, update `PROJECT.md`, run the final
gates once, commit, and push. On `REVISE`, send only Cowork's verified findings
through the bounded remediation path. On `NEEDS_HUMAN`, emit one structured
request and stop.

---

## Completion gate

The automation is complete only when:

- all automation and full-project tests pass;
- Phase 7B immutable preflight passes;
- Ruff, Black, and `git diff --check` pass;
- the two-slice fixture rehearsal consumes no model or broker resource;
- bounded Claude arguments and turn termination are verified with fakes;
- context packets are size- and hash-bound;
- the project can resume from quota exhaustion;
- exact Git safety remains independently approved;
- `origin/master` equals local `HEAD`;
- the worktree has no unexplained change; and
- the real Slice 4 pilot is `AWAITING_COWORK` or `APPROVED`.
