# Token-Efficient Autonomous Project Loop Design

**Status:** Approved revised design
**Date:** 2026-07-26
**Project:** TradingBot
**Selected approach:** Deterministic local supervisor with bounded model workers
**Supersedes:** The original Codex-coordinated, one-slice design in this file

## 1. Purpose

Finish the TradingBot roadmap with as little routine involvement from Mark as
possible while preserving the safeguards appropriate for software that will
eventually control capital.

The loop removes Mark from prompt relay, routine technical approvals,
remediation choices, and ordinary slice or phase transitions. A deterministic
local supervisor owns orchestration, state, verification, Git mutation, retry,
and resumption. Codex, Claude Code, and Cowork are invoked only for work that
benefits from model judgment.

The design optimizes model usage without weakening:

- the mandatory RiskManager and BrokerInterface boundaries;
- the single backtest/paper/live code path;
- test-first work in `risk/` and `execution/`;
- independent review;
- exact-scope Git safety;
- the Phase 9 and Phase 13 gates;
- paper-by-default behavior; or
- Mark's explicit in-session authorization before live trading.

## 2. Selected architecture

```text
Deterministic project supervisor (no model tokens)
    |
    +-- build compact, hash-bound slice context
    |
    +-- Claude Code: one bounded writer call
    |
    +-- deterministic focused/full/security gates
    |
    +-- Codex: one independent review of a green candidate
    |       |
    |       +-- verified findings -> one bounded Claude remediation
    |
    +-- exact-path commit and fast-forward push
    |
    +-- Cowork audit when policy requires it
    |
    +-- automatically select/plan the next roadmap slice
```

The supervisor is the only controller. No model is allowed to approve its own
work, mutate the state machine directly, waive a gate, or broaden scope.

## 3. Why this replaces the original design

The original design was safe but made an active Codex conversation the
coordinator and required workers to reread large project documents. The first
Task 3 remediation demonstrated the cost:

- 85 Claude turns;
- 117,297 output tokens;
- 234,320 cache-creation tokens;
- 15,668,935 cache-read tokens;
- approximately $7.87 for one remediation call; and
- repeated reading of `PROJECT.md`, which is about 173 KB by itself.

The revised design keeps the original fail-closed contracts but moves routine
control flow and evidence processing into local Python. Model tokens are spent
only on implementation, architectural judgment, and independent review.

## 4. Responsibility boundaries

### 4.1 Deterministic supervisor

The Python supervisor:

- owns the project and per-slice state machines;
- validates manifests and source hashes;
- generates compact context packets;
- invokes at most one writer at a time;
- applies model-call budgets;
- runs deterministic gates;
- prepares independent-review packets;
- validates structured model results;
- stages exact paths, commits, and fast-forward pushes;
- packages Cowork audits;
- schedules safe retry after usage limits;
- automatically advances through approved roadmap work; and
- emits phone-friendly notifications only in a human-required state.

It contains no trading-runtime imports and cannot call a broker.

### 4.2 Claude Code

Claude Code is the primary writer. It receives:

- the immutable slice manifest;
- one generated context packet;
- exact allowed and forbidden paths;
- the current verified findings, if remediating;
- focused test commands; and
- the structured result schema.

Claude may edit only the manifest's allowed paths. It may run focused tests and
formatters needed for its edit, but it does not run the full project suite,
commit, push, approve, start another slice, read `.env`, or access Alpaca.

Claude returns only structured evidence. Its narration and self-reported test
results never satisfy a deterministic gate.

### 4.3 Codex

Codex performs bounded planning and independent review:

- routine coordination, scoped planning, documentation, and verification use
  GPT-5.6 Sol at Medium effort;
- independent review of risk, execution, broker, reconciliation, and other
  capital-sensitive changes uses GPT-5.6 Sol at High effort;
- Extra High is used only when High cannot resolve a consequential issue, and
  Ultra only for unresolved capital-safety or architecture disputes plus Gate
  A/Gate B work;
- the reviewer receives the candidate, not the implementer's reasoning; and
- one green candidate receives one review call.

Codex is not continuously invoked between state transitions. It cannot review
concurrently with a writer.

### 4.4 Cowork

Cowork remains the operational and milestone auditor. Opus is used for:

- one consolidated audit at the completed head of all of Phase 7 (7B, 7C, and
  7D together), never at an individual subphase boundary;
- Gate A and Gate B;
- major phase milestones; and
- unresolved consequential disagreement between Codex and Claude.

Cowork receives a self-contained structured audit bundle. It does not need the
implementation chat history. A consolidated Phase 7 bundle binds the exact
commit range since the prior approved boundary and carries every constituent
slice's manifest, deterministic gate report, independent Codex verdict, and
unresolved carry-forward. Intermediate Phase 7 slices do not stop for Cowork.

### 4.5 Mark

Mark has delegated ordinary architecture, implementation, test, remediation,
sequencing, and phase-transition decisions to the combined judgment of Codex,
Claude Code, and Cowork.

The loop contacts Mark only for:

- a required Cowork audit submission or verdict;
- VPS, Alpaca, account, credential, billing, or permission actions;
- explicit live-trading authorization in that session;
- destructive or irreversible external actions outside prior authorization;
- an unresolved safety dispute after the model adjudication path; or
- a genuinely subjective product choice not answerable from `PROJECT.md`,
  `SPEC.md`, architecture documents, tests, or prior decisions.

Budget or session exhaustion is not by itself a reason to involve Mark.

## 5. Compact context packets

### 5.1 Rule

Automated model workers do not reread all of `PROJECT.md`. The supervisor
generates a hash-bound packet under:

```text
.agent-loop/<slice-id>/context/
```

The packet contains only:

- current phase and roadmap position;
- the ten non-negotiable architecture rules;
- relevant risk and testing gates;
- the exact slice objective and acceptance criteria;
- relevant excerpts from named architecture/specification sources;
- allowed, forbidden, adopted, and preserved paths;
- relevant source/test inventory;
- the latest verified findings; and
- the expected structured output contract.

Every excerpt records its source path, heading or range, Git blob hash, and
packet hash. The supervisor fails closed if an authoritative source changes
after packet creation.

### 5.2 Size limits

- Base worker context target: at most 12,000 estimated tokens.
- Absolute base packet limit: 64 KiB.
- Review diff/context limit: 96 KiB.
- If a slice cannot fit, the supervisor splits it into smaller slices before
  launching a writer.
- Raw test output remains on disk and is represented by exit status, duration,
  path, and SHA-256. A model receives only the relevant failure excerpt.

`AGENTS.md` and `CLAUDE.md` will distinguish interactive project onboarding from
automated context-packet operation so headless workers do not violate standing
instructions by skipping the historical project log.

## 6. Model routing and budgets

### 6.1 Claude calls

Default initial implementation:

- model: Sonnet;
- effort: High;
- no per-call turn ceiling during the remaining Phase 7 continuation;
- maximum budget: $4.00; and
- focused tests only.

Targeted remediation:

- model: Sonnet;
- effort: High;
- no per-call turn ceiling during the remaining Phase 7 continuation;
- maximum budget: $2.00; and
- only the changed finding packet and affected files.

No per-call turn ceiling applies during the remaining Phase 7 continuation.
Manifests encode this as `max_turns: null`; the supervisor still records exact
turn usage, and cost/context-byte limits remain mandatory.

Per slice:

- at most one initial implementation call;
- at most two remediation calls;
- the same finding may recur at most twice; and
- a third failed attempt triggers one Codex Ultra adjudication rather than
  another blind Claude retry.

### 6.2 Codex calls

- One planning call when a new slice manifest must be derived.
- No Codex call for deterministic transitions or passing/failing commands.
- One independent review per mechanically green candidate.
- Medium is the default for routine coordination, planning, documentation, and
  verification.
- High is used for independent capital-sensitive review.
- Extra High is escalation-only when High cannot resolve a consequential issue.
- Ultra is reserved for unresolved capital-safety/architecture disputes, Gate
  A, Gate B, or adjudication.

### 6.3 Cowork calls

Cowork is not used for routine coding or repeated progress review. One audit is
performed only at the boundaries listed in section 4.4. During Phase 7, the
completed head of all of Phase 7 (7B, 7C, and 7D together) is the single audit
boundary; intervening slices accumulate structured evidence and continue
automatically.

### 6.4 Usage ledger

Each model call records:

- participant, model, and effort;
- start/end time;
- input/output/cache usage when available;
- turn count and monetary cost when available;
- packet and result hashes; and
- the transition the call was allowed to request.

The ledger supports future budget tuning without exposing secrets or
chain-of-thought.

## 7. Verification ownership

Verification is intentionally single-owner:

1. Claude runs only focused tests needed for TDD.
2. The supervisor reruns the focused tests after Claude exits.
3. A focused failure returns a short deterministic excerpt directly to Claude;
   Codex is not called.
4. Once focused tests pass, the supervisor runs required preflight, full-suite,
   Ruff, Black, diff, secret, and relevant security gates.
5. Codex reviews only a mechanically green candidate.
6. The final full suite runs once against the exact candidate including its
   milestone documentation.

Risk and execution changes always include their required unit tests. No green
summary from any model replaces command evidence generated by the supervisor.

## 8. Git and concurrency safety

- Exactly one writer may exist.
- Reviewers and Cowork are read-only.
- Every run pins its baseline commit and manifest hash.
- Preserved user files are path- and content-hash pinned.
- Unexpected worktree changes stop mutation.
- Staging uses exact manifest paths only.
- Candidate bytes are bound into the review verdict.
- Commit eligibility expires on any worktree, index, manifest, or `HEAD` drift.
- Pushes are explicit fast-forward updates only.
- Amend, force-push, reset, rebase, tag, release, and broad staging remain
  unavailable.
- `.env`, broker credentials, data, logs, journals, and caches cannot enter a
  candidate.

The current untracked `AGENTS.md` is preserved through the existing Task 3
checkpoint. Any later decision to track or change it occurs in its own reviewed
documentation milestone.

## 9. State and recovery

### 9.1 Per-slice states

```text
PREFLIGHT
PLANNING
IMPLEMENTING
VERIFYING
REVIEWING
REMEDIATING
COMMITTING
AWAITING_COWORK
APPROVED
NEEDS_HUMAN
WAITING_FOR_QUOTA
BLOCKED
```

`WAITING_FOR_QUOTA` is resumable, not terminal. It records the provider's
limit response and a safe next-attempt time when known. The supervisor resumes
the same transition without duplicating model calls, commits, or artifacts.

`BLOCKED` is reserved for a persistent technical condition after safe retries.
`NEEDS_HUMAN` uses the boundaries in section 4.5.

### 9.2 Project progression

An outer project state records:

- current phase and slice;
- required phase gate;
- approved roadmap work;
- latest audited commit; and
- the next automatically selectable objective.

After a slice is approved, the supervisor may derive and execute the next
roadmap slice without routine approval. It may advance to the next phase when:

1. the current phase's done-when criteria are met;
2. deterministic gates pass;
3. required independent review passes;
4. required Cowork audit passes; and
5. Gate A or Gate B is not being bypassed.

The former per-slice/per-phase confirmation rule is therefore replaced by
Mark's standing delegation recorded in this design. Gate B and live activation
still require explicit in-session human authorization.

## 10. Human notifications

The supervisor emits no routine progress notifications. On `NEEDS_HUMAN` or
`AWAITING_COWORK`, it emits one mobile-friendly request containing:

- what is blocked;
- the recommended choice;
- the material alternative;
- the risk of each;
- the exact files or external system involved; and
- the exact approve/disapprove response accepted.

Remote access through the ChatGPT/Codex mobile setup lets Mark answer from his
phone. Local continuation still requires the host to remain awake, online, and
running.

## 11. Repository layout

```text
automation/
  AUTONOMOUS_PROJECT_LOOP.md
  manifests/
  prompts/
    claude-implement.md
    claude-remediate.md
    codex-plan.md
    codex-review.md
  schemas/

src/tradebot/automation/
  models.py
  state_store.py
  context.py
  verification.py
  git_guard.py
  model_runner.py
  artifacts.py
  supervisor.py
  cli.py

tools/
  run_claude_step.ps1

.agent-loop/                 # ignored resumable local state
reports/agent-loop/          # structured Cowork/final evidence
```

No automation module is imported by the trading runtime.

## 12. Adapting completed work

Completed work is retained:

- Task 1 contracts and JSON Schema generation;
- Task 2 atomic state persistence and event history; and
- the green, uncommitted Task 3 verification/Git safety checkpoint.

The revised implementation will:

- correct Codex effort values to support Extra High and Ultra;
- replace six-pass/three-repeat defaults with the tighter call policy;
- add `WAITING_FOR_QUOTA`;
- extend manifests with context and model budgets;
- finish Task 3 independent review before committing it;
- replace the narrow launcher with bounded turn and tool configuration;
- add deterministic context generation and the outer project supervisor; and
- update protocol/tests for automatic roadmap progression.

No working Task 1-3 safety behavior is discarded merely to match the new
layout.

## 13. Validation strategy

Tests must cover:

- deterministic context extraction, size limits, source hashes, and stale
  packet rejection;
- every state transition and interruption point;
- quota pause/resume without duplicate calls;
- model budget and turn enforcement;
- disabled unnecessary MCP/plugin startup for Claude;
- focused-before-full gate ordering and no duplicate full-suite run;
- exact review packet contents and candidate-byte binding;
- every Git guard and forbidden operation;
- automatic slice and phase progression;
- all human-only boundaries and notification payload shape;
- Cowork approve/revise/human-required paths;
- a complete token-free fixture dry run across two slices; and
- proof that no broker command, credential, paper order, or live order can run.

The real pilot remains Phase 7B Slice 4 at candidate commit `fbee3da`. It begins
with verification and fresh Codex re-review; it does not duplicate the already
pushed remediation commit.

## 14. Success criteria

The redesign is complete when:

1. orchestration and gates require no model call;
2. workers receive bounded, hash-bound context instead of full project history;
3. Claude and Codex calls enforce model, effort, turn, and budget routing;
4. the loop resumes safely after interruption or quota exhaustion;
5. ordinary technical and phase decisions proceed without Mark;
6. only documented human boundaries create phone notifications;
7. independent Codex and required Cowork review remain mandatory;
8. exact-scope commits and pushes remain fail-closed;
9. a token-free two-slice dry run proves progression and remediation; and
10. the Slice 4 pilot reaches `AWAITING_COWORK` or `APPROVED` without broker
    access.
