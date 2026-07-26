# Autonomous Slice Loop Design

**Status:** Approved design
**Date:** 2026-07-26
**Project:** TradingBot
**Selected approach:** Codex-coordinated, one-slice autonomous loop

## 1. Purpose

Remove Mark from the routine prompt-relay path between Codex, Claude Code, and
Claude Cowork while preserving the project's independent-review, risk, phase,
and human-approval boundaries.

One Codex task coordinates one previously approved implementation slice.
Claude Code implements and remediates. Deterministic gates and a fresh-context
Codex reviewer independently verify the work. After approval, Codex commits and
pushes the exact reviewed state and prepares a structured Cowork audit bundle.
Mark participates only when a human decision is genuinely required and when
submitting the audit bundle to a fresh Cowork chat.

The design intentionally does not build a standalone background service or make
Claude Code responsible for approving its own work.

## 2. Approved operating boundaries

### 2.1 Run scope

- One autonomous run covers exactly one approved slice.
- The run may perform any number of bounded implementation, verification,
  review, and remediation cycles within that slice.
- The run must not begin another slice or phase.
- Starting the next slice or phase requires Mark's explicit approval.

### 2.2 Commit and push authority

Codex may create and push a normal commit automatically only when:

1. every required deterministic gate passes;
2. the fresh-context Codex reviewer returns `APPROVE`;
3. the staged paths exactly match the slice manifest;
4. no unexplained worktree changes are included; and
5. no live-trading, destructive-Git, release, or other human-only action is
   involved.

The loop must never amend, force-push, rewrite history, tag, publish a release,
or silently absorb unrelated changes. A Cowork rejection after a pushed commit
is remediated in a new commit.

### 2.3 Cowork cadence

- Every Phase 7 slice requires a fresh Opus Cowork audit.
- After Phase 7, Cowork is required at major phase milestones and for changes
  touching risk, execution, broker access, live-trading controls, or similarly
  consequential boundaries.
- Mark submits the generated audit bundle and returns Cowork's structured
  verdict to the same run.

## 3. Architecture and responsibility boundaries

```text
Mark approves one slice
        |
        v
Codex coordinator
        |
        v
Claude Code implementer ---> deterministic verification
        ^                            |
        |                            v
        +--- actionable findings --- fresh-context Codex reviewer
                                     |
                                     v
                              commit and push
                                     |
                                     v
                            structured Cowork bundle
                                     |
                                     v
                              Mark / fresh Cowork
```

### 3.1 Slice manifest

The manifest is the immutable authority for a run. It records:

- slice identifier and approved objective;
- baseline commit;
- authoritative plan and requirement sources;
- allowed and forbidden paths;
- required focused, preflight, full-suite, formatting, security, and Git gates;
- architecture and risk invariants;
- expected pre-existing worktree changes, if any, with content hashes;
- reviewer criteria;
- retry ceilings;
- Cowork requirement;
- human-only actions; and
- model and effort routing.

Materially changing the manifest after a run starts requires Mark's approval.
Non-material corrections may be made only before implementation and must be
recorded in the run history.

### 3.2 Codex coordinator

The active Codex task is the only controller. It:

- validates the manifest and repository preflight;
- launches exactly one Claude writer at a time;
- captures Claude's structured result;
- reruns all required gates independently;
- launches a fresh-context Codex reviewer;
- converts verified review findings into the next remediation request;
- controls commit and push eligibility;
- prepares Cowork artifacts;
- records every state transition; and
- pauses only at an approved human boundary.

Codex may make supporting project edits when useful and conflict-free, but it
must not edit files concurrently with Claude. Any Codex-authored production
change is subject to the same verification and independent-review gates.

### 3.3 Claude Code implementer

Claude Code is the primary coder. It receives a self-contained prompt containing
the manifest, the current verified state, and either the initial task or the
latest actionable findings. It must return structured evidence containing:

- outcome;
- changed files;
- commands run;
- command results;
- assumptions;
- unresolved issues; and
- requested next state.

Claude cannot approve the slice, waive a gate, expand scope, or independently
advance to another slice or phase. Unless a future manifest explicitly changes
the rule, Codex owns the final commit and push.

### 3.4 Deterministic verifier

Codex reruns the manifest's gates rather than trusting reported results. At
minimum, the verifier can require:

- focused tests;
- immutable preflight tests;
- full test suite;
- Ruff;
- Black check;
- `git diff --check`;
- staged-path and scope checks;
- secret scanning;
- Semgrep or other security checks when relevant; and
- explicit confirmation that no broker or live-trading operation occurred.

A green verifier establishes mechanical correctness only. It does not replace
architectural review.

### 3.5 Fresh-context Codex reviewer

The reviewer receives:

- the approved manifest and authoritative references;
- the baseline commit and either the candidate commit or an exact candidate-tree
  digest when review occurs before commit;
- the exact candidate diff;
- verification evidence; and
- relevant source and tests.

It does not receive or rely on the implementer's reasoning. Its structured
verdict is one of:

- `APPROVE`;
- `REVISE`; or
- `HUMAN_REQUIRED`.

Findings include severity, requirement violated, exact file/location,
explanation, and verifiable remediation criteria.

### 3.6 Cowork packager

The packager writes a self-contained JSON artifact under `reports/agent-loop/`.
It includes:

- slice and manifest identifiers;
- audited commit range;
- requirements and invariants;
- changed-file and diff summaries;
- deterministic gate evidence;
- Codex review verdicts;
- all prior rejection/remediation history;
- unresolved carry-forwards;
- explicit audit questions; and
- the required Cowork verdict schema.

Cowork is an independent auditor, not a coding worker in this loop.

## 4. State machine

The allowed non-terminal states are:

- `PREFLIGHT`
- `IMPLEMENTING`
- `VERIFYING`
- `REVIEWING`
- `REMEDIATING`
- `COMMITTING`
- `AWAITING_COWORK`

The terminal states are exactly:

- `APPROVED`
- `HUMAN_REQUIRED`
- `BUDGET_EXHAUSTED`
- `BLOCKED`

Allowed transitions:

```text
PREFLIGHT -> IMPLEMENTING
PREFLIGHT -> HUMAN_REQUIRED | BLOCKED
IMPLEMENTING -> VERIFYING | HUMAN_REQUIRED | BUDGET_EXHAUSTED | BLOCKED
VERIFYING -> REVIEWING | REMEDIATING | HUMAN_REQUIRED | BLOCKED
REVIEWING -> COMMITTING | REMEDIATING | HUMAN_REQUIRED
REMEDIATING -> VERIFYING | HUMAN_REQUIRED | BUDGET_EXHAUSTED | BLOCKED
COMMITTING -> AWAITING_COWORK | BLOCKED
AWAITING_COWORK -> APPROVED | REMEDIATING | HUMAN_REQUIRED
```

Every transition appends a timestamped event to the run history. State updates
must be atomic so an interrupted task resumes from the last completed
transition, never from an assumed conversational state.

## 5. Worktree ownership and concurrency

- There is never more than one active writer.
- Claude exits before Codex verifies, reviews, or edits.
- Reviewers are read-only.
- Preflight records the baseline commit, `git status`, allowed paths, and hashes
  of any explicitly adopted pre-existing modifications.
- An adopted modification is not treated as approved merely because it existed
  at preflight; it remains subject to every gate.
- Any unexplained path or content change transitions to `HUMAN_REQUIRED`.
- Staging uses explicit paths from the manifest, never broad staging commands.
- The staged diff is rechecked immediately before commit.

## 6. Retry, disagreement, and human escalation

Default ceilings:

- no more than six Claude implementation/remediation passes per run;
- the same unresolved finding may appear no more than three times; and
- one independent adjudication pass is allowed for a substantive Codex/Cowork
  disagreement.

The run transitions to `HUMAN_REQUIRED` when:

- requirements are materially ambiguous or conflicting;
- a new architecture, risk-policy, schema, or design choice is required;
- the requested change would exceed the approved slice;
- another slice or phase would begin;
- live trading, broker mutation, credentials, spending, or consequential
  external action is involved;
- destructive Git or history-changing operations would be needed;
- user-owned changes cannot be reconciled without choosing between them;
- reviewers remain in substantive disagreement; or
- a retry ceiling is reached.

`BUDGET_EXHAUSTED` means the task stopped because its model/context budget could
not safely complete another transition. `BLOCKED` is reserved for a persistent
tool or repository condition that cannot be resolved by another safe attempt
and does not itself require a design decision. Both states retain enough
structured evidence for a fresh Codex task to resume or diagnose the run.

## 7. Repository layout

The implementation plan should create:

```text
automation/
  AUTONOMOUS_SLICE_LOOP.md
  manifests/
  prompts/
    claude-implement.md
    claude-remediate.md
    codex-review.md
  schemas/
    slice-manifest.schema.json
    run-state.schema.json
    claude-result.schema.json
    review-verdict.schema.json
    cowork-audit.schema.json

tools/
  run_claude_step.ps1

.claude/
  loop.md

.agent-loop/                 # ignored local state, durable across task restarts
  <slice-id>/
    state.json
    events.jsonl
    raw/

reports/agent-loop/
  <slice-id>/
    cowork-audit.json
    final-result.json
```

`automation/AUTONOMOUS_SLICE_LOOP.md` is the authoritative human-readable
protocol and fresh-task resumption guide.

`tools/run_claude_step.ps1` is a narrow Claude launcher. It selects the declared
model and effort, sends a prompt without unsafe shell interpolation, captures
structured output, and returns a meaningful exit code. It is not a second
orchestrator.

`.claude/loop.md` is an optional manual fallback. It may execute only the next
Claude implementer step. It cannot approve, commit, push, advance phases, or
replace the Codex controller. The normal path uses a direct headless Claude call
with an explicit prompt.

Local run state and raw model output remain ignored but survive Codex task
restarts on the same machine. Durable evidence intended for Cowork, Git history,
or later review is structured JSON under `reports/agent-loop/`.

## 8. Resume and idempotency

A fresh Codex task resumes by reading, in order:

1. `PROJECT.md`;
2. `AGENTS.md`;
3. `automation/AUTONOMOUS_SLICE_LOOP.md`;
4. the named manifest;
5. persisted run state and event history;
6. current Git status and recorded hashes; and
7. the last completed transition's evidence.

The coordinator then revalidates the repository rather than blindly repeating
the next action. Replaying a completed verification or review may add a new
evidence event but must not duplicate commits, overwrite artifacts, or advance
state twice.

## 9. User experience

Mark's normal interaction is:

1. approve a slice plan and manifest;
2. tell Codex to run the autonomous slice loop for that manifest;
3. receive concise state-transition updates without routine approval prompts;
4. at `AWAITING_COWORK`, upload the provided JSON bundle and exact audit
   instruction to a fresh Opus Cowork chat;
5. return Cowork's verdict; and
6. receive the terminal result.

The run always stops before starting another slice or phase.

## 10. Validation strategy

The automation implementation requires tests for:

- every allowed and forbidden transition;
- atomic state persistence and interrupted-write recovery;
- manifest and artifact schema validation;
- malformed, incomplete, or contradictory Claude output;
- retry and repeated-finding ceilings;
- resume behavior;
- adopted and unexplained worktree changes;
- explicit-path staging and commit/push eligibility;
- prevention of amend, force-push, tagging, release, live trading, broker
  mutation, and phase advancement;
- Codex approval and rejection paths;
- Cowork approval, rejection, and reviewer-disagreement paths; and
- dry-run execution with fixture responses and no model-token consumption.

Tests that exercise Git behavior must use an isolated temporary repository.
Tests must never contact a broker, use credentials, or place paper or live
orders.

## 11. Pilot

The first real pilot is the current Phase 7B Slice 4 remediation and re-review
cycle. During preparation of this design, Claude committed and pushed the
remediation as candidate commit `fbee3da`, based on rejected commit `9b628d5`.
The remediation commit is not approved merely because it is committed.

At pilot preflight, the Slice 4 manifest records `9b628d5` as the rejected
baseline and `fbee3da` as the candidate to verify. The loop runs the focused
Slice 4 tests, Phase 7B preflight, full suite, formatting, diff, scope, and
security gates before assigning a fresh-context Codex re-review.

If Codex approves, no duplicate commit is created; the already-pushed candidate
becomes the exact reviewed state and a Phase 7 Cowork audit bundle is produced.
If Codex or Cowork rejects it, the loop returns verified findings directly to
Claude, creates a new remediation commit only after the gates and Codex approval
repeat, and remains within the approved Slice 4 boundary.

## 12. Model routing

- Codex coordination and independent review: GPT-5.6 Sol, Max effort.
- Claude implementation and remediation: Sonnet, High effort.
- Cowork audit: Opus, Max effort.
- Deterministic dry-run and fixture checks: no model call.
- Low-risk mechanical model work, if later justified: GPT-5.6 Terra, Low effort.

Model routing may be changed in a future manifest, but lowering the independent
review tier for a risk-sensitive slice requires Mark's approval.

## 13. Explicit non-goals

This design does not:

- run continuously across slices or phases;
- allow Claude to approve its own work;
- replace Cowork's independent audit;
- build a persistent background daemon;
- require a Codex command-line installation;
- use `.claude/loop.md` as the approval engine;
- perform live or paper broker actions;
- auto-resolve genuine design decisions; or
- modify the TradingBot runtime architecture.

## 14. Success criteria

The design is successfully implemented when:

1. Mark can start one approved slice with one instruction to Codex.
2. Codex can launch Claude, verify, independently review, and remediate without
   Mark relaying prompts.
3. Interrupted runs resume from durable structured state.
4. No commit or push can occur before green gates and independent Codex
   approval.
5. Cowork receives one self-contained structured audit bundle.
6. The run automatically consumes a Cowork rejection or completes on approval.
7. Human intervention occurs only at the documented boundaries.
8. The loop cannot advance beyond the approved slice.
