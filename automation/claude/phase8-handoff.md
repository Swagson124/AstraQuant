# Phase 8 Claude continuity handoff

> **Archived Phase 8 record.** Current work is governed by `PROJECT.md` §§79–80,
> `automation/claude/phase9-state.json`, and the exact Phase 9 Packet A/B manifest. The historical
> content below is retained for auditability and is not current operating guidance.

Machine-readable mirror: `automation/claude/phase8-state.json`. This file is
the narrative companion; the JSON file is authoritative for the supervisor.
Do not restate this content in CLAUDE.md, AGENTS.md, or the skill file —
they point here instead.

## Current authoritative handoff (2026-08-14)

- **Status:** `complete`. Cowork approved Phase 8 with 0 Critical,
  0 Important, and 3 non-blocking Minor findings.
- **Verified code candidate:** `2011bfef22c87b3be52819f50d0009544830440a`
  on `codex/phase-8-5d-gateway`, pushed to the matching origin branch.
- **Fresh gates:** full normal 5,985 passed/7 skipped; selected optimized
  capital-sensitive 2,608 passed/1 skipped; full Ruff and Black clean;
  working and Phase 6-to-candidate diff checks clean.
- **Independent review:** APPROVE, 0 Critical/0 Important/0 Minor.
- **Static analysis:** important-only Semgrep OSS, metrics disabled, zero
  findings on successfully scanned surfaces. Coverage is explicitly partial:
  `p/yaml` and whole-repository third-party runs failed upstream, and Pro
  cross-file analysis was unavailable.
- **Closure:** tag `phase-8-complete` points to exact audited commit
  `5d036f951f939801b6fdcce34221e776ccb16a92`. All three audit Minors were
  remediated as post-audit housekeeping.
- **Next task:** `phase9-planning`. Gate A, paper, and live remain
  unauthorized.

Everything below is retained as chronological history and is superseded by
this section wherever it describes Task 6, Task 9, or Task 10 as pending.

## Verified git/PROJECT.md state (2026-08-10, updated same day after Task 5D
## enter-long/advance slice)

- **Active worktree/branch:** `C:\Projects\TradingBot\.worktrees\phase-8-5d-gateway`,
  branch `codex/phase-8-5d-gateway`, HEAD `61008b2` ("feat(execution): route
  signals through phase 7 admission"). Verified via `git rev-parse HEAD` /
  `git log`; tree was clean; pushed to `origin/codex/phase-8-5d-gateway`.
- **Integration branch:** `origin/codex/phase-8` at `bedebd1`
  ("docs(project): record task 5d routing prerequisites") — unchanged;
  verified via `git fetch` + `git log origin/codex/phase-8`.
- HEAD is several commits ahead of the integration branch and of PROJECT.md's
  own log (PROJECT.md's last entry, §70, still ends at `f1838a0`): `f9602a7`
  and `78b737a` are local automation-infra work (persistent supervisor +
  a session tool-permission fix), and `7e5e946`/`61008b2` are Phase 8
  roadmap work not yet described in PROJECT.md or independently reviewed —
  treat all of it as in-flight, not approved.
- **Session note:** for an extended prior span of this same continuity
  session, the `Write`/`Edit` tools were denied ("don't ask mode"), blocking
  all implementation work including writing `human_required` to this state
  file to stop the supervisor's retry loop. Commit `f9602a7` fixed the
  underlying permission configuration. If this recurs, the fix lives in
  `run-phase8-supervisor.ps1`/the Claude CLI invocation, not in this
  worktree's code.

## Completed (per PROJECT.md's own status line, §0 and §67-71)

Tasks 1-4, 5A, 5B, 5C1-5C4, and the all-five shared-handler compatibility
boundary are complete and approved. **Task 5D (shared admission/execution
gateway) is now implementation-complete and independently reviewed once
already** — the exact candidate `08e594c` was reviewed by mandatory
independent Codex High review and **REJECTED** (2 Critical, 2 Important, 2
Minor; the binding packet was `automation/claude/runtime/task5d-review-
rejection.md`), and all six findings were remediated with strict TDD across
six commits: `00e1d4c` (Minor 1 transaction boundary, Minor 2 exact
pending-bar identity), `4fa2ab1` (Critical 1 historical clock threaded
through T0/T1/T3/entry-reservation/CPA/OTO/signal-intake), `590658d`
(Critical 2 PREPARED-handoff crash recovery at all 3 crash points, automatic
inside `route()`), `3a43c25` (Important 2 — removed the hardcoded 3650-day
placeholder and found+fixed a real live invalidation path that would have
broken Mark's episode-bound decision), `9ab985c` (Important 1 —
`stage_ambiguous_replacement` for all three AMBIGUOUS profiles with a
replay-blocks-reconciliation proof). Every remediation packet's claims were
independently spot-verified this session (rerun tests directly, read diffs,
confirmed pre-existing failures predate the relevant commits via `git
stash`/checkout reproduction). A final combined Task 5D integration gate
(12 test files) passes **1323 tests with 1 skip, both normal and `python
-O`**; full-repo Ruff/Black/`git diff --check` are clean; one full-repository
suite run passes **5525 with 7 skips**, with exactly 1 pre-existing,
independently-confirmed-unrelated failure (`test_portfolio_adapter.py`) and
13 pre-existing tzdata/zoneinfo collection errors (a Windows Python 3.14
environment gap, unrelated to Phase 8). See PROJECT.md §71-72 for the full
record. Per the review's own "Gates and continuation" section and Mark's
explicit instruction, status went directly to `ready`/Task 6 — `audit_ready`
is reserved exclusively for the exact final Phase 8 candidate ready for
consolidated Cowork audit, never an intermediate Codex checkpoint. Phase 9
has not started.

## Human decision (Mark, 2026-08-10)

Recorded explicitly by Mark in this session, superseding any prior
speculative framing below:

- Protection remains **episode-bound until flat**.
- **One bar** is initial materialization/retry only.
- An **elapsed materialization deadline cannot invalidate a later handoff**.
- **Broker-confirmed equity DAY renewal is required before Gate A.**
- **No paper/live authorization** is granted by this decision.

## Correction to the originating task prompt

An earlier task prompt described the remaining sequence as
"B1/B3/engine/metrics/artifacts/all-five/audit." That labeling was not found
verbatim anywhere in PROJECT.md's current Phase 8 sections (§55-70); the only
"B1" match in the repository is unrelated Phase 7D drawdown-circuit-breaker
slice language, and Phase 7 is already sealed (`phase-7-complete`). The
correct source for the remaining sequence is the approved implementation
plan, `docs/superpowers/plans/2026-08-08-phase-8-backtesting.md` (Tasks
1-10), cross-checked against PROJECT.md's own status line (§0, §67-70).

**Actual remaining Phase 8 sequence, verified against the plan document and
repository state (Task 5D now done, struck through, kept for history):**

1. ~~Finish **Task 5D**~~ — shared admission/execution gateway. **Done**:
   implemented, Codex-reviewed once (rejected), all six findings remediated,
   re-verified green this session. See the "Completed" section above.
2. **Task 6** — shared event-driven engine. **Next task**, see below.
3. **Task 7** — complete metrics and strategy comparison
   (`src/tradebot/backtest/metrics.py`, `tests/backtest/test_metrics.py`) —
   not yet started as of the last verification pass; re-verify current state
   before assuming so.
4. **Task 8** — canonical artifacts and deterministic local CLI/runner.
5. **Task 9** — all-five-strategy end-to-end and determinism proof. The
   fixture corpus itself already exists and is committed
   (`tests/backtest/fixtures.py`, "Deterministic all-five-strategy fixture
   corpus"), but its E2E (`test_all_strategies_e2e.py`) and determinism
   (`test_determinism_e2e.py`) tests were still unchecked in the plan as of
   the last verification pass — verify current state before assuming either
   is done.
6. **Task 10** — exact-candidate verification and closure: one fresh full
   normal + optimized capital-sensitive/full gate run, independent Codex
   High review of the exact candidate, PROJECT.md update with the exact
   commit/counts/artifact hashes, then one consolidated Cowork/Opus audit of
   that exact candidate. **Never Phase 9** — stop after documentation-only
   closure and the `phase-8-complete` tag.

## Next task — `phase8-task-9-all-five-e2e-and-determinism` (status: `ready`)

Task 5D is closed (§72), Task 6 (shared event-driven engine) landed at
`624b1d8` (§73), Task 7 (metrics/comparison) is closed at `1bfd97c` (§74),
and Task 8 (canonical artifacts and local CLI) is closed at `3baa929`,
independently re-verified and reconciled into PROJECT.md §75 at `cccbb21`
(`BacktestArtifactWriter`/`build_run_id`/`run_backtest`/CLI; 736 passed
normal and under `python -O` — the `-O` pass required pytest's `-s` to
avoid a Windows subprocess-handle-duplication artifact in five unrelated
"survives python -O" self-tests, confirmed a harness quirk, not a Task 8
regression; Ruff/Black/diff-check clean). **Lesson recorded here so it
isn't repeated:** before assuming any task is "not started," check the
actual filesystem (`ls`/`git log -- <path>`), not just this handoff's own
prior narrative — it had been carrying a stale claim about Task 7 since
before this session began, and separately the state/handoff files still
pointed at Task 8 as "next" for one reconciliation pass after Task 8's
code had already landed at `3baa929` — always verify `git log`/`git status`
against this file's own claims before trusting them.

Task 9 (`docs/superpowers/plans/2026-08-08-phase-8-backtesting.md`, "Task 9:
all-five-strategy end-to-end and determinism proof") is next —
`tests/backtest/test_all_strategies_e2e.py` and `test_determinism_e2e.py`
confirmed absent; the deterministic all-five-strategy fixture corpus
(`tests/backtest/fixtures.py`) already exists and is committed. Read the
plan document's Task 9 section yourself in full before starting — this is
a summary, not a substitute. Route all five strategies through the one
shared `EventDrivenEngine`/`AdmissionExecutionGateway`/risk/simulated-
execution/accounting/metrics/artifact path with no risk bypass; prove
exact deterministic byte-identical artifacts and run IDs across fresh
output directories; fix any real integration defects found in their owning
production paths, not in the tests. The plan requires Codex High
exact-candidate review of Task 9's own candidate before its commit — do
not set `status: audit_ready` for that intermediate checkpoint (reserved
for Task 10 only); land the code/tests, push, note the outstanding review
in `open_findings`/notes, and continue toward Task 10 preparation only
after that review feedback is supplied.

**Note for Tasks 9 and 10 downstream:** both have their own mandatory
external Codex High review gates in the plan (Task 9: "Obtain Codex High
exact-candidate review... before" its own commit; Task 10: independent Codex
High approval of the exact final candidate, then a consolidated Cowork/Opus
audit). Per Mark's explicit correction after Task 5D's own Codex rejection
cycle: **do not set `status: audit_ready` for an intermediate Codex
checkpoint** — that review happens externally to this session (as Task 5D's
did: Mark supplied `automation/claude/runtime/task5d-review-rejection.md`
after an external Codex run). Land the code/tests, push, note clearly in
`open_findings`/notes that a plan-required Codex review of that exact
candidate is outstanding, and continue to the next task rather than
stopping. `audit_ready` is reserved exclusively for Task 10's own exact
final candidate, ready for the consolidated Cowork audit — that is the one
genuine stop point in the remaining roadmap.

Before starting: read PROJECT.md §67-73 in full (not summarized) and
re-verify the actual current HEAD and PROJECT.md log tail, since both are
expected to move between sessions. Continue through Tasks 8-10 afterward per
the roadmap in `remaining_roadmap` without stopping for routine approvals.
Never begin Phase 9.

## Standing boundaries (unchanged, restated for a cold start)

No credential, network, broker endpoint, paper trading, or live trading
access. No Phase 9 work. Gate A (validation-to-paper, after Phase 9) and
Gate B (paper-to-live, Phase 13) are not reachable from this task. Live
trading always requires Mark's explicit same-session confirmation.

## Human-required conditions

Stop and request Mark (do not guess) when: a Cowork audit must be submitted
or returned; VPS/Alpaca/credentials/billing/permissions are involved; Gate A,
Gate B, or live-trading authorization is reached; a destructive or
irreversible action outside existing scope is needed; a safety dispute is
unresolved; or a genuinely subjective product choice has no authoritative
source. Otherwise, ordinary architecture/implementation/remediation/
sequencing/quality decisions inside the approved roadmap are Mark's standing
delegation and do not require a stop.

## Quota-reserve rule

Claude Sonnet High is the persistent primary owner. If a session/usage limit
is hit, retry every 20 minutes (`automation/claude/run-phase8-supervisor.ps1`
default `-RetryDelaySeconds 1200`) until refreshed. Stop only on
`audit_ready`, `human_required`, or `complete` (see
`automation/claude/phase8-state.json`). Codex stays in reserve for
capital-sensitive disputes, one combined integration review, and final audit
orchestration only.
