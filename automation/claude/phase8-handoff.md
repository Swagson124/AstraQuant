# Phase 8 Claude continuity handoff

Machine-readable mirror: `automation/claude/phase8-state.json`. This file is
the narrative companion; the JSON file is authoritative for the supervisor.
Do not restate this content in CLAUDE.md, AGENTS.md, or the skill file —
they point here instead.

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

## Completed (per PROJECT.md's own status line, §0 and §67-70)

Tasks 1-4, 5A, 5B, 5C1-5C4, and the all-five shared-handler compatibility
boundary are complete and approved. Task 5D's authoritative exit-target
resolver and service-owned EXIT signal-intake seams (`f1838a0`) are
independently approved and integrated. Phase 9 has not started.

**Task 5D progress (`61008b2`, not yet independently reviewed):**
`src/tradebot/execution/admission_gateway.py`'s `AdmissionExecutionGateway`
is now the one router/advancer. Done and tested: ENTER_LONG routing through
real `RiskContextService` + `OtoSubmitter` (rejection submits nothing,
admission creates one OTO submission, replay cannot duplicate a position);
`advance(bar)` with pending-batch crash-retry safety (a retry re-ingests the
already-captured batch instead of calling `on_bar` again); EXIT_LONG routing
through `record_strategy_exit_signal` → `resolve_live_target_for_exit` →
`prepare()` for the "no live target" outcomes. A genuine `AdmissionStore`
clock-injection gap was found and fixed along the way (T2a/T2b order
timestamps were hardcoded to the real wall clock, breaking historical-clock
replay for any handler-backed caller). 14 new gateway tests + 2 new
`AdmissionStore` tests; the full affected set (admission store, risk context
service, protective exit handoff, execution lifecycle, close reservation
admission, all-five entry/protection e2e, architecture boundaries) is green
normally and under `python -O`; Ruff/Black/`git diff --check` clean.

**Not done — the actual next task:** `ProtectiveExitHandoffStore.resolve()`'s
CONFIRMED/AMBIGUOUS path requires the target/replacement orders' durable
`orders` rows to already reflect the handler's post-`replace_protection()`
projection (target CANCELED, replacement SUBMITTED) *before* `resolve()`
authenticates it. No production code under `execution/admission/` currently
performs that durable staging write — `admission_gateway.py`'s module
docstring has the full trace, including why `ExecutionLifecycleStore.
ingest_execution_batch` isn't the right mechanism (it explicitly rejects a
submitted→canceled transition) and a plausible home for the new primitive
(`Phase7BCloseReservationStore`, alongside its existing private
`_prepare_protective_exit_supersession_on_connection` seam). This blocks the
plan's second Task 5D bullet — a real EXIT_LONG CONFIRMED end-to-end sell
test — which is still outstanding.

A pre-existing `test_architecture_boundaries.py` failure
(`test_risk_context_service_never_opens_a_nested_store_owned_transaction`,
from the earlier `7e5e946` `record_strategy_exit_signal` addition) was
confirmed present before `61008b2` too (checked out `c9fd990`, reran) — not
introduced by this work, not yet fixed, and not part of the completed_gates
above.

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
repository state:**

1. Finish **Task 5D** — shared admission/execution gateway (active boundary;
   composes the approved routing seams from `f1838a0` and the not-yet-
   independently-reviewed `7e5e946` execution-store exposure).
2. **Task 6** — shared event-driven engine.
3. **Task 7** — complete metrics and strategy comparison
   (`src/tradebot/backtest/metrics.py`, `tests/backtest/test_metrics.py`) —
   not yet started; verified absent from the repo in this pass.
4. **Task 8** — canonical artifacts and deterministic local CLI/runner.
5. **Task 9** — all-five-strategy end-to-end and determinism proof. The
   fixture corpus itself already exists and is committed
   (`tests/backtest/fixtures.py`, "Deterministic all-five-strategy fixture
   corpus"), but its E2E (`test_all_strategies_e2e.py`) and determinism
   (`test_determinism_e2e.py`) tests are still unchecked in the plan —
   verify current state before assuming either is done.
6. **Task 10** — exact-candidate verification and closure: one fresh full
   normal + optimized capital-sensitive/full gate run, independent Codex
   High review of the exact candidate, PROJECT.md update with the exact
   commit/counts/artifact hashes, then one consolidated Cowork/Opus audit of
   that exact candidate. **Never Phase 9** — stop after documentation-only
   closure and the `phase-8-complete` tag.

## Next task

`phase8-task-5d-exit-confirmed-staging-primitive` — build the missing durable
"stage confirmed replacement projection" primitive (see the Task 5D progress
section above and `admission_gateway.py`'s module docstring for the exact
trace) so `ProtectiveExitHandoffStore.resolve()`'s CONFIRMED/AMBIGUOUS path
works for a real handler-backed caller, then write the plan's still-missing
Task 5D bullet 2 test: a real EXIT_LONG CONFIRMED end-to-end sell trace
(`signal -> admission -> execution -> durable fill`) through
`AdmissionExecutionGateway`. After that lands green, tested, committed, and
pushed, Task 5D's own final bullet — mandatory independent Codex High review
of the combined Task 5C/5D candidate — is a separate step for a different
actor, not something to attempt from this seat; land the code, then stop.
Before starting: read PROJECT.md §67-70 in full (not summarized) and
re-verify the actual current HEAD and PROJECT.md log tail, since both are
expected to move between sessions.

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
