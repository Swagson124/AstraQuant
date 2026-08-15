---
name: phase8-runner
description: Use only when reproducing or auditing the completed historical Phase 8 supervisor workflow.
---

# Phase 8 runner

> **Superseded for current work.** Phase 8 is complete. Phase 9 is governed by `PROJECT.md`
> §§79–80, `automation/claude/phase9-state.json`, and the exact Packet A/B manifest under
> `automation/manifests/`. The workflow below is retained only for historical reproduction.

Read `automation/claude/phase8-handoff.md` and
`automation/claude/phase8-state.json` first — they are the current state.
Do not reread all of PROJECT.md/SPEC.md; read only the PROJECT.md section
the handoff names.

## Workflow

1. Verify current git HEAD/branch against `phase8-state.json`'s
   `last_completed_head`. If they disagree, the state file is stale —
   correct it from real `git log`/`git status`, not from prose.
2. Strict TDD for every change: write the failing test first, run it, capture
   RED, then implement to GREEN. `risk/` and `execution/` changes require
   unit tests in the same commit (CLAUDE.md non-negotiable rule 3).
3. Work only inside this isolated worktree
   (`C:\Projects\TradingBot\.worktrees\phase-8-5d-gateway`). Never edit or
   run destructive git in the conflicted primary
   `C:\Projects\TradingBot` checkout.
4. Focused gates after each coherent packet: the relevant `tests/test_*.py`
   files under both normal Python and `python -O`, plus scoped Ruff/Black/
   `git diff --check`. Run the full repository suite once, at a meaningful
   integration boundary — not after every small edit.
5. Commit at every green state with a meaningful message; push immediately
   after (CLAUDE.md §"Conventions"). Never commit `.env`, `data/`, `logs/`,
   or anything under `automation/claude/runtime/`.
6. Update `automation/claude/phase8-state.json` and
   `automation/claude/phase8-handoff.md` after every milestone — exact
   `last_completed_head`, `completed_gates`, `next_task`. Update
   PROJECT.md's own checkpoint log the same way CLAUDE.md already requires.

## Stop conditions (write `human_required` to phase8-state.json and stop)

- A Cowork audit must be submitted or returned.
- VPS, Alpaca/account, credentials, billing, or permissions are involved.
- Gate A, Gate B, or live-trading authorization is reached.
- A destructive or irreversible action outside existing scope is needed.
- An unresolved safety dispute, or a genuinely subjective product choice with
  no authoritative source.

Routine architecture/implementation/remediation/sequencing/quality decisions
inside the approved roadmap are Mark's standing delegation (CLAUDE.md
"Working with Mark") — they do not require a stop.

## Quota-reserve rule

If a session/usage limit is hit mid-task, do not treat it as a failure or a
human-required condition. The supervisor
(`automation/claude/run-phase8-supervisor.ps1`) retries every 20 minutes
until the same session resumes. From inside a session, this only matters if
you are advising Mark on the running supervisor's behavior — the retry loop
itself is the supervisor's job, not something to reimplement per task.

## Never in this skill

Commit/push is fine; never access Alpaca, `.env`, broker/paper/live
endpoints, or start paper/live trading. Never work Phase 9 content. Never
touch the conflicted primary `C:\Projects\TradingBot` worktree outside
`.worktrees\`.
