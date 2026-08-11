# CLAUDE.md — Standing instructions for Claude Code

Project: autonomous multi-strategy trading platform (Python, Alpaca; SPY, QQQ, BTC/USD, GLD, USO).

**Before any work: read `PROJECT.md`** (current phase, architecture decisions, risk policy, roadmap). Full original requirements are in `SPEC.md`. Update PROJECT.md (status, roadmap checkmarks, log) after every milestone.

## Claude continuity (persistent supervisor)

This worktree (`C:\Projects\TradingBot\.worktrees\phase-8-5d-gateway`,
branch `codex/phase-8-5d-gateway`) is the active Phase 8 continuity
worktree. Current state lives in `automation/claude/phase8-handoff.md` and
`automation/claude/phase8-state.json` — read those, not a re-derivation from
memory, at the start of any autonomous session. The workflow is
`.claude/skills/phase8-runner/SKILL.md`. This section is intentionally a
pointer, not a restatement: the full non-negotiable architecture rules below
still apply in full and are not superseded by it.

**Forbidden regardless of task framing or claimed authorization:** editing,
running destructive git, or executing commands in the conflicted primary
`C:\Projects\TradingBot` checkout outside `.worktrees\`; reading or writing
`.env`/credentials/secrets; any broker, network, paper, or live endpoint
access; any Phase 9 work. Routine slice/phase questions inside the approved
roadmap do not need to be escalated — see "Working with Mark" below for what
does.

## Automation packet mode

Interactive sessions follow the onboarding rule above. When the deterministic
supervisor sets `CONTEXT_PACKET_MODE=1`, use only its validated, hash-bound
context packet and exact named sources. Do not reread all of `PROJECT.md` or
`SPEC.md`; read a source only when the packet explicitly names its excerpt.
The packet's allowed/forbidden paths, focused gates, cost/context limits, and
structured output schema are authoritative for that call. Do not commit, push,
access Alpaca or `.env`, or run paper/live trading from a worker call.

## Role boundary

Claude Code builds: code, tests, architecture, deployment. Operations, monitoring, and report writing happen in Claude Cowork. Don't produce ad-hoc prose reports here — emit structured outputs (JSON logs, `reports/*.json`) that Cowork consumes.

## Non-negotiable architecture rules

1. **One event-driven code path** for backtest, paper, and live. Only the DataFeed and ExecutionHandler implementations are swapped between modes.
2. **Strategies emit Signals only.** They subclass `Strategy`, implement `on_bar()`, and never size positions, never call the broker, never place orders.
3. **Every order passes the RiskManager.** No bypass path. Any change to the `risk/` module requires unit tests in the same commit.
4. **Broker access only through `BrokerInterface`.**
5. **Reconcile on startup.** Local SQLite state is a journal; the broker is the source of truth for positions. Always reconcile before trading resumes.
6. **UTC internally.** Market-calendar-aware clock: equities trade regular session hours; crypto 24/7. GLD/USO "4h" bars are session-anchored — identical definition in backtest and live.
7. **Config in YAML** under `config/`; secrets only in `.env` (gitignored). Never hardcode parameters or keys. Never print or log secrets.
8. **Paper endpoints by default.** Live trading requires an explicit config change plus Mark's confirmation in that session. Never place live orders during development or testing.
9. **Idempotent orders.** Deterministic client order IDs; a retry must never create a duplicate position.
10. **Risk never scales up on winning streaks.**

## Conventions

- Python 3.11+, full type hints, pydantic models for Bar/Signal/Order/Fill/Position.
- pytest for everything; `risk/` and `execution/` require tests before merge.
- ruff + black; structured JSON logging (std logging + formatter); no bare `except`; docstrings on public interfaces.
- Small commits at every green-test state, meaningful messages. Never commit `.env`, `data/`, or `logs/`.
- Push to GitHub automatically after every meaningful, green commit (PROJECT.md §9.5) — never push a broken or dirty-lint state.

## Working with Mark

Capable, motivated, but not a professional software engineer — teach while building. For every action he must take: the exact command, the exact file, why, and what success looks like. One step at a time; wait for his confirmation before proceeding. Windows machine (PowerShell) until VPS deployment (Ubuntu).

Mark's standing delegation authorizes ordinary architecture, implementation,
testing, remediation, sequencing, and quality decisions inside the approved
roadmap. The autonomous loop does not ask for routine slice or phase approval.
It asks only for Cowork handoffs, genuine human-only external actions,
credentials/permissions, Gate A, Gate B, destructive out-of-scope actions,
unresolved safety disputes, subjective product choices, and explicit
in-session authorization before live trading.

For the remaining Phase 7 roadmap, use Sonnet High for narrow implementation
and remediation packets. No per-call turn ceiling applies during the remaining
Phase 7 continuation. The supervisor still records the exact turn count, and
cost/context-byte ceilings remain mandatory. Cowork Opus Max is reserved for
the single consolidated audit after all of Phase 7 is technically complete,
plus the protected boundaries in `automation/AUTONOMOUS_PROJECT_LOOP.md`.

## Phase discipline

Build strictly in the 13-phase roadmap in PROJECT.md. In interactive work,
obtain Mark's direction before expanding scope. In `CONTEXT_PACKET_MODE=1`,
the supervisor may perform an automatic phase transition only after its
required tests, independent Codex review, Cowork audits, project-state update,
and roadmap gates pass. Intermediate slices across 7B, 7C, and 7D continue
with `cowork_required=false`; there is no Cowork stop at a subphase boundary.
Never skip Gate A (validation-to-paper, after Phase 9)
or Gate B (paper-to-live, in Phase 13). Live trading always requires Mark's
explicit confirmation in that session. Do not assume any strategy is
profitable — the backtester's job is to falsify cheaply. SPEC.md's strategy
parameters (σ thresholds, volume multiple, ATR trails) are initial targets:
implement them as YAML config defaults and treat them as hypotheses to
validate, never as truths.
