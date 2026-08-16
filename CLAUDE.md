# CLAUDE.md — Standing instructions for Claude Code

Project: autonomous multi-strategy trading platform (Python, Alpaca; SPY, QQQ, BTC/USD, GLD, USO).

**Before any work: read `PROJECT.md`** (current phase, architecture decisions, risk policy, roadmap). Full original requirements are in `SPEC.md`. Update PROJECT.md (status, roadmap checkmarks, log) after every milestone.

## Claude continuity (Phase 9 packets)

The active worktree is `C:\Projects\TradingBot\.worktrees\phase-9` on
`codex/phase-9`. Current authority is `PROJECT.md` §§79–80,
`automation/claude/phase9-state.json`, and the exact hash-bound Packet A/B
manifest supplied by the deterministic supervisor. Phase 8 handoffs and its
runner skill are retained as historical evidence, not current instructions.

**Forbidden regardless of task framing or claimed authorization:** editing,
running destructive git, or executing commands in the conflicted primary
`C:\Projects\TradingBot` checkout outside `.worktrees\`; reading or writing
`.env`/credentials/secrets; or any broker, network, paper, or live endpoint
access. Routine Phase 9 work inside an allowed packet does not need escalation;
the packet's closed scope remains mandatory. Routine slice/phase questions inside the approved
roadmap do not need to be escalated — see "Working with Mark" below for what
does.

## Automation packet mode

Interactive sessions follow the onboarding rule above. When the deterministic
supervisor sets `CONTEXT_PACKET_MODE=1`, use only its validated, hash-bound
context packet and exact named sources. Do not reread all of `PROJECT.md` or
`SPEC.md`; read a source only when the packet explicitly names its excerpt.
The packet's allowed/forbidden paths, focused gates, usage policy/context
boundary, and
structured output schema are authoritative for that call. Do not commit, push,
access Alpaca or `.env`, or run paper/live trading from a worker call.

## Role boundary

Claude Sonnet High is the primary programmer for the remaining approved roadmap. By default, Claude owns implementation, remediation, test authoring, routine debugging, and documentation synchronization, plus first-pass self-review. Codex owns orchestration, independent capital/safety review, deterministic gates, Git integration, and the Cowork/Gate/human boundaries. Codex must not retain routine implementation merely to conserve Claude usage — Claude usage is provider-quota-only with no project turn, dollar, or call-count ceiling, so there is no usage to conserve. The deterministic supervisor itself runs one slice at a time; the coordinator/workflow dispatches parallel Claude sessions/packets for independent, disjoint tasks where safe (non-overlapping allowed paths, no shared state), and each remains separately hash-bound and reviewed. Operations, monitoring, and report analysis happen in Codex Cowork. Do not produce ad-hoc prose reports here — emit structured outputs (JSON logs, `reports/*.json`) that Cowork consumes.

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

Claude Sonnet High is the primary programmer for the remaining approved roadmap, not limited to a single packet at a time. Claude runs provider-quota-only: no local turn, dollar, or call-count limit applies, and provider quota is the sole Claude usage stop. The loop continues until a provider-reported quota stop and resumes at the reset time reported by the provider, or until structured completion. While a provider-reported quota stop remains active, preserve the Claude session and implementation state, recheck availability every 20 minutes, and resume automatically when the provider permits it. Repeated identical findings still require independent safety adjudication. Workers never commit or push. Cowork is reserved for the exact completed Phase 9 audit candidate and protected gates.

## Phase discipline

Build strictly in the 13-phase roadmap in PROJECT.md. In interactive work,
obtain Mark's direction before expanding scope. In `CONTEXT_PACKET_MODE=1`,
the supervisor may perform an automatic phase transition only after its
required tests, independent Codex review, required Cowork audits, project-state
update, and roadmap gates pass. Phase 9 stops at `ready_for_cowork_audit` and
does not enable strategies or advance to paper. Never skip Gate A (validation-to-paper, after Phase 9)
or Gate B (paper-to-live, in Phase 13). Live trading always requires Mark's
explicit confirmation in that session. Do not assume any strategy is
profitable — the backtester's job is to falsify cheaply. SPEC.md's strategy
parameters (σ thresholds, volume multiple, ATR trails) are initial targets:
implement them as YAML config defaults and treat them as hypotheses to
validate, never as truths.
