# AGENTS.md — Standing instructions for Codex

Project: autonomous multi-strategy trading platform (Python, Alpaca; SPY, QQQ, BTC/USD, GLD, USO).

**Before any work: read `PROJECT.md`** (current phase, architecture decisions, risk policy, roadmap). Full original requirements are in `SPEC.md`. Update PROJECT.md (status, roadmap checkmarks, log) after every milestone.

## Automation packet mode

Interactive sessions follow the onboarding rule above. When the deterministic
supervisor sets `CONTEXT_PACKET_MODE=1`, use only its validated, hash-bound
context packet and exact named sources. Do not reread all of `PROJECT.md` or
`SPEC.md`; read a source only when the packet explicitly names its excerpt.
The packet's allowed/forbidden paths, focused gates, model usage policy, and
structured output schema are authoritative for that call.

## Role boundary

Claude Sonnet High is the primary programmer for the remaining approved roadmap. By default, Claude owns implementation, remediation, test authoring, routine debugging, and documentation synchronization, plus first-pass self-review. Codex owns orchestration, independent capital/safety review, deterministic gates, Git integration, and the Cowork/Gate/human boundaries. Codex must not retain routine implementation merely to conserve Claude usage — Claude usage is provider-quota-only with no project turn, dollar, or call-count ceiling, so there is no usage to conserve. The deterministic supervisor itself runs one slice at a time; the coordinator/workflow dispatches parallel Claude sessions/packets for independent, disjoint tasks where safe (non-overlapping allowed paths, no shared state), and each remains separately hash-bound and reviewed. Operations, monitoring, and report writing happen in Codex Cowork. Don't produce ad-hoc prose reports here — emit structured outputs (JSON logs, `reports/*.json`) that Cowork consumes.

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

Codex High handles routine coordination. Codex Extra High handles independent candidate review and genuinely difficult adjudication. Codex Ultra handles architecture, capital/risk policy, unresolved safety disputes, Gate A, and Gate B. Flag when a fresh task would materially reduce context usage.

Claude Sonnet High is the primary programmer for the remaining approved roadmap. Claude runs provider-quota-only: no local turn, dollar, or call-count limit applies, and provider quota is the sole Claude usage stop. The loop continues until a provider-reported quota stop and resumes at the reset time reported by the provider, or until structured completion. While a provider-reported quota stop remains active, preserve the Claude session and implementation state, recheck availability every 20 minutes, and resume automatically when the provider permits it. Compact hash-bound packets, closed paths, deterministic local gates, independent review, and same-finding safety adjudication remain mandatory. Phase 9 state lives in `automation/claude/phase9-state.json`; its pre-audit terminal state is `ready_for_cowork_audit`.

## Phase discipline

Build strictly in the 13-phase roadmap in PROJECT.md. In interactive work,
obtain Mark's direction before expanding scope. In `CONTEXT_PACKET_MODE=1`,
the supervisor may perform an automatic phase transition only after its
required tests, independent Codex review, required milestone Cowork audits,
project-state update, and roadmap gates pass. Phase 7's consolidated audit is
complete historical policy. Phase 9 stops at `ready_for_cowork_audit` for one
exact-candidate Cowork audit. Never skip Gate A
(validation-to-paper, after Phase 9) or Gate B (paper-to-live, in Phase 13).
Live trading always requires Mark's
explicit confirmation in that session. Do not assume any strategy is
profitable — the backtester's job is to falsify cheaply. SPEC.md's strategy
parameters (σ thresholds, volume multiple, ATR trails) are initial targets:
implement them as YAML config defaults and treat them as hypotheses to
validate, never as truths.
