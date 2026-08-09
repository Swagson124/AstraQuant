# Phase 8 Event-Driven Backtesting Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build deterministic event-driven backtests for all five strategies through the real Phase 7 admission path, with simulated execution, exact accounting, complete metrics, and canonical artifacts.

**Architecture:** One synchronous `EventDrivenEngine` depends on `DataFeed` and `ExecutionHandler`. `AdmissionExecutionGateway` is shared by all modes and is the only path from `Signal` to execution; it composes Phase 7 entry/close admission before delegation. Backtest-specific behavior is confined to merged historical feeds, simulated execution, cost models, and local composition.

**Tech Stack:** Python 3.11+, Pydantic v2, `Decimal`, SQLite, pytest, YAML, Ruff, Black.

## Global constraints and worker split

- Work only in `C:\Projects\TradingBot\.worktrees\phase-8` on `codex/phase-8`, based at `63aa8fb4306707ed40b818dcb527f9ef7a275294`.
- Never access Alpaca, credentials, `.env`, paper trading, or live trading.
- Strategies emit signals only. Every entry and exit traverses the real Phase 7 admission pipeline.
- Only `DataFeed` and `ExecutionHandler` implementations differ by mode. Preserve UTC and session-anchored GLD/USO bars.
- Use strict TDD, focused gates per task, meaningful green commits, and push each commit.
- Any `risk/` change requires same-commit unit tests. Walk-forward, optimization, tuning, and Gate A are Phase 9.
- Claude Sonnet High implements Tasks 1-9 in narrow uncapped packets (roughly 70% of total effort). Codex Medium owns architecture, packet construction, Git safety, and verification. Codex High reviews capital-sensitive boundaries after Tasks 4 and 9. Cowork/Opus audits the consolidated exact candidate once.

---

### Task 1: Configuration, immutable records, and merged feed

**Files:** Create `config/backtest.yaml`, `src/tradebot/backtest/config.py`, `src/tradebot/backtest/models.py`, `src/tradebot/backtest/feed.py`, and `tests/backtest/test_config.py`, `test_models.py`, `test_feed.py`.

**Produces:** `BacktestConfig`, `CostConfig`, `AdmittedOrderInstruction`, `ExecutionResult`, `EquityPoint`, `RoundTripTrade`, `BacktestResult`; `MergedDataFeed(feeds: tuple[DataFeed, ...])` with `next_bar() -> Bar | None`.

- [x] Write failing tests for strict YAML loading, positive cash, bounded nonnegative costs, frozen/extra-forbid models, UTC/finite Decimal fields, stable merge ordering, backward-child rejection, and idempotent exhaustion.
- [x] Run `pytest tests/backtest/test_config.py tests/backtest/test_models.py tests/backtest/test_feed.py -q` and confirm import/behavior failure.
- [x] Implement minimal typed records and one-buffer-per-child merge. Defaults are USD 100000 cash, 1 bp half-spread, 2 bp slippage, zero commission, annualization factor 252.
- [x] Run focused pytest plus scoped Ruff/Black; commit `feat(backtest): add configuration and merged feed`; push.

### Task 2: Transaction-cost models

**Files:** Create `src/tradebot/backtest/costs.py` and `tests/backtest/test_costs.py`.

**Produces:** `ExecutionCostModel`, `BasisPointSpread`, `BasisPointSlippage`, `CommissionSchedule`, `CompositeCostModel.execution_price(side, reference_price)` and `.commission(quantity, execution_price)`.

- [x] Write failing tests for adverse buy/sell prices, zero costs, commission minimum, composition, quantization, hostile Decimal context, and invalid values.
- [x] Implement context-independent bounded Decimal arithmetic.
- [x] Run focused tests normally and with `python -O`, then Ruff/Black; commit `feat(backtest): model pessimistic transaction costs`; push.

### Task 3: Portfolio, cash, fill, and FIFO trade accounting

**Files:** Create `src/tradebot/backtest/portfolio.py` and `tests/backtest/test_portfolio.py`.

**Produces:** `PortfolioLedger.apply_fill(fill, commission)`, `.mark(bar)`, `.account_info(at)`, and `.positions()`.

- [x] Write failing tests for entry debit, exit credit, both-leg costs, FIFO partial/multi-lot exits, realized/unrealized P&L, equity, duplicate fills, oversells, negative cash, and stable ordering.
- [x] Implement an append-only fill-ID set, FIFO lots by strategy/symbol, exact cash, and broker-shaped snapshots. Convert Decimal to float only at existing core-model boundaries.
- [x] Add conservation tests for `equity = starting_cash + realized + unrealized - costs`.
- [x] Run focused normal/optimized tests and formatting; commit `feat(backtest): add exact portfolio accounting`; push.

### Task 4: Simulated execution handler

**Files:** Create `src/tradebot/execution/handler.py`, `src/tradebot/backtest/execution.py`, `tests/backtest/test_execution.py`; modify `tests/test_architecture_boundaries.py`.

**Produces:** `ExecutionHandler` protocol (`on_bar`, `submit`, `cancel`, and risk evidence methods) and `SimulatedExecutionHandler` implementing it plus Phase 7 broker-evidence/OTO ports.

- [x] Write failing architecture tests: no mode flag, no simulator broker SDK import, no `backtest` import from risk/admission.
- [x] Write failing tests for next-bar market fills, conservative limits, gap/ordinary stops, stable fill IDs, cancel, retry, partial accumulation, unsupported orders, and coherent account/position/open-order evidence.
- [x] Implement pending orders keyed by deterministic client ID, bar-clock advancement, cost-adjusted fills, and exactly-once portfolio application.
- [x] Add OTO tests proving Phase 7 parent/child identities, held-child activation only after parent fill, and coherent terminal transitions.
- [x] Run focused normal/optimized gates and formatting. Obtain Codex High review and remediate capital-sensitive findings with RED/GREEN tests. Final exact candidate `25ecaa9` approved with 0 Critical/Important/Minor; 391 normal and 243 optimized tests pass.
- [x] Commit the green simulated-execution implementation and review remediations; push exact approved candidate `25ecaa9`.

### Task 5: Shared Phase 7 admission/execution gateway

**Files:** Create `src/tradebot/execution/admission_gateway.py`, `tests/test_admission_gateway.py`. Modify Phase 7 service/store files only if a tested exposed-contract defect requires it.

**Produces:** `AdmissionExecutionGateway.route(signal: Signal, source_bar: Bar, now: datetime) -> ExecutionResult`.

- [ ] Write failing real-SQLite entry tests using real `RiskContextService` and simulator evidence: rejection causes zero submit calls; admission creates one Phase 7 OTO submission; replay cannot duplicate a position.
- [ ] Write failing exit tests that establish a real admitted/filled episode, then require a Phase 7C strategy-exit reservation and ordinary-close admission before one sell. Flat, mismatched, expired, and over-quantity exits fail closed.
- [ ] Implement the only signal router. Derive deterministic expiries from timeframe/config and use `core.scaled_decimal`; never construct verdict/reservation/evidence directly.
- [ ] Add a trace assertion `signal -> admission -> execution -> fill` and an architecture test preventing strategy access to raw submission.
- [ ] Run gateway plus all affected RiskContext/OTO/close tests normally and optimized; format; commit `feat(execution): route signals through phase 7 admission`; push.

### Task 6: Shared event-driven engine

**Files:** Create `src/tradebot/core/engine.py` and `tests/test_engine.py`.

**Produces:** `EventDrivenEngine(feed, strategies, gateway, execution).run() -> BacktestResult` with no backtest/paper/live branch.

- [ ] Write failing tests with two handler fakes proving identical ordering, `execution.on_bar` before strategy, next-bar fill timing, symbol/timeframe routing, and idempotent exhaustion.
- [ ] Implement the smallest synchronous engine and deterministic trace. Reject duplicate strategy IDs, non-monotonic bars, signal/source mismatch, and incomplete transactions.
- [ ] Add fail-closed crash tests proving no later event runs after admission/accounting error.
- [ ] Run focused normal/optimized gates and formatting; commit `feat(core): add shared event-driven engine`; push.

### Task 7: Complete metrics and comparison

**Files:** Create `src/tradebot/backtest/metrics.py` and `tests/backtest/test_metrics.py`.

**Produces:** `compute_metrics(result, annualization_factor) -> BacktestMetrics`; `compare_strategies(metrics) -> StrategyComparison`.

- [ ] Write failing hand-calculated tests for total/annualized return; drawdown amount, percent, peak, trough, recovery; Sharpe; Sortino; profit factor; rates; average/median outcomes; expectancy; payoff; extremes; streaks; count; exposure; turnover; and breakdowns.
- [ ] Add edge tests for no trades/losses/downside/variance, all losses, open inventory, irregular times, and `None` plus exact reason for undefined ratios.
- [ ] Implement pure functions and stable comparison ordering `(net_profit desc, max_drawdown_pct asc, strategy_id)`.
- [ ] Run focused normal/optimized tests and formatting; commit `feat(backtest): compute complete deterministic metrics`; push.

### Task 8: Canonical artifacts and local CLI

**Files:** Create `src/tradebot/backtest/artifacts.py`, `src/tradebot/backtest/runner.py`, `tests/backtest/test_artifacts.py`, `test_runner.py`; modify `scripts/run_backtest.py`.

**Produces:** `BacktestArtifactWriter.write`, `build_run_id`, and `run_backtest(config_path, data_paths, output_dir)`.

- [ ] Write failing tests for exact artifact set, sorted keys/records, UTC/Decimal encoding, no NaN/Infinity, atomic completion, byte identity across directories, and content-sensitive/path-insensitive run IDs.
- [ ] Implement canonical JSON/JSONL and sibling-temp atomic rename; include schema/version and SHA-256 per file in the manifest.
- [ ] Write failing CLI tests for explicit local inputs, environment refusal, missing inputs, URL refusal, and successful output-path printing.
- [ ] Replace the Phase 8 stub without importing Alpaca or reading `.env`.
- [ ] Run normal/optimized focused gates, formatting, and whitespace; commit `feat(backtest): emit canonical artifacts and local runner`; push.

### Task 9: All-five-strategy end-to-end proof

**Files:** Create `tests/backtest/fixtures.py`, `test_all_strategies_e2e.py`, `test_determinism_e2e.py`; modify `src/tradebot/backtest/__init__.py` only for exports.

- [ ] Generate deterministic bars from real configured periods/thresholds that produce an admitted entry and strategy/protective exit for SPY, QQQ, BTC/USD, GLD, and USO; reuse production aggregation/anchoring.
- [ ] Write the failing E2E test requiring all five real YAML strategies, Phase 7 entry verdict/protective child, Phase 7C exit reservation, reconciled accounting, and net-cost metrics.
- [ ] Write a failing replay test comparing every artifact byte and run ID across fresh directories.
- [ ] Make minimal integration corrections without tuning parameters or weakening risk; fixtures must satisfy policy honestly.
- [ ] Run the Phase 8/engine/gateway/capital-sensitive integration boundary normally and optimized, plus Ruff/Black/whitespace.
- [ ] Obtain Codex High exact-candidate review and remediate all Critical/Important and correctness Minor findings with focused TDD.
- [ ] Commit `test(backtest): prove all strategies end to end`; push.

### Task 10: Exact-candidate verification and closure

**Files:** Modify `PROJECT.md`; create `reports/phase8_verification_summary.json`, `reports/phase8_codex_review.json`, and, after external audit, `reports/phase8_cowork_audit.json`.

- [ ] Run one fresh full normal suite and the independently selected optimized capital-sensitive/full gate. Record command, count, duration, environment, and commit in structured JSON.
- [ ] Run repository Ruff, Black, `git diff --check`, Phase 6 whitespace, immutable Phase 7 migration selectors, and approved static analysis.
- [ ] Obtain independent Codex High approval of the exact candidate and store the schema-valid verdict; remediate actionable findings only with focused TDD.
- [ ] Update `PROJECT.md` with exact commit, counts, artifact hashes, roadmap state, portability-Minor carry-forward, and explicit `Phase 9 has not started`.
- [ ] Commit `docs: bind phase 8 verification candidate`, push, and prove clean zero-divergence origin state.
- [ ] Obtain one consolidated Cowork/Opus audit of that exact candidate. If approved, make the documentation-only closure, tag `phase-8-complete`, push commit/tag, and stop before Phase 9. If rejected, remediate and repeat exact-candidate gates.

## Self-review

Tasks 1-9 cover the shared engine, costs, accounting, full metrics, comparison, deterministic artifacts,
CLI, and all-five-strategy E2E requirements. Tasks 4-6 and 9 enforce the no-bypass Phase 7 boundary.
Walk-forward/optimization remains Phase 9. No task requires credentials, endpoints, or unresolved
product choices.
