# Phase 8 Event-Driven Backtesting Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build deterministic event-driven backtests for all five strategies through the real Phase 7 admission path, with simulated execution, exact accounting, complete metrics, and canonical artifacts.

**Architecture:** One synchronous `EventDrivenEngine` depends on `DataFeed` and `AdmissionExecutionGateway`. The gateway owns exactly one `ExecutionHandler`, is shared by all modes, and is the only path from `Signal` through Phase 7 admission to execution. It also advances the handler and atomically ingests delayed fills before strategy dispatch. Backtest-specific behavior is confined to merged historical feeds, simulated execution, cost models, and local result composition.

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

**Files:** Create `src/tradebot/execution/admission/phase8_execution_schema.py`, `src/tradebot/execution/admission/execution_lifecycle_models.py`, `src/tradebot/execution/admission/execution_lifecycle_store.py`, `src/tradebot/execution/admission_gateway.py`, and focused tests. Modify `risk_context_service.py`, `oto_protection_store.py`, `phase7b_close_reservation_store.py`, `handler.py`, and the simulator only through same-commit RED/GREEN contracts.

**Produces:** `AdmissionExecutionGateway.route(...) -> AdmissionRouteReceipt`, `.advance(bar) -> ExecutionAdvanceReceipt`, persisted executable entry terms, atomic delayed-fill ingestion, and a durable protective-stop/strategy-exit replacement state machine.

#### Task 5A: Historical clock and exact executable entry evidence

- [x] Write failing normal/optimized tests proving injected event time drives broker-evidence timestamps and every first-materialization expiry/created/updated comparison, while existing callers retain system-clock defaults.
- [ ] Write failing real-SQLite tests proving the exact risk-approved scaled limit and protective stop survive commit/replay and cannot be reconstructed from rounded risk totals or caller input. Bind `trigger_key`, verdict ID/hash, entry-reservation ID, admitted quantity, limit, stop, and scales under an immutable content hash in the RiskContext transaction; missing legacy terms fail closed.
- [x] Add the smallest additive, checksum/fingerprint-bound Phase 8 schema successor version. It may atomically replace the owned transition trigger, but never rewrites a sealed Phase 7 migration body/checksum; explicitly sanction the new ownership successor.
- [ ] Expose an immutable persisted entry-submission specification and prove malformed, mismatched, drifted, and replay-conflicting evidence fails closed with zero mutation.
- [ ] Run migration, RiskContext, entry-reservation, OTO, historical-clock, normal/optimized, Ruff/Black/diff gates; commit and push.

#### Task 5B: Atomic execution lifecycle ingestion

- [ ] Write failing tests for one-transaction order/fill journaling, exact cumulative quantity/average, entry/close reservation progression, OTO episode/protection materialization, protective/strategy exit accounting, and episode closure.
- [ ] Require batch-level atomicity, conflicting-duplicate rejection, zero-DML exact replay, parent-plus-child same-bar ordering, malformed evidence rejection, and immutable pending-batch retry after failure.
- [ ] Implement `ExecutionLifecycleStore.ingest_execution_batch(*, fills: tuple[Fill, ...], orders: tuple[Order, ...], event_at: datetime, protection_expires_at: datetime) -> ExecutionLifecycleReceipt` over core evidence only; no backtest import or mode branch in admission/risk code.
- [ ] Run focused lifecycle plus every affected immutable Phase 7 store/migration selector normally and optimized; format; commit and push.

#### Task 5C: Protective-stop to strategy-exit handoff

- [ ] Add `ExecutionHandler.get_order(...)` and `replace_protection(*, target_client_order_id: str, replacement: AdmittedOrderInstruction) -> ReplacementResult`. The frozen result carries outcome `CONFIRMED`, `REJECTED_NO_CHANGE`, `FILLED_INSTEAD`, or `AMBIGUOUS`, plus target-order, optional replacement-order, and reconciliation evidence.
- [ ] Write crash-boundary/state-machine tests for exact transitions `PREPARED -> CONFIRMED | ABORTED | FILLED_INSTEAD | AMBIGUOUS`; only reconciliation may resolve `AMBIGUOUS`. `PREPARED` already contains the real Phase 7C admission and local-only pending-submit order while old protection remains broker-live; `CONFIRMED` advances that admitted order to submitted, never admits after replacement.
- [ ] Prove the old stop/new exit consume closable quantity exactly once only for a handoff with identical episode, strategy, symbol, quantity, scales, exact superseded reservation, broker-live target, and local-only replacement. Arbitrary exclusion is forbidden.
- [ ] Prove a raw cancel-then-submit path does not exist. Paper/live composition must fail closed until its handler proves equivalent replacement semantics.
- [ ] Implement trigger-enforced handoff/close/protective transitions and the real Phase 7C ordinary-close admission. Flat, mismatched, expired, over-quantity, and stale-evidence exits fail closed.
- [ ] Run handoff, close-admission, provenance, schema, simulator, normal/optimized, Ruff/Black/diff gates; commit and push.

#### Task 5D: Shared gateway integration

- [ ] Write real-SQLite entry tests using real `RiskContextService` and simulator evidence: rejection submits nothing; admission creates one Phase 7 OTO submission; replay cannot duplicate a position.
- [ ] Write end-to-end exit tests from a real admitted/filled/protected episode through Phase 7C replacement admission and one sell; trace `signal -> admission -> execution -> durable fill`.
- [ ] Implement the only router/advancer. A pending `advance()` retry must re-ingest its captured batch before calling the handler again. Derive expiries from timeframe/config and persisted event evidence; never construct verdict/reservation/evidence directly.
- [ ] Add architecture tests preventing strategy access to raw submission and preventing engine/handler mismatch.
- [ ] Run gateway plus all affected RiskContext/OTO/close/lifecycle tests normally and optimized; format; commit `feat(execution): route signals through phase 7 admission`; push.
- [ ] Obtain mandatory independent Codex High review of the exact combined Task 5C/5D candidate and remediate all Critical/Important and correctness Minor findings with focused TDD before Task 6.

### Task 6: Shared event-driven engine

**Files:** Create `src/tradebot/core/engine.py` and `tests/test_engine.py`.

**Produces:** `EventDrivenEngine(feed, strategies, gateway).run() -> EngineRunSummary` with no backtest/paper/live branch. Backtest composition constructs `BacktestResult` from simulator/ledger outputs after the neutral engine run.

- [ ] Write failing tests with two gateway/handler compositions proving identical ordering, `gateway.advance` plus durable fill acknowledgement before strategy, next-bar fill timing, symbol/timeframe routing, and idempotent exhaustion.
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
