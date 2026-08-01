# Phase 7B Slice 7 Account-Exclusivity Evidence and New-Entry Gate Plan

> **Execution:** implement test-first in an isolated worktree through the deterministic supervisor. Claude Sonnet High is the bounded writer; exact-candidate review uses Codex Ultra; Cowork Opus Max remains mandatory before approval.

**Goal:** Build the smallest dependency-correct prerequisite to `RiskContextService`: capture account-exclusivity evidence from the same coherent broker/journal snapshot and provide a pure, typed, fail-closed risk gate that blocks new entries when broker orders or positions cannot be explained locally.

**Architecture:** `PortfolioAdapter` remains the sole broker/journal I/O owner. It reads the journal once, derives both merged nonterminal orders and immutable exclusivity evidence from that one read, and returns the evidence on `PortfolioSnapshot`. The new `risk.account_exclusivity` module consumes only that immutable DTO; it never imports execution, opens SQLite, or calls a broker. It evaluates the union of broker and locally reconstructed symbols, treats absence as zero, and uses the one public position epsilon rather than raw float equality. `require_entry_safe()` is the mandatory new-entry boundary; this slice does not route exits or wire runtime trading.

**Tech stack:** Python 3.11+, Pydantic immutable models, existing `BrokerInterface`, `OrderJournal`, `PortfolioAdapter`, pytest, Ruff, Black, Semgrep.

## Scope and invariants

- A coherent snapshot with no foreign broker-open order and exact-within-epsilon broker/local positions is entry-safe.
- An incoherent snapshot is never entry-safe.
- Every broker-open order ID must be explainable by the same journal read used to build evidence; journal-only orders are not mislabeled as broker-open.
- Position comparison uses the union of broker and local symbols. A missing side is zero, never a `KeyError` or skipped comparison.
- Broker-only, local-only, and beyond-epsilon quantity differences are blocking findings.
- Duplicate broker symbols or non-finite broker/local quantities fail closed.
- Findings and evidence use deterministic ordering and immutable typed records.
- `require_entry_safe()` raises a dedicated typed exception carrying the complete evaluation result; no `assert` implements a safety guard.
- `PortfolioAdapter` performs exactly one `journal.list_orders()` call per snapshot and uses it for both merge and reconstruction.
- No broker mutation, order submission/cancellation, SQLite schema change, paper order, or live order occurs.

## Task 1: Establish one public position-comparison tolerance

**Files:**

- Modify: `src/tradebot/core/position_reconstruction.py`
- Modify: `src/tradebot/execution/reconciliation.py`
- Modify: `tests/test_position_reconstruction.py`

**Red tests first:** prove `POSITION_QUANTITY_EPSILON == 1e-8`, quantities at or below the tolerance net to flat, and a quantity beyond it remains present.

**Implementation:** rename the private core constant to public `POSITION_QUANTITY_EPSILON`; make both `compute_local_positions()` and `Reconciler` import that one value. Preserve all reconciliation behavior and eliminate the duplicate execution-layer constant.

## Task 2: Add immutable account-exclusivity evidence to the snapshot

**Files:**

- Modify: `src/tradebot/core/portfolio_snapshot.py`
- Modify: `src/tradebot/execution/portfolio_adapter.py`
- Modify: `tests/test_portfolio_adapter.py`

**Red tests first:** cover exact sorted broker-open IDs; the journal-known subset; sorted signed local reconstructed positions; terminal fills affecting local evidence but never merged open orders; journal-only `PENDING_SUBMIT` remaining merged without being labeled broker-open; fractional and short quantities; DTO immutability; invalid duplicate/empty/non-finite evidence; and a counting journal proving one list read.

**Implementation:** add frozen `LocalPositionQuantity` and `AccountExclusivityEvidence` DTOs and a required evidence field on `PortfolioSnapshot`. Evidence holds the broker-open client-order IDs, the subset present in the journal, and locally reconstructed signed quantities. Validate uniqueness, nonempty identifiers/symbols, finite quantities, deterministic ordering, and known-local IDs as a subset of broker-open IDs. In `PortfolioAdapter`, read the journal once after broker coherence sampling, then reuse that exact collection for nonterminal merging, the broker-open/journal intersection, and `compute_local_positions()`.

## Task 3: Build the pure fail-closed new-entry validator

**Files:**

- Create: `src/tradebot/risk/account_exclusivity.py`
- Create: `tests/test_account_exclusivity.py`

**Red tests first:**

1. Clean coherent evidence passes.
2. Incoherent snapshot blocks.
3. A broker-open order absent from the journal-known subset blocks as a foreign order.
4. Broker-only and local-only symbols each block, using union semantics.
5. Quantity difference greater than `POSITION_QUANTITY_EPSILON` blocks; equality within it passes.
6. Duplicate/non-finite broker `Position` evidence fails closed even when constructed unsafely for defense-in-depth testing.
7. Multiple findings accumulate in stable kind/symbol/order order.
8. Result/finding DTOs are immutable and exact-field typed.
9. `require_entry_safe()` raises a dedicated exception containing the same complete result.
10. An optimized `python -O` subprocess remains fail closed.

**Implementation:** define a narrow finding-kind enum, immutable finding/result DTOs, `evaluate_account_exclusivity(snapshot)`, and `require_entry_safe(snapshot)`. Evaluation is pure and deterministic. Do not add a permissive boolean shortcut, perform I/O, or infer exit policy.

## Task 4: Prove the real local integration and architecture boundary

**Files:**

- Modify: `tests/test_account_exclusivity.py`
- Gate unchanged: `tests/test_architecture_boundaries.py`

Use a fake `BrokerInterface` plus a real local `OrderJournal` and real `PortfolioAdapter`, then run the real validator. Cover one clean case and each blocking category. Broker mutation methods must raise if called. Assert `risk/account_exclusivity.py` imports core DTOs only and contains no broker, execution, SQLite, file, environment, or network access.

## Task 5: Reconcile governing documentation

**Files:**

- Modify: `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`
- Modify: `PROJECT.md`

Record the approved Slice 6 state, the Slice 7 evidence/gate boundary, and its place before `RiskContextService`. Keep Phase 7B and Phase 7 incomplete. Preserve the later obligations for evaluator-version authority, broker-grounded exposure retrieval, evidence freshness, sizing, entry release, and fail-closed runtime integration.

## Explicit exclusions

- `RiskContextService` construction or singleton wiring.
- Evaluator-version authorization or policy evaluator implementation.
- ExposureLedger, ATR/stop-distance sizing, notional/gross/open-risk limits, risk-on correlation, daily loss, drawdown, or kill-switch policy.
- Admission database/schema/migration changes, entry-reservation release, order terms, holds/safety/quarantine/repair, episode opening, close reservations, exit/short routing, or OTO/protective-stop execution.
- Broker interface/implementation changes, external calls, runtime wiring, paper trading, or live trading.
- Resolving the open risk-on instrument-set policy question.

## Deterministic verification and approval

Run in order:

1. `pytest -q tests/test_account_exclusivity.py tests/test_portfolio_adapter.py tests/test_position_reconstruction.py tests/test_reconciliation.py tests/test_architecture_boundaries.py`
2. `pytest -q tests/preflight/phase7b`
3. `pytest -q`
4. `ruff check .`
5. `black --check .`
6. `git diff --check`
7. Scoped Semgrep (`p/security-audit`, `p/secrets`, `p/default`) over changed Python source/tests.

Bind the exact candidate digest to a fresh Codex Ultra review. Remediate mechanically inside this scope when possible; escalate only a genuine unresolved safety dispute. Commit and fast-forward push only after all gates and Codex approval. Generate the structured Cowork bundle and stop only at `COWORK_REQUIRED`; use Cowork Opus Max. Slice 7 is approved only when Cowork returns a schema-valid unconditional approval for the exact candidate.
