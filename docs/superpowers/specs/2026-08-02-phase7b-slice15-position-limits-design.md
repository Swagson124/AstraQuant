# Phase 7B Slice 15 Position Limits Design

## Decision

Implement the two entry limits whose authoritative inputs already exist: per-symbol committed notional and account-wide gross committed notional. The evaluator is pure, consumes a canonical `ExposureLedgerSnapshot`, canonical `RiskConfig`, an exact symbol, and a positive finite `Decimal` candidate notional, and returns all limit findings without short-circuiting.

The other approaches are deferred. A `RiskContextService` would invent Phase 8-style runtime/bootstrap ownership before a consumer exists. ATR/stop-distance evidence cannot be implemented honestly until ownership, replay, and freshness are resolved. Daily loss, drawdown, correlation/open-risk, and kill-switch controls also lack authoritative evidence sources.

## Interface and behavior

`risk.position_limits.evaluate_position_limits(*, snapshot, risk_config, symbol, candidate_notional)` returns an immutable `PositionLimitResult`. It calculates:

- resulting symbol notional = current `SymbolExposure.total_notional` (or exact zero) + candidate notional;
- resulting gross notional = `snapshot.gross_committed_notional` + candidate notional;
- each cap = `snapshot.account_equity * configured_percentage / 100`.

All arithmetic is independent of the ambient `Decimal` context. Equality is admissible; strictly greater values produce deterministic findings. Both breached limits are returned in stable order. A raising helper rejects any non-admissible result.

Before calculation, the evaluator recursively reconstructs the snapshot's nested `SymbolExposure` and `EntryExposureObligation` values and reconstructs `RiskConfig` from declared fields. Unsafe `model_construct`/`model_copy` input, non-USD or non-positive equity, malformed symbol, and non-positive/non-finite/signed-zero/not-exact-`Decimal` candidate notionals fail closed through a typed input error.

## Boundaries

No SQLite, execution, broker, config-file, environment, clock, network, sizing, ATR, correlation, P&L, drawdown, kill-switch, admission persistence, runtime wiring, paper trading, or live trading is introduced. The evaluator decides only these two notional caps; it does not claim that a caller supplied an approved size or invoked it in the production order path.

## Verification

Strict TDD covers admission, equality, each cap independently, both findings, a new symbol, zero-valued fail-closed caps, exact arithmetic under hostile decimal contexts, unsafe nested DTO/config bypasses, malformed candidate inputs, stable ordering, optimized Python, and the pure import surface.
