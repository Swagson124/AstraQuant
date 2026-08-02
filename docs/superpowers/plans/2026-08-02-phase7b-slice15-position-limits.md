# Phase 7B Slice 15 Position Limits Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:test-driven-development. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a pure, fail-closed verdict for per-position and gross committed-notional entry caps using evidence already approved in Slices 10 and 14.

**Architecture:** A new `risk.position_limits` module recursively canonicalizes its DTO inputs, uses the exposure-ledger exact arithmetic primitives, evaluates both configured limits without short-circuiting, and returns immutable deterministic findings. It performs no I/O and does not implement sizing or runtime orchestration.

**Tech Stack:** Python 3.11+, Pydantic v2, `Decimal`, pytest.

## Global constraints

- Strict TDD: observe relevant failures before production implementation.
- `risk/` remains pure and imports neither `execution` nor `brokers`.
- Exact arithmetic must not consult ambient `Decimal` precision, rounding, or traps.
- Equality at a cap is admissible; only strictly greater resulting notional is rejected.
- Reconstruct unsafe Pydantic instances before capital math; never trust `model_validate(existing_instance)` alone.
- Do not access credentials, brokers, paper trading, or live trading.

---

## Task 1: Red tests for the complete pure contract

**Files:**
- Create: `tests/test_position_limits.py`

**Interfaces:**
- Consumes: `ExposureLedgerSnapshot`, `RiskConfig`, `Decimal`.
- Produces test requirements for the Task 2 public interface.

- [ ] Write fixtures using ordinary validated DTO construction and tests for: under both caps; exact equality; per-position only; gross only; both findings in stable order; absent/new symbol; zero cap; non-USD/zero-equity and unsafe nested DTO/config copies; non-`Decimal`, NaN, infinities, negative, zero, and signed-zero candidate notional; empty/whitespace/noncanonical symbol; hostile low-precision/trapping decimal contexts.
- [ ] Import the exact Task 2 names and run `pytest -q tests/test_position_limits.py`; verify failure because `tradebot.risk.position_limits` does not exist.

## Task 2: Minimal pure evaluator

**Files:**
- Create: `src/tradebot/risk/position_limits.py`
- Modify: `tests/test_architecture_boundaries.py`

**Interfaces:**
- Produces `PositionLimitFindingKind`, `PositionLimitFinding`, `PositionLimitResult`, `PositionLimitInputError`, `PositionLimitViolationError`, `evaluate_position_limits(*, snapshot: ExposureLedgerSnapshot, risk_config: RiskConfig, symbol: str, candidate_notional: Decimal) -> PositionLimitResult`, and `require_position_limits(...) -> PositionLimitResult`.

- [ ] Add frozen, extra-forbidding DTOs. Finding kinds are exactly `PER_POSITION_CAP_EXCEEDED` and `GROSS_EXPOSURE_CAP_EXCEEDED`; each finding binds symbol, candidate notional, resulting notional, cap notional, and detail.
- [ ] Canonicalize `RiskConfig` from its declared raw fields. Canonicalize `ExposureLedgerSnapshot` bottom-up by reconstructing every `SymbolExposure` and `EntryExposureObligation`, then the parent from raw declared fields. Translate any malformed evidence/config/candidate input to `PositionLimitInputError` before calculations.
- [ ] Calculate exact sums/products with `core.exposure_ledger._exact_sum` and `_exact_product`; implement percent division by shifting the exact product's Decimal exponent by two rather than using context-sensitive division. For a missing symbol use exact `Decimal(0)`. Emit both breaches, sorted by finding kind, and let equality pass.
- [ ] `require_position_limits` returns the admissible result or raises `PositionLimitViolationError(result)`; no `assert` controls behavior.
- [ ] Add an exact import-allowlist test for `risk.position_limits` under normal and optimized Python: only stdlib/Pydantic plus `tradebot.core.config` and `tradebot.core.exposure_ledger`; forbid SQLite, execution, brokers, filesystem/environment/network calls.
- [ ] Run `pytest -q tests/test_position_limits.py tests/test_architecture_boundaries.py` and the same command under `python -O`; make only the minimum changes needed to pass.

## Task 3: Document the honest boundary

**Files:**
- Modify: `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`
- Modify: `PROJECT.md`

- [ ] Record that Slice 15 decides only per-position and gross committed-notional caps from canonical evidence. Carry forward candidate sizing/ATR, SPY/QQQ open risk, correlation, daily loss, drawdown, kill switch, trusted orchestration, and production invocation.
- [ ] Do not claim Slice 15 completes Phase 7B.

## Task 4: Deterministic gates and checkpoint

- [ ] Run the focused normal and optimized gates, immutable Phase 7B preflight, full suite, Ruff, Black, and `git diff --check` exactly as listed in the manifest.
- [ ] Stop without committing. Return schema-valid structured output with exact commands and results; the coordinator owns exact-candidate review, scan, evidence sealing, commit, and push.

## Explicit exclusions

No `RiskContextService`, singleton/bootstrap, connection/transaction ownership, stop-distance/ATR evidence, risk-per-trade sizing, SPY/QQQ combined open-risk cap, risk-on correlation, daily loss, drawdown, kill switch, admission persistence, schema/migration/preflight change, broker mutation, Phase 7C/7D behavior, paper action, or live action.
