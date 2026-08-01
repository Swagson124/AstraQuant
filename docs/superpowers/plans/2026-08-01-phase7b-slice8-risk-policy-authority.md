# Phase 7B Slice 8 Risk-Policy Authority and Semantic Validation Plan

> **Execution:** implement test-first in an isolated worktree through the deterministic supervisor. Claude Sonnet High is the bounded writer; exact-candidate review uses Codex Ultra; Cowork Opus Max remains mandatory before approval.

**Goal:** Close the remaining policy-authority prerequisite before a real `RiskContextService`: reject unsupported evaluator versions and reject risk configurations that violate the project’s hard policy bounds.

**Architecture:** `risk.policy_authority` owns the one currently supported evaluator version and a pure fail-closed validator. `RiskPolicySnapshotInput` invokes that authority at construction, and the signal-intake store repeats evaluator plus canonical `RiskConfig` validation at its pure pre-persistence boundary because Pydantic intentionally permits unvalidated `model_copy(update=...)` and `model_construct()` objects. `RiskConfig` remains the canonical policy DTO and gains only semantics stated directly by PROJECT.md §6: hard philosophy controls remain enabled and percentage ceilings are finite within `[0, 100]`. Zero is fail-closed. Distinct caps retain independent meanings and are not artificially ordered. This slice does not evaluate a trade or construct a placeholder service.

**Tech stack:** Python 3.11+, Pydantic immutable models, pytest, Ruff, Black, Semgrep.

## Scope and invariants

- `SUPPORTED_RISK_EVALUATOR_VERSION` is exactly `1`; unsupported integers, booleans, strings, and non-integers fail before persistence.
- `require_supported_evaluator_version()` is pure and raises a dedicated typed exception; it remains active under `python -O`.
- Ordinary `RiskPolicySnapshotInput` construction accepts only an authorized evaluator version and remains immutable/extra-forbid; the store independently revalidates unsafe copied/constructed objects before I/O.
- Every percentage policy field is finite, nonnegative, and no greater than 100; zero remains a valid fail-closed ceiling.
- `hard_stop_required`, `never_increase_risk_after_loss`, `never_scale_up_after_wins`, `risk_on_correlation_rule`, and `kill_switch_enabled` must remain exactly true.
- Per-trade, per-position, gross, SPY/QQQ combined-risk, daily-loss, and drawdown caps remain independent because they use different scopes or reference bases.
- Existing committed YAML remains valid and canonical policy hashes remain stable for valid version-1 inputs.
- No SQLite schema, evaluator math, sizing, exposure ledger, broker/runtime, paper, or live behavior changes.

## Task 1: Lock the evaluator-version authority

**Files:**

- Create: `src/tradebot/risk/policy_authority.py`
- Create: `tests/test_risk_policy_authority.py`

**Red tests first:** prove exact acceptance of built-in integer `1`; rejection of `0`, negative values, `2`, large integers, booleans, strings, floats, and deceptive integer subclasses; the typed exception payload; module purity; and optimized-mode enforcement.

**Implementation:** define `SUPPORTED_RISK_EVALUATOR_VERSION = 1`, `UnsupportedRiskEvaluatorVersionError`, and `require_supported_evaluator_version(value: object) -> int`. Use explicit type/value checks, not coercion or `assert`.

## Task 2: Make policy snapshots invoke that authority

**Files:**

- Modify: `src/tradebot/execution/admission/phase7b_signal_intake_models.py`
- Modify: `src/tradebot/execution/admission/phase7b_signal_intake_store.py`
- Modify: `tests/test_phase7b_signal_intake.py`

**Red tests first:** unsupported evaluator versions fail at DTO construction before a store call; unsafe copied/constructed snapshots with an unsupported version or invalid RiskConfig fail before database access with zero writes; exact version 1 remains accepted, hashed, persisted, and replayed; valid policy-content changes still produce distinct hashes without using an unauthorized version; snapshot DTOs reject unknown fields.

**Implementation:** add an explicit Pydantic validator that delegates to `require_supported_evaluator_version`, then repeat evaluator and canonical RiskConfig validation inside `_validate_and_derive()` before the unit of work opens. Replace tests that used evaluator version changes as generic content changes with real policy-field changes, preserving their original conflict/idempotency intent.

## Task 3: Enforce semantic RiskConfig bounds

**Files:**

- Modify: `src/tradebot/core/config.py`
- Modify: `tests/test_config.py`

**Red tests first:** cover negative, over-100, NaN, ±infinity, booleans, and strings for each percentage field; every hard-control flag set false or supplied through coercible non-booleans; exact zero/100 valid boundaries; independence of differently scoped caps; committed YAML load; immutability and unknown-field rejection; optimized-mode validation.

**Implementation:** use strict Pydantic field constraints and one model-level hard-control validator. Do not invent numeric defaults, order distinct caps, or change committed YAML.

## Task 4: Prove the boundary and canonical stability

**Files:**

- Modify: `tests/test_architecture_boundaries.py`
- Modify: `tests/test_phase7b_signal_intake.py`

Prove `risk.policy_authority` imports neither execution nor brokers and performs no SQLite, filesystem, environment, network, or clock I/O. Assert the canonical JSON/policy hash for the unchanged committed policy remains stable and excludes subclass extras exactly as Slice 4 requires.

## Task 5: Reconcile governing documentation

**Files:**

- Modify: `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`
- Modify: `PROJECT.md`

Record Slice 7 approval and Slice 8’s evaluator/config authority boundary. Keep `RiskContextService`, ExposureLedger, sizing, correlation-set resolution, daily/drawdown runtime state, kill-switch I/O, 7C, and 7D open.

## Explicit exclusions

- Constructing or wiring `RiskContextService`.
- Position sizing, ATR/stop-distance math, mark-price acquisition, ExposureLedger, reservation commitments, or decision persistence.
- Defining the unresolved risk-on instrument set.
- Daily-loss/drawdown state tracking, flattening, restart authorization, or kill-switch file/command handling.
- Entry-reservation schema/release amendments, close reservations, protective stops, order execution, brokers, external calls, paper trading, or live trading.
- Changing the immutable Phase 7B preflight artifacts.

## Deterministic verification and approval

Run in order:

1. `pytest -q tests/test_risk_policy_authority.py tests/test_config.py tests/test_phase7b_signal_intake.py tests/test_architecture_boundaries.py`
2. `pytest -q tests/preflight/phase7b`
3. `pytest -q`
4. `ruff check .`
5. `black --check .`
6. `git diff --check`
7. Scoped Semgrep (`p/security-audit`, `p/secrets`, `p/default`) over changed Python source/tests.

Bind the exact candidate digest to a fresh Codex Ultra review. Remediate mechanically inside this scope when possible; escalate only a genuine unresolved safety dispute. Commit and fast-forward push only after all gates and Codex approval. Generate the structured Cowork bundle and stop only at `COWORK_REQUIRED`; use Cowork Opus Max. Slice 8 is approved only when Cowork returns a schema-valid unconditional approval for the exact candidate.
