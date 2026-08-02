# Phase 7B Slice 11 — Persisted Risk-Policy Evidence

## Objective

Add one authoritative, read-only production path that retrieves the exact persisted risk policy bound to a strategy-signal trigger and proves its content, evaluator version, schema version, hash, and UTC recording time before a future `RiskContextService` may consume it.

## Global constraints

- Strict TDD: every behavior change starts with a focused failing test.
- No schema or immutable Phase 7B preflight changes.
- One explicit joined SQLite `SELECT`; zero writes and no transaction/connection ownership.
- Pure policy canonicalization stays in `risk/`; SQLite stays in `execution/`.
- Existing committed version-1 canonical policy JSON and hash remain byte-for-byte stable.
- No current YAML, caller-selected hash, or caller-synthesized policy may substitute for persisted trigger-bound evidence.
- No credentials, broker calls, paper trades, or live trades.
- `cowork_required=false`; Cowork remains deferred to the single consolidated audit after all of Phase 7.
- No per-call turn ceiling applies during the remaining Phase 7 continuation. Claude cost and context-byte ceilings remain mandatory.

## Task 1: Shared pure canonical policy authority

**Files:**

- Modify `src/tradebot/risk/policy_authority.py`
- Modify `tests/test_risk_policy_authority.py`

- [x] Add strict red tests for canonicalization of a real `RiskConfig`, exact version-1 JSON/hash stability, unsupported/coercible evaluator versions, unsafe Pydantic construction, missing/extra fields, and non-finite values.
- [x] Add an immutable extra-forbidding DTO for verified policy content, or an equivalently strict pure return type, binding schema version, evaluator version, canonical JSON, hash, and canonical `RiskConfig`.
- [x] Move canonical policy serialization/hash derivation into this pure authority. Reconstruct `RiskConfig` through ordinary validation, serialize with sorted compact JSON and `allow_nan=False`, and verify any persisted canonical JSON by duplicate-key-aware parsing plus exact canonical-byte equality.
- [x] Keep `risk/` free of SQLite, execution, broker, filesystem, environment, clock, and network I/O.
- [x] Run focused authority tests red then green, optimized-mode tests, Ruff, Black, and `git diff --check`.

## Task 2: Reuse the authority at signal intake

**Files:**

- Modify `src/tradebot/execution/admission/phase7b_signal_intake_store.py`
- Modify `tests/test_phase7b_signal_intake.py`

- [x] Add a red regression proving signal intake and the shared authority produce identical canonical JSON/hash for the committed version-1 policy.
- [x] Replace the store's private policy canonicalization with the shared pure authority without changing trigger/envelope payload identity or persistence ordering.
- [x] Preserve all existing replay/corruption checks and the stable hash `dee111259795b92855b0ca9a92ab571afa5579799e43dc69a20d2b652228ade1`.
- [x] Run focused intake and policy-authority tests.

## Task 3: One-read persisted policy adapter

**Files:**

- Create `src/tradebot/execution/risk_policy_adapter.py`
- Create `tests/test_risk_policy_adapter.py`

- [x] Add red real-SQLite tests for a valid strategy-signal trigger and every fail-closed seam: missing trigger, wrong trigger type, missing envelope, missing policy snapshot, hash disagreement, unsupported or deceptive storage-class schema/evaluator version, malformed JSON, duplicate JSON keys, noncanonical JSON bytes, missing/extra policy fields, non-finite values, invalid/naive/non-UTC `first_recorded_at`, and unsafe DTO bypass attempts.
- [x] Implement `RiskPolicyAdapter` over a caller-owned `sqlite3.Connection`. For exactly one `trigger_key`, execute one explicit-column joined `SELECT` across `triggers`, `trigger_signal_envelopes`, and `risk_policy_snapshots`.
- [x] Require exact SQLite storage-class Python types before validation. Require `strategy_signal`, exact equality between envelope and snapshot policy identities, current policy schema version, code-authorized evaluator version, recomputed canonical JSON/hash equality, and timezone-aware UTC `first_recorded_at`.
- [x] Return only immutable self-verifying evidence. Missing or corrupt evidence raises a typed adapter error; raw SQLite, JSON, Pydantic, datetime, or hash errors never leak.
- [x] Prove exactly one read, no INSERT/UPDATE/DELETE, no connection open/close, no transaction begin/commit/rollback, and no broker/config access.
- [x] Run focused adapter tests, optimized-mode tests, architecture-boundary tests, Ruff, Black, and `git diff --check`.

## Task 4: Documentation, gates, and exact-candidate review

**Files:**

- Modify `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`
- Modify `PROJECT.md`
- Add `automation/manifests/phase-7b-slice-11.json`
- Add structured evidence under `reports/agent-loop/phase-7b-slice-11/`

- [x] Document only implemented persisted-policy guarantees and retain the future trusted composition, sizing, cap, and admission obligations.
- [x] Run focused Slice 11 tests, immutable `tests/preflight/phase7b`, the full suite, Ruff, Black, `git diff --check`, and scoped Semgrep security/default/secrets rules.
- [x] Obtain independent Codex High exact-candidate review. Remediate verified Critical/Important findings with narrow Claude Sonnet High packets and rerun invalidated gates.
- [x] Commit and push each meaningful green checkpoint automatically.

## Explicit exclusions

- No `RiskContextService` construction or singleton/runtime wiring.
- No portfolio or exposure-ledger acquisition/composition.
- No sizing, ATR/stop-distance math, per-position/gross/SPY-QQQ limits, correlation verdict, or admission decision.
- No risk-on instrument-set decision, daily-loss/drawdown/kill-switch/history/exit policy, T0–T3 orchestration, evidence persistence, reservation mutation, broker submission, Phase 7C, or Phase 7D behavior.
