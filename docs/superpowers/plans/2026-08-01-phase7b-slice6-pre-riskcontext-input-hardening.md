# Phase 7B Slice 6 Pre-RiskContext Input and Entry-Semantics Hardening Plan

> **Execution owner:** bounded Claude Sonnet High writer under the deterministic supervisor. Independent review: Codex Ultra. Phase 7 audit: Cowork Opus Max.

**Goal:** Close the remaining trust-boundary defects that must be fixed before a real `RiskContextService` can safely consume strategy signals: immutable/strict risk policy input, finite bar evidence, and an unambiguous rule that the existing entry-admission path accepts only `SignalAction.ENTER_LONG` evidence.

**Architecture:** `SignalAction` in `core.models` is already the authoritative persisted vocabulary. Slice 6 does not invent an exit workflow or short-selling policy. Instead, it narrows the existing entry-only path: a strategy-signal T1 call may create or replay an entry reservation only when its authoritative `trigger_signal_envelopes.action` is exactly `enter_long`, and `Phase7BEntryReservationStore` independently rechecks the same fact before deriving `OrderSide.BUY`, computing identity, replaying, or mutating. Signals without an entry reservation remain recordable. `RiskConfig` and `Bar` are hardened at their domain boundaries, while Slice 4's explicit finite-value sweep remains defense in depth for deliberately corrupted/model-constructed inputs.

**Baseline:** the fully approved Slice 5 finalization commit. The execution manifest must pin its exact full SHA before implementation begins.

**Not in scope:** `RiskContextService`, `ExposureLedger`, evaluator-version authority, risk sizing/math, exit or close-reservation routing, short support, schema/migration changes, entry-reservation release, order type/TIF expansion, holds/safety/quarantine/repair, episode opening, broker access, runtime wiring, Phase 7C, paper trading, or live trading.

---

## Task 1: Harden `RiskConfig` as immutable, schema-exact policy input

**Files:**

- Modify: `src/tradebot/core/config.py`
- Modify: `tests/test_config.py`

**Red tests first:**

1. Assert a real `RiskConfig` instance rejects field mutation with Pydantic's frozen-instance validation error.
2. Assert an otherwise-valid payload with one unknown field is rejected.
3. Retain and run the real `config/risk.yaml` load test to prove compatibility.

**Implementation:** add `model_config = ConfigDict(frozen=True, extra="forbid")` to `RiskConfig`. Do not add new percentage bounds or change YAML values in this slice.

**Focused gate:** `pytest tests/test_config.py -q`.

---

## Task 2: Reject non-finite OHLCV at the `Bar` boundary

**Files:**

- Modify: `src/tradebot/core/models.py`
- Modify: `tests/test_models.py`
- Modify only where required for defense-in-depth proof: `tests/test_phase7b_signal_intake.py`

**Red tests first:**

1. Parameterize every field in `open`, `high`, `low`, `close`, and `volume` over `nan`, positive infinity, and negative infinity; every construction must raise `ValidationError`.
2. Prove ordinary finite bars and the existing high/low/volume invariants are unchanged.
3. If the Slice 4 intake test currently creates a corrupt non-finite `Bar` normally, adapt that test to use Pydantic's explicit unsafe construction API (`model_construct`) so the intake store's own finite sweep remains tested as a second defensive boundary.

**Implementation:** perform an explicit `math.isfinite` check for all five numeric bar fields before relational OHLC and nonnegative-volume checks. Error text must name the field. Do not broaden this task to `Order`, `Fill`, `Position`, `AccountInfo`, or risk-policy range design.

**Focused gate:** `pytest tests/test_models.py tests/test_phase7b_signal_intake.py -q`.

---

## Task 3: Make T1 entry creation and replay action-safe

**Files:**

- Modify: `src/tradebot/execution/admission/store.py`
- Modify: `tests/test_admission_store.py`
- Modify: `tests/test_phase7b_signal_intake.py`

**Red tests first:**

1. For each `EXIT_LONG`, `ENTER_SHORT`, and `EXIT_SHORT` envelope, call strategy-signal T1 with an entry reservation and assert a dedicated typed admission error before any T1 DML attempt.
2. Assert zero `risk_decisions`, `risk_decision_evaluation_log`, `entry_reservations`, and `contingent_protective_authorizations` rows are created on each rejection.
3. Prove the same rejection happens before the existing-decision replay return, including a real SQLite trace/authorizer assertion that no T1 `INSERT`, `UPDATE`, or `DELETE` is attempted.
4. Prove optimized Python (`python -O`) preserves the guard.
5. Prove a non-entry strategy signal with `entry_reservation=None` remains recordable, while `ENTER_LONG` with a reservation retains exact replay behavior.
6. Preserve all non-strategy T1 behavior.

**Implementation:** extend the existing read-only Slice 5 prerequisite query to read the envelope action when the requested or persisted trigger is `strategy_signal`. Only when `entry_reservation is not None`, require the authoritative action to equal `SignalAction.ENTER_LONG.value`; otherwise raise a dedicated typed error. Execute this check before the risk-decision replay query and before every T1 write. Never trust a caller-supplied action, parse payload JSON, or rewrite the envelope.

**Focused gate:** `pytest tests/test_admission_store.py tests/test_phase7b_signal_intake.py -q`.

---

## Task 4: Independently guard entry-reservation admission before BUY identity or replay

**Files:**

- Modify: `src/tradebot/execution/admission/phase7b_entry_reservation_models.py`
- Modify: `src/tradebot/execution/admission/phase7b_entry_reservation_store.py`
- Modify: `tests/test_phase7b_entry_reservation_admission.py`

**Red tests first:**

1. Add a typed `EntryReservationSignalActionMismatchError` (or equivalently precise name under `Phase7BReservationError`).
2. Parameterize `exit_long`, `enter_short`, `exit_short`, and corrupt/unknown persisted action values against a `RESERVED` entry reservation; reject before client-order identity derivation, order insertion, reservation claim, or contingent-authorization transition.
3. Repeat the action mismatch against a `CLAIMED` replay and prove rejection occurs before replay is returned.
4. Use SQLite tracing/row snapshots to prove no mutation on either path.
5. Preserve the real `record_strategy_signal -> T1 -> admit_entry_reservation -> replay` `ENTER_LONG` integration and exact row counts.

**Implementation:** after loading and matching the authoritative envelope but before parsing decision time or calling `generate_client_order_id`, require `envelope_row["action"] == SignalAction.ENTER_LONG.value`. Keep the existing fixed `OrderSide.BUY` only behind that proof. Correct the stale module docstring that claims no production envelope writer exists. Do not implement exit routing or short orders.

**Focused gate:** `pytest tests/test_phase7b_entry_reservation_admission.py tests/test_phase7b_signal_intake.py -q`.

---

## Task 5: Reconcile governing documentation and milestone state

**Files:**

- Modify: `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`
- Modify: `PROJECT.md`

Update the architecture status through approved Slice 5. Replace the obsolete “no envelope producer/no action taxonomy” statements with the actual Slice 4 producer, Slice 5 T1 prerequisite, existing `SignalAction` vocabulary, and Slice 6's narrow `ENTER_LONG` entry-admission rule. Record that evaluator-version authority remains deferred to the real `RiskContextService`, and that entry-reservation release remains a separate schema amendment required only before a release-consuming workflow.

Do not mark Slice 6, Phase 7B, or Phase 7 complete until the exact candidate passes all gates, fresh Codex Ultra review, and Cowork Opus Max audit.

---

## Task 6: Deterministic verification, review, commit, and audit

The Slice 6 manifest must allow only:

- `PROJECT.md`
- `docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md`
- `src/tradebot/core/config.py`
- `src/tradebot/core/models.py`
- `src/tradebot/execution/admission/store.py`
- `src/tradebot/execution/admission/phase7b_entry_reservation_models.py`
- `src/tradebot/execution/admission/phase7b_entry_reservation_store.py`
- `tests/test_config.py`
- `tests/test_models.py`
- `tests/test_admission_store.py`
- `tests/test_phase7b_signal_intake.py`
- `tests/test_phase7b_entry_reservation_admission.py`

Run, in order:

1. Focused Slice 6 tests covering all five touched test modules.
2. Immutable Phase 7B preflight: `pytest tests/preflight/phase7b -q`.
3. Full repository suite: `pytest -q`.
4. `ruff check .`.
5. `black --check .`.
6. `git diff --check`.
7. Scoped Semgrep (`p/security-audit`, `p/secrets`, `p/default`) over changed Python source/tests.

Bind the exact candidate digest to a fresh Codex Ultra review. Remediate mechanically within the same scope when possible; escalate only an unresolved safety/design dispute. Commit and fast-forward push only after every deterministic gate and Codex approval. Generate the structured Cowork bundle and stop at `COWORK_REQUIRED`; use Cowork Opus Max. Slice 6 is complete only after Cowork returns a schema-valid unconditional approval for the exact candidate.
