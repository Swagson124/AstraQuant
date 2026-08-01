# Phase 7B Slice 5 T1 Strategy-Signal Envelope Guard Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:test-driven-development and execute this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make T1 fail closed before any write or replay whenever a strategy-signal trigger lacks the Slice 4 trigger-envelope prerequisite.

**Architecture:** `Phase7BSignalIntakeStore.record_strategy_signal()` remains the sole producer of strategy-signal trigger and envelope evidence. `AdmissionStore.t1_decision_and_initial_reservation()` adds one read-only prerequisite guard at the start of its transaction; it does not reconstruct, backfill, or revalidate Slice 4 payloads. Existing non-strategy T1 creation behavior remains available.

**Tech Stack:** Python 3.11+, SQLite, pytest, Ruff, Black, Pydantic-backed Phase 7B models.

## Global Constraints

- One event-driven path for backtest, paper, and live; no broker or network access in this slice.
- Every order remains behind the RiskManager/admission path; no live or paper actions.
- UTC internally; no new configuration, schema, migration, or runtime wiring.
- Use explicit exceptions, never `assert`, for production safety checks.
- Keep the immutable 73-test Phase 7B preflight artifacts byte-identical.

---

### Task 1: Add the fail-closed T1 prerequisite

**Files:**
- Modify: `src/tradebot/execution/admission/store.py`
- Test: `tests/test_admission_store.py`
- Test: `tests/test_phase7b_signal_intake.py`

**Interfaces:**
- Consumes: the pre-existing `triggers` and `trigger_signal_envelopes` rows created atomically by `Phase7BSignalIntakeStore.record_strategy_signal()`.
- Produces: `StrategySignalEnvelopePrerequisiteError(AdmissionRowMissingError)` and a private T1 guard invoked before the current risk-decision replay lookup.

- [ ] **Step 1: Write failing production-path tests**

  Add tests proving all of the following against real SQLite: T1-first raises the typed error and leaves `triggers`, `risk_decision_evaluation_log`, `risk_decisions`, `entry_reservations`, and `contingent_protective_authorizations` unchanged; a pre-existing bare trigger is rejected without adoption; a deleted envelope is rejected even when a prior `risk_decisions` row would otherwise take the replay shortcut; a trigger-type disagreement is rejected; absence of the Phase 7B evidence table raises the typed error; and the guard remains active in a `python -O` subprocess.

- [ ] **Step 2: Run the new tests and confirm the expected red state**

  Run:

  ```powershell
  .\.venv\Scripts\python.exe -m pytest -q tests/test_admission_store.py tests/test_phase7b_signal_intake.py
  ```

  Expected: only the new guard tests fail because current T1 still creates a bare strategy-signal trigger or returns its existing decision without checking the envelope.

- [ ] **Step 3: Implement the minimal guard**

  In `store.py`, define:

  ```python
  class StrategySignalEnvelopePrerequisiteError(AdmissionRowMissingError):
      """Raised when T1 cannot prove its required strategy-signal envelope."""
  ```

  Add a private helper that queries the existing trigger and `trigger_signal_envelopes` evidence inside T1's already-open transaction. Translate a missing Phase 7B evidence table, missing trigger, missing envelope, or strategy-signal trigger-type disagreement into `StrategySignalEnvelopePrerequisiteError`. Do not catch unrelated SQLite failures. Call the helper before the existing `risk_decisions` replay query and before `INSERT OR IGNORE INTO triggers`. When the requested or already-persisted trigger type is `strategy_signal`, never let T1 create or adopt the trigger. Do not parse or duplicate-check Slice 4 payload/hash/policy contents.

- [ ] **Step 4: Run the focused tests and confirm green**

  Run the same focused command from Step 2. Expected: all collected tests pass.

---

### Task 2: Move legitimate fixtures to envelope-before-T1 ordering

**Files:**
- Modify: `tests/test_admission_store.py`
- Modify: `tests/test_oto_submitter.py`
- Modify: `tests/test_phase7b_entry_reservation_admission.py`
- Modify: `tests/test_phase7b_signal_intake.py`
- Modify only if its contract wording is now stale: `src/tradebot/execution/admission/phase7b_signal_intake_store.py`

**Interfaces:**
- Consumes: the Task 1 guard and existing Phase 7B migration/signal-intake helpers.
- Produces: tests whose ordinary strategy-signal setup records or seeds a valid envelope before T1, while Phase 7A-only T1 mechanics use a schema-valid non-strategy trigger type.

- [ ] **Step 1: Adapt test setup without weakening production assertions**

  For generic Phase 7A `AdmissionStore` and fake-OTO tests that do not exercise signal intake, change the helper trigger type to a valid non-strategy value such as `startup_protection_sweep`. For Phase 7B entry-admission tests, seed the trigger/envelope before `_create_reserved()`; tests that intentionally exercise missing or corrupt evidence must first create a valid state and then delete/corrupt only the target evidence. Remove every ordinary envelope-after-T1 fixture ordering.

- [ ] **Step 2: Preserve the real integration path**

  Keep and strengthen the real sequence:

  ```text
  record_strategy_signal -> t1_decision_and_initial_reservation -> admit_entry_reservation
  ```

  Assert exactly one trigger, one envelope, one policy snapshot, one decision, and one reservation after success and after an exact T1 replay.

- [ ] **Step 3: Run all affected focused suites**

  ```powershell
  .\.venv\Scripts\python.exe -m pytest -q tests/test_admission_store.py tests/test_oto_submitter.py tests/test_phase7b_entry_reservation_admission.py tests/test_phase7b_signal_intake.py
  ```

  Expected: all collected tests pass with no new skip or xfail.

---

### Task 3: Record and verify the milestone

**Files:**
- Modify: `PROJECT.md`

**Interfaces:**
- Consumes: Tasks 1-2 and their exact test evidence.
- Produces: an auditable Slice 5 implementation entry that keeps Phase 7B open pending independent review and Cowork audit.

- [ ] **Step 1: Update the project record**

  Record the slice boundary, typed failure contract, exact tests/gates, and explicit exclusions. Do not mark Phase 7B or Phase 7 complete.

- [ ] **Step 2: Run deterministic gates**

  ```powershell
  .\.venv\Scripts\python.exe -m pytest -q tests/test_admission_store.py tests/test_oto_submitter.py tests/test_phase7b_entry_reservation_admission.py tests/test_phase7b_signal_intake.py
  .\.venv\Scripts\python.exe -m pytest -q tests/preflight/phase7b
  .\.venv\Scripts\python.exe -m pytest -q
  .\.venv\Scripts\python.exe -m ruff check .
  .\.venv\Scripts\python.exe -m black --check .
  git diff --check
  ```

  Expected: all commands exit 0; the immutable Phase 7B preflight remains 73/73; no new skip/xfail; no credential or broker operation occurs.

- [ ] **Step 3: Stop at the required independent boundaries**

  Bind the exact candidate digest to a fresh Codex Ultra review. After remediation, green gates, approval, exact commit, and push, generate the Cowork audit bundle. Phase 7 requires Cowork Opus Max approval before Slice 5 is complete.

## Explicit exclusions

- No schema or trigger amendment.
- No `RiskConfig` or repository-wide `Bar` validation change.
- No evaluator-version authority or `SignalAction` entry/exit interpretation.
- No RiskContextService, exposure ledger, reservation release, holds, safety authorization, quarantine, repair, position-episode opening, OTO production change, broker submission, fills, cancellations, protective-stop workflow, runtime wiring, paper trading, or live trading.

