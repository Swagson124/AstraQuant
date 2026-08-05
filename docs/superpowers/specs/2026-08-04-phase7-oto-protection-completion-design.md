# Phase 7 OTO Protection Completion Design

**Date:** 2026-08-04  
**Branch:** `codex/phase-7b-slice-10`  
**Audit basis:** `reports/phase7_cowork_audit.json` against `c12cb90b467fd6bc4ecadf5460f1be06c11110f6`

## 1. Objective

Close the two Important consolidated Phase 7 audit findings without weakening any existing risk, identity, migration, or broker-boundary invariant:

1. Make the OTO T2a/T2b path operable on the fully migrated Phase 7B schema through one canonical ordering.
2. Add the missing production transaction that turns authoritative entry-fill and resolved OTO-child evidence into the durable `position_episodes` → `close_reservations` → `protective_stops` chain consumed by `BrokerPositionStopProvenanceAdapter`.

Phase 8 event-loop wiring, a real Alpaca OTO port, paper trading, and live trading remain out of scope. Tests use injected fake ports and temporary SQLite databases only.

## 2. Confirmed Defects

The migrated schema requires `expected_client_order_id` and its provenance fields to be assigned before an entry reservation can be claimed. `Phase7BEntryReservationStore.admit_entry_reservation()` correctly performs that operation and journals the parent BUY order. Current `AdmissionStore.t2a_presubmit_admission()` instead attempts to insert the same parent order and reclaim the reservation, so the sanctioned ordering fails on the duplicate order primary key. Calling T2a first also fails the migrated claim trigger because T2a never assigns Phase 7B identity provenance.

Separately, production contains no writer for `protective_stops`. The current close-reservation schema also has no legal runtime identity scheme for an Alpaca-generated OTO child, so a Python-only writer cannot safely materialize the chain.

## 3. Chosen Architecture

### 3.1 Canonical pre-broker ordering

The only production ordering on a migrated database is:

1. `Phase7BSignalIntakeStore.record_strategy_signal(...)`
2. `AdmissionStore.t1_decision_and_initial_reservation(...)`
3. `Phase7BEntryReservationStore.admit_entry_reservation(entry_reservation_id)`
4. `OtoSubmitter.submit(...)`, whose T2a stage adopts and verifies the already-journaled parent
5. injected `OtoOrderPort.submit_oto(...)`, outside every SQLite transaction
6. T2b response ingestion

`Phase7BEntryReservationStore` remains the sole migrated-schema authority that derives the parent client-order ID from the durable signal envelope, assigns its provenance fields, inserts the parent order, claims the reservation, and claims the CPA.

T2a gains an adoption branch for a `CLAIMED` reservation with no `oto_expected_children` row. It must reconstruct and compare every parent order, reservation, CPA, identity-provenance, quantity, price, scale, symbol, strategy, order-type, TIF, and lifecycle field before inserting only the expected-child row. It never rewrites or heals the adopted rows. A mismatch raises before any broker-port call and rolls back the expected-child insert.

A migrated `RESERVED` reservation is rejected with a typed ordering error directing the caller through `Phase7BEntryReservationStore`; T2a must not duplicate Phase 7B identity derivation. The explicitly named legacy/pre-migration path remains supported for migration regression tests only.

### 3.2 Additive `phase_7b_v5` migration

Existing Phase 7B migrations v1–v4 and their checksums remain byte-for-byte unchanged. A new independently checksummed and fingerprinted `phase_7b_v5` migration adds the minimum schema authority needed for a broker-generated OTO child:

- Rebuild `close_reservations` without changing existing columns or data, extending its identity CHECK with:
  - `client_order_id_scheme = 'oto_child_v1'`
  - `client_order_id_scheme_version = 1`
  - `identity_source_type = 'oto_expected_child'`
  - `identity_source_id = expected_child_spec_id`
- Replace only the separately checksummed active triggers whose semantics must change:
  - `trg_close_reservation_insert_shape` gains a branch for an unclaimed `RESERVED` `protective_stop` row with no safety authorization, a non-null parent entry and originating CPA, no active integrity hold, and a fully matching `CONVERTED` OTO authority chain.
  - `trg_close_reservation_expected_client_order_id_assignment` gains a branch that assigns an `oto_child_v1` identity only when `oto_children` resolves the named expected-child specification to that exact child order and the reservation's parent/CPA/episode/strategy/symbol agree.
- All pre-existing trigger branches remain semantically identical.
- Fresh installation and v1→v2→v3→v4→v5 upgrade converge on the same schema and preserve existing rows.
- Drift, prerequisite, rollback-at-each-phase, fingerprint, repeated-migration, and corrupted-prior-ledger checks remain fail-closed.

No primary key, foreign key, hold gate, uniqueness constraint, claim-atomicity trigger, or legacy identity scheme is weakened.

### 3.3 Production OTO protection lifecycle writer

Create `src/tradebot/execution/admission/oto_protection_store.py` with:

The public API is `OtoProtectionLifecycleStore(conn: sqlite3.Connection)` with one operation,
`materialize_from_entry_fill(*, parent_client_order_id: str, opening_fill_id: str,
expires_at: datetime) -> OtoProtectionRecord`.

The store owns one `Phase7BUnitOfWork` transaction on a caller-supplied connection and never calls a broker. IDs for the episode, close reservation, and protective stop are deterministic hashes of the durable parent/expected-child identities, implemented in `core.identity`.

Within one transaction it must:

1. Load exactly one claimed entry reservation by `parent_client_order_id` and require its persisted state to be `SUBMITTED`, `PARTIALLY_FILLED`, or `FILLED`.
2. Load the parent order and require exact reservation/order identity, a broker order ID, a broker-derived status of `partially_filled` or `filled`, positive filled quantity, and a finite positive filled-average price exactly representable at `price_scale`.
3. Load `opening_fill_id`; require that it belongs to the parent, is a positive BUY fill for the same symbol, and that all parent fills are canonical and sum exactly to the parent order's filled quantity. These `orders` and `fills` rows must be written through the existing production journal/reconciliation APIs; tests may not manufacture them with direct SQL.
4. Derive the reservation's scaled `filled_quantity`, `remaining_quantity`, and target state solely from that authenticated order/fill evidence. Advance a `SUBMITTED` or `PARTIALLY_FILLED` reservation to the exact derived state and quantities, or verify an already synchronized reservation. A regression, overfill, skipped transition, or conflicting quantity fails before further writes.
5. Reuse an exactly matching OPEN position episode on replay, or insert one deterministic OPEN episode using the authoritative fill timestamp, synchronized reservation fill quantity, and parent order filled-average price. The existing migration trigger must reciprocally link the entry reservation.
6. Load and validate the exact CPA, expected-child, resolved-child, and child-order chain. Require CPA `CONVERTED`; canonical child client/broker identity; SELL stop order; matching symbol, strategy, quantity/price scales, stop price, TIF, and economic quantity; broker-confirmed child status `submitted` or `partially_filled`; and nonnegative fills not exceeding quantity.
7. Require the live child order to cover the entire currently open entry quantity. Its granted quantity equals the entry filled quantity; its filled and remaining quantities are derived exactly from the child order. Any pre-existing exit obligation or incomplete coverage fails closed.
8. Link the CPA's previously-null `position_episode_id` to the exact episode, or verify an existing exact link. A different link is corruption and is never overwritten.
9. Insert the deterministic `RESERVED` protective close reservation under the new OTO schema branch; assign its `oto_child_v1` identity in a separate update; claim it in a separate update using the existing claim-atomicity trigger.
10. Insert one deterministic `ACTIVE`, `oto_stop_attached` `protective_stops` row whose episode, parent, close reservation, stop price, scales, and covered quantity exactly match the proven chain.
11. Read the complete chain back and return a frozen Pydantic `OtoProtectionRecord`.

An exact replay returns the same record with zero durable changes. Any partial row set, identity/economic mismatch, duplicate active protection, terminal child, malformed fill, or conflicting replay raises a typed error and rolls back the whole transaction. The writer never repairs conflicting state silently.

`expires_at` is required UTC operational metadata for the close reservation. On first materialization it must be timezone-aware, canonical, and strictly later than the transaction time. An exact replay compares it byte-for-byte with the persisted value but does not reject merely because wall time has since passed the persisted expiry; expiry is not broker evidence and cannot revoke or alter an already-resting child.

### 3.4 Broker provenance acceptance

No weakening is made to `BrokerPositionStopProvenanceAdapter`. The final integration test supplies its `broker_open_orders` argument from a canonical test snapshot containing the same live child order and proves the adapter resolves `oto_stop_attached` rows produced solely by the production stores above. Removing the child from broker evidence must still fail closed.

## 4. Test Strategy

Strict TDD applies to every behavior change.

### 4.1 Migrated OTO admission

- First reproduce both audited failures on a fully migrated database.
- Prove the canonical signal → T1 → entry admission → T2a → fake port → T2b ordering succeeds and journals the parent exactly once.
- Prove migrated `RESERVED` T2a fails before the fake port.
- Prove adoption rejects every persisted or caller-provided mismatch before the fake port.
- Make migrated schema the default fixture for production-representative admission and OTO tests; retain an explicitly named legacy fixture for genuine pre-migration behavior.

### 4.2 Migration v5

- Fresh install and sequential upgrade equality.
- Existing close-reservation rows preserved byte-for-byte.
- Prior migration checksums unchanged.
- New ledger checksum/fingerprint verified.
- Every injected failure phase rolls back.
- Raw SQL cannot assign `oto_child_v1` without the exact resolved chain.
- Existing ordinary, pending-entry-partial-close, and safety-authorized trigger branches remain green.

### 4.3 Lifecycle writer and provenance

- Full production-writer happy path through journal order/fill recording, reservation synchronization, and adapter resolution, with no direct SQL fixture writes after migrated-schema creation.
- Exact replay is zero-write and returns the same record.
- Missing/wrong fill, mismatched totals, missing broker IDs, noncanonical prices, wrong episode, non-CONVERTED CPA, unresolved child, held/terminal child, wrong stop economics, incomplete coverage, prior exit obligations, duplicate stop, and conflicting partial materialization all fail and roll back.
- Normal Python and `python -O` parity.

### 4.4 Minor findings

- Admission fixtures assert the Phase 7B migration ledger is present.
- `tests/test_phase5_integration.py` and `tests/test_strategy_base.py` snapshot and restore the strategy registry so each file passes independently.
- Remove the five trailing blank lines and add `git diff --check phase-6-complete..HEAD` to the recorded deterministic boundary gate.

## 5. Verification and Completion

Required before requesting another Cowork audit:

- New focused tests in normal Python and `python -O`.
- All affected admission, migration, close-lifecycle, provenance, and architecture tests in both modes.
- Full repository suite in both modes.
- Repository-wide Ruff and Black.
- Working-tree and `phase-6-complete..HEAD` range `git diff --check`.
- Consolidated Semgrep with metrics disabled and the previously approved rule families.
- Independent capital-sensitive exact-candidate review.
- Updated `PROJECT.md` and structured `reports/phase7_completion_boundary.json`.
- Pushed green commits; no Phase 7 completion tag until the remediated Cowork audit approves.

No credential access, broker mutation, paper trading, live trading, Gate A, Gate B, or Phase 8 implementation is authorized by this design.
