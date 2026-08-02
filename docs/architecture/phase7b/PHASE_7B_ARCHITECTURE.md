# Phase 7B Architecture — v5.28 (governing)

**Status: ARCHITECTURE APPROVED (`APPROVE_PHASE_7B_ARCHITECTURE`).** Slices 1–8 are implemented and independently approved. This document records only the final, approved v5.28 architecture and its subsequently approved clarifications — not the 28 conversational drafts (v5 through v5.28) that preceded it. Slice-by-slice implementation evidence lives in `PROJECT.md` §16. The executable proof of the immutable schema architecture lives in `tests/preflight/phase7b/` and is described in `EXECUTABLE_PREFLIGHT.md` in this same directory.

Phase 7B extends Phase 7A's admission layer with: a risk-evaluation attempt/evidence lifecycle (T0–T3), integrity holds and safety-authorized dispatch, reservation revision/repair verification, and a migration path from Phase 7A's existing schema. All of it is expressed as SQLite schema, `CHECK` constraints, and triggers — enforced by the database itself, not by application code discipline.

## T0–T3 attempt lifecycle

`risk_evaluation_attempts` records one claim per risk-evaluation attempt on a `trigger_key`. Its lifecycle is enforced by seven triggers, all installed and none superseded:

```text
trg_attempt_insert_blocked_by_hold
trg_attempt_insert_shape
trg_attempt_state_transition
trg_acquisition_result_immutable
trg_completion_requires_evidence
trg_attempt_identity_immutable
trg_attempt_terminal_row_immutable
```

**Approved forward-only lifecycle:**

```text
CLAIMED ──────────────► EXTERNAL_EVIDENCE_COMPLETE ──────────────► COMMITTED
   │                            │                                    (terminal)
   │                            └────────────────────────────────► FAILED
   │                                                                 (terminal)
   └────────────────────────────────────────────────────────────► ABANDONED
                                                                      (terminal)
```

- No insert may create a row outside `CLAIMED` shape (`trg_attempt_insert_shape`) — every attempt starts CLAIMED, with no acquisition/finalization/provenance metadata.
- No insert is permitted while an `ACTIVE` integrity hold exists for the trigger (`trg_attempt_insert_blocked_by_hold`).
- `acquisition_result` may be set exactly once, exactly at the `CLAIMED → EXTERNAL_EVIDENCE_COMPLETE` transition (`trg_acquisition_result_immutable`).
- That same transition is rejected unless a matching `risk_evaluation_evidence` row already exists for `(attempt_id, acquisition_result)` (`trg_completion_requires_evidence`) — evidence must exist before the attempt can claim to have it.
- `COMMITTED` and `FAILED` are reachable only from `EXTERNAL_EVIDENCE_COMPLETE`; `ABANDONED` is reachable only from `CLAIMED` (`trg_attempt_state_transition`). **Lifecycle clarification (amendment recorded in `PROJECT.md` §16, Cowork Slice 2 audit, 2026-07-25 — `APPROVE_PHASE_7B_SLICE_2`):** the original v5.28 wording of this bullet, and `trg_attempt_state_transition`'s own `WHEN` clause, both described `EXTERNAL_EVIDENCE_COMPLETE → ABANDONED` as a permitted transition. In practice that transition is schema-unreachable: the attempts-table shape `CHECK` requires an `ABANDONED` row to have `acquisition_result IS NULL`, while `trg_acquisition_result_immutable` forbids ever clearing an already-set `acquisition_result` once the `CLAIMED → EXTERNAL_EVIDENCE_COMPLETE` transition has set it. After `EXTERNAL_EVIDENCE_COMPLETE`, an attempt can therefore only terminate through `COMMITTED` or `FAILED`. This is a documentation correction only — `trg_attempt_state_transition`'s permissive `WHEN` clause is a harmless, redundant artifact and is intentionally left unmodified (see `PROJECT.md` §16 carry-forward items); no Slice 1 schema, trigger, or preflight file was changed.
- Identity and claim-basis fields (`attempt_id`, `trigger_key`, `attempt_number`, `ownership_token`, `claimed_at`) are immutable from insertion (`trg_attempt_identity_immutable`). `lease_expires_at` is deliberately left mutable — no lease-renewal/takeover contract has been approved yet, and none is invented here; this is an open item for a future amendment, not an oversight.
- Once a row reaches `COMMITTED`, `FAILED`, or `ABANDONED`, **every** column is frozen (`trg_attempt_terminal_row_immutable`) — a terminal row can never be reverted, including back to `CLAIMED`.
- Illegal outcome/failure-reason combinations (e.g. `CLAIMED` with a non-null `outcome`, `COMMITTED` without `finalized_at`) remain rejected by the table's own per-state `CHECK` constraint, unchanged since v5.26.

## Close-reservation admission

`close_reservations` accepts new rows through exactly two paths, both enforced by `trg_close_reservation_insert_shape`:

**Ordinary path** (`safety_authorization_id IS NULL`, no active hold for the trigger): permitted `reservation_kind` values are

```text
strategy_exit
pending_entry_partial_close
```

No other kind may be inserted ordinarily — `protective_stop`, `daily_loss_liquidation`, and `drawdown_liquidation` are rejected on this path (proven by `test_ordinary_insertion_of_unsupported_close_kind_rejected`, parametrized over all three).

**Safety-authorized path** (`safety_authorization_id` set, referencing an `AUTHORIZED`, unlinked, unexpired `hold_safety_authorizations` row under an `ACTIVE` hold): permitted only the already-approved purpose mapping —

```text
purpose = protective_stop_restoration  →  reservation_kind = protective_stop
purpose = emergency_exit               →  reservation_kind IN (daily_loss_liquidation, drawdown_liquidation)
```

— with `order_type IN ('stop','stop_limit')`, matching `trigger_key`/`position_episode_id`/`strategy_id`/`symbol`/`quantity_scale`, and `granted_quantity <= max_authorized_quantity`, all required by the same trigger.

The claim-time unsupported-kind blocker (the full relational check inside `trg_close_reservation_claim_gate`) is retained as defense in depth — a row that somehow reached a mismatched kind/purpose combination still cannot be claimed.

**Phase 7C extension contract.** A new ordinary close kind may be enabled only by atomically extending, in the same change: the deterministic identity source, the insertion rule (`trg_close_reservation_insert_shape`), the identity-assignment trigger, claim validation (`trg_close_reservation_claim_gate`), and the corresponding implementation tests. Partial extension is not a supported intermediate state.

## Legacy migration identity

A reservation already `CLAIMED` (or further) under Phase 7A, before Phase 7B's migration runs, cannot be re-attributed to a `trigger_signal_envelope` or a `hold_safety_authorizations` row — neither exists for it. The migration assigns it a third, distinct identity source, exactly:

```text
client_order_id_scheme    = legacy_migration_v1
client_order_id_scheme_version = 1
identity_source_type      = legacy_migration
identity_source_id        = the reservation's own primary key
                             (entry_reservation_id / close_reservation_id — self-referential)
expected_client_order_id  = the preserved pre-migration claimed_client_order_id
```

This is enforced at the `CHECK`-constraint level (not just by migration-code convention) on both `entry_reservations` and `close_reservations`: the `legacy_migration_v1` branch of the identity-shape `CHECK` requires `identity_source_id IS <own primary key>` and `expected_client_order_id IS claimed_client_order_id` literally, so a row claiming this identity that doesn't satisfy both is rejected by the database regardless of how it was written.

**This identity may be created only during migration**, for a row that is already claimed or past-claim (never for a `RESERVED` row — the `CHECK`'s claimed-shape requirement transitively forces `claimed_client_order_id` non-null wherever `legacy_migration` appears), and it can never be produced by any runtime path:

- **Insertion**: `trg_entry_reservation_insert_shape` / `trg_close_reservation_insert_shape` require all five identity columns `NULL` at insert time, unconditionally — a fresh row can never carry this scheme from birth.
- **Assignment**: `trg_entry/close_reservation_expected_client_order_id_assignment` enumerate only the `trigger_signal_envelope` and `safety_authorization` disjuncts. There is no `legacy_migration` disjunct in either trigger — an attempt to assign this scheme through the normal runtime assignment path is rejected, not because of an extra guard, but because the trigger's allowed-transition list simply does not contain it.
- **Post-migration mutation**: once assigned (by the migration rebuild, which bypasses these triggers by construction — the identity columns are populated directly on the already-final row before the new table is swapped in and triggers are created), the assignment trigger's only non-no-op branches all require `OLD.expected_client_order_id IS NULL`. Since a migrated row's value is already non-null, any further attempt to change, clear, or re-point it is rejected.

Regression coverage: `test_new_reservation_cannot_insert_legacy_migration_v1`, `test_new_reservation_cannot_assign_legacy_migration_v1_at_runtime`, `test_migrated_legacy_identity_cannot_be_modified_afterward`, `test_upgrade_path_preserves_transforms_archives_holds_and_targets`.

## Migration and quarantine

- **Fresh installation**: `init_schema()` (real, committed Phase 7A/4 schema) followed by the Phase 7B migration on an empty admission layer — no legacy rows to transform.
- **Phase 7A upgrade**: the same migration function, now operating over real pre-existing `entry_reservations`/`close_reservations` rows. Each legacy row is read, classified, and either preserved as-is (`RESERVED`), migrated into the finalized legacy-identity shape (validly claimed), **tombstoned** (transformed in place to a permanently `RELEASED`, non-dispatchable shape with `release_reason = 'migration_anomaly_quarantined'` — used when the claim can't be trusted but the row's core identity FKs remain valid), or **archived** (moved to `migration_anomaly_archive` and removed from the live table — used only when even the tombstone shape can't repair the row, e.g. a `close_reservations` row whose `position_episode_id` doesn't actually belong to its own `strategy_id`/`symbol`).
- **Atomicity and rollback**: the entire migration (new tables, additive columns, legacy-row rebuild, table swap, trigger creation, ledger write) runs inside one `BEGIN IMMEDIATE` transaction. A failure injected at any of nine distinct phases (`after_new_tables` through `after_ledger_write`) rolls back completely — proven by re-checking table shape, row counts, specific preserved values, and the `PRAGMA foreign_key_check` violation set (unchanged, not necessarily empty — a deliberately-seeded anomalous legacy row is itself a pre-existing violation by design) after every injected failure point.
- **Foreign-key restoration**: `PRAGMA foreign_keys` is set `OFF` before the migration transaction (SQLite forbids toggling it mid-transaction) and restored to `ON` in a `finally` block regardless of outcome.
- **Migration-only anomalies**: every quarantined/archived row is backed by a `trigger_integrity_holds` row (`hold_type = 'MIGRATION_ANOMALY'`) and an `integrity_hold_targets` row recording the exact granular reason. A hold whose `trigger_key` cannot be resolved (the archive case) has `trigger_key IS NULL` — **no synthetic row is ever inserted into the real `triggers` table** to manufacture one; `trg_hold_null_trigger_key_requires_archive_only_targets` requires such a hold's targets to be `migration_anomaly_archive` rows exclusively.
- **Archive-target resolution**: an archived row can be resolved only as `PERMANENTLY_QUARANTINED` (never `REPAIRED` — there is no live row left to repair), enforced by the three-branch `trg_integrity_target_permanent_quarantine_precondition` (entry / close / archive).
- **Object verification and fingerprinting**: `compute_owned_schema_fingerprint()` hashes only Phase-7B-owned tables, indexes, and triggers (enumerated, not inferred), so an unrelated future table or column addition never invalidates it, while any change to an owned trigger does. `schema_migrations` is the migration ledger — re-running the migration with an unchanged source checksum is a verified no-op; a changed checksum against an existing ledger row raises `MigrationDriftError` rather than silently re-applying.

## Reservation, hold, safety, quarantine, revision and repair contracts

- Entry and close reservations carry a `validation_revision` counter, starting at 0, bumped by exactly 1 on every ordinary update (`trg_*_validation_revision_bump`), never settable directly to any other value or in combination with any other column change (`trg_*_validation_revision_guard`).
- Repair verification (`integrity_target_repair_verifications`) requires the verification's `observed_validation_revision` to equal the target row's *current* revision, both at verification-insert time and again at resolution time — a verification captured before a subsequent revision bump is stale and cannot resolve the target.
- Verification rows are append-only (no `UPDATE`, no `DELETE`), and one verification can resolve at most one target (`idx_one_target_per_verification`).
- A `PERMANENTLY_QUARANTINED` resolution can never carry a `repair_verification_id` — the two resolution outcomes are mutually exclusive at the trigger level.
- A parent hold cannot resolve while any of its targets remain `ACTIVE` (`trg_hold_cannot_resolve_with_active_targets`); once every target resolves, the hold may resolve, and resolving it expires any remaining `AUTHORIZED` safety authorizations under it.
- Safety authorizations: created only under an `ACTIVE` hold, for an `OPEN` episode, at most one `AUTHORIZED` per episode; linked to at most one `RESERVED`, unclaimed close reservation; consumed exactly once, atomically with the reservation's claim; expiration releases the linked reservation exactly once (and vice versa — reservation release expires the authorization exactly once), each direction guarded against re-triggering the other.

**Entry-reservation release — known architecture gap (recorded 2026-07-25, discovered during Phase 7B Slice 3 scoping; not resolved here).** `trg_entry_reservation_state_transition` permits exactly `RESERVED→CLAIMED`, `CLAIMED→SUBMITTED`, `SUBMITTED→{PARTIALLY_FILLED,FILLED}`, `PARTIALLY_FILLED→FILLED` — no transition to `RELEASED` exists for `entry_reservations`, despite the table's own shape `CHECK` modeling a released shape and `close_reservations` having a real (if narrow) `RESERVED→RELEASED` path. An entry reservation therefore currently has no schema-legal way to be released, claimed or not. This is a genuine gap, not a design choice — resolving it requires an architecture amendment (extending `trg_entry_reservation_state_transition`) plus corresponding tests, not an application-code workaround. Non-blocking for Slice 3, which performs no release; must be resolved before any future slice needs entry-reservation release.

## Partial-fill episode opening

`position_episodes.opening_entry_reservation_id` / `opening_fill_id` (additive Phase 7A columns) record the exact entry reservation and fill that opened an episode. Insertion requires the referenced entry reservation to be `PARTIALLY_FILLED` or `FILLED`, unlinked, and claimed, and the referenced fill to belong to that reservation's claimed order, same symbol, positive quantity. Episode creation reciprocally links the entry reservation back (`position_episode_id`) in the same transaction, aborting if the reciprocal link fails. Both opening-evidence columns are immutable once set.

## `trigger_signal_envelopes` producer and entry-action contract

Phase 7B Slice 4 established `Phase7BSignalIntakeStore.record_strategy_signal()` as the production owner that atomically records a strategy-signal trigger, its canonical envelope, and its risk-policy snapshot before T0–T3 evaluation or admission. Slice 5 made that ordering fail closed at T1: a requested or persisted `strategy_signal` must already have matching trigger/envelope evidence before T1 may replay or write, and T1 never synthesizes or backfills that evidence.

`SignalAction` is the authoritative action taxonomy: `enter_long`, `exit_long`, `enter_short`, and `exit_short`. Because the current entry-reservation path deterministically derives an `OrderSide.BUY`, Slice 6 permits an entry reservation only when the persisted envelope action is exactly `enter_long`. Both T1 and `Phase7BEntryReservationStore` independently enforce this rule before their replay shortcuts and before mutation; the entry store also enforces it before decision-time parsing and client-order identity derivation. A non-entry signal remains recordable when no entry reservation is requested. Exit/short routing is not introduced by this rule.

## `RiskContextService` implementation obligations

**Account-exclusivity prerequisite (Slice 7).** `PortfolioAdapter` captures broker-open order identities and locally reconstructed signed positions from the same single journal read used for its nonterminal-order merge. The pure `risk.account_exclusivity` gate accepts only that immutable snapshot evidence and blocks new entries when the broker view is incoherent, an open broker order is unknown locally, a position exists on only one side, or quantities disagree beyond the shared `POSITION_QUANTITY_EPSILON`. Duplicate or non-finite position evidence also fails closed. This gate performs no I/O, sizing, exit routing, or runtime wiring; a future `RiskContextService` must invoke it before admitting any entry.

**Risk-policy authority prerequisite (Slice 8).** New `RiskPolicySnapshotInput` values authorize only evaluator version 1 through the pure `risk.policy_authority` gate; arbitrary values and deceptive integer subclasses are not caller-selectable. Signal intake repeats evaluator and canonical `RiskConfig` validation at its pure pre-persistence boundary so unsafe Pydantic copies/constructs cannot bypass the authority. `RiskConfig` rejects non-finite/out-of-range percentages and disabled hard controls while retaining zero as a fail-closed ceiling and keeping differently scoped caps independent. The committed version-1 policy JSON/hash remains stable. This validates policy input only; it does not claim that a `RiskContextService`, sizing evaluator, ExposureLedger, or runtime control exists.

**Broker-snapshot identity and freshness prerequisite (Slice 9).** `PortfolioAdapter` now binds its exact final broker-only account, positions, and open-order read—plus the full broker acquisition interval and coherence/retry metadata—to a schema-versioned lowercase SHA-256 content identity. Broker completion is stamped immediately after the final broker read and before the one journal read, so journal-only orders, reconstructed positions, integrity text, or journal latency cannot alter or refresh broker evidence. Canonical ordering removes broker return-order variance without dropping duplicates, and non-finite JSON numbers fail closed. The pure `risk.broker_snapshot_authority` independently recomputes identity and rejects unsupported, tampered, incoherent, non-UTC, future, over-15-second, or over-30-second-old evidence; age is measured from assembly start and callers cannot weaken either limit. Its raising helper applies only to entries and other risk increases—protective and risk-reducing exits must not call it. This unkeyed hash proves content consistency, not real-broker provenance; future `RiskContextService` dependency wiring must still require the trusted adapter path.

**Broker position-mark amendment (Slice 10).** Real gross exposure requires the broker's current mark rather than cost basis. `Position.current_price` is therefore required, finite, strictly positive, mapped at the Alpaca boundary, and bound into the canonical broker snapshot identity. Adding identity content advances `BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION` from 1 to 2; Slice 9's version-1 hashes remain historical evidence and are never reinterpreted. New entry/risk-increase evaluation accepts only current version-2 snapshots.

**Exposure-ledger evidence (Slice 10, continued).** `core.exposure_ledger` defines frozen, extra-forbidding `EntryExposureObligation`, `SymbolExposure`, and `ExposureLedgerSnapshot` DTOs under `EXPOSURE_LEDGER_SCHEMA_VERSION = 1`, each self-verifying: construction recomputes `exposure_ledger_snapshot_identity` as a lowercase SHA-256 over one canonical, sorted JSON payload binding the authoritative broker `account_snapshot_identity`, USD `account_currency`, `account_equity`, every per-symbol position/reservation line, every obligation field (including `state`, `money_scale`, `validation_revision`, and `claimed_client_order_id`), the three exact Decimal totals, and `computed_at`; a stored identity that doesn't match its own recomputation is rejected at construction, so an unsafe `model_construct`/`model_copy` tamper attempt fails closed.

The pure `risk.exposure_ledger.build_exposure_ledger` evaluator consumes only a `PortfolioSnapshot` and a tuple of `EntryExposureObligation` evidence. It calls `risk.broker_snapshot_authority.require_entry_snapshot_authoritative` and `risk.account_exclusivity.require_entry_safe` before computing any total, so it cannot accept stale, incoherent, or account-exclusivity-violating evidence; it independently re-derives each supplied obligation through canonical `EntryExposureObligation` reconstruction (the same defense-in-depth pattern `broker_snapshot_authority` uses), and rejects duplicate `entry_reservation_id`s, non-`ACTIVE_ENTRY_OBLIGATION_STATES` states (`RESERVED, CLAIMED, SUBMITTED, PARTIALLY_FILLED, UNCONFIRMED, CANCELLATION_PENDING` — `FILLED`/`RELEASED` are terminal and never accepted), non-USD currency, and non-positive equity, all as typed `ExposureLedgerViolationError` findings rather than silently coercing or dropping evidence. Each symbol's committed exposure is the broker's absolute marked notional (`abs(quantity) * current_price`, using Slice 10's new mark) plus the full, exact `original_notional` of every active reservation for that symbol; partially filled reservations are intentionally over-counted at their full original notional — never reduced by a fill — until a later lifecycle change makes them terminal. All ledger multiplication, addition, DTO sum checks, and identity-bound totals use context-independent integer-coefficient arithmetic, so caller/thread-local Decimal precision cannot round or change capital evidence and no `Inexact`/`Rounded` result is accepted. Persisted obligations are restricted to the code-owned SQLite fixed-point domain: exact Python signed-int64 values, scale `0..8`, no signed zero, and exact representability at the declared money scale. Pathological scales, coefficients, coercible types, or unsafe model-construction bypasses fail before expensive exponent/string work and surface through the layer's typed error contract. `risk/` performs no I/O and imports no `execution`/`brokers` module here either; this evaluator makes no sizing, cap, or admission decision.

The one-read `execution.exposure_ledger_adapter.ExposureLedgerAdapter` is the only production evidence source. Given a caller-owned, already-open SQLite connection, `build_snapshot()` issues exactly one explicit `SELECT`, with explicit columns, over `entry_reservations` filtered to the exact active-state set derived from `risk.exposure_ledger.ACTIVE_ENTRY_OBLIGATION_STATES`; converts each row's persisted `original_notional` using that row's own `money_scale` via `from_scaled_int`; and requires every integer-scaled column (`original_notional`, `money_scale`, `validation_revision`, `claimed_at`) to be an exact SQLite INTEGER-storage-class Python `int` — never `bool`, `float`, or `str` — before conversion, because SQLite's column-affinity typing alone does not guarantee storage-class. It then enforces a bidirectional exact match, by `(client_order_id, symbol)`, between every claimed active obligation and every canonical nonterminal BUY order in `PortfolioSnapshot.nonterminal_orders`: a claimed obligation with no matching BUY order, a BUY order with no matching claimed obligation, a duplicate claimed ID, a duplicate BUY-order key, a terminal BUY order, or an inconsistent claim shape (a `RESERVED` row carrying claim fields, or a claimed row missing them) all fail closed with a typed `ExposureLedgerAdapterIntegrityError` rather than a silently ignored mismatch. Valid nonterminal SELL orders neither back an entry obligation nor reduce gross committed exposure — only BUY-side backing is checked. The adapter does not open, close, or transact the connection, does not call `PortfolioAdapter`, and does not accept caller-supplied totals; it only reads and validates, then delegates every total to the pure builder above.

**Persisted risk-policy evidence prerequisite (Slice 11).** `risk.policy_authority` is now the single pure producer/verifier for version-1 canonical risk-policy content as well as the evaluator-version authority. It rebuilds only `RiskConfig`'s declared fields through ordinary validation, emits sorted compact JSON with non-finite values forbidden, and preserves the committed policy hash. Persisted verification rejects duplicate JSON keys, malformed or noncanonical bytes, missing/extra content, unsupported/coercible schema or evaluator versions, and any stored/embedded/recomputed hash disagreement. The authority performs no SQLite, execution, broker, filesystem, environment, clock, or network I/O.

`execution.risk_policy_adapter.RiskPolicyAdapter` owns the corresponding production read boundary. Given a caller-owned connection and one exact nonempty `trigger_key`, it executes one explicit-column joined `SELECT` across `triggers`, `trigger_signal_envelopes`, and `risk_policy_snapshots`; requires a complete `strategy_signal` relationship, exact SQLite storage classes, current schema/evaluator authority, duplicate-free canonical content, recomputed SHA-256 identity, canonical `RiskConfig`, and timezone-aware UTC `first_recorded_at`; and returns immutable self-verifying `PersistedRiskPolicyEvidence`. Missing or corrupt evidence fails as a typed adapter integrity error. The adapter performs no write, transaction/connection ownership, broker call, config-file load, or policy selection from current YAML. Signal intake now uses the same canonical authority, so the persisted producer and reader cannot drift while the version-1 JSON/hash remain stable.

Neither the broker/exposure DTO identities nor the persisted-policy evidence proves a caller-supplied composition came through the real trusted dependencies, and none makes a sizing, risk-cap, or admission decision — that trusted-provenance composition and any policy verdict remain the future shared `RiskContextService`'s responsibility, consistent with the Slice 9 provenance caveat above. The risk-on instrument-set decision and all sizing/cap/correlation/daily-loss/drawdown/kill-switch/exit policy math remain unresolved and out of scope for these evidence layers.

The following are **not** schema-proven by this preflight — they are remaining runtime behaviors that must become mandatory implementation acceptance tests when `RiskContextService` is built:

- **Single shared service instance per process** — construction must not be repeated per call.
- **Live account-integrity snapshot acquisition** — Slice 9 proves the adapter path and content consistency separately, but the service must enforce that `account_snapshot_identity`/`exposure_ledger_snapshot_identity` came through its trusted real-broker dependency rather than accepting a caller-synthesized, self-consistent DTO.
- **Evidence-freshness rejection before use** — the service must invoke Slice 9's entry authority for broker snapshots and also enforce the persisted `valid_until_at` / `risk_evaluation_evidence` completion-and-retrieval ordering before use, not merely record either form of evidence.
- **Broker-grounded exposure-ledger composition through a trusted dependency** — Slice 10 supplies the pure `risk.exposure_ledger.build_exposure_ledger` evaluator and the one-read `execution.exposure_ledger_adapter.ExposureLedgerAdapter`, both computing gross committed exposure from real marked broker positions plus active reservation evidence; the future service must still be the one that constructs and injects a trusted, broker-connected `ExposureLedgerAdapter` instance rather than accepting a caller-synthesized snapshot, and must still make the sizing/cap/admission decision this evidence layer does not.
- **Fail-closed bootstrap** — if the service's own bootstrap (broker connectivity, policy load) fails, it must refuse to admit any attempt, never default to permissive.
- **Evaluator-version selection** — Slice 8's shared authority and signal-intake boundary reject unsupported versions, but the future service must still select that authorized version for each actual decision; storage validation alone does not prove service-side selection.

Do not treat the schema's ability to *store* these values as proof that the service correctly *populates* them.

## Executable proof

See `docs/architecture/phase7b/EXECUTABLE_PREFLIGHT.md` for the exact commands, environment, and pytest results that exercise every contract in this document against real SQLite. The durable, executable manifest and test suite live at `tests/preflight/phase7b/`.
