"""Phase 7B production schema and migration foundation (v5.28, governing).

Ports the approved v5.28 architecture (`docs/architecture/phase7b/
PHASE_7B_ARCHITECTURE.md`) into production code. The DDL constants below
(`NEW_TABLE_DDL`, `ADDITIVE_COLUMN_DDL`, `FINAL_ENTRY_RESERVATIONS_DDL`,
`FINAL_CLOSE_RESERVATIONS_DDL`, `TRIGGER_DDL`) are generated verbatim from
the durable, independently-Cowork-re-run preflight manifest at
`tests/preflight/phase7b/phase7b_v528_manifest.py` (string-for-string
identical Python objects, extracted by a one-shot script, not
hand-transcribed) so this module's exact SQL enforcement matches the
proven architecture rather than a hand-copied approximation of it. This
module does not import the test manifest at runtime — the preflight
module remains test-only, per its own docstring.

**Phase 7C remediation, 2026-08-02 (IMPORTANT 3 fix).** An earlier pass on
this branch mutated the already-applied `phase_7b_v1` migration's DDL in
place (the `hold_safety_authorizations` table gained a new `expired_at`
storage-class/range CHECK, and `trg_close_reservation_release_expires_
linked_authorization` gained a `julianday()`-based conversion instead of
writing `close_reservations.released_at`'s TEXT ISO-8601 value verbatim
into `hold_safety_authorizations.expired_at`'s INTEGER-affinity column) —
changing `MIGRATION_CHECKSUM` for the same `MIGRATION_VERSION`. That is a
capital-safety defect on its own: any database that had already migrated
under the true original `phase_7b_v1` checksum would raise
`MigrationDriftError` on next startup, and the byte-attested preflight
manifest's own `phase_7b_v1` fixture would no longer match production. This
module's `phase_7b_v1` DDL constants are restored to their exact original
bytes (`MIGRATION_CHECKSUM` is once again the value the manifest attests).
The storage-class/conversion fix now lives in a new, additive
`phase_7b_v2` migration (`MIGRATION_VERSION_V2`, `MIGRATION_CHECKSUM_V2`,
`_migrate_v2()`), applied by the same `migrate_phase7b_schema()` entry
point immediately after `phase_7b_v1`: it drops and recreates
`trg_close_reservation_release_expires_linked_authorization` with the
corrected `julianday()` conversion, and rebuilds `hold_safety_
authorizations` (SQLite cannot add a CHECK constraint to an existing table)
via the standard create-copy-drop-rename procedure — copying every real
existing row, then recreating its own unique partial index and the eight
triggers created `ON hold_safety_authorizations` that a `DROP TABLE`
necessarily also drops. A fresh install and a `phase_7b_v1`-then-`phase_7b_
v2` upgrade converge on byte-identical final schema and preserve real
existing data either way. This is still a deliberate, documented divergence
from the byte-attested preflight manifest, which remains unchanged and
covers only `phase_7b_v1` — see `tests/preflight/phase7b/phase7b_v528_
manifest.py`'s own docstring and `docs/architecture/phase7b/
PHASE_7B_ARCHITECTURE.md`'s "Phase 7C `phase_7b_v2` migration" note.

This slice implements schema + migration only. It does not implement
`RiskContextService`, broker retrieval, order dispatch, or the broader
service orchestration (see the architecture doc's "RiskContextService
implementation obligations" section — those are separate, later,
mandatory acceptance tests, not proven by this module).

`migrate_phase7b_schema()` is a standalone entry point — deliberately
NOT wired into `schema.init_schema()` in this slice, so a test can
construct a genuine pre-migration Phase 7A database (via `init_schema()`
alone) and drive the upgrade path explicitly, exactly as the preflight
suite does. Wiring this into the live `AdmissionStore` unit-of-work path
is deferred to the "shared RiskContextService and fail-closed runtime
integration" slice, where the caller that actually needs Phase 7B tables
to exist is implemented.

Lease contract (deliberately unfinished, per architecture):
`risk_evaluation_attempts.lease_expires_at` is mutable — no
lease-renewal/takeover contract has been approved yet. Do not add one
here. The open decision for a later slice is: who may extend or take
over a lease past `lease_expires_at`, under what evidence, and how a
takeover interacts with `trg_attempt_identity_immutable`'s freeze on
`ownership_token`. No existing approved invariant depends on this being
decided now.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import UTC, datetime

EPOCH_MIN_US = 1_577_836_800_000_000  # 2020-01-01T00:00:00Z
EPOCH_MAX_US = 4_102_444_800_000_000  # 2100-01-01T00:00:00Z
MIGRATION_VERSION = "phase_7b_v1"

# The complete, final risk_evaluation_attempts trigger manifest (architecture
# doc, "T0-T3 attempt lifecycle"). Written as a literal set, independent of
# TRIGGER_DDL parsing below (Cowork recommendation): this must never be
# derived from the same DDL parser as EXPECTED_ACTIVE_TRIGGERS, so a parser
# bug that silently drops or renames a trigger cannot pass both checks.
GOVERNING_ATTEMPT_TRIGGER_NAMES: set[str] = {
    "trg_attempt_insert_blocked_by_hold",
    "trg_attempt_insert_shape",
    "trg_attempt_state_transition",
    "trg_acquisition_result_immutable",
    "trg_completion_requires_evidence",
    "trg_attempt_identity_immutable",
    "trg_attempt_terminal_row_immutable",
}


def now_epoch_us() -> int:
    delta = datetime.now(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def new_id(prefix: str) -> str:
    import uuid

    return f"{prefix}-{uuid.uuid4().hex[:16]}"


def iso_now() -> str:
    return datetime.now(UTC).isoformat()


class InjectedMigrationFailure(Exception):
    """Raised only when `migrate_phase7b_schema(..., fail_at=...)` is
    given a non-None `fail_at` — a test-only instrumentation seam proving
    atomic rollback at each of `_migrate_v1`'s nine phases or `_migrate_v2`'s
    six phases (disjoint phase names; a `phase_7b_v2` phase name is only
    ever reached if `phase_7b_v1` completed without raising). `fail_at` is
    never set by any production caller."""


class MigrationDriftError(Exception):
    """Raised when `schema_migrations` already has a row for either
    `MIGRATION_VERSION` (checked against `MIGRATION_CHECKSUM`) or
    `MIGRATION_VERSION_V2` (checked against `MIGRATION_CHECKSUM_V2`) whose
    checksum does not match this module's current source — fails closed
    rather than silently re-applying a changed migration over
    already-migrated data."""


class HoldSafetyAuthorizationExpiredAtMigrationError(Exception):
    """Raised when `_migrate_v2`'s `hold_safety_authorizations` rebuild
    encounters an `expired_at` value that is neither NULL, an already-valid
    epoch-microsecond INTEGER within range, nor a canonical, parseable,
    timezone-aware ISO-8601 TEXT timestamp that converts (via the exact
    `julianday()` formula `trg_close_reservation_release_expires_linked_
    authorization` itself uses) to a value within the valid epoch range --
    the exact legacy TEXT domain the restored, byte-identical `phase_7b_v1`
    release trigger writes for a genuinely already-released safety
    reservation. Fails the entire `phase_7b_v2` migration closed (full
    rollback, no partial application, no quarantine-and-continue) rather
    than silently dropping, guessing at, or truncating a malformed legacy
    value."""


class Phase7BSchemaVerificationError(RuntimeError):
    """Raised when the installed Phase 7B schema fails verification."""


NEW_TABLE_DDL: list[str] = [
    "\n    CREATE TABLE IF NOT EXISTS risk_policy_snapshots (\n        policy_hash TEXT PRIMARY KEY,\n        schema_version INTEGER NOT NULL,\n        canonical_policy_json TEXT NOT NULL CHECK (json_valid(canonical_policy_json)),\n        evaluator_version INTEGER NOT NULL,\n        first_recorded_at TEXT NOT NULL\n    )\n    ",  # noqa: E501
    "\n    CREATE TABLE IF NOT EXISTS trigger_signal_envelopes (\n        trigger_key TEXT PRIMARY KEY REFERENCES triggers(trigger_key),\n        schema_version INTEGER NOT NULL,\n        strategy_id TEXT NOT NULL,\n        symbol TEXT NOT NULL,\n        action TEXT NOT NULL,\n        decision_time TEXT NOT NULL,\n        timeframe TEXT NOT NULL,\n        source_bar_identity TEXT NOT NULL,\n        payload_json TEXT NOT NULL CHECK (json_valid(payload_json)),\n        payload_hash TEXT NOT NULL,\n        policy_hash TEXT NOT NULL REFERENCES risk_policy_snapshots(policy_hash),\n        economic_expiry_at TEXT NOT NULL,\n        recorded_at TEXT NOT NULL\n    )\n    ",  # noqa: E501
    "\n    CREATE TABLE IF NOT EXISTS risk_evaluation_attempts (\n        attempt_id TEXT PRIMARY KEY,\n        trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),\n        attempt_number INTEGER NOT NULL,\n        ownership_token TEXT NOT NULL,\n        state TEXT NOT NULL CHECK (state IN ('CLAIMED','EXTERNAL_EVIDENCE_COMPLETE','COMMITTED','FAILED','ABANDONED')),\n        acquisition_result TEXT CHECK (acquisition_result IN (\n            'SUCCESS','BROKER_TIMEOUT','BROKER_ERROR','MARKET_DATA_TIMEOUT','MARKET_DATA_ERROR',\n            'MARKET_CONTEXT_UNAVAILABLE','INCOHERENT_BROKER_EVIDENCE','STALE_EVIDENCE',\n            'POLICY_FEATURE_INCOMPATIBLE','MARKET_DATA_INVALID','MARKET_CONTEXT_INTEGRITY_ERROR')),\n        claimed_at INTEGER NOT NULL CHECK (typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000),\n        lease_expires_at INTEGER NOT NULL CHECK (typeof(lease_expires_at) = 'integer' AND lease_expires_at BETWEEN 1577836800000000 AND 4102444800000000),\n        finalized_at INTEGER CHECK (finalized_at IS NULL OR (typeof(finalized_at) = 'integer' AND finalized_at BETWEEN 1577836800000000 AND 4102444800000000)),\n        outcome TEXT CHECK (outcome IS NULL OR outcome IN\n            ('ADMITTED','FINAL_POLICY_REJECTED','FINAL_IGNORED','FINAL_EXECUTED','INTEGRITY_BLOCKED','DEFERRED_RETRYABLE','MANUAL_RESOLUTION_REQUIRED')),\n        failure_reason TEXT,\n        counts_toward_evidence_limit INTEGER NOT NULL DEFAULT 0,\n        observed_terminal_evaluation_id TEXT REFERENCES risk_decision_evaluation_log(evaluation_id),\n        provenance_verified INTEGER,\n        finalization_detail_json TEXT CHECK (finalization_detail_json IS NULL OR json_valid(finalization_detail_json)),\n        UNIQUE (trigger_key, attempt_number),\n        UNIQUE (attempt_id, acquisition_result),\n        CHECK (\n            (state = 'CLAIMED' AND acquisition_result IS NULL AND counts_toward_evidence_limit = 0\n             AND finalized_at IS NULL AND outcome IS NULL AND failure_reason IS NULL\n             AND observed_terminal_evaluation_id IS NULL AND provenance_verified IS NULL AND finalization_detail_json IS NULL)\n            OR (state = 'EXTERNAL_EVIDENCE_COMPLETE' AND acquisition_result IS NOT NULL AND counts_toward_evidence_limit = 1\n                AND finalized_at IS NULL AND outcome IS NULL AND failure_reason IS NULL\n                AND observed_terminal_evaluation_id IS NULL AND provenance_verified IS NULL AND finalization_detail_json IS NULL)\n            OR (state = 'COMMITTED' AND acquisition_result = 'SUCCESS' AND counts_toward_evidence_limit = 1 AND finalized_at IS NOT NULL)\n            OR (state = 'FAILED' AND acquisition_result IS NOT NULL AND counts_toward_evidence_limit = 1 AND finalized_at IS NOT NULL)\n            OR (state = 'ABANDONED' AND acquisition_result IS NULL AND counts_toward_evidence_limit = 0 AND finalized_at IS NOT NULL)\n        )\n    )\n    ",  # noqa: E501
    "\n    CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_attempt_per_trigger\n        ON risk_evaluation_attempts(trigger_key) WHERE state IN ('CLAIMED','EXTERNAL_EVIDENCE_COMPLETE')\n    ",  # noqa: E501
    "\n    CREATE TABLE IF NOT EXISTS risk_evaluation_evidence (\n        attempt_id TEXT PRIMARY KEY REFERENCES risk_evaluation_attempts(attempt_id),\n        evidence_schema_version INTEGER NOT NULL,\n        acquisition_result TEXT NOT NULL CHECK (acquisition_result IN (\n            'SUCCESS','BROKER_TIMEOUT','BROKER_ERROR','MARKET_DATA_TIMEOUT','MARKET_DATA_ERROR',\n            'MARKET_CONTEXT_UNAVAILABLE','INCOHERENT_BROKER_EVIDENCE','STALE_EVIDENCE',\n            'POLICY_FEATURE_INCOMPATIBLE','MARKET_DATA_INVALID','MARKET_CONTEXT_INTEGRITY_ERROR')),\n        broker_evidence_json TEXT CHECK (broker_evidence_json IS NULL OR json_valid(broker_evidence_json)),\n        market_context_json TEXT CHECK (market_context_json IS NULL OR json_valid(market_context_json)),\n        nested_order_evidence_json TEXT CHECK (nested_order_evidence_json IS NULL OR json_valid(nested_order_evidence_json)),\n        protection_request_plan_json TEXT CHECK (protection_request_plan_json IS NULL OR json_valid(protection_request_plan_json)),\n        protection_request_plan_hash TEXT,\n        error_detail_json TEXT CHECK (error_detail_json IS NULL OR json_valid(error_detail_json)),\n        retrieval_started_at INTEGER NOT NULL CHECK (typeof(retrieval_started_at) = 'integer' AND retrieval_started_at BETWEEN 1577836800000000 AND 4102444800000000),\n        retrieval_completed_at INTEGER NOT NULL CHECK (typeof(retrieval_completed_at) = 'integer' AND retrieval_completed_at BETWEEN 1577836800000000 AND 4102444800000000),\n        external_evidence_hash TEXT NOT NULL,\n        policy_hash TEXT NOT NULL REFERENCES risk_policy_snapshots(policy_hash),\n        evidence_completed_at INTEGER NOT NULL CHECK (typeof(evidence_completed_at) = 'integer' AND evidence_completed_at BETWEEN 1577836800000000 AND 4102444800000000),\n        FOREIGN KEY (attempt_id, acquisition_result) REFERENCES risk_evaluation_attempts (attempt_id, acquisition_result) DEFERRABLE INITIALLY DEFERRED,\n        CHECK (retrieval_started_at <= retrieval_completed_at AND retrieval_completed_at <= evidence_completed_at),\n        CHECK ((protection_request_plan_json IS NULL) = (protection_request_plan_hash IS NULL))\n    )\n    ",  # noqa: E501
    "\n    CREATE TABLE IF NOT EXISTS trigger_integrity_holds (\n        hold_id TEXT PRIMARY KEY,\n        hold_type TEXT NOT NULL CHECK (hold_type IN ('PROVENANCE_CONFLICT','MIGRATION_ANOMALY')),\n        trigger_key TEXT REFERENCES triggers(trigger_key),\n        observing_attempt_id TEXT REFERENCES risk_evaluation_attempts(attempt_id),\n        observed_terminal_evaluation_id TEXT REFERENCES risk_decision_evaluation_log(evaluation_id),\n        reason TEXT NOT NULL CHECK (reason IN (\n            'terminal_decision_provenance_conflict','legacy_claim_timestamp_unresolvable',\n            'trigger_relationship_unresolvable','episode_relationship_mismatch')),\n        detail_json TEXT NOT NULL CHECK (json_valid(detail_json)),\n        created_at INTEGER NOT NULL CHECK (typeof(created_at) = 'integer' AND created_at BETWEEN 1577836800000000 AND 4102444800000000),\n        state TEXT NOT NULL CHECK (state IN ('ACTIVE','RESOLVED')),\n        resolved_at INTEGER CHECK (resolved_at IS NULL OR (typeof(resolved_at) = 'integer' AND resolved_at BETWEEN 1577836800000000 AND 4102444800000000)),\n        resolved_by TEXT, resolution_detail_json TEXT CHECK (resolution_detail_json IS NULL OR json_valid(resolution_detail_json)),\n        CHECK (\n            (hold_type = 'PROVENANCE_CONFLICT' AND trigger_key IS NOT NULL AND reason = 'terminal_decision_provenance_conflict'\n             AND observing_attempt_id IS NOT NULL AND observed_terminal_evaluation_id IS NOT NULL)\n            OR (hold_type = 'MIGRATION_ANOMALY' AND observing_attempt_id IS NULL AND observed_terminal_evaluation_id IS NULL\n                AND reason IN ('legacy_claim_timestamp_unresolvable','trigger_relationship_unresolvable','episode_relationship_mismatch'))\n        ),\n        CHECK ((state = 'ACTIVE' AND resolved_at IS NULL AND resolved_by IS NULL AND resolution_detail_json IS NULL)\n               OR (state = 'RESOLVED' AND resolved_at IS NOT NULL AND resolved_by IS NOT NULL AND resolution_detail_json IS NOT NULL))\n    )\n    ",  # noqa: E501
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_hold_per_trigger ON trigger_integrity_holds(trigger_key) WHERE state = 'ACTIVE' AND trigger_key IS NOT NULL",  # noqa: E501
    "\n    CREATE TABLE IF NOT EXISTS hold_safety_authorizations (\n        safety_authorization_id TEXT PRIMARY KEY, hold_id TEXT NOT NULL REFERENCES trigger_integrity_holds(hold_id),\n        trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key), position_episode_id TEXT NOT NULL REFERENCES position_episodes(position_episode_id),\n        strategy_id TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL CHECK (side = 'sell'),\n        order_type TEXT NOT NULL CHECK (order_type IN ('stop','stop_limit')),\n        purpose TEXT NOT NULL CHECK (purpose IN ('protective_stop_restoration','emergency_exit')),\n        quantity_scale INTEGER NOT NULL, quantity_increment_scaled INTEGER NOT NULL CHECK (quantity_increment_scaled > 0),\n        instrument_policy_hash TEXT NOT NULL,\n        initial_unprotected_quantity INTEGER NOT NULL CHECK (initial_unprotected_quantity > 0),\n        max_authorized_quantity INTEGER NOT NULL CHECK (max_authorized_quantity > 0),\n        creation_evidence_json TEXT NOT NULL CHECK (json_valid(creation_evidence_json)), creation_evidence_hash TEXT NOT NULL,\n        expected_client_order_id TEXT NOT NULL CHECK (length(expected_client_order_id) > 0),\n        client_order_id_scheme TEXT NOT NULL CHECK (client_order_id_scheme = 'safety_authorization_v1'),\n        client_order_id_scheme_version INTEGER NOT NULL CHECK (client_order_id_scheme_version = 1),\n        authorized_at INTEGER NOT NULL, expires_at INTEGER,\n        linked_close_reservation_id TEXT UNIQUE REFERENCES close_reservations(close_reservation_id),\n        consumed_close_reservation_id TEXT UNIQUE REFERENCES close_reservations(close_reservation_id),\n        consumed_client_order_id TEXT UNIQUE REFERENCES orders(client_order_id), consumed_at INTEGER,\n        expired_at INTEGER, expiration_reason TEXT,\n        state TEXT NOT NULL CHECK (state IN ('AUTHORIZED','CONSUMED','EXPIRED')),\n        CHECK (max_authorized_quantity <= initial_unprotected_quantity), CHECK (expires_at IS NULL OR expires_at > authorized_at),\n        CHECK (max_authorized_quantity % quantity_increment_scaled = 0),\n        CHECK (typeof(authorized_at) = 'integer' AND authorized_at BETWEEN 1577836800000000 AND 4102444800000000),\n        CHECK (expires_at IS NULL OR (typeof(expires_at) = 'integer' AND expires_at BETWEEN 1577836800000000 AND 4102444800000000)),\n        CHECK (\n            (state = 'AUTHORIZED' AND consumed_close_reservation_id IS NULL AND consumed_client_order_id IS NULL AND consumed_at IS NULL AND expired_at IS NULL AND expiration_reason IS NULL)\n            OR (state = 'CONSUMED' AND consumed_close_reservation_id IS NOT NULL AND consumed_client_order_id IS NOT NULL AND consumed_at IS NOT NULL AND linked_close_reservation_id = consumed_close_reservation_id AND expired_at IS NULL AND expiration_reason IS NULL)\n            OR (state = 'EXPIRED' AND consumed_close_reservation_id IS NULL AND consumed_client_order_id IS NULL AND consumed_at IS NULL AND expired_at IS NOT NULL AND expiration_reason IS NOT NULL)\n        )\n    )\n    ",  # noqa: E501
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_authorized_safety_per_episode ON hold_safety_authorizations(position_episode_id) WHERE state = 'AUTHORIZED'",  # noqa: E501
    "\n    CREATE TABLE IF NOT EXISTS safety_consumption_evidence (\n        consumption_evidence_id TEXT PRIMARY KEY, safety_authorization_id TEXT NOT NULL REFERENCES hold_safety_authorizations(safety_authorization_id),\n        linked_close_reservation_id TEXT NOT NULL REFERENCES close_reservations(close_reservation_id), attempt_number INTEGER NOT NULL,\n        account_snapshot_identity TEXT NOT NULL, exposure_ledger_snapshot_identity TEXT NOT NULL, current_open_long_quantity INTEGER NOT NULL,\n        competing_obligations_json TEXT NOT NULL CHECK (json_valid(competing_obligations_json)),\n        protective_coverage_json TEXT NOT NULL CHECK (json_valid(protective_coverage_json)),\n        cancellation_ambiguity_json TEXT NOT NULL CHECK (json_valid(cancellation_ambiguity_json)),\n        instrument_policy_hash TEXT NOT NULL, authorization_maximum INTEGER NOT NULL, computed_safely_closable_quantity INTEGER NOT NULL,\n        final_quantized_quantity INTEGER CHECK (final_quantized_quantity IS NULL OR final_quantized_quantity > 0),\n        quantity_scale INTEGER NOT NULL, quantity_increment_scaled INTEGER NOT NULL CHECK (quantity_increment_scaled > 0),\n        computed_at INTEGER NOT NULL CHECK (typeof(computed_at) = 'integer' AND computed_at BETWEEN 1577836800000000 AND 4102444800000000),\n        valid_until_at INTEGER NOT NULL CHECK (typeof(valid_until_at) = 'integer' AND valid_until_at BETWEEN 1577836800000000 AND 4102444800000000),\n        canonical_evidence_json TEXT NOT NULL CHECK (json_valid(canonical_evidence_json)), canonical_evidence_hash TEXT NOT NULL,\n        verifier_version TEXT NOT NULL, verifier_status TEXT NOT NULL CHECK (verifier_status IN ('VERIFIED','STALE','REJECTED')),\n        consumed_by_close_reservation_id TEXT REFERENCES close_reservations(close_reservation_id), consumed_at INTEGER,\n        UNIQUE (safety_authorization_id, attempt_number), CHECK (valid_until_at > computed_at),\n        CHECK ((verifier_status = 'VERIFIED' AND final_quantized_quantity IS NOT NULL) OR (verifier_status IN ('STALE','REJECTED') AND final_quantized_quantity IS NULL)),\n        CHECK (final_quantized_quantity IS NULL OR final_quantized_quantity <= authorization_maximum),\n        CHECK (final_quantized_quantity IS NULL OR final_quantized_quantity <= computed_safely_closable_quantity),\n        CHECK (final_quantized_quantity IS NULL OR final_quantized_quantity % quantity_increment_scaled = 0),\n        CHECK ((consumed_by_close_reservation_id IS NULL AND consumed_at IS NULL) OR (consumed_by_close_reservation_id IS NOT NULL AND consumed_at IS NOT NULL))\n    )\n    ",  # noqa: E501
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_evidence_consumption ON safety_consumption_evidence(consumed_by_close_reservation_id) WHERE consumed_by_close_reservation_id IS NOT NULL",  # noqa: E501
    "\n    CREATE TABLE IF NOT EXISTS migration_anomaly_archive (\n        archive_id TEXT PRIMARY KEY,\n        original_table TEXT NOT NULL CHECK (original_table IN ('entry_reservations','close_reservations')),\n        original_primary_key TEXT NOT NULL,\n        original_row_json TEXT NOT NULL CHECK (json_valid(original_row_json)),\n        migration_version TEXT NOT NULL,\n        validator_version TEXT NOT NULL,\n        anomaly_reason TEXT NOT NULL CHECK (anomaly_reason IN ('episode_relationship_mismatch','trigger_relationship_unresolvable')),\n        transformation_applied TEXT NOT NULL CHECK (transformation_applied = 'ARCHIVED_IDENTITY_UNRESOLVABLE'),\n        canonical_evidence_hash TEXT NOT NULL,\n        captured_at INTEGER NOT NULL CHECK (typeof(captured_at) = 'integer' AND captured_at BETWEEN 1577836800000000 AND 4102444800000000),\n        UNIQUE (original_table, original_primary_key)\n    )\n    ",  # noqa: E501
    "\n    CREATE TABLE IF NOT EXISTS integrity_hold_targets (\n        target_id TEXT PRIMARY KEY, hold_id TEXT NOT NULL REFERENCES trigger_integrity_holds(hold_id),\n        target_table TEXT NOT NULL CHECK (target_table IN ('entry_reservations','close_reservations','migration_anomaly_archive')), target_row_id TEXT NOT NULL,\n        reason TEXT NOT NULL CHECK (reason IN (\n            'legacy_claim_timestamp_unresolvable','order_reservation_relationship_mismatch','deterministic_identity_mismatch',\n            'only_one_claim_field_populated','claimed_at_out_of_range','claimed_at_not_integer',\n            'pre_authorization_shape_in_post_authorization_state','unrecognized_state','order_created_at_unparseable',\n            'order_created_at_out_of_range','claimed_at_disagrees_with_authoritative_order_evidence','no_corresponding_order',\n            'episode_relationship_mismatch','deterministic_decision_time_source_unavailable','trigger_relationship_unresolvable')),\n        detail_json TEXT NOT NULL CHECK (json_valid(detail_json)), created_at INTEGER NOT NULL,\n        state TEXT NOT NULL CHECK (state IN ('ACTIVE','RESOLVED')),\n        resolution_outcome TEXT CHECK (resolution_outcome IS NULL OR resolution_outcome IN ('REPAIRED','PERMANENTLY_QUARANTINED')),\n        repair_verification_id TEXT REFERENCES integrity_target_repair_verifications(verification_id),\n        resolved_at INTEGER, resolved_by TEXT, resolution_detail_json TEXT CHECK (resolution_detail_json IS NULL OR json_valid(resolution_detail_json)),\n        CHECK ((state = 'ACTIVE' AND resolution_outcome IS NULL AND resolved_at IS NULL AND resolved_by IS NULL AND resolution_detail_json IS NULL)\n               OR (state = 'RESOLVED' AND resolution_outcome IS NOT NULL AND resolved_at IS NOT NULL AND resolved_by IS NOT NULL AND resolution_detail_json IS NOT NULL))\n    )\n    ",  # noqa: E501
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_target_per_row ON integrity_hold_targets(target_table, target_row_id) WHERE state = 'ACTIVE'",  # noqa: E501
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_target_per_verification ON integrity_hold_targets(repair_verification_id) WHERE repair_verification_id IS NOT NULL",  # noqa: E501
    "\n    CREATE TABLE IF NOT EXISTS integrity_target_repair_verifications (\n        verification_id TEXT PRIMARY KEY, target_id TEXT NOT NULL REFERENCES integrity_hold_targets(target_id),\n        target_table TEXT NOT NULL CHECK (target_table IN ('entry_reservations','close_reservations')), target_row_id TEXT NOT NULL,\n        observed_validation_revision INTEGER NOT NULL, validator_version TEXT NOT NULL,\n        canonical_validation_evidence_json TEXT NOT NULL CHECK (json_valid(canonical_validation_evidence_json)),\n        canonical_validation_evidence_hash TEXT NOT NULL, result TEXT NOT NULL CHECK (result = 'VALID'),\n        verified_at INTEGER NOT NULL, verifier_identity TEXT NOT NULL\n    )\n    ",  # noqa: E501
    "CREATE INDEX IF NOT EXISTS idx_repair_verification_target ON integrity_target_repair_verifications(target_id)",  # noqa: E501
    "CREATE TABLE IF NOT EXISTS schema_migrations (migration_version TEXT PRIMARY KEY, migration_checksum TEXT NOT NULL, schema_fingerprint TEXT NOT NULL, applied_at INTEGER NOT NULL CHECK (typeof(applied_at) = 'integer' AND applied_at BETWEEN 1577836800000000 AND 4102444800000000), application_version TEXT NOT NULL)",  # noqa: E501
]

ADDITIVE_COLUMN_DDL: list[str] = [
    "ALTER TABLE position_episodes ADD COLUMN opening_entry_reservation_id TEXT REFERENCES entry_reservations(entry_reservation_id)",  # noqa: E501
    "ALTER TABLE position_episodes ADD COLUMN opening_fill_id TEXT REFERENCES fills(fill_id)",
]

FINAL_ENTRY_RESERVATIONS_DDL: str = (
    "\nCREATE TABLE entry_reservations_v528 (\n    entry_reservation_id TEXT PRIMARY KEY,\n    trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),\n    position_episode_id TEXT REFERENCES position_episodes(position_episode_id),\n    strategy_id TEXT NOT NULL,\n    symbol TEXT NOT NULL,\n    quantity_scale INTEGER NOT NULL,\n    price_scale INTEGER NOT NULL,\n    money_scale INTEGER NOT NULL,\n    original_quantity INTEGER NOT NULL,\n    filled_quantity INTEGER NOT NULL DEFAULT 0,\n    remaining_quantity INTEGER NOT NULL,\n    released_quantity INTEGER NOT NULL DEFAULT 0,\n    max_limit_price INTEGER NOT NULL,\n    original_notional INTEGER NOT NULL,\n    original_risk_amount INTEGER NOT NULL,\n    state TEXT NOT NULL CHECK (state IN ('RESERVED','CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED','RELEASED','UNCONFIRMED','CANCELLATION_PENDING')),\n    claimed_client_order_id TEXT UNIQUE REFERENCES orders(client_order_id),\n    created_at TEXT NOT NULL,\n    expires_at TEXT NOT NULL,\n    released_at TEXT,\n    release_reason TEXT,\n    claimed_at INTEGER,\n    permanently_quarantined_at INTEGER,\n    permanent_quarantine_target_id TEXT REFERENCES integrity_hold_targets(target_id),\n    validation_revision INTEGER NOT NULL DEFAULT 0,\n    expected_client_order_id TEXT,\n    client_order_id_scheme TEXT,\n    client_order_id_scheme_version INTEGER,\n    identity_source_type TEXT,\n    identity_source_id TEXT,\n    CHECK (remaining_quantity >= 0),\n    CHECK (filled_quantity + remaining_quantity + released_quantity = original_quantity),\n    CHECK (\n        (state = 'RESERVED' AND claimed_client_order_id IS NULL AND claimed_at IS NULL)\n        OR (state = 'RELEASED' AND claimed_client_order_id IS NULL AND claimed_at IS NULL)\n        OR (state = 'RELEASED' AND claimed_client_order_id IS NOT NULL AND claimed_at IS NOT NULL\n            AND typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000\n            AND expected_client_order_id IS NOT NULL AND claimed_client_order_id IS expected_client_order_id)\n        OR (state IN ('CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED','UNCONFIRMED','CANCELLATION_PENDING')\n            AND claimed_client_order_id IS NOT NULL AND claimed_at IS NOT NULL\n            AND typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000\n            AND expected_client_order_id IS NOT NULL AND claimed_client_order_id IS expected_client_order_id)\n    ),\n    CHECK (\n        (expected_client_order_id IS NULL AND client_order_id_scheme IS NULL AND client_order_id_scheme_version IS NULL\n         AND identity_source_type IS NULL AND identity_source_id IS NULL)\n        OR (expected_client_order_id IS NOT NULL AND length(expected_client_order_id) > 0 AND client_order_id_scheme_version = 1\n            AND (\n                (client_order_id_scheme = 'strategy_signal_v1' AND identity_source_type = 'trigger_signal_envelope'\n                 AND identity_source_id IS NOT NULL AND length(identity_source_id) > 0)\n                OR (client_order_id_scheme = 'safety_authorization_v1' AND identity_source_type = 'safety_authorization'\n                    AND identity_source_id IS NOT NULL AND length(identity_source_id) > 0)\n                OR (client_order_id_scheme = 'legacy_migration_v1' AND identity_source_type = 'legacy_migration'\n                    AND identity_source_id IS entry_reservation_id AND expected_client_order_id IS claimed_client_order_id)\n            ))\n    )\n)\n"  # noqa: E501
)

FINAL_CLOSE_RESERVATIONS_DDL: str = (
    "\nCREATE TABLE close_reservations_v528 (\n    close_reservation_id TEXT PRIMARY KEY,\n    trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),\n    position_episode_id TEXT NOT NULL REFERENCES position_episodes(position_episode_id),\n    parent_entry_reservation_id TEXT REFERENCES entry_reservations(entry_reservation_id),\n    originating_contingent_authorization_id TEXT REFERENCES contingent_protective_authorizations(contingent_authorization_id),\n    reservation_kind TEXT NOT NULL CHECK (reservation_kind IN ('strategy_exit','protective_stop','daily_loss_liquidation','drawdown_liquidation','pending_entry_partial_close')),\n    strategy_id TEXT NOT NULL,\n    symbol TEXT NOT NULL,\n    quantity_scale INTEGER NOT NULL,\n    price_scale INTEGER NOT NULL,\n    requested_quantity INTEGER NOT NULL,\n    granted_quantity INTEGER NOT NULL,\n    filled_quantity INTEGER NOT NULL DEFAULT 0,\n    remaining_quantity INTEGER NOT NULL,\n    released_quantity INTEGER NOT NULL DEFAULT 0,\n    state TEXT NOT NULL CHECK (state IN ('RESERVED','CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED','RELEASED','UNCONFIRMED','CANCELLATION_PENDING')),\n    claimed_client_order_id TEXT UNIQUE REFERENCES orders(client_order_id),\n    supersedes_close_reservation_id TEXT REFERENCES close_reservations(close_reservation_id),\n    created_at TEXT NOT NULL,\n    expires_at TEXT NOT NULL,\n    released_at TEXT,\n    release_reason TEXT,\n    claimed_at INTEGER,\n    safety_authorization_id TEXT REFERENCES hold_safety_authorizations(safety_authorization_id),\n    consumption_evidence_id TEXT REFERENCES safety_consumption_evidence(consumption_evidence_id),\n    permanently_quarantined_at INTEGER,\n    permanent_quarantine_target_id TEXT REFERENCES integrity_hold_targets(target_id),\n    validation_revision INTEGER NOT NULL DEFAULT 0,\n    expected_client_order_id TEXT,\n    client_order_id_scheme TEXT,\n    client_order_id_scheme_version INTEGER,\n    identity_source_type TEXT,\n    identity_source_id TEXT,\n    CHECK (remaining_quantity >= 0),\n    CHECK (granted_quantity <= requested_quantity),\n    CHECK (filled_quantity + remaining_quantity + released_quantity = granted_quantity),\n    CHECK (\n        (state = 'RESERVED' AND claimed_client_order_id IS NULL AND claimed_at IS NULL)\n        OR (state = 'RELEASED' AND claimed_client_order_id IS NULL AND claimed_at IS NULL)\n        OR (state = 'RELEASED' AND claimed_client_order_id IS NOT NULL AND claimed_at IS NOT NULL\n            AND typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000\n            AND expected_client_order_id IS NOT NULL AND claimed_client_order_id IS expected_client_order_id)\n        OR (state IN ('CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED','UNCONFIRMED','CANCELLATION_PENDING')\n            AND claimed_client_order_id IS NOT NULL AND claimed_at IS NOT NULL\n            AND typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000\n            AND expected_client_order_id IS NOT NULL AND claimed_client_order_id IS expected_client_order_id)\n    ),\n    CHECK (\n        (expected_client_order_id IS NULL AND client_order_id_scheme IS NULL AND client_order_id_scheme_version IS NULL\n         AND identity_source_type IS NULL AND identity_source_id IS NULL)\n        OR (expected_client_order_id IS NOT NULL AND length(expected_client_order_id) > 0 AND client_order_id_scheme_version = 1\n            AND (\n                (client_order_id_scheme = 'strategy_signal_v1' AND identity_source_type = 'trigger_signal_envelope'\n                 AND identity_source_id IS NOT NULL AND length(identity_source_id) > 0)\n                OR (client_order_id_scheme = 'safety_authorization_v1' AND identity_source_type = 'safety_authorization'\n                    AND identity_source_id IS NOT NULL AND length(identity_source_id) > 0)\n                OR (client_order_id_scheme = 'legacy_migration_v1' AND identity_source_type = 'legacy_migration'\n                    AND identity_source_id IS close_reservation_id AND expected_client_order_id IS claimed_client_order_id)\n            ))\n    )\n)\n"  # noqa: E501
)

TRIGGER_DDL: list[str] = [
    "\n    CREATE TRIGGER trg_attempt_insert_blocked_by_hold\n    BEFORE INSERT ON risk_evaluation_attempts\n    WHEN EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE')\n    BEGIN SELECT RAISE(ABORT, 'trigger has an ACTIVE integrity hold; new evaluation attempts are blocked'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_attempt_insert_shape\n    BEFORE INSERT ON risk_evaluation_attempts\n    WHEN NOT (\n        NEW.state = 'CLAIMED' AND NEW.acquisition_result IS NULL AND NEW.counts_toward_evidence_limit = 0\n        AND NEW.finalized_at IS NULL AND NEW.outcome IS NULL AND NEW.failure_reason IS NULL\n        AND NEW.observed_terminal_evaluation_id IS NULL AND NEW.provenance_verified IS NULL AND NEW.finalization_detail_json IS NULL\n    )\n    BEGIN SELECT RAISE(ABORT, 'evaluation attempts must be inserted as CLAIMED with no acquisition, finalization, or provenance metadata'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_attempt_state_transition\n    BEFORE UPDATE OF state ON risk_evaluation_attempts\n    WHEN NOT (\n        NEW.state = OLD.state\n        OR (OLD.state = 'CLAIMED' AND NEW.state = 'EXTERNAL_EVIDENCE_COMPLETE')\n        OR (OLD.state = 'CLAIMED' AND NEW.state = 'ABANDONED')\n        OR (OLD.state = 'EXTERNAL_EVIDENCE_COMPLETE' AND NEW.state IN ('COMMITTED','FAILED','ABANDONED'))\n    )\n    BEGIN SELECT RAISE(ABORT, 'illegal evaluation attempt state transition: COMMITTED/FAILED are reachable only from EXTERNAL_EVIDENCE_COMPLETE'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_acquisition_result_immutable\n    BEFORE UPDATE OF acquisition_result ON risk_evaluation_attempts\n    WHEN NOT (\n        NEW.acquisition_result IS OLD.acquisition_result\n        OR (OLD.acquisition_result IS NULL AND OLD.state = 'CLAIMED' AND NEW.state = 'EXTERNAL_EVIDENCE_COMPLETE'\n            AND NEW.acquisition_result IS NOT NULL)\n    )\n    BEGIN SELECT RAISE(ABORT, 'acquisition_result may only be assigned once, exactly at the CLAIMED to EXTERNAL_EVIDENCE_COMPLETE transition'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_completion_requires_evidence\n    BEFORE UPDATE OF state ON risk_evaluation_attempts\n    WHEN NEW.state = 'EXTERNAL_EVIDENCE_COMPLETE' AND OLD.state = 'CLAIMED'\n      AND NOT EXISTS (\n          SELECT 1 FROM risk_evaluation_evidence e\n          WHERE e.attempt_id = NEW.attempt_id AND e.acquisition_result = NEW.acquisition_result\n      )\n    BEGIN SELECT RAISE(ABORT, 'transition to EXTERNAL_EVIDENCE_COMPLETE requires a matching risk_evaluation_evidence row'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_attempt_identity_immutable\n    BEFORE UPDATE ON risk_evaluation_attempts\n    WHEN NEW.attempt_id IS NOT OLD.attempt_id OR NEW.trigger_key IS NOT OLD.trigger_key\n      OR NEW.attempt_number IS NOT OLD.attempt_number OR NEW.ownership_token IS NOT OLD.ownership_token\n      OR NEW.claimed_at IS NOT OLD.claimed_at\n    BEGIN SELECT RAISE(ABORT, 'evaluation attempt identity and claim-basis fields are immutable'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_attempt_terminal_row_immutable\n    BEFORE UPDATE ON risk_evaluation_attempts\n    WHEN OLD.state IN ('COMMITTED','FAILED','ABANDONED')\n      AND (NEW.state IS NOT OLD.state OR NEW.acquisition_result IS NOT OLD.acquisition_result\n           OR NEW.lease_expires_at IS NOT OLD.lease_expires_at OR NEW.finalized_at IS NOT OLD.finalized_at\n           OR NEW.outcome IS NOT OLD.outcome OR NEW.failure_reason IS NOT OLD.failure_reason\n           OR NEW.counts_toward_evidence_limit IS NOT OLD.counts_toward_evidence_limit\n           OR NEW.observed_terminal_evaluation_id IS NOT OLD.observed_terminal_evaluation_id\n           OR NEW.provenance_verified IS NOT OLD.provenance_verified\n           OR NEW.finalization_detail_json IS NOT OLD.finalization_detail_json)\n    BEGIN SELECT RAISE(ABORT, 'terminal evaluation attempt row (COMMITTED/FAILED/ABANDONED) is fully immutable'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_order_identity_fields_immutable\n    BEFORE UPDATE ON orders\n    WHEN NEW.client_order_id IS NOT OLD.client_order_id OR NEW.symbol IS NOT OLD.symbol\n      OR NEW.strategy_id IS NOT OLD.strategy_id OR NEW.side IS NOT OLD.side OR NEW.created_at IS NOT OLD.created_at\n    BEGIN SELECT RAISE(ABORT, 'order identity fields are immutable'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_position_episode_identity_fields_immutable\n    BEFORE UPDATE ON position_episodes\n    WHEN NEW.position_episode_id IS NOT OLD.position_episode_id OR NEW.symbol IS NOT OLD.symbol OR NEW.strategy_id IS NOT OLD.strategy_id\n    BEGIN SELECT RAISE(ABORT, 'position episode identity fields are immutable'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_position_episode_opening_evidence_immutable\n    BEFORE UPDATE ON position_episodes\n    WHEN (OLD.opening_entry_reservation_id IS NOT NULL AND NEW.opening_entry_reservation_id IS NOT OLD.opening_entry_reservation_id)\n      OR (OLD.opening_fill_id IS NOT NULL AND NEW.opening_fill_id IS NOT OLD.opening_fill_id)\n    BEGIN SELECT RAISE(ABORT, 'opening evidence is immutable once set'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_position_episode_opening_evidence_insert_validation\n    BEFORE INSERT ON position_episodes\n    WHEN NEW.opening_entry_reservation_id IS NOT NULL\n      AND NOT (\n          NEW.opening_fill_id IS NOT NULL\n          AND EXISTS (SELECT 1 FROM entry_reservations er WHERE er.entry_reservation_id = NEW.opening_entry_reservation_id\n                      AND er.strategy_id = NEW.strategy_id AND er.symbol = NEW.symbol\n                      AND er.state IN ('PARTIALLY_FILLED','FILLED') AND er.position_episode_id IS NULL\n                      AND er.claimed_client_order_id IS NOT NULL)\n          AND EXISTS (SELECT 1 FROM fills f WHERE f.fill_id = NEW.opening_fill_id\n                      AND f.client_order_id = (SELECT claimed_client_order_id FROM entry_reservations WHERE entry_reservation_id = NEW.opening_entry_reservation_id)\n                      AND f.symbol = NEW.symbol AND f.quantity > 0)\n      )\n    BEGIN SELECT RAISE(ABORT, 'opening evidence must reference a matching partially-or-fully filled unlinked entry reservation and an authoritative positive-quantity fill'); END\n    ",  # noqa: E501
    "CREATE UNIQUE INDEX idx_one_episode_per_opening_entry ON position_episodes(opening_entry_reservation_id) WHERE opening_entry_reservation_id IS NOT NULL",  # noqa: E501
    "\n    CREATE TRIGGER trg_position_episode_opening_links_entry_reservation\n    AFTER INSERT ON position_episodes\n    WHEN NEW.opening_entry_reservation_id IS NOT NULL\n    BEGIN\n        UPDATE entry_reservations\n        SET position_episode_id = NEW.position_episode_id\n        WHERE entry_reservation_id = NEW.opening_entry_reservation_id\n          AND position_episode_id IS NULL AND strategy_id = NEW.strategy_id AND symbol = NEW.symbol\n          AND state IN ('PARTIALLY_FILLED','FILLED');\n        SELECT RAISE(ABORT, 'episode creation aborted: reciprocal entry link could not be established') WHERE (SELECT changes()) = 0;\n    END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_entry_reservation_insert_shape\n    BEFORE INSERT ON entry_reservations\n    WHEN NOT (\n        NEW.state = 'RESERVED' AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL\n        AND NEW.permanently_quarantined_at IS NULL AND NEW.permanent_quarantine_target_id IS NULL AND NEW.validation_revision = 0\n        AND NEW.expected_client_order_id IS NULL AND NEW.client_order_id_scheme IS NULL\n        AND NEW.client_order_id_scheme_version IS NULL AND NEW.identity_source_type IS NULL AND NEW.identity_source_id IS NULL\n    )\n    BEGIN SELECT RAISE(ABORT, 'entry reservations must be inserted with no claim, quarantine, or identity fields set'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_entry_reservation_blocked_by_hold\n    BEFORE INSERT ON entry_reservations\n    WHEN EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE')\n    BEGIN SELECT RAISE(ABORT, 'trigger has an ACTIVE integrity hold; new entry reservations are blocked'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_entry_reservation_claim_blocked_by_hold\n    BEFORE UPDATE OF state ON entry_reservations\n    WHEN NEW.state = 'CLAIMED' AND OLD.state = 'RESERVED'\n      AND EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE')\n    BEGIN SELECT RAISE(ABORT, 'entry reservation dispatch blocked: an ACTIVE hold exists for this trigger'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_entry_reservation_state_transition\n    BEFORE UPDATE OF state ON entry_reservations\n    WHEN NOT (\n        NEW.state = OLD.state\n        OR (OLD.state = 'RESERVED' AND NEW.state = 'CLAIMED')\n        OR (OLD.state = 'CLAIMED' AND NEW.state = 'SUBMITTED')\n        OR (OLD.state = 'SUBMITTED' AND NEW.state IN ('PARTIALLY_FILLED','FILLED'))\n        OR (OLD.state = 'PARTIALLY_FILLED' AND NEW.state = 'FILLED')\n    )\n    BEGIN SELECT RAISE(ABORT, 'illegal entry reservation state transition'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_entry_reservation_claim_atomicity\n    BEFORE UPDATE OF claimed_client_order_id, claimed_at, state ON entry_reservations\n    WHEN NOT (\n        (NEW.claimed_client_order_id IS OLD.claimed_client_order_id AND NEW.claimed_at IS OLD.claimed_at)\n        OR (OLD.claimed_client_order_id IS NULL AND OLD.claimed_at IS NULL AND OLD.state = 'RESERVED'\n            AND OLD.expected_client_order_id IS NOT NULL\n            AND NEW.claimed_client_order_id IS OLD.expected_client_order_id\n            AND NEW.claimed_at IS NOT NULL AND NEW.state = 'CLAIMED')\n    )\n    BEGIN SELECT RAISE(ABORT, 'claim fields must be set together, exactly once, matching a non-null expected_client_order_id'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_entry_reservation_claim_immutable_after_set\n    BEFORE UPDATE ON entry_reservations\n    WHEN OLD.claimed_client_order_id IS NOT NULL\n      AND (NEW.claimed_client_order_id IS NOT OLD.claimed_client_order_id OR NEW.claimed_at IS NOT OLD.claimed_at)\n    BEGIN SELECT RAISE(ABORT, 'claimed client-order identity and authorization timestamp are immutable once set'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_entry_reservation_core_identity_immutable\n    BEFORE UPDATE ON entry_reservations\n    WHEN NEW.entry_reservation_id IS NOT OLD.entry_reservation_id OR NEW.trigger_key IS NOT OLD.trigger_key\n      OR NEW.strategy_id IS NOT OLD.strategy_id OR NEW.symbol IS NOT OLD.symbol\n    BEGIN SELECT RAISE(ABORT, 'entry reservation core identity fields are immutable'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_entry_reservation_position_episode_assignment\n    BEFORE UPDATE OF position_episode_id ON entry_reservations\n    WHEN NOT (\n        NEW.position_episode_id IS OLD.position_episode_id\n        OR (OLD.position_episode_id IS NULL AND NEW.position_episode_id IS NOT NULL\n            AND EXISTS (SELECT 1 FROM position_episodes pe WHERE pe.position_episode_id = NEW.position_episode_id\n                        AND pe.strategy_id = NEW.strategy_id AND pe.symbol = NEW.symbol\n                        AND pe.opening_entry_reservation_id = NEW.entry_reservation_id))\n    )\n    BEGIN SELECT RAISE(ABORT, 'position_episode_id may transition only NULL to one matching opening episode, exactly once'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_entry_reservation_expected_client_order_id_assignment\n    BEFORE UPDATE OF expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, identity_source_type, identity_source_id\n    ON entry_reservations\n    WHEN NOT (\n        (NEW.expected_client_order_id IS OLD.expected_client_order_id AND NEW.client_order_id_scheme IS OLD.client_order_id_scheme\n         AND NEW.client_order_id_scheme_version IS OLD.client_order_id_scheme_version AND NEW.identity_source_type IS OLD.identity_source_type\n         AND NEW.identity_source_id IS OLD.identity_source_id)\n        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'\n            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL\n            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0\n            AND NEW.client_order_id_scheme = 'strategy_signal_v1' AND NEW.client_order_id_scheme_version = 1\n            AND NEW.identity_source_type = 'trigger_signal_envelope' AND NEW.identity_source_id = NEW.trigger_key\n            AND EXISTS (SELECT 1 FROM trigger_signal_envelopes e WHERE e.trigger_key = NEW.identity_source_id\n                        AND e.strategy_id = NEW.strategy_id AND e.symbol = NEW.symbol))\n    )\n    BEGIN SELECT RAISE(ABORT, 'expected client-order identity may only be assigned once, while RESERVED/unclaimed/unquarantined, bound to its matching envelope, never combined with a state change'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_entry_reservation_validation_revision_guard\n    BEFORE UPDATE OF validation_revision ON entry_reservations\n    WHEN NOT (\n        NEW.validation_revision = OLD.validation_revision + 1\n        AND NEW.entry_reservation_id IS OLD.entry_reservation_id AND NEW.trigger_key IS OLD.trigger_key\n        AND NEW.position_episode_id IS OLD.position_episode_id AND NEW.strategy_id IS OLD.strategy_id\n        AND NEW.symbol IS OLD.symbol AND NEW.quantity_scale IS OLD.quantity_scale AND NEW.price_scale IS OLD.price_scale\n        AND NEW.original_quantity IS OLD.original_quantity AND NEW.filled_quantity IS OLD.filled_quantity\n        AND NEW.remaining_quantity IS OLD.remaining_quantity AND NEW.released_quantity IS OLD.released_quantity\n        AND NEW.max_limit_price IS OLD.max_limit_price AND NEW.original_notional IS OLD.original_notional\n        AND NEW.original_risk_amount IS OLD.original_risk_amount AND NEW.state IS OLD.state\n        AND NEW.claimed_client_order_id IS OLD.claimed_client_order_id AND NEW.claimed_at IS OLD.claimed_at\n        AND NEW.created_at IS OLD.created_at AND NEW.expires_at IS OLD.expires_at\n        AND NEW.released_at IS OLD.released_at AND NEW.release_reason IS OLD.release_reason\n        AND NEW.permanently_quarantined_at IS OLD.permanently_quarantined_at AND NEW.permanent_quarantine_target_id IS OLD.permanent_quarantine_target_id\n        AND NEW.expected_client_order_id IS OLD.expected_client_order_id AND NEW.client_order_id_scheme IS OLD.client_order_id_scheme\n        AND NEW.client_order_id_scheme_version IS OLD.client_order_id_scheme_version AND NEW.identity_source_type IS OLD.identity_source_type\n        AND NEW.identity_source_id IS OLD.identity_source_id\n    )\n    BEGIN SELECT RAISE(ABORT, 'validation_revision may only advance by exactly one, alone, in a pure bump statement'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_entry_reservation_validation_revision_bump\n    AFTER UPDATE ON entry_reservations\n    WHEN NEW.validation_revision IS OLD.validation_revision\n    BEGIN UPDATE entry_reservations SET validation_revision = OLD.validation_revision + 1 WHERE entry_reservation_id = NEW.entry_reservation_id; END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_insert_shape\n    BEFORE INSERT ON close_reservations\n    WHEN NOT (\n        (NEW.state = 'RESERVED' AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL\n         AND NEW.safety_authorization_id IS NULL AND NEW.consumption_evidence_id IS NULL\n         AND NEW.permanently_quarantined_at IS NULL AND NEW.permanent_quarantine_target_id IS NULL AND NEW.validation_revision = 0\n         AND NEW.expected_client_order_id IS NULL AND NEW.client_order_id_scheme IS NULL\n         AND NEW.client_order_id_scheme_version IS NULL AND NEW.identity_source_type IS NULL AND NEW.identity_source_id IS NULL\n         AND NEW.reservation_kind IN ('strategy_exit','pending_entry_partial_close')\n         AND NOT EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE'))\n        OR\n        (NEW.state = 'RESERVED' AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL\n         AND NEW.consumption_evidence_id IS NULL AND NEW.permanently_quarantined_at IS NULL AND NEW.permanent_quarantine_target_id IS NULL\n         AND NEW.validation_revision = 0\n         AND NEW.expected_client_order_id IS NULL AND NEW.client_order_id_scheme IS NULL\n         AND NEW.client_order_id_scheme_version IS NULL AND NEW.identity_source_type IS NULL AND NEW.identity_source_id IS NULL\n         AND NEW.safety_authorization_id IS NOT NULL\n         AND EXISTS (\n             SELECT 1 FROM hold_safety_authorizations hsa\n             JOIN trigger_integrity_holds h ON h.hold_id = hsa.hold_id\n             WHERE hsa.safety_authorization_id = NEW.safety_authorization_id\n               AND hsa.state = 'AUTHORIZED' AND hsa.linked_close_reservation_id IS NULL\n               AND (hsa.expires_at IS NULL OR hsa.expires_at > (CAST(strftime('%s','now') AS INTEGER) * 1000000))\n               AND h.state = 'ACTIVE'\n               AND hsa.trigger_key = NEW.trigger_key AND hsa.position_episode_id = NEW.position_episode_id\n               AND hsa.strategy_id = NEW.strategy_id AND hsa.symbol = NEW.symbol\n               AND NEW.granted_quantity <= hsa.max_authorized_quantity\n               AND ((hsa.purpose = 'protective_stop_restoration' AND NEW.reservation_kind = 'protective_stop' AND hsa.order_type IN ('stop','stop_limit'))\n                    OR (hsa.purpose = 'emergency_exit' AND NEW.reservation_kind IN ('daily_loss_liquidation','drawdown_liquidation') AND hsa.order_type IN ('stop','stop_limit')))\n         ))\n    )\n    BEGIN SELECT RAISE(ABORT, 'close reservation insertion requires either no active hold, or a fully matching unlinked unexpired safety authorization -- with no claim, quarantine, or identity fields set'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_state_transition\n    BEFORE UPDATE OF state ON close_reservations\n    WHEN NOT (\n        NEW.state = OLD.state\n        OR (OLD.state = 'RESERVED' AND NEW.state = 'CLAIMED')\n        OR (OLD.state = 'RESERVED' AND NEW.state = 'RELEASED'\n            AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL\n            AND NEW.release_reason IN ('parent_hold_resolved_authorization_expired','authorization_expired_before_dispatch','verified_safety_quantity_became_zero','operator_abandonment','migration_anomaly_quarantined'))\n    )\n    BEGIN SELECT RAISE(ABORT, 'illegal close reservation state transition'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_safety_authorization_id_immutable\n    BEFORE UPDATE OF safety_authorization_id ON close_reservations\n    WHEN NEW.safety_authorization_id IS NOT OLD.safety_authorization_id\n    BEGIN SELECT RAISE(ABORT, 'safety_authorization_id is immutable after insertion'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_core_identity_immutable\n    BEFORE UPDATE ON close_reservations\n    WHEN NEW.close_reservation_id IS NOT OLD.close_reservation_id OR NEW.trigger_key IS NOT OLD.trigger_key\n      OR NEW.strategy_id IS NOT OLD.strategy_id OR NEW.symbol IS NOT OLD.symbol OR NEW.position_episode_id IS NOT OLD.position_episode_id\n      OR NEW.reservation_kind IS NOT OLD.reservation_kind OR NEW.parent_entry_reservation_id IS NOT OLD.parent_entry_reservation_id\n      OR NEW.originating_contingent_authorization_id IS NOT OLD.originating_contingent_authorization_id\n    BEGIN SELECT RAISE(ABORT, 'close reservation core identity and source-selector fields are immutable'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_link_safety_authorization\n    AFTER INSERT ON close_reservations\n    WHEN NEW.safety_authorization_id IS NOT NULL\n    BEGIN\n        UPDATE hold_safety_authorizations\n        SET linked_close_reservation_id = NEW.close_reservation_id\n        WHERE safety_authorization_id = NEW.safety_authorization_id\n          AND state = 'AUTHORIZED' AND linked_close_reservation_id IS NULL\n          AND trigger_key = NEW.trigger_key AND position_episode_id = NEW.position_episode_id\n          AND strategy_id = NEW.strategy_id AND symbol = NEW.symbol AND quantity_scale = NEW.quantity_scale\n          AND EXISTS (SELECT 1 FROM close_reservations cr2 WHERE cr2.close_reservation_id = NEW.close_reservation_id\n                      AND cr2.state = 'RESERVED' AND cr2.claimed_client_order_id IS NULL AND cr2.claimed_at IS NULL\n                      AND cr2.safety_authorization_id = hold_safety_authorizations.safety_authorization_id);\n        SELECT RAISE(ABORT, 'safety authorization linkage failed: reciprocal verification did not hold') WHERE (SELECT changes()) = 0;\n    END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_claim_atomicity\n    BEFORE UPDATE OF claimed_client_order_id, claimed_at, state ON close_reservations\n    WHEN NOT (\n        (NEW.claimed_client_order_id IS OLD.claimed_client_order_id AND NEW.claimed_at IS OLD.claimed_at)\n        OR (OLD.claimed_client_order_id IS NULL AND OLD.claimed_at IS NULL AND OLD.state = 'RESERVED'\n            AND OLD.expected_client_order_id IS NOT NULL\n            AND NEW.claimed_client_order_id IS OLD.expected_client_order_id\n            AND NEW.claimed_at IS NOT NULL AND NEW.state = 'CLAIMED')\n    )\n    BEGIN SELECT RAISE(ABORT, 'claim fields must be set together, exactly once, matching a non-null expected_client_order_id'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_claim_immutable_after_set\n    BEFORE UPDATE ON close_reservations\n    WHEN OLD.claimed_client_order_id IS NOT NULL\n      AND (NEW.claimed_client_order_id IS NOT OLD.claimed_client_order_id OR NEW.claimed_at IS NOT OLD.claimed_at)\n    BEGIN SELECT RAISE(ABORT, 'claimed client-order identity and authorization timestamp are immutable once set'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_claim_gate\n    BEFORE UPDATE OF state ON close_reservations\n    WHEN NEW.state = 'CLAIMED' AND OLD.state = 'RESERVED'\n    BEGIN\n        SELECT RAISE(ABORT, 'ordinary close reservation blocked: an ACTIVE hold exists for this trigger')\n        WHERE NEW.safety_authorization_id IS NULL\n          AND EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE');\n\n        SELECT RAISE(ABORT, 'safety-authorized claim failed full verification')\n        WHERE NEW.safety_authorization_id IS NOT NULL\n          AND NOT EXISTS (\n              SELECT 1 FROM hold_safety_authorizations hsa\n              JOIN trigger_integrity_holds h ON h.hold_id = hsa.hold_id\n              JOIN safety_consumption_evidence sce ON sce.consumption_evidence_id = NEW.consumption_evidence_id\n              WHERE hsa.safety_authorization_id = NEW.safety_authorization_id\n                AND h.state = 'ACTIVE'\n                AND hsa.state = 'AUTHORIZED' AND hsa.linked_close_reservation_id = NEW.close_reservation_id\n                AND (hsa.expires_at IS NULL OR hsa.expires_at > NEW.claimed_at)\n                AND hsa.trigger_key = NEW.trigger_key AND hsa.position_episode_id = NEW.position_episode_id\n                AND hsa.strategy_id = NEW.strategy_id AND hsa.symbol = NEW.symbol\n                AND hsa.quantity_scale = NEW.quantity_scale AND hsa.quantity_scale = sce.quantity_scale\n                AND hsa.quantity_increment_scaled = sce.quantity_increment_scaled\n                AND NEW.granted_quantity % hsa.quantity_increment_scaled = 0\n                AND ((hsa.purpose = 'protective_stop_restoration' AND NEW.reservation_kind = 'protective_stop')\n                     OR (hsa.purpose = 'emergency_exit' AND NEW.reservation_kind IN ('daily_loss_liquidation','drawdown_liquidation')))\n                AND sce.safety_authorization_id = hsa.safety_authorization_id\n                AND sce.linked_close_reservation_id = NEW.close_reservation_id\n                AND sce.verifier_status = 'VERIFIED' AND sce.consumed_by_close_reservation_id IS NULL\n                AND sce.instrument_policy_hash = hsa.instrument_policy_hash\n                AND sce.final_quantized_quantity = NEW.granted_quantity\n                AND sce.computed_at <= NEW.claimed_at AND sce.valid_until_at > NEW.claimed_at\n                AND hsa.expected_client_order_id IS NOT NULL\n                AND NEW.expected_client_order_id IS NOT NULL\n                AND NEW.claimed_client_order_id IS NOT NULL\n                AND NEW.claimed_client_order_id IS NEW.expected_client_order_id\n                AND NEW.claimed_client_order_id IS hsa.expected_client_order_id\n          );\n    END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_claimed_at_not_materially_skewed\n    BEFORE UPDATE OF state ON close_reservations\n    WHEN NEW.state = 'CLAIMED' AND OLD.state = 'RESERVED'\n      AND (NEW.claimed_at < (CAST(strftime('%s','now') AS INTEGER) * 1000000) - 5000000\n           OR NEW.claimed_at > (CAST(strftime('%s','now') AS INTEGER) * 1000000) + 5000000)\n    BEGIN SELECT RAISE(ABORT, 'claimed_at deviates materially from the database current time'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_consumption_evidence_null_at_insertion\n    BEFORE INSERT ON close_reservations\n    WHEN NEW.consumption_evidence_id IS NOT NULL\n    BEGIN SELECT RAISE(ABORT, 'ordinary/new close reservations must not carry consumption evidence at insertion'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_consumption_evidence_shape\n    BEFORE UPDATE OF consumption_evidence_id ON close_reservations\n    WHEN NOT (\n        NEW.consumption_evidence_id IS OLD.consumption_evidence_id\n        OR (NEW.safety_authorization_id IS NOT NULL AND OLD.consumption_evidence_id IS NULL AND OLD.state = 'RESERVED'\n            AND NEW.consumption_evidence_id IS NOT NULL AND NEW.state = 'CLAIMED'\n            AND EXISTS (SELECT 1 FROM safety_consumption_evidence sce WHERE sce.consumption_evidence_id = NEW.consumption_evidence_id\n                        AND sce.safety_authorization_id = NEW.safety_authorization_id AND sce.linked_close_reservation_id = NEW.close_reservation_id))\n    )\n    BEGIN SELECT RAISE(ABORT, 'consumption_evidence_id may only be set once, exactly at safety claim, referencing matching evidence'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_claim_consumes_safety_authorization\n    AFTER UPDATE OF state ON close_reservations\n    WHEN NEW.state = 'CLAIMED' AND OLD.state = 'RESERVED' AND NEW.safety_authorization_id IS NOT NULL\n    BEGIN\n        UPDATE hold_safety_authorizations SET state = 'CONSUMED', consumed_close_reservation_id = NEW.close_reservation_id,\n            consumed_client_order_id = NEW.claimed_client_order_id, consumed_at = NEW.claimed_at\n        WHERE safety_authorization_id = NEW.safety_authorization_id AND state = 'AUTHORIZED' AND linked_close_reservation_id = NEW.close_reservation_id;\n        SELECT RAISE(ABORT, 'safety authorization consumption failed: no matching AUTHORIZED, linked row') WHERE (SELECT changes()) = 0;\n\n        UPDATE safety_consumption_evidence SET consumed_by_close_reservation_id = NEW.close_reservation_id, consumed_at = NEW.claimed_at\n        WHERE consumption_evidence_id = NEW.consumption_evidence_id AND safety_authorization_id = NEW.safety_authorization_id\n          AND linked_close_reservation_id = NEW.close_reservation_id AND verifier_status = 'VERIFIED' AND consumed_by_close_reservation_id IS NULL;\n        SELECT RAISE(ABORT, 'consumption evidence linkage failed: exact evidence row not found or already consumed') WHERE (SELECT changes()) = 0;\n    END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_expected_client_order_id_assignment\n    BEFORE UPDATE OF expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, identity_source_type, identity_source_id\n    ON close_reservations\n    WHEN NOT (\n        (NEW.expected_client_order_id IS OLD.expected_client_order_id AND NEW.client_order_id_scheme IS OLD.client_order_id_scheme\n         AND NEW.client_order_id_scheme_version IS OLD.client_order_id_scheme_version AND NEW.identity_source_type IS OLD.identity_source_type\n         AND NEW.identity_source_id IS OLD.identity_source_id)\n        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'\n            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL\n            AND OLD.reservation_kind = 'strategy_exit' AND OLD.safety_authorization_id IS NULL\n            AND NEW.client_order_id_scheme = 'strategy_signal_v1' AND NEW.client_order_id_scheme_version = 1\n            AND NEW.identity_source_type = 'trigger_signal_envelope' AND NEW.identity_source_id = NEW.trigger_key\n            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0\n            AND EXISTS (SELECT 1 FROM trigger_signal_envelopes e WHERE e.trigger_key = NEW.identity_source_id\n                        AND e.strategy_id = NEW.strategy_id AND e.symbol = NEW.symbol))\n        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'\n            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL\n            AND OLD.reservation_kind = 'pending_entry_partial_close' AND OLD.safety_authorization_id IS NULL\n            AND OLD.parent_entry_reservation_id IS NOT NULL\n            AND NEW.client_order_id_scheme = 'strategy_signal_v1' AND NEW.client_order_id_scheme_version = 1\n            AND NEW.identity_source_type = 'trigger_signal_envelope'\n            AND NEW.identity_source_id = (SELECT trigger_key FROM entry_reservations WHERE entry_reservation_id = OLD.parent_entry_reservation_id)\n            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0\n            AND EXISTS (SELECT 1 FROM entry_reservations p JOIN trigger_signal_envelopes e ON e.trigger_key = p.trigger_key\n                        WHERE p.entry_reservation_id = OLD.parent_entry_reservation_id\n                          AND p.strategy_id = OLD.strategy_id AND p.symbol = OLD.symbol))\n        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'\n            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL\n            AND OLD.safety_authorization_id IS NOT NULL\n            AND NEW.client_order_id_scheme = 'safety_authorization_v1' AND NEW.client_order_id_scheme_version = 1\n            AND NEW.identity_source_type = 'safety_authorization' AND NEW.identity_source_id = OLD.safety_authorization_id\n            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0\n            AND EXISTS (SELECT 1 FROM hold_safety_authorizations hsa\n                        WHERE hsa.safety_authorization_id = OLD.safety_authorization_id\n                          AND hsa.linked_close_reservation_id = OLD.close_reservation_id\n                          AND hsa.expected_client_order_id = NEW.expected_client_order_id))\n    )\n    BEGIN SELECT RAISE(ABORT, 'expected client-order identity may only be assigned once, while RESERVED/unclaimed/unquarantined/linked-if-safety, bound to its exact source, never combined with a state change'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_validation_revision_guard\n    BEFORE UPDATE OF validation_revision ON close_reservations\n    WHEN NOT (\n        NEW.validation_revision = OLD.validation_revision + 1\n        AND NEW.close_reservation_id IS OLD.close_reservation_id AND NEW.trigger_key IS OLD.trigger_key\n        AND NEW.position_episode_id IS OLD.position_episode_id AND NEW.parent_entry_reservation_id IS OLD.parent_entry_reservation_id\n        AND NEW.originating_contingent_authorization_id IS OLD.originating_contingent_authorization_id AND NEW.reservation_kind IS OLD.reservation_kind\n        AND NEW.strategy_id IS OLD.strategy_id AND NEW.symbol IS OLD.symbol AND NEW.quantity_scale IS OLD.quantity_scale\n        AND NEW.price_scale IS OLD.price_scale AND NEW.requested_quantity IS OLD.requested_quantity AND NEW.granted_quantity IS OLD.granted_quantity\n        AND NEW.filled_quantity IS OLD.filled_quantity AND NEW.remaining_quantity IS OLD.remaining_quantity AND NEW.released_quantity IS OLD.released_quantity\n        AND NEW.state IS OLD.state AND NEW.claimed_client_order_id IS OLD.claimed_client_order_id\n        AND NEW.supersedes_close_reservation_id IS OLD.supersedes_close_reservation_id AND NEW.created_at IS OLD.created_at\n        AND NEW.expires_at IS OLD.expires_at AND NEW.released_at IS OLD.released_at AND NEW.release_reason IS OLD.release_reason\n        AND NEW.claimed_at IS OLD.claimed_at AND NEW.safety_authorization_id IS OLD.safety_authorization_id\n        AND NEW.consumption_evidence_id IS OLD.consumption_evidence_id AND NEW.permanently_quarantined_at IS OLD.permanently_quarantined_at\n        AND NEW.permanent_quarantine_target_id IS OLD.permanent_quarantine_target_id\n        AND NEW.expected_client_order_id IS OLD.expected_client_order_id AND NEW.client_order_id_scheme IS OLD.client_order_id_scheme\n        AND NEW.client_order_id_scheme_version IS OLD.client_order_id_scheme_version AND NEW.identity_source_type IS OLD.identity_source_type\n        AND NEW.identity_source_id IS OLD.identity_source_id\n    )\n    BEGIN SELECT RAISE(ABORT, 'validation_revision may only advance by exactly one, alone, in a pure bump statement'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_validation_revision_bump\n    AFTER UPDATE ON close_reservations\n    WHEN NEW.validation_revision IS OLD.validation_revision\n    BEGIN UPDATE close_reservations SET validation_revision = OLD.validation_revision + 1 WHERE close_reservation_id = NEW.close_reservation_id; END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_safety_authorization_insert_shape\n    BEFORE INSERT ON hold_safety_authorizations\n    WHEN NOT (NEW.state = 'AUTHORIZED' AND NEW.linked_close_reservation_id IS NULL AND NEW.consumed_close_reservation_id IS NULL\n              AND NEW.consumed_client_order_id IS NULL AND NEW.consumed_at IS NULL AND NEW.expired_at IS NULL AND NEW.expiration_reason IS NULL)\n    BEGIN SELECT RAISE(ABORT, 'safety authorizations must be inserted as AUTHORIZED with no linkage or consumption metadata'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_safety_authorization_creation_relationships\n    BEFORE INSERT ON hold_safety_authorizations\n    WHEN NOT (\n        EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE hold_id = NEW.hold_id AND state = 'ACTIVE' AND trigger_key = NEW.trigger_key)\n        AND EXISTS (SELECT 1 FROM position_episodes WHERE position_episode_id = NEW.position_episode_id AND strategy_id = NEW.strategy_id AND symbol = NEW.symbol AND state = 'OPEN')\n        AND NEW.initial_unprotected_quantity > 0 AND NEW.max_authorized_quantity > 0 AND NEW.max_authorized_quantity <= NEW.initial_unprotected_quantity\n        AND NEW.quantity_increment_scaled > 0 AND NEW.max_authorized_quantity % NEW.quantity_increment_scaled = 0\n        AND NOT EXISTS (SELECT 1 FROM hold_safety_authorizations existing WHERE existing.position_episode_id = NEW.position_episode_id AND existing.state = 'AUTHORIZED')\n    )\n    BEGIN SELECT RAISE(ABORT, 'safety authorization creation failed relational/shape validation'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_safety_authorization_state_transition\n    BEFORE UPDATE OF state ON hold_safety_authorizations\n    WHEN NOT (NEW.state = OLD.state OR (OLD.state = 'AUTHORIZED' AND NEW.state = 'CONSUMED') OR (OLD.state = 'AUTHORIZED' AND NEW.state = 'EXPIRED'))\n    BEGIN SELECT RAISE(ABORT, 'illegal safety authorization state transition'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_safety_authorization_identity_immutable\n    BEFORE UPDATE ON hold_safety_authorizations\n    WHEN NEW.safety_authorization_id IS NOT OLD.safety_authorization_id OR NEW.hold_id IS NOT OLD.hold_id OR NEW.trigger_key IS NOT OLD.trigger_key\n      OR NEW.position_episode_id IS NOT OLD.position_episode_id OR NEW.strategy_id IS NOT OLD.strategy_id OR NEW.symbol IS NOT OLD.symbol\n      OR NEW.side IS NOT OLD.side OR NEW.order_type IS NOT OLD.order_type OR NEW.purpose IS NOT OLD.purpose\n      OR NEW.quantity_scale IS NOT OLD.quantity_scale OR NEW.quantity_increment_scaled IS NOT OLD.quantity_increment_scaled\n      OR NEW.instrument_policy_hash IS NOT OLD.instrument_policy_hash OR NEW.initial_unprotected_quantity IS NOT OLD.initial_unprotected_quantity\n      OR NEW.max_authorized_quantity IS NOT OLD.max_authorized_quantity OR NEW.creation_evidence_json IS NOT OLD.creation_evidence_json\n      OR NEW.creation_evidence_hash IS NOT OLD.creation_evidence_hash OR NEW.authorized_at IS NOT OLD.authorized_at OR NEW.expires_at IS NOT OLD.expires_at\n      OR NEW.expected_client_order_id IS NOT OLD.expected_client_order_id OR NEW.client_order_id_scheme IS NOT OLD.client_order_id_scheme\n      OR NEW.client_order_id_scheme_version IS NOT OLD.client_order_id_scheme_version\n    BEGIN SELECT RAISE(ABORT, 'safety authorization identity and authorization-basis fields are immutable'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_safety_authorization_terminal_immutable\n    BEFORE UPDATE ON hold_safety_authorizations\n    WHEN OLD.state IN ('CONSUMED','EXPIRED')\n      AND (NEW.state IS NOT OLD.state OR NEW.linked_close_reservation_id IS NOT OLD.linked_close_reservation_id\n           OR NEW.consumed_close_reservation_id IS NOT OLD.consumed_close_reservation_id OR NEW.consumed_client_order_id IS NOT OLD.consumed_client_order_id\n           OR NEW.consumed_at IS NOT OLD.consumed_at OR NEW.expired_at IS NOT OLD.expired_at OR NEW.expiration_reason IS NOT OLD.expiration_reason)\n    BEGIN SELECT RAISE(ABORT, 'terminal safety authorization row is fully immutable'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_safety_authorization_linkage_transition\n    BEFORE UPDATE OF linked_close_reservation_id ON hold_safety_authorizations\n    WHEN NOT (\n        NEW.linked_close_reservation_id IS OLD.linked_close_reservation_id\n        OR (OLD.linked_close_reservation_id IS NULL AND OLD.state = 'AUTHORIZED' AND OLD.consumed_close_reservation_id IS NULL AND OLD.expired_at IS NULL\n            AND NEW.linked_close_reservation_id IS NOT NULL\n            AND EXISTS (SELECT 1 FROM close_reservations cr WHERE cr.close_reservation_id = NEW.linked_close_reservation_id\n                        AND cr.safety_authorization_id = NEW.safety_authorization_id AND cr.state = 'RESERVED'\n                        AND cr.claimed_client_order_id IS NULL AND cr.claimed_at IS NULL\n                        AND cr.trigger_key = NEW.trigger_key AND cr.position_episode_id = NEW.position_episode_id\n                        AND cr.strategy_id = NEW.strategy_id AND cr.symbol = NEW.symbol)\n            AND NOT EXISTS (SELECT 1 FROM close_reservations cr2 WHERE cr2.safety_authorization_id = NEW.safety_authorization_id AND cr2.close_reservation_id != NEW.linked_close_reservation_id))\n    )\n    BEGIN SELECT RAISE(ABORT, 'illegal safety authorization linkage transition'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_safety_authorization_consumption_requires_matching_claim\n    BEFORE UPDATE OF state ON hold_safety_authorizations\n    WHEN NEW.state = 'CONSUMED' AND OLD.state = 'AUTHORIZED'\n      AND NOT EXISTS (SELECT 1 FROM close_reservations cr WHERE cr.close_reservation_id = NEW.consumed_close_reservation_id\n                      AND cr.state = 'CLAIMED' AND cr.claimed_client_order_id = NEW.consumed_client_order_id\n                      AND cr.claimed_at = NEW.consumed_at AND cr.safety_authorization_id = NEW.safety_authorization_id)\n    BEGIN SELECT RAISE(ABORT, 'authorization cannot be consumed without a matching CLAIMED reservation'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_safety_authorization_expiration_releases_reservation\n    AFTER UPDATE OF state ON hold_safety_authorizations\n    WHEN NEW.state = 'EXPIRED' AND OLD.state = 'AUTHORIZED' AND NEW.linked_close_reservation_id IS NOT NULL\n      AND EXISTS (SELECT 1 FROM close_reservations WHERE close_reservation_id = NEW.linked_close_reservation_id AND state = 'RESERVED')\n    BEGIN\n        UPDATE close_reservations SET state = 'RELEASED', released_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now'),\n            release_reason = CASE NEW.expiration_reason\n                WHEN 'parent_hold_resolved' THEN 'parent_hold_resolved_authorization_expired'\n                ELSE 'authorization_expired_before_dispatch' END\n        WHERE close_reservation_id = NEW.linked_close_reservation_id AND state = 'RESERVED';\n        SELECT RAISE(ABORT, 'authorization expired but linked reservation could not be released to match') WHERE (SELECT changes()) = 0;\n    END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_close_reservation_release_expires_linked_authorization\n    AFTER UPDATE OF state ON close_reservations\n    WHEN NEW.state = 'RELEASED' AND OLD.state = 'RESERVED' AND NEW.safety_authorization_id IS NOT NULL\n      AND EXISTS (SELECT 1 FROM hold_safety_authorizations WHERE safety_authorization_id = NEW.safety_authorization_id AND state = 'AUTHORIZED')\n    BEGIN\n        UPDATE hold_safety_authorizations SET state = 'EXPIRED', expired_at = NEW.released_at, expiration_reason = 'linked_reservation_released'\n        WHERE safety_authorization_id = NEW.safety_authorization_id AND state = 'AUTHORIZED' AND linked_close_reservation_id = NEW.close_reservation_id;\n        SELECT RAISE(ABORT, 'reservation released but linked authorization could not be expired to match') WHERE (SELECT changes()) = 0;\n    END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_safety_consumption_evidence_insert_shape\n    BEFORE INSERT ON safety_consumption_evidence\n    WHEN NEW.consumed_by_close_reservation_id IS NOT NULL OR NEW.consumed_at IS NOT NULL\n    BEGIN SELECT RAISE(ABORT, 'consumption evidence must be inserted unconsumed'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_safety_consumption_evidence_relational_compatibility\n    BEFORE INSERT ON safety_consumption_evidence\n    WHEN NOT EXISTS (SELECT 1 FROM hold_safety_authorizations hsa WHERE hsa.safety_authorization_id = NEW.safety_authorization_id\n        AND hsa.linked_close_reservation_id = NEW.linked_close_reservation_id AND hsa.instrument_policy_hash = NEW.instrument_policy_hash\n        AND hsa.quantity_scale = NEW.quantity_scale AND hsa.quantity_increment_scaled = NEW.quantity_increment_scaled AND hsa.max_authorized_quantity = NEW.authorization_maximum)\n    BEGIN SELECT RAISE(ABORT, 'consumption evidence does not match its authorization bound values'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_safety_consumption_evidence_reciprocal_consumption\n    BEFORE UPDATE OF consumed_by_close_reservation_id, consumed_at ON safety_consumption_evidence\n    WHEN NOT (\n        (NEW.consumed_by_close_reservation_id IS OLD.consumed_by_close_reservation_id AND NEW.consumed_at IS OLD.consumed_at)\n        OR (OLD.consumed_by_close_reservation_id IS NULL AND OLD.consumed_at IS NULL AND NEW.consumed_by_close_reservation_id IS NOT NULL AND NEW.consumed_at IS NOT NULL\n            AND EXISTS (SELECT 1 FROM close_reservations cr WHERE cr.close_reservation_id = NEW.consumed_by_close_reservation_id AND cr.state = 'CLAIMED'\n                        AND cr.consumption_evidence_id = NEW.consumption_evidence_id AND cr.safety_authorization_id = NEW.safety_authorization_id\n                        AND cr.close_reservation_id = NEW.linked_close_reservation_id AND cr.claimed_at = NEW.consumed_at)\n            AND NEW.final_quantized_quantity = (SELECT granted_quantity FROM close_reservations WHERE close_reservation_id = NEW.consumed_by_close_reservation_id))\n    )\n    BEGIN SELECT RAISE(ABORT, 'illegal safety consumption evidence consumption transition'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_hold_insert_shape\n    BEFORE INSERT ON trigger_integrity_holds\n    WHEN NOT (NEW.state = 'ACTIVE' AND NEW.resolved_at IS NULL AND NEW.resolved_by IS NULL AND NEW.resolution_detail_json IS NULL)\n    BEGIN SELECT RAISE(ABORT, 'holds must be inserted as ACTIVE with no resolution metadata'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_hold_core_fields_immutable\n    BEFORE UPDATE ON trigger_integrity_holds\n    WHEN NEW.hold_id IS NOT OLD.hold_id OR NEW.hold_type IS NOT OLD.hold_type OR NEW.trigger_key IS NOT OLD.trigger_key\n      OR NEW.observing_attempt_id IS NOT OLD.observing_attempt_id OR NEW.observed_terminal_evaluation_id IS NOT OLD.observed_terminal_evaluation_id\n      OR NEW.reason IS NOT OLD.reason OR NEW.detail_json IS NOT OLD.detail_json OR NEW.created_at IS NOT OLD.created_at\n    BEGIN SELECT RAISE(ABORT, 'hold identity and creation fields are immutable'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_hold_state_transition\n    BEFORE UPDATE OF state ON trigger_integrity_holds\n    WHEN NOT (NEW.state = OLD.state OR (OLD.state = 'ACTIVE' AND NEW.state = 'RESOLVED'))\n    BEGIN SELECT RAISE(ABORT, 'illegal hold state transition'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_hold_resolved_immutable\n    BEFORE UPDATE ON trigger_integrity_holds\n    WHEN OLD.state = 'RESOLVED'\n      AND (NEW.state IS NOT OLD.state OR NEW.resolved_at IS NOT OLD.resolved_at OR NEW.resolved_by IS NOT OLD.resolved_by OR NEW.resolution_detail_json IS NOT OLD.resolution_detail_json)\n    BEGIN SELECT RAISE(ABORT, 'resolved hold is fully immutable'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_hold_cannot_resolve_with_active_targets\n    BEFORE UPDATE OF state ON trigger_integrity_holds\n    WHEN NEW.state = 'RESOLVED' AND OLD.state = 'ACTIVE'\n      AND EXISTS (SELECT 1 FROM integrity_hold_targets WHERE hold_id = NEW.hold_id AND state = 'ACTIVE')\n    BEGIN SELECT RAISE(ABORT, 'cannot resolve hold while unresolved targets remain'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_hold_resolution_expires_orphaned_safety_authorizations\n    AFTER UPDATE OF state ON trigger_integrity_holds\n    WHEN NEW.state = 'RESOLVED' AND OLD.state = 'ACTIVE'\n    BEGIN\n        UPDATE hold_safety_authorizations SET state = 'EXPIRED', expired_at = NEW.resolved_at, expiration_reason = 'parent_hold_resolved'\n        WHERE hold_id = NEW.hold_id AND state = 'AUTHORIZED';\n    END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_hold_null_trigger_key_requires_archive_only_targets\n    BEFORE INSERT ON integrity_hold_targets\n    WHEN (SELECT trigger_key FROM trigger_integrity_holds WHERE hold_id = NEW.hold_id) IS NULL\n      AND NEW.target_table != 'migration_anomaly_archive'\n    BEGIN SELECT RAISE(ABORT, 'a hold with no resolvable trigger_key may only own migration_anomaly_archive targets'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_integrity_hold_target_insert_shape\n    BEFORE INSERT ON integrity_hold_targets\n    WHEN NOT (NEW.state = 'ACTIVE' AND NEW.resolution_outcome IS NULL AND NEW.repair_verification_id IS NULL AND NEW.resolved_at IS NULL AND NEW.resolved_by IS NULL AND NEW.resolution_detail_json IS NULL)\n    BEGIN SELECT RAISE(ABORT, 'integrity hold targets must be inserted as ACTIVE with no resolution metadata'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_integrity_hold_target_identity_immutable\n    BEFORE UPDATE ON integrity_hold_targets\n    WHEN NEW.target_id IS NOT OLD.target_id OR NEW.hold_id IS NOT OLD.hold_id OR NEW.target_table IS NOT OLD.target_table\n      OR NEW.target_row_id IS NOT OLD.target_row_id OR NEW.reason IS NOT OLD.reason OR NEW.detail_json IS NOT OLD.detail_json OR NEW.created_at IS NOT OLD.created_at\n    BEGIN SELECT RAISE(ABORT, 'integrity hold target identity and anomaly evidence are immutable'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_integrity_hold_target_state_transition\n    BEFORE UPDATE OF state ON integrity_hold_targets\n    WHEN NOT (NEW.state = OLD.state OR (OLD.state = 'ACTIVE' AND NEW.state = 'RESOLVED'))\n    BEGIN SELECT RAISE(ABORT, 'illegal integrity hold target state transition'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_integrity_target_repair_verification_selection\n    BEFORE UPDATE OF repair_verification_id, state ON integrity_hold_targets\n    WHEN NOT (\n        (NEW.repair_verification_id IS OLD.repair_verification_id AND NEW.state IS OLD.state)\n        OR (OLD.repair_verification_id IS NULL AND OLD.state = 'ACTIVE' AND NEW.repair_verification_id IS NOT NULL AND NEW.state = 'RESOLVED' AND NEW.resolution_outcome = 'REPAIRED'\n            AND EXISTS (SELECT 1 FROM integrity_target_repair_verifications v WHERE v.verification_id = NEW.repair_verification_id\n                        AND v.target_id = NEW.target_id AND v.target_table = NEW.target_table AND v.target_row_id = NEW.target_row_id AND v.result = 'VALID'\n                        AND NOT EXISTS (SELECT 1 FROM integrity_hold_targets other WHERE other.repair_verification_id = v.verification_id)\n                        AND ((NEW.target_table = 'entry_reservations' AND v.observed_validation_revision = (SELECT validation_revision FROM entry_reservations WHERE entry_reservation_id = NEW.target_row_id))\n                             OR (NEW.target_table = 'close_reservations' AND v.observed_validation_revision = (SELECT validation_revision FROM close_reservations WHERE close_reservation_id = NEW.target_row_id)))))\n        OR (OLD.repair_verification_id IS NULL AND NEW.repair_verification_id IS NULL AND OLD.state = 'ACTIVE' AND NEW.state = 'RESOLVED' AND NEW.resolution_outcome = 'PERMANENTLY_QUARANTINED')\n    )\n    BEGIN SELECT RAISE(ABORT, 'illegal repair-verification selection or resolution shape'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_integrity_target_permanent_quarantine_precondition\n    BEFORE UPDATE OF state ON integrity_hold_targets\n    WHEN NEW.state = 'RESOLVED' AND NEW.resolution_outcome = 'PERMANENTLY_QUARANTINED' AND OLD.state = 'ACTIVE'\n      AND NOT (\n          (NEW.target_table = 'entry_reservations' AND EXISTS (SELECT 1 FROM entry_reservations WHERE entry_reservation_id = NEW.target_row_id AND permanently_quarantined_at IS NULL AND permanent_quarantine_target_id IS NULL))\n          OR (NEW.target_table = 'close_reservations' AND EXISTS (SELECT 1 FROM close_reservations WHERE close_reservation_id = NEW.target_row_id AND permanently_quarantined_at IS NULL AND permanent_quarantine_target_id IS NULL))\n          OR (NEW.target_table = 'migration_anomaly_archive' AND EXISTS (SELECT 1 FROM migration_anomaly_archive WHERE archive_id = NEW.target_row_id))\n      )\n    BEGIN SELECT RAISE(ABORT, 'target row does not exist, is already quarantined, or (for archive targets) is missing'); END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_integrity_target_permanent_quarantine_marks_entry_reservation\n    AFTER UPDATE OF state ON integrity_hold_targets\n    WHEN NEW.state = 'RESOLVED' AND OLD.state = 'ACTIVE' AND NEW.resolution_outcome = 'PERMANENTLY_QUARANTINED' AND NEW.target_table = 'entry_reservations'\n    BEGIN\n        UPDATE entry_reservations SET permanently_quarantined_at = NEW.resolved_at, permanent_quarantine_target_id = NEW.target_id\n        WHERE entry_reservation_id = NEW.target_row_id AND permanently_quarantined_at IS NULL AND permanent_quarantine_target_id IS NULL;\n        SELECT RAISE(ABORT, 'permanent quarantine marking failed: reservation not found or already quarantined') WHERE (SELECT changes()) = 0;\n    END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_integrity_target_permanent_quarantine_marks_close_reservation\n    AFTER UPDATE OF state ON integrity_hold_targets\n    WHEN NEW.state = 'RESOLVED' AND OLD.state = 'ACTIVE' AND NEW.resolution_outcome = 'PERMANENTLY_QUARANTINED' AND NEW.target_table = 'close_reservations'\n    BEGIN\n        UPDATE close_reservations SET permanently_quarantined_at = NEW.resolved_at, permanent_quarantine_target_id = NEW.target_id\n        WHERE close_reservation_id = NEW.target_row_id AND permanently_quarantined_at IS NULL AND permanent_quarantine_target_id IS NULL;\n        SELECT RAISE(ABORT, 'permanent quarantine marking failed: reservation not found or already quarantined') WHERE (SELECT changes()) = 0;\n    END\n    ",  # noqa: E501
    "\n    CREATE TRIGGER trg_integrity_hold_target_terminal_immutable\n    BEFORE UPDATE ON integrity_hold_targets\n    WHEN OLD.state = 'RESOLVED'\n      AND (NEW.state IS NOT OLD.state OR NEW.resolution_outcome IS NOT OLD.resolution_outcome OR NEW.repair_verification_id IS NOT OLD.repair_verification_id\n           OR NEW.resolved_at IS NOT OLD.resolved_at OR NEW.resolved_by IS NOT OLD.resolved_by OR NEW.resolution_detail_json IS NOT OLD.resolution_detail_json)\n    BEGIN SELECT RAISE(ABORT, 'resolved integrity hold target is fully immutable'); END\n    ",  # noqa: E501
    "CREATE TRIGGER trg_migration_anomaly_archive_immutable BEFORE UPDATE ON migration_anomaly_archive BEGIN SELECT RAISE(ABORT, 'migration anomaly archive rows are append-only'); END",  # noqa: E501
    "CREATE TRIGGER trg_migration_anomaly_archive_no_delete BEFORE DELETE ON migration_anomaly_archive BEGIN SELECT RAISE(ABORT, 'migration anomaly archive rows are append-only'); END",  # noqa: E501
    "\n    CREATE TRIGGER trg_repair_verification_insert_requires_active_target\n    BEFORE INSERT ON integrity_target_repair_verifications\n    WHEN NOT (\n        EXISTS (SELECT 1 FROM integrity_hold_targets t WHERE t.target_id = NEW.target_id AND t.state = 'ACTIVE' AND t.target_table = NEW.target_table AND t.target_row_id = NEW.target_row_id)\n        AND ((NEW.target_table = 'entry_reservations' AND NEW.observed_validation_revision = (SELECT validation_revision FROM entry_reservations WHERE entry_reservation_id = NEW.target_row_id))\n             OR (NEW.target_table = 'close_reservations' AND NEW.observed_validation_revision = (SELECT validation_revision FROM close_reservations WHERE close_reservation_id = NEW.target_row_id)))\n    )\n    BEGIN SELECT RAISE(ABORT, 'repair verification requires an ACTIVE, matching target and an accurate current revision'); END\n    ",  # noqa: E501
    "CREATE TRIGGER trg_repair_verification_immutable BEFORE UPDATE ON integrity_target_repair_verifications BEGIN SELECT RAISE(ABORT, 'repair verification rows are append-only'); END",  # noqa: E501
    "CREATE TRIGGER trg_repair_verification_no_delete BEFORE DELETE ON integrity_target_repair_verifications BEGIN SELECT RAISE(ABORT, 'repair verification rows are append-only'); END",  # noqa: E501
]

SUPERSEDED_TRIGGER_NAMES: set[str] = {
    "trg_close_reservation_safety_reservation_kind_immutable",
    "trg_integrity_target_permanent_quarantine_precondition_close_only",
    "trg_integrity_target_permanent_quarantine_precondition_entry_only",
    "trg_migration_orphan_anchor_seed",
}

EXPECTED_NEW_TABLES: set[str] = {
    "hold_safety_authorizations",
    "integrity_hold_targets",
    "integrity_target_repair_verifications",
    "migration_anomaly_archive",
    "risk_evaluation_attempts",
    "risk_evaluation_evidence",
    "risk_policy_snapshots",
    "safety_consumption_evidence",
    "schema_migrations",
    "trigger_integrity_holds",
    "trigger_signal_envelopes",
}

EXPECTED_ENTRY_RESERVATIONS_COLUMNS: set[str] = {
    "claimed_at",
    "claimed_client_order_id",
    "client_order_id_scheme",
    "client_order_id_scheme_version",
    "created_at",
    "entry_reservation_id",
    "expected_client_order_id",
    "expires_at",
    "filled_quantity",
    "identity_source_id",
    "identity_source_type",
    "max_limit_price",
    "money_scale",
    "original_notional",
    "original_quantity",
    "original_risk_amount",
    "permanent_quarantine_target_id",
    "permanently_quarantined_at",
    "position_episode_id",
    "price_scale",
    "quantity_scale",
    "release_reason",
    "released_at",
    "released_quantity",
    "remaining_quantity",
    "state",
    "strategy_id",
    "symbol",
    "trigger_key",
    "validation_revision",
}

EXPECTED_CLOSE_RESERVATIONS_COLUMNS: set[str] = {
    "claimed_at",
    "claimed_client_order_id",
    "client_order_id_scheme",
    "client_order_id_scheme_version",
    "close_reservation_id",
    "consumption_evidence_id",
    "created_at",
    "expected_client_order_id",
    "expires_at",
    "filled_quantity",
    "granted_quantity",
    "identity_source_id",
    "identity_source_type",
    "originating_contingent_authorization_id",
    "parent_entry_reservation_id",
    "permanent_quarantine_target_id",
    "permanently_quarantined_at",
    "position_episode_id",
    "price_scale",
    "quantity_scale",
    "release_reason",
    "released_at",
    "released_quantity",
    "remaining_quantity",
    "requested_quantity",
    "reservation_kind",
    "safety_authorization_id",
    "state",
    "strategy_id",
    "supersedes_close_reservation_id",
    "symbol",
    "trigger_key",
    "validation_revision",
}

EXPECTED_POSITION_EPISODES_COLUMNS: set[str] = {
    "opening_entry_reservation_id",
    "opening_fill_id",
}


PHASE_7B_SHARED_TABLE_REQUIRED_COLUMNS: dict[str, set[str]] = {
    "entry_reservations": {
        "claimed_at",
        "permanently_quarantined_at",
        "permanent_quarantine_target_id",
        "validation_revision",
        "expected_client_order_id",
        "client_order_id_scheme",
        "client_order_id_scheme_version",
        "identity_source_type",
        "identity_source_id",
    },
    "close_reservations": {
        "claimed_at",
        "safety_authorization_id",
        "consumption_evidence_id",
        "permanently_quarantined_at",
        "permanent_quarantine_target_id",
        "validation_revision",
        "expected_client_order_id",
        "client_order_id_scheme",
        "client_order_id_scheme_version",
        "identity_source_type",
        "identity_source_id",
    },
    "position_episodes": EXPECTED_POSITION_EPISODES_COLUMNS,
}


def owned_trigger_names() -> set[str]:
    names = set()
    for stmt in TRIGGER_DDL:
        s = stmt.strip()
        if not s.startswith("CREATE TRIGGER"):
            continue
        names.add(s.split()[2])
    return names


def owned_index_names() -> set[str]:
    names = set()
    for stmt in NEW_TABLE_DDL + TRIGGER_DDL:
        s = stmt.strip()
        if s.startswith("CREATE UNIQUE INDEX") or s.startswith("CREATE INDEX"):
            tokens = s.split()
            idx = tokens.index("INDEX") + 1
            if tokens[idx : idx + 3] == ["IF", "NOT", "EXISTS"]:
                idx += 3
            names.add(tokens[idx])
    return names


EXPECTED_ACTIVE_TRIGGERS: set[str] = owned_trigger_names()
EXPECTED_INDEXES: set[str] = owned_index_names()

MIGRATION_CHECKSUM: str = hashlib.sha256(
    "\n".join(
        NEW_TABLE_DDL
        + ADDITIVE_COLUMN_DDL
        + [FINAL_ENTRY_RESERVATIONS_DDL, FINAL_CLOSE_RESERVATIONS_DDL]
        + TRIGGER_DDL
    ).encode("utf-8")
).hexdigest()


# ---------------------------------------------------------------------------
# phase_7b_v2 (Phase 7C remediation, additive) — module docstring's
# "Phase 7C remediation, 2026-08-02 (IMPORTANT 3 fix)" paragraph.
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V2 = "phase_7b_v2"

# hold_safety_authorizations cannot gain a new CHECK constraint via ALTER
# TABLE — SQLite has no such statement — so it is rebuilt: a new table with
# the corrected DDL, every real existing row copied in, the old table
# dropped (which also drops its own unique partial index and every trigger
# created directly ON it), then the new table renamed into place and both
# recreated. Reusing the exact statement text already in NEW_TABLE_DDL/
# TRIGGER_DDL (never hand-copied) is what makes this rebuild — and
# MIGRATION_CHECKSUM_V2 below — drift-detectable against any future edit to
# those triggers' or that index's own source of truth.
_V2_REBUILD_TABLE_NAME = "hold_safety_authorizations_v2next"

V2_HOLD_SAFETY_AUTHORIZATIONS_REBUILD_TABLE_DDL: str = (
    "\n    CREATE TABLE "
    + _V2_REBUILD_TABLE_NAME
    + " (\n        safety_authorization_id TEXT PRIMARY KEY, hold_id TEXT NOT NULL REFERENCES trigger_integrity_holds(hold_id),\n        trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key), position_episode_id TEXT NOT NULL REFERENCES position_episodes(position_episode_id),\n        strategy_id TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL CHECK (side = 'sell'),\n        order_type TEXT NOT NULL CHECK (order_type IN ('stop','stop_limit')),\n        purpose TEXT NOT NULL CHECK (purpose IN ('protective_stop_restoration','emergency_exit')),\n        quantity_scale INTEGER NOT NULL, quantity_increment_scaled INTEGER NOT NULL CHECK (quantity_increment_scaled > 0),\n        instrument_policy_hash TEXT NOT NULL,\n        initial_unprotected_quantity INTEGER NOT NULL CHECK (initial_unprotected_quantity > 0),\n        max_authorized_quantity INTEGER NOT NULL CHECK (max_authorized_quantity > 0),\n        creation_evidence_json TEXT NOT NULL CHECK (json_valid(creation_evidence_json)), creation_evidence_hash TEXT NOT NULL,\n        expected_client_order_id TEXT NOT NULL CHECK (length(expected_client_order_id) > 0),\n        client_order_id_scheme TEXT NOT NULL CHECK (client_order_id_scheme = 'safety_authorization_v1'),\n        client_order_id_scheme_version INTEGER NOT NULL CHECK (client_order_id_scheme_version = 1),\n        authorized_at INTEGER NOT NULL, expires_at INTEGER,\n        linked_close_reservation_id TEXT UNIQUE REFERENCES close_reservations(close_reservation_id),\n        consumed_close_reservation_id TEXT UNIQUE REFERENCES close_reservations(close_reservation_id),\n        consumed_client_order_id TEXT UNIQUE REFERENCES orders(client_order_id), consumed_at INTEGER,\n        expired_at INTEGER, expiration_reason TEXT,\n        state TEXT NOT NULL CHECK (state IN ('AUTHORIZED','CONSUMED','EXPIRED')),\n        CHECK (max_authorized_quantity <= initial_unprotected_quantity), CHECK (expires_at IS NULL OR expires_at > authorized_at),\n        CHECK (max_authorized_quantity % quantity_increment_scaled = 0),\n        CHECK (typeof(authorized_at) = 'integer' AND authorized_at BETWEEN 1577836800000000 AND 4102444800000000),\n        CHECK (expires_at IS NULL OR (typeof(expires_at) = 'integer' AND expires_at BETWEEN 1577836800000000 AND 4102444800000000)),\n        CHECK (expired_at IS NULL OR (typeof(expired_at) = 'integer' AND expired_at BETWEEN 1577836800000000 AND 4102444800000000)),\n        CHECK (\n            (state = 'AUTHORIZED' AND consumed_close_reservation_id IS NULL AND consumed_client_order_id IS NULL AND consumed_at IS NULL AND expired_at IS NULL AND expiration_reason IS NULL)\n            OR (state = 'CONSUMED' AND consumed_close_reservation_id IS NOT NULL AND consumed_client_order_id IS NOT NULL AND consumed_at IS NOT NULL AND linked_close_reservation_id = consumed_close_reservation_id AND expired_at IS NULL AND expiration_reason IS NULL)\n            OR (state = 'EXPIRED' AND consumed_close_reservation_id IS NULL AND consumed_client_order_id IS NULL AND consumed_at IS NULL AND expired_at IS NOT NULL AND expiration_reason IS NOT NULL)\n        )\n    )\n    "  # noqa: E501
)

V2_HOLD_SAFETY_AUTHORIZATIONS_DATA_COPY_VERSION = (
    "hold_safety_authorizations row-by-row expired_at-converting copy, v1: "
    "NULL stays NULL; an already-in-range INTEGER is kept as-is; a "
    "timezone-aware, parseable ISO-8601 TEXT value is converted via "
    "CAST(ROUND((julianday(value) - 2440587.5) * 86400000000) AS INTEGER) "
    "-- the exact formula trg_close_reservation_release_expires_linked_"
    "authorization itself uses; anything else raises "
    "HoldSafetyAuthorizationExpiredAtMigrationError and rolls back the "
    "entire phase_7b_v2 migration. Not a literal SQL statement (unlike this "
    "module's other V2_* constants) -- included here only so a future "
    "change to this conversion's own semantics is still checksum-relevant,"
    " exactly like every other V2_* ingredient of MIGRATION_CHECKSUM_V2."
)
V2_HOLD_SAFETY_AUTHORIZATIONS_DROP_OLD_DDL = "DROP TABLE hold_safety_authorizations"
V2_HOLD_SAFETY_AUTHORIZATIONS_RENAME_DDL = (
    f"ALTER TABLE {_V2_REBUILD_TABLE_NAME} RENAME TO hold_safety_authorizations"
)

V2_CLOSE_RESERVATION_RELEASE_TRIGGER_DROP_DDL = (
    "DROP TRIGGER trg_close_reservation_release_expires_linked_authorization"
)
V2_CLOSE_RESERVATION_RELEASE_TRIGGER_DDL: str = (
    "\n    CREATE TRIGGER trg_close_reservation_release_expires_linked_authorization\n    AFTER UPDATE OF state ON close_reservations\n    WHEN NEW.state = 'RELEASED' AND OLD.state = 'RESERVED' AND NEW.safety_authorization_id IS NOT NULL\n      AND EXISTS (SELECT 1 FROM hold_safety_authorizations WHERE safety_authorization_id = NEW.safety_authorization_id AND state = 'AUTHORIZED')\n    BEGIN\n        UPDATE hold_safety_authorizations SET state = 'EXPIRED',\n            expired_at = CAST(ROUND((julianday(NEW.released_at) - 2440587.5) * 86400000000) AS INTEGER),\n            expiration_reason = 'linked_reservation_released'\n        WHERE safety_authorization_id = NEW.safety_authorization_id AND state = 'AUTHORIZED' AND linked_close_reservation_id = NEW.close_reservation_id;\n        SELECT RAISE(ABORT, 'reservation released but linked authorization could not be expired to match') WHERE (SELECT changes()) = 0;\n    END\n    "  # noqa: E501
)

# The eight triggers created directly ON hold_safety_authorizations — every
# one of them is dropped along with the table by V2_HOLD_SAFETY_
# AUTHORIZATIONS_DROP_OLD_DDL and must be recreated after the rename.
_HOLD_SAFETY_AUTHORIZATIONS_OWN_TRIGGER_NAMES: frozenset[str] = frozenset(
    {
        "trg_safety_authorization_insert_shape",
        "trg_safety_authorization_creation_relationships",
        "trg_safety_authorization_state_transition",
        "trg_safety_authorization_identity_immutable",
        "trg_safety_authorization_terminal_immutable",
        "trg_safety_authorization_linkage_transition",
        "trg_safety_authorization_consumption_requires_matching_claim",
        "trg_safety_authorization_expiration_releases_reservation",
    }
)


def _statement_containing(statements: list[str], marker: str) -> str:
    matches = [s for s in statements if marker in s]
    if len(matches) != 1:
        raise AssertionError(
            f"expected exactly one DDL statement containing {marker!r}, found {len(matches)}"
        )
    return matches[0]


def _trigger_ddl_by_name(name: str) -> str:
    return _statement_containing(TRIGGER_DDL, f"CREATE TRIGGER {name}\n")


V2_HOLD_SAFETY_AUTHORIZATIONS_INDEX_DDL: str = _statement_containing(
    NEW_TABLE_DDL, "idx_one_authorized_safety_per_episode"
)
V2_HOLD_SAFETY_AUTHORIZATIONS_TRIGGER_RECREATE_DDL: list[str] = [
    _trigger_ddl_by_name(name) for name in sorted(_HOLD_SAFETY_AUTHORIZATIONS_OWN_TRIGGER_NAMES)
]

MIGRATION_CHECKSUM_V2: str = hashlib.sha256(
    "\n".join(
        [
            V2_CLOSE_RESERVATION_RELEASE_TRIGGER_DROP_DDL,
            V2_CLOSE_RESERVATION_RELEASE_TRIGGER_DDL,
            V2_HOLD_SAFETY_AUTHORIZATIONS_REBUILD_TABLE_DDL,
            V2_HOLD_SAFETY_AUTHORIZATIONS_DATA_COPY_VERSION,
            V2_HOLD_SAFETY_AUTHORIZATIONS_DROP_OLD_DDL,
            V2_HOLD_SAFETY_AUTHORIZATIONS_RENAME_DDL,
            V2_HOLD_SAFETY_AUTHORIZATIONS_INDEX_DDL,
        ]
        + V2_HOLD_SAFETY_AUTHORIZATIONS_TRIGGER_RECREATE_DDL
    ).encode("utf-8")
).hexdigest()


def _convert_legacy_hold_safety_authorization_expired_at(
    conn: sqlite3.Connection, safety_authorization_id: str, raw_value: object
) -> int | None:
    """Converts one legacy `hold_safety_authorizations.expired_at` value
    (read from a genuinely already-migrated `phase_7b_v1` database, before
    `phase_7b_v2`'s CHECK existed) into the exact epoch-microsecond INTEGER
    domain that CHECK now requires — see `V2_HOLD_SAFETY_AUTHORIZATIONS_
    DATA_COPY_VERSION`'s docstring-equivalent for the exact conversion
    contract. Never reached for a fresh install (an empty
    `hold_safety_authorizations` table has no rows to convert)."""
    if raw_value is None:
        return None
    if type(raw_value) is int:
        if not (EPOCH_MIN_US <= raw_value <= EPOCH_MAX_US):
            raise HoldSafetyAuthorizationExpiredAtMigrationError(
                f"hold_safety_authorizations {safety_authorization_id!r} has an "
                f"out-of-range integer expired_at {raw_value!r}"
            )
        return raw_value
    if type(raw_value) is not str:
        raise HoldSafetyAuthorizationExpiredAtMigrationError(
            f"hold_safety_authorizations {safety_authorization_id!r} has an unsupported "
            f"expired_at storage class: {raw_value!r}"
        )
    try:
        parsed = datetime.fromisoformat(raw_value)
    except ValueError as exc:
        raise HoldSafetyAuthorizationExpiredAtMigrationError(
            f"hold_safety_authorizations {safety_authorization_id!r} has a non-canonical "
            f"expired_at TEXT value that could not be parsed as ISO-8601: {raw_value!r}"
        ) from exc
    if parsed.tzinfo is None:
        raise HoldSafetyAuthorizationExpiredAtMigrationError(
            f"hold_safety_authorizations {safety_authorization_id!r} has a non-canonical "
            f"(timezone-naive) expired_at TEXT value: {raw_value!r}"
        )
    converted_row = conn.execute(
        "SELECT CAST(ROUND((julianday(?) - 2440587.5) * 86400000000) AS INTEGER)",
        (raw_value,),
    ).fetchone()
    converted = converted_row[0]
    if converted is None or not (EPOCH_MIN_US <= converted <= EPOCH_MAX_US):
        raise HoldSafetyAuthorizationExpiredAtMigrationError(
            f"hold_safety_authorizations {safety_authorization_id!r}'s expired_at TEXT value "
            f"{raw_value!r} did not convert to a value within the valid epoch range"
        )
    return converted


def compute_owned_schema_fingerprint(conn: sqlite3.Connection) -> str:
    """Hashes only Phase-7B-owned tables, indexes, and triggers
    (enumerated, not inferred) — an unrelated future table or column
    addition never invalidates it, while any change to an owned object
    does."""
    owned = sorted(EXPECTED_NEW_TABLES | EXPECTED_INDEXES | EXPECTED_ACTIVE_TRIGGERS)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def _sqlite_master_names(conn: sqlite3.Connection, object_type: str) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type=?", (object_type,)).fetchall()
    return {r["name"] for r in rows}


def verify_shared_table_columns(conn: sqlite3.Connection) -> None:
    for table, required in PHASE_7B_SHARED_TABLE_REQUIRED_COLUMNS.items():
        present = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        missing = required - present
        if missing:
            raise Phase7BSchemaVerificationError(
                f"{table} missing required Phase 7B columns: {missing}"
            )


def verify_complete_manifest(conn: sqlite3.Connection) -> None:
    """Asserts the complete installed manifest against the complete
    expected manifest: owned tables, columns, indexes, the exact active
    trigger set (no fewer, no more), the literal seven-trigger governing
    set, absence of every superseded trigger, FK integrity, and a
    matching migration-ledger checksum."""
    tables = _sqlite_master_names(conn, "table")
    missing_tables = EXPECTED_NEW_TABLES - tables
    if missing_tables:
        raise Phase7BSchemaVerificationError(f"missing Phase 7B tables: {missing_tables}")

    for table, cols in {
        "entry_reservations": EXPECTED_ENTRY_RESERVATIONS_COLUMNS,
        "close_reservations": EXPECTED_CLOSE_RESERVATIONS_COLUMNS,
        "position_episodes": EXPECTED_POSITION_EPISODES_COLUMNS,
    }.items():
        present = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        missing = cols - present
        if missing:
            raise Phase7BSchemaVerificationError(f"{table} missing expected columns: {missing}")

    indexes = _sqlite_master_names(conn, "index")
    missing_idx = EXPECTED_INDEXES - indexes
    if missing_idx:
        raise Phase7BSchemaVerificationError(f"missing expected indexes: {missing_idx}")

    installed_triggers = _sqlite_master_names(conn, "trigger")
    missing_triggers = EXPECTED_ACTIVE_TRIGGERS - installed_triggers
    unexpected_triggers = installed_triggers - EXPECTED_ACTIVE_TRIGGERS
    if missing_triggers:
        raise Phase7BSchemaVerificationError(
            f"missing expected active triggers: {missing_triggers}"
        )
    if unexpected_triggers:
        raise Phase7BSchemaVerificationError(
            f"unexpected triggers installed beyond the final manifest: {unexpected_triggers}"
        )

    installed_superseded = installed_triggers & SUPERSEDED_TRIGGER_NAMES
    if installed_superseded:
        raise Phase7BSchemaVerificationError(f"superseded triggers present: {installed_superseded}")

    if not (GOVERNING_ATTEMPT_TRIGGER_NAMES <= EXPECTED_ACTIVE_TRIGGERS):
        raise Phase7BSchemaVerificationError(
            "governing attempt-trigger set is not a subset of the derived active-trigger "
            f"manifest: {GOVERNING_ATTEMPT_TRIGGER_NAMES - EXPECTED_ACTIVE_TRIGGERS}"
        )
    if not (GOVERNING_ATTEMPT_TRIGGER_NAMES <= installed_triggers):
        raise Phase7BSchemaVerificationError(
            "governing attempt-trigger set is not fully installed: "
            f"{GOVERNING_ATTEMPT_TRIGGER_NAMES - installed_triggers}"
        )

    violations = conn.execute("PRAGMA foreign_key_check").fetchall()
    if violations:
        raise Phase7BSchemaVerificationError(f"foreign_key_check violations: {violations}")

    verify_shared_table_columns(conn)

    ledger = conn.execute(
        "SELECT migration_version, migration_checksum FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION,),
    ).fetchone()
    if ledger is None:
        raise Phase7BSchemaVerificationError("migration ledger row missing after migration")
    if ledger["migration_checksum"] != MIGRATION_CHECKSUM:
        raise Phase7BSchemaVerificationError("migration ledger checksum does not match source")

    ledger_v2 = conn.execute(
        "SELECT migration_version, migration_checksum FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V2,),
    ).fetchone()
    if ledger_v2 is None:
        raise Phase7BSchemaVerificationError(
            "migration ledger row missing after migration (phase_7b_v2)"
        )
    if ledger_v2["migration_checksum"] != MIGRATION_CHECKSUM_V2:
        raise Phase7BSchemaVerificationError(
            "migration ledger checksum does not match source (phase_7b_v2)"
        )

    ledger_v3 = conn.execute(
        "SELECT migration_version, migration_checksum FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V3,),
    ).fetchone()
    if ledger_v3 is None:
        raise Phase7BSchemaVerificationError(
            "migration ledger row missing after migration (phase_7b_v3)"
        )
    if ledger_v3["migration_checksum"] != MIGRATION_CHECKSUM_V3:
        raise Phase7BSchemaVerificationError(
            "migration ledger checksum does not match source (phase_7b_v3)"
        )

    ledger_v4 = conn.execute(
        "SELECT migration_version, migration_checksum FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V4,),
    ).fetchone()
    if ledger_v4 is None:
        raise Phase7BSchemaVerificationError(
            "migration ledger row missing after migration (phase_7b_v4)"
        )
    if ledger_v4["migration_checksum"] != MIGRATION_CHECKSUM_V4:
        raise Phase7BSchemaVerificationError(
            "migration ledger checksum does not match source (phase_7b_v4)"
        )

    # v5/v6 are verified through the same immutable pinned-fingerprint
    # verifiers their own migrations use for replay (`_verify_v5_noop`,
    # `_verify_v6_ledger_and_fingerprint`) -- never a bare ledger-recorded-
    # fingerprint-equals-live-fingerprint comparison, which a coordinated
    # trigger-weakening-plus-ledger-forgery attack could make trivially
    # agree.
    ledger_v5 = conn.execute(
        "SELECT migration_version, migration_checksum, schema_fingerprint "
        "FROM schema_migrations WHERE migration_version=?",
        (MIGRATION_VERSION_V5,),
    ).fetchone()
    if ledger_v5 is None:
        raise Phase7BSchemaVerificationError(
            "migration ledger row missing after migration (phase_7b_v5)"
        )
    _verify_v5_noop(conn, ledger_v5)

    ledger_v6 = conn.execute(
        "SELECT migration_version FROM schema_migrations WHERE migration_version=?",
        (MIGRATION_VERSION_V6,),
    ).fetchone()
    if ledger_v6 is None:
        raise Phase7BSchemaVerificationError(
            "migration ledger row missing after migration (phase_7b_v6)"
        )
    _verify_v6_ledger_and_fingerprint(conn)


# ---------------------------------------------------------------------------
# Legacy-row migration (upgrade path)
# ---------------------------------------------------------------------------


def _parse_iso_to_epoch_us(iso_text) -> int | None:
    if not iso_text:
        return None
    try:
        dt = datetime.fromisoformat(iso_text)
    except (ValueError, TypeError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    delta = dt.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _insert_row_dict(conn: sqlite3.Connection, table: str, row: dict) -> None:
    cols = list(row.keys())
    placeholders = ",".join("?" for _ in cols)
    conn.execute(
        f"INSERT INTO {table} ({','.join(cols)}) VALUES ({placeholders})",
        [row[c] for c in cols],
    )


_ENTRY_NON_RESERVED_STATES = {
    "CLAIMED",
    "SUBMITTED",
    "PARTIALLY_FILLED",
    "FILLED",
    "UNCONFIRMED",
    "CANCELLATION_PENDING",
}


def _migrate_entry_row(conn: sqlite3.Connection, row: sqlite3.Row) -> tuple[dict, str | None]:
    base = dict(row)
    new_cols = dict(
        claimed_at=None,
        permanently_quarantined_at=None,
        permanent_quarantine_target_id=None,
        validation_revision=0,
        expected_client_order_id=None,
        client_order_id_scheme=None,
        client_order_id_scheme_version=None,
        identity_source_type=None,
        identity_source_id=None,
    )
    if base["state"] == "RESERVED" or base["state"] == "RELEASED":
        base.update(new_cols)
        return base, None
    if base["state"] not in _ENTRY_NON_RESERVED_STATES:
        base.update(new_cols)
        return base, "unrecognized_state"
    coid = base.get("claimed_client_order_id")
    if not coid:
        base.update(new_cols)
        base["state"] = "RELEASED"
        base["claimed_client_order_id"] = None
        base["released_at"] = base.get("released_at") or iso_now()
        base["release_reason"] = "migration_anomaly_quarantined"
        return base, "only_one_claim_field_populated"
    order_row = conn.execute(
        "SELECT created_at FROM orders WHERE client_order_id=?", (coid,)
    ).fetchone()
    if order_row is None:
        base.update(new_cols)
        base["state"] = "RELEASED"
        base["claimed_client_order_id"] = None
        base["released_at"] = base.get("released_at") or iso_now()
        base["release_reason"] = "migration_anomaly_quarantined"
        return base, "no_corresponding_order"
    claimed_at = _parse_iso_to_epoch_us(order_row["created_at"])
    if claimed_at is None:
        base.update(new_cols)
        base["state"] = "RELEASED"
        base["claimed_client_order_id"] = None
        base["released_at"] = base.get("released_at") or iso_now()
        base["release_reason"] = "migration_anomaly_quarantined"
        return base, "order_created_at_unparseable"
    if not (EPOCH_MIN_US <= claimed_at <= EPOCH_MAX_US):
        base.update(new_cols)
        base["state"] = "RELEASED"
        base["claimed_client_order_id"] = None
        base["released_at"] = base.get("released_at") or iso_now()
        base["release_reason"] = "migration_anomaly_quarantined"
        return base, "order_created_at_out_of_range"
    base.update(
        claimed_at=claimed_at,
        permanently_quarantined_at=None,
        permanent_quarantine_target_id=None,
        validation_revision=0,
        expected_client_order_id=coid,
        client_order_id_scheme="legacy_migration_v1",
        client_order_id_scheme_version=1,
        identity_source_type="legacy_migration",
        identity_source_id=base["entry_reservation_id"],
    )
    return base, None


def _tombstone_close(base: dict) -> dict:
    base.update(
        claimed_at=None,
        safety_authorization_id=None,
        consumption_evidence_id=None,
        permanently_quarantined_at=None,
        permanent_quarantine_target_id=None,
        validation_revision=0,
        expected_client_order_id=None,
        client_order_id_scheme=None,
        client_order_id_scheme_version=None,
        identity_source_type=None,
        identity_source_id=None,
    )
    base["state"] = "RELEASED"
    base["claimed_client_order_id"] = None
    base["released_at"] = base.get("released_at") or iso_now()
    base["release_reason"] = "migration_anomaly_quarantined"
    return base


def _migrate_close_row(
    conn: sqlite3.Connection, row: sqlite3.Row
) -> tuple[dict | None, str | None, dict | None]:
    """Returns (transformed_row_or_None, anomaly_reason_or_None, archive_row_or_None)."""
    base = dict(row)
    episode = conn.execute(
        "SELECT symbol, strategy_id FROM position_episodes WHERE position_episode_id=?",
        (base["position_episode_id"],),
    ).fetchone()
    episode_mismatch = (
        episode is None
        or episode["symbol"] != base["symbol"]
        or episode["strategy_id"] != base["strategy_id"]
    )
    if episode_mismatch:
        row_json = json.dumps(base, default=str)
        archive_row = {
            "archive_id": new_id("arch"),
            "original_table": "close_reservations",
            "original_primary_key": base["close_reservation_id"],
            "original_row_json": row_json,
            "migration_version": MIGRATION_VERSION,
            "validator_version": "v1",
            "anomaly_reason": "episode_relationship_mismatch",
            "transformation_applied": "ARCHIVED_IDENTITY_UNRESOLVABLE",
            "canonical_evidence_hash": hashlib.sha256(row_json.encode("utf-8")).hexdigest(),
            "captured_at": now_epoch_us(),
        }
        return None, "episode_relationship_mismatch", archive_row

    new_cols = dict(
        claimed_at=None,
        safety_authorization_id=None,
        consumption_evidence_id=None,
        permanently_quarantined_at=None,
        permanent_quarantine_target_id=None,
        validation_revision=0,
        expected_client_order_id=None,
        client_order_id_scheme=None,
        client_order_id_scheme_version=None,
        identity_source_type=None,
        identity_source_id=None,
    )
    if base["state"] in ("RESERVED", "RELEASED"):
        base.update(new_cols)
        return base, None, None
    coid = base.get("claimed_client_order_id")
    if not coid:
        return _tombstone_close(base), "unrecognized_state", None
    order_row = conn.execute(
        "SELECT created_at FROM orders WHERE client_order_id=?", (coid,)
    ).fetchone()
    if order_row is None:
        return _tombstone_close(base), "no_corresponding_order", None
    claimed_at = _parse_iso_to_epoch_us(order_row["created_at"])
    if claimed_at is None:
        return _tombstone_close(base), "order_created_at_unparseable", None
    if not (EPOCH_MIN_US <= claimed_at <= EPOCH_MAX_US):
        return _tombstone_close(base), "order_created_at_out_of_range", None
    base.update(
        claimed_at=claimed_at,
        safety_authorization_id=None,
        consumption_evidence_id=None,
        permanently_quarantined_at=None,
        permanent_quarantine_target_id=None,
        validation_revision=0,
        expected_client_order_id=coid,
        client_order_id_scheme="legacy_migration_v1",
        client_order_id_scheme_version=1,
        identity_source_type="legacy_migration",
        identity_source_id=base["close_reservation_id"],
    )
    return base, None, None


def _quarantine_row(
    conn: sqlite3.Connection,
    target_table: str,
    target_row_id: str,
    target_reason: str,
    hold_reason: str,
    trigger_key: str | None = None,
) -> tuple[str, str]:
    hold_id = new_id("hold")
    now = now_epoch_us()
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, trigger_key, reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', ?, ?, '{}', ?, 'ACTIVE')",
        (hold_id, trigger_key, hold_reason, now),
    )
    target_id = new_id("tgt")
    conn.execute(
        "INSERT INTO integrity_hold_targets "
        "(target_id, hold_id, target_table, target_row_id, reason, detail_json, created_at, state) "
        "VALUES (?, ?, ?, ?, ?, '{}', ?, 'ACTIVE')",
        (target_id, hold_id, target_table, target_row_id, target_reason, now),
    )
    return hold_id, target_id


_TIMESTAMP_ANOMALY_REASONS = {
    "unrecognized_state",
    "only_one_claim_field_populated",
    "no_corresponding_order",
    "order_created_at_unparseable",
    "order_created_at_out_of_range",
}


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone()
    return row is not None


def _migrate_v1(conn: sqlite3.Connection, *, fail_at: str | None = None) -> str:
    """Applies exactly the `phase_7b_v1` migration — byte-identical to the
    byte-attested preflight manifest (module docstring). Handles both the
    fresh-database path (no legacy rows) and the upgrade path (real legacy
    `entry_reservations`/`close_reservations` rows present) uniformly, since
    both are driven by the same row-by-row migrate-and-reinsert logic.
    Returns 'APPLIED' or 'NOOP_ALREADY_APPLIED'. Raises `MigrationDriftError`
    if an existing ledger row's checksum disagrees with this module's
    current DDL: the migration never silently re-applies over a changed
    definition. Raises on injected (`fail_at`, test-only) or real failure;
    the transaction is always rolled back and `PRAGMA foreign_keys` is
    always restored to ON."""
    if _table_exists(conn, "schema_migrations"):
        existing = conn.execute(
            "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
            (MIGRATION_VERSION,),
        ).fetchone()
        if existing is not None:
            if existing["migration_checksum"] == MIGRATION_CHECKSUM:
                return "NOOP_ALREADY_APPLIED"
            raise MigrationDriftError(
                f"schema_migrations row for {MIGRATION_VERSION} has checksum "
                f"{existing['migration_checksum']} but source checksum is {MIGRATION_CHECKSUM}"
            )

    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("BEGIN IMMEDIATE")
    try:
        for stmt in NEW_TABLE_DDL:
            conn.execute(stmt)
        if fail_at == "after_new_tables":
            raise InjectedMigrationFailure("after_new_tables")

        for stmt in ADDITIVE_COLUMN_DDL:
            conn.execute(stmt)
        if fail_at == "after_additive_columns":
            raise InjectedMigrationFailure("after_additive_columns")

        legacy_entries = conn.execute("SELECT * FROM entry_reservations").fetchall()
        legacy_closes = conn.execute("SELECT * FROM close_reservations").fetchall()

        conn.execute(FINAL_ENTRY_RESERVATIONS_DDL)
        conn.execute(FINAL_CLOSE_RESERVATIONS_DDL)
        if fail_at == "after_final_table_create":
            raise InjectedMigrationFailure("after_final_table_create")

        entry_quarantines = []
        for row in legacy_entries:
            transformed, anomaly = _migrate_entry_row(conn, row)
            _insert_row_dict(conn, "entry_reservations_v528", transformed)
            if anomaly:
                entry_quarantines.append((transformed["entry_reservation_id"], anomaly))
        if fail_at == "after_entry_migration":
            raise InjectedMigrationFailure("after_entry_migration")

        close_quarantines = []
        archive_rows = []
        for row in legacy_closes:
            transformed, anomaly, archive_row = _migrate_close_row(conn, row)
            if archive_row is not None:
                archive_rows.append(archive_row)
            else:
                _insert_row_dict(conn, "close_reservations_v528", transformed)
                if anomaly:
                    close_quarantines.append((transformed["close_reservation_id"], anomaly))
        if fail_at == "after_close_migration":
            raise InjectedMigrationFailure("after_close_migration")

        for archive_row in archive_rows:
            _insert_row_dict(conn, "migration_anomaly_archive", archive_row)
            hold_reason = (
                "episode_relationship_mismatch"
                if archive_row["anomaly_reason"] == "episode_relationship_mismatch"
                else "trigger_relationship_unresolvable"
            )
            _quarantine_row(
                conn,
                "migration_anomaly_archive",
                archive_row["archive_id"],
                archive_row["anomaly_reason"],
                hold_reason,
                trigger_key=None,
            )

        for entry_id, anomaly in entry_quarantines:
            hold_reason = (
                "legacy_claim_timestamp_unresolvable"
                if anomaly in _TIMESTAMP_ANOMALY_REASONS
                else anomaly
            )
            _quarantine_row(
                conn, "entry_reservations", entry_id, anomaly, hold_reason, trigger_key=None
            )

        for close_id, anomaly in close_quarantines:
            hold_reason = (
                "legacy_claim_timestamp_unresolvable"
                if anomaly in _TIMESTAMP_ANOMALY_REASONS
                else anomaly
            )
            _quarantine_row(
                conn, "close_reservations", close_id, anomaly, hold_reason, trigger_key=None
            )

        if fail_at == "after_data_migration":
            raise InjectedMigrationFailure("after_data_migration")

        conn.execute("DROP TABLE entry_reservations")
        conn.execute("ALTER TABLE entry_reservations_v528 RENAME TO entry_reservations")
        conn.execute("DROP TABLE close_reservations")
        conn.execute("ALTER TABLE close_reservations_v528 RENAME TO close_reservations")
        if fail_at == "after_table_swap":
            raise InjectedMigrationFailure("after_table_swap")

        for stmt in TRIGGER_DDL:
            conn.execute(stmt)
        if fail_at == "after_triggers":
            raise InjectedMigrationFailure("after_triggers")

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise Phase7BSchemaVerificationError(f"foreign_key_check violations: {violations}")

        fingerprint = compute_owned_schema_fingerprint(conn)
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) "
            "VALUES (?, ?, ?, ?, ?)",
            (MIGRATION_VERSION, MIGRATION_CHECKSUM, fingerprint, now_epoch_us(), "v5.28"),
        )
        if fail_at == "after_ledger_write":
            raise InjectedMigrationFailure("after_ledger_write")

        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


def _migrate_v2(conn: sqlite3.Connection, *, fail_at: str | None = None) -> str:
    """Applies exactly the additive `phase_7b_v2` migration (module
    docstring's "Phase 7C remediation, 2026-08-02 (IMPORTANT 3 fix)"
    paragraph): the storage-class/conversion fix that an earlier pass on
    this branch had wrongly mutated into `phase_7b_v1` in place. Requires
    `phase_7b_v1` to have already been applied. Returns 'APPLIED' or
    'NOOP_ALREADY_APPLIED'; raises `MigrationDriftError` on an existing
    ledger-row checksum disagreement, exactly like `_migrate_v1`. Raises on
    injected (`fail_at`, test-only) or real failure; the transaction is
    always rolled back and `PRAGMA foreign_keys` is always restored to ON."""
    if not _table_exists(conn, "schema_migrations"):
        raise Phase7BSchemaVerificationError(
            f"{MIGRATION_VERSION_V2} cannot run before {MIGRATION_VERSION} has been applied"
        )
    existing = conn.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
        (MIGRATION_VERSION_V2,),
    ).fetchone()
    if existing is not None:
        if existing["migration_checksum"] == MIGRATION_CHECKSUM_V2:
            return "NOOP_ALREADY_APPLIED"
        raise MigrationDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V2} has checksum "
            f"{existing['migration_checksum']} but source checksum is {MIGRATION_CHECKSUM_V2}"
        )

    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(V2_CLOSE_RESERVATION_RELEASE_TRIGGER_DROP_DDL)
        conn.execute(V2_CLOSE_RESERVATION_RELEASE_TRIGGER_DDL)
        if fail_at == "v2_after_release_trigger_fixed":
            raise InjectedMigrationFailure("v2_after_release_trigger_fixed")

        conn.execute(V2_HOLD_SAFETY_AUTHORIZATIONS_REBUILD_TABLE_DDL)
        if fail_at == "v2_after_table_rebuild_create":
            raise InjectedMigrationFailure("v2_after_table_rebuild_create")

        # Row-by-row, not a blind `INSERT ... SELECT *`: a genuinely
        # already-migrated phase_7b_v1 database can have a real EXPIRED
        # hold_safety_authorizations row whose expired_at is still the
        # restored (byte-identical, unchanged) v1 trigger's TEXT ISO-8601
        # value -- the new table's expired_at CHECK requires INTEGER, so
        # every legacy value must be converted (or rejected) explicitly.
        # A fresh install has no rows here at all, so this loop is a no-op.
        for legacy_row in conn.execute("SELECT * FROM hold_safety_authorizations").fetchall():
            transformed = dict(legacy_row)
            transformed["expired_at"] = _convert_legacy_hold_safety_authorization_expired_at(
                conn, transformed["safety_authorization_id"], transformed["expired_at"]
            )
            _insert_row_dict(conn, _V2_REBUILD_TABLE_NAME, transformed)
        if fail_at == "v2_after_data_copy":
            raise InjectedMigrationFailure("v2_after_data_copy")

        conn.execute(V2_HOLD_SAFETY_AUTHORIZATIONS_DROP_OLD_DDL)
        # Without this, SQLite's ALTER TABLE RENAME reference-patching pass
        # (3.25+) tries to recompile every trigger that merely mentions
        # "hold_safety_authorizations" in a subquery -- including triggers
        # on unrelated tables like trg_close_reservation_insert_shape --
        # while the name is briefly unbound between DROP and RENAME, which
        # SQLite itself reports as "no such table". Nothing in this
        # migration's own DDL needs that reference-patching (no other
        # object's stored SQL mentions the transient "_v2next" name), so
        # disabling it here is scoped to exactly this one statement.
        conn.execute("PRAGMA legacy_alter_table = ON")
        try:
            conn.execute(V2_HOLD_SAFETY_AUTHORIZATIONS_RENAME_DDL)
        finally:
            conn.execute("PRAGMA legacy_alter_table = OFF")
        if fail_at == "v2_after_table_swap":
            raise InjectedMigrationFailure("v2_after_table_swap")

        conn.execute(V2_HOLD_SAFETY_AUTHORIZATIONS_INDEX_DDL)
        for stmt in V2_HOLD_SAFETY_AUTHORIZATIONS_TRIGGER_RECREATE_DDL:
            conn.execute(stmt)
        if fail_at == "v2_after_triggers_recreated":
            raise InjectedMigrationFailure("v2_after_triggers_recreated")

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise Phase7BSchemaVerificationError(f"foreign_key_check violations: {violations}")

        fingerprint = compute_owned_schema_fingerprint(conn)
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) "
            "VALUES (?, ?, ?, ?, ?)",
            (MIGRATION_VERSION_V2, MIGRATION_CHECKSUM_V2, fingerprint, now_epoch_us(), "v5.28"),
        )
        if fail_at == "v2_after_ledger_write":
            raise InjectedMigrationFailure("v2_after_ledger_write")

        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


# ---------------------------------------------------------------------------
# phase_7b_v3 (Phase 7 policy-fast remediation, additive) — enforces that
# every entry_reservations.original_risk_amount is strictly positive.
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V3 = "phase_7b_v3"

V3_ENTRY_RESERVATION_POSITIVE_RISK_TRIGGER_NAME = "trg_entry_reservation_positive_risk_amount"

V3_ENTRY_RESERVATION_POSITIVE_RISK_TRIGGER_DDL: str = (
    "\n    CREATE TRIGGER "
    + V3_ENTRY_RESERVATION_POSITIVE_RISK_TRIGGER_NAME
    + "\n    BEFORE INSERT ON entry_reservations\n"
    "    WHEN NOT (NEW.original_risk_amount > 0)\n"
    "    BEGIN SELECT RAISE(ABORT, 'entry_reservations.original_risk_amount must be strictly "
    "positive'); END\n    "
)
"""A pure additive `BEFORE INSERT` trigger, not a rebuilt `CHECK` constraint:
`entry_reservations` is referenced by FK from `close_reservations`,
`position_episodes`, `contingent_protective_authorizations`, and others, and
has roughly a dozen triggers created directly `ON` it (see
`trg_entry_reservation_validation_revision_guard`'s own field list) — a
create-copy-drop-rename rebuild of this specific table, unlike `phase_7b_v2`'s
much smaller `hold_safety_authorizations` rebuild, would multiply that
reference-patching hazard many times over for no additional safety benefit.
`original_risk_amount` is already immutable after insert (`trg_entry_
reservation_validation_revision_guard` requires it to stay `IS OLD.
original_risk_amount` across every update), so a single `BEFORE INSERT`
trigger fully covers every new and future row — there is no legitimate
`UPDATE` path this trigger would ever need to guard."""

MIGRATION_CHECKSUM_V3: str = hashlib.sha256(
    V3_ENTRY_RESERVATION_POSITIVE_RISK_TRIGGER_DDL.encode("utf-8")
).hexdigest()

EXPECTED_ACTIVE_TRIGGERS.add(V3_ENTRY_RESERVATION_POSITIVE_RISK_TRIGGER_NAME)


class EntryReservationNonPositiveRiskAmountMigrationError(Exception):
    """Raised when `phase_7b_v3`'s preflight finds an existing
    `entry_reservations` row whose `original_risk_amount` is non-positive or
    not a genuine SQLite INTEGER storage-class value. Fails the entire
    `phase_7b_v3` migration closed (full rollback, no partial application,
    no silent coercion or quarantine-and-continue) rather than installing a
    new-row invariant that legacy data already violates."""


def _preflight_legacy_entry_reservation_risk_amounts(conn: sqlite3.Connection) -> None:
    """Scans every already-persisted `entry_reservations` row for a
    non-positive or non-canonical `original_risk_amount` *before*
    `phase_7b_v3`'s new-row trigger is installed. A fresh install has no
    rows here at all, so this is a no-op for a fresh database."""
    rows = conn.execute(
        "SELECT entry_reservation_id, original_risk_amount FROM entry_reservations "
        "WHERE typeof(original_risk_amount) != 'integer' OR original_risk_amount <= 0"
    ).fetchall()
    if rows:
        offenders = ", ".join(repr(row["entry_reservation_id"]) for row in rows)
        raise EntryReservationNonPositiveRiskAmountMigrationError(
            "phase_7b_v3 cannot proceed: existing entry_reservations rows have a non-positive "
            f"or non-canonical original_risk_amount: {offenders}"
        )


def _migrate_v3(conn: sqlite3.Connection, *, fail_at: str | None = None) -> str:
    """Applies exactly the additive `phase_7b_v3` migration: preflights
    every already-persisted `entry_reservations` row's `original_risk_amount`
    fail-closed (see `_preflight_legacy_entry_reservation_risk_amounts`),
    then installs one new `BEFORE INSERT` trigger enforcing strict positivity
    for every future row. Requires `phase_7b_v2` to have already been
    applied. Returns 'APPLIED' or 'NOOP_ALREADY_APPLIED'; raises
    `MigrationDriftError` on an existing ledger-row checksum disagreement,
    exactly like `_migrate_v1`/`_migrate_v2`. Raises on injected (`fail_at`,
    test-only) or real failure; the transaction is always rolled back."""
    if (
        not _table_exists(conn, "schema_migrations")
        or conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?", (MIGRATION_VERSION_V2,)
        ).fetchone()
        is None
    ):
        raise Phase7BSchemaVerificationError(
            f"{MIGRATION_VERSION_V3} cannot run before {MIGRATION_VERSION_V2} has been applied"
        )
    existing = conn.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
        (MIGRATION_VERSION_V3,),
    ).fetchone()
    if existing is not None:
        if existing["migration_checksum"] == MIGRATION_CHECKSUM_V3:
            return "NOOP_ALREADY_APPLIED"
        raise MigrationDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V3} has checksum "
            f"{existing['migration_checksum']} but source checksum is {MIGRATION_CHECKSUM_V3}"
        )

    conn.execute("BEGIN IMMEDIATE")
    try:
        _preflight_legacy_entry_reservation_risk_amounts(conn)
        if fail_at == "v3_after_preflight":
            raise InjectedMigrationFailure("v3_after_preflight")

        conn.execute(V3_ENTRY_RESERVATION_POSITIVE_RISK_TRIGGER_DDL)
        if fail_at == "v3_after_trigger_created":
            raise InjectedMigrationFailure("v3_after_trigger_created")

        fingerprint = compute_owned_schema_fingerprint(conn)
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) "
            "VALUES (?, ?, ?, ?, ?)",
            (MIGRATION_VERSION_V3, MIGRATION_CHECKSUM_V3, fingerprint, now_epoch_us(), "v5.28"),
        )
        if fail_at == "v3_after_ledger_write":
            raise InjectedMigrationFailure("v3_after_ledger_write")

        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise


# ---------------------------------------------------------------------------
# phase_7b_v4 (final independent-review remediation, additive) — phase_7b_v3
# (already pushed) enforced strict positivity only on INSERT, and only via
# `NEW.original_risk_amount > 0`, which SQLite satisfies for a genuine REAL
# storage-class value (e.g. `0.5`) just as readily as an INTEGER one -- so a
# REAL `original_risk_amount` could still be inserted, silently violating the
# column's declared INTEGER affinity/domain. Separately, `entry_reservations`
# has no trigger of any kind guarding a direct `UPDATE ... SET
# original_risk_amount = ...`: `trg_entry_reservation_validation_revision_
# guard` only fires on `UPDATE OF validation_revision` (SQLite's per-column
# `UPDATE OF` triggers fire only when that exact column appears in the
# statement's own SET clause), so an UPDATE that sets `original_risk_amount`
# without also touching `validation_revision` in the same statement never
# fires it at all -- `original_risk_amount` was not actually immutable
# in the database, only in disciplined application code. `phase_7b_v3`'s own
# DDL/checksum/trigger are left byte-for-byte unchanged (per architecture
# rule: an already-pushed migration's DDL is never edited); this migration
# is purely additive, installing two new triggers that close both gaps.
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V4 = "phase_7b_v4"

V4_ENTRY_RESERVATION_RISK_AMOUNT_INSERT_TRIGGER_NAME = (
    "trg_entry_reservation_risk_amount_insert_typed_positive"
)

V4_ENTRY_RESERVATION_RISK_AMOUNT_INSERT_TRIGGER_DDL: str = (
    "\n    CREATE TRIGGER "
    + V4_ENTRY_RESERVATION_RISK_AMOUNT_INSERT_TRIGGER_NAME
    + "\n    BEFORE INSERT ON entry_reservations\n"
    "    WHEN NOT (typeof(NEW.original_risk_amount) = 'integer' AND NEW.original_risk_amount > 0)\n"
    "    BEGIN SELECT RAISE(ABORT, 'entry_reservations.original_risk_amount must be a genuine "
    "INTEGER storage-class value strictly greater than zero'); END\n    "
)
"""Strictly supersedes `phase_7b_v3`'s own weaker `NEW.original_risk_amount
> 0` INSERT trigger in effect (both remain installed and both fire; this one
alone is sufficient to reject a REAL value like `0.5`, which satisfies `> 0`
but not `typeof(...) = 'integer'`) -- without editing or dropping `phase_7b_
v3`'s already-checksummed trigger."""

V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_NAME = (
    "trg_entry_reservation_risk_amount_update_typed_positive"
)

V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_DDL: str = (
    "\n    CREATE TRIGGER "
    + V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_NAME
    + "\n    BEFORE UPDATE OF original_risk_amount ON entry_reservations\n"
    "    WHEN NOT (typeof(NEW.original_risk_amount) = 'integer' AND NEW.original_risk_amount > 0)\n"
    "    BEGIN SELECT RAISE(ABORT, 'entry_reservations.original_risk_amount must remain a "
    "genuine INTEGER storage-class value strictly greater than zero'); END\n    "
)
"""`BEFORE UPDATE OF original_risk_amount` fires on any statement whose SET
clause names that column, regardless of whether the value actually changes
(including a same-value `SET original_risk_amount = original_risk_amount`) --
the first trigger of any kind to guard a direct `original_risk_amount`
UPDATE on this table at all."""

MIGRATION_CHECKSUM_V4: str = hashlib.sha256(
    (
        V4_ENTRY_RESERVATION_RISK_AMOUNT_INSERT_TRIGGER_DDL
        + V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_DDL
    ).encode("utf-8")
).hexdigest()

EXPECTED_ACTIVE_TRIGGERS.add(V4_ENTRY_RESERVATION_RISK_AMOUNT_INSERT_TRIGGER_NAME)
EXPECTED_ACTIVE_TRIGGERS.add(V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_NAME)


def _migrate_v4(conn: sqlite3.Connection, *, fail_at: str | None = None) -> str:
    """Applies exactly the additive `phase_7b_v4` migration: reuses `phase_
    7b_v3`'s own `_preflight_legacy_entry_reservation_risk_amounts` fail-
    closed preflight (unchanged, called a second time -- a genuine no-op if
    `phase_7b_v3`'s weaker INSERT trigger never actually let a bad row
    through, but real defense-in-depth against any row inserted between
    `phase_7b_v3` and `phase_7b_v4` being applied, e.g. a REAL `0.5` value
    that `phase_7b_v3`'s own trigger does not reject), then installs the two
    new typed/positive INSERT and UPDATE triggers above. Requires `phase_7b_
    v3` to have already been applied. Returns 'APPLIED' or
    'NOOP_ALREADY_APPLIED'; raises `MigrationDriftError` on an existing
    ledger-row checksum disagreement, exactly like `_migrate_v1`/`_migrate_
    v2`/`_migrate_v3`. Raises on injected (`fail_at`, test-only) or real
    failure; the transaction is always rolled back."""
    if (
        not _table_exists(conn, "schema_migrations")
        or conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?", (MIGRATION_VERSION_V3,)
        ).fetchone()
        is None
    ):
        raise Phase7BSchemaVerificationError(
            f"{MIGRATION_VERSION_V4} cannot run before {MIGRATION_VERSION_V3} has been applied"
        )
    existing = conn.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
        (MIGRATION_VERSION_V4,),
    ).fetchone()
    if existing is not None:
        if existing["migration_checksum"] == MIGRATION_CHECKSUM_V4:
            return "NOOP_ALREADY_APPLIED"
        raise MigrationDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V4} has checksum "
            f"{existing['migration_checksum']} but source checksum is {MIGRATION_CHECKSUM_V4}"
        )

    conn.execute("BEGIN IMMEDIATE")
    try:
        _preflight_legacy_entry_reservation_risk_amounts(conn)
        if fail_at == "v4_after_preflight":
            raise InjectedMigrationFailure("v4_after_preflight")

        conn.execute(V4_ENTRY_RESERVATION_RISK_AMOUNT_INSERT_TRIGGER_DDL)
        if fail_at == "v4_after_insert_trigger_created":
            raise InjectedMigrationFailure("v4_after_insert_trigger_created")

        conn.execute(V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_DDL)
        if fail_at == "v4_after_update_trigger_created":
            raise InjectedMigrationFailure("v4_after_update_trigger_created")

        fingerprint = compute_owned_schema_fingerprint(conn)
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) "
            "VALUES (?, ?, ?, ?, ?)",
            (MIGRATION_VERSION_V4, MIGRATION_CHECKSUM_V4, fingerprint, now_epoch_us(), "v5.28"),
        )
        if fail_at == "v4_after_ledger_write":
            raise InjectedMigrationFailure("v4_after_ledger_write")

        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise


# ---------------------------------------------------------------------------
# phase_7b_v5 (additive) -- a resolved OTO stop-loss child's own close
# reservation may be admitted as `protective_stop` without a
# `hold_safety_authorizations` row (there is no hold to authorize against;
# the child was never blocked), and may have its expected client-order
# identity assigned via a new `oto_child_v1` scheme -- but only when the
# parent entry, originating CPA (state `CONVERTED`), OPEN episode, expected
# child, resolved child, and child order all agree on trigger/symbol/
# strategy/scale/quantity. `close_reservations` cannot gain a new CHECK
# branch via ALTER TABLE, so it is rebuilt exactly like `phase_7b_v2`
# rebuilt `hold_safety_authorizations`: a new table with the corrected DDL,
# every real existing row copied in by explicit column list, the old table
# dropped (which also drops every trigger created directly ON it), then the
# new table renamed into place and every one of those triggers recreated --
# the two rebuilt ones (`trg_close_reservation_insert_shape`, `trg_close_
# reservation_expected_client_order_id_assignment`) with their new OTO
# branch, every other one byte-identical via `_trigger_ddl_by_name`.
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V5 = "phase_7b_v5"

# The exact `compute_owned_schema_fingerprint` value a genuine, untampered
# `phase_7b_v1`-through-`phase_7b_v5` install produces, before Phase 7D's
# `phase_7d_v1` widens `trigger_integrity_holds` and drops six Phase-7B-owned
# triggers that `phase_7d_v7` then restores. Pinned independently of any
# mutable `schema_migrations` row, exactly like
# `_PHASE7D_V1_OWNED_SCHEMA_FINGERPRINT` and
# `_PHASE7D_V7_OWNED_SCHEMA_FINGERPRINT` below: `_verify_v5_noop` must never
# accept a `phase_7b_v5` replay on the strength of the live fingerprint
# merely matching its own (attacker-forgeable) ledger row -- the live
# fingerprint must match one of these two independent pins.
_PHASE7B_V5_OWNED_SCHEMA_FINGERPRINT = (
    "df93b7499190aca3713d411ec6009bf21d87aed1455a1b16907e2d469d6d75cf"
)

# Phase 7D v1 deliberately takes ownership of widening
# `trigger_integrity_holds`, but its rebuild also drops six Phase-7B hold
# triggers. Phase 7D v7 restores those invariants additively. These pins
# describe the one exact repaired successor state that may replace v5's
# historical aggregate fingerprint; the weakened v1-v6 state is never
# accepted. They are verification metadata only and are not inputs to any
# v1-v5 migration checksum.
_PHASE7D_V1_TRANSFER_VERSION = "phase_7d_v1"
_PHASE7D_V1_TRANSFER_CHECKSUM = "d1b3469f6257a39def27b9775ae67d900384ced350aa6e9fd98780fe4c461a4a"
_PHASE7D_V1_OWNED_SCHEMA_FINGERPRINT = (
    "a495ad0f39dfb354258dad81a19bae4738354034955bae174ad59d5fee4d7d65"
)
_PHASE7D_V7_TRANSFER_VERSION = "phase_7d_v7"
_PHASE7D_V7_TRANSFER_CHECKSUM = "46644844560d3ee712d6bb8227bcf82397f647d381de09028e4584e3b2393650"
_PHASE7D_V7_OWNED_SCHEMA_FINGERPRINT = (
    "8f06f07bf52285a336bff699f516304392430ffc64ce7f2746e0eea702c39110"
)
_PHASE7D_V7_REPAIRED_PHASE7B_FINGERPRINT = (
    "d01e13ee07cda71381f7944cb0a7c82f096bcfe1f00e1c2e8adc7fab9a8d145b"
)
_PHASE7D_TRANSFER_LEDGER_VERSIONS = (
    _PHASE7D_V1_TRANSFER_VERSION,
    "phase_7d_v2",
    "phase_7d_v3",
    "phase_7d_v4",
    "phase_7d_v5",
    "phase_7d_v6",
    _PHASE7D_V7_TRANSFER_VERSION,
)

V5_CLOSE_RESERVATIONS_REBUILD_TABLE = "close_reservations_v5next"

V5_CLOSE_RESERVATIONS_REBUILD_TABLE_DDL: str = (
    "\n    CREATE TABLE "
    + V5_CLOSE_RESERVATIONS_REBUILD_TABLE
    + " (\n        close_reservation_id TEXT PRIMARY KEY,\n        trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),\n        position_episode_id TEXT NOT NULL REFERENCES position_episodes(position_episode_id),\n        parent_entry_reservation_id TEXT REFERENCES entry_reservations(entry_reservation_id),\n        originating_contingent_authorization_id TEXT REFERENCES contingent_protective_authorizations(contingent_authorization_id),\n        reservation_kind TEXT NOT NULL CHECK (reservation_kind IN ('strategy_exit','protective_stop','daily_loss_liquidation','drawdown_liquidation','pending_entry_partial_close')),\n        strategy_id TEXT NOT NULL,\n        symbol TEXT NOT NULL,\n        quantity_scale INTEGER NOT NULL,\n        price_scale INTEGER NOT NULL,\n        requested_quantity INTEGER NOT NULL,\n        granted_quantity INTEGER NOT NULL,\n        filled_quantity INTEGER NOT NULL DEFAULT 0,\n        remaining_quantity INTEGER NOT NULL,\n        released_quantity INTEGER NOT NULL DEFAULT 0,\n        state TEXT NOT NULL CHECK (state IN ('RESERVED','CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED','RELEASED','UNCONFIRMED','CANCELLATION_PENDING')),\n        claimed_client_order_id TEXT UNIQUE REFERENCES orders(client_order_id),\n        supersedes_close_reservation_id TEXT REFERENCES close_reservations(close_reservation_id),\n        created_at TEXT NOT NULL,\n        expires_at TEXT NOT NULL,\n        released_at TEXT,\n        release_reason TEXT,\n        claimed_at INTEGER,\n        safety_authorization_id TEXT REFERENCES hold_safety_authorizations(safety_authorization_id),\n        consumption_evidence_id TEXT REFERENCES safety_consumption_evidence(consumption_evidence_id),\n        permanently_quarantined_at INTEGER,\n        permanent_quarantine_target_id TEXT REFERENCES integrity_hold_targets(target_id),\n        validation_revision INTEGER NOT NULL DEFAULT 0,\n        expected_client_order_id TEXT,\n        client_order_id_scheme TEXT,\n        client_order_id_scheme_version INTEGER,\n        identity_source_type TEXT,\n        identity_source_id TEXT,\n        CHECK (remaining_quantity >= 0),\n        CHECK (granted_quantity <= requested_quantity),\n        CHECK (filled_quantity + remaining_quantity + released_quantity = granted_quantity),\n        CHECK (\n            (state = 'RESERVED' AND claimed_client_order_id IS NULL AND claimed_at IS NULL)\n            OR (state = 'RELEASED' AND claimed_client_order_id IS NULL AND claimed_at IS NULL)\n            OR (state = 'RELEASED' AND claimed_client_order_id IS NOT NULL AND claimed_at IS NOT NULL\n                AND typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000\n                AND expected_client_order_id IS NOT NULL AND claimed_client_order_id IS expected_client_order_id)\n            OR (state IN ('CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED','UNCONFIRMED','CANCELLATION_PENDING')\n                AND claimed_client_order_id IS NOT NULL AND claimed_at IS NOT NULL\n                AND typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000\n                AND expected_client_order_id IS NOT NULL AND claimed_client_order_id IS expected_client_order_id)\n        ),\n        CHECK (\n            (expected_client_order_id IS NULL AND client_order_id_scheme IS NULL AND client_order_id_scheme_version IS NULL\n             AND identity_source_type IS NULL AND identity_source_id IS NULL)\n            OR (expected_client_order_id IS NOT NULL AND length(expected_client_order_id) > 0 AND client_order_id_scheme_version = 1\n                AND (\n                    (client_order_id_scheme = 'strategy_signal_v1' AND identity_source_type = 'trigger_signal_envelope'\n                     AND identity_source_id IS NOT NULL AND length(identity_source_id) > 0)\n                    OR (client_order_id_scheme = 'safety_authorization_v1' AND identity_source_type = 'safety_authorization'\n                        AND identity_source_id IS NOT NULL AND length(identity_source_id) > 0)\n                    OR (client_order_id_scheme = 'legacy_migration_v1' AND identity_source_type = 'legacy_migration'\n                        AND identity_source_id IS close_reservation_id AND expected_client_order_id IS claimed_client_order_id)\n                    OR (client_order_id_scheme = 'oto_child_v1' AND client_order_id_scheme_version = 1\n                        AND identity_source_type = 'oto_expected_child' AND identity_source_id IS NOT NULL\n                        AND expected_client_order_id IS NOT NULL)\n                ))\n        )\n    )\n    "  # noqa: E501
)

V5_CLOSE_RESERVATIONS_DATA_COPY_COLUMNS: tuple[str, ...] = (
    "close_reservation_id",
    "trigger_key",
    "position_episode_id",
    "parent_entry_reservation_id",
    "originating_contingent_authorization_id",
    "reservation_kind",
    "strategy_id",
    "symbol",
    "quantity_scale",
    "price_scale",
    "requested_quantity",
    "granted_quantity",
    "filled_quantity",
    "remaining_quantity",
    "released_quantity",
    "state",
    "claimed_client_order_id",
    "supersedes_close_reservation_id",
    "created_at",
    "expires_at",
    "released_at",
    "release_reason",
    "claimed_at",
    "safety_authorization_id",
    "consumption_evidence_id",
    "permanently_quarantined_at",
    "permanent_quarantine_target_id",
    "validation_revision",
    "expected_client_order_id",
    "client_order_id_scheme",
    "client_order_id_scheme_version",
    "identity_source_type",
    "identity_source_id",
)

V5_CLOSE_RESERVATIONS_DATA_COPY_DDL: str = (
    "INSERT INTO "
    + V5_CLOSE_RESERVATIONS_REBUILD_TABLE
    + " ("
    + ", ".join(V5_CLOSE_RESERVATIONS_DATA_COPY_COLUMNS)
    + ") SELECT "
    + ", ".join(V5_CLOSE_RESERVATIONS_DATA_COPY_COLUMNS)
    + " FROM close_reservations"
)

V5_CLOSE_RESERVATIONS_DROP_OLD_DDL = "DROP TABLE close_reservations"
V5_CLOSE_RESERVATIONS_RENAME_DDL = (
    f"ALTER TABLE {V5_CLOSE_RESERVATIONS_REBUILD_TABLE} RENAME TO close_reservations"
)

V5_REPLACED_TRIGGER_NAMES = frozenset(
    {
        "trg_close_reservation_insert_shape",
        "trg_close_reservation_expected_client_order_id_assignment",
    }
)

# Every other trigger created directly ON close_reservations -- dropped
# along with the table by V5_CLOSE_RESERVATIONS_DROP_OLD_DDL and recreated,
# byte-identical, after the rename. Excludes trg_close_reservation_release_
# expires_linked_authorization: its *currently installed* body is phase_7b_
# v2's replacement (V2_CLOSE_RESERVATION_RELEASE_TRIGGER_DDL), not the stale
# original text still sitting in TRIGGER_DDL, so it is recreated from that
# v2 constant explicitly below instead of via _trigger_ddl_by_name.
_CLOSE_RESERVATIONS_UNCHANGED_OWN_TRIGGER_NAMES: frozenset[str] = frozenset(
    {
        "trg_close_reservation_state_transition",
        "trg_close_reservation_safety_authorization_id_immutable",
        "trg_close_reservation_core_identity_immutable",
        "trg_close_reservation_link_safety_authorization",
        "trg_close_reservation_claim_atomicity",
        "trg_close_reservation_claim_immutable_after_set",
        "trg_close_reservation_claim_gate",
        "trg_close_reservation_claimed_at_not_materially_skewed",
        "trg_close_reservation_consumption_evidence_null_at_insertion",
        "trg_close_reservation_consumption_evidence_shape",
        "trg_close_reservation_claim_consumes_safety_authorization",
        "trg_close_reservation_validation_revision_guard",
        "trg_close_reservation_validation_revision_bump",
    }
)

V5_CLOSE_RESERVATIONS_UNCHANGED_TRIGGER_RECREATE_DDL: list[str] = [
    _trigger_ddl_by_name(name) for name in sorted(_CLOSE_RESERVATIONS_UNCHANGED_OWN_TRIGGER_NAMES)
] + [V2_CLOSE_RESERVATION_RELEASE_TRIGGER_DDL]

V5_INSERT_SHAPE_TRIGGER_DDL: str = (
    "\n    CREATE TRIGGER trg_close_reservation_insert_shape\n    BEFORE INSERT ON close_reservations\n    WHEN NOT (\n        (NEW.state = 'RESERVED' AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL\n         AND NEW.safety_authorization_id IS NULL AND NEW.consumption_evidence_id IS NULL\n         AND NEW.permanently_quarantined_at IS NULL AND NEW.permanent_quarantine_target_id IS NULL AND NEW.validation_revision = 0\n         AND NEW.expected_client_order_id IS NULL AND NEW.client_order_id_scheme IS NULL\n         AND NEW.client_order_id_scheme_version IS NULL AND NEW.identity_source_type IS NULL AND NEW.identity_source_id IS NULL\n         AND NEW.reservation_kind IN ('strategy_exit','pending_entry_partial_close')\n         AND NOT EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE'))\n        OR\n        (NEW.state = 'RESERVED' AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL\n         AND NEW.consumption_evidence_id IS NULL AND NEW.permanently_quarantined_at IS NULL AND NEW.permanent_quarantine_target_id IS NULL\n         AND NEW.validation_revision = 0\n         AND NEW.expected_client_order_id IS NULL AND NEW.client_order_id_scheme IS NULL\n         AND NEW.client_order_id_scheme_version IS NULL AND NEW.identity_source_type IS NULL AND NEW.identity_source_id IS NULL\n         AND NEW.safety_authorization_id IS NOT NULL\n         AND EXISTS (\n             SELECT 1 FROM hold_safety_authorizations hsa\n             JOIN trigger_integrity_holds h ON h.hold_id = hsa.hold_id\n             WHERE hsa.safety_authorization_id = NEW.safety_authorization_id\n               AND hsa.state = 'AUTHORIZED' AND hsa.linked_close_reservation_id IS NULL\n               AND (hsa.expires_at IS NULL OR hsa.expires_at > (CAST(strftime('%s','now') AS INTEGER) * 1000000))\n               AND h.state = 'ACTIVE'\n               AND hsa.trigger_key = NEW.trigger_key AND hsa.position_episode_id = NEW.position_episode_id\n               AND hsa.strategy_id = NEW.strategy_id AND hsa.symbol = NEW.symbol\n               AND NEW.granted_quantity <= hsa.max_authorized_quantity\n               AND ((hsa.purpose = 'protective_stop_restoration' AND NEW.reservation_kind = 'protective_stop' AND hsa.order_type IN ('stop','stop_limit'))\n                    OR (hsa.purpose = 'emergency_exit' AND NEW.reservation_kind IN ('daily_loss_liquidation','drawdown_liquidation') AND hsa.order_type IN ('stop','stop_limit')))\n         ))\n        OR\n        (NEW.state = 'RESERVED' AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL\n         AND NEW.consumption_evidence_id IS NULL AND NEW.permanently_quarantined_at IS NULL AND NEW.permanent_quarantine_target_id IS NULL\n         AND NEW.validation_revision = 0\n         AND NEW.expected_client_order_id IS NULL AND NEW.client_order_id_scheme IS NULL\n         AND NEW.client_order_id_scheme_version IS NULL AND NEW.identity_source_type IS NULL AND NEW.identity_source_id IS NULL\n         AND NEW.safety_authorization_id IS NULL\n         AND NEW.reservation_kind = 'protective_stop'\n         AND NEW.originating_contingent_authorization_id IS NOT NULL AND NEW.parent_entry_reservation_id IS NOT NULL\n         AND NOT EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE')\n         AND EXISTS (\n             SELECT 1 FROM contingent_protective_authorizations cpa\n             JOIN entry_reservations er ON er.entry_reservation_id = cpa.entry_reservation_id\n             JOIN position_episodes pe ON pe.position_episode_id = cpa.position_episode_id\n             JOIN oto_expected_children oec ON oec.contingent_authorization_id = cpa.contingent_authorization_id\n             JOIN oto_children oc ON oc.expected_child_spec_id = oec.expected_child_spec_id\n             JOIN orders child_o ON child_o.client_order_id = oc.child_client_order_id\n             WHERE cpa.contingent_authorization_id = NEW.originating_contingent_authorization_id\n               AND cpa.entry_reservation_id = NEW.parent_entry_reservation_id\n               AND cpa.position_episode_id = NEW.position_episode_id\n               AND pe.state = 'OPEN'\n               AND er.trigger_key = NEW.trigger_key\n               AND cpa.symbol = NEW.symbol AND cpa.strategy_id = NEW.strategy_id\n               AND oec.symbol = NEW.symbol AND oec.quantity_scale = NEW.quantity_scale\n               AND NEW.granted_quantity <= oec.max_quantity\n         ))\n    )\n    BEGIN SELECT RAISE(ABORT, 'close reservation insertion requires either no active hold, a fully matching unlinked unexpired safety authorization, or a fully matching resolved OTO child chain -- with no claim, quarantine, or identity fields set'); END\n    "  # noqa: E501
)

V5_INSERT_SHAPE_TRIGGER_DDL = V5_INSERT_SHAPE_TRIGGER_DDL.replace(
    "AND cpa.position_episode_id = NEW.position_episode_id\n               AND pe.state = 'OPEN'",
    "AND cpa.position_episode_id = NEW.position_episode_id\n"
    "               AND cpa.state = 'CONVERTED'\n               AND pe.state = 'OPEN'",
)
V5_INSERT_SHAPE_TRIGGER_DDL = V5_INSERT_SHAPE_TRIGGER_DDL.replace(
    "AND oec.symbol = NEW.symbol AND oec.quantity_scale = NEW.quantity_scale\n"
    "               AND NEW.granted_quantity <= oec.max_quantity",
    "AND oec.symbol = NEW.symbol AND oec.quantity_scale = NEW.quantity_scale\n"
    "               AND oec.price_scale = NEW.price_scale\n"
    "               AND child_o.strategy_id = NEW.strategy_id AND child_o.symbol = NEW.symbol\n"
    "               AND child_o.side = oec.side AND child_o.order_type = oec.order_type\n"
    "               AND child_o.time_in_force = oec.time_in_force\n"
    "               AND NEW.granted_quantity <= oec.max_quantity",
)
# Task 2 fix round 1: the OTO branch above proved trigger/symbol/strategy/
# scale/quantity agreement across the whole chain but never proved the
# resolved child order itself was still economically live -- a terminal
# (filled/canceled/rejected/expired), HELD, or pending_submit child, a
# child missing a real broker-assigned identity, one whose filled/open
# quantity no longer matches, one linked to the wrong parent order, or one
# whose reservation covers less than its full currently-open quantity all
# used to be silently authorized/claimed. Every predicate below is on the
# resolved child's own `orders` row or its `oto_expected_children`/`cpa`/
# `entry_reservations` chain -- none touches the shape/state predicates
# above it.
V5_INSERT_SHAPE_TRIGGER_DDL = V5_INSERT_SHAPE_TRIGGER_DDL.replace(
    "AND child_o.time_in_force = oec.time_in_force\n"
    "               AND NEW.granted_quantity <= oec.max_quantity",
    "AND child_o.time_in_force = oec.time_in_force\n"
    "               AND oec.parent_client_order_id = cpa.parent_client_order_id\n"
    "               AND er.quantity_scale = NEW.quantity_scale\n"
    "               AND cpa.quantity_scale = NEW.quantity_scale\n"
    "               AND pe.quantity_scale = NEW.quantity_scale\n"
    "               AND er.state IN ('CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED')\n"
    "               AND er.claimed_client_order_id = cpa.parent_client_order_id\n"
    "               AND er.original_quantity = cpa.authorized_quantity\n"
    "               AND cpa.authorized_quantity = cpa.activated_quantity\n"
    "               AND cpa.activated_quantity = cpa.converted_quantity\n"
    "               AND cpa.converted_quantity = oec.max_quantity\n"
    "               AND pe.max_attributed_quantity_reached = cpa.converted_quantity\n"
    "               AND NEW.requested_quantity = NEW.granted_quantity\n"
    "               AND NEW.granted_quantity = NEW.remaining_quantity\n"
    "               AND child_o.status IN ('submitted','partially_filled')\n"
    "               AND child_o.filled_quantity >= 0\n"
    "               AND child_o.filled_quantity <= child_o.quantity\n"
    "               AND child_o.broker_order_id IS NOT NULL\n"
    "               AND length(child_o.broker_order_id) > 0\n"
    "               AND trim(child_o.broker_order_id) = child_o.broker_order_id\n"
    "               AND child_o.quantity = "
    "CAST(oec.max_quantity AS REAL) / POW(10, oec.quantity_scale)\n"
    "               AND child_o.stop_price = "
    "CAST(oec.stop_price AS REAL) / POW(10, oec.price_scale)\n"
    "               AND ((child_o.order_type = 'stop' AND child_o.limit_price IS NULL)\n"
    "                    OR (child_o.order_type = 'stop_limit' "
    "AND child_o.limit_price IS NOT NULL))\n"
    "               AND (child_o.quantity - child_o.filled_quantity)\n"
    "                   = CAST(NEW.granted_quantity AS REAL) / POW(10, NEW.quantity_scale)\n"
    "               AND NEW.granted_quantity <= oec.max_quantity",
)

V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL: str = (
    "\n    CREATE TRIGGER trg_close_reservation_expected_client_order_id_assignment\n    BEFORE UPDATE OF expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, identity_source_type, identity_source_id\n    ON close_reservations\n    WHEN NOT (\n        (NEW.expected_client_order_id IS OLD.expected_client_order_id AND NEW.client_order_id_scheme IS OLD.client_order_id_scheme\n         AND NEW.client_order_id_scheme_version IS OLD.client_order_id_scheme_version AND NEW.identity_source_type IS OLD.identity_source_type\n         AND NEW.identity_source_id IS OLD.identity_source_id)\n        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'\n            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL\n            AND OLD.reservation_kind = 'strategy_exit' AND OLD.safety_authorization_id IS NULL\n            AND NEW.client_order_id_scheme = 'strategy_signal_v1' AND NEW.client_order_id_scheme_version = 1\n            AND NEW.identity_source_type = 'trigger_signal_envelope' AND NEW.identity_source_id = NEW.trigger_key\n            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0\n            AND EXISTS (SELECT 1 FROM trigger_signal_envelopes e WHERE e.trigger_key = NEW.identity_source_id\n                        AND e.strategy_id = NEW.strategy_id AND e.symbol = NEW.symbol))\n        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'\n            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL\n            AND OLD.reservation_kind = 'pending_entry_partial_close' AND OLD.safety_authorization_id IS NULL\n            AND OLD.parent_entry_reservation_id IS NOT NULL\n            AND NEW.client_order_id_scheme = 'strategy_signal_v1' AND NEW.client_order_id_scheme_version = 1\n            AND NEW.identity_source_type = 'trigger_signal_envelope'\n            AND NEW.identity_source_id = (SELECT trigger_key FROM entry_reservations WHERE entry_reservation_id = OLD.parent_entry_reservation_id)\n            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0\n            AND EXISTS (SELECT 1 FROM entry_reservations p JOIN trigger_signal_envelopes e ON e.trigger_key = p.trigger_key\n                        WHERE p.entry_reservation_id = OLD.parent_entry_reservation_id\n                          AND p.strategy_id = OLD.strategy_id AND p.symbol = OLD.symbol))\n        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'\n            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL\n            AND OLD.safety_authorization_id IS NOT NULL\n            AND NEW.client_order_id_scheme = 'safety_authorization_v1' AND NEW.client_order_id_scheme_version = 1\n            AND NEW.identity_source_type = 'safety_authorization' AND NEW.identity_source_id = OLD.safety_authorization_id\n            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0\n            AND EXISTS (SELECT 1 FROM hold_safety_authorizations hsa\n                        WHERE hsa.safety_authorization_id = OLD.safety_authorization_id\n                          AND hsa.linked_close_reservation_id = OLD.close_reservation_id\n                          AND hsa.expected_client_order_id = NEW.expected_client_order_id))\n        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'\n            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL\n            AND OLD.reservation_kind = 'protective_stop' AND OLD.safety_authorization_id IS NULL\n            AND OLD.originating_contingent_authorization_id IS NOT NULL AND OLD.parent_entry_reservation_id IS NOT NULL\n            AND NEW.client_order_id_scheme = 'oto_child_v1' AND NEW.client_order_id_scheme_version = 1\n            AND NEW.identity_source_type = 'oto_expected_child'\n            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0\n            AND EXISTS (SELECT 1 FROM contingent_protective_authorizations cpa\n                        JOIN entry_reservations er ON er.entry_reservation_id = cpa.entry_reservation_id\n                        JOIN position_episodes pe ON pe.position_episode_id = cpa.position_episode_id\n                        JOIN oto_expected_children oec ON oec.contingent_authorization_id = cpa.contingent_authorization_id\n                        JOIN oto_children oc ON oc.expected_child_spec_id = oec.expected_child_spec_id\n                        WHERE cpa.contingent_authorization_id = OLD.originating_contingent_authorization_id\n                          AND cpa.entry_reservation_id = OLD.parent_entry_reservation_id\n                          AND cpa.position_episode_id = OLD.position_episode_id\n                          AND cpa.state = 'CONVERTED'\n                          AND pe.state = 'OPEN'\n                          AND er.trigger_key = OLD.trigger_key\n                          AND cpa.symbol = OLD.symbol AND cpa.strategy_id = OLD.strategy_id\n                          AND oec.symbol = OLD.symbol AND oec.quantity_scale = OLD.quantity_scale\n                          AND OLD.granted_quantity <= oec.max_quantity\n                          AND NEW.identity_source_id = oec.expected_child_spec_id\n                          AND NEW.expected_client_order_id = oc.child_client_order_id))\n    )\n    BEGIN SELECT RAISE(ABORT, 'expected client-order identity may only be assigned once, while RESERVED/unclaimed/unquarantined/linked-if-safety, bound to its exact source, never combined with a state change'); END\n    "  # noqa: E501
)
V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL = V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL.replace(
    "JOIN oto_children oc ON oc.expected_child_spec_id = oec.expected_child_spec_id\n"
    "                        WHERE cpa.contingent_authorization_id",
    "JOIN oto_children oc ON oc.expected_child_spec_id = oec.expected_child_spec_id\n"
    "                        JOIN orders child_o ON child_o.client_order_id = "
    "oc.child_client_order_id\n"
    "                        WHERE cpa.contingent_authorization_id",
).replace(
    "AND oec.symbol = OLD.symbol AND oec.quantity_scale = OLD.quantity_scale\n"
    "                          AND OLD.granted_quantity <= oec.max_quantity",
    "AND oec.symbol = OLD.symbol AND oec.quantity_scale = OLD.quantity_scale\n"
    "                          AND oec.price_scale = OLD.price_scale\n"
    "                          AND child_o.strategy_id = OLD.strategy_id "
    "AND child_o.symbol = OLD.symbol\n"
    "                          AND child_o.side = oec.side "
    "AND child_o.order_type = oec.order_type\n"
    "                          AND child_o.time_in_force = oec.time_in_force\n"
    "                          AND OLD.granted_quantity <= oec.max_quantity",
)
# Task 2 fix round 1: mirrors the insert-shape trigger's new economic-
# exactness predicates (see its own comment above) -- identity assignment
# re-proves the resolved child is still live/exact at UPDATE time, not
# merely trusting whatever was true when the close_reservations row was
# first inserted (a fill can land in between).
V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL = V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL.replace(
    "AND child_o.time_in_force = oec.time_in_force\n"
    "                          AND OLD.granted_quantity <= oec.max_quantity",
    "AND child_o.time_in_force = oec.time_in_force\n"
    "                          AND oec.parent_client_order_id = cpa.parent_client_order_id\n"
    "                          AND er.quantity_scale = OLD.quantity_scale\n"
    "                          AND cpa.quantity_scale = OLD.quantity_scale\n"
    "                          AND pe.quantity_scale = OLD.quantity_scale\n"
    "                          AND er.state IN "
    "('CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED')\n"
    "                          AND er.claimed_client_order_id = cpa.parent_client_order_id\n"
    "                          AND er.original_quantity = cpa.authorized_quantity\n"
    "                          AND cpa.authorized_quantity = cpa.activated_quantity\n"
    "                          AND cpa.activated_quantity = cpa.converted_quantity\n"
    "                          AND cpa.converted_quantity = oec.max_quantity\n"
    "                          AND pe.max_attributed_quantity_reached = cpa.converted_quantity\n"
    "                          AND OLD.requested_quantity = OLD.granted_quantity\n"
    "                          AND OLD.granted_quantity = OLD.remaining_quantity\n"
    "                          AND child_o.status IN ('submitted','partially_filled')\n"
    "                          AND child_o.filled_quantity >= 0\n"
    "                          AND child_o.filled_quantity <= child_o.quantity\n"
    "                          AND child_o.broker_order_id IS NOT NULL\n"
    "                          AND length(child_o.broker_order_id) > 0\n"
    "                          AND trim(child_o.broker_order_id) = child_o.broker_order_id\n"
    "                          AND child_o.quantity = "
    "CAST(oec.max_quantity AS REAL) / POW(10, oec.quantity_scale)\n"
    "                          AND child_o.stop_price = "
    "CAST(oec.stop_price AS REAL) / POW(10, oec.price_scale)\n"
    "                          AND ((child_o.order_type = 'stop' AND child_o.limit_price IS NULL)\n"
    "                               OR (child_o.order_type = 'stop_limit' "
    "AND child_o.limit_price IS NOT NULL))\n"
    "                          AND (child_o.quantity - child_o.filled_quantity)\n"
    "                              = CAST(OLD.granted_quantity AS REAL) "
    "/ POW(10, OLD.quantity_scale)\n"
    "                          AND OLD.granted_quantity <= oec.max_quantity",
)

# ---------------------------------------------------------------------------
# Task 2 fix round 2: round 1 proved trigger/symbol/strategy/scale/quantity
# agreement across the OTO chain and that the resolved child order was still
# economically live, but never independently re-derived the *parent* BUY
# order's own evidence (side, canonical broker identity, real quantity/fill,
# status, average price) from `orders`, never distinguished the CPA's
# "authorized" quantity (the entry reservation's original size) from its
# "converted" quantity (what actually filled and is now being protected --
# they previously had to be equal, which silently forbade the ordinary
# partial-fill case), never required the entry reservation itself to be in a
# genuinely filled state with coherent released/filled/remaining quantities,
# never required the OPEN episode's own opening evidence to agree with the
# entry reservation actually named by *this* close reservation (a CPA can
# name any entry_reservation_id/position_episode_id pair; nothing before
# this bound the episode's own `opening_entry_reservation_id`/`opening_
# fill_id` to it), and only loosely validated broker-assigned order
# identities (presence and no leading/trailing whitespace, not the full
# canonical character set or a length ceiling). Every predicate below is
# proven against the parent order's own `orders`/`fills` rows, the entry
# reservation's own fill columns, or the episode's own opening-evidence
# columns -- none weakens or replaces a round 1 predicate still in force.
# ---------------------------------------------------------------------------


def _v5_canonical_broker_order_id_predicate(column: str, indent: str) -> str:
    """1..128 BLOB bytes, each byte a printable ASCII character 0x21..0x7E
    (excluding space, every control character, DEL, and any non-ASCII
    byte). SQLite's TEXT `length()`/`GLOB` both stop scanning at the first
    embedded NUL byte, so a NUL anywhere in the value is invisible to a
    length/GLOB-only predicate on the raw column -- `CAST(... AS BLOB)`
    makes `length()` count every byte, and walking `hex()` of that blob two
    hex digits at a time (which can never itself contain a NUL, since hex
    digits are plain characters) lets each original byte be range-checked
    safely, including a byte that was NUL."""
    blob = f"CAST({column} AS BLOB)"
    hexed = f"hex({blob})"
    return (
        f"length({blob}) BETWEEN 1 AND 128\n"
        f"{indent}AND NOT EXISTS (\n"
        f"{indent}    WITH RECURSIVE byte_pos(p) AS (\n"
        f"{indent}        SELECT 1\n"
        f"{indent}        UNION ALL\n"
        f"{indent}        SELECT p + 2 FROM byte_pos WHERE p + 2 < length({hexed})\n"
        f"{indent}    )\n"
        f"{indent}    SELECT 1 FROM byte_pos\n"
        f"{indent}    WHERE substr({hexed}, p, 2) GLOB '[018-9A-F]?'\n"
        f"{indent}       OR substr({hexed}, p, 2) IN ('20','7F')\n"
        f"{indent})"
    )


V5_INSERT_SHAPE_TRIGGER_DDL = V5_INSERT_SHAPE_TRIGGER_DDL.replace(
    "JOIN orders child_o ON child_o.client_order_id = oc.child_client_order_id\n",
    "JOIN orders child_o ON child_o.client_order_id = oc.child_client_order_id\n"
    "             JOIN orders parent_o ON parent_o.client_order_id = er.claimed_client_order_id\n"
    "             JOIN fills opening_f ON opening_f.fill_id = pe.opening_fill_id\n",
)
V5_INSERT_SHAPE_TRIGGER_DDL = V5_INSERT_SHAPE_TRIGGER_DDL.replace(
    "AND er.state IN ('CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED')",
    "AND er.state IN ('PARTIALLY_FILLED','FILLED')\n"
    "               AND er.released_quantity = 0\n"
    "               AND er.filled_quantity > 0\n"
    "               AND ((er.state = 'FILLED' AND er.remaining_quantity = 0)\n"
    "                    OR (er.state = 'PARTIALLY_FILLED' AND er.remaining_quantity > 0))",
)
V5_INSERT_SHAPE_TRIGGER_DDL = V5_INSERT_SHAPE_TRIGGER_DDL.replace(
    "AND cpa.authorized_quantity = cpa.activated_quantity\n"
    "               AND cpa.activated_quantity = cpa.converted_quantity\n"
    "               AND cpa.converted_quantity = oec.max_quantity\n",
    "AND cpa.converted_quantity = er.filled_quantity\n"
    "               AND cpa.converted_quantity = oec.max_quantity\n",
)
V5_INSERT_SHAPE_TRIGGER_DDL = V5_INSERT_SHAPE_TRIGGER_DDL.replace(
    "AND child_o.status IN ('submitted','partially_filled')\n"
    "               AND child_o.filled_quantity >= 0\n"
    "               AND child_o.filled_quantity <= child_o.quantity\n"
    "               AND child_o.broker_order_id IS NOT NULL\n"
    "               AND length(child_o.broker_order_id) > 0\n"
    "               AND trim(child_o.broker_order_id) = child_o.broker_order_id\n",
    "AND ((child_o.status = 'submitted' AND child_o.filled_quantity = 0)\n"
    "                    OR (child_o.status = 'partially_filled' AND child_o.filled_quantity > 0\n"
    "                        AND child_o.filled_quantity < child_o.quantity))\n"
    "               AND "
    + _v5_canonical_broker_order_id_predicate("child_o.broker_order_id", "               ")
    + "\n",
)
V5_INSERT_SHAPE_TRIGGER_DDL = V5_INSERT_SHAPE_TRIGGER_DDL.replace(
    "AND pe.max_attributed_quantity_reached = cpa.converted_quantity\n",
    "AND pe.max_attributed_quantity_reached = cpa.converted_quantity\n"
    "               AND pe.strategy_id = NEW.strategy_id AND pe.symbol = NEW.symbol\n"
    "               AND pe.opening_entry_reservation_id = NEW.parent_entry_reservation_id\n"
    "               AND opening_f.client_order_id = er.claimed_client_order_id\n"
    "               AND opening_f.side = 'buy' AND opening_f.symbol = NEW.symbol\n"
    "               AND parent_o.side = 'buy'\n"
    "               AND parent_o.strategy_id = NEW.strategy_id AND parent_o.symbol = NEW.symbol\n"
    "               AND "
    + _v5_canonical_broker_order_id_predicate("parent_o.broker_order_id", "               ")
    + "\n"
    "               AND parent_o.quantity = "
    "CAST(er.original_quantity AS REAL) / POW(10, er.quantity_scale)\n"
    "               AND parent_o.filled_quantity = "
    "CAST(er.filled_quantity AS REAL) / POW(10, er.quantity_scale)\n"
    "               AND typeof(parent_o.quantity) IN ('integer','real')\n"
    "               AND parent_o.quantity > 0 AND parent_o.quantity < 1.0e308\n"
    "               AND typeof(parent_o.filled_quantity) IN ('integer','real')\n"
    "               AND parent_o.filled_quantity > 0\n"
    "               AND parent_o.filled_quantity <= parent_o.quantity\n"
    "               AND parent_o.filled_quantity < 1.0e308\n"
    "               AND ((er.state = 'FILLED' AND parent_o.status = 'filled')\n"
    "                    OR (er.state = 'PARTIALLY_FILLED' "
    "AND parent_o.status = 'partially_filled'))\n"
    "               AND typeof(parent_o.filled_avg_price) IN ('integer','real')\n"
    "               AND parent_o.filled_avg_price > 0 AND parent_o.filled_avg_price < 1.0e308\n"
    "               AND typeof(opening_f.quantity) IN ('integer','real')\n"
    "               AND opening_f.quantity > 0 AND opening_f.quantity < 1.0e308\n"
    "               AND opening_f.quantity = parent_o.filled_quantity\n"
    "               AND typeof(opening_f.price) IN ('integer','real')\n"
    "               AND opening_f.price > 0 AND opening_f.price < 1.0e308\n"
    "               AND opening_f.price = parent_o.filled_avg_price\n",
)

V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL = V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL.replace(
    "JOIN orders child_o ON child_o.client_order_id = oc.child_client_order_id\n",
    "JOIN orders child_o ON child_o.client_order_id = oc.child_client_order_id\n"
    "                        JOIN orders parent_o ON parent_o.client_order_id = "
    "er.claimed_client_order_id\n"
    "                        JOIN fills opening_f ON opening_f.fill_id = pe.opening_fill_id\n",
)
V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL = V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL.replace(
    "AND er.state IN ('CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED')",
    "AND er.state IN ('PARTIALLY_FILLED','FILLED')\n"
    "                          AND er.released_quantity = 0\n"
    "                          AND er.filled_quantity > 0\n"
    "                          AND ((er.state = 'FILLED' AND er.remaining_quantity = 0)\n"
    "                               OR (er.state = 'PARTIALLY_FILLED' "
    "AND er.remaining_quantity > 0))",
)
V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL = V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL.replace(
    "AND cpa.authorized_quantity = cpa.activated_quantity\n"
    "                          AND cpa.activated_quantity = cpa.converted_quantity\n"
    "                          AND cpa.converted_quantity = oec.max_quantity\n",
    "AND cpa.converted_quantity = er.filled_quantity\n"
    "                          AND cpa.converted_quantity = oec.max_quantity\n",
)
V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL = V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL.replace(
    "AND child_o.status IN ('submitted','partially_filled')\n"
    "                          AND child_o.filled_quantity >= 0\n"
    "                          AND child_o.filled_quantity <= child_o.quantity\n"
    "                          AND child_o.broker_order_id IS NOT NULL\n"
    "                          AND length(child_o.broker_order_id) > 0\n"
    "                          AND trim(child_o.broker_order_id) = child_o.broker_order_id\n",
    "AND ((child_o.status = 'submitted' AND child_o.filled_quantity = 0)\n"
    "                               OR (child_o.status = 'partially_filled' "
    "AND child_o.filled_quantity > 0\n"
    "                                   AND child_o.filled_quantity < child_o.quantity))\n"
    "                          AND "
    + _v5_canonical_broker_order_id_predicate(
        "child_o.broker_order_id", "                          "
    )
    + "\n",
)
V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL = V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL.replace(
    "AND pe.max_attributed_quantity_reached = cpa.converted_quantity\n",
    "AND pe.max_attributed_quantity_reached = cpa.converted_quantity\n"
    "                          AND pe.strategy_id = OLD.strategy_id AND pe.symbol = OLD.symbol\n"
    "                          AND pe.opening_entry_reservation_id = "
    "OLD.parent_entry_reservation_id\n"
    "                          AND opening_f.client_order_id = er.claimed_client_order_id\n"
    "                          AND opening_f.side = 'buy' AND opening_f.symbol = OLD.symbol\n"
    "                          AND parent_o.side = 'buy'\n"
    "                          AND parent_o.strategy_id = OLD.strategy_id "
    "AND parent_o.symbol = OLD.symbol\n"
    "                          AND "
    + _v5_canonical_broker_order_id_predicate(
        "parent_o.broker_order_id", "                          "
    )
    + "\n"
    "                          AND parent_o.quantity = "
    "CAST(er.original_quantity AS REAL) / POW(10, er.quantity_scale)\n"
    "                          AND parent_o.filled_quantity = "
    "CAST(er.filled_quantity AS REAL) / POW(10, er.quantity_scale)\n"
    "                          AND typeof(parent_o.quantity) IN ('integer','real')\n"
    "                          AND parent_o.quantity > 0 AND parent_o.quantity < 1.0e308\n"
    "                          AND typeof(parent_o.filled_quantity) IN ('integer','real')\n"
    "                          AND parent_o.filled_quantity > 0\n"
    "                          AND parent_o.filled_quantity <= parent_o.quantity\n"
    "                          AND parent_o.filled_quantity < 1.0e308\n"
    "                          AND ((er.state = 'FILLED' AND parent_o.status = 'filled')\n"
    "                               OR (er.state = 'PARTIALLY_FILLED' "
    "AND parent_o.status = 'partially_filled'))\n"
    "                          AND typeof(parent_o.filled_avg_price) IN ('integer','real')\n"
    "                          AND parent_o.filled_avg_price > 0 "
    "AND parent_o.filled_avg_price < 1.0e308\n"
    "                          AND typeof(opening_f.quantity) IN ('integer','real')\n"
    "                          AND opening_f.quantity > 0 AND opening_f.quantity < 1.0e308\n"
    "                          AND opening_f.quantity = parent_o.filled_quantity\n"
    "                          AND typeof(opening_f.price) IN ('integer','real')\n"
    "                          AND opening_f.price > 0 AND opening_f.price < 1.0e308\n"
    "                          AND opening_f.price = parent_o.filled_avg_price\n",
)

# Apply the canonical CPA accounting invariant after every later v5 trigger
# refinement.  Earlier construction steps replace the same chain fragment;
# keeping this final hardening here prevents a future replacement from
# silently removing it from either admission path.
V5_INSERT_SHAPE_TRIGGER_DDL = V5_INSERT_SHAPE_TRIGGER_DDL.replace(
    "AND cpa.converted_quantity = er.filled_quantity\n"
    "               AND cpa.converted_quantity = oec.max_quantity",
    "AND cpa.activated_quantity + cpa.released_quantity = cpa.authorized_quantity\n"
    "               AND cpa.converted_quantity = cpa.activated_quantity\n"
    "               AND cpa.converted_quantity = er.filled_quantity\n"
    "               AND cpa.converted_quantity = oec.max_quantity",
)
V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL = V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL.replace(
    "AND cpa.converted_quantity = er.filled_quantity\n"
    "                          AND cpa.converted_quantity = oec.max_quantity",
    "AND cpa.activated_quantity + cpa.released_quantity = cpa.authorized_quantity\n"
    "                          AND cpa.converted_quantity = cpa.activated_quantity\n"
    "                          AND cpa.converted_quantity = er.filled_quantity\n"
    "                          AND cpa.converted_quantity = oec.max_quantity",
)


# Task 2 fix round 1, IMPORTANT regression: every branch above proves the
# *identity* columns are being assigned from an exact, live source -- none
# of them constrain any *other* column. Because this trigger fires on
# `BEFORE UPDATE OF <the five identity columns>`, a single UPDATE statement
# that both assigns identity and smuggles in a change to e.g.
# quantity_scale, price_scale, or any requested/granted/filled/remaining/
# released quantity previously sailed through untouched, since every
# branch's own predicates reference only OLD (the pre-update row) for
# those fields, never NEW. The fix is identity-only: an outer guard,
# ANDed across every branch (including the "ordinary" ITSELF-a
# reassignment first branch), requiring every column except the five
# identity columns and `validation_revision` (bumped by a separate AFTER
# UPDATE trigger, never by this one) to stay `NEW IS OLD`.
_V5_IDENTITY_ONLY_NON_IDENTITY_COLUMNS: tuple[str, ...] = (
    "close_reservation_id",
    "trigger_key",
    "position_episode_id",
    "parent_entry_reservation_id",
    "originating_contingent_authorization_id",
    "reservation_kind",
    "strategy_id",
    "symbol",
    "quantity_scale",
    "price_scale",
    "requested_quantity",
    "granted_quantity",
    "filled_quantity",
    "remaining_quantity",
    "released_quantity",
    "state",
    "claimed_client_order_id",
    "supersedes_close_reservation_id",
    "created_at",
    "expires_at",
    "released_at",
    "release_reason",
    "claimed_at",
    "safety_authorization_id",
    "consumption_evidence_id",
    "permanently_quarantined_at",
    "permanent_quarantine_target_id",
)

V5_IDENTITY_ONLY_GUARD_SQL: str = " AND ".join(
    f"NEW.{col} IS OLD.{col}" for col in _V5_IDENTITY_ONLY_NON_IDENTITY_COLUMNS
)

V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL = V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL.replace(
    "ON close_reservations\n    WHEN NOT (\n        "
    "(NEW.expected_client_order_id IS OLD.expected_client_order_id",
    "ON close_reservations\n    WHEN NOT (\n        ("
    + V5_IDENTITY_ONLY_GUARD_SQL
    + ")\n        AND (\n        "
    "(NEW.expected_client_order_id IS OLD.expected_client_order_id",
)
V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL = V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL.replace(
    "AND NEW.expected_client_order_id = oc.child_client_order_id))\n    )\n    "
    "BEGIN SELECT RAISE(ABORT, 'expected client-order identity",
    "AND NEW.expected_client_order_id = oc.child_client_order_id))\n    )\n    )\n    "
    "BEGIN SELECT RAISE(ABORT, 'expected client-order identity",
)

V5_MIGRATION_STATEMENTS: list[str] = (
    [
        V5_CLOSE_RESERVATIONS_REBUILD_TABLE_DDL,
        V5_CLOSE_RESERVATIONS_DATA_COPY_DDL,
        V5_CLOSE_RESERVATIONS_DROP_OLD_DDL,
        V5_CLOSE_RESERVATIONS_RENAME_DDL,
    ]
    + V5_CLOSE_RESERVATIONS_UNCHANGED_TRIGGER_RECREATE_DDL
    + [
        V5_INSERT_SHAPE_TRIGGER_DDL,
        V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL,
    ]
)

MIGRATION_CHECKSUM_V5: str = hashlib.sha256(
    "\n".join(V5_MIGRATION_STATEMENTS).encode("utf-8")
).hexdigest()


class CloseReservationIdentityMigrationError(Exception):
    """Raised when `phase_7b_v5`'s preflight finds an existing
    `close_reservations` row that would violate the rebuilt table's
    identity CHECK (the new `oto_child_v1` OR-branch is additive, so this
    should never actually happen against real data -- it exists as an
    explicit, tested gate rather than a silent assumption). Fails the
    entire `phase_7b_v5` migration closed (full rollback, no partial
    application) rather than installing a stricter-than-intended schema
    over data that cannot satisfy it."""


def _preflight_v5_close_reservations(conn: sqlite3.Connection) -> None:
    """Dry-runs the exact rebuilt `close_reservations` CHECK against every
    already-persisted row: creates the real rebuild table, copies every row
    into it via the real data-copy statement, then unconditionally rolls
    back to a SAVEPOINT taken beforehand -- so this never leaves any trace,
    and the real `_rebuild_close_reservations_for_v5` performs the same
    CREATE/COPY again, for keeps, afterward. A fresh install has no rows
    here at all, so this is a no-op for a fresh database."""
    conn.execute("SAVEPOINT phase_7b_v5_preflight")
    try:
        conn.execute(V5_CLOSE_RESERVATIONS_REBUILD_TABLE_DDL)
        conn.execute(V5_CLOSE_RESERVATIONS_DATA_COPY_DDL)
    except sqlite3.IntegrityError as exc:
        raise CloseReservationIdentityMigrationError(
            "phase_7b_v5 cannot proceed: an existing close_reservations row would violate "
            f"the rebuilt identity CHECK: {exc}"
        ) from exc
    finally:
        conn.execute("ROLLBACK TO SAVEPOINT phase_7b_v5_preflight")
        conn.execute("RELEASE SAVEPOINT phase_7b_v5_preflight")


def _rebuild_close_reservations_for_v5(
    conn: sqlite3.Connection, *, fail_at: str | None = None
) -> None:
    """Performs the real (kept, not rolled back) create/copy/drop/rename of
    `close_reservations`, then recreates every trigger lost by the table
    drop *except* the two `V5_REPLACED_TRIGGER_NAMES` -- those are installed
    afterward by `_replace_v5_triggers`. There are no separate indexes to
    recreate: every uniqueness constraint on this table is inline in its own
    column definition, not a standalone `CREATE INDEX`."""
    conn.execute(V5_CLOSE_RESERVATIONS_REBUILD_TABLE_DDL)
    if fail_at == "v5_after_table_rebuild_create":
        raise InjectedMigrationFailure("v5_after_table_rebuild_create")

    conn.execute(V5_CLOSE_RESERVATIONS_DATA_COPY_DDL)
    if fail_at == "v5_after_data_copy":
        raise InjectedMigrationFailure("v5_after_data_copy")

    conn.execute(V5_CLOSE_RESERVATIONS_DROP_OLD_DDL)
    # See _migrate_v2's identical comment: without this, SQLite's ALTER
    # TABLE RENAME reference-patching pass tries to recompile every trigger
    # that merely mentions "close_reservations" in a subquery while the
    # name is briefly unbound between DROP and RENAME -- and far more
    # triggers across this schema mention close_reservations than mention
    # hold_safety_authorizations.
    conn.execute("PRAGMA legacy_alter_table = ON")
    try:
        conn.execute(V5_CLOSE_RESERVATIONS_RENAME_DDL)
    finally:
        conn.execute("PRAGMA legacy_alter_table = OFF")
    if fail_at == "v5_after_table_swap":
        raise InjectedMigrationFailure("v5_after_table_swap")

    for stmt in V5_CLOSE_RESERVATIONS_UNCHANGED_TRIGGER_RECREATE_DDL:
        conn.execute(stmt)
    if fail_at == "v5_after_unchanged_triggers_recreated":
        raise InjectedMigrationFailure("v5_after_unchanged_triggers_recreated")


def _replace_v5_triggers(conn: sqlite3.Connection, *, fail_at: str | None = None) -> None:
    """Installs the two rebuilt triggers (`V5_REPLACED_TRIGGER_NAMES`) --
    kept separate from `_rebuild_close_reservations_for_v5` so each has its
    own injected-failure phase name."""
    conn.execute(V5_INSERT_SHAPE_TRIGGER_DDL)
    if fail_at == "v5_after_insert_shape_trigger_installed":
        raise InjectedMigrationFailure("v5_after_insert_shape_trigger_installed")

    conn.execute(V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL)
    if fail_at == "v5_after_identity_assignment_trigger_installed":
        raise InjectedMigrationFailure("v5_after_identity_assignment_trigger_installed")


def _verify_phase7d_v7_ownership_transfer(
    conn: sqlite3.Connection,
    current_phase7b_fingerprint: str,
    *,
    expected_repaired_fingerprint: str = _PHASE7D_V7_REPAIRED_PHASE7B_FINGERPRINT,
) -> None:
    """Verify the exact repaired Phase 7D v7 successor for v5 replay.

    Acceptance requires the exact repaired Phase 7B fingerprint plus pinned
    source, ledger, and freshly recomputed fingerprints for both the v1 table
    ownership transfer and v7 invariant restoration. The historical Phase 7B
    v5 ledger is intentionally read-only. `expected_repaired_fingerprint`
    defaults to the pre-v6 pin; `_verify_v5_noop`'s v6-successor branch
    passes the combined v6+Phase-7D-v7 pin instead -- the Phase 7D v1/v7
    ledger/live-fingerprint checks below are otherwise identical either way.
    """
    if current_phase7b_fingerprint != expected_repaired_fingerprint:
        raise MigrationDriftError(
            f"{MIGRATION_VERSION_V5} owned-schema fingerprint has unsanctioned drift: "
            f"currently {current_phase7b_fingerprint!r}, expected exact repaired "
            f"Phase 7D v7 successor {expected_repaired_fingerprint!r}"
        )

    # Local import keeps the predecessor module load independent while making
    # this explicit successor handoff use Phase 7D's authoritative live-
    # fingerprint implementation.  phase7d_schema does not import this module.
    from tradebot.execution.admission import phase7d_schema

    if (
        phase7d_schema.MIGRATION_VERSION != _PHASE7D_V1_TRANSFER_VERSION
        or phase7d_schema.MIGRATION_CHECKSUM != _PHASE7D_V1_TRANSFER_CHECKSUM
        or phase7d_schema.MIGRATION_VERSION_V7 != _PHASE7D_V7_TRANSFER_VERSION
        or phase7d_schema.MIGRATION_CHECKSUM_V7 != _PHASE7D_V7_TRANSFER_CHECKSUM
    ):
        raise MigrationDriftError("the sanctioned Phase 7D ownership-transfer source has drifted")

    phase7d_v1_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (_PHASE7D_V1_TRANSFER_VERSION,),
    ).fetchone()
    if phase7d_v1_row is None:
        raise MigrationDriftError(
            "repaired Phase 7B schema is missing its Phase 7D v1 migration ledger row"
        )
    if phase7d_v1_row["migration_checksum"] != _PHASE7D_V1_TRANSFER_CHECKSUM:
        raise MigrationDriftError(
            f"schema_migrations row for {_PHASE7D_V1_TRANSFER_VERSION} has checksum "
            f"{phase7d_v1_row['migration_checksum']!r}, expected "
            f"{_PHASE7D_V1_TRANSFER_CHECKSUM!r}"
        )
    live_phase7d_v1_fingerprint = phase7d_schema.compute_owned_schema_fingerprint(conn)
    if not (
        phase7d_v1_row["schema_fingerprint"]
        == live_phase7d_v1_fingerprint
        == _PHASE7D_V1_OWNED_SCHEMA_FINGERPRINT
    ):
        raise MigrationDriftError(
            f"{_PHASE7D_V1_TRANSFER_VERSION} ledger fingerprint "
            f"{phase7d_v1_row['schema_fingerprint']!r}, live fingerprint "
            f"{live_phase7d_v1_fingerprint!r}, and pinned fingerprint "
            f"{_PHASE7D_V1_OWNED_SCHEMA_FINGERPRINT!r} must agree"
        )

    phase7d_v7_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (_PHASE7D_V7_TRANSFER_VERSION,),
    ).fetchone()
    if phase7d_v7_row is None:
        raise MigrationDriftError(
            "repaired Phase 7B schema is missing its Phase 7D v7 migration ledger row"
        )
    if phase7d_v7_row["migration_checksum"] != _PHASE7D_V7_TRANSFER_CHECKSUM:
        raise MigrationDriftError(
            f"schema_migrations row for {_PHASE7D_V7_TRANSFER_VERSION} has checksum "
            f"{phase7d_v7_row['migration_checksum']!r}, expected "
            f"{_PHASE7D_V7_TRANSFER_CHECKSUM!r}"
        )
    live_phase7d_v7_fingerprint = phase7d_schema.compute_owned_schema_fingerprint_v7(conn)
    if not (
        phase7d_v7_row["schema_fingerprint"]
        == live_phase7d_v7_fingerprint
        == _PHASE7D_V7_OWNED_SCHEMA_FINGERPRINT
    ):
        raise MigrationDriftError(
            f"{_PHASE7D_V7_TRANSFER_VERSION} ledger fingerprint "
            f"{phase7d_v7_row['schema_fingerprint']!r}, live fingerprint "
            f"{live_phase7d_v7_fingerprint!r}, and pinned fingerprint "
            f"{_PHASE7D_V7_OWNED_SCHEMA_FINGERPRINT!r} must agree"
        )


def _any_phase7d_ledger_evidence(conn: sqlite3.Connection) -> bool:
    """True if `schema_migrations` has a row for any Phase 7D transfer-
    ledger version (`_PHASE7D_TRANSFER_LEDGER_VERSIONS`), regardless of
    whether that row's own checksum/fingerprint is genuine. Used to force
    any Phase 7D ledger evidence at all through the exact v1/v7 handoff
    verifier (`_verify_phase7d_v7_ownership_transfer`) rather than ever
    accepting a "pure" v5/v6 aggregate-fingerprint pin match -- a fake or
    partial Phase 7D ledger row never changes the live Phase-7B-owned
    aggregate fingerprint (Phase 7D tables/triggers are outside its scope),
    so without this check it would otherwise slip past undetected."""
    placeholders = ",".join("?" * len(_PHASE7D_TRANSFER_LEDGER_VERSIONS))
    row = conn.execute(
        f"SELECT 1 FROM schema_migrations WHERE migration_version IN ({placeholders}) LIMIT 1",
        _PHASE7D_TRANSFER_LEDGER_VERSIONS,
    ).fetchone()
    return row is not None


def _verify_v5_noop(conn: sqlite3.Connection, ledger_row: sqlite3.Row) -> None:
    """Checks the ledger checksum, then verifies the live owned-schema
    fingerprint against an immutable, independently pinned value -- never
    merely against the mutable ledger row's own stored fingerprint. A
    ledger-vs-live-only comparison is defeatable by a coordinated attacker/
    corruption that weakens an owned trigger and forges the ledger row's
    `schema_fingerprint` to match the resulting live value, which would
    make the two mutable values trivially agree. The live fingerprint must
    instead match either `_PHASE7B_V5_OWNED_SCHEMA_FINGERPRINT` (genuine,
    untampered historical fresh-v5, and no Phase 7D ledger evidence at all),
    via `_verify_phase7d_v7_ownership_transfer`,
    `_PHASE7D_V7_REPAIRED_PHASE7B_FINGERPRINT` (the exact sanctioned
    Phase 7D v7 successor state), or one of the two sanctioned `phase_7b_v6`
    successor states below (pure v6 with no Phase 7D ledger evidence, or v6
    combined with that same repaired Phase 7D v7 state) -- v6 is v5's only
    sanctioned successor migration, so this extends v5's replay trust to it,
    never a new mutable-ledger==live shortcut. Any Phase 7D ledger evidence
    at all (even a single exact-checksum row for a migration that was never
    actually applied to this database's live schema) disqualifies both
    "pure" pins and routes through the exact v1/v7 handoff verifier
    instead -- a fake/partial Phase 7D ledger row leaves the Phase-7B-owned
    aggregate fingerprint unchanged, so it would otherwise silently pass a
    pure-pin match."""
    if ledger_row["migration_checksum"] != MIGRATION_CHECKSUM_V5:
        raise MigrationDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V5} has checksum "
            f"{ledger_row['migration_checksum']} but source checksum is {MIGRATION_CHECKSUM_V5}"
        )
    current_fingerprint = compute_owned_schema_fingerprint(conn)
    phase8_successor = conn.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version='phase_8_execution_v1'"
    ).fetchone()
    if phase8_successor is not None:
        v7_successor = conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
            (MIGRATION_VERSION_V7,),
        ).fetchone()
        if v7_successor is None:
            from tradebot.execution.admission.phase8_execution_schema import (
                verify_phase7b_successor,
            )

            verify_phase7b_successor(conn, current_fingerprint, ledger_row)
        else:
            from tradebot.execution.admission.phase8_execution_schema import (
                verify_v9_schema_authority_under_phase7b_v7,
            )

            verify_v9_schema_authority_under_phase7b_v7(conn)
        return
    phase7d_evidence = _any_phase7d_ledger_evidence(conn)
    if current_fingerprint == _PHASE7B_V5_OWNED_SCHEMA_FINGERPRINT and not phase7d_evidence:
        if ledger_row["schema_fingerprint"] != current_fingerprint:
            raise MigrationDriftError(
                f"schema_migrations row for {MIGRATION_VERSION_V5} has fingerprint "
                f"{ledger_row['schema_fingerprint']!r} but live fingerprint is "
                f"{current_fingerprint!r}"
            )
        return
    if current_fingerprint == _PHASE7D_V7_REPAIRED_PHASE7B_FINGERPRINT:
        _verify_phase7d_v7_ownership_transfer(conn, current_fingerprint)
        _verify_v5_ledger_fingerprint_is_sanctioned_pre_v6_predecessor(ledger_row)
        return
    if current_fingerprint == _PHASE7B_V6_OWNED_SCHEMA_FINGERPRINT and not phase7d_evidence:
        _verify_v5_ledger_fingerprint_is_sanctioned_pre_v6_predecessor(ledger_row)
        _verify_v6_ledger_and_fingerprint(conn)
        return
    if current_fingerprint == _PHASE7D_V7_REPAIRED_PHASE7B_V6_FINGERPRINT:
        _verify_phase7d_v7_ownership_transfer(
            conn,
            current_fingerprint,
            expected_repaired_fingerprint=_PHASE7D_V7_REPAIRED_PHASE7B_V6_FINGERPRINT,
        )
        _verify_v5_ledger_fingerprint_is_sanctioned_pre_v6_predecessor(ledger_row)
        _verify_v6_ledger_and_fingerprint(conn)
        return
    if phase7d_evidence:
        _verify_phase7d_v7_ownership_transfer(conn, current_fingerprint)
    raise MigrationDriftError(
        f"{MIGRATION_VERSION_V5} owned-schema fingerprint has unsanctioned drift: "
        f"currently {current_fingerprint!r}, matches no sanctioned successor state"
    )


def _write_v5_ledger(conn: sqlite3.Connection, fingerprint: str) -> None:
    conn.execute(
        "INSERT INTO schema_migrations (migration_version, migration_checksum, "
        "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
        (MIGRATION_VERSION_V5, MIGRATION_CHECKSUM_V5, fingerprint, now_epoch_us(), "v5.28"),
    )


def _migrate_v5(conn: sqlite3.Connection, *, fail_at: str | None = None) -> str:
    """Applies exactly the additive `phase_7b_v5` migration: rebuilds
    `close_reservations` with a fourth identity CHECK branch (`oto_child_v1`)
    and two rebuilt triggers admitting a resolved OTO stop-loss child's own
    close reservation without a safety authorization. Requires `phase_7b_v4`
    to have already been applied. Returns 'APPLIED' or 'NOOP_ALREADY_
    APPLIED'; raises `MigrationDriftError` on an existing ledger-row
    checksum or fingerprint disagreement (see `_verify_v5_noop`). A first
    application after Phase 7D has started also requires the exact repaired
    v1/v7 ownership-transfer evidence before writing the v5 ledger. Raises
    on injected (`fail_at`, test-only) or real failure; the transaction is
    always rolled back and `PRAGMA foreign_keys` is always restored to ON."""
    v4_row = conn.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
        (MIGRATION_VERSION_V4,),
    ).fetchone()
    if v4_row is None or v4_row["migration_checksum"] != MIGRATION_CHECKSUM_V4:
        raise Phase7BSchemaVerificationError("phase_7b_v5 requires the exact phase_7b_v4 ledger")

    existing = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V5,),
    ).fetchone()
    if existing is not None:
        _verify_v5_noop(conn, existing)
        return "NOOP_ALREADY_APPLIED"

    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("BEGIN IMMEDIATE")
    try:
        _preflight_v5_close_reservations(conn)
        if fail_at == "v5_after_preflight":
            raise InjectedMigrationFailure("v5_after_preflight")

        _rebuild_close_reservations_for_v5(conn, fail_at=fail_at)
        _replace_v5_triggers(conn, fail_at=fail_at)

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise Phase7BSchemaVerificationError(f"foreign_key_check violations: {violations}")

        fingerprint = compute_owned_schema_fingerprint(conn)
        if _any_phase7d_ledger_evidence(conn):
            _verify_phase7d_v7_ownership_transfer(conn, fingerprint)
        _write_v5_ledger(conn, fingerprint)
        if fail_at == "v5_after_ledger_write":
            raise InjectedMigrationFailure("v5_after_ledger_write")

        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


# ---------------------------------------------------------------------------
# phase_7b_v6 (additive) -- closes the multi-fill trigger dependency gap.
# `trg_close_reservation_insert_shape` and `trg_close_reservation_expected_
# client_order_id_assignment` (both installed by `phase_7b_v5`) each
# required the OPEN episode's single `opening_fill_id` row to equal the
# parent order's own aggregate `filled_quantity`/`filled_avg_price` --
# correct only when the parent filled in exactly one fill. A genuine
# multi-fill parent's opening fill is its *first* fill, not its aggregate,
# so it was wrongly rejected at the trigger layer even though
# `OtoProtectionLifecycleStore.materialize_from_entry_fill`'s own single
# `BEGIN IMMEDIATE` writer (`oto_protection_store._load_and_validate_
# parent_fills`) is already the sole exact-aggregation authority: it sums
# every real fill's scaled-integer quantity, proves the total exactly
# equals the parent's filled quantity, computes the true integer-exact
# weighted-average price, and proves that agrees with the parent's own
# `filled_avg_price` -- all before any write. V6 removes only the two
# `opening_f`-vs-`parent_o` equality predicates from each trigger,
# deriving the new bodies from the exact, byte-identical
# `V5_INSERT_SHAPE_TRIGGER_DDL`/`V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL`
# constants via string removal -- neither V5 constant is mutated, so every
# other predicate (joins/bindings, BUY/symbol, positive/finite scalar
# checks on `opening_f.quantity`/`opening_f.price` themselves, every
# parent/order/entry/CPA/episode/child/hold/live/coverage predicate, and
# every identity-only predicate) survives byte-for-byte. `opening_fill_id`
# remains a positive, exact, parent-bound anchor; SQLite does not add
# `SUM`/weighted-average-over-`REAL` here or anywhere else -- exact
# aggregate authority remains solely the Python writer.
#
# Phase 7D owns only its own six hold triggers on `trigger_integrity_
# holds`/`hold_safety_authorizations`; it never touches either trigger v6
# replaces, so v6's own narrow owned-schema fingerprint
# (`compute_owned_schema_fingerprint_v6`, scoped to exactly these two
# triggers) is stable regardless of whether Phase 7D has been applied --
# unlike `phase_7b_v5`'s full-aggregate fingerprint, v6's own replay
# verification (`_verify_v6_ledger_and_fingerprint`) never needs Phase 7D
# awareness. `_verify_v5_noop` is separately extended (above) to recognize
# v6 as v5's one sanctioned successor migration, using two new
# independently pinned *aggregate* fingerprints (pure v6, and v6 combined
# with the repaired Phase 7D v7 state) alongside the pre-existing pre-v6
# pins.
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V6 = "phase_7b_v6"

V6_REPLACED_TRIGGER_NAMES = V5_REPLACED_TRIGGER_NAMES

V6_INSERT_SHAPE_TRIGGER_DROP_DDL = "DROP TRIGGER trg_close_reservation_insert_shape"
V6_INSERT_SHAPE_TRIGGER_DDL: str = V5_INSERT_SHAPE_TRIGGER_DDL.replace(
    "               AND opening_f.quantity = parent_o.filled_quantity\n", ""
).replace("               AND opening_f.price = parent_o.filled_avg_price\n", "")

V6_IDENTITY_ASSIGNMENT_TRIGGER_DROP_DDL = (
    "DROP TRIGGER trg_close_reservation_expected_client_order_id_assignment"
)
V6_IDENTITY_ASSIGNMENT_TRIGGER_DDL: str = V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL.replace(
    "                          AND opening_f.quantity = parent_o.filled_quantity\n", ""
).replace("                          AND opening_f.price = parent_o.filled_avg_price\n", "")

if (
    V6_INSERT_SHAPE_TRIGGER_DDL == V5_INSERT_SHAPE_TRIGGER_DDL
    or V6_IDENTITY_ASSIGNMENT_TRIGGER_DDL == V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL
):
    raise AssertionError(
        "phase_7b_v6 must strictly narrow the v5 trigger bodies it replaces -- "
        "the opening_f-vs-parent_o equality predicates were not found to remove"
    )

MIGRATION_CHECKSUM_V6: str = hashlib.sha256(
    "\n".join(
        [
            V6_INSERT_SHAPE_TRIGGER_DROP_DDL,
            V6_INSERT_SHAPE_TRIGGER_DDL,
            V6_IDENTITY_ASSIGNMENT_TRIGGER_DROP_DDL,
            V6_IDENTITY_ASSIGNMENT_TRIGGER_DDL,
        ]
    ).encode("utf-8")
).hexdigest()

# The exact `compute_owned_schema_fingerprint_v6` value a genuine,
# untampered `phase_7b_v1`-through-`phase_7b_v6` install produces --
# narrow, over exactly the two triggers this migration owns/replaces.
_PHASE7B_V6_NARROW_OWNED_SCHEMA_FINGERPRINT = (
    "94b8b602836532e3d96fbf9d03319c310fbb64e2dc30e221815e15049361c7e8"
)

# The exact full `compute_owned_schema_fingerprint` (aggregate, matching
# v5's own scope) values a genuine `phase_7b_v1`-through-`phase_7b_v6`
# install produces with, and without, Phase 7D fully applied -- the two
# independent pins `_verify_v5_noop` uses to extend v5's replay trust to
# its sanctioned v6 successor, exactly like
# `_PHASE7B_V5_OWNED_SCHEMA_FINGERPRINT`/`_PHASE7D_V7_REPAIRED_PHASE7B_
# FINGERPRINT` already do for the pre-v6 states. Both are identical
# regardless of whether v6 or the complete Phase 7D v1-v7 handoff applied
# first, since each is a pure function of final installed schema content.
_PHASE7B_V6_OWNED_SCHEMA_FINGERPRINT = (
    "cd3739574aa60fd4ec3565c00d7c5606fe802e55062223fd0876db621570676b"
)
_PHASE7D_V7_REPAIRED_PHASE7B_V6_FINGERPRINT = (
    "cf9cb310f7b90ee2213051e07abacfea9bea72253f7c8849e489e0c59c15ae0e"
)

# Historical `phase_7b_v5` ledger rows may only ever have recorded one of
# these two pre-v6 fingerprints at the moment v5 itself first applied --
# `phase_7b_v6` cannot exist before `phase_7b_v5`'s own ledger row does (it
# requires that row as its prerequisite), so no legitimate v5 ledger row
# can ever have stored a v6-successor fingerprint.
_V5_LEDGER_SANCTIONED_PRE_V6_FINGERPRINTS = frozenset(
    {_PHASE7B_V5_OWNED_SCHEMA_FINGERPRINT, _PHASE7D_V7_REPAIRED_PHASE7B_FINGERPRINT}
)


def _verify_v5_ledger_fingerprint_is_sanctioned_pre_v6_predecessor(
    ledger_row: sqlite3.Row,
) -> None:
    if ledger_row["schema_fingerprint"] not in _V5_LEDGER_SANCTIONED_PRE_V6_FINGERPRINTS:
        raise MigrationDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V5} has fingerprint "
            f"{ledger_row['schema_fingerprint']!r}, which is not a sanctioned pre-v6 "
            "predecessor fingerprint"
        )


def compute_owned_schema_fingerprint_v6(conn: sqlite3.Connection) -> str:
    """Hash of exactly the two triggers `phase_7b_v6` replaces -- Phase 7D
    never touches either one, so this narrow fingerprint is stable
    regardless of whether Phase 7D has been applied, unlike `phase_7b_v5`'s
    full-aggregate `compute_owned_schema_fingerprint`."""
    owned = sorted(V6_REPLACED_TRIGGER_NAMES)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def _verify_v6_ledger_and_fingerprint(conn: sqlite3.Connection) -> None:
    """Independently re-verify `phase_7b_v6`'s own ledger row and narrow
    owned-schema fingerprint against its immutable pin -- never merely
    inferred from the wider aggregate fingerprint matching (mirrors
    `_verify_phase7d_v7_ownership_transfer`'s own re-verification of Phase
    7D's v1/v7 ledger rows): catches a deleted or forged `phase_7b_v6`
    ledger row even when the live installed schema is genuinely v6."""
    row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V6,),
    ).fetchone()
    if row is None:
        raise MigrationDriftError(f"missing {MIGRATION_VERSION_V6} migration ledger row")
    if row["migration_checksum"] != MIGRATION_CHECKSUM_V6:
        raise MigrationDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V6} has checksum "
            f"{row['migration_checksum']!r} but source checksum is {MIGRATION_CHECKSUM_V6!r}"
        )
    live = compute_owned_schema_fingerprint_v6(conn)
    if row["schema_fingerprint"] == live == _PHASE7B_V6_NARROW_OWNED_SCHEMA_FINGERPRINT:
        return
    v7_row = conn.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version=?", (MIGRATION_VERSION_V7,)
    ).fetchone()
    if (
        v7_row is not None
        and row["schema_fingerprint"] == _PHASE7B_V6_NARROW_OWNED_SCHEMA_FINGERPRINT
        and live == _PHASE7B_V7_SUCCESSOR_V6_SCOPE_FINGERPRINT
    ):
        _verify_v7_ledger_and_fingerprint(conn)
        return
    else:
        raise MigrationDriftError(
            f"{MIGRATION_VERSION_V6} narrow owned-schema fingerprint {live!r}, ledger "
            f"fingerprint {row['schema_fingerprint']!r}, and pinned fingerprint "
            f"{_PHASE7B_V6_NARROW_OWNED_SCHEMA_FINGERPRINT!r} must agree"
        )


def _migrate_v6(conn: sqlite3.Connection, *, fail_at: str | None = None) -> str:
    """Applies exactly the additive `phase_7b_v6` migration: replaces the
    two trigger bodies `phase_7b_v5` installed with their narrowed
    successors (module section docstring above). Requires `phase_7b_v5` to
    have already been applied.

    Holds exactly one `BEGIN IMMEDIATE` across the entire call -- the exact
    `phase_7b_v5` ledger row load, its full predecessor verification
    (`_verify_v5_noop`, the same immutable-pin verifier `_migrate_v5`'s own
    replay path uses; a static ledger-checksum comparison alone cannot
    detect a live owned-trigger weakened after `phase_7b_v5` applied, since
    that checksum is a constant hash of this module's DDL source, never a
    function of runtime schema state), the `phase_7b_v6` existing-row check
    and its own no-op verification, trigger replacement, the foreign-key
    check, the ledger write, and (on a genuine new application) a final
    re-verification of the same v5 successor state -- now expected to land
    on one of the sanctioned `phase_7b_v6` aggregate pins -- all before one
    single `COMMIT`. There is no nested transaction (no `SAVEPOINT`) at any
    point. This migration only replaces two trigger bodies (no table
    rebuild), so it never touches `PRAGMA foreign_keys`: the caller's exact
    FK mode is left untouched throughout.

    Returns 'APPLIED' or 'NOOP_ALREADY_APPLIED'; raises
    `Phase7BSchemaVerificationError` if no `phase_7b_v5` ledger row exists
    at all, or `MigrationDriftError` on any predecessor/ledger-row
    checksum or fingerprint disagreement (see `_verify_v5_noop`,
    `_verify_v6_ledger_and_fingerprint`). Raises on injected (`fail_at`,
    test-only) or real failure; the transaction is always rolled back,
    leaving schema and every ledger row byte-identical to immediately
    before the call."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        v5_row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V5,),
        ).fetchone()
        if v5_row is None:
            raise Phase7BSchemaVerificationError(
                f"{MIGRATION_VERSION_V6} requires the exact {MIGRATION_VERSION_V5} ledger"
            )
        _verify_v5_noop(conn, v5_row)

        existing = conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
            (MIGRATION_VERSION_V6,),
        ).fetchone()
        if existing is not None:
            _verify_v6_ledger_and_fingerprint(conn)
            conn.execute("COMMIT")
            return "NOOP_ALREADY_APPLIED"

        conn.execute(V6_INSERT_SHAPE_TRIGGER_DROP_DDL)
        conn.execute(V6_INSERT_SHAPE_TRIGGER_DDL)
        if fail_at == "v6_after_insert_shape_trigger_replaced":
            raise InjectedMigrationFailure("v6_after_insert_shape_trigger_replaced")

        conn.execute(V6_IDENTITY_ASSIGNMENT_TRIGGER_DROP_DDL)
        conn.execute(V6_IDENTITY_ASSIGNMENT_TRIGGER_DDL)
        if fail_at == "v6_after_identity_assignment_trigger_replaced":
            raise InjectedMigrationFailure("v6_after_identity_assignment_trigger_replaced")

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise Phase7BSchemaVerificationError(f"foreign_key_check violations: {violations}")

        fingerprint = compute_owned_schema_fingerprint_v6(conn)
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
            (MIGRATION_VERSION_V6, MIGRATION_CHECKSUM_V6, fingerprint, now_epoch_us(), "v5.28"),
        )
        if fail_at == "v6_after_ledger_write":
            raise InjectedMigrationFailure("v6_after_ledger_write")

        v5_row_after = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V5,),
        ).fetchone()
        _verify_v5_noop(conn, v5_row_after)
        if fail_at == "v6_after_successor_reverification":
            raise InjectedMigrationFailure("v6_after_successor_reverification")

        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise


def migrate_phase7b_schema(conn: sqlite3.Connection, *, fail_at: str | None = None) -> str:
    """Applies the complete Phase 7B migration against a connection that
    already has the Phase 7A schema (`schema.init_schema()`): `phase_7b_v1`
    (`_migrate_v1`, unchanged in structure and byte-identical to the
    byte-attested preflight manifest), immediately followed by the additive
    `phase_7b_v2` (`_migrate_v2`, module docstring's "Phase 7C remediation,
    2026-08-02 (IMPORTANT 3 fix)" paragraph), immediately followed by the
    additive `phase_7b_v3` (`_migrate_v3`, "phase_7b_v3" section above),
    immediately followed by the additive `phase_7b_v4` (`_migrate_v4`,
    "phase_7b_v4" section above), immediately followed by the additive
    `phase_7b_v5` (`_migrate_v5`, "phase_7b_v5" section above), immediately
    followed by the additive `phase_7b_v6` (`_migrate_v6`, "phase_7b_v6"
    section above) — each in its own transaction, each independently
    drift-checked against its own checksum. A fresh install and a genuine
    `phase_7b_v1`-then-`v2`-then-`v3`-then-`v4`-then-`v5`-then-`v6` upgrade
    both end at this same function call, converging on byte-identical
    final schema.

    Returns 'APPLIED' if any migration actually applied in this call, or
    'NOOP_ALREADY_APPLIED' if all six were already applied. Raises
    `MigrationDriftError` if any existing ledger row's checksum (or, for
    `phase_7b_v5`/`phase_7b_v6`, fingerprint) disagrees with this module's
    current DDL. `fail_at` accepts any migration's own phase names
    (`_migrate_v1`'s nine, `_migrate_v2`'s five, `_migrate_v3`'s three,
    `_migrate_v4`'s four, `_migrate_v5`'s eight, or `_migrate_v6`'s four,
    all disjoint) as a test-only injection seam; each later migration is
    never attempted if an earlier one raises.

    Deliberately NOT called from `schema.init_schema()` in this slice —
    callers that need the Phase 7B tables to exist must call this
    explicitly. See module docstring.
    """
    v1_result = _migrate_v1(conn, fail_at=fail_at)
    v2_result = _migrate_v2(conn, fail_at=fail_at)
    v3_result = _migrate_v3(conn, fail_at=fail_at)
    v4_result = _migrate_v4(conn, fail_at=fail_at)
    v5_result = _migrate_v5(conn, fail_at=fail_at)
    v6_result = _migrate_v6(conn, fail_at=fail_at)
    if "APPLIED" in (v1_result, v2_result, v3_result, v4_result, v5_result, v6_result):
        return "APPLIED"
    return "NOOP_ALREADY_APPLIED"


# ---------------------------------------------------------------------------
# phase_7b_v7 (additive) -- exact live partial-entry protective authority.
# Applied only after the complete Phase 8 v9 chain is present. The v1-v6
# entry point above remains the historical predecessor installer so a fresh
# database reaches Phase 8 v9 before this successor changes Phase 7B's
# aggregate fingerprint.
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V7 = "phase_7b_v7_partial_entry_protection"
V7_REPLACED_TRIGGER_NAMES = frozenset({"trg_close_reservation_insert_shape"})
V7_INSERT_SHAPE_TRIGGER_DROP_DDL = "DROP TRIGGER trg_close_reservation_insert_shape"

V7_PARTIAL_ENTRY_BRANCH_DDL = """        OR
        (NEW.state = 'RESERVED' AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL
         AND NEW.consumption_evidence_id IS NULL
         AND NEW.permanently_quarantined_at IS NULL
         AND NEW.permanent_quarantine_target_id IS NULL
         AND NEW.validation_revision = 0 AND NEW.safety_authorization_id IS NULL
         AND NEW.reservation_kind = 'protective_stop'
         AND NEW.originating_contingent_authorization_id IS NOT NULL
         AND NEW.parent_entry_reservation_id IS NOT NULL
         AND NEW.expected_client_order_id IS NOT NULL
         AND NEW.client_order_id_scheme = 'oto_child_v1' AND NEW.client_order_id_scheme_version = 1
         AND NEW.identity_source_type = 'oto_expected_child' AND NEW.identity_source_id IS NOT NULL
         AND NOT EXISTS (
             SELECT 1 FROM trigger_integrity_holds
             WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE'
         )
         AND EXISTS (
             SELECT 1 FROM sqlite_master
             WHERE type = 'trigger' AND name = 'trg_entry_reservation_state_transition'
         )
         AND EXISTS (
             SELECT 1 FROM contingent_protective_authorizations cpa
             JOIN entry_reservations er ON er.entry_reservation_id = cpa.entry_reservation_id
             JOIN position_episodes pe ON pe.position_episode_id = cpa.position_episode_id
             JOIN oto_expected_children oec
               ON oec.contingent_authorization_id = cpa.contingent_authorization_id
             JOIN oto_children oc ON oc.expected_child_spec_id = oec.expected_child_spec_id
             JOIN orders child_o ON child_o.client_order_id = oc.child_client_order_id
             JOIN orders parent_o ON parent_o.client_order_id = er.claimed_client_order_id
             JOIN fills opening_f ON opening_f.fill_id = pe.opening_fill_id
             WHERE cpa.contingent_authorization_id = NEW.originating_contingent_authorization_id
               AND cpa.entry_reservation_id = NEW.parent_entry_reservation_id
               AND cpa.position_episode_id = NEW.position_episode_id
               AND cpa.state = 'CONVERTED' AND pe.state = 'OPEN'
               AND er.trigger_key = NEW.trigger_key
               AND er.state = 'PARTIALLY_FILLED'
               AND er.filled_quantity > 0 AND er.filled_quantity < er.original_quantity
               AND er.released_quantity = 0
               AND er.remaining_quantity = er.original_quantity - er.filled_quantity
               AND er.claimed_client_order_id = cpa.parent_client_order_id
               AND cpa.symbol = NEW.symbol AND cpa.strategy_id = NEW.strategy_id
               AND cpa.quantity_scale = NEW.quantity_scale
               AND cpa.authorized_quantity = er.original_quantity
               AND cpa.released_quantity = 0
               AND cpa.activated_quantity = er.filled_quantity
               AND cpa.converted_quantity = er.filled_quantity
               AND pe.strategy_id = NEW.strategy_id AND pe.symbol = NEW.symbol
               AND pe.quantity_scale = NEW.quantity_scale
               AND pe.opening_entry_reservation_id = NEW.parent_entry_reservation_id
               AND pe.max_attributed_quantity_reached = er.filled_quantity
               AND oec.parent_client_order_id = cpa.parent_client_order_id
               AND oec.symbol = NEW.symbol
               AND oec.quantity_scale = NEW.quantity_scale AND oec.price_scale = NEW.price_scale
               AND oec.max_quantity = er.filled_quantity
               AND oc.child_client_order_id = NEW.expected_client_order_id
               AND oec.expected_child_spec_id = NEW.identity_source_id
               AND child_o.client_order_id = NEW.expected_client_order_id
               AND child_o.strategy_id = NEW.strategy_id AND child_o.symbol = NEW.symbol
               AND child_o.side = oec.side AND child_o.order_type = oec.order_type
               AND child_o.time_in_force = oec.time_in_force
               AND child_o.status = 'submitted' AND child_o.filled_quantity = 0
               AND length(CAST(parent_o.broker_order_id AS BLOB)) BETWEEN 1 AND 128
               AND length(CAST(child_o.broker_order_id AS BLOB)) BETWEEN 1 AND 128
               AND parent_o.side = 'buy'
               AND parent_o.strategy_id = NEW.strategy_id AND parent_o.symbol = NEW.symbol
               AND parent_o.status = 'partially_filled'
               AND parent_o.quantity =
                   CAST(er.original_quantity AS REAL) / POW(10, er.quantity_scale)
               AND parent_o.filled_quantity =
                   CAST(er.filled_quantity AS REAL) / POW(10, er.quantity_scale)
               AND typeof(parent_o.filled_avg_price) IN ('integer','real')
               AND parent_o.filled_avg_price > 0 AND parent_o.filled_avg_price < 1.0e308
               AND opening_f.client_order_id = er.claimed_client_order_id
               AND opening_f.side = 'buy' AND opening_f.symbol = NEW.symbol
               AND typeof(opening_f.quantity) IN ('integer','real')
               AND opening_f.quantity > 0 AND opening_f.quantity < 1.0e308
               AND typeof(opening_f.price) IN ('integer','real')
               AND opening_f.price > 0 AND opening_f.price < 1.0e308
               AND child_o.quantity = CAST(er.filled_quantity AS REAL) / POW(10, er.quantity_scale)
               AND child_o.stop_price = CAST(oec.stop_price AS REAL) / POW(10, oec.price_scale)
               AND ((child_o.order_type = 'stop' AND child_o.limit_price IS NULL)
                    OR (child_o.order_type = 'stop_limit' AND child_o.limit_price IS NOT NULL))
               AND NEW.requested_quantity = er.filled_quantity
               AND NEW.granted_quantity = er.filled_quantity
               AND NEW.remaining_quantity = er.filled_quantity
         ))
"""

_V7_INSERTION_POINT = "    )\n    BEGIN SELECT RAISE"
if V6_INSERT_SHAPE_TRIGGER_DDL.count(_V7_INSERTION_POINT) != 1:
    raise AssertionError("phase_7b_v7 insertion point is not unique")
V7_INSERT_SHAPE_TRIGGER_DDL = V6_INSERT_SHAPE_TRIGGER_DDL.replace(
    _V7_INSERTION_POINT,
    V7_PARTIAL_ENTRY_BRANCH_DDL + _V7_INSERTION_POINT,
)
if (
    V7_INSERT_SHAPE_TRIGGER_DDL.replace(V7_PARTIAL_ENTRY_BRANCH_DDL, "", 1)
    != V6_INSERT_SHAPE_TRIGGER_DDL
):
    raise AssertionError("phase_7b_v7 must add exactly one fourth OR branch")

MIGRATION_CHECKSUM_V7 = hashlib.sha256(
    (V7_INSERT_SHAPE_TRIGGER_DROP_DDL + "\n" + V7_INSERT_SHAPE_TRIGGER_DDL).encode("utf-8")
).hexdigest()

_PHASE7B_V7_NARROW_OWNED_SCHEMA_FINGERPRINT = (
    "fe09a4d237f5362b38a754e074aaf29d3d2cc5f0cf7f9ceeccbf404ff528079c"
)
_PHASE7B_V7_SUCCESSOR_V6_SCOPE_FINGERPRINT = (
    "58a6cb0646b4cc30a65afab709b47b1f462ee9f299e01836d93d3d734386d02c"
)


def compute_owned_schema_fingerprint_v7(conn: sqlite3.Connection) -> str:
    row = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
        ("trg_close_reservation_insert_shape",),
    ).fetchone()
    material = "" if row is None else f"{row['name']}:{row['sql']}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def _verify_v7_ledger_and_fingerprint(conn: sqlite3.Connection) -> None:
    row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V7,),
    ).fetchone()
    if row is None or row["migration_checksum"] != MIGRATION_CHECKSUM_V7:
        raise MigrationDriftError("missing or invalid phase_7b_v7 migration ledger row")
    live = compute_owned_schema_fingerprint_v7(conn)
    if not (row["schema_fingerprint"] == live == _PHASE7B_V7_NARROW_OWNED_SCHEMA_FINGERPRINT):
        raise MigrationDriftError("phase_7b_v7 trigger fingerprint has drifted")


def migrate_phase7b_partial_entry_protection_v7(
    conn: sqlite3.Connection, *, fail_at: str | None = None
) -> str:
    """Install or verify the post-Phase-8 exact partial-entry trigger successor."""
    from tradebot.execution.admission.phase8_execution_schema import (
        verify_v9_schema_authority,
        verify_v9_schema_authority_under_phase7b_v7,
    )

    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
            (MIGRATION_VERSION_V7,),
        ).fetchone()
        if existing is not None:
            verify_v9_schema_authority_under_phase7b_v7(conn)
            conn.execute("COMMIT")
            return "NOOP_ALREADY_APPLIED"
        verify_v9_schema_authority(conn)
        _verify_v6_ledger_and_fingerprint(conn)
        conn.execute(V7_INSERT_SHAPE_TRIGGER_DROP_DDL)
        conn.execute(V7_INSERT_SHAPE_TRIGGER_DDL)
        if fail_at == "v7_after_trigger":
            raise InjectedMigrationFailure("v7_after_trigger")
        fingerprint = compute_owned_schema_fingerprint_v7(conn)
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
            (MIGRATION_VERSION_V7, MIGRATION_CHECKSUM_V7, fingerprint, now_epoch_us(), "v5.28"),
        )
        if fail_at == "v7_after_ledger":
            raise InjectedMigrationFailure("v7_after_ledger")
        verify_v9_schema_authority_under_phase7b_v7(conn)
        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise
