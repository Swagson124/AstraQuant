"""Phase 7B v5.26 executable preflight.

Temporary, uncommitted test module. Uses the real committed
tradebot.execution.admission.schema.init_schema(conn) for the Phase 4 +
Phase 7A base schema, then applies this document's Phase 7B DDL on top,
against a real on-disk SQLite database (WAL requires a real file, not
:memory:). Every DDL string and helper used by the tests is defined in
this file -- nothing is looked up from a prior amendment.

Not committed to the repository. Not run against production data. No
broker order is submitted.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest

REPO_SRC = Path(r"C:\Projects\TradingBot\src")
sys.path.insert(0, str(REPO_SRC))

from tradebot.execution.admission.schema import init_schema  # noqa: E402

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

EPOCH_MIN_US = 1_577_836_800_000_000  # 2020-01-01T00:00:00Z
EPOCH_MAX_US = 4_102_444_800_000_000  # 2100-01-01T00:00:00Z


def now_epoch_us() -> int:
    delta = datetime.now(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:16]}"


MIGRATION_ORPHAN_ANCHOR_KEY = "trigger_relationship_unresolvable_anchor"

# ---------------------------------------------------------------------------
# Phase 7B DDL -- new tables
# ---------------------------------------------------------------------------

NEW_TABLE_DDL: list[str] = [
    """
    CREATE TABLE IF NOT EXISTS risk_policy_snapshots (
        policy_hash TEXT PRIMARY KEY,
        schema_version INTEGER NOT NULL,
        canonical_policy_json TEXT NOT NULL CHECK (json_valid(canonical_policy_json)),
        evaluator_version INTEGER NOT NULL,
        first_recorded_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS trigger_signal_envelopes (
        trigger_key TEXT PRIMARY KEY REFERENCES triggers(trigger_key),
        schema_version INTEGER NOT NULL,
        strategy_id TEXT NOT NULL,
        symbol TEXT NOT NULL,
        action TEXT NOT NULL,
        decision_time TEXT NOT NULL,
        timeframe TEXT NOT NULL,
        source_bar_identity TEXT NOT NULL,
        payload_json TEXT NOT NULL CHECK (json_valid(payload_json)),
        payload_hash TEXT NOT NULL,
        policy_hash TEXT NOT NULL REFERENCES risk_policy_snapshots(policy_hash),
        economic_expiry_at TEXT NOT NULL,
        recorded_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS risk_evaluation_attempts (
        attempt_id TEXT PRIMARY KEY,
        trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),
        attempt_number INTEGER NOT NULL,
        ownership_token TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('CLAIMED','EXTERNAL_EVIDENCE_COMPLETE','COMMITTED','FAILED','ABANDONED')),
        acquisition_result TEXT CHECK (acquisition_result IN (
            'SUCCESS','BROKER_TIMEOUT','BROKER_ERROR','MARKET_DATA_TIMEOUT','MARKET_DATA_ERROR',
            'MARKET_CONTEXT_UNAVAILABLE','INCOHERENT_BROKER_EVIDENCE','STALE_EVIDENCE',
            'POLICY_FEATURE_INCOMPATIBLE','MARKET_DATA_INVALID','MARKET_CONTEXT_INTEGRITY_ERROR')),
        claimed_at INTEGER NOT NULL CHECK (typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000),
        lease_expires_at INTEGER NOT NULL CHECK (typeof(lease_expires_at) = 'integer' AND lease_expires_at BETWEEN 1577836800000000 AND 4102444800000000),
        finalized_at INTEGER CHECK (finalized_at IS NULL OR (typeof(finalized_at) = 'integer' AND finalized_at BETWEEN 1577836800000000 AND 4102444800000000)),
        outcome TEXT CHECK (outcome IS NULL OR outcome IN
            ('ADMITTED','FINAL_POLICY_REJECTED','FINAL_IGNORED','FINAL_EXECUTED','INTEGRITY_BLOCKED','DEFERRED_RETRYABLE','MANUAL_RESOLUTION_REQUIRED')),
        failure_reason TEXT,
        counts_toward_evidence_limit INTEGER NOT NULL DEFAULT 0,
        observed_terminal_evaluation_id TEXT REFERENCES risk_decision_evaluation_log(evaluation_id),
        provenance_verified INTEGER,
        finalization_detail_json TEXT CHECK (finalization_detail_json IS NULL OR json_valid(finalization_detail_json)),
        UNIQUE (trigger_key, attempt_number),
        UNIQUE (attempt_id, acquisition_result),
        CHECK (
            (state = 'CLAIMED' AND acquisition_result IS NULL AND counts_toward_evidence_limit = 0
             AND finalized_at IS NULL AND outcome IS NULL AND failure_reason IS NULL
             AND observed_terminal_evaluation_id IS NULL AND provenance_verified IS NULL AND finalization_detail_json IS NULL)
            OR (state = 'EXTERNAL_EVIDENCE_COMPLETE' AND acquisition_result IS NOT NULL AND counts_toward_evidence_limit = 1
                AND finalized_at IS NULL AND outcome IS NULL AND failure_reason IS NULL
                AND observed_terminal_evaluation_id IS NULL AND provenance_verified IS NULL AND finalization_detail_json IS NULL)
            OR (state = 'COMMITTED' AND acquisition_result = 'SUCCESS' AND counts_toward_evidence_limit = 1 AND finalized_at IS NOT NULL)
            OR (state = 'FAILED' AND acquisition_result IS NOT NULL AND counts_toward_evidence_limit = 1 AND finalized_at IS NOT NULL)
            OR (state = 'ABANDONED' AND acquisition_result IS NULL AND counts_toward_evidence_limit = 0 AND finalized_at IS NOT NULL)
        )
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_attempt_per_trigger
        ON risk_evaluation_attempts(trigger_key) WHERE state IN ('CLAIMED','EXTERNAL_EVIDENCE_COMPLETE')
    """,
    """
    CREATE TABLE IF NOT EXISTS risk_evaluation_evidence (
        attempt_id TEXT PRIMARY KEY REFERENCES risk_evaluation_attempts(attempt_id),
        evidence_schema_version INTEGER NOT NULL,
        acquisition_result TEXT NOT NULL CHECK (acquisition_result IN (
            'SUCCESS','BROKER_TIMEOUT','BROKER_ERROR','MARKET_DATA_TIMEOUT','MARKET_DATA_ERROR',
            'MARKET_CONTEXT_UNAVAILABLE','INCOHERENT_BROKER_EVIDENCE','STALE_EVIDENCE',
            'POLICY_FEATURE_INCOMPATIBLE','MARKET_DATA_INVALID','MARKET_CONTEXT_INTEGRITY_ERROR')),
        broker_evidence_json TEXT CHECK (broker_evidence_json IS NULL OR json_valid(broker_evidence_json)),
        market_context_json TEXT CHECK (market_context_json IS NULL OR json_valid(market_context_json)),
        nested_order_evidence_json TEXT CHECK (nested_order_evidence_json IS NULL OR json_valid(nested_order_evidence_json)),
        protection_request_plan_json TEXT CHECK (protection_request_plan_json IS NULL OR json_valid(protection_request_plan_json)),
        protection_request_plan_hash TEXT,
        error_detail_json TEXT CHECK (error_detail_json IS NULL OR json_valid(error_detail_json)),
        retrieval_started_at INTEGER NOT NULL CHECK (typeof(retrieval_started_at) = 'integer' AND retrieval_started_at BETWEEN 1577836800000000 AND 4102444800000000),
        retrieval_completed_at INTEGER NOT NULL CHECK (typeof(retrieval_completed_at) = 'integer' AND retrieval_completed_at BETWEEN 1577836800000000 AND 4102444800000000),
        external_evidence_hash TEXT NOT NULL,
        policy_hash TEXT NOT NULL REFERENCES risk_policy_snapshots(policy_hash),
        evidence_completed_at INTEGER NOT NULL CHECK (typeof(evidence_completed_at) = 'integer' AND evidence_completed_at BETWEEN 1577836800000000 AND 4102444800000000),
        FOREIGN KEY (attempt_id, acquisition_result) REFERENCES risk_evaluation_attempts (attempt_id, acquisition_result) DEFERRABLE INITIALLY DEFERRED,
        CHECK (retrieval_started_at <= retrieval_completed_at AND retrieval_completed_at <= evidence_completed_at),
        CHECK ((protection_request_plan_json IS NULL) = (protection_request_plan_hash IS NULL))
    )
    """,
    # trigger_integrity_holds: trigger_key now NULLABLE (issue 4) -- only a MIGRATION_ANOMALY hold
    # whose every target is a migration_anomaly_archive row may have a null trigger_key.
    """
    CREATE TABLE IF NOT EXISTS trigger_integrity_holds (
        hold_id TEXT PRIMARY KEY,
        hold_type TEXT NOT NULL CHECK (hold_type IN ('PROVENANCE_CONFLICT','MIGRATION_ANOMALY')),
        trigger_key TEXT REFERENCES triggers(trigger_key),
        observing_attempt_id TEXT REFERENCES risk_evaluation_attempts(attempt_id),
        observed_terminal_evaluation_id TEXT REFERENCES risk_decision_evaluation_log(evaluation_id),
        reason TEXT NOT NULL CHECK (reason IN ('terminal_decision_provenance_conflict','legacy_claim_timestamp_unresolvable','trigger_relationship_unresolvable')),
        detail_json TEXT NOT NULL CHECK (json_valid(detail_json)),
        created_at INTEGER NOT NULL CHECK (typeof(created_at) = 'integer' AND created_at BETWEEN 1577836800000000 AND 4102444800000000),
        state TEXT NOT NULL CHECK (state IN ('ACTIVE','RESOLVED')),
        resolved_at INTEGER CHECK (resolved_at IS NULL OR (typeof(resolved_at) = 'integer' AND resolved_at BETWEEN 1577836800000000 AND 4102444800000000)),
        resolved_by TEXT, resolution_detail_json TEXT CHECK (resolution_detail_json IS NULL OR json_valid(resolution_detail_json)),
        CHECK (
            (hold_type = 'PROVENANCE_CONFLICT' AND trigger_key IS NOT NULL AND reason = 'terminal_decision_provenance_conflict'
             AND observing_attempt_id IS NOT NULL AND observed_terminal_evaluation_id IS NOT NULL)
            OR (hold_type = 'MIGRATION_ANOMALY' AND observing_attempt_id IS NULL AND observed_terminal_evaluation_id IS NULL
                AND reason IN ('legacy_claim_timestamp_unresolvable','trigger_relationship_unresolvable'))
        ),
        CHECK ((state = 'ACTIVE' AND resolved_at IS NULL AND resolved_by IS NULL AND resolution_detail_json IS NULL)
               OR (state = 'RESOLVED' AND resolved_at IS NOT NULL AND resolved_by IS NOT NULL AND resolution_detail_json IS NOT NULL))
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_hold_per_trigger ON trigger_integrity_holds(trigger_key) WHERE state = 'ACTIVE' AND trigger_key IS NOT NULL",
    """
    CREATE TABLE IF NOT EXISTS hold_safety_authorizations (
        safety_authorization_id TEXT PRIMARY KEY, hold_id TEXT NOT NULL REFERENCES trigger_integrity_holds(hold_id),
        trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key), position_episode_id TEXT NOT NULL REFERENCES position_episodes(position_episode_id),
        strategy_id TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL CHECK (side = 'sell'),
        order_type TEXT NOT NULL CHECK (order_type IN ('stop','stop_limit')),
        purpose TEXT NOT NULL CHECK (purpose IN ('protective_stop_restoration','emergency_exit')),
        quantity_scale INTEGER NOT NULL, quantity_increment_scaled INTEGER NOT NULL CHECK (quantity_increment_scaled > 0),
        instrument_policy_hash TEXT NOT NULL,
        initial_unprotected_quantity INTEGER NOT NULL CHECK (initial_unprotected_quantity > 0),
        max_authorized_quantity INTEGER NOT NULL CHECK (max_authorized_quantity > 0),
        creation_evidence_json TEXT NOT NULL CHECK (json_valid(creation_evidence_json)), creation_evidence_hash TEXT NOT NULL,
        expected_client_order_id TEXT NOT NULL CHECK (length(expected_client_order_id) > 0),
        client_order_id_scheme TEXT NOT NULL CHECK (client_order_id_scheme = 'safety_authorization_v1'),
        client_order_id_scheme_version INTEGER NOT NULL CHECK (client_order_id_scheme_version = 1),
        authorized_at INTEGER NOT NULL, expires_at INTEGER,
        linked_close_reservation_id TEXT UNIQUE REFERENCES close_reservations(close_reservation_id),
        consumed_close_reservation_id TEXT UNIQUE REFERENCES close_reservations(close_reservation_id),
        consumed_client_order_id TEXT UNIQUE REFERENCES orders(client_order_id), consumed_at INTEGER,
        expired_at INTEGER, expiration_reason TEXT,
        state TEXT NOT NULL CHECK (state IN ('AUTHORIZED','CONSUMED','EXPIRED')),
        CHECK (max_authorized_quantity <= initial_unprotected_quantity), CHECK (expires_at IS NULL OR expires_at > authorized_at),
        CHECK (max_authorized_quantity % quantity_increment_scaled = 0),
        CHECK (typeof(authorized_at) = 'integer' AND authorized_at BETWEEN 1577836800000000 AND 4102444800000000),
        CHECK (expires_at IS NULL OR (typeof(expires_at) = 'integer' AND expires_at BETWEEN 1577836800000000 AND 4102444800000000)),
        CHECK (
            (state = 'AUTHORIZED' AND consumed_close_reservation_id IS NULL AND consumed_client_order_id IS NULL AND consumed_at IS NULL AND expired_at IS NULL AND expiration_reason IS NULL)
            OR (state = 'CONSUMED' AND consumed_close_reservation_id IS NOT NULL AND consumed_client_order_id IS NOT NULL AND consumed_at IS NOT NULL AND linked_close_reservation_id = consumed_close_reservation_id AND expired_at IS NULL AND expiration_reason IS NULL)
            OR (state = 'EXPIRED' AND consumed_close_reservation_id IS NULL AND consumed_client_order_id IS NULL AND consumed_at IS NULL AND expired_at IS NOT NULL AND expiration_reason IS NOT NULL)
        )
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_authorized_safety_per_episode ON hold_safety_authorizations(position_episode_id) WHERE state = 'AUTHORIZED'",
    """
    CREATE TABLE IF NOT EXISTS safety_consumption_evidence (
        consumption_evidence_id TEXT PRIMARY KEY, safety_authorization_id TEXT NOT NULL REFERENCES hold_safety_authorizations(safety_authorization_id),
        linked_close_reservation_id TEXT NOT NULL REFERENCES close_reservations(close_reservation_id), attempt_number INTEGER NOT NULL,
        account_snapshot_identity TEXT NOT NULL, exposure_ledger_snapshot_identity TEXT NOT NULL, current_open_long_quantity INTEGER NOT NULL,
        competing_obligations_json TEXT NOT NULL CHECK (json_valid(competing_obligations_json)),
        protective_coverage_json TEXT NOT NULL CHECK (json_valid(protective_coverage_json)),
        cancellation_ambiguity_json TEXT NOT NULL CHECK (json_valid(cancellation_ambiguity_json)),
        instrument_policy_hash TEXT NOT NULL, authorization_maximum INTEGER NOT NULL, computed_safely_closable_quantity INTEGER NOT NULL,
        final_quantized_quantity INTEGER CHECK (final_quantized_quantity IS NULL OR final_quantized_quantity > 0),
        quantity_scale INTEGER NOT NULL, quantity_increment_scaled INTEGER NOT NULL CHECK (quantity_increment_scaled > 0),
        computed_at INTEGER NOT NULL CHECK (typeof(computed_at) = 'integer' AND computed_at BETWEEN 1577836800000000 AND 4102444800000000),
        valid_until_at INTEGER NOT NULL CHECK (typeof(valid_until_at) = 'integer' AND valid_until_at BETWEEN 1577836800000000 AND 4102444800000000),
        canonical_evidence_json TEXT NOT NULL CHECK (json_valid(canonical_evidence_json)), canonical_evidence_hash TEXT NOT NULL,
        verifier_version TEXT NOT NULL, verifier_status TEXT NOT NULL CHECK (verifier_status IN ('VERIFIED','STALE','REJECTED')),
        consumed_by_close_reservation_id TEXT REFERENCES close_reservations(close_reservation_id), consumed_at INTEGER,
        UNIQUE (safety_authorization_id, attempt_number), CHECK (valid_until_at > computed_at),
        CHECK ((verifier_status = 'VERIFIED' AND final_quantized_quantity IS NOT NULL) OR (verifier_status IN ('STALE','REJECTED') AND final_quantized_quantity IS NULL)),
        CHECK (final_quantized_quantity IS NULL OR final_quantized_quantity <= authorization_maximum),
        CHECK (final_quantized_quantity IS NULL OR final_quantized_quantity <= computed_safely_closable_quantity),
        CHECK (final_quantized_quantity IS NULL OR final_quantized_quantity % quantity_increment_scaled = 0),
        CHECK ((consumed_by_close_reservation_id IS NULL AND consumed_at IS NULL) OR (consumed_by_close_reservation_id IS NOT NULL AND consumed_at IS NOT NULL))
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_evidence_consumption ON safety_consumption_evidence(consumed_by_close_reservation_id) WHERE consumed_by_close_reservation_id IS NOT NULL",
    """
    CREATE TABLE IF NOT EXISTS migration_anomaly_archive (
        archive_id TEXT PRIMARY KEY,
        original_table TEXT NOT NULL CHECK (original_table IN ('entry_reservations','close_reservations')),
        original_primary_key TEXT NOT NULL,
        original_row_json TEXT NOT NULL CHECK (json_valid(original_row_json)),
        migration_version TEXT NOT NULL,
        validator_version TEXT NOT NULL,
        anomaly_reason TEXT NOT NULL CHECK (anomaly_reason IN ('episode_relationship_mismatch','trigger_relationship_unresolvable')),
        transformation_applied TEXT NOT NULL CHECK (transformation_applied = 'ARCHIVED_IDENTITY_UNRESOLVABLE'),
        canonical_evidence_hash TEXT NOT NULL,
        captured_at INTEGER NOT NULL CHECK (typeof(captured_at) = 'integer' AND captured_at BETWEEN 1577836800000000 AND 4102444800000000),
        UNIQUE (original_table, original_primary_key)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS integrity_hold_targets (
        target_id TEXT PRIMARY KEY, hold_id TEXT NOT NULL REFERENCES trigger_integrity_holds(hold_id),
        target_table TEXT NOT NULL CHECK (target_table IN ('entry_reservations','close_reservations','migration_anomaly_archive')), target_row_id TEXT NOT NULL,
        reason TEXT NOT NULL CHECK (reason IN (
            'legacy_claim_timestamp_unresolvable','order_reservation_relationship_mismatch','deterministic_identity_mismatch',
            'only_one_claim_field_populated','claimed_at_out_of_range','claimed_at_not_integer',
            'pre_authorization_shape_in_post_authorization_state','unrecognized_state','order_created_at_unparseable',
            'order_created_at_out_of_range','claimed_at_disagrees_with_authoritative_order_evidence','no_corresponding_order',
            'episode_relationship_mismatch','deterministic_decision_time_source_unavailable','trigger_relationship_unresolvable')),
        detail_json TEXT NOT NULL CHECK (json_valid(detail_json)), created_at INTEGER NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('ACTIVE','RESOLVED')),
        resolution_outcome TEXT CHECK (resolution_outcome IS NULL OR resolution_outcome IN ('REPAIRED','PERMANENTLY_QUARANTINED')),
        repair_verification_id TEXT REFERENCES integrity_target_repair_verifications(verification_id),
        resolved_at INTEGER, resolved_by TEXT, resolution_detail_json TEXT CHECK (resolution_detail_json IS NULL OR json_valid(resolution_detail_json)),
        CHECK ((state = 'ACTIVE' AND resolution_outcome IS NULL AND resolved_at IS NULL AND resolved_by IS NULL AND resolution_detail_json IS NULL)
               OR (state = 'RESOLVED' AND resolution_outcome IS NOT NULL AND resolved_at IS NOT NULL AND resolved_by IS NOT NULL AND resolution_detail_json IS NOT NULL))
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_target_per_row ON integrity_hold_targets(target_table, target_row_id) WHERE state = 'ACTIVE'",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_target_per_verification ON integrity_hold_targets(repair_verification_id) WHERE repair_verification_id IS NOT NULL",
    """
    CREATE TABLE IF NOT EXISTS integrity_target_repair_verifications (
        verification_id TEXT PRIMARY KEY, target_id TEXT NOT NULL REFERENCES integrity_hold_targets(target_id),
        target_table TEXT NOT NULL CHECK (target_table IN ('entry_reservations','close_reservations')), target_row_id TEXT NOT NULL,
        observed_validation_revision INTEGER NOT NULL, validator_version TEXT NOT NULL,
        canonical_validation_evidence_json TEXT NOT NULL CHECK (json_valid(canonical_validation_evidence_json)),
        canonical_validation_evidence_hash TEXT NOT NULL, result TEXT NOT NULL CHECK (result = 'VALID'),
        verified_at INTEGER NOT NULL, verifier_identity TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_repair_verification_target ON integrity_target_repair_verifications(target_id)",
    "CREATE TABLE IF NOT EXISTS schema_migrations (migration_version TEXT PRIMARY KEY, migration_checksum TEXT NOT NULL, schema_fingerprint TEXT NOT NULL, applied_at INTEGER NOT NULL CHECK (typeof(applied_at) = 'integer' AND applied_at BETWEEN 1577836800000000 AND 4102444800000000), application_version TEXT NOT NULL)",
]

# ---------------------------------------------------------------------------
# Additive columns on existing Phase 7A tables
# ---------------------------------------------------------------------------

ADDITIVE_COLUMN_DDL: list[str] = [
    "ALTER TABLE position_episodes ADD COLUMN opening_entry_reservation_id TEXT REFERENCES entry_reservations(entry_reservation_id)",
    "ALTER TABLE position_episodes ADD COLUMN opening_fill_id TEXT REFERENCES fills(fill_id)",
]

# ---------------------------------------------------------------------------
# entry_reservations / close_reservations rebuild (fresh DB -> direct final DDL)
# ---------------------------------------------------------------------------

FINAL_ENTRY_RESERVATIONS_DDL = """
CREATE TABLE entry_reservations_v526 (
    entry_reservation_id TEXT PRIMARY KEY,
    trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),
    position_episode_id TEXT REFERENCES position_episodes(position_episode_id),
    strategy_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    quantity_scale INTEGER NOT NULL,
    price_scale INTEGER NOT NULL,
    money_scale INTEGER NOT NULL,
    original_quantity INTEGER NOT NULL,
    filled_quantity INTEGER NOT NULL DEFAULT 0,
    remaining_quantity INTEGER NOT NULL,
    released_quantity INTEGER NOT NULL DEFAULT 0,
    max_limit_price INTEGER NOT NULL,
    original_notional INTEGER NOT NULL,
    original_risk_amount INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('RESERVED','CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED','RELEASED','UNCONFIRMED','CANCELLATION_PENDING')),
    claimed_client_order_id TEXT UNIQUE REFERENCES orders(client_order_id),
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    released_at TEXT,
    release_reason TEXT,
    claimed_at INTEGER,
    permanently_quarantined_at INTEGER,
    permanent_quarantine_target_id TEXT REFERENCES integrity_hold_targets(target_id),
    validation_revision INTEGER NOT NULL DEFAULT 0,
    expected_client_order_id TEXT,
    client_order_id_scheme TEXT,
    client_order_id_scheme_version INTEGER,
    identity_source_type TEXT,
    identity_source_id TEXT,
    CHECK (remaining_quantity >= 0),
    CHECK (filled_quantity + remaining_quantity + released_quantity = original_quantity),
    CHECK (
        (state = 'RESERVED' AND claimed_client_order_id IS NULL AND claimed_at IS NULL)
        OR (state = 'RELEASED' AND claimed_client_order_id IS NULL AND claimed_at IS NULL)
        OR (state = 'RELEASED' AND claimed_client_order_id IS NOT NULL AND claimed_at IS NOT NULL
            AND typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000
            AND expected_client_order_id IS NOT NULL AND claimed_client_order_id IS expected_client_order_id)
        OR (state IN ('CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED','UNCONFIRMED','CANCELLATION_PENDING')
            AND claimed_client_order_id IS NOT NULL AND claimed_at IS NOT NULL
            AND typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000
            AND expected_client_order_id IS NOT NULL AND claimed_client_order_id IS expected_client_order_id)
    ),
    CHECK (
        (expected_client_order_id IS NULL AND client_order_id_scheme IS NULL AND client_order_id_scheme_version IS NULL
         AND identity_source_type IS NULL AND identity_source_id IS NULL)
        OR (expected_client_order_id IS NOT NULL AND length(expected_client_order_id) > 0
            AND client_order_id_scheme IN ('strategy_signal_v1','safety_authorization_v1')
            AND client_order_id_scheme_version = 1
            AND identity_source_type IN ('trigger_signal_envelope','safety_authorization')
            AND identity_source_id IS NOT NULL AND length(identity_source_id) > 0)
    )
)
"""

FINAL_CLOSE_RESERVATIONS_DDL = """
CREATE TABLE close_reservations_v526 (
    close_reservation_id TEXT PRIMARY KEY,
    trigger_key TEXT NOT NULL REFERENCES triggers(trigger_key),
    position_episode_id TEXT NOT NULL REFERENCES position_episodes(position_episode_id),
    parent_entry_reservation_id TEXT REFERENCES entry_reservations(entry_reservation_id),
    originating_contingent_authorization_id TEXT REFERENCES contingent_protective_authorizations(contingent_authorization_id),
    reservation_kind TEXT NOT NULL CHECK (reservation_kind IN ('strategy_exit','protective_stop','daily_loss_liquidation','drawdown_liquidation','pending_entry_partial_close')),
    strategy_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    quantity_scale INTEGER NOT NULL,
    price_scale INTEGER NOT NULL,
    requested_quantity INTEGER NOT NULL,
    granted_quantity INTEGER NOT NULL,
    filled_quantity INTEGER NOT NULL DEFAULT 0,
    remaining_quantity INTEGER NOT NULL,
    released_quantity INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL CHECK (state IN ('RESERVED','CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED','RELEASED','UNCONFIRMED','CANCELLATION_PENDING')),
    claimed_client_order_id TEXT UNIQUE REFERENCES orders(client_order_id),
    supersedes_close_reservation_id TEXT REFERENCES close_reservations(close_reservation_id),
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    released_at TEXT,
    release_reason TEXT,
    claimed_at INTEGER,
    safety_authorization_id TEXT REFERENCES hold_safety_authorizations(safety_authorization_id),
    consumption_evidence_id TEXT REFERENCES safety_consumption_evidence(consumption_evidence_id),
    permanently_quarantined_at INTEGER,
    permanent_quarantine_target_id TEXT REFERENCES integrity_hold_targets(target_id),
    validation_revision INTEGER NOT NULL DEFAULT 0,
    expected_client_order_id TEXT,
    client_order_id_scheme TEXT,
    client_order_id_scheme_version INTEGER,
    identity_source_type TEXT,
    identity_source_id TEXT,
    CHECK (remaining_quantity >= 0),
    CHECK (granted_quantity <= requested_quantity),
    CHECK (filled_quantity + remaining_quantity + released_quantity = granted_quantity),
    CHECK (
        (state = 'RESERVED' AND claimed_client_order_id IS NULL AND claimed_at IS NULL)
        OR (state = 'RELEASED' AND claimed_client_order_id IS NULL AND claimed_at IS NULL)
        OR (state = 'RELEASED' AND claimed_client_order_id IS NOT NULL AND claimed_at IS NOT NULL
            AND typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000
            AND expected_client_order_id IS NOT NULL AND claimed_client_order_id IS expected_client_order_id)
        OR (state IN ('CLAIMED','SUBMITTED','PARTIALLY_FILLED','FILLED','UNCONFIRMED','CANCELLATION_PENDING')
            AND claimed_client_order_id IS NOT NULL AND claimed_at IS NOT NULL
            AND typeof(claimed_at) = 'integer' AND claimed_at BETWEEN 1577836800000000 AND 4102444800000000
            AND expected_client_order_id IS NOT NULL AND claimed_client_order_id IS expected_client_order_id)
    ),
    CHECK (
        (expected_client_order_id IS NULL AND client_order_id_scheme IS NULL AND client_order_id_scheme_version IS NULL
         AND identity_source_type IS NULL AND identity_source_id IS NULL)
        OR (expected_client_order_id IS NOT NULL AND length(expected_client_order_id) > 0
            AND client_order_id_scheme IN ('strategy_signal_v1','safety_authorization_v1')
            AND client_order_id_scheme_version = 1
            AND identity_source_type IN ('trigger_signal_envelope','safety_authorization')
            AND identity_source_id IS NOT NULL AND length(identity_source_id) > 0)
    )
)
"""

# ---------------------------------------------------------------------------
# Triggers
# ---------------------------------------------------------------------------

TRIGGER_DDL: list[str] = [
    # -- orders / position_episodes identity immutability (carried, unchanged) --
    """
    CREATE TRIGGER trg_order_identity_fields_immutable
    BEFORE UPDATE ON orders
    WHEN NEW.client_order_id IS NOT OLD.client_order_id OR NEW.symbol IS NOT OLD.symbol
      OR NEW.strategy_id IS NOT OLD.strategy_id OR NEW.side IS NOT OLD.side OR NEW.created_at IS NOT OLD.created_at
    BEGIN SELECT RAISE(ABORT, 'order identity fields are immutable'); END
    """,
    """
    CREATE TRIGGER trg_position_episode_identity_fields_immutable
    BEFORE UPDATE ON position_episodes
    WHEN NEW.position_episode_id IS NOT OLD.position_episode_id OR NEW.symbol IS NOT OLD.symbol OR NEW.strategy_id IS NOT OLD.strategy_id
    BEGIN SELECT RAISE(ABORT, 'position episode identity fields are immutable'); END
    """,
    # -- issue 2: partial-fill episode opening evidence --
    """
    CREATE TRIGGER trg_position_episode_opening_evidence_immutable
    BEFORE UPDATE ON position_episodes
    WHEN (OLD.opening_entry_reservation_id IS NOT NULL AND NEW.opening_entry_reservation_id IS NOT OLD.opening_entry_reservation_id)
      OR (OLD.opening_fill_id IS NOT NULL AND NEW.opening_fill_id IS NOT OLD.opening_fill_id)
    BEGIN SELECT RAISE(ABORT, 'opening evidence is immutable once set'); END
    """,
    """
    CREATE TRIGGER trg_position_episode_opening_evidence_insert_validation
    BEFORE INSERT ON position_episodes
    WHEN NEW.opening_entry_reservation_id IS NOT NULL
      AND NOT (
          NEW.opening_fill_id IS NOT NULL
          AND EXISTS (SELECT 1 FROM entry_reservations er WHERE er.entry_reservation_id = NEW.opening_entry_reservation_id
                      AND er.strategy_id = NEW.strategy_id AND er.symbol = NEW.symbol
                      AND er.state IN ('PARTIALLY_FILLED','FILLED') AND er.position_episode_id IS NULL
                      AND er.claimed_client_order_id IS NOT NULL)
          AND EXISTS (SELECT 1 FROM fills f WHERE f.fill_id = NEW.opening_fill_id
                      AND f.client_order_id = (SELECT claimed_client_order_id FROM entry_reservations WHERE entry_reservation_id = NEW.opening_entry_reservation_id)
                      AND f.symbol = NEW.symbol AND f.quantity > 0)
      )
    BEGIN SELECT RAISE(ABORT, 'opening evidence must reference a matching partially-or-fully filled unlinked entry reservation and an authoritative positive-quantity fill'); END
    """,
    "CREATE UNIQUE INDEX idx_one_episode_per_opening_entry ON position_episodes(opening_entry_reservation_id) WHERE opening_entry_reservation_id IS NOT NULL",
    """
    CREATE TRIGGER trg_position_episode_opening_links_entry_reservation
    AFTER INSERT ON position_episodes
    WHEN NEW.opening_entry_reservation_id IS NOT NULL
    BEGIN
        UPDATE entry_reservations
        SET position_episode_id = NEW.position_episode_id
        WHERE entry_reservation_id = NEW.opening_entry_reservation_id
          AND position_episode_id IS NULL AND strategy_id = NEW.strategy_id AND symbol = NEW.symbol
          AND state IN ('PARTIALLY_FILLED','FILLED');
        SELECT RAISE(ABORT, 'episode creation aborted: reciprocal entry link could not be established') WHERE (SELECT changes()) = 0;
    END
    """,
    # -- entry_reservations triggers --
    """
    CREATE TRIGGER trg_entry_reservation_insert_shape
    BEFORE INSERT ON entry_reservations
    WHEN NOT (
        NEW.state = 'RESERVED' AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL
        AND NEW.permanently_quarantined_at IS NULL AND NEW.permanent_quarantine_target_id IS NULL AND NEW.validation_revision = 0
        AND NEW.expected_client_order_id IS NULL AND NEW.client_order_id_scheme IS NULL
        AND NEW.client_order_id_scheme_version IS NULL AND NEW.identity_source_type IS NULL AND NEW.identity_source_id IS NULL
    )
    BEGIN SELECT RAISE(ABORT, 'entry reservations must be inserted with no claim, quarantine, or identity fields set'); END
    """,
    """
    CREATE TRIGGER trg_entry_reservation_blocked_by_hold
    BEFORE INSERT ON entry_reservations
    WHEN EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE')
    BEGIN SELECT RAISE(ABORT, 'trigger has an ACTIVE integrity hold; new entry reservations are blocked'); END
    """,
    """
    CREATE TRIGGER trg_entry_reservation_claim_blocked_by_hold
    BEFORE UPDATE OF state ON entry_reservations
    WHEN NEW.state = 'CLAIMED' AND OLD.state = 'RESERVED'
      AND EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE')
    BEGIN SELECT RAISE(ABORT, 'entry reservation dispatch blocked: an ACTIVE hold exists for this trigger'); END
    """,
    # entry state transitions extended (issue 2) to reach PARTIALLY_FILLED / FILLED
    """
    CREATE TRIGGER trg_entry_reservation_state_transition
    BEFORE UPDATE OF state ON entry_reservations
    WHEN NOT (
        NEW.state = OLD.state
        OR (OLD.state = 'RESERVED' AND NEW.state = 'CLAIMED')
        OR (OLD.state = 'CLAIMED' AND NEW.state = 'SUBMITTED')
        OR (OLD.state = 'SUBMITTED' AND NEW.state IN ('PARTIALLY_FILLED','FILLED'))
        OR (OLD.state = 'PARTIALLY_FILLED' AND NEW.state = 'FILLED')
    )
    BEGIN SELECT RAISE(ABORT, 'illegal entry reservation state transition'); END
    """,
    """
    CREATE TRIGGER trg_entry_reservation_claim_atomicity
    BEFORE UPDATE OF claimed_client_order_id, claimed_at, state ON entry_reservations
    WHEN NOT (
        (NEW.claimed_client_order_id IS OLD.claimed_client_order_id AND NEW.claimed_at IS OLD.claimed_at)
        OR (OLD.claimed_client_order_id IS NULL AND OLD.claimed_at IS NULL AND OLD.state = 'RESERVED'
            AND OLD.expected_client_order_id IS NOT NULL
            AND NEW.claimed_client_order_id IS OLD.expected_client_order_id
            AND NEW.claimed_at IS NOT NULL AND NEW.state = 'CLAIMED')
    )
    BEGIN SELECT RAISE(ABORT, 'claim fields must be set together, exactly once, matching a non-null expected_client_order_id'); END
    """,
    """
    CREATE TRIGGER trg_entry_reservation_claim_immutable_after_set
    BEFORE UPDATE ON entry_reservations
    WHEN OLD.claimed_client_order_id IS NOT NULL
      AND (NEW.claimed_client_order_id IS NOT OLD.claimed_client_order_id OR NEW.claimed_at IS NOT OLD.claimed_at)
    BEGIN SELECT RAISE(ABORT, 'claimed client-order identity and authorization timestamp are immutable once set'); END
    """,
    """
    CREATE TRIGGER trg_entry_reservation_core_identity_immutable
    BEFORE UPDATE ON entry_reservations
    WHEN NEW.entry_reservation_id IS NOT OLD.entry_reservation_id OR NEW.trigger_key IS NOT OLD.trigger_key
      OR NEW.strategy_id IS NOT OLD.strategy_id OR NEW.symbol IS NOT OLD.symbol
    BEGIN SELECT RAISE(ABORT, 'entry reservation core identity fields are immutable'); END
    """,
    """
    CREATE TRIGGER trg_entry_reservation_position_episode_assignment
    BEFORE UPDATE OF position_episode_id ON entry_reservations
    WHEN NOT (
        NEW.position_episode_id IS OLD.position_episode_id
        OR (OLD.position_episode_id IS NULL AND NEW.position_episode_id IS NOT NULL
            AND EXISTS (SELECT 1 FROM position_episodes pe WHERE pe.position_episode_id = NEW.position_episode_id
                        AND pe.strategy_id = NEW.strategy_id AND pe.symbol = NEW.symbol
                        AND pe.opening_entry_reservation_id = NEW.entry_reservation_id))
    )
    BEGIN SELECT RAISE(ABORT, 'position_episode_id may transition only NULL to one matching opening episode, exactly once'); END
    """,
    """
    CREATE TRIGGER trg_entry_reservation_expected_client_order_id_assignment
    BEFORE UPDATE OF expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, identity_source_type, identity_source_id
    ON entry_reservations
    WHEN NOT (
        (NEW.expected_client_order_id IS OLD.expected_client_order_id AND NEW.client_order_id_scheme IS OLD.client_order_id_scheme
         AND NEW.client_order_id_scheme_version IS OLD.client_order_id_scheme_version AND NEW.identity_source_type IS OLD.identity_source_type
         AND NEW.identity_source_id IS OLD.identity_source_id)
        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'
            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL
            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0
            AND NEW.client_order_id_scheme = 'strategy_signal_v1' AND NEW.client_order_id_scheme_version = 1
            AND NEW.identity_source_type = 'trigger_signal_envelope' AND NEW.identity_source_id = NEW.trigger_key
            AND EXISTS (SELECT 1 FROM trigger_signal_envelopes e WHERE e.trigger_key = NEW.identity_source_id
                        AND e.strategy_id = NEW.strategy_id AND e.symbol = NEW.symbol))
    )
    BEGIN SELECT RAISE(ABORT, 'expected client-order identity may only be assigned once, while RESERVED/unclaimed/unquarantined, bound to its matching envelope, never combined with a state change'); END
    """,
    """
    CREATE TRIGGER trg_entry_reservation_validation_revision_guard
    BEFORE UPDATE OF validation_revision ON entry_reservations
    WHEN NOT (
        NEW.validation_revision = OLD.validation_revision + 1
        AND NEW.entry_reservation_id IS OLD.entry_reservation_id AND NEW.trigger_key IS OLD.trigger_key
        AND NEW.position_episode_id IS OLD.position_episode_id AND NEW.strategy_id IS OLD.strategy_id
        AND NEW.symbol IS OLD.symbol AND NEW.quantity_scale IS OLD.quantity_scale AND NEW.price_scale IS OLD.price_scale
        AND NEW.original_quantity IS OLD.original_quantity AND NEW.filled_quantity IS OLD.filled_quantity
        AND NEW.remaining_quantity IS OLD.remaining_quantity AND NEW.released_quantity IS OLD.released_quantity
        AND NEW.max_limit_price IS OLD.max_limit_price AND NEW.original_notional IS OLD.original_notional
        AND NEW.original_risk_amount IS OLD.original_risk_amount AND NEW.state IS OLD.state
        AND NEW.claimed_client_order_id IS OLD.claimed_client_order_id AND NEW.claimed_at IS OLD.claimed_at
        AND NEW.created_at IS OLD.created_at AND NEW.expires_at IS OLD.expires_at
        AND NEW.released_at IS OLD.released_at AND NEW.release_reason IS OLD.release_reason
        AND NEW.permanently_quarantined_at IS OLD.permanently_quarantined_at AND NEW.permanent_quarantine_target_id IS OLD.permanent_quarantine_target_id
        AND NEW.expected_client_order_id IS OLD.expected_client_order_id AND NEW.client_order_id_scheme IS OLD.client_order_id_scheme
        AND NEW.client_order_id_scheme_version IS OLD.client_order_id_scheme_version AND NEW.identity_source_type IS OLD.identity_source_type
        AND NEW.identity_source_id IS OLD.identity_source_id
    )
    BEGIN SELECT RAISE(ABORT, 'validation_revision may only advance by exactly one, alone, in a pure bump statement'); END
    """,
    """
    CREATE TRIGGER trg_entry_reservation_validation_revision_bump
    AFTER UPDATE ON entry_reservations
    WHEN NEW.validation_revision IS OLD.validation_revision
    BEGIN UPDATE entry_reservations SET validation_revision = OLD.validation_revision + 1 WHERE entry_reservation_id = NEW.entry_reservation_id; END
    """,
    # -- close_reservations triggers --
    """
    CREATE TRIGGER trg_close_reservation_insert_shape
    BEFORE INSERT ON close_reservations
    WHEN NOT (
        (NEW.state = 'RESERVED' AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL
         AND NEW.safety_authorization_id IS NULL AND NEW.consumption_evidence_id IS NULL
         AND NEW.permanently_quarantined_at IS NULL AND NEW.permanent_quarantine_target_id IS NULL AND NEW.validation_revision = 0
         AND NEW.expected_client_order_id IS NULL AND NEW.client_order_id_scheme IS NULL
         AND NEW.client_order_id_scheme_version IS NULL AND NEW.identity_source_type IS NULL AND NEW.identity_source_id IS NULL
         AND NOT EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE'))
        OR
        (NEW.state = 'RESERVED' AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL
         AND NEW.consumption_evidence_id IS NULL AND NEW.permanently_quarantined_at IS NULL AND NEW.permanent_quarantine_target_id IS NULL
         AND NEW.validation_revision = 0
         AND NEW.expected_client_order_id IS NULL AND NEW.client_order_id_scheme IS NULL
         AND NEW.client_order_id_scheme_version IS NULL AND NEW.identity_source_type IS NULL AND NEW.identity_source_id IS NULL
         AND NEW.safety_authorization_id IS NOT NULL
         AND EXISTS (
             SELECT 1 FROM hold_safety_authorizations hsa
             JOIN trigger_integrity_holds h ON h.hold_id = hsa.hold_id
             WHERE hsa.safety_authorization_id = NEW.safety_authorization_id
               AND hsa.state = 'AUTHORIZED' AND hsa.linked_close_reservation_id IS NULL
               AND (hsa.expires_at IS NULL OR hsa.expires_at > (CAST(strftime('%s','now') AS INTEGER) * 1000000))
               AND h.state = 'ACTIVE'
               AND hsa.trigger_key = NEW.trigger_key AND hsa.position_episode_id = NEW.position_episode_id
               AND hsa.strategy_id = NEW.strategy_id AND hsa.symbol = NEW.symbol
               AND NEW.granted_quantity <= hsa.max_authorized_quantity
               AND ((hsa.purpose = 'protective_stop_restoration' AND NEW.reservation_kind = 'protective_stop' AND hsa.order_type IN ('stop','stop_limit'))
                    OR (hsa.purpose = 'emergency_exit' AND NEW.reservation_kind IN ('daily_loss_liquidation','drawdown_liquidation') AND hsa.order_type IN ('stop','stop_limit')))
         ))
    )
    BEGIN SELECT RAISE(ABORT, 'close reservation insertion requires either no active hold, or a fully matching unlinked unexpired safety authorization -- with no claim, quarantine, or identity fields set'); END
    """,
    """
    CREATE TRIGGER trg_close_reservation_state_transition
    BEFORE UPDATE OF state ON close_reservations
    WHEN NOT (
        NEW.state = OLD.state
        OR (OLD.state = 'RESERVED' AND NEW.state = 'CLAIMED')
        OR (OLD.state = 'RESERVED' AND NEW.state = 'RELEASED'
            AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL
            AND NEW.release_reason IN ('parent_hold_resolved_authorization_expired','authorization_expired_before_dispatch','verified_safety_quantity_became_zero','operator_abandonment'))
    )
    BEGIN SELECT RAISE(ABORT, 'illegal close reservation state transition'); END
    """,
    """
    CREATE TRIGGER trg_close_reservation_safety_authorization_id_immutable
    BEFORE UPDATE OF safety_authorization_id ON close_reservations
    WHEN NEW.safety_authorization_id IS NOT OLD.safety_authorization_id
    BEGIN SELECT RAISE(ABORT, 'safety_authorization_id is immutable after insertion'); END
    """,
    # issue 3: freeze every deterministic source selector from insertion, unconditionally
    """
    CREATE TRIGGER trg_close_reservation_core_identity_immutable
    BEFORE UPDATE ON close_reservations
    WHEN NEW.close_reservation_id IS NOT OLD.close_reservation_id OR NEW.trigger_key IS NOT OLD.trigger_key
      OR NEW.strategy_id IS NOT OLD.strategy_id OR NEW.symbol IS NOT OLD.symbol OR NEW.position_episode_id IS NOT OLD.position_episode_id
      OR NEW.reservation_kind IS NOT OLD.reservation_kind OR NEW.parent_entry_reservation_id IS NOT OLD.parent_entry_reservation_id
      OR NEW.originating_contingent_authorization_id IS NOT OLD.originating_contingent_authorization_id
    BEGIN SELECT RAISE(ABORT, 'close reservation core identity and source-selector fields are immutable'); END
    """,
    """
    CREATE TRIGGER trg_close_reservation_link_safety_authorization
    AFTER INSERT ON close_reservations
    WHEN NEW.safety_authorization_id IS NOT NULL
    BEGIN
        UPDATE hold_safety_authorizations
        SET linked_close_reservation_id = NEW.close_reservation_id
        WHERE safety_authorization_id = NEW.safety_authorization_id
          AND state = 'AUTHORIZED' AND linked_close_reservation_id IS NULL
          AND trigger_key = NEW.trigger_key AND position_episode_id = NEW.position_episode_id
          AND strategy_id = NEW.strategy_id AND symbol = NEW.symbol AND quantity_scale = NEW.quantity_scale
          AND EXISTS (SELECT 1 FROM close_reservations cr2 WHERE cr2.close_reservation_id = NEW.close_reservation_id
                      AND cr2.state = 'RESERVED' AND cr2.claimed_client_order_id IS NULL AND cr2.claimed_at IS NULL
                      AND cr2.safety_authorization_id = hold_safety_authorizations.safety_authorization_id);
        SELECT RAISE(ABORT, 'safety authorization linkage failed: reciprocal verification did not hold') WHERE (SELECT changes()) = 0;
    END
    """,
    """
    CREATE TRIGGER trg_close_reservation_claim_atomicity
    BEFORE UPDATE OF claimed_client_order_id, claimed_at, state ON close_reservations
    WHEN NOT (
        (NEW.claimed_client_order_id IS OLD.claimed_client_order_id AND NEW.claimed_at IS OLD.claimed_at)
        OR (OLD.claimed_client_order_id IS NULL AND OLD.claimed_at IS NULL AND OLD.state = 'RESERVED'
            AND OLD.expected_client_order_id IS NOT NULL
            AND NEW.claimed_client_order_id IS OLD.expected_client_order_id
            AND NEW.claimed_at IS NOT NULL AND NEW.state = 'CLAIMED')
    )
    BEGIN SELECT RAISE(ABORT, 'claim fields must be set together, exactly once, matching a non-null expected_client_order_id'); END
    """,
    """
    CREATE TRIGGER trg_close_reservation_claim_immutable_after_set
    BEFORE UPDATE ON close_reservations
    WHEN OLD.claimed_client_order_id IS NOT NULL
      AND (NEW.claimed_client_order_id IS NOT OLD.claimed_client_order_id OR NEW.claimed_at IS NOT OLD.claimed_at)
    BEGIN SELECT RAISE(ABORT, 'claimed client-order identity and authorization timestamp are immutable once set'); END
    """,
    """
    CREATE TRIGGER trg_close_reservation_claim_gate
    BEFORE UPDATE OF state ON close_reservations
    WHEN NEW.state = 'CLAIMED' AND OLD.state = 'RESERVED'
    BEGIN
        SELECT RAISE(ABORT, 'ordinary close reservation blocked: an ACTIVE hold exists for this trigger')
        WHERE NEW.safety_authorization_id IS NULL
          AND EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE trigger_key = NEW.trigger_key AND state = 'ACTIVE');

        SELECT RAISE(ABORT, 'safety-authorized claim failed full verification')
        WHERE NEW.safety_authorization_id IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM hold_safety_authorizations hsa
              JOIN trigger_integrity_holds h ON h.hold_id = hsa.hold_id
              JOIN safety_consumption_evidence sce ON sce.consumption_evidence_id = NEW.consumption_evidence_id
              WHERE hsa.safety_authorization_id = NEW.safety_authorization_id
                AND h.state = 'ACTIVE'
                AND hsa.state = 'AUTHORIZED' AND hsa.linked_close_reservation_id = NEW.close_reservation_id
                AND (hsa.expires_at IS NULL OR hsa.expires_at > NEW.claimed_at)
                AND hsa.trigger_key = NEW.trigger_key AND hsa.position_episode_id = NEW.position_episode_id
                AND hsa.strategy_id = NEW.strategy_id AND hsa.symbol = NEW.symbol
                AND hsa.quantity_scale = NEW.quantity_scale AND hsa.quantity_scale = sce.quantity_scale
                AND hsa.quantity_increment_scaled = sce.quantity_increment_scaled
                AND NEW.granted_quantity % hsa.quantity_increment_scaled = 0
                AND ((hsa.purpose = 'protective_stop_restoration' AND NEW.reservation_kind = 'protective_stop')
                     OR (hsa.purpose = 'emergency_exit' AND NEW.reservation_kind IN ('daily_loss_liquidation','drawdown_liquidation')))
                AND sce.safety_authorization_id = hsa.safety_authorization_id
                AND sce.linked_close_reservation_id = NEW.close_reservation_id
                AND sce.verifier_status = 'VERIFIED' AND sce.consumed_by_close_reservation_id IS NULL
                AND sce.instrument_policy_hash = hsa.instrument_policy_hash
                AND sce.final_quantized_quantity = NEW.granted_quantity
                AND sce.computed_at <= NEW.claimed_at AND sce.valid_until_at > NEW.claimed_at
                AND hsa.expected_client_order_id IS NOT NULL
                AND NEW.expected_client_order_id IS NOT NULL
                AND NEW.claimed_client_order_id IS NOT NULL
                AND NEW.claimed_client_order_id IS NEW.expected_client_order_id
                AND NEW.claimed_client_order_id IS hsa.expected_client_order_id
          );
    END
    """,
    """
    CREATE TRIGGER trg_close_reservation_claimed_at_not_materially_skewed
    BEFORE UPDATE OF state ON close_reservations
    WHEN NEW.state = 'CLAIMED' AND OLD.state = 'RESERVED'
      AND (NEW.claimed_at < (CAST(strftime('%s','now') AS INTEGER) * 1000000) - 5000000
           OR NEW.claimed_at > (CAST(strftime('%s','now') AS INTEGER) * 1000000) + 5000000)
    BEGIN SELECT RAISE(ABORT, 'claimed_at deviates materially from the database current time'); END
    """,
    """
    CREATE TRIGGER trg_close_reservation_consumption_evidence_null_at_insertion
    BEFORE INSERT ON close_reservations
    WHEN NEW.consumption_evidence_id IS NOT NULL
    BEGIN SELECT RAISE(ABORT, 'ordinary/new close reservations must not carry consumption evidence at insertion'); END
    """,
    """
    CREATE TRIGGER trg_close_reservation_consumption_evidence_shape
    BEFORE UPDATE OF consumption_evidence_id ON close_reservations
    WHEN NOT (
        NEW.consumption_evidence_id IS OLD.consumption_evidence_id
        OR (NEW.safety_authorization_id IS NOT NULL AND OLD.consumption_evidence_id IS NULL AND OLD.state = 'RESERVED'
            AND NEW.consumption_evidence_id IS NOT NULL AND NEW.state = 'CLAIMED'
            AND EXISTS (SELECT 1 FROM safety_consumption_evidence sce WHERE sce.consumption_evidence_id = NEW.consumption_evidence_id
                        AND sce.safety_authorization_id = NEW.safety_authorization_id AND sce.linked_close_reservation_id = NEW.close_reservation_id))
    )
    BEGIN SELECT RAISE(ABORT, 'consumption_evidence_id may only be set once, exactly at safety claim, referencing matching evidence'); END
    """,
    """
    CREATE TRIGGER trg_close_reservation_claim_consumes_safety_authorization
    AFTER UPDATE OF state ON close_reservations
    WHEN NEW.state = 'CLAIMED' AND OLD.state = 'RESERVED' AND NEW.safety_authorization_id IS NOT NULL
    BEGIN
        UPDATE hold_safety_authorizations SET state = 'CONSUMED', consumed_close_reservation_id = NEW.close_reservation_id,
            consumed_client_order_id = NEW.claimed_client_order_id, consumed_at = NEW.claimed_at
        WHERE safety_authorization_id = NEW.safety_authorization_id AND state = 'AUTHORIZED' AND linked_close_reservation_id = NEW.close_reservation_id;
        SELECT RAISE(ABORT, 'safety authorization consumption failed: no matching AUTHORIZED, linked row') WHERE (SELECT changes()) = 0;

        UPDATE safety_consumption_evidence SET consumed_by_close_reservation_id = NEW.close_reservation_id, consumed_at = NEW.claimed_at
        WHERE consumption_evidence_id = NEW.consumption_evidence_id AND safety_authorization_id = NEW.safety_authorization_id
          AND linked_close_reservation_id = NEW.close_reservation_id AND verifier_status = 'VERIFIED' AND consumed_by_close_reservation_id IS NULL;
        SELECT RAISE(ABORT, 'consumption evidence linkage failed: exact evidence row not found or already consumed') WHERE (SELECT changes()) = 0;
    END
    """,
    """
    CREATE TRIGGER trg_close_reservation_expected_client_order_id_assignment
    BEFORE UPDATE OF expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, identity_source_type, identity_source_id
    ON close_reservations
    WHEN NOT (
        (NEW.expected_client_order_id IS OLD.expected_client_order_id AND NEW.client_order_id_scheme IS OLD.client_order_id_scheme
         AND NEW.client_order_id_scheme_version IS OLD.client_order_id_scheme_version AND NEW.identity_source_type IS OLD.identity_source_type
         AND NEW.identity_source_id IS OLD.identity_source_id)
        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'
            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL
            AND OLD.reservation_kind = 'strategy_exit' AND OLD.safety_authorization_id IS NULL
            AND NEW.client_order_id_scheme = 'strategy_signal_v1' AND NEW.client_order_id_scheme_version = 1
            AND NEW.identity_source_type = 'trigger_signal_envelope' AND NEW.identity_source_id = NEW.trigger_key
            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0
            AND EXISTS (SELECT 1 FROM trigger_signal_envelopes e WHERE e.trigger_key = NEW.identity_source_id
                        AND e.strategy_id = NEW.strategy_id AND e.symbol = NEW.symbol))
        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'
            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL
            AND OLD.reservation_kind = 'pending_entry_partial_close' AND OLD.safety_authorization_id IS NULL
            AND OLD.parent_entry_reservation_id IS NOT NULL
            AND NEW.client_order_id_scheme = 'strategy_signal_v1' AND NEW.client_order_id_scheme_version = 1
            AND NEW.identity_source_type = 'trigger_signal_envelope'
            AND NEW.identity_source_id = (SELECT trigger_key FROM entry_reservations WHERE entry_reservation_id = OLD.parent_entry_reservation_id)
            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0
            AND EXISTS (SELECT 1 FROM entry_reservations p JOIN trigger_signal_envelopes e ON e.trigger_key = p.trigger_key
                        WHERE p.entry_reservation_id = OLD.parent_entry_reservation_id
                          AND p.strategy_id = OLD.strategy_id AND p.symbol = OLD.symbol))
        OR (OLD.expected_client_order_id IS NULL AND OLD.state = 'RESERVED' AND NEW.state = 'RESERVED'
            AND OLD.claimed_client_order_id IS NULL AND OLD.permanently_quarantined_at IS NULL
            AND OLD.safety_authorization_id IS NOT NULL
            AND NEW.client_order_id_scheme = 'safety_authorization_v1' AND NEW.client_order_id_scheme_version = 1
            AND NEW.identity_source_type = 'safety_authorization' AND NEW.identity_source_id = OLD.safety_authorization_id
            AND NEW.expected_client_order_id IS NOT NULL AND length(NEW.expected_client_order_id) > 0
            AND EXISTS (SELECT 1 FROM hold_safety_authorizations hsa
                        WHERE hsa.safety_authorization_id = OLD.safety_authorization_id
                          AND hsa.linked_close_reservation_id = OLD.close_reservation_id
                          AND hsa.expected_client_order_id = NEW.expected_client_order_id))
    )
    BEGIN SELECT RAISE(ABORT, 'expected client-order identity may only be assigned once, while RESERVED/unclaimed/unquarantined/linked-if-safety, bound to its exact source, never combined with a state change'); END
    """,
    """
    CREATE TRIGGER trg_close_reservation_validation_revision_guard
    BEFORE UPDATE OF validation_revision ON close_reservations
    WHEN NOT (
        NEW.validation_revision = OLD.validation_revision + 1
        AND NEW.close_reservation_id IS OLD.close_reservation_id AND NEW.trigger_key IS OLD.trigger_key
        AND NEW.position_episode_id IS OLD.position_episode_id AND NEW.parent_entry_reservation_id IS OLD.parent_entry_reservation_id
        AND NEW.originating_contingent_authorization_id IS OLD.originating_contingent_authorization_id AND NEW.reservation_kind IS OLD.reservation_kind
        AND NEW.strategy_id IS OLD.strategy_id AND NEW.symbol IS OLD.symbol AND NEW.quantity_scale IS OLD.quantity_scale
        AND NEW.price_scale IS OLD.price_scale AND NEW.requested_quantity IS OLD.requested_quantity AND NEW.granted_quantity IS OLD.granted_quantity
        AND NEW.filled_quantity IS OLD.filled_quantity AND NEW.remaining_quantity IS OLD.remaining_quantity AND NEW.released_quantity IS OLD.released_quantity
        AND NEW.state IS OLD.state AND NEW.claimed_client_order_id IS OLD.claimed_client_order_id
        AND NEW.supersedes_close_reservation_id IS OLD.supersedes_close_reservation_id AND NEW.created_at IS OLD.created_at
        AND NEW.expires_at IS OLD.expires_at AND NEW.released_at IS OLD.released_at AND NEW.release_reason IS OLD.release_reason
        AND NEW.claimed_at IS OLD.claimed_at AND NEW.safety_authorization_id IS OLD.safety_authorization_id
        AND NEW.consumption_evidence_id IS OLD.consumption_evidence_id AND NEW.permanently_quarantined_at IS OLD.permanently_quarantined_at
        AND NEW.permanent_quarantine_target_id IS OLD.permanent_quarantine_target_id
        AND NEW.expected_client_order_id IS OLD.expected_client_order_id AND NEW.client_order_id_scheme IS OLD.client_order_id_scheme
        AND NEW.client_order_id_scheme_version IS OLD.client_order_id_scheme_version AND NEW.identity_source_type IS OLD.identity_source_type
        AND NEW.identity_source_id IS OLD.identity_source_id
    )
    BEGIN SELECT RAISE(ABORT, 'validation_revision may only advance by exactly one, alone, in a pure bump statement'); END
    """,
    """
    CREATE TRIGGER trg_close_reservation_validation_revision_bump
    AFTER UPDATE ON close_reservations
    WHEN NEW.validation_revision IS OLD.validation_revision
    BEGIN UPDATE close_reservations SET validation_revision = OLD.validation_revision + 1 WHERE close_reservation_id = NEW.close_reservation_id; END
    """,
    # -- hold_safety_authorizations --
    """
    CREATE TRIGGER trg_safety_authorization_insert_shape
    BEFORE INSERT ON hold_safety_authorizations
    WHEN NOT (NEW.state = 'AUTHORIZED' AND NEW.linked_close_reservation_id IS NULL AND NEW.consumed_close_reservation_id IS NULL
              AND NEW.consumed_client_order_id IS NULL AND NEW.consumed_at IS NULL AND NEW.expired_at IS NULL AND NEW.expiration_reason IS NULL)
    BEGIN SELECT RAISE(ABORT, 'safety authorizations must be inserted as AUTHORIZED with no linkage or consumption metadata'); END
    """,
    """
    CREATE TRIGGER trg_safety_authorization_creation_relationships
    BEFORE INSERT ON hold_safety_authorizations
    WHEN NOT (
        EXISTS (SELECT 1 FROM trigger_integrity_holds WHERE hold_id = NEW.hold_id AND state = 'ACTIVE' AND trigger_key = NEW.trigger_key)
        AND EXISTS (SELECT 1 FROM position_episodes WHERE position_episode_id = NEW.position_episode_id AND strategy_id = NEW.strategy_id AND symbol = NEW.symbol AND state = 'OPEN')
        AND NEW.initial_unprotected_quantity > 0 AND NEW.max_authorized_quantity > 0 AND NEW.max_authorized_quantity <= NEW.initial_unprotected_quantity
        AND NEW.quantity_increment_scaled > 0 AND NEW.max_authorized_quantity % NEW.quantity_increment_scaled = 0
        AND NOT EXISTS (SELECT 1 FROM hold_safety_authorizations existing WHERE existing.position_episode_id = NEW.position_episode_id AND existing.state = 'AUTHORIZED')
    )
    BEGIN SELECT RAISE(ABORT, 'safety authorization creation failed relational/shape validation'); END
    """,
    """
    CREATE TRIGGER trg_safety_authorization_state_transition
    BEFORE UPDATE OF state ON hold_safety_authorizations
    WHEN NOT (NEW.state = OLD.state OR (OLD.state = 'AUTHORIZED' AND NEW.state = 'CONSUMED') OR (OLD.state = 'AUTHORIZED' AND NEW.state = 'EXPIRED'))
    BEGIN SELECT RAISE(ABORT, 'illegal safety authorization state transition'); END
    """,
    """
    CREATE TRIGGER trg_safety_authorization_identity_immutable
    BEFORE UPDATE ON hold_safety_authorizations
    WHEN NEW.safety_authorization_id IS NOT OLD.safety_authorization_id OR NEW.hold_id IS NOT OLD.hold_id OR NEW.trigger_key IS NOT OLD.trigger_key
      OR NEW.position_episode_id IS NOT OLD.position_episode_id OR NEW.strategy_id IS NOT OLD.strategy_id OR NEW.symbol IS NOT OLD.symbol
      OR NEW.side IS NOT OLD.side OR NEW.order_type IS NOT OLD.order_type OR NEW.purpose IS NOT OLD.purpose
      OR NEW.quantity_scale IS NOT OLD.quantity_scale OR NEW.quantity_increment_scaled IS NOT OLD.quantity_increment_scaled
      OR NEW.instrument_policy_hash IS NOT OLD.instrument_policy_hash OR NEW.initial_unprotected_quantity IS NOT OLD.initial_unprotected_quantity
      OR NEW.max_authorized_quantity IS NOT OLD.max_authorized_quantity OR NEW.creation_evidence_json IS NOT OLD.creation_evidence_json
      OR NEW.creation_evidence_hash IS NOT OLD.creation_evidence_hash OR NEW.authorized_at IS NOT OLD.authorized_at OR NEW.expires_at IS NOT OLD.expires_at
      OR NEW.expected_client_order_id IS NOT OLD.expected_client_order_id OR NEW.client_order_id_scheme IS NOT OLD.client_order_id_scheme
      OR NEW.client_order_id_scheme_version IS NOT OLD.client_order_id_scheme_version
    BEGIN SELECT RAISE(ABORT, 'safety authorization identity and authorization-basis fields are immutable'); END
    """,
    """
    CREATE TRIGGER trg_safety_authorization_terminal_immutable
    BEFORE UPDATE ON hold_safety_authorizations
    WHEN OLD.state IN ('CONSUMED','EXPIRED')
      AND (NEW.state IS NOT OLD.state OR NEW.linked_close_reservation_id IS NOT OLD.linked_close_reservation_id
           OR NEW.consumed_close_reservation_id IS NOT OLD.consumed_close_reservation_id OR NEW.consumed_client_order_id IS NOT OLD.consumed_client_order_id
           OR NEW.consumed_at IS NOT OLD.consumed_at OR NEW.expired_at IS NOT OLD.expired_at OR NEW.expiration_reason IS NOT OLD.expiration_reason)
    BEGIN SELECT RAISE(ABORT, 'terminal safety authorization row is fully immutable'); END
    """,
    """
    CREATE TRIGGER trg_safety_authorization_linkage_transition
    BEFORE UPDATE OF linked_close_reservation_id ON hold_safety_authorizations
    WHEN NOT (
        NEW.linked_close_reservation_id IS OLD.linked_close_reservation_id
        OR (OLD.linked_close_reservation_id IS NULL AND OLD.state = 'AUTHORIZED' AND OLD.consumed_close_reservation_id IS NULL AND OLD.expired_at IS NULL
            AND NEW.linked_close_reservation_id IS NOT NULL
            AND EXISTS (SELECT 1 FROM close_reservations cr WHERE cr.close_reservation_id = NEW.linked_close_reservation_id
                        AND cr.safety_authorization_id = NEW.safety_authorization_id AND cr.state = 'RESERVED'
                        AND cr.claimed_client_order_id IS NULL AND cr.claimed_at IS NULL
                        AND cr.trigger_key = NEW.trigger_key AND cr.position_episode_id = NEW.position_episode_id
                        AND cr.strategy_id = NEW.strategy_id AND cr.symbol = NEW.symbol)
            AND NOT EXISTS (SELECT 1 FROM close_reservations cr2 WHERE cr2.safety_authorization_id = NEW.safety_authorization_id AND cr2.close_reservation_id != NEW.linked_close_reservation_id))
    )
    BEGIN SELECT RAISE(ABORT, 'illegal safety authorization linkage transition'); END
    """,
    """
    CREATE TRIGGER trg_safety_authorization_consumption_requires_matching_claim
    BEFORE UPDATE OF state ON hold_safety_authorizations
    WHEN NEW.state = 'CONSUMED' AND OLD.state = 'AUTHORIZED'
      AND NOT EXISTS (SELECT 1 FROM close_reservations cr WHERE cr.close_reservation_id = NEW.consumed_close_reservation_id
                      AND cr.state = 'CLAIMED' AND cr.claimed_client_order_id = NEW.consumed_client_order_id
                      AND cr.claimed_at = NEW.consumed_at AND cr.safety_authorization_id = NEW.safety_authorization_id)
    BEGIN SELECT RAISE(ABORT, 'authorization cannot be consumed without a matching CLAIMED reservation'); END
    """,
    """
    CREATE TRIGGER trg_safety_authorization_expiration_releases_reservation
    AFTER UPDATE OF state ON hold_safety_authorizations
    WHEN NEW.state = 'EXPIRED' AND OLD.state = 'AUTHORIZED' AND NEW.linked_close_reservation_id IS NOT NULL
      AND EXISTS (SELECT 1 FROM close_reservations WHERE close_reservation_id = NEW.linked_close_reservation_id AND state = 'RESERVED')
    BEGIN
        UPDATE close_reservations SET state = 'RELEASED', released_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now'),
            release_reason = CASE NEW.expiration_reason
                WHEN 'parent_hold_resolved' THEN 'parent_hold_resolved_authorization_expired'
                ELSE 'authorization_expired_before_dispatch' END
        WHERE close_reservation_id = NEW.linked_close_reservation_id AND state = 'RESERVED';
        SELECT RAISE(ABORT, 'authorization expired but linked reservation could not be released to match') WHERE (SELECT changes()) = 0;
    END
    """,
    """
    CREATE TRIGGER trg_close_reservation_release_expires_linked_authorization
    AFTER UPDATE OF state ON close_reservations
    WHEN NEW.state = 'RELEASED' AND OLD.state = 'RESERVED' AND NEW.safety_authorization_id IS NOT NULL
      AND EXISTS (SELECT 1 FROM hold_safety_authorizations WHERE safety_authorization_id = NEW.safety_authorization_id AND state = 'AUTHORIZED')
    BEGIN
        UPDATE hold_safety_authorizations SET state = 'EXPIRED', expired_at = NEW.released_at, expiration_reason = 'linked_reservation_released'
        WHERE safety_authorization_id = NEW.safety_authorization_id AND state = 'AUTHORIZED' AND linked_close_reservation_id = NEW.close_reservation_id;
        SELECT RAISE(ABORT, 'reservation released but linked authorization could not be expired to match') WHERE (SELECT changes()) = 0;
    END
    """,
    # -- safety_consumption_evidence --
    """
    CREATE TRIGGER trg_safety_consumption_evidence_insert_shape
    BEFORE INSERT ON safety_consumption_evidence
    WHEN NEW.consumed_by_close_reservation_id IS NOT NULL OR NEW.consumed_at IS NOT NULL
    BEGIN SELECT RAISE(ABORT, 'consumption evidence must be inserted unconsumed'); END
    """,
    """
    CREATE TRIGGER trg_safety_consumption_evidence_relational_compatibility
    BEFORE INSERT ON safety_consumption_evidence
    WHEN NOT EXISTS (SELECT 1 FROM hold_safety_authorizations hsa WHERE hsa.safety_authorization_id = NEW.safety_authorization_id
        AND hsa.linked_close_reservation_id = NEW.linked_close_reservation_id AND hsa.instrument_policy_hash = NEW.instrument_policy_hash
        AND hsa.quantity_scale = NEW.quantity_scale AND hsa.quantity_increment_scaled = NEW.quantity_increment_scaled AND hsa.max_authorized_quantity = NEW.authorization_maximum)
    BEGIN SELECT RAISE(ABORT, 'consumption evidence does not match its authorization bound values'); END
    """,
    """
    CREATE TRIGGER trg_safety_consumption_evidence_reciprocal_consumption
    BEFORE UPDATE OF consumed_by_close_reservation_id, consumed_at ON safety_consumption_evidence
    WHEN NOT (
        (NEW.consumed_by_close_reservation_id IS OLD.consumed_by_close_reservation_id AND NEW.consumed_at IS OLD.consumed_at)
        OR (OLD.consumed_by_close_reservation_id IS NULL AND OLD.consumed_at IS NULL AND NEW.consumed_by_close_reservation_id IS NOT NULL AND NEW.consumed_at IS NOT NULL
            AND EXISTS (SELECT 1 FROM close_reservations cr WHERE cr.close_reservation_id = NEW.consumed_by_close_reservation_id AND cr.state = 'CLAIMED'
                        AND cr.consumption_evidence_id = NEW.consumption_evidence_id AND cr.safety_authorization_id = NEW.safety_authorization_id
                        AND cr.close_reservation_id = NEW.linked_close_reservation_id AND cr.claimed_at = NEW.consumed_at)
            AND NEW.final_quantized_quantity = (SELECT granted_quantity FROM close_reservations WHERE close_reservation_id = NEW.consumed_by_close_reservation_id))
    )
    BEGIN SELECT RAISE(ABORT, 'illegal safety consumption evidence consumption transition'); END
    """,
    # -- trigger_integrity_holds --
    """
    CREATE TRIGGER trg_hold_insert_shape
    BEFORE INSERT ON trigger_integrity_holds
    WHEN NOT (NEW.state = 'ACTIVE' AND NEW.resolved_at IS NULL AND NEW.resolved_by IS NULL AND NEW.resolution_detail_json IS NULL)
    BEGIN SELECT RAISE(ABORT, 'holds must be inserted as ACTIVE with no resolution metadata'); END
    """,
    """
    CREATE TRIGGER trg_hold_core_fields_immutable
    BEFORE UPDATE ON trigger_integrity_holds
    WHEN NEW.hold_id IS NOT OLD.hold_id OR NEW.hold_type IS NOT OLD.hold_type OR NEW.trigger_key IS NOT OLD.trigger_key
      OR NEW.observing_attempt_id IS NOT OLD.observing_attempt_id OR NEW.observed_terminal_evaluation_id IS NOT OLD.observed_terminal_evaluation_id
      OR NEW.reason IS NOT OLD.reason OR NEW.detail_json IS NOT OLD.detail_json OR NEW.created_at IS NOT OLD.created_at
    BEGIN SELECT RAISE(ABORT, 'hold identity and creation fields are immutable'); END
    """,
    """
    CREATE TRIGGER trg_hold_state_transition
    BEFORE UPDATE OF state ON trigger_integrity_holds
    WHEN NOT (NEW.state = OLD.state OR (OLD.state = 'ACTIVE' AND NEW.state = 'RESOLVED'))
    BEGIN SELECT RAISE(ABORT, 'illegal hold state transition'); END
    """,
    """
    CREATE TRIGGER trg_hold_resolved_immutable
    BEFORE UPDATE ON trigger_integrity_holds
    WHEN OLD.state = 'RESOLVED'
      AND (NEW.state IS NOT OLD.state OR NEW.resolved_at IS NOT OLD.resolved_at OR NEW.resolved_by IS NOT OLD.resolved_by OR NEW.resolution_detail_json IS NOT OLD.resolution_detail_json)
    BEGIN SELECT RAISE(ABORT, 'resolved hold is fully immutable'); END
    """,
    """
    CREATE TRIGGER trg_hold_cannot_resolve_with_active_targets
    BEFORE UPDATE OF state ON trigger_integrity_holds
    WHEN NEW.state = 'RESOLVED' AND OLD.state = 'ACTIVE'
      AND EXISTS (SELECT 1 FROM integrity_hold_targets WHERE hold_id = NEW.hold_id AND state = 'ACTIVE')
    BEGIN SELECT RAISE(ABORT, 'cannot resolve hold while unresolved targets remain'); END
    """,
    """
    CREATE TRIGGER trg_hold_resolution_expires_orphaned_safety_authorizations
    AFTER UPDATE OF state ON trigger_integrity_holds
    WHEN NEW.state = 'RESOLVED' AND OLD.state = 'ACTIVE'
    BEGIN
        UPDATE hold_safety_authorizations SET state = 'EXPIRED', expired_at = NEW.resolved_at, expiration_reason = 'parent_hold_resolved'
        WHERE hold_id = NEW.hold_id AND state = 'AUTHORIZED';
    END
    """,
    # issue 4: a hold with no resolvable trigger_key may only own migration_anomaly_archive targets
    """
    CREATE TRIGGER trg_hold_null_trigger_key_requires_archive_only_targets
    BEFORE INSERT ON integrity_hold_targets
    WHEN (SELECT trigger_key FROM trigger_integrity_holds WHERE hold_id = NEW.hold_id) IS NULL
      AND NEW.target_table != 'migration_anomaly_archive'
    BEGIN SELECT RAISE(ABORT, 'a hold with no resolvable trigger_key may only own migration_anomaly_archive targets'); END
    """,
    # -- integrity_hold_targets --
    """
    CREATE TRIGGER trg_integrity_hold_target_insert_shape
    BEFORE INSERT ON integrity_hold_targets
    WHEN NOT (NEW.state = 'ACTIVE' AND NEW.resolution_outcome IS NULL AND NEW.repair_verification_id IS NULL AND NEW.resolved_at IS NULL AND NEW.resolved_by IS NULL AND NEW.resolution_detail_json IS NULL)
    BEGIN SELECT RAISE(ABORT, 'integrity hold targets must be inserted as ACTIVE with no resolution metadata'); END
    """,
    """
    CREATE TRIGGER trg_integrity_hold_target_identity_immutable
    BEFORE UPDATE ON integrity_hold_targets
    WHEN NEW.target_id IS NOT OLD.target_id OR NEW.hold_id IS NOT OLD.hold_id OR NEW.target_table IS NOT OLD.target_table
      OR NEW.target_row_id IS NOT OLD.target_row_id OR NEW.reason IS NOT OLD.reason OR NEW.detail_json IS NOT OLD.detail_json OR NEW.created_at IS NOT OLD.created_at
    BEGIN SELECT RAISE(ABORT, 'integrity hold target identity and anomaly evidence are immutable'); END
    """,
    """
    CREATE TRIGGER trg_integrity_hold_target_state_transition
    BEFORE UPDATE OF state ON integrity_hold_targets
    WHEN NOT (NEW.state = OLD.state OR (OLD.state = 'ACTIVE' AND NEW.state = 'RESOLVED'))
    BEGIN SELECT RAISE(ABORT, 'illegal integrity hold target state transition'); END
    """,
    """
    CREATE TRIGGER trg_integrity_target_repair_verification_selection
    BEFORE UPDATE OF repair_verification_id, state ON integrity_hold_targets
    WHEN NOT (
        (NEW.repair_verification_id IS OLD.repair_verification_id AND NEW.state IS OLD.state)
        OR (OLD.repair_verification_id IS NULL AND OLD.state = 'ACTIVE' AND NEW.repair_verification_id IS NOT NULL AND NEW.state = 'RESOLVED' AND NEW.resolution_outcome = 'REPAIRED'
            AND EXISTS (SELECT 1 FROM integrity_target_repair_verifications v WHERE v.verification_id = NEW.repair_verification_id
                        AND v.target_id = NEW.target_id AND v.target_table = NEW.target_table AND v.target_row_id = NEW.target_row_id AND v.result = 'VALID'
                        AND NOT EXISTS (SELECT 1 FROM integrity_hold_targets other WHERE other.repair_verification_id = v.verification_id)
                        AND ((NEW.target_table = 'entry_reservations' AND v.observed_validation_revision = (SELECT validation_revision FROM entry_reservations WHERE entry_reservation_id = NEW.target_row_id))
                             OR (NEW.target_table = 'close_reservations' AND v.observed_validation_revision = (SELECT validation_revision FROM close_reservations WHERE close_reservation_id = NEW.target_row_id)))))
        OR (OLD.repair_verification_id IS NULL AND NEW.repair_verification_id IS NULL AND OLD.state = 'ACTIVE' AND NEW.state = 'RESOLVED' AND NEW.resolution_outcome = 'PERMANENTLY_QUARANTINED')
    )
    BEGIN SELECT RAISE(ABORT, 'illegal repair-verification selection or resolution shape'); END
    """,
    # issue 1: ONE combined precondition trigger, all three target_table branches
    """
    CREATE TRIGGER trg_integrity_target_permanent_quarantine_precondition
    BEFORE UPDATE OF state ON integrity_hold_targets
    WHEN NEW.state = 'RESOLVED' AND NEW.resolution_outcome = 'PERMANENTLY_QUARANTINED' AND OLD.state = 'ACTIVE'
      AND NOT (
          (NEW.target_table = 'entry_reservations' AND EXISTS (SELECT 1 FROM entry_reservations WHERE entry_reservation_id = NEW.target_row_id AND permanently_quarantined_at IS NULL AND permanent_quarantine_target_id IS NULL))
          OR (NEW.target_table = 'close_reservations' AND EXISTS (SELECT 1 FROM close_reservations WHERE close_reservation_id = NEW.target_row_id AND permanently_quarantined_at IS NULL AND permanent_quarantine_target_id IS NULL))
          OR (NEW.target_table = 'migration_anomaly_archive' AND EXISTS (SELECT 1 FROM migration_anomaly_archive WHERE archive_id = NEW.target_row_id))
      )
    BEGIN SELECT RAISE(ABORT, 'target row does not exist, is already quarantined, or (for archive targets) is missing'); END
    """,
    """
    CREATE TRIGGER trg_integrity_target_permanent_quarantine_marks_entry_reservation
    AFTER UPDATE OF state ON integrity_hold_targets
    WHEN NEW.state = 'RESOLVED' AND OLD.state = 'ACTIVE' AND NEW.resolution_outcome = 'PERMANENTLY_QUARANTINED' AND NEW.target_table = 'entry_reservations'
    BEGIN
        UPDATE entry_reservations SET permanently_quarantined_at = NEW.resolved_at, permanent_quarantine_target_id = NEW.target_id
        WHERE entry_reservation_id = NEW.target_row_id AND permanently_quarantined_at IS NULL AND permanent_quarantine_target_id IS NULL;
        SELECT RAISE(ABORT, 'permanent quarantine marking failed: reservation not found or already quarantined') WHERE (SELECT changes()) = 0;
    END
    """,
    """
    CREATE TRIGGER trg_integrity_target_permanent_quarantine_marks_close_reservation
    AFTER UPDATE OF state ON integrity_hold_targets
    WHEN NEW.state = 'RESOLVED' AND OLD.state = 'ACTIVE' AND NEW.resolution_outcome = 'PERMANENTLY_QUARANTINED' AND NEW.target_table = 'close_reservations'
    BEGIN
        UPDATE close_reservations SET permanently_quarantined_at = NEW.resolved_at, permanent_quarantine_target_id = NEW.target_id
        WHERE close_reservation_id = NEW.target_row_id AND permanently_quarantined_at IS NULL AND permanent_quarantine_target_id IS NULL;
        SELECT RAISE(ABORT, 'permanent quarantine marking failed: reservation not found or already quarantined') WHERE (SELECT changes()) = 0;
    END
    """,
    """
    CREATE TRIGGER trg_integrity_hold_target_terminal_immutable
    BEFORE UPDATE ON integrity_hold_targets
    WHEN OLD.state = 'RESOLVED'
      AND (NEW.state IS NOT OLD.state OR NEW.resolution_outcome IS NOT OLD.resolution_outcome OR NEW.repair_verification_id IS NOT OLD.repair_verification_id
           OR NEW.resolved_at IS NOT OLD.resolved_at OR NEW.resolved_by IS NOT OLD.resolved_by OR NEW.resolution_detail_json IS NOT OLD.resolution_detail_json)
    BEGIN SELECT RAISE(ABORT, 'resolved integrity hold target is fully immutable'); END
    """,
    # -- migration_anomaly_archive: append-only --
    "CREATE TRIGGER trg_migration_anomaly_archive_immutable BEFORE UPDATE ON migration_anomaly_archive BEGIN SELECT RAISE(ABORT, 'migration anomaly archive rows are append-only'); END",
    "CREATE TRIGGER trg_migration_anomaly_archive_no_delete BEFORE DELETE ON migration_anomaly_archive BEGIN SELECT RAISE(ABORT, 'migration anomaly archive rows are append-only'); END",
    # -- integrity_target_repair_verifications: append-only --
    """
    CREATE TRIGGER trg_repair_verification_insert_requires_active_target
    BEFORE INSERT ON integrity_target_repair_verifications
    WHEN NOT (
        EXISTS (SELECT 1 FROM integrity_hold_targets t WHERE t.target_id = NEW.target_id AND t.state = 'ACTIVE' AND t.target_table = NEW.target_table AND t.target_row_id = NEW.target_row_id)
        AND ((NEW.target_table = 'entry_reservations' AND NEW.observed_validation_revision = (SELECT validation_revision FROM entry_reservations WHERE entry_reservation_id = NEW.target_row_id))
             OR (NEW.target_table = 'close_reservations' AND NEW.observed_validation_revision = (SELECT validation_revision FROM close_reservations WHERE close_reservation_id = NEW.target_row_id)))
    )
    BEGIN SELECT RAISE(ABORT, 'repair verification requires an ACTIVE, matching target and an accurate current revision'); END
    """,
    "CREATE TRIGGER trg_repair_verification_immutable BEFORE UPDATE ON integrity_target_repair_verifications BEGIN SELECT RAISE(ABORT, 'repair verification rows are append-only'); END",
    "CREATE TRIGGER trg_repair_verification_no_delete BEFORE DELETE ON integrity_target_repair_verifications BEGIN SELECT RAISE(ABORT, 'repair verification rows are append-only'); END",
]

# ---------------------------------------------------------------------------
# Owned-object manifest and fingerprint (issue 5)
# ---------------------------------------------------------------------------

PHASE_7B_EXCLUSIVE_TABLE_NAMES = {
    "risk_policy_snapshots", "trigger_signal_envelopes", "risk_evaluation_attempts", "risk_evaluation_evidence",
    "trigger_integrity_holds", "hold_safety_authorizations", "safety_consumption_evidence",
    "migration_anomaly_archive", "integrity_hold_targets", "integrity_target_repair_verifications", "schema_migrations",
}

PHASE_7B_SHARED_TABLE_REQUIRED_COLUMNS = {
    "entry_reservations": {"claimed_at", "permanently_quarantined_at", "permanent_quarantine_target_id",
                            "validation_revision", "expected_client_order_id", "client_order_id_scheme",
                            "client_order_id_scheme_version", "identity_source_type", "identity_source_id"},
    "close_reservations": {"claimed_at", "safety_authorization_id", "consumption_evidence_id",
                            "permanently_quarantined_at", "permanent_quarantine_target_id", "validation_revision",
                            "expected_client_order_id", "client_order_id_scheme", "client_order_id_scheme_version",
                            "identity_source_type", "identity_source_id"},
    "position_episodes": {"opening_entry_reservation_id", "opening_fill_id"},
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
            idx = tokens.index("INDEX")
            names.add(tokens[idx + 1])
    return names


def compute_owned_schema_fingerprint(conn: sqlite3.Connection) -> str:
    owned = sorted(PHASE_7B_EXCLUSIVE_TABLE_NAMES | owned_index_names() | owned_trigger_names())
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name", owned
    ).fetchall()
    return hashlib.sha256("\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")).hexdigest()


def verify_shared_table_columns(conn: sqlite3.Connection) -> None:
    for table, required in PHASE_7B_SHARED_TABLE_REQUIRED_COLUMNS.items():
        present = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        missing = required - present
        assert not missing, f"{table} missing required Phase 7B columns: {missing}"


# ---------------------------------------------------------------------------
# Schema build
# ---------------------------------------------------------------------------


def build_phase_7b_schema(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("BEGIN IMMEDIATE")
    try:
        for stmt in NEW_TABLE_DDL:
            conn.execute(stmt)
        for stmt in ADDITIVE_COLUMN_DDL:
            conn.execute(stmt)
        # fresh database rebuild path: create final-shape tables under temp names, copy
        # (nothing to copy in a fresh DB), swap in.
        conn.execute(FINAL_ENTRY_RESERVATIONS_DDL)
        conn.execute(
            "INSERT INTO entry_reservations_v526 "
            "SELECT *, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL FROM entry_reservations"
        )
        conn.execute("DROP TABLE entry_reservations")
        conn.execute("ALTER TABLE entry_reservations_v526 RENAME TO entry_reservations")

        conn.execute(FINAL_CLOSE_RESERVATIONS_DDL)
        conn.execute(
            "INSERT INTO close_reservations_v526 "
            "SELECT *, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL FROM close_reservations"
        )
        conn.execute("DROP TABLE close_reservations")
        conn.execute("ALTER TABLE close_reservations_v526 RENAME TO close_reservations")

        for stmt in TRIGGER_DDL:
            conn.execute(stmt)

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise AssertionError(f"foreign_key_check violations: {violations}")
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


# ---------------------------------------------------------------------------
# Fixture
# ---------------------------------------------------------------------------


@pytest.fixture
def conn(tmp_path):
    db_path = tmp_path / "phase7b_v526.sqlite3"
    c = sqlite3.connect(str(db_path))
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys = ON")
    init_schema(c)
    build_phase_7b_schema(c)
    yield c
    c.close()


# ---------------------------------------------------------------------------
# Seed helpers
# ---------------------------------------------------------------------------


def _iso_now() -> str:
    return datetime.now(UTC).isoformat()


def seed_trigger(conn, trigger_key: str, trigger_type: str = "strategy_signal") -> None:
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) VALUES (?, ?, ?, ?)",
        (new_id("trg-id"), trigger_key, trigger_type, _iso_now()),
    )


def seed_envelope(conn, trigger_key: str, strategy_id: str, symbol: str, action: str = "ENTER_LONG") -> None:
    conn.execute(
        "INSERT OR IGNORE INTO risk_policy_snapshots (policy_hash, schema_version, canonical_policy_json, evaluator_version, first_recorded_at) "
        "VALUES (?, 1, '{}', 1, ?)",
        ("policy-hash-fixed", _iso_now()),
    )
    conn.execute(
        "INSERT OR IGNORE INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, symbol, action, "
        "decision_time, timeframe, source_bar_identity, payload_json, payload_hash, policy_hash, economic_expiry_at, recorded_at) "
        "VALUES (?, 1, ?, ?, ?, ?, '1hour', 'bar-1', '{}', 'payload-hash', 'policy-hash-fixed', ?, ?)",
        (trigger_key, strategy_id, symbol, action, _iso_now(), _iso_now(), _iso_now()),
    )


def seed_episode(conn, strategy_id: str, symbol: str) -> str:
    episode_id = new_id("ep")
    conn.execute(
        "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, opened_at, state, "
        "max_attributed_quantity_reached, quantity_scale) VALUES (?, ?, ?, ?, 'OPEN', 100, 6)",
        (episode_id, symbol, strategy_id, _iso_now()),
    )
    return episode_id


def seed_provenance_conflict_hold(conn, trigger_key: str) -> str:
    hold_id = new_id("hold")
    conn.execute(
        "INSERT INTO risk_decision_evaluation_log (evaluation_id, trigger_key, outcome, detail_json, evaluated_at) "
        "VALUES (?, ?, 'ADMITTED', '{}', ?)",
        (f"eval-{hold_id}", trigger_key, _iso_now()),
    )
    conn.execute(
        "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, ownership_token, state, "
        "acquisition_result, claimed_at, lease_expires_at, finalized_at, counts_toward_evidence_limit) "
        "VALUES (?, ?, 1, 'tok', 'ABANDONED', NULL, ?, ?, ?, 0)",
        (new_id("att"), trigger_key, now_epoch_us(), now_epoch_us() + 60_000_000, now_epoch_us()),
    )
    conn.execute(
        "INSERT INTO trigger_integrity_holds (hold_id, hold_type, trigger_key, observing_attempt_id, "
        "observed_terminal_evaluation_id, reason, detail_json, created_at, state) "
        "SELECT ?, 'PROVENANCE_CONFLICT', ?, attempt_id, ?, 'terminal_decision_provenance_conflict', '{}', ?, 'ACTIVE' "
        "FROM risk_evaluation_attempts WHERE trigger_key = ? LIMIT 1",
        (hold_id, trigger_key, f"eval-{hold_id}", now_epoch_us(), trigger_key),
    )
    return hold_id


def seed_safety_authorization(conn, hold_id: str, trigger_key: str, episode_id: str, strategy_id: str, symbol: str) -> str:
    auth_id = new_id("hsa")
    expected_id = f"tbsafe-{hashlib.sha256(auth_id.encode()).hexdigest()[:32]}"
    conn.execute(
        "INSERT INTO hold_safety_authorizations (safety_authorization_id, hold_id, trigger_key, position_episode_id, "
        "strategy_id, symbol, side, order_type, purpose, quantity_scale, quantity_increment_scaled, "
        "instrument_policy_hash, initial_unprotected_quantity, max_authorized_quantity, creation_evidence_json, "
        "creation_evidence_hash, expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, "
        "authorized_at, state) "
        "VALUES (?, ?, ?, ?, ?, ?, 'sell', 'stop', 'protective_stop_restoration', 6, 1000000, "
        "'instr-hash', 100000000, 100000000, '{}', 'ev-hash', ?, 'safety_authorization_v1', 1, ?, 'AUTHORIZED')",
        (auth_id, hold_id, trigger_key, episode_id, strategy_id, symbol, expected_id, now_epoch_us()),
    )
    return auth_id, expected_id


def seed_close_reservation_row(conn, trigger_key, episode_id, strategy_id, symbol, safety_authorization_id=None):
    close_id = new_id("cr")
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, position_episode_id, reservation_kind, "
        "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, granted_quantity, remaining_quantity, "
        "state, created_at, expires_at, safety_authorization_id) "
        "VALUES (?, ?, ?, 'protective_stop', ?, ?, 6, 2, 100000000, 100000000, 100000000, 'RESERVED', ?, ?, ?)",
        (close_id, trigger_key, episode_id, strategy_id, symbol, _iso_now(), _iso_now(), safety_authorization_id),
    )
    return close_id


def seed_consumption_evidence(conn, auth_id, close_id, expected_id, quantity=100000000):
    ev_id = new_id("sce")
    now_us = now_epoch_us()
    conn.execute(
        "INSERT INTO safety_consumption_evidence (consumption_evidence_id, safety_authorization_id, "
        "linked_close_reservation_id, attempt_number, account_snapshot_identity, exposure_ledger_snapshot_identity, "
        "current_open_long_quantity, competing_obligations_json, protective_coverage_json, cancellation_ambiguity_json, "
        "instrument_policy_hash, authorization_maximum, computed_safely_closable_quantity, final_quantized_quantity, "
        "quantity_scale, quantity_increment_scaled, computed_at, valid_until_at, canonical_evidence_json, "
        "canonical_evidence_hash, verifier_version, verifier_status) "
        "VALUES (?, ?, ?, 1, 'acct-1', 'ledger-1', ?, '[]', '[]', '[]', 'instr-hash', 100000000, ?, ?, 6, 1000000, "
        "?, ?, '{}', 'ev-hash', 'v1', 'VERIFIED')",
        (ev_id, auth_id, close_id, quantity, quantity, quantity, now_us, now_us + 30_000_000),
    )
    return ev_id


def seed_entry_reservation(conn, trigger_key, strategy_id, symbol, state="RESERVED"):
    entry_id = new_id("er")
    conn.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, symbol, quantity_scale, "
        "price_scale, money_scale, original_quantity, remaining_quantity, max_limit_price, original_notional, "
        "original_risk_amount, state, created_at, expires_at) VALUES (?, ?, ?, ?, 6, 2, 2, 100000000, 100000000, "
        "20000, 2000000, 100000, 'RESERVED', ?, ?)",
        (entry_id, trigger_key, strategy_id, symbol, _iso_now(), _iso_now()),
    )
    if state != "RESERVED":
        seed_envelope(conn, trigger_key, strategy_id, symbol, action="ENTER_LONG")
        client_order_id = f"tb-{hashlib.sha256(entry_id.encode()).hexdigest()[:32]}"
        conn.execute(
            "UPDATE entry_reservations SET expected_client_order_id=?, client_order_id_scheme='strategy_signal_v1', "
            "client_order_id_scheme_version=1, identity_source_type='trigger_signal_envelope', identity_source_id=? "
            "WHERE entry_reservation_id=?",
            (client_order_id, trigger_key, entry_id),
        )
        conn.execute("INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, quantity, "
                     "order_type, time_in_force, status, created_at) VALUES (?, 'x', ?, ?, 'buy', 1.0, 'limit', 'day', 'accepted', ?)",
                     (client_order_id, strategy_id, symbol, _iso_now()))
        conn.execute(
            "UPDATE entry_reservations SET state='CLAIMED', claimed_client_order_id=?, claimed_at=? WHERE entry_reservation_id=?",
            (client_order_id, now_epoch_us(), entry_id),
        )
        conn.execute("UPDATE entry_reservations SET state='SUBMITTED' WHERE entry_reservation_id=?", (entry_id,))
        if state in ("PARTIALLY_FILLED", "FILLED"):
            conn.execute("UPDATE entry_reservations SET state=? WHERE entry_reservation_id=?", (state, entry_id))
            fill_id = new_id("fill")
            conn.execute(
                "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
                "VALUES (?, ?, ?, 'buy', 1.0, 100.0, ?)",
                (fill_id, client_order_id, symbol, _iso_now()),
            )
            return entry_id, fill_id
    return entry_id, None


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


def test_safety_insert_link_identity_claim_succeeds(conn):
    trigger_key = "trg-safety-1"
    seed_trigger(conn, trigger_key)
    strategy_id, symbol = "spy_mean_reversion", "SPY"
    episode_id = seed_episode(conn, strategy_id, symbol)
    hold_id = seed_provenance_conflict_hold(conn, trigger_key)
    auth_id, expected_id = seed_safety_authorization(conn, hold_id, trigger_key, episode_id, strategy_id, symbol)

    close_id = seed_close_reservation_row(conn, trigger_key, episode_id, strategy_id, symbol, safety_authorization_id=auth_id)

    linked = conn.execute("SELECT linked_close_reservation_id FROM hold_safety_authorizations WHERE safety_authorization_id=?", (auth_id,)).fetchone()
    assert linked["linked_close_reservation_id"] == close_id

    conn.execute(
        "UPDATE close_reservations SET expected_client_order_id=?, client_order_id_scheme='safety_authorization_v1', "
        "client_order_id_scheme_version=1, identity_source_type='safety_authorization', identity_source_id=? "
        "WHERE close_reservation_id=?",
        (expected_id, auth_id, close_id),
    )

    ev_id = seed_consumption_evidence(conn, auth_id, close_id, expected_id)
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, quantity, "
        "order_type, time_in_force, status, created_at) VALUES (?, 'x', ?, ?, 'sell', 1.0, 'stop', 'day', 'accepted', ?)",
        (expected_id, strategy_id, symbol, _iso_now()),
    )
    conn.execute(
        "UPDATE close_reservations SET state='CLAIMED', claimed_client_order_id=?, claimed_at=?, consumption_evidence_id=? "
        "WHERE close_reservation_id=?",
        (expected_id, now_epoch_us(), ev_id, close_id),
    )
    row = conn.execute("SELECT state, claimed_client_order_id FROM close_reservations WHERE close_reservation_id=?", (close_id,)).fetchone()
    assert row["state"] == "CLAIMED" and row["claimed_client_order_id"] == expected_id

    auth_row = conn.execute("SELECT state FROM hold_safety_authorizations WHERE safety_authorization_id=?", (auth_id,)).fetchone()
    assert auth_row["state"] == "CONSUMED"


def test_linking_does_not_require_identity_prematurely(conn):
    trigger_key = "trg-safety-2"
    seed_trigger(conn, trigger_key)
    episode_id = seed_episode(conn, "s2", "QQQ")
    hold_id = seed_provenance_conflict_hold(conn, trigger_key)
    auth_id, _ = seed_safety_authorization(conn, hold_id, trigger_key, episode_id, "s2", "QQQ")
    close_id = seed_close_reservation_row(conn, trigger_key, episode_id, "s2", "QQQ", safety_authorization_id=auth_id)
    row = conn.execute("SELECT expected_client_order_id FROM close_reservations WHERE close_reservation_id=?", (close_id,)).fetchone()
    assert row["expected_client_order_id"] is None
    linked = conn.execute("SELECT linked_close_reservation_id FROM hold_safety_authorizations WHERE safety_authorization_id=?", (auth_id,)).fetchone()
    assert linked["linked_close_reservation_id"] == close_id


def test_identity_assignment_and_claim_in_one_statement_fail(conn):
    trigger_key = "trg-safety-3"
    seed_trigger(conn, trigger_key)
    episode_id = seed_episode(conn, "s3", "GLD")
    hold_id = seed_provenance_conflict_hold(conn, trigger_key)
    auth_id, expected_id = seed_safety_authorization(conn, hold_id, trigger_key, episode_id, "s3", "GLD")
    close_id = seed_close_reservation_row(conn, trigger_key, episode_id, "s3", "GLD", safety_authorization_id=auth_id)

    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE close_reservations SET expected_client_order_id=?, client_order_id_scheme='safety_authorization_v1', "
            "client_order_id_scheme_version=1, identity_source_type='safety_authorization', identity_source_id=?, "
            "state='CLAIMED', claimed_client_order_id=?, claimed_at=? WHERE close_reservation_id=?",
            (expected_id, auth_id, expected_id, now_epoch_us(), close_id),
        )


def test_archive_target_rejects_repaired_accepts_permanently_quarantined_and_hold_resolves(conn):
    archive_id = new_id("arch")
    conn.execute(
        "INSERT INTO migration_anomaly_archive (archive_id, original_table, original_primary_key, original_row_json, "
        "migration_version, validator_version, anomaly_reason, transformation_applied, canonical_evidence_hash, captured_at) "
        "VALUES (?, 'close_reservations', 'legacy-cr-1', '{\"a\":1}', 'phase_7b_v1', 'v1', 'trigger_relationship_unresolvable', "
        "'ARCHIVED_IDENTITY_UNRESOLVABLE', 'hash', ?)",
        (archive_id, now_epoch_us()),
    )
    hold_id = new_id("hold")
    conn.execute(
        "INSERT INTO trigger_integrity_holds (hold_id, hold_type, trigger_key, reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', NULL, 'trigger_relationship_unresolvable', '{}', ?, 'ACTIVE')",
        (hold_id, now_epoch_us()),
    )
    target_id = new_id("tgt")
    conn.execute(
        "INSERT INTO integrity_hold_targets (target_id, hold_id, target_table, target_row_id, reason, detail_json, created_at, state) "
        "VALUES (?, ?, 'migration_anomaly_archive', ?, 'trigger_relationship_unresolvable', '{}', ?, 'ACTIVE')",
        (target_id, hold_id, archive_id, now_epoch_us()),
    )

    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE integrity_hold_targets SET state='RESOLVED', resolution_outcome='REPAIRED', resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE target_id=?",
            (now_epoch_us(), target_id),
        )

    conn.execute(
        "UPDATE integrity_hold_targets SET state='RESOLVED', resolution_outcome='PERMANENTLY_QUARANTINED', resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE target_id=?",
        (now_epoch_us(), target_id),
    )
    resolved = conn.execute("SELECT state, resolution_outcome FROM integrity_hold_targets WHERE target_id=?", (target_id,)).fetchone()
    assert resolved["state"] == "RESOLVED" and resolved["resolution_outcome"] == "PERMANENTLY_QUARANTINED"

    conn.execute(
        "UPDATE trigger_integrity_holds SET state='RESOLVED', resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE hold_id=?",
        (now_epoch_us(), hold_id),
    )
    hold_row = conn.execute("SELECT state FROM trigger_integrity_holds WHERE hold_id=?", (hold_id,)).fetchone()
    assert hold_row["state"] == "RESOLVED"


def test_partial_fill_episode_creation_links_reciprocally(conn):
    trigger_key = "trg-entry-1"
    seed_trigger(conn, trigger_key)
    entry_id, fill_id = seed_entry_reservation(conn, trigger_key, "s4", "BTC/USD", state="PARTIALLY_FILLED")
    assert fill_id is not None

    episode_id = new_id("ep")
    conn.execute(
        "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, opened_at, state, "
        "max_attributed_quantity_reached, quantity_scale, opening_entry_reservation_id, opening_fill_id) "
        "VALUES (?, 'BTC/USD', 's4', ?, 'OPEN', 1, 6, ?, ?)",
        (episode_id, _iso_now(), entry_id, fill_id),
    )
    linked = conn.execute("SELECT position_episode_id FROM entry_reservations WHERE entry_reservation_id=?", (entry_id,)).fetchone()
    assert linked["position_episode_id"] == episode_id


def test_opening_evidence_exact_and_immutable(conn):
    trigger_key = "trg-entry-2"
    seed_trigger(conn, trigger_key)
    entry_id, fill_id = seed_entry_reservation(conn, trigger_key, "s5", "USO", state="FILLED")
    episode_id = new_id("ep")
    conn.execute(
        "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, opened_at, state, "
        "max_attributed_quantity_reached, quantity_scale, opening_entry_reservation_id, opening_fill_id) "
        "VALUES (?, 'USO', 's5', ?, 'OPEN', 1, 6, ?, ?)",
        (episode_id, _iso_now(), entry_id, fill_id),
    )
    row = conn.execute("SELECT opening_entry_reservation_id, opening_fill_id FROM position_episodes WHERE position_episode_id=?", (episode_id,)).fetchone()
    assert row["opening_entry_reservation_id"] == entry_id and row["opening_fill_id"] == fill_id
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("UPDATE position_episodes SET opening_fill_id='different' WHERE position_episode_id=?", (episode_id,))


def test_changing_reservation_kind_or_parent_during_identity_assignment_fails(conn):
    trigger_key = "trg-exit-1"
    seed_trigger(conn, trigger_key)
    seed_envelope(conn, trigger_key, "s6", "GLD", action="EXIT_LONG")
    episode_id = seed_episode(conn, "s6", "GLD")
    close_id = new_id("cr")
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, position_episode_id, reservation_kind, "
        "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, granted_quantity, remaining_quantity, "
        "state, created_at, expires_at) "
        "VALUES (?, ?, ?, 'strategy_exit', 's6', 'GLD', 6, 2, 100000000, 100000000, 100000000, 'RESERVED', ?, ?)",
        (close_id, trigger_key, episode_id, _iso_now(), _iso_now()),
    )

    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE close_reservations SET reservation_kind='daily_loss_liquidation', expected_client_order_id='x', "
            "client_order_id_scheme='strategy_signal_v1', client_order_id_scheme_version=1, "
            "identity_source_type='trigger_signal_envelope', identity_source_id=? WHERE close_reservation_id=?",
            (trigger_key, close_id),
        )


def test_no_synthetic_trading_trigger_created(conn):
    hold_id = new_id("hold")
    conn.execute(
        "INSERT INTO trigger_integrity_holds (hold_id, hold_type, trigger_key, reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', NULL, 'trigger_relationship_unresolvable', '{}', ?, 'ACTIVE')",
        (hold_id, now_epoch_us()),
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO integrity_hold_targets (target_id, hold_id, target_table, target_row_id, reason, detail_json, created_at, state) "
            "VALUES (?, ?, 'entry_reservations', 'some-id', 'trigger_relationship_unresolvable', '{}', ?, 'ACTIVE')",
            (new_id("tgt"), hold_id, now_epoch_us()),
        )
    orphan_row_count = conn.execute("SELECT COUNT(*) c FROM triggers WHERE trigger_key = ?", (MIGRATION_ORPHAN_ANCHOR_KEY,)).fetchone()["c"]
    assert orphan_row_count == 0


def test_unrelated_future_object_does_not_invalidate_fingerprint(conn):
    fp_before = compute_owned_schema_fingerprint(conn)
    conn.execute("CREATE TABLE unrelated_future_table (id TEXT PRIMARY KEY)")
    conn.execute("ALTER TABLE contingent_protective_authorizations ADD COLUMN unrelated_future_column TEXT")
    fp_after = compute_owned_schema_fingerprint(conn)
    assert fp_before == fp_after


def test_mutating_owned_object_invalidates_fingerprint(conn):
    fp_before = compute_owned_schema_fingerprint(conn)
    conn.execute("DROP TRIGGER trg_close_reservation_claim_gate")
    fp_after = compute_owned_schema_fingerprint(conn)
    assert fp_before != fp_after


def test_no_undefined_helper_or_constant():
    assert callable(build_phase_7b_schema)
    assert callable(compute_owned_schema_fingerprint)
    assert callable(verify_shared_table_columns)
    assert isinstance(PHASE_7B_EXCLUSIVE_TABLE_NAMES, set) and len(PHASE_7B_EXCLUSIVE_TABLE_NAMES) > 0
    assert isinstance(PHASE_7B_SHARED_TABLE_REQUIRED_COLUMNS, dict) and len(PHASE_7B_SHARED_TABLE_REQUIRED_COLUMNS) == 3
