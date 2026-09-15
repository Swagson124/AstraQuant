"""Phase 8 event-time execution schema successor tests."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import textwrap
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config
from tradebot.core.identity import build_admission_verdict_id
from tradebot.core.models import (
    Bar,
    Fill,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Signal,
    SignalAction,
    TimeInForce,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission import phase7d_schema, phase7e_admission_verdict_schema
from tradebot.execution.admission.models import ExpectedChildSpec, ResolvedChildEvidence
from tradebot.execution.admission.oto_protection_store import OtoProtectionLifecycleStore
from tradebot.execution.admission.phase7b_attempt_store import Phase7BAttemptStore
from tradebot.execution.admission.phase7b_close_reservation_store import (
    Phase7BCloseReservationStore,
)
from tradebot.execution.admission.phase7b_entry_reservation_store import (
    Phase7BEntryReservationStore,
)
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.phase7b_signal_intake_models import RiskPolicySnapshotInput
from tradebot.execution.admission.phase7b_signal_intake_store import Phase7BSignalIntakeStore
from tradebot.execution.admission.phase8_execution_schema import (
    _ABORTED_RELEASE_TRIGGER_NAME,
    _AMBIGUOUS_RECONCILIATION_TRIGGER_NAME,
    _CONFIRMED_RELEASE_TRIGGER_NAME,
    _FILLED_INSTEAD_RELEASE_TRIGGER_NAME,
    _HANDOFF_ABORTED_RELEASE_REASON,
    _HANDOFF_CONFIRMED_RELEASE_REASON,
    _HANDOFF_FILLED_INSTEAD_RELEASE_REASON,
    _OUTCOME_TRANSITION_TRIGGER_NAME,
    _PREDECESSOR_ABORTED_RELEASE_TRIGGER_FINGERPRINT_V8,
    _PREDECESSOR_AMBIGUOUS_RECONCILIATION_TRIGGER_FINGERPRINT_V9,
    _PREDECESSOR_CONFIRMED_RELEASE_TRIGGER_FINGERPRINT_V8,
    _PREDECESSOR_FILLED_INSTEAD_RELEASE_TRIGGER_FINGERPRINT_V8,
    _PREDECESSOR_OUTCOME_TRANSITION_TRIGGER_FINGERPRINT_V7,
    _SUCCESSOR_V4_FINGERPRINT_UNDER_V7,
    _SUCCESSOR_V4_FINGERPRINT_UNDER_V8,
    _SUCCESSOR_V4_FINGERPRINT_UNDER_V9,
    _V6_OWNED_TABLE_NAME,
    _V6_OWNED_TRIGGER_NAMES,
    _V8_RELEASE_TRIGGER_NAMES,
    AMBIGUOUS_RECONCILIATION_TRIGGER_DDL_V9,
    DROP_AMBIGUOUS_RECONCILIATION_TRIGGER_DDL_V9,
    DROP_RELEASE_TRIGGER_DDL_V8,
    EXECUTION_POLICY_HASH_SCHEMA_VERSION,
    INDEX_DDL_V4,
    MIGRATION_CHECKSUM,
    MIGRATION_CHECKSUM_V2,
    MIGRATION_CHECKSUM_V3,
    MIGRATION_CHECKSUM_V4,
    MIGRATION_CHECKSUM_V5,
    MIGRATION_CHECKSUM_V6,
    MIGRATION_CHECKSUM_V7,
    MIGRATION_CHECKSUM_V8,
    MIGRATION_VERSION,
    MIGRATION_VERSION_V2,
    MIGRATION_VERSION_V3,
    MIGRATION_VERSION_V4,
    MIGRATION_VERSION_V5,
    MIGRATION_VERSION_V6,
    MIGRATION_VERSION_V7,
    MIGRATION_VERSION_V8,
    MIGRATION_VERSION_V9,
    NEW_TABLE_DDL_V4,
    OUTCOME_TRANSITION_TRIGGER_DDL_V7,
    OWNED_SCHEMA_FINGERPRINT_V3,
    OWNED_SCHEMA_FINGERPRINT_V4,
    OWNED_SCHEMA_FINGERPRINT_V5,
    OWNED_SCHEMA_FINGERPRINT_V6,
    OWNED_SCHEMA_FINGERPRINT_V7,
    OWNED_SCHEMA_FINGERPRINT_V8,
    OWNED_SCHEMA_FINGERPRINT_V9,
    RELEASE_TRIGGER_DDL_V8,
    TRIGGER_DDL_V4,
    InjectedPhase8ExecutionMigrationFailure,
    Phase8ExecutionSchemaConfigPolicyError,
    Phase8ExecutionSchemaDriftError,
    Phase8ExecutionSchemaOrderTypeAuthorityError,
    Phase8ExecutionSchemaPrerequisiteError,
    Phase8ExecutionSchemaTimeInForceAuthorityError,
    Phase8ExecutionSchemaV2PrerequisiteError,
    Phase8ExecutionSchemaV4PrerequisiteError,
    Phase8ExecutionSchemaV5PrerequisiteError,
    Phase8ExecutionSchemaV6PrerequisiteError,
    Phase8ExecutionSchemaV7PrerequisiteError,
    Phase8ExecutionSchemaV8PrerequisiteError,
    Phase8ExecutionSchemaV9PrerequisiteError,
    build_executable_entry_protective_spec_canonical_content,
    build_executable_entry_protective_spec_id,
    build_executable_entry_spec_canonical_content,
    build_executable_entry_spec_id,
    build_execution_policy_canonical_content,
    build_execution_policy_canonical_content_from_persisted,
    build_protective_exit_handoff_canonical_content,
    build_protective_exit_handoff_id,
    build_protective_exit_reconciliation_content,
    compute_owned_schema_fingerprint_v4,
    compute_owned_schema_fingerprint_v5,
    compute_owned_schema_fingerprint_v6,
    compute_owned_schema_fingerprint_v7,
    compute_owned_schema_fingerprint_v8,
    compute_owned_schema_fingerprint_v9,
    compute_protective_stop_limit_price_scaled,
    migrate_phase8_execution_schema,
    migrate_phase8_execution_schema_v2,
    migrate_phase8_execution_schema_v3,
    migrate_phase8_execution_schema_v4,
    migrate_phase8_execution_schema_v5,
    migrate_phase8_execution_schema_v6,
    migrate_phase8_execution_schema_v7,
    migrate_phase8_execution_schema_v8,
    migrate_phase8_execution_schema_v9,
    register_phase8_execution_sql_functions,
    resolve_expected_entry_execution_terms,
    resolve_expected_target_time_in_force,
    resolve_symbol_time_in_force_map,
    verify_v3_schema_authority,
    verify_v4_schema_authority,
    verify_v5_schema_authority,
    verify_v6_schema_authority,
    verify_v7_schema_authority,
    verify_v8_schema_authority,
    verify_v9_schema_authority,
)
from tradebot.execution.admission.risk_context_service import (
    AdmissionVerdict,
    _build_canonical_verdict_content,
    _persist_executable_entry_protective_spec_using_connection,
    _persist_verdict_using_connection,
)
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.execution.journal import OrderJournal


def _migrated_connection(tmp_path):
    conn = open_connection(tmp_path / "phase8.sqlite3")
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    phase7d_schema.migrate_phase7d_schema(conn)
    phase7d_schema.migrate_phase7d_schema_v2(conn)
    phase7d_schema.migrate_phase7d_schema_v3(conn)
    phase7d_schema.migrate_phase7d_schema_v4(conn)
    phase7d_schema.migrate_phase7d_schema_v5(conn)
    phase7d_schema.migrate_phase7d_schema_v6(conn)
    phase7d_schema.migrate_phase7d_schema_v7(conn)
    migrate_phase7b_schema(conn)
    return conn


def _epoch_microseconds(value: datetime) -> int:
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _write_settings_yaml(tmp_path: Path, symbols_yaml: str) -> Path:
    """Writes a minimal, otherwise-valid `config/settings.yaml` at a fresh
    `tmp_path` subdirectory, with `symbols_yaml` as the `symbols:` list body
    -- Task 5C1 v4 remediation's malformed/colliding config-evidence
    negatives. Never touches the committed `config/settings.yaml`; returns
    the fresh config directory."""
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "settings.yaml").write_text(
        "environment: paper\n"
        "timezone: UTC\n"
        "symbols:\n"
        f"{symbols_yaml}"
        "data:\n"
        "  provider: alpaca\n"
        "  feed_tier: iex\n"
        "logging:\n"
        "  level: INFO\n"
        "execution:\n"
        "  crypto_protective_stop_limit_buffer_bps: 50\n",
        encoding="utf-8",
    )
    return config_dir


def _seed_isolated_claim_boundary(conn, *, created_at: datetime, expires_at: datetime) -> None:
    target = "trg_close_reservation_claimed_at_not_materially_skewed"
    names = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='close_reservations'"
    ).fetchall()
    for row in names:
        if row["name"] != target:
            conn.execute(f'DROP TRIGGER "{row["name"]}"')
    conn.commit()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
        "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
        "created_at, expires_at, expected_client_order_id, client_order_id_scheme, "
        "client_order_id_scheme_version, identity_source_type, identity_source_id) "
        "VALUES ('cr-boundary', 'trg-boundary', 'pe-boundary', 'strategy_exit', "
        "'strategy', 'SPY', 0, 2, 1, 1, 1, 'RESERVED', ?, ?, 'order-boundary', "
        "'strategy_signal_v1', 1, 'trigger_signal_envelope', 'trg-boundary')",
        (created_at.isoformat(), expires_at.isoformat()),
    )


def test_migration_replaces_wall_clock_guard_and_is_idempotent(tmp_path):
    conn = _migrated_connection(tmp_path)
    try:
        assert (
            migrate_phase8_execution_schema(conn, now=datetime(2026, 8, 9, tzinfo=UTC)) == "APPLIED"
        )
        assert migrate_phase8_execution_schema(conn) == "NOOP_ALREADY_APPLIED"
        row = conn.execute(
            "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
            (MIGRATION_VERSION,),
        ).fetchone()
        trigger = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' "
            "AND name='trg_close_reservation_claimed_at_not_materially_skewed'"
        ).fetchone()["sql"]
        assert row["migration_checksum"] == MIGRATION_CHECKSUM
        assert "strftime('%s','now')" not in trigger
        assert "NEW.created_at" in trigger
        assert "NEW.expires_at" in trigger
        migrate_phase7b_schema(conn)
    finally:
        conn.close()


def test_noop_detects_replaced_trigger_drift(tmp_path):
    conn = _migrated_connection(tmp_path)
    try:
        migrate_phase8_execution_schema(conn)
        conn.execute("DROP TRIGGER trg_close_reservation_claimed_at_not_materially_skewed")
        with pytest.raises(Phase8ExecutionSchemaDriftError):
            migrate_phase8_execution_schema(conn)
    finally:
        conn.close()


@pytest.mark.parametrize(
    "claimed_at,should_allow",
    [
        (datetime(2026, 8, 9, 12, 0, 0, 899999, tzinfo=UTC), False),
        (datetime(2026, 8, 9, 12, 0, 0, 900000, tzinfo=UTC), True),
        (datetime(2026, 8, 9, 12, 0, 1, 99999, tzinfo=UTC), True),
        (datetime(2026, 8, 9, 12, 0, 1, 100000, tzinfo=UTC), False),
        (datetime(2026, 8, 9, 12, 0, 1, 900000, tzinfo=UTC), False),
    ],
)
def test_claim_trigger_enforces_exact_microsecond_interval(tmp_path, claimed_at, should_allow):
    conn = _migrated_connection(tmp_path)
    try:
        migrate_phase8_execution_schema(conn)
        _seed_isolated_claim_boundary(
            conn,
            created_at=datetime(2026, 8, 9, 12, 0, 0, 900000, tzinfo=UTC),
            expires_at=datetime(2026, 8, 9, 12, 0, 1, 100000, tzinfo=UTC),
        )
        update = (
            "UPDATE close_reservations SET claimed_client_order_id=expected_client_order_id, "
            "claimed_at=?, state='CLAIMED' WHERE close_reservation_id='cr-boundary'"
        )
        if should_allow:
            conn.execute(update, (_epoch_microseconds(claimed_at),))
            assert (
                conn.execute(
                    "SELECT state FROM close_reservations WHERE close_reservation_id='cr-boundary'"
                ).fetchone()["state"]
                == "CLAIMED"
            )
        else:
            with pytest.raises(sqlite3.IntegrityError, match="event-time interval"):
                conn.execute(update, (_epoch_microseconds(claimed_at),))
    finally:
        conn.close()


@pytest.mark.parametrize("fail_at", ["after_trigger", "after_ledger"])
def test_migration_failure_rolls_back_trigger_and_ledger(tmp_path, fail_at):
    conn = _migrated_connection(tmp_path)
    try:
        before = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' "
            "AND name='trg_close_reservation_claimed_at_not_materially_skewed'"
        ).fetchone()["sql"]
        with pytest.raises(InjectedPhase8ExecutionMigrationFailure):
            migrate_phase8_execution_schema(conn, fail_at=fail_at)
        after = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' "
            "AND name='trg_close_reservation_claimed_at_not_materially_skewed'"
        ).fetchone()["sql"]
        ledger = conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?", (MIGRATION_VERSION,)
        ).fetchone()
        assert after == before
        assert ledger is None
    finally:
        conn.close()


# --- Task 5A2a: additive `executable_entry_specs` (phase_8_execution_v2) ---


def _v2_prerequisite_connection(tmp_path, name: str = "phase8_v2.sqlite3"):
    conn = _migrated_connection(tmp_path)
    phase7e_admission_verdict_schema.migrate_phase7e_schema(conn)
    phase7e_admission_verdict_schema.migrate_phase7e_schema_v2(conn)
    phase7e_admission_verdict_schema.migrate_phase7e_schema_v3(conn)
    migrate_phase8_execution_schema(conn, now=datetime(2026, 8, 9, tzinfo=UTC))
    return conn


def _table_names(conn) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
    return {r["name"] for r in rows}


def _trigger_names(conn) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'trigger'").fetchall()
    return {r["name"] for r in rows}


def _v3_prerequisite_connection(tmp_path, name: str = "phase8_v3.sqlite3"):
    conn = _v2_prerequisite_connection(tmp_path, name)
    migrate_phase8_execution_schema_v2(conn)
    return conn


class TestPhase8ExecutionSchemaV3:
    def test_applies_exact_successor_and_noop_verifies_authority(self, tmp_path):
        conn = _v3_prerequisite_connection(tmp_path)
        try:
            assert migrate_phase8_execution_schema_v3(conn) == "APPLIED"
            assert migrate_phase8_execution_schema_v3(conn) == "NOOP_ALREADY_APPLIED"
            row = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V3,),
            ).fetchone()
            assert row["migration_checksum"] == MIGRATION_CHECKSUM_V3
            assert row["schema_fingerprint"] == OWNED_SCHEMA_FINGERPRINT_V3
            verify_v3_schema_authority(conn)
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "fail_at", ["after_trigger", "after_table", "after_triggers", "after_ledger"]
    )
    def test_failure_rolls_back_replaced_trigger_table_and_ledger(self, tmp_path, fail_at):
        conn = _v3_prerequisite_connection(tmp_path, f"rollback-{fail_at}.sqlite3")
        try:
            before = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='trigger' "
                "AND name='trg_close_reservation_state_transition'"
            ).fetchone()["sql"]
            with pytest.raises(InjectedPhase8ExecutionMigrationFailure):
                migrate_phase8_execution_schema_v3(conn, fail_at=fail_at)
            after = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='trigger' "
                "AND name='trg_close_reservation_state_transition'"
            ).fetchone()["sql"]
            assert after == before
            assert "execution_batches" not in _table_names(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V3,),
                ).fetchone()
                is None
            )
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "owned_object",
        [
            "trg_close_reservation_state_transition",
            "trg_execution_batches_content_binding",
            "trg_execution_batches_immutable_update",
        ],
    )
    def test_noop_rejects_owned_trigger_drift(self, tmp_path, owned_object):
        conn = _v3_prerequisite_connection(tmp_path, f"drift-{owned_object}.sqlite3")
        try:
            migrate_phase8_execution_schema_v3(conn)
            conn.execute(f'DROP TRIGGER "{owned_object}"')
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v3(conn)
        finally:
            conn.close()

    def test_raw_row_is_bound_to_independently_recomputed_hash_and_columns(self, tmp_path):
        conn = _v3_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v3(conn)
            event_at = "2026-08-09T12:00:00+00:00"
            expiry = "2026-08-09T13:00:00+00:00"
            fingerprint = "a" * 64
            payload = {
                "accepted_fill_ids": [],
                "accepted_order_ids": ["order-1"],
                "closed_episode_ids": [],
                "created_at": event_at,
                "event_at": event_at,
                "input_fingerprint": fingerprint,
                "materialized_episode_ids": [],
                "materialized_protective_stop_ids": [],
                "newly_applied_fill_ids": [],
                "protection_expires_at": expiry,
            }
            canonical = json.dumps(payload, separators=(",", ":"), sort_keys=True)
            batch_id = hashlib.sha256(canonical.encode()).hexdigest()
            values = (
                batch_id,
                fingerprint,
                canonical,
                event_at,
                expiry,
                json.dumps(["order-1"], separators=(",", ":")),
                "[]",
                "[]",
                "[]",
                "[]",
                "[]",
                event_at,
            )
            conn.execute("INSERT INTO execution_batches VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", values)
            forged = list(values)
            forged[0] = "b" * 64
            forged[1] = "c" * 64
            with pytest.raises(sqlite3.IntegrityError, match="content hash"):
                conn.execute(
                    "INSERT INTO execution_batches VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    forged,
                )
        finally:
            conn.close()

    def test_v3_authority_rejects_phase7d_ledger_checksum_tamper(self, tmp_path):
        conn = _v3_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v3(conn)
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum=? WHERE migration_version=?",
                ("f" * 64, phase7d_schema.MIGRATION_VERSION),
            )
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                verify_v3_schema_authority(conn)
        finally:
            conn.close()


_ADMISSION_EVIDENCE_ISO = "2026-08-09T00:00:00+00:00"
_ADMISSION_EVIDENCE_VERDICT_HASH = "a" * 64


def _seed_admission_evidence(
    conn,
    *,
    suffix: str,
    quantity_scale: int = 0,
    price_scale: int = 2,
    strategy_id: str = "spy_mean_reversion",
    symbol: str = "SPY",
    time_in_force: str = "day",
) -> dict[str, str]:
    """Seeds the minimal, mutually-consistent upstream evidence
    `executable_entry_specs`'s FKs and relationship-shape trigger require:
    one `triggers` row, one `orders` row (the entry order),
    one `entry_reservations` row claimed against that order, one
    `contingent_protective_authorizations` row activated against that same
    order, and one `admission_verdicts` row binding all of the above."""
    trigger_key = f"trg-{suffix}"
    parent_client_order_id = f"tb-{suffix}"
    entry_reservation_id = f"er-{suffix}"
    contingent_authorization_id = f"cpa-{suffix}"
    verdict_id = f"vrd-{suffix}"
    attempt_id = f"att-{suffix}"
    canonical_identity = f"{strategy_id}|{symbol}|buy|{_ADMISSION_EVIDENCE_ISO}"

    upstream_tables = (
        "orders",
        "entry_reservations",
        "contingent_protective_authorizations",
        "risk_evaluation_attempts",
        "admission_verdicts",
    )
    placeholders = ",".join("?" * len(upstream_tables))
    upstream_triggers = conn.execute(
        f"SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name IN ({placeholders})",
        upstream_tables,
    ).fetchall()
    for row in upstream_triggers:
        conn.execute(f'DROP TRIGGER "{row["name"]}"')
    conn.execute("PRAGMA ignore_check_constraints = ON")

    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'strategy_signal', ?)",
        (f"trigid-{suffix}", trigger_key, _ADMISSION_EVIDENCE_ISO),
    )
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
        "side, quantity, order_type, time_in_force, status, limit_price, created_at) "
        "VALUES (?, ?, ?, ?, 'buy', 100, 'limit', ?, 'pending_submit', 25.0, ?)",
        (
            parent_client_order_id,
            canonical_identity,
            strategy_id,
            symbol,
            time_in_force,
            _ADMISSION_EVIDENCE_ISO,
        ),
    )
    conn.execute(
        "INSERT INTO entry_reservations ("
        "entry_reservation_id, trigger_key, strategy_id, symbol, quantity_scale, "
        "price_scale, money_scale, original_quantity, filled_quantity, remaining_quantity, "
        "released_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, claimed_client_order_id, claimed_at, created_at, expires_at, "
        "expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, "
        "identity_source_type, identity_source_id"
        ") VALUES (?, ?, ?, ?, ?, ?, 4, 100, 0, 100, 0, 2500, 250000, 20000, 'CLAIMED', "
        "?, 1786233600000000, ?, '2026-08-09T20:00:00+00:00', ?, "
        "'strategy_signal_v1', 1, 'trigger_signal_envelope', ?)",
        (
            entry_reservation_id,
            trigger_key,
            strategy_id,
            symbol,
            quantity_scale,
            price_scale,
            parent_client_order_id,
            _ADMISSION_EVIDENCE_ISO,
            parent_client_order_id,
            trigger_key,
        ),
    )
    conn.execute(
        "INSERT INTO contingent_protective_authorizations ("
        "contingent_authorization_id, entry_reservation_id, parent_client_order_id, symbol, "
        "strategy_id, quantity_scale, authorized_quantity, activated_quantity, state, "
        "created_at, updated_at"
        ") VALUES (?, ?, ?, ?, ?, ?, 100, 0, 'CLAIMED', ?, ?)",
        (
            contingent_authorization_id,
            entry_reservation_id,
            parent_client_order_id,
            symbol,
            strategy_id,
            quantity_scale,
            _ADMISSION_EVIDENCE_ISO,
            _ADMISSION_EVIDENCE_ISO,
        ),
    )
    conn.execute("PRAGMA ignore_check_constraints = OFF")
    conn.execute(
        "INSERT INTO risk_evaluation_attempts "
        "(attempt_id, trigger_key, attempt_number, ownership_token, state, claimed_at, "
        "lease_expires_at, counts_toward_evidence_limit) "
        "VALUES (?, ?, 1, 'owner-1', 'CLAIMED', 1754697600000000, 1754697600000000, 0)",
        (attempt_id, trigger_key),
    )
    conn.execute(
        "INSERT INTO admission_verdicts ("
        "verdict_id, trigger_key, attempt_id, policy_hash, policy_schema_version, "
        "evaluator_version, account_snapshot_identity, exposure_ledger_snapshot_identity, "
        "market_context_bar_identity, candidate_symbol, candidate_quantity_scaled, "
        "candidate_notional_scaled, candidate_risk_amount_scaled, quantity_scale, "
        "price_scale, money_scale, guard_findings_json, outcome, rejection_reason, "
        "entry_reservation_id, contingent_authorization_id, control_epoch_id, "
        "liquidation_batch_id, canonical_json, verdict_hash, evaluated_at"
        ") VALUES (?, ?, ?, 'ph-1', 2, 1, 'acc-1', 'led-1', 'bar-1', ?, 100, 250000, 20000, "
        "?, ?, 2, '[]', 'ADMITTED', NULL, ?, ?, NULL, NULL, '{}', ?, ?)",
        (
            verdict_id,
            trigger_key,
            attempt_id,
            symbol,
            quantity_scale,
            price_scale,
            entry_reservation_id,
            contingent_authorization_id,
            _ADMISSION_EVIDENCE_VERDICT_HASH,
            _ADMISSION_EVIDENCE_ISO,
        ),
    )
    return {
        "trigger_key": trigger_key,
        "parent_client_order_id": parent_client_order_id,
        "entry_reservation_id": entry_reservation_id,
        "contingent_authorization_id": contingent_authorization_id,
        "verdict_id": verdict_id,
        "verdict_hash": _ADMISSION_EVIDENCE_VERDICT_HASH,
        "canonical_identity": canonical_identity,
        "strategy_id": strategy_id,
        "symbol": symbol,
        "quantity_scale": quantity_scale,
        "price_scale": price_scale,
    }


def _insert_matching_spec(conn, evidence: dict[str, str], *, spec_id: str | None = None) -> str:
    spec_id = spec_id or build_executable_entry_spec_id(evidence["trigger_key"])
    canonical_json, spec_hash = build_executable_entry_spec_canonical_content(
        spec_id=spec_id,
        trigger_key=evidence["trigger_key"],
        verdict_id=evidence["verdict_id"],
        verdict_hash=evidence["verdict_hash"],
        entry_reservation_id=evidence["entry_reservation_id"],
        contingent_authorization_id=evidence["contingent_authorization_id"],
        parent_client_order_id=evidence["parent_client_order_id"],
        canonical_identity=evidence["canonical_identity"],
        strategy_id=evidence["strategy_id"],
        symbol=evidence["symbol"],
        quantity_scale=evidence["quantity_scale"],
        price_scale=evidence["price_scale"],
        entry_quantity_scaled=100,
        entry_limit_price_scaled=2500,
        protective_stop_price_scaled=2000,
        created_at=_ADMISSION_EVIDENCE_ISO,
    )
    conn.execute(
        "INSERT INTO executable_entry_specs ("
        "spec_id, trigger_key, verdict_id, verdict_hash, entry_reservation_id, "
        "contingent_authorization_id, parent_client_order_id, canonical_identity, "
        "strategy_id, symbol, quantity_scale, price_scale, entry_quantity_scaled, "
        "entry_limit_price_scaled, protective_stop_price_scaled, time_in_force, "
        "canonical_json, spec_hash, created_at"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 100, 2500, 2000, 'DAY', ?, ?, ?)",
        (
            spec_id,
            evidence["trigger_key"],
            evidence["verdict_id"],
            evidence["verdict_hash"],
            evidence["entry_reservation_id"],
            evidence["contingent_authorization_id"],
            evidence["parent_client_order_id"],
            evidence["canonical_identity"],
            evidence["strategy_id"],
            evidence["symbol"],
            evidence["quantity_scale"],
            evidence["price_scale"],
            canonical_json,
            spec_hash,
            _ADMISSION_EVIDENCE_ISO,
        ),
    )
    return spec_id


class TestV2FreshInstall:
    def test_applied_returns_applied(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            assert migrate_phase8_execution_schema_v2(conn) == "APPLIED"
        finally:
            conn.close()

    def test_creates_expected_table_and_triggers(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            assert "executable_entry_specs" in _table_names(conn)
            triggers = _trigger_names(conn)
            assert "trg_executable_entry_specs_immutable_update" in triggers
            assert "trg_executable_entry_specs_immutable_delete" in triggers
            assert "trg_executable_entry_specs_relationship_shape" in triggers
        finally:
            conn.close()

    def test_writes_ledger_row(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            row = conn.execute(
                "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
                (MIGRATION_VERSION_V2,),
            ).fetchone()
            assert row["migration_checksum"] == MIGRATION_CHECKSUM_V2
        finally:
            conn.close()

    def test_v1_ledger_and_every_sealed_predecessor_are_untouched(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            before = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION,),
            ).fetchone()
            migrate_phase8_execution_schema_v2(conn)
            after = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION,),
            ).fetchone()
            assert after["migration_checksum"] == before["migration_checksum"] == MIGRATION_CHECKSUM
            assert after["schema_fingerprint"] == before["schema_fingerprint"]
        finally:
            conn.close()


class TestV2Noop:
    def test_second_call_is_noop(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            assert migrate_phase8_execution_schema_v2(conn) == "NOOP_ALREADY_APPLIED"
        finally:
            conn.close()

    def test_noop_detects_checksum_drift(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V2,),
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v2(conn)
        finally:
            conn.close()

    def test_noop_detects_dropped_trigger_drift(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            conn.execute("DROP TRIGGER trg_executable_entry_specs_immutable_update")
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v2(conn)
        finally:
            conn.close()

    def test_noop_detects_v1_predecessor_drift(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version=?",
                (MIGRATION_VERSION,),
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v2(conn)
        finally:
            conn.close()

    def test_apply_rejects_phase7e_checksum_drift(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version=?",
                (phase7e_admission_verdict_schema.MIGRATION_VERSION,),
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError, match="Phase 7E"):
                migrate_phase8_execution_schema_v2(conn)
        finally:
            conn.close()

    def test_apply_rejects_phase7e_live_trigger_drift(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError, match="Phase 7E"):
                migrate_phase8_execution_schema_v2(conn)
        finally:
            conn.close()


class TestV2Prerequisite:
    def test_rejects_missing_v1(self, tmp_path):
        conn = _migrated_connection(tmp_path)
        phase7e_admission_verdict_schema.migrate_phase7e_schema(conn)
        phase7e_admission_verdict_schema.migrate_phase7e_schema_v2(conn)
        phase7e_admission_verdict_schema.migrate_phase7e_schema_v3(conn)
        try:
            with pytest.raises(Phase8ExecutionSchemaV2PrerequisiteError):
                migrate_phase8_execution_schema_v2(conn)
        finally:
            conn.close()

    def test_rejects_missing_admission_verdicts_table(self, tmp_path):
        conn = _migrated_connection(tmp_path)
        migrate_phase8_execution_schema(conn, now=datetime(2026, 8, 9, tzinfo=UTC))
        try:
            with pytest.raises(
                Phase8ExecutionSchemaV2PrerequisiteError, match="admission_verdicts"
            ):
                migrate_phase8_execution_schema_v2(conn)
        finally:
            conn.close()


class TestV2Rollback:
    @pytest.mark.parametrize("fail_at", ["after_table", "after_triggers", "after_ledger"])
    def test_injected_failure_rolls_back_atomically(self, tmp_path, fail_at):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            with pytest.raises(InjectedPhase8ExecutionMigrationFailure):
                migrate_phase8_execution_schema_v2(conn, fail_at=fail_at)
            assert "executable_entry_specs" not in _table_names(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V2,),
                ).fetchone()
                is None
            )
            assert migrate_phase8_execution_schema_v2(conn) == "APPLIED"
        finally:
            conn.close()


class TestV2InsertAndImmutability:
    def test_matching_row_is_accepted_and_reads_back(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="1")
            spec_id = _insert_matching_spec(conn, evidence)
            conn.commit()
            row = conn.execute(
                "SELECT * FROM executable_entry_specs WHERE spec_id=?", (spec_id,)
            ).fetchone()
            assert row["trigger_key"] == evidence["trigger_key"]
            assert row["time_in_force"] == "DAY"
            assert len(row["spec_hash"]) == 64
            assert json.loads(row["canonical_json"])["spec_id"] == spec_id
        finally:
            conn.close()

    def test_update_is_rejected(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="1")
            spec_id = _insert_matching_spec(conn, evidence)
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                conn.execute(
                    "UPDATE executable_entry_specs SET entry_quantity_scaled=200 "
                    "WHERE spec_id=?",
                    (spec_id,),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_delete_is_rejected(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="1")
            spec_id = _insert_matching_spec(conn, evidence)
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                conn.execute("DELETE FROM executable_entry_specs WHERE spec_id=?", (spec_id,))
            conn.rollback()
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "field,bad_value",
        [
            ("spec_id", "xes-arbitrary"),
            ("canonical_json", "{}"),
            ("spec_hash", "b" * 64),
            ("created_at", "not-a-time"),
        ],
    )
    def test_identity_content_hash_and_time_are_database_bound(self, tmp_path, field, bad_value):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="bound")
            spec_id = build_executable_entry_spec_id(evidence["trigger_key"])
            canonical_json, spec_hash = build_executable_entry_spec_canonical_content(
                spec_id=spec_id,
                trigger_key=evidence["trigger_key"],
                verdict_id=evidence["verdict_id"],
                verdict_hash=evidence["verdict_hash"],
                entry_reservation_id=evidence["entry_reservation_id"],
                contingent_authorization_id=evidence["contingent_authorization_id"],
                parent_client_order_id=evidence["parent_client_order_id"],
                canonical_identity=evidence["canonical_identity"],
                strategy_id=evidence["strategy_id"],
                symbol=evidence["symbol"],
                quantity_scale=evidence["quantity_scale"],
                price_scale=evidence["price_scale"],
                entry_quantity_scaled=100,
                entry_limit_price_scaled=2500,
                protective_stop_price_scaled=2000,
                created_at=_ADMISSION_EVIDENCE_ISO,
            )
            row = {
                "spec_id": spec_id,
                "canonical_json": canonical_json,
                "spec_hash": spec_hash,
                "created_at": _ADMISSION_EVIDENCE_ISO,
            }
            row[field] = bad_value
            with pytest.raises((sqlite3.IntegrityError, sqlite3.OperationalError)):
                conn.execute(
                    "INSERT INTO executable_entry_specs (spec_id, trigger_key, verdict_id, "
                    "verdict_hash, entry_reservation_id, contingent_authorization_id, "
                    "parent_client_order_id, canonical_identity, strategy_id, symbol, "
                    "quantity_scale, price_scale, entry_quantity_scaled, "
                    "entry_limit_price_scaled, protective_stop_price_scaled, time_in_force, "
                    "canonical_json, spec_hash, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    "?, ?, ?, 100, 2500, 2000, 'DAY', ?, ?, ?)",
                    (
                        row["spec_id"],
                        evidence["trigger_key"],
                        evidence["verdict_id"],
                        evidence["verdict_hash"],
                        evidence["entry_reservation_id"],
                        evidence["contingent_authorization_id"],
                        evidence["parent_client_order_id"],
                        evidence["canonical_identity"],
                        evidence["strategy_id"],
                        evidence["symbol"],
                        evidence["quantity_scale"],
                        evidence["price_scale"],
                        row["canonical_json"],
                        row["spec_hash"],
                        row["created_at"],
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "malformed_created_at",
        [
            "2026-08-09 00:00:00+00:00",
            "2026-08-09T00:00:00.000000+00:00",
            "2026-02-30T00:00:00+00:00",
        ],
    )
    def test_noncanonical_created_at_is_rejected_when_content_matches(
        self, tmp_path, malformed_created_at
    ):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="time-shape")
            spec_id = build_executable_entry_spec_id(evidence["trigger_key"])
            canonical_json, _ = build_executable_entry_spec_canonical_content(
                spec_id=spec_id,
                trigger_key=evidence["trigger_key"],
                verdict_id=evidence["verdict_id"],
                verdict_hash=evidence["verdict_hash"],
                entry_reservation_id=evidence["entry_reservation_id"],
                contingent_authorization_id=evidence["contingent_authorization_id"],
                parent_client_order_id=evidence["parent_client_order_id"],
                canonical_identity=evidence["canonical_identity"],
                strategy_id=evidence["strategy_id"],
                symbol=evidence["symbol"],
                quantity_scale=evidence["quantity_scale"],
                price_scale=evidence["price_scale"],
                entry_quantity_scaled=100,
                entry_limit_price_scaled=2500,
                protective_stop_price_scaled=2000,
                created_at=_ADMISSION_EVIDENCE_ISO,
            )
            payload = json.loads(canonical_json)
            payload["created_at"] = malformed_created_at
            malformed_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
            malformed_hash = hashlib.sha256(malformed_json.encode("utf-8")).hexdigest()
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO executable_entry_specs (spec_id, trigger_key, verdict_id, "
                    "verdict_hash, entry_reservation_id, contingent_authorization_id, "
                    "parent_client_order_id, canonical_identity, strategy_id, symbol, "
                    "quantity_scale, price_scale, entry_quantity_scaled, "
                    "entry_limit_price_scaled, protective_stop_price_scaled, time_in_force, "
                    "canonical_json, spec_hash, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    "?, ?, ?, 100, 2500, 2000, 'DAY', ?, ?, ?)",
                    (
                        spec_id,
                        evidence["trigger_key"],
                        evidence["verdict_id"],
                        evidence["verdict_hash"],
                        evidence["entry_reservation_id"],
                        evidence["contingent_authorization_id"],
                        evidence["parent_client_order_id"],
                        evidence["canonical_identity"],
                        evidence["strategy_id"],
                        evidence["symbol"],
                        evidence["quantity_scale"],
                        evidence["price_scale"],
                        malformed_json,
                        malformed_hash,
                        payload["created_at"],
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "field",
        [
            "trigger_key",
            "verdict_id",
            "verdict_hash",
            "entry_reservation_id",
            "contingent_authorization_id",
            "parent_client_order_id",
            "canonical_identity",
            "strategy_id",
            "symbol",
        ],
    )
    def test_mismatched_relationship_field_is_rejected(self, tmp_path, field):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="1")
            tampered = dict(evidence)
            tampered[field] = tampered[field] + "-tampered"
            if field == "verdict_hash":
                tampered[field] = "b" * 64
            with pytest.raises(sqlite3.IntegrityError, match="referenced admission evidence"):
                _insert_matching_spec(conn, tampered)
            conn.rollback()
        finally:
            conn.close()

    def test_non_day_time_in_force_is_rejected(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="1")
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO executable_entry_specs ("
                    "spec_id, trigger_key, verdict_id, verdict_hash, entry_reservation_id, "
                    "contingent_authorization_id, parent_client_order_id, canonical_identity, "
                    "strategy_id, symbol, quantity_scale, price_scale, entry_quantity_scaled, "
                    "entry_limit_price_scaled, protective_stop_price_scaled, time_in_force, "
                    "canonical_json, spec_hash, created_at"
                    ") VALUES ('xes-1', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 100, 2500, 2000, 'GTC', "
                    "'{}', ?, ?)",
                    (
                        evidence["trigger_key"],
                        evidence["verdict_id"],
                        evidence["verdict_hash"],
                        evidence["entry_reservation_id"],
                        evidence["contingent_authorization_id"],
                        evidence["parent_client_order_id"],
                        evidence["canonical_identity"],
                        evidence["strategy_id"],
                        evidence["symbol"],
                        evidence["quantity_scale"],
                        evidence["price_scale"],
                        "a" * 64,
                        _ADMISSION_EVIDENCE_ISO,
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_protective_stop_must_be_strictly_below_entry_limit(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v2(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="1")
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO executable_entry_specs ("
                    "spec_id, trigger_key, verdict_id, verdict_hash, entry_reservation_id, "
                    "contingent_authorization_id, parent_client_order_id, canonical_identity, "
                    "strategy_id, symbol, quantity_scale, price_scale, entry_quantity_scaled, "
                    "entry_limit_price_scaled, protective_stop_price_scaled, time_in_force, "
                    "canonical_json, spec_hash, created_at"
                    ") VALUES ('xes-1', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 100, 2500, 2500, 'DAY', "
                    "'{}', ?, ?)",
                    (
                        evidence["trigger_key"],
                        evidence["verdict_id"],
                        evidence["verdict_hash"],
                        evidence["entry_reservation_id"],
                        evidence["contingent_authorization_id"],
                        evidence["parent_client_order_id"],
                        evidence["canonical_identity"],
                        evidence["strategy_id"],
                        evidence["symbol"],
                        evidence["quantity_scale"],
                        evidence["price_scale"],
                        "a" * 64,
                        _ADMISSION_EVIDENCE_ISO,
                    ),
                )
            conn.rollback()
        finally:
            conn.close()


class TestBuildExecutableEntrySpecId:
    def test_deterministic_for_same_trigger_key(self):
        assert build_executable_entry_spec_id("trg-1") == build_executable_entry_spec_id("trg-1")

    def test_differs_for_different_trigger_key(self):
        assert build_executable_entry_spec_id("trg-1") != build_executable_entry_spec_id("trg-2")

    def test_has_expected_prefix(self):
        assert build_executable_entry_spec_id("trg-1").startswith("xes-")

    def test_rejects_empty_trigger_key(self):
        with pytest.raises(ValueError):
            build_executable_entry_spec_id("")


class TestBuildExecutableEntrySpecCanonicalContent:
    def _kwargs(self, **overrides):
        base = dict(
            spec_id="xes-trg-1",
            trigger_key="trg-1",
            verdict_id="vrd-1",
            verdict_hash="a" * 64,
            entry_reservation_id="er-1",
            contingent_authorization_id="cpa-1",
            parent_client_order_id="tb-1",
            canonical_identity="strategy|SYM|buy|2026-08-09T00:00:00+00:00",
            strategy_id="strategy",
            symbol="SYM",
            quantity_scale=0,
            price_scale=2,
            entry_quantity_scaled=100,
            entry_limit_price_scaled=2500,
            protective_stop_price_scaled=2000,
            created_at=_ADMISSION_EVIDENCE_ISO,
        )
        base.update(overrides)
        return base

    def test_returns_valid_json_and_64_char_hash(self):
        canonical_json, spec_hash = build_executable_entry_spec_canonical_content(**self._kwargs())
        assert json.loads(canonical_json)["spec_id"] == "xes-trg-1"
        assert len(spec_hash) == 64

    def test_deterministic_for_same_inputs(self):
        first = build_executable_entry_spec_canonical_content(**self._kwargs())
        second = build_executable_entry_spec_canonical_content(**self._kwargs())
        assert first == second

    def test_differs_when_any_bound_field_changes(self):
        baseline = build_executable_entry_spec_canonical_content(**self._kwargs())
        changed = build_executable_entry_spec_canonical_content(
            **self._kwargs(protective_stop_price_scaled=1999)
        )
        assert baseline != changed

    def test_rejects_non_day_time_in_force(self):
        with pytest.raises(ValueError):
            build_executable_entry_spec_canonical_content(**self._kwargs(time_in_force="GTC"))

    def test_rejects_stop_at_or_above_limit(self):
        with pytest.raises(ValueError):
            build_executable_entry_spec_canonical_content(
                **self._kwargs(protective_stop_price_scaled=2500)
            )

    def test_rejects_non_positive_quantity(self):
        with pytest.raises(ValueError):
            build_executable_entry_spec_canonical_content(**self._kwargs(entry_quantity_scaled=0))

    def test_rejects_short_verdict_hash(self):
        with pytest.raises(ValueError):
            build_executable_entry_spec_canonical_content(**self._kwargs(verdict_hash="short"))

    def test_rejects_delimiter_in_identity_field(self):
        with pytest.raises(ValueError):
            build_executable_entry_spec_canonical_content(**self._kwargs(strategy_id="strat|egy"))

    @pytest.mark.parametrize("field", ["quantity_scale", "price_scale"])
    def test_rejects_scale_above_schema_limit(self, field):
        with pytest.raises(ValueError):
            build_executable_entry_spec_canonical_content(**self._kwargs(**{field: 9}))

    @pytest.mark.parametrize(
        "field",
        ["entry_quantity_scaled", "entry_limit_price_scaled", "protective_stop_price_scaled"],
    )
    def test_rejects_values_above_exact_sqlite_real_limit(self, field):
        with pytest.raises(ValueError, match="REAL"):
            build_executable_entry_spec_canonical_content(
                **self._kwargs(**{field: 9_007_199_254_740_992})
            )

    def test_rejects_reviewer_scaled_real_alias_inside_binary64_integer_limit(self):
        with pytest.raises(ValueError, match="REAL"):
            build_executable_entry_spec_canonical_content(
                **self._kwargs(entry_limit_price_scaled=9_007_199_254_739_002)
            )


def test_v2_python_dash_o_regression(tmp_path):
    """No bare `assert` in production code -- proves every fail-closed check
    in the v2 migration remains active under `python -O` (assertions
    stripped)."""
    db_path = tmp_path / "phase8_v2_optimized.sqlite3"
    repo_root = Path(__file__).resolve().parents[1]
    script = textwrap.dedent(f"""
        from datetime import UTC, datetime
        from pathlib import Path
        from tradebot.core.sqlite_util import open_connection
        from tradebot.execution.admission import phase7d_schema
        from tradebot.execution.admission import phase7e_admission_verdict_schema
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.phase8_execution_schema import (
            migrate_phase8_execution_schema,
            migrate_phase8_execution_schema_v2,
            )
        import tradebot.execution.admission.phase8_execution_schema as phase8_module

        from tradebot.execution.admission.schema import init_schema

        expected_source = (Path(r"{repo_root}") / "src").resolve()
        imported_source = Path(phase8_module.__file__).resolve()
        if not imported_source.is_relative_to(expected_source):
            raise SystemExit(
                f"optimized child imported {{imported_source}}, expected {{expected_source}}"
            )

        conn = open_connection(Path(r"{db_path}"))
        init_schema(conn)
        conn.commit()
        migrate_phase7b_schema(conn)
        phase7d_schema.migrate_phase7d_schema(conn)
        phase7d_schema.migrate_phase7d_schema_v2(conn)
        phase7d_schema.migrate_phase7d_schema_v3(conn)
        phase7d_schema.migrate_phase7d_schema_v4(conn)
        phase7d_schema.migrate_phase7d_schema_v5(conn)
        phase7d_schema.migrate_phase7d_schema_v6(conn)
        phase7d_schema.migrate_phase7d_schema_v7(conn)
        migrate_phase7b_schema(conn)
        phase7e_admission_verdict_schema.migrate_phase7e_schema(conn)
        phase7e_admission_verdict_schema.migrate_phase7e_schema_v2(conn)
        phase7e_admission_verdict_schema.migrate_phase7e_schema_v3(conn)
        migrate_phase8_execution_schema(conn, now=datetime(2026, 8, 9, tzinfo=UTC))

        first = migrate_phase8_execution_schema_v2(conn)
        if first != "APPLIED":
            raise SystemExit(f"expected APPLIED, got {{first!r}}")
        second = migrate_phase8_execution_schema_v2(conn)
        if second != "NOOP_ALREADY_APPLIED":
            raise SystemExit(f"expected NOOP_ALREADY_APPLIED, got {{second!r}}")

        conn.execute("UPDATE schema_migrations SET migration_checksum='x' "
                     "WHERE migration_version='phase_8_execution_v2'")
        conn.commit()
        try:
            migrate_phase8_execution_schema_v2(conn)
            raise SystemExit("expected Phase8ExecutionSchemaDriftError")
        except SystemExit:
            raise
        except Exception as exc:
            if type(exc).__name__ != "Phase8ExecutionSchemaDriftError":
                raise SystemExit(f"expected Phase8ExecutionSchemaDriftError, got {{exc!r}}")
        print("OK")
    """)
    child_env = os.environ.copy()
    child_env["PYTHONPATH"] = str(repo_root / "src")
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        cwd=repo_root,
        env=child_env,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


# --- Task 5C1: additive `protective_exit_handoffs` (phase_8_execution_v4) ---


def _v4_prerequisite_connection(tmp_path, name: str = "phase8_v4.sqlite3"):
    conn = _v3_prerequisite_connection(tmp_path, name)
    migrate_phase8_execution_schema_v3(conn)
    return conn


_HANDOFF_EVIDENCE_ISO = "2026-08-09T00:00:00+00:00"


def _seed_protective_exit_handoff_evidence(
    conn,
    *,
    suffix: str,
    quantity: int = 100,
    quantity_scale: int = 0,
    price_scale: int = 2,
    strategy_id: str = "spy_mean_reversion",
    symbol: str = "SPY",
    target_order_type: str = "stop",
    target_limit_price: float | None = None,
    target_time_in_force: str = "day",
) -> dict[str, object]:
    """Seeds the minimal, mutually-consistent real Phase 7 rows a PREPARED
    `protective_exit_handoffs` row binds to: one OPEN `position_episodes`
    row, one FILLED `entry_reservations` row claimed against a filled BUY
    `orders` row, one ACTIVE `protective_stops` row tied to a CLAIMED
    `protective_stop` `close_reservations` row whose `claimed_client_order_id`
    is a broker-`submitted` SELL STOP `orders` row, and one CLAIMED
    `strategy_exit` `close_reservations` row (naming that protective close as
    `supersedes_close_reservation_id`) whose `claimed_client_order_id` is a
    local-only `pending_submit` MARKET SELL `orders` row."""
    tables = ("position_episodes", "entry_reservations", "close_reservations", "protective_stops")
    placeholders = ",".join("?" * len(tables))
    trigger_rows = conn.execute(
        f"SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name IN ({placeholders})",
        tables,
    ).fetchall()
    for row in trigger_rows:
        # `trg_close_reservation_state_transition` (Task 5B's own real v3
        # successor) is deliberately kept active: the protective close
        # reservation below is seeded at CLAIMED and then genuinely
        # transitioned to SUBMITTED through this authoritative trigger, not
        # fabricated directly, proving SUBMITTED is the real reachable
        # predecessor state a broker-submitted protective stop leaves behind.
        if row["name"] != "trg_close_reservation_state_transition":
            conn.execute(f'DROP TRIGGER "{row["name"]}"')

    episode_id = f"pe-{suffix}"
    entry_reservation_id = f"er-{suffix}"
    entry_client_order_id = f"tb-entry-{suffix}"
    protective_close_id = f"cr-stop-{suffix}"
    protective_stop_id = f"ps-{suffix}"
    target_client_order_id = f"tb-target-{suffix}"
    target_broker_order_id = f"broker-target-{suffix}"
    strategy_exit_close_id = f"cr-exit-{suffix}"
    replacement_client_order_id = f"tb-replacement-{suffix}"
    entry_trigger_key = f"trg-entry-{suffix}"
    stop_trigger_key = f"trg-stop-{suffix}"
    exit_trigger_key = f"trg-exit-{suffix}"
    quantity_units = quantity / (10**quantity_scale)

    for trigger_key in (entry_trigger_key, stop_trigger_key, exit_trigger_key):
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES (?, ?, 'strategy_signal', ?)",
            (f"trigid-{trigger_key}", trigger_key, _HANDOFF_EVIDENCE_ISO),
        )

    conn.execute(
        "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, opened_at, "
        "state, quantity_scale) VALUES (?, ?, ?, ?, 'OPEN', ?)",
        (episode_id, symbol, strategy_id, _HANDOFF_EVIDENCE_ISO, quantity_scale),
    )
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, "
        "quantity, order_type, time_in_force, status, limit_price, filled_quantity, "
        "filled_avg_price, created_at) VALUES (?, ?, ?, ?, 'buy', ?, 'limit', 'day', 'filled', "
        "25.0, ?, 25.0, ?)",
        (
            entry_client_order_id,
            f"{strategy_id}|{symbol}|buy|{_HANDOFF_EVIDENCE_ISO}",
            strategy_id,
            symbol,
            quantity_units,
            quantity_units,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, "
        "quantity, order_type, time_in_force, status, stop_price, limit_price, "
        "broker_order_id, created_at) "
        "VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, 'submitted', 20.0, ?, ?, ?)",
        (
            target_client_order_id,
            f"{strategy_id}|{symbol}|sell|{_HANDOFF_EVIDENCE_ISO}",
            strategy_id,
            symbol,
            quantity_units,
            target_order_type,
            target_time_in_force,
            target_limit_price,
            target_broker_order_id,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, "
        "quantity, order_type, time_in_force, status, created_at) "
        "VALUES (?, ?, ?, ?, 'sell', ?, 'market', ?, 'pending_submit', ?)",
        (
            replacement_client_order_id,
            f"{strategy_id}|{symbol}|sell|{_HANDOFF_EVIDENCE_ISO}",
            strategy_id,
            symbol,
            quantity_units,
            target_time_in_force,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )

    conn.execute("PRAGMA ignore_check_constraints = ON")
    conn.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, "
        "position_episode_id, strategy_id, symbol, quantity_scale, price_scale, money_scale, "
        "original_quantity, filled_quantity, remaining_quantity, released_quantity, "
        "max_limit_price, original_notional, original_risk_amount, state, "
        "claimed_client_order_id, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, 4, ?, ?, "
        "0, 0, 2500, 250000, 20000, 'FILLED', ?, ?, '2026-08-09T20:00:00+00:00')",
        (
            entry_reservation_id,
            entry_trigger_key,
            episode_id,
            strategy_id,
            symbol,
            quantity_scale,
            price_scale,
            quantity,
            quantity,
            entry_client_order_id,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, parent_entry_reservation_id, reservation_kind, strategy_id, "
        "symbol, quantity_scale, price_scale, requested_quantity, granted_quantity, "
        "remaining_quantity, state, claimed_client_order_id, claimed_at, "
        "expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, "
        "identity_source_type, identity_source_id, created_at, expires_at) "
        "VALUES (?, ?, ?, ?, 'protective_stop', ?, ?, ?, ?, ?, ?, ?, 'CLAIMED', ?, ?, "
        "?, 'strategy_signal_v1', 1, 'trigger_signal_envelope', ?, ?, "
        "'2026-08-09T20:00:00+00:00')",
        (
            protective_close_id,
            stop_trigger_key,
            episode_id,
            entry_reservation_id,
            strategy_id,
            symbol,
            quantity_scale,
            price_scale,
            quantity,
            quantity,
            quantity,
            target_client_order_id,
            _epoch_microseconds(datetime.fromisoformat(_HANDOFF_EVIDENCE_ISO)),
            target_client_order_id,
            stop_trigger_key,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    # Genuinely transition the protective close reservation CLAIMED->SUBMITTED
    # through the real, still-active Task 5B v3 successor trigger
    # (`trg_close_reservation_state_transition`) -- not fabricated directly --
    # proving SUBMITTED is the real reachable predecessor state left behind
    # once its target stop order is broker-submitted.
    conn.execute(
        "UPDATE close_reservations SET state = 'SUBMITTED' WHERE close_reservation_id = ?",
        (protective_close_id,),
    )
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, parent_entry_reservation_id, supersedes_close_reservation_id, "
        "reservation_kind, strategy_id, symbol, quantity_scale, price_scale, "
        "requested_quantity, granted_quantity, remaining_quantity, state, "
        "claimed_client_order_id, claimed_at, expected_client_order_id, "
        "client_order_id_scheme, client_order_id_scheme_version, identity_source_type, "
        "identity_source_id, created_at, expires_at) VALUES (?, ?, ?, ?, ?, "
        "'strategy_exit', ?, ?, ?, ?, ?, ?, ?, 'CLAIMED', ?, ?, ?, 'strategy_signal_v1', 1, "
        "'trigger_signal_envelope', ?, ?, '2026-08-09T20:00:00+00:00')",
        (
            strategy_exit_close_id,
            exit_trigger_key,
            episode_id,
            entry_reservation_id,
            protective_close_id,
            strategy_id,
            symbol,
            quantity_scale,
            price_scale,
            quantity,
            quantity,
            quantity,
            replacement_client_order_id,
            _epoch_microseconds(datetime.fromisoformat(_HANDOFF_EVIDENCE_ISO)),
            replacement_client_order_id,
            exit_trigger_key,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute("PRAGMA ignore_check_constraints = OFF")
    stop_limit_price_scaled = (
        None if target_limit_price is None else round(target_limit_price * (10**price_scale))
    )
    conn.execute(
        "INSERT INTO protective_stops (protective_stop_id, position_episode_id, "
        "parent_entry_reservation_id, close_reservation_id, protection_mode, state, "
        "stop_price, limit_price, price_scale, covered_quantity, quantity_scale, updated_at) "
        "VALUES (?, ?, ?, ?, 'oto_stop_attached', 'ACTIVE', 2000, ?, ?, ?, ?, ?)",
        (
            protective_stop_id,
            episode_id,
            entry_reservation_id,
            protective_close_id,
            stop_limit_price_scaled,
            price_scale,
            quantity,
            quantity_scale,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )

    return {
        "position_episode_id": episode_id,
        "entry_reservation_id": entry_reservation_id,
        "parent_entry_client_order_id": entry_client_order_id,
        "protective_close_reservation_id": protective_close_id,
        "protective_stop_id": protective_stop_id,
        "target_client_order_id": target_client_order_id,
        "target_broker_order_id": target_broker_order_id,
        "target_order_type": target_order_type,
        "target_time_in_force": target_time_in_force,
        "target_stop_price_scaled": 2000,
        "target_limit_price_scaled": stop_limit_price_scaled,
        "strategy_exit_close_reservation_id": strategy_exit_close_id,
        "replacement_client_order_id": replacement_client_order_id,
        "strategy_id": strategy_id,
        "symbol": symbol,
        "quantity_scale": quantity_scale,
        "price_scale": price_scale,
        "replacement_quantity_scaled": quantity,
    }


def _seed_decoy_entry_reservation(conn, evidence: dict[str, object], *, suffix: str) -> str:
    """A second, independently real `FILLED` `entry_reservations` row (its
    own trigger/order) for the 'independent parent' relationship attack --
    distinct from the one both close reservations in `evidence` should
    actually share."""
    strategy_id = evidence["strategy_id"]
    symbol = evidence["symbol"]
    quantity_scale = evidence["quantity_scale"]
    price_scale = evidence["price_scale"]
    quantity = evidence["replacement_quantity_scaled"]
    quantity_units = quantity / (10**quantity_scale)
    trigger_key = f"trg-decoy-entry-{suffix}"
    decoy_order_id = f"tb-entry-decoy-{suffix}"
    decoy_reservation_id = f"er-decoy-{suffix}"
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'strategy_signal', ?)",
        (f"trigid-{trigger_key}", trigger_key, _HANDOFF_EVIDENCE_ISO),
    )
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, "
        "quantity, order_type, time_in_force, status, limit_price, filled_quantity, "
        "filled_avg_price, created_at) VALUES (?, ?, ?, ?, 'buy', ?, 'limit', 'day', 'filled', "
        "25.0, ?, 25.0, ?)",
        (
            decoy_order_id,
            f"{strategy_id}|{symbol}|buy|{_HANDOFF_EVIDENCE_ISO}",
            strategy_id,
            symbol,
            quantity_units,
            quantity_units,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute("PRAGMA ignore_check_constraints = ON")
    conn.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, "
        "position_episode_id, strategy_id, symbol, quantity_scale, price_scale, money_scale, "
        "original_quantity, filled_quantity, remaining_quantity, released_quantity, "
        "max_limit_price, original_notional, original_risk_amount, state, "
        "claimed_client_order_id, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, 4, ?, ?, "
        "0, 0, 2500, 250000, 20000, 'FILLED', ?, ?, '2026-08-09T20:00:00+00:00')",
        (
            decoy_reservation_id,
            trigger_key,
            evidence["position_episode_id"],
            strategy_id,
            symbol,
            quantity_scale,
            price_scale,
            quantity,
            quantity,
            decoy_order_id,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute("PRAGMA ignore_check_constraints = OFF")
    return decoy_reservation_id


def _seed_second_strategy_exit_leg(
    conn, evidence: dict[str, object], *, suffix: str
) -> dict[str, object]:
    """A second, independently real `CLAIMED` `strategy_exit` close
    reservation and local-only replacement order superseding the SAME
    still-`SUBMITTED` protective close reservation as `evidence` -- a
    competing strategy exit over one old obligation, for the
    single-active-owner regression."""
    exit_trigger_key = f"trg-exit-{suffix}"
    strategy_exit_close_id = f"cr-exit-{suffix}"
    replacement_client_order_id = f"tb-replacement-{suffix}"
    quantity = evidence["replacement_quantity_scaled"]
    quantity_units = quantity / (10 ** evidence["quantity_scale"])
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'strategy_signal', ?)",
        (f"trigid-{exit_trigger_key}", exit_trigger_key, _HANDOFF_EVIDENCE_ISO),
    )
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, "
        "quantity, order_type, time_in_force, status, created_at) "
        "VALUES (?, ?, ?, ?, 'sell', ?, 'market', 'day', 'pending_submit', ?)",
        (
            replacement_client_order_id,
            f"{evidence['strategy_id']}|{evidence['symbol']}|sell|{_HANDOFF_EVIDENCE_ISO}",
            evidence["strategy_id"],
            evidence["symbol"],
            quantity_units,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute("PRAGMA ignore_check_constraints = ON")
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, parent_entry_reservation_id, supersedes_close_reservation_id, "
        "reservation_kind, strategy_id, symbol, quantity_scale, price_scale, "
        "requested_quantity, granted_quantity, remaining_quantity, state, "
        "claimed_client_order_id, claimed_at, expected_client_order_id, "
        "client_order_id_scheme, client_order_id_scheme_version, identity_source_type, "
        "identity_source_id, created_at, expires_at) VALUES (?, ?, ?, ?, ?, "
        "'strategy_exit', ?, ?, ?, ?, ?, ?, ?, 'CLAIMED', ?, ?, ?, 'strategy_signal_v1', 1, "
        "'trigger_signal_envelope', ?, ?, '2026-08-09T20:00:00+00:00')",
        (
            strategy_exit_close_id,
            exit_trigger_key,
            evidence["position_episode_id"],
            evidence["entry_reservation_id"],
            evidence["protective_close_reservation_id"],
            evidence["strategy_id"],
            evidence["symbol"],
            evidence["quantity_scale"],
            evidence["price_scale"],
            quantity,
            quantity,
            quantity,
            replacement_client_order_id,
            _epoch_microseconds(datetime.fromisoformat(_HANDOFF_EVIDENCE_ISO)),
            replacement_client_order_id,
            exit_trigger_key,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute("PRAGMA ignore_check_constraints = OFF")
    second_evidence = dict(evidence)
    second_evidence["strategy_exit_close_reservation_id"] = strategy_exit_close_id
    second_evidence["replacement_client_order_id"] = replacement_client_order_id
    return second_evidence


def _seed_second_protective_obligation_same_episode(
    conn, evidence: dict[str, object], *, suffix: str
) -> dict[str, object]:
    """A second, independently real `SUBMITTED` protective-stop close
    reservation/protective stop/target order and its own `CLAIMED`
    strategy-exit leg -- a *distinct* old protective obligation
    (`superseded_close_reservation_id` differs from `evidence`'s own) over
    the SAME `position_episode_id`, for finding 4's episode-level
    single-active-owner regression (the first unique index, keyed only on
    `superseded_close_reservation_id`, would not by itself catch this)."""
    strategy_id = evidence["strategy_id"]
    symbol = evidence["symbol"]
    quantity = evidence["replacement_quantity_scaled"]
    quantity_scale = evidence["quantity_scale"]
    price_scale = evidence["price_scale"]
    quantity_units = quantity / (10**quantity_scale)
    stop_trigger_key = f"trg-stop-{suffix}"
    exit_trigger_key = f"trg-exit-{suffix}"
    protective_close_id = f"cr-stop-{suffix}"
    protective_stop_id = f"ps-{suffix}"
    target_client_order_id = f"tb-target-{suffix}"
    target_broker_order_id = f"broker-target-{suffix}"
    strategy_exit_close_id = f"cr-exit-{suffix}"
    replacement_client_order_id = f"tb-replacement-{suffix}"

    for trigger_key in (stop_trigger_key, exit_trigger_key):
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES (?, ?, 'strategy_signal', ?)",
            (f"trigid-{trigger_key}", trigger_key, _HANDOFF_EVIDENCE_ISO),
        )
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, "
        "quantity, order_type, time_in_force, status, stop_price, broker_order_id, created_at) "
        "VALUES (?, ?, ?, ?, 'sell', ?, 'stop', 'day', 'submitted', 20.0, ?, ?)",
        (
            target_client_order_id,
            f"{strategy_id}|{symbol}|sell|{_HANDOFF_EVIDENCE_ISO}",
            strategy_id,
            symbol,
            quantity_units,
            target_broker_order_id,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, "
        "quantity, order_type, time_in_force, status, created_at) "
        "VALUES (?, ?, ?, ?, 'sell', ?, 'market', 'day', 'pending_submit', ?)",
        (
            replacement_client_order_id,
            f"{strategy_id}|{symbol}|sell|{_HANDOFF_EVIDENCE_ISO}",
            strategy_id,
            symbol,
            quantity_units,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute("PRAGMA ignore_check_constraints = ON")
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, parent_entry_reservation_id, reservation_kind, strategy_id, "
        "symbol, quantity_scale, price_scale, requested_quantity, granted_quantity, "
        "remaining_quantity, state, claimed_client_order_id, claimed_at, "
        "expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, "
        "identity_source_type, identity_source_id, created_at, expires_at) "
        "VALUES (?, ?, ?, ?, 'protective_stop', ?, ?, ?, ?, ?, ?, ?, 'SUBMITTED', ?, ?, ?, "
        "'strategy_signal_v1', 1, 'trigger_signal_envelope', ?, ?, '2026-08-09T20:00:00+00:00')",
        (
            protective_close_id,
            stop_trigger_key,
            evidence["position_episode_id"],
            evidence["entry_reservation_id"],
            strategy_id,
            symbol,
            quantity_scale,
            price_scale,
            quantity,
            quantity,
            quantity,
            target_client_order_id,
            _epoch_microseconds(datetime.fromisoformat(_HANDOFF_EVIDENCE_ISO)),
            target_client_order_id,
            stop_trigger_key,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, parent_entry_reservation_id, supersedes_close_reservation_id, "
        "reservation_kind, strategy_id, symbol, quantity_scale, price_scale, "
        "requested_quantity, granted_quantity, remaining_quantity, state, "
        "claimed_client_order_id, claimed_at, expected_client_order_id, "
        "client_order_id_scheme, client_order_id_scheme_version, identity_source_type, "
        "identity_source_id, created_at, expires_at) VALUES (?, ?, ?, ?, ?, "
        "'strategy_exit', ?, ?, ?, ?, ?, ?, ?, 'CLAIMED', ?, ?, ?, 'strategy_signal_v1', 1, "
        "'trigger_signal_envelope', ?, ?, '2026-08-09T20:00:00+00:00')",
        (
            strategy_exit_close_id,
            exit_trigger_key,
            evidence["position_episode_id"],
            evidence["entry_reservation_id"],
            protective_close_id,
            strategy_id,
            symbol,
            quantity_scale,
            price_scale,
            quantity,
            quantity,
            quantity,
            replacement_client_order_id,
            _epoch_microseconds(datetime.fromisoformat(_HANDOFF_EVIDENCE_ISO)),
            replacement_client_order_id,
            exit_trigger_key,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    conn.execute("PRAGMA ignore_check_constraints = OFF")
    conn.execute(
        "INSERT INTO protective_stops (protective_stop_id, position_episode_id, "
        "parent_entry_reservation_id, close_reservation_id, protection_mode, state, "
        "stop_price, limit_price, price_scale, covered_quantity, quantity_scale, updated_at) "
        "VALUES (?, ?, ?, ?, 'oto_stop_attached', 'ACTIVE', 2000, NULL, ?, ?, ?, ?)",
        (
            protective_stop_id,
            evidence["position_episode_id"],
            evidence["entry_reservation_id"],
            protective_close_id,
            price_scale,
            quantity,
            quantity_scale,
            _HANDOFF_EVIDENCE_ISO,
        ),
    )
    return {
        "position_episode_id": evidence["position_episode_id"],
        "entry_reservation_id": evidence["entry_reservation_id"],
        "parent_entry_client_order_id": evidence["parent_entry_client_order_id"],
        "protective_close_reservation_id": protective_close_id,
        "protective_stop_id": protective_stop_id,
        "target_client_order_id": target_client_order_id,
        "target_broker_order_id": target_broker_order_id,
        "target_order_type": "stop",
        "target_time_in_force": "day",
        "target_stop_price_scaled": 2000,
        "target_limit_price_scaled": None,
        "strategy_exit_close_reservation_id": strategy_exit_close_id,
        "replacement_client_order_id": replacement_client_order_id,
        "strategy_id": strategy_id,
        "symbol": symbol,
        "quantity_scale": quantity_scale,
        "price_scale": price_scale,
        "replacement_quantity_scaled": quantity,
    }


def _insert_matching_handoff(
    conn, evidence: dict[str, object], *, prepared_at: str = _HANDOFF_EVIDENCE_ISO
) -> str:
    handoff_id = build_protective_exit_handoff_id(evidence["strategy_exit_close_reservation_id"])
    canonical_json, content_hash = build_protective_exit_handoff_canonical_content(
        handoff_id=handoff_id,
        strategy_exit_close_reservation_id=evidence["strategy_exit_close_reservation_id"],
        superseded_close_reservation_id=evidence["protective_close_reservation_id"],
        protective_stop_id=evidence["protective_stop_id"],
        position_episode_id=evidence["position_episode_id"],
        parent_entry_client_order_id=evidence["parent_entry_client_order_id"],
        strategy_id=evidence["strategy_id"],
        symbol=evidence["symbol"],
        quantity_scale=evidence["quantity_scale"],
        price_scale=evidence["price_scale"],
        replacement_quantity_scaled=evidence["replacement_quantity_scaled"],
        target_client_order_id=evidence["target_client_order_id"],
        target_broker_order_id=evidence["target_broker_order_id"],
        target_order_type=evidence["target_order_type"],
        target_time_in_force=evidence["target_time_in_force"],
        target_stop_price_scaled=evidence["target_stop_price_scaled"],
        target_limit_price_scaled=evidence["target_limit_price_scaled"],
        replacement_client_order_id=evidence["replacement_client_order_id"],
        prepared_at=prepared_at,
    )
    conn.execute(
        "INSERT INTO protective_exit_handoffs (handoff_id, strategy_exit_close_reservation_id, "
        "superseded_close_reservation_id, protective_stop_id, position_episode_id, "
        "parent_entry_client_order_id, strategy_id, symbol, quantity_scale, price_scale, "
        "replacement_quantity_scaled, target_client_order_id, target_broker_order_id, "
        "target_order_type, target_time_in_force, target_stop_price_scaled, "
        "target_limit_price_scaled, replacement_client_order_id, state, prepared_at, "
        "canonical_json, content_hash) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PREPARED', ?, ?, ?)",
        (
            handoff_id,
            evidence["strategy_exit_close_reservation_id"],
            evidence["protective_close_reservation_id"],
            evidence["protective_stop_id"],
            evidence["position_episode_id"],
            evidence["parent_entry_client_order_id"],
            evidence["strategy_id"],
            evidence["symbol"],
            evidence["quantity_scale"],
            evidence["price_scale"],
            evidence["replacement_quantity_scaled"],
            evidence["target_client_order_id"],
            evidence["target_broker_order_id"],
            evidence["target_order_type"],
            evidence["target_time_in_force"],
            evidence["target_stop_price_scaled"],
            evidence["target_limit_price_scaled"],
            evidence["replacement_client_order_id"],
            prepared_at,
            canonical_json,
            content_hash,
        ),
    )
    return handoff_id


class TestPhase8ExecutionSchemaV4Migration:
    def test_applies_exact_successor_and_noop_verifies_authority(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            assert migrate_phase8_execution_schema_v4(conn) == "APPLIED"
            assert migrate_phase8_execution_schema_v4(conn) == "NOOP_ALREADY_APPLIED"
            row = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V4,),
            ).fetchone()
            assert row["migration_checksum"] == MIGRATION_CHECKSUM_V4
            assert row["schema_fingerprint"] == OWNED_SCHEMA_FINGERPRINT_V4
            verify_v4_schema_authority(conn)
        finally:
            conn.close()

    def test_rejects_missing_v3(self, tmp_path):
        conn = _v2_prerequisite_connection(tmp_path)
        migrate_phase8_execution_schema_v2(conn)
        try:
            with pytest.raises(Phase8ExecutionSchemaV4PrerequisiteError):
                migrate_phase8_execution_schema_v4(conn)
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "fail_at",
        [
            "after_close_state_trigger",
            "after_table",
            "after_triggers",
            "after_indexes",
            "after_ledger",
        ],
    )
    def test_injected_failure_rolls_back_atomically(self, tmp_path, fail_at):
        conn = _v4_prerequisite_connection(tmp_path, f"rollback-{fail_at}.sqlite3")
        try:
            with pytest.raises(InjectedPhase8ExecutionMigrationFailure):
                migrate_phase8_execution_schema_v4(conn, fail_at=fail_at)
            assert "protective_exit_handoffs" not in _table_names(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V4,),
                ).fetchone()
                is None
            )
            assert migrate_phase8_execution_schema_v4(conn) == "APPLIED"
        finally:
            conn.close()

    def test_creates_expected_table_and_triggers(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            assert "protective_exit_handoffs" in _table_names(conn)
            triggers = _trigger_names(conn)
            assert "trg_protective_exit_handoffs_immutable_delete" in triggers
            assert "trg_protective_exit_handoffs_prepared_shape" in triggers
            assert "trg_protective_exit_handoffs_outcome_transition" in triggers
            assert "trg_protective_exit_handoffs_ambiguous_reconciliation_transition" in triggers
            indexes = {
                r["name"]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='index'"
                ).fetchall()
            }
            assert "ux_protective_exit_handoffs_single_active_owner" in indexes
        finally:
            conn.close()

    def test_v3_ledger_and_every_sealed_predecessor_are_untouched(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            before = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V3,),
            ).fetchone()
            migrate_phase8_execution_schema_v4(conn)
            after = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V3,),
            ).fetchone()
            assert (
                after["migration_checksum"] == before["migration_checksum"] == MIGRATION_CHECKSUM_V3
            )
            assert after["schema_fingerprint"] == before["schema_fingerprint"]
        finally:
            conn.close()

    def test_noop_detects_owned_trigger_drift(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("DROP TRIGGER trg_protective_exit_handoffs_immutable_delete")
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v4(conn)
        finally:
            conn.close()

    def test_authority_rejects_v3_ledger_checksum_tamper(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum=? WHERE migration_version=?",
                ("f" * 64, MIGRATION_VERSION_V3),
            )
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                verify_v4_schema_authority(conn)
        finally:
            conn.close()


class TestProtectiveExitHandoffsInsertAndImmutability:
    def test_matching_row_is_accepted_and_reads_back(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            handoff_id = _insert_matching_handoff(conn, evidence)
            conn.commit()
            row = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
            assert row["resolved_at"] is None
            assert row["reconciliation_json"] is None
            assert len(row["content_hash"]) == 64
            assert json.loads(row["canonical_json"])["handoff_id"] == handoff_id
        finally:
            conn.close()

    def test_delete_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            handoff_id = _insert_matching_handoff(conn, evidence)
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="never deleted"):
                conn.execute(
                    "DELETE FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
                )
            conn.rollback()
        finally:
            conn.close()

    def test_update_of_an_immutable_column_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            handoff_id = _insert_matching_handoff(conn, evidence)
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET replacement_quantity_scaled=200 "
                    "WHERE handoff_id=?",
                    (handoff_id,),
                )
            conn.rollback()
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "field,bad_value",
        [
            ("handoff_id", "peh-arbitrary"),
            ("canonical_json", "{}"),
            ("content_hash", "b" * 64),
            ("prepared_at", "not-a-time"),
        ],
    )
    def test_identity_content_hash_and_time_are_database_bound(self, tmp_path, field, bad_value):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="bound")
            handoff_id = build_protective_exit_handoff_id(
                evidence["strategy_exit_close_reservation_id"]
            )
            canonical_json, content_hash = build_protective_exit_handoff_canonical_content(
                handoff_id=handoff_id,
                strategy_exit_close_reservation_id=evidence["strategy_exit_close_reservation_id"],
                superseded_close_reservation_id=evidence["protective_close_reservation_id"],
                protective_stop_id=evidence["protective_stop_id"],
                position_episode_id=evidence["position_episode_id"],
                parent_entry_client_order_id=evidence["parent_entry_client_order_id"],
                strategy_id=evidence["strategy_id"],
                symbol=evidence["symbol"],
                quantity_scale=evidence["quantity_scale"],
                price_scale=evidence["price_scale"],
                replacement_quantity_scaled=evidence["replacement_quantity_scaled"],
                target_client_order_id=evidence["target_client_order_id"],
                target_broker_order_id=evidence["target_broker_order_id"],
                target_order_type=evidence["target_order_type"],
                target_time_in_force=evidence["target_time_in_force"],
                target_stop_price_scaled=evidence["target_stop_price_scaled"],
                target_limit_price_scaled=evidence["target_limit_price_scaled"],
                replacement_client_order_id=evidence["replacement_client_order_id"],
                prepared_at=_HANDOFF_EVIDENCE_ISO,
            )
            row = {
                "handoff_id": handoff_id,
                "canonical_json": canonical_json,
                "content_hash": content_hash,
                "prepared_at": _HANDOFF_EVIDENCE_ISO,
            }
            row[field] = bad_value
            with pytest.raises((sqlite3.IntegrityError, sqlite3.OperationalError)):
                conn.execute(
                    "INSERT INTO protective_exit_handoffs (handoff_id, "
                    "strategy_exit_close_reservation_id, superseded_close_reservation_id, "
                    "protective_stop_id, position_episode_id, parent_entry_client_order_id, "
                    "strategy_id, symbol, quantity_scale, price_scale, "
                    "replacement_quantity_scaled, target_client_order_id, "
                    "target_broker_order_id, target_order_type, target_time_in_force, "
                    "target_stop_price_scaled, target_limit_price_scaled, "
                    "replacement_client_order_id, state, prepared_at, "
                    "canonical_json, content_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    "?, ?, ?, ?, ?, ?, 'PREPARED', ?, ?, ?)",
                    (
                        row["handoff_id"],
                        evidence["strategy_exit_close_reservation_id"],
                        evidence["protective_close_reservation_id"],
                        evidence["protective_stop_id"],
                        evidence["position_episode_id"],
                        evidence["parent_entry_client_order_id"],
                        evidence["strategy_id"],
                        evidence["symbol"],
                        evidence["quantity_scale"],
                        evidence["price_scale"],
                        evidence["replacement_quantity_scaled"],
                        evidence["target_client_order_id"],
                        evidence["target_broker_order_id"],
                        evidence["target_order_type"],
                        evidence["target_time_in_force"],
                        evidence["target_stop_price_scaled"],
                        evidence["target_limit_price_scaled"],
                        evidence["replacement_client_order_id"],
                        row["prepared_at"],
                        row["canonical_json"],
                        row["content_hash"],
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "field",
        [
            "protective_close_reservation_id",
            "protective_stop_id",
            "position_episode_id",
            "parent_entry_client_order_id",
            "target_client_order_id",
            "target_broker_order_id",
            "replacement_client_order_id",
        ],
    )
    def test_mismatched_relationship_field_is_rejected(self, tmp_path, field):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            tampered = dict(evidence)
            tampered[field] = str(tampered[field]) + "-tampered"
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, tampered)
            conn.rollback()
        finally:
            conn.close()

    @pytest.mark.parametrize("field", ["strategy_id", "symbol"])
    def test_mismatched_identity_field_is_rejected(self, tmp_path, field):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            tampered = dict(evidence)
            tampered[field] = tampered[field] + "X"
            # `symbol="SPYX"` is also unresolvable in config/settings.yaml,
            # so the Python builder's own Task 5C1 v4 remediation
            # config-authority guard would now reject it before ever
            # reaching the database -- `_insert_handoff_row_bypassing_
            # builder` bypasses that guard, isolating the raw-SQL
            # relationship-shape trigger's own independent rejection this
            # test exists to prove.
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_handoff_row_bypassing_builder(conn, tampered)
            conn.rollback()
        finally:
            conn.close()

    def test_mismatched_quantity_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            tampered = dict(evidence)
            tampered["replacement_quantity_scaled"] = evidence["replacement_quantity_scaled"] + 1
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, tampered)
            conn.rollback()
        finally:
            conn.close()

    def test_non_active_protective_stop_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            conn.execute(
                "UPDATE protective_stops SET state='TRIGGERED_UNFILLED' WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_non_submitted_target_order_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_replacement_order_with_broker_identity_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            conn.execute(
                "UPDATE orders SET broker_order_id='broker-leaked' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_target_and_replacement_client_order_id_must_differ(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            tampered = dict(evidence)
            tampered["replacement_client_order_id"] = evidence["target_client_order_id"]
            with pytest.raises(ValueError, match="must not equal"):
                _insert_matching_handoff(conn, tampered)
            conn.rollback()
        finally:
            conn.close()

    def test_database_rejects_equal_target_and_replacement_ids_bypassing_the_builder(
        self, tmp_path
    ):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            handoff_id = build_protective_exit_handoff_id(
                evidence["strategy_exit_close_reservation_id"]
            )
            payload = {
                "handoff_id": handoff_id,
                "parent_entry_client_order_id": evidence["parent_entry_client_order_id"],
                "position_episode_id": evidence["position_episode_id"],
                "prepared_at": _HANDOFF_EVIDENCE_ISO,
                "price_scale": evidence["price_scale"],
                "protective_stop_id": evidence["protective_stop_id"],
                "quantity_scale": evidence["quantity_scale"],
                "replacement_client_order_id": evidence["target_client_order_id"],
                "replacement_quantity_scaled": evidence["replacement_quantity_scaled"],
                "strategy_exit_close_reservation_id": evidence[
                    "strategy_exit_close_reservation_id"
                ],
                "strategy_id": evidence["strategy_id"],
                "superseded_close_reservation_id": evidence["protective_close_reservation_id"],
                "symbol": evidence["symbol"],
                "target_broker_order_id": evidence["target_broker_order_id"],
                "target_client_order_id": evidence["target_client_order_id"],
                "target_limit_price_scaled": evidence["target_limit_price_scaled"],
                "target_order_type": evidence["target_order_type"],
                "target_stop_price_scaled": evidence["target_stop_price_scaled"],
                "target_time_in_force": evidence["target_time_in_force"],
            }
            canonical_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
            content_hash = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO protective_exit_handoffs (handoff_id, "
                    "strategy_exit_close_reservation_id, superseded_close_reservation_id, "
                    "protective_stop_id, position_episode_id, parent_entry_client_order_id, "
                    "strategy_id, symbol, quantity_scale, price_scale, "
                    "replacement_quantity_scaled, target_client_order_id, "
                    "target_broker_order_id, target_order_type, target_time_in_force, "
                    "target_stop_price_scaled, target_limit_price_scaled, "
                    "replacement_client_order_id, state, prepared_at, "
                    "canonical_json, content_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    "?, ?, ?, ?, ?, ?, 'PREPARED', ?, ?, ?)",
                    (
                        handoff_id,
                        evidence["strategy_exit_close_reservation_id"],
                        evidence["protective_close_reservation_id"],
                        evidence["protective_stop_id"],
                        evidence["position_episode_id"],
                        evidence["parent_entry_client_order_id"],
                        evidence["strategy_id"],
                        evidence["symbol"],
                        evidence["quantity_scale"],
                        evidence["price_scale"],
                        evidence["replacement_quantity_scaled"],
                        evidence["target_client_order_id"],
                        evidence["target_broker_order_id"],
                        evidence["target_order_type"],
                        evidence["target_time_in_force"],
                        evidence["target_stop_price_scaled"],
                        evidence["target_limit_price_scaled"],
                        evidence["target_client_order_id"],
                        _HANDOFF_EVIDENCE_ISO,
                        canonical_json,
                        content_hash,
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "target_order_type,target_limit_price_scaled",
        [("stop", 1900), ("stop_limit", None)],
    )
    def test_database_rejects_target_null_shape_mismatch_bypassing_builder(
        self, tmp_path, target_order_type, target_limit_price_scaled
    ):
        """Task 5C1 v4 remediation Important 1: the table's own CHECK on
        `target_order_type`/`target_limit_price_scaled`'s canonical NULL
        shape is fail-closed independently of the Python builder -- a
        `stop` snapshot must never carry a limit price, and a `stop_limit`
        snapshot must never omit one."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            handoff_id = build_protective_exit_handoff_id(
                evidence["strategy_exit_close_reservation_id"]
            )
            payload = {
                "handoff_id": handoff_id,
                "parent_entry_client_order_id": evidence["parent_entry_client_order_id"],
                "position_episode_id": evidence["position_episode_id"],
                "prepared_at": _HANDOFF_EVIDENCE_ISO,
                "price_scale": evidence["price_scale"],
                "protective_stop_id": evidence["protective_stop_id"],
                "quantity_scale": evidence["quantity_scale"],
                "replacement_client_order_id": evidence["replacement_client_order_id"],
                "replacement_quantity_scaled": evidence["replacement_quantity_scaled"],
                "strategy_exit_close_reservation_id": evidence[
                    "strategy_exit_close_reservation_id"
                ],
                "strategy_id": evidence["strategy_id"],
                "superseded_close_reservation_id": evidence["protective_close_reservation_id"],
                "symbol": evidence["symbol"],
                "target_broker_order_id": evidence["target_broker_order_id"],
                "target_client_order_id": evidence["target_client_order_id"],
                "target_limit_price_scaled": target_limit_price_scaled,
                "target_order_type": target_order_type,
                "target_stop_price_scaled": evidence["target_stop_price_scaled"],
                "target_time_in_force": evidence["target_time_in_force"],
            }
            canonical_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
            content_hash = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO protective_exit_handoffs (handoff_id, "
                    "strategy_exit_close_reservation_id, superseded_close_reservation_id, "
                    "protective_stop_id, position_episode_id, parent_entry_client_order_id, "
                    "strategy_id, symbol, quantity_scale, price_scale, "
                    "replacement_quantity_scaled, target_client_order_id, "
                    "target_broker_order_id, target_order_type, target_time_in_force, "
                    "target_stop_price_scaled, target_limit_price_scaled, "
                    "replacement_client_order_id, state, prepared_at, "
                    "canonical_json, content_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    "?, ?, ?, ?, ?, ?, 'PREPARED', ?, ?, ?)",
                    (
                        handoff_id,
                        evidence["strategy_exit_close_reservation_id"],
                        evidence["protective_close_reservation_id"],
                        evidence["protective_stop_id"],
                        evidence["position_episode_id"],
                        evidence["parent_entry_client_order_id"],
                        evidence["strategy_id"],
                        evidence["symbol"],
                        evidence["quantity_scale"],
                        evidence["price_scale"],
                        evidence["replacement_quantity_scaled"],
                        evidence["target_client_order_id"],
                        evidence["target_broker_order_id"],
                        target_order_type,
                        evidence["target_time_in_force"],
                        evidence["target_stop_price_scaled"],
                        target_limit_price_scaled,
                        evidence["replacement_client_order_id"],
                        _HANDOFF_EVIDENCE_ISO,
                        canonical_json,
                        content_hash,
                    ),
                )
            conn.rollback()
        finally:
            conn.close()


class TestProtectiveExitHandoffsOutcomeTransition:
    def _prepare(self, conn, suffix="1"):
        evidence = _seed_protective_exit_handoff_evidence(conn, suffix=suffix)
        handoff_id = _insert_matching_handoff(conn, evidence)
        conn.commit()
        return evidence, handoff_id

    @staticmethod
    def _mark_confirmed_evidence(conn, evidence):
        """The real authoritative evidence a CONFIRMED outcome requires: the
        target stop order actually canceled, the replacement actually
        broker-submitted (with broker identity, unchanged economics), the
        protective stop actually superseded at zero covered quantity, and
        the new strategy-exit close reservation actually advanced to
        SUBMITTED through the real, still-active Task 5B v3 successor
        trigger -- never a self-consistent-but-false JSON claim."""
        conn.execute(
            "UPDATE orders SET status='canceled' WHERE client_order_id=?",
            (evidence["target_client_order_id"],),
        )
        conn.execute(
            "UPDATE orders SET status='submitted', broker_order_id=? WHERE client_order_id=?",
            (
                f"broker-{evidence['replacement_client_order_id']}",
                evidence["replacement_client_order_id"],
            ),
        )
        conn.execute(
            "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0 "
            "WHERE protective_stop_id=?",
            (evidence["protective_stop_id"],),
        )
        conn.execute(
            "UPDATE close_reservations SET state='SUBMITTED' WHERE close_reservation_id=?",
            (evidence["strategy_exit_close_reservation_id"],),
        )

    @staticmethod
    def _mark_filled_instead_evidence(conn, evidence):
        """The real authoritative evidence a FILLED_INSTEAD outcome
        requires: the target order actually filled (with a real `fills`
        row), and the complete `ExecutionLifecycleStore`-produced protective
        close/stop/episode accounting an actual protective-stop fill leaves
        behind -- the old protective close reservation FILLED at zero
        remaining, the protective stop SUPERSEDED at zero covered quantity,
        and the position episode CLOSED."""
        conn.execute(
            "UPDATE orders SET status='filled', filled_quantity=quantity, "
            "filled_avg_price=20.0 WHERE client_order_id=?",
            (evidence["target_client_order_id"],),
        )
        conn.execute(
            "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
            "filled_at) VALUES (?, ?, ?, 'sell', ?, 20.0, ?)",
            (
                f"fill-{evidence['target_client_order_id']}",
                evidence["target_client_order_id"],
                evidence["symbol"],
                evidence["replacement_quantity_scaled"] / (10 ** evidence["quantity_scale"]),
                _HANDOFF_EVIDENCE_ISO,
            ),
        )
        conn.execute(
            "UPDATE close_reservations SET state='FILLED', "
            "filled_quantity=?, remaining_quantity=0 WHERE close_reservation_id=?",
            (
                evidence["replacement_quantity_scaled"],
                evidence["protective_close_reservation_id"],
            ),
        )
        conn.execute(
            "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0 "
            "WHERE protective_stop_id=?",
            (evidence["protective_stop_id"],),
        )
        conn.execute(
            "UPDATE position_episodes SET state='CLOSED', closed_at=? "
            "WHERE position_episode_id=?",
            (_HANDOFF_EVIDENCE_ISO, evidence["position_episode_id"]),
        )

    @staticmethod
    def _mark_ambiguous_evidence(conn, evidence, *, target_status="submitted"):
        """The real authoritative evidence a genuine `SimulatedExecutionHandler.
        replace_protection` `AMBIGUOUS` outcome requires: the intended
        replacement client-order id already names an observed, broker-
        `submitted` order (the production handler's own `existing_
        replacement_order is not None` branch) whose economics may
        legitimately conflict with what PREPARE intended -- never the
        untouched, local-only `pending_submit` replacement order PREPARE
        itself observed. `target_status` covers both real reachable cases:
        still `submitted`, or already `filled`."""
        conn.execute(
            "UPDATE orders SET status=? WHERE client_order_id=?",
            (target_status, evidence["target_client_order_id"]),
        )
        conn.execute(
            "UPDATE orders SET status='submitted', broker_order_id=? " "WHERE client_order_id=?",
            (
                f"broker-{evidence['replacement_client_order_id']}",
                evidence["replacement_client_order_id"],
            ),
        )

    @pytest.mark.parametrize("state", ["CONFIRMED", "ABORTED", "FILLED_INSTEAD", "AMBIGUOUS"])
    def test_legal_transition_out_of_prepared_is_accepted(self, tmp_path, state):
        conn = _v4_prerequisite_connection(tmp_path, f"outcome-{state}.sqlite3")
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            if state == "CONFIRMED":
                self._mark_confirmed_evidence(conn, evidence)
                reconciliation_json = build_protective_exit_reconciliation_content(
                    reason="handler observed outcome",
                    target_client_order_id=evidence["target_client_order_id"],
                    target_status="canceled",
                    replacement_client_order_id=evidence["replacement_client_order_id"],
                    replacement_status="submitted",
                )
            elif state == "FILLED_INSTEAD":
                self._mark_filled_instead_evidence(conn, evidence)
                reconciliation_json = build_protective_exit_reconciliation_content(
                    reason="handler observed outcome",
                    target_client_order_id=evidence["target_client_order_id"],
                    target_status="filled",
                )
            elif state == "AMBIGUOUS":
                # The real handler's `replacement_identity_conflict`
                # projection: the intended replacement client id already
                # names an observed, broker-`submitted` order.
                self._mark_ambiguous_evidence(conn, evidence, target_status="submitted")
                reconciliation_json = build_protective_exit_reconciliation_content(
                    reason="replacement_identity_conflict",
                    target_client_order_id=evidence["target_client_order_id"],
                    target_status="submitted",
                    replacement_client_order_id=evidence["replacement_client_order_id"],
                    replacement_status="submitted",
                )
            else:
                # ABORTED: the target order is left exactly as PREPARE
                # observed it (still live/`submitted`) -- no replace ever
                # happened.
                reconciliation_json = build_protective_exit_reconciliation_content(
                    reason="handler observed outcome",
                    target_client_order_id=evidence["target_client_order_id"],
                    target_status="submitted",
                )
            resolved_at = "2026-08-09T00:05:00+00:00"
            conn.execute(
                "UPDATE protective_exit_handoffs SET state=?, resolved_at=?, "
                "reconciliation_json=? WHERE handoff_id=?",
                (state, resolved_at, reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == state
            assert row["resolved_at"] == resolved_at
            expected_reason = (
                "replacement_identity_conflict"
                if state == "AMBIGUOUS"
                else "handler observed outcome"
            )
            assert json.loads(row["reconciliation_json"])["reason"] == expected_reason
        finally:
            conn.close()

    def test_reconciliation_with_only_target_evidence_is_accepted(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence(conn, evidence)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="target already filled",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            conn.commit()
        finally:
            conn.close()

    def test_reprocessing_a_resolved_row_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            self._mark_confirmed_evidence(conn, evidence)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:06:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_transition_to_prepared_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='PREPARED' WHERE handoff_id=?",
                    (handoff_id,),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_missing_reconciliation_evidence_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00' WHERE handoff_id=?",
                    (handoff_id,),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_resolved_at_before_prepared_at_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                    "resolved_at='2020-01-01T00:00:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_reconciliation_target_identity_must_match_row(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="wrong target",
                target_client_order_id="some-other-order",
                target_status="canceled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_illegal_state_value_is_rejected_before_transition_trigger(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='BOGUS', "
                    "resolved_at='2026-08-09T00:05:00+00:00' WHERE handoff_id=?",
                    (handoff_id,),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_aborted_rejects_partial_fill_target(self, tmp_path):
        """Task 5C1 v4 remediation Important 1: the reproduced one-unit
        partial-fill attack -- claiming ABORTED (the real handler's
        `REJECTED_NO_CHANGE`) while the target order actually shows a
        positive filled quantity -- must reject, leaving the handoff
        PREPARED and the new strategy-exit reservation CLAIMED."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET status='partially_filled', filled_quantity=1 "
                "WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="partially_filled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
            reservation_row = conn.execute(
                "SELECT state FROM close_reservations WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            ).fetchone()
            assert reservation_row["state"] == "CLAIMED"
        finally:
            conn.close()

    def test_aborted_rejects_pending_cancel_target(self, tmp_path):
        """Important 1: `pending_cancel` (an in-flight mutation) is also
        never accepted -- ABORTED requires the target to remain exactly
        the original zero-fill broker-submitted protective order."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET status='pending_cancel' WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="pending_cancel",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_aborted_rejects_mutated_stop_price_snapshot(self, tmp_path):
        """Task 5C1 v4 remediation Important 1: the target order and its
        protective stop are mutated together, in lockstep, to stop price
        999.99 (scaled 99999) after PREPARED -- must still reject against
        the handoff's own immutable snapshot, with zero handoff/release
        mutation."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET stop_price=999.99 WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            conn.execute(
                "UPDATE protective_stops SET stop_price=99999 WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
            reservation_row = conn.execute(
                "SELECT state FROM close_reservations WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            ).fetchone()
            assert reservation_row["state"] == "CLAIMED"
        finally:
            conn.close()


class TestProtectiveExitHandoffsTypedOutcomeAuthority:
    """Task 5C1 v4 remediation finding 2: raw SQL must reject blank,
    non-text, noncanonical, or unknown reconciliation fields, bind a
    replacement identity to the handoff's own, and bind CONFIRMED to its
    exact authoritative target order, replacement order, and protective
    stop -- never a merely self-consistent JSON claim."""

    def _prepare(self, conn, suffix="1"):
        evidence = _seed_protective_exit_handoff_evidence(conn, suffix=suffix)
        handoff_id = _insert_matching_handoff(conn, evidence)
        conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        return evidence, handoff_id

    def _attempt_confirmed(self, conn, handoff_id, reconciliation_json):
        conn.execute(
            "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
            "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
            "WHERE handoff_id=?",
            (reconciliation_json, handoff_id),
        )

    def test_confirmed_rejects_wrong_replacement_identity(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="wrong replacement identity",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id="some-other-order-not-the-handoffs-own",
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                self._attempt_confirmed(conn, handoff_id, reconciliation_json)
            conn.rollback()
        finally:
            conn.close()

    def test_confirmed_rejects_noncanonical_target_status(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            bad_json = json.dumps(
                {
                    "reason": "confirmed",
                    "replacement_client_order_id": evidence["replacement_client_order_id"],
                    "replacement_status": "submitted",
                    "target_client_order_id": evidence["target_client_order_id"],
                    "target_status": "banana",
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                self._attempt_confirmed(conn, handoff_id, bad_json)
            conn.rollback()
        finally:
            conn.close()

    def test_confirmed_rejects_live_target_order(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            # Replacement submitted and stop superseded, but the target
            # order's real `orders.status` is still `submitted` -- live.
            conn.execute(
                "UPDATE orders SET status='submitted' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            conn.execute(
                "UPDATE protective_stops SET state='SUPERSEDED' WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="claims canceled but is not",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                self._attempt_confirmed(conn, handoff_id, reconciliation_json)
            conn.rollback()
        finally:
            conn.close()

    def test_confirmed_rejects_pending_replacement_order(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            conn.execute(
                "UPDATE protective_stops SET state='SUPERSEDED' WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            )
            # Replacement order's real status is left `pending_submit`.
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="claims submitted but is not",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                self._attempt_confirmed(conn, handoff_id, reconciliation_json)
            conn.rollback()
        finally:
            conn.close()

    def test_confirmed_rejects_active_protective_stop(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            conn.execute(
                "UPDATE orders SET status='submitted' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            # protective_stops.state is left ACTIVE.
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="claims superseded but stop is still active",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                self._attempt_confirmed(conn, handoff_id, reconciliation_json)
            conn.rollback()
        finally:
            conn.close()

    def test_confirmed_rejects_all_five_contradictions_simultaneously(self, tmp_path):
        """The exact prior contradictory CONFIRMED payload: wrong ID,
        banana, live target, pending replacement, active stop -- none of
        the real Phase 7 evidence was ever mutated toward CONFIRMED."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            bad_json = json.dumps(
                {
                    "reason": "contradictory",
                    "replacement_client_order_id": "wrong ID",
                    "replacement_status": "submitted",
                    "target_client_order_id": evidence["target_client_order_id"],
                    "target_status": "banana",
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                self._attempt_confirmed(conn, handoff_id, bad_json)
            conn.rollback()
        finally:
            conn.close()

    def test_integer_valued_target_status_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            bad_json = json.dumps(
                {
                    "reason": "confirmed",
                    "replacement_client_order_id": evidence["replacement_client_order_id"],
                    "replacement_status": "submitted",
                    "target_client_order_id": evidence["target_client_order_id"],
                    "target_status": 1,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                self._attempt_confirmed(conn, handoff_id, bad_json)
            conn.rollback()
        finally:
            conn.close()

    def test_integer_valued_reason_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            bad_json = json.dumps(
                {
                    "reason": 42,
                    "replacement_client_order_id": evidence["replacement_client_order_id"],
                    "replacement_status": "submitted",
                    "target_client_order_id": evidence["target_client_order_id"],
                    "target_status": "canceled",
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                self._attempt_confirmed(conn, handoff_id, bad_json)
            conn.rollback()
        finally:
            conn.close()

    def test_confirmed_rejects_reused_target_broker_id_and_limit_gtc_mutation(self, tmp_path):
        """Task 5C1 v4 remediation Important 1: the exact reproduced
        accepted mutation this hardens against -- the replacement is
        actually submitted as a LIMIT GTC order at limit_price 999,
        reusing the target's own broker identity -- none of which the
        prior, narrower CONFIRMED check re-verified. Must reject with zero
        handoff/release mutation."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            conn.execute(
                "UPDATE orders SET status='submitted', broker_order_id=?, "
                "order_type='limit', time_in_force='gtc', limit_price=999 "
                "WHERE client_order_id=?",
                (evidence["target_broker_order_id"], evidence["replacement_client_order_id"]),
            )
            conn.execute(
                "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0 "
                "WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            )
            conn.execute(
                "UPDATE close_reservations SET state='SUBMITTED' WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                self._attempt_confirmed(conn, handoff_id, reconciliation_json)
            conn.rollback()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
            target_reservation = conn.execute(
                "SELECT state, released_at FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert target_reservation["state"] == "SUBMITTED"
            assert target_reservation["released_at"] is None
        finally:
            conn.close()

    def test_confirmed_rejects_mutated_stop_price_snapshot(self, tmp_path):
        """Task 5C1 v4 remediation Important 1: the target order and its
        protective stop are mutated together, in lockstep, to stop price
        999.99 (scaled 99999) after PREPARED -- a check that still joined
        the current, mutable `protective_stops` row would agree with
        itself. Must still reject against the handoff's own immutable
        snapshot, with zero handoff/release mutation."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET stop_price=999.99 WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            conn.execute(
                "UPDATE protective_stops SET stop_price=99999 WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            )
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                self._attempt_confirmed(conn, handoff_id, reconciliation_json)
            conn.rollback()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
            target_reservation = conn.execute(
                "SELECT state, released_at FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert target_reservation["state"] == "SUBMITTED"
            assert target_reservation["released_at"] is None
        finally:
            conn.close()

    def test_filled_instead_rejects_mutated_target_shape(self, tmp_path):
        """Task 5C1 v4 remediation Important 1: FILLED_INSTEAD must bind
        target broker identity, strategy/symbol, SELL side, STOP/STOP_LIMIT
        type, DAY TIF, and exact snapshot prices/shape -- not merely
        `status='filled'` plus quantity. Mutating the target to a MARKET
        GTC order with a NULL stop price and a different broker id, while
        fabricating otherwise complete fill/close/stop/episode accounting,
        must still reject."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                conn, evidence
            )
            conn.execute(
                "UPDATE orders SET order_type='market', time_in_force='gtc', "
                "stop_price=NULL, broker_order_id=? WHERE client_order_id=?",
                (
                    f"broker-forged-{evidence['target_client_order_id']}",
                    evidence["target_client_order_id"],
                ),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
            reservation_row = conn.execute(
                "SELECT state FROM close_reservations WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            ).fetchone()
            assert reservation_row["state"] == "CLAIMED"
        finally:
            conn.close()


class TestProtectiveExitHandoffsFilledInsteadFillAuthority:
    """Task 5C1 v4 remediation 5: FILLED_INSTEAD must bind the durable
    `fills` evidence for the target client order to the same complete
    fill economics `ExecutionLifecycleStore` enforces -- exact handoff
    symbol/`sell` side, exact finite positive quantity/price scaled
    without rounding at the handoff's own quantity/price scale, an
    aggregate scaled fill quantity equal to both `replacement_quantity_
    scaled` and the target order's own exactly-scaled full filled
    quantity, and an exact scaled weighted average equal to the target
    order's own exactly-scaled positive `filled_avg_price` -- never
    merely `filled_avg_price IS NOT NULL` plus any single fill row
    naming the target client order id."""

    def _prepare(self, conn, suffix="1"):
        evidence = _seed_protective_exit_handoff_evidence(conn, suffix=suffix)
        handoff_id = _insert_matching_handoff(conn, evidence)
        conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        return evidence, handoff_id

    @staticmethod
    def _mark_filled_instead_evidence_except_fills(conn, evidence, *, filled_avg_price):
        """Every real `FILLED_INSTEAD` accounting `_mark_filled_instead_
        evidence` fabricates except the `fills` row itself, which each
        test inserts directly to control its exact economics."""
        conn.execute(
            "UPDATE orders SET status='filled', filled_quantity=quantity, "
            "filled_avg_price=? WHERE client_order_id=?",
            (filled_avg_price, evidence["target_client_order_id"]),
        )
        conn.execute(
            "UPDATE close_reservations SET state='FILLED', "
            "filled_quantity=?, remaining_quantity=0 WHERE close_reservation_id=?",
            (
                evidence["replacement_quantity_scaled"],
                evidence["protective_close_reservation_id"],
            ),
        )
        conn.execute(
            "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0 "
            "WHERE protective_stop_id=?",
            (evidence["protective_stop_id"],),
        )
        conn.execute(
            "UPDATE position_episodes SET state='CLOSED', closed_at=? "
            "WHERE position_episode_id=?",
            (_HANDOFF_EVIDENCE_ISO, evidence["position_episode_id"]),
        )

    @staticmethod
    def _insert_fill(conn, evidence, *, fill_suffix, quantity, price, symbol=None, side="sell"):
        conn.execute(
            "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
            "filled_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                f"fill-{evidence['target_client_order_id']}-{fill_suffix}",
                evidence["target_client_order_id"],
                evidence["symbol"] if symbol is None else symbol,
                side,
                quantity,
                price,
                _HANDOFF_EVIDENCE_ISO,
            ),
        )

    @staticmethod
    def _reconciliation_json(evidence):
        return build_protective_exit_reconciliation_content(
            reason="handler observed outcome",
            target_client_order_id=evidence["target_client_order_id"],
            target_status="filled",
        )

    @staticmethod
    def _attempt_filled_instead(conn, handoff_id, reconciliation_json):
        conn.execute(
            "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
            "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
            "WHERE handoff_id=?",
            (reconciliation_json, handoff_id),
        )

    def _assert_rejected(self, conn, handoff_id, evidence):
        with pytest.raises(sqlite3.IntegrityError, match="illegal"):
            self._attempt_filled_instead(conn, handoff_id, self._reconciliation_json(evidence))
        conn.rollback()
        row = conn.execute(
            "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
        ).fetchone()
        assert row["state"] == "PREPARED"
        reservation_row = conn.execute(
            "SELECT state FROM close_reservations WHERE close_reservation_id=?",
            (evidence["strategy_exit_close_reservation_id"],),
        ).fetchone()
        assert reservation_row["state"] == "CLAIMED"

    def test_accepts_single_exact_fill(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(
                conn,
                evidence,
                fill_suffix="1",
                quantity=evidence["replacement_quantity_scaled"]
                / (10 ** evidence["quantity_scale"]),
                price=20.0,
            )
            self._attempt_filled_instead(conn, handoff_id, self._reconciliation_json(evidence))
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "FILLED_INSTEAD"
        finally:
            conn.close()

    def test_accepts_multiple_fills_with_exact_weighted_average(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            # Two 50-share fills at 19.00/21.00 -> weighted average exactly
            # 20.00, exactly representable at price_scale=2.
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="1", quantity=50.0, price=19.0)
            self._insert_fill(conn, evidence, fill_suffix="2", quantity=50.0, price=21.0)
            self._attempt_filled_instead(conn, handoff_id, self._reconciliation_json(evidence))
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "FILLED_INSTEAD"
        finally:
            conn.close()

    def test_reproduces_and_rejects_the_accepted_attack(self, tmp_path):
        """The exact reproduced accepted attack this remediates: target
        average -1, sole fill wrong symbol, BUY side, quantity 0.01,
        price -5 -- with otherwise fabricated complete close/stop/episode
        accounting. Must reject with zero handoff/automatic-release
        mutation."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=-1.0)
            self._insert_fill(
                conn,
                evidence,
                fill_suffix="1",
                quantity=0.01,
                price=-5.0,
                symbol="QQQ",
                side="buy",
            )
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_rejects_wrong_symbol_fill(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(
                conn,
                evidence,
                fill_suffix="1",
                quantity=evidence["replacement_quantity_scaled"]
                / (10 ** evidence["quantity_scale"]),
                price=20.0,
                symbol="QQQ",
            )
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_rejects_wrong_side_fill(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(
                conn,
                evidence,
                fill_suffix="1",
                quantity=evidence["replacement_quantity_scaled"]
                / (10 ** evidence["quantity_scale"]),
                price=20.0,
                side="buy",
            )
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_rejects_zero_quantity_fill(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="1", quantity=0.0, price=20.0)
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_rejects_negative_quantity_fill(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="1", quantity=-100.0, price=20.0)
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_rejects_negative_price_fill(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(
                conn,
                evidence,
                fill_suffix="1",
                quantity=evidence["replacement_quantity_scaled"]
                / (10 ** evidence["quantity_scale"]),
                price=-20.0,
            )
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_nan_quantity_fill_can_never_become_durable_evidence(self, tmp_path):
        """SQLite itself converts a bound NaN `REAL` to `NULL` at the C API
        boundary (never storing the actual NaN bit pattern, for a table
        column or a registered SQL function argument alike) -- so a NaN
        fill quantity can never durably exist for
        `phase8_exact_fill_authority` to even observe: `fills.quantity`'s
        own `NOT NULL` constraint rejects the INSERT outright, before any
        FILLED_INSTEAD transition is ever attempted. The aggregate's own
        `type(value) is not float` guard is still exercised for every
        genuinely NULL/non-float argument SQLite can actually deliver."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            with pytest.raises(sqlite3.IntegrityError, match="NOT NULL"):
                self._insert_fill(
                    conn, evidence, fill_suffix="1", quantity=float("nan"), price=20.0
                )
            conn.rollback()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
        finally:
            conn.close()

    def test_rejects_infinite_price_fill(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(
                conn,
                evidence,
                fill_suffix="1",
                quantity=evidence["replacement_quantity_scaled"]
                / (10 ** evidence["quantity_scale"]),
                price=float("inf"),
            )
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_rejects_nonexact_quantity_fill(self, tmp_path):
        """`quantity_scale=0` permits only whole-share quantities -- a
        fractional fill quantity is not exactly representable."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="1", quantity=99.5, price=20.0)
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_rejects_nonexact_price_fill(self, tmp_path):
        """`price_scale=2` permits only cent-precision prices -- a
        third-decimal-digit fill price is not exactly representable."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(
                conn,
                evidence,
                fill_suffix="1",
                quantity=evidence["replacement_quantity_scaled"]
                / (10 ** evidence["quantity_scale"]),
                price=20.005,
            )
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_rejects_aggregate_underfill(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="1", quantity=60.0, price=20.0)
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_rejects_aggregate_overfill(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="1", quantity=50.0, price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="2", quantity=50.0, price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="3", quantity=50.0, price=20.0)
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_rejects_duplicate_hostile_extra_row_hiding_behind_a_valid_fill(self, tmp_path):
        """A genuine, exactly-matching fill row must not launder an
        additional hostile row (wrong symbol, BUY side, nonsensical
        economics) hiding alongside it."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(
                conn,
                evidence,
                fill_suffix="1",
                quantity=evidence["replacement_quantity_scaled"]
                / (10 ** evidence["quantity_scale"]),
                price=20.0,
            )
            self._insert_fill(
                conn,
                evidence,
                fill_suffix="2-hostile",
                quantity=0.01,
                price=-5.0,
                symbol="QQQ",
                side="buy",
            )
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_accepts_nondivisible_weighted_average_matching_floor(self, tmp_path):
        """33 + 33 + 34 = 100 total, and the weighted numerator (33*2000 +
        33*2000 + 34*2001 = 200034) is not evenly divisible by 100 -- but
        the deterministic floor (200034 // 100 = 2000, i.e. $20.00) is
        exactly the order's own persisted `filled_avg_price`. A legitimate
        multi-price fill sequence like this must still authorize
        FILLED_INSTEAD: exact divisibility at price scale was never part of
        the real broker fill-economics contract, only the deterministic
        floor comparison against the persisted average is."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="1", quantity=33.0, price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="2", quantity=33.0, price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="3", quantity=34.0, price=20.01)
            self._attempt_filled_instead(conn, handoff_id, self._reconciliation_json(evidence))
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "FILLED_INSTEAD"
        finally:
            conn.close()

    def test_rejects_persisted_average_one_unit_above_true_floor(self, tmp_path):
        """Same nondivisible fills as the acceptance case above (true floor
        200034 // 100 = 2000, i.e. $20.00), but the order's own persisted
        `filled_avg_price` is tampered to $20.01 (2001 scaled) -- exactly
        one price unit above the true floor. Strict equality against the
        persisted average must still fail this closed."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=20.01)
            self._insert_fill(conn, evidence, fill_suffix="1", quantity=33.0, price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="2", quantity=33.0, price=20.0)
            self._insert_fill(conn, evidence, fill_suffix="3", quantity=34.0, price=20.01)
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()

    def test_rejects_mismatched_order_average(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            # The order's own filled_avg_price (21.0) disagrees with the
            # fills' own exact weighted average (20.0).
            self._mark_filled_instead_evidence_except_fills(conn, evidence, filled_avg_price=21.0)
            self._insert_fill(
                conn,
                evidence,
                fill_suffix="1",
                quantity=evidence["replacement_quantity_scaled"]
                / (10 ** evidence["quantity_scale"]),
                price=20.0,
            )
            self._assert_rejected(conn, handoff_id, evidence)
        finally:
            conn.close()


class TestProtectiveExitHandoffsCloseReservationReleaseAuthority:
    """Task 5C1 v4 remediation finding 2 (fingerprint 96f8c89...): the
    narrow handoff-bound close-reservation successor authority -- old
    protective close `SUBMITTED -> RELEASED` only for a matching
    `CONFIRMED` handoff, new strategy-exit close `CLAIMED -> RELEASED` only
    for a matching `ABORTED`/`FILLED_INSTEAD` handoff -- is never
    caller-issued: the state-specific `AFTER UPDATE` release triggers
    perform the exact release atomically, in the same statement as the
    handoff's own terminal transition, so a caller who issues only the
    terminal handoff UPDATE and commits immediately already observes the
    complete release. Proven both as a positive control (only the terminal
    UPDATE, then COMMIT) and as a direct arbitrary-release attack."""

    def _prepare(self, conn, suffix="1"):
        evidence = _seed_protective_exit_handoff_evidence(conn, suffix=suffix)
        handoff_id = _insert_matching_handoff(conn, evidence)
        conn.commit()
        return evidence, handoff_id

    def test_confirmed_supersession_release_is_automatic_on_handoff_transition(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            resolved_at = "2026-08-09T00:05:00+00:00"
            # Only the terminal handoff UPDATE, then COMMIT -- no
            # caller-issued release UPDATE. The release must already be
            # complete by the time this commits.
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='CONFIRMED', resolved_at=?, "
                "reconciliation_json=? WHERE handoff_id=?",
                (resolved_at, reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state, release_reason, released_at, claimed_client_order_id "
                "FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert row["state"] == "RELEASED"
            assert row["release_reason"] == _HANDOFF_CONFIRMED_RELEASE_REASON
            assert row["released_at"] == resolved_at
            assert row["claimed_client_order_id"] == evidence["target_client_order_id"]
        finally:
            conn.close()

    def test_confirmed_supersession_release_is_automatic_for_stop_limit_target(self, tmp_path):
        """Task 5C1 v4 remediation Important 1: the positive STOP_LIMIT
        terminal control -- a genuinely PREPARED STOP_LIMIT target,
        canceled/superseded/submitted exactly as CONFIRMED requires -- must
        still be accepted (against its own immutable snapshot) with
        automatic release, not merely the STOP shape."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence = _seed_protective_exit_handoff_evidence(
                conn,
                suffix="1",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_limit_price=19.5,
                target_time_in_force="gtc",
            )
            handoff_id = _insert_matching_handoff(conn, evidence)
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            resolved_at = "2026-08-09T00:05:00+00:00"
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='CONFIRMED', resolved_at=?, "
                "reconciliation_json=? WHERE handoff_id=?",
                (resolved_at, reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state, release_reason, released_at, claimed_client_order_id "
                "FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert row["state"] == "RELEASED"
            assert row["release_reason"] == _HANDOFF_CONFIRMED_RELEASE_REASON
            assert row["released_at"] == resolved_at
        finally:
            conn.close()

    def test_confirmed_supersession_release_before_handoff_transition_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            # The handoff is still PREPARED -- releasing directly, before
            # any handoff transition, must fail: no matching CONFIRMED
            # handoff exists yet. A direct arbitrary-release attack.
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE close_reservations SET state='RELEASED', "
                    "released_at='2026-08-09T00:05:00+00:00', release_reason=? "
                    "WHERE close_reservation_id=?",
                    (
                        _HANDOFF_CONFIRMED_RELEASE_REASON,
                        evidence["protective_close_reservation_id"],
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_arbitrary_confirmed_release_without_matching_handoff_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            # Correct reason/time shape, but no CONFIRMED handoff exists at
            # all -- a direct arbitrary-release attack.
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE close_reservations SET state='RELEASED', "
                    "released_at='2026-08-09T00:05:00+00:00', release_reason=? "
                    "WHERE close_reservation_id=?",
                    (
                        _HANDOFF_CONFIRMED_RELEASE_REASON,
                        evidence["protective_close_reservation_id"],
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_aborted_abandonment_release_is_automatic_on_handoff_transition(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replace rejected, protective stop remains active",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
            )
            resolved_at = "2026-08-09T00:05:00+00:00"
            # Only the terminal handoff UPDATE, then COMMIT -- no
            # caller-issued release UPDATE.
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='ABORTED', resolved_at=?, "
                "reconciliation_json=? WHERE handoff_id=?",
                (resolved_at, reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state, release_reason, released_at FROM close_reservations "
                "WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            ).fetchone()
            assert row["state"] == "RELEASED"
            assert row["release_reason"] == _HANDOFF_ABORTED_RELEASE_REASON
            assert row["released_at"] == resolved_at
        finally:
            conn.close()

    def test_aborted_abandonment_release_before_handoff_transition_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE close_reservations SET state='RELEASED', "
                    "released_at='2026-08-09T00:05:00+00:00', release_reason=? "
                    "WHERE close_reservation_id=?",
                    (
                        _HANDOFF_ABORTED_RELEASE_REASON,
                        evidence["strategy_exit_close_reservation_id"],
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_filled_instead_abandonment_release_is_automatic_on_handoff_transition(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                conn, evidence
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="target already filled",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
            )
            resolved_at = "2026-08-09T00:05:00+00:00"
            # Only the terminal handoff UPDATE, then COMMIT -- no
            # caller-issued release UPDATE. The abandoned CLAIMED
            # strategy-exit reservation must already be released so the
            # stale local replacement order cannot retain closability
            # authority.
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', resolved_at=?, "
                "reconciliation_json=? WHERE handoff_id=?",
                (resolved_at, reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state, release_reason, released_at FROM close_reservations "
                "WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            ).fetchone()
            assert row["state"] == "RELEASED"
            assert row["release_reason"] == _HANDOFF_FILLED_INSTEAD_RELEASE_REASON
            assert row["released_at"] == resolved_at
        finally:
            conn.close()

    def test_filled_instead_abandonment_release_before_handoff_transition_is_rejected(
        self, tmp_path
    ):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE close_reservations SET state='RELEASED', "
                    "released_at='2026-08-09T00:05:00+00:00', release_reason=? "
                    "WHERE close_reservation_id=?",
                    (
                        _HANDOFF_FILLED_INSTEAD_RELEASE_REASON,
                        evidence["strategy_exit_close_reservation_id"],
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_filled_instead_rejects_when_strategy_exit_reservation_not_claimed(self, tmp_path):
        """The complete safe FILLED_INSTEAD abandoned-replacement
        projection: the transition itself requires the new strategy-exit
        close reservation to still be `CLAIMED` (about to be released),
        not merely the old protective reservation's fill accounting."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                conn, evidence
            )
            conn.execute(
                "UPDATE close_reservations SET state='SUBMITTED' WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="target already filled",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()


class TestProtectiveExitHandoffsPreparedEconomicsAndRelationships:
    """Task 5C1 v4 remediation finding 3: both close reservations must bind
    to the same parent entry; target stop price/TIF/quantity/scales/
    zero-fill lifecycle/broker identity and the pending replacement's own
    DAY TIF/zero-fill lifecycle must match; prepared_at must fall within the
    strategy-exit reservation's own legal created/expiry interval."""

    def test_independent_parent_entry_reservation_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            decoy_id = _seed_decoy_entry_reservation(conn, evidence, suffix="1")
            conn.execute(
                "UPDATE close_reservations SET parent_entry_reservation_id=? "
                "WHERE close_reservation_id=?",
                (decoy_id, evidence["strategy_exit_close_reservation_id"]),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_stop_price_mismatch_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            conn.execute(
                "UPDATE protective_stops SET stop_price = stop_price + 100 "
                "WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_target_order_time_in_force_mismatch_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            conn.execute(
                "UPDATE orders SET time_in_force='gtc' WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_replacement_order_time_in_force_mismatch_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            conn.execute(
                "UPDATE orders SET time_in_force='gtc' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_target_order_fill_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            conn.execute(
                "UPDATE orders SET filled_quantity=1 WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_target_order_average_price_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            conn.execute(
                "UPDATE orders SET filled_avg_price=20.0 WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_far_future_prepared_at_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence, prepared_at="2030-01-01T00:00:00+00:00")
            conn.rollback()
        finally:
            conn.close()

    def test_stop_limit_target_with_matching_limit_price_is_accepted(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(
                conn,
                suffix="1",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_limit_price=19.5,
                target_time_in_force="gtc",
            )
            handoff_id = _insert_matching_handoff(conn, evidence)
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
        finally:
            conn.close()

    def test_stop_limit_target_with_mismatched_limit_price_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(
                conn,
                suffix="1",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_limit_price=19.5,
                target_time_in_force="gtc",
            )
            conn.execute(
                "UPDATE orders SET limit_price=19.0 WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_stop_target_with_leaked_limit_price_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            conn.execute(
                "UPDATE orders SET limit_price=19.0 WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "update_sql",
        [
            "UPDATE entry_reservations SET quantity_scale=3 WHERE entry_reservation_id=?",
            "UPDATE entry_reservations SET price_scale=3 WHERE entry_reservation_id=?",
            "UPDATE entry_reservations SET filled_quantity=99, remaining_quantity=1 "
            "WHERE entry_reservation_id=?",
        ],
    )
    def test_parent_entry_reservation_scale_or_economics_drift_is_rejected(
        self, tmp_path, update_sql
    ):
        """Important 3: PREPARE must verify the exact parent entry
        reservation itself agrees on quantity/price scale and exact
        granted/claimed quantity economics -- a parent scale/economics
        drift (independent of every other row's own scale) must reject."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            conn.execute(update_sql, (evidence["entry_reservation_id"],))
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_strategy_exit_created_at_one_day_drift_is_rejected(self, tmp_path):
        """Important 3: the strategy-exit reservation's `created_at` must
        equal canonical `prepared_at` -- the reproduced one-day
        created-time drift."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            conn.execute(
                "UPDATE close_reservations SET created_at='2026-08-10T00:00:00+00:00' "
                "WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_strategy_exit_claimed_at_one_microsecond_off_is_rejected(self, tmp_path):
        """Important 3: the strategy-exit reservation's integer `claimed_at`
        must equal `prepared_at`'s exact epoch microseconds -- the exact
        microsecond boundary control, one microsecond either side."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            exact = _epoch_microseconds(datetime.fromisoformat(_HANDOFF_EVIDENCE_ISO))
            conn.execute(
                "UPDATE close_reservations SET claimed_at=? WHERE close_reservation_id=?",
                (exact - 1, evidence["strategy_exit_close_reservation_id"]),
            )
            with pytest.raises(sqlite3.IntegrityError, match="referenced Phase 7 evidence"):
                _insert_matching_handoff(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_strategy_exit_claimed_at_exact_boundary_is_accepted(self, tmp_path):
        """The positive control for the microsecond boundary: exactly
        `prepared_at`'s epoch microseconds (already the fixture's own
        default) is accepted."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            handoff_id = _insert_matching_handoff(conn, evidence)
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
        finally:
            conn.close()


_HANDOFF_RAW_INSERT_SQL = (
    "INSERT INTO protective_exit_handoffs (handoff_id, "
    "strategy_exit_close_reservation_id, superseded_close_reservation_id, "
    "protective_stop_id, position_episode_id, parent_entry_client_order_id, "
    "strategy_id, symbol, quantity_scale, price_scale, "
    "replacement_quantity_scaled, target_client_order_id, "
    "target_broker_order_id, target_order_type, target_time_in_force, "
    "target_stop_price_scaled, target_limit_price_scaled, "
    "replacement_client_order_id, state, prepared_at, "
    "canonical_json, content_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
    "?, ?, ?, ?, ?, ?, 'PREPARED', ?, ?, ?)"
)


def _insert_handoff_row_bypassing_builder(
    conn, evidence: dict[str, object], *, payload_overrides: dict[str, object] | None = None
) -> str:
    """Constructs and inserts a `protective_exit_handoffs` PREPARED row's
    `canonical_json`/`content_hash` directly, mirroring `build_protective_
    exit_handoff_canonical_content`'s own exact payload shape, rather than
    calling that builder -- so a raw-SQL negative can supply a `target_
    time_in_force`/`target_order_type`/`symbol` combination the builder's
    own config-authority guard would otherwise reject before ever reaching
    the database, independently proving the schema trigger enforces the
    same Task 5C1 v4 remediation authority."""
    handoff_id = build_protective_exit_handoff_id(evidence["strategy_exit_close_reservation_id"])
    payload = {
        "handoff_id": handoff_id,
        "parent_entry_client_order_id": evidence["parent_entry_client_order_id"],
        "position_episode_id": evidence["position_episode_id"],
        "prepared_at": _HANDOFF_EVIDENCE_ISO,
        "price_scale": evidence["price_scale"],
        "protective_stop_id": evidence["protective_stop_id"],
        "quantity_scale": evidence["quantity_scale"],
        "replacement_client_order_id": evidence["replacement_client_order_id"],
        "replacement_quantity_scaled": evidence["replacement_quantity_scaled"],
        "strategy_exit_close_reservation_id": evidence["strategy_exit_close_reservation_id"],
        "strategy_id": evidence["strategy_id"],
        "superseded_close_reservation_id": evidence["protective_close_reservation_id"],
        "symbol": evidence["symbol"],
        "target_broker_order_id": evidence["target_broker_order_id"],
        "target_client_order_id": evidence["target_client_order_id"],
        "target_limit_price_scaled": evidence["target_limit_price_scaled"],
        "target_order_type": evidence["target_order_type"],
        "target_stop_price_scaled": evidence["target_stop_price_scaled"],
        "target_time_in_force": evidence["target_time_in_force"],
    }
    if payload_overrides:
        payload.update(payload_overrides)
    canonical_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    content_hash = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    conn.execute(
        _HANDOFF_RAW_INSERT_SQL,
        (
            payload["handoff_id"],
            payload["strategy_exit_close_reservation_id"],
            payload["superseded_close_reservation_id"],
            payload["protective_stop_id"],
            payload["position_episode_id"],
            payload["parent_entry_client_order_id"],
            payload["strategy_id"],
            payload["symbol"],
            payload["quantity_scale"],
            payload["price_scale"],
            payload["replacement_quantity_scaled"],
            payload["target_client_order_id"],
            payload["target_broker_order_id"],
            payload["target_order_type"],
            payload["target_time_in_force"],
            payload["target_stop_price_scaled"],
            payload["target_limit_price_scaled"],
            payload["replacement_client_order_id"],
            payload["prepared_at"],
            canonical_json,
            content_hash,
        ),
    )
    return handoff_id


class TestProtectiveExitHandoffsTimeInForceAuthority:
    """Task 5C1 v4 remediation: all-five-strategy time-in-force authority.
    `target_time_in_force` must equal the committed `config/settings.yaml`
    symbol -> market_type -> expected-TIF authority (`equity` -> `day`,
    `crypto` -> `gtc`), proven independently at the raw-SQL schema boundary
    (bypassing the Python builder's own guard) -- never merely in the
    builder."""

    def test_prepared_accepts_real_btc_usd_stop_limit_gtc(self, tmp_path):
        """Real-migrated-SQLite BTC/USD PREPARED positive: exact SELL
        STOP_LIMIT GTC broker target and SELL MARKET GTC pending
        replacement, matching parent/episode/reservations/scales/prices."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(
                conn,
                suffix="btc1",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_limit_price=19.5,
                target_time_in_force="gtc",
            )
            handoff_id = _insert_matching_handoff(conn, evidence)
            conn.commit()
            row = conn.execute(
                "SELECT state, target_time_in_force, target_order_type FROM "
                "protective_exit_handoffs WHERE handoff_id=?",
                (handoff_id,),
            ).fetchone()
            assert row["state"] == "PREPARED"
            assert row["target_time_in_force"] == "gtc"
            assert row["target_order_type"] == "stop_limit"
        finally:
            conn.close()

    def test_prepared_rejects_btc_usd_day(self, tmp_path):
        """BTC/USD resolves 'gtc' -- a self-consistent 'day' target (real
        target/replacement orders both genuinely 'day') is still rejected,
        proving the raw-SQL trigger enforces the config authority, not
        merely internal self-consistency."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(
                conn,
                suffix="btc2",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop",
                target_time_in_force="day",
            )
            with pytest.raises(sqlite3.IntegrityError):
                _insert_handoff_row_bypassing_builder(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_prepared_rejects_btc_usd_plain_stop(self, tmp_path):
        """Alpaca crypto has no plain STOP order type -- a 'gtc' target
        paired with 'stop' (rather than 'stop_limit') is rejected."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(
                conn,
                suffix="btc3",
                strategy_id="btc_mean_reversion",
                symbol="BTC/USD",
                target_order_type="stop",
                target_time_in_force="gtc",
            )
            with pytest.raises(sqlite3.IntegrityError):
                _insert_handoff_row_bypassing_builder(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_prepared_rejects_equity_gtc(self, tmp_path):
        """SPY resolves 'day' -- a self-consistent, well-formed STOP_LIMIT
        'gtc' target (satisfying the crypto stop_limit shape requirement)
        is still rejected because SPY's own config-resolved market_type is
        'equity'."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(
                conn,
                suffix="eqgtc",
                target_order_type="stop_limit",
                target_limit_price=19.5,
                target_time_in_force="gtc",
            )
            with pytest.raises(sqlite3.IntegrityError):
                _insert_handoff_row_bypassing_builder(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_prepared_rejects_mismatched_target_and_replacement_tif(self, tmp_path):
        """The approved `ReplacementResult` requires the replacement's own
        time_in_force to equal its protective target's -- a replacement
        order actually submitted at a different (live) time_in_force than
        the immutable target snapshot must be rejected even though the
        snapshot itself matches SPY's config-resolved 'day'."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="mismatch")
            conn.execute(
                "UPDATE orders SET time_in_force='gtc' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            with pytest.raises(sqlite3.IntegrityError):
                _insert_handoff_row_bypassing_builder(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_prepared_rejects_unknown_symbol(self, tmp_path):
        """A symbol absent from config/settings.yaml has no market_type
        mapping -- the connection-local UDF returns NULL, and the trigger's
        COALESCE-sentinel comparison fails closed rather than silently
        accepting any caller-supplied target_time_in_force."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(
                conn, suffix="unknown", symbol="NOPE", strategy_id="nope_strategy"
            )
            with pytest.raises(sqlite3.IntegrityError):
                _insert_handoff_row_bypassing_builder(conn, evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_register_sql_functions_rejects_config_load_failure(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            missing_config_dir = tmp_path / "no-such-config-dir"
            with pytest.raises(Phase8ExecutionSchemaTimeInForceAuthorityError):
                register_phase8_execution_sql_functions(conn, config_dir=missing_config_dir)
        finally:
            conn.close()

    def test_register_sql_functions_rejects_duplicated_symbol_config_evidence(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            config_dir = _write_settings_yaml(
                tmp_path,
                "  - symbol: SPY\n    market_type: equity\n"
                "  - symbol: SPY\n    market_type: crypto\n",
            )
            with pytest.raises(Phase8ExecutionSchemaTimeInForceAuthorityError):
                register_phase8_execution_sql_functions(conn, config_dir=config_dir)
        finally:
            conn.close()

    def test_resolve_symbol_time_in_force_map_production_symbols(self):
        """Production symbols in config/settings.yaml: SPY, QQQ, GLD, and
        USO resolve 'day'; BTC/USD resolves 'gtc'."""
        mapping = resolve_symbol_time_in_force_map()
        assert mapping["SPY"] == "day"
        assert mapping["QQQ"] == "day"
        assert mapping["GLD"] == "day"
        assert mapping["USO"] == "day"
        assert mapping["BTC/USD"] == "gtc"

    @pytest.mark.parametrize("symbol", ["SPY", "QQQ", "GLD", "USO"])
    def test_resolve_expected_target_time_in_force_equity_symbols(self, symbol):
        assert resolve_expected_target_time_in_force(symbol) == "day"

    def test_resolve_expected_target_time_in_force_btc_usd(self):
        assert resolve_expected_target_time_in_force("BTC/USD") == "gtc"

    def test_resolve_expected_target_time_in_force_rejects_unknown_symbol(self):
        with pytest.raises(Phase8ExecutionSchemaTimeInForceAuthorityError):
            resolve_expected_target_time_in_force("NOPE")

    def test_resolve_expected_target_time_in_force_rejects_non_str_symbol(self):
        with pytest.raises(Phase8ExecutionSchemaTimeInForceAuthorityError):
            resolve_expected_target_time_in_force(123)  # type: ignore[arg-type]


_GENUINE_STRATEGY_ID = "spy_protective_exit_genuine"
_GENUINE_SYMBOL = "SPY"
_GENUINE_TIMEFRAME = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
_GENUINE_BAR_START = datetime(2026, 8, 4, 14, 15, tzinfo=UTC)
_GENUINE_BAR_END = datetime(2026, 8, 4, 14, 30, tzinfo=UTC)


def _seed_genuine_phase8_entry_evidence(
    conn,
    *,
    trigger_key: str,
    entry_reservation_id: str,
    contingent_authorization_id: str,
    parent_client_order_id: str,
) -> None:
    """Persist the genuine predecessor's v5 verdict/spec via production writers."""
    attempt = Phase7BAttemptStore(conn).claim_attempt(
        trigger_key=trigger_key,
        ownership_token="phase8-genuine-protective-predecessor",
        lease_duration_us=60_000_000,
    )
    policy = conn.execute(
        "SELECT policy_hash, schema_version, evaluator_version "
        "FROM risk_policy_snapshots WHERE policy_hash = "
        "(SELECT policy_hash FROM trigger_signal_envelopes WHERE trigger_key = ?)",
        (trigger_key,),
    ).fetchone()
    reservation = conn.execute(
        "SELECT original_quantity, max_limit_price, price_scale "
        "FROM entry_reservations WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
    ).fetchone()
    if policy is None or reservation is None:
        raise AssertionError("genuine Phase 7 admission evidence is incomplete")

    canonical_json, verdict_hash = _build_canonical_verdict_content(
        trigger_key=trigger_key,
        policy_hash=policy["policy_hash"],
        policy_schema_version=policy["schema_version"],
        evaluator_version=policy["evaluator_version"],
        account_snapshot_identity="genuine-account-snapshot",
        exposure_ledger_snapshot_identity="genuine-exposure-snapshot",
        market_context_bar_identity="genuine-market-bar",
        candidate_symbol=_GENUINE_SYMBOL,
        candidate_quantity_scaled=reservation["original_quantity"],
        candidate_notional_scaled=(
            reservation["original_quantity"] * reservation["max_limit_price"]
        ),
        candidate_risk_amount_scaled=5_000,
        quantity_scale=0,
        price_scale=reservation["price_scale"],
        money_scale=2,
        guard_findings=(),
        outcome="ADMITTED",
        rejection_reason=None,
        entry_reservation_id=entry_reservation_id,
        contingent_authorization_id=contingent_authorization_id,
        control_epoch_id=None,
        liquidation_batch_id=None,
        atr_evidence_identity=None,
        atr_evidence_acquired_at=None,
        atr_stable_evidence_identity=None,
        evaluated_at=_GENUINE_BAR_END,
    )
    verdict = AdmissionVerdict(
        verdict_id=build_admission_verdict_id(trigger_key),
        trigger_key=trigger_key,
        attempt_id=attempt.attempt_id,
        policy_hash=policy["policy_hash"],
        policy_schema_version=policy["schema_version"],
        evaluator_version=policy["evaluator_version"],
        account_snapshot_identity="genuine-account-snapshot",
        exposure_ledger_snapshot_identity="genuine-exposure-snapshot",
        market_context_bar_identity="genuine-market-bar",
        candidate_symbol=_GENUINE_SYMBOL,
        candidate_quantity_scaled=reservation["original_quantity"],
        candidate_notional_scaled=(
            reservation["original_quantity"] * reservation["max_limit_price"]
        ),
        candidate_risk_amount_scaled=5_000,
        quantity_scale=0,
        price_scale=reservation["price_scale"],
        money_scale=2,
        guard_findings=(),
        outcome="ADMITTED",
        rejection_reason=None,
        entry_reservation_id=entry_reservation_id,
        contingent_authorization_id=contingent_authorization_id,
        control_epoch_id=None,
        liquidation_batch_id=None,
        atr_evidence_identity=None,
        atr_evidence_acquired_at=None,
        atr_stable_evidence_identity=None,
        canonical_json=canonical_json,
        verdict_hash=verdict_hash,
        evaluated_at=_GENUINE_BAR_END,
    )
    _persist_verdict_using_connection(conn, verdict)
    _persist_executable_entry_protective_spec_using_connection(
        conn,
        trigger_key=trigger_key,
        verdict=verdict,
        entry_reservation_id=entry_reservation_id,
        contingent_authorization_id=contingent_authorization_id,
        parent_client_order_id=parent_client_order_id,
        canonical_identity=build_canonical_identity(
            _GENUINE_STRATEGY_ID, _GENUINE_SYMBOL, OrderSide.BUY, _GENUINE_BAR_END
        ),
        strategy_id=_GENUINE_STRATEGY_ID,
        symbol=_GENUINE_SYMBOL,
        quantity_scale=0,
        price_scale=reservation["price_scale"],
        entry_quantity_scaled=reservation["original_quantity"],
        entry_limit_price_scaled=reservation["max_limit_price"],
        protective_stop_price_scaled=40_000,
        config_dir=DEFAULT_CONFIG_DIR,
    )
    conn.commit()


def _build_genuine_protective_side(tmp_path):
    """Builds the protective-stop half of a PREPARED `protective_exit_
    handoffs` predecessor exclusively through the real, approved Phase 7C/
    Task 5B production APIs and triggers this brief requires: a genuine
    signal->T1->T2a->T2b OTO admission, a genuine filled entry + live
    broker-submitted stop child journaled, `OtoProtectionLifecycleStore.
    materialize_from_entry_fill` (the real production writer), and the real,
    still-active `trg_close_reservation_state_transition` successor
    genuinely advancing the resulting protective close reservation
    CLAIMED->SUBMITTED -- no raw INSERT and no disabled trigger anywhere in
    this half. Returns `(conn, db_path, journal, record)`."""
    db_path = tmp_path / "phase8.sqlite3"
    conn = open_connection(db_path)
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    # `OrderJournal` opens its own raw, unregistered-function connection
    # for a one-time integrity check at construction -- must happen before
    # the phase8 v2/v3 migrations below add CHECK constraints referencing
    # `is_canonical_utc_iso`/`sha256_hex`, mirroring `oto_runtime_case`'s
    # own fixture ordering.
    journal = OrderJournal(db_path)
    phase7d_schema.migrate_phase7d_schema(conn)
    phase7d_schema.migrate_phase7d_schema_v2(conn)
    phase7d_schema.migrate_phase7d_schema_v3(conn)
    phase7d_schema.migrate_phase7d_schema_v4(conn)
    phase7d_schema.migrate_phase7d_schema_v5(conn)
    phase7d_schema.migrate_phase7d_schema_v6(conn)
    phase7d_schema.migrate_phase7d_schema_v7(conn)
    migrate_phase7b_schema(conn)
    phase7e_admission_verdict_schema.migrate_phase7e_schema(conn)
    phase7e_admission_verdict_schema.migrate_phase7e_schema_v2(conn)
    phase7e_admission_verdict_schema.migrate_phase7e_schema_v3(conn)
    migrate_phase8_execution_schema(conn, now=datetime(2026, 8, 9, tzinfo=UTC))
    migrate_phase8_execution_schema_v2(conn)
    migrate_phase8_execution_schema_v3(conn)

    parent_client_order_id = generate_client_order_id(
        _GENUINE_STRATEGY_ID, _GENUINE_SYMBOL, OrderSide.BUY, _GENUINE_BAR_END
    )
    entry_reservation_id = "er-genuine-1"
    contingent_authorization_id = "cpa-er-genuine-1"
    child_client_order_id = "broker-child-genuine-1"
    opening_fill_id = "fill-parent-genuine-1"

    signal = Signal(
        strategy_id=_GENUINE_STRATEGY_ID,
        symbol=_GENUINE_SYMBOL,
        timeframe=_GENUINE_TIMEFRAME,
        action=SignalAction.ENTER_LONG,
        decision_time=_GENUINE_BAR_END,
        reason="genuine protective-exit-handoff predecessor fixture",
    )
    bar = Bar(
        symbol=_GENUINE_SYMBOL,
        timeframe=_GENUINE_TIMEFRAME,
        start=_GENUINE_BAR_START,
        end=_GENUINE_BAR_END,
        open=449.0,
        high=451.0,
        low=448.0,
        close=450.0,
        volume=10_000.0,
    )
    intake = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=signal,
        source_bar=bar,
        policy_snapshot=RiskPolicySnapshotInput(
            evaluator_version=1, policy=load_risk_config(DEFAULT_CONFIG_DIR)
        ),
        economic_expiry_at=_GENUINE_BAR_END + timedelta(hours=1),
    )
    admission = AdmissionStore(db_path=db_path)
    admission.t1_decision_and_initial_reservation(
        trigger_key=intake.trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": entry_reservation_id,
            "position_episode_id": None,
            "strategy_id": _GENUINE_STRATEGY_ID,
            "symbol": _GENUINE_SYMBOL,
            "quantity_scale": 0,
            "price_scale": 2,
            "money_scale": 2,
            "original_quantity": 10,
            "max_limit_price": 45_000,
            "original_notional": 450_000,
            "original_risk_amount": 5_000,
            "expires_at": (_GENUINE_BAR_END + timedelta(days=2)).isoformat(),
        },
    )
    Phase7BEntryReservationStore(conn).admit_entry_reservation(entry_reservation_id)
    migrate_phase8_execution_schema_v4(conn)
    migrate_phase8_execution_schema_v5(conn, config_dir=DEFAULT_CONFIG_DIR)
    migrate_phase8_execution_schema_v6(conn, config_dir=DEFAULT_CONFIG_DIR)
    _seed_genuine_phase8_entry_evidence(
        conn,
        trigger_key=intake.trigger_key,
        entry_reservation_id=entry_reservation_id,
        contingent_authorization_id=contingent_authorization_id,
        parent_client_order_id=parent_client_order_id,
    )
    admission.t2a_presubmit_admission(
        entry_reservation_id=entry_reservation_id,
        contingent_authorization_id=contingent_authorization_id,
        parent_client_order_id=parent_client_order_id,
        canonical_identity=build_canonical_identity(
            _GENUINE_STRATEGY_ID, _GENUINE_SYMBOL, OrderSide.BUY, _GENUINE_BAR_END
        ),
        strategy_id=_GENUINE_STRATEGY_ID,
        symbol=_GENUINE_SYMBOL,
        quantity=10.0,
        limit_price=450.0,
        time_in_force="day",
        expected_child=ExpectedChildSpec(
            parent_client_order_id=parent_client_order_id,
            symbol=_GENUINE_SYMBOL,
            max_quantity=10,
            quantity_scale=0,
            stop_price=40_000,
            price_scale=2,
            order_type="stop",
            limit_price=None,
            time_in_force="day",
        ),
    )
    admission.t2b_response_ingestion(
        parent_client_order_id=parent_client_order_id,
        parent_broker_order_id="broker-parent-genuine-1",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[
            ResolvedChildEvidence(
                child_client_order_id=child_client_order_id,
                broker_child_order_id="broker-child-genuine-1",
                symbol=_GENUINE_SYMBOL,
                side="sell",
                quantity=10,
                quantity_scale=0,
                stop_price=40_000,
                price_scale=2,
                order_type="stop",
                limit_price=None,
                time_in_force="day",
                status="held",
                evidence="genuine protective-exit-handoff predecessor fixture",
            )
        ],
    )

    journal.record_order(
        Order(
            client_order_id=parent_client_order_id,
            symbol=_GENUINE_SYMBOL,
            side=OrderSide.BUY,
            quantity=10.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.DAY,
            status=OrderStatus.FILLED,
            limit_price=450.0,
            broker_order_id="broker-parent-genuine-1",
            filled_quantity=10.0,
            filled_avg_price=450.0,
            submitted_at=_GENUINE_BAR_END,
            updated_at=_GENUINE_BAR_END + timedelta(minutes=1),
        ),
        build_canonical_identity(
            _GENUINE_STRATEGY_ID, _GENUINE_SYMBOL, OrderSide.BUY, _GENUINE_BAR_END
        ),
        _GENUINE_STRATEGY_ID,
    )
    journal.record_fill(
        Fill(
            client_order_id=parent_client_order_id,
            fill_id=opening_fill_id,
            symbol=_GENUINE_SYMBOL,
            side=OrderSide.BUY,
            quantity=10.0,
            price=450.0,
            filled_at=_GENUINE_BAR_END + timedelta(minutes=1),
        )
    )
    journal.record_order(
        Order(
            client_order_id=child_client_order_id,
            symbol=_GENUINE_SYMBOL,
            side=OrderSide.SELL,
            quantity=10.0,
            order_type=OrderType.STOP,
            time_in_force=TimeInForce.DAY,
            status=OrderStatus.SUBMITTED,
            stop_price=400.0,
            broker_order_id="broker-child-genuine-1",
            submitted_at=_GENUINE_BAR_END,
            updated_at=_GENUINE_BAR_END + timedelta(minutes=1),
        ),
        f"{parent_client_order_id}|stop_child",
        _GENUINE_STRATEGY_ID,
    )

    record = OtoProtectionLifecycleStore(conn).materialize_from_entry_fill(
        parent_client_order_id=parent_client_order_id,
        opening_fill_id=opening_fill_id,
        expires_at=datetime.now(UTC) + timedelta(hours=1),
    )

    # The real, still-active Task 5B v3/v4 successor trigger
    # (`trg_close_reservation_state_transition`) genuinely advances the
    # materialized protective close reservation CLAIMED->SUBMITTED -- the
    # real reachable predecessor state a broker-submitted protective stop
    # leaves behind (not fabricated directly).
    conn.execute(
        "UPDATE close_reservations SET state='SUBMITTED' WHERE close_reservation_id=?",
        (record.close_reservation_id,),
    )
    conn.commit()
    return conn, db_path, journal, entry_reservation_id, parent_client_order_id, record


class TestProtectiveExitHandoffsGenuineProductionPredecessor:
    """Task 5C1 v4 remediation finding 3: at least one genuine positive
    PREPARED predecessor built through the real approved Phase 7C/Task 5B
    lifecycle APIs/triggers, replacing the wholly-synthetic trigger-disabled
    fixture -- not merely the protective-stop half (already proven real by
    `_seed_protective_exit_handoff_evidence`'s own CLAIMED->SUBMITTED
    transition), but the strategy-exit half too. Every row this test
    produces comes from a real production writer/trigger *except* the one
    relationship the schema itself requires but no production writer can
    yet legitimately produce: `close_reservations.supersedes_close_
    reservation_id` and the strategy-exit reservation's own claim against a
    protective stop's *own already-fully-committed* coverage. Task 5B's
    general-purpose `Phase7BCloseReservationStore.admit_ordinary_close_
    reservation` independently recomputes the symbol-wide committed SELL
    quantity (CRITICAL 2) before every claim -- and a live protective stop
    order for the *same* shares this handoff's strategy-exit leg must also
    claim always makes that recomputed available quantity zero, by design
    (a share can never be simultaneously reserved by two independent close
    obligations). Bridging exactly that gap -- claiming a strategy-exit
    reservation that supersedes, rather than competes with, an existing
    protective obligation -- is precisely what the not-yet-built Task 5C
    `ProtectiveExitHandoffStore` exists to add; this schema-only packet
    mints no such writer. The claim/supersession step below is therefore
    the one deliberately narrow, explicitly-documented raw-SQL step this
    fixture cannot avoid."""

    def test_genuine_oto_protective_predecessor_accepts_real_evidence(self, tmp_path):
        (
            conn,
            db_path,
            journal,
            entry_reservation_id,
            parent_client_order_id,
            record,
        ) = _build_genuine_protective_side(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            replacement_client_order_id = "tb-replacement-genuine-1"

            exit_decision_time = _GENUINE_BAR_END + timedelta(minutes=15)
            exit_signal = Signal(
                strategy_id=_GENUINE_STRATEGY_ID,
                symbol=_GENUINE_SYMBOL,
                timeframe=_GENUINE_TIMEFRAME,
                action=SignalAction.EXIT_LONG,
                decision_time=exit_decision_time,
                reason="genuine protective-exit-handoff predecessor fixture",
            )
            exit_bar = Bar(
                symbol=_GENUINE_SYMBOL,
                timeframe=_GENUINE_TIMEFRAME,
                start=exit_decision_time - timedelta(minutes=15),
                end=exit_decision_time,
                open=450.0,
                high=451.0,
                low=449.0,
                close=450.0,
                volume=10_000.0,
            )
            exit_intake = Phase7BSignalIntakeStore(conn).record_strategy_signal(
                signal=exit_signal,
                source_bar=exit_bar,
                policy_snapshot=RiskPolicySnapshotInput(
                    evaluator_version=1, policy=load_risk_config(DEFAULT_CONFIG_DIR)
                ),
                economic_expiry_at=exit_decision_time + timedelta(hours=1),
            )

            # Real production writer: a genuine RESERVED strategy_exit close
            # reservation, bound to the same real parent entry reservation.
            reservation = Phase7BCloseReservationStore(
                conn, broker=None
            ).create_strategy_exit_reservation(
                trigger_key=exit_intake.trigger_key,
                position_episode_id=record.position_episode_id,
                strategy_id=_GENUINE_STRATEGY_ID,
                symbol=_GENUINE_SYMBOL,
                quantity_scale=record.quantity_scale,
                granted_quantity=record.covered_quantity,
                price_scale=record.price_scale,
                expires_at=datetime.now(UTC) + timedelta(hours=1),
                parent_entry_reservation_id=entry_reservation_id,
            )
            strategy_exit_close_id = reservation.close_reservation_id

            # No production writer can claim this reservation: Task 5B's
            # general-purpose admission path (`admit_ordinary_close_
            # reservation`) independently recomputes symbol-wide committed
            # SELL exposure (CRITICAL 2) and always finds zero available
            # while this exact quantity is already fully committed to the
            # live protective stop it is meant to *supersede* -- exactly the
            # gap the not-yet-built `ProtectiveExitHandoffStore` fills. This
            # is the one narrow, documented raw-SQL step this fixture cannot
            # avoid.
            # `claimed_at` must equal the reservation's own real
            # `created_at`'s exact epoch microseconds (finding 3's parent
            # economics/single-timestamp binding) -- the real, still-active
            # Phase 8 v1 event-time trigger separately proves this falls
            # within the reservation's own `created_at`/`expires_at`
            # interval. Never a fresh, independently-read wall-clock value,
            # which could never agree byte-for-byte with the row's own
            # `created_at` the real production writer above already set.
            created_at_row = conn.execute(
                "SELECT created_at FROM close_reservations WHERE close_reservation_id=?",
                (strategy_exit_close_id,),
            ).fetchone()
            real_claim_time = datetime.fromisoformat(created_at_row["created_at"])
            claimed_at = _epoch_microseconds(real_claim_time)
            conn.execute(
                "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
                "side, quantity, order_type, time_in_force, status, created_at) "
                "VALUES (?, ?, ?, ?, 'sell', ?, 'market', 'day', 'pending_submit', ?)",
                (
                    replacement_client_order_id,
                    f"{_GENUINE_STRATEGY_ID}|{_GENUINE_SYMBOL}|sell|{exit_decision_time.isoformat()}",
                    _GENUINE_STRATEGY_ID,
                    _GENUINE_SYMBOL,
                    record.covered_quantity / (10**record.quantity_scale),
                    exit_decision_time.isoformat(),
                ),
            )
            # Two separate updates, mirroring `_admit_ordinary_reserved`'s
            # own real production shape exactly: the real, still-active
            # `trg_close_reservation_expected_client_order_id_assignment`
            # trigger requires the expected-identity assignment to happen
            # alone, while still RESERVED, never combined with the claim's
            # own state change.
            conn.execute(
                "UPDATE close_reservations SET expected_client_order_id=?, "
                "client_order_id_scheme='strategy_signal_v1', client_order_id_scheme_version=1, "
                "identity_source_type='trigger_signal_envelope', identity_source_id=? "
                "WHERE close_reservation_id=?",
                (replacement_client_order_id, exit_intake.trigger_key, strategy_exit_close_id),
            )
            conn.execute(
                "UPDATE close_reservations SET supersedes_close_reservation_id=?, "
                "state='CLAIMED', claimed_client_order_id=?, claimed_at=? "
                "WHERE close_reservation_id=?",
                (
                    record.close_reservation_id,
                    replacement_client_order_id,
                    claimed_at,
                    strategy_exit_close_id,
                ),
            )

            prepared_at = real_claim_time.astimezone(UTC).isoformat()
            handoff_id = build_protective_exit_handoff_id(strategy_exit_close_id)
            canonical_json, content_hash = build_protective_exit_handoff_canonical_content(
                handoff_id=handoff_id,
                strategy_exit_close_reservation_id=strategy_exit_close_id,
                superseded_close_reservation_id=record.close_reservation_id,
                protective_stop_id=record.protective_stop_id,
                position_episode_id=record.position_episode_id,
                parent_entry_client_order_id=parent_client_order_id,
                strategy_id=_GENUINE_STRATEGY_ID,
                symbol=_GENUINE_SYMBOL,
                quantity_scale=record.quantity_scale,
                price_scale=record.price_scale,
                replacement_quantity_scaled=record.covered_quantity,
                target_client_order_id="broker-child-genuine-1",
                target_broker_order_id="broker-child-genuine-1",
                target_order_type="stop",
                target_time_in_force="day",
                target_stop_price_scaled=40_000,
                target_limit_price_scaled=None,
                replacement_client_order_id=replacement_client_order_id,
                prepared_at=prepared_at,
            )
            conn.execute(
                "INSERT INTO protective_exit_handoffs (handoff_id, "
                "strategy_exit_close_reservation_id, superseded_close_reservation_id, "
                "protective_stop_id, position_episode_id, parent_entry_client_order_id, "
                "strategy_id, symbol, quantity_scale, price_scale, "
                "replacement_quantity_scaled, target_client_order_id, "
                "target_broker_order_id, target_order_type, target_time_in_force, "
                "target_stop_price_scaled, target_limit_price_scaled, "
                "replacement_client_order_id, state, prepared_at, "
                "canonical_json, content_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                "?, ?, ?, ?, ?, ?, 'PREPARED', ?, ?, ?)",
                (
                    handoff_id,
                    strategy_exit_close_id,
                    record.close_reservation_id,
                    record.protective_stop_id,
                    record.position_episode_id,
                    parent_client_order_id,
                    _GENUINE_STRATEGY_ID,
                    _GENUINE_SYMBOL,
                    record.quantity_scale,
                    record.price_scale,
                    record.covered_quantity,
                    "broker-child-genuine-1",
                    "broker-child-genuine-1",
                    "stop",
                    "day",
                    40_000,
                    None,
                    replacement_client_order_id,
                    prepared_at,
                    canonical_json,
                    content_hash,
                ),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
        finally:
            conn.close()


class TestProtectiveExitHandoffsSingleActiveOwner:
    """Task 5C1 v4 remediation finding 4: one protective close/stop cannot
    have concurrent PREPARED or AMBIGUOUS handoffs; legitimate reuse after a
    terminal ABORTED outcome remains possible."""

    def test_second_prepared_handoff_over_same_obligation_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            _insert_matching_handoff(conn, evidence)
            conn.commit()

            conn.execute("BEGIN IMMEDIATE")
            second_evidence = _seed_second_strategy_exit_leg(conn, evidence, suffix="1b")
            with pytest.raises(sqlite3.IntegrityError):
                _insert_matching_handoff(conn, second_evidence)
            conn.rollback()
        finally:
            conn.close()

    def test_reuse_after_aborted_outcome_is_permitted(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            first_handoff_id = _insert_matching_handoff(conn, evidence)
            conn.commit()

            conn.execute("BEGIN IMMEDIATE")
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replace rejected, protective stop remains active",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='ABORTED', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, first_handoff_id),
            )
            conn.commit()

            conn.execute("BEGIN IMMEDIATE")
            second_evidence = _seed_second_strategy_exit_leg(conn, evidence, suffix="1c")
            second_handoff_id = _insert_matching_handoff(conn, second_evidence)
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                (second_handoff_id,),
            ).fetchone()
            assert row["state"] == "PREPARED"
        finally:
            conn.close()

    def test_second_prepared_handoff_over_distinct_obligation_same_episode_is_rejected(
        self, tmp_path
    ):
        """Finding 4: unique active-state ownership is enforced for
        `position_episode_id` too, not merely `superseded_close_
        reservation_id` -- two distinct old protective obligations over one
        episode must not create simultaneous PREPARED/AMBIGUOUS rows."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            _insert_matching_handoff(conn, evidence)
            conn.commit()

            conn.execute("BEGIN IMMEDIATE")
            second_evidence = _seed_second_protective_obligation_same_episode(
                conn, evidence, suffix="2"
            )
            with pytest.raises(sqlite3.IntegrityError):
                _insert_matching_handoff(conn, second_evidence)
            conn.rollback()
        finally:
            conn.close()


class TestProtectiveExitHandoffsAmbiguousProductionEvidence:
    """Task 5C1 v4 remediation Important 2: valid AMBIGUOUS evidence must
    accept exactly what the real `SimulatedExecutionHandler.
    replace_protection` produces via its own `existing_replacement_order
    is not None` branch -- target still `submitted`, or target already
    `filled`, while the intended replacement client id already names a
    conflicting, observed `submitted` order (`reason=
    'replacement_identity_conflict'`) -- neither of which the prior,
    zero-fill-only ABORTED/AMBIGUOUS projection could accept."""

    def _prepare(self, conn, suffix="1"):
        evidence = _seed_protective_exit_handoff_evidence(conn, suffix=suffix)
        handoff_id = _insert_matching_handoff(conn, evidence)
        conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        return evidence, handoff_id

    def test_ambiguous_accepts_live_target_with_conflicting_replacement(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            TestProtectiveExitHandoffsOutcomeTransition._mark_ambiguous_evidence(
                conn, evidence, target_status="submitted"
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replacement_identity_conflict",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='AMBIGUOUS', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "AMBIGUOUS"
        finally:
            conn.close()

    def test_ambiguous_accepts_filled_target_with_conflicting_replacement(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            TestProtectiveExitHandoffsOutcomeTransition._mark_ambiguous_evidence(
                conn, evidence, target_status="filled"
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replacement_identity_conflict",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='AMBIGUOUS', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "AMBIGUOUS"
        finally:
            conn.close()

    def test_ambiguous_rejects_truthful_untouched_pending_replacement(self, tmp_path):
        """Task 5C1 v4 remediation Important 2: a truthful attack, replacing
        the prior false-status one -- the reconciliation JSON's own claimed
        `replacement_status` is `pending_submit`, and the replacement order
        really is the untouched, broker-less local row PREPARE itself
        created. That is not handler-observed ambiguity and must reject
        without changing the PREPARED handoff or owners."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replacement_identity_conflict",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="pending_submit",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='AMBIGUOUS', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
        finally:
            conn.close()

    def test_ambiguous_rejects_brokerless_nonlocal_replacement_status(self, tmp_path):
        """Important 2 hostile case: the replacement order's status is
        mutated to a nonlocal value without ever acquiring a genuine broker
        identity -- not a real handler-observed order (a real broker-
        submitted order always carries a broker identity), and must
        reject."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET status='submitted' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replacement_identity_conflict",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='AMBIGUOUS', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "PREPARED"
        finally:
            conn.close()

    def _assert_ambiguous_with_no_release(self, conn, evidence, handoff_id):
        row = conn.execute(
            "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
        ).fetchone()
        assert row["state"] == "AMBIGUOUS"
        target_reservation = conn.execute(
            "SELECT state, released_at FROM close_reservations WHERE close_reservation_id=?",
            (evidence["protective_close_reservation_id"],),
        ).fetchone()
        assert target_reservation["state"] == "SUBMITTED"
        assert target_reservation["released_at"] is None
        new_reservation = conn.execute(
            "SELECT state, released_at FROM close_reservations WHERE close_reservation_id=?",
            (evidence["strategy_exit_close_reservation_id"],),
        ).fetchone()
        assert new_reservation["state"] == "CLAIMED"
        assert new_reservation["released_at"] is None

    def test_ambiguous_accepts_canceled_target_with_corrupted_replacement_economics(self, tmp_path):
        """Reproduces the real handler's own `existing_replacement_order is
        not None` branch, which classifies before target FILLED/not-
        SUBMITTED status: a previously CONFIRMED target now `canceled` plus
        a corrupted, economically-conflicting `submitted` replacement (LIMIT
        GTC at 999, not the intended standalone MARKET DAY order) is a real,
        reachable AMBIGUOUS projection -- must persist AMBIGUOUS and must
        release neither reservation."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            conn.execute(
                "UPDATE orders SET status='submitted', broker_order_id=?, "
                "order_type='limit', time_in_force='gtc', limit_price=999 "
                "WHERE client_order_id=?",
                (
                    f"broker-{evidence['replacement_client_order_id']}",
                    evidence["replacement_client_order_id"],
                ),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replacement_identity_conflict",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='AMBIGUOUS', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            conn.commit()
            self._assert_ambiguous_with_no_release(conn, evidence, handoff_id)
        finally:
            conn.close()

    def test_ambiguous_accepts_held_target_with_conflicting_replacement(self, tmp_path):
        """The production handler's OTO-child `HELD` status (its own OTO
        parent not yet FILLED) is likewise a real target status the
        `existing_replacement_order is not None` branch can observe before
        any FILLED/not-SUBMITTED classification -- another reachable
        AMBIGUOUS projection that must persist without releasing either
        reservation."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id = self._prepare(conn)
            TestProtectiveExitHandoffsOutcomeTransition._mark_ambiguous_evidence(
                conn, evidence, target_status="held"
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replacement_identity_conflict",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="held",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='AMBIGUOUS', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            conn.commit()
            self._assert_ambiguous_with_no_release(conn, evidence, handoff_id)
        finally:
            conn.close()


class TestProtectiveExitHandoffsAmbiguousReconciliation:
    """Task 5C1 v4 remediation finding 5: a minimal fingerprinted schema
    surface permits AMBIGUOUS to reach a reconciled terminal outcome while
    preserving immutable original ambiguity evidence and preventing the
    ordinary resolver from doing so."""

    def _prepare_and_mark_ambiguous(
        self, conn, suffix="1", *, resolved_at="2026-08-09T00:05:00+00:00"
    ):
        evidence = _seed_protective_exit_handoff_evidence(conn, suffix=suffix)
        handoff_id = _insert_matching_handoff(conn, evidence)
        conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        TestProtectiveExitHandoffsOutcomeTransition._mark_ambiguous_evidence(
            conn, evidence, target_status="submitted"
        )
        reconciliation_json = build_protective_exit_reconciliation_content(
            reason="replacement_identity_conflict",
            target_client_order_id=evidence["target_client_order_id"],
            target_status="submitted",
            replacement_client_order_id=evidence["replacement_client_order_id"],
            replacement_status="submitted",
        )
        conn.execute(
            "UPDATE protective_exit_handoffs SET state='AMBIGUOUS', "
            "resolved_at=?, reconciliation_json=? WHERE handoff_id=?",
            (resolved_at, reconciliation_json, handoff_id),
        )
        conn.commit()
        return evidence, handoff_id, reconciliation_json

    def test_ambiguous_reconciles_to_confirmed_terminal_outcome(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="follow-up reconciliation confirmed the replace",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                (ambiguity_reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "CONFIRMED"
            assert row["resolved_at"] == "2026-08-09T00:05:00+00:00"
            assert row["reconciliation_json"] == original_reconciliation_json
            assert row["ambiguity_reconciled_at"] == "2026-08-09T00:10:00+00:00"
            assert json.loads(row["ambiguity_reconciliation_json"])["reason"] == (
                "follow-up reconciliation confirmed the replace"
            )
            # Important 2: the automatic release must use
            # `ambiguity_reconciled_at` (00:10), not the preserved
            # original `resolved_at` (00:05).
            released = conn.execute(
                "SELECT released_at FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert released["released_at"] == "2026-08-09T00:10:00+00:00"
        finally:
            conn.close()

    def test_arbitrary_release_after_ambiguous_reconciliation_still_rejects(self, tmp_path):
        """A caller-issued release using the new `ambiguity_reconciled_at`
        timestamp, without ever performing the handoff's own terminal
        transition, remains a rejected arbitrary release."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id, _ = self._prepare_and_mark_ambiguous(conn)
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE close_reservations SET state='RELEASED', "
                    "released_at='2026-08-09T00:10:00+00:00', release_reason=? "
                    "WHERE close_reservation_id=?",
                    (
                        _HANDOFF_CONFIRMED_RELEASE_REASON,
                        evidence["protective_close_reservation_id"],
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_ambiguous_reconciliation_rollback_is_atomic_with_no_release(self, tmp_path):
        """Nested-trigger rollback stays atomic: an ambiguity-reconciliation
        UPDATE that fails its own typed-evidence guard must leave the
        superseded close reservation completely untouched -- never a
        partial release from the `AFTER UPDATE` release trigger that then
        gets silently orphaned."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id, _ = self._prepare_and_mark_ambiguous(conn)
            conn.execute("BEGIN IMMEDIATE")
            # Confirmed evidence is never actually applied -- the target
            # order is left exactly as the AMBIGUOUS mark left it
            # (`submitted`), so the claimed `canceled`/`submitted` shape is
            # false.
            bad_ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="falsely claims confirmed",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (bad_ambiguity_reconciliation_json, handoff_id),
                )
            conn.rollback()
            row = conn.execute(
                "SELECT state, ambiguity_reconciled_at FROM protective_exit_handoffs "
                "WHERE handoff_id=?",
                (handoff_id,),
            ).fetchone()
            assert row["state"] == "AMBIGUOUS"
            assert row["ambiguity_reconciled_at"] is None
            released = conn.execute(
                "SELECT state, released_at FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert released["state"] == "SUBMITTED"
            assert released["released_at"] is None
        finally:
            conn.close()

    def test_ordinary_resolver_cannot_transition_out_of_ambiguous(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id, _ = self._prepare_and_mark_ambiguous(conn)
            conn.execute("BEGIN IMMEDIATE")
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="attempted ordinary resolution",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                    "resolved_at='2026-08-09T00:20:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_double_ambiguous_reconciliation_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id, _ = self._prepare_and_mark_ambiguous(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="reconciled",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                (ambiguity_reconciliation_json, handoff_id),
            )
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED' WHERE handoff_id=?",
                    (handoff_id,),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_ambiguous_reconciliation_rejects_noncanonical_status(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            evidence, handoff_id, _ = self._prepare_and_mark_ambiguous(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            bad_json = json.dumps(
                {
                    "reason": "reconciled",
                    "replacement_client_order_id": evidence["replacement_client_order_id"],
                    "replacement_status": "submitted",
                    "target_client_order_id": evidence["target_client_order_id"],
                    "target_status": "banana",
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (bad_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()


class TestPhase8ExecutionSchemaV4NoFirstApplyAdoption:
    """Task 5C1 v4 remediation finding 6: if any v4-owned table/trigger/
    index already exists while the v4 ledger is absent, APPLY must fail
    closed rather than bless it, even if its object SQL matches exactly,
    and must leave no v4 ledger row behind."""

    def test_precreated_matching_table_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            register_phase8_execution_sql_functions(conn)
            for stmt in NEW_TABLE_DDL_V4:
                conn.execute(stmt)
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v4(conn)
            assert "protective_exit_handoffs" not in {
                r["name"]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='trigger'"
                ).fetchall()
            }
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V4,),
                ).fetchone()
                is None
            )
        finally:
            conn.close()

    def test_precreated_matching_index_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            register_phase8_execution_sql_functions(conn)
            for stmt in NEW_TABLE_DDL_V4:
                conn.execute(stmt)
            for stmt in TRIGGER_DDL_V4:
                conn.execute(stmt)
            for stmt in INDEX_DDL_V4:
                conn.execute(stmt)
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v4(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V4,),
                ).fetchone()
                is None
            )
        finally:
            conn.close()

    def test_corrupted_precreated_object_is_also_rejected_with_no_ledger(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            conn.execute("CREATE TABLE protective_exit_handoffs (handoff_id TEXT PRIMARY KEY)")
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v4(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V4,),
                ).fetchone()
                is None
            )
        finally:
            conn.close()


class TestProtectiveExitHandoffsCanonicalIdentities:
    """Task 5C1 v4 remediation finding 7: nonempty, at most 128 characters,
    no whitespace/control character anywhere for handoff/order/broker
    identities -- enforced in the Python builder and at the raw-SQL schema
    boundary independently of the builder."""

    def _kwargs(self, **overrides):
        base = dict(
            handoff_id="peh-cr-exit-1",
            strategy_exit_close_reservation_id="cr-exit-1",
            superseded_close_reservation_id="cr-stop-1",
            protective_stop_id="ps-1",
            position_episode_id="pe-1",
            parent_entry_client_order_id="tb-entry-1",
            strategy_id="strategy",
            symbol="SYM",
            quantity_scale=0,
            price_scale=2,
            replacement_quantity_scaled=100,
            target_client_order_id="tb-target-1",
            target_broker_order_id="broker-target-1",
            target_order_type="stop",
            target_time_in_force="day",
            target_stop_price_scaled=2000,
            target_limit_price_scaled=None,
            replacement_client_order_id="tb-replacement-1",
            prepared_at=_HANDOFF_EVIDENCE_ISO,
        )
        base.update(overrides)
        return base

    @pytest.mark.parametrize(
        "field,bad_value",
        [
            ("target_broker_order_id", "broker bad"),
            ("target_client_order_id", "tb\ttarget-1"),
            ("replacement_client_order_id", "tb-replacement-1\n"),
            ("parent_entry_client_order_id", " tb-entry-1"),
            ("target_broker_order_id", "x" * 129),
            ("symbol", "SP Y"),
            ("strategy_id", "strategy\tid"),
            ("strategy_exit_close_reservation_id", "cr-exit\n1"),
            ("superseded_close_reservation_id", "cr\tstop-1"),
            ("protective_stop_id", "ps\x00 1"),
            ("position_episode_id", "pe " + "x" * 128),
            ("handoff_id", "peh-cr exit-1"),
        ],
    )
    def test_builder_rejects_noncanonical_identity(self, field, bad_value):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(**self._kwargs(**{field: bad_value}))

    def test_handoff_id_builder_rejects_internal_whitespace(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_id("bad id")

    def test_database_rejects_internal_whitespace_symbol_bypassing_builder(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            handoff_id = build_protective_exit_handoff_id(
                evidence["strategy_exit_close_reservation_id"]
            )
            payload = {
                "handoff_id": handoff_id,
                "parent_entry_client_order_id": evidence["parent_entry_client_order_id"],
                "position_episode_id": evidence["position_episode_id"],
                "prepared_at": _HANDOFF_EVIDENCE_ISO,
                "price_scale": evidence["price_scale"],
                "protective_stop_id": evidence["protective_stop_id"],
                "quantity_scale": evidence["quantity_scale"],
                "replacement_client_order_id": evidence["replacement_client_order_id"],
                "replacement_quantity_scaled": evidence["replacement_quantity_scaled"],
                "strategy_exit_close_reservation_id": evidence[
                    "strategy_exit_close_reservation_id"
                ],
                "strategy_id": evidence["strategy_id"],
                "superseded_close_reservation_id": evidence["protective_close_reservation_id"],
                "symbol": "SP Y",
                "target_broker_order_id": evidence["target_broker_order_id"],
                "target_client_order_id": evidence["target_client_order_id"],
                "target_limit_price_scaled": evidence["target_limit_price_scaled"],
                "target_order_type": evidence["target_order_type"],
                "target_stop_price_scaled": evidence["target_stop_price_scaled"],
                "target_time_in_force": evidence["target_time_in_force"],
            }
            canonical_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
            content_hash = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO protective_exit_handoffs (handoff_id, "
                    "strategy_exit_close_reservation_id, superseded_close_reservation_id, "
                    "protective_stop_id, position_episode_id, parent_entry_client_order_id, "
                    "strategy_id, symbol, quantity_scale, price_scale, "
                    "replacement_quantity_scaled, target_client_order_id, "
                    "target_broker_order_id, target_order_type, target_time_in_force, "
                    "target_stop_price_scaled, target_limit_price_scaled, "
                    "replacement_client_order_id, state, prepared_at, "
                    "canonical_json, content_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    "?, ?, ?, ?, ?, ?, 'PREPARED', ?, ?, ?)",
                    (
                        handoff_id,
                        evidence["strategy_exit_close_reservation_id"],
                        evidence["protective_close_reservation_id"],
                        evidence["protective_stop_id"],
                        evidence["position_episode_id"],
                        evidence["parent_entry_client_order_id"],
                        evidence["strategy_id"],
                        "SP Y",
                        evidence["quantity_scale"],
                        evidence["price_scale"],
                        evidence["replacement_quantity_scaled"],
                        evidence["target_client_order_id"],
                        evidence["target_broker_order_id"],
                        evidence["target_order_type"],
                        evidence["target_time_in_force"],
                        evidence["target_stop_price_scaled"],
                        evidence["target_limit_price_scaled"],
                        evidence["replacement_client_order_id"],
                        _HANDOFF_EVIDENCE_ISO,
                        canonical_json,
                        content_hash,
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_database_rejects_internal_whitespace_broker_identity_bypassing_builder(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_protective_exit_handoff_evidence(conn, suffix="1")
            handoff_id = build_protective_exit_handoff_id(
                evidence["strategy_exit_close_reservation_id"]
            )
            payload = {
                "handoff_id": handoff_id,
                "parent_entry_client_order_id": evidence["parent_entry_client_order_id"],
                "position_episode_id": evidence["position_episode_id"],
                "prepared_at": _HANDOFF_EVIDENCE_ISO,
                "price_scale": evidence["price_scale"],
                "protective_stop_id": evidence["protective_stop_id"],
                "quantity_scale": evidence["quantity_scale"],
                "replacement_client_order_id": evidence["replacement_client_order_id"],
                "replacement_quantity_scaled": evidence["replacement_quantity_scaled"],
                "strategy_exit_close_reservation_id": evidence[
                    "strategy_exit_close_reservation_id"
                ],
                "strategy_id": evidence["strategy_id"],
                "superseded_close_reservation_id": evidence["protective_close_reservation_id"],
                "symbol": evidence["symbol"],
                "target_broker_order_id": "broker bad",
                "target_client_order_id": evidence["target_client_order_id"],
                "target_limit_price_scaled": evidence["target_limit_price_scaled"],
                "target_order_type": evidence["target_order_type"],
                "target_stop_price_scaled": evidence["target_stop_price_scaled"],
                "target_time_in_force": evidence["target_time_in_force"],
            }
            canonical_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
            content_hash = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    "INSERT INTO protective_exit_handoffs (handoff_id, "
                    "strategy_exit_close_reservation_id, superseded_close_reservation_id, "
                    "protective_stop_id, position_episode_id, parent_entry_client_order_id, "
                    "strategy_id, symbol, quantity_scale, price_scale, "
                    "replacement_quantity_scaled, target_client_order_id, "
                    "target_broker_order_id, target_order_type, target_time_in_force, "
                    "target_stop_price_scaled, target_limit_price_scaled, "
                    "replacement_client_order_id, state, prepared_at, "
                    "canonical_json, content_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    "?, ?, ?, ?, ?, ?, 'PREPARED', ?, ?, ?)",
                    (
                        handoff_id,
                        evidence["strategy_exit_close_reservation_id"],
                        evidence["protective_close_reservation_id"],
                        evidence["protective_stop_id"],
                        evidence["position_episode_id"],
                        evidence["parent_entry_client_order_id"],
                        evidence["strategy_id"],
                        evidence["symbol"],
                        evidence["quantity_scale"],
                        evidence["price_scale"],
                        evidence["replacement_quantity_scaled"],
                        evidence["target_client_order_id"],
                        "broker bad",
                        evidence["target_order_type"],
                        evidence["target_time_in_force"],
                        evidence["target_stop_price_scaled"],
                        evidence["target_limit_price_scaled"],
                        evidence["replacement_client_order_id"],
                        _HANDOFF_EVIDENCE_ISO,
                        canonical_json,
                        content_hash,
                    ),
                )
            conn.rollback()
        finally:
            conn.close()


class TestBuildProtectiveExitHandoffId:
    def test_deterministic_for_same_reservation_id(self):
        assert build_protective_exit_handoff_id("cr-1") == build_protective_exit_handoff_id("cr-1")

    def test_differs_for_different_reservation_id(self):
        assert build_protective_exit_handoff_id("cr-1") != build_protective_exit_handoff_id("cr-2")

    def test_has_expected_prefix(self):
        assert build_protective_exit_handoff_id("cr-1").startswith("peh-")

    def test_rejects_empty_reservation_id(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_id("")

    def test_length_124_is_accepted_and_result_is_128(self):
        source_id = "x" * 124
        handoff_id = build_protective_exit_handoff_id(source_id)
        assert len(handoff_id) == 128
        assert handoff_id == f"peh-{source_id}"

    def test_length_125_is_rejected(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_id("x" * 125)

    def test_rejects_malformed_internal_whitespace(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_id("cr exit-1")

    def test_rejects_control_character(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_id("cr\x00exit-1")

    def test_rejection_does_not_mutate_module_state(self):
        before = build_protective_exit_handoff_id("cr-1")
        with pytest.raises(ValueError):
            build_protective_exit_handoff_id("x" * 125)
        with pytest.raises(ValueError):
            build_protective_exit_handoff_id("bad id")
        after = build_protective_exit_handoff_id("cr-1")
        assert before == after


class TestBuildProtectiveExitHandoffCanonicalContent:
    """`symbol` defaults to `"SPY"` (equity, config-resolved `"day"`) --
    Task 5C1 v4 remediation (all-five-strategy time-in-force authority)
    requires `target_time_in_force` to equal the committed
    `config/settings.yaml`-resolved expected value for `symbol`, so every
    test in this class exercises a real, production-symbol-config-mapped
    resolution rather than an arbitrary unmapped placeholder."""

    def _kwargs(self, **overrides):
        base = dict(
            handoff_id="peh-cr-exit-1",
            strategy_exit_close_reservation_id="cr-exit-1",
            superseded_close_reservation_id="cr-stop-1",
            protective_stop_id="ps-1",
            position_episode_id="pe-1",
            parent_entry_client_order_id="tb-entry-1",
            strategy_id="strategy",
            symbol="SPY",
            quantity_scale=0,
            price_scale=2,
            replacement_quantity_scaled=100,
            target_client_order_id="tb-target-1",
            target_broker_order_id="broker-target-1",
            target_order_type="stop",
            target_time_in_force="day",
            target_stop_price_scaled=2000,
            target_limit_price_scaled=None,
            replacement_client_order_id="tb-replacement-1",
            prepared_at=_HANDOFF_EVIDENCE_ISO,
        )
        base.update(overrides)
        return base

    def test_returns_valid_json_and_64_char_hash(self):
        canonical_json, content_hash = build_protective_exit_handoff_canonical_content(
            **self._kwargs()
        )
        assert json.loads(canonical_json)["handoff_id"] == "peh-cr-exit-1"
        assert len(content_hash) == 64

    def test_deterministic_for_same_inputs(self):
        first = build_protective_exit_handoff_canonical_content(**self._kwargs())
        second = build_protective_exit_handoff_canonical_content(**self._kwargs())
        assert first == second

    def test_differs_when_any_bound_field_changes(self):
        baseline = build_protective_exit_handoff_canonical_content(**self._kwargs())
        changed = build_protective_exit_handoff_canonical_content(
            **self._kwargs(replacement_quantity_scaled=101)
        )
        assert baseline != changed

    def test_rejects_mismatched_handoff_id(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(**self._kwargs(handoff_id="peh-wrong"))

    def test_rejects_equal_strategy_exit_and_superseded_ids(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(superseded_close_reservation_id="cr-exit-1")
            )

    def test_rejects_equal_target_and_replacement_ids(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(replacement_client_order_id="tb-target-1")
            )

    def test_rejects_non_positive_quantity(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(replacement_quantity_scaled=0)
            )

    def test_rejects_boolean_quantity(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(replacement_quantity_scaled=True)
            )

    @pytest.mark.parametrize("field", ["quantity_scale", "price_scale"])
    def test_rejects_scale_above_schema_limit(self, field):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(**self._kwargs(**{field: 9}))

    def test_rejects_noncanonical_prepared_at(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(prepared_at="2026-08-09 00:00:00+00:00")
            )

    def test_rejects_unknown_target_order_type(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(target_order_type="market")
            )

    def test_rejects_gtc_target_time_in_force_for_equity_symbol(self):
        """Task 5C1 v4 remediation: SPY's config-resolved market_type is
        'equity' -> expected 'day' -- a 'gtc' target_time_in_force must be
        rejected even though 'gtc' is otherwise a supported value (for
        crypto)."""
        with pytest.raises(Phase8ExecutionSchemaTimeInForceAuthorityError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(target_time_in_force="gtc")
            )

    def test_rejects_day_target_time_in_force_for_crypto_symbol(self):
        """Task 5C1 v4 remediation: BTC/USD's config-resolved market_type is
        'crypto' -> expected 'gtc' -- Alpaca crypto rejects DAY, so a 'day'
        target_time_in_force must be rejected even for an otherwise
        well-formed STOP_LIMIT target."""
        with pytest.raises(Phase8ExecutionSchemaTimeInForceAuthorityError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(
                    symbol="BTC/USD",
                    target_order_type="stop_limit",
                    target_time_in_force="day",
                    target_limit_price_scaled=1900,
                )
            )

    def test_rejects_plain_stop_for_crypto_gtc_target(self):
        """Task 5C1 v4 remediation: Alpaca crypto has no plain STOP order
        type -- a 'gtc' (crypto) target must be 'stop_limit'."""
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(
                    symbol="BTC/USD", target_order_type="stop", target_time_in_force="gtc"
                )
            )

    def test_accepts_stop_limit_gtc_for_crypto_symbol(self):
        canonical_json, content_hash = build_protective_exit_handoff_canonical_content(
            **self._kwargs(
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                target_limit_price_scaled=1900,
            )
        )
        payload = json.loads(canonical_json)
        assert payload["target_time_in_force"] == "gtc"
        assert payload["symbol"] == "BTC/USD"
        assert len(content_hash) == 64

    def test_rejects_unknown_symbol(self):
        """A symbol absent from config/settings.yaml has no market_type
        mapping -- fails closed rather than silently accepting any
        caller-supplied target_time_in_force."""
        with pytest.raises(Phase8ExecutionSchemaTimeInForceAuthorityError):
            build_protective_exit_handoff_canonical_content(**self._kwargs(symbol="NOPE"))

    def test_rejects_config_load_failure(self, tmp_path):
        missing_config_dir = tmp_path / "no-such-config-dir"
        with pytest.raises(Phase8ExecutionSchemaTimeInForceAuthorityError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(config_dir=missing_config_dir)
            )

    def test_rejects_duplicated_symbol_config_evidence(self, tmp_path):
        config_dir = _write_settings_yaml(
            tmp_path,
            "  - symbol: SPY\n    market_type: equity\n"
            "  - symbol: SPY\n    market_type: crypto\n",
        )
        with pytest.raises(Phase8ExecutionSchemaTimeInForceAuthorityError):
            build_protective_exit_handoff_canonical_content(**self._kwargs(config_dir=config_dir))

    def test_rejects_malformed_market_type_config_evidence(self, tmp_path):
        config_dir = _write_settings_yaml(tmp_path, "  - symbol: SPY\n    market_type: futures\n")
        with pytest.raises(Phase8ExecutionSchemaTimeInForceAuthorityError):
            build_protective_exit_handoff_canonical_content(**self._kwargs(config_dir=config_dir))

    def test_rejects_non_positive_target_stop_price_scaled(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(target_stop_price_scaled=0)
            )

    def test_rejects_boolean_target_stop_price_scaled(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(target_stop_price_scaled=True)
            )

    def test_rejects_target_stop_price_scaled_above_injective_limit(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(target_stop_price_scaled=4_503_599_627_370_496)
            )

    def test_rejects_limit_price_present_for_stop_order_type(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(target_order_type="stop", target_limit_price_scaled=1900)
            )

    def test_rejects_missing_limit_price_for_stop_limit_order_type(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(target_order_type="stop_limit", target_limit_price_scaled=None)
            )

    def test_rejects_non_positive_limit_price_for_stop_limit_order_type(self):
        with pytest.raises(ValueError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(target_order_type="stop_limit", target_limit_price_scaled=0)
            )

    def test_accepts_stop_limit_shape(self):
        canonical_json, content_hash = build_protective_exit_handoff_canonical_content(
            **self._kwargs(
                symbol="BTC/USD",
                target_order_type="stop_limit",
                target_time_in_force="gtc",
                target_limit_price_scaled=1900,
            )
        )
        payload = json.loads(canonical_json)
        assert payload["target_order_type"] == "stop_limit"
        assert payload["target_limit_price_scaled"] == 1900
        assert len(content_hash) == 64

    def test_rejects_stop_limit_target_order_type_for_equity_symbol(self):
        """Independent-review remediation (Finding 1): the config-order-type
        authority check must be bidirectional -- prior to this fix, only the
        crypto-side ('gtc' + 'stop') direction was rejected, silently
        accepting an equity ('day') symbol's target snapshot claiming
        'stop_limit' (SPY's config-resolved market_type is 'equity' ->
        expected 'stop') even though 'stop_limit' is otherwise a supported
        value (for crypto)."""
        with pytest.raises(Phase8ExecutionSchemaOrderTypeAuthorityError):
            build_protective_exit_handoff_canonical_content(
                **self._kwargs(target_order_type="stop_limit", target_limit_price_scaled=1900)
            )

    def test_differs_when_target_stop_price_scaled_changes(self):
        baseline = build_protective_exit_handoff_canonical_content(**self._kwargs())
        changed = build_protective_exit_handoff_canonical_content(
            **self._kwargs(target_stop_price_scaled=2001)
        )
        assert baseline != changed


class TestBuildProtectiveExitReconciliationContent:
    def test_returns_valid_json_with_both_replacement_fields_present(self):
        content = build_protective_exit_reconciliation_content(
            reason="confirmed",
            target_client_order_id="tb-target-1",
            target_status="canceled",
            replacement_client_order_id="tb-replacement-1",
            replacement_status="submitted",
        )
        payload = json.loads(content)
        assert payload["reason"] == "confirmed"
        assert payload["replacement_client_order_id"] == "tb-replacement-1"

    def test_returns_valid_json_with_replacement_fields_absent(self):
        content = build_protective_exit_reconciliation_content(
            reason="filled instead",
            target_client_order_id="tb-target-1",
            target_status="filled",
        )
        payload = json.loads(content)
        assert payload["replacement_client_order_id"] is None
        assert payload["replacement_status"] is None

    def test_rejects_only_one_of_the_paired_replacement_fields(self):
        with pytest.raises(ValueError):
            build_protective_exit_reconciliation_content(
                reason="ambiguous",
                target_client_order_id="tb-target-1",
                target_status="submitted",
                replacement_client_order_id="tb-replacement-1",
            )

    def test_deterministic_for_same_inputs(self):
        kwargs = dict(
            reason="confirmed",
            target_client_order_id="tb-target-1",
            target_status="canceled",
            replacement_client_order_id="tb-replacement-1",
            replacement_status="submitted",
        )
        assert build_protective_exit_reconciliation_content(
            **kwargs
        ) == build_protective_exit_reconciliation_content(**kwargs)


def test_v4_python_dash_o_regression(tmp_path):
    """No bare `assert` in production code -- proves every fail-closed check
    in the v4 migration remains active under `python -O` (assertions
    stripped)."""
    db_path = tmp_path / "phase8_v4_optimized.sqlite3"
    repo_root = Path(__file__).resolve().parents[1]
    script = textwrap.dedent(f"""
        from datetime import UTC, datetime
        from pathlib import Path
        from tradebot.core.sqlite_util import open_connection
        from tradebot.execution.admission import phase7d_schema
        from tradebot.execution.admission import phase7e_admission_verdict_schema
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.phase8_execution_schema import (
            migrate_phase8_execution_schema,
            migrate_phase8_execution_schema_v2,
            migrate_phase8_execution_schema_v3,
            migrate_phase8_execution_schema_v4,
            )
        import tradebot.execution.admission.phase8_execution_schema as phase8_module

        from tradebot.execution.admission.schema import init_schema

        expected_source = (Path(r"{repo_root}") / "src").resolve()
        imported_source = Path(phase8_module.__file__).resolve()
        if not imported_source.is_relative_to(expected_source):
            raise SystemExit(
                f"optimized child imported {{imported_source}}, expected {{expected_source}}"
            )

        conn = open_connection(Path(r"{db_path}"))
        init_schema(conn)
        conn.commit()
        migrate_phase7b_schema(conn)
        phase7d_schema.migrate_phase7d_schema(conn)
        phase7d_schema.migrate_phase7d_schema_v2(conn)
        phase7d_schema.migrate_phase7d_schema_v3(conn)
        phase7d_schema.migrate_phase7d_schema_v4(conn)
        phase7d_schema.migrate_phase7d_schema_v5(conn)
        phase7d_schema.migrate_phase7d_schema_v6(conn)
        phase7d_schema.migrate_phase7d_schema_v7(conn)
        migrate_phase7b_schema(conn)
        phase7e_admission_verdict_schema.migrate_phase7e_schema(conn)
        phase7e_admission_verdict_schema.migrate_phase7e_schema_v2(conn)
        phase7e_admission_verdict_schema.migrate_phase7e_schema_v3(conn)
        migrate_phase8_execution_schema(conn, now=datetime(2026, 8, 9, tzinfo=UTC))
        migrate_phase8_execution_schema_v2(conn)
        migrate_phase8_execution_schema_v3(conn)

        first = migrate_phase8_execution_schema_v4(conn)
        if first != "APPLIED":
            raise SystemExit(f"expected APPLIED, got {{first!r}}")
        second = migrate_phase8_execution_schema_v4(conn)
        if second != "NOOP_ALREADY_APPLIED":
            raise SystemExit(f"expected NOOP_ALREADY_APPLIED, got {{second!r}}")

        conn.execute("UPDATE schema_migrations SET migration_checksum='x' "
                     "WHERE migration_version='phase_8_execution_v4'")
        conn.commit()
        try:
            migrate_phase8_execution_schema_v4(conn)
            raise SystemExit("expected Phase8ExecutionSchemaDriftError")
        except SystemExit:
            raise
        except Exception as exc:
            if type(exc).__name__ != "Phase8ExecutionSchemaDriftError":
                raise SystemExit(f"expected Phase8ExecutionSchemaDriftError, got {{exc!r}}")
        conn.close()

        # Important 1/2: the reproduced CONFIRMED mutation attack and the
        # two real-handler AMBIGUOUS projections must remain fail-closed
        # (or, for AMBIGUOUS, correctly accepted) even with Python-level
        # `assert` stripped -- every check above is raw-SQL trigger logic,
        # never a Python `assert`.
        import sqlite3 as _sqlite3
        import test_phase8_execution_schema as t

        # `_migrated_connection` always opens a fixed `phase8.sqlite3`
        # filename inside its given directory (ignoring any `name`
        # argument) -- each independent connection below therefore needs
        # its own subdirectory, not merely a distinct filename.
        attack_dir = Path(r"{tmp_path}") / "dash_o_attack"
        attack_dir.mkdir()
        attack_conn = t._v4_prerequisite_connection(attack_dir)
        migrate_phase8_execution_schema_v4(attack_conn)
        evidence = t._seed_protective_exit_handoff_evidence(attack_conn, suffix="1")
        handoff_id = t._insert_matching_handoff(attack_conn, evidence)
        attack_conn.commit()
        attack_conn.execute("BEGIN IMMEDIATE")
        attack_conn.execute(
            "UPDATE orders SET status='canceled' WHERE client_order_id=?",
            (evidence["target_client_order_id"],),
        )
        attack_conn.execute(
            "UPDATE orders SET status='submitted', broker_order_id=?, "
            "order_type='limit', time_in_force='gtc', limit_price=999 "
            "WHERE client_order_id=?",
            (evidence["target_broker_order_id"], evidence["replacement_client_order_id"]),
        )
        attack_conn.execute(
            "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0 "
            "WHERE protective_stop_id=?",
            (evidence["protective_stop_id"],),
        )
        attack_conn.execute(
            "UPDATE close_reservations SET state='SUBMITTED' WHERE close_reservation_id=?",
            (evidence["strategy_exit_close_reservation_id"],),
        )
        reconciliation_json = t.build_protective_exit_reconciliation_content(
            reason="handler observed outcome",
            target_client_order_id=evidence["target_client_order_id"],
            target_status="canceled",
            replacement_client_order_id=evidence["replacement_client_order_id"],
            replacement_status="submitted",
        )
        try:
            attack_conn.execute(
                "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            raise SystemExit("expected the reused-broker-id/LIMIT GTC mutation to be rejected")
        except SystemExit:
            raise
        except _sqlite3.IntegrityError:
            pass
        attack_conn.rollback()
        row = attack_conn.execute(
            "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
        ).fetchone()
        if row["state"] != "PREPARED":
            raise SystemExit(f"expected the handoff to remain PREPARED, got {{row['state']!r}}")
        attack_conn.close()

        # Important 1: the target order and its protective stop mutated
        # together, in lockstep, to stop price 999.99 (scaled 99999) after
        # PREPARED -- must reject for both CONFIRMED and ABORTED, even with
        # `assert` stripped.
        for outcome in ("CONFIRMED", "ABORTED"):
            price_dir = Path(r"{tmp_path}") / f"dash_o_price_{{outcome}}"
            price_dir.mkdir()
            price_conn = t._v4_prerequisite_connection(price_dir)
            migrate_phase8_execution_schema_v4(price_conn)
            evidence = t._seed_protective_exit_handoff_evidence(price_conn, suffix="1")
            handoff_id = t._insert_matching_handoff(price_conn, evidence)
            price_conn.commit()
            price_conn.execute("BEGIN IMMEDIATE")
            price_conn.execute(
                "UPDATE orders SET stop_price=999.99 WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            price_conn.execute(
                "UPDATE protective_stops SET stop_price=99999 WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            )
            if outcome == "CONFIRMED":
                t.TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(
                    price_conn, evidence
                )
                reconciliation_json = t.build_protective_exit_reconciliation_content(
                    reason="handler observed outcome",
                    target_client_order_id=evidence["target_client_order_id"],
                    target_status="canceled",
                    replacement_client_order_id=evidence["replacement_client_order_id"],
                    replacement_status="submitted",
                )
            else:
                reconciliation_json = t.build_protective_exit_reconciliation_content(
                    reason="handler observed outcome",
                    target_client_order_id=evidence["target_client_order_id"],
                    target_status="submitted",
                )
            try:
                price_conn.execute(
                    "UPDATE protective_exit_handoffs SET state=?, "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (outcome, reconciliation_json, handoff_id),
                )
                raise SystemExit(f"expected the mutated stop-price snapshot to reject {{outcome}}")
            except SystemExit:
                raise
            except _sqlite3.IntegrityError:
                pass
            price_conn.rollback()
            row = price_conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            if row["state"] != "PREPARED":
                raise SystemExit(
                    f"expected the handoff to remain PREPARED for {{outcome}}, got "
                    f"{{row['state']!r}}"
                )
            price_conn.close()

        # Important 1: FILLED_INSTEAD must reject a target mutated to a
        # MARKET GTC order with a NULL stop price and a different broker
        # id, even with otherwise complete fabricated fill/close/stop/
        # episode accounting, even with `assert` stripped.
        filled_dir = Path(r"{tmp_path}") / "dash_o_filled_instead"
        filled_dir.mkdir()
        filled_conn = t._v4_prerequisite_connection(filled_dir)
        migrate_phase8_execution_schema_v4(filled_conn)
        evidence = t._seed_protective_exit_handoff_evidence(filled_conn, suffix="1")
        handoff_id = t._insert_matching_handoff(filled_conn, evidence)
        filled_conn.commit()
        filled_conn.execute("BEGIN IMMEDIATE")
        t.TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
            filled_conn, evidence
        )
        filled_conn.execute(
            "UPDATE orders SET order_type='market', time_in_force='gtc', "
            "stop_price=NULL, broker_order_id=? WHERE client_order_id=?",
            (
                f"broker-forged-{{evidence['target_client_order_id']}}",
                evidence["target_client_order_id"],
            ),
        )
        reconciliation_json = t.build_protective_exit_reconciliation_content(
            reason="handler observed outcome",
            target_client_order_id=evidence["target_client_order_id"],
            target_status="filled",
        )
        try:
            filled_conn.execute(
                "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            raise SystemExit("expected the mutated MARKET GTC target shape to be rejected")
        except SystemExit:
            raise
        except _sqlite3.IntegrityError:
            pass
        filled_conn.rollback()
        row = filled_conn.execute(
            "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
        ).fetchone()
        if row["state"] != "PREPARED":
            raise SystemExit(f"expected the handoff to remain PREPARED, got {{row['state']!r}}")
        filled_conn.close()

        # Task 5C1 v4 remediation 5: the exact reproduced accepted attack
        # -- target average -1, sole fill wrong symbol, BUY side, quantity
        # 0.01, price -5, otherwise fabricated complete close/stop/episode
        # accounting -- must reject even with `assert` stripped.
        fill_authority_dir = Path(r"{tmp_path}") / "dash_o_filled_instead_fill_authority"
        fill_authority_dir.mkdir()
        fill_authority_conn = t._v4_prerequisite_connection(fill_authority_dir)
        migrate_phase8_execution_schema_v4(fill_authority_conn)
        evidence = t._seed_protective_exit_handoff_evidence(fill_authority_conn, suffix="1")
        handoff_id = t._insert_matching_handoff(fill_authority_conn, evidence)
        fill_authority_conn.commit()
        fill_authority_conn.execute("BEGIN IMMEDIATE")
        fill_authority_cls = t.TestProtectiveExitHandoffsFilledInsteadFillAuthority
        fill_authority_cls._mark_filled_instead_evidence_except_fills(
            fill_authority_conn, evidence, filled_avg_price=-1.0
        )
        fill_authority_cls._insert_fill(
            fill_authority_conn,
            evidence,
            fill_suffix="1",
            quantity=0.01,
            price=-5.0,
            symbol="QQQ",
            side="buy",
        )
        reconciliation_json = t.build_protective_exit_reconciliation_content(
            reason="handler observed outcome",
            target_client_order_id=evidence["target_client_order_id"],
            target_status="filled",
        )
        try:
            fill_authority_conn.execute(
                "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            raise SystemExit("expected the forged fill economics to be rejected")
        except SystemExit:
            raise
        except _sqlite3.IntegrityError:
            pass
        fill_authority_conn.rollback()
        row = fill_authority_conn.execute(
            "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
        ).fetchone()
        if row["state"] != "PREPARED":
            raise SystemExit(f"expected the handoff to remain PREPARED, got {{row['state']!r}}")
        fill_authority_conn.close()

        # Important 2: a truthful reconciliation JSON claiming the
        # untouched, broker-less local pending_submit replacement is not
        # handler-observed ambiguity -- must reject even with `assert`
        # stripped.
        truthful_dir = Path(r"{tmp_path}") / "dash_o_ambiguous_truthful_pending"
        truthful_dir.mkdir()
        truthful_conn = t._v4_prerequisite_connection(truthful_dir)
        migrate_phase8_execution_schema_v4(truthful_conn)
        evidence = t._seed_protective_exit_handoff_evidence(truthful_conn, suffix="1")
        handoff_id = t._insert_matching_handoff(truthful_conn, evidence)
        truthful_conn.commit()
        truthful_conn.execute("BEGIN IMMEDIATE")
        reconciliation_json = t.build_protective_exit_reconciliation_content(
            reason="replacement_identity_conflict",
            target_client_order_id=evidence["target_client_order_id"],
            target_status="submitted",
            replacement_client_order_id=evidence["replacement_client_order_id"],
            replacement_status="pending_submit",
        )
        try:
            truthful_conn.execute(
                "UPDATE protective_exit_handoffs SET state='AMBIGUOUS', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            raise SystemExit("expected the truthful untouched pending replacement to reject")
        except SystemExit:
            raise
        except _sqlite3.IntegrityError:
            pass
        truthful_conn.rollback()
        row = truthful_conn.execute(
            "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
        ).fetchone()
        if row["state"] != "PREPARED":
            raise SystemExit(f"expected the handoff to remain PREPARED, got {{row['state']!r}}")
        truthful_conn.close()

        for target_status in ("submitted", "filled"):
            ambiguous_dir = Path(r"{tmp_path}") / f"dash_o_ambiguous_{{target_status}}"
            ambiguous_dir.mkdir()
            ambiguous_conn = t._v4_prerequisite_connection(ambiguous_dir)
            migrate_phase8_execution_schema_v4(ambiguous_conn)
            evidence = t._seed_protective_exit_handoff_evidence(ambiguous_conn, suffix="1")
            handoff_id = t._insert_matching_handoff(ambiguous_conn, evidence)
            ambiguous_conn.commit()
            ambiguous_conn.execute("BEGIN IMMEDIATE")
            t.TestProtectiveExitHandoffsOutcomeTransition._mark_ambiguous_evidence(
                ambiguous_conn, evidence, target_status=target_status
            )
            reconciliation_json = t.build_protective_exit_reconciliation_content(
                reason="replacement_identity_conflict",
                target_client_order_id=evidence["target_client_order_id"],
                target_status=target_status,
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            ambiguous_conn.execute(
                "UPDATE protective_exit_handoffs SET state='AMBIGUOUS', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            ambiguous_conn.commit()
            row = ambiguous_conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            if row["state"] != "AMBIGUOUS":
                raise SystemExit(
                    f"expected AMBIGUOUS for target_status={{target_status!r}}, "
                    f"got {{row['state']!r}}"
                )
            ambiguous_conn.close()

        print("OK")
    """)
    child_env = os.environ.copy()
    child_env["PYTHONPATH"] = str(repo_root / "src") + os.pathsep + str(repo_root / "tests")
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        cwd=repo_root,
        env=child_env,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


def test_v4_time_in_force_authority_python_dash_o_regression(tmp_path):
    """Task 5C1 v4 remediation: proves the config-authenticated
    all-five-strategy time-in-force authority (both the Python builder's
    own guard and the raw-SQL trigger's connection-local UDF-backed check)
    remains fully fail-closed with Python-level `assert` stripped -- the
    BTC/USD STOP_LIMIT GTC positive still applies, and the BTC DAY,
    BTC plain STOP, and equity GTC negatives still reject."""
    repo_root = Path(__file__).resolve().parents[1]
    script = textwrap.dedent(f"""
        import sqlite3
        from pathlib import Path as _Path
        import test_phase8_execution_schema as t

        conn = t._v4_prerequisite_connection(_Path(r"{tmp_path}") / "positive")
        t.migrate_phase8_execution_schema_v4(conn)
        conn.execute("BEGIN IMMEDIATE")
        evidence = t._seed_protective_exit_handoff_evidence(
            conn,
            suffix="btc1",
            strategy_id="btc_mean_reversion",
            symbol="BTC/USD",
            target_order_type="stop_limit",
            target_limit_price=19.5,
            target_time_in_force="gtc",
        )
        handoff_id = t._insert_matching_handoff(conn, evidence)
        conn.commit()
        row = conn.execute(
            "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
        ).fetchone()
        if row["state"] != "PREPARED":
            raise SystemExit(f"expected BTC/USD PREPARED, got {{row['state']!r}}")
        conn.close()

        for negative_suffix, kwargs in (
            ("btcday", dict(
                strategy_id="btc_mean_reversion", symbol="BTC/USD",
                target_order_type="stop", target_time_in_force="day",
            )),
            ("btcstop", dict(
                strategy_id="btc_mean_reversion", symbol="BTC/USD",
                target_order_type="stop", target_time_in_force="gtc",
            )),
            ("eqgtc", dict(
                target_order_type="stop_limit", target_limit_price=19.5,
                target_time_in_force="gtc",
            )),
        ):
            neg_dir = _Path(r"{tmp_path}") / f"negative-{{negative_suffix}}"
            neg_dir.mkdir()
            neg_conn = t._v4_prerequisite_connection(neg_dir)
            t.migrate_phase8_execution_schema_v4(neg_conn)
            neg_conn.execute("BEGIN IMMEDIATE")
            neg_evidence = t._seed_protective_exit_handoff_evidence(
                neg_conn, suffix=negative_suffix, **kwargs
            )
            try:
                t._insert_handoff_row_bypassing_builder(neg_conn, neg_evidence)
                raise SystemExit(f"expected {{negative_suffix}} to be rejected")
            except SystemExit:
                raise
            except sqlite3.IntegrityError:
                pass
            neg_conn.rollback()
            neg_conn.close()

        print("OK")
    """)
    child_env = os.environ.copy()
    child_env["PYTHONPATH"] = str(repo_root / "src") + os.pathsep + str(repo_root / "tests")
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        cwd=repo_root,
        env=child_env,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


# ---------------------------------------------------------------------------
# Task 1B RED suite: standalone v5 (`executable_entry_protective_specs`) and
# v6 (`oto_expected_child_protective_limits`) schema/economics authority.
#
# None of the v5/v6 production symbols referenced below
# (`compute_protective_stop_limit_price_scaled`,
# `build_execution_policy_canonical_content`,
# `build_execution_policy_canonical_content_from_persisted`,
# `Phase8ExecutionSchemaConfigPolicyError`, `migrate_phase8_execution_schema_v5`,
# `verify_v5_schema_authority`, `Phase8ExecutionSchemaV5PrerequisiteError`,
# `build_executable_entry_protective_spec_id`,
# `build_executable_entry_protective_spec_canonical_content`,
# `migrate_phase8_execution_schema_v6`, `verify_v6_schema_authority`,
# `Phase8ExecutionSchemaV6PrerequisiteError`, `compute_owned_schema_fingerprint_v6`,
# `resolve_expected_entry_execution_terms`, `_insert_matching_v6_companion`,
# `EXECUTION_POLICY_HASH_SCHEMA_VERSION`, `MIGRATION_VERSION_V5`,
# `MIGRATION_VERSION_V6`, `_V6_OWNED_TABLE_NAME`, `_V6_OWNED_TRIGGER_NAMES`)
# exist yet in `phase8_execution_schema.py` or `store.py`. Every reference
# below is a bare name, never imported at module scope, so a missing symbol
# raises NameError/AttributeError only when the specific test executes --
# collection of this module, and every existing v1-v4 test in it, is
# unaffected.
# ---------------------------------------------------------------------------

_V5_POLICY_BUFFER_BPS = 50
_V5_CONFIG_POLICY_SCHEMA_VERSION = 1
_V5_LOCAL_COLUMNS = (
    "spec_id",
    "trigger_key",
    "verdict_id",
    "verdict_hash",
    "entry_reservation_id",
    "contingent_authorization_id",
    "parent_client_order_id",
    "canonical_identity",
    "strategy_id",
    "symbol",
    "quantity_scale",
    "price_scale",
    "entry_quantity_scaled",
    "entry_limit_price_scaled",
    "protective_stop_price_scaled",
    "entry_time_in_force",
    "protective_order_type",
    "protective_limit_price_scaled",
    "policy_buffer_bps",
    "config_policy_schema_version",
    "config_policy_hash",
    "canonical_json",
    "spec_hash",
    "created_at",
)
_V5_REFERENCED_GRAPH_MUTATIONS = (
    ("triggers", "trigger_key"),
    ("admission_verdicts", "verdict_id"),
    ("admission_verdicts", "verdict_hash"),
    ("entry_reservations", "entry_reservation_id"),
    ("entry_reservations", "strategy_id"),
    ("entry_reservations", "symbol"),
    ("contingent_protective_authorizations", "contingent_authorization_id"),
    ("contingent_protective_authorizations", "strategy_id"),
    ("contingent_protective_authorizations", "symbol"),
    ("orders", "client_order_id"),
    ("orders", "strategy_id"),
    ("orders", "symbol"),
    ("orders", "order_type"),
    ("orders", "time_in_force"),
    ("orders", "quantity"),
    ("orders", "limit_price"),
)


def _v6_prerequisite_connection(tmp_path, name: str = "phase8_v6.sqlite3"):
    conn = _v4_prerequisite_connection(tmp_path, name)
    migrate_phase8_execution_schema_v4(conn)
    migrate_phase8_execution_schema_v5(conn)
    return conn


def _insert_matching_v5_spec(conn, evidence, *, spec_id: str | None = None) -> str:
    """Inserts a v5 `executable_entry_protective_specs` row matching
    `evidence` (from `_seed_admission_evidence`) via the real v5 canonical
    builders -- never a hand-built `canonical_json`. Crypto evidence gets a
    `stop_limit` protective child computed through the real economics
    function; every other symbol gets a plain `stop` child, mirroring
    `resolve_entry_execution_terms`'s own equity/crypto split."""
    entry_time_in_force, protective_order_type = "day", "stop"
    protective_stop_price_scaled = 2000
    entry_limit_price_scaled = 2500
    protective_limit_price_scaled = None
    if evidence["symbol"] == "BTC/USD":
        entry_time_in_force, protective_order_type = "gtc", "stop_limit"
        protective_limit_price_scaled = compute_protective_stop_limit_price_scaled(
            protective_stop_price_scaled, _V5_POLICY_BUFFER_BPS
        )
    spec_id = spec_id or build_executable_entry_protective_spec_id(evidence["trigger_key"])
    canonical_json, spec_hash = build_executable_entry_protective_spec_canonical_content(
        spec_id=spec_id,
        trigger_key=evidence["trigger_key"],
        verdict_id=evidence["verdict_id"],
        verdict_hash=evidence["verdict_hash"],
        entry_reservation_id=evidence["entry_reservation_id"],
        contingent_authorization_id=evidence["contingent_authorization_id"],
        parent_client_order_id=evidence["parent_client_order_id"],
        canonical_identity=evidence["canonical_identity"],
        strategy_id=evidence["strategy_id"],
        symbol=evidence["symbol"],
        quantity_scale=evidence["quantity_scale"],
        price_scale=evidence["price_scale"],
        entry_quantity_scaled=100,
        entry_limit_price_scaled=entry_limit_price_scaled,
        protective_stop_price_scaled=protective_stop_price_scaled,
        entry_time_in_force=entry_time_in_force,
        protective_order_type=protective_order_type,
        protective_limit_price_scaled=protective_limit_price_scaled,
        policy_buffer_bps=_V5_POLICY_BUFFER_BPS,
        config_policy_schema_version=_V5_CONFIG_POLICY_SCHEMA_VERSION,
        config_policy_hash=build_execution_policy_canonical_content_from_persisted(
            _V5_POLICY_BUFFER_BPS, _V5_CONFIG_POLICY_SCHEMA_VERSION
        )[1],
        created_at=_ADMISSION_EVIDENCE_ISO,
    )
    conn.execute(
        "INSERT INTO executable_entry_protective_specs ("
        "spec_id, trigger_key, verdict_id, verdict_hash, entry_reservation_id, "
        "contingent_authorization_id, parent_client_order_id, canonical_identity, "
        "strategy_id, symbol, quantity_scale, price_scale, entry_quantity_scaled, "
        "entry_limit_price_scaled, protective_stop_price_scaled, entry_time_in_force, "
        "protective_order_type, protective_limit_price_scaled, policy_buffer_bps, "
        "config_policy_schema_version, config_policy_hash, canonical_json, spec_hash, "
        "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 100, ?, ?, ?, ?, ?, "
        "?, ?, ?, ?, ?, ?)",
        (
            spec_id,
            evidence["trigger_key"],
            evidence["verdict_id"],
            evidence["verdict_hash"],
            evidence["entry_reservation_id"],
            evidence["contingent_authorization_id"],
            evidence["parent_client_order_id"],
            evidence["canonical_identity"],
            evidence["strategy_id"],
            evidence["symbol"],
            evidence["quantity_scale"],
            evidence["price_scale"],
            entry_limit_price_scaled,
            protective_stop_price_scaled,
            entry_time_in_force,
            protective_order_type,
            protective_limit_price_scaled,
            _V5_POLICY_BUFFER_BPS,
            _V5_CONFIG_POLICY_SCHEMA_VERSION,
            build_execution_policy_canonical_content_from_persisted(
                _V5_POLICY_BUFFER_BPS, _V5_CONFIG_POLICY_SCHEMA_VERSION
            )[1],
            canonical_json,
            spec_hash,
            _ADMISSION_EVIDENCE_ISO,
        ),
    )
    return spec_id


def _insert_matching_v6_companion(
    conn,
    real_parent_client_order_id: str,
    parent_client_order_id: str,
    expected_child_spec_id: str,
    protective_order_type: str,
    protective_limit_price_scaled: int | None,
) -> None:
    """Inserts one matching `oto_expected_children` row (Phase 7-owned, sealed --
    never seeded elsewhere in this file) plus its `oto_expected_child_protective_limits`
    companion. The `oto_expected_children` row is always built from the real, already-inserted v5
    `executable_entry_protective_specs` row for `real_parent_client_order_id` -- never from the
    possibly-tampered `parent_client_order_id` argument the v6 companion row itself is inserted
    with -- so a hostile-mismatch test that passes a tampered `parent_client_order_id` (or
    `expected_child_spec_id`/`protective_order_type`/`protective_limit_price_scaled`) only ever
    desyncs the v6 row itself, exactly one field at a time, rather than crashing this helper's own
    OEC-seeding lookup."""
    xep = conn.execute(
        "SELECT * FROM executable_entry_protective_specs WHERE parent_client_order_id=?",
        (real_parent_client_order_id,),
    ).fetchone()
    conn.execute(
        "INSERT INTO oto_expected_children ("
        "expected_child_spec_id, parent_client_order_id, contingent_authorization_id, "
        "symbol, side, max_quantity, quantity_scale, stop_price, price_scale, "
        "order_type, time_in_force, created_at"
        ") VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, ?, ?, ?, ?)",
        (
            xep["spec_id"],
            real_parent_client_order_id,
            xep["contingent_authorization_id"],
            xep["symbol"],
            xep["entry_quantity_scaled"],
            xep["quantity_scale"],
            xep["protective_stop_price_scaled"],
            xep["price_scale"],
            xep["protective_order_type"],
            xep["entry_time_in_force"],
            _ADMISSION_EVIDENCE_ISO,
        ),
    )
    conn.execute(
        "INSERT INTO oto_expected_child_protective_limits ("
        "expected_child_spec_id, parent_client_order_id, protective_order_type, limit_price"
        ") VALUES (?, ?, ?, ?)",
        (
            expected_child_spec_id,
            parent_client_order_id,
            protective_order_type,
            protective_limit_price_scaled,
        ),
    )


def _mutate_referenced_value_bypassing_immutability(conn, table: str, column: str, value) -> None:
    """Drops `table`'s own triggers, raw-UPDATEs `column` on its single seeded
    row, then restores every dropped trigger from its captured `sqlite_master`
    DDL text -- the hostile-raw-SQL seam Task 1B's referenced-graph-mutation
    matrix uses to desynchronize one upstream value without disturbing that
    table's own schema shape for any later assertion in the same test."""
    trigger_ddl = [
        row["sql"]
        for row in conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND tbl_name=? AND sql IS NOT NULL",
            (table,),
        ).fetchall()
    ]
    for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name=?", (table,)
    ).fetchall():
        conn.execute(f'DROP TRIGGER "{row["name"]}"')
    # `column` is sometimes the referenced table's own primary key (e.g.
    # triggers.trigger_key, orders.client_order_id), which other real,
    # unrelated tables already hold live FOREIGN KEY references to --
    # deferring FK enforcement for just this one raw UPDATE (reverted
    # immediately after) lets the desync happen without an unrelated FK
    # violation on *this* statement; the later, real assertion under test
    # (the v5 INSERT this seam exists to set up) still checks its own FKs
    # immediately, since defer_foreign_keys is turned back off before it runs.
    conn.execute("PRAGMA defer_foreign_keys = ON")
    conn.execute(f"UPDATE {table} SET {column} = ?", (value,))
    conn.execute("PRAGMA defer_foreign_keys = OFF")
    for ddl in trigger_ddl:
        conn.execute(ddl)


# --- Economics: exact formula and 2^52 boundary exactness -----------------


def test_compute_protective_stop_limit_price_scaled_at_max_scaled_int_boundary():
    from fractions import Fraction

    protective_stop_price_scaled = 4_503_599_627_370_495  # 2**52 - 1
    buffer_bps = 9_999
    expected = int(Fraction(protective_stop_price_scaled) * Fraction(10_000 - buffer_bps, 10_000))
    assert (
        compute_protective_stop_limit_price_scaled(protective_stop_price_scaled, buffer_bps)
        == expected
    )


def test_naive_sql_integer_multiplication_overflows_at_this_boundary():
    conn = sqlite3.connect(":memory:")
    try:
        row = conn.execute("SELECT typeof(4503599627370495 * 9999)").fetchone()
        assert row[0] == "real"
    finally:
        conn.close()


def test_compute_protective_stop_limit_price_scaled_rejects_buffer_at_or_above_ten_thousand():
    with pytest.raises(ValueError):
        compute_protective_stop_limit_price_scaled(2000, 10_000)


def test_compute_protective_stop_limit_price_scaled_rejects_non_positive_stop():
    with pytest.raises(ValueError):
        compute_protective_stop_limit_price_scaled(0, 50)


# --- Policy canonical/hash builders ----------------------------------------


def test_build_execution_policy_canonical_content_matches_from_persisted(tmp_path):
    config_dir = _write_settings_yaml(tmp_path, "  - symbol: SPY\n    market_type: equity\n")
    canonical_json, buffer_bps, config_policy_hash = build_execution_policy_canonical_content(
        config_dir=config_dir
    )
    replay_json, replay_hash = build_execution_policy_canonical_content_from_persisted(
        buffer_bps, EXECUTION_POLICY_HASH_SCHEMA_VERSION
    )
    assert replay_json == canonical_json
    assert replay_hash == config_policy_hash
    assert json.loads(canonical_json)["crypto_protective_stop_limit_buffer_bps"] == buffer_bps


def test_build_execution_policy_canonical_content_disagrees_on_different_buffer_bps():
    _, first_hash = build_execution_policy_canonical_content_from_persisted(
        50, EXECUTION_POLICY_HASH_SCHEMA_VERSION
    )
    _, second_hash = build_execution_policy_canonical_content_from_persisted(
        51, EXECUTION_POLICY_HASH_SCHEMA_VERSION
    )
    assert first_hash != second_hash


def test_build_execution_policy_canonical_content_fails_closed_on_missing_config(tmp_path):
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    with pytest.raises(Phase8ExecutionSchemaConfigPolicyError):
        build_execution_policy_canonical_content(config_dir=empty_dir)


# --- All-five resolver/UDF parity ------------------------------------------


def test_v5_sql_udf_and_python_resolver_agree_for_all_five_symbols(tmp_path):
    conn = _v6_prerequisite_connection(tmp_path)
    register_phase8_execution_sql_functions(conn)
    for symbol in ("SPY", "QQQ", "GLD", "USO", "BTC/USD"):
        udf_result = conn.execute(
            "SELECT phase8_expected_entry_protective_order_type_for_symbol(?)", (symbol,)
        ).fetchone()[0]
        assert udf_result == resolve_expected_entry_execution_terms(symbol)[2]


def test_v5_entry_time_in_force_udf_and_python_resolver_agree_for_all_five_symbols(tmp_path):
    conn = _v6_prerequisite_connection(tmp_path)
    register_phase8_execution_sql_functions(conn)
    for symbol in ("SPY", "QQQ", "GLD", "USO", "BTC/USD"):
        udf_result = conn.execute(
            "SELECT phase8_expected_entry_time_in_force_for_symbol(?)", (symbol,)
        ).fetchone()[0]
        assert udf_result == resolve_expected_entry_execution_terms(symbol)[1]


def test_register_phase8_execution_sql_functions_preserves_v4_exit_side_function_name(tmp_path):
    conn = _v6_prerequisite_connection(tmp_path)
    register_phase8_execution_sql_functions(conn)
    day_result = conn.execute("SELECT phase8_expected_time_in_force_for_symbol('SPY')").fetchone()[
        0
    ]
    gtc_result = conn.execute(
        "SELECT phase8_expected_time_in_force_for_symbol('BTC/USD')"
    ).fetchone()[0]
    assert day_result == "day"
    assert gtc_result == "gtc"


def test_v5_config_policy_udfs_match_python_builder(tmp_path):
    conn = _v6_prerequisite_connection(tmp_path)
    register_phase8_execution_sql_functions(conn)
    _, buffer_bps, config_policy_hash = build_execution_policy_canonical_content()
    assert (
        conn.execute("SELECT phase8_expected_protective_limit_buffer_bps()").fetchone()[0]
        == buffer_bps
    )
    assert (
        conn.execute("SELECT phase8_expected_config_policy_hash()").fetchone()[0]
        == config_policy_hash
    )
    assert (
        conn.execute("SELECT phase8_expected_config_policy_schema_version()").fetchone()[0]
        == EXECUTION_POLICY_HASH_SCHEMA_VERSION
    )


def test_v5_compute_udf_matches_python_function(tmp_path):
    conn = _v6_prerequisite_connection(tmp_path)
    register_phase8_execution_sql_functions(conn)
    sql_result = conn.execute(
        "SELECT phase8_compute_protective_stop_limit_price_scaled(2000, 50)"
    ).fetchone()[0]
    assert sql_result == compute_protective_stop_limit_price_scaled(2000, 50)


def test_v5_registration_is_per_connection_and_fail_closed(tmp_path):
    conn = _v4_prerequisite_connection(tmp_path)
    register_phase8_execution_sql_functions(conn)
    db_path = conn.execute("PRAGMA database_list").fetchone()[2]
    second = sqlite3.connect(db_path)
    try:
        with pytest.raises(sqlite3.OperationalError):
            second.execute("SELECT phase8_expected_entry_time_in_force_for_symbol('SPY')")
        # register_phase8_execution_sql_functions resolves v4's sealed
        # symbol_time_in_force_map before it ever reaches v5's own
        # build_execution_policy_canonical_content call, so a wholly-missing
        # config_dir fails closed via the pre-existing v4 authority error,
        # not the new v5 one (corrected from the RED draft's inferred
        # Phase8ExecutionSchemaConfigPolicyError, which is only ever raised
        # by build_execution_policy_canonical_content itself).
        with pytest.raises(Phase8ExecutionSchemaTimeInForceAuthorityError):
            register_phase8_execution_sql_functions(second, config_dir=tmp_path / "missing")
    finally:
        second.close()


# --- Migration APPLY/NOOP authority, v5 and v6 -----------------------------


def test_ensure_v5_v6_migration_applies_and_noops(tmp_path):
    conn = _v4_prerequisite_connection(tmp_path)
    migrate_phase8_execution_schema_v4(conn)
    result_v5_first = migrate_phase8_execution_schema_v5(conn)
    assert result_v5_first == "APPLIED"
    result_v5_second = migrate_phase8_execution_schema_v5(conn)
    assert result_v5_second == "NOOP_ALREADY_APPLIED"
    result_v6_first = migrate_phase8_execution_schema_v6(conn)
    assert result_v6_first == "APPLIED"
    result_v6_second = migrate_phase8_execution_schema_v6(conn)
    assert result_v6_second == "NOOP_ALREADY_APPLIED"
    verify_v5_schema_authority(conn)
    verify_v6_schema_authority(conn)


class TestV5FreshInstall:
    def test_creates_expected_table_and_triggers(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            migrate_phase8_execution_schema_v5(conn)
            assert "executable_entry_protective_specs" in _table_names(conn)
            triggers = _trigger_names(conn)
            assert "trg_executable_entry_protective_specs_immutable_update" in triggers
            assert "trg_executable_entry_protective_specs_immutable_delete" in triggers
            assert "trg_executable_entry_protective_specs_relationship_shape" in triggers
        finally:
            conn.close()

    def test_v4_and_every_sealed_predecessor_ledger_is_untouched(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            before = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V4,),
            ).fetchone()
            migrate_phase8_execution_schema_v5(conn)
            after = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V4,),
            ).fetchone()
            assert (
                after["migration_checksum"] == before["migration_checksum"] == MIGRATION_CHECKSUM_V4
            )
            assert after["schema_fingerprint"] == before["schema_fingerprint"]
        finally:
            conn.close()


class TestV5Prerequisite:
    def test_rejects_missing_v4(self, tmp_path):
        conn = _v3_prerequisite_connection(tmp_path)
        try:
            with pytest.raises(Phase8ExecutionSchemaV5PrerequisiteError):
                migrate_phase8_execution_schema_v5(conn)
        finally:
            conn.close()


class TestV6Prerequisite:
    def test_rejects_missing_v5(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            with pytest.raises(Phase8ExecutionSchemaV6PrerequisiteError):
                migrate_phase8_execution_schema_v6(conn)
        finally:
            conn.close()


class TestV5Rollback:
    @pytest.mark.parametrize("fail_at", ["after_table", "after_triggers", "after_ledger"])
    def test_injected_failure_rolls_back_atomically(self, tmp_path, fail_at):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            with pytest.raises(InjectedPhase8ExecutionMigrationFailure):
                migrate_phase8_execution_schema_v5(conn, fail_at=fail_at)
            assert "executable_entry_protective_specs" not in _table_names(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V5,),
                ).fetchone()
                is None
            )
            assert migrate_phase8_execution_schema_v5(conn) == "APPLIED"
        finally:
            conn.close()


class TestV6Rollback:
    @pytest.mark.parametrize("fail_at", ["after_table", "after_triggers", "after_ledger"])
    def test_injected_failure_rolls_back_atomically(self, tmp_path, fail_at):
        conn = _v6_prerequisite_connection(tmp_path)
        try:
            with pytest.raises(InjectedPhase8ExecutionMigrationFailure):
                migrate_phase8_execution_schema_v6(conn, fail_at=fail_at)
            assert _V6_OWNED_TABLE_NAME not in _table_names(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V6,),
                ).fetchone()
                is None
            )
            assert migrate_phase8_execution_schema_v6(conn) == "APPLIED"
        finally:
            conn.close()


class TestV5NoFirstApplyAdoption:
    def test_rejects_precreated_owned_object_before_first_apply(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute(
                "CREATE TABLE executable_entry_protective_specs (spec_id TEXT PRIMARY KEY)"
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v5(conn)
        finally:
            conn.close()

    def test_rejects_preexisting_v5_data_before_first_apply(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            conn.execute("BEGIN IMMEDIATE")
            # _seed_admission_evidence permanently drops its upstream
            # tables' own triggers to bypass their state-transition
            # validation while seeding -- fine for tests that migrate v5
            # first, but this test exercises v5's own v4-prerequisite
            # check *after* seeding, so the dropped triggers must be
            # captured and restored first or verify_v4_schema_authority
            # sees a drifted Phase 7B fingerprint instead of the
            # preexisting-data condition this test actually targets.
            upstream_tables = (
                "orders",
                "entry_reservations",
                "contingent_protective_authorizations",
                "risk_evaluation_attempts",
                "admission_verdicts",
            )
            placeholders = ",".join("?" * len(upstream_tables))
            upstream_trigger_ddl = [
                row["sql"]
                for row in conn.execute(
                    "SELECT sql FROM sqlite_master WHERE type='trigger' AND tbl_name IN "
                    f"({placeholders}) AND sql IS NOT NULL",
                    upstream_tables,
                ).fetchall()
            ]
            evidence = _seed_admission_evidence(conn, suffix="preexist")
            for ddl in upstream_trigger_ddl:
                conn.execute(ddl)
            conn.execute(
                "CREATE TABLE executable_entry_protective_specs (spec_id TEXT PRIMARY KEY)"
            )
            conn.execute(
                "INSERT INTO executable_entry_protective_specs (spec_id) VALUES (?)",
                (build_executable_entry_protective_spec_id(evidence["trigger_key"]),),
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v5(conn)
        finally:
            conn.close()


class TestV6NoFirstApplyAdoption:
    def test_rejects_precreated_owned_object_before_first_apply(self, tmp_path):
        conn = _v6_prerequisite_connection(tmp_path)
        try:
            conn.execute(
                "CREATE TABLE oto_expected_child_protective_limits (spec_id TEXT PRIMARY KEY)"
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v6(conn)
        finally:
            conn.close()


class TestV5Noop:
    def test_second_call_is_noop(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            migrate_phase8_execution_schema_v5(conn)
            assert migrate_phase8_execution_schema_v5(conn) == "NOOP_ALREADY_APPLIED"
        finally:
            conn.close()

    def test_noop_rejects_predecessor_drift(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            migrate_phase8_execution_schema_v5(conn)
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V4,),
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v5(conn)
        finally:
            conn.close()

    def test_noop_rejects_live_ledger_source_drift(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            migrate_phase8_execution_schema_v5(conn)
            conn.execute("DROP TRIGGER trg_executable_entry_protective_specs_immutable_update")
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v5(conn)
        finally:
            conn.close()


class TestV6Noop:
    def test_second_call_is_noop(self, tmp_path):
        conn = _v6_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v6(conn)
            assert migrate_phase8_execution_schema_v6(conn) == "NOOP_ALREADY_APPLIED"
        finally:
            conn.close()

    def test_noop_rejects_predecessor_drift(self, tmp_path):
        conn = _v6_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v6(conn)
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V5,),
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v6(conn)
        finally:
            conn.close()

    def test_noop_rejects_live_ledger_source_drift(self, tmp_path):
        conn = _v6_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v6(conn)
            for trigger_name in _V6_OWNED_TRIGGER_NAMES:
                conn.execute(f'DROP TRIGGER "{trigger_name}"')
                break
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v6(conn)
        finally:
            conn.close()


class TestV5InsertAndImmutability:
    def test_matching_row_is_accepted_and_reads_back(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            migrate_phase8_execution_schema_v5(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="1")
            spec_id = _insert_matching_v5_spec(conn, evidence)
            conn.commit()
            row = conn.execute(
                "SELECT * FROM executable_entry_protective_specs WHERE spec_id=?", (spec_id,)
            ).fetchone()
            assert row["trigger_key"] == evidence["trigger_key"]
            assert row["entry_time_in_force"] == "day"
            assert row["protective_order_type"] == "stop"
            assert len(row["spec_hash"]) == 64
            assert json.loads(row["canonical_json"])["spec_id"] == spec_id
        finally:
            conn.close()

    def test_matching_crypto_row_computes_protective_limit_and_is_accepted(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            migrate_phase8_execution_schema_v5(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(
                conn, suffix="btc", symbol="BTC/USD", time_in_force="gtc"
            )
            spec_id = _insert_matching_v5_spec(conn, evidence)
            conn.commit()
            row = conn.execute(
                "SELECT * FROM executable_entry_protective_specs WHERE spec_id=?", (spec_id,)
            ).fetchone()
            assert row["entry_time_in_force"] == "gtc"
            assert row["protective_order_type"] == "stop_limit"
            assert row[
                "protective_limit_price_scaled"
            ] == compute_protective_stop_limit_price_scaled(
                row["protective_stop_price_scaled"], row["policy_buffer_bps"]
            )
        finally:
            conn.close()

    def test_update_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            migrate_phase8_execution_schema_v5(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="1")
            spec_id = _insert_matching_v5_spec(conn, evidence)
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                conn.execute(
                    "UPDATE executable_entry_protective_specs SET entry_quantity_scaled=200 "
                    "WHERE spec_id=?",
                    (spec_id,),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_delete_is_rejected(self, tmp_path):
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            migrate_phase8_execution_schema_v5(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="1")
            spec_id = _insert_matching_v5_spec(conn, evidence)
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                conn.execute(
                    "DELETE FROM executable_entry_protective_specs WHERE spec_id=?", (spec_id,)
                )
            conn.rollback()
        finally:
            conn.close()

    @pytest.mark.parametrize("field", _V5_LOCAL_COLUMNS)
    def test_v5_raw_row_rejects_every_local_column_mismatch(self, tmp_path, field):
        """Seeds one valid, matching v5 row's full evidence, then attempts a
        raw INSERT that changes only `field` to a distinct schema-valid
        value -- every one of the 24 actual v5 columns must be bound by the
        relationship-shape/economics trigger, never accepted silently."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            migrate_phase8_execution_schema_v5(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="bad-" + field)
            spec_id = build_executable_entry_protective_spec_id(evidence["trigger_key"])
            canonical_json, spec_hash = build_executable_entry_protective_spec_canonical_content(
                spec_id=spec_id,
                trigger_key=evidence["trigger_key"],
                verdict_id=evidence["verdict_id"],
                verdict_hash=evidence["verdict_hash"],
                entry_reservation_id=evidence["entry_reservation_id"],
                contingent_authorization_id=evidence["contingent_authorization_id"],
                parent_client_order_id=evidence["parent_client_order_id"],
                canonical_identity=evidence["canonical_identity"],
                strategy_id=evidence["strategy_id"],
                symbol=evidence["symbol"],
                quantity_scale=evidence["quantity_scale"],
                price_scale=evidence["price_scale"],
                entry_quantity_scaled=100,
                entry_limit_price_scaled=2500,
                protective_stop_price_scaled=2000,
                entry_time_in_force="day",
                protective_order_type="stop",
                protective_limit_price_scaled=None,
                policy_buffer_bps=_V5_POLICY_BUFFER_BPS,
                config_policy_schema_version=_V5_CONFIG_POLICY_SCHEMA_VERSION,
                config_policy_hash="c" * 64,
                created_at=_ADMISSION_EVIDENCE_ISO,
            )
            values = {
                "spec_id": spec_id,
                "trigger_key": evidence["trigger_key"],
                "verdict_id": evidence["verdict_id"],
                "verdict_hash": evidence["verdict_hash"],
                "entry_reservation_id": evidence["entry_reservation_id"],
                "contingent_authorization_id": evidence["contingent_authorization_id"],
                "parent_client_order_id": evidence["parent_client_order_id"],
                "canonical_identity": evidence["canonical_identity"],
                "strategy_id": evidence["strategy_id"],
                "symbol": evidence["symbol"],
                "quantity_scale": evidence["quantity_scale"],
                "price_scale": evidence["price_scale"],
                "entry_quantity_scaled": 100,
                "entry_limit_price_scaled": 2500,
                "protective_stop_price_scaled": 2000,
                "entry_time_in_force": "day",
                "protective_order_type": "stop",
                "protective_limit_price_scaled": None,
                "policy_buffer_bps": _V5_POLICY_BUFFER_BPS,
                "config_policy_schema_version": _V5_CONFIG_POLICY_SCHEMA_VERSION,
                "config_policy_hash": "c" * 64,
                "canonical_json": canonical_json,
                "spec_hash": spec_hash,
                "created_at": _ADMISSION_EVIDENCE_ISO,
            }
            bad_values = {
                "spec_id": "xep-arbitrary",
                "trigger_key": evidence["trigger_key"] + "-tampered",
                "verdict_id": evidence["verdict_id"] + "-tampered",
                "verdict_hash": "b" * 64,
                "entry_reservation_id": evidence["entry_reservation_id"] + "-tampered",
                "contingent_authorization_id": evidence["contingent_authorization_id"]
                + "-tampered",
                "parent_client_order_id": evidence["parent_client_order_id"] + "-tampered",
                "canonical_identity": evidence["canonical_identity"] + "-tampered",
                "strategy_id": evidence["strategy_id"] + "-tampered",
                "symbol": "NOTASYMBOL",
                "quantity_scale": evidence["quantity_scale"] + 1,
                "price_scale": evidence["price_scale"] + 1,
                "entry_quantity_scaled": 101,
                "entry_limit_price_scaled": 2501,
                "protective_stop_price_scaled": 2001,
                "entry_time_in_force": "gtc",
                "protective_order_type": "stop_limit",
                "protective_limit_price_scaled": 1900,
                "policy_buffer_bps": _V5_POLICY_BUFFER_BPS + 1,
                "config_policy_schema_version": _V5_CONFIG_POLICY_SCHEMA_VERSION + 1,
                "config_policy_hash": "d" * 64,
                "canonical_json": "{}",
                "spec_hash": "e" * 64,
                "created_at": "not-a-time",
            }
            values[field] = bad_values[field]
            columns = ", ".join(_V5_LOCAL_COLUMNS)
            placeholders = ", ".join(f":{name}" for name in _V5_LOCAL_COLUMNS)
            with pytest.raises((sqlite3.IntegrityError, sqlite3.OperationalError)):
                conn.execute(
                    f"INSERT INTO executable_entry_protective_specs ({columns}) "
                    f"VALUES ({placeholders})",
                    values,
                )
            conn.rollback()
        finally:
            conn.close()

    @pytest.mark.parametrize("table,column", _V5_REFERENCED_GRAPH_MUTATIONS)
    def test_v5_rejects_every_referenced_graph_mutation(self, tmp_path, table, column):
        """Seeds a valid full graph, desyncs exactly one referenced upstream
        value via the hostile-raw-SQL seam, restores that table's own
        triggers, then attempts the otherwise-matching v5 INSERT -- every
        referenced relationship must be bound at INSERT time, not merely at
        seed time."""
        conn = _v4_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v4(conn)
            migrate_phase8_execution_schema_v5(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="graph-" + table + "-" + column)
            replacement = {
                "trigger_key": "trg-mismatched",
                "verdict_id": "vrd-mismatched",
                "verdict_hash": "f" * 64,
                "entry_reservation_id": "er-mismatched",
                "contingent_authorization_id": "cpa-mismatched",
                "client_order_id": "tb-mismatched",
                "strategy_id": "mismatched_strategy",
                "symbol": "NOTASYMBOL",
                "order_type": "market",
                "time_in_force": "gtc",
                "quantity": 999,
                "limit_price": 999.0,
            }[column]
            _mutate_referenced_value_bypassing_immutability(conn, table, column, replacement)
            with pytest.raises(sqlite3.IntegrityError):
                _insert_matching_v5_spec(conn, evidence)
            conn.rollback()
        finally:
            conn.close()


class TestV6InsertAndImmutability:
    def test_matching_companion_is_accepted(self, tmp_path):
        conn = _v6_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v6(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="oec")
            spec_id = _insert_matching_v5_spec(conn, evidence)
            _insert_matching_v6_companion(
                conn,
                evidence["parent_client_order_id"],
                evidence["parent_client_order_id"],
                spec_id,
                "stop",
                None,
            )
            conn.commit()
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "field",
        [
            "expected_child_spec_id",
            "parent_client_order_id",
            "protective_order_type",
            "protective_limit_price_scaled",
        ],
    )
    def test_v6_raw_row_rejects_every_oec_v5_relationship_mismatch(self, tmp_path, field):
        conn = _v6_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v6(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="oec-" + field)
            spec_id = _insert_matching_v5_spec(conn, evidence)
            values = {
                "expected_child_spec_id": spec_id,
                "parent_client_order_id": evidence["parent_client_order_id"],
                "protective_order_type": "stop",
                "protective_limit_price_scaled": None,
            }
            bad_values = {
                "expected_child_spec_id": "xep-tampered",
                "parent_client_order_id": "tb-tampered",
                "protective_order_type": "stop_limit",
                "protective_limit_price_scaled": 1900,
            }
            values[field] = bad_values[field]
            with pytest.raises(sqlite3.IntegrityError):
                _insert_matching_v6_companion(
                    conn,
                    evidence["parent_client_order_id"],
                    values["parent_client_order_id"],
                    values["expected_child_spec_id"],
                    values["protective_order_type"],
                    values["protective_limit_price_scaled"],
                )
            conn.rollback()
        finally:
            conn.close()

    def test_update_is_rejected(self, tmp_path):
        conn = _v6_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v6(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="oec-immutable")
            spec_id = _insert_matching_v5_spec(conn, evidence)
            _insert_matching_v6_companion(
                conn,
                evidence["parent_client_order_id"],
                evidence["parent_client_order_id"],
                spec_id,
                "stop",
                None,
            )
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                conn.execute(
                    f"UPDATE {_V6_OWNED_TABLE_NAME} SET protective_order_type='stop_limit' "
                    "WHERE parent_client_order_id=?",
                    (evidence["parent_client_order_id"],),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_delete_is_rejected(self, tmp_path):
        conn = _v6_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v6(conn)
            conn.execute("BEGIN IMMEDIATE")
            evidence = _seed_admission_evidence(conn, suffix="oec-delete")
            spec_id = _insert_matching_v5_spec(conn, evidence)
            _insert_matching_v6_companion(
                conn,
                evidence["parent_client_order_id"],
                evidence["parent_client_order_id"],
                spec_id,
                "stop",
                None,
            )
            conn.commit()
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                conn.execute(
                    f"DELETE FROM {_V6_OWNED_TABLE_NAME} WHERE parent_client_order_id=?",
                    (evidence["parent_client_order_id"],),
                )
            conn.rollback()
        finally:
            conn.close()


def test_v5_v6_ensure_schema_applies_in_order(tmp_path):
    """`RiskContextService._ensure_schema`'s exact v1..v6 call order,
    Design Section 3's Finding 2 fix -- asserted directly against the
    migration functions rather than through `RiskContextService` (out of
    this task's owned paths), proving the v5/v6 ledger rows alone are
    sufficient prerequisites for one another without a hidden v3/v4 gap."""
    conn = _v4_prerequisite_connection(tmp_path)
    migrate_phase8_execution_schema_v4(conn)
    migrate_phase8_execution_schema_v5(conn, config_dir=DEFAULT_CONFIG_DIR)
    migrate_phase8_execution_schema_v6(conn, config_dir=DEFAULT_CONFIG_DIR)
    rows = conn.execute(
        "SELECT migration_version FROM schema_migrations WHERE migration_version IN (?, ?)",
        (MIGRATION_VERSION_V5, MIGRATION_VERSION_V6),
    ).fetchall()
    assert {row["migration_version"] for row in rows} == {
        MIGRATION_VERSION_V5,
        MIGRATION_VERSION_V6,
    }
    assert migrate_phase8_execution_schema_v5(conn) == "NOOP_ALREADY_APPLIED"
    assert migrate_phase8_execution_schema_v6(conn) == "NOOP_ALREADY_APPLIED"


# ---------------------------------------------------------------------------
# Task 5C3 v7: `migrate_phase8_execution_schema_v7`'s sanctioned drop/replace
# ownership transfer of `trg_protective_exit_handoffs_outcome_transition`
# from v4's namespace to v7's own -- mirrors the exact V5/V6 fresh-install/
# prerequisite/rollback/noop test shape above, one layer further down the
# chain. `verify_v7_schema_authority` re-verifies v4 (and its full
# predecessor chain) against the new sanctioned aggregate, v5 and v6 the
# ordinary three-way way.
# ---------------------------------------------------------------------------


def _v7_prerequisite_connection(tmp_path, name: str = "phase8_v7.sqlite3"):
    conn = _v6_prerequisite_connection(tmp_path, name)
    migrate_phase8_execution_schema_v6(conn)
    return conn


def _v8_prerequisite_connection(tmp_path, name: str = "phase8_v8.sqlite3"):
    conn = _v7_prerequisite_connection(tmp_path, name)
    migrate_phase8_execution_schema_v7(conn)
    return conn


# Source-pinned v4-owned release-trigger predecessor fingerprints, keyed by
# trigger name -- built from the same individually-imported constants
# `migrate_phase8_execution_schema_v8` itself checks against, mirroring
# `_PREDECESSOR_RELEASE_TRIGGER_FINGERPRINTS_V8` one layer down without
# importing that module-private dict directly.
_V8_PREDECESSOR_FINGERPRINT_BY_NAME: dict[str, str] = {
    _CONFIRMED_RELEASE_TRIGGER_NAME: _PREDECESSOR_CONFIRMED_RELEASE_TRIGGER_FINGERPRINT_V8,
    _ABORTED_RELEASE_TRIGGER_NAME: _PREDECESSOR_ABORTED_RELEASE_TRIGGER_FINGERPRINT_V8,
    _FILLED_INSTEAD_RELEASE_TRIGGER_NAME: _PREDECESSOR_FILLED_INSTEAD_RELEASE_TRIGGER_FINGERPRINT_V8,  # noqa: E501
}


class TestV7FreshInstall:
    def test_creates_expected_successor_trigger(self, tmp_path):
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            assert migrate_phase8_execution_schema_v7(conn) == "APPLIED"
            assert _OUTCOME_TRANSITION_TRIGGER_NAME in _trigger_names(conn)
            verify_v7_schema_authority(conn)
        finally:
            conn.close()

    def test_v4_ledger_pin_is_untouched(self, tmp_path):
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            before = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V4,),
            ).fetchone()
            migrate_phase8_execution_schema_v7(conn)
            after = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V4,),
            ).fetchone()
            assert (
                after["migration_checksum"] == before["migration_checksum"] == MIGRATION_CHECKSUM_V4
            )
            assert (
                after["schema_fingerprint"]
                == before["schema_fingerprint"]
                == OWNED_SCHEMA_FINGERPRINT_V4
            )
        finally:
            conn.close()

    def test_v5_and_v6_ledger_and_live_objects_are_untouched(self, tmp_path):
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            before_v5 = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V5,),
            ).fetchone()
            before_v6 = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V6,),
            ).fetchone()
            before_live_v5 = compute_owned_schema_fingerprint_v5(conn)
            before_live_v6 = compute_owned_schema_fingerprint_v6(conn)

            migrate_phase8_execution_schema_v7(conn)

            after_v5 = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V5,),
            ).fetchone()
            after_v6 = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V6,),
            ).fetchone()
            assert (
                after_v5["migration_checksum"]
                == before_v5["migration_checksum"]
                == MIGRATION_CHECKSUM_V5
            )
            assert (
                after_v5["schema_fingerprint"]
                == before_v5["schema_fingerprint"]
                == OWNED_SCHEMA_FINGERPRINT_V5
            )
            assert (
                after_v6["migration_checksum"]
                == before_v6["migration_checksum"]
                == MIGRATION_CHECKSUM_V6
            )
            assert (
                after_v6["schema_fingerprint"]
                == before_v6["schema_fingerprint"]
                == OWNED_SCHEMA_FINGERPRINT_V6
            )
            assert compute_owned_schema_fingerprint_v5(conn) == before_live_v5
            assert compute_owned_schema_fingerprint_v6(conn) == before_live_v6
        finally:
            conn.close()

    def test_v4_live_aggregate_moves_to_sanctioned_successor(self, tmp_path):
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v7(conn)
            assert compute_owned_schema_fingerprint_v4(conn) == _SUCCESSOR_V4_FINGERPRINT_UNDER_V7
        finally:
            conn.close()


class TestV7Prerequisite:
    def test_rejects_missing_v6(self, tmp_path):
        conn = _v6_prerequisite_connection(tmp_path)
        try:
            with pytest.raises(Phase8ExecutionSchemaV7PrerequisiteError):
                migrate_phase8_execution_schema_v7(conn)
        finally:
            conn.close()


class TestV7PredecessorFingerprint:
    def test_rejects_tampered_predecessor_trigger_with_zero_dml(self, tmp_path):
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            conn.execute(f'DROP TRIGGER "{_OUTCOME_TRANSITION_TRIGGER_NAME}"')
            conn.execute(f"""
                CREATE TRIGGER {_OUTCOME_TRANSITION_TRIGGER_NAME}
                BEFORE UPDATE ON protective_exit_handoffs
                WHEN 1 = 0
                BEGIN
                    SELECT RAISE(ABORT, 'tampered predecessor');
                END
                """)
            conn.commit()
            tampered_sql = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                (_OUTCOME_TRANSITION_TRIGGER_NAME,),
            ).fetchone()["sql"]
            with pytest.raises(Phase8ExecutionSchemaPrerequisiteError):
                migrate_phase8_execution_schema_v7(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V7,),
                ).fetchone()
                is None
            )
            live_sql = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                (_OUTCOME_TRANSITION_TRIGGER_NAME,),
            ).fetchone()["sql"]
            assert live_sql == tampered_sql
        finally:
            conn.close()


class TestV7UnledgeredSuccessor:
    def test_rejects_live_v7_shaped_trigger_with_no_ledger_row(self, tmp_path):
        """A live trigger that already matches v7's own sanctioned
        `OUTCOME_TRANSITION_TRIGGER_DDL_V7` byte-for-byte, but with no
        `schema_migrations` row for `MIGRATION_VERSION_V7` -- first-apply
        must never silently adopt it as already-applied; the predecessor
        fingerprint check must reject it as an unexpected predecessor,
        exactly as it would any other untrusted live trigger content."""
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            conn.execute(f'DROP TRIGGER "{_OUTCOME_TRANSITION_TRIGGER_NAME}"')
            conn.execute(OUTCOME_TRANSITION_TRIGGER_DDL_V7)
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaPrerequisiteError):
                migrate_phase8_execution_schema_v7(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V7,),
                ).fetchone()
                is None
            )
        finally:
            conn.close()


class TestV7Rollback:
    @pytest.mark.parametrize("fail_at", ["after_trigger", "after_ledger"])
    def test_injected_failure_rolls_back_atomically(self, tmp_path, fail_at):
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            with pytest.raises(InjectedPhase8ExecutionMigrationFailure):
                migrate_phase8_execution_schema_v7(conn, fail_at=fail_at)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V7,),
                ).fetchone()
                is None
            )
            live_sql = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                (_OUTCOME_TRANSITION_TRIGGER_NAME,),
            ).fetchone()["sql"]
            assert (
                hashlib.sha256(
                    f"{_OUTCOME_TRANSITION_TRIGGER_NAME}:{live_sql}".encode()
                ).hexdigest()
                == _PREDECESSOR_OUTCOME_TRANSITION_TRIGGER_FINGERPRINT_V7
            )
            assert migrate_phase8_execution_schema_v7(conn) == "APPLIED"
        finally:
            conn.close()


class TestV7Noop:
    def test_second_call_is_noop(self, tmp_path):
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v7(conn)
            assert migrate_phase8_execution_schema_v7(conn) == "NOOP_ALREADY_APPLIED"
        finally:
            conn.close()

    def test_noop_rejects_predecessor_v6_drift(self, tmp_path):
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v7(conn)
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V6,),
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v7(conn)
        finally:
            conn.close()

    def test_noop_rejects_live_ledger_source_drift(self, tmp_path):
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v7(conn)
            conn.execute(f'DROP TRIGGER "{_OUTCOME_TRANSITION_TRIGGER_NAME}"')
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v7(conn)
        finally:
            conn.close()

    def test_noop_rejects_v4_successor_aggregate_drift(self, tmp_path):
        """After v7 applies, mutating the successor trigger's live content
        (without touching the v7 ledger row) must be caught by
        `_verify_v6_authority_under_v7`'s own v4-successor-aggregate check,
        not just v7's own owned-fingerprint check."""
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v7(conn)
            conn.execute(f'DROP TRIGGER "{_OUTCOME_TRANSITION_TRIGGER_NAME}"')
            conn.execute(f"""
                CREATE TRIGGER {_OUTCOME_TRANSITION_TRIGGER_NAME}
                BEFORE UPDATE ON protective_exit_handoffs
                WHEN 1 = 0
                BEGIN
                    SELECT RAISE(ABORT, 'tampered successor');
                END
                """)
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v7(conn)
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# Task 5C3 v7 ABORTED evidence matrix: the sanctioned successor trigger's
# only behavioral change over v4's own -- proven directly against the real
# migrated v7 trigger. NULL/NULL and exact-id/`pending_submit` replacement
# claims are legal; partial, wrong-identity, wrong-status, broker-live, and
# non-pending live replacement evidence are each illegal, with zero DML.
# ---------------------------------------------------------------------------


class TestProtectiveExitHandoffsV7AbortedReplacementAuthority:
    def _prepare(self, conn, suffix="1"):
        evidence = _seed_protective_exit_handoff_evidence(conn, suffix=suffix)
        handoff_id = _insert_matching_handoff(conn, evidence)
        conn.commit()
        return evidence, handoff_id

    def _v7_conn(self, tmp_path, name):
        conn = _v7_prerequisite_connection(tmp_path, name)
        migrate_phase8_execution_schema_v7(conn)
        return conn

    def _assert_still_prepared(self, conn, handoff_id):
        row = conn.execute(
            "SELECT state, reconciliation_json FROM protective_exit_handoffs " "WHERE handoff_id=?",
            (handoff_id,),
        ).fetchone()
        assert row["state"] == "PREPARED"
        assert row["reconciliation_json"] is None

    def test_null_replacement_is_accepted(self, tmp_path):
        conn = self._v7_conn(tmp_path, "aborted-v7-null.sqlite3")
        try:
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='ABORTED', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "ABORTED"
        finally:
            conn.close()

    def test_exact_pending_replacement_is_accepted(self, tmp_path):
        conn = self._v7_conn(tmp_path, "aborted-v7-pending.sqlite3")
        try:
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="pending_submit",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='ABORTED', "
                "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                "WHERE handoff_id=?",
                (reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "ABORTED"
        finally:
            conn.close()

    def test_partial_replacement_claim_is_rejected(self, tmp_path):
        conn = self._v7_conn(tmp_path, "aborted-v7-partial.sqlite3")
        try:
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            reconciliation_json = json.dumps(
                {
                    "reason": "handler observed outcome",
                    "replacement_client_order_id": evidence["replacement_client_order_id"],
                    "replacement_status": None,
                    "target_client_order_id": evidence["target_client_order_id"],
                    "target_status": "submitted",
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_prepared(conn, handoff_id)
        finally:
            conn.close()

    def test_wrong_replacement_identity_is_rejected(self, tmp_path):
        conn = self._v7_conn(tmp_path, "aborted-v7-wrong-id.sqlite3")
        try:
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id="tb-some-other-order",
                replacement_status="pending_submit",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_prepared(conn, handoff_id)
        finally:
            conn.close()

    def test_wrong_replacement_status_is_rejected(self, tmp_path):
        """Self-consistent with a genuinely `submitted` live replacement
        order, but the v7 ABORTED clause only ever accepts the literal
        `pending_submit` status -- that evidence shape is AMBIGUOUS's own,
        never ABORTED's."""
        conn = self._v7_conn(tmp_path, "aborted-v7-wrong-status.sqlite3")
        try:
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET status='submitted', broker_order_id=? WHERE client_order_id=?",
                (
                    f"broker-{evidence['replacement_client_order_id']}",
                    evidence["replacement_client_order_id"],
                ),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_prepared(conn, handoff_id)
        finally:
            conn.close()

    def test_broker_live_replacement_is_rejected(self, tmp_path):
        """Claims `pending_submit` while the live replacement order has
        already acquired a broker identity -- `_UNCHANGED_LIVE_EVIDENCE_SQL`
        requires `broker_order_id IS NULL`, so a genuinely broker-live
        replacement can never satisfy the v7 ABORTED claim even while the
        JSON still (falsely) asserts `pending_submit`."""
        conn = self._v7_conn(tmp_path, "aborted-v7-broker-live.sqlite3")
        try:
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
                (
                    f"broker-{evidence['replacement_client_order_id']}",
                    evidence["replacement_client_order_id"],
                ),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="pending_submit",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_prepared(conn, handoff_id)
        finally:
            conn.close()

    def test_nonpending_live_replacement_is_rejected(self, tmp_path):
        """Claims `pending_submit` while the live replacement order's own
        status column has already moved on -- the shared per-claimed-status
        live check inside `_typed_reconciliation_authority_clause`
        (independent of `_UNCHANGED_LIVE_EVIDENCE_SQL`) requires the live
        `orders.status` to equal the claimed status."""
        conn = self._v7_conn(tmp_path, "aborted-v7-nonpending.sqlite3")
        try:
            conn.execute("BEGIN IMMEDIATE")
            evidence, handoff_id = self._prepare(conn)
            conn.execute(
                "UPDATE orders SET status='held' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="pending_submit",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_prepared(conn, handoff_id)
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# Task 5C4 v8: counters-are-authoritative close-reservation release. The
# three v4-owned release triggers move to v8's own namespace with an added
# counters-authoritative UPDATE (`released_quantity`/`remaining_quantity`)
# guarded by the released row's exact predecessor identity/state/untouched
# counters -- proven directly against the real migrated v8 schema.
# ---------------------------------------------------------------------------


class TestV8FreshInstall:
    def test_creates_expected_release_triggers(self, tmp_path):
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            assert migrate_phase8_execution_schema_v8(conn) == "APPLIED"
            assert set(_V8_RELEASE_TRIGGER_NAMES) <= _trigger_names(conn)
            verify_v8_schema_authority(conn)
        finally:
            conn.close()

    def test_v4_ledger_pin_is_untouched(self, tmp_path):
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            before = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V4,),
            ).fetchone()
            migrate_phase8_execution_schema_v8(conn)
            after = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V4,),
            ).fetchone()
            assert (
                after["migration_checksum"] == before["migration_checksum"] == MIGRATION_CHECKSUM_V4
            )
            assert (
                after["schema_fingerprint"]
                == before["schema_fingerprint"]
                == OWNED_SCHEMA_FINGERPRINT_V4
            )
        finally:
            conn.close()

    def test_v4_live_aggregate_moves_to_v8_sanctioned_successor(self, tmp_path):
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v8(conn)
            assert compute_owned_schema_fingerprint_v4(conn) == _SUCCESSOR_V4_FINGERPRINT_UNDER_V8
        finally:
            conn.close()

    def test_v1_v2_v3_v5_v6_v7_ledger_and_live_objects_are_untouched(self, tmp_path):
        versions_checksums = {
            MIGRATION_VERSION: MIGRATION_CHECKSUM,
            MIGRATION_VERSION_V2: MIGRATION_CHECKSUM_V2,
            MIGRATION_VERSION_V3: MIGRATION_CHECKSUM_V3,
            MIGRATION_VERSION_V5: MIGRATION_CHECKSUM_V5,
            MIGRATION_VERSION_V6: MIGRATION_CHECKSUM_V6,
            MIGRATION_VERSION_V7: MIGRATION_CHECKSUM_V7,
        }
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            before = {
                version: conn.execute(
                    "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                    "WHERE migration_version=?",
                    (version,),
                ).fetchone()
                for version in versions_checksums
            }
            before_live_v5 = compute_owned_schema_fingerprint_v5(conn)
            before_live_v6 = compute_owned_schema_fingerprint_v6(conn)
            before_live_v7 = compute_owned_schema_fingerprint_v7(conn)

            migrate_phase8_execution_schema_v8(conn)

            for version, checksum in versions_checksums.items():
                row = conn.execute(
                    "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                    "WHERE migration_version=?",
                    (version,),
                ).fetchone()
                assert (
                    row["migration_checksum"] == before[version]["migration_checksum"] == checksum
                )
                assert row["schema_fingerprint"] == before[version]["schema_fingerprint"]
            assert (
                compute_owned_schema_fingerprint_v5(conn)
                == before_live_v5
                == OWNED_SCHEMA_FINGERPRINT_V5
            )
            assert (
                compute_owned_schema_fingerprint_v6(conn)
                == before_live_v6
                == OWNED_SCHEMA_FINGERPRINT_V6
            )
            assert (
                compute_owned_schema_fingerprint_v7(conn)
                == before_live_v7
                == OWNED_SCHEMA_FINGERPRINT_V7
            )
        finally:
            conn.close()

    def test_first_apply_touches_no_data_rows(self, tmp_path):
        """v8's own DDL is drop/replace of three triggers only -- proving
        `migrate_phase8_execution_schema_v8` itself writes no row to any
        data table (only `sqlite_master` trigger objects and one `schema_
        migrations` ledger row)."""
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            data_tables = (
                "position_episodes",
                "entry_reservations",
                "close_reservations",
                "protective_stops",
                "orders",
                "protective_exit_handoffs",
                "triggers",
            )
            before_counts = {
                table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in data_tables
            }
            assert migrate_phase8_execution_schema_v8(conn) == "APPLIED"
            for table in data_tables:
                assert (
                    conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                    == before_counts[table]
                )
        finally:
            conn.close()


class TestV8Prerequisite:
    def test_rejects_missing_v7(self, tmp_path):
        conn = _v7_prerequisite_connection(tmp_path)
        try:
            with pytest.raises(Phase8ExecutionSchemaV8PrerequisiteError):
                migrate_phase8_execution_schema_v8(conn)
        finally:
            conn.close()


class TestV8PredecessorFingerprint:
    def test_pinned_predecessor_fingerprints_match_real_v7_migrated_schema(self, tmp_path):
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            for name, expected in _V8_PREDECESSOR_FINGERPRINT_BY_NAME.items():
                row = conn.execute(
                    "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
                    (name,),
                ).fetchone()
                live_fingerprint = hashlib.sha256(
                    f"{row['name']}:{row['sql']}".encode()
                ).hexdigest()
                assert live_fingerprint == expected
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "trigger_name",
        [
            _CONFIRMED_RELEASE_TRIGGER_NAME,
            _ABORTED_RELEASE_TRIGGER_NAME,
            _FILLED_INSTEAD_RELEASE_TRIGGER_NAME,
        ],
    )
    def test_rejects_tampered_predecessor_trigger_with_zero_dml(self, tmp_path, trigger_name):
        conn = _v8_prerequisite_connection(tmp_path, f"v8-tampered-{trigger_name}.sqlite3")
        try:
            conn.execute(f'DROP TRIGGER "{trigger_name}"')
            conn.execute(f"""
                CREATE TRIGGER {trigger_name}
                AFTER UPDATE OF state ON protective_exit_handoffs
                WHEN 1 = 0
                BEGIN
                    SELECT RAISE(ABORT, 'tampered predecessor');
                END
                """)
            conn.commit()
            tampered_sql = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                (trigger_name,),
            ).fetchone()["sql"]
            with pytest.raises(Phase8ExecutionSchemaPrerequisiteError):
                migrate_phase8_execution_schema_v8(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V8,),
                ).fetchone()
                is None
            )
            live_sql = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                (trigger_name,),
            ).fetchone()["sql"]
            assert live_sql == tampered_sql
        finally:
            conn.close()


class TestV8UnledgeredSuccessor:
    def test_rejects_live_v8_shaped_triggers_with_no_ledger_row(self, tmp_path):
        """Live triggers that already match v8's own sanctioned
        `RELEASE_TRIGGER_DDL_V8` byte-for-byte, but with no `schema_
        migrations` row for `MIGRATION_VERSION_V8` -- first-apply must never
        silently adopt them as already-applied; the predecessor fingerprint
        check must reject them as an unexpected predecessor."""
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            for stmt in DROP_RELEASE_TRIGGER_DDL_V8:
                conn.execute(stmt)
            for stmt in RELEASE_TRIGGER_DDL_V8:
                conn.execute(stmt)
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaPrerequisiteError):
                migrate_phase8_execution_schema_v8(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V8,),
                ).fetchone()
                is None
            )
        finally:
            conn.close()


class TestV8Rollback:
    @pytest.mark.parametrize("fail_at", ["after_triggers", "after_ledger"])
    def test_injected_failure_rolls_back_atomically(self, tmp_path, fail_at):
        conn = _v8_prerequisite_connection(tmp_path, f"v8-rollback-{fail_at}.sqlite3")
        try:
            with pytest.raises(InjectedPhase8ExecutionMigrationFailure):
                migrate_phase8_execution_schema_v8(conn, fail_at=fail_at)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V8,),
                ).fetchone()
                is None
            )
            for name, expected in _V8_PREDECESSOR_FINGERPRINT_BY_NAME.items():
                live_sql = conn.execute(
                    "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                    (name,),
                ).fetchone()["sql"]
                assert hashlib.sha256(f"{name}:{live_sql}".encode()).hexdigest() == expected
            assert migrate_phase8_execution_schema_v8(conn) == "APPLIED"
        finally:
            conn.close()


class TestV8Noop:
    def test_second_call_is_noop_and_touches_no_rows(self, tmp_path):
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v8(conn)
            before = conn.execute(
                "SELECT * FROM schema_migrations ORDER BY migration_version"
            ).fetchall()
            assert migrate_phase8_execution_schema_v8(conn) == "NOOP_ALREADY_APPLIED"
            after = conn.execute(
                "SELECT * FROM schema_migrations ORDER BY migration_version"
            ).fetchall()
            assert [tuple(r) for r in after] == [tuple(r) for r in before]
        finally:
            conn.close()

    def test_noop_rejects_predecessor_v7_drift(self, tmp_path):
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v8(conn)
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V7,),
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v8(conn)
        finally:
            conn.close()

    def test_noop_rejects_live_ledger_source_drift(self, tmp_path):
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v8(conn)
            conn.execute(f'DROP TRIGGER "{_CONFIRMED_RELEASE_TRIGGER_NAME}"')
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v8(conn)
        finally:
            conn.close()

    def test_noop_rejects_v4_successor_aggregate_drift(self, tmp_path):
        """After v8 applies, mutating one release trigger's live content
        (without touching the v8 ledger row) must be caught by
        `_verify_v7_authority_under_v8`'s own v4-successor-aggregate check,
        not just v8's own owned-fingerprint check."""
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v8(conn)
            conn.execute(f'DROP TRIGGER "{_ABORTED_RELEASE_TRIGGER_NAME}"')
            conn.execute(f"""
                CREATE TRIGGER {_ABORTED_RELEASE_TRIGGER_NAME}
                AFTER UPDATE OF state ON protective_exit_handoffs
                WHEN 1 = 0
                BEGIN
                    SELECT RAISE(ABORT, 'tampered successor');
                END
                """)
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v8(conn)
        finally:
            conn.close()

    def test_noop_rejects_coordinated_ledger_and_live_drift(self, tmp_path):
        """A coordinated tamper: both the ledger's recorded fingerprint and
        the live trigger content are rewritten to a new, mutually-consistent
        value that still disagrees with the immutable source-pinned
        `OWNED_SCHEMA_FINGERPRINT_V8` -- the three-way live == ledger ==
        pinned check must still reject it, proving the check never degrades
        to a mere live == ledger comparison a coordinated schema+ledger
        tamper could otherwise forge consistently."""
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v8(conn)
            conn.execute(f'DROP TRIGGER "{_FILLED_INSTEAD_RELEASE_TRIGGER_NAME}"')
            conn.execute(f"""
                CREATE TRIGGER {_FILLED_INSTEAD_RELEASE_TRIGGER_NAME}
                AFTER UPDATE OF state ON protective_exit_handoffs
                WHEN 1 = 0
                BEGIN
                    SELECT RAISE(ABORT, 'coordinated tamper');
                END
                """)
            coordinated_fingerprint = compute_owned_schema_fingerprint_v8(conn)
            assert coordinated_fingerprint != OWNED_SCHEMA_FINGERPRINT_V8
            conn.execute(
                "UPDATE schema_migrations SET schema_fingerprint=? WHERE migration_version=?",
                (coordinated_fingerprint, MIGRATION_VERSION_V8),
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v8(conn)
        finally:
            conn.close()


class TestProtectiveExitHandoffsV8ReleaseCountersAuthority:
    """Task 5C4: v8's counters-are-authoritative release triggers. Each
    terminal handoff outcome must atomically set the released `close_
    reservations` row's own `released_quantity` to its exact predecessor
    `remaining_quantity` and zero `remaining_quantity` itself -- guarded by
    the released row's exact predecessor identity, state, and untouched
    counters -- never a partial/ambiguous release, a caller-issued second
    UPDATE, or a direct forged release with no genuine owning handoff
    transition."""

    def _v8_conn(self, tmp_path, name):
        conn = _v8_prerequisite_connection(tmp_path, name)
        migrate_phase8_execution_schema_v8(conn)
        return conn

    def _prepare(self, conn, suffix="1"):
        evidence = _seed_protective_exit_handoff_evidence(conn, suffix=suffix)
        handoff_id = _insert_matching_handoff(conn, evidence)
        conn.commit()
        return evidence, handoff_id

    # --- CONFIRMED: releases the superseded protective close reservation ---

    def test_confirmed_release_sets_counters_state_reason_time(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-confirmed-positive.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            resolved_at = "2026-08-09T00:05:00+00:00"
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='CONFIRMED', resolved_at=?, "
                "reconciliation_json=? WHERE handoff_id=?",
                (resolved_at, reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state, release_reason, released_at, filled_quantity, "
                "released_quantity, remaining_quantity, granted_quantity "
                "FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert row["state"] == "RELEASED"
            assert row["release_reason"] == _HANDOFF_CONFIRMED_RELEASE_REASON
            assert row["released_at"] == resolved_at
            assert row["filled_quantity"] == 0
            assert row["released_quantity"] == row["granted_quantity"] == 100
            assert row["remaining_quantity"] == 0
        finally:
            conn.close()

    def test_confirmed_rejects_nonzero_predecessor_fill(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-confirmed-nonzero-fill.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            conn.execute(
                "UPDATE close_reservations SET filled_quantity=10, remaining_quantity=90 "
                "WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="counters/identity mismatch"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
            row = conn.execute(
                "SELECT state, filled_quantity, released_quantity, remaining_quantity "
                "FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert row["state"] == "SUBMITTED"
            assert row["filled_quantity"] == 0
            assert row["released_quantity"] == 0
            assert row["remaining_quantity"] == 100
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (handoff_id,),
                ).fetchone()["state"]
                == "PREPARED"
            )
        finally:
            conn.close()

    def test_confirmed_rejects_partial_predecessor_release(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-confirmed-partial.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            conn.execute(
                "UPDATE close_reservations SET released_quantity=20, remaining_quantity=80 "
                "WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="counters/identity mismatch"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_confirmed_rejects_wrong_remaining_granted_quantity_shape(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-confirmed-wrong-shape.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            conn.execute(
                "UPDATE close_reservations SET filled_quantity=5, released_quantity=5, "
                "remaining_quantity=90 WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="handler observed outcome",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="counters/identity mismatch"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_confirmed_rejects_direct_release_forgery_without_matching_handoff(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-confirmed-forgery.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE close_reservations SET state='RELEASED', "
                    "released_at='2026-08-09T00:05:00+00:00', release_reason=?, "
                    "released_quantity=remaining_quantity, remaining_quantity=0 "
                    "WHERE close_reservation_id=?",
                    (
                        _HANDOFF_CONFIRMED_RELEASE_REASON,
                        evidence["protective_close_reservation_id"],
                    ),
                )
            conn.rollback()
            row = conn.execute(
                "SELECT state, filled_quantity, released_quantity, remaining_quantity "
                "FROM close_reservations WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            ).fetchone()
            assert row["state"] == "SUBMITTED"
            assert row["released_quantity"] == 0
            assert row["remaining_quantity"] == 100
        finally:
            conn.close()

    # --- ABORTED: releases the CLAIMED strategy-exit close reservation ---

    def test_aborted_release_sets_counters_state_reason_time(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-aborted-positive.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replace rejected, protective stop remains active",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
            )
            resolved_at = "2026-08-09T00:05:00+00:00"
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='ABORTED', resolved_at=?, "
                "reconciliation_json=? WHERE handoff_id=?",
                (resolved_at, reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state, release_reason, released_at, filled_quantity, "
                "released_quantity, remaining_quantity, granted_quantity "
                "FROM close_reservations WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            ).fetchone()
            assert row["state"] == "RELEASED"
            assert row["release_reason"] == _HANDOFF_ABORTED_RELEASE_REASON
            assert row["released_at"] == resolved_at
            assert row["filled_quantity"] == 0
            assert row["released_quantity"] == row["granted_quantity"] == 100
            assert row["remaining_quantity"] == 0
        finally:
            conn.close()

    def test_aborted_rejects_nonzero_predecessor_fill(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-aborted-nonzero-fill.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE close_reservations SET filled_quantity=10, remaining_quantity=90 "
                "WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replace rejected, protective stop remains active",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="counters/identity mismatch"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_aborted_rejects_partial_predecessor_release(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-aborted-partial.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE close_reservations SET released_quantity=20, remaining_quantity=80 "
                "WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replace rejected, protective stop remains active",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="counters/identity mismatch"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_aborted_rejects_wrong_remaining_granted_quantity_shape(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-aborted-wrong-shape.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE close_reservations SET filled_quantity=5, released_quantity=5, "
                "remaining_quantity=90 WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replace rejected, protective stop remains active",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="counters/identity mismatch"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_aborted_rejects_direct_release_forgery_without_matching_handoff(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-aborted-forgery.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE close_reservations SET state='RELEASED', "
                    "released_at='2026-08-09T00:05:00+00:00', release_reason=?, "
                    "released_quantity=remaining_quantity, remaining_quantity=0 "
                    "WHERE close_reservation_id=?",
                    (
                        _HANDOFF_ABORTED_RELEASE_REASON,
                        evidence["strategy_exit_close_reservation_id"],
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    # --- FILLED_INSTEAD: releases the CLAIMED strategy-exit close reservation ---

    def test_filled_instead_release_sets_counters_state_reason_time(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-filled-instead-positive.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                conn, evidence
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="target already filled",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
            )
            resolved_at = "2026-08-09T00:05:00+00:00"
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', resolved_at=?, "
                "reconciliation_json=? WHERE handoff_id=?",
                (resolved_at, reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state, release_reason, released_at, filled_quantity, "
                "released_quantity, remaining_quantity, granted_quantity "
                "FROM close_reservations WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            ).fetchone()
            assert row["state"] == "RELEASED"
            assert row["release_reason"] == _HANDOFF_FILLED_INSTEAD_RELEASE_REASON
            assert row["released_at"] == resolved_at
            assert row["filled_quantity"] == 0
            assert row["released_quantity"] == row["granted_quantity"] == 100
            assert row["remaining_quantity"] == 0
        finally:
            conn.close()

    def test_filled_instead_rejects_nonzero_predecessor_fill(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-filled-instead-nonzero-fill.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                conn, evidence
            )
            conn.execute(
                "UPDATE close_reservations SET filled_quantity=10, remaining_quantity=90 "
                "WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="target already filled",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="counters/identity mismatch"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_filled_instead_rejects_partial_predecessor_release(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-filled-instead-partial.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                conn, evidence
            )
            conn.execute(
                "UPDATE close_reservations SET released_quantity=20, remaining_quantity=80 "
                "WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="target already filled",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="counters/identity mismatch"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_filled_instead_rejects_wrong_remaining_granted_quantity_shape(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-filled-instead-wrong-shape.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                conn, evidence
            )
            conn.execute(
                "UPDATE close_reservations SET filled_quantity=5, released_quantity=5, "
                "remaining_quantity=90 WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            )
            reconciliation_json = build_protective_exit_reconciliation_content(
                reason="target already filled",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="counters/identity mismatch"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (reconciliation_json, handoff_id),
                )
            conn.rollback()
        finally:
            conn.close()

    def test_filled_instead_rejects_direct_release_forgery_without_matching_handoff(self, tmp_path):
        conn = self._v8_conn(tmp_path, "v8-filled-instead-forgery.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                conn, evidence
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE close_reservations SET state='RELEASED', "
                    "released_at='2026-08-09T00:05:00+00:00', release_reason=?, "
                    "released_quantity=remaining_quantity, remaining_quantity=0 "
                    "WHERE close_reservation_id=?",
                    (
                        _HANDOFF_FILLED_INSTEAD_RELEASE_REASON,
                        evidence["strategy_exit_close_reservation_id"],
                    ),
                )
            conn.rollback()
        finally:
            conn.close()

    @pytest.mark.parametrize("outcome", ["CONFIRMED", "ABORTED", "FILLED_INSTEAD"])
    @pytest.mark.parametrize("drift", ["integer", "real", "quantity_scale"])
    def test_terminal_release_rejects_coordinated_economic_or_storage_drift(
        self, tmp_path, outcome, drift
    ):
        """Every v8 successor authenticates its predecessor's stored economics.

        A coordinated quantity rewrite can preserve the old v4 counter shape;
        REAL storage and a changed scale can do the same.  The terminal update
        must still reject atomically, leaving both the handoff and reservation
        at their pre-transition state.
        """
        conn = self._v8_conn(tmp_path, f"v8-{outcome.lower()}-{drift}-drift.sqlite3")
        try:
            evidence, handoff_id = self._prepare(conn)
            reservation_id = (
                evidence["protective_close_reservation_id"]
                if outcome == "CONFIRMED"
                else evidence["strategy_exit_close_reservation_id"]
            )
            conn.execute("BEGIN IMMEDIATE")
            if outcome == "CONFIRMED":
                TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
                reconciliation_json = build_protective_exit_reconciliation_content(
                    reason="handler observed outcome",
                    target_client_order_id=evidence["target_client_order_id"],
                    target_status="canceled",
                    replacement_client_order_id=evidence["replacement_client_order_id"],
                    replacement_status="submitted",
                )
            elif outcome == "ABORTED":
                reconciliation_json = build_protective_exit_reconciliation_content(
                    reason="replace rejected, protective stop remains active",
                    target_client_order_id=evidence["target_client_order_id"],
                    target_status="submitted",
                )
            else:
                TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                    conn, evidence
                )
                reconciliation_json = build_protective_exit_reconciliation_content(
                    reason="target already filled",
                    target_client_order_id=evidence["target_client_order_id"],
                    target_status="filled",
                )

            if drift == "quantity_scale":
                conn.execute(
                    "UPDATE close_reservations SET quantity_scale=3 "
                    "WHERE close_reservation_id=?",
                    (reservation_id,),
                )
            else:
                value = 99 if drift == "integer" else 99.5
                conn.execute(
                    "UPDATE close_reservations SET requested_quantity=?, "
                    "granted_quantity=?, remaining_quantity=? "
                    "WHERE close_reservation_id=?",
                    (value, value, value, reservation_id),
                )

            with pytest.raises(sqlite3.IntegrityError, match="counters/identity mismatch"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state=?, "
                    "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
                    "WHERE handoff_id=?",
                    (outcome, reconciliation_json, handoff_id),
                )
            conn.rollback()

            reservation = conn.execute(
                "SELECT state, requested_quantity, granted_quantity, filled_quantity, "
                "released_quantity, remaining_quantity, quantity_scale "
                "FROM close_reservations WHERE close_reservation_id=?",
                (reservation_id,),
            ).fetchone()
            assert reservation["state"] == ("SUBMITTED" if outcome == "CONFIRMED" else "CLAIMED")
            assert (
                reservation["requested_quantity"],
                reservation["granted_quantity"],
                reservation["filled_quantity"],
                reservation["released_quantity"],
                reservation["remaining_quantity"],
                reservation["quantity_scale"],
            ) == (100, 100, 0, 0, 100, 0)
            assert (
                conn.execute(
                    "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?",
                    (handoff_id,),
                ).fetchone()["state"]
                == "PREPARED"
            )
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# Task 5C4A2 v9: the ambiguity-reconciliation trigger moves to v9's own
# namespace with a truthful, same-ID, terminal-replacement evidence
# requirement for ABORTED/FILLED_INSTEAD -- proven directly against the real
# migrated v9 schema.
# ---------------------------------------------------------------------------


def _v9_prerequisite_connection(tmp_path, name: str = "phase8_v9.sqlite3"):
    conn = _v8_prerequisite_connection(tmp_path, name)
    migrate_phase8_execution_schema_v8(conn)
    return conn


# Source-pinned v4-owned ambiguity-reconciliation predecessor fingerprint,
# keyed by trigger name -- mirrors `_V8_PREDECESSOR_FINGERPRINT_BY_NAME` one
# layer further down the chain.
_V9_PREDECESSOR_FINGERPRINT_BY_NAME: dict[str, str] = {
    _AMBIGUOUS_RECONCILIATION_TRIGGER_NAME: (
        _PREDECESSOR_AMBIGUOUS_RECONCILIATION_TRIGGER_FINGERPRINT_V9
    ),
}


class TestV9FreshInstall:
    def test_creates_expected_successor_trigger(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            assert migrate_phase8_execution_schema_v9(conn) == "APPLIED"
            assert _AMBIGUOUS_RECONCILIATION_TRIGGER_NAME in _trigger_names(conn)
            verify_v9_schema_authority(conn)
        finally:
            conn.close()

    def test_v4_ledger_pin_is_untouched(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            before = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V4,),
            ).fetchone()
            migrate_phase8_execution_schema_v9(conn)
            after = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V4,),
            ).fetchone()
            assert (
                after["migration_checksum"] == before["migration_checksum"] == MIGRATION_CHECKSUM_V4
            )
            assert (
                after["schema_fingerprint"]
                == before["schema_fingerprint"]
                == OWNED_SCHEMA_FINGERPRINT_V4
            )
        finally:
            conn.close()

    def test_v4_live_aggregate_moves_to_v9_sanctioned_successor(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v9(conn)
            assert compute_owned_schema_fingerprint_v4(conn) == _SUCCESSOR_V4_FINGERPRINT_UNDER_V9
        finally:
            conn.close()

    def test_v5_v6_v7_v8_ledger_and_live_objects_are_untouched(self, tmp_path):
        versions_checksums = {
            MIGRATION_VERSION_V5: MIGRATION_CHECKSUM_V5,
            MIGRATION_VERSION_V6: MIGRATION_CHECKSUM_V6,
            MIGRATION_VERSION_V7: MIGRATION_CHECKSUM_V7,
            MIGRATION_VERSION_V8: MIGRATION_CHECKSUM_V8,
        }
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            before = {
                version: conn.execute(
                    "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                    "WHERE migration_version=?",
                    (version,),
                ).fetchone()
                for version in versions_checksums
            }
            before_live_v5 = compute_owned_schema_fingerprint_v5(conn)
            before_live_v6 = compute_owned_schema_fingerprint_v6(conn)
            before_live_v7 = compute_owned_schema_fingerprint_v7(conn)
            before_live_v8 = compute_owned_schema_fingerprint_v8(conn)

            migrate_phase8_execution_schema_v9(conn)

            for version, checksum in versions_checksums.items():
                row = conn.execute(
                    "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                    "WHERE migration_version=?",
                    (version,),
                ).fetchone()
                assert (
                    row["migration_checksum"] == before[version]["migration_checksum"] == checksum
                )
                assert row["schema_fingerprint"] == before[version]["schema_fingerprint"]
            assert (
                compute_owned_schema_fingerprint_v5(conn)
                == before_live_v5
                == OWNED_SCHEMA_FINGERPRINT_V5
            )
            assert (
                compute_owned_schema_fingerprint_v6(conn)
                == before_live_v6
                == OWNED_SCHEMA_FINGERPRINT_V6
            )
            assert (
                compute_owned_schema_fingerprint_v7(conn)
                == before_live_v7
                == OWNED_SCHEMA_FINGERPRINT_V7
            )
            assert (
                compute_owned_schema_fingerprint_v8(conn)
                == before_live_v8
                == OWNED_SCHEMA_FINGERPRINT_V8
            )
        finally:
            conn.close()

    def test_first_apply_touches_no_data_rows(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            data_tables = (
                "position_episodes",
                "entry_reservations",
                "close_reservations",
                "protective_stops",
                "orders",
                "protective_exit_handoffs",
                "triggers",
            )
            before_counts = {
                table: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                for table in data_tables
            }
            assert migrate_phase8_execution_schema_v9(conn) == "APPLIED"
            for table in data_tables:
                assert (
                    conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                    == before_counts[table]
                )
        finally:
            conn.close()


class TestV9Prerequisite:
    def test_rejects_missing_v8(self, tmp_path):
        conn = _v8_prerequisite_connection(tmp_path)
        try:
            with pytest.raises(Phase8ExecutionSchemaV9PrerequisiteError):
                migrate_phase8_execution_schema_v9(conn)
        finally:
            conn.close()


class TestV9PredecessorFingerprint:
    def test_pinned_predecessor_fingerprint_matches_real_v8_migrated_schema(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            for name, expected in _V9_PREDECESSOR_FINGERPRINT_BY_NAME.items():
                row = conn.execute(
                    "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
                    (name,),
                ).fetchone()
                live_fingerprint = hashlib.sha256(
                    f"{row['name']}:{row['sql']}".encode()
                ).hexdigest()
                assert live_fingerprint == expected
        finally:
            conn.close()

    def test_rejects_tampered_predecessor_trigger_with_zero_dml(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path, "v9-tampered-predecessor.sqlite3")
        try:
            conn.execute(f'DROP TRIGGER "{_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME}"')
            conn.execute(f"""
                CREATE TRIGGER {_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME}
                BEFORE UPDATE ON protective_exit_handoffs
                WHEN 1 = 0
                BEGIN
                    SELECT RAISE(ABORT, 'tampered predecessor');
                END
                """)
            conn.commit()
            tampered_sql = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                (_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME,),
            ).fetchone()["sql"]
            with pytest.raises(Phase8ExecutionSchemaPrerequisiteError):
                migrate_phase8_execution_schema_v9(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V9,),
                ).fetchone()
                is None
            )
            live_sql = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                (_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME,),
            ).fetchone()["sql"]
            assert live_sql == tampered_sql
        finally:
            conn.close()


class TestV9UnledgeredSuccessor:
    def test_rejects_live_v9_shaped_trigger_with_no_ledger_row(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            conn.execute(DROP_AMBIGUOUS_RECONCILIATION_TRIGGER_DDL_V9)
            conn.execute(AMBIGUOUS_RECONCILIATION_TRIGGER_DDL_V9)
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaPrerequisiteError):
                migrate_phase8_execution_schema_v9(conn)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V9,),
                ).fetchone()
                is None
            )
        finally:
            conn.close()


class TestV9Rollback:
    @pytest.mark.parametrize("fail_at", ["after_trigger", "after_ledger"])
    def test_injected_failure_rolls_back_atomically(self, tmp_path, fail_at):
        conn = _v9_prerequisite_connection(tmp_path, f"v9-rollback-{fail_at}.sqlite3")
        try:
            with pytest.raises(InjectedPhase8ExecutionMigrationFailure):
                migrate_phase8_execution_schema_v9(conn, fail_at=fail_at)
            assert (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V9,),
                ).fetchone()
                is None
            )
            for name, expected in _V9_PREDECESSOR_FINGERPRINT_BY_NAME.items():
                live_sql = conn.execute(
                    "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                    (name,),
                ).fetchone()["sql"]
                assert hashlib.sha256(f"{name}:{live_sql}".encode()).hexdigest() == expected
            assert migrate_phase8_execution_schema_v9(conn) == "APPLIED"
        finally:
            conn.close()


class TestV9Noop:
    def test_second_call_is_noop_and_touches_no_rows(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v9(conn)
            before = conn.execute(
                "SELECT * FROM schema_migrations ORDER BY migration_version"
            ).fetchall()
            assert migrate_phase8_execution_schema_v9(conn) == "NOOP_ALREADY_APPLIED"
            after = conn.execute(
                "SELECT * FROM schema_migrations ORDER BY migration_version"
            ).fetchall()
            assert [tuple(r) for r in after] == [tuple(r) for r in before]
        finally:
            conn.close()

    def test_noop_rejects_predecessor_v8_drift(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v9(conn)
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version=?",
                (MIGRATION_VERSION_V8,),
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v9(conn)
        finally:
            conn.close()

    def test_noop_rejects_live_ledger_source_drift(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v9(conn)
            conn.execute(f'DROP TRIGGER "{_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME}"')
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v9(conn)
        finally:
            conn.close()

    def test_noop_rejects_v4_successor_aggregate_drift(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v9(conn)
            conn.execute(f'DROP TRIGGER "{_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME}"')
            conn.execute(f"""
                CREATE TRIGGER {_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME}
                BEFORE UPDATE ON protective_exit_handoffs
                WHEN 1 = 0
                BEGIN
                    SELECT RAISE(ABORT, 'tampered successor');
                END
                """)
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v9(conn)
        finally:
            conn.close()

    def test_noop_rejects_coordinated_ledger_and_live_drift(self, tmp_path):
        conn = _v9_prerequisite_connection(tmp_path)
        try:
            migrate_phase8_execution_schema_v9(conn)
            conn.execute(f'DROP TRIGGER "{_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME}"')
            conn.execute(f"""
                CREATE TRIGGER {_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME}
                BEFORE UPDATE ON protective_exit_handoffs
                WHEN 1 = 0
                BEGIN
                    SELECT RAISE(ABORT, 'coordinated tamper');
                END
                """)
            coordinated_fingerprint = compute_owned_schema_fingerprint_v9(conn)
            assert coordinated_fingerprint != OWNED_SCHEMA_FINGERPRINT_V9
            conn.execute(
                "UPDATE schema_migrations SET schema_fingerprint=? WHERE migration_version=?",
                (coordinated_fingerprint, MIGRATION_VERSION_V9),
            )
            conn.commit()
            with pytest.raises(Phase8ExecutionSchemaDriftError):
                migrate_phase8_execution_schema_v9(conn)
        finally:
            conn.close()


class TestProtectiveExitHandoffsV9AmbiguityReconciliationAuthority:
    """Task 5C4A2: v9's sanctioned successor `trg_protective_exit_handoffs_
    ambiguous_reconciliation_transition` must require a genuine, same-ID,
    terminal, zero-fill replacement order for ABORTED/FILLED_INSTEAD
    reconciliations out of AMBIGUOUS -- never the NULL/NULL shape v4's own
    predecessor trigger wrongly permitted -- while CONFIRMED's byte-
    identical branch stays reachable."""

    def _v9_conn(self, tmp_path, name):
        conn = _v9_prerequisite_connection(tmp_path, name)
        migrate_phase8_execution_schema_v9(conn)
        return conn

    def _prepare_and_mark_ambiguous(self, conn, suffix="1", *, target_status="submitted"):
        evidence = _seed_protective_exit_handoff_evidence(conn, suffix=suffix)
        handoff_id = _insert_matching_handoff(conn, evidence)
        conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        TestProtectiveExitHandoffsOutcomeTransition._mark_ambiguous_evidence(
            conn, evidence, target_status=target_status
        )
        reconciliation_json = build_protective_exit_reconciliation_content(
            reason="replacement_identity_conflict",
            target_client_order_id=evidence["target_client_order_id"],
            target_status=target_status,
            replacement_client_order_id=evidence["replacement_client_order_id"],
            replacement_status="submitted",
        )
        conn.execute(
            "UPDATE protective_exit_handoffs SET state='AMBIGUOUS', "
            "resolved_at='2026-08-09T00:05:00+00:00', reconciliation_json=? "
            "WHERE handoff_id=?",
            (reconciliation_json, handoff_id),
        )
        conn.commit()
        return evidence, handoff_id, reconciliation_json

    def _assert_still_ambiguous(self, conn, handoff_id, original_reconciliation_json):
        row = conn.execute(
            "SELECT state, reconciliation_json, ambiguity_reconciled_at, "
            "ambiguity_reconciliation_json FROM protective_exit_handoffs WHERE handoff_id=?",
            (handoff_id,),
        ).fetchone()
        assert row["state"] == "AMBIGUOUS"
        assert row["reconciliation_json"] == original_reconciliation_json
        assert row["ambiguity_reconciled_at"] is None
        assert row["ambiguity_reconciliation_json"] is None

    # --- ABORTED: target stop order still live, replacement died on the broker ---

    def test_aborted_reconciliation_accepts_genuine_terminal_replacement(self, tmp_path):
        conn = self._v9_conn(tmp_path, "v9-aborted-positive.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replacement died on the broker; target stop remains live",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="canceled",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='ABORTED', "
                "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                (ambiguity_reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state, resolved_at, reconciliation_json, ambiguity_reconciled_at, "
                "ambiguity_reconciliation_json FROM protective_exit_handoffs WHERE handoff_id=?",
                (handoff_id,),
            ).fetchone()
            assert row["state"] == "ABORTED"
            assert row["resolved_at"] == "2026-08-09T00:05:00+00:00"
            assert row["reconciliation_json"] == original_reconciliation_json
            assert row["ambiguity_reconciled_at"] == "2026-08-09T00:10:00+00:00"
            assert (
                json.loads(row["ambiguity_reconciliation_json"])["replacement_status"] == "canceled"
            )
            released = conn.execute(
                "SELECT state, released_at FROM close_reservations WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            ).fetchone()
            assert released["state"] == "RELEASED"
            assert released["released_at"] == "2026-08-09T00:10:00+00:00"
            still_active = conn.execute(
                "SELECT state, covered_quantity FROM protective_stops WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            ).fetchone()
            assert still_active["state"] == "ACTIVE"
            assert still_active["covered_quantity"] == 100
        finally:
            conn.close()

    def test_aborted_reconciliation_rejects_still_live_replacement(self, tmp_path):
        """The replacement order is still `submitted` (broker-live) -- never
        a genuine terminal outcome, so ABORTED can never truthfully claim
        the target stop was simply left alone."""
        conn = self._v9_conn(tmp_path, "v9-aborted-still-live.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="falsely claims the replacement died",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (ambiguity_reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_ambiguous(conn, handoff_id, original_reconciliation_json)
        finally:
            conn.close()

    def test_aborted_reconciliation_rejects_replacement_with_positive_fill(self, tmp_path):
        conn = self._v9_conn(tmp_path, "v9-aborted-nonzero-fill.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE orders SET status='canceled', filled_quantity=10, filled_avg_price=20.0 "
                "WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="falsely claims zero-fill",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="canceled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (ambiguity_reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_ambiguous(conn, handoff_id, original_reconciliation_json)
        finally:
            conn.close()

    def test_aborted_reconciliation_rejects_wrong_replacement_identity(self, tmp_path):
        conn = self._v9_conn(tmp_path, "v9-aborted-wrong-id.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="names a different order entirely",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id="tb-some-other-order",
                replacement_status="canceled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (ambiguity_reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_ambiguous(conn, handoff_id, original_reconciliation_json)
        finally:
            conn.close()

    def test_aborted_reconciliation_rejects_target_already_filled(self, tmp_path):
        """Claims the target is still `submitted`, but the live target order
        has actually filled -- the still-live-target re-verification must
        catch a stale/forged claim."""
        conn = self._v9_conn(tmp_path, "v9-aborted-target-filled.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            conn.execute(
                "UPDATE orders SET status='filled', filled_quantity=quantity, "
                "filled_avg_price=20.0 WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="falsely claims the target is still live",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="canceled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (ambiguity_reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_ambiguous(conn, handoff_id, original_reconciliation_json)
        finally:
            conn.close()

    def test_aborted_reconciliation_rejects_replacement_broker_id_replayed_from_target(
        self, tmp_path
    ):
        """The replacement's broker identity must be distinct from the
        target's own -- a forged replacement row replaying the target's own
        broker order id can never satisfy the shape."""
        conn = self._v9_conn(tmp_path, "v9-aborted-replayed-broker-id.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE orders SET status='canceled', broker_order_id=? " "WHERE client_order_id=?",
                (evidence["target_broker_order_id"], evidence["replacement_client_order_id"]),
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="replacement broker id replayed from target",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="canceled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (ambiguity_reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_ambiguous(conn, handoff_id, original_reconciliation_json)
        finally:
            conn.close()

    def test_aborted_reconciliation_rejects_null_replacement_fields(self, tmp_path):
        """Unlike v4/v7's own ordinary PREPARED-origin ABORTED evidence
        (where a NULL/NULL replacement is a legal shape), reconciling *out
        of* AMBIGUOUS always has a genuine replacement -- silently omitting
        it can never be truthful evidence."""
        conn = self._v9_conn(tmp_path, "v9-aborted-null-replacement.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="omits the replacement entirely",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (ambiguity_reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_ambiguous(conn, handoff_id, original_reconciliation_json)
        finally:
            conn.close()

    def test_aborted_reconciliation_rollback_is_atomic_with_no_release(self, tmp_path):
        conn = self._v9_conn(tmp_path, "v9-aborted-atomic.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="falsely claims the replacement died",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="submitted",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="canceled",
            )
            conn.execute("BEGIN IMMEDIATE")
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='ABORTED', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (ambiguity_reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_ambiguous(conn, handoff_id, original_reconciliation_json)
            reservation = conn.execute(
                "SELECT state FROM close_reservations WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            ).fetchone()
            assert reservation["state"] == "CLAIMED"
        finally:
            conn.close()

    # --- FILLED_INSTEAD: target stop itself filled, replacement died ---

    def test_filled_instead_reconciliation_accepts_genuine_target_fill(self, tmp_path):
        conn = self._v9_conn(tmp_path, "v9-filled-instead-positive.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                conn, evidence
            )
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="the target stop filled before the replacement could",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="canceled",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                (ambiguity_reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state, resolved_at, reconciliation_json, ambiguity_reconciled_at "
                "FROM protective_exit_handoffs WHERE handoff_id=?",
                (handoff_id,),
            ).fetchone()
            assert row["state"] == "FILLED_INSTEAD"
            assert row["resolved_at"] == "2026-08-09T00:05:00+00:00"
            assert row["reconciliation_json"] == original_reconciliation_json
            assert row["ambiguity_reconciled_at"] == "2026-08-09T00:10:00+00:00"
            released = conn.execute(
                "SELECT state, released_at FROM close_reservations WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            ).fetchone()
            assert released["state"] == "RELEASED"
            assert released["released_at"] == "2026-08-09T00:10:00+00:00"
        finally:
            conn.close()

    def test_filled_instead_reconciliation_rejects_underfilled_target(self, tmp_path):
        """The target order's own `fills` evidence must match its full
        replacement-bound quantity exactly -- a partial fill can never
        satisfy `_EXACT_FILL_AUTHORITY_FUNCTION`."""
        conn = self._v9_conn(tmp_path, "v9-filled-instead-underfilled.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE orders SET status='filled', filled_quantity=50, filled_avg_price=20.0 "
                "WHERE client_order_id=?",
                (evidence["target_client_order_id"],),
            )
            conn.execute(
                "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
                "filled_at) VALUES (?, ?, ?, 'sell', 50, 20.0, ?)",
                (
                    f"fill-{evidence['target_client_order_id']}",
                    evidence["target_client_order_id"],
                    evidence["symbol"],
                    _HANDOFF_EVIDENCE_ISO,
                ),
            )
            conn.execute(
                "UPDATE close_reservations SET state='FILLED', filled_quantity=50, "
                "remaining_quantity=50 WHERE close_reservation_id=?",
                (evidence["protective_close_reservation_id"],),
            )
            conn.execute(
                "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0 "
                "WHERE protective_stop_id=?",
                (evidence["protective_stop_id"],),
            )
            conn.execute(
                "UPDATE position_episodes SET state='CLOSED', closed_at=? "
                "WHERE position_episode_id=?",
                (_HANDOFF_EVIDENCE_ISO, evidence["position_episode_id"]),
            )
            conn.execute(
                "UPDATE orders SET status='canceled' WHERE client_order_id=?",
                (evidence["replacement_client_order_id"],),
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="falsely claims a full fill",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="canceled",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (ambiguity_reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_ambiguous(conn, handoff_id, original_reconciliation_json)
        finally:
            conn.close()

    def test_filled_instead_reconciliation_rejects_still_live_replacement(self, tmp_path):
        conn = self._v9_conn(tmp_path, "v9-filled-instead-still-live.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                conn, evidence
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="falsely claims the replacement died",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (ambiguity_reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_ambiguous(conn, handoff_id, original_reconciliation_json)
        finally:
            conn.close()

    def test_filled_instead_reconciliation_rollback_is_atomic_with_no_release(self, tmp_path):
        conn = self._v9_conn(tmp_path, "v9-filled-instead-atomic.sqlite3")
        try:
            evidence, handoff_id, original_reconciliation_json = self._prepare_and_mark_ambiguous(
                conn
            )
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_filled_instead_evidence(
                conn, evidence
            )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="falsely claims the replacement died",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="filled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            with pytest.raises(sqlite3.IntegrityError, match="illegal"):
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state='FILLED_INSTEAD', "
                    "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                    "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                    (ambiguity_reconciliation_json, handoff_id),
                )
            conn.rollback()
            self._assert_still_ambiguous(conn, handoff_id, original_reconciliation_json)
            reservation = conn.execute(
                "SELECT state FROM close_reservations WHERE close_reservation_id=?",
                (evidence["strategy_exit_close_reservation_id"],),
            ).fetchone()
            assert reservation["state"] == "CLAIMED"
        finally:
            conn.close()

    # --- CONFIRMED: v9's own byte-identical branch stays reachable ---

    def test_confirmed_reconciliation_still_reachable_under_v9(self, tmp_path):
        conn = self._v9_conn(tmp_path, "v9-confirmed-still-reachable.sqlite3")
        try:
            evidence, handoff_id, _ = self._prepare_and_mark_ambiguous(conn)
            conn.execute("BEGIN IMMEDIATE")
            TestProtectiveExitHandoffsOutcomeTransition._mark_confirmed_evidence(conn, evidence)
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason="follow-up reconciliation confirmed the replace",
                target_client_order_id=evidence["target_client_order_id"],
                target_status="canceled",
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status="submitted",
            )
            conn.execute(
                "UPDATE protective_exit_handoffs SET state='CONFIRMED', "
                "ambiguity_reconciled_at='2026-08-09T00:10:00+00:00', "
                "ambiguity_reconciliation_json=? WHERE handoff_id=?",
                (ambiguity_reconciliation_json, handoff_id),
            )
            conn.commit()
            row = conn.execute(
                "SELECT state FROM protective_exit_handoffs WHERE handoff_id=?", (handoff_id,)
            ).fetchone()
            assert row["state"] == "CONFIRMED"
        finally:
            conn.close()


def test_phase8_exposes_exact_phase7b_v7_successor_verifier():
    from tradebot.execution.admission import phase8_execution_schema as phase8_schema

    assert callable(phase8_schema.verify_v9_schema_authority_under_phase7b_v7)


def _apply_phase7b_v7_after_phase8_v9(tmp_path, name):
    from tradebot.execution.admission import phase7b_schema as phase7b

    conn = _v9_prerequisite_connection(tmp_path, name)
    assert migrate_phase8_execution_schema_v9(conn) == "APPLIED"
    assert phase7b.migrate_phase7b_partial_entry_protection_v7(conn) == "APPLIED"
    return conn


def _snapshot_nonledger_rows(conn):
    tables = [
        row["name"]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name NOT LIKE 'sqlite_%' AND name != 'schema_migrations' ORDER BY name"
        ).fetchall()
    ]
    return {
        table: [tuple(row) for row in conn.execute(f'SELECT * FROM "{table}" ORDER BY 1')]
        for table in tables
    }


def _snapshot_schema_objects(conn):
    return [
        tuple(row)
        for row in conn.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        ).fetchall()
    ]


def _snapshot_migration_fingerprints(conn):
    return [
        tuple(row)
        for row in conn.execute(
            "SELECT migration_version, migration_checksum, schema_fingerprint "
            "FROM schema_migrations ORDER BY migration_version"
        ).fetchall()
    ]


def test_phase7b_v7_fresh_populated_upgrade_and_noop_preserve_history(tmp_path):
    from tradebot.execution.admission import phase7b_schema as phase7b
    from tradebot.execution.admission import phase8_execution_schema as phase8

    populated_root = tmp_path / "populated"
    fresh_root = tmp_path / "fresh"
    populated_root.mkdir()
    fresh_root.mkdir()
    populated = _v9_prerequisite_connection(populated_root, "phase7b-v7-populated.sqlite3")
    fresh = _v9_prerequisite_connection(fresh_root, "phase7b-v7-fresh.sqlite3")
    try:
        assert migrate_phase8_execution_schema_v9(populated) == "APPLIED"
        assert migrate_phase8_execution_schema_v9(fresh) == "APPLIED"
        trigger_sql = {
            row["name"]: row["sql"]
            for row in populated.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND sql IS NOT NULL"
            ).fetchall()
        }
        evidence = _seed_protective_exit_handoff_evidence(populated, suffix="v7-history")
        installed = {
            row["name"]
            for row in populated.execute(
                "SELECT name FROM sqlite_master WHERE type='trigger'"
            ).fetchall()
        }
        for name, sql in trigger_sql.items():
            if name not in installed:
                populated.execute(sql)
        populated.commit()
        phase8.verify_v9_schema_authority(populated)
        assert evidence["position_episode_id"]
        before_rows = _snapshot_nonledger_rows(populated)
        before_fingerprints = _snapshot_migration_fingerprints(populated)

        assert phase7b.migrate_phase7b_partial_entry_protection_v7(populated) == "APPLIED"
        assert phase7b.migrate_phase7b_partial_entry_protection_v7(fresh) == "APPLIED"
        assert _snapshot_nonledger_rows(populated) == before_rows
        after_fingerprints = _snapshot_migration_fingerprints(populated)
        before_by_version = {row[0]: row[1:] for row in before_fingerprints}
        after_by_version = {row[0]: row[1:] for row in after_fingerprints}
        assert {version: after_by_version[version] for version in before_by_version} == (
            before_by_version
        )
        assert set(after_by_version) - set(before_by_version) == {phase7b.MIGRATION_VERSION_V7}
        assert _snapshot_schema_objects(populated) == _snapshot_schema_objects(fresh)
        assert after_fingerprints == _snapshot_migration_fingerprints(fresh)
        phase8.verify_v9_schema_authority_under_phase7b_v7(populated)
        phase8.verify_v9_schema_authority_under_phase7b_v7(fresh)

        writes = []
        populated.set_trace_callback(
            lambda sql: (
                writes.append(sql)
                if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))
                else None
            )
        )
        assert (
            phase7b.migrate_phase7b_partial_entry_protection_v7(populated) == "NOOP_ALREADY_APPLIED"
        )
        populated.set_trace_callback(None)
        assert writes == []
        assert _snapshot_nonledger_rows(populated) == before_rows
        assert _snapshot_migration_fingerprints(populated) == after_fingerprints
    finally:
        populated.close()
        fresh.close()


@pytest.mark.parametrize("mode", ["missing", "invalid"])
def test_phase7b_v7_verifier_rejects_missing_or_invalid_phase8_v9_ledger(tmp_path, mode):
    from tradebot.execution.admission import phase8_execution_schema as phase8

    conn = _apply_phase7b_v7_after_phase8_v9(tmp_path, f"phase8-ledger-{mode}.sqlite3")
    try:
        if mode == "missing":
            conn.execute(
                "DELETE FROM schema_migrations WHERE migration_version=?",
                (phase8.MIGRATION_VERSION_V9,),
            )
        else:
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='forged' "
                "WHERE migration_version=?",
                (phase8.MIGRATION_VERSION_V9,),
            )
        with pytest.raises(phase8.Phase8ExecutionSchemaDriftError):
            phase8.verify_v9_schema_authority_under_phase7b_v7(conn)
    finally:
        conn.close()


def test_phase7b_v7_verifier_rejects_missing_v6_ledger(tmp_path):
    from tradebot.execution.admission import phase7b_schema as phase7b
    from tradebot.execution.admission import phase8_execution_schema as phase8

    conn = _apply_phase7b_v7_after_phase8_v9(tmp_path, "missing-phase7b-v6.sqlite3")
    try:
        conn.execute(
            "DELETE FROM schema_migrations WHERE migration_version=?",
            (phase7b.MIGRATION_VERSION_V6,),
        )
        with pytest.raises((phase8.Phase8ExecutionSchemaDriftError, phase7b.MigrationDriftError)):
            phase8.verify_v9_schema_authority_under_phase7b_v7(conn)
    finally:
        conn.close()


def test_phase7b_v7_verifier_rejects_forged_trigger_successor(tmp_path):
    from tradebot.execution.admission import phase8_execution_schema as phase8

    conn = _apply_phase7b_v7_after_phase8_v9(tmp_path, "forged-v7-trigger.sqlite3")
    try:
        conn.execute("DROP TRIGGER trg_close_reservation_insert_shape")
        conn.execute(
            "CREATE TRIGGER trg_close_reservation_insert_shape BEFORE INSERT ON "
            "close_reservations BEGIN SELECT 1; END"
        )
        with pytest.raises(phase8.Phase8ExecutionSchemaDriftError):
            phase8.verify_v9_schema_authority_under_phase7b_v7(conn)
    finally:
        conn.close()


def test_phase7b_v7_verifier_rejects_unknown_successor_ledger(tmp_path):
    from tradebot.execution.admission import phase8_execution_schema as phase8

    conn = _apply_phase7b_v7_after_phase8_v9(tmp_path, "unknown-v7-successor.sqlite3")
    try:
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, application_version, "
            "migration_checksum, schema_fingerprint, applied_at) VALUES "
            "('phase_7b_v8_unknown', 'test', 'forged', 'forged', 1760000000000000)"
        )
        with pytest.raises(phase8.Phase8ExecutionSchemaDriftError):
            phase8.verify_v9_schema_authority_under_phase7b_v7(conn)
    finally:
        conn.close()
