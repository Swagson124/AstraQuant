"""Phase 7B v5.28 final attempt-manifest and close-kind enforcement preflight.

Temporary, uncommitted. Builds on v5.27's suite: same fresh/upgrade migration
coverage, T0-T3 lifecycle, reservation/hold lifecycle, and revision/repair
verification, now against the v5.28 manifest (phase7b_v528_manifest.py) which
adds the complete risk_evaluation_attempts trigger set, restricts ordinary
close-reservation insertion to strategy_exit/pending_entry_partial_close, and
finalizes the migration-only legacy identity contract. The three v5.27 "gap"
tests are retained under new names as regressions that now pass because the
gaps are closed, plus new regressions for the v5.28-specific requirements.

Not committed to the repository. Not run against production data. No
broker order is submitted.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

REPO_SRC = Path(r"C:\Projects\TradingBot\src")
sys.path.insert(0, str(REPO_SRC))
sys.path.insert(0, str(Path(__file__).parent))

from tradebot.execution.admission.schema import init_schema  # noqa: E402
import phase7b_v528_manifest as m  # noqa: E402

now_epoch_us = m.now_epoch_us
new_id = m.new_id
iso_now = m.iso_now

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _fresh_connection(tmp_path, name="phase7b_v527.sqlite3") -> sqlite3.Connection:
    db_path = tmp_path / name
    c = sqlite3.connect(str(db_path))
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys = ON")
    return c


@pytest.fixture
def conn(tmp_path):
    c = _fresh_connection(tmp_path)
    init_schema(c)
    result = m.build_phase_7b_schema(c)
    assert result == "APPLIED"
    yield c
    c.close()


# ---------------------------------------------------------------------------
# Seed helpers (shared across sections)
# ---------------------------------------------------------------------------


def seed_trigger(conn, trigger_key: str, trigger_type: str = "strategy_signal") -> None:
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) VALUES (?, ?, ?, ?)",
        (new_id("trg-id"), trigger_key, trigger_type, iso_now()),
    )


def seed_envelope(conn, trigger_key: str, strategy_id: str, symbol: str, action: str = "ENTER_LONG") -> None:
    conn.execute(
        "INSERT OR IGNORE INTO risk_policy_snapshots (policy_hash, schema_version, canonical_policy_json, evaluator_version, first_recorded_at) "
        "VALUES (?, 1, '{}', 1, ?)",
        ("policy-hash-fixed", iso_now()),
    )
    conn.execute(
        "INSERT OR IGNORE INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, symbol, action, "
        "decision_time, timeframe, source_bar_identity, payload_json, payload_hash, policy_hash, economic_expiry_at, recorded_at) "
        "VALUES (?, 1, ?, ?, ?, ?, '1hour', 'bar-1', '{}', 'payload-hash', 'policy-hash-fixed', ?, ?)",
        (trigger_key, strategy_id, symbol, action, iso_now(), iso_now(), iso_now()),
    )


def seed_episode(conn, strategy_id: str, symbol: str, state: str = "OPEN") -> str:
    episode_id = new_id("ep")
    conn.execute(
        "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, opened_at, state, "
        "max_attributed_quantity_reached, quantity_scale) VALUES (?, ?, ?, ?, ?, 100, 6)",
        (episode_id, symbol, strategy_id, iso_now(), state),
    )
    return episode_id


def seed_order(conn, client_order_id, strategy_id, symbol, side="buy", order_type="limit", status="accepted"):
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, quantity, "
        "order_type, time_in_force, status, created_at) VALUES (?, 'x', ?, ?, ?, 1.0, ?, 'day', ?, ?)",
        (client_order_id, strategy_id, symbol, side, order_type, status, iso_now()),
    )


def seed_entry_reservation(conn, trigger_key, strategy_id, symbol, state="RESERVED"):
    entry_id = new_id("er")
    conn.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, symbol, quantity_scale, "
        "price_scale, money_scale, original_quantity, remaining_quantity, max_limit_price, original_notional, "
        "original_risk_amount, state, created_at, expires_at) VALUES (?, ?, ?, ?, 6, 2, 2, 100000000, 100000000, "
        "20000, 2000000, 100000, 'RESERVED', ?, ?)",
        (entry_id, trigger_key, strategy_id, symbol, iso_now(), iso_now()),
    )
    if state == "RESERVED":
        return entry_id, None
    seed_envelope(conn, trigger_key, strategy_id, symbol, action="ENTER_LONG")
    client_order_id = f"tb-{hashlib.sha256(entry_id.encode()).hexdigest()[:32]}"
    conn.execute(
        "UPDATE entry_reservations SET expected_client_order_id=?, client_order_id_scheme='strategy_signal_v1', "
        "client_order_id_scheme_version=1, identity_source_type='trigger_signal_envelope', identity_source_id=? "
        "WHERE entry_reservation_id=?",
        (client_order_id, trigger_key, entry_id),
    )
    seed_order(conn, client_order_id, strategy_id, symbol, side="buy", order_type="limit")
    conn.execute(
        "UPDATE entry_reservations SET state='CLAIMED', claimed_client_order_id=?, claimed_at=? WHERE entry_reservation_id=?",
        (client_order_id, now_epoch_us(), entry_id),
    )
    conn.execute("UPDATE entry_reservations SET state='SUBMITTED' WHERE entry_reservation_id=?", (entry_id,))
    fill_id = None
    if state in ("PARTIALLY_FILLED", "FILLED"):
        conn.execute("UPDATE entry_reservations SET state=? WHERE entry_reservation_id=?", (state, entry_id))
        fill_id = new_id("fill")
        conn.execute(
            "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
            "VALUES (?, ?, ?, 'buy', 1.0, 100.0, ?)",
            (fill_id, client_order_id, symbol, iso_now()),
        )
    return entry_id, fill_id


def seed_close_reservation_row(conn, trigger_key, episode_id, strategy_id, symbol, reservation_kind="protective_stop",
                                parent_entry_reservation_id=None, safety_authorization_id=None):
    close_id = new_id("cr")
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, position_episode_id, reservation_kind, "
        "parent_entry_reservation_id, strategy_id, symbol, quantity_scale, price_scale, requested_quantity, "
        "granted_quantity, remaining_quantity, state, created_at, expires_at, safety_authorization_id) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, 6, 2, 100000000, 100000000, 100000000, 'RESERVED', ?, ?, ?)",
        (close_id, trigger_key, episode_id, reservation_kind, parent_entry_reservation_id, strategy_id, symbol,
         iso_now(), iso_now(), safety_authorization_id),
    )
    return close_id


def seed_provenance_conflict_hold(conn, trigger_key: str) -> str:
    hold_id = new_id("hold")
    conn.execute(
        "INSERT INTO risk_decision_evaluation_log (evaluation_id, trigger_key, outcome, detail_json, evaluated_at) "
        "VALUES (?, ?, 'ADMITTED', '{}', ?)",
        (f"eval-{hold_id}", trigger_key, iso_now()),
    )
    attempt_id = new_id("att")
    conn.execute(
        "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, ownership_token, state, "
        "acquisition_result, claimed_at, lease_expires_at, finalized_at, counts_toward_evidence_limit) "
        "VALUES (?, ?, 1, 'tok', 'CLAIMED', NULL, ?, ?, NULL, 0)",
        (attempt_id, trigger_key, now_epoch_us(), now_epoch_us() + 60_000_000),
    )
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='ABANDONED', finalized_at=? WHERE attempt_id=?",
        (now_epoch_us(), attempt_id),
    )
    conn.execute(
        "INSERT INTO trigger_integrity_holds (hold_id, hold_type, trigger_key, observing_attempt_id, "
        "observed_terminal_evaluation_id, reason, detail_json, created_at, state) "
        "SELECT ?, 'PROVENANCE_CONFLICT', ?, attempt_id, ?, 'terminal_decision_provenance_conflict', '{}', ?, 'ACTIVE' "
        "FROM risk_evaluation_attempts WHERE trigger_key = ? LIMIT 1",
        (hold_id, trigger_key, f"eval-{hold_id}", now_epoch_us(), trigger_key),
    )
    return hold_id


def seed_safety_authorization(conn, hold_id: str, trigger_key: str, episode_id: str, strategy_id: str, symbol: str,
                               purpose="protective_stop_restoration"):
    auth_id = new_id("hsa")
    expected_id = f"tbsafe-{hashlib.sha256(auth_id.encode()).hexdigest()[:32]}"
    conn.execute(
        "INSERT INTO hold_safety_authorizations (safety_authorization_id, hold_id, trigger_key, position_episode_id, "
        "strategy_id, symbol, side, order_type, purpose, quantity_scale, quantity_increment_scaled, "
        "instrument_policy_hash, initial_unprotected_quantity, max_authorized_quantity, creation_evidence_json, "
        "creation_evidence_hash, expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, "
        "authorized_at, state) "
        "VALUES (?, ?, ?, ?, ?, ?, 'sell', 'stop', ?, 6, 1000000, "
        "'instr-hash', 100000000, 100000000, '{}', 'ev-hash', ?, 'safety_authorization_v1', 1, ?, 'AUTHORIZED')",
        (auth_id, hold_id, trigger_key, episode_id, strategy_id, symbol, purpose, expected_id, now_epoch_us()),
    )
    return auth_id, expected_id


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


def claim_close_reservation_with_safety(conn, close_id, auth_id, expected_id, strategy_id, symbol):
    conn.execute(
        "UPDATE close_reservations SET expected_client_order_id=?, client_order_id_scheme='safety_authorization_v1', "
        "client_order_id_scheme_version=1, identity_source_type='safety_authorization', identity_source_id=? "
        "WHERE close_reservation_id=?",
        (expected_id, auth_id, close_id),
    )
    ev_id = seed_consumption_evidence(conn, auth_id, close_id, expected_id)
    seed_order(conn, expected_id, strategy_id, symbol, side="sell", order_type="stop")
    conn.execute(
        "UPDATE close_reservations SET state='CLAIMED', claimed_client_order_id=?, claimed_at=?, consumption_evidence_id=? "
        "WHERE close_reservation_id=?",
        (expected_id, now_epoch_us(), ev_id, close_id),
    )
    return ev_id


# =============================================================================
# Section 1: complete manifest installation and structural verification
# =============================================================================


def test_complete_manifest_installed_and_structurally_verified(conn):
    m.verify_complete_manifest(conn)


def test_no_selectively_installed_objects_all_owned_tables_present(conn):
    tables = {r["name"] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    assert m.EXPECTED_NEW_TABLES <= tables


# =============================================================================
# Section 2: fresh path, upgrade path, no-op rerun, failure injection/rollback
# =============================================================================


def test_fresh_path_rerun_is_verified_noop(conn):
    result = m.build_phase_7b_schema(conn)
    assert result == "NOOP_ALREADY_APPLIED"
    m.verify_complete_manifest(conn)


def test_fresh_path_drift_detected_on_checksum_mismatch(tmp_path):
    c = _fresh_connection(tmp_path, "drift.sqlite3")
    init_schema(c)
    m.build_phase_7b_schema(c)
    c.execute("UPDATE schema_migrations SET migration_checksum='tampered' WHERE migration_version=?", (m.MIGRATION_VERSION,))
    with pytest.raises(m.MigrationDriftError):
        m.build_phase_7b_schema(c)
    c.close()


def _seed_legacy_phase7a_data(c):
    """Seeds representative Phase 7A data before the Phase 7B migration runs,
    covering: an untouched RESERVED entry, a validly-claimed entry, an
    unrecoverable-claim entry (tombstone target), a normal RESERVED close, a
    validly-claimed close, and a close whose episode relationship is broken
    (archive target -- simulated via a temporary FK-off insert, matching how
    such a row could only have arisen from a historical, since-fixed defect)."""
    seed_trigger(c, "legacy-trg-1")
    seed_trigger(c, "legacy-trg-2")
    seed_trigger(c, "legacy-trg-3")
    episode_id = seed_episode(c, "legacy-strat", "SPY")

    reserved_entry_id = new_id("er")
    c.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, symbol, quantity_scale, "
        "price_scale, money_scale, original_quantity, remaining_quantity, max_limit_price, original_notional, "
        "original_risk_amount, state, created_at, expires_at) VALUES (?, 'legacy-trg-1', 'legacy-strat', 'SPY', 6, "
        "2, 2, 100000000, 100000000, 20000, 2000000, 100000, 'RESERVED', ?, ?)",
        (reserved_entry_id, iso_now(), iso_now()),
    )

    claimed_entry_id = new_id("er")
    order_id = f"legacy-order-{claimed_entry_id}"
    seed_order(c, order_id, "legacy-strat", "SPY", side="buy", order_type="limit")
    c.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, symbol, quantity_scale, "
        "price_scale, money_scale, original_quantity, remaining_quantity, max_limit_price, original_notional, "
        "original_risk_amount, state, claimed_client_order_id, created_at, expires_at) VALUES (?, 'legacy-trg-2', "
        "'legacy-strat', 'SPY', 6, 2, 2, 100000000, 100000000, 20000, 2000000, 100000, 'SUBMITTED', ?, ?, ?)",
        (claimed_entry_id, order_id, iso_now(), iso_now()),
    )

    orphan_entry_id = new_id("er")
    c.commit()
    c.execute("PRAGMA foreign_keys = OFF")
    c.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, symbol, quantity_scale, "
        "price_scale, money_scale, original_quantity, remaining_quantity, max_limit_price, original_notional, "
        "original_risk_amount, state, claimed_client_order_id, created_at, expires_at) VALUES (?, 'legacy-trg-3', "
        "'legacy-strat', 'SPY', 6, 2, 2, 100000000, 100000000, 20000, 2000000, 100000, 'SUBMITTED', "
        "'no-such-order', ?, ?)",
        (orphan_entry_id, iso_now(), iso_now()),
    )
    c.commit()
    c.execute("PRAGMA foreign_keys = ON")

    reserved_close_id = new_id("cr")
    c.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, position_episode_id, reservation_kind, "
        "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, granted_quantity, remaining_quantity, "
        "state, created_at, expires_at) VALUES (?, 'legacy-trg-1', ?, 'strategy_exit', 'legacy-strat', 'SPY', 6, 2, "
        "100000000, 100000000, 100000000, 'RESERVED', ?, ?)",
        (reserved_close_id, episode_id, iso_now(), iso_now()),
    )

    claimed_close_id = new_id("cr")
    close_order_id = f"legacy-close-order-{claimed_close_id}"
    seed_order(c, close_order_id, "legacy-strat", "SPY", side="sell", order_type="market")
    c.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, position_episode_id, reservation_kind, "
        "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, granted_quantity, remaining_quantity, "
        "state, claimed_client_order_id, created_at, expires_at) VALUES (?, 'legacy-trg-2', ?, 'strategy_exit', "
        "'legacy-strat', 'SPY', 6, 2, 100000000, 100000000, 100000000, 'SUBMITTED', ?, ?, ?)",
        (claimed_close_id, episode_id, close_order_id, iso_now(), iso_now()),
    )

    mismatched_episode_id = seed_episode(c, "other-strat", "QQQ")
    c.commit()
    c.execute("PRAGMA foreign_keys = OFF")
    mismatched_close_id = new_id("cr")
    c.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, position_episode_id, reservation_kind, "
        "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, granted_quantity, remaining_quantity, "
        "state, created_at, expires_at) VALUES (?, 'legacy-trg-3', ?, 'strategy_exit', 'legacy-strat', 'SPY', 6, 2, "
        "100000000, 100000000, 100000000, 'RESERVED', ?, ?)",
        (mismatched_close_id, mismatched_episode_id, iso_now(), iso_now()),
    )
    c.commit()
    c.execute("PRAGMA foreign_keys = ON")

    return {
        "reserved_entry_id": reserved_entry_id,
        "claimed_entry_id": claimed_entry_id,
        "claimed_entry_order_id": order_id,
        "orphan_entry_id": orphan_entry_id,
        "reserved_close_id": reserved_close_id,
        "claimed_close_id": claimed_close_id,
        "claimed_close_order_id": close_order_id,
        "mismatched_close_id": mismatched_close_id,
    }


def test_upgrade_path_preserves_transforms_archives_holds_and_targets(tmp_path):
    c = _fresh_connection(tmp_path, "upgrade.sqlite3")
    init_schema(c)
    ids = _seed_legacy_phase7a_data(c)

    result = m.build_phase_7b_schema(c)
    assert result == "APPLIED"
    m.verify_complete_manifest(c)

    reserved_entry = c.execute(
        "SELECT state, claimed_client_order_id, validation_revision FROM entry_reservations WHERE entry_reservation_id=?",
        (ids["reserved_entry_id"],),
    ).fetchone()
    assert reserved_entry["state"] == "RESERVED"
    assert reserved_entry["claimed_client_order_id"] is None
    assert reserved_entry["validation_revision"] == 0

    claimed_entry = c.execute(
        "SELECT state, claimed_client_order_id, claimed_at, expected_client_order_id, client_order_id_scheme, "
        "identity_source_type, identity_source_id FROM entry_reservations WHERE entry_reservation_id=?",
        (ids["claimed_entry_id"],),
    ).fetchone()
    assert claimed_entry["state"] == "SUBMITTED"
    assert claimed_entry["claimed_client_order_id"] == ids["claimed_entry_order_id"]
    assert claimed_entry["claimed_at"] is not None
    assert claimed_entry["expected_client_order_id"] == ids["claimed_entry_order_id"]
    assert claimed_entry["client_order_id_scheme"] == "legacy_migration_v1"
    assert claimed_entry["identity_source_type"] == "legacy_migration"
    # v5.28: identity_source_id is the self-referential original-reservation identity,
    # not the claimed order id (expected_client_order_id already carries that).
    assert claimed_entry["identity_source_id"] == ids["claimed_entry_id"]

    orphan_entry = c.execute(
        "SELECT state, claimed_client_order_id, release_reason FROM entry_reservations WHERE entry_reservation_id=?",
        (ids["orphan_entry_id"],),
    ).fetchone()
    assert orphan_entry["state"] == "RELEASED"
    assert orphan_entry["claimed_client_order_id"] is None
    assert orphan_entry["release_reason"] == "migration_anomaly_quarantined"
    orphan_target = c.execute(
        "SELECT reason, state FROM integrity_hold_targets WHERE target_table='entry_reservations' AND target_row_id=?",
        (ids["orphan_entry_id"],),
    ).fetchone()
    assert orphan_target["reason"] == "no_corresponding_order"
    assert orphan_target["state"] == "ACTIVE"

    reserved_close = c.execute(
        "SELECT state FROM close_reservations WHERE close_reservation_id=?", (ids["reserved_close_id"],)
    ).fetchone()
    assert reserved_close["state"] == "RESERVED"

    claimed_close = c.execute(
        "SELECT state, claimed_client_order_id, expected_client_order_id, client_order_id_scheme, "
        "identity_source_type, identity_source_id FROM close_reservations WHERE close_reservation_id=?",
        (ids["claimed_close_id"],),
    ).fetchone()
    assert claimed_close["state"] == "SUBMITTED"
    assert claimed_close["claimed_client_order_id"] == ids["claimed_close_order_id"]
    assert claimed_close["expected_client_order_id"] == ids["claimed_close_order_id"]
    assert claimed_close["client_order_id_scheme"] == "legacy_migration_v1"
    assert claimed_close["identity_source_type"] == "legacy_migration"
    assert claimed_close["identity_source_id"] == ids["claimed_close_id"]

    mismatched_still_present = c.execute(
        "SELECT 1 FROM close_reservations WHERE close_reservation_id=?", (ids["mismatched_close_id"],)
    ).fetchone()
    assert mismatched_still_present is None, "episode-mismatched row must be archived out of the live table"

    archive_row = c.execute(
        "SELECT anomaly_reason, transformation_applied FROM migration_anomaly_archive WHERE original_primary_key=?",
        (ids["mismatched_close_id"],),
    ).fetchone()
    assert archive_row["anomaly_reason"] == "episode_relationship_mismatch"
    assert archive_row["transformation_applied"] == "ARCHIVED_IDENTITY_UNRESOLVABLE"

    archive_hold = c.execute(
        "SELECT h.reason, h.trigger_key, t.target_table FROM trigger_integrity_holds h "
        "JOIN integrity_hold_targets t ON t.hold_id = h.hold_id "
        "WHERE t.target_table='migration_anomaly_archive'"
    ).fetchone()
    assert archive_hold["reason"] == "episode_relationship_mismatch"
    assert archive_hold["trigger_key"] is None
    assert archive_hold["target_table"] == "migration_anomaly_archive"

    violations = c.execute("PRAGMA foreign_key_check").fetchall()
    assert not violations

    rerun_result = m.build_phase_7b_schema(c)
    assert rerun_result == "NOOP_ALREADY_APPLIED"
    still_reserved = c.execute(
        "SELECT state FROM entry_reservations WHERE entry_reservation_id=?", (ids["reserved_entry_id"],)
    ).fetchone()
    assert still_reserved["state"] == "RESERVED"

    c.close()


@pytest.mark.parametrize("fail_at", [
    "after_new_tables", "after_additive_columns", "after_final_table_create",
    "after_entry_migration", "after_close_migration", "after_data_migration",
    "after_table_swap", "after_triggers", "after_ledger_write",
])
def test_migration_failure_injection_rolls_back_completely(tmp_path, fail_at):
    c = _fresh_connection(tmp_path, f"rollback-{fail_at}.sqlite3")
    init_schema(c)
    ids = _seed_legacy_phase7a_data(c)

    original_entry_count = c.execute("SELECT COUNT(*) c FROM entry_reservations").fetchone()["c"]
    original_close_count = c.execute("SELECT COUNT(*) c FROM close_reservations").fetchone()["c"]
    original_entry_cols = {r["name"] for r in c.execute("PRAGMA table_info(entry_reservations)").fetchall()}
    original_close_cols = {r["name"] for r in c.execute("PRAGMA table_info(close_reservations)").fetchall()}
    # One seeded legacy row (orphan_entry_id) is deliberately a dangling FK by design
    # (that's the anomaly the migration must quarantine) -- the baseline is not FK-clean.
    baseline_violations = {tuple(r) for r in c.execute("PRAGMA foreign_key_check").fetchall()}

    with pytest.raises((m.InjectedMigrationFailure, sqlite3.Error, AssertionError)):
        m.build_phase_7b_schema(c, fail_at=fail_at)

    tables_after = {r["name"] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    assert not (m.EXPECTED_NEW_TABLES & tables_after), f"Phase 7B tables leaked past rollback for fail_at={fail_at}"

    entry_cols_after = {r["name"] for r in c.execute("PRAGMA table_info(entry_reservations)").fetchall()}
    close_cols_after = {r["name"] for r in c.execute("PRAGMA table_info(close_reservations)").fetchall()}
    assert entry_cols_after == original_entry_cols, f"entry_reservations shape changed after rollback for fail_at={fail_at}"
    assert close_cols_after == original_close_cols, f"close_reservations shape changed after rollback for fail_at={fail_at}"

    assert c.execute("SELECT COUNT(*) c FROM entry_reservations").fetchone()["c"] == original_entry_count
    assert c.execute("SELECT COUNT(*) c FROM close_reservations").fetchone()["c"] == original_close_count

    preserved_claimed_entry = c.execute(
        "SELECT claimed_client_order_id FROM entry_reservations WHERE entry_reservation_id=?",
        (ids["claimed_entry_id"],),
    ).fetchone()
    assert preserved_claimed_entry["claimed_client_order_id"] == ids["claimed_entry_order_id"]

    violations_after = {tuple(r) for r in c.execute("PRAGMA foreign_key_check").fetchall()}
    assert violations_after == baseline_violations, (
        f"rollback changed the FK-violation set for fail_at={fail_at}: "
        f"baseline={baseline_violations} after={violations_after}"
    )

    fk_setting = c.execute("PRAGMA foreign_keys").fetchone()[0]
    assert fk_setting == 1, "foreign_keys pragma must be restored to ON after a failed migration"

    c.close()


# =============================================================================
# Section 3: T0-T3 risk-evaluation database lifecycle
# =============================================================================


def test_signal_envelope_and_policy_snapshot_persistence(conn):
    seed_trigger(conn, "trg-t0-1")
    seed_envelope(conn, "trg-t0-1", "spy_strat", "SPY", action="ENTER_LONG")
    row = conn.execute(
        "SELECT strategy_id, symbol, action, policy_hash FROM trigger_signal_envelopes WHERE trigger_key=?",
        ("trg-t0-1",),
    ).fetchone()
    assert row["strategy_id"] == "spy_strat" and row["symbol"] == "SPY" and row["action"] == "ENTER_LONG"
    policy = conn.execute("SELECT policy_hash FROM risk_policy_snapshots WHERE policy_hash=?", (row["policy_hash"],)).fetchone()
    assert policy is not None


def _seed_attempt(conn, trigger_key, attempt_number=1, state="CLAIMED", **overrides):
    fields = dict(
        attempt_id=new_id("att"), trigger_key=trigger_key, attempt_number=attempt_number, ownership_token=new_id("tok"),
        state=state, acquisition_result=None, claimed_at=now_epoch_us(), lease_expires_at=now_epoch_us() + 30_000_000,
        finalized_at=None, outcome=None, failure_reason=None, counts_toward_evidence_limit=0,
        observed_terminal_evaluation_id=None, provenance_verified=None, finalization_detail_json=None,
    )
    fields.update(overrides)
    cols = list(fields.keys())
    conn.execute(
        f"INSERT INTO risk_evaluation_attempts ({','.join(cols)}) VALUES ({','.join('?' for _ in cols)})",
        [fields[c] for c in cols],
    )
    return fields["attempt_id"]


def test_first_evaluation_attempt_claim_succeeds(conn):
    seed_trigger(conn, "trg-t1-1")
    attempt_id = _seed_attempt(conn, "trg-t1-1", attempt_number=1, state="CLAIMED")
    row = conn.execute("SELECT state FROM risk_evaluation_attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
    assert row["state"] == "CLAIMED"


def test_second_active_attempt_for_same_trigger_rejected(conn):
    seed_trigger(conn, "trg-t1-2")
    _seed_attempt(conn, "trg-t1-2", attempt_number=1, state="CLAIMED")
    with pytest.raises(sqlite3.IntegrityError):
        _seed_attempt(conn, "trg-t1-2", attempt_number=2, state="CLAIMED")


def test_second_attempt_permitted_once_first_is_terminal(conn):
    seed_trigger(conn, "trg-t1-3")
    first_id = _seed_attempt(conn, "trg-t1-3", attempt_number=1, state="CLAIMED")
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='ABANDONED', finalized_at=? WHERE attempt_id=?",
        (now_epoch_us(), first_id),
    )
    second_id = _seed_attempt(conn, "trg-t1-3", attempt_number=2, state="CLAIMED")
    row = conn.execute("SELECT state FROM risk_evaluation_attempts WHERE attempt_id=?", (second_id,)).fetchone()
    assert row["state"] == "CLAIMED"


def test_lease_expires_at_recorded_and_in_valid_range(conn):
    seed_trigger(conn, "trg-t1-4")
    attempt_id = _seed_attempt(conn, "trg-t1-4")
    row = conn.execute("SELECT lease_expires_at, claimed_at FROM risk_evaluation_attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
    assert row["lease_expires_at"] > row["claimed_at"]


def _seed_evidence(conn, attempt_id, acquisition_result="SUCCESS"):
    now = now_epoch_us()
    conn.execute(
        "INSERT INTO risk_policy_snapshots (policy_hash, schema_version, canonical_policy_json, evaluator_version, first_recorded_at) "
        "VALUES ('t3-policy', 1, '{}', 1, ?) ON CONFLICT(policy_hash) DO NOTHING",
        (iso_now(),),
    )
    conn.execute(
        "INSERT INTO risk_evaluation_evidence (attempt_id, evidence_schema_version, acquisition_result, "
        "retrieval_started_at, retrieval_completed_at, external_evidence_hash, policy_hash, evidence_completed_at) "
        "VALUES (?, 1, ?, ?, ?, 'evhash', 't3-policy', ?)",
        (attempt_id, acquisition_result, now, now + 1_000_000, now + 2_000_000),
    )


def test_evidence_insertion_and_transition_to_external_evidence_complete(conn):
    seed_trigger(conn, "trg-t2-1")
    attempt_id = _seed_attempt(conn, "trg-t2-1", state="CLAIMED")
    _seed_evidence(conn, attempt_id, acquisition_result="SUCCESS")
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='EXTERNAL_EVIDENCE_COMPLETE', acquisition_result='SUCCESS', "
        "counts_toward_evidence_limit=1 WHERE attempt_id=?",
        (attempt_id,),
    )
    row = conn.execute("SELECT state, acquisition_result FROM risk_evaluation_attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
    assert row["state"] == "EXTERNAL_EVIDENCE_COMPLETE" and row["acquisition_result"] == "SUCCESS"


def test_successful_committed_completion(conn):
    seed_trigger(conn, "trg-t3-1")
    attempt_id = _seed_attempt(conn, "trg-t3-1", state="CLAIMED")
    _seed_evidence(conn, attempt_id, acquisition_result="SUCCESS")
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='EXTERNAL_EVIDENCE_COMPLETE', acquisition_result='SUCCESS', "
        "counts_toward_evidence_limit=1 WHERE attempt_id=?",
        (attempt_id,),
    )
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='COMMITTED', finalized_at=?, outcome='ADMITTED' WHERE attempt_id=?",
        (now_epoch_us(), attempt_id),
    )
    row = conn.execute("SELECT state, outcome, finalized_at FROM risk_evaluation_attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
    assert row["state"] == "COMMITTED" and row["outcome"] == "ADMITTED" and row["finalized_at"] is not None


def test_retryable_failure_recorded(conn):
    seed_trigger(conn, "trg-t3-2")
    attempt_id = _seed_attempt(conn, "trg-t3-2", state="CLAIMED")
    _seed_evidence(conn, attempt_id, acquisition_result="BROKER_TIMEOUT")
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='EXTERNAL_EVIDENCE_COMPLETE', acquisition_result='BROKER_TIMEOUT', "
        "counts_toward_evidence_limit=1 WHERE attempt_id=?",
        (attempt_id,),
    )
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='FAILED', finalized_at=?, outcome='DEFERRED_RETRYABLE', "
        "failure_reason='broker_timeout' WHERE attempt_id=?",
        (now_epoch_us(), attempt_id),
    )
    row = conn.execute("SELECT state, outcome, failure_reason FROM risk_evaluation_attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
    assert row["state"] == "FAILED" and row["outcome"] == "DEFERRED_RETRYABLE"


def test_abandoned_attempt_recorded(conn):
    seed_trigger(conn, "trg-t3-3")
    attempt_id = _seed_attempt(conn, "trg-t3-3", state="CLAIMED")
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='ABANDONED', finalized_at=? WHERE attempt_id=?",
        (now_epoch_us(), attempt_id),
    )
    row = conn.execute("SELECT state, acquisition_result, counts_toward_evidence_limit FROM risk_evaluation_attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
    assert row["state"] == "ABANDONED" and row["acquisition_result"] is None and row["counts_toward_evidence_limit"] == 0


def test_illegal_committed_shape_without_finalized_at_rejected(conn):
    seed_trigger(conn, "trg-t3-4")
    with pytest.raises(sqlite3.IntegrityError):
        _seed_attempt(conn, "trg-t3-4", state="COMMITTED", acquisition_result="SUCCESS",
                      counts_toward_evidence_limit=1, finalized_at=None)


def test_illegal_failed_without_acquisition_result_rejected(conn):
    seed_trigger(conn, "trg-t3-5")
    with pytest.raises(sqlite3.IntegrityError):
        _seed_attempt(conn, "trg-t3-5", state="FAILED", acquisition_result=None,
                      counts_toward_evidence_limit=1, finalized_at=now_epoch_us())


def test_illegal_claimed_with_outcome_set_rejected(conn):
    seed_trigger(conn, "trg-t3-6")
    with pytest.raises(sqlite3.IntegrityError):
        _seed_attempt(conn, "trg-t3-6", state="CLAIMED", outcome="ADMITTED")


def test_terminal_committed_to_claimed_mutation_rejected(conn):
    """v5.28 required regression 1: closes the v5.27 gap. trg_attempt_terminal_row_immutable
    must reject any mutation of a COMMITTED row, including an attempted revert to CLAIMED."""
    seed_trigger(conn, "trg-t3-terminal-1")
    attempt_id = _seed_attempt(conn, "trg-t3-terminal-1", state="CLAIMED")
    _seed_evidence(conn, attempt_id, acquisition_result="SUCCESS")
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='EXTERNAL_EVIDENCE_COMPLETE', acquisition_result='SUCCESS', "
        "counts_toward_evidence_limit=1 WHERE attempt_id=?",
        (attempt_id,),
    )
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='COMMITTED', finalized_at=?, outcome='ADMITTED' WHERE attempt_id=?",
        (now_epoch_us(), attempt_id),
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE risk_evaluation_attempts SET state='CLAIMED', acquisition_result=NULL, counts_toward_evidence_limit=0, "
            "finalized_at=NULL, outcome=NULL WHERE attempt_id=?",
            (attempt_id,),
        )
    row = conn.execute("SELECT state FROM risk_evaluation_attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
    assert row["state"] == "COMMITTED"


def test_evidence_complete_transition_without_matching_evidence_rejected(conn):
    """v5.28 required regression 2: closes the v5.27 gap. trg_completion_requires_evidence
    must reject the CLAIMED to EXTERNAL_EVIDENCE_COMPLETE transition when no matching
    risk_evaluation_evidence row exists."""
    seed_trigger(conn, "trg-t3-evidence-gap")
    attempt_id = _seed_attempt(conn, "trg-t3-evidence-gap", state="CLAIMED")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE risk_evaluation_attempts SET state='EXTERNAL_EVIDENCE_COMPLETE', acquisition_result='SUCCESS', "
            "counts_toward_evidence_limit=1 WHERE attempt_id=?",
            (attempt_id,),
        )
    row = conn.execute("SELECT state FROM risk_evaluation_attempts WHERE attempt_id=?", (attempt_id,)).fetchone()
    assert row["state"] == "CLAIMED"
    evidence_row = conn.execute("SELECT 1 FROM risk_evaluation_evidence WHERE attempt_id=?", (attempt_id,)).fetchone()
    assert evidence_row is None


def test_normal_evidence_backed_committed_flow_succeeds(conn):
    """v5.28 required regression 3."""
    seed_trigger(conn, "trg-t3-normal-flow")
    attempt_id = _seed_attempt(conn, "trg-t3-normal-flow", state="CLAIMED")
    _seed_evidence(conn, attempt_id, acquisition_result="SUCCESS")
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='EXTERNAL_EVIDENCE_COMPLETE', acquisition_result='SUCCESS', "
        "counts_toward_evidence_limit=1 WHERE attempt_id=?",
        (attempt_id,),
    )
    conn.execute(
        "UPDATE risk_evaluation_attempts SET state='COMMITTED', finalized_at=?, outcome='ADMITTED' WHERE attempt_id=?",
        (now_epoch_us(), attempt_id),
    )
    row = conn.execute(
        "SELECT state, outcome, acquisition_result, finalized_at FROM risk_evaluation_attempts WHERE attempt_id=?",
        (attempt_id,),
    ).fetchone()
    assert row["state"] == "COMMITTED"
    assert row["outcome"] == "ADMITTED"
    assert row["acquisition_result"] == "SUCCESS"
    assert row["finalized_at"] is not None
    evidence_row = conn.execute("SELECT 1 FROM risk_evaluation_evidence WHERE attempt_id=?", (attempt_id,)).fetchone()
    assert evidence_row is not None


# =============================================================================
# Section 4: reservation and hold lifecycles
# =============================================================================


def test_ordinary_entry_identity_assignment_and_claim(conn):
    trigger_key = "trg-s4-entry-1"
    seed_trigger(conn, trigger_key)
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s4a", "SPY", state="SUBMITTED")
    row = conn.execute(
        "SELECT state, claimed_client_order_id, client_order_id_scheme FROM entry_reservations WHERE entry_reservation_id=?",
        (entry_id,),
    ).fetchone()
    assert row["state"] == "SUBMITTED"
    assert row["client_order_id_scheme"] == "strategy_signal_v1"
    assert row["claimed_client_order_id"] is not None


def test_ordinary_strategy_exit_identity_assignment_and_claim(conn):
    trigger_key = "trg-s4-exit-1"
    seed_trigger(conn, trigger_key)
    seed_envelope(conn, trigger_key, "s4b", "QQQ", action="EXIT_LONG")
    episode_id = seed_episode(conn, "s4b", "QQQ")
    close_id = seed_close_reservation_row(conn, trigger_key, episode_id, "s4b", "QQQ", reservation_kind="strategy_exit")
    client_order_id = f"tb-exit-{close_id}"
    conn.execute(
        "UPDATE close_reservations SET expected_client_order_id=?, client_order_id_scheme='strategy_signal_v1', "
        "client_order_id_scheme_version=1, identity_source_type='trigger_signal_envelope', identity_source_id=? "
        "WHERE close_reservation_id=?",
        (client_order_id, trigger_key, close_id),
    )
    seed_order(conn, client_order_id, "s4b", "QQQ", side="sell", order_type="market")
    conn.execute(
        "UPDATE close_reservations SET state='CLAIMED', claimed_client_order_id=?, claimed_at=? WHERE close_reservation_id=?",
        (client_order_id, now_epoch_us(), close_id),
    )
    row = conn.execute("SELECT state, claimed_client_order_id FROM close_reservations WHERE close_reservation_id=?", (close_id,)).fetchone()
    assert row["state"] == "CLAIMED" and row["claimed_client_order_id"] == client_order_id


def test_pending_entry_partial_close_identity_bound_to_exact_parent_and_envelope(conn):
    trigger_key = "trg-s4-parent-1"
    seed_trigger(conn, trigger_key)
    parent_entry_id, _ = seed_entry_reservation(conn, trigger_key, "s4c", "GLD", state="SUBMITTED")
    episode_id = seed_episode(conn, "s4c", "GLD")
    close_id = seed_close_reservation_row(
        conn, trigger_key, episode_id, "s4c", "GLD",
        reservation_kind="pending_entry_partial_close", parent_entry_reservation_id=parent_entry_id,
    )
    client_order_id = f"tb-partial-{close_id}"
    conn.execute(
        "UPDATE close_reservations SET expected_client_order_id=?, client_order_id_scheme='strategy_signal_v1', "
        "client_order_id_scheme_version=1, identity_source_type='trigger_signal_envelope', identity_source_id=? "
        "WHERE close_reservation_id=?",
        (client_order_id, trigger_key, close_id),
    )
    row = conn.execute("SELECT expected_client_order_id FROM close_reservations WHERE close_reservation_id=?", (close_id,)).fetchone()
    assert row["expected_client_order_id"] == client_order_id

    other_trigger = "trg-s4-parent-2"
    seed_trigger(conn, other_trigger)
    seed_envelope(conn, other_trigger, "s4c", "GLD", action="ENTER_LONG")
    close_id_2 = seed_close_reservation_row(
        conn, trigger_key, episode_id, "s4c", "GLD",
        reservation_kind="pending_entry_partial_close", parent_entry_reservation_id=parent_entry_id,
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE close_reservations SET expected_client_order_id='wrong', client_order_id_scheme='strategy_signal_v1', "
            "client_order_id_scheme_version=1, identity_source_type='trigger_signal_envelope', identity_source_id=? "
            "WHERE close_reservation_id=?",
            (other_trigger, close_id_2),
        )


@pytest.mark.parametrize("unsupported_kind", ["protective_stop", "daily_loss_liquidation", "drawdown_liquidation"])
def test_ordinary_insertion_of_unsupported_close_kind_rejected(conn, unsupported_kind):
    """v5.28 required regression 4: the ordinary (no active hold, no
    safety_authorization_id) close_reservations insertion path must accept only
    strategy_exit/pending_entry_partial_close; the three safety-authorized-only
    kinds must be rejected when inserted ordinarily."""
    trigger_key = f"trg-s4-blocked-{unsupported_kind}"
    seed_trigger(conn, trigger_key)
    episode_id = seed_episode(conn, "s4d", "USO")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, position_episode_id, reservation_kind, "
            "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, granted_quantity, remaining_quantity, "
            "state, created_at, expires_at) VALUES (?, ?, ?, ?, 's4d', 'USO', 6, 2, "
            "100000000, 100000000, 100000000, 'RESERVED', ?, ?)",
            (new_id("cr"), trigger_key, episode_id, unsupported_kind, iso_now(), iso_now()),
        )


def test_each_valid_safety_authorized_mapped_kind_follows_its_insertion_contract(conn):
    """v5.28 required regression 7: protective_stop (purpose=protective_stop_restoration)
    and daily_loss_liquidation/drawdown_liquidation (purpose=emergency_exit) each insert
    successfully through the safety-authorized path when fully matching."""
    for reservation_kind, purpose in (
        ("protective_stop", "protective_stop_restoration"),
        ("daily_loss_liquidation", "emergency_exit"),
        ("drawdown_liquidation", "emergency_exit"),
    ):
        trigger_key = f"trg-s4-mapped-{reservation_kind}"
        seed_trigger(conn, trigger_key)
        episode_id = seed_episode(conn, f"s4-{reservation_kind}", "USO")
        hold_id = seed_provenance_conflict_hold(conn, trigger_key)
        auth_id, _ = seed_safety_authorization(
            conn, hold_id, trigger_key, episode_id, f"s4-{reservation_kind}", "USO", purpose=purpose,
        )
        close_id = seed_close_reservation_row(
            conn, trigger_key, episode_id, f"s4-{reservation_kind}", "USO",
            reservation_kind=reservation_kind, safety_authorization_id=auth_id,
        )
        row = conn.execute(
            "SELECT reservation_kind, safety_authorization_id FROM close_reservations WHERE close_reservation_id=?",
            (close_id,),
        ).fetchone()
        assert row["reservation_kind"] == reservation_kind
        assert row["safety_authorization_id"] == auth_id


def test_active_hold_blocks_entry_insertion_and_dispatch(conn):
    trigger_key = "trg-s4-hold-1"
    seed_trigger(conn, trigger_key)
    seed_provenance_conflict_hold(conn, trigger_key)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, symbol, quantity_scale, "
            "price_scale, money_scale, original_quantity, remaining_quantity, max_limit_price, original_notional, "
            "original_risk_amount, state, created_at, expires_at) VALUES (?, ?, 's4e', 'SPY', 6, 2, 2, 100000000, "
            "100000000, 20000, 2000000, 100000, 'RESERVED', ?, ?)",
            (new_id("er"), trigger_key, iso_now(), iso_now()),
        )

    other_trigger = "trg-s4-hold-2"
    seed_trigger(conn, other_trigger)
    entry_id, _ = seed_entry_reservation(conn, other_trigger, "s4e", "SPY", state="RESERVED")
    seed_provenance_conflict_hold(conn, other_trigger)
    seed_envelope(conn, other_trigger, "s4e", "SPY", action="ENTER_LONG")
    conn.execute(
        "UPDATE entry_reservations SET expected_client_order_id='blocked-id', client_order_id_scheme='strategy_signal_v1', "
        "client_order_id_scheme_version=1, identity_source_type='trigger_signal_envelope', identity_source_id=? "
        "WHERE entry_reservation_id=?",
        (other_trigger, entry_id),
    )
    seed_order(conn, "blocked-id", "s4e", "SPY")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE entry_reservations SET state='CLAIMED', claimed_client_order_id='blocked-id', claimed_at=? "
            "WHERE entry_reservation_id=?",
            (now_epoch_us(), entry_id),
        )


def test_safety_authorization_full_lifecycle_creation_linking_identity_claim_consumption(conn):
    trigger_key = "trg-s4-safety-full"
    seed_trigger(conn, trigger_key)
    strategy_id, symbol = "s4f", "SPY"
    episode_id = seed_episode(conn, strategy_id, symbol)
    hold_id = seed_provenance_conflict_hold(conn, trigger_key)
    auth_id, expected_id = seed_safety_authorization(conn, hold_id, trigger_key, episode_id, strategy_id, symbol)
    close_id = seed_close_reservation_row(conn, trigger_key, episode_id, strategy_id, symbol, safety_authorization_id=auth_id)
    linked = conn.execute("SELECT linked_close_reservation_id FROM hold_safety_authorizations WHERE safety_authorization_id=?", (auth_id,)).fetchone()
    assert linked["linked_close_reservation_id"] == close_id
    claim_close_reservation_with_safety(conn, close_id, auth_id, expected_id, strategy_id, symbol)
    final = conn.execute("SELECT state FROM hold_safety_authorizations WHERE safety_authorization_id=?", (auth_id,)).fetchone()
    assert final["state"] == "CONSUMED"


def test_authorization_expiration_releases_linked_reservation_exactly_once(conn):
    trigger_key = "trg-s4-expire-1"
    seed_trigger(conn, trigger_key)
    episode_id = seed_episode(conn, "s4g", "GLD")
    hold_id = seed_provenance_conflict_hold(conn, trigger_key)
    auth_id, _ = seed_safety_authorization(conn, hold_id, trigger_key, episode_id, "s4g", "GLD")
    close_id = seed_close_reservation_row(conn, trigger_key, episode_id, "s4g", "GLD", safety_authorization_id=auth_id)
    conn.execute(
        "UPDATE hold_safety_authorizations SET state='EXPIRED', expired_at=?, expiration_reason='authorization_lease_expired' "
        "WHERE safety_authorization_id=?",
        (now_epoch_us(), auth_id),
    )
    row = conn.execute("SELECT state, release_reason FROM close_reservations WHERE close_reservation_id=?", (close_id,)).fetchone()
    assert row["state"] == "RELEASED"
    assert row["release_reason"] == "authorization_expired_before_dispatch"
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("UPDATE close_reservations SET state='RESERVED' WHERE close_reservation_id=?", (close_id,))


def test_hold_resolution_expires_remaining_authorizations(conn):
    trigger_key = "trg-s4-resolve-1"
    seed_trigger(conn, trigger_key)
    episode_id = seed_episode(conn, "s4h", "USO")
    hold_id = seed_provenance_conflict_hold(conn, trigger_key)
    auth_id, _ = seed_safety_authorization(conn, hold_id, trigger_key, episode_id, "s4h", "USO")
    conn.execute(
        "UPDATE trigger_integrity_holds SET state='RESOLVED', resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE hold_id=?",
        (now_epoch_us(), hold_id),
    )
    auth_row = conn.execute("SELECT state, expiration_reason FROM hold_safety_authorizations WHERE safety_authorization_id=?", (auth_id,)).fetchone()
    assert auth_row["state"] == "EXPIRED" and auth_row["expiration_reason"] == "parent_hold_resolved"


def _seed_quarantine_target(conn, target_table, target_row_id, reason="legacy_claim_timestamp_unresolvable", trigger_key=None):
    hold_id = new_id("hold")
    conn.execute(
        "INSERT INTO trigger_integrity_holds (hold_id, hold_type, trigger_key, reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', ?, ?, '{}', ?, 'ACTIVE')",
        (hold_id, trigger_key, reason, now_epoch_us()),
    )
    target_id = new_id("tgt")
    conn.execute(
        "INSERT INTO integrity_hold_targets (target_id, hold_id, target_table, target_row_id, reason, detail_json, created_at, state) "
        "VALUES (?, ?, ?, ?, ?, '{}', ?, 'ACTIVE')",
        (target_id, hold_id, target_table, target_row_id, reason, now_epoch_us()),
    )
    return hold_id, target_id


def test_repaired_reservation_target_resolution(conn):
    trigger_key = "trg-s4-repair-1"
    seed_trigger(conn, trigger_key)
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s4i", "SPY", state="RESERVED")
    hold_id, target_id = _seed_quarantine_target(conn, "entry_reservations", entry_id, trigger_key=trigger_key)
    ver_id = new_id("ver")
    conn.execute(
        "INSERT INTO integrity_target_repair_verifications (verification_id, target_id, target_table, target_row_id, "
        "observed_validation_revision, validator_version, canonical_validation_evidence_json, "
        "canonical_validation_evidence_hash, result, verified_at, verifier_identity) "
        "VALUES (?, ?, 'entry_reservations', ?, 0, 'v1', '{}', 'h', 'VALID', ?, 'operator-1')",
        (ver_id, target_id, entry_id, now_epoch_us()),
    )
    conn.execute(
        "UPDATE integrity_hold_targets SET state='RESOLVED', resolution_outcome='REPAIRED', repair_verification_id=?, "
        "resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE target_id=?",
        (ver_id, now_epoch_us(), target_id),
    )
    row = conn.execute("SELECT state, resolution_outcome FROM integrity_hold_targets WHERE target_id=?", (target_id,)).fetchone()
    assert row["state"] == "RESOLVED" and row["resolution_outcome"] == "REPAIRED"
    conn.execute(
        "UPDATE trigger_integrity_holds SET state='RESOLVED', resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE hold_id=?",
        (now_epoch_us(), hold_id),
    )


def test_permanently_quarantined_entry_target_resolution(conn):
    trigger_key = "trg-s4-pq-entry"
    seed_trigger(conn, trigger_key)
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s4j", "SPY", state="RESERVED")
    hold_id, target_id = _seed_quarantine_target(conn, "entry_reservations", entry_id, trigger_key=trigger_key)
    conn.execute(
        "UPDATE integrity_hold_targets SET state='RESOLVED', resolution_outcome='PERMANENTLY_QUARANTINED', "
        "resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE target_id=?",
        (now_epoch_us(), target_id),
    )
    row = conn.execute("SELECT permanently_quarantined_at, permanent_quarantine_target_id FROM entry_reservations WHERE entry_reservation_id=?", (entry_id,)).fetchone()
    assert row["permanently_quarantined_at"] is not None
    assert row["permanent_quarantine_target_id"] == target_id


def test_permanently_quarantined_close_target_resolution(conn):
    trigger_key = "trg-s4-pq-close"
    seed_trigger(conn, trigger_key)
    episode_id = seed_episode(conn, "s4k", "QQQ")
    close_id = seed_close_reservation_row(conn, trigger_key, episode_id, "s4k", "QQQ", reservation_kind="strategy_exit")
    hold_id, target_id = _seed_quarantine_target(conn, "close_reservations", close_id, trigger_key=trigger_key)
    conn.execute(
        "UPDATE integrity_hold_targets SET state='RESOLVED', resolution_outcome='PERMANENTLY_QUARANTINED', "
        "resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE target_id=?",
        (now_epoch_us(), target_id),
    )
    row = conn.execute("SELECT permanently_quarantined_at, permanent_quarantine_target_id FROM close_reservations WHERE close_reservation_id=?", (close_id,)).fetchone()
    assert row["permanently_quarantined_at"] is not None
    assert row["permanent_quarantine_target_id"] == target_id


def test_permanently_quarantined_archive_target_resolution(conn):
    archive_id = new_id("arch")
    conn.execute(
        "INSERT INTO migration_anomaly_archive (archive_id, original_table, original_primary_key, original_row_json, "
        "migration_version, validator_version, anomaly_reason, transformation_applied, canonical_evidence_hash, captured_at) "
        "VALUES (?, 'close_reservations', 'legacy-cr-x', '{}', 'phase_7b_v1', 'v1', 'episode_relationship_mismatch', "
        "'ARCHIVED_IDENTITY_UNRESOLVABLE', 'hash', ?)",
        (archive_id, now_epoch_us()),
    )
    hold_id, target_id = _seed_quarantine_target(conn, "migration_anomaly_archive", archive_id, reason="episode_relationship_mismatch")
    conn.execute(
        "UPDATE integrity_hold_targets SET state='RESOLVED', resolution_outcome='PERMANENTLY_QUARANTINED', "
        "resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE target_id=?",
        (now_epoch_us(), target_id),
    )
    row = conn.execute("SELECT state, resolution_outcome FROM integrity_hold_targets WHERE target_id=?", (target_id,)).fetchone()
    assert row["state"] == "RESOLVED" and row["resolution_outcome"] == "PERMANENTLY_QUARANTINED"


def test_parent_hold_cannot_resolve_with_active_targets(conn):
    trigger_key = "trg-s4-parent-block"
    seed_trigger(conn, trigger_key)
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s4l", "SPY", state="RESERVED")
    hold_id, target_id = _seed_quarantine_target(conn, "entry_reservations", entry_id, trigger_key=trigger_key)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE trigger_integrity_holds SET state='RESOLVED', resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE hold_id=?",
            (now_epoch_us(), hold_id),
        )


def test_parent_hold_resolves_after_every_target_resolves(conn):
    trigger_key = "trg-s4-parent-ok"
    seed_trigger(conn, trigger_key)
    entry_id_1, _ = seed_entry_reservation(conn, trigger_key, "s4m", "SPY", state="RESERVED")
    entry_id_2, _ = seed_entry_reservation(conn, trigger_key, "s4m", "SPY", state="RESERVED")
    hold_id, target_1 = _seed_quarantine_target(conn, "entry_reservations", entry_id_1, trigger_key=trigger_key)
    target_2 = new_id("tgt")
    conn.execute(
        "INSERT INTO integrity_hold_targets (target_id, hold_id, target_table, target_row_id, reason, detail_json, created_at, state) "
        "VALUES (?, ?, 'entry_reservations', ?, 'legacy_claim_timestamp_unresolvable', '{}', ?, 'ACTIVE')",
        (target_2, hold_id, entry_id_2, now_epoch_us()),
    )
    for tid in (target_1, target_2):
        conn.execute(
            "UPDATE integrity_hold_targets SET state='RESOLVED', resolution_outcome='PERMANENTLY_QUARANTINED', "
            "resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE target_id=?",
            (now_epoch_us(), tid),
        )
    conn.execute(
        "UPDATE trigger_integrity_holds SET state='RESOLVED', resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE hold_id=?",
        (now_epoch_us(), hold_id),
    )
    row = conn.execute("SELECT state FROM trigger_integrity_holds WHERE hold_id=?", (hold_id,)).fetchone()
    assert row["state"] == "RESOLVED"


# =============================================================================
# Section 5: revision and repair verification
# =============================================================================


def test_reservation_insertion_starts_at_revision_zero(conn):
    trigger_key = "trg-s5-rev-1"
    seed_trigger(conn, trigger_key)
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s5a", "SPY", state="RESERVED")
    row = conn.execute("SELECT validation_revision FROM entry_reservations WHERE entry_reservation_id=?", (entry_id,)).fetchone()
    assert row["validation_revision"] == 0


def test_every_ordinary_update_bumps_revision_exactly_once(conn):
    trigger_key = "trg-s5-rev-2"
    seed_trigger(conn, trigger_key)
    seed_envelope(conn, trigger_key, "s5b", "SPY", action="ENTER_LONG")
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s5b", "SPY", state="RESERVED")
    conn.execute(
        "UPDATE entry_reservations SET expected_client_order_id='rev-test', client_order_id_scheme='strategy_signal_v1', "
        "client_order_id_scheme_version=1, identity_source_type='trigger_signal_envelope', identity_source_id=? "
        "WHERE entry_reservation_id=?",
        (trigger_key, entry_id),
    )
    row = conn.execute("SELECT validation_revision FROM entry_reservations WHERE entry_reservation_id=?", (entry_id,)).fetchone()
    assert row["validation_revision"] == 1


def test_revision_cannot_decrease_or_jump(conn):
    trigger_key = "trg-s5-rev-3"
    seed_trigger(conn, trigger_key)
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s5c", "SPY", state="RESERVED")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("UPDATE entry_reservations SET validation_revision=5 WHERE entry_reservation_id=?", (entry_id,))
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("UPDATE entry_reservations SET validation_revision=-1 WHERE entry_reservation_id=?", (entry_id,))


def test_direct_revision_manipulation_fails(conn):
    trigger_key = "trg-s5-rev-4"
    seed_trigger(conn, trigger_key)
    seed_envelope(conn, trigger_key, "s5d", "SPY", action="ENTER_LONG")
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s5d", "SPY", state="RESERVED")
    conn.execute(
        "UPDATE entry_reservations SET expected_client_order_id='rev-test-2', client_order_id_scheme='strategy_signal_v1', "
        "client_order_id_scheme_version=1, identity_source_type='trigger_signal_envelope', identity_source_id=? "
        "WHERE entry_reservation_id=?",
        (trigger_key, entry_id),
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE entry_reservations SET validation_revision=1, expected_client_order_id='other' WHERE entry_reservation_id=?",
            (entry_id,),
        )


def test_repair_verification_requires_current_revision(conn):
    trigger_key = "trg-s5-rev-5"
    seed_trigger(conn, trigger_key)
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s5e", "SPY", state="RESERVED")
    hold_id, target_id = _seed_quarantine_target(conn, "entry_reservations", entry_id, trigger_key=trigger_key)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO integrity_target_repair_verifications (verification_id, target_id, target_table, target_row_id, "
            "observed_validation_revision, validator_version, canonical_validation_evidence_json, "
            "canonical_validation_evidence_hash, result, verified_at, verifier_identity) "
            "VALUES (?, ?, 'entry_reservations', ?, 99, 'v1', '{}', 'h', 'VALID', ?, 'operator-1')",
            (new_id("ver"), target_id, entry_id, now_epoch_us()),
        )


def test_stale_verification_cannot_resolve_a_target(conn):
    trigger_key = "trg-s5-rev-6"
    seed_trigger(conn, trigger_key)
    seed_envelope(conn, trigger_key, "s5f", "SPY", action="ENTER_LONG")
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s5f", "SPY", state="RESERVED")
    hold_id, target_id = _seed_quarantine_target(conn, "entry_reservations", entry_id, trigger_key=trigger_key)
    ver_id = new_id("ver")
    conn.execute(
        "INSERT INTO integrity_target_repair_verifications (verification_id, target_id, target_table, target_row_id, "
        "observed_validation_revision, validator_version, canonical_validation_evidence_json, "
        "canonical_validation_evidence_hash, result, verified_at, verifier_identity) "
        "VALUES (?, ?, 'entry_reservations', ?, 0, 'v1', '{}', 'h', 'VALID', ?, 'operator-1')",
        (ver_id, target_id, entry_id, now_epoch_us()),
    )
    # revision advances after the verification was captured (stale)
    conn.execute(
        "UPDATE entry_reservations SET expected_client_order_id='stale-test', client_order_id_scheme='strategy_signal_v1', "
        "client_order_id_scheme_version=1, identity_source_type='trigger_signal_envelope', identity_source_id=? "
        "WHERE entry_reservation_id=?",
        (trigger_key, entry_id),
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE integrity_hold_targets SET state='RESOLVED', resolution_outcome='REPAIRED', repair_verification_id=?, "
            "resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE target_id=?",
            (ver_id, now_epoch_us(), target_id),
        )


def test_verification_rows_cannot_update_or_delete(conn):
    trigger_key = "trg-s5-rev-7"
    seed_trigger(conn, trigger_key)
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s5g", "SPY", state="RESERVED")
    hold_id, target_id = _seed_quarantine_target(conn, "entry_reservations", entry_id, trigger_key=trigger_key)
    ver_id = new_id("ver")
    conn.execute(
        "INSERT INTO integrity_target_repair_verifications (verification_id, target_id, target_table, target_row_id, "
        "observed_validation_revision, validator_version, canonical_validation_evidence_json, "
        "canonical_validation_evidence_hash, result, verified_at, verifier_identity) "
        "VALUES (?, ?, 'entry_reservations', ?, 0, 'v1', '{}', 'h', 'VALID', ?, 'operator-1')",
        (ver_id, target_id, entry_id, now_epoch_us()),
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("UPDATE integrity_target_repair_verifications SET verifier_identity='someone-else' WHERE verification_id=?", (ver_id,))
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute("DELETE FROM integrity_target_repair_verifications WHERE verification_id=?", (ver_id,))


def test_one_verification_cannot_resolve_multiple_targets(conn):
    trigger_key = "trg-s5-rev-8"
    seed_trigger(conn, trigger_key)
    entry_id_1, _ = seed_entry_reservation(conn, trigger_key, "s5h", "SPY", state="RESERVED")
    entry_id_2, _ = seed_entry_reservation(conn, trigger_key, "s5h", "SPY", state="RESERVED")
    hold_id, target_1 = _seed_quarantine_target(conn, "entry_reservations", entry_id_1, trigger_key=trigger_key)
    target_2 = new_id("tgt")
    conn.execute(
        "INSERT INTO integrity_hold_targets (target_id, hold_id, target_table, target_row_id, reason, detail_json, created_at, state) "
        "VALUES (?, ?, 'entry_reservations', ?, 'legacy_claim_timestamp_unresolvable', '{}', ?, 'ACTIVE')",
        (target_2, hold_id, entry_id_2, now_epoch_us()),
    )
    ver_id = new_id("ver")
    conn.execute(
        "INSERT INTO integrity_target_repair_verifications (verification_id, target_id, target_table, target_row_id, "
        "observed_validation_revision, validator_version, canonical_validation_evidence_json, "
        "canonical_validation_evidence_hash, result, verified_at, verifier_identity) "
        "VALUES (?, ?, 'entry_reservations', ?, 0, 'v1', '{}', 'h', 'VALID', ?, 'operator-1')",
        (ver_id, target_1, entry_id_1, now_epoch_us()),
    )
    conn.execute(
        "UPDATE integrity_hold_targets SET state='RESOLVED', resolution_outcome='REPAIRED', repair_verification_id=?, "
        "resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE target_id=?",
        (ver_id, now_epoch_us(), target_1),
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE integrity_hold_targets SET state='RESOLVED', resolution_outcome='REPAIRED', repair_verification_id=?, "
            "resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE target_id=?",
            (ver_id, now_epoch_us(), target_2),
        )


def test_permanent_quarantine_cannot_carry_a_repair_verification(conn):
    trigger_key = "trg-s5-rev-9"
    seed_trigger(conn, trigger_key)
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s5i", "SPY", state="RESERVED")
    hold_id, target_id = _seed_quarantine_target(conn, "entry_reservations", entry_id, trigger_key=trigger_key)
    ver_id = new_id("ver")
    conn.execute(
        "INSERT INTO integrity_target_repair_verifications (verification_id, target_id, target_table, target_row_id, "
        "observed_validation_revision, validator_version, canonical_validation_evidence_json, "
        "canonical_validation_evidence_hash, result, verified_at, verifier_identity) "
        "VALUES (?, ?, 'entry_reservations', ?, 0, 'v1', '{}', 'h', 'VALID', ?, 'operator-1')",
        (ver_id, target_id, entry_id, now_epoch_us()),
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE integrity_hold_targets SET state='RESOLVED', resolution_outcome='PERMANENTLY_QUARANTINED', "
            "repair_verification_id=?, resolved_at=?, resolved_by='op', resolution_detail_json='{}' WHERE target_id=?",
            (ver_id, now_epoch_us(), target_id),
        )


# =============================================================================
# v5.26 regression coverage retained verbatim (behavior, not byte-identical code)
# =============================================================================


def test_v526_safety_insert_link_identity_claim_succeeds(conn):
    trigger_key = "trg-v526-1"
    seed_trigger(conn, trigger_key)
    strategy_id, symbol = "spy_mean_reversion", "SPY"
    episode_id = seed_episode(conn, strategy_id, symbol)
    hold_id = seed_provenance_conflict_hold(conn, trigger_key)
    auth_id, expected_id = seed_safety_authorization(conn, hold_id, trigger_key, episode_id, strategy_id, symbol)
    close_id = seed_close_reservation_row(conn, trigger_key, episode_id, strategy_id, symbol, safety_authorization_id=auth_id)
    claim_close_reservation_with_safety(conn, close_id, auth_id, expected_id, strategy_id, symbol)
    auth_row = conn.execute("SELECT state FROM hold_safety_authorizations WHERE safety_authorization_id=?", (auth_id,)).fetchone()
    assert auth_row["state"] == "CONSUMED"


def test_v526_no_synthetic_trading_trigger_created(conn):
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
    orphan_row_count = conn.execute("SELECT COUNT(*) c FROM triggers WHERE trigger_key='trigger_relationship_unresolvable_anchor'").fetchone()["c"]
    assert orphan_row_count == 0


def test_v526_unrelated_future_object_does_not_invalidate_fingerprint(conn):
    fp_before = m.compute_owned_schema_fingerprint(conn)
    conn.execute("CREATE TABLE unrelated_future_table_v527 (id TEXT PRIMARY KEY)")
    conn.execute("ALTER TABLE contingent_protective_authorizations ADD COLUMN unrelated_future_column_v527 TEXT")
    fp_after = m.compute_owned_schema_fingerprint(conn)
    assert fp_before == fp_after


def test_v526_mutating_owned_object_invalidates_fingerprint(conn):
    fp_before = m.compute_owned_schema_fingerprint(conn)
    conn.execute("DROP TRIGGER trg_close_reservation_claim_gate")
    fp_after = m.compute_owned_schema_fingerprint(conn)
    assert fp_before != fp_after


# =============================================================================
# v5.28 legacy-migration identity contract: direct-SQL regressions
# =============================================================================


def test_new_reservation_cannot_insert_legacy_migration_v1(conn):
    """v5.28 required regression 8, insert path: a freshly inserted entry_reservations
    row can never carry the legacy_migration scheme (insert-shape trigger requires all
    identity fields NULL at insert, regardless of scheme)."""
    trigger_key = "trg-s528-no-legacy-insert"
    seed_trigger(conn, trigger_key)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, symbol, quantity_scale, "
            "price_scale, money_scale, original_quantity, remaining_quantity, max_limit_price, original_notional, "
            "original_risk_amount, state, created_at, expires_at, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, identity_source_type, identity_source_id) "
            "VALUES (?, ?, 's528a', 'SPY', 6, 2, 2, 100000000, 100000000, 20000, 2000000, 100000, 'RESERVED', ?, ?, "
            "'fake-id', 'legacy_migration_v1', 1, 'legacy_migration', 'self-ref')",
            (new_id("er"), trigger_key, iso_now(), iso_now()),
        )


def test_new_reservation_cannot_assign_legacy_migration_v1_at_runtime(conn):
    """v5.28 required regression 8, assignment path: the runtime identity-assignment
    trigger's disjuncts cover only trigger_signal_envelope and safety_authorization --
    it contains no legacy_migration disjunct, so a normal RESERVED row can never be
    assigned a legacy_migration identity through the ordinary assignment path."""
    trigger_key = "trg-s528-no-legacy-assign"
    seed_trigger(conn, trigger_key)
    entry_id, _ = seed_entry_reservation(conn, trigger_key, "s528b", "SPY", state="RESERVED")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE entry_reservations SET expected_client_order_id=?, client_order_id_scheme='legacy_migration_v1', "
            "client_order_id_scheme_version=1, identity_source_type='legacy_migration', identity_source_id=? "
            "WHERE entry_reservation_id=?",
            ("fake-legacy-id", entry_id, entry_id),
        )
    row = conn.execute("SELECT expected_client_order_id FROM entry_reservations WHERE entry_reservation_id=?", (entry_id,)).fetchone()
    assert row["expected_client_order_id"] is None


def test_migrated_legacy_identity_cannot_be_modified_afterward(tmp_path):
    """v5.28 required regression 10: once a legacy row is migrated (identity fields
    populated by the migration rebuild, bypassing triggers), no direct post-migration
    SQL can change, clear, or re-point any of its five identity columns."""
    c = _fresh_connection(tmp_path, "legacy-immutable.sqlite3")
    init_schema(c)
    ids = _seed_legacy_phase7a_data(c)
    m.build_phase_7b_schema(c)

    entry_id = ids["claimed_entry_id"]
    with pytest.raises(sqlite3.IntegrityError):
        c.execute(
            "UPDATE entry_reservations SET identity_source_id='different-id' WHERE entry_reservation_id=?",
            (entry_id,),
        )
    with pytest.raises(sqlite3.IntegrityError):
        c.execute(
            "UPDATE entry_reservations SET expected_client_order_id=NULL, client_order_id_scheme=NULL, "
            "client_order_id_scheme_version=NULL, identity_source_type=NULL, identity_source_id=NULL "
            "WHERE entry_reservation_id=?",
            (entry_id,),
        )
    with pytest.raises(sqlite3.IntegrityError):
        c.execute(
            "UPDATE entry_reservations SET client_order_id_scheme='strategy_signal_v1', identity_source_type='trigger_signal_envelope' "
            "WHERE entry_reservation_id=?",
            (entry_id,),
        )
    row = c.execute(
        "SELECT expected_client_order_id, client_order_id_scheme, identity_source_type, identity_source_id "
        "FROM entry_reservations WHERE entry_reservation_id=?",
        (entry_id,),
    ).fetchone()
    assert row["expected_client_order_id"] == ids["claimed_entry_order_id"]
    assert row["client_order_id_scheme"] == "legacy_migration_v1"
    assert row["identity_source_type"] == "legacy_migration"
    assert row["identity_source_id"] == entry_id
    c.close()
