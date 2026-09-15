"""Tests for tradebot.execution.admission.phase7b_schema: the production
Phase 7B schema and migration foundation.

Exercises the *production* migration path (`schema.init_schema()` +
`phase7b_schema.migrate_phase7b_schema()`), not merely the standalone
preflight manifest at `tests/preflight/phase7b/`. Mirrors that preflight
suite's proven fresh-install / upgrade / no-op / drift / injected-failure
scenarios against the production module, so a divergence between the two
would show up as a production test failure even though the preflight suite
stays green. One regression below (`test_migration_checksum_matches_byte_
attested_preflight_manifest`) does import the manifest module directly, to
pin the exact invariant Phase 7C's IMPORTANT 3 remediation restored: this
module's own `phase_7b_v1` DDL constants must produce a checksum identical
to the byte-attested manifest's, never merely close to it.
"""

from __future__ import annotations

import hashlib
import sqlite3
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission import phase7b_schema as p
from tradebot.execution.admission import phase7d_schema as phase7d
from tradebot.execution.admission.schema import init_schema

_PREFLIGHT_PHASE7B_DIR = Path(__file__).parent / "preflight" / "phase7b"

now_epoch_us = p.now_epoch_us
new_id = p.new_id
iso_now = p.iso_now


# ---------------------------------------------------------------------------
# Fixtures and seed helpers
# ---------------------------------------------------------------------------


@pytest.fixture
def conn(tmp_path) -> sqlite3.Connection:
    c = open_connection(tmp_path / "phase7b.sqlite3")
    init_schema(c)
    result = p.migrate_phase7b_schema(c)
    assert result == "APPLIED"
    yield c
    c.close()


def _table_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    return {r["name"] for r in rows}


def _trigger_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()
    return {r["name"] for r in rows}


def seed_trigger(conn, trigger_key: str, trigger_type: str = "strategy_signal") -> None:
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, ?, ?)",
        (new_id("trg-id"), trigger_key, trigger_type, iso_now()),
    )


def seed_signal_envelope(conn, trigger_key: str, strategy_id: str, symbol: str) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO risk_policy_snapshots "
        "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
        "first_recorded_at) "
        "VALUES ('phase7b-v5-oto-policy', 1, '{}', 1, ?)",
        (iso_now(),),
    )
    conn.execute(
        "INSERT INTO trigger_signal_envelopes "
        "(trigger_key, schema_version, strategy_id, symbol, action, decision_time, "
        "timeframe, source_bar_identity, payload_json, payload_hash, policy_hash, "
        "economic_expiry_at, recorded_at) "
        "VALUES (?, 1, ?, ?, 'ENTER_LONG', ?, '1hour', 'v5-oto-bar', '{}', "
        "'v5-oto-payload', 'phase7b-v5-oto-policy', ?, ?)",
        (trigger_key, strategy_id, symbol, iso_now(), iso_now(), iso_now()),
    )


def seed_episode(conn, strategy_id: str, symbol: str, state: str = "OPEN") -> str:
    episode_id = new_id("ep")
    conn.execute(
        "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, "
        "opened_at, state, max_attributed_quantity_reached, quantity_scale) "
        "VALUES (?, ?, ?, ?, ?, 100, 6)",
        (episode_id, symbol, strategy_id, iso_now(), state),
    )
    return episode_id


def seed_order(
    conn,
    client_order_id,
    strategy_id,
    symbol,
    side="buy",
    order_type="limit",
    status="accepted",
    time_in_force="day",
    quantity=1.0,
    stop_price=None,
    limit_price=None,
    broker_order_id=None,
    filled_quantity=0.0,
):
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
        "side, quantity, order_type, time_in_force, status, stop_price, limit_price, "
        "broker_order_id, filled_quantity, created_at) "
        "VALUES (?, 'x', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            client_order_id,
            strategy_id,
            symbol,
            side,
            quantity,
            order_type,
            time_in_force,
            status,
            stop_price,
            limit_price,
            broker_order_id,
            filled_quantity,
            iso_now(),
        ),
    )


def _seed_legacy_phase7a_data(c: sqlite3.Connection) -> dict:
    """Seeds representative Phase 7A data (pre-Phase-7B schema) before the
    migration runs: an untouched RESERVED entry, a validly-claimed entry,
    an unrecoverable-claim entry (tombstone target), a normal RESERVED
    close, a validly-claimed close, and a close whose episode relationship
    is broken (archive target)."""
    seed_trigger(c, "legacy-trg-1")
    seed_trigger(c, "legacy-trg-2")
    seed_trigger(c, "legacy-trg-3")
    episode_id = seed_episode(c, "legacy-strat", "SPY")

    reserved_entry_id = new_id("er")
    c.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, created_at, expires_at) VALUES (?, 'legacy-trg-1', 'legacy-strat', 'SPY', "
        "6, 2, 2, 100000000, 100000000, 20000, 2000000, 100000, 'RESERVED', ?, ?)",
        (reserved_entry_id, iso_now(), iso_now()),
    )

    claimed_entry_id = new_id("er")
    order_id = f"legacy-order-{claimed_entry_id}"
    seed_order(c, order_id, "legacy-strat", "SPY", side="buy", order_type="limit")
    c.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, claimed_client_order_id, created_at, expires_at) VALUES (?, "
        "'legacy-trg-2', 'legacy-strat', 'SPY', 6, 2, 2, 100000000, 100000000, 20000, "
        "2000000, 100000, 'SUBMITTED', ?, ?, ?)",
        (claimed_entry_id, order_id, iso_now(), iso_now()),
    )

    orphan_entry_id = new_id("er")
    c.commit()
    c.execute("PRAGMA foreign_keys = OFF")
    c.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, claimed_client_order_id, created_at, expires_at) VALUES (?, "
        "'legacy-trg-3', 'legacy-strat', 'SPY', 6, 2, 2, 100000000, 100000000, 20000, "
        "2000000, 100000, 'SUBMITTED', 'no-such-order', ?, ?)",
        (orphan_entry_id, iso_now(), iso_now()),
    )
    c.commit()
    c.execute("PRAGMA foreign_keys = ON")

    reserved_close_id = new_id("cr")
    c.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
        "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
        "created_at, expires_at) VALUES (?, 'legacy-trg-1', ?, 'strategy_exit', "
        "'legacy-strat', 'SPY', 6, 2, 100000000, 100000000, 100000000, 'RESERVED', ?, ?)",
        (reserved_close_id, episode_id, iso_now(), iso_now()),
    )

    claimed_close_id = new_id("cr")
    close_order_id = f"legacy-close-order-{claimed_close_id}"
    seed_order(c, close_order_id, "legacy-strat", "SPY", side="sell", order_type="market")
    c.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
        "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
        "claimed_client_order_id, created_at, expires_at) VALUES (?, 'legacy-trg-2', ?, "
        "'strategy_exit', 'legacy-strat', 'SPY', 6, 2, 100000000, 100000000, 100000000, "
        "'SUBMITTED', ?, ?, ?)",
        (claimed_close_id, episode_id, close_order_id, iso_now(), iso_now()),
    )

    mismatched_episode_id = seed_episode(c, "other-strat", "QQQ")
    c.commit()
    c.execute("PRAGMA foreign_keys = OFF")
    mismatched_close_id = new_id("cr")
    c.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
        "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
        "created_at, expires_at) VALUES (?, 'legacy-trg-3', ?, 'strategy_exit', "
        "'legacy-strat', 'SPY', 6, 2, 100000000, 100000000, 100000000, 'RESERVED', ?, ?)",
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


# ---------------------------------------------------------------------------
# Fresh installation
# ---------------------------------------------------------------------------


def test_fresh_installation_returns_applied_and_installs_complete_manifest(tmp_path):
    c = open_connection(tmp_path / "fresh.sqlite3")
    init_schema(c)
    result = p.migrate_phase7b_schema(c)
    assert result == "APPLIED"
    p.verify_complete_manifest(c)
    c.close()


def test_fresh_installation_has_no_legacy_rows_to_transform(conn):
    assert conn.execute("SELECT COUNT(*) AS n FROM entry_reservations").fetchone()["n"] == 0
    assert conn.execute("SELECT COUNT(*) AS n FROM close_reservations").fetchone()["n"] == 0
    assert conn.execute("SELECT COUNT(*) AS n FROM migration_anomaly_archive").fetchone()["n"] == 0


# ---------------------------------------------------------------------------
# Repeat invocation is a verified no-op
# ---------------------------------------------------------------------------


def test_repeat_invocation_is_verified_noop(conn):
    result = p.migrate_phase7b_schema(conn)
    assert result == "NOOP_ALREADY_APPLIED"
    p.verify_complete_manifest(conn)


def test_repeat_invocation_via_init_schema_reentry_is_still_a_noop(conn):
    # init_schema() itself is called on every AdmissionStore unit-of-work;
    # it must remain safe to call repeatedly even though it does not
    # itself invoke the Phase 7B migration (see module docstring).
    init_schema(conn)
    result = p.migrate_phase7b_schema(conn)
    assert result == "NOOP_ALREADY_APPLIED"


# ---------------------------------------------------------------------------
# Checksum drift fails closed
# ---------------------------------------------------------------------------


def test_checksum_drift_against_existing_ledger_row_fails_closed(tmp_path):
    c = open_connection(tmp_path / "drift.sqlite3")
    init_schema(c)
    p.migrate_phase7b_schema(c)
    c.execute(
        "UPDATE schema_migrations SET migration_checksum='tampered' WHERE migration_version=?",
        (p.MIGRATION_VERSION,),
    )
    with pytest.raises(p.MigrationDriftError):
        p.migrate_phase7b_schema(c)
    c.close()


# ---------------------------------------------------------------------------
# Real Phase 7A upgrade: preserve / transform / archive / hold / target
# ---------------------------------------------------------------------------


def test_upgrade_path_preserves_transforms_archives_holds_and_targets(tmp_path):
    c = open_connection(tmp_path / "upgrade.sqlite3")
    init_schema(c)
    ids = _seed_legacy_phase7a_data(c)

    result = p.migrate_phase7b_schema(c)
    assert result == "APPLIED"
    p.verify_complete_manifest(c)

    reserved_entry = c.execute(
        "SELECT state, claimed_client_order_id, validation_revision "
        "FROM entry_reservations WHERE entry_reservation_id=?",
        (ids["reserved_entry_id"],),
    ).fetchone()
    assert reserved_entry["state"] == "RESERVED"
    assert reserved_entry["claimed_client_order_id"] is None
    assert reserved_entry["validation_revision"] == 0

    claimed_entry = c.execute(
        "SELECT state, claimed_client_order_id, claimed_at, expected_client_order_id, "
        "client_order_id_scheme, identity_source_type, identity_source_id "
        "FROM entry_reservations WHERE entry_reservation_id=?",
        (ids["claimed_entry_id"],),
    ).fetchone()
    assert claimed_entry["state"] == "SUBMITTED"
    assert claimed_entry["claimed_client_order_id"] == ids["claimed_entry_order_id"]
    assert claimed_entry["claimed_at"] is not None
    assert claimed_entry["expected_client_order_id"] == ids["claimed_entry_order_id"]
    assert claimed_entry["client_order_id_scheme"] == "legacy_migration_v1"
    assert claimed_entry["identity_source_type"] == "legacy_migration"
    assert claimed_entry["identity_source_id"] == ids["claimed_entry_id"]

    orphan_entry = c.execute(
        "SELECT state, claimed_client_order_id, release_reason "
        "FROM entry_reservations WHERE entry_reservation_id=?",
        (ids["orphan_entry_id"],),
    ).fetchone()
    assert orphan_entry["state"] == "RELEASED"
    assert orphan_entry["claimed_client_order_id"] is None
    assert orphan_entry["release_reason"] == "migration_anomaly_quarantined"
    orphan_target = c.execute(
        "SELECT reason, state FROM integrity_hold_targets "
        "WHERE target_table='entry_reservations' AND target_row_id=?",
        (ids["orphan_entry_id"],),
    ).fetchone()
    assert orphan_target["reason"] == "no_corresponding_order"
    assert orphan_target["state"] == "ACTIVE"

    reserved_close = c.execute(
        "SELECT state FROM close_reservations WHERE close_reservation_id=?",
        (ids["reserved_close_id"],),
    ).fetchone()
    assert reserved_close["state"] == "RESERVED"

    claimed_close = c.execute(
        "SELECT state, claimed_client_order_id, expected_client_order_id, "
        "client_order_id_scheme, identity_source_type, identity_source_id "
        "FROM close_reservations WHERE close_reservation_id=?",
        (ids["claimed_close_id"],),
    ).fetchone()
    assert claimed_close["state"] == "SUBMITTED"
    assert claimed_close["claimed_client_order_id"] == ids["claimed_close_order_id"]
    assert claimed_close["expected_client_order_id"] == ids["claimed_close_order_id"]
    assert claimed_close["client_order_id_scheme"] == "legacy_migration_v1"
    assert claimed_close["identity_source_type"] == "legacy_migration"
    assert claimed_close["identity_source_id"] == ids["claimed_close_id"]

    # The permanently unresolvable (episode-mismatched) row must be archived
    # out of the live table entirely -- never dispatchable from either table.
    mismatched_still_present = c.execute(
        "SELECT 1 FROM close_reservations WHERE close_reservation_id=?",
        (ids["mismatched_close_id"],),
    ).fetchone()
    assert mismatched_still_present is None, "mismatched row must be archived out of the live table"

    archive_row = c.execute(
        "SELECT anomaly_reason, transformation_applied FROM migration_anomaly_archive "
        "WHERE original_primary_key=?",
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

    rerun_result = p.migrate_phase7b_schema(c)
    assert rerun_result == "NOOP_ALREADY_APPLIED"
    still_reserved = c.execute(
        "SELECT state FROM entry_reservations WHERE entry_reservation_id=?",
        (ids["reserved_entry_id"],),
    ).fetchone()
    assert still_reserved["state"] == "RESERVED"

    c.close()


def test_orphaned_quarantined_entry_row_cannot_be_claimed_or_dispatched(tmp_path):
    """An invalid legacy row transformed into RELEASED/quarantined must
    never become dispatchable: RELEASED with no claimed_client_order_id
    can never transition forward per trg_entry_reservation_state_transition
    (RELEASED has no outgoing transitions in the approved lifecycle)."""
    c = open_connection(tmp_path / "quarantine_dispatch.sqlite3")
    init_schema(c)
    ids = _seed_legacy_phase7a_data(c)
    p.migrate_phase7b_schema(c)

    with pytest.raises(sqlite3.IntegrityError):
        c.execute(
            "UPDATE entry_reservations SET state='CLAIMED' WHERE entry_reservation_id=?",
            (ids["orphan_entry_id"],),
        )
    c.close()


# ---------------------------------------------------------------------------
# Injected-failure rollback (all nine migration phases)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "fail_at",
    [
        "after_new_tables",
        "after_additive_columns",
        "after_final_table_create",
        "after_entry_migration",
        "after_close_migration",
        "after_data_migration",
        "after_table_swap",
        "after_triggers",
        "after_ledger_write",
    ],
)
def test_injected_failure_rolls_back_completely(tmp_path, fail_at):
    c = open_connection(tmp_path / f"fail_{fail_at}.sqlite3")
    init_schema(c)
    ids = _seed_legacy_phase7a_data(c)

    pre_tables = _table_names(c)
    pre_entry_count = c.execute("SELECT COUNT(*) AS n FROM entry_reservations").fetchone()["n"]
    pre_close_count = c.execute("SELECT COUNT(*) AS n FROM close_reservations").fetchone()["n"]
    pre_reserved_state = c.execute(
        "SELECT state FROM entry_reservations WHERE entry_reservation_id=?",
        (ids["reserved_entry_id"],),
    ).fetchone()["state"]
    pre_fk_violations = c.execute("PRAGMA foreign_key_check").fetchall()

    with pytest.raises(p.InjectedMigrationFailure):
        p.migrate_phase7b_schema(c, fail_at=fail_at)

    # PRAGMA foreign_keys must be restored to ON regardless of the failure.
    assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1

    post_tables = _table_names(c)
    assert post_tables == pre_tables, "rollback must leave no new Phase 7B tables behind"
    assert not (p.EXPECTED_NEW_TABLES & post_tables), "rollback must not install any Phase 7B table"

    post_entry_count = c.execute("SELECT COUNT(*) AS n FROM entry_reservations").fetchone()["n"]
    post_close_count = c.execute("SELECT COUNT(*) AS n FROM close_reservations").fetchone()["n"]
    assert post_entry_count == pre_entry_count
    assert post_close_count == pre_close_count

    post_reserved_state = c.execute(
        "SELECT state FROM entry_reservations WHERE entry_reservation_id=?",
        (ids["reserved_entry_id"],),
    ).fetchone()["state"]
    assert post_reserved_state == pre_reserved_state

    post_fk_violations = c.execute("PRAGMA foreign_key_check").fetchall()
    assert (
        post_fk_violations == pre_fk_violations
    ), "FK violation set must be unchanged after rollback"

    installed_triggers = _trigger_names(c)
    assert not (
        p.EXPECTED_ACTIVE_TRIGGERS & installed_triggers
    ), "no Phase 7B trigger may survive a rolled-back migration"

    ledger_row = c.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_migrations'"
    ).fetchone()
    assert (
        ledger_row is None
    ), "schema_migrations must not exist after a rolled-back fresh migration"

    # A subsequent clean call must still succeed -- the rollback must not
    # have left the connection or database in a poisoned state.
    result = p.migrate_phase7b_schema(c)
    assert result == "APPLIED"
    p.verify_complete_manifest(c)
    c.close()


V2_FAIL_AT_PHASES = [
    "v2_after_release_trigger_fixed",
    "v2_after_table_rebuild_create",
    "v2_after_data_copy",
    "v2_after_table_swap",
    "v2_after_triggers_recreated",
    "v2_after_ledger_write",
]


@pytest.mark.parametrize("fail_at", V2_FAIL_AT_PHASES)
def test_v2_injected_failure_rolls_back_completely(tmp_path, fail_at):
    """IMPORTANT 3 regression: the new additive phase_7b_v2 migration
    (hold_safety_authorizations rebuild + release-trigger fix) is atomic at
    each of its own phases, exactly like phase_7b_v1 already is. phase_7b_v1
    must already have applied cleanly before any of these fail_at values is
    reachable."""
    c = open_connection(tmp_path / f"v2_fail_{fail_at}.sqlite3")
    init_schema(c)
    auth_id, episode_id = _seed_authorized_safety_row_after_v1(c)

    pre_row = dict(
        c.execute(
            "SELECT * FROM hold_safety_authorizations WHERE safety_authorization_id=?",
            (auth_id,),
        ).fetchone()
    )
    pre_fk_violations = c.execute("PRAGMA foreign_key_check").fetchall()

    with pytest.raises(p.InjectedMigrationFailure):
        p._migrate_v2(c, fail_at=fail_at)

    assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1

    tables = {r["name"] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "hold_safety_authorizations" in tables
    assert "hold_safety_authorizations_v2next" not in tables

    post_row = dict(
        c.execute(
            "SELECT * FROM hold_safety_authorizations WHERE safety_authorization_id=?",
            (auth_id,),
        ).fetchone()
    )
    assert post_row == pre_row

    post_fk_violations = c.execute("PRAGMA foreign_key_check").fetchall()
    assert post_fk_violations == pre_fk_violations

    v2_ledger = c.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version=?", (p.MIGRATION_VERSION_V2,)
    ).fetchone()
    assert v2_ledger is None, "phase_7b_v2 ledger row must not survive a rolled-back migration"

    v1_ledger = c.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
        (p.MIGRATION_VERSION,),
    ).fetchone()
    assert v1_ledger["migration_checksum"] == p.MIGRATION_CHECKSUM, (
        "a rolled-back phase_7b_v2 attempt must never disturb the already-applied phase_7b_v1 "
        "ledger row"
    )

    # A subsequent clean call must still succeed.
    result = p._migrate_v2(c)
    assert result == "APPLIED"
    assert p._migrate_v3(c) == "APPLIED"
    assert p._migrate_v4(c) == "APPLIED"
    assert p._migrate_v5(c) == "APPLIED"
    assert p._migrate_v6(c) == "APPLIED"
    p.verify_complete_manifest(c)
    c.close()


def test_v2_rebuild_preserves_real_existing_hold_safety_authorizations_row(tmp_path):
    """IMPORTANT 3: the hold_safety_authorizations table rebuild (SQLite
    cannot add a CHECK constraint via ALTER TABLE) must carry a real
    existing row through byte-for-byte, and the row must be governed by the
    corrected expired_at storage-class CHECK immediately afterward."""
    c = open_connection(tmp_path / "v2_preserve.sqlite3")
    init_schema(c)
    auth_id, _episode_id = _seed_authorized_safety_row_after_v1(c)

    pre_row = dict(
        c.execute(
            "SELECT * FROM hold_safety_authorizations WHERE safety_authorization_id=?",
            (auth_id,),
        ).fetchone()
    )

    result = p._migrate_v2(c)
    assert result == "APPLIED"

    post_row = dict(
        c.execute(
            "SELECT * FROM hold_safety_authorizations WHERE safety_authorization_id=?",
            (auth_id,),
        ).fetchone()
    )
    assert post_row == pre_row

    with pytest.raises(sqlite3.IntegrityError):
        c.execute(
            "UPDATE hold_safety_authorizations SET state = 'EXPIRED', "
            "expired_at = '2026-08-02T00:00:00Z', expiration_reason = 'test' "
            "WHERE safety_authorization_id = ?",
            (auth_id,),
        )
    c.close()


def test_foreign_keys_pragma_restored_on_success_path(tmp_path):
    c = open_connection(tmp_path / "fk_restore.sqlite3")
    init_schema(c)
    p.migrate_phase7b_schema(c)
    assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    c.close()


# ---------------------------------------------------------------------------
# Trigger manifest completeness
# ---------------------------------------------------------------------------


def test_all_expected_active_triggers_installed(conn):
    installed = _trigger_names(conn)
    assert p.EXPECTED_ACTIVE_TRIGGERS <= installed


def test_no_superseded_trigger_is_installed(conn):
    installed = _trigger_names(conn)
    assert not (installed & p.SUPERSEDED_TRIGGER_NAMES)


def test_governing_seven_trigger_set_matches_exactly(conn):
    expected = {
        "trg_attempt_insert_blocked_by_hold",
        "trg_attempt_insert_shape",
        "trg_attempt_state_transition",
        "trg_acquisition_result_immutable",
        "trg_completion_requires_evidence",
        "trg_attempt_identity_immutable",
        "trg_attempt_terminal_row_immutable",
    }
    assert p.GOVERNING_ATTEMPT_TRIGGER_NAMES == expected
    assert len(p.GOVERNING_ATTEMPT_TRIGGER_NAMES) == 7


def test_governing_seven_trigger_set_is_subset_of_derived_active_triggers(conn):
    assert p.GOVERNING_ATTEMPT_TRIGGER_NAMES <= p.EXPECTED_ACTIVE_TRIGGERS


def test_governing_seven_trigger_set_is_actually_installed(conn):
    installed = _trigger_names(conn)
    assert p.GOVERNING_ATTEMPT_TRIGGER_NAMES <= installed


def test_verify_complete_manifest_rejects_a_missing_governing_trigger(conn):
    conn.execute("DROP TRIGGER trg_attempt_terminal_row_immutable")
    with pytest.raises(p.Phase7BSchemaVerificationError):
        p.verify_complete_manifest(conn)


# ---------------------------------------------------------------------------
# verify_complete_manifest must verify the complete v1-v6 ledger chain, not
# merely v1-v3 -- a deleted or checksum-tampered v4/v5/v6 terminal ledger row
# must fail closed exactly like the already-covered v1/v2 rows do. For v5/v6
# specifically, the check must go through the same immutable pinned-
# fingerprint verifiers (`_verify_v5_noop`/`_verify_v6_ledger_and_
# fingerprint`) the migrations themselves use for replay -- never merely
# compare the ledger row's own (mutable) stored fingerprint against the
# live one, which a coordinated trigger-weakening-plus-ledger-forgery
# attack could make trivially agree.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "version_attr,expected_exc",
    [
        ("MIGRATION_VERSION_V4", "Phase7BSchemaVerificationError"),
        ("MIGRATION_VERSION_V5", "Phase7BSchemaVerificationError"),
        # A deleted phase_7b_v6 row is caught by `_verify_v5_noop`'s own
        # internal delegation to `_verify_v6_ledger_and_fingerprint` (the
        # live `conn` fixture's aggregate fingerprint is genuinely v6-
        # shaped, so that pure-v6 branch fires before verify_complete_
        # manifest's own later, explicit v6-row check is ever reached) --
        # still fails closed, just as MigrationDriftError rather than
        # Phase7BSchemaVerificationError.
        ("MIGRATION_VERSION_V6", "MigrationDriftError"),
    ],
)
def test_verify_complete_manifest_rejects_deleted_terminal_ledger_row(
    conn, version_attr, expected_exc
):
    version = getattr(p, version_attr)
    conn.execute("DELETE FROM schema_migrations WHERE migration_version=?", (version,))
    conn.commit()
    with pytest.raises(getattr(p, expected_exc)):
        p.verify_complete_manifest(conn)


@pytest.mark.parametrize(
    "version_attr",
    ["MIGRATION_VERSION_V4", "MIGRATION_VERSION_V5", "MIGRATION_VERSION_V6"],
)
def test_verify_complete_manifest_rejects_checksum_tampered_terminal_ledger_row(conn, version_attr):
    version = getattr(p, version_attr)
    conn.execute(
        "UPDATE schema_migrations SET migration_checksum='deadbeef' WHERE migration_version=?",
        (version,),
    )
    conn.commit()
    with pytest.raises((p.Phase7BSchemaVerificationError, p.MigrationDriftError)):
        p.verify_complete_manifest(conn)


def test_verify_complete_manifest_rejects_v5_ledger_fingerprint_tamper_without_checksum_change(
    conn,
):
    """A fingerprint-only forgery (checksum left untouched) must still be
    caught -- proving the v5 check is not merely a checksum comparison."""
    conn.execute(
        "UPDATE schema_migrations SET schema_fingerprint='deadbeef' WHERE migration_version=?",
        (p.MIGRATION_VERSION_V5,),
    )
    conn.commit()
    with pytest.raises(p.MigrationDriftError):
        p.verify_complete_manifest(conn)


def test_verify_complete_manifest_rejects_v6_ledger_fingerprint_tamper_without_checksum_change(
    conn,
):
    conn.execute(
        "UPDATE schema_migrations SET schema_fingerprint='deadbeef' WHERE migration_version=?",
        (p.MIGRATION_VERSION_V6,),
    )
    conn.commit()
    with pytest.raises(p.MigrationDriftError):
        p.verify_complete_manifest(conn)


def test_verify_complete_manifest_rejects_coordinated_v5_owned_trigger_and_ledger_forgery(conn):
    """Weakens a v5-owned trigger that is *not* one of v6's narrow two, then
    forges the v5 ledger row's own `schema_fingerprint` to match the
    resulting (wrong) live aggregate -- a naive ledger-fingerprint-equals-
    live-fingerprint check would accept this; the immutable pin comparison
    inside `_verify_v5_noop` must not."""
    conn.execute("DROP TRIGGER trg_close_reservation_link_safety_authorization")
    conn.execute(
        "CREATE TRIGGER trg_close_reservation_link_safety_authorization "
        "AFTER INSERT ON close_reservations BEGIN SELECT 1; END"
    )
    forged = p.compute_owned_schema_fingerprint(conn)
    conn.execute(
        "UPDATE schema_migrations SET schema_fingerprint=? WHERE migration_version=?",
        (forged, p.MIGRATION_VERSION_V5),
    )
    conn.commit()
    with pytest.raises(p.MigrationDriftError):
        p.verify_complete_manifest(conn)


def test_verify_complete_manifest_rejects_coordinated_v6_owned_trigger_and_ledger_forgery(conn):
    conn.execute("DROP TRIGGER trg_close_reservation_insert_shape")
    conn.execute(
        "CREATE TRIGGER trg_close_reservation_insert_shape "
        "BEFORE INSERT ON close_reservations BEGIN SELECT 1; END"
    )
    forged_narrow = p.compute_owned_schema_fingerprint_v6(conn)
    conn.execute(
        "UPDATE schema_migrations SET schema_fingerprint=? WHERE migration_version=?",
        (forged_narrow, p.MIGRATION_VERSION_V6),
    )
    conn.commit()
    with pytest.raises(p.MigrationDriftError):
        p.verify_complete_manifest(conn)


# ---------------------------------------------------------------------------
# Owned-object fingerprint / checksum plumbing
# ---------------------------------------------------------------------------


def test_migration_ledger_row_matches_module_checksum(conn):
    row = conn.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
        (p.MIGRATION_VERSION,),
    ).fetchone()
    assert row["migration_checksum"] == p.MIGRATION_CHECKSUM


def test_migration_checksum_matches_byte_attested_preflight_manifest():
    """IMPORTANT 3 regression: `phase_7b_v1`'s production DDL constants must
    be byte-identical to the immutable preflight manifest's own DDL, so
    their MIGRATION_CHECKSUM values agree exactly -- not merely that both
    happen to migrate successfully. An earlier pass on this branch mutated
    production `phase_7b_v1` DDL in place (see module docstring), which
    would have made this assertion fail."""
    sys.path.insert(0, str(_PREFLIGHT_PHASE7B_DIR))
    try:
        import phase7b_v528_manifest as m
    finally:
        sys.path.remove(str(_PREFLIGHT_PHASE7B_DIR))
    assert p.MIGRATION_VERSION == m.MIGRATION_VERSION
    assert p.MIGRATION_CHECKSUM == m.MIGRATION_CHECKSUM


def test_migration_ledger_v2_row_matches_module_checksum(conn):
    row = conn.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
        (p.MIGRATION_VERSION_V2,),
    ).fetchone()
    assert row is not None
    assert row["migration_checksum"] == p.MIGRATION_CHECKSUM_V2


def test_owned_schema_fingerprint_is_deterministic_and_stable_across_calls(conn):
    first = p.compute_owned_schema_fingerprint(conn)
    second = p.compute_owned_schema_fingerprint(conn)
    assert first == second
    assert len(first) == len(hashlib.sha256(b"").hexdigest())


def test_owned_schema_fingerprint_changes_if_an_owned_trigger_is_mutated(conn):
    before = p.compute_owned_schema_fingerprint(conn)
    conn.execute("DROP TRIGGER trg_hold_insert_shape")
    conn.execute(
        "CREATE TRIGGER trg_hold_insert_shape BEFORE INSERT ON trigger_integrity_holds "
        "WHEN NEW.state != 'ACTIVE' BEGIN SELECT RAISE(ABORT, 'mutated for test'); END"
    )
    after = p.compute_owned_schema_fingerprint(conn)
    assert before != after


def test_owned_schema_fingerprint_unaffected_by_unrelated_future_table(conn):
    before = p.compute_owned_schema_fingerprint(conn)
    conn.execute("CREATE TABLE some_future_unrelated_table (id INTEGER PRIMARY KEY)")
    after = p.compute_owned_schema_fingerprint(conn)
    assert before == after


# ---------------------------------------------------------------------------
# Shared-table column presence (position_episodes / entry / close reservations)
# ---------------------------------------------------------------------------


def test_verify_shared_table_columns_passes_on_a_correctly_migrated_database(conn):
    p.verify_shared_table_columns(conn)


def test_position_episodes_gained_opening_evidence_columns(conn):
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(position_episodes)").fetchall()}
    assert {"opening_entry_reservation_id", "opening_fill_id"} <= cols


# ---------------------------------------------------------------------------
# Phase 7C remediation: hold_safety_authorizations.expired_at must be a real
# INTEGER epoch-microsecond value, never ISO-8601 TEXT (the domain
# close_reservations.released_at itself uses). See phase7b_schema module
# docstring, "One deliberate, documented divergence" paragraph.
# ---------------------------------------------------------------------------


def _seed_authorized_safety_row(conn: sqlite3.Connection) -> tuple[str, str]:
    now_us = now_epoch_us()
    trigger_key = "trg-hsa-storage-class"
    episode_id = "ep-hsa-storage-class"
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'protective_stop_breach', ?)",
        (f"trg-id-{trigger_key}", trigger_key, iso_now()),
    )
    conn.execute(
        "INSERT INTO position_episodes "
        "(position_episode_id, symbol, strategy_id, opened_at, state, quantity_scale) "
        "VALUES (?, 'SPY', 'spy_mean_reversion', ?, 'OPEN', 6)",
        (episode_id, iso_now()),
    )
    hold_id = new_id("hold")
    conn.execute(
        "INSERT INTO trigger_integrity_holds "
        "(hold_id, hold_type, trigger_key, observing_attempt_id, "
        "observed_terminal_evaluation_id, reason, detail_json, created_at, state) "
        "VALUES (?, 'MIGRATION_ANOMALY', ?, NULL, NULL, "
        "'trigger_relationship_unresolvable', '{}', ?, 'ACTIVE')",
        (hold_id, trigger_key, now_us),
    )
    auth_id = new_id("hsa")
    conn.execute(
        "INSERT INTO hold_safety_authorizations "
        "(safety_authorization_id, hold_id, trigger_key, position_episode_id, strategy_id, "
        "symbol, side, order_type, purpose, quantity_scale, quantity_increment_scaled, "
        "instrument_policy_hash, initial_unprotected_quantity, max_authorized_quantity, "
        "creation_evidence_json, creation_evidence_hash, expected_client_order_id, "
        "client_order_id_scheme, client_order_id_scheme_version, authorized_at, state) "
        "VALUES (?, ?, ?, ?, 'spy_mean_reversion', 'SPY', 'sell', 'stop', "
        "'protective_stop_restoration', 6, 1000000, 'instr-hash-1', 100000000, 100000000, "
        "'{}', 'ev-hash', 'tbsafe-storage-class', 'safety_authorization_v1', 1, ?, 'AUTHORIZED')",
        (auth_id, hold_id, trigger_key, episode_id, now_us),
    )
    conn.commit()
    return auth_id, episode_id


def _seed_authorized_safety_row_after_v1(conn: sqlite3.Connection) -> tuple[str, str]:
    """Applies only phase_7b_v1 (never v2) and seeds one real AUTHORIZED
    hold_safety_authorizations row against it -- the exact pre-v2 shape a
    genuine v1-then-v2 upgrade would see."""
    p._migrate_v1(conn)
    return _seed_authorized_safety_row(conn)


def test_hold_safety_authorizations_expired_at_rejects_text_storage_class(conn):
    auth_id, _episode_id = _seed_authorized_safety_row(conn)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE hold_safety_authorizations SET state = 'EXPIRED', "
            "expired_at = '2026-08-02T00:00:00Z', expiration_reason = 'test' "
            "WHERE safety_authorization_id = ?",
            (auth_id,),
        )


def test_hold_safety_authorizations_expired_at_accepts_integer_epoch_microseconds(conn):
    auth_id, _episode_id = _seed_authorized_safety_row(conn)
    conn.execute(
        "UPDATE hold_safety_authorizations SET state = 'EXPIRED', "
        "expired_at = ?, expiration_reason = 'test' WHERE safety_authorization_id = ?",
        (now_epoch_us(), auth_id),
    )
    row = conn.execute(
        "SELECT typeof(expired_at) AS t FROM hold_safety_authorizations "
        "WHERE safety_authorization_id = ?",
        (auth_id,),
    ).fetchone()
    assert row["t"] == "integer"


def test_close_reservation_release_converts_released_at_to_hsa_expired_at_epoch_us(conn):
    """End-to-end reciprocal-state proof at the trigger layer: releasing a
    linked close_reservations row (TEXT released_at) must leave the
    authorization's own expired_at as a real INTEGER epoch-microsecond
    value, converted -- never copied verbatim."""
    auth_id, episode_id = _seed_authorized_safety_row(conn)
    cr_id = new_id("cr")
    trigger_key = "trg-hsa-storage-class"
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
        "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
        "created_at, expires_at, safety_authorization_id) "
        "VALUES (?, ?, ?, 'protective_stop', 'spy_mean_reversion', 'SPY', 6, 2, "
        "100000000, 100000000, 100000000, 'RESERVED', ?, ?, ?)",
        (cr_id, trigger_key, episode_id, iso_now(), iso_now(), auth_id),
    )
    conn.commit()

    conn.execute(
        "UPDATE close_reservations SET state = 'RELEASED', released_at = ?, "
        "release_reason = 'operator_abandonment' WHERE close_reservation_id = ?",
        (iso_now(), cr_id),
    )
    conn.commit()

    hsa_row = conn.execute(
        "SELECT state, expiration_reason, expired_at, typeof(expired_at) AS expired_at_type "
        "FROM hold_safety_authorizations WHERE safety_authorization_id = ?",
        (auth_id,),
    ).fetchone()
    assert hsa_row["state"] == "EXPIRED"
    assert hsa_row["expiration_reason"] == "linked_reservation_released"
    assert hsa_row["expired_at_type"] == "integer"
    now_us = now_epoch_us()
    assert abs(hsa_row["expired_at"] - now_us) < 60_000_000


# ---------------------------------------------------------------------------
# IMPORTANT 3 (continued): a genuine phase_7b_v1-only database can already
# have a real RELEASED/EXPIRED hold_safety_authorizations row whose
# expired_at is the restored (byte-identical, unchanged) v1 trigger's own
# TEXT ISO-8601 value -- phase_7b_v2's rebuild must convert it, not merely
# accept a fresh, empty table.
# ---------------------------------------------------------------------------


def _seed_and_release_linked_safety_row_under_v1_only(db_path) -> dict:
    """Opens its own connection, applies *only* phase_7b_v1 (never v2),
    seeds one AUTHORIZED hold_safety_authorizations row and a linked
    RESERVED close_reservations row, then releases that close_reservations
    row through the real, restored, byte-identical v1
    trg_close_reservation_release_expires_linked_authorization trigger --
    producing the exact legacy TEXT expired_at shape a genuine v1-only
    database can already have on disk before phase_7b_v2 ever runs."""
    c = open_connection(db_path)
    init_schema(c)
    p._migrate_v1(c)
    auth_id, episode_id = _seed_authorized_safety_row(c)
    cr_id = new_id("cr")
    trigger_key = "trg-hsa-storage-class"
    c.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
        "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
        "created_at, expires_at, safety_authorization_id) "
        "VALUES (?, ?, ?, 'protective_stop', 'spy_mean_reversion', 'SPY', 6, 2, "
        "100000000, 100000000, 100000000, 'RESERVED', ?, ?, ?)",
        (cr_id, trigger_key, episode_id, iso_now(), iso_now(), auth_id),
    )
    c.commit()
    c.execute(
        "UPDATE close_reservations SET state = 'RELEASED', released_at = ?, "
        "release_reason = 'operator_abandonment' WHERE close_reservation_id = ?",
        (iso_now(), cr_id),
    )
    c.commit()
    pre_v2_row = dict(
        c.execute(
            "SELECT *, typeof(expired_at) AS expired_at_storage_class "
            "FROM hold_safety_authorizations WHERE safety_authorization_id = ?",
            (auth_id,),
        ).fetchone()
    )
    c.close()
    return {
        "db_path": db_path,
        "safety_authorization_id": auth_id,
        "close_reservation_id": cr_id,
        "pre_v2_row": pre_v2_row,
    }


def test_v2_converts_genuine_v1_upgrade_legacy_text_expired_at(tmp_path):
    """The exact real-upgrade regression: a genuinely already-migrated
    phase_7b_v1 database's real EXPIRED hold_safety_authorizations row
    (legacy TEXT expired_at, produced by the actual v1 trigger, not
    hand-constructed) must survive phase_7b_v2's rebuild converted to the
    exact epoch-microsecond INTEGER the *new* trigger would have produced
    for that same instant -- state, links, and reciprocal consumption/
    release evidence all preserved, and the database left FK-clean."""
    seeded = _seed_and_release_linked_safety_row_under_v1_only(tmp_path / "v1_upgrade.sqlite3")
    assert seeded["pre_v2_row"]["expired_at_storage_class"] == "text"
    assert seeded["pre_v2_row"]["state"] == "EXPIRED"
    assert seeded["pre_v2_row"]["expiration_reason"] == "linked_reservation_released"

    c = open_connection(seeded["db_path"])
    result = p._migrate_v2(c)
    assert result == "APPLIED"

    post_v2_row = dict(
        c.execute(
            "SELECT *, typeof(expired_at) AS expired_at_storage_class "
            "FROM hold_safety_authorizations WHERE safety_authorization_id = ?",
            (seeded["safety_authorization_id"],),
        ).fetchone()
    )
    assert post_v2_row["expired_at_storage_class"] == "integer"
    assert post_v2_row["state"] == "EXPIRED"
    assert post_v2_row["expiration_reason"] == "linked_reservation_released"
    assert post_v2_row["linked_close_reservation_id"] == seeded["close_reservation_id"]

    # Every non-expired_at column is byte-for-byte unchanged by the rebuild.
    unchanged_columns = {
        key: value
        for key, value in seeded["pre_v2_row"].items()
        if key not in ("expired_at", "expired_at_storage_class")
    }
    for key, value in unchanged_columns.items():
        assert post_v2_row[key] == value, f"{key} changed across the v2 rebuild"

    # The converted INTEGER is exactly what the *new* release trigger's own
    # julianday() formula produces for the identical legacy TEXT value --
    # not an approximation, not a different rounding convention.
    expected = c.execute(
        "SELECT CAST(ROUND((julianday(?) - 2440587.5) * 86400000000) AS INTEGER)",
        (seeded["pre_v2_row"]["expired_at"],),
    ).fetchone()[0]
    assert post_v2_row["expired_at"] == expected

    violations = c.execute("PRAGMA foreign_key_check").fetchall()
    assert not violations
    assert p._migrate_v3(c) == "APPLIED"
    assert p._migrate_v4(c) == "APPLIED"
    assert p._migrate_v5(c) == "APPLIED"
    assert p._migrate_v6(c) == "APPLIED"
    p.verify_complete_manifest(c)
    c.close()


def _seed_expired_safety_row_with_raw_expired_at_under_v1_only(db_path, raw_expired_at) -> dict:
    """Seeds one hold_safety_authorizations row and transitions it
    AUTHORIZED -> EXPIRED in a single UPDATE carrying `raw_expired_at`
    directly -- a legal one-step trigger transition (unlike mutating an
    already-terminal row, which trg_safety_authorization_terminal_immutable
    forbids), simulating a legacy row already sitting on disk in this exact
    (possibly corrupt) shape before phase_7b_v2 ever runs."""
    c = open_connection(db_path)
    init_schema(c)
    p._migrate_v1(c)
    auth_id, episode_id = _seed_authorized_safety_row(c)
    c.execute(
        "UPDATE hold_safety_authorizations SET state = 'EXPIRED', expired_at = ?, "
        "expiration_reason = 'legacy-fixture' WHERE safety_authorization_id = ?",
        (raw_expired_at, auth_id),
    )
    c.commit()
    c.close()
    return {"db_path": db_path, "safety_authorization_id": auth_id}


def test_v2_rejects_malformed_legacy_expired_at_and_rolls_back_completely(tmp_path):
    """A legacy expired_at value that is not NULL, not a valid in-range
    INTEGER, and not a canonical timezone-aware ISO-8601 TEXT string must
    fail the entire phase_7b_v2 migration closed -- never silently dropped,
    truncated, or guessed at -- with a complete rollback (no v2 ledger row,
    no leaked rebuild table, the malformed value itself untouched)."""
    seeded = _seed_expired_safety_row_with_raw_expired_at_under_v1_only(
        tmp_path / "v1_malformed.sqlite3", "not-a-real-timestamp"
    )
    c = open_connection(seeded["db_path"])

    with pytest.raises(p.HoldSafetyAuthorizationExpiredAtMigrationError):
        p._migrate_v2(c)

    assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    v2_ledger = c.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version=?", (p.MIGRATION_VERSION_V2,)
    ).fetchone()
    assert v2_ledger is None
    tables = {r["name"] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "hold_safety_authorizations_v2next" not in tables
    row = c.execute(
        "SELECT expired_at FROM hold_safety_authorizations WHERE safety_authorization_id = ?",
        (seeded["safety_authorization_id"],),
    ).fetchone()
    assert row["expired_at"] == "not-a-real-timestamp"
    c.close()


@pytest.mark.parametrize(
    "hostile_expired_at",
    [
        "2026-08-02T00:00:00",  # timezone-naive -- not canonical
        "not-a-date-at-all",
        "",
    ],
)
def test_v2_rejects_various_non_canonical_legacy_expired_at_values(tmp_path, hostile_expired_at):
    seeded = _seed_expired_safety_row_with_raw_expired_at_under_v1_only(
        tmp_path / f"v1_hostile_{hash(hostile_expired_at) & 0xFFFF}.sqlite3", hostile_expired_at
    )
    c = open_connection(seeded["db_path"])
    with pytest.raises(p.HoldSafetyAuthorizationExpiredAtMigrationError):
        p._migrate_v2(c)
    c.close()


def test_fresh_install_and_genuine_v1_upgrade_converge_on_identical_schema(tmp_path):
    """A fresh install (init_schema + migrate_phase7b_schema in one call,
    no legacy rows) and a genuine phase_7b_v1-then-v2-then-v3 upgrade (real
    legacy data present, migrated in separate calls) must produce
    byte-identical owned schema (tables/indexes/triggers, normalized) and
    identical migration-ledger checksums for every version -- the upgrade
    path is never a structurally different final schema than a fresh
    install, only a different data history."""
    fresh_path = tmp_path / "fresh.sqlite3"
    fc = open_connection(fresh_path)
    init_schema(fc)
    assert p.migrate_phase7b_schema(fc) == "APPLIED"
    fresh_fingerprint = p.compute_owned_schema_fingerprint(fc)
    fresh_ledger = {
        row["migration_version"]: row["migration_checksum"]
        for row in fc.execute("SELECT migration_version, migration_checksum FROM schema_migrations")
    }
    fc.close()

    seeded = _seed_and_release_linked_safety_row_under_v1_only(tmp_path / "upgrade.sqlite3")
    uc = open_connection(seeded["db_path"])
    assert p._migrate_v2(uc) == "APPLIED"
    assert p._migrate_v3(uc) == "APPLIED"
    assert p._migrate_v4(uc) == "APPLIED"
    assert p._migrate_v5(uc) == "APPLIED"
    assert p._migrate_v6(uc) == "APPLIED"
    upgrade_fingerprint = p.compute_owned_schema_fingerprint(uc)
    upgrade_ledger = {
        row["migration_version"]: row["migration_checksum"]
        for row in uc.execute("SELECT migration_version, migration_checksum FROM schema_migrations")
    }
    uc.close()

    assert fresh_fingerprint == upgrade_fingerprint
    assert fresh_ledger == upgrade_ledger
    assert fresh_ledger == {
        p.MIGRATION_VERSION: p.MIGRATION_CHECKSUM,
        p.MIGRATION_VERSION_V2: p.MIGRATION_CHECKSUM_V2,
        p.MIGRATION_VERSION_V3: p.MIGRATION_CHECKSUM_V3,
        p.MIGRATION_VERSION_V4: p.MIGRATION_CHECKSUM_V4,
        p.MIGRATION_VERSION_V5: p.MIGRATION_CHECKSUM_V5,
        p.MIGRATION_VERSION_V6: p.MIGRATION_CHECKSUM_V6,
    }


def test_migration_checksum_v2_matches_pinned_value():
    """Regression pin: `MIGRATION_CHECKSUM_V2` must not silently drift.
    Recomputing it from this module's own current V2_* DDL/version
    constants must always match a literal, committed hex value -- any
    intentional future change to phase_7b_v2's DDL/conversion contract must
    also deliberately update this literal, not merely happen to still pass
    the (regenerated) assertion."""
    assert (
        p.MIGRATION_CHECKSUM_V2
        == "5a9524d37a0dbc57612f5328c6588b5409a412226c1c6a2410ecbd1b7f84798c"
    )


# ---------------------------------------------------------------------------
# phase_7b_v3: entry_reservations.original_risk_amount strict positivity
# ---------------------------------------------------------------------------


def test_migration_checksum_v3_matches_pinned_value():
    """Regression pin: `MIGRATION_CHECKSUM_V3` must not silently drift."""
    assert (
        p.MIGRATION_CHECKSUM_V3
        == "b1932030c0b4fc644abe3dbfb5a774daf4cf8022f090fb2fedff06cbe46d2d32"
    )


def test_v3_trigger_name_is_in_expected_active_triggers():
    assert p.V3_ENTRY_RESERVATION_POSITIVE_RISK_TRIGGER_NAME in p.EXPECTED_ACTIVE_TRIGGERS


def test_v3_fresh_install_applies_and_installs_trigger(tmp_path):
    c = open_connection(tmp_path / "v3_fresh.sqlite3")
    init_schema(c)
    result = p.migrate_phase7b_schema(c)
    assert result == "APPLIED"
    assert p.V3_ENTRY_RESERVATION_POSITIVE_RISK_TRIGGER_NAME in _trigger_names(c)
    p.verify_complete_manifest(c)
    c.close()


def test_v3_repeat_invocation_is_verified_noop(conn):
    result = p._migrate_v3(conn)
    assert result == "NOOP_ALREADY_APPLIED"
    p.verify_complete_manifest(conn)


def test_v3_cannot_run_before_v2(tmp_path):
    c = open_connection(tmp_path / "v3_no_v2.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    with pytest.raises(p.Phase7BSchemaVerificationError):
        p._migrate_v3(c)
    c.close()


def test_v3_checksum_drift_against_existing_ledger_row_fails_closed(tmp_path):
    c = open_connection(tmp_path / "v3_drift.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    c.execute(
        "UPDATE schema_migrations SET migration_checksum = 'deadbeef' WHERE migration_version=?",
        (p.MIGRATION_VERSION_V3,),
    )
    c.commit()
    with pytest.raises(p.MigrationDriftError):
        p._migrate_v3(c)
    c.close()


def test_v3_new_row_with_zero_risk_amount_is_rejected(conn):
    seed_trigger(conn, "v3-trg-1")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
            "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
            "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
            "state, created_at, expires_at) VALUES ('er-zero', 'v3-trg-1', 'strat', 'SPY', "
            "6, 2, 2, 100000000, 100000000, 20000, 2000000, 0, 'RESERVED', ?, ?)",
            (iso_now(), iso_now()),
        )


def test_v3_new_row_with_negative_risk_amount_is_rejected(conn):
    seed_trigger(conn, "v3-trg-2")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
            "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
            "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
            "state, created_at, expires_at) VALUES ('er-neg', 'v3-trg-2', 'strat', 'SPY', "
            "6, 2, 2, 100000000, 100000000, 20000, 2000000, -1, 'RESERVED', ?, ?)",
            (iso_now(), iso_now()),
        )


def test_v3_new_row_with_positive_risk_amount_is_accepted(conn):
    seed_trigger(conn, "v3-trg-3")
    conn.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, created_at, expires_at) VALUES ('er-pos', 'v3-trg-3', 'strat', 'SPY', "
        "6, 2, 2, 100000000, 100000000, 20000, 2000000, 100000, 'RESERVED', ?, ?)",
        (iso_now(), iso_now()),
    )
    conn.commit()
    row = conn.execute(
        "SELECT original_risk_amount FROM entry_reservations WHERE entry_reservation_id='er-pos'"
    ).fetchone()
    assert row["original_risk_amount"] == 100000


def _insert_legacy_entry_reservation_bypassing_v3(
    c: sqlite3.Connection, *, entry_reservation_id: str, trigger_key: str, original_risk_amount
) -> None:
    """Inserts a row directly, before phase_7b_v3's trigger exists yet --
    simulating a real legacy row already on disk under phase_7b_v1/v2 only,
    with whatever (possibly non-positive) original_risk_amount it happens to
    already carry."""
    seed_trigger(c, trigger_key)
    c.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, created_at, expires_at) VALUES (?, ?, 'strat', 'SPY', 6, 2, 2, 100000000, "
        "100000000, 20000, 2000000, ?, 'RESERVED', ?, ?)",
        (entry_reservation_id, trigger_key, original_risk_amount, iso_now(), iso_now()),
    )
    c.commit()


def test_v3_preflight_rejects_legacy_zero_risk_amount_and_rolls_back_completely(tmp_path):
    c = open_connection(tmp_path / "v3_legacy_zero.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    _insert_legacy_entry_reservation_bypassing_v3(
        c,
        entry_reservation_id="er-legacy-zero",
        trigger_key="v3-legacy-trg-1",
        original_risk_amount=0,
    )

    with pytest.raises(p.EntryReservationNonPositiveRiskAmountMigrationError):
        p._migrate_v3(c)

    v3_ledger = c.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version=?", (p.MIGRATION_VERSION_V3,)
    ).fetchone()
    assert v3_ledger is None, "phase_7b_v3 ledger row must not survive a rolled-back migration"
    installed_triggers = _trigger_names(c)
    assert p.V3_ENTRY_RESERVATION_POSITIVE_RISK_TRIGGER_NAME not in installed_triggers
    c.close()


def test_v3_preflight_rejects_legacy_negative_risk_amount(tmp_path):
    c = open_connection(tmp_path / "v3_legacy_negative.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    _insert_legacy_entry_reservation_bypassing_v3(
        c,
        entry_reservation_id="er-legacy-neg",
        trigger_key="v3-legacy-trg-2",
        original_risk_amount=-500,
    )

    with pytest.raises(p.EntryReservationNonPositiveRiskAmountMigrationError):
        p._migrate_v3(c)
    c.close()


def test_v3_preflight_rejects_legacy_noncanonical_storage_class(tmp_path):
    """A REAL-storage-class original_risk_amount (never producible by
    genuine production INSERTs, which always bind a Python int) must still
    be caught fail-closed by the preflight, exactly like
    `SpyQqqOpenRiskAdapter`'s own storage-class defense."""
    c = open_connection(tmp_path / "v3_legacy_real.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    _insert_legacy_entry_reservation_bypassing_v3(
        c,
        entry_reservation_id="er-legacy-real",
        trigger_key="v3-legacy-trg-3",
        original_risk_amount=450.5,
    )

    with pytest.raises(p.EntryReservationNonPositiveRiskAmountMigrationError):
        p._migrate_v3(c)
    c.close()


def test_v3_preflight_accepts_legacy_positive_risk_amount(tmp_path):
    c = open_connection(tmp_path / "v3_legacy_positive.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    _insert_legacy_entry_reservation_bypassing_v3(
        c,
        entry_reservation_id="er-legacy-positive",
        trigger_key="v3-legacy-trg-4",
        original_risk_amount=100000,
    )

    assert p._migrate_v3(c) == "APPLIED"
    assert p._migrate_v4(c) == "APPLIED"
    assert p._migrate_v5(c) == "APPLIED"
    assert p._migrate_v6(c) == "APPLIED"
    p.verify_complete_manifest(c)
    c.close()


V3_FAIL_AT_PHASES = ["v3_after_preflight", "v3_after_trigger_created", "v3_after_ledger_write"]


@pytest.mark.parametrize("fail_at", V3_FAIL_AT_PHASES)
def test_v3_injected_failure_rolls_back_completely(tmp_path, fail_at):
    c = open_connection(tmp_path / f"v3_fail_{fail_at}.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)

    with pytest.raises(p.InjectedMigrationFailure):
        p._migrate_v3(c, fail_at=fail_at)

    v3_ledger = c.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version=?", (p.MIGRATION_VERSION_V3,)
    ).fetchone()
    assert v3_ledger is None
    installed_triggers = _trigger_names(c)
    assert p.V3_ENTRY_RESERVATION_POSITIVE_RISK_TRIGGER_NAME not in installed_triggers

    # A subsequent clean call must still succeed -- rollback must not have
    # left the connection or database in a poisoned state.
    result = p._migrate_v3(c)
    assert result == "APPLIED"
    assert p._migrate_v4(c) == "APPLIED"
    assert p._migrate_v5(c) == "APPLIED"
    assert p._migrate_v6(c) == "APPLIED"
    p.verify_complete_manifest(c)
    c.close()


# ---------------------------------------------------------------------------
# phase_7b_v4: typed (INTEGER storage-class)/positive original_risk_amount,
# enforced on both INSERT and UPDATE -- closes phase_7b_v3's two remaining
# gaps without editing phase_7b_v3's own already-pushed DDL/checksum.
# ---------------------------------------------------------------------------


def test_migration_checksum_v4_matches_pinned_value():
    """Regression pin: `MIGRATION_CHECKSUM_V4` must not silently drift."""
    assert (
        p.MIGRATION_CHECKSUM_V4
        == "2a16921e65c1cbc7431a28ba7eda944d2c8a17f425b5125bb85fa48ad1e42e1d"
    )


def test_v4_trigger_names_are_in_expected_active_triggers():
    assert p.V4_ENTRY_RESERVATION_RISK_AMOUNT_INSERT_TRIGGER_NAME in p.EXPECTED_ACTIVE_TRIGGERS
    assert p.V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_NAME in p.EXPECTED_ACTIVE_TRIGGERS


def test_v4_fresh_install_applies_and_installs_triggers(tmp_path):
    c = open_connection(tmp_path / "v4_fresh.sqlite3")
    init_schema(c)
    result = p.migrate_phase7b_schema(c)
    assert result == "APPLIED"
    installed = _trigger_names(c)
    assert p.V4_ENTRY_RESERVATION_RISK_AMOUNT_INSERT_TRIGGER_NAME in installed
    assert p.V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_NAME in installed
    # phase_7b_v3's own trigger must remain untouched, still installed alongside v4's.
    assert p.V3_ENTRY_RESERVATION_POSITIVE_RISK_TRIGGER_NAME in installed
    p.verify_complete_manifest(c)
    c.close()


def test_v4_repeat_invocation_is_verified_noop(conn):
    result = p._migrate_v4(conn)
    assert result == "NOOP_ALREADY_APPLIED"
    p.verify_complete_manifest(conn)


def test_v4_cannot_run_before_v3(tmp_path):
    c = open_connection(tmp_path / "v4_no_v3.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    with pytest.raises(p.Phase7BSchemaVerificationError):
        p._migrate_v4(c)
    c.close()


def test_v4_checksum_drift_against_existing_ledger_row_fails_closed(tmp_path):
    c = open_connection(tmp_path / "v4_drift.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    p._migrate_v4(c)
    c.execute(
        "UPDATE schema_migrations SET migration_checksum = 'deadbeef' WHERE migration_version=?",
        (p.MIGRATION_VERSION_V4,),
    )
    c.commit()
    with pytest.raises(p.MigrationDriftError):
        p._migrate_v4(c)
    c.close()


def test_v4_new_insert_with_real_risk_amount_is_rejected(conn):
    """The exact gap phase_7b_v3 left open: `0.5 > 0` is true, so v3's own
    `NEW.original_risk_amount > 0` INSERT trigger alone would have admitted
    this row; v4's typed guard must reject it."""
    seed_trigger(conn, "v4-trg-real")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
            "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
            "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
            "state, created_at, expires_at) VALUES ('er-v4-real', 'v4-trg-real', 'strat', 'SPY', "
            "6, 2, 2, 100000000, 100000000, 20000, 2000000, 0.5, 'RESERVED', ?, ?)",
            (iso_now(), iso_now()),
        )


def test_v4_new_insert_with_positive_integer_risk_amount_is_accepted(conn):
    seed_trigger(conn, "v4-trg-pos")
    conn.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, created_at, expires_at) VALUES ('er-v4-pos', 'v4-trg-pos', 'strat', 'SPY', "
        "6, 2, 2, 100000000, 100000000, 20000, 2000000, 100000, 'RESERVED', ?, ?)",
        (iso_now(), iso_now()),
    )
    conn.commit()
    row = conn.execute(
        "SELECT original_risk_amount FROM entry_reservations WHERE entry_reservation_id='er-v4-pos'"
    ).fetchone()
    assert row["original_risk_amount"] == 100000


def _seed_valid_entry_reservation(conn, *, entry_reservation_id: str, trigger_key: str) -> None:
    seed_trigger(conn, trigger_key)
    conn.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, created_at, expires_at) VALUES (?, ?, 'strat', 'SPY', 6, 2, 2, 100000000, "
        "100000000, 20000, 2000000, 100000, 'RESERVED', ?, ?)",
        (entry_reservation_id, trigger_key, iso_now(), iso_now()),
    )
    conn.commit()


def test_v4_direct_update_to_zero_is_rejected(conn):
    """Regression for the second phase_7b_v3 gap: no trigger of any kind
    previously guarded a direct `UPDATE ... SET original_risk_amount = ...`
    that does not also touch `validation_revision` in the same statement --
    `trg_entry_reservation_validation_revision_guard` only fires on `UPDATE
    OF validation_revision`, which such a statement never names."""
    _seed_valid_entry_reservation(
        conn, entry_reservation_id="er-v4-upd-zero", trigger_key="v4-trg-upd-1"
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE entry_reservations SET original_risk_amount = 0 "
            "WHERE entry_reservation_id = 'er-v4-upd-zero'"
        )


def test_v4_direct_update_to_negative_is_rejected(conn):
    _seed_valid_entry_reservation(
        conn, entry_reservation_id="er-v4-upd-neg", trigger_key="v4-trg-upd-2"
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE entry_reservations SET original_risk_amount = -1 "
            "WHERE entry_reservation_id = 'er-v4-upd-neg'"
        )


def test_v4_direct_update_to_real_is_rejected(conn):
    _seed_valid_entry_reservation(
        conn, entry_reservation_id="er-v4-upd-real", trigger_key="v4-trg-upd-3"
    )
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE entry_reservations SET original_risk_amount = 0.5 "
            "WHERE entry_reservation_id = 'er-v4-upd-real'"
        )


def test_v4_direct_update_to_positive_integer_is_accepted(conn):
    """The new UPDATE guard enforces only the typed/positive shape, not a
    blanket immutability -- proving it does not over-block a value-shape-
    valid direct UPDATE that touches only this column."""
    _seed_valid_entry_reservation(
        conn, entry_reservation_id="er-v4-upd-ok", trigger_key="v4-trg-upd-4"
    )
    conn.execute(
        "UPDATE entry_reservations SET original_risk_amount = 250000 "
        "WHERE entry_reservation_id = 'er-v4-upd-ok'"
    )
    conn.commit()
    row = conn.execute(
        "SELECT original_risk_amount FROM entry_reservations "
        "WHERE entry_reservation_id='er-v4-upd-ok'"
    ).fetchone()
    assert row["original_risk_amount"] == 250000


def test_v4_preflight_rejects_legacy_real_risk_amount_admitted_through_v3s_weaker_trigger(tmp_path):
    """The realistic legacy scenario v4 exists to close: a database with
    phase_7b_v1/v2/v3 already applied (v3's own preflight and INSERT trigger
    both green-lit this row, since `0.5 > 0` is true) must still be caught
    fail-closed by v4's preflight before v4's own ledger row is written."""
    c = open_connection(tmp_path / "v4_legacy_real.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    seed_trigger(c, "v4-legacy-trg-1")
    c.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, created_at, expires_at) VALUES ('er-v4-legacy-real', 'v4-legacy-trg-1', 'strat', "
        "'SPY', 6, 2, 2, 100000000, 100000000, 20000, 2000000, 0.5, 'RESERVED', ?, ?)",
        (iso_now(), iso_now()),
    )
    c.commit()

    with pytest.raises(p.EntryReservationNonPositiveRiskAmountMigrationError):
        p._migrate_v4(c)

    v4_ledger = c.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version=?", (p.MIGRATION_VERSION_V4,)
    ).fetchone()
    assert v4_ledger is None, "phase_7b_v4 ledger row must not survive a rolled-back migration"
    installed_triggers = _trigger_names(c)
    assert p.V4_ENTRY_RESERVATION_RISK_AMOUNT_INSERT_TRIGGER_NAME not in installed_triggers
    assert p.V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_NAME not in installed_triggers
    c.close()


V4_FAIL_AT_PHASES = [
    "v4_after_preflight",
    "v4_after_insert_trigger_created",
    "v4_after_update_trigger_created",
    "v4_after_ledger_write",
]


@pytest.mark.parametrize("fail_at", V4_FAIL_AT_PHASES)
def test_v4_injected_failure_rolls_back_completely(tmp_path, fail_at):
    c = open_connection(tmp_path / f"v4_fail_{fail_at}.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)

    with pytest.raises(p.InjectedMigrationFailure):
        p._migrate_v4(c, fail_at=fail_at)

    v4_ledger = c.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version=?", (p.MIGRATION_VERSION_V4,)
    ).fetchone()
    assert v4_ledger is None
    installed_triggers = _trigger_names(c)
    assert p.V4_ENTRY_RESERVATION_RISK_AMOUNT_INSERT_TRIGGER_NAME not in installed_triggers
    assert p.V4_ENTRY_RESERVATION_RISK_AMOUNT_UPDATE_TRIGGER_NAME not in installed_triggers

    # A subsequent clean call must still succeed -- rollback must not have
    # left the connection or database in a poisoned state.
    result = p._migrate_v4(c)
    assert result == "APPLIED"
    assert p._migrate_v5(c) == "APPLIED"
    assert p._migrate_v6(c) == "APPLIED"
    p.verify_complete_manifest(c)
    c.close()


def test_v4_replay_across_process_boundary_converges_on_same_ledger(tmp_path):
    """Simulates a real restart mid-upgrade: apply v1-v3 in one connection,
    close it, reopen a fresh connection against the same file, and finish
    with v4 -- proving migrate_phase7b_schema() is safely re-entrant/replay-
    safe across a genuine connection boundary, not merely within one
    long-lived Python object."""
    db_path = tmp_path / "v4_replay.sqlite3"
    c1 = open_connection(db_path)
    init_schema(c1)
    p._migrate_v1(c1)
    p._migrate_v2(c1)
    p._migrate_v3(c1)
    c1.close()

    c2 = open_connection(db_path)
    result = p.migrate_phase7b_schema(c2)
    assert result == "APPLIED"
    p.verify_complete_manifest(c2)
    ledger = {
        row["migration_version"]: row["migration_checksum"]
        for row in c2.execute("SELECT migration_version, migration_checksum FROM schema_migrations")
    }
    assert ledger[p.MIGRATION_VERSION_V4] == p.MIGRATION_CHECKSUM_V4
    c2.close()

    # A third connection replaying the now-fully-applied migration set must
    # be a pure no-op end to end.
    c3 = open_connection(db_path)
    assert p.migrate_phase7b_schema(c3) == "NOOP_ALREADY_APPLIED"
    p.verify_complete_manifest(c3)
    c3.close()


# ---------------------------------------------------------------------------
# Optimization-safety: schema verification must not depend on `assert`,
# which `python -O` strips. Runs the production module under `-O` in a
# subprocess (rather than reimplementing its verification logic here) to
# prove `verify_complete_manifest` and `verify_shared_table_columns` still
# fail closed with `Phase7BSchemaVerificationError` when __debug__ is False.
# ---------------------------------------------------------------------------

_OPTIMIZED_SUBPROCESS_SCRIPT = textwrap.dedent("""
    import sys
    import tempfile
    from pathlib import Path

    if __debug__:
        print("FAIL: __debug__ is True; -O was not honored", file=sys.stderr)
        sys.exit(1)

    from tradebot.core.sqlite_util import open_connection
    from tradebot.execution.admission import phase7b_schema as p
    from tradebot.execution.admission.schema import init_schema

    # --- verify_complete_manifest: dropped governing trigger must still be caught ---
    manifest_dir = Path(tempfile.mkdtemp())
    conn = open_connection(manifest_dir / "manifest.sqlite3")
    init_schema(conn)
    result = p.migrate_phase7b_schema(conn)
    if result != "APPLIED":
        print(f"FAIL: unexpected migration result {result!r}", file=sys.stderr)
        sys.exit(2)

    conn.execute("DROP TRIGGER trg_attempt_insert_shape")

    try:
        p.verify_complete_manifest(conn)
    except p.Phase7BSchemaVerificationError:
        pass
    else:
        print(
            "FAIL: verify_complete_manifest did not raise with "
            "trg_attempt_insert_shape dropped",
            file=sys.stderr,
        )
        sys.exit(3)
    conn.close()

    # --- verify_shared_table_columns: missing shared column must still be caught ---
    shared_dir = Path(tempfile.mkdtemp())
    conn2 = open_connection(shared_dir / "shared_columns.sqlite3")
    conn2.execute("CREATE TABLE entry_reservations (entry_reservation_id TEXT PRIMARY KEY)")
    conn2.execute("CREATE TABLE close_reservations (close_reservation_id TEXT PRIMARY KEY)")
    conn2.execute("CREATE TABLE position_episodes (position_episode_id TEXT PRIMARY KEY)")

    try:
        p.verify_shared_table_columns(conn2)
    except p.Phase7BSchemaVerificationError:
        pass
    else:
        print(
            "FAIL: verify_shared_table_columns did not raise on an incomplete table",
            file=sys.stderr,
        )
        sys.exit(4)
    conn2.close()

    print("OK")
    sys.exit(0)
    """)


def test_schema_verification_is_optimization_safe_under_python_dash_o(tmp_path):
    """Regression for B1: production safety checks in phase7b_schema must
    not rely on `assert`, which `python -O` compiles out (__debug__ is
    False). Runs the production module in a real -O subprocess rather than
    copying its verification logic into this test."""
    script_path = tmp_path / "phase7b_optimized_regression.py"
    script_path.write_text(_OPTIMIZED_SUBPROCESS_SCRIPT, encoding="utf-8")

    result = subprocess.run(
        [sys.executable, "-O", str(script_path)],
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, (
        "optimized (-O) subprocess regression failed "
        f"(exit code {result.returncode}):\n"
        f"--- stdout ---\n{result.stdout}\n"
        f"--- stderr ---\n{result.stderr}"
    )
    assert "OK" in result.stdout


# ---------------------------------------------------------------------------
# phase_7b_v5 (additive): a resolved OTO stop-loss child's own close
# reservation may be admitted as `protective_stop` without a
# `hold_safety_authorizations` row, and may have its expected client-order
# identity assigned via a new `oto_child_v1` scheme -- but only when the
# parent entry, originating CPA (state `CONVERTED`), OPEN episode, expected
# child, resolved child, and child order all agree on symbol/strategy/scale/
# quantity. phase_7b_v1-v4 DDL/checksums are pinned byte-for-byte unchanged.
# ---------------------------------------------------------------------------

PINNED_V1 = "2e00064fc0ad97f4eb133b530ca785a45bceb9bbccaca899273e72276fe42435"
PINNED_V2 = "5a9524d37a0dbc57612f5328c6588b5409a412226c1c6a2410ecbd1b7f84798c"
PINNED_V3 = "b1932030c0b4fc644abe3dbfb5a774daf4cf8022f090fb2fedff06cbe46d2d32"
PINNED_V4 = "2a16921e65c1cbc7431a28ba7eda944d2c8a17f425b5125bb85fa48ad1e42e1d"


def test_phase7b_v5_extends_close_identity_without_changing_v1_to_v4():
    assert p.MIGRATION_CHECKSUM == PINNED_V1
    assert p.MIGRATION_CHECKSUM_V2 == PINNED_V2
    assert p.MIGRATION_CHECKSUM_V3 == PINNED_V3
    assert p.MIGRATION_CHECKSUM_V4 == PINNED_V4
    assert p.MIGRATION_VERSION_V5 == "phase_7b_v5"


def test_migration_checksum_v5_matches_pinned_value():
    """Regression pin: `MIGRATION_CHECKSUM_V5` must not silently drift.

    Task 2 fix round 2 additively strengthened both v5 OTO trigger branches
    (parent-order/fill/episode-linkage re-derivation, entry-reservation fill
    coherence, CPA authorized-vs-converted distinction, canonical broker-id
    character set), which deliberately changes this checksum -- the same
    kind of intentional, reviewed bump round 1 made to this same pin.
    """
    assert (
        p.MIGRATION_CHECKSUM_V5
        == "e5d9d381c26b8cae6a96214214fb0c9359412a69a12cea89ee64a34f2e4745a3"
    )


def test_v5_replaced_trigger_names_are_exactly_the_two_rebuilt_triggers():
    assert p.V5_REPLACED_TRIGGER_NAMES == {
        "trg_close_reservation_insert_shape",
        "trg_close_reservation_expected_client_order_id_assignment",
    }


def test_v5_fresh_install_applies_and_installs_triggers(tmp_path):
    c = open_connection(tmp_path / "v5_fresh.sqlite3")
    init_schema(c)
    result = p.migrate_phase7b_schema(c)
    assert result == "APPLIED"
    installed = _trigger_names(c)
    assert p.V5_REPLACED_TRIGGER_NAMES <= installed
    p.verify_complete_manifest(c)
    c.close()


def test_v5_repeat_invocation_is_verified_noop(conn):
    result = p._migrate_v5(conn)
    assert result == "NOOP_ALREADY_APPLIED"
    p.verify_complete_manifest(conn)


def _migrate_phase7d_through_v6(conn: sqlite3.Connection) -> None:
    assert phase7d.migrate_phase7d_schema(conn) == "APPLIED"
    assert phase7d.migrate_phase7d_schema_v2(conn) == "APPLIED"
    assert phase7d.migrate_phase7d_schema_v3(conn) == "APPLIED"
    assert phase7d.migrate_phase7d_schema_v4(conn) == "APPLIED"
    assert phase7d.migrate_phase7d_schema_v5(conn) == "APPLIED"
    assert phase7d.migrate_phase7d_schema_v6(conn) == "APPLIED"


def _migrate_complete_phase7d(conn: sqlite3.Connection) -> None:
    _migrate_phase7d_through_v6(conn)
    assert phase7d.migrate_phase7d_schema_v7(conn) == "APPLIED"


def _open_phase7b_v4_database(path: Path) -> sqlite3.Connection:
    conn = open_connection(path)
    init_schema(conn)
    assert p._migrate_v1(conn) == "APPLIED"
    assert p._migrate_v2(conn) == "APPLIED"
    assert p._migrate_v3(conn) == "APPLIED"
    assert p._migrate_v4(conn) == "APPLIED"
    return conn


@pytest.mark.parametrize(
    "delete_transfer_ledgers",
    [False, True],
    ids=["transfer-ledgers-present", "only-v2-v6-ledgers-remain"],
)
def test_v5_first_apply_rejects_forged_phase7d_v7_successor_and_rolls_back(
    tmp_path, delete_transfer_ledgers
):
    conn = _open_phase7b_v4_database(tmp_path / "v5_first_apply_forged_v7.sqlite3")
    _migrate_complete_phase7d(conn)
    conn.execute("DROP TRIGGER trg_hold_state_transition")
    conn.execute(
        "CREATE TRIGGER trg_hold_state_transition "
        "BEFORE UPDATE OF state ON trigger_integrity_holds "
        "BEGIN SELECT 1; END"
    )
    forged_v7_fingerprint = phase7d.compute_owned_schema_fingerprint_v7(conn)
    conn.execute(
        "UPDATE schema_migrations SET schema_fingerprint=? WHERE migration_version=?",
        (forged_v7_fingerprint, phase7d.MIGRATION_VERSION_V7),
    )
    if delete_transfer_ledgers:
        conn.execute(
            "DELETE FROM schema_migrations WHERE migration_version IN (?, ?)",
            (phase7d.MIGRATION_VERSION, phase7d.MIGRATION_VERSION_V7),
        )
    conn.commit()

    if not delete_transfer_ledgers:
        assert phase7d.migrate_phase7d_schema_v7(conn) == "NOOP"
    else:
        remaining_phase7d_versions = {
            row["migration_version"]
            for row in conn.execute(
                "SELECT migration_version FROM schema_migrations "
                "WHERE migration_version LIKE 'phase_7d_v%'"
            )
        }
        assert remaining_phase7d_versions == {
            "phase_7d_v2",
            "phase_7d_v3",
            "phase_7d_v4",
            "phase_7d_v5",
            "phase_7d_v6",
        }
    before_schema = [
        tuple(row)
        for row in conn.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        )
    ]
    before_ledgers = [
        tuple(row)
        for row in conn.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ]

    with pytest.raises(p.MigrationDriftError):
        p._migrate_v5(conn)

    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    assert [
        tuple(row)
        for row in conn.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        )
    ] == before_schema
    assert [
        tuple(row)
        for row in conn.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ] == before_ledgers
    assert (
        conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
            (p.MIGRATION_VERSION_V5,),
        ).fetchone()
        is None
    )
    conn.close()


def test_v5_first_apply_accepts_exact_phase7d_v7_handoff(tmp_path):
    conn = _open_phase7b_v4_database(tmp_path / "v5_first_apply_exact_v7.sqlite3")
    _migrate_complete_phase7d(conn)

    assert p._migrate_v5(conn) == "APPLIED"
    v5_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (p.MIGRATION_VERSION_V5,),
    ).fetchone()
    assert v5_row["migration_checksum"] == p.MIGRATION_CHECKSUM_V5
    assert v5_row["schema_fingerprint"] == p.compute_owned_schema_fingerprint(conn)
    assert p._migrate_v5(conn) == "NOOP_ALREADY_APPLIED"
    conn.close()


@pytest.mark.parametrize("phase7d_state", ["v1_only", "v7_only"])
def test_v5_first_apply_rejects_partial_phase7d_handoff_ledgers(tmp_path, phase7d_state):
    conn = _open_phase7b_v4_database(tmp_path / f"v5_partial_{phase7d_state}.sqlite3")
    if phase7d_state == "v1_only":
        _migrate_phase7d_through_v6(conn)
    else:
        _migrate_complete_phase7d(conn)
        conn.execute(
            "DELETE FROM schema_migrations WHERE migration_version=?",
            (phase7d.MIGRATION_VERSION,),
        )
        conn.commit()

    before_ledgers = [
        tuple(row)
        for row in conn.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ]
    with pytest.raises(p.MigrationDriftError):
        p._migrate_v5(conn)

    assert [
        tuple(row)
        for row in conn.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ] == before_ledgers
    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    conn.close()


def test_v5_repeat_rejects_weakened_phase7d_v1_to_v6_successor(conn):
    _migrate_phase7d_through_v6(conn)

    with pytest.raises(p.MigrationDriftError):
        p.migrate_phase7b_schema(conn)


def test_v5_repeat_after_complete_phase7d_is_verified_noop(conn):
    _migrate_complete_phase7d(conn)

    assert p.migrate_phase7b_schema(conn) == "NOOP_ALREADY_APPLIED"


def test_v5_repeat_after_phase7d_rejects_post_successor_schema_drift(conn):
    _migrate_complete_phase7d(conn)
    conn.execute("DROP TRIGGER trg_attempt_insert_shape")
    conn.commit()

    with pytest.raises(p.MigrationDriftError):
        p.migrate_phase7b_schema(conn)


@pytest.mark.parametrize(
    "tamper_sql",
    [
        "UPDATE schema_migrations SET migration_checksum = 'forged' "
        "WHERE migration_version = 'phase_7d_v1'",
        "UPDATE schema_migrations SET schema_fingerprint = 'forged' "
        "WHERE migration_version = 'phase_7d_v1'",
        "DELETE FROM schema_migrations WHERE migration_version = 'phase_7d_v1'",
        "UPDATE schema_migrations SET migration_checksum = 'forged' "
        "WHERE migration_version = 'phase_7d_v7'",
        "UPDATE schema_migrations SET schema_fingerprint = 'forged' "
        "WHERE migration_version = 'phase_7d_v7'",
        "DELETE FROM schema_migrations WHERE migration_version = 'phase_7d_v7'",
    ],
)
def test_v5_repeat_after_phase7d_rejects_forged_successor_ledger(conn, tamper_sql):
    _migrate_complete_phase7d(conn)
    conn.execute(tamper_sql)
    conn.commit()

    with pytest.raises(p.MigrationDriftError):
        p.migrate_phase7b_schema(conn)


def test_v5_repeat_rejects_coordinated_phase7d_schema_and_ledger_forgery(conn):
    _migrate_complete_phase7d(conn)
    conn.execute("DROP TRIGGER trg_daily_baseline_events_sequential")
    conn.execute(
        "CREATE TRIGGER trg_daily_baseline_events_sequential "
        "BEFORE INSERT ON daily_baseline_events BEGIN SELECT 1; END"
    )
    forged_live_fingerprint = phase7d.compute_owned_schema_fingerprint(conn)
    conn.execute(
        "UPDATE schema_migrations SET schema_fingerprint=? WHERE migration_version=?",
        (forged_live_fingerprint, phase7d.MIGRATION_VERSION),
    )
    conn.commit()

    with pytest.raises(p.MigrationDriftError):
        p.migrate_phase7b_schema(conn)


def test_v5_cannot_run_before_v4(tmp_path):
    c = open_connection(tmp_path / "v5_no_v4.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    with pytest.raises(p.Phase7BSchemaVerificationError):
        p._migrate_v5(c)
    c.close()


def test_v5_checksum_drift_against_existing_ledger_row_fails_closed(tmp_path):
    c = open_connection(tmp_path / "v5_drift.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    p._migrate_v4(c)
    p._migrate_v5(c)
    c.execute(
        "UPDATE schema_migrations SET migration_checksum = 'deadbeef' WHERE migration_version=?",
        (p.MIGRATION_VERSION_V5,),
    )
    c.commit()
    with pytest.raises(p.MigrationDriftError):
        p._migrate_v5(c)
    c.close()


def test_v5_fingerprint_drift_after_checksum_matches_fails_closed(tmp_path):
    """`_verify_v5_noop` must check the owned-schema fingerprint in addition
    to the checksum: a matching checksum with a drifted installed schema
    (e.g. an owned trigger mutated out-of-band after v5 applied) must still
    fail closed, exactly like a checksum mismatch does."""
    c = open_connection(tmp_path / "v5_fp_drift.sqlite3")
    init_schema(c)
    result = p.migrate_phase7b_schema(c)
    assert result == "APPLIED"
    c.execute(
        "UPDATE schema_migrations SET schema_fingerprint = 'deadbeef' WHERE migration_version=?",
        (p.MIGRATION_VERSION_V5,),
    )
    c.commit()
    with pytest.raises(p.MigrationDriftError):
        p._migrate_v5(c)
    c.close()


def test_v5_noop_rejects_any_owned_schema_fingerprint_drift(tmp_path):
    c = open_connection(tmp_path / "v5_owned_fp_drift.sqlite3")
    init_schema(c)
    assert p.migrate_phase7b_schema(c) == "APPLIED"
    c.execute("DROP TRIGGER trg_hold_insert_shape")
    c.execute(
        "CREATE TRIGGER trg_hold_insert_shape BEFORE INSERT ON trigger_integrity_holds "
        "WHEN NEW.state != 'ACTIVE' BEGIN SELECT RAISE(ABORT, 'mutated for test'); END"
    )
    c.commit()

    with pytest.raises(p.MigrationDriftError):
        p._migrate_v5(c)
    c.close()


def test_v5_repeat_genuine_fresh_v5_noop_positive_control(tmp_path):
    """Positive control for the coordinated-forgery regression below: an
    untampered, genuine fresh v1-v5 install must still verify as a true
    no-op replay -- the remediation below must not make honest replay
    fail closed."""
    c = open_connection(tmp_path / "v5_genuine_fresh_noop.sqlite3")
    init_schema(c)
    assert p.migrate_phase7b_schema(c) == "APPLIED"
    assert p._migrate_v5(c) == "NOOP_ALREADY_APPLIED"
    p.verify_complete_manifest(c)
    c.close()


def test_v5_repeat_rejects_coordinated_v5_owned_schema_and_ledger_forgery(tmp_path):
    """Independent-review IMPORTANT 2 regression: `_verify_v5_noop` must not
    treat a matching ledger-vs-live `phase_7b_v5` fingerprint comparison
    alone as proof of a genuine no-op. A coordinated attacker/corruption
    that both weakens a v5-owned trigger (`trg_hold_insert_shape`, present
    since `phase_7b_v1` and still owned at v5) and forges the `phase_7b_v5`
    ledger row's `schema_fingerprint` to match the new live (weakened)
    aggregate makes the ledger-vs-live comparison trivially match -- both
    sides are attacker-controlled. Unlike the Phase 7D v1/v7 successor
    fingerprints (`_PHASE7D_V1_OWNED_SCHEMA_FINGERPRINT`,
    `_PHASE7D_V7_OWNED_SCHEMA_FINGERPRINT`), historical fresh-v5 previously
    had no immutable, independently pinned owned-schema fingerprint to
    check the live aggregate against, so this coordinated forgery replayed
    as `NOOP_ALREADY_APPLIED` with the weakened trigger left standing.
    Must raise `MigrationDriftError` with zero mutation to installed schema
    or `schema_migrations`."""
    c = open_connection(tmp_path / "v5_coordinated_forgery.sqlite3")
    init_schema(c)
    assert p.migrate_phase7b_schema(c) == "APPLIED"

    c.execute("DROP TRIGGER trg_hold_insert_shape")
    c.execute(
        "CREATE TRIGGER trg_hold_insert_shape BEFORE INSERT ON trigger_integrity_holds "
        "WHEN NEW.state != 'ACTIVE' BEGIN SELECT RAISE(ABORT, 'mutated for test'); END"
    )
    forged_live_fingerprint = p.compute_owned_schema_fingerprint(c)
    c.execute(
        "UPDATE schema_migrations SET schema_fingerprint=? WHERE migration_version=?",
        (forged_live_fingerprint, p.MIGRATION_VERSION_V5),
    )
    c.commit()

    before_schema = [
        tuple(row)
        for row in c.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        )
    ]
    before_ledgers = [
        tuple(row)
        for row in c.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ]

    with pytest.raises(p.MigrationDriftError):
        p._migrate_v5(c)

    assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    assert [
        tuple(row)
        for row in c.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        )
    ] == before_schema
    assert [
        tuple(row)
        for row in c.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ] == before_ledgers
    c.close()


def test_v5_rebuild_preserves_existing_safety_authorized_close_reservation_row(tmp_path):
    """The close_reservations table rebuild (SQLite cannot add a CHECK
    constraint via ALTER TABLE) must carry a real existing row -- including
    one whose identity was already assigned under the pre-existing
    `safety_authorization_v1` scheme -- through byte-for-byte."""
    c = open_connection(tmp_path / "v5_preserve.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    auth_id, episode_id = _seed_authorized_safety_row(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    p._migrate_v4(c)

    cr_id = new_id("cr")
    trigger_key = "trg-hsa-storage-class"
    c.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
        "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
        "created_at, expires_at, safety_authorization_id) "
        "VALUES (?, ?, ?, 'protective_stop', 'spy_mean_reversion', 'SPY', 6, 2, "
        "100000000, 100000000, 100000000, 'RESERVED', ?, ?, ?)",
        (cr_id, trigger_key, episode_id, iso_now(), iso_now(), auth_id),
    )
    c.execute(
        "UPDATE close_reservations SET expected_client_order_id='tbsafe-storage-class', "
        "client_order_id_scheme='safety_authorization_v1', client_order_id_scheme_version=1, "
        "identity_source_type='safety_authorization', identity_source_id=? "
        "WHERE close_reservation_id=?",
        (auth_id, cr_id),
    )
    c.commit()

    pre_row = dict(
        c.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id=?", (cr_id,)
        ).fetchone()
    )

    result = p._migrate_v5(c)
    assert result == "APPLIED"

    post_row = dict(
        c.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id=?", (cr_id,)
        ).fetchone()
    )
    assert post_row == pre_row
    assert p._migrate_v6(c) == "APPLIED"
    p.verify_complete_manifest(c)
    c.close()


def test_v5_sequential_upgrade_converges_with_fresh_install(tmp_path):
    seq_path = tmp_path / "v5_seq.sqlite3"
    c1 = open_connection(seq_path)
    init_schema(c1)
    p._migrate_v1(c1)
    p._migrate_v2(c1)
    p._migrate_v3(c1)
    p._migrate_v4(c1)
    c1.close()

    c2 = open_connection(seq_path)
    result = p.migrate_phase7b_schema(c2)
    assert result == "APPLIED"
    p.verify_complete_manifest(c2)
    seq_ledger = {
        row["migration_version"]: row["migration_checksum"]
        for row in c2.execute("SELECT migration_version, migration_checksum FROM schema_migrations")
    }
    seq_fingerprint = p.compute_owned_schema_fingerprint(c2)
    c2.close()

    fresh_path = tmp_path / "v5_fresh_cmp.sqlite3"
    c3 = open_connection(fresh_path)
    init_schema(c3)
    result = p.migrate_phase7b_schema(c3)
    assert result == "APPLIED"
    p.verify_complete_manifest(c3)
    fresh_ledger = {
        row["migration_version"]: row["migration_checksum"]
        for row in c3.execute("SELECT migration_version, migration_checksum FROM schema_migrations")
    }
    fresh_fingerprint = p.compute_owned_schema_fingerprint(c3)
    c3.close()

    assert seq_ledger == fresh_ledger
    assert seq_ledger[p.MIGRATION_VERSION_V5] == p.MIGRATION_CHECKSUM_V5
    assert seq_fingerprint == fresh_fingerprint

    c4 = open_connection(seq_path)
    assert p.migrate_phase7b_schema(c4) == "NOOP_ALREADY_APPLIED"
    p.verify_complete_manifest(c4)
    c4.close()


V5_FAIL_AT_PHASES = [
    "v5_after_preflight",
    "v5_after_table_rebuild_create",
    "v5_after_data_copy",
    "v5_after_table_swap",
    "v5_after_unchanged_triggers_recreated",
    "v5_after_insert_shape_trigger_installed",
    "v5_after_identity_assignment_trigger_installed",
    "v5_after_ledger_write",
]


@pytest.mark.parametrize("fail_at", V5_FAIL_AT_PHASES)
def test_v5_injected_failure_rolls_back_completely(tmp_path, fail_at):
    c = open_connection(tmp_path / f"v5_fail_{fail_at}.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    p._migrate_v4(c)

    # A real existing row (Task 2 fix round 1: "representative rows for
    # every failure") -- the rebuild-in-progress must never lose or alter
    # it, whichever phase the injected failure lands in. Reuses the exact
    # `_seed_authorized_safety_row` fixture pattern (and its own already-
    # inserted `trg-hsa-storage-class` trigger row) that `test_v5_rebuild_
    # preserves_existing_safety_authorized_close_reservation_row` uses.
    auth_id, episode_id = _seed_authorized_safety_row(c)
    cr_id = new_id("cr")
    trigger_key = "trg-hsa-storage-class"
    c.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
        "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
        "created_at, expires_at, safety_authorization_id) "
        "VALUES (?, ?, ?, 'protective_stop', 'spy_mean_reversion', 'SPY', 6, 2, "
        "100000000, 100000000, 100000000, 'RESERVED', ?, ?, ?)",
        (cr_id, trigger_key, episode_id, iso_now(), iso_now(), auth_id),
    )
    c.commit()

    pre_fk_violations = c.execute("PRAGMA foreign_key_check").fetchall()
    pre_v4_fingerprint = p.compute_owned_schema_fingerprint(c)
    pre_trigger_names = _trigger_names(c)
    pre_representative_row = dict(
        c.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id=?", (cr_id,)
        ).fetchone()
    )
    pre_hsa_row = dict(
        c.execute(
            "SELECT * FROM hold_safety_authorizations WHERE safety_authorization_id=?",
            (auth_id,),
        ).fetchone()
    )

    with pytest.raises(p.InjectedMigrationFailure):
        p._migrate_v5(c, fail_at=fail_at)

    assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1

    tables = {r["name"] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "close_reservations" in tables
    assert "close_reservations_v5next" not in tables

    post_v4_fingerprint = p.compute_owned_schema_fingerprint(c)
    assert post_v4_fingerprint == pre_v4_fingerprint, (
        f"owned-schema fingerprint must be identical immediately after a rolled-back "
        f"phase_7b_v5 attempt ({fail_at}) as it was immediately before"
    )
    post_trigger_names = _trigger_names(c)
    assert post_trigger_names == pre_trigger_names, (
        f"installed trigger set must be identical immediately after a rolled-back "
        f"phase_7b_v5 attempt ({fail_at}) as it was immediately before"
    )
    post_representative_row = dict(
        c.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id=?", (cr_id,)
        ).fetchone()
    )
    assert post_representative_row == pre_representative_row, (
        f"a real existing close_reservations row must survive a rolled-back "
        f"phase_7b_v5 attempt ({fail_at}) byte-for-byte"
    )
    post_hsa_row = dict(
        c.execute(
            "SELECT * FROM hold_safety_authorizations WHERE safety_authorization_id=?",
            (auth_id,),
        ).fetchone()
    )
    assert post_hsa_row == pre_hsa_row, (
        f"a real existing hold_safety_authorizations row must survive a rolled-back "
        f"phase_7b_v5 attempt ({fail_at}) byte-for-byte"
    )

    v5_ledger = c.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version=?", (p.MIGRATION_VERSION_V5,)
    ).fetchone()
    assert v5_ledger is None, "phase_7b_v5 ledger row must not survive a rolled-back migration"

    v4_ledger = c.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
        (p.MIGRATION_VERSION_V4,),
    ).fetchone()
    assert v4_ledger["migration_checksum"] == p.MIGRATION_CHECKSUM_V4, (
        "a rolled-back phase_7b_v5 attempt must never disturb the already-applied phase_7b_v4 "
        "ledger row"
    )

    post_fk_violations = c.execute("PRAGMA foreign_key_check").fetchall()
    assert (
        post_fk_violations == pre_fk_violations
    ), "FK violation set must be unchanged after rollback"

    result = p._migrate_v5(c)
    assert result == "APPLIED"
    assert p._migrate_v6(c) == "APPLIED"
    p.verify_complete_manifest(c)
    c.close()


# ---------------------------------------------------------------------------
# phase_7b_v6 (additive) -- closes the multi-fill trigger dependency gap:
# removes only the two opening_f-vs-parent_o equality predicates from
# trg_close_reservation_insert_shape and trg_close_reservation_expected_
# client_order_id_assignment, so a genuine multi-fill parent (whose opening
# fill is only its first fill, not its aggregate) is no longer rejected at
# the trigger layer -- the sole exact-aggregation authority remains
# OtoProtectionLifecycleStore.materialize_from_entry_fill's own writer.
# phase_7b_v1-v5 DDL/checksums/pins are untouched; Phase 7D's six hold
# triggers/checksums/fingerprints are untouched (Phase 7D never touches
# either v6-replaced trigger).
# ---------------------------------------------------------------------------


def test_migration_checksum_v6_matches_pinned_value():
    """Regression pin: `MIGRATION_CHECKSUM_V6` must not silently drift."""
    assert (
        p.MIGRATION_CHECKSUM_V6
        == "454cd92656a9ad993bb065afe63778b4393d08556df574f29790f85713c6c5b7"
    )


def test_v6_does_not_mutate_v5_constants():
    """Deriving v6 from v5's exact constants must never mutate them."""
    assert "AND opening_f.quantity = parent_o.filled_quantity" in p.V5_INSERT_SHAPE_TRIGGER_DDL
    assert "AND opening_f.price = parent_o.filled_avg_price" in p.V5_INSERT_SHAPE_TRIGGER_DDL
    assert (
        "AND opening_f.quantity = parent_o.filled_quantity" in p.V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL
    )
    assert "AND opening_f.price = parent_o.filled_avg_price" in p.V5_IDENTITY_ASSIGNMENT_TRIGGER_DDL


def test_v6_removes_only_the_two_opening_fill_equality_predicates():
    """V6's two trigger bodies must differ from v5's only by the removal of
    the two named equality predicates -- every other line (joins, BUY/
    symbol, positive/finite scalar checks, parent/order/entry/CPA/episode/
    child/hold/live/coverage, and every identity-only predicate) must
    survive byte-for-byte."""
    assert "AND opening_f.quantity = parent_o.filled_quantity" not in p.V6_INSERT_SHAPE_TRIGGER_DDL
    assert "AND opening_f.price = parent_o.filled_avg_price" not in p.V6_INSERT_SHAPE_TRIGGER_DDL
    assert (
        "AND opening_f.quantity = parent_o.filled_quantity"
        not in p.V6_IDENTITY_ASSIGNMENT_TRIGGER_DDL
    )
    assert (
        "AND opening_f.price = parent_o.filled_avg_price"
        not in p.V6_IDENTITY_ASSIGNMENT_TRIGGER_DDL
    )
    # Retained predicates: positive/finite typed scalar checks on the same
    # two columns, and the trigger name itself, must remain untouched.
    assert "typeof(opening_f.quantity) IN ('integer','real')" in p.V6_INSERT_SHAPE_TRIGGER_DDL
    assert (
        "opening_f.quantity > 0 AND opening_f.quantity < 1.0e308" in p.V6_INSERT_SHAPE_TRIGGER_DDL
    )
    assert "typeof(opening_f.price) IN ('integer','real')" in p.V6_INSERT_SHAPE_TRIGGER_DDL
    assert "opening_f.price > 0 AND opening_f.price < 1.0e308" in p.V6_INSERT_SHAPE_TRIGGER_DDL
    assert "CREATE TRIGGER trg_close_reservation_insert_shape" in p.V6_INSERT_SHAPE_TRIGGER_DDL
    assert (
        "CREATE TRIGGER trg_close_reservation_expected_client_order_id_assignment"
        in p.V6_IDENTITY_ASSIGNMENT_TRIGGER_DDL
    )
    # Reconstructing v5's body by re-inserting the two removed lines back
    # into v6's body must reproduce v5's body exactly -- proving the diff
    # really is only those two lines, nothing else drifted.
    reconstructed_insert_shape = p.V6_INSERT_SHAPE_TRIGGER_DDL.replace(
        "               AND typeof(opening_f.quantity) IN ('integer','real')\n"
        "               AND opening_f.quantity > 0 AND opening_f.quantity < 1.0e308\n"
        "               AND typeof(opening_f.price) IN ('integer','real')\n",
        "               AND typeof(opening_f.quantity) IN ('integer','real')\n"
        "               AND opening_f.quantity > 0 AND opening_f.quantity < 1.0e308\n"
        "               AND opening_f.quantity = parent_o.filled_quantity\n"
        "               AND typeof(opening_f.price) IN ('integer','real')\n",
    ).replace(
        "               AND opening_f.price > 0 AND opening_f.price < 1.0e308\n",
        "               AND opening_f.price > 0 AND opening_f.price < 1.0e308\n"
        "               AND opening_f.price = parent_o.filled_avg_price\n",
    )
    assert reconstructed_insert_shape == p.V5_INSERT_SHAPE_TRIGGER_DDL


def test_v6_replaced_trigger_names_are_exactly_the_two_rebuilt_triggers():
    assert p.V6_REPLACED_TRIGGER_NAMES == {
        "trg_close_reservation_insert_shape",
        "trg_close_reservation_expected_client_order_id_assignment",
    }
    assert p.V6_REPLACED_TRIGGER_NAMES == p.V5_REPLACED_TRIGGER_NAMES


def test_v6_fresh_install_applies_and_installs_triggers(tmp_path):
    c = open_connection(tmp_path / "v6_fresh.sqlite3")
    init_schema(c)
    result = p.migrate_phase7b_schema(c)
    assert result == "APPLIED"
    installed = _trigger_names(c)
    assert p.V6_REPLACED_TRIGGER_NAMES <= installed
    p.verify_complete_manifest(c)
    row = c.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (p.MIGRATION_VERSION_V6,),
    ).fetchone()
    assert row["migration_checksum"] == p.MIGRATION_CHECKSUM_V6
    assert row["schema_fingerprint"] == p.compute_owned_schema_fingerprint_v6(c)
    c.close()


def test_v6_repeat_invocation_is_verified_noop(conn):
    result = p._migrate_v6(conn)
    assert result == "NOOP_ALREADY_APPLIED"
    p.verify_complete_manifest(conn)


def test_v6_repeat_genuine_fresh_noop_positive_control(tmp_path):
    c = open_connection(tmp_path / "v6_genuine_fresh_noop.sqlite3")
    init_schema(c)
    assert p.migrate_phase7b_schema(c) == "APPLIED"
    assert p._migrate_v6(c) == "NOOP_ALREADY_APPLIED"
    p.verify_complete_manifest(c)
    c.close()


def test_v6_cannot_run_before_v5(tmp_path):
    c = open_connection(tmp_path / "v6_no_v5.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    p._migrate_v4(c)
    with pytest.raises(p.Phase7BSchemaVerificationError):
        p._migrate_v6(c)
    c.close()


def test_v6_checksum_drift_against_existing_ledger_row_fails_closed(conn):
    conn.execute(
        "UPDATE schema_migrations SET migration_checksum = 'deadbeef' WHERE migration_version=?",
        (p.MIGRATION_VERSION_V6,),
    )
    conn.commit()
    with pytest.raises(p.MigrationDriftError):
        p._migrate_v6(conn)


def test_v6_fingerprint_drift_after_checksum_matches_fails_closed(conn):
    conn.execute(
        "UPDATE schema_migrations SET schema_fingerprint = 'deadbeef' WHERE migration_version=?",
        (p.MIGRATION_VERSION_V6,),
    )
    conn.commit()
    with pytest.raises(p.MigrationDriftError):
        p._migrate_v6(conn)


def test_v6_noop_rejects_owned_schema_fingerprint_drift(conn):
    conn.execute("DROP TRIGGER trg_close_reservation_insert_shape")
    conn.execute(
        "CREATE TRIGGER trg_close_reservation_insert_shape "
        "BEFORE INSERT ON close_reservations BEGIN SELECT 1; END"
    )
    conn.commit()
    with pytest.raises(p.MigrationDriftError):
        p._migrate_v6(conn)


def test_v6_repeat_rejects_coordinated_owned_schema_and_ledger_forgery(tmp_path):
    """Mirrors `test_v5_repeat_rejects_coordinated_v5_owned_schema_and_
    ledger_forgery`: a coordinated attacker/corruption that both weakens a
    v6-owned trigger and forges the `phase_7b_v6` ledger row's `schema_
    fingerprint` to match the new live (weakened) narrow fingerprint must
    still raise `MigrationDriftError`, never replay as a genuine no-op,
    because the live narrow fingerprint is checked against the immutable
    `_PHASE7B_V6_NARROW_OWNED_SCHEMA_FINGERPRINT` pin, not merely against
    the ledger's own (attacker-controlled) stored value."""
    c = open_connection(tmp_path / "v6_coordinated_forgery.sqlite3")
    init_schema(c)
    assert p.migrate_phase7b_schema(c) == "APPLIED"

    c.execute("DROP TRIGGER trg_close_reservation_insert_shape")
    c.execute(
        "CREATE TRIGGER trg_close_reservation_insert_shape "
        "BEFORE INSERT ON close_reservations BEGIN SELECT 1; END"
    )
    forged_live_fingerprint = p.compute_owned_schema_fingerprint_v6(c)
    c.execute(
        "UPDATE schema_migrations SET schema_fingerprint=? WHERE migration_version=?",
        (forged_live_fingerprint, p.MIGRATION_VERSION_V6),
    )
    c.commit()

    before_schema = [
        tuple(row)
        for row in c.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        )
    ]
    before_ledgers = [
        tuple(row)
        for row in c.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ]

    with pytest.raises(p.MigrationDriftError):
        p._migrate_v6(c)

    assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    assert [
        tuple(row)
        for row in c.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        )
    ] == before_schema
    assert [
        tuple(row)
        for row in c.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ] == before_ledgers
    c.close()


def test_v6_first_apply_rejects_weakened_unrelated_v5_trigger_with_forged_v5_fingerprint(
    tmp_path,
):
    """`_migrate_v6` must verify the *complete* predecessor v5 aggregate
    state (via `_verify_v5_noop`) before it touches anything, not merely the
    static `phase_7b_v5` ledger checksum (a constant hash of DDL source,
    unaffected by any live schema mutation). Here `trg_close_reservation_
    link_safety_authorization` -- a v5-owned trigger the rebuild recreates
    but that is *not* one of the two triggers v6 itself replaces -- is
    weakened, and the v5 ledger row's own `schema_fingerprint` is forged to
    `_PHASE7B_V6_OWNED_SCHEMA_FINGERPRINT` (the aggregate a genuine v6
    application would produce), as if the predecessor state were already a
    sanctioned successor. The live aggregate fingerprint still matches no
    sanctioned pin (v6 was never really applied and the hold trigger is
    weakened), so `_migrate_v6` must raise `MigrationDriftError` before
    either close-reservation trigger or any `schema_migrations` row
    changes."""
    c = open_connection(tmp_path / "v6_weakened_hold_trigger.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    p._migrate_v4(c)
    p._migrate_v5(c)
    c.commit()

    c.execute("DROP TRIGGER trg_close_reservation_link_safety_authorization")
    c.execute(
        "CREATE TRIGGER trg_close_reservation_link_safety_authorization "
        "AFTER INSERT ON close_reservations BEGIN SELECT 1; END"
    )
    c.execute(
        "UPDATE schema_migrations SET schema_fingerprint=? WHERE migration_version=?",
        (p._PHASE7B_V6_OWNED_SCHEMA_FINGERPRINT, p.MIGRATION_VERSION_V5),
    )
    c.commit()

    before_schema = [
        tuple(row)
        for row in c.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        )
    ]
    before_ledgers = [
        tuple(row)
        for row in c.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ]

    with pytest.raises(p.MigrationDriftError):
        p._migrate_v6(c)

    assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    assert [
        tuple(row)
        for row in c.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        )
    ] == before_schema
    assert [
        tuple(row)
        for row in c.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ] == before_ledgers
    c.close()


def _sql_trace_events(conn: sqlite3.Connection) -> list[str]:
    events: list[str] = []
    conn.set_trace_callback(lambda sql: events.append(sql.strip().split()[0].upper()))
    return events


def test_v6_first_apply_uses_exactly_one_begin_immediate_and_no_nested_transaction(tmp_path):
    c = open_connection(tmp_path / "v6_trace_apply.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    p._migrate_v4(c)
    p._migrate_v5(c)
    c.commit()

    events = _sql_trace_events(c)
    result = p._migrate_v6(c)
    c.set_trace_callback(None)

    assert result == "APPLIED"
    assert events.count("BEGIN") == 1
    assert "SAVEPOINT" not in events
    assert "RELEASE" not in events
    c.close()


def test_v6_noop_uses_exactly_one_begin_immediate_and_no_nested_transaction(conn):
    events = _sql_trace_events(conn)
    result = p._migrate_v6(conn)
    conn.set_trace_callback(None)

    assert result == "NOOP_ALREADY_APPLIED"
    assert events.count("BEGIN") == 1
    assert "SAVEPOINT" not in events
    assert "RELEASE" not in events


def test_v6_sequential_upgrade_converges_with_fresh_install(tmp_path):
    seq_path = tmp_path / "v6_seq.sqlite3"
    c1 = open_connection(seq_path)
    init_schema(c1)
    p._migrate_v1(c1)
    p._migrate_v2(c1)
    p._migrate_v3(c1)
    p._migrate_v4(c1)
    p._migrate_v5(c1)
    c1.close()

    c2 = open_connection(seq_path)
    result = p.migrate_phase7b_schema(c2)
    assert result == "APPLIED"
    p.verify_complete_manifest(c2)
    seq_ledger = {
        row["migration_version"]: row["migration_checksum"]
        for row in c2.execute("SELECT migration_version, migration_checksum FROM schema_migrations")
    }
    seq_fingerprint = p.compute_owned_schema_fingerprint_v6(c2)
    c2.close()

    fresh_path = tmp_path / "v6_fresh_cmp.sqlite3"
    c3 = open_connection(fresh_path)
    init_schema(c3)
    result = p.migrate_phase7b_schema(c3)
    assert result == "APPLIED"
    p.verify_complete_manifest(c3)
    fresh_ledger = {
        row["migration_version"]: row["migration_checksum"]
        for row in c3.execute("SELECT migration_version, migration_checksum FROM schema_migrations")
    }
    fresh_fingerprint = p.compute_owned_schema_fingerprint_v6(c3)
    c3.close()

    assert seq_ledger == fresh_ledger
    assert seq_ledger[p.MIGRATION_VERSION_V6] == p.MIGRATION_CHECKSUM_V6
    assert seq_fingerprint == fresh_fingerprint

    c4 = open_connection(seq_path)
    assert p.migrate_phase7b_schema(c4) == "NOOP_ALREADY_APPLIED"
    p.verify_complete_manifest(c4)
    c4.close()


V6_FAIL_AT_PHASES = [
    "v6_after_insert_shape_trigger_replaced",
    "v6_after_identity_assignment_trigger_replaced",
    "v6_after_ledger_write",
    "v6_after_successor_reverification",
]


@pytest.mark.parametrize("fail_at", V6_FAIL_AT_PHASES)
def test_v6_injected_failure_rolls_back_completely(tmp_path, fail_at):
    c = open_connection(tmp_path / f"v6_fail_{fail_at}.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    p._migrate_v4(c)
    p._migrate_v5(c)
    c.commit()

    pre_fingerprint = p.compute_owned_schema_fingerprint(c)
    pre_trigger_names = _trigger_names(c)
    pre_insert_shape_sql = c.execute(
        "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
        ("trg_close_reservation_insert_shape",),
    ).fetchone()["sql"]
    pre_identity_sql = c.execute(
        "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
        ("trg_close_reservation_expected_client_order_id_assignment",),
    ).fetchone()["sql"]

    with pytest.raises(p.InjectedMigrationFailure):
        p._migrate_v6(c, fail_at=fail_at)

    assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    post_fingerprint = p.compute_owned_schema_fingerprint(c)
    assert post_fingerprint == pre_fingerprint, (
        f"owned-schema fingerprint must be identical immediately after a rolled-back "
        f"phase_7b_v6 attempt ({fail_at}) as it was immediately before"
    )
    assert _trigger_names(c) == pre_trigger_names
    assert (
        c.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
            ("trg_close_reservation_insert_shape",),
        ).fetchone()["sql"]
        == pre_insert_shape_sql
    )
    assert (
        c.execute(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
            ("trg_close_reservation_expected_client_order_id_assignment",),
        ).fetchone()["sql"]
        == pre_identity_sql
    )

    v6_ledger = c.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version=?", (p.MIGRATION_VERSION_V6,)
    ).fetchone()
    assert v6_ledger is None, "phase_7b_v6 ledger row must not survive a rolled-back migration"

    v5_ledger = c.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version=?",
        (p.MIGRATION_VERSION_V5,),
    ).fetchone()
    assert v5_ledger["migration_checksum"] == p.MIGRATION_CHECKSUM_V5, (
        "a rolled-back phase_7b_v6 attempt must never disturb the already-applied phase_7b_v5 "
        "ledger row"
    )

    result = p._migrate_v6(c)
    assert result == "APPLIED"
    p.verify_complete_manifest(c)
    c.close()


# ---------------------------------------------------------------------------
# phase_7b_v5 replay trust, extended to its sanctioned phase_7b_v6
# successor (pure v6, and v6 combined with a complete Phase 7D v1-v7
# handoff, across both apply orders).
# ---------------------------------------------------------------------------


def test_v5_replay_accepts_pure_v6_successor(conn):
    """v1-v6 applied, no Phase 7D at all: a later `migrate_phase7b_schema`
    replay must still verify both v5 and v6 as genuine no-ops."""
    assert p._migrate_v6(conn) == "NOOP_ALREADY_APPLIED"

    assert p.migrate_phase7b_schema(conn) == "NOOP_ALREADY_APPLIED"
    p.verify_complete_manifest(conn)


@pytest.mark.parametrize(
    "apply_order", ["v6_then_phase7d", "phase7d_then_v6"], ids=["v6-then-D", "D-then-v6"]
)
def test_v5_replay_accepts_v6_plus_complete_phase7d_successor_both_apply_orders(
    tmp_path, apply_order
):
    c = open_connection(tmp_path / f"v6_plus_d7_{apply_order}.sqlite3")
    init_schema(c)
    if apply_order == "v6_then_phase7d":
        assert p.migrate_phase7b_schema(c) == "APPLIED"
        _migrate_complete_phase7d(c)
    else:
        p._migrate_v1(c)
        p._migrate_v2(c)
        p._migrate_v3(c)
        p._migrate_v4(c)
        _migrate_complete_phase7d(c)
        assert p.migrate_phase7b_schema(c) == "APPLIED"

    assert p.migrate_phase7b_schema(c) == "NOOP_ALREADY_APPLIED"
    # verify_complete_manifest is not called here: its EXPECTED_ACTIVE_
    # TRIGGERS is Phase-7B-owned only and does not enumerate Phase 7D's own
    # (unrelated) triggers, so it is never meant to run against a database
    # with Phase 7D fully applied -- exactly as the pre-existing v5-plus-
    # Phase-7D replay tests above (e.g. test_v5_repeat_after_complete_
    # phase7d_is_verified_noop) also never call it.
    v5_row = c.execute(
        "SELECT schema_fingerprint FROM schema_migrations WHERE migration_version=?",
        (p.MIGRATION_VERSION_V5,),
    ).fetchone()
    assert v5_row["schema_fingerprint"] in {
        p._PHASE7B_V5_OWNED_SCHEMA_FINGERPRINT,
        p._PHASE7D_V7_REPAIRED_PHASE7B_FINGERPRINT,
    }
    v6_row = c.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (p.MIGRATION_VERSION_V6,),
    ).fetchone()
    assert v6_row["migration_checksum"] == p.MIGRATION_CHECKSUM_V6
    assert v6_row["schema_fingerprint"] == p.compute_owned_schema_fingerprint_v6(c)
    c.close()


def test_v5_replay_rejects_missing_v6_ledger_with_genuine_v6_schema(conn):
    """A genuinely v6-shaped schema whose own `phase_7b_v6` ledger row was
    deleted must still fail closed at v5's replay verification, not merely
    at v6's own (never-reached, since v5 raises first)."""
    assert p._migrate_v6(conn) == "NOOP_ALREADY_APPLIED"
    conn.execute(
        "DELETE FROM schema_migrations WHERE migration_version=?", (p.MIGRATION_VERSION_V6,)
    )
    conn.commit()
    with pytest.raises(p.MigrationDriftError):
        p.migrate_phase7b_schema(conn)


def test_v5_replay_rejects_forged_v6_ledger_checksum(conn):
    assert p._migrate_v6(conn) == "NOOP_ALREADY_APPLIED"
    conn.execute(
        "UPDATE schema_migrations SET migration_checksum='deadbeef' WHERE migration_version=?",
        (p.MIGRATION_VERSION_V6,),
    )
    conn.commit()
    with pytest.raises(p.MigrationDriftError):
        p.migrate_phase7b_schema(conn)


def test_v5_replay_rejects_forged_v6_ledger_fingerprint(conn):
    assert p._migrate_v6(conn) == "NOOP_ALREADY_APPLIED"
    conn.execute(
        "UPDATE schema_migrations SET schema_fingerprint='deadbeef' WHERE migration_version=?",
        (p.MIGRATION_VERSION_V6,),
    )
    conn.commit()
    with pytest.raises(p.MigrationDriftError):
        p.migrate_phase7b_schema(conn)


@pytest.mark.parametrize("phase7d_state", ["v1_only", "v7_only"])
def test_v5_replay_rejects_partial_phase7d_evidence_with_v6_present(tmp_path, phase7d_state):
    c = open_connection(tmp_path / f"v6_partial_d_{phase7d_state}.sqlite3")
    init_schema(c)
    assert p.migrate_phase7b_schema(c) == "APPLIED"
    if phase7d_state == "v1_only":
        _migrate_phase7d_through_v6(c)
    else:
        _migrate_complete_phase7d(c)
        c.execute(
            "DELETE FROM schema_migrations WHERE migration_version=?", (phase7d.MIGRATION_VERSION,)
        )
        c.commit()

    before_ledgers = [
        tuple(row)
        for row in c.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ]
    with pytest.raises(p.MigrationDriftError):
        p.migrate_phase7b_schema(c)
    assert [
        tuple(row)
        for row in c.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ] == before_ledgers
    c.close()


@pytest.mark.parametrize(
    "fake_version_attr,fake_checksum_attr",
    [
        ("MIGRATION_VERSION_V2", "MIGRATION_CHECKSUM_V2"),
        ("MIGRATION_VERSION_V4", "MIGRATION_CHECKSUM_V4"),
    ],
    ids=["phase7d-v2-only", "phase7d-v4-only"],
)
def test_pure_v6_replay_rejects_fake_middle_version_phase7d_ledger_evidence(
    conn, fake_version_attr, fake_checksum_attr
):
    """A genuinely pure-v6 database (no Phase 7D schema touched at all)
    whose `schema_migrations` table nonetheless carries one exact-checksum
    Phase 7D ledger row (an attacker/corruption inserting a real, correctly-
    checksummed row for a migration that was never actually applied to this
    database's live schema) must not replay as a verified no-op merely
    because the live Phase-7B-owned aggregate fingerprint still matches the
    pure-v6 pin. Any Phase 7D ledger evidence at all must activate the
    exact v1/v7 handoff verifier, which then fails closed (no genuine v1/v7
    rows exist) -- with zero writes."""
    assert p._migrate_v6(conn) == "NOOP_ALREADY_APPLIED"
    fake_version = getattr(phase7d, fake_version_attr)
    fake_checksum = getattr(phase7d, fake_checksum_attr)
    conn.execute(
        "INSERT INTO schema_migrations (migration_version, migration_checksum, "
        "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
        (fake_version, fake_checksum, "fake-unapplied-fingerprint", p.now_epoch_us(), "v5.28"),
    )
    conn.commit()

    before_ledgers = [
        tuple(row)
        for row in conn.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ]
    with pytest.raises(p.MigrationDriftError):
        p.migrate_phase7b_schema(conn)
    assert [
        tuple(row)
        for row in conn.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ] == before_ledgers


def test_v5_replay_rejects_coordinated_v6_owned_schema_and_ledger_forgery(tmp_path):
    """Same coordinated-forgery shape as the pre-v6 regression, proven again
    for the pure-v6 successor state: weakening a v6-owned trigger and
    forging both the `phase_7b_v6` ledger row and a matching `phase_7b_v5`
    ledger row must still fail closed at replay."""
    c = open_connection(tmp_path / "v5_v6_coordinated_forgery.sqlite3")
    init_schema(c)
    assert p.migrate_phase7b_schema(c) == "APPLIED"

    c.execute("DROP TRIGGER trg_close_reservation_insert_shape")
    c.execute(
        "CREATE TRIGGER trg_close_reservation_insert_shape "
        "BEFORE INSERT ON close_reservations BEGIN SELECT 1; END"
    )
    forged_narrow_fingerprint = p.compute_owned_schema_fingerprint_v6(c)
    forged_aggregate_fingerprint = p.compute_owned_schema_fingerprint(c)
    c.execute(
        "UPDATE schema_migrations SET schema_fingerprint=? WHERE migration_version=?",
        (forged_narrow_fingerprint, p.MIGRATION_VERSION_V6),
    )
    c.execute(
        "UPDATE schema_migrations SET schema_fingerprint=? WHERE migration_version=?",
        (forged_aggregate_fingerprint, p.MIGRATION_VERSION_V5),
    )
    c.commit()

    before_schema = [
        tuple(row)
        for row in c.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        )
    ]
    before_ledgers = [
        tuple(row)
        for row in c.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ]

    with pytest.raises(p.MigrationDriftError):
        p.migrate_phase7b_schema(c)

    assert [
        tuple(row)
        for row in c.execute(
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
        )
    ] == before_schema
    assert [
        tuple(row)
        for row in c.execute("SELECT * FROM schema_migrations ORDER BY migration_version")
    ] == before_ledgers
    c.close()


def test_v1_through_v5_and_phase7d_pins_unchanged_by_v6():
    """v6 is purely additive: every pre-existing pinned checksum must be
    byte-identical to before this migration existed."""
    assert p.MIGRATION_CHECKSUM == PINNED_V1
    assert p.MIGRATION_CHECKSUM_V2 == PINNED_V2
    assert p.MIGRATION_CHECKSUM_V3 == PINNED_V3
    assert p.MIGRATION_CHECKSUM_V4 == PINNED_V4
    assert (
        p.MIGRATION_CHECKSUM_V5
        == "e5d9d381c26b8cae6a96214214fb0c9359412a69a12cea89ee64a34f2e4745a3"
    )
    assert (
        phase7d.MIGRATION_CHECKSUM
        == "d1b3469f6257a39def27b9775ae67d900384ced350aa6e9fd98780fe4c461a4a"
    )
    assert (
        phase7d.MIGRATION_CHECKSUM_V7
        == "46644844560d3ee712d6bb8227bcf82397f647d381de09028e4584e3b2393650"
    )


# ---------------------------------------------------------------------------
# Wrapper/RiskContext apply-order coverage: v1-v6 then complete Phase 7D,
# then a wrapper replay; and complete Phase 7D history first, then the
# Phase 7B wrapper (which must apply v5 and v6 for the first time after
# Phase 7D already exists). Phase 7E must remain installable afterward.
# ---------------------------------------------------------------------------


def test_wrapper_order_b_then_d_then_replay(tmp_path):
    c = open_connection(tmp_path / "order_b_then_d.sqlite3")
    init_schema(c)
    assert p.migrate_phase7b_schema(c) == "APPLIED"
    _migrate_complete_phase7d(c)
    assert p.migrate_phase7b_schema(c) == "NOOP_ALREADY_APPLIED"

    from tradebot.execution.admission.phase7e_admission_verdict_schema import (
        migrate_phase7e_schema,
    )

    assert migrate_phase7e_schema(c) == "APPLIED"
    c.close()


def test_wrapper_order_d_history_then_complete_d_then_b(tmp_path):
    c = open_connection(tmp_path / "order_d_then_b.sqlite3")
    init_schema(c)
    p._migrate_v1(c)
    p._migrate_v2(c)
    p._migrate_v3(c)
    p._migrate_v4(c)
    _migrate_complete_phase7d(c)
    assert p.migrate_phase7b_schema(c) == "APPLIED"
    v6_row = c.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (p.MIGRATION_VERSION_V6,),
    ).fetchone()
    assert v6_row["migration_checksum"] == p.MIGRATION_CHECKSUM_V6
    assert v6_row["schema_fingerprint"] == p.compute_owned_schema_fingerprint_v6(c)

    from tradebot.execution.admission.phase7e_admission_verdict_schema import (
        migrate_phase7e_schema,
    )

    assert migrate_phase7e_schema(c) == "APPLIED"
    c.close()


# ---------------------------------------------------------------------------
# OTO child close-reservation chain seeding (used by the raw-SQL identity/
# insert-shape tests below).
# ---------------------------------------------------------------------------


def _seed_converted_oto_chain(
    conn: sqlite3.Connection,
    *,
    trigger_key: str,
    entry_reservation_id: str,
    episode_id: str,
    cpa_id: str,
    parent_order_id: str,
    child_order_id: str,
    expected_child_spec_id: str,
    strategy_id: str,
    symbol: str,
    quantity_scale: int,
    price_scale: int,
    max_quantity: int,
    parent_order_side: str = "buy",
    parent_order_strategy_id: str | None = None,
    parent_order_symbol: str | None = None,
) -> None:
    seed_trigger(conn, trigger_key)
    seed_signal_envelope(conn, trigger_key, strategy_id, symbol)
    # Task 2 fix round 2: the parent BUY order's own `orders`/`fills` rows,
    # and the entry reservation's own fill columns, are now independently
    # re-proven by the v5 triggers -- a placeholder quantity=1.0/no-fill/no-
    # broker-identity parent order (round 1's fixture) no longer satisfies
    # them, so the parent is seeded already filled for the entry's real
    # scaled quantity, with a canonical broker identity, a valid average
    # price, and a matching authoritative `fills` row.
    #
    # `parent_order_side`/`parent_order_strategy_id`/`parent_order_symbol`
    # exist only so a negative test can seed the parent `orders` row wrong
    # from the start: `trg_order_identity_immutable` (see journal/schema
    # triggers) forbids changing an order's side/strategy_id/symbol once
    # inserted, so a mismatch cannot be reached by mutating an
    # otherwise-valid chain after the fact.
    real_parent_quantity = max_quantity / (10**quantity_scale)
    parent_avg_price = 123.45
    parent_fill_id = f"fill-{parent_order_id}"
    seed_order(
        conn,
        parent_order_id,
        parent_order_strategy_id if parent_order_strategy_id is not None else strategy_id,
        parent_order_symbol if parent_order_symbol is not None else symbol,
        side=parent_order_side,
        order_type="limit",
        status="filled",
        quantity=real_parent_quantity,
        filled_quantity=real_parent_quantity,
        broker_order_id=f"brk-{parent_order_id}",
    )
    conn.execute(
        "UPDATE orders SET filled_avg_price=? WHERE client_order_id=?",
        (parent_avg_price, parent_order_id),
    )
    conn.execute(
        "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
        "VALUES (?, ?, ?, 'buy', ?, ?, ?)",
        (
            parent_fill_id,
            parent_order_id,
            symbol,
            real_parent_quantity,
            parent_avg_price,
            iso_now(),
        ),
    )
    conn.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, created_at, expires_at) "
        "VALUES (?, ?, ?, ?, ?, ?, 2, ?, ?, 20000, 2000000, 100000, 'RESERVED', ?, ?)",
        (
            entry_reservation_id,
            trigger_key,
            strategy_id,
            symbol,
            quantity_scale,
            price_scale,
            max_quantity,
            max_quantity,
            iso_now(),
            iso_now(),
        ),
    )
    conn.execute(
        "UPDATE entry_reservations SET expected_client_order_id=?, "
        "client_order_id_scheme='strategy_signal_v1', client_order_id_scheme_version=1, "
        "identity_source_type='trigger_signal_envelope', identity_source_id=? "
        "WHERE entry_reservation_id=?",
        (parent_order_id, trigger_key, entry_reservation_id),
    )
    conn.execute(
        "UPDATE entry_reservations SET claimed_client_order_id=?, claimed_at=?, state='CLAIMED' "
        "WHERE entry_reservation_id=?",
        (parent_order_id, now_epoch_us(), entry_reservation_id),
    )
    # Task 2 fix round 2: the OTO chain now requires the entry reservation to
    # be genuinely PARTIALLY_FILLED/FILLED with coherent fill/remaining/
    # released quantities, not merely CLAIMED -- `trg_entry_reservation_
    # state_transition` only allows CLAIMED -> SUBMITTED -> FILLED (or ->
    # PARTIALLY_FILLED -> FILLED), so both hops are driven explicitly.
    conn.execute(
        "UPDATE entry_reservations SET state='SUBMITTED' WHERE entry_reservation_id=?",
        (entry_reservation_id,),
    )
    conn.execute(
        "UPDATE entry_reservations SET state='FILLED', filled_quantity=?, remaining_quantity=0 "
        "WHERE entry_reservation_id=?",
        (max_quantity, entry_reservation_id),
    )
    conn.execute(
        "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, opened_at, "
        "state, max_attributed_quantity_reached, quantity_scale, opening_entry_reservation_id, "
        "opening_fill_id) VALUES (?, ?, ?, ?, 'OPEN', ?, ?, ?, ?)",
        (
            episode_id,
            symbol,
            strategy_id,
            iso_now(),
            max_quantity,
            quantity_scale,
            entry_reservation_id,
            parent_fill_id,
        ),
    )
    conn.execute(
        "INSERT INTO contingent_protective_authorizations (contingent_authorization_id, "
        "entry_reservation_id, position_episode_id, parent_client_order_id, symbol, "
        "strategy_id, quantity_scale, authorized_quantity, activated_quantity, "
        "released_quantity, converted_quantity, state, created_at, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 'CONVERTED', ?, ?)",
        (
            cpa_id,
            entry_reservation_id,
            episode_id,
            parent_order_id,
            symbol,
            strategy_id,
            quantity_scale,
            max_quantity,
            max_quantity,
            max_quantity,
            iso_now(),
            iso_now(),
        ),
    )
    stop_price_scaled = 1000
    conn.execute(
        "INSERT INTO oto_expected_children (expected_child_spec_id, parent_client_order_id, "
        "contingent_authorization_id, symbol, side, max_quantity, quantity_scale, "
        "stop_price, price_scale, order_type, time_in_force, created_at) "
        "VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, ?, 'stop', 'gtc', ?)",
        (
            expected_child_spec_id,
            parent_order_id,
            cpa_id,
            symbol,
            max_quantity,
            quantity_scale,
            stop_price_scaled,
            price_scale,
            iso_now(),
        ),
    )
    # Economically exact evidence (Task 2 fix round 1): the resolved child's
    # own `orders` row must agree, in real units, with what `oto_expected_
    # children` actually specified -- not a generic placeholder (quantity
    # 1.0, no stop price, no broker identity) that happens to satisfy only
    # the loose symbol/side/order_type/time_in_force checks the v5 triggers
    # used to enforce.
    real_child_quantity = max_quantity / (10**quantity_scale)
    real_child_stop_price = stop_price_scaled / (10**price_scale)
    seed_order(
        conn,
        child_order_id,
        strategy_id,
        symbol,
        side="sell",
        order_type="stop",
        status="submitted",
        time_in_force="gtc",
        quantity=real_child_quantity,
        stop_price=real_child_stop_price,
        broker_order_id=f"brk-{child_order_id}",
        filled_quantity=0.0,
    )
    conn.execute(
        "INSERT INTO oto_children (expected_child_spec_id, child_client_order_id, resolved_at) "
        "VALUES (?, ?, ?)",
        (expected_child_spec_id, child_order_id, iso_now()),
    )
    conn.commit()


class _SeededConvertedOto:
    def __init__(
        self,
        conn: sqlite3.Connection,
        *,
        trigger_key: str,
        entry_reservation_id: str,
        episode_id: str,
        cpa_id: str,
        expected_child_spec_id: str,
        parent_client_order_id: str,
        parent_fill_id: str,
        child_client_order_id: str,
        strategy_id: str,
        symbol: str,
        quantity_scale: int,
        price_scale: int,
        max_quantity: int,
    ) -> None:
        self.conn = conn
        self.trigger_key = trigger_key
        self.entry_reservation_id = entry_reservation_id
        self.episode_id = episode_id
        self.cpa_id = cpa_id
        self.expected_child_spec_id = expected_child_spec_id
        self.parent_client_order_id = parent_client_order_id
        self.parent_fill_id = parent_fill_id
        self.child_client_order_id = child_client_order_id
        self.strategy_id = strategy_id
        self.symbol = symbol
        self.quantity_scale = quantity_scale
        self.price_scale = price_scale
        self.max_quantity = max_quantity

    def insert_reserved_close(
        self, *, close_reservation_id: str = "cr-oto-1", granted_quantity: int | None = None
    ) -> str:
        granted_quantity = self.max_quantity if granted_quantity is None else granted_quantity
        self.conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, parent_entry_reservation_id, "
            "originating_contingent_authorization_id, reservation_kind, strategy_id, symbol, "
            "quantity_scale, price_scale, requested_quantity, granted_quantity, "
            "remaining_quantity, state, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, 'protective_stop', ?, ?, ?, ?, ?, ?, ?, 'RESERVED', ?, ?)",
            (
                close_reservation_id,
                self.trigger_key,
                self.episode_id,
                self.entry_reservation_id,
                self.cpa_id,
                self.strategy_id,
                self.symbol,
                self.quantity_scale,
                self.price_scale,
                granted_quantity,
                granted_quantity,
                granted_quantity,
                iso_now(),
                iso_now(),
            ),
        )
        self.conn.commit()
        return close_reservation_id

    def break_child_resolution(self) -> None:
        self.conn.execute(
            "DELETE FROM oto_children WHERE expected_child_spec_id = ?",
            (self.expected_child_spec_id,),
        )
        self.conn.commit()


@pytest.fixture
def seeded_converted_oto(conn) -> _SeededConvertedOto:
    kwargs = dict(
        trigger_key="trg-oto-v5",
        entry_reservation_id="er-oto-v5",
        episode_id="ep-oto-v5",
        cpa_id="cpa-oto-v5",
        parent_order_id="co-oto-parent-v5",
        child_order_id="co-oto-child-v5",
        expected_child_spec_id="ecs-oto-v5",
        strategy_id="spy_oto",
        symbol="SPY",
        quantity_scale=6,
        price_scale=2,
        max_quantity=100000000,
    )
    _seed_converted_oto_chain(conn, **kwargs)
    return _SeededConvertedOto(
        conn,
        trigger_key=kwargs["trigger_key"],
        entry_reservation_id=kwargs["entry_reservation_id"],
        episode_id=kwargs["episode_id"],
        cpa_id=kwargs["cpa_id"],
        expected_child_spec_id=kwargs["expected_child_spec_id"],
        parent_client_order_id=kwargs["parent_order_id"],
        parent_fill_id=f"fill-{kwargs['parent_order_id']}",
        child_client_order_id=kwargs["child_order_id"],
        strategy_id=kwargs["strategy_id"],
        symbol=kwargs["symbol"],
        quantity_scale=kwargs["quantity_scale"],
        price_scale=kwargs["price_scale"],
        max_quantity=kwargs["max_quantity"],
    )


def test_v5_oto_child_insert_accepts_canonical_full_cpa_shape(conn, seeded_converted_oto):
    close_id = seeded_converted_oto.insert_reserved_close()
    row = conn.execute(
        "SELECT reservation_kind, safety_authorization_id FROM close_reservations "
        "WHERE close_reservation_id=?",
        (close_id,),
    ).fetchone()
    assert row["reservation_kind"] == "protective_stop"
    assert row["safety_authorization_id"] is None


def test_v5_oto_child_insert_rejected_when_granted_quantity_exceeds_expected_max(
    conn, seeded_converted_oto
):
    with pytest.raises(sqlite3.IntegrityError):
        seeded_converted_oto.insert_reserved_close(
            granted_quantity=seeded_converted_oto.max_quantity + 1
        )


def test_v5_oto_child_insert_rejected_when_episode_not_open(conn, seeded_converted_oto):
    conn.execute(
        "UPDATE position_episodes SET state='CLOSED', closed_at=? WHERE position_episode_id=?",
        (iso_now(), seeded_converted_oto.episode_id),
    )
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        seeded_converted_oto.insert_reserved_close()


def test_v5_oto_child_insert_rejected_when_cpa_not_converted(conn, seeded_converted_oto):
    conn.execute(
        "UPDATE contingent_protective_authorizations SET state='FULLY_ACTIVE' "
        "WHERE contingent_authorization_id=?",
        (seeded_converted_oto.cpa_id,),
    )
    conn.commit()

    with pytest.raises(sqlite3.IntegrityError):
        seeded_converted_oto.insert_reserved_close()


def test_v5_oto_child_insert_rejected_when_child_order_terms_do_not_match(
    conn, seeded_converted_oto
):
    conn.execute(
        "UPDATE orders SET order_type='limit' WHERE client_order_id=?",
        (seeded_converted_oto.child_client_order_id,),
    )
    conn.commit()

    with pytest.raises(sqlite3.IntegrityError):
        seeded_converted_oto.insert_reserved_close()


def test_v5_oto_child_identity_accepts_canonical_full_cpa_shape(conn, seeded_converted_oto):
    close_id = seeded_converted_oto.insert_reserved_close()
    conn.execute(
        "UPDATE close_reservations SET expected_client_order_id=?, "
        "client_order_id_scheme='oto_child_v1', client_order_id_scheme_version=1, "
        "identity_source_type='oto_expected_child', identity_source_id=? "
        "WHERE close_reservation_id=?",
        (
            seeded_converted_oto.child_client_order_id,
            seeded_converted_oto.expected_child_spec_id,
            close_id,
        ),
    )
    conn.commit()
    row = conn.execute(
        "SELECT expected_client_order_id, client_order_id_scheme, identity_source_type, "
        "identity_source_id FROM close_reservations WHERE close_reservation_id=?",
        (close_id,),
    ).fetchone()
    assert row["client_order_id_scheme"] == "oto_child_v1"
    assert row["expected_client_order_id"] == seeded_converted_oto.child_client_order_id
    assert row["identity_source_type"] == "oto_expected_child"
    assert row["identity_source_id"] == seeded_converted_oto.expected_child_spec_id


def test_v5_oto_child_identity_assignment_rejected_when_cpa_not_converted(
    conn, seeded_converted_oto
):
    close_id = seeded_converted_oto.insert_reserved_close()
    conn.execute(
        "UPDATE contingent_protective_authorizations SET state='FULLY_ACTIVE' "
        "WHERE contingent_authorization_id=?",
        (seeded_converted_oto.cpa_id,),
    )
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE close_reservations SET expected_client_order_id=?, "
            "client_order_id_scheme='oto_child_v1', client_order_id_scheme_version=1, "
            "identity_source_type='oto_expected_child', identity_source_id=? "
            "WHERE close_reservation_id=?",
            (
                seeded_converted_oto.child_client_order_id,
                seeded_converted_oto.expected_child_spec_id,
                close_id,
            ),
        )


def _mutate_to_live_partial_chain_with_intact_transition_authority(
    conn: sqlite3.Connection, seeded: _SeededConvertedOto
) -> None:
    transition_sql = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
        ("trg_entry_reservation_state_transition",),
    ).fetchone()["sql"]
    _mutate_to_partial_chain_with_cpa_release(conn, seeded, cpa_released_quantity=0)
    conn.execute(transition_sql)
    conn.commit()


def _insert_identity_bound_live_partial_close(
    conn: sqlite3.Connection,
    seeded: _SeededConvertedOto,
    *,
    close_reservation_id: str = "cr-oto-v7-partial",
    reservation_kind: str = "protective_stop",
    quantity: int = 40_000_000,
) -> None:
    conn.execute(
        "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
        "position_episode_id, parent_entry_reservation_id, "
        "originating_contingent_authorization_id, reservation_kind, strategy_id, symbol, "
        "quantity_scale, price_scale, requested_quantity, granted_quantity, "
        "remaining_quantity, state, created_at, expires_at, expected_client_order_id, "
        "client_order_id_scheme, client_order_id_scheme_version, identity_source_type, "
        "identity_source_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'RESERVED', "
        "?, ?, ?, 'oto_child_v1', 1, 'oto_expected_child', ?)",
        (
            close_reservation_id,
            seeded.trigger_key,
            seeded.episode_id,
            seeded.entry_reservation_id,
            seeded.cpa_id,
            reservation_kind,
            seeded.strategy_id,
            seeded.symbol,
            seeded.quantity_scale,
            seeded.price_scale,
            quantity,
            quantity,
            quantity,
            iso_now(),
            iso_now(),
            seeded.child_client_order_id,
            seeded.expected_child_spec_id,
        ),
    )


def test_v7_oto_child_insert_accepts_exact_identity_bound_live_partial_entry_shape(
    conn, seeded_converted_oto
):
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DROP_DDL)
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DDL)
    _mutate_to_live_partial_chain_with_intact_transition_authority(conn, seeded_converted_oto)

    _insert_identity_bound_live_partial_close(conn, seeded_converted_oto)

    row = conn.execute(
        "SELECT reservation_kind, granted_quantity, expected_client_order_id "
        "FROM close_reservations WHERE close_reservation_id='cr-oto-v7-partial'"
    ).fetchone()
    assert row["reservation_kind"] == "protective_stop"
    assert row["granted_quantity"] == 40_000_000
    assert row["expected_client_order_id"] == seeded_converted_oto.child_client_order_id


@pytest.mark.parametrize(
    "mutation_sql",
    [
        "UPDATE entry_reservations SET filled_quantity=39000000, remaining_quantity=61000000",
        "UPDATE orders SET filled_quantity=0.39 WHERE side='buy'",
        "UPDATE contingent_protective_authorizations SET activated_quantity=41000000",
        "UPDATE contingent_protective_authorizations SET converted_quantity=39000000",
        "UPDATE oto_expected_children SET max_quantity=39000000",
        "UPDATE position_episodes SET max_attributed_quantity_reached=39000000",
        "UPDATE orders SET quantity=0.39 WHERE side='sell'",
    ],
)
def test_v7_partial_insert_rejects_every_unequal_quantity_chain_member(
    conn, seeded_converted_oto, mutation_sql
):
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DROP_DDL)
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DDL)
    _mutate_to_live_partial_chain_with_intact_transition_authority(conn, seeded_converted_oto)
    conn.execute(mutation_sql)
    with pytest.raises(sqlite3.IntegrityError):
        _insert_identity_bound_live_partial_close(conn, seeded_converted_oto)


def test_v7_partial_insert_rejects_zero_fill(conn, seeded_converted_oto):
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DROP_DDL)
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DDL)
    _mutate_to_live_partial_chain_with_intact_transition_authority(conn, seeded_converted_oto)
    conn.execute("DROP TRIGGER trg_entry_reservation_state_transition")
    conn.execute(
        "UPDATE entry_reservations SET state='SUBMITTED', filled_quantity=0, "
        "remaining_quantity=original_quantity"
    )
    conn.execute(
        "UPDATE orders SET status='submitted', filled_quantity=0, filled_avg_price=NULL "
        "WHERE side='buy'"
    )
    with pytest.raises(sqlite3.IntegrityError):
        _insert_identity_bound_live_partial_close(conn, seeded_converted_oto)


def test_v7_partial_insert_rejects_full_fill_instead_of_using_new_branch(
    conn, seeded_converted_oto
):
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DROP_DDL)
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DDL)
    _mutate_to_live_partial_chain_with_intact_transition_authority(conn, seeded_converted_oto)
    conn.execute(
        "UPDATE entry_reservations SET state='FILLED', filled_quantity=original_quantity, "
        "remaining_quantity=0"
    )
    conn.execute("UPDATE orders SET status='filled', filled_quantity=quantity WHERE side='buy'")
    conn.execute(
        "UPDATE contingent_protective_authorizations SET activated_quantity=authorized_quantity, "
        "converted_quantity=authorized_quantity"
    )
    conn.execute("UPDATE oto_expected_children SET max_quantity=100000000")
    conn.execute("UPDATE position_episodes SET max_attributed_quantity_reached=100000000")
    conn.execute("UPDATE orders SET quantity=1.0 WHERE side='sell'")
    with pytest.raises(sqlite3.IntegrityError):
        _insert_identity_bound_live_partial_close(conn, seeded_converted_oto, quantity=100_000_000)


def test_v7_partial_insert_rejects_released_quantity(conn, seeded_converted_oto):
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DROP_DDL)
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DDL)
    _mutate_to_live_partial_chain_with_intact_transition_authority(conn, seeded_converted_oto)
    conn.execute(
        "UPDATE entry_reservations SET released_quantity=1, remaining_quantity=remaining_quantity-1"
    )
    conn.execute("UPDATE contingent_protective_authorizations SET released_quantity=1")
    with pytest.raises(sqlite3.IntegrityError):
        _insert_identity_bound_live_partial_close(conn, seeded_converted_oto)


def test_v7_partial_insert_rejects_wrong_reservation_kind(conn, seeded_converted_oto):
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DROP_DDL)
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DDL)
    _mutate_to_live_partial_chain_with_intact_transition_authority(conn, seeded_converted_oto)
    with pytest.raises(sqlite3.IntegrityError):
        _insert_identity_bound_live_partial_close(
            conn, seeded_converted_oto, reservation_kind="strategy_exit"
        )


def test_v7_partial_insert_rejects_active_integrity_hold(conn, seeded_converted_oto):
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DROP_DDL)
    conn.execute(p.V7_INSERT_SHAPE_TRIGGER_DDL)
    _mutate_to_live_partial_chain_with_intact_transition_authority(conn, seeded_converted_oto)
    conn.execute(
        "INSERT INTO trigger_integrity_holds (hold_id, hold_type, trigger_key, "
        "observing_attempt_id, observed_terminal_evaluation_id, reason, detail_json, "
        "created_at, state) VALUES (?, 'MIGRATION_ANOMALY', ?, NULL, NULL, "
        "'trigger_relationship_unresolvable', '{}', ?, 'ACTIVE')",
        (new_id("hold"), seeded_converted_oto.trigger_key, now_epoch_us()),
    )
    with pytest.raises(sqlite3.IntegrityError):
        _insert_identity_bound_live_partial_close(conn, seeded_converted_oto)


def test_raw_oto_identity_assignment_requires_exact_resolved_chain(conn, seeded_converted_oto):
    close_id = seeded_converted_oto.insert_reserved_close()
    seeded_converted_oto.break_child_resolution()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE close_reservations SET expected_client_order_id=?, "
            "client_order_id_scheme='oto_child_v1', client_order_id_scheme_version=1, "
            "identity_source_type='oto_expected_child', identity_source_id=? "
            "WHERE close_reservation_id=?",
            (
                seeded_converted_oto.child_client_order_id,
                seeded_converted_oto.expected_child_spec_id,
                close_id,
            ),
        )


# ---------------------------------------------------------------------------
# Task 2 fix round 1 RED regressions: both v5 trigger chains (insert-shape,
# identity-assignment) currently authorize/claim a resolved OTO child that
# is terminal, economically mismatched, or missing a real broker identity.
# `OTO_CHAIN_VIOLATIONS` is one shared table of raw-SQL mutations applied to
# an otherwise-valid `seeded_converted_oto` chain -- each entry is proven
# against *both* chains below, never just one.
# ---------------------------------------------------------------------------


def _seed_decoy_order(conn, seeded) -> str:
    decoy_id = f"decoy-parent-{seeded.trigger_key}"
    seed_order(
        conn,
        decoy_id,
        seeded.strategy_id,
        seeded.symbol,
        side="buy",
        order_type="limit",
        status="filled",
    )
    return decoy_id


def _mutate_parent_linkage_mismatch(conn, seeded) -> None:
    decoy_id = _seed_decoy_order(conn, seeded)
    conn.execute(
        "UPDATE oto_expected_children SET parent_client_order_id=? "
        "WHERE expected_child_spec_id=?",
        (decoy_id, seeded.expected_child_spec_id),
    )


OTO_CHAIN_VIOLATIONS: list[tuple[str, object]] = [
    (
        "child_status_terminal_filled",
        lambda conn, s: conn.execute(
            "UPDATE orders SET status='filled' WHERE client_order_id=?",
            (s.child_client_order_id,),
        ),
    ),
    (
        "child_status_held_not_allowlisted",
        lambda conn, s: conn.execute(
            "UPDATE orders SET status='held' WHERE client_order_id=?",
            (s.child_client_order_id,),
        ),
    ),
    (
        "child_broker_id_missing",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=NULL WHERE client_order_id=?",
            (s.child_client_order_id,),
        ),
    ),
    (
        "child_broker_id_blank",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id='' WHERE client_order_id=?",
            (s.child_client_order_id,),
        ),
    ),
    (
        "child_broker_id_noncanonical_whitespace",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=' broker-child ' WHERE client_order_id=?",
            (s.child_client_order_id,),
        ),
    ),
    (
        "child_filled_quantity_negative",
        lambda conn, s: conn.execute(
            "UPDATE orders SET filled_quantity=-1.0 WHERE client_order_id=?",
            (s.child_client_order_id,),
        ),
    ),
    (
        "child_filled_quantity_exceeds_quantity",
        lambda conn, s: conn.execute(
            "UPDATE orders SET filled_quantity=200.0 WHERE client_order_id=?",
            (s.child_client_order_id,),
        ),
    ),
    (
        "child_quantity_mismatch",
        lambda conn, s: conn.execute(
            "UPDATE orders SET quantity=50.0 WHERE client_order_id=?",
            (s.child_client_order_id,),
        ),
    ),
    (
        "child_stop_price_mismatch",
        lambda conn, s: conn.execute(
            "UPDATE orders SET stop_price=5.0 WHERE client_order_id=?",
            (s.child_client_order_id,),
        ),
    ),
    (
        "child_limit_price_set_for_stop_order",
        lambda conn, s: conn.execute(
            "UPDATE orders SET limit_price=1.23 WHERE client_order_id=?",
            (s.child_client_order_id,),
        ),
    ),
    ("parent_order_linkage_mismatch", _mutate_parent_linkage_mismatch),
    (
        "entry_reservation_quantity_scale_mismatch",
        lambda conn, s: conn.execute(
            "UPDATE entry_reservations SET quantity_scale=8 WHERE entry_reservation_id=?",
            (s.entry_reservation_id,),
        ),
    ),
    (
        "cpa_quantity_scale_mismatch",
        lambda conn, s: conn.execute(
            "UPDATE contingent_protective_authorizations SET quantity_scale=8 "
            "WHERE contingent_authorization_id=?",
            (s.cpa_id,),
        ),
    ),
    (
        "entry_original_quantity_mismatch",
        lambda conn, s: conn.execute(
            "UPDATE entry_reservations SET original_quantity=original_quantity + 1, "
            "remaining_quantity=remaining_quantity + 1 WHERE entry_reservation_id=?",
            (s.entry_reservation_id,),
        ),
    ),
    (
        "cpa_converted_quantity_mismatch",
        lambda conn, s: conn.execute(
            "UPDATE contingent_protective_authorizations SET "
            "activated_quantity=activated_quantity - 1, "
            "converted_quantity=converted_quantity - 1 WHERE contingent_authorization_id=?",
            (s.cpa_id,),
        ),
    ),
    (
        "episode_attributed_quantity_mismatch",
        lambda conn, s: conn.execute(
            "UPDATE position_episodes SET max_attributed_quantity_reached="
            "max_attributed_quantity_reached - 1 WHERE position_episode_id=?",
            (s.episode_id,),
        ),
    ),
    # -----------------------------------------------------------------
    # Task 2 fix round 2 RED regressions: the entry reservation's own fill
    # coherence, the parent BUY order's own `orders` evidence, and the
    # canonical broker-identity character set are now independently
    # re-proven -- each entry below is reachable by mutating the otherwise-
    # coherent `seeded_converted_oto` chain in exactly one dimension.
    # -----------------------------------------------------------------
    (
        "entry_released_quantity_nonzero",
        lambda conn, s: conn.execute(
            "UPDATE entry_reservations SET filled_quantity=filled_quantity - 1, "
            "released_quantity=1 WHERE entry_reservation_id=?",
            (s.entry_reservation_id,),
        ),
    ),
    (
        "entry_filled_and_remaining_incoherent",
        lambda conn, s: conn.execute(
            "UPDATE entry_reservations SET filled_quantity=0, remaining_quantity=? "
            "WHERE entry_reservation_id=?",
            (s.max_quantity, s.entry_reservation_id),
        ),
    ),
    # `parent_side_not_buy`/`parent_strategy_mismatch`/`parent_symbol_
    # mismatch` are covered separately, below `OTO_CHAIN_VIOLATIONS`, by
    # `test_v5_oto_child_insert_rejected_when_parent_order_identity_
    # mismatches`: `trg_order_identity_immutable` forbids changing an
    # order's side/strategy_id/symbol once inserted, so these mismatches
    # cannot be reached by mutating an otherwise-valid chain after the fact
    # -- they must be seeded wrong from the start.
    (
        "parent_broker_id_missing",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=NULL WHERE client_order_id=?",
            (s.parent_client_order_id,),
        ),
    ),
    (
        "parent_broker_id_blank",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id='' WHERE client_order_id=?",
            (s.parent_client_order_id,),
        ),
    ),
    (
        "parent_broker_id_whitespace",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=' brk-parent ' WHERE client_order_id=?",
            (s.parent_client_order_id,),
        ),
    ),
    (
        "parent_broker_id_tab",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk\tparent", s.parent_client_order_id),
        ),
    ),
    (
        "parent_broker_id_newline",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk\nparent", s.parent_client_order_id),
        ),
    ),
    (
        "parent_broker_id_control_char",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk\x01parent", s.parent_client_order_id),
        ),
    ),
    (
        "parent_broker_id_too_long",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("b" * 129, s.parent_client_order_id),
        ),
    ),
    # Byte-safe broker identity RED regressions: SQLite's TEXT `length()`
    # and `GLOB` both stop scanning at the first embedded NUL byte, so a
    # length/GLOB-only predicate silently accepts a broker_order_id with a
    # NUL anywhere in it as long as the *pre-NUL* prefix (or, for a leading
    # NUL, the empty prefix) happens to look canonical in isolation.
    (
        "parent_broker_id_nul_leading",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("\x00brk-parent", s.parent_client_order_id),
        ),
    ),
    (
        "parent_broker_id_nul_middle",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk-\x00parent", s.parent_client_order_id),
        ),
    ),
    (
        "parent_broker_id_nul_trailing",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk-parent\x00", s.parent_client_order_id),
        ),
    ),
    (
        "parent_broker_id_utf8_multibyte",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk-é", s.parent_client_order_id),
        ),
    ),
    (
        "parent_broker_id_raw_utf8_bytes",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            (sqlite3.Binary(b"brk-\xc3\xa9"), s.parent_client_order_id),
        ),
    ),
    (
        "parent_quantity_mismatch",
        lambda conn, s: conn.execute(
            "UPDATE orders SET quantity=quantity + 1 WHERE client_order_id=?",
            (s.parent_client_order_id,),
        ),
    ),
    (
        "parent_filled_quantity_mismatch",
        lambda conn, s: conn.execute(
            "UPDATE orders SET filled_quantity=filled_quantity - 1 WHERE client_order_id=?",
            (s.parent_client_order_id,),
        ),
    ),
    (
        "parent_status_incoherent",
        lambda conn, s: conn.execute(
            "UPDATE orders SET status='partially_filled' WHERE client_order_id=?",
            (s.parent_client_order_id,),
        ),
    ),
    (
        "parent_avg_price_null",
        lambda conn, s: conn.execute(
            "UPDATE orders SET filled_avg_price=NULL WHERE client_order_id=?",
            (s.parent_client_order_id,),
        ),
    ),
    (
        "parent_avg_price_nonpositive",
        lambda conn, s: conn.execute(
            "UPDATE orders SET filled_avg_price=0 WHERE client_order_id=?",
            (s.parent_client_order_id,),
        ),
    ),
    (
        "parent_avg_price_bogus",
        lambda conn, s: conn.execute(
            "UPDATE orders SET filled_avg_price='bogus' WHERE client_order_id=?",
            (s.parent_client_order_id,),
        ),
    ),
    (
        "parent_avg_price_infinite",
        lambda conn, s: conn.execute(
            "UPDATE orders SET filled_avg_price=? WHERE client_order_id=?",
            (float("inf"), s.parent_client_order_id),
        ),
    ),
    (
        "opening_fill_quantity_zero",
        lambda conn, s: conn.execute(
            "UPDATE fills SET quantity=0 WHERE fill_id=?", (s.parent_fill_id,)
        ),
    ),
    (
        "opening_fill_price_negative",
        lambda conn, s: conn.execute(
            "UPDATE fills SET price=-1 WHERE fill_id=?", (s.parent_fill_id,)
        ),
    ),
    # `opening_fill_price_mismatches_parent_average` (formerly here) is no
    # longer a trigger-layer violation as of phase_7b_v6: closing the
    # multi-fill trigger dependency gap required removing the single-fill-
    # only `opening_f.price = parent_o.filled_avg_price` equality predicate
    # from both v5-descended triggers (see the "phase_7b_v6" section above).
    # The true weighted-average-vs-parent-average agreement is still
    # exactly enforced -- just by the sole aggregation authority,
    # `OtoProtectionLifecycleStore.materialize_from_entry_fill`'s own
    # writer (`oto_protection_store._load_and_validate_parent_fills`), not
    # by this raw-SQL trigger-only insertion path, which no longer has
    # enough information (a single fill row) to judge the true aggregate.
    (
        "child_broker_id_tab",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk\tchild", s.child_client_order_id),
        ),
    ),
    (
        "child_broker_id_newline",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk\nchild", s.child_client_order_id),
        ),
    ),
    (
        "child_broker_id_control_char",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk\x01child", s.child_client_order_id),
        ),
    ),
    (
        "child_broker_id_too_long",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("b" * 129, s.child_client_order_id),
        ),
    ),
    (
        "child_broker_id_nul_leading",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("\x00brk-child", s.child_client_order_id),
        ),
    ),
    (
        "child_broker_id_nul_middle",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk-\x00child", s.child_client_order_id),
        ),
    ),
    (
        "child_broker_id_nul_trailing",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk-child\x00", s.child_client_order_id),
        ),
    ),
    (
        "child_broker_id_utf8_multibyte",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            ("brk-é", s.child_client_order_id),
        ),
    ),
    (
        "child_broker_id_raw_utf8_bytes",
        lambda conn, s: conn.execute(
            "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
            (sqlite3.Binary(b"brk-\xc3\xa9"), s.child_client_order_id),
        ),
    ),
    # `child_status_submitted_with_nonzero_fill` and `child_status_
    # partially_filled_at_full_quantity` are intentionally not covered here:
    # any nonzero child fill necessarily also breaks the pre-existing
    # `(child_o.quantity - child_o.filled_quantity) = granted_quantity` full-
    # coverage predicate, so they cannot be reached as an isolated proof of
    # this round's new submitted/partially_filled fill-coherence predicate
    # specifically -- adding them would assert coverage this fixture cannot
    # actually isolate.
    (
        "opening_fill_side_not_buy",
        lambda conn, s: conn.execute(
            "UPDATE fills SET side='sell' WHERE fill_id=?",
            (s.parent_fill_id,),
        ),
    ),
]


def _mutate_to_partial_chain_with_cpa_release(
    conn: sqlite3.Connection,
    seeded: _SeededConvertedOto,
    *,
    cpa_released_quantity: int,
    close_id: str | None = None,
) -> None:
    """Build a coherent partial-fill chain with deliberate CPA accounting.

    The entry transition trigger correctly prevents a live FILLED reservation
    from moving backwards to PARTIALLY_FILLED.  This raw-SQL adversary removes
    only that independent history guard, then keeps the current entry, parent
    order/fill, episode, expected child, child order, and (when present) close
    reservation evidence mutually exact.  For an over-released CPA it also
    disables only the table CHECK during corruption setup, leaving the v5
    admission trigger to prove its own defense-in-depth accounting invariant.
    """
    partial_quantity = 40_000_000
    real_partial_quantity = partial_quantity / (10**seeded.quantity_scale)
    conn.execute("DROP TRIGGER trg_entry_reservation_state_transition")
    conn.execute(
        "UPDATE entry_reservations SET state='PARTIALLY_FILLED', filled_quantity=?, "
        "remaining_quantity=? WHERE entry_reservation_id=?",
        (partial_quantity, seeded.max_quantity - partial_quantity, seeded.entry_reservation_id),
    )
    conn.execute(
        "UPDATE orders SET status='partially_filled', filled_quantity=? " "WHERE client_order_id=?",
        (real_partial_quantity, seeded.parent_client_order_id),
    )
    conn.execute(
        "UPDATE fills SET quantity=? WHERE fill_id=?",
        (real_partial_quantity, seeded.parent_fill_id),
    )
    conn.execute(
        "UPDATE position_episodes SET max_attributed_quantity_reached=? "
        "WHERE position_episode_id=?",
        (partial_quantity, seeded.episode_id),
    )
    if partial_quantity + cpa_released_quantity > seeded.max_quantity:
        conn.execute("PRAGMA ignore_check_constraints = ON")
    conn.execute(
        "UPDATE contingent_protective_authorizations SET activated_quantity=?, "
        "released_quantity=?, converted_quantity=? WHERE contingent_authorization_id=?",
        (partial_quantity, cpa_released_quantity, partial_quantity, seeded.cpa_id),
    )
    conn.execute("PRAGMA ignore_check_constraints = OFF")
    conn.execute(
        "UPDATE oto_expected_children SET max_quantity=? WHERE expected_child_spec_id=?",
        (partial_quantity, seeded.expected_child_spec_id),
    )
    conn.execute(
        "UPDATE orders SET quantity=? WHERE client_order_id=?",
        (real_partial_quantity, seeded.child_client_order_id),
    )
    if close_id is not None:
        conn.execute(
            "UPDATE close_reservations SET requested_quantity=?, granted_quantity=?, "
            "remaining_quantity=? WHERE close_reservation_id=?",
            (partial_quantity, partial_quantity, partial_quantity, close_id),
        )


def _mutate_to_partial_chain_with_noncanonical_cpa(
    conn: sqlite3.Connection, seeded: _SeededConvertedOto, *, close_id: str | None = None
) -> None:
    _mutate_to_partial_chain_with_cpa_release(
        conn,
        seeded,
        cpa_released_quantity=0,
        close_id=close_id,
    )


def _assign_oto_child_identity(seeded: _SeededConvertedOto, close_id: str) -> None:
    seeded.conn.execute(
        "UPDATE close_reservations SET expected_client_order_id=?, "
        "client_order_id_scheme='oto_child_v1', client_order_id_scheme_version=1, "
        "identity_source_type='oto_expected_child', identity_source_id=? "
        "WHERE close_reservation_id=?",
        (seeded.child_client_order_id, seeded.expected_child_spec_id, close_id),
    )


def test_v5_oto_child_insert_rejects_noncanonical_partial_cpa_shape(conn, seeded_converted_oto):
    _mutate_to_partial_chain_with_noncanonical_cpa(conn, seeded_converted_oto)
    conn.commit()

    with pytest.raises(sqlite3.IntegrityError):
        seeded_converted_oto.insert_reserved_close(granted_quantity=40_000_000)


def test_v5_oto_child_identity_rejects_noncanonical_partial_cpa_shape(conn, seeded_converted_oto):
    close_id = seeded_converted_oto.insert_reserved_close()
    _mutate_to_partial_chain_with_noncanonical_cpa(conn, seeded_converted_oto, close_id=close_id)
    conn.commit()

    with pytest.raises(sqlite3.IntegrityError):
        _assign_oto_child_identity(seeded_converted_oto, close_id)


def test_v5_oto_child_insert_accepts_canonical_partial_cpa_shape(conn, seeded_converted_oto):
    _mutate_to_partial_chain_with_cpa_release(
        conn,
        seeded_converted_oto,
        cpa_released_quantity=60_000_000,
    )
    conn.commit()

    seeded_converted_oto.insert_reserved_close(granted_quantity=40_000_000)


def test_v5_oto_child_identity_accepts_canonical_partial_cpa_shape(conn, seeded_converted_oto):
    close_id = seeded_converted_oto.insert_reserved_close()
    _mutate_to_partial_chain_with_cpa_release(
        conn,
        seeded_converted_oto,
        cpa_released_quantity=60_000_000,
        close_id=close_id,
    )
    conn.commit()

    _assign_oto_child_identity(seeded_converted_oto, close_id)


@pytest.mark.parametrize(
    "name,cpa_released_quantity",
    [("under_released", 50_000_000), ("over_released", 70_000_000)],
)
def test_v5_oto_child_insert_rejects_noncanonical_partial_cpa_accounting(
    conn, seeded_converted_oto, name, cpa_released_quantity
):
    _mutate_to_partial_chain_with_cpa_release(
        conn,
        seeded_converted_oto,
        cpa_released_quantity=cpa_released_quantity,
    )
    conn.commit()

    with pytest.raises(sqlite3.IntegrityError):
        seeded_converted_oto.insert_reserved_close(granted_quantity=40_000_000)


@pytest.mark.parametrize(
    "name,cpa_released_quantity",
    [("under_released", 50_000_000), ("over_released", 70_000_000)],
)
def test_v5_oto_child_identity_rejects_noncanonical_partial_cpa_accounting(
    conn, seeded_converted_oto, name, cpa_released_quantity
):
    close_id = seeded_converted_oto.insert_reserved_close()
    _mutate_to_partial_chain_with_cpa_release(
        conn,
        seeded_converted_oto,
        cpa_released_quantity=cpa_released_quantity,
        close_id=close_id,
    )
    conn.commit()

    with pytest.raises(sqlite3.IntegrityError):
        _assign_oto_child_identity(seeded_converted_oto, close_id)


BROKER_ID_VALID_BOUNDARIES: list[tuple[str, str, str]] = [
    ("parent_one_byte", "parent_client_order_id", "!"),
    ("parent_128_bytes", "parent_client_order_id", "A" * 128),
    ("child_one_byte", "child_client_order_id", "!"),
    ("child_128_bytes", "child_client_order_id", "A" * 128),
]


def _set_seeded_broker_id(
    conn: sqlite3.Connection,
    seeded: _SeededConvertedOto,
    order_id_attribute: str,
    broker_order_id: str,
) -> None:
    conn.execute(
        "UPDATE orders SET broker_order_id=? WHERE client_order_id=?",
        (broker_order_id, getattr(seeded, order_id_attribute)),
    )


@pytest.mark.parametrize(
    "name,order_id_attribute,broker_order_id",
    BROKER_ID_VALID_BOUNDARIES,
    ids=[case[0] for case in BROKER_ID_VALID_BOUNDARIES],
)
def test_v5_oto_child_insert_accepts_printable_ascii_broker_id_boundaries(
    conn, seeded_converted_oto, name, order_id_attribute, broker_order_id
):
    _set_seeded_broker_id(conn, seeded_converted_oto, order_id_attribute, broker_order_id)
    conn.commit()

    seeded_converted_oto.insert_reserved_close()


@pytest.mark.parametrize(
    "name,order_id_attribute,broker_order_id",
    BROKER_ID_VALID_BOUNDARIES,
    ids=[case[0] for case in BROKER_ID_VALID_BOUNDARIES],
)
def test_v5_oto_child_identity_accepts_printable_ascii_broker_id_boundaries(
    conn, seeded_converted_oto, name, order_id_attribute, broker_order_id
):
    close_id = seeded_converted_oto.insert_reserved_close()
    _set_seeded_broker_id(conn, seeded_converted_oto, order_id_attribute, broker_order_id)
    conn.commit()

    _assign_oto_child_identity(seeded_converted_oto, close_id)


@pytest.mark.parametrize(
    "name,mutate", OTO_CHAIN_VIOLATIONS, ids=[c[0] for c in OTO_CHAIN_VIOLATIONS]
)
def test_v5_oto_child_insert_rejected_for_violation(conn, seeded_converted_oto, name, mutate):
    mutate(conn, seeded_converted_oto)
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        seeded_converted_oto.insert_reserved_close()


@pytest.mark.parametrize(
    "name,mutate", OTO_CHAIN_VIOLATIONS, ids=[c[0] for c in OTO_CHAIN_VIOLATIONS]
)
def test_v5_oto_child_identity_assignment_rejected_for_violation(
    conn, seeded_converted_oto, name, mutate
):
    close_id = seeded_converted_oto.insert_reserved_close()
    mutate(conn, seeded_converted_oto)
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE close_reservations SET expected_client_order_id=?, "
            "client_order_id_scheme='oto_child_v1', client_order_id_scheme_version=1, "
            "identity_source_type='oto_expected_child', identity_source_id=? "
            "WHERE close_reservation_id=?",
            (
                seeded_converted_oto.child_client_order_id,
                seeded_converted_oto.expected_child_spec_id,
                close_id,
            ),
        )


PARENT_ORDER_IDENTITY_MISMATCHES: list[tuple[str, dict]] = [
    ("parent_side_not_buy", {"parent_order_side": "sell"}),
    ("parent_strategy_mismatch", {"parent_order_strategy_id": "decoy_strat"}),
    ("parent_symbol_mismatch", {"parent_order_symbol": "QQQ"}),
]


@pytest.mark.parametrize(
    "name,overrides",
    PARENT_ORDER_IDENTITY_MISMATCHES,
    ids=[c[0] for c in PARENT_ORDER_IDENTITY_MISMATCHES],
)
def test_v5_oto_child_insert_rejected_when_parent_order_identity_mismatches(conn, name, overrides):
    """`orders` rows are immutable once inserted, so a parent BUY order
    whose own side/strategy_id/symbol disagrees with the entry reservation
    it is claimed by can only be proven by seeding it wrong from the start,
    never by mutating an otherwise-valid `seeded_converted_oto` chain."""
    kwargs = dict(
        trigger_key=f"trg-{name}",
        entry_reservation_id=f"er-{name}",
        episode_id=f"ep-{name}",
        cpa_id=f"cpa-{name}",
        parent_order_id=f"co-parent-{name}",
        child_order_id=f"co-child-{name}",
        expected_child_spec_id=f"ecs-{name}",
        strategy_id="spy_oto",
        symbol="SPY",
        quantity_scale=6,
        price_scale=2,
        max_quantity=100000000,
    )
    kwargs.update(overrides)
    _seed_converted_oto_chain(conn, **kwargs)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, parent_entry_reservation_id, "
            "originating_contingent_authorization_id, reservation_kind, strategy_id, symbol, "
            "quantity_scale, price_scale, requested_quantity, granted_quantity, "
            "remaining_quantity, state, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, 'protective_stop', ?, ?, ?, ?, ?, ?, ?, 'RESERVED', ?, ?)",
            (
                f"cr-{name}",
                kwargs["trigger_key"],
                kwargs["episode_id"],
                kwargs["entry_reservation_id"],
                kwargs["cpa_id"],
                kwargs["strategy_id"],
                kwargs["symbol"],
                kwargs["quantity_scale"],
                kwargs["price_scale"],
                kwargs["max_quantity"],
                kwargs["max_quantity"],
                kwargs["max_quantity"],
                iso_now(),
                iso_now(),
            ),
        )


def test_v5_oto_child_insert_rejected_when_episode_opened_from_different_entry_reservation(conn):
    """A CPA's `entry_reservation_id` and `position_episode_id` are set
    independently at insert time -- nothing before this stopped a CPA from
    naming the *real* entry reservation while pointing at an episode that
    was actually opened from a *different* one. Two fully independent,
    validly-FILLED entry-reservation/fill/episode chains ('real' and
    'decoy', same strategy/symbol) are seeded, then a close reservation is
    attempted whose parent_entry_reservation_id/CPA name the real entry
    reservation while its position_episode_id names the decoy's episode --
    `pe.opening_entry_reservation_id = NEW.parent_entry_reservation_id` must
    reject it even though every other chain field still lines up."""
    real = dict(
        trigger_key="trg-epi-real",
        entry_reservation_id="er-epi-real",
        episode_id="ep-epi-real",
        cpa_id="cpa-epi-real",
        parent_order_id="co-parent-epi-real",
        child_order_id="co-child-epi-real",
        expected_child_spec_id="ecs-epi-real",
        strategy_id="spy_oto",
        symbol="SPY",
        quantity_scale=6,
        price_scale=2,
        max_quantity=100000000,
    )
    decoy = dict(real)
    for key in (
        "trigger_key",
        "entry_reservation_id",
        "episode_id",
        "cpa_id",
        "parent_order_id",
        "child_order_id",
        "expected_child_spec_id",
    ):
        decoy[key] = decoy[key].replace("real", "decoy")
    _seed_converted_oto_chain(conn, **real)
    _seed_converted_oto_chain(conn, **decoy)

    # `contingent_protective_authorizations.entry_reservation_id` is UNIQUE,
    # so the real chain's own auto-seeded CPA (and its dependent expected-
    # child/child rows) must be torn down before a second, deliberately
    # mismatched CPA can reuse the same real entry_reservation_id.
    conn.execute(
        "DELETE FROM oto_children WHERE expected_child_spec_id=?",
        (real["expected_child_spec_id"],),
    )
    conn.execute(
        "DELETE FROM oto_expected_children WHERE expected_child_spec_id=?",
        (real["expected_child_spec_id"],),
    )
    conn.execute(
        "DELETE FROM contingent_protective_authorizations WHERE contingent_authorization_id=?",
        (real["cpa_id"],),
    )
    conn.commit()

    mismatch_cpa_id = "cpa-epi-mismatch"
    mismatch_child_spec_id = "ecs-epi-mismatch"
    mismatch_child_order_id = "co-child-epi-mismatch"
    conn.execute(
        "INSERT INTO contingent_protective_authorizations (contingent_authorization_id, "
        "entry_reservation_id, position_episode_id, parent_client_order_id, symbol, "
        "strategy_id, quantity_scale, authorized_quantity, activated_quantity, "
        "released_quantity, converted_quantity, state, created_at, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 'CONVERTED', ?, ?)",
        (
            mismatch_cpa_id,
            real["entry_reservation_id"],
            decoy["episode_id"],
            real["parent_order_id"],
            real["symbol"],
            real["strategy_id"],
            real["quantity_scale"],
            real["max_quantity"],
            real["max_quantity"],
            real["max_quantity"],
            iso_now(),
            iso_now(),
        ),
    )
    stop_price_scaled = 1000
    conn.execute(
        "INSERT INTO oto_expected_children (expected_child_spec_id, parent_client_order_id, "
        "contingent_authorization_id, symbol, side, max_quantity, quantity_scale, "
        "stop_price, price_scale, order_type, time_in_force, created_at) "
        "VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, ?, 'stop', 'gtc', ?)",
        (
            mismatch_child_spec_id,
            real["parent_order_id"],
            mismatch_cpa_id,
            real["symbol"],
            real["max_quantity"],
            real["quantity_scale"],
            stop_price_scaled,
            real["price_scale"],
            iso_now(),
        ),
    )
    real_child_quantity = real["max_quantity"] / (10 ** real["quantity_scale"])
    real_child_stop_price = stop_price_scaled / (10 ** real["price_scale"])
    seed_order(
        conn,
        mismatch_child_order_id,
        real["strategy_id"],
        real["symbol"],
        side="sell",
        order_type="stop",
        status="submitted",
        time_in_force="gtc",
        quantity=real_child_quantity,
        stop_price=real_child_stop_price,
        broker_order_id=f"brk-{mismatch_child_order_id}",
        filled_quantity=0.0,
    )
    conn.execute(
        "INSERT INTO oto_children (expected_child_spec_id, child_client_order_id, resolved_at) "
        "VALUES (?, ?, ?)",
        (mismatch_child_spec_id, mismatch_child_order_id, iso_now()),
    )
    conn.commit()

    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, parent_entry_reservation_id, "
            "originating_contingent_authorization_id, reservation_kind, strategy_id, symbol, "
            "quantity_scale, price_scale, requested_quantity, granted_quantity, "
            "remaining_quantity, state, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, 'protective_stop', ?, ?, ?, ?, ?, ?, ?, 'RESERVED', ?, ?)",
            (
                "cr-epi-mismatch",
                real["trigger_key"],
                decoy["episode_id"],
                real["entry_reservation_id"],
                mismatch_cpa_id,
                real["strategy_id"],
                real["symbol"],
                real["quantity_scale"],
                real["price_scale"],
                real["max_quantity"],
                real["max_quantity"],
                real["max_quantity"],
                iso_now(),
                iso_now(),
            ),
        )


def test_v5_oto_child_insert_rejected_when_reservation_is_partial_not_full_coverage(
    conn, seeded_converted_oto
):
    """Even though `granted_quantity` <= `oec.max_quantity`, a reservation
    that covers less than the child order's *entire* currently-open
    (unfilled) quantity must be rejected -- a resolved OTO stop-loss child
    may never be left partially unprotected."""
    with pytest.raises(sqlite3.IntegrityError):
        seeded_converted_oto.insert_reserved_close(
            granted_quantity=seeded_converted_oto.max_quantity // 2
        )


def test_v5_oto_child_identity_assignment_rejected_when_child_partially_fills_after_insert(
    conn, seeded_converted_oto
):
    """A `granted_quantity` that exactly covered the child's fully-open
    quantity at INSERT time must be re-proven still exact at identity-
    assignment time -- a partial fill landing in between must invalidate a
    reservation that no longer equals the currently-open quantity."""
    close_id = seeded_converted_oto.insert_reserved_close()
    conn.execute(
        "UPDATE orders SET status='partially_filled', filled_quantity=20.0 "
        "WHERE client_order_id=?",
        (seeded_converted_oto.child_client_order_id,),
    )
    conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE close_reservations SET expected_client_order_id=?, "
            "client_order_id_scheme='oto_child_v1', client_order_id_scheme_version=1, "
            "identity_source_type='oto_expected_child', identity_source_id=? "
            "WHERE close_reservation_id=?",
            (
                seeded_converted_oto.child_client_order_id,
                seeded_converted_oto.expected_child_spec_id,
                close_id,
            ),
        )


NON_IDENTITY_FIELD_MUTATIONS: list[tuple[str, str]] = [
    ("quantity_scale", "quantity_scale = 9"),
    ("price_scale", "price_scale = 9"),
    ("requested_quantity", "requested_quantity = requested_quantity + 1"),
    (
        "granted_and_remaining_quantity",
        # Decreasing both in lockstep (rather than increasing) keeps the
        # pre-existing `granted_quantity <= requested_quantity` CHECK
        # satisfied, so a rejection here can only come from the new
        # identity-only guard, never from that unrelated constraint.
        "granted_quantity = granted_quantity - 1, remaining_quantity = remaining_quantity - 1",
    ),
    (
        "filled_and_remaining_quantity",
        "filled_quantity = filled_quantity + 1, remaining_quantity = remaining_quantity - 1",
    ),
    (
        "released_and_remaining_quantity",
        "released_quantity = released_quantity + 1, remaining_quantity = remaining_quantity - 1",
    ),
]


@pytest.mark.parametrize(
    "name,set_fragment",
    NON_IDENTITY_FIELD_MUTATIONS,
    ids=[m[0] for m in NON_IDENTITY_FIELD_MUTATIONS],
)
def test_v5_identity_assignment_rejected_when_non_identity_field_also_changes(
    conn, seeded_converted_oto, name, set_fragment
):
    """A single UPDATE statement that both assigns identity and mutates any
    other column must be rejected in full -- identity assignment is
    identity-only, never a vehicle for smuggling an economic change past
    the triggers that would otherwise guard it on its own UPDATE OF list."""
    close_id = seeded_converted_oto.insert_reserved_close()
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "UPDATE close_reservations SET expected_client_order_id=?, "
            "client_order_id_scheme='oto_child_v1', client_order_id_scheme_version=1, "
            "identity_source_type='oto_expected_child', identity_source_id=?, "
            + set_fragment
            + " WHERE close_reservation_id=?",
            (
                seeded_converted_oto.child_client_order_id,
                seeded_converted_oto.expected_child_spec_id,
                close_id,
            ),
        )
