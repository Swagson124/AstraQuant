"""Tests for tradebot.execution.admission.phase7e_admission_verdict_schema:
the append-only `admission_verdicts` migration, on top of
`schema.init_schema` + `phase7b_schema.migrate_phase7b_schema` +
`phase7d_schema.migrate_phase7d_schema*`."""

from __future__ import annotations

import sqlite3
import subprocess
import sys
import textwrap
from datetime import UTC, datetime

import pytest

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission import phase7d_schema
from tradebot.execution.admission import phase7e_admission_verdict_schema as p
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.schema import init_schema


def _table_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
    return {r["name"] for r in rows}


def _trigger_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type = 'trigger'").fetchall()
    return {r["name"] for r in rows}


def _fresh_prerequisite_conn(tmp_path, name: str = "phase7e.sqlite3") -> sqlite3.Connection:
    c = open_connection(tmp_path / name)
    init_schema(c)
    c.commit()
    migrate_phase7b_schema(c)
    phase7d_schema.migrate_phase7d_schema(c)
    phase7d_schema.migrate_phase7d_schema_v2(c)
    phase7d_schema.migrate_phase7d_schema_v3(c)
    phase7d_schema.migrate_phase7d_schema_v4(c)
    phase7d_schema.migrate_phase7d_schema_v5(c)
    phase7d_schema.migrate_phase7d_schema_v6(c)
    return c


@pytest.fixture
def conn(tmp_path) -> sqlite3.Connection:
    c = _fresh_prerequisite_conn(tmp_path)
    result = p.migrate_phase7e_schema(c)
    assert result == "APPLIED"
    return c


class TestFreshInstall:
    def test_applied_returns_applied(self, tmp_path):
        c = _fresh_prerequisite_conn(tmp_path)
        assert p.migrate_phase7e_schema(c) == "APPLIED"

    def test_creates_expected_table(self, conn):
        assert "admission_verdicts" in _table_names(conn)

    def test_creates_expected_triggers(self, conn):
        names = _trigger_names(conn)
        assert "trg_admission_verdicts_immutable_update" in names
        assert "trg_admission_verdicts_immutable_delete" in names

    def test_writes_ledger_row(self, conn):
        row = conn.execute(
            "SELECT * FROM schema_migrations WHERE migration_version = ?",
            (p.MIGRATION_VERSION,),
        ).fetchone()
        assert row is not None
        assert row["migration_checksum"] == p.MIGRATION_CHECKSUM

    def test_injectable_clock_is_used(self, tmp_path):
        c = _fresh_prerequisite_conn(tmp_path)
        fixed = datetime(2026, 1, 1, tzinfo=UTC)
        p.migrate_phase7e_schema(c, now=fixed)
        row = c.execute(
            "SELECT applied_at FROM schema_migrations WHERE migration_version = ?",
            (p.MIGRATION_VERSION,),
        ).fetchone()
        assert row["applied_at"] == p._exact_epoch_microseconds(fixed)

    def test_rejects_naive_now(self, tmp_path):
        c = _fresh_prerequisite_conn(tmp_path)
        with pytest.raises(ValueError):
            p.migrate_phase7e_schema(c, now=datetime(2026, 1, 1))


class TestNoop:
    def test_second_call_is_noop(self, conn):
        assert p.migrate_phase7e_schema(conn) == "NOOP"

    def test_noop_detects_checksum_drift(self, conn):
        conn.execute(
            "UPDATE schema_migrations SET migration_checksum = 'tampered' "
            "WHERE migration_version = ?",
            (p.MIGRATION_VERSION,),
        )
        conn.commit()
        with pytest.raises(p.Phase7EMigrationDriftError):
            p.migrate_phase7e_schema(conn)

    def test_noop_detects_fingerprint_drift_on_dropped_trigger(self, conn):
        conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
        conn.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema(conn)

    def test_noop_detects_fingerprint_drift_on_altered_index(self, conn):
        conn.execute("DROP INDEX idx_admission_verdicts_control_epoch")
        conn.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema(conn)


class TestPrerequisite:
    def test_rejects_missing_schema_init(self, tmp_path):
        c = open_connection(tmp_path / "no_init.sqlite3")
        with pytest.raises(p.Phase7ESchemaPrerequisiteError):
            p.migrate_phase7e_schema(c)

    def test_rejects_missing_phase7b(self, tmp_path):
        c = open_connection(tmp_path / "no_7b.sqlite3")
        init_schema(c)
        c.commit()
        with pytest.raises(p.Phase7ESchemaPrerequisiteError):
            p.migrate_phase7e_schema(c)

    def test_rejects_missing_phase7d(self, tmp_path):
        c = open_connection(tmp_path / "no_7d.sqlite3")
        init_schema(c)
        c.commit()
        migrate_phase7b_schema(c)
        with pytest.raises(p.Phase7ESchemaPrerequisiteError):
            p.migrate_phase7e_schema(c)

    def test_prerequisite_error_names_missing_tables(self, tmp_path):
        c = open_connection(tmp_path / "partial.sqlite3")
        init_schema(c)
        c.commit()
        with pytest.raises(p.Phase7ESchemaPrerequisiteError, match="risk_evaluation_attempts"):
            p.migrate_phase7e_schema(c)


class TestRollback:
    @pytest.mark.parametrize("fail_at", ["new_tables", "triggers", "ledger_row"])
    def test_injected_failure_rolls_back_atomically(self, tmp_path, fail_at):
        c = _fresh_prerequisite_conn(tmp_path)
        with pytest.raises(p.InjectedPhase7EMigrationFailure):
            p.migrate_phase7e_schema(c, fail_at=fail_at)
        assert "admission_verdicts" not in _table_names(c)
        assert (
            c.execute(
                "SELECT 1 FROM schema_migrations WHERE migration_version = ?",
                (p.MIGRATION_VERSION,),
            ).fetchone()
            is None
        )
        # a clean retry after the injected failure must still succeed
        assert p.migrate_phase7e_schema(c) == "APPLIED"

    def test_pragma_foreign_keys_restored_after_success(self, tmp_path):
        c = _fresh_prerequisite_conn(tmp_path)
        c.execute("PRAGMA foreign_keys = ON")
        p.migrate_phase7e_schema(c)
        assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1

    def test_pragma_foreign_keys_restored_after_rollback(self, tmp_path):
        c = _fresh_prerequisite_conn(tmp_path)
        c.execute("PRAGMA foreign_keys = ON")
        with pytest.raises(p.InjectedPhase7EMigrationFailure):
            p.migrate_phase7e_schema(c, fail_at="new_tables")
        assert c.execute("PRAGMA foreign_keys").fetchone()[0] == 1


class TestRetainedLock:
    def test_rejects_when_connection_already_in_transaction(self, tmp_path):
        """A retained admission transaction (the future RiskContextService's
        single BEGIN IMMEDIATE spanning an entire admission unit) must never
        be able to trigger a nested schema migration -- migrations are a
        bootstrap-time step, run strictly before any retained transaction
        opens. SQLite itself refuses a nested BEGIN, which this asserts
        propagates as a clear failure rather than silently corrupting state."""
        c = _fresh_prerequisite_conn(tmp_path)
        c.execute("BEGIN IMMEDIATE")
        try:
            with pytest.raises(sqlite3.OperationalError):
                p.migrate_phase7e_schema(c)
        finally:
            c.rollback()
        # the connection must remain usable afterward
        assert p.migrate_phase7e_schema(c) == "APPLIED"


class TestReplayAndCorruption:
    def test_insert_and_read_back_a_verdict_row(self, conn):
        # Seed the minimal upstream evidence this table's FKs require.
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES ('trg-1', 'tk-1', 'strategy_signal', '2026-01-01T00:00:00+00:00')"
        )
        conn.execute(
            "INSERT INTO risk_evaluation_attempts "
            "(attempt_id, trigger_key, attempt_number, ownership_token, state, claimed_at, "
            "lease_expires_at, counts_toward_evidence_limit) "
            "VALUES ('att-1', 'tk-1', 1, 'owner-1', 'CLAIMED', 1735689600000000, "
            "1735689600000000, 0)"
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
            ") VALUES ("
            "'vrd-1', 'tk-1', 'att-1', 'ph-1', 2, 1, 'acc-1', 'led-1', 'bar-1', 'SPY', "
            "100000000, 1000000, 10000, 8, 2, 2, '[]', 'REJECTED', 'position_limit_exceeded', "
            "NULL, NULL, NULL, NULL, '{}', "
            "'0000000000000000000000000000000000000000000000000000000000000000', "
            "'2026-01-01T00:00:00+00:00'"
            ")"
        )
        conn.commit()
        row = conn.execute("SELECT * FROM admission_verdicts WHERE trigger_key = 'tk-1'").fetchone()
        assert row["outcome"] == "REJECTED"
        assert row["verdict_hash"].__len__() == 64

    def test_update_is_rejected(self, conn):
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES ('trg-1', 'tk-1', 'strategy_signal', '2026-01-01T00:00:00+00:00')"
        )
        conn.execute(
            "INSERT INTO risk_evaluation_attempts "
            "(attempt_id, trigger_key, attempt_number, ownership_token, state, claimed_at, "
            "lease_expires_at, counts_toward_evidence_limit) "
            "VALUES ('att-1', 'tk-1', 1, 'owner-1', 'CLAIMED', 1735689600000000, "
            "1735689600000000, 0)"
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
            ") VALUES ("
            "'vrd-1', 'tk-1', 'att-1', 'ph-1', 2, 1, 'acc-1', 'led-1', 'bar-1', 'SPY', "
            "100000000, 1000000, 10000, 8, 2, 2, '[]', 'REJECTED', 'position_limit_exceeded', "
            "NULL, NULL, NULL, NULL, '{}', "
            "'0000000000000000000000000000000000000000000000000000000000000000', "
            "'2026-01-01T00:00:00+00:00'"
            ")"
        )
        conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute(
                "UPDATE admission_verdicts SET outcome = 'ADMITTED' WHERE trigger_key = 'tk-1'"
            )
        conn.rollback()

    def test_delete_is_rejected(self, conn):
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES ('trg-1', 'tk-1', 'strategy_signal', '2026-01-01T00:00:00+00:00')"
        )
        conn.execute(
            "INSERT INTO risk_evaluation_attempts "
            "(attempt_id, trigger_key, attempt_number, ownership_token, state, claimed_at, "
            "lease_expires_at, counts_toward_evidence_limit) "
            "VALUES ('att-1', 'tk-1', 1, 'owner-1', 'CLAIMED', 1735689600000000, "
            "1735689600000000, 0)"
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
            ") VALUES ("
            "'vrd-1', 'tk-1', 'att-1', 'ph-1', 2, 1, 'acc-1', 'led-1', 'bar-1', 'SPY', "
            "100000000, 1000000, 10000, 8, 2, 2, '[]', 'REJECTED', 'position_limit_exceeded', "
            "NULL, NULL, NULL, NULL, '{}', "
            "'0000000000000000000000000000000000000000000000000000000000000000', "
            "'2026-01-01T00:00:00+00:00'"
            ")"
        )
        conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM admission_verdicts WHERE trigger_key = 'tk-1'")
        conn.rollback()

    def test_admitted_outcome_requires_reservation_identities(self, conn):
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES ('trg-1', 'tk-1', 'strategy_signal', '2026-01-01T00:00:00+00:00')"
        )
        conn.execute(
            "INSERT INTO risk_evaluation_attempts "
            "(attempt_id, trigger_key, attempt_number, ownership_token, state, claimed_at, "
            "lease_expires_at, counts_toward_evidence_limit) "
            "VALUES ('att-1', 'tk-1', 1, 'owner-1', 'CLAIMED', 1735689600000000, "
            "1735689600000000, 0)"
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO admission_verdicts ("
                "verdict_id, trigger_key, attempt_id, policy_hash, policy_schema_version, "
                "evaluator_version, account_snapshot_identity, "
                "exposure_ledger_snapshot_identity, market_context_bar_identity, "
                "candidate_symbol, candidate_quantity_scaled, candidate_notional_scaled, "
                "candidate_risk_amount_scaled, quantity_scale, price_scale, money_scale, "
                "guard_findings_json, outcome, rejection_reason, entry_reservation_id, "
                "contingent_authorization_id, control_epoch_id, liquidation_batch_id, "
                "canonical_json, verdict_hash, evaluated_at"
                ") VALUES ("
                "'vrd-1', 'tk-1', 'att-1', 'ph-1', 2, 1, 'acc-1', 'led-1', 'bar-1', 'SPY', "
                "100000000, 1000000, 10000, 8, 2, 2, '[]', 'ADMITTED', NULL, "
                "NULL, NULL, NULL, NULL, '{}', "
                "'0000000000000000000000000000000000000000000000000000000000000000', "
                "'2026-01-01T00:00:00+00:00'"
                ")"
            )
        conn.rollback()


def test_python_dash_o_regression(tmp_path):
    """No bare `assert` in production code -- proves every fail-closed
    check remains active under `python -O` (assertions stripped)."""
    db_path = tmp_path / "phase7e_optimized.sqlite3"
    script = textwrap.dedent(f"""
        import sqlite3
        from pathlib import Path
        from tradebot.core.sqlite_util import open_connection
        from tradebot.execution.admission import phase7d_schema
        from tradebot.execution.admission import phase7e_admission_verdict_schema as p
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.schema import init_schema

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
        first_result = p.migrate_phase7e_schema(conn)
        if first_result != "APPLIED":
            raise SystemExit(f"expected APPLIED, got {{first_result!r}}")
        second_result = p.migrate_phase7e_schema(conn)
        if second_result != "NOOP":
            raise SystemExit(f"expected NOOP, got {{second_result!r}}")

        conn.execute("UPDATE schema_migrations SET migration_checksum = 'x' "
                     "WHERE migration_version = ?", (p.MIGRATION_VERSION,))
        conn.commit()
        try:
            p.migrate_phase7e_schema(conn)
            raise SystemExit("expected Phase7EMigrationDriftError")
        except p.Phase7EMigrationDriftError:
            pass
        print("OK")
        """)
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr


# --- v2: additive atr_evidence_identity column (independent-review
# remediation, Finding 4). `MIGRATION_VERSION` (v1, above) is a pushed,
# potentially-already-applied migration -- its own DDL/checksum are left
# completely untouched here; v2 only ever adds the one new column. ---


@pytest.fixture
def conn_v1(tmp_path) -> sqlite3.Connection:
    c = _fresh_prerequisite_conn(tmp_path, name="phase7e_v2.sqlite3")
    result = p.migrate_phase7e_schema(c)
    assert result == "APPLIED"
    return c


class TestV2AtrEvidenceIdentityCompanionTable:
    def test_applied_returns_applied(self, conn_v1):
        assert p.migrate_phase7e_schema_v2(conn_v1) == "APPLIED"

    def test_creates_expected_table(self, conn_v1):
        p.migrate_phase7e_schema_v2(conn_v1)
        assert "admission_verdict_atr_evidence" in _table_names(conn_v1)

    def test_creates_expected_triggers(self, conn_v1):
        p.migrate_phase7e_schema_v2(conn_v1)
        names = _trigger_names(conn_v1)
        assert "trg_admission_verdict_atr_evidence_immutable_update" in names
        assert "trg_admission_verdict_atr_evidence_immutable_delete" in names

    def test_writes_ledger_row(self, conn_v1):
        p.migrate_phase7e_schema_v2(conn_v1)
        row = conn_v1.execute(
            "SELECT * FROM schema_migrations WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V2,),
        ).fetchone()
        assert row is not None
        assert row["migration_checksum"] == p.MIGRATION_CHECKSUM_V2

    def test_rejects_when_v1_has_not_run(self, tmp_path):
        c = _fresh_prerequisite_conn(tmp_path, name="no_v1.sqlite3")
        with pytest.raises(p.Phase7ESchemaPrerequisiteError):
            p.migrate_phase7e_schema_v2(c)

    def test_second_call_is_noop(self, conn_v1):
        p.migrate_phase7e_schema_v2(conn_v1)
        assert p.migrate_phase7e_schema_v2(conn_v1) == "NOOP"

    def test_noop_does_not_disturb_v1s_own_fingerprint_check(self, conn_v1):
        """The exact regression this table design exists to avoid: v1's
        own already-pushed fingerprint check must still pass on a NOOP
        re-invocation after v2 has applied."""
        p.migrate_phase7e_schema_v2(conn_v1)
        assert p.migrate_phase7e_schema(conn_v1) == "NOOP"

    def test_noop_detects_checksum_drift(self, conn_v1):
        p.migrate_phase7e_schema_v2(conn_v1)
        conn_v1.execute(
            "UPDATE schema_migrations SET migration_checksum = 'tampered' "
            "WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V2,),
        )
        conn_v1.commit()
        with pytest.raises(p.Phase7EMigrationDriftError):
            p.migrate_phase7e_schema_v2(conn_v1)

    def test_noop_detects_fingerprint_drift_on_dropped_trigger(self, conn_v1):
        p.migrate_phase7e_schema_v2(conn_v1)
        conn_v1.execute("DROP TRIGGER trg_admission_verdict_atr_evidence_immutable_update")
        conn_v1.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v2(conn_v1)

    def test_rollback_on_injected_new_tables_failure_leaves_no_table_and_no_ledger_row(
        self, conn_v1
    ):
        with pytest.raises(p.InjectedPhase7EMigrationFailure):
            p.migrate_phase7e_schema_v2(conn_v1, fail_at="new_tables")
        conn_v1.rollback()
        assert "admission_verdict_atr_evidence" not in _table_names(conn_v1)
        row = conn_v1.execute(
            "SELECT * FROM schema_migrations WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V2,),
        ).fetchone()
        assert row is None

    def test_rollback_on_injected_triggers_failure_leaves_no_ledger_row(self, conn_v1):
        with pytest.raises(p.InjectedPhase7EMigrationFailure):
            p.migrate_phase7e_schema_v2(conn_v1, fail_at="triggers")
        conn_v1.rollback()
        row = conn_v1.execute(
            "SELECT * FROM schema_migrations WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V2,),
        ).fetchone()
        assert row is None

    def _seed_verdict(self, conn: sqlite3.Connection) -> None:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES ('trg-v2', 'tk-v2', 'strategy_signal', '2026-01-01T00:00:00+00:00')"
        )
        conn.execute(
            "INSERT INTO risk_evaluation_attempts "
            "(attempt_id, trigger_key, attempt_number, ownership_token, state, claimed_at, "
            "lease_expires_at, counts_toward_evidence_limit) "
            "VALUES ('att-v2', 'tk-v2', 1, 'owner-1', 'CLAIMED', 1735689600000000, "
            "1735689600000000, 0)"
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
            ") VALUES ("
            "'vrd-v2', 'tk-v2', 'att-v2', 'ph-1', 2, 1, 'acc-1', 'led-1', 'bar-1', 'SPY', "
            "100000000, 1000000, 10000, 8, 2, 2, '[]', 'REJECTED', 'position_limit_exceeded', "
            "NULL, NULL, NULL, NULL, '{}', "
            "'0000000000000000000000000000000000000000000000000000000000000000', "
            "'2026-01-01T00:00:00+00:00'"
            ")"
        )
        conn.commit()

    def test_inserts_and_reads_back_atr_evidence_identity_for_a_verdict(self, conn_v1):
        p.migrate_phase7e_schema_v2(conn_v1)
        self._seed_verdict(conn_v1)
        conn_v1.execute(
            "INSERT INTO admission_verdict_atr_evidence (verdict_id, atr_evidence_identity) "
            "VALUES ('vrd-v2', ?)",
            ("a" * 64,),
        )
        conn_v1.commit()
        row = conn_v1.execute(
            "SELECT atr_evidence_identity FROM admission_verdict_atr_evidence "
            "WHERE verdict_id = 'vrd-v2'"
        ).fetchone()
        assert row["atr_evidence_identity"] == "a" * 64

    def test_a_verdict_with_no_companion_row_reads_back_as_no_row(self, conn_v1):
        p.migrate_phase7e_schema_v2(conn_v1)
        self._seed_verdict(conn_v1)
        row = conn_v1.execute(
            "SELECT atr_evidence_identity FROM admission_verdict_atr_evidence "
            "WHERE verdict_id = 'vrd-v2'"
        ).fetchone()
        assert row is None

    def test_update_is_rejected(self, conn_v1):
        p.migrate_phase7e_schema_v2(conn_v1)
        self._seed_verdict(conn_v1)
        conn_v1.execute(
            "INSERT INTO admission_verdict_atr_evidence (verdict_id, atr_evidence_identity) "
            "VALUES ('vrd-v2', ?)",
            ("a" * 64,),
        )
        conn_v1.commit()
        conn_v1.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn_v1.execute(
                "UPDATE admission_verdict_atr_evidence SET atr_evidence_identity = ? "
                "WHERE verdict_id = 'vrd-v2'",
                ("b" * 64,),
            )
        conn_v1.rollback()

    def test_delete_is_rejected(self, conn_v1):
        p.migrate_phase7e_schema_v2(conn_v1)
        self._seed_verdict(conn_v1)
        conn_v1.execute(
            "INSERT INTO admission_verdict_atr_evidence (verdict_id, atr_evidence_identity) "
            "VALUES ('vrd-v2', ?)",
            ("a" * 64,),
        )
        conn_v1.commit()
        conn_v1.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn_v1.execute(
                "DELETE FROM admission_verdict_atr_evidence WHERE verdict_id = 'vrd-v2'"
            )
        conn_v1.rollback()

    def test_rejects_non_64_hex_atr_evidence_identity(self, conn_v1):
        p.migrate_phase7e_schema_v2(conn_v1)
        self._seed_verdict(conn_v1)
        conn_v1.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.IntegrityError):
            conn_v1.execute(
                "INSERT INTO admission_verdict_atr_evidence (verdict_id, atr_evidence_identity) "
                "VALUES ('vrd-v2', 'too-short')"
            )
        conn_v1.rollback()


class TestV2VerifiesLiveV1FingerprintBeforeAnyV2Change:
    """Independent-review remediation (3rd round), Finding 4: v2 must
    never apply (or NOOP-pass) atop a v1 whose live trigger/table/index
    was dropped or altered -- it recomputes v1's own live fingerprint and
    compares it against v1's own recorded fingerprint every time it is
    called, before touching its own ledger row or DDL. v1's own bytes
    (`MIGRATION_CHECKSUM`, DDL, `compute_owned_schema_fingerprint`) must
    stay completely frozen -- these tests never modify them, only the
    live database objects v1 owns."""

    def test_rejects_first_apply_when_v1_trigger_already_dropped(self, conn_v1):
        """The exact reproduction: v1 applied, then its own immutable
        UPDATE trigger is dropped (e.g. by an out-of-band operator
        script), then v2 is asked to apply for the very first time on
        this connection -- v2 must refuse before creating its own table,
        never trusting that v1 already re-validated itself."""
        conn_v1.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
        conn_v1.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v2(conn_v1)
        assert "admission_verdict_atr_evidence" not in _table_names(conn_v1)
        row = conn_v1.execute(
            "SELECT * FROM schema_migrations WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V2,),
        ).fetchone()
        assert row is None

    def test_rejects_noop_when_v1_trigger_dropped_after_v2_already_applied(self, conn_v1):
        """v2 was already applied cleanly, but v1's own trigger is dropped
        afterward -- a later NOOP-shaped re-invocation of v2 (v1 itself is
        never re-invoked in this call sequence) must still catch it."""
        assert p.migrate_phase7e_schema_v2(conn_v1) == "APPLIED"
        conn_v1.execute("DROP TRIGGER trg_admission_verdicts_immutable_delete")
        conn_v1.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v2(conn_v1)

    def test_rejects_when_v1_owned_table_is_altered(self, conn_v1):
        """An `ALTER TABLE` on a v1-owned table changes its live
        `sqlite_master.sql` text -- v1's own fingerprint (which hashes
        that exact text) must therefore disagree, and v2 must refuse."""
        conn_v1.execute("ALTER TABLE admission_verdicts ADD COLUMN hostile_column TEXT")
        conn_v1.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v2(conn_v1)
        assert "admission_verdict_atr_evidence" not in _table_names(conn_v1)

    def test_rejects_when_v1_owned_index_is_dropped(self, conn_v1):
        conn_v1.execute("DROP INDEX idx_admission_verdicts_control_epoch")
        conn_v1.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v2(conn_v1)

    def test_v1s_own_recorded_row_is_never_mutated_by_a_rejected_v2_call(self, conn_v1):
        before = conn_v1.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (p.MIGRATION_VERSION,),
        ).fetchone()
        conn_v1.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
        conn_v1.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v2(conn_v1)
        after = conn_v1.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (p.MIGRATION_VERSION,),
        ).fetchone()
        assert after["migration_checksum"] == before["migration_checksum"] == p.MIGRATION_CHECKSUM
        assert after["schema_fingerprint"] == before["schema_fingerprint"]

    def test_a_real_v1_drift_error_does_not_prevent_a_later_v1_self_check_from_also_firing(
        self, conn_v1
    ):
        """v2's own check does not silently substitute for -- or disable
        -- v1's own independent NOOP fingerprint self-check; both remain
        active."""
        conn_v1.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
        conn_v1.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v2(conn_v1)
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema(conn_v1)

    def test_rejects_when_connection_already_in_transaction(self, conn_v1):
        """v2's entire read-prerequisite/decide/write sequence now runs
        inside its own single `BEGIN IMMEDIATE` -- it must never be able
        to nest inside an already-open transaction (mirroring v1's own
        `TestRetainedLock` proof)."""
        conn_v1.execute("BEGIN IMMEDIATE")
        try:
            with pytest.raises(sqlite3.OperationalError):
                p.migrate_phase7e_schema_v2(conn_v1)
        finally:
            conn_v1.rollback()
        # the connection must remain usable afterward
        assert p.migrate_phase7e_schema_v2(conn_v1) == "APPLIED"

    def test_a_clean_retry_after_a_v1_drift_rejection_still_succeeds_once_v1_is_restored(
        self, conn_v1
    ):
        conn_v1.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
        conn_v1.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v2(conn_v1)
        # Restoring the exact v1-owned trigger DDL (never mutating v1's
        # own recorded checksum/fingerprint) makes the live fingerprint
        # agree again, and v2 can proceed.
        for stmt in p.TRIGGER_DDL:
            conn_v1.execute(stmt)
        conn_v1.commit()
        assert p.migrate_phase7e_schema_v2(conn_v1) == "APPLIED"


def test_python_dash_o_regression_v2_detects_v1_drift(tmp_path):
    """No bare `assert` in production code -- proves the v1-live-
    fingerprint fail-closed check (independent-review remediation, 3rd
    round, Finding 4) remains active under `python -O` (assertions
    stripped)."""
    db_path = tmp_path / "phase7e_v2_optimized.sqlite3"
    script = textwrap.dedent(f"""
        import sqlite3
        from pathlib import Path
        from tradebot.core.sqlite_util import open_connection
        from tradebot.execution.admission import phase7d_schema
        from tradebot.execution.admission import phase7e_admission_verdict_schema as p
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.schema import init_schema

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
        if p.migrate_phase7e_schema(conn) != "APPLIED":
            raise SystemExit("expected v1 APPLIED")

        conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
        conn.commit()
        try:
            p.migrate_phase7e_schema_v2(conn)
            raise SystemExit("expected Phase7ESchemaFingerprintDriftError")
        except p.Phase7ESchemaFingerprintDriftError:
            pass
        if "admission_verdict_atr_evidence" in {{
            r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }}:
            raise SystemExit("v2 table must not exist after a v1-drift rejection")
        print("OK")
        """)
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr


# --- v3: additive admission_verdict_atr_stable_identity companion table
# (independent-review remediation, 3rd round, Finding 3). Neither v1's nor
# v2's own DDL/checksum are touched here. ---


@pytest.fixture
def conn_v2(tmp_path) -> sqlite3.Connection:
    c = _fresh_prerequisite_conn(tmp_path, name="phase7e_v3.sqlite3")
    assert p.migrate_phase7e_schema(c) == "APPLIED"
    assert p.migrate_phase7e_schema_v2(c) == "APPLIED"
    return c


class TestV3AtrStableIdentityCompanionTable:
    def test_applied_returns_applied(self, conn_v2):
        assert p.migrate_phase7e_schema_v3(conn_v2) == "APPLIED"

    def test_creates_expected_table(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        assert "admission_verdict_atr_stable_identity" in _table_names(conn_v2)

    def test_creates_expected_triggers(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        names = _trigger_names(conn_v2)
        assert "trg_admission_verdict_atr_stable_identity_immutable_update" in names
        assert "trg_admission_verdict_atr_stable_identity_immutable_delete" in names

    def test_writes_ledger_row(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        row = conn_v2.execute(
            "SELECT * FROM schema_migrations WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V3,),
        ).fetchone()
        assert row is not None
        assert row["migration_checksum"] == p.MIGRATION_CHECKSUM_V3

    def test_rejects_when_v1_has_not_run(self, tmp_path):
        c = _fresh_prerequisite_conn(tmp_path, name="no_v1_v3.sqlite3")
        with pytest.raises(p.Phase7ESchemaPrerequisiteError):
            p.migrate_phase7e_schema_v3(c)

    def test_rejects_when_v2_has_not_run(self, tmp_path):
        c = _fresh_prerequisite_conn(tmp_path, name="no_v2_v3.sqlite3")
        assert p.migrate_phase7e_schema(c) == "APPLIED"
        with pytest.raises(p.Phase7ESchemaPrerequisiteError):
            p.migrate_phase7e_schema_v3(c)

    def test_second_call_is_noop(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        assert p.migrate_phase7e_schema_v3(conn_v2) == "NOOP"

    def test_noop_does_not_disturb_v1_or_v2s_own_fingerprint_checks(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        assert p.migrate_phase7e_schema(conn_v2) == "NOOP"
        assert p.migrate_phase7e_schema_v2(conn_v2) == "NOOP"

    def test_noop_detects_own_checksum_drift(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        conn_v2.execute(
            "UPDATE schema_migrations SET migration_checksum = 'tampered' "
            "WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V3,),
        )
        conn_v2.commit()
        with pytest.raises(p.Phase7EMigrationDriftError):
            p.migrate_phase7e_schema_v3(conn_v2)

    def test_noop_detects_own_fingerprint_drift_on_dropped_trigger(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        conn_v2.execute("DROP TRIGGER trg_admission_verdict_atr_stable_identity_immutable_update")
        conn_v2.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v3(conn_v2)

    def test_rejects_first_apply_when_v1_trigger_already_dropped(self, conn_v2):
        conn_v2.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
        conn_v2.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v3(conn_v2)
        assert "admission_verdict_atr_stable_identity" not in _table_names(conn_v2)

    def test_rejects_first_apply_when_v2_trigger_already_dropped(self, conn_v2):
        conn_v2.execute("DROP TRIGGER trg_admission_verdict_atr_evidence_immutable_update")
        conn_v2.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v3(conn_v2)
        assert "admission_verdict_atr_stable_identity" not in _table_names(conn_v2)

    def test_rejects_noop_when_v2_trigger_dropped_after_v3_already_applied(self, conn_v2):
        assert p.migrate_phase7e_schema_v3(conn_v2) == "APPLIED"
        conn_v2.execute("DROP TRIGGER trg_admission_verdict_atr_evidence_immutable_delete")
        conn_v2.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v3(conn_v2)

    def test_v1_and_v2_recorded_rows_never_mutated_by_a_rejected_v3_call(self, conn_v2):
        v1_before = conn_v2.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (p.MIGRATION_VERSION,),
        ).fetchone()
        v2_before = conn_v2.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V2,),
        ).fetchone()
        conn_v2.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
        conn_v2.commit()
        with pytest.raises(p.Phase7ESchemaFingerprintDriftError):
            p.migrate_phase7e_schema_v3(conn_v2)
        v1_after = conn_v2.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (p.MIGRATION_VERSION,),
        ).fetchone()
        v2_after = conn_v2.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V2,),
        ).fetchone()
        assert tuple(v1_after) == tuple(v1_before)
        assert tuple(v2_after) == tuple(v2_before)

    def test_rollback_on_injected_new_tables_failure_leaves_no_table_and_no_ledger_row(
        self, conn_v2
    ):
        with pytest.raises(p.InjectedPhase7EMigrationFailure):
            p.migrate_phase7e_schema_v3(conn_v2, fail_at="new_tables")
        conn_v2.rollback()
        assert "admission_verdict_atr_stable_identity" not in _table_names(conn_v2)
        row = conn_v2.execute(
            "SELECT * FROM schema_migrations WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V3,),
        ).fetchone()
        assert row is None

    def test_rollback_on_injected_triggers_failure_leaves_no_ledger_row(self, conn_v2):
        with pytest.raises(p.InjectedPhase7EMigrationFailure):
            p.migrate_phase7e_schema_v3(conn_v2, fail_at="triggers")
        conn_v2.rollback()
        row = conn_v2.execute(
            "SELECT * FROM schema_migrations WHERE migration_version = ?",
            (p.MIGRATION_VERSION_V3,),
        ).fetchone()
        assert row is None

    def test_rejects_when_connection_already_in_transaction(self, conn_v2):
        conn_v2.execute("BEGIN IMMEDIATE")
        try:
            with pytest.raises(sqlite3.OperationalError):
                p.migrate_phase7e_schema_v3(conn_v2)
        finally:
            conn_v2.rollback()
        assert p.migrate_phase7e_schema_v3(conn_v2) == "APPLIED"

    def _seed_verdict(self, conn: sqlite3.Connection) -> None:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES ('trg-v3', 'tk-v3', 'strategy_signal', '2026-01-01T00:00:00+00:00')"
        )
        conn.execute(
            "INSERT INTO risk_evaluation_attempts "
            "(attempt_id, trigger_key, attempt_number, ownership_token, state, claimed_at, "
            "lease_expires_at, counts_toward_evidence_limit) "
            "VALUES ('att-v3', 'tk-v3', 1, 'owner-1', 'CLAIMED', 1735689600000000, "
            "1735689600000000, 0)"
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
            ") VALUES ("
            "'vrd-v3', 'tk-v3', 'att-v3', 'ph-1', 2, 1, 'acc-1', 'led-1', 'bar-1', 'SPY', "
            "100000000, 1000000, 10000, 8, 2, 2, '[]', 'REJECTED', 'position_limit_exceeded', "
            "NULL, NULL, NULL, NULL, '{}', "
            "'0000000000000000000000000000000000000000000000000000000000000000', "
            "'2026-01-01T00:00:00+00:00'"
            ")"
        )
        conn.commit()

    def test_inserts_and_reads_back_stable_identity_and_acquired_at(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        self._seed_verdict(conn_v2)
        conn_v2.execute(
            "INSERT INTO admission_verdict_atr_stable_identity "
            "(verdict_id, atr_evidence_acquired_at, atr_stable_evidence_identity) "
            "VALUES ('vrd-v3', '2026-01-01T00:00:00+00:00', ?)",
            ("s" * 64,),
        )
        conn_v2.commit()
        row = conn_v2.execute(
            "SELECT atr_evidence_acquired_at, atr_stable_evidence_identity "
            "FROM admission_verdict_atr_stable_identity WHERE verdict_id = 'vrd-v3'"
        ).fetchone()
        assert row["atr_evidence_acquired_at"] == "2026-01-01T00:00:00+00:00"
        assert row["atr_stable_evidence_identity"] == "s" * 64

    def test_a_verdict_with_no_companion_row_reads_back_as_no_row(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        self._seed_verdict(conn_v2)
        row = conn_v2.execute(
            "SELECT atr_stable_evidence_identity FROM admission_verdict_atr_stable_identity "
            "WHERE verdict_id = 'vrd-v3'"
        ).fetchone()
        assert row is None

    def test_update_is_rejected(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        self._seed_verdict(conn_v2)
        conn_v2.execute(
            "INSERT INTO admission_verdict_atr_stable_identity "
            "(verdict_id, atr_evidence_acquired_at, atr_stable_evidence_identity) "
            "VALUES ('vrd-v3', '2026-01-01T00:00:00+00:00', ?)",
            ("s" * 64,),
        )
        conn_v2.commit()
        conn_v2.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn_v2.execute(
                "UPDATE admission_verdict_atr_stable_identity "
                "SET atr_stable_evidence_identity = ? WHERE verdict_id = 'vrd-v3'",
                ("t" * 64,),
            )
        conn_v2.rollback()

    def test_delete_is_rejected(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        self._seed_verdict(conn_v2)
        conn_v2.execute(
            "INSERT INTO admission_verdict_atr_stable_identity "
            "(verdict_id, atr_evidence_acquired_at, atr_stable_evidence_identity) "
            "VALUES ('vrd-v3', '2026-01-01T00:00:00+00:00', ?)",
            ("s" * 64,),
        )
        conn_v2.commit()
        conn_v2.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn_v2.execute(
                "DELETE FROM admission_verdict_atr_stable_identity WHERE verdict_id = 'vrd-v3'"
            )
        conn_v2.rollback()

    def test_rejects_non_64_hex_stable_identity(self, conn_v2):
        p.migrate_phase7e_schema_v3(conn_v2)
        self._seed_verdict(conn_v2)
        conn_v2.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.IntegrityError):
            conn_v2.execute(
                "INSERT INTO admission_verdict_atr_stable_identity "
                "(verdict_id, atr_evidence_acquired_at, atr_stable_evidence_identity) "
                "VALUES ('vrd-v3', '2026-01-01T00:00:00+00:00', 'too-short')"
            )
        conn_v2.rollback()


def test_python_dash_o_regression_v3_detects_v2_drift(tmp_path):
    """No bare `assert` in production code -- proves the v2-live-
    fingerprint fail-closed check v3 performs (independent-review
    remediation, 3rd round, Finding 3/4) remains active under
    `python -O` (assertions stripped)."""
    db_path = tmp_path / "phase7e_v3_optimized.sqlite3"
    script = textwrap.dedent(f"""
        import sqlite3
        from pathlib import Path
        from tradebot.core.sqlite_util import open_connection
        from tradebot.execution.admission import phase7d_schema
        from tradebot.execution.admission import phase7e_admission_verdict_schema as p
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.schema import init_schema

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
        if p.migrate_phase7e_schema(conn) != "APPLIED":
            raise SystemExit("expected v1 APPLIED")
        if p.migrate_phase7e_schema_v2(conn) != "APPLIED":
            raise SystemExit("expected v2 APPLIED")

        conn.execute("DROP TRIGGER trg_admission_verdict_atr_evidence_immutable_update")
        conn.commit()
        try:
            p.migrate_phase7e_schema_v3(conn)
            raise SystemExit("expected Phase7ESchemaFingerprintDriftError")
        except p.Phase7ESchemaFingerprintDriftError:
            pass
        if "admission_verdict_atr_stable_identity" in {{
            r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }}:
            raise SystemExit("v3 table must not exist after a v2-drift rejection")
        print("OK")
        """)
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
