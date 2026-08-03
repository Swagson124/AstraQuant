"""Phase 7E production schema and migration: the append-only canonical
admission verdict/evidence record (final trusted admission/runtime
composition slice), on top of `schema.py`, `phase7b_schema.py`, and
`phase7d_schema.py`.

Must run strictly after `schema.init_schema(conn)`,
`phase7b_schema.migrate_phase7b_schema(conn)`, and
`phase7d_schema.migrate_phase7d_schema*(conn)` on the same connection --
`migrate_phase7e_schema` raises `Phase7ESchemaPrerequisiteError` fail-closed
if any required prerequisite table is missing, rather than silently
creating a shape of its own that could collide with, or be silently
reverted by, one of those migrations run afterward.

One genuinely new, pure-additive, append-only table:

- `admission_verdicts`: one immutable row per `trigger_key`, binding the
  exact evidence a trusted admission decision was made from -- policy
  hash/schema/evaluator version, broker/account snapshot identity,
  exposure-ledger snapshot identity, market/ATR/bar evidence identity,
  candidate economics (scaled quantity/notional/risk amount), the ordered
  list of every guard's finding, the admitted/rejected outcome, and the
  resulting deterministic reservation/control identities. `canonical_json`
  is the exact canonical serialization of that content; `verdict_hash` is
  its SHA-256. Replaying the same `trigger_key` never re-decides or
  silently overwrites -- the writer (a future `RiskContextService`) always
  recomputes canonical bytes/hash from its own fresh recomputation and
  compares byte-for-byte against the persisted row, raising a typed
  conflict on any disagreement. Immutable at the database layer: `BEFORE
  UPDATE`/`BEFORE DELETE` triggers unconditionally reject any mutation,
  mirroring `phase7d_schema.py`'s own append-only anchor/causation tables.

This migration mirrors `phase7b_schema.py`/`phase7d_schema.py`'s exact
established pattern (checksum ledger row, live-schema-fingerprint drift
detection on every NOOP re-invocation, an injectable `fail_at` seam
proving atomic rollback, an injectable `now` clock seam) rather than
inventing a new one.
"""

from __future__ import annotations

import hashlib
import sqlite3
from datetime import UTC, datetime, timedelta

MIGRATION_VERSION = "phase_7e_v1"


class Phase7ESchemaPrerequisiteError(RuntimeError):
    """Raised when `migrate_phase7e_schema` is invoked before its required
    prerequisite migrations (`schema.init_schema`,
    `phase7b_schema.migrate_phase7b_schema`,
    `phase7d_schema.migrate_phase7d_schema`) have created the tables this
    module's migration depends on."""


class Phase7EMigrationDriftError(Exception):
    """Raised when `schema_migrations` already has a row for
    `MIGRATION_VERSION` whose checksum does not match this module's
    current `MIGRATION_CHECKSUM` -- fails closed rather than silently
    re-applying a changed migration over already-migrated data."""


class Phase7ESchemaFingerprintDriftError(Exception):
    """Raised on a NOOP re-invocation when the live, freshly recomputed
    Phase-7E-owned schema fingerprint disagrees with the fingerprint
    recorded at the original APPLIED call -- proves a dropped/altered
    trigger, index, or table is detected on every subsequent call, not
    just at the moment it was applied."""


class InjectedPhase7EMigrationFailure(Exception):
    """Raised only when `migrate_phase7e_schema(..., fail_at=...)` is
    given a non-None `fail_at` -- a test-only instrumentation seam proving
    atomic rollback. Never set by any production caller."""


NEW_TABLE_DDL: list[str] = [
    """
    CREATE TABLE IF NOT EXISTS admission_verdicts (
        verdict_id TEXT PRIMARY KEY,
        trigger_key TEXT NOT NULL UNIQUE REFERENCES triggers(trigger_key),
        attempt_id TEXT NOT NULL REFERENCES risk_evaluation_attempts(attempt_id),
        policy_hash TEXT NOT NULL,
        policy_schema_version INTEGER NOT NULL,
        evaluator_version INTEGER NOT NULL,
        account_snapshot_identity TEXT NOT NULL,
        exposure_ledger_snapshot_identity TEXT NOT NULL,
        market_context_bar_identity TEXT NOT NULL,
        candidate_symbol TEXT NOT NULL,
        candidate_quantity_scaled INTEGER NOT NULL,
        candidate_notional_scaled INTEGER NOT NULL,
        candidate_risk_amount_scaled INTEGER NOT NULL,
        quantity_scale INTEGER NOT NULL,
        price_scale INTEGER NOT NULL,
        money_scale INTEGER NOT NULL,
        guard_findings_json TEXT NOT NULL CHECK (json_valid(guard_findings_json)),
        outcome TEXT NOT NULL CHECK (outcome IN ('ADMITTED', 'REJECTED')),
        rejection_reason TEXT,
        entry_reservation_id TEXT REFERENCES entry_reservations(entry_reservation_id),
        contingent_authorization_id TEXT
            REFERENCES contingent_protective_authorizations(contingent_authorization_id),
        control_epoch_id TEXT REFERENCES control_epochs(control_epoch_id),
        liquidation_batch_id TEXT REFERENCES liquidation_batches(liquidation_batch_id),
        canonical_json TEXT NOT NULL CHECK (json_valid(canonical_json)),
        verdict_hash TEXT NOT NULL CHECK (length(verdict_hash) = 64),
        evaluated_at TEXT NOT NULL,
        CHECK (
            (outcome = 'ADMITTED' AND entry_reservation_id IS NOT NULL
                AND contingent_authorization_id IS NOT NULL AND rejection_reason IS NULL)
            OR (outcome = 'REJECTED' AND entry_reservation_id IS NULL
                AND contingent_authorization_id IS NULL AND rejection_reason IS NOT NULL)
        )
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_admission_verdicts_control_epoch
        ON admission_verdicts(control_epoch_id) WHERE control_epoch_id IS NOT NULL
    """,
]

TRIGGER_DDL: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_admission_verdicts_immutable_update
    BEFORE UPDATE ON admission_verdicts
    BEGIN
        SELECT RAISE(ABORT, 'admission_verdicts is append-only: UPDATE is never permitted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_admission_verdicts_immutable_delete
    BEFORE DELETE ON admission_verdicts
    BEGIN
        SELECT RAISE(ABORT, 'admission_verdicts is append-only: DELETE is never permitted');
    END
    """,
]

MIGRATION_CHECKSUM: str = hashlib.sha256(
    "\n".join(NEW_TABLE_DDL + TRIGGER_DDL).encode("utf-8")
).hexdigest()

_PREREQUISITE_TABLES: tuple[str, ...] = (
    "schema_migrations",
    "triggers",
    "entry_reservations",
    "risk_evaluation_attempts",
    "trigger_signal_envelopes",
    "daily_baseline_events",
    "high_water_mark_events",
    "control_epochs",
)


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)
    ).fetchone()
    return row is not None


def _exact_epoch_microseconds(value: datetime) -> int:
    """Exact integer conversion of a UTC datetime to microseconds since
    the Unix epoch -- pure integer field arithmetic, never a float
    multiplication, matching `phase7d_schema.py`'s own convention."""
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


EXPECTED_NEW_TABLES: set[str] = {"admission_verdicts"}
EXPECTED_ACTIVE_TRIGGERS: set[str] = {
    "trg_admission_verdicts_immutable_update",
    "trg_admission_verdicts_immutable_delete",
}
EXPECTED_INDEXES: set[str] = {"idx_admission_verdicts_control_epoch"}


def compute_owned_schema_fingerprint(conn: sqlite3.Connection) -> str:
    """Hashes only Phase-7E-owned tables, indexes, and triggers
    (enumerated, not inferred) -- an unrelated future table or column
    addition never invalidates it, while any change to an owned object
    does. Mirrors `phase7d_schema.compute_owned_schema_fingerprint`
    exactly."""
    owned = sorted(EXPECTED_NEW_TABLES | EXPECTED_INDEXES | EXPECTED_ACTIVE_TRIGGERS)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def migrate_phase7e_schema(
    conn: sqlite3.Connection, *, fail_at: str | None = None, now: datetime | None = None
) -> str:
    """Idempotent Phase 7E migration entry point. Returns `"APPLIED"` the
    first time it runs against a given database, `"NOOP"` on every
    subsequent call -- and on every NOOP call, recomputes the live
    Phase-7E-owned schema fingerprint and compares it against the one
    recorded at APPLY time, raising `Phase7ESchemaFingerprintDriftError`
    if a trigger/table/index was dropped or altered out from under this
    migration since. Raises `Phase7EMigrationDriftError` if a prior
    application's recorded checksum disagrees with this module's current
    `MIGRATION_CHECKSUM`, and `Phase7ESchemaPrerequisiteError` if
    `schema.init_schema`/`phase7b_schema.migrate_phase7b_schema`/
    `phase7d_schema.migrate_phase7d_schema*` have not already run on this
    connection.

    `now` is an injectable clock seam (defaults to a real UTC wall-clock
    read only if omitted) -- this module never reads the clock via a
    hidden internal call.

    `fail_at` is a test-only instrumentation seam (one of `"new_tables"`,
    `"triggers"`, `"ledger_row"`) proving atomic rollback at each
    migration phase. Never set by any production caller.
    """
    if now is not None:
        _require_utc("now", now)

    missing = [table for table in _PREREQUISITE_TABLES if not _table_exists(conn, table)]
    if missing:
        raise Phase7ESchemaPrerequisiteError(
            "schema.init_schema(conn), phase7b_schema.migrate_phase7b_schema(conn), and "
            "phase7d_schema.migrate_phase7d_schema*(conn) must all run before "
            f"migrate_phase7e_schema(conn) on this connection -- missing table(s): {missing!r}"
        )

    existing = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version = ?",
        (MIGRATION_VERSION,),
    ).fetchone()
    if existing is not None:
        if existing["migration_checksum"] != MIGRATION_CHECKSUM:
            raise Phase7EMigrationDriftError(
                f"schema_migrations row for {MIGRATION_VERSION!r} has checksum "
                f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM!r}"
            )
        live_fingerprint = compute_owned_schema_fingerprint(conn)
        if live_fingerprint != existing["schema_fingerprint"]:
            raise Phase7ESchemaFingerprintDriftError(
                f"live Phase-7E-owned schema fingerprint {live_fingerprint!r} disagrees with "
                f"the fingerprint {existing['schema_fingerprint']!r} recorded when "
                f"{MIGRATION_VERSION!r} was applied -- a table/index/trigger this migration "
                "owns was dropped or altered outside this migration"
            )
        return "NOOP"

    original_foreign_keys = conn.execute("PRAGMA foreign_keys").fetchone()[0]
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            for stmt in NEW_TABLE_DDL:
                conn.execute(stmt)
            if fail_at == "new_tables":
                raise InjectedPhase7EMigrationFailure("new_tables")

            for stmt in TRIGGER_DDL:
                conn.execute(stmt)
            if fail_at == "triggers":
                raise InjectedPhase7EMigrationFailure("triggers")

            violations = conn.execute("PRAGMA foreign_key_check").fetchall()
            if violations:
                raise RuntimeError(
                    f"phase7e migration produced foreign-key violations: {violations}"
                )

            now_us = _exact_epoch_microseconds(now if now is not None else datetime.now(UTC))
            conn.execute(
                "INSERT INTO schema_migrations "
                "(migration_version, migration_checksum, schema_fingerprint, applied_at, "
                "application_version) VALUES (?, ?, ?, ?, ?)",
                (
                    MIGRATION_VERSION,
                    MIGRATION_CHECKSUM,
                    compute_owned_schema_fingerprint(conn),
                    now_us,
                    MIGRATION_VERSION,
                ),
            )
            if fail_at == "ledger_row":
                raise InjectedPhase7EMigrationFailure("ledger_row")
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()
    finally:
        conn.execute(f"PRAGMA foreign_keys = {'ON' if original_foreign_keys else 'OFF'}")
    return "APPLIED"
