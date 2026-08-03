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


# --- v2: additive admission_verdict_atr_evidence companion table
# (independent-review remediation, Finding 4). `MIGRATION_VERSION` (v1,
# above) is a pushed, potentially-already-applied migration -- its own
# DDL/checksum/table/trigger definitions, and (critically) its own
# `compute_owned_schema_fingerprint`'s hash of `admission_verdicts`'s live
# `sqlite_master.sql` text, are left completely untouched here. This is
# why v2 is a genuinely new, separate table -- keyed 1:1 onto
# `admission_verdicts.verdict_id` -- rather than an `ALTER TABLE
# admission_verdicts ADD COLUMN`: v1 already fingerprints
# `admission_verdicts`'s own schema text on every NOOP re-invocation
# (`Phase7ESchemaFingerprintDriftError`), so altering that exact table
# would make v1's own already-pushed, unmodifiable drift check
# immediately and permanently fail against v2's own legitimate change --
# not a hypothetical, this was verified by driving `migrate_phase7e_schema`
# a second time after an `ALTER TABLE` prototype of this migration and
# observing exactly that false-positive drift. A new table sharing no
# name with anything v1 owns/fingerprints has zero overlap with v1's
# frozen ownership set, structurally, not by convention alone.
#
# `admission_verdict_atr_evidence.atr_evidence_identity` is the canonical
# identity binding a trusted admission decision's ATR/market evidence
# authority answer (`core.atr_evidence.AtrEvidence.evidence_identity`) so
# a replay can independently verify the exact ATR evidence a candidate's
# stop distance/sizing was decided from -- the same identity-only
# convention `market_context_bar_identity`/`account_snapshot_identity`
# already use directly on `admission_verdicts`. One row per verdict that
# ever reached ATR evidence acquisition (every ADMITTED verdict, and every
# REJECTED verdict from position_limits/spy_qqq_open_risk/
# risk_on_correlation onward) -- a verdict rejected by an earlier guard
# (broker_snapshot_authority/account_exclusivity/control_state/
# daily_loss_guard/drawdown_guard) never acquired ATR evidence at all, so
# it has no companion row (a `LEFT JOIN` read returns NULL, not an
# absent/malformed identity). ---

MIGRATION_VERSION_V2 = "phase_7e_v2"

NEW_TABLE_DDL_V2: list[str] = [
    """
    CREATE TABLE IF NOT EXISTS admission_verdict_atr_evidence (
        verdict_id TEXT PRIMARY KEY REFERENCES admission_verdicts(verdict_id),
        atr_evidence_identity TEXT NOT NULL CHECK (length(atr_evidence_identity) = 64)
    )
    """,
]

TRIGGER_DDL_V2: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_admission_verdict_atr_evidence_immutable_update
    BEFORE UPDATE ON admission_verdict_atr_evidence
    BEGIN
        SELECT RAISE(ABORT,
            'admission_verdict_atr_evidence is append-only: UPDATE is never permitted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_admission_verdict_atr_evidence_immutable_delete
    BEFORE DELETE ON admission_verdict_atr_evidence
    BEGIN
        SELECT RAISE(ABORT,
            'admission_verdict_atr_evidence is append-only: DELETE is never permitted');
    END
    """,
]

MIGRATION_CHECKSUM_V2: str = hashlib.sha256(
    "\n".join(NEW_TABLE_DDL_V2 + TRIGGER_DDL_V2).encode("utf-8")
).hexdigest()

EXPECTED_NEW_TABLES_V2: set[str] = {"admission_verdict_atr_evidence"}
EXPECTED_ACTIVE_TRIGGERS_V2: set[str] = {
    "trg_admission_verdict_atr_evidence_immutable_update",
    "trg_admission_verdict_atr_evidence_immutable_delete",
}


def compute_owned_schema_fingerprint_v2(conn: sqlite3.Connection) -> str:
    """Hashes only v2's own owned table/triggers -- disjoint from every
    object `compute_owned_schema_fingerprint` (v1) hashes -- mirroring
    that function's enumerated-object convention exactly."""
    owned = sorted(EXPECTED_NEW_TABLES_V2 | EXPECTED_ACTIVE_TRIGGERS_V2)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def migrate_phase7e_schema_v2(
    conn: sqlite3.Connection, *, fail_at: str | None = None, now: datetime | None = None
) -> str:
    """Idempotent Phase 7E v2 migration entry point. Requires
    `migrate_phase7e_schema` (v1) to have already applied on this
    connection -- raises `Phase7ESchemaPrerequisiteError` fail-closed
    otherwise, and `Phase7EMigrationDriftError` if v1's own recorded
    checksum disagrees with this module's current `MIGRATION_CHECKSUM`
    (a changed v1 must never be silently built on top of). Returns
    `"APPLIED"` the first time it runs, `"NOOP"` on every subsequent call
    -- and on every call (both the first APPLY and every later NOOP),
    recomputes the live fingerprint of v2's own owned table/triggers and
    compares it against the one recorded at APPLY time, raising
    `Phase7ESchemaFingerprintDriftError` if either was altered or dropped
    out from under this migration since.

    Independent-review remediation (3rd round), Finding 4: this migration
    must never trust that some other caller already re-verified v1's own
    live schema on this connection in this same call sequence -- it
    independently recomputes v1's own live, Phase-7E-owned schema
    fingerprint (`compute_owned_schema_fingerprint`, v1's own function,
    left completely untouched) and compares it against the fingerprint
    v1 itself recorded at its own APPLY time, *before* checking v2's own
    ledger row or applying any v2 DDL -- a dropped/altered v1 trigger,
    table, or index is rejected fail-closed even if `migrate_phase7e_
    schema` (v1) itself was never re-invoked on this connection to
    self-detect it. The entire read-prerequisite/decide/write sequence
    (both v1's fingerprint check and v2's own APPLIED/NOOP decision) now
    runs inside one `BEGIN IMMEDIATE` transaction acquired *before* any of
    those reads, closing the race where a concurrent connection could
    alter v1's live schema in the gap between this migration's checks and
    its own DDL/ledger write. v1's own DDL/checksum/fingerprint bytes
    (`MIGRATION_CHECKSUM`, `NEW_TABLE_DDL`, `TRIGGER_DDL`,
    `compute_owned_schema_fingerprint`) are never mutated here.

    `now`/`fail_at` are the same injectable clock/instrumentation seams
    `migrate_phase7e_schema` already documents (`fail_at="new_tables"`/
    `"triggers"`/`"ledger_row"` are this version's own atomic-rollback
    proof points, mirroring v1's own three-phase instrumentation)."""
    if now is not None:
        _require_utc("now", now)

    original_foreign_keys = conn.execute("PRAGMA foreign_keys").fetchone()[0]
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            v1_row = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version = ?",
                (MIGRATION_VERSION,),
            ).fetchone()
            if v1_row is None:
                raise Phase7ESchemaPrerequisiteError(
                    f"migrate_phase7e_schema(conn) ({MIGRATION_VERSION!r}) must run before "
                    "migrate_phase7e_schema_v2(conn) on this connection"
                )
            if v1_row["migration_checksum"] != MIGRATION_CHECKSUM:
                raise Phase7EMigrationDriftError(
                    f"schema_migrations row for {MIGRATION_VERSION!r} has checksum "
                    f"{v1_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM!r}"
                )
            live_v1_fingerprint = compute_owned_schema_fingerprint(conn)
            if live_v1_fingerprint != v1_row["schema_fingerprint"]:
                raise Phase7ESchemaFingerprintDriftError(
                    f"live Phase-7E-owned (v1, {MIGRATION_VERSION!r}) schema fingerprint "
                    f"{live_v1_fingerprint!r} disagrees with the fingerprint "
                    f"{v1_row['schema_fingerprint']!r} recorded when {MIGRATION_VERSION!r} was "
                    "applied -- a v1-owned table/index/trigger was dropped or altered; "
                    f"{MIGRATION_VERSION_V2!r} must never build on top of a drifted "
                    f"{MIGRATION_VERSION!r}"
                )

            existing = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version = ?",
                (MIGRATION_VERSION_V2,),
            ).fetchone()
            if existing is not None:
                if existing["migration_checksum"] != MIGRATION_CHECKSUM_V2:
                    raise Phase7EMigrationDriftError(
                        f"schema_migrations row for {MIGRATION_VERSION_V2!r} has checksum "
                        f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V2!r}"
                    )
                live_fingerprint = compute_owned_schema_fingerprint_v2(conn)
                if live_fingerprint != existing["schema_fingerprint"]:
                    raise Phase7ESchemaFingerprintDriftError(
                        f"live Phase-7E-v2-owned schema fingerprint {live_fingerprint!r} "
                        f"disagrees with the fingerprint {existing['schema_fingerprint']!r} "
                        f"recorded when {MIGRATION_VERSION_V2!r} was applied -- a table/trigger "
                        "this migration owns was dropped or altered outside this migration"
                    )
                result = "NOOP"
            else:
                for stmt in NEW_TABLE_DDL_V2:
                    conn.execute(stmt)
                if fail_at == "new_tables":
                    raise InjectedPhase7EMigrationFailure("new_tables")

                for stmt in TRIGGER_DDL_V2:
                    conn.execute(stmt)
                if fail_at == "triggers":
                    raise InjectedPhase7EMigrationFailure("triggers")

                violations = conn.execute("PRAGMA foreign_key_check").fetchall()
                if violations:
                    raise RuntimeError(
                        f"phase7e v2 migration produced foreign-key violations: {violations}"
                    )

                now_us = _exact_epoch_microseconds(now if now is not None else datetime.now(UTC))
                conn.execute(
                    "INSERT INTO schema_migrations "
                    "(migration_version, migration_checksum, schema_fingerprint, applied_at, "
                    "application_version) VALUES (?, ?, ?, ?, ?)",
                    (
                        MIGRATION_VERSION_V2,
                        MIGRATION_CHECKSUM_V2,
                        compute_owned_schema_fingerprint_v2(conn),
                        now_us,
                        MIGRATION_VERSION_V2,
                    ),
                )
                if fail_at == "ledger_row":
                    raise InjectedPhase7EMigrationFailure("ledger_row")
                result = "APPLIED"
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()
    finally:
        conn.execute(f"PRAGMA foreign_keys = {'ON' if original_foreign_keys else 'OFF'}")
    return result


# --- v3: additive admission_verdict_atr_stable_identity companion table
# (independent-review remediation, 3rd round, Finding 3). Neither v1's nor
# v2's own DDL/checksum/fingerprint bytes are touched here -- v3 is a new,
# disjoint table (same reasoning v2's own docstring already gives for why
# it is not an `ALTER TABLE`: v1 already fingerprints `admission_verdicts`'s
# own live DDL text, and v2 already fingerprints `admission_verdict_atr_
# evidence`'s own live DDL text, on every NOOP re-invocation -- altering
# either would make that migration's own already-pushed, unmodifiable
# drift check misfire against v3's own legitimate change).
#
# `admission_verdict_atr_stable_identity` persists, per verdict that ever
# reached ATR evidence acquisition, both `atr_evidence_acquired_at` (the
# real acquisition timestamp, in the clear, for freshness/audit -- never
# previously persisted anywhere outside the one-way `atr_evidence_identity`
# hash) and `atr_stable_evidence_identity` (`core.identity.
# build_atr_evidence_stable_identity`'s output -- the same economic/
# provenance binding as `admission_verdict_atr_evidence.atr_evidence_
# identity`, deliberately excluding the volatile `acquired_at`). This is
# the value `risk_context_service`'s replay conflict-detection compares a
# freshly re-acquired answer's stable identity against -- comparing the
# volatile, acquired_at-inclusive identity instead (as an earlier
# remediation round did) falsely flags every legitimate reacquisition of
# unchanged evidence as a conflicting retry. ---

MIGRATION_VERSION_V3 = "phase_7e_v3"

NEW_TABLE_DDL_V3: list[str] = [
    """
    CREATE TABLE IF NOT EXISTS admission_verdict_atr_stable_identity (
        verdict_id TEXT PRIMARY KEY REFERENCES admission_verdicts(verdict_id),
        atr_evidence_acquired_at TEXT NOT NULL,
        atr_stable_evidence_identity TEXT NOT NULL
            CHECK (length(atr_stable_evidence_identity) = 64)
    )
    """,
]

TRIGGER_DDL_V3: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_admission_verdict_atr_stable_identity_immutable_update
    BEFORE UPDATE ON admission_verdict_atr_stable_identity
    BEGIN
        SELECT RAISE(ABORT,
            'admission_verdict_atr_stable_identity is append-only: UPDATE is never permitted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_admission_verdict_atr_stable_identity_immutable_delete
    BEFORE DELETE ON admission_verdict_atr_stable_identity
    BEGIN
        SELECT RAISE(ABORT,
            'admission_verdict_atr_stable_identity is append-only: DELETE is never permitted');
    END
    """,
]

MIGRATION_CHECKSUM_V3: str = hashlib.sha256(
    "\n".join(NEW_TABLE_DDL_V3 + TRIGGER_DDL_V3).encode("utf-8")
).hexdigest()

EXPECTED_NEW_TABLES_V3: set[str] = {"admission_verdict_atr_stable_identity"}
EXPECTED_ACTIVE_TRIGGERS_V3: set[str] = {
    "trg_admission_verdict_atr_stable_identity_immutable_update",
    "trg_admission_verdict_atr_stable_identity_immutable_delete",
}


def compute_owned_schema_fingerprint_v3(conn: sqlite3.Connection) -> str:
    """Hashes only v3's own owned table/triggers -- disjoint from every
    object v1's/v2's own fingerprint functions hash -- mirroring those
    functions' enumerated-object convention exactly."""
    owned = sorted(EXPECTED_NEW_TABLES_V3 | EXPECTED_ACTIVE_TRIGGERS_V3)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def migrate_phase7e_schema_v3(
    conn: sqlite3.Connection, *, fail_at: str | None = None, now: datetime | None = None
) -> str:
    """Idempotent Phase 7E v3 migration entry point. Requires both
    `migrate_phase7e_schema` (v1) and `migrate_phase7e_schema_v2` (v2) to
    have already applied on this connection -- raises
    `Phase7ESchemaPrerequisiteError` fail-closed otherwise.

    Independent-review remediation (3rd round), Finding 4's lesson applied
    to a second migration layer: this function never trusts that v1/v2
    were re-verified by some other caller in this same call sequence -- it
    independently recomputes both v1's and v2's own live, Phase-7E-owned
    schema fingerprints and compares them against the fingerprints each
    recorded at its own APPLY time, *before* checking v3's own ledger row
    or applying any v3 DDL, exactly mirroring how `migrate_phase7e_
    schema_v2` now verifies v1. v1's and v2's own DDL/checksum/fingerprint
    bytes are never mutated here. The entire read-prerequisite/decide/
    write sequence runs inside one `BEGIN IMMEDIATE` transaction acquired
    before any of those reads, for the same TOCTOU-closing reason v2's own
    docstring gives.

    Returns `"APPLIED"` the first time it runs, `"NOOP"` on every
    subsequent call -- and on every call, also recomputes the live
    fingerprint of v3's own owned table/triggers and compares it against
    the one recorded at APPLY time, raising `Phase7ESchemaFingerprintDriftError`
    if either was altered or dropped out from under this migration since.

    `now`/`fail_at` are the same injectable clock/instrumentation seams
    v1/v2 already document (`fail_at="new_tables"`/`"triggers"`/
    `"ledger_row"`)."""
    if now is not None:
        _require_utc("now", now)

    original_foreign_keys = conn.execute("PRAGMA foreign_keys").fetchone()[0]
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            v1_row = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version = ?",
                (MIGRATION_VERSION,),
            ).fetchone()
            if v1_row is None:
                raise Phase7ESchemaPrerequisiteError(
                    f"migrate_phase7e_schema(conn) ({MIGRATION_VERSION!r}) must run before "
                    "migrate_phase7e_schema_v3(conn) on this connection"
                )
            if v1_row["migration_checksum"] != MIGRATION_CHECKSUM:
                raise Phase7EMigrationDriftError(
                    f"schema_migrations row for {MIGRATION_VERSION!r} has checksum "
                    f"{v1_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM!r}"
                )
            live_v1_fingerprint = compute_owned_schema_fingerprint(conn)
            if live_v1_fingerprint != v1_row["schema_fingerprint"]:
                raise Phase7ESchemaFingerprintDriftError(
                    f"live Phase-7E-owned (v1, {MIGRATION_VERSION!r}) schema fingerprint "
                    f"{live_v1_fingerprint!r} disagrees with the fingerprint "
                    f"{v1_row['schema_fingerprint']!r} recorded when {MIGRATION_VERSION!r} was "
                    "applied -- a v1-owned table/index/trigger was dropped or altered; "
                    f"{MIGRATION_VERSION_V3!r} must never build on top of a drifted "
                    f"{MIGRATION_VERSION!r}"
                )

            v2_row = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version = ?",
                (MIGRATION_VERSION_V2,),
            ).fetchone()
            if v2_row is None:
                raise Phase7ESchemaPrerequisiteError(
                    f"migrate_phase7e_schema_v2(conn) ({MIGRATION_VERSION_V2!r}) must run "
                    "before migrate_phase7e_schema_v3(conn) on this connection"
                )
            if v2_row["migration_checksum"] != MIGRATION_CHECKSUM_V2:
                raise Phase7EMigrationDriftError(
                    f"schema_migrations row for {MIGRATION_VERSION_V2!r} has checksum "
                    f"{v2_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V2!r}"
                )
            live_v2_fingerprint = compute_owned_schema_fingerprint_v2(conn)
            if live_v2_fingerprint != v2_row["schema_fingerprint"]:
                raise Phase7ESchemaFingerprintDriftError(
                    f"live Phase-7E-v2-owned schema fingerprint {live_v2_fingerprint!r} "
                    f"disagrees with the fingerprint {v2_row['schema_fingerprint']!r} recorded "
                    f"when {MIGRATION_VERSION_V2!r} was applied -- a v2-owned table/trigger was "
                    f"dropped or altered; {MIGRATION_VERSION_V3!r} must never build on top of a "
                    f"drifted {MIGRATION_VERSION_V2!r}"
                )

            existing = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version = ?",
                (MIGRATION_VERSION_V3,),
            ).fetchone()
            if existing is not None:
                if existing["migration_checksum"] != MIGRATION_CHECKSUM_V3:
                    raise Phase7EMigrationDriftError(
                        f"schema_migrations row for {MIGRATION_VERSION_V3!r} has checksum "
                        f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V3!r}"
                    )
                live_fingerprint = compute_owned_schema_fingerprint_v3(conn)
                if live_fingerprint != existing["schema_fingerprint"]:
                    raise Phase7ESchemaFingerprintDriftError(
                        f"live Phase-7E-v3-owned schema fingerprint {live_fingerprint!r} "
                        f"disagrees with the fingerprint {existing['schema_fingerprint']!r} "
                        f"recorded when {MIGRATION_VERSION_V3!r} was applied -- a table/trigger "
                        "this migration owns was dropped or altered outside this migration"
                    )
                result = "NOOP"
            else:
                for stmt in NEW_TABLE_DDL_V3:
                    conn.execute(stmt)
                if fail_at == "new_tables":
                    raise InjectedPhase7EMigrationFailure("new_tables")

                for stmt in TRIGGER_DDL_V3:
                    conn.execute(stmt)
                if fail_at == "triggers":
                    raise InjectedPhase7EMigrationFailure("triggers")

                violations = conn.execute("PRAGMA foreign_key_check").fetchall()
                if violations:
                    raise RuntimeError(
                        f"phase7e v3 migration produced foreign-key violations: {violations}"
                    )

                now_us = _exact_epoch_microseconds(now if now is not None else datetime.now(UTC))
                conn.execute(
                    "INSERT INTO schema_migrations "
                    "(migration_version, migration_checksum, schema_fingerprint, applied_at, "
                    "application_version) VALUES (?, ?, ?, ?, ?)",
                    (
                        MIGRATION_VERSION_V3,
                        MIGRATION_CHECKSUM_V3,
                        compute_owned_schema_fingerprint_v3(conn),
                        now_us,
                        MIGRATION_VERSION_V3,
                    ),
                )
                if fail_at == "ledger_row":
                    raise InjectedPhase7EMigrationFailure("ledger_row")
                result = "APPLIED"
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()
    finally:
        conn.execute(f"PRAGMA foreign_keys = {'ON' if original_foreign_keys else 'OFF'}")
    return result
