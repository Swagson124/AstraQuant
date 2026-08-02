"""Phase 7D production schema and migration: durable daily-loss/drawdown
capital-control evidence, on top of the base admission schema
(`schema.py`) and Phase 7B's schema (`phase7b_schema.py`).

Must run strictly after `schema.init_schema(conn)` and
`phase7b_schema.migrate_phase7b_schema(conn)` on the same connection --
`migrate_phase7d_schema` raises `Phase7DSchemaPrerequisiteError` fail-closed
if either prerequisite table is missing, rather than silently creating a
`trigger_integrity_holds`/`operator_actions` table shape of its own that
could later collide with, or be silently reverted by, a Phase 7B migration
run afterward.

Three genuinely new, pure-additive tables:

- `daily_baseline_events`: append-only, absolute (never delta) daily-loss
  baseline anchor. `equity_adjustments`/`account_activity_applications`
  (Phase 7A) persist only *adjustment deltas* -- PROJECT.md §18's own
  carry-forward note -- so no absolute anchor could be truthfully read
  back before this table existed. Each row is the exact resulting
  baseline after applying it; the current baseline is always the row with
  the highest `applied_order` (a store-computed, gap-free ordinal --
  never a wall-clock read -- enforced sequential by
  `trg_daily_baseline_events_sequential`).
- `high_water_mark_events`: the same shape for the drawdown high-water
  mark, with `trg_high_water_mark_events_monotonic_new_high` additionally
  enforcing that a `NEW_EQUITY_HIGH` row can never be <= the immediately
  preceding row's value (an `ACCOUNT_ACTIVITY_ADJUSTMENT` row is exempt --
  a withdrawal legitimately lowers the anchor without being a drawdown).
- `control_epoch_causation_evidence`: one immutable row per `control_epochs`
  mint, carrying the exact evidence (a `DailyLossResult`/`DrawdownResult`,
  or a parsed kill-switch file command) that caused it -- `control_epochs`
  itself (schema.py) carries no evidence column, only the bare epoch.

Plus two narrow, additive CHECK-constraint widenings, each done as a
table rebuild (SQLite cannot ALTER a CHECK constraint in place) rather
than a new parallel table, per the objective's own instruction to add the
*narrowest* additive authority when a real concern does not fit existing
schema, and to document the exact carry-forward rather than fabricate
provenance:

- `trigger_integrity_holds.hold_type` gains `CONTROL_LIQUIDATION_MANDATE`
  (paired with `reason = 'control_epoch_mandated_liquidation'`,
  `trigger_key` NOT NULL, `observing_attempt_id`/
  `observed_terminal_evaluation_id` NULL) -- the exact narrow shape a
  control-epoch-mandated liquidation's `hold_safety_authorizations`
  prerequisite needs, since neither existing hold_type
  (`PROVENANCE_CONFLICT`, `MIGRATION_ANOMALY`) describes a capital-control
  liquidation mandate and mislabeling one as either would be fabricated
  provenance.
- `operator_actions.action_type` gains `ACKNOWLEDGE_DAILY_LOSS_RESET`,
  the missing counterpart to the existing `ACKNOWLEDGE_DRAWDOWN_RESET` --
  a daily-loss breach epoch's manual-review deactivation had no matching
  audit action_type at all before this.

Neither rebuild needs a legacy-row transformation pass: in every real
deployment today, `trigger_integrity_holds` contains only Phase 7B's own
`MIGRATION_ANOMALY` rows (if `migrate_phase7b_schema` has ever inserted
any) and `operator_actions` has no production writer yet at all (grepped,
not assumed) -- so the rebuild only ever needs to carry existing rows
forward unchanged under the widened CHECK, never re-derive or discard one.
"""

from __future__ import annotations

import hashlib
import sqlite3
from datetime import UTC, datetime

MIGRATION_VERSION = "phase_7d_v1"


class Phase7DSchemaPrerequisiteError(RuntimeError):
    """Raised when `migrate_phase7d_schema` is invoked before its required
    prerequisite migrations (`schema.init_schema`,
    `phase7b_schema.migrate_phase7b_schema`) have created the tables this
    module's widening migrations depend on."""


class Phase7DMigrationDriftError(Exception):
    """Raised when `schema_migrations` already has a row for
    `MIGRATION_VERSION` whose checksum does not match this module's
    current `MIGRATION_CHECKSUM` -- fails closed rather than silently
    re-applying a changed migration over already-migrated data."""


class InjectedPhase7DMigrationFailure(Exception):
    """Raised only when `migrate_phase7d_schema(..., fail_at=...)` is
    given a non-None `fail_at` -- a test-only instrumentation seam proving
    atomic rollback. Never set by any production caller."""


NEW_TABLE_DDL: list[str] = [
    """
    CREATE TABLE IF NOT EXISTS daily_baseline_events (
        event_id TEXT PRIMARY KEY,
        applied_order INTEGER NOT NULL UNIQUE CHECK (applied_order > 0),
        trading_day TEXT NOT NULL,
        baseline_equity INTEGER NOT NULL,
        money_scale INTEGER NOT NULL,
        account_snapshot_identity TEXT NOT NULL,
        basis TEXT NOT NULL CHECK (basis IN ('SESSION_ROLLOVER', 'ACCOUNT_ACTIVITY_ADJUSTMENT')),
        source_activity_id TEXT REFERENCES account_activity_applications(activity_id),
        recorded_at TEXT NOT NULL,
        CHECK (
            (basis = 'SESSION_ROLLOVER' AND source_activity_id IS NULL)
            OR (basis = 'ACCOUNT_ACTIVITY_ADJUSTMENT' AND source_activity_id IS NOT NULL)
        )
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_rollover_per_trading_day "
    "ON daily_baseline_events(trading_day) WHERE basis = 'SESSION_ROLLOVER'",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_baseline_adjustment_per_activity "
    "ON daily_baseline_events(source_activity_id) WHERE source_activity_id IS NOT NULL",
    """
    CREATE TABLE IF NOT EXISTS high_water_mark_events (
        event_id TEXT PRIMARY KEY,
        applied_order INTEGER NOT NULL UNIQUE CHECK (applied_order > 0),
        high_water_mark_equity INTEGER NOT NULL,
        money_scale INTEGER NOT NULL,
        account_snapshot_identity TEXT NOT NULL,
        basis TEXT NOT NULL CHECK (basis IN
            ('INITIALIZE', 'NEW_EQUITY_HIGH', 'ACCOUNT_ACTIVITY_ADJUSTMENT')),
        source_activity_id TEXT REFERENCES account_activity_applications(activity_id),
        recorded_at TEXT NOT NULL,
        CHECK (
            (basis = 'ACCOUNT_ACTIVITY_ADJUSTMENT' AND source_activity_id IS NOT NULL)
            OR (basis IN ('INITIALIZE', 'NEW_EQUITY_HIGH') AND source_activity_id IS NULL)
        )
    )
    """,
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_hwm_initialize "
    "ON high_water_mark_events(basis) WHERE basis = 'INITIALIZE'",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_hwm_adjustment_per_activity "
    "ON high_water_mark_events(source_activity_id) WHERE source_activity_id IS NOT NULL",
    """
    CREATE TABLE IF NOT EXISTS control_epoch_causation_evidence (
        control_epoch_id TEXT PRIMARY KEY REFERENCES control_epochs(control_epoch_id),
        cause_type TEXT NOT NULL CHECK (cause_type IN
            ('daily_loss_breach', 'drawdown_breach', 'kill_switch_file')),
        evidence_json TEXT NOT NULL CHECK (json_valid(evidence_json)),
        evidence_hash TEXT NOT NULL,
        recorded_at TEXT NOT NULL
    )
    """,
]

TRIGGER_DDL: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_daily_baseline_events_sequential
    BEFORE INSERT ON daily_baseline_events
    BEGIN
        SELECT RAISE(ABORT, 'daily_baseline_events.applied_order must be exactly prior max + 1')
        WHERE NEW.applied_order !=
            COALESCE((SELECT MAX(applied_order) FROM daily_baseline_events), 0) + 1;
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_high_water_mark_events_sequential
    BEFORE INSERT ON high_water_mark_events
    BEGIN
        SELECT RAISE(ABORT, 'high_water_mark_events.applied_order must be exactly prior max + 1')
        WHERE NEW.applied_order !=
            COALESCE((SELECT MAX(applied_order) FROM high_water_mark_events), 0) + 1;
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_high_water_mark_events_monotonic_new_high
    BEFORE INSERT ON high_water_mark_events
    WHEN NEW.basis = 'NEW_EQUITY_HIGH'
    BEGIN
        SELECT RAISE(ABORT,
            'high_water_mark_events: NEW_EQUITY_HIGH must exceed the immediately prior value')
        WHERE (SELECT high_water_mark_equity FROM high_water_mark_events
               ORDER BY applied_order DESC LIMIT 1) IS NOT NULL
          AND NEW.high_water_mark_equity <=
              (SELECT high_water_mark_equity FROM high_water_mark_events
               ORDER BY applied_order DESC LIMIT 1);
    END
    """,
]

_TRIGGER_INTEGRITY_HOLDS_REBUILD_DDL = """
    CREATE TABLE trigger_integrity_holds_phase7d_new (
        hold_id TEXT PRIMARY KEY,
        hold_type TEXT NOT NULL CHECK (hold_type IN
            ('PROVENANCE_CONFLICT', 'MIGRATION_ANOMALY', 'CONTROL_LIQUIDATION_MANDATE')),
        trigger_key TEXT REFERENCES triggers(trigger_key),
        observing_attempt_id TEXT REFERENCES risk_evaluation_attempts(attempt_id),
        observed_terminal_evaluation_id TEXT REFERENCES risk_decision_evaluation_log(evaluation_id),
        reason TEXT NOT NULL CHECK (reason IN (
            'terminal_decision_provenance_conflict', 'legacy_claim_timestamp_unresolvable',
            'trigger_relationship_unresolvable', 'episode_relationship_mismatch',
            'control_epoch_mandated_liquidation')),
        detail_json TEXT NOT NULL CHECK (json_valid(detail_json)),
        created_at INTEGER NOT NULL CHECK (typeof(created_at) = 'integer'
            AND created_at BETWEEN 1577836800000000 AND 4102444800000000),
        state TEXT NOT NULL CHECK (state IN ('ACTIVE', 'RESOLVED')),
        resolved_at INTEGER CHECK (resolved_at IS NULL OR (typeof(resolved_at) = 'integer'
            AND resolved_at BETWEEN 1577836800000000 AND 4102444800000000)),
        resolved_by TEXT,
        resolution_detail_json TEXT CHECK (resolution_detail_json IS NULL
            OR json_valid(resolution_detail_json)),
        CHECK (
            (hold_type = 'PROVENANCE_CONFLICT' AND trigger_key IS NOT NULL
             AND reason = 'terminal_decision_provenance_conflict'
             AND observing_attempt_id IS NOT NULL AND observed_terminal_evaluation_id IS NOT NULL)
            OR (hold_type = 'MIGRATION_ANOMALY' AND observing_attempt_id IS NULL
                AND observed_terminal_evaluation_id IS NULL
                AND reason IN ('legacy_claim_timestamp_unresolvable',
                               'trigger_relationship_unresolvable',
                               'episode_relationship_mismatch'))
            OR (hold_type = 'CONTROL_LIQUIDATION_MANDATE' AND trigger_key IS NOT NULL
                AND observing_attempt_id IS NULL AND observed_terminal_evaluation_id IS NULL
                AND reason = 'control_epoch_mandated_liquidation')
        ),
        CHECK ((state = 'ACTIVE' AND resolved_at IS NULL AND resolved_by IS NULL
                AND resolution_detail_json IS NULL)
               OR (state = 'RESOLVED' AND resolved_at IS NOT NULL AND resolved_by IS NOT NULL
                   AND resolution_detail_json IS NOT NULL))
    )
"""

_OPERATOR_ACTIONS_REBUILD_DDL = """
    CREATE TABLE operator_actions_phase7d_new (
        operator_action_id TEXT PRIMARY KEY,
        action_type TEXT NOT NULL CHECK (action_type IN
            ('RESOLVE_MANUAL_DECISION', 'RESOLVE_CANCELLATION_AMBIGUITY',
             'ACKNOWLEDGE_DRAWDOWN_RESET', 'ACKNOWLEDGE_DAILY_LOSS_RESET',
             'CONFIRM_EQUITY_ADJUSTMENT', 'INITIALIZE_DAILY_BASELINE',
             'CLEAR_INTEGRITY_BLOCK', 'DEACTIVATE_KILL_SWITCH')),
        target_table TEXT NOT NULL,
        target_id TEXT NOT NULL,
        justification TEXT NOT NULL,
        operator TEXT NOT NULL,
        performed_at TEXT NOT NULL
    )
"""

MIGRATION_CHECKSUM: str = hashlib.sha256(
    "\n".join(
        NEW_TABLE_DDL
        + TRIGGER_DDL
        + [_TRIGGER_INTEGRITY_HOLDS_REBUILD_DDL, _OPERATOR_ACTIONS_REBUILD_DDL]
    ).encode("utf-8")
).hexdigest()


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)
    ).fetchone()
    return row is not None


def _table_column_names(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}


def _rebuild_trigger_integrity_holds(conn: sqlite3.Connection) -> None:
    if not _table_exists(conn, "trigger_integrity_holds"):
        raise Phase7DSchemaPrerequisiteError(
            "trigger_integrity_holds does not exist -- "
            "phase7b_schema.migrate_phase7b_schema(conn) must run before "
            "migrate_phase7d_schema(conn) on this connection"
        )
    columns = _table_column_names(conn, "trigger_integrity_holds")
    if "hold_type" not in columns:
        raise Phase7DSchemaPrerequisiteError(
            "trigger_integrity_holds is missing the expected hold_type column -- "
            "an unexpected schema shape for this migration to widen"
        )
    conn.execute(_TRIGGER_INTEGRITY_HOLDS_REBUILD_DDL)
    conn.execute(
        "INSERT INTO trigger_integrity_holds_phase7d_new "
        "(hold_id, hold_type, trigger_key, observing_attempt_id, "
        "observed_terminal_evaluation_id, reason, detail_json, created_at, state, "
        "resolved_at, resolved_by, resolution_detail_json) "
        "SELECT hold_id, hold_type, trigger_key, observing_attempt_id, "
        "observed_terminal_evaluation_id, reason, detail_json, created_at, state, "
        "resolved_at, resolved_by, resolution_detail_json FROM trigger_integrity_holds"
    )
    conn.execute("DROP TABLE trigger_integrity_holds")
    conn.execute(
        "ALTER TABLE trigger_integrity_holds_phase7d_new RENAME TO trigger_integrity_holds"
    )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_hold_per_trigger "
        "ON trigger_integrity_holds(trigger_key) WHERE state = 'ACTIVE' AND trigger_key IS NOT NULL"
    )


def _rebuild_operator_actions(conn: sqlite3.Connection) -> None:
    if not _table_exists(conn, "operator_actions"):
        raise Phase7DSchemaPrerequisiteError(
            "operator_actions does not exist -- schema.init_schema(conn) must run "
            "before migrate_phase7d_schema(conn) on this connection"
        )
    conn.execute(_OPERATOR_ACTIONS_REBUILD_DDL)
    conn.execute(
        "INSERT INTO operator_actions_phase7d_new "
        "(operator_action_id, action_type, target_table, target_id, justification, "
        "operator, performed_at) "
        "SELECT operator_action_id, action_type, target_table, target_id, justification, "
        "operator, performed_at FROM operator_actions"
    )
    conn.execute("DROP TABLE operator_actions")
    conn.execute("ALTER TABLE operator_actions_phase7d_new RENAME TO operator_actions")


def migrate_phase7d_schema(conn: sqlite3.Connection, *, fail_at: str | None = None) -> str:
    """Idempotent Phase 7D migration entry point. Returns `"APPLIED"` the
    first time it runs against a given database, `"NOOP"` on every
    subsequent call. Raises `Phase7DMigrationDriftError` if a prior
    application's recorded checksum disagrees with this module's current
    `MIGRATION_CHECKSUM`, and `Phase7DSchemaPrerequisiteError` if
    `schema.init_schema`/`phase7b_schema.migrate_phase7b_schema` have not
    already run on this connection.

    `fail_at` is a test-only instrumentation seam (one of `"new_tables"`,
    `"triggers"`, `"trigger_integrity_holds"`, `"operator_actions"`,
    `"ledger_row"`) proving atomic rollback at each migration phase. Never
    set by any production caller.
    """
    if not _table_exists(conn, "schema_migrations") or not _table_exists(
        conn, "trigger_integrity_holds"
    ):
        raise Phase7DSchemaPrerequisiteError(
            "schema.init_schema(conn) and phase7b_schema.migrate_phase7b_schema(conn) must both "
            "run before migrate_phase7d_schema(conn) on this connection"
        )

    existing = conn.execute(
        "SELECT migration_checksum FROM schema_migrations WHERE migration_version = ?",
        (MIGRATION_VERSION,),
    ).fetchone()
    if existing is not None:
        if existing["migration_checksum"] != MIGRATION_CHECKSUM:
            raise Phase7DMigrationDriftError(
                f"schema_migrations row for {MIGRATION_VERSION!r} has checksum "
                f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM!r}"
            )
        return "NOOP"

    # PRAGMA foreign_keys is a no-op once a transaction is already open
    # (Phase7BUnitOfWork's own L2 finding) -- it and legacy_alter_table
    # (needed so ALTER TABLE RENAME does not try to rewrite other tables'
    # trigger bodies against the momentarily-dropped old table -- observed
    # empirically to raise "no such table" against trg_attempt_insert_
    # blocked_by_hold otherwise) must both be set before BEGIN.
    original_foreign_keys = conn.execute("PRAGMA foreign_keys").fetchone()[0]
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("PRAGMA legacy_alter_table = ON")
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            for stmt in NEW_TABLE_DDL:
                conn.execute(stmt)
            if fail_at == "new_tables":
                raise InjectedPhase7DMigrationFailure("new_tables")

            for stmt in TRIGGER_DDL:
                conn.execute(stmt)
            if fail_at == "triggers":
                raise InjectedPhase7DMigrationFailure("triggers")

            _rebuild_trigger_integrity_holds(conn)
            if fail_at == "trigger_integrity_holds":
                raise InjectedPhase7DMigrationFailure("trigger_integrity_holds")

            _rebuild_operator_actions(conn)
            if fail_at == "operator_actions":
                raise InjectedPhase7DMigrationFailure("operator_actions")

            violations = conn.execute("PRAGMA foreign_key_check").fetchall()
            if violations:
                raise RuntimeError(
                    f"phase7d migration produced foreign-key violations: {violations}"
                )

            now_us = int(
                (datetime.now(UTC) - datetime(1970, 1, 1, tzinfo=UTC)).total_seconds() * 1e6
            )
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
                raise InjectedPhase7DMigrationFailure("ledger_row")
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()
    finally:
        conn.execute(f"PRAGMA foreign_keys = {'ON' if original_foreign_keys else 'OFF'}")
        conn.execute("PRAGMA legacy_alter_table = OFF")
    return "APPLIED"


def owned_trigger_names() -> set[str]:
    names = set()
    for stmt in TRIGGER_DDL:
        s = stmt.strip()
        if not s.startswith("CREATE TRIGGER"):
            continue
        tokens = s.split()
        idx = tokens.index("TRIGGER") + 1
        if tokens[idx : idx + 3] == ["IF", "NOT", "EXISTS"]:
            idx += 3
        names.add(tokens[idx])
    return names


def owned_table_names() -> set[str]:
    names = set()
    for stmt in NEW_TABLE_DDL:
        s = stmt.strip()
        if not s.startswith("CREATE TABLE"):
            continue
        tokens = s.split()
        idx = tokens.index("TABLE") + 1
        if tokens[idx : idx + 3] == ["IF", "NOT", "EXISTS"]:
            idx += 3
        names.add(tokens[idx])
    return names


def owned_index_names() -> set[str]:
    names = set()
    for stmt in NEW_TABLE_DDL:
        s = stmt.strip()
        if s.startswith("CREATE UNIQUE INDEX") or s.startswith("CREATE INDEX"):
            tokens = s.split()
            idx = tokens.index("INDEX") + 1
            if tokens[idx : idx + 3] == ["IF", "NOT", "EXISTS"]:
                idx += 3
            names.add(tokens[idx])
    return names


EXPECTED_NEW_TABLES: set[str] = owned_table_names()
EXPECTED_ACTIVE_TRIGGERS: set[str] = owned_trigger_names()
EXPECTED_INDEXES: set[str] = owned_index_names()
_OWNED_REBUILT_TABLES: set[str] = {"trigger_integrity_holds", "operator_actions"}


def compute_owned_schema_fingerprint(conn: sqlite3.Connection) -> str:
    """Hashes only Phase-7D-owned or Phase-7D-widened tables, indexes, and
    triggers (enumerated, not inferred) -- an unrelated future table or
    column addition never invalidates it, while any change to an owned
    object does."""
    owned = sorted(
        EXPECTED_NEW_TABLES | EXPECTED_INDEXES | EXPECTED_ACTIVE_TRIGGERS | _OWNED_REBUILT_TABLES
    )
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()
