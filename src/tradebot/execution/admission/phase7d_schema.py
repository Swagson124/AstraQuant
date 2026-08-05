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
import json
import sqlite3
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from tradebot.core.identity import build_control_epoch_id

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


def _parse_canonical_utc(raw: object) -> datetime:
    """Parses `raw` as a canonical UTC ISO-8601 timestamp -- exact
    `.isoformat()` spelling only. A value that parses as a valid,
    genuinely UTC timestamp under a *different* spelling (a `Z` suffix,
    a zero offset spelled some other way) is still rejected: every
    timestamp this codebase's stores ever persist is written via
    `datetime.isoformat()` on an already-UTC-aware value, which never
    emits anything but this one exact form, so any other spelling can
    only originate from a source that bypassed the store -- exactly the
    out-of-band tampering these preflight scans exist to catch. Raises
    plain `ValueError` for anything else; every caller translates this
    into its own typed, fail-closed domain exception with row context."""
    if type(raw) is not str:
        raise ValueError(f"must be a persisted TEXT timestamp, got {raw!r} ({type(raw).__name__})")
    try:
        parsed = datetime.fromisoformat(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{raw!r} could not be parsed as an ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{raw!r} must be timezone-aware UTC")
    if raw != parsed.isoformat():
        raise ValueError(
            f"{raw!r} is not canonical UTC ISO-8601 spelling (expected {parsed.isoformat()!r})"
        )
    return parsed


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


def _exact_epoch_microseconds(value: datetime) -> int:
    """Exact integer conversion of a UTC datetime to microseconds since
    the Unix epoch -- pure integer field arithmetic, never a float
    multiplication (`total_seconds() * 1e6`, which can lose precision at
    real-world magnitudes)."""
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


class Phase7DSchemaFingerprintDriftError(Exception):
    """Raised on a NOOP re-invocation when the live, freshly recomputed
    Phase-7D-owned schema fingerprint disagrees with the fingerprint
    recorded at the original APPLIED call -- proves a dropped/altered
    trigger, index, or table is detected on every subsequent call, not
    just at the moment it was applied."""


def migrate_phase7d_schema(
    conn: sqlite3.Connection, *, fail_at: str | None = None, now: datetime | None = None
) -> str:
    """Idempotent Phase 7D migration entry point. Returns `"APPLIED"` the
    first time it runs against a given database, `"NOOP"` on every
    subsequent call -- and on every NOOP call, recomputes the live
    Phase-7D-owned schema fingerprint and compares it against the one
    recorded at APPLY time, raising `Phase7DSchemaFingerprintDriftError`
    if a trigger/table/index was dropped or altered out from under this
    migration since (a stale static-checksum check alone would miss this,
    since `MIGRATION_CHECKSUM` only ever reflects this module's own
    source, never the live database). Raises `Phase7DMigrationDriftError`
    if a prior application's recorded checksum disagrees with this
    module's current `MIGRATION_CHECKSUM`, and `Phase7DSchemaPrerequisiteError`
    if `schema.init_schema`/`phase7b_schema.migrate_phase7b_schema` have not
    already run on this connection.

    `now` is an injectable clock seam (defaults to a real UTC wall-clock
    read only if omitted) -- this module never reads the clock via a
    hidden internal call.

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
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version = ?",
        (MIGRATION_VERSION,),
    ).fetchone()
    if existing is not None:
        if existing["migration_checksum"] != MIGRATION_CHECKSUM:
            raise Phase7DMigrationDriftError(
                f"schema_migrations row for {MIGRATION_VERSION!r} has checksum "
                f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM!r}"
            )
        live_fingerprint = compute_owned_schema_fingerprint(conn)
        if live_fingerprint != existing["schema_fingerprint"]:
            raise Phase7DSchemaFingerprintDriftError(
                f"live Phase-7D-owned schema fingerprint {live_fingerprint!r} disagrees with "
                f"the fingerprint {existing['schema_fingerprint']!r} recorded when "
                f"{MIGRATION_VERSION!r} was applied -- a table/index/trigger this migration "
                "owns was dropped or altered outside this migration"
            )
        return "NOOP"

    # PRAGMA foreign_keys is a no-op once a transaction is already open
    # (Phase7BUnitOfWork's own L2 finding) -- it and legacy_alter_table
    # (needed so ALTER TABLE RENAME does not try to rewrite other tables'
    # trigger bodies against the momentarily-dropped old table -- observed
    # empirically to raise "no such table" against trg_attempt_insert_
    # blocked_by_hold otherwise) must both be set before BEGIN, and both
    # restored to the caller's own original value afterward -- never
    # forced to a hardcoded OFF, which would silently discard a caller's
    # own legacy_alter_table intent.
    original_foreign_keys = conn.execute("PRAGMA foreign_keys").fetchone()[0]
    original_legacy_alter_table = conn.execute("PRAGMA legacy_alter_table").fetchone()[0]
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
                raise InjectedPhase7DMigrationFailure("ledger_row")
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()
    finally:
        conn.execute(f"PRAGMA foreign_keys = {'ON' if original_foreign_keys else 'OFF'}")
        conn.execute(
            f"PRAGMA legacy_alter_table = {'ON' if original_legacy_alter_table else 'OFF'}"
        )
    return "APPLIED"


def owned_trigger_names(ddl_list: list[str] | None = None) -> set[str]:
    names = set()
    for stmt in TRIGGER_DDL if ddl_list is None else ddl_list:
        s = stmt.strip()
        if not s.startswith("CREATE TRIGGER"):
            continue
        tokens = s.split()
        idx = tokens.index("TRIGGER") + 1
        if tokens[idx : idx + 3] == ["IF", "NOT", "EXISTS"]:
            idx += 3
        names.add(tokens[idx])
    return names


def owned_table_names(ddl_list: list[str] | None = None) -> set[str]:
    names = set()
    for stmt in NEW_TABLE_DDL if ddl_list is None else ddl_list:
        s = stmt.strip()
        if not s.startswith("CREATE TABLE"):
            continue
        tokens = s.split()
        idx = tokens.index("TABLE") + 1
        if tokens[idx : idx + 3] == ["IF", "NOT", "EXISTS"]:
            idx += 3
        names.add(tokens[idx])
    return names


def owned_index_names(ddl_list: list[str] | None = None) -> set[str]:
    names = set()
    for stmt in NEW_TABLE_DDL if ddl_list is None else ddl_list:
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


# ---------------------------------------------------------------------------
# Phase 7D v2: additive remediation migration, sequenced strictly after v1.
#
# `MIGRATION_VERSION` (v1, above) is a pushed, potentially-already-applied
# candidate (`4359c71`) -- every byte of its DDL, `MIGRATION_CHECKSUM`, and
# `MIGRATION_VERSION` string are left completely untouched here, so no
# database that already ran v1 ever drifts. Every new schema object this
# remediation requires (immutable UPDATE/DELETE triggers and exact
# storage-class/canonical-scale checks on the three v1-owned anchor/
# causation tables; a `control_epochs` CHECK enforcing
# `deactivated_at >= activated_at`; a partial unique index enforcing at
# most one active `kill_switch` epoch) is instead a second, independent,
# additive migration -- its own checksum, its own schema_fingerprint, its
# own schema_migrations ledger row, gated on v1 having already applied
# with an unchanged checksum.
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V2 = "phase_7d_v2"

_SENTINEL_INSTRUMENT_POLICY_HASH = "UNGROUNDED_INSTRUMENT_POLICY_HASH"
"""The exact transparent placeholder the pre-remediation store minted into
`hold_safety_authorizations.instrument_policy_hash` -- never a disguised
hash of real content. v2's migration finds and quarantines any such row
still `state = 'AUTHORIZED'` (see `_quarantine_sentinel_safety_authorizations`)."""


class Phase7DSchemaV2MixedScaleError(Exception):
    """Raised when `daily_baseline_events`/`high_water_mark_events`
    already contains rows persisted at more than one `money_scale` before
    v2 ever runs -- the pre-v2 store could write a fresh caller-supplied
    `money_scale` on every call with no canonical-series enforcement at
    all, so a real, already-migrated v1 database could genuinely have
    mixed scales. v2 never silently picks or rewrites a canonical scale
    for pre-existing financial history -- this requires manual operator
    remediation first."""


class Phase7DSchemaV2CausationIntegrityError(Exception):
    """Raised by `migrate_phase7d_schema_v2`'s preflight integrity scan
    (`_scan_causation_evidence_integrity`) when an existing
    `control_epoch_causation_evidence` row does not parse as duplicate-
    key-free canonical JSON, its recomputed canonical hash disagrees with
    its own persisted `evidence_hash`, its embedded `cause_type` disagrees
    with the column, or its `cause_type` disagrees with its linked
    `control_epochs.control_type`. v2 installs immutable UPDATE/DELETE
    triggers on this table -- once applied, a row already corrupted
    before v2 ran would be frozen that way forever. This scan runs before
    any DDL/write, so a corrupt row blocks v2 from running at all rather
    than silently freezing it."""


_CAUSE_TYPE_TO_CONTROL_TYPE: dict[str, str] = {
    "daily_loss_breach": "daily_loss_breach",
    "drawdown_breach": "drawdown_breach",
    "kill_switch_file": "kill_switch",
}


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """`object_pairs_hook` for `json.loads` -- rejects a duplicate JSON
    object key fail-closed rather than silently keeping only the last
    value (Python `json`'s own default)."""
    seen: set[str] = set()
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in seen:
            raise ValueError(f"duplicate JSON object key: {key!r}")
        seen.add(key)
        result[key] = value
    return result


def _canonical_json_dumps(obj: object) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _scan_causation_evidence_integrity(conn: sqlite3.Connection) -> None:
    """Preflight integrity scan over every existing
    `control_epoch_causation_evidence` row, run before any v2 DDL/write:
    each row's `evidence_json` must parse as duplicate-key-free JSON, and
    the persisted bytes must already be byte-identical to their own
    canonical serialization (never merely "hashes the same after
    re-canonicalizing" -- a whitespace- or key-order-only tamper that
    still canonicalizes to the same semantic content, and therefore the
    same *semantic* hash, is rejected here precisely because the exact
    persisted bytes are the contract, not just their meaning); the
    recomputed canonical hash must exactly match the row's own persisted
    `evidence_hash` (never trust the stored hash column at face value);
    `recorded_at` must be canonical UTC ISO-8601 spelling; the parsed
    value's own embedded `cause_type` (if present) must agree with the
    column; and the row's `cause_type` must be consistent with its linked
    `control_epochs.control_type`. Raises
    `Phase7DSchemaV2CausationIntegrityError` fail-closed on the first
    disagreement found. No-op if the table does not exist yet."""
    if not _table_exists(conn, "control_epoch_causation_evidence"):
        return
    rows = conn.execute(
        "SELECT control_epoch_id, cause_type, evidence_json, evidence_hash, recorded_at "
        "FROM control_epoch_causation_evidence"
    ).fetchall()
    for row in rows:
        control_epoch_id = row["control_epoch_id"]
        try:
            parsed = json.loads(row["evidence_json"], object_pairs_hook=_reject_duplicate_keys)
        except ValueError as exc:
            raise Phase7DSchemaV2CausationIntegrityError(
                f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json is "
                f"not valid duplicate-key-free JSON: {exc}"
            ) from exc
        canonical = _canonical_json_dumps(parsed)
        if row["evidence_json"] != canonical:
            raise Phase7DSchemaV2CausationIntegrityError(
                f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json is "
                "not byte-identical to its own canonical serialization (e.g. whitespace or "
                "key-order tampering) -- exact canonical bytes are required, not just a "
                "matching hash after re-canonicalization"
            )
        recomputed_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        if recomputed_hash != row["evidence_hash"]:
            raise Phase7DSchemaV2CausationIntegrityError(
                f"control_epoch_causation_evidence row {control_epoch_id!r}: recomputed "
                f"canonical evidence hash {recomputed_hash!r} disagrees with the persisted "
                f"evidence_hash {row['evidence_hash']!r}"
            )
        try:
            _parse_canonical_utc(row["recorded_at"])
        except ValueError as exc:
            raise Phase7DSchemaV2CausationIntegrityError(
                f"control_epoch_causation_evidence row {control_epoch_id!r}: recorded_at: {exc}"
            ) from exc
        embedded_cause_type = parsed.get("cause_type") if isinstance(parsed, dict) else None
        if embedded_cause_type is not None and embedded_cause_type != row["cause_type"]:
            raise Phase7DSchemaV2CausationIntegrityError(
                f"control_epoch_causation_evidence row {control_epoch_id!r}: evidence_json's "
                f"own cause_type {embedded_cause_type!r} disagrees with the column value "
                f"{row['cause_type']!r}"
            )
        expected_control_type = _CAUSE_TYPE_TO_CONTROL_TYPE.get(row["cause_type"])
        epoch_row = conn.execute(
            "SELECT control_type FROM control_epochs WHERE control_epoch_id = ?",
            (control_epoch_id,),
        ).fetchone()
        if epoch_row is None:
            raise Phase7DSchemaV2CausationIntegrityError(
                f"control_epoch_causation_evidence row {control_epoch_id!r} has no matching "
                "control_epochs row"
            )
        if expected_control_type is None or epoch_row["control_type"] != expected_control_type:
            raise Phase7DSchemaV2CausationIntegrityError(
                f"control_epoch_causation_evidence row {control_epoch_id!r}: cause_type "
                f"{row['cause_type']!r} is inconsistent with linked control_epochs.control_type "
                f"{epoch_row['control_type']!r}"
            )


IMMUTABILITY_TRIGGER_DDL_V2: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_daily_baseline_events_immutable_update
    BEFORE UPDATE ON daily_baseline_events
    BEGIN
        SELECT RAISE(ABORT, 'daily_baseline_events rows are immutable -- append-only');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_daily_baseline_events_immutable_delete
    BEFORE DELETE ON daily_baseline_events
    BEGIN
        SELECT RAISE(ABORT, 'daily_baseline_events rows are immutable -- append-only');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_high_water_mark_events_immutable_update
    BEFORE UPDATE ON high_water_mark_events
    BEGIN
        SELECT RAISE(ABORT, 'high_water_mark_events rows are immutable -- append-only');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_high_water_mark_events_immutable_delete
    BEFORE DELETE ON high_water_mark_events
    BEGIN
        SELECT RAISE(ABORT, 'high_water_mark_events rows are immutable -- append-only');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_control_epoch_causation_evidence_immutable_update
    BEFORE UPDATE ON control_epoch_causation_evidence
    BEGIN
        SELECT RAISE(ABORT,
            'control_epoch_causation_evidence rows are immutable -- append-only');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_control_epoch_causation_evidence_immutable_delete
    BEFORE DELETE ON control_epoch_causation_evidence
    BEGIN
        SELECT RAISE(ABORT,
            'control_epoch_causation_evidence rows are immutable -- append-only');
    END
    """,
]

SHAPE_TRIGGER_DDL_V2: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_daily_baseline_events_shape
    BEFORE INSERT ON daily_baseline_events
    BEGIN
        SELECT RAISE(ABORT, 'daily_baseline_events.baseline_equity must be a stored INTEGER')
            WHERE typeof(NEW.baseline_equity) != 'integer';
        SELECT RAISE(ABORT, 'daily_baseline_events.applied_order must be a stored INTEGER')
            WHERE typeof(NEW.applied_order) != 'integer';
        SELECT RAISE(ABORT,
            'daily_baseline_events.money_scale must be a stored INTEGER between 0 and 8')
            WHERE typeof(NEW.money_scale) != 'integer'
                OR NEW.money_scale < 0 OR NEW.money_scale > 8;
        SELECT RAISE(ABORT,
            'daily_baseline_events: money_scale must match the series canonical scale')
            WHERE EXISTS (
                SELECT 1 FROM daily_baseline_events WHERE money_scale != NEW.money_scale
            );
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_high_water_mark_events_shape
    BEFORE INSERT ON high_water_mark_events
    BEGIN
        SELECT RAISE(ABORT,
            'high_water_mark_events.high_water_mark_equity must be a stored INTEGER')
            WHERE typeof(NEW.high_water_mark_equity) != 'integer';
        SELECT RAISE(ABORT, 'high_water_mark_events.applied_order must be a stored INTEGER')
            WHERE typeof(NEW.applied_order) != 'integer';
        SELECT RAISE(ABORT,
            'high_water_mark_events.money_scale must be a stored INTEGER between 0 and 8')
            WHERE typeof(NEW.money_scale) != 'integer'
                OR NEW.money_scale < 0 OR NEW.money_scale > 8;
        SELECT RAISE(ABORT,
            'high_water_mark_events: money_scale must match the series canonical scale')
            WHERE EXISTS (
                SELECT 1 FROM high_water_mark_events WHERE money_scale != NEW.money_scale
            );
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_control_epoch_causation_evidence_shape
    BEFORE INSERT ON control_epoch_causation_evidence
    BEGIN
        SELECT RAISE(ABORT,
            'control_epoch_causation_evidence.evidence_hash must be a 64-char sha256 hex digest')
            WHERE typeof(NEW.evidence_hash) != 'text' OR length(NEW.evidence_hash) != 64;
    END
    """,
]

_CONTROL_EPOCHS_REBUILD_DDL_V2 = """
    CREATE TABLE control_epochs_phase7d_v2_new (
        control_epoch_id TEXT PRIMARY KEY,
        control_type TEXT NOT NULL CHECK (control_type IN
            ('daily_loss_breach', 'drawdown_breach', 'kill_switch')),
        activated_at TEXT NOT NULL,
        deactivated_at TEXT,
        activated_by TEXT,
        UNIQUE (control_type, activated_at),
        CHECK (deactivated_at IS NULL OR deactivated_at >= activated_at)
    )
"""

_ONE_ACTIVE_KILL_SWITCH_INDEX_DDL_V2 = (
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_kill_switch_epoch "
    "ON control_epochs(control_type) WHERE control_type = 'kill_switch' "
    "AND deactivated_at IS NULL"
)

MIGRATION_CHECKSUM_V2: str = hashlib.sha256(
    "\n".join(
        IMMUTABILITY_TRIGGER_DDL_V2
        + SHAPE_TRIGGER_DDL_V2
        + [_CONTROL_EPOCHS_REBUILD_DDL_V2, _ONE_ACTIVE_KILL_SWITCH_INDEX_DDL_V2]
    ).encode("utf-8")
).hexdigest()


def _rebuild_control_epochs(conn: sqlite3.Connection) -> None:
    if not _table_exists(conn, "control_epochs"):
        raise Phase7DSchemaPrerequisiteError(
            "control_epochs does not exist -- schema.init_schema(conn) must run before "
            "migrate_phase7d_schema_v2(conn) on this connection"
        )
    columns = _table_column_names(conn, "control_epochs")
    required = {
        "control_epoch_id",
        "control_type",
        "activated_at",
        "deactivated_at",
        "activated_by",
    }
    if not required <= columns:
        raise Phase7DSchemaPrerequisiteError(
            "control_epochs is missing an expected column -- an unexpected schema shape for "
            "this migration to widen"
        )
    conn.execute(_CONTROL_EPOCHS_REBUILD_DDL_V2)
    conn.execute(
        "INSERT INTO control_epochs_phase7d_v2_new "
        "(control_epoch_id, control_type, activated_at, deactivated_at, activated_by) "
        "SELECT control_epoch_id, control_type, activated_at, deactivated_at, activated_by "
        "FROM control_epochs"
    )
    conn.execute("DROP TABLE control_epochs")
    conn.execute("ALTER TABLE control_epochs_phase7d_v2_new RENAME TO control_epochs")
    conn.execute(_ONE_ACTIVE_KILL_SWITCH_INDEX_DDL_V2)


def _quarantine_sentinel_safety_authorizations(conn: sqlite3.Connection, *, now_us: int) -> int:
    """Finds any `hold_safety_authorizations` row a pre-remediation store
    minted with the transparent `instrument_policy_hash` sentinel and
    still `state = 'AUTHORIZED'`, and transitions it to `EXPIRED` --
    schema-legal without any CHECK widening (`EXPIRED` already existed).
    Such a row was never truthfully grounded in real per-instrument
    policy and must never remain consumable as if it were. No-op (and no
    error) if `hold_safety_authorizations` does not exist yet on this
    connection (Phase 7B schema not migrated) or contains no such row."""
    if not _table_exists(conn, "hold_safety_authorizations"):
        return 0
    cursor = conn.execute(
        "UPDATE hold_safety_authorizations SET state = 'EXPIRED', expired_at = ?, "
        "expiration_reason = "
        "'ungrounded_instrument_policy_sentinel_quarantined_by_phase7d_v2' "
        "WHERE instrument_policy_hash = ? AND state = 'AUTHORIZED'",
        (now_us, _SENTINEL_INSTRUMENT_POLICY_HASH),
    )
    return cursor.rowcount


EXPECTED_ACTIVE_TRIGGERS_V2: set[str] = owned_trigger_names(
    IMMUTABILITY_TRIGGER_DDL_V2 + SHAPE_TRIGGER_DDL_V2
)
EXPECTED_INDEXES_V2: set[str] = {"idx_one_active_kill_switch_epoch"}
_OWNED_REBUILT_TABLES_V2: set[str] = {"control_epochs"}


def compute_owned_schema_fingerprint_v2(conn: sqlite3.Connection) -> str:
    """The v2 analog of `compute_owned_schema_fingerprint`, scoped only to
    v2-owned/widened objects -- kept entirely separate from the v1
    function so v1's own already-recorded fingerprint (computed before v2
    ever existed) is never perturbed by v2's introduction."""
    owned = sorted(EXPECTED_ACTIVE_TRIGGERS_V2 | EXPECTED_INDEXES_V2 | _OWNED_REBUILT_TABLES_V2)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def migrate_phase7d_schema_v2(
    conn: sqlite3.Connection,
    *,
    fail_at: str | None = None,
    now: datetime | None = None,
    mid_transaction_probe: Callable[[], None] | None = None,
) -> str:
    """Idempotent Phase 7D v2 migration entry point -- must run strictly
    after `migrate_phase7d_schema` (v1) has already `"APPLIED"` on this
    connection with an unchanged `MIGRATION_CHECKSUM` (raises
    `Phase7DSchemaPrerequisiteError`/`Phase7DMigrationDriftError`
    otherwise). Returns `"APPLIED"` the first time it runs, `"NOOP"` on
    every subsequent call (recomputing and comparing the live v2-owned
    schema fingerprint every time, exactly like v1). Raises
    `Phase7DSchemaV2MixedScaleError` fail-closed, before touching any
    schema, if `daily_baseline_events`/`high_water_mark_events` already
    contains rows at more than one `money_scale` (a real possibility
    against an already-migrated v1 database, since v1's store had no
    canonical-scale enforcement at all). Also raises
    `Phase7DSchemaV2CausationIntegrityError` fail-closed, before touching
    any schema, if any existing `control_epoch_causation_evidence` row's
    `evidence_json`/`evidence_hash` disagree once recomputed canonically,
    or its `cause_type` disagrees with its own embedded value or its
    linked `control_epochs.control_type` -- v2 is about to make this
    table's rows immutable, so a row already corrupted before v2 ran must
    never be silently frozen that way forever.

    Every prerequisite/checksum/fingerprint verification and every data
    integrity scan above now runs *inside* one `BEGIN IMMEDIATE` write
    transaction, acquired before any of it -- not, as an earlier version
    of this function did, as read-only checks performed before ever
    acquiring the write lock. That earlier ordering left a genuine
    TOCTOU window: another connection could mutate
    `control_epoch_causation_evidence`/`daily_baseline_events`/
    `high_water_mark_events` between this function's scan concluding
    "clean" and its own `BEGIN IMMEDIATE` actually acquiring the lock a
    moment later. `BEGIN IMMEDIATE` acquires SQLite's write lock
    immediately (any concurrent writer on another connection blocks or
    fails, `open_connection`'s default `busy_timeout` being unset means
    it fails immediately with `sqlite3.OperationalError`) and holds it
    continuously through every check, every scan, all DDL, the ledger
    write, and the final `COMMIT` -- so no mutation can ever land between
    the scan and the guard it installs.

    `now` is an injectable clock seam (defaults to a real UTC wall-clock
    read only if omitted).

    `fail_at` is a test-only instrumentation seam (one of `"triggers"`,
    `"control_epochs"`, `"quarantine_sentinels"`, `"ledger_row"`) proving
    atomic rollback at each migration phase. `mid_transaction_probe` is a
    second test-only instrumentation seam -- an optional zero-argument
    callable invoked once, immediately after the prerequisite/fingerprint
    checks and every data-integrity scan complete but strictly before any
    DDL statement executes, still fully inside the held write
    transaction -- used only to deterministically prove (via a second,
    real `sqlite3` connection opened and probed for a write inside the
    callback) that the lock is genuinely held at that exact point. Neither
    is ever set by any production caller.
    """
    original_foreign_keys = conn.execute("PRAGMA foreign_keys").fetchone()[0]
    original_legacy_alter_table = conn.execute("PRAGMA legacy_alter_table").fetchone()[0]
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("PRAGMA legacy_alter_table = ON")
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            if not _table_exists(conn, "schema_migrations"):
                raise Phase7DSchemaPrerequisiteError(
                    "schema.init_schema(conn) must run before migrate_phase7d_schema_v2(conn) "
                    "on this connection"
                )
            v1_row = conn.execute(
                "SELECT migration_checksum FROM schema_migrations WHERE migration_version = ?",
                (MIGRATION_VERSION,),
            ).fetchone()
            if v1_row is None:
                raise Phase7DSchemaPrerequisiteError(
                    f"migrate_phase7d_schema(conn) ({MIGRATION_VERSION!r}) must run before "
                    "migrate_phase7d_schema_v2(conn) on this connection"
                )
            if v1_row["migration_checksum"] != MIGRATION_CHECKSUM:
                raise Phase7DMigrationDriftError(
                    f"schema_migrations row for {MIGRATION_VERSION!r} has checksum "
                    f"{v1_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM!r}"
                )

            existing = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version = ?",
                (MIGRATION_VERSION_V2,),
            ).fetchone()
            if existing is not None:
                if existing["migration_checksum"] != MIGRATION_CHECKSUM_V2:
                    raise Phase7DMigrationDriftError(
                        f"schema_migrations row for {MIGRATION_VERSION_V2!r} has checksum "
                        f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V2!r}"
                    )
                live_fingerprint = compute_owned_schema_fingerprint_v2(conn)
                if live_fingerprint != existing["schema_fingerprint"]:
                    raise Phase7DSchemaFingerprintDriftError(
                        f"live Phase-7D-v2-owned schema fingerprint {live_fingerprint!r} "
                        f"disagrees with the fingerprint {existing['schema_fingerprint']!r} "
                        f"recorded when {MIGRATION_VERSION_V2!r} was applied -- a table/index/"
                        "trigger v2 owns was dropped or altered outside this migration"
                    )
                conn.commit()
                return "NOOP"

            for table in ("daily_baseline_events", "high_water_mark_events"):
                distinct = conn.execute(
                    f"SELECT COUNT(DISTINCT money_scale) AS n FROM {table}"
                ).fetchone()["n"]
                if distinct > 1:
                    raise Phase7DSchemaV2MixedScaleError(
                        f"{table} already contains rows persisted at more than one money_scale "
                        "-- migrate_phase7d_schema_v2 refuses to silently pick or rewrite a "
                        "canonical scale for pre-existing, real financial history; this "
                        "requires manual operator remediation before the canonical-scale "
                        "invariant can be enforced"
                    )

            # Preflight integrity scan: v2 is about to install immutable
            # UPDATE/DELETE triggers on control_epoch_causation_evidence,
            # which would freeze a row already corrupted before v2 ran
            # that way forever. A corrupt row blocks v2 from running at
            # all instead.
            _scan_causation_evidence_integrity(conn)

            if mid_transaction_probe is not None:
                mid_transaction_probe()

            for stmt in IMMUTABILITY_TRIGGER_DDL_V2 + SHAPE_TRIGGER_DDL_V2:
                conn.execute(stmt)
            if fail_at == "triggers":
                raise InjectedPhase7DMigrationFailure("triggers")

            _rebuild_control_epochs(conn)
            if fail_at == "control_epochs":
                raise InjectedPhase7DMigrationFailure("control_epochs")

            now_us = _exact_epoch_microseconds(now if now is not None else datetime.now(UTC))
            _quarantine_sentinel_safety_authorizations(conn, now_us=now_us)
            if fail_at == "quarantine_sentinels":
                raise InjectedPhase7DMigrationFailure("quarantine_sentinels")

            violations = conn.execute("PRAGMA foreign_key_check").fetchall()
            if violations:
                raise RuntimeError(
                    f"phase7d v2 migration produced foreign-key violations: {violations}"
                )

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
                raise InjectedPhase7DMigrationFailure("ledger_row")
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()
    finally:
        conn.execute(f"PRAGMA foreign_keys = {'ON' if original_foreign_keys else 'OFF'}")
        conn.execute(
            f"PRAGMA legacy_alter_table = {'ON' if original_legacy_alter_table else 'OFF'}"
        )
    return "APPLIED"


# ---------------------------------------------------------------------------
# Phase 7D v3: further additive remediation, sequenced strictly after v2.
#
# `phase_7d_v2` is itself now a pushed, potentially-already-applied
# candidate (`c7a41b4`) -- its own DDL/checksum/`MIGRATION_VERSION_V2` are
# left completely untouched here. The one new schema object this
# remediation requires (a `control_epochs` UPDATE guard rejecting any
# change to its identity/basis columns -- `control_epoch_id`,
# `control_type`, `activated_at`, `activated_by` -- while still permitting
# the one legitimate UPDATE this table ever receives, `deactivated_at`) is
# a third, independent, additive migration: its own checksum, its own
# schema_fingerprint, its own schema_migrations ledger row, gated on v2
# having already applied with an unchanged checksum. No table rebuild is
# needed (a plain `CREATE TRIGGER` needs neither `legacy_alter_table` nor
# `PRAGMA foreign_keys = OFF`).
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V3 = "phase_7d_v3"


class Phase7DSchemaV3EpochIntegrityError(Exception):
    """Raised by `migrate_phase7d_schema_v3`'s (and
    `migrate_phase7d_schema_v4`'s) preflight integrity scan
    (`_scan_control_epochs_integrity`) when an existing `control_epochs`
    row fails any of: exact storage classes; canonical UTC timestamp
    spelling for `activated_at`/`deactivated_at`; the deterministic
    `control_epoch_id` recomputed from the row's own persisted
    `(control_type, activated_at)` matching its own primary key; a
    linked `control_epoch_causation_evidence` row existing with a
    `cause_type` consistent with `control_type`; or (when
    `deactivated_at` is set) a matching `operator_actions` audit row
    existing. v3 installs an identity-immutability trigger and v4 a
    deactivation-one-way trigger -- once either applies, a row already
    corrupted before that point would be frozen that way forever, or
    (for the specific tampered-`activated_at`-then-early-deactivation
    scenario this finding reproduced) would let a *subsequent*
    deactivation succeed against a falsified `activated_at` that was
    never the row's true activation time. This scan runs before any
    DDL/write, so a corrupt row blocks the migration from running at all
    rather than silently building new guarantees on top of it."""


_CONTROL_TYPE_TO_ACTION_TYPE: dict[str, str] = {
    "kill_switch": "DEACTIVATE_KILL_SWITCH",
    "drawdown_breach": "ACKNOWLEDGE_DRAWDOWN_RESET",
    "daily_loss_breach": "ACKNOWLEDGE_DAILY_LOSS_RESET",
}


def _scan_control_epochs_integrity(conn: sqlite3.Connection) -> None:
    """Preflight integrity scan over every existing `control_epochs` row,
    run before any v3/v4 DDL/write -- see `Phase7DSchemaV3EpochIntegrityError`
    for exactly what is checked and why. No-op if `control_epochs` does
    not exist yet (should not happen given v3/v4's own prerequisites, but
    defensive rather than assumed)."""
    if not _table_exists(conn, "control_epochs"):
        return
    rows = conn.execute(
        "SELECT control_epoch_id, control_type, activated_at, deactivated_at, activated_by "
        "FROM control_epochs"
    ).fetchall()
    for row in rows:
        control_epoch_id = row["control_epoch_id"]
        if type(control_epoch_id) is not str:
            raise Phase7DSchemaV3EpochIntegrityError(
                f"control_epochs.control_epoch_id must be a persisted TEXT value, got "
                f"{control_epoch_id!r} ({type(control_epoch_id).__name__})"
            )
        if type(row["control_type"]) is not str:
            raise Phase7DSchemaV3EpochIntegrityError(
                f"control_epochs row {control_epoch_id!r}: control_type must be a persisted "
                f"TEXT value, got {row['control_type']!r} ({type(row['control_type']).__name__})"
            )
        if row["activated_by"] is not None and type(row["activated_by"]) is not str:
            raise Phase7DSchemaV3EpochIntegrityError(
                f"control_epochs row {control_epoch_id!r}: activated_by must be a persisted "
                f"TEXT value or NULL, got {row['activated_by']!r} "
                f"({type(row['activated_by']).__name__})"
            )

        try:
            activated_at = _parse_canonical_utc(row["activated_at"])
        except ValueError as exc:
            raise Phase7DSchemaV3EpochIntegrityError(
                f"control_epochs row {control_epoch_id!r}: activated_at: {exc}"
            ) from exc

        recomputed_id = build_control_epoch_id(row["control_type"], activated_at)
        if recomputed_id != control_epoch_id:
            raise Phase7DSchemaV3EpochIntegrityError(
                f"control_epochs row {control_epoch_id!r} does not match the deterministic id "
                f"recomputed from its own persisted control_type/activated_at "
                f"({recomputed_id!r}) -- possible identity/basis corruption"
            )

        causation_row = conn.execute(
            "SELECT cause_type FROM control_epoch_causation_evidence WHERE control_epoch_id = ?",
            (control_epoch_id,),
        ).fetchone()
        if causation_row is None:
            raise Phase7DSchemaV3EpochIntegrityError(
                f"control_epochs row {control_epoch_id!r} has no matching "
                "control_epoch_causation_evidence row"
            )
        expected_control_type = _CAUSE_TYPE_TO_CONTROL_TYPE.get(causation_row["cause_type"])
        if expected_control_type is None or expected_control_type != row["control_type"]:
            raise Phase7DSchemaV3EpochIntegrityError(
                f"control_epochs row {control_epoch_id!r}: control_type "
                f"{row['control_type']!r} is inconsistent with its causation row's cause_type "
                f"{causation_row['cause_type']!r}"
            )

        # The most recent operator_actions deactivation audit row for this
        # epoch (if any) is checked regardless of the row's *current*
        # deactivated_at value -- an audit row proving a deactivation was
        # once genuinely performed, paired with a *current* deactivated_at
        # of NULL, is exactly the reactivation-evidence signature this
        # scan must catch (only the current value skipping this section
        # entirely, as an earlier version of this scan did, would miss a
        # deactivated_at that was rewritten back to NULL out-of-band).
        expected_action_type = _CONTROL_TYPE_TO_ACTION_TYPE.get(row["control_type"])
        latest_audit_row = conn.execute(
            "SELECT performed_at FROM operator_actions WHERE target_table = 'control_epochs' "
            "AND target_id = ? AND action_type = ? ORDER BY performed_at DESC LIMIT 1",
            (control_epoch_id, expected_action_type),
        ).fetchone()

        if row["deactivated_at"] is None:
            if latest_audit_row is not None:
                raise Phase7DSchemaV3EpochIntegrityError(
                    f"control_epochs row {control_epoch_id!r} has deactivated_at NULL, but a "
                    f"prior operator_actions deactivation audit row exists (performed_at "
                    f"{latest_audit_row['performed_at']!r}) -- possible reactivation "
                    "(deactivated_at rewritten back to NULL) bypassing the store's own "
                    "one-way deactivation guarantee"
                )
            continue

        try:
            deactivated_at = _parse_canonical_utc(row["deactivated_at"])
        except ValueError as exc:
            raise Phase7DSchemaV3EpochIntegrityError(
                f"control_epochs row {control_epoch_id!r}: deactivated_at: {exc}"
            ) from exc
        # Defense-in-depth, not reachable through any currently-existing
        # write path: v2's own CHECK (deactivated_at >= activated_at) --
        # enforced on every INSERT, including v2's own table-rebuild copy
        # -- already makes this unreachable for a database that ever
        # legitimately reached v2, and canonical same-format ISO-8601 UTC
        # strings compare lexicographically identically to chronological
        # order. Kept as an explicit, independently-verified invariant
        # here rather than trusted-by-implication from a constraint this
        # function does not itself own.
        if deactivated_at < activated_at:
            raise Phase7DSchemaV3EpochIntegrityError(
                f"control_epochs row {control_epoch_id!r}: deactivated_at "
                f"{row['deactivated_at']!r} precedes its own activated_at "
                f"{row['activated_at']!r}"
            )

        if latest_audit_row is None or latest_audit_row["performed_at"] != row["deactivated_at"]:
            raise Phase7DSchemaV3EpochIntegrityError(
                f"control_epochs row {control_epoch_id!r} is deactivated at "
                f"{row['deactivated_at']!r} but has no matching operator_actions audit row -- "
                "possible out-of-band deactivation bypassing the store's own audited path"
            )


IDENTITY_TRIGGER_DDL_V3: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_control_epochs_immutable_identity
    BEFORE UPDATE ON control_epochs
    WHEN NEW.control_epoch_id != OLD.control_epoch_id
        OR NEW.control_type != OLD.control_type
        OR NEW.activated_at != OLD.activated_at
        OR NEW.activated_by IS NOT OLD.activated_by
    BEGIN
        SELECT RAISE(ABORT, 'control_epochs: identity/basis columns are immutable -- only deactivated_at may ever be updated');
    END
    """,  # noqa: E501
]

MIGRATION_CHECKSUM_V3: str = hashlib.sha256(
    "\n".join(IDENTITY_TRIGGER_DDL_V3).encode("utf-8")
).hexdigest()

EXPECTED_ACTIVE_TRIGGERS_V3: set[str] = owned_trigger_names(IDENTITY_TRIGGER_DDL_V3)


def compute_owned_schema_fingerprint_v3(conn: sqlite3.Connection) -> str:
    """The v3 analog of `compute_owned_schema_fingerprint`/`_v2`, scoped
    only to v3-owned objects -- kept entirely separate so v1/v2's own
    already-recorded fingerprints are never perturbed by v3's
    introduction."""
    owned = sorted(EXPECTED_ACTIVE_TRIGGERS_V3)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def migrate_phase7d_schema_v3(
    conn: sqlite3.Connection,
    *,
    fail_at: str | None = None,
    now: datetime | None = None,
    mid_transaction_probe: Callable[[], None] | None = None,
) -> str:
    """Idempotent Phase 7D v3 migration entry point -- must run strictly
    after `migrate_phase7d_schema_v2` has already `"APPLIED"` on this
    connection with an unchanged `MIGRATION_CHECKSUM_V2` *and* an
    unchanged live v2-owned schema fingerprint (recomputed and compared
    here, not just the static ledger checksum -- a dropped/altered v2
    trigger, index, or table must block v3 from ever running on top of
    it, raising `Phase7DSchemaFingerprintDriftError`). Raises
    `Phase7DSchemaPrerequisiteError`/`Phase7DMigrationDriftError`
    otherwise. Also raises `Phase7DSchemaV3EpochIntegrityError`
    fail-closed, before touching any schema, if any existing
    `control_epochs` row fails `_scan_control_epochs_integrity` -- v3 is
    about to make this table's identity/basis columns immutable, so a row
    already corrupted before v3 ran (e.g. a directly-tampered
    `activated_at`) must never be silently built on top of. Returns
    `"APPLIED"` the first time it runs, `"NOOP"` on every subsequent call
    (recomputing and comparing the live v3-owned schema fingerprint every
    time, exactly like v1/v2).

    Every prerequisite/checksum/fingerprint verification and the entire
    preflight scan now run *inside* one `BEGIN IMMEDIATE` write
    transaction, acquired before any of it, held continuously through the
    scan, all DDL, the ledger write, and the final `COMMIT` -- see
    `migrate_phase7d_schema_v2`'s own docstring for the full TOCTOU
    rationale, identical here.

    `now` is an injectable clock seam (defaults to a real UTC wall-clock
    read only if omitted).

    `fail_at` is a test-only instrumentation seam (one of `"trigger"`,
    `"ledger_row"`) proving atomic rollback. `mid_transaction_probe` is a
    second test-only instrumentation seam, invoked once immediately after
    every check/scan completes but before any DDL, still fully inside the
    held write transaction. Neither is ever set by any production caller.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        if not _table_exists(conn, "schema_migrations"):
            raise Phase7DSchemaPrerequisiteError(
                "schema.init_schema(conn) must run before migrate_phase7d_schema_v3(conn) on "
                "this connection"
            )
        v2_row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (MIGRATION_VERSION_V2,),
        ).fetchone()
        if v2_row is None:
            raise Phase7DSchemaPrerequisiteError(
                f"migrate_phase7d_schema_v2(conn) ({MIGRATION_VERSION_V2!r}) must run before "
                "migrate_phase7d_schema_v3(conn) on this connection"
            )
        if v2_row["migration_checksum"] != MIGRATION_CHECKSUM_V2:
            raise Phase7DMigrationDriftError(
                f"schema_migrations row for {MIGRATION_VERSION_V2!r} has checksum "
                f"{v2_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V2!r}"
            )
        live_v2_fingerprint = compute_owned_schema_fingerprint_v2(conn)
        if live_v2_fingerprint != v2_row["schema_fingerprint"]:
            raise Phase7DSchemaFingerprintDriftError(
                f"live Phase-7D-v2-owned schema fingerprint {live_v2_fingerprint!r} disagrees "
                f"with the fingerprint {v2_row['schema_fingerprint']!r} recorded when "
                f"{MIGRATION_VERSION_V2!r} was applied -- a table/index/trigger v2 owns was "
                "dropped or altered outside this migration; refusing to apply v3 on top of it"
            )

        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (MIGRATION_VERSION_V3,),
        ).fetchone()
        if existing is not None:
            if existing["migration_checksum"] != MIGRATION_CHECKSUM_V3:
                raise Phase7DMigrationDriftError(
                    f"schema_migrations row for {MIGRATION_VERSION_V3!r} has checksum "
                    f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V3!r}"
                )
            live_fingerprint = compute_owned_schema_fingerprint_v3(conn)
            if live_fingerprint != existing["schema_fingerprint"]:
                raise Phase7DSchemaFingerprintDriftError(
                    f"live Phase-7D-v3-owned schema fingerprint {live_fingerprint!r} disagrees "
                    f"with the fingerprint {existing['schema_fingerprint']!r} recorded when "
                    f"{MIGRATION_VERSION_V3!r} was applied -- a trigger v3 owns was dropped or "
                    "altered outside this migration"
                )
            conn.commit()
            return "NOOP"

        # Preflight integrity scan: v3 is about to make control_epochs'
        # identity/basis columns immutable, which would build a false
        # sense of integrity on top of a row already tampered before v3
        # ran (this finding's own reproduced scenario: activated_at
        # silently rewritten earlier, then a later deactivation succeeds
        # against the falsified value). A corrupt row blocks v3 entirely.
        _scan_control_epochs_integrity(conn)

        if mid_transaction_probe is not None:
            mid_transaction_probe()

        now_us = _exact_epoch_microseconds(now if now is not None else datetime.now(UTC))
        for stmt in IDENTITY_TRIGGER_DDL_V3:
            conn.execute(stmt)
        if fail_at == "trigger":
            raise InjectedPhase7DMigrationFailure("trigger")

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
            raise InjectedPhase7DMigrationFailure("ledger_row")
    except Exception:
        conn.rollback()
        raise
    else:
        conn.commit()
    return "APPLIED"


# ---------------------------------------------------------------------------
# Phase 7D v4: further additive remediation, sequenced strictly after v3.
#
# `phase_7d_v3` is itself now a pushed, potentially-already-applied
# candidate (`0ddd469`) -- its own DDL/checksum/`MIGRATION_VERSION_V3` are
# left completely untouched here. v3's own identity-immutability trigger
# only ever inspected `control_epoch_id`/`control_type`/`activated_at`/
# `activated_by` -- it never constrained `deactivated_at` at all, so any
# `UPDATE` touching only `deactivated_at` (non-NULL -> NULL reactivation,
# or non-NULL -> a *different* non-NULL value, rewriting history) passed
# through completely unguarded. The one new schema object this remediation
# requires (a second, independent `control_epochs` UPDATE guard enforcing
# `deactivated_at` is a strictly one-way transition -- unset, or set once
# and thereafter immutable, no matter what value is attempted) is a
# fourth, independent, additive migration: its own checksum, its own
# schema_fingerprint, its own schema_migrations ledger row, gated on v3
# having already applied with an unchanged checksum *and* an unchanged
# live v3-owned schema fingerprint. No table rebuild is needed.
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V4 = "phase_7d_v4"

DEACTIVATION_TRIGGER_DDL_V4: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_control_epochs_deactivation_one_way
    BEFORE UPDATE ON control_epochs
    WHEN OLD.deactivated_at IS NOT NULL AND NEW.deactivated_at IS NOT OLD.deactivated_at
    BEGIN
        SELECT RAISE(ABORT, 'control_epochs: deactivated_at is immutable once set -- no reactivation, no rewriting history');
    END
    """,  # noqa: E501
]

MIGRATION_CHECKSUM_V4: str = hashlib.sha256(
    "\n".join(DEACTIVATION_TRIGGER_DDL_V4).encode("utf-8")
).hexdigest()

EXPECTED_ACTIVE_TRIGGERS_V4: set[str] = owned_trigger_names(DEACTIVATION_TRIGGER_DDL_V4)


def compute_owned_schema_fingerprint_v4(conn: sqlite3.Connection) -> str:
    """The v4 analog of `compute_owned_schema_fingerprint`/`_v2`/`_v3`,
    scoped only to v4-owned objects -- kept entirely separate so v1/v2/v3's
    own already-recorded fingerprints are never perturbed by v4's
    introduction."""
    owned = sorted(EXPECTED_ACTIVE_TRIGGERS_V4)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def migrate_phase7d_schema_v4(
    conn: sqlite3.Connection,
    *,
    fail_at: str | None = None,
    now: datetime | None = None,
    mid_transaction_probe: Callable[[], None] | None = None,
) -> str:
    """Idempotent Phase 7D v4 migration entry point -- must run strictly
    after `migrate_phase7d_schema_v3` has already `"APPLIED"` on this
    connection with an unchanged `MIGRATION_CHECKSUM_V3` *and* an
    unchanged live v3-owned schema fingerprint (raises
    `Phase7DSchemaPrerequisiteError`/`Phase7DMigrationDriftError`/
    `Phase7DSchemaFingerprintDriftError` otherwise). Also raises
    `Phase7DSchemaV3EpochIntegrityError` fail-closed, before touching any
    schema, from the same `_scan_control_epochs_integrity` preflight v3
    uses -- between v3's own apply and v4's, `deactivated_at` could still
    have been reactivated or rewritten (only v4's own trigger prevents
    that going forward), so re-scanning here before installing it is
    required, not redundant. Returns `"APPLIED"` the first time it runs,
    `"NOOP"` on every subsequent call (recomputing and comparing the live
    v4-owned schema fingerprint every time, exactly like v1/v2/v3).

    Every prerequisite/checksum/fingerprint verification and the entire
    preflight scan now run *inside* one `BEGIN IMMEDIATE` write
    transaction, acquired before any of it -- see
    `migrate_phase7d_schema_v2`'s own docstring for the full TOCTOU
    rationale, identical here.

    `now` is an injectable clock seam (defaults to a real UTC wall-clock
    read only if omitted).

    `fail_at` is a test-only instrumentation seam (one of `"trigger"`,
    `"ledger_row"`) proving atomic rollback. `mid_transaction_probe` is a
    second test-only instrumentation seam, invoked once immediately after
    every check/scan completes but before any DDL, still fully inside the
    held write transaction. Neither is ever set by any production caller.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        if not _table_exists(conn, "schema_migrations"):
            raise Phase7DSchemaPrerequisiteError(
                "schema.init_schema(conn) must run before migrate_phase7d_schema_v4(conn) on "
                "this connection"
            )
        v3_row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (MIGRATION_VERSION_V3,),
        ).fetchone()
        if v3_row is None:
            raise Phase7DSchemaPrerequisiteError(
                f"migrate_phase7d_schema_v3(conn) ({MIGRATION_VERSION_V3!r}) must run before "
                "migrate_phase7d_schema_v4(conn) on this connection"
            )
        if v3_row["migration_checksum"] != MIGRATION_CHECKSUM_V3:
            raise Phase7DMigrationDriftError(
                f"schema_migrations row for {MIGRATION_VERSION_V3!r} has checksum "
                f"{v3_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V3!r}"
            )
        live_v3_fingerprint = compute_owned_schema_fingerprint_v3(conn)
        if live_v3_fingerprint != v3_row["schema_fingerprint"]:
            raise Phase7DSchemaFingerprintDriftError(
                f"live Phase-7D-v3-owned schema fingerprint {live_v3_fingerprint!r} disagrees "
                f"with the fingerprint {v3_row['schema_fingerprint']!r} recorded when "
                f"{MIGRATION_VERSION_V3!r} was applied -- a trigger v3 owns was dropped or "
                "altered outside this migration; refusing to apply v4 on top of it"
            )

        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (MIGRATION_VERSION_V4,),
        ).fetchone()
        if existing is not None:
            if existing["migration_checksum"] != MIGRATION_CHECKSUM_V4:
                raise Phase7DMigrationDriftError(
                    f"schema_migrations row for {MIGRATION_VERSION_V4!r} has checksum "
                    f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V4!r}"
                )
            live_fingerprint = compute_owned_schema_fingerprint_v4(conn)
            if live_fingerprint != existing["schema_fingerprint"]:
                raise Phase7DSchemaFingerprintDriftError(
                    f"live Phase-7D-v4-owned schema fingerprint {live_fingerprint!r} disagrees "
                    f"with the fingerprint {existing['schema_fingerprint']!r} recorded when "
                    f"{MIGRATION_VERSION_V4!r} was applied -- a trigger v4 owns was dropped or "
                    "altered outside this migration"
                )
            conn.commit()
            return "NOOP"

        # Preflight integrity scan -- see docstring.
        _scan_control_epochs_integrity(conn)

        if mid_transaction_probe is not None:
            mid_transaction_probe()

        now_us = _exact_epoch_microseconds(now if now is not None else datetime.now(UTC))
        for stmt in DEACTIVATION_TRIGGER_DDL_V4:
            conn.execute(stmt)
        if fail_at == "trigger":
            raise InjectedPhase7DMigrationFailure("trigger")

        conn.execute(
            "INSERT INTO schema_migrations "
            "(migration_version, migration_checksum, schema_fingerprint, applied_at, "
            "application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V4,
                MIGRATION_CHECKSUM_V4,
                compute_owned_schema_fingerprint_v4(conn),
                now_us,
                MIGRATION_VERSION_V4,
            ),
        )
        if fail_at == "ledger_row":
            raise InjectedPhase7DMigrationFailure("ledger_row")
    except Exception:
        conn.rollback()
        raise
    else:
        conn.commit()
    return "APPLIED"


# ---------------------------------------------------------------------------
# Phase 7D v5: further additive remediation, sequenced strictly after v4.
#
# `phase_7d_v4` is itself now a pushed, potentially-already-applied
# candidate (`d03dc8a`) -- its own DDL/checksum/`MIGRATION_VERSION_V4` are
# left completely untouched here. v4's own one-way trigger only ever
# fires `WHEN OLD.deactivated_at IS NOT NULL` -- the *first* transition
# (`NULL -> value`) was never constrained by it at all (nor by v3's
# identity trigger, which never inspects `deactivated_at`), so a raw
# `UPDATE control_epochs SET deactivated_at = <anything CHECK-compatible>`
# against a still-active epoch succeeded completely unaudited: any
# canonically-*or non-canonically*-spelled text satisfying v2's own
# `deactivated_at >= activated_at` CHECK, with zero `operator_actions`
# audit row, and the epoch simply vanished from every "active" read
# (`WHERE deactivated_at IS NULL`) as if a real, store-authorized
# deactivation had occurred. The one new schema object this remediation
# requires (a second, independent `control_epochs` UPDATE guard,
# complementary to v4's -- covering exactly the `WHEN OLD.deactivated_at
# IS NULL` half of the state space v4's own `WHEN` clause structurally
# excludes) is a fifth, independent, additive migration: its own
# checksum, its own schema_fingerprint, its own schema_migrations ledger
# row, gated on v4 having already applied with an unchanged checksum
# *and* an unchanged live v4-owned schema fingerprint.
#
# No circular-trigger impossibility: this trigger never inserts into
# `operator_actions` itself (which would recurse into whatever triggers
# that table owns, today none) -- it only *reads* it via a `NOT EXISTS`
# subquery inside its own `BEFORE UPDATE ON control_epochs` guard,
# requiring the audit row to already be present in the same transaction.
# `Phase7DCapitalControlStore._deactivate_epoch_row` was reordered
# (INSERT the `operator_actions` row, *then* UPDATE `control_epochs`) so
# a genuine, store-authorized first deactivation always satisfies this
# trigger; both statements remain inside the same
# `Phase7BUnitOfWork` transaction, so atomicity and rollback are
# unaffected -- either both land, or neither does, exactly like every
# other multi-statement write this store performs.
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V5 = "phase_7d_v5"

# Exact `datetime.isoformat()` shapes for a UTC-aware value -- with and
# without a fractional-seconds component (Python omits it entirely when
# microsecond == 0, otherwise renders exactly six digits). No other
# spelling (a `Z` suffix, a differently-punctuated offset, a truncated or
# padded fractional part) matches either GLOB pattern.
_CANONICAL_UTC_NO_FRACTION_GLOB = (
    "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]" "T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]" "+00:00"
)
_CANONICAL_UTC_WITH_FRACTION_GLOB = (
    "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]"
    "T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]"
    ".[0-9][0-9][0-9][0-9][0-9][0-9]"
    "+00:00"
)

AUTHORIZATION_TRIGGER_DDL_V5: list[str] = [
    f"""
    CREATE TRIGGER IF NOT EXISTS trg_control_epochs_deactivation_authorized
    BEFORE UPDATE ON control_epochs
    WHEN OLD.deactivated_at IS NULL AND NEW.deactivated_at IS NOT NULL
    BEGIN
        SELECT RAISE(ABORT,
            'control_epochs: first deactivation must be canonical UTC ISO-8601 (+00:00) spelling')
            WHERE NEW.deactivated_at NOT GLOB '{_CANONICAL_UTC_NO_FRACTION_GLOB}'
                AND NEW.deactivated_at NOT GLOB '{_CANONICAL_UTC_WITH_FRACTION_GLOB}';
        SELECT RAISE(ABORT,
            'control_epochs: first deactivation requires a matching, already-persisted operator_actions audit row')
            WHERE NOT EXISTS (
                SELECT 1 FROM operator_actions
                WHERE target_table = 'control_epochs'
                    AND target_id = NEW.control_epoch_id
                    AND performed_at = NEW.deactivated_at
                    AND action_type = (CASE NEW.control_type
                        WHEN 'kill_switch' THEN 'DEACTIVATE_KILL_SWITCH'
                        WHEN 'drawdown_breach' THEN 'ACKNOWLEDGE_DRAWDOWN_RESET'
                        WHEN 'daily_loss_breach' THEN 'ACKNOWLEDGE_DAILY_LOSS_RESET'
                        ELSE NULL END)
            );
    END
    """,  # noqa: E501
]

MIGRATION_CHECKSUM_V5: str = hashlib.sha256(
    "\n".join(AUTHORIZATION_TRIGGER_DDL_V5).encode("utf-8")
).hexdigest()

EXPECTED_ACTIVE_TRIGGERS_V5: set[str] = owned_trigger_names(AUTHORIZATION_TRIGGER_DDL_V5)


def compute_owned_schema_fingerprint_v5(conn: sqlite3.Connection) -> str:
    """The v5 analog of `compute_owned_schema_fingerprint`/`_v2`/`_v3`/
    `_v4`, scoped only to v5-owned objects -- kept entirely separate so
    v1/v2/v3/v4's own already-recorded fingerprints are never perturbed
    by v5's introduction."""
    owned = sorted(EXPECTED_ACTIVE_TRIGGERS_V5)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def migrate_phase7d_schema_v5(
    conn: sqlite3.Connection,
    *,
    fail_at: str | None = None,
    now: datetime | None = None,
    mid_transaction_probe: Callable[[], None] | None = None,
) -> str:
    """Idempotent Phase 7D v5 migration entry point -- must run strictly
    after `migrate_phase7d_schema_v4` has already `"APPLIED"` on this
    connection with an unchanged `MIGRATION_CHECKSUM_V4` *and* an
    unchanged live v4-owned schema fingerprint (raises
    `Phase7DSchemaPrerequisiteError`/`Phase7DMigrationDriftError`/
    `Phase7DSchemaFingerprintDriftError` otherwise). Also raises
    `Phase7DSchemaV3EpochIntegrityError` fail-closed, before touching any
    schema, from the same `_scan_control_epochs_integrity` preflight v3/v4
    use -- a first deactivation performed through the unguarded gap this
    migration closes (canonically spelled or not, audited or not) must be
    caught now, not silently grandfathered in as if it had always been
    legitimate. Returns `"APPLIED"` the first time it runs, `"NOOP"` on
    every subsequent call (recomputing and comparing the live v5-owned
    schema fingerprint every time, exactly like v1-v4).

    Every prerequisite/checksum/fingerprint verification and the entire
    preflight scan run *inside* one `BEGIN IMMEDIATE` write transaction,
    acquired before any of it -- see `migrate_phase7d_schema_v2`'s own
    docstring for the full TOCTOU rationale, identical here.

    `now` is an injectable clock seam (defaults to a real UTC wall-clock
    read only if omitted).

    `fail_at` is a test-only instrumentation seam (one of `"trigger"`,
    `"ledger_row"`) proving atomic rollback. `mid_transaction_probe` is a
    second test-only instrumentation seam, invoked once immediately after
    every check/scan completes but before any DDL, still fully inside the
    held write transaction. Neither is ever set by any production caller.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        if not _table_exists(conn, "schema_migrations"):
            raise Phase7DSchemaPrerequisiteError(
                "schema.init_schema(conn) must run before migrate_phase7d_schema_v5(conn) on "
                "this connection"
            )
        v4_row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (MIGRATION_VERSION_V4,),
        ).fetchone()
        if v4_row is None:
            raise Phase7DSchemaPrerequisiteError(
                f"migrate_phase7d_schema_v4(conn) ({MIGRATION_VERSION_V4!r}) must run before "
                "migrate_phase7d_schema_v5(conn) on this connection"
            )
        if v4_row["migration_checksum"] != MIGRATION_CHECKSUM_V4:
            raise Phase7DMigrationDriftError(
                f"schema_migrations row for {MIGRATION_VERSION_V4!r} has checksum "
                f"{v4_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V4!r}"
            )
        live_v4_fingerprint = compute_owned_schema_fingerprint_v4(conn)
        if live_v4_fingerprint != v4_row["schema_fingerprint"]:
            raise Phase7DSchemaFingerprintDriftError(
                f"live Phase-7D-v4-owned schema fingerprint {live_v4_fingerprint!r} disagrees "
                f"with the fingerprint {v4_row['schema_fingerprint']!r} recorded when "
                f"{MIGRATION_VERSION_V4!r} was applied -- a trigger v4 owns was dropped or "
                "altered outside this migration; refusing to apply v5 on top of it"
            )

        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (MIGRATION_VERSION_V5,),
        ).fetchone()
        if existing is not None:
            if existing["migration_checksum"] != MIGRATION_CHECKSUM_V5:
                raise Phase7DMigrationDriftError(
                    f"schema_migrations row for {MIGRATION_VERSION_V5!r} has checksum "
                    f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V5!r}"
                )
            live_fingerprint = compute_owned_schema_fingerprint_v5(conn)
            if live_fingerprint != existing["schema_fingerprint"]:
                raise Phase7DSchemaFingerprintDriftError(
                    f"live Phase-7D-v5-owned schema fingerprint {live_fingerprint!r} disagrees "
                    f"with the fingerprint {existing['schema_fingerprint']!r} recorded when "
                    f"{MIGRATION_VERSION_V5!r} was applied -- a trigger v5 owns was dropped or "
                    "altered outside this migration"
                )
            conn.commit()
            return "NOOP"

        # Preflight integrity scan -- see docstring. Reuses the identical
        # control_epochs scan v3/v4 already use: a deactivated row with a
        # missing/mismatched audit row, or a non-canonically-spelled
        # deactivated_at, is exactly what this migration's own new
        # trigger would have prevented had it existed already.
        _scan_control_epochs_integrity(conn)

        if mid_transaction_probe is not None:
            mid_transaction_probe()

        now_us = _exact_epoch_microseconds(now if now is not None else datetime.now(UTC))
        for stmt in AUTHORIZATION_TRIGGER_DDL_V5:
            conn.execute(stmt)
        if fail_at == "trigger":
            raise InjectedPhase7DMigrationFailure("trigger")

        conn.execute(
            "INSERT INTO schema_migrations "
            "(migration_version, migration_checksum, schema_fingerprint, applied_at, "
            "application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V5,
                MIGRATION_CHECKSUM_V5,
                compute_owned_schema_fingerprint_v5(conn),
                now_us,
                MIGRATION_VERSION_V5,
            ),
        )
        if fail_at == "ledger_row":
            raise InjectedPhase7DMigrationFailure("ledger_row")
    except Exception:
        conn.rollback()
        raise
    else:
        conn.commit()
    return "APPLIED"


# ---------------------------------------------------------------------------
# Phase 7D v6: additive calendar-validity guard, sequenced after v5.
#
# V5 intentionally remains byte-for-byte frozen after its pushed checkpoint.
# Its exact-shape GLOB rejects alternate spellings but cannot prove that the
# digit-shaped year/month/day/time components form a real Python datetime.
# V6 adds a second independent BEFORE UPDATE trigger for that missing semantic
# check. It uses integer component bounds and an explicit Gregorian month-day
# calculation, avoiding SQLite date normalization (which accepts values such
# as February 30 by rolling them into March).
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V6 = "phase_7d_v6"

CALENDAR_VALIDITY_TRIGGER_DDL_V6: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_control_epochs_deactivation_calendar_valid
    BEFORE UPDATE ON control_epochs
    WHEN OLD.deactivated_at IS NULL AND NEW.deactivated_at IS NOT NULL
    BEGIN
        SELECT RAISE(ABORT,
            'control_epochs: first deactivation must be a real Gregorian UTC datetime')
        WHERE CAST(substr(NEW.deactivated_at, 1, 4) AS INTEGER) NOT BETWEEN 1 AND 9999
           OR CAST(substr(NEW.deactivated_at, 6, 2) AS INTEGER) NOT BETWEEN 1 AND 12
           OR CAST(substr(NEW.deactivated_at, 9, 2) AS INTEGER) < 1
           OR CAST(substr(NEW.deactivated_at, 9, 2) AS INTEGER) >
                CASE CAST(substr(NEW.deactivated_at, 6, 2) AS INTEGER)
                    WHEN 1 THEN 31 WHEN 3 THEN 31 WHEN 5 THEN 31 WHEN 7 THEN 31
                    WHEN 8 THEN 31 WHEN 10 THEN 31 WHEN 12 THEN 31
                    WHEN 4 THEN 30 WHEN 6 THEN 30 WHEN 9 THEN 30 WHEN 11 THEN 30
                    WHEN 2 THEN CASE
                        WHEN CAST(substr(NEW.deactivated_at, 1, 4) AS INTEGER) % 4 = 0
                         AND (CAST(substr(NEW.deactivated_at, 1, 4) AS INTEGER) % 100 != 0
                           OR CAST(substr(NEW.deactivated_at, 1, 4) AS INTEGER) % 400 = 0)
                        THEN 29 ELSE 28 END
                    ELSE 0
                END
           OR CAST(substr(NEW.deactivated_at, 12, 2) AS INTEGER) NOT BETWEEN 0 AND 23
           OR CAST(substr(NEW.deactivated_at, 15, 2) AS INTEGER) NOT BETWEEN 0 AND 59
           OR CAST(substr(NEW.deactivated_at, 18, 2) AS INTEGER) NOT BETWEEN 0 AND 59;
    END
    """,  # noqa: E501
]

MIGRATION_CHECKSUM_V6: str = hashlib.sha256(
    "\n".join(CALENDAR_VALIDITY_TRIGGER_DDL_V6).encode("utf-8")
).hexdigest()

EXPECTED_ACTIVE_TRIGGERS_V6: set[str] = owned_trigger_names(CALENDAR_VALIDITY_TRIGGER_DDL_V6)


def compute_owned_schema_fingerprint_v6(conn: sqlite3.Connection) -> str:
    """Returns the fingerprint of only the additive v6-owned trigger."""
    owned = sorted(EXPECTED_ACTIVE_TRIGGERS_V6)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def migrate_phase7d_schema_v6(
    conn: sqlite3.Connection,
    *,
    fail_at: str | None = None,
    now: datetime | None = None,
    mid_transaction_probe: Callable[[], None] | None = None,
) -> str:
    """Installs the additive calendar-validity trigger after an intact v5.

    The prerequisite ledger/fingerprint checks, existing-row integrity scan,
    DDL, and ledger write all remain under one retained `BEGIN IMMEDIATE`.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        if not _table_exists(conn, "schema_migrations"):
            raise Phase7DSchemaPrerequisiteError(
                "schema.init_schema(conn) must run before migrate_phase7d_schema_v6(conn) on "
                "this connection"
            )
        v5_row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (MIGRATION_VERSION_V5,),
        ).fetchone()
        if v5_row is None:
            raise Phase7DSchemaPrerequisiteError(
                f"migrate_phase7d_schema_v5(conn) ({MIGRATION_VERSION_V5!r}) must run before "
                "migrate_phase7d_schema_v6(conn) on this connection"
            )
        if v5_row["migration_checksum"] != MIGRATION_CHECKSUM_V5:
            raise Phase7DMigrationDriftError(
                f"schema_migrations row for {MIGRATION_VERSION_V5!r} has checksum "
                f"{v5_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V5!r}"
            )
        live_v5_fingerprint = compute_owned_schema_fingerprint_v5(conn)
        if live_v5_fingerprint != v5_row["schema_fingerprint"]:
            raise Phase7DSchemaFingerprintDriftError(
                f"live Phase-7D-v5-owned schema fingerprint {live_v5_fingerprint!r} "
                f"disagrees with the fingerprint {v5_row['schema_fingerprint']!r} recorded "
                f"when {MIGRATION_VERSION_V5!r} was applied; refusing to apply v6"
            )

        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version = ?",
            (MIGRATION_VERSION_V6,),
        ).fetchone()
        if existing is not None:
            if existing["migration_checksum"] != MIGRATION_CHECKSUM_V6:
                raise Phase7DMigrationDriftError(
                    f"schema_migrations row for {MIGRATION_VERSION_V6!r} has checksum "
                    f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V6!r}"
                )
            live_fingerprint = compute_owned_schema_fingerprint_v6(conn)
            if live_fingerprint != existing["schema_fingerprint"]:
                raise Phase7DSchemaFingerprintDriftError(
                    f"live Phase-7D-v6-owned schema fingerprint {live_fingerprint!r} "
                    f"disagrees with the fingerprint {existing['schema_fingerprint']!r} "
                    f"recorded when {MIGRATION_VERSION_V6!r} was applied"
                )
            conn.commit()
            return "NOOP"

        _scan_control_epochs_integrity(conn)
        if mid_transaction_probe is not None:
            mid_transaction_probe()

        now_us = _exact_epoch_microseconds(now if now is not None else datetime.now(UTC))
        for stmt in CALENDAR_VALIDITY_TRIGGER_DDL_V6:
            conn.execute(stmt)
        if fail_at == "trigger":
            raise InjectedPhase7DMigrationFailure("trigger")

        conn.execute(
            "INSERT INTO schema_migrations "
            "(migration_version, migration_checksum, schema_fingerprint, applied_at, "
            "application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V6,
                MIGRATION_CHECKSUM_V6,
                compute_owned_schema_fingerprint_v6(conn),
                now_us,
                MIGRATION_VERSION_V6,
            ),
        )
        if fail_at == "ledger_row":
            raise InjectedPhase7DMigrationFailure("ledger_row")
    except Exception:
        conn.rollback()
        raise
    else:
        conn.commit()
    return "APPLIED"


# ---------------------------------------------------------------------------
# Phase 7D v7: restore the six Phase 7B hold invariants lost when v1 rebuilt
# trigger_integrity_holds.  V1-v6 remain byte-for-byte frozen; this repair is
# a separate migration, ledger row, checksum, and live fingerprint.
# ---------------------------------------------------------------------------

MIGRATION_VERSION_V7 = "phase_7d_v7"

HOLD_INVARIANT_TRIGGER_DDL_V7: list[str] = [
    """
    CREATE TRIGGER trg_hold_insert_shape
    BEFORE INSERT ON trigger_integrity_holds
    WHEN NOT (NEW.state = 'ACTIVE' AND NEW.resolved_at IS NULL AND NEW.resolved_by IS NULL AND NEW.resolution_detail_json IS NULL)
    BEGIN SELECT RAISE(ABORT, 'holds must be inserted as ACTIVE with no resolution metadata'); END
    """,  # noqa: E501
    """
    CREATE TRIGGER trg_hold_core_fields_immutable
    BEFORE UPDATE ON trigger_integrity_holds
    WHEN NEW.hold_id IS NOT OLD.hold_id OR NEW.hold_type IS NOT OLD.hold_type OR NEW.trigger_key IS NOT OLD.trigger_key
      OR NEW.observing_attempt_id IS NOT OLD.observing_attempt_id OR NEW.observed_terminal_evaluation_id IS NOT OLD.observed_terminal_evaluation_id
      OR NEW.reason IS NOT OLD.reason OR NEW.detail_json IS NOT OLD.detail_json OR NEW.created_at IS NOT OLD.created_at
    BEGIN SELECT RAISE(ABORT, 'hold identity and creation fields are immutable'); END
    """,  # noqa: E501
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
    """,  # noqa: E501
    """
    CREATE TRIGGER trg_hold_cannot_resolve_with_active_targets
    BEFORE UPDATE OF state ON trigger_integrity_holds
    WHEN NEW.state = 'RESOLVED' AND OLD.state = 'ACTIVE'
      AND EXISTS (SELECT 1 FROM integrity_hold_targets WHERE hold_id = NEW.hold_id AND state = 'ACTIVE')
    BEGIN SELECT RAISE(ABORT, 'cannot resolve hold while unresolved targets remain'); END
    """,  # noqa: E501
    """
    CREATE TRIGGER trg_hold_resolution_expires_orphaned_safety_authorizations
    AFTER UPDATE OF state ON trigger_integrity_holds
    WHEN NEW.state = 'RESOLVED' AND OLD.state = 'ACTIVE'
    BEGIN
        UPDATE hold_safety_authorizations SET state = 'EXPIRED', expired_at = NEW.resolved_at, expiration_reason = 'parent_hold_resolved'
        WHERE hold_id = NEW.hold_id AND state = 'AUTHORIZED';
    END
    """,  # noqa: E501
]

MIGRATION_CHECKSUM_V7: str = hashlib.sha256(
    "\n".join(HOLD_INVARIANT_TRIGGER_DDL_V7).encode("utf-8")
).hexdigest()

EXPECTED_ACTIVE_TRIGGERS_V7: set[str] = owned_trigger_names(HOLD_INVARIANT_TRIGGER_DDL_V7)


def compute_owned_schema_fingerprint_v7(conn: sqlite3.Connection) -> str:
    """Return the fingerprint of the six additive v7 hold triggers."""
    owned = sorted(EXPECTED_ACTIVE_TRIGGERS_V7)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def migrate_phase7d_schema_v7(
    conn: sqlite3.Connection,
    *,
    fail_at: str | None = None,
    now: datetime | None = None,
) -> str:
    """Restore all six hold invariants after an intact Phase 7D v6.

    The exact v6 prerequisite, all trigger DDL, and the v7 ledger write are
    verified or applied under one retained `BEGIN IMMEDIATE`.  Unexpected
    pre-existing trigger names fail closed instead of being normalized.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        if not _table_exists(conn, "schema_migrations"):
            raise Phase7DSchemaPrerequisiteError(
                "schema.init_schema(conn) must run before migrate_phase7d_schema_v7(conn) "
                "on this connection"
            )
        v6_row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V6,),
        ).fetchone()
        if v6_row is None:
            raise Phase7DSchemaPrerequisiteError(
                f"migrate_phase7d_schema_v6(conn) ({MIGRATION_VERSION_V6!r}) must run before "
                "migrate_phase7d_schema_v7(conn) on this connection"
            )
        if v6_row["migration_checksum"] != MIGRATION_CHECKSUM_V6:
            raise Phase7DMigrationDriftError(
                f"schema_migrations row for {MIGRATION_VERSION_V6!r} has checksum "
                f"{v6_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V6!r}"
            )
        live_v6_fingerprint = compute_owned_schema_fingerprint_v6(conn)
        if live_v6_fingerprint != v6_row["schema_fingerprint"]:
            raise Phase7DSchemaFingerprintDriftError(
                f"live Phase-7D-v6-owned schema fingerprint {live_v6_fingerprint!r} "
                f"disagrees with the fingerprint {v6_row['schema_fingerprint']!r} recorded "
                f"when {MIGRATION_VERSION_V6!r} was applied; refusing to apply v7"
            )

        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V7,),
        ).fetchone()
        if existing is not None:
            if existing["migration_checksum"] != MIGRATION_CHECKSUM_V7:
                raise Phase7DMigrationDriftError(
                    f"schema_migrations row for {MIGRATION_VERSION_V7!r} has checksum "
                    f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V7!r}"
                )
            live_fingerprint = compute_owned_schema_fingerprint_v7(conn)
            if live_fingerprint != existing["schema_fingerprint"]:
                raise Phase7DSchemaFingerprintDriftError(
                    f"live Phase-7D-v7-owned schema fingerprint {live_fingerprint!r} "
                    f"disagrees with the fingerprint {existing['schema_fingerprint']!r} "
                    f"recorded when {MIGRATION_VERSION_V7!r} was applied"
                )
            conn.commit()
            return "NOOP"

        for stmt in HOLD_INVARIANT_TRIGGER_DDL_V7:
            conn.execute(stmt)
        if fail_at == "triggers":
            raise InjectedPhase7DMigrationFailure("triggers")

        now_us = _exact_epoch_microseconds(now if now is not None else datetime.now(UTC))
        conn.execute(
            "INSERT INTO schema_migrations "
            "(migration_version, migration_checksum, schema_fingerprint, applied_at, "
            "application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V7,
                MIGRATION_CHECKSUM_V7,
                compute_owned_schema_fingerprint_v7(conn),
                now_us,
                MIGRATION_VERSION_V7,
            ),
        )
        if fail_at == "ledger_row":
            raise InjectedPhase7DMigrationFailure("ledger_row")
    except Exception:
        conn.rollback()
        raise
    else:
        conn.commit()
    return "APPLIED"
