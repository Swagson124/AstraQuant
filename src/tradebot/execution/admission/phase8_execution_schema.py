"""Phase 8 execution schema successor for deterministic event-time claims.

The migration replaces one Phase 7B trigger whose wall-clock comparison is
incompatible with historical replay.  The successor instead binds the claim
timestamp to the reservation's immutable created/expiry interval.  No sealed
Phase 7 migration DDL or checksum is changed.
"""

from __future__ import annotations

import hashlib
import sqlite3
from datetime import UTC, datetime, timedelta

from tradebot.execution.admission import phase7b_schema

MIGRATION_VERSION = "phase_8_execution_v1"
_TRIGGER_NAME = "trg_close_reservation_claimed_at_not_materially_skewed"


class Phase8ExecutionSchemaError(RuntimeError):
    """Base class for Phase 8 execution-schema failures."""


class Phase8ExecutionSchemaPrerequisiteError(Phase8ExecutionSchemaError):
    """Raised when the exact Phase 7 predecessor is not installed."""


class Phase8ExecutionSchemaDriftError(Phase8ExecutionSchemaError):
    """Raised when migration ledger or live owned schema has drifted."""


class InjectedPhase8ExecutionMigrationFailure(Phase8ExecutionSchemaError):
    """Test-only atomic rollback seam."""


DROP_PREDECESSOR_TRIGGER_DDL = f"DROP TRIGGER {_TRIGGER_NAME}"
_CREATED_AT_EPOCH_US_SQL = """(
    (CAST(strftime('%s', NEW.created_at) AS INTEGER) * 1000000)
    + CASE WHEN instr(NEW.created_at, '.') = 0 THEN 0
           ELSE CAST(substr(NEW.created_at, instr(NEW.created_at, '.') + 1, 6) AS INTEGER)
      END
)"""
_EXPIRES_AT_EPOCH_US_SQL = """(
    (CAST(strftime('%s', NEW.expires_at) AS INTEGER) * 1000000)
    + CASE WHEN instr(NEW.expires_at, '.') = 0 THEN 0
           ELSE CAST(substr(NEW.expires_at, instr(NEW.expires_at, '.') + 1, 6) AS INTEGER)
      END
)"""
EVENT_TIME_CLAIM_TRIGGER_DDL = f"""
CREATE TRIGGER {_TRIGGER_NAME}
BEFORE UPDATE OF state ON close_reservations
WHEN NEW.state = 'CLAIMED' AND OLD.state = 'RESERVED'
  AND (
      strftime('%s', NEW.created_at) IS NULL
      OR strftime('%s', NEW.expires_at) IS NULL
      OR substr(NEW.created_at, -6) != '+00:00'
      OR substr(NEW.expires_at, -6) != '+00:00'
      OR (instr(NEW.created_at, '.') > 0
          AND instr(NEW.created_at, '+') - instr(NEW.created_at, '.') - 1 != 6)
      OR (instr(NEW.expires_at, '.') > 0
          AND instr(NEW.expires_at, '+') - instr(NEW.expires_at, '.') - 1 != 6)
      OR NEW.claimed_at < {_CREATED_AT_EPOCH_US_SQL}
      OR NEW.claimed_at >= {_EXPIRES_AT_EPOCH_US_SQL}
  )
BEGIN
    SELECT RAISE(ABORT, 'claimed_at must fall within the reservation event-time interval');
END
"""

MIGRATION_CHECKSUM = hashlib.sha256(
    (DROP_PREDECESSOR_TRIGGER_DDL + "\n" + EVENT_TIME_CLAIM_TRIGGER_DDL).encode("utf-8")
).hexdigest()

_PREDECESSOR_PHASE7B_FINGERPRINT = (
    "cf9cb310f7b90ee2213051e07abacfea9bea72253f7c8849e489e0c59c15ae0e"
)
_SUCCESSOR_TRIGGER_FINGERPRINT = "08f9e1e42774a4d96a4d671d22cbd187a82b23d354911a3a1bb5073f52a3381e"
_SUCCESSOR_PHASE7B_FINGERPRINT = "f6b57e59680cd9fcdd9b8967efec557d952d5aec587051cf992ec42cd8521d27"


def _exact_epoch_microseconds(value: datetime) -> int:
    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _require_utc(value: object) -> datetime:
    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"now must be an exact timezone-aware UTC datetime, got {value!r}")
    return value.astimezone(UTC)


def compute_owned_schema_fingerprint(conn: sqlite3.Connection) -> str:
    row = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
        (_TRIGGER_NAME,),
    ).fetchone()
    material = "" if row is None else f"{row['name']}:{row['sql']}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def verify_phase7b_successor(
    conn: sqlite3.Connection,
    current_phase7b_fingerprint: str,
    phase7b_v5_ledger_row: sqlite3.Row,
) -> None:
    """Verify the exact sanctioned replacement for Phase 7B replay."""

    row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION,),
    ).fetchone()
    live = compute_owned_schema_fingerprint(conn)
    if row is None or row["migration_checksum"] != MIGRATION_CHECKSUM:
        raise Phase8ExecutionSchemaDriftError("missing or invalid Phase 8 execution ledger")
    if not (
        row["schema_fingerprint"] == live == _SUCCESSOR_TRIGGER_FINGERPRINT
        and current_phase7b_fingerprint == _SUCCESSOR_PHASE7B_FINGERPRINT
    ):
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 execution trigger or Phase 7B aggregate fingerprint has drifted"
        )
    phase7b_schema._verify_phase7d_v7_ownership_transfer(
        conn,
        current_phase7b_fingerprint,
        expected_repaired_fingerprint=_SUCCESSOR_PHASE7B_FINGERPRINT,
    )
    phase7b_schema._verify_v5_ledger_fingerprint_is_sanctioned_pre_v6_predecessor(
        phase7b_v5_ledger_row
    )
    phase7b_schema._verify_v6_ledger_and_fingerprint(conn)


def migrate_phase8_execution_schema(
    conn: sqlite3.Connection,
    *,
    fail_at: str | None = None,
    now: datetime | None = None,
) -> str:
    """Install or verify the deterministic event-time claim successor."""

    applied_at = _require_utc(now if now is not None else datetime.now(UTC))
    conn.execute("BEGIN IMMEDIATE")
    try:
        v5_row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (phase7b_schema.MIGRATION_VERSION_V5,),
        ).fetchone()
        if v5_row is None:
            raise Phase8ExecutionSchemaPrerequisiteError(
                "Phase 8 execution schema requires the complete Phase 7B predecessor"
            )
        existing = conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
            (MIGRATION_VERSION,),
        ).fetchone()
        if existing is not None:
            verify_phase7b_successor(
                conn, phase7b_schema.compute_owned_schema_fingerprint(conn), v5_row
            )
            conn.execute("COMMIT")
            return "NOOP_ALREADY_APPLIED"

        phase7b_schema._verify_v5_noop(conn, v5_row)
        predecessor = phase7b_schema.compute_owned_schema_fingerprint(conn)
        if predecessor != _PREDECESSOR_PHASE7B_FINGERPRINT:
            raise Phase8ExecutionSchemaPrerequisiteError(
                f"unexpected Phase 7B predecessor fingerprint {predecessor!r}"
            )
        conn.execute(DROP_PREDECESSOR_TRIGGER_DDL)
        conn.execute(EVENT_TIME_CLAIM_TRIGGER_DDL)
        if fail_at == "after_trigger":
            raise InjectedPhase8ExecutionMigrationFailure("after_trigger")
        fingerprint = compute_owned_schema_fingerprint(conn)
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION,
                MIGRATION_CHECKSUM,
                fingerprint,
                _exact_epoch_microseconds(applied_at),
                "phase-8",
            ),
        )
        if fail_at == "after_ledger":
            raise InjectedPhase8ExecutionMigrationFailure("after_ledger")
        verify_phase7b_successor(
            conn, phase7b_schema.compute_owned_schema_fingerprint(conn), v5_row
        )
        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise
