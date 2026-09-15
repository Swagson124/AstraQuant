"""Phase 8 execution schema successor for deterministic event-time claims.

The migration replaces one Phase 7B trigger whose wall-clock comparison is
incompatible with historical replay.  The successor instead binds the claim
timestamp to the reservation's immutable created/expiry interval.  No sealed
Phase 7 migration DDL or checksum is changed.
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from tradebot.core.config import DEFAULT_CONFIG_DIR, load_settings
from tradebot.core.scaled_decimal import RoundingDirection, to_scaled_int
from tradebot.execution.admission import phase7b_schema, phase7d_schema
from tradebot.execution.admission import phase7e_admission_verdict_schema as phase7e_schema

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


class Phase8ExecutionSchemaTimeInForceAuthorityError(Phase8ExecutionSchemaError, ValueError):
    """Raised when the committed `config/settings.yaml` symbol -> market_type
    -> expected `target_time_in_force` authority (Task 5C1 v4 remediation:
    all-five-strategy time-in-force authority) cannot be resolved fail-
    closed for one symbol: a `config/settings.yaml` load failure, a
    duplicated symbol entry, a symbol with no entry at all, or a
    `market_type` outside the closed `{"equity", "crypto"}` vocabulary this
    mapping supports. Also a `ValueError` so existing `pytest.raises(
    ValueError)` callers of `build_protective_exit_handoff_canonical_content`
    keep working unchanged."""


class Phase8ExecutionSchemaOrderTypeAuthorityError(Phase8ExecutionSchemaError, ValueError):
    """Raised when a PREPARED `protective_exit_handoffs` row's own
    `target_order_type` disagrees with the committed `config/settings.yaml`
    symbol -> market_type -> expected protective `target_order_type`
    authority (equities: plain STOP; BTC/USD: STOP_LIMIT) -- independent-
    review remediation (Finding 1): the prior check only rejected one
    direction (a crypto 'gtc' target claiming plain 'stop'), silently
    accepting the opposite divergence (an equity 'day' target claiming
    'stop_limit'). Also a `ValueError` so existing `pytest.raises(
    ValueError)` callers of `build_protective_exit_handoff_canonical_content`
    keep working unchanged."""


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

# Source-pinned Phase 7E v1/v2/v3 owned schema fingerprints, approved by
# Task 5A2b review. `verify_v2_schema_authority` requires each predecessor's
# live fingerprint, its recorded `schema_migrations` ledger fingerprint, and
# this immutable constant to all three agree -- never merely live == ledger,
# since a coordinated schema+ledger tamper could otherwise forge both
# consistently. Sealed Phase 7E source/DDL/checksum/fingerprint bytes are
# untouched; these are read-only expectations owned by Phase 8.
_PHASE7E_V1_FINGERPRINT = "59598297b50a0bc8849f4f7c30ff175fe7de9d46c1c86573afc2cf6135695562"
_PHASE7E_V2_FINGERPRINT = "688125707d3f70ceac11bfaec9046fa181e9cbec0535d505a5e0a5f6feb6d7c7"
_PHASE7E_V3_FINGERPRINT = "11b37d09e9521c299324dfd9765d8535bae9decbba8356ebd36a9765d6d13c19"

_PHASE7D_SOURCE_FINGERPRINTS = (
    "a495ad0f39dfb354258dad81a19bae4738354034955bae174ad59d5fee4d7d65",
    "6f0d9ef76bc120db4cb12e8dd7ed352791351bf668971480debf53fe01114a6e",
    "de6843d819a2c8861325b892468983b245100b63129a36d19ae543a30b9597a3",
    "83fbf658d02e70eb05905aa45f54d2257605cd7796fb1f7a9caa23cb2852cf18",
    "a2a3f114d0faffcecd7eaa2e9e3422a7b803c24f579180a7a1672b97d1a327ce",
    "20e203b1df2eb023a49a156a5935389202e7a48ff0ab3789b5951d7982a4e0fe",
    "8f06f07bf52285a336bff699f516304392430ffc64ce7f2746e0eea702c39110",
)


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


# --- v2: additive `executable_entry_specs` table (Task 5A2a). Genuinely new,
# disjoint from every table/trigger/index `MIGRATION_VERSION`
# (phase_8_execution_v1, above) or any sealed Phase 7 migration owns or
# fingerprints -- v1's own DDL/checksum/`compute_owned_schema_fingerprint`
# and every sealed Phase 7 migration body/checksum are left completely
# untouched here, mirroring phase7e_admission_verdict_schema.py's own v2/v3
# additive-companion-table convention (own ledger row, own checksum, own
# fingerprint function hashing only this version's own owned objects).
#
# One immutable row per admitted ENTER_LONG trigger: the exact
# risk-approved scaled entry limit and protective-stop prices, bound under
# canonical JSON + SHA-256 alongside the identities that prove which
# admission decision produced them (trigger_key, verdict_id/verdict_hash,
# entry_reservation_id, contingent_authorization_id, parent_client_order_id,
# canonical_identity). This is the persisted executable evidence a later
# writer (Task 5A2b's `RiskContextService` extension, not implemented here)
# submits the entry/stop pair from -- never a value reconstructed later from
# a rounded risk total. This packet adds no such writer or resolver.

MIGRATION_VERSION_V2 = "phase_8_execution_v2"
_ENTRY_SPEC_TABLE = "executable_entry_specs"
_MAX_INJECTIVE_SCALED_REAL_INTEGER = 4_503_599_627_370_495

NEW_TABLE_DDL_V2: list[str] = [
    """
    CREATE TABLE IF NOT EXISTS executable_entry_specs (
        spec_id TEXT PRIMARY KEY,
        trigger_key TEXT NOT NULL UNIQUE REFERENCES triggers(trigger_key),
        verdict_id TEXT NOT NULL UNIQUE REFERENCES admission_verdicts(verdict_id),
        verdict_hash TEXT NOT NULL CHECK (length(verdict_hash) = 64),
        entry_reservation_id TEXT NOT NULL UNIQUE
            REFERENCES entry_reservations(entry_reservation_id),
        contingent_authorization_id TEXT NOT NULL UNIQUE
            REFERENCES contingent_protective_authorizations(contingent_authorization_id),
        parent_client_order_id TEXT NOT NULL UNIQUE REFERENCES orders(client_order_id),
        canonical_identity TEXT NOT NULL,
        strategy_id TEXT NOT NULL,
        symbol TEXT NOT NULL,
        quantity_scale INTEGER NOT NULL CHECK (typeof(quantity_scale) = 'integer' AND quantity_scale BETWEEN 0 AND 8),
        price_scale INTEGER NOT NULL CHECK (typeof(price_scale) = 'integer' AND price_scale BETWEEN 0 AND 8),
        entry_quantity_scaled INTEGER NOT NULL CHECK (typeof(entry_quantity_scaled) = 'integer' AND entry_quantity_scaled BETWEEN 1 AND 4503599627370495),
        entry_limit_price_scaled INTEGER NOT NULL CHECK (typeof(entry_limit_price_scaled) = 'integer' AND entry_limit_price_scaled BETWEEN 1 AND 4503599627370495),
        protective_stop_price_scaled INTEGER NOT NULL
            CHECK (typeof(protective_stop_price_scaled) = 'integer' AND protective_stop_price_scaled BETWEEN 1 AND 4503599627370495),
        time_in_force TEXT NOT NULL CHECK (time_in_force = 'DAY'),
        canonical_json TEXT NOT NULL CHECK (json_valid(canonical_json)),
        spec_hash TEXT NOT NULL CHECK (length(spec_hash) = 64 AND spec_hash NOT GLOB '*[^0-9a-f]*'),
        created_at TEXT NOT NULL CHECK (is_canonical_utc_iso(created_at) = 1),
        CHECK (protective_stop_price_scaled < entry_limit_price_scaled)
    )
    """,  # noqa: E501
]

TRIGGER_DDL_V2: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_executable_entry_specs_immutable_update
    BEFORE UPDATE ON executable_entry_specs
    BEGIN
        SELECT RAISE(ABORT, 'executable_entry_specs is append-only: UPDATE is never permitted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_executable_entry_specs_immutable_delete
    BEFORE DELETE ON executable_entry_specs
    BEGIN
        SELECT RAISE(ABORT, 'executable_entry_specs is append-only: DELETE is never permitted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_executable_entry_specs_relationship_shape
    BEFORE INSERT ON executable_entry_specs
    WHEN NEW.spec_id != ('xes-' || NEW.trigger_key)
    OR NEW.canonical_json IS NOT json_object(
        'canonical_identity', NEW.canonical_identity,
        'contingent_authorization_id', NEW.contingent_authorization_id,
        'created_at', NEW.created_at,
        'entry_limit_price_scaled', NEW.entry_limit_price_scaled,
        'entry_quantity_scaled', NEW.entry_quantity_scaled,
        'entry_reservation_id', NEW.entry_reservation_id,
        'parent_client_order_id', NEW.parent_client_order_id,
        'price_scale', NEW.price_scale,
        'protective_stop_price_scaled', NEW.protective_stop_price_scaled,
        'quantity_scale', NEW.quantity_scale,
        'spec_id', NEW.spec_id,
        'strategy_id', NEW.strategy_id,
        'symbol', NEW.symbol,
        'time_in_force', NEW.time_in_force,
        'trigger_key', NEW.trigger_key,
        'verdict_hash', NEW.verdict_hash,
        'verdict_id', NEW.verdict_id
    )
    OR NEW.spec_hash != sha256_hex(NEW.canonical_json)
    OR NOT EXISTS (
        SELECT 1 FROM entry_reservations
        WHERE entry_reservation_id = NEW.entry_reservation_id
          AND trigger_key = NEW.trigger_key
          AND strategy_id = NEW.strategy_id
          AND symbol = NEW.symbol
          AND quantity_scale = NEW.quantity_scale
          AND price_scale = NEW.price_scale
          AND original_quantity = NEW.entry_quantity_scaled
          AND max_limit_price = NEW.entry_limit_price_scaled
    ) OR NOT EXISTS (
        SELECT 1 FROM admission_verdicts
        WHERE verdict_id = NEW.verdict_id
          AND trigger_key = NEW.trigger_key
          AND verdict_hash = NEW.verdict_hash
          AND entry_reservation_id = NEW.entry_reservation_id
          AND contingent_authorization_id = NEW.contingent_authorization_id
          AND outcome = 'ADMITTED'
          AND candidate_symbol = NEW.symbol
          AND candidate_quantity_scaled = NEW.entry_quantity_scaled
          AND quantity_scale = NEW.quantity_scale
          AND price_scale = NEW.price_scale
    ) OR NOT EXISTS (
        SELECT 1 FROM contingent_protective_authorizations
        WHERE contingent_authorization_id = NEW.contingent_authorization_id
          AND entry_reservation_id = NEW.entry_reservation_id
          AND symbol = NEW.symbol
          AND strategy_id = NEW.strategy_id
          AND quantity_scale = NEW.quantity_scale
          AND authorized_quantity = NEW.entry_quantity_scaled
          AND parent_client_order_id = NEW.parent_client_order_id
          AND state = 'CLAIMED'
    ) OR NOT EXISTS (
        SELECT 1 FROM orders
        WHERE client_order_id = NEW.parent_client_order_id
          AND canonical_identity = NEW.canonical_identity
          AND strategy_id = NEW.strategy_id
          AND symbol = NEW.symbol
          AND side = 'buy'
          AND order_type = 'limit'
          AND time_in_force = 'day'
          AND status = 'pending_submit'
          AND quantity = CAST(NEW.entry_quantity_scaled AS REAL) / POW(10, NEW.quantity_scale)
          AND limit_price = CAST(NEW.entry_limit_price_scaled AS REAL) / POW(10, NEW.price_scale)
    )
    BEGIN
        SELECT RAISE(ABORT,
            'executable_entry_specs row does not match its referenced admission evidence');
    END
    """,
]

MIGRATION_CHECKSUM_V2: str = hashlib.sha256(
    "\n".join(NEW_TABLE_DDL_V2 + TRIGGER_DDL_V2).encode("utf-8")
).hexdigest()

EXPECTED_NEW_TABLES_V2: set[str] = {_ENTRY_SPEC_TABLE}
EXPECTED_ACTIVE_TRIGGERS_V2: set[str] = {
    "trg_executable_entry_specs_immutable_update",
    "trg_executable_entry_specs_immutable_delete",
    "trg_executable_entry_specs_relationship_shape",
}
OWNED_SCHEMA_FINGERPRINT_V2 = "05bf97334aa9b4281b8a25a6b48ac1782be5e05256ac1f89473d086fbb56200c"

_PREREQUISITE_TABLES_V2: tuple[str, ...] = (
    "triggers",
    "entry_reservations",
    "contingent_protective_authorizations",
    "orders",
    "admission_verdicts",
)


class Phase8ExecutionSchemaV2PrerequisiteError(Phase8ExecutionSchemaError):
    """Raised when `migrate_phase8_execution_schema_v2` is invoked before its
    required predecessor (`migrate_phase8_execution_schema`, v1) or any of
    the existing tables `executable_entry_specs` references by FOREIGN KEY
    (`triggers`, `entry_reservations`, `contingent_protective_authorizations`,
    `orders`, `admission_verdicts`) have been created on this connection."""


_ENTRY_SPEC_DELIMITER = "|"


def _require_no_delimiter(name: str, value: str) -> None:
    _require_text(name, value)
    if _ENTRY_SPEC_DELIMITER in value:
        raise ValueError(f"{name} must not contain {_ENTRY_SPEC_DELIMITER!r}, got {value!r}")


def _require_text(name: str, value: object) -> None:
    if type(value) is not str or not value or value.strip() != value:
        raise ValueError(f"{name} must be a non-empty canonical string, got {value!r}")


_MAX_CANONICAL_IDENTIFIER_LENGTH = 128


def _is_canonical_identifier_value(value: object) -> bool:
    """Mirrors `replacement_models._is_canonical_identifier` exactly: a
    non-empty string of at most 128 characters with no leading/trailing or
    internal whitespace and no control characters anywhere."""
    return (
        type(value) is str
        and bool(value)
        and len(value) <= _MAX_CANONICAL_IDENTIFIER_LENGTH
        and value == value.strip()
        and all(character.isprintable() and not character.isspace() for character in value)
    )


def _require_canonical_identifier(name: str, value: object) -> None:
    if not _is_canonical_identifier_value(value):
        raise ValueError(
            f"{name} must be a canonical identifier (non-empty, <=128 characters, no "
            f"whitespace/control characters), got {value!r}"
        )


def _require_positive_int(name: str, value: int) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(f"{name} must be a positive int, got {value!r}")


def _require_nonnegative_int(name: str, value: int) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"{name} must be a non-negative int, got {value!r}")


def _require_scale(name: str, value: int) -> None:
    _require_nonnegative_int(name, value)
    if value > 8:
        raise ValueError(f"{name} must be at most 8, got {value!r}")


def build_executable_entry_spec_id(trigger_key: str) -> str:
    """Deterministic identity for the one `executable_entry_specs` row an
    admitted trigger mints -- keyed by `trigger_key` alone, matching that
    column's own `UNIQUE(trigger_key)` constraint. A caller retrying the
    same trusted admission unit always derives the same spec id rather than
    a fresh random one."""
    _require_no_delimiter("trigger_key", trigger_key)
    return f"xes-{trigger_key}"


def build_executable_entry_spec_canonical_content(
    *,
    spec_id: str,
    trigger_key: str,
    verdict_id: str,
    verdict_hash: str,
    entry_reservation_id: str,
    contingent_authorization_id: str,
    parent_client_order_id: str,
    canonical_identity: str,
    strategy_id: str,
    symbol: str,
    quantity_scale: int,
    price_scale: int,
    entry_quantity_scaled: int,
    entry_limit_price_scaled: int,
    protective_stop_price_scaled: int,
    created_at: str,
    time_in_force: str = "DAY",
) -> tuple[str, str]:
    """Pure canonical-JSON + SHA-256 content binding for one executable
    entry-submission specification. Returns `(canonical_json, spec_hash)`.
    No I/O, no SQLite -- every value is exactly what the caller passes in,
    never reconstructed later from a rounded risk total. Every field is
    mandatory; `time_in_force` must be exactly `"DAY"`.
    """
    for name, value in (
        ("spec_id", spec_id),
        ("trigger_key", trigger_key),
        ("verdict_id", verdict_id),
        ("entry_reservation_id", entry_reservation_id),
        ("contingent_authorization_id", contingent_authorization_id),
        ("parent_client_order_id", parent_client_order_id),
        ("strategy_id", strategy_id),
        ("symbol", symbol),
    ):
        _require_no_delimiter(name, value)
    _require_text("canonical_identity", canonical_identity)
    _require_canonical_utc_iso("created_at", created_at)
    if spec_id != build_executable_entry_spec_id(trigger_key):
        raise ValueError("spec_id must match the deterministic trigger-derived identity")
    if (
        type(verdict_hash) is not str
        or len(verdict_hash) != 64
        or any(char not in "0123456789abcdef" for char in verdict_hash)
    ):
        raise ValueError(f"verdict_hash must be a 64-character hex digest, got {verdict_hash!r}")
    if time_in_force != "DAY":
        raise ValueError(f"time_in_force must be exactly 'DAY', got {time_in_force!r}")
    _require_scale("quantity_scale", quantity_scale)
    _require_scale("price_scale", price_scale)
    _require_positive_int("entry_quantity_scaled", entry_quantity_scaled)
    _require_positive_int("entry_limit_price_scaled", entry_limit_price_scaled)
    _require_positive_int("protective_stop_price_scaled", protective_stop_price_scaled)
    for name, value in (
        ("entry_quantity_scaled", entry_quantity_scaled),
        ("entry_limit_price_scaled", entry_limit_price_scaled),
        ("protective_stop_price_scaled", protective_stop_price_scaled),
    ):
        if value > _MAX_INJECTIVE_SCALED_REAL_INTEGER:
            raise ValueError(f"{name} exceeds injective SQLite REAL scaling limit")
    if protective_stop_price_scaled >= entry_limit_price_scaled:
        raise ValueError(
            "protective_stop_price_scaled must be strictly less than "
            f"entry_limit_price_scaled, got {protective_stop_price_scaled!r} >= "
            f"{entry_limit_price_scaled!r}"
        )

    payload = {
        "spec_id": spec_id,
        "trigger_key": trigger_key,
        "verdict_id": verdict_id,
        "verdict_hash": verdict_hash,
        "entry_reservation_id": entry_reservation_id,
        "contingent_authorization_id": contingent_authorization_id,
        "created_at": created_at,
        "parent_client_order_id": parent_client_order_id,
        "canonical_identity": canonical_identity,
        "strategy_id": strategy_id,
        "symbol": symbol,
        "quantity_scale": quantity_scale,
        "price_scale": price_scale,
        "entry_quantity_scaled": entry_quantity_scaled,
        "entry_limit_price_scaled": entry_limit_price_scaled,
        "protective_stop_price_scaled": protective_stop_price_scaled,
        "time_in_force": time_in_force,
    }
    canonical_json = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    spec_hash = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    return canonical_json, spec_hash


def _require_canonical_utc_iso(name: str, value: object) -> None:
    _require_text(name, value)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be canonical UTC ISO-8601") from exc
    if (
        parsed.tzinfo is None
        or parsed.utcoffset() != timedelta(0)
        or parsed.astimezone(UTC).isoformat() != value
    ):
        raise ValueError(f"{name} must be canonical UTC ISO-8601")


def _sqlite_sha256_hex(value: object) -> str:
    if type(value) is not str:
        raise ValueError("sha256_hex accepts only exact text")
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sqlite_is_canonical_utc_iso(value: object) -> int:
    try:
        _require_canonical_utc_iso("SQLite timestamp", value)
    except ValueError:
        return 0
    return 1


def _sqlite_is_canonical_identifier(value: object) -> int:
    return 1 if _is_canonical_identifier_value(value) else 0


_EXACT_FILL_AUTHORITY_FUNCTION = "phase8_exact_fill_authority"


def _scaled_from_finite_positive_float(value: object, scale: object) -> int:
    """Mirrors `ExecutionLifecycleStore._scaled` (positive=True) exactly:
    only an exact finite Python `float` is accepted -- never an int, str,
    bool, NaN, or infinity -- parsed via `Decimal(str(value))` (never a
    binary-float comparison), converted to a scaled integer without
    rounding, and rejected fail-closed (`ValueError`) unless that
    conversion is exact at `scale`, positive, and within the signed
    64-bit SQLite INTEGER range `to_scaled_int` itself enforces."""
    if type(scale) is not int:
        raise ValueError("scale must be an exact int")
    if type(value) is not float or not math.isfinite(value):
        raise ValueError("value must be an exact finite float")
    decimal = Decimal(str(value))
    if decimal <= 0:
        raise ValueError("value must be positive")
    scaled = to_scaled_int(decimal, scale, RoundingDirection.FLOOR)
    if Decimal(scaled).scaleb(-scale) != decimal:
        raise ValueError("value is not exact at scale")
    return scaled


class _ExactFillAuthorityAggregate:
    """SQLite aggregate binding terminal FILLED_INSTEAD to the same
    complete fill economics `ExecutionLifecycleStore` enforces, without
    changing that approved store: fed one row per durable `fills` record
    for one target client order, it fails closed (finalizes to `0`,
    never `1`) unless every fed row has the handoff's own symbol and the
    fixed `'sell'` side, every fill quantity/price is an exact finite
    positive float scaled without rounding at the handoff's own
    `quantity_scale`/`price_scale` (never SQLite binary-float equality,
    `SUM(quantity * price)` REAL promotion, or a fixed `2**53` shortcut),
    the Python-integer-accumulated aggregate scaled quantity equals both
    the immutable `replacement_quantity_scaled` and the target order's
    own exactly-scaled full `filled_quantity`, and the deterministic
    floor of the Python-integer weighted numerator divided by that
    aggregate quantity (`weighted // total_quantity` -- the weighted
    average need not divide exactly at price scale) equals the target
    order's own exactly-scaled positive `filled_avg_price`. At least one
    fill row is required; zero rows, one invalid/mismatched row hiding
    behind otherwise-valid rows, an aggregate underfill/overfill, or a
    floor average mismatched against the persisted order average all
    finalize to `0`."""

    def __init__(self) -> None:
        self._invalid = False
        self._rows = 0
        self._total_quantity = 0
        self._weighted = 0
        self._expected_total_quantity_scaled: object = None
        self._order_filled_quantity: object = None
        self._order_filled_avg_price: object = None
        self._quantity_scale: object = None
        self._price_scale: object = None

    def step(
        self,
        fill_symbol: object,
        fill_side: object,
        fill_quantity: object,
        fill_price: object,
        expected_symbol: object,
        expected_side: object,
        quantity_scale: object,
        price_scale: object,
        expected_total_quantity_scaled: object,
        order_filled_quantity: object,
        order_filled_avg_price: object,
    ) -> None:
        self._rows += 1
        self._expected_total_quantity_scaled = expected_total_quantity_scaled
        self._order_filled_quantity = order_filled_quantity
        self._order_filled_avg_price = order_filled_avg_price
        self._quantity_scale = quantity_scale
        self._price_scale = price_scale
        if self._invalid:
            return
        if fill_symbol != expected_symbol or fill_side != expected_side:
            self._invalid = True
            return
        try:
            quantity = _scaled_from_finite_positive_float(fill_quantity, quantity_scale)
            price = _scaled_from_finite_positive_float(fill_price, price_scale)
        except ValueError:
            self._invalid = True
            return
        self._total_quantity += quantity
        self._weighted += quantity * price

    def finalize(self) -> int:
        if self._invalid or self._rows == 0:
            return 0
        if (
            type(self._expected_total_quantity_scaled) is not int
            or self._expected_total_quantity_scaled <= 0
            or self._total_quantity != self._expected_total_quantity_scaled
        ):
            return 0
        try:
            order_quantity_scaled = _scaled_from_finite_positive_float(
                self._order_filled_quantity, self._quantity_scale
            )
            order_avg_price_scaled = _scaled_from_finite_positive_float(
                self._order_filled_avg_price, self._price_scale
            )
        except ValueError:
            return 0
        if order_quantity_scaled != self._total_quantity:
            return 0
        return 1 if self._weighted // self._total_quantity == order_avg_price_scaled else 0


# Task 5C1 v4 remediation (all-five-strategy time-in-force authority): the
# one closed, committed-`config/settings.yaml`-derived symbol -> market_type
# -> expected `protective_exit_handoffs.target_time_in_force` mapping --
# never an untrusted caller string alone. Mirrors Phase 7C's own
# `phase7b_close_reservation_store._MARKET_TYPE_TIME_IN_FORCE` exactly
# (equity -> "day", crypto -> "gtc"; Alpaca crypto rejects "day") without
# importing that module's private constant, so this v4-owned authority never
# silently drifts if a future Phase 7C edit ever changes its own mapping
# without a matching, independently-reviewed v4 change here.
_MARKET_TYPE_TO_TARGET_TIME_IN_FORCE: dict[str, str] = {
    "equity": "day",
    "crypto": "gtc",
}
_SUPPORTED_TARGET_TIME_IN_FORCE_VALUES: frozenset[str] = frozenset(
    _MARKET_TYPE_TO_TARGET_TIME_IN_FORCE.values()
)
_EXPECTED_TIME_IN_FORCE_FUNCTION = "phase8_expected_time_in_force_for_symbol"
_UNRESOLVED_TIME_IN_FORCE_SENTINEL = "__phase8_unresolved_time_in_force__"


def resolve_symbol_time_in_force_map(config_dir: Path = DEFAULT_CONFIG_DIR) -> dict[str, str]:
    """The one authoritative, fail-closed symbol -> expected `target_time_
    in_force` mapping, resolved once from the committed `config/settings.
    yaml` at `config_dir` via `_MARKET_TYPE_TO_TARGET_TIME_IN_FORCE`. Raises
    `Phase8ExecutionSchemaTimeInForceAuthorityError` fail-closed on a
    config-load failure, a duplicated symbol entry, or a symbol resolving to
    a `market_type` outside the closed equity/crypto vocabulary -- never
    silently drops or overwrites a conflicting entry."""
    try:
        settings = load_settings(config_dir)
    except Exception as exc:
        raise Phase8ExecutionSchemaTimeInForceAuthorityError(
            f"failed to load settings.yaml from {config_dir}: {exc}"
        ) from exc
    mapping: dict[str, str] = {}
    for entry in settings.symbols:
        if entry.symbol in mapping:
            raise Phase8ExecutionSchemaTimeInForceAuthorityError(
                f"config/settings.yaml symbol {entry.symbol!r} is duplicated"
            )
        time_in_force = _MARKET_TYPE_TO_TARGET_TIME_IN_FORCE.get(entry.market_type)
        if time_in_force is None:
            raise Phase8ExecutionSchemaTimeInForceAuthorityError(
                f"symbol {entry.symbol!r} resolves to unsupported market_type "
                f"{entry.market_type!r} in config/settings.yaml"
            )
        mapping[entry.symbol] = time_in_force
    return mapping


def resolve_expected_target_time_in_force(
    symbol: str, config_dir: Path = DEFAULT_CONFIG_DIR
) -> str:
    """Resolves the single authoritative expected `target_time_in_force` for
    `symbol` from `resolve_symbol_time_in_force_map`. Fails closed with
    `Phase8ExecutionSchemaTimeInForceAuthorityError` for a non-`str` symbol
    or a symbol absent from `config/settings.yaml`, exactly as `resolve_
    symbol_time_in_force_map` fails closed for every other configuration
    defect."""
    if type(symbol) is not str:
        raise Phase8ExecutionSchemaTimeInForceAuthorityError(
            f"symbol must be an exact str, got {symbol!r}"
        )
    mapping = resolve_symbol_time_in_force_map(config_dir)
    time_in_force = mapping.get(symbol)
    if time_in_force is None:
        raise Phase8ExecutionSchemaTimeInForceAuthorityError(
            f"symbol {symbol!r} has no config/settings.yaml market_type mapping"
        )
    return time_in_force


# Independent-review remediation (Finding 1): the same symbol -> market_type
# authority `_MARKET_TYPE_TO_TARGET_TIME_IN_FORCE` resolves also determines
# the one accepted protective `target_order_type` (equities: plain STOP;
# BTC/USD: STOP_LIMIT -- Alpaca crypto has no plain STOP). Deliberately
# duplicated here rather than imported, mirroring
# `_MARKET_TYPE_TO_TARGET_TIME_IN_FORCE`'s own existing precedent, so this
# v4-owned authority never silently drifts if a future edit to any other
# module's own mapping changes without a matching, independently-reviewed
# v4 change here.
_MARKET_TYPE_TO_TARGET_ORDER_TYPE: dict[str, str] = {
    "equity": "stop",
    "crypto": "stop_limit",
}


def resolve_symbol_target_order_type_map(config_dir: Path = DEFAULT_CONFIG_DIR) -> dict[str, str]:
    """The one authoritative, fail-closed symbol -> expected protective
    `target_order_type` mapping, resolved once from the committed `config/
    settings.yaml` at `config_dir` via `_MARKET_TYPE_TO_TARGET_ORDER_TYPE`.
    Raises `Phase8ExecutionSchemaOrderTypeAuthorityError` fail-closed on a
    config-load failure, a duplicated symbol entry, or a symbol resolving to
    a `market_type` outside the closed equity/crypto vocabulary -- never
    silently drops or overwrites a conflicting entry."""
    try:
        settings = load_settings(config_dir)
    except Exception as exc:
        raise Phase8ExecutionSchemaOrderTypeAuthorityError(
            f"failed to load settings.yaml from {config_dir}: {exc}"
        ) from exc
    mapping: dict[str, str] = {}
    for entry in settings.symbols:
        if entry.symbol in mapping:
            raise Phase8ExecutionSchemaOrderTypeAuthorityError(
                f"config/settings.yaml symbol {entry.symbol!r} is duplicated"
            )
        order_type = _MARKET_TYPE_TO_TARGET_ORDER_TYPE.get(entry.market_type)
        if order_type is None:
            raise Phase8ExecutionSchemaOrderTypeAuthorityError(
                f"symbol {entry.symbol!r} resolves to unsupported market_type "
                f"{entry.market_type!r} in config/settings.yaml"
            )
        mapping[entry.symbol] = order_type
    return mapping


def resolve_expected_target_order_type(symbol: str, config_dir: Path = DEFAULT_CONFIG_DIR) -> str:
    """Resolves the single authoritative expected protective
    `target_order_type` for `symbol` from `resolve_symbol_target_order_type_
    map`. Fails closed with `Phase8ExecutionSchemaOrderTypeAuthorityError`
    for a non-`str` symbol or a symbol absent from `config/settings.yaml`,
    exactly as `resolve_symbol_target_order_type_map` fails closed for every
    other configuration defect."""
    if type(symbol) is not str:
        raise Phase8ExecutionSchemaOrderTypeAuthorityError(
            f"symbol must be an exact str, got {symbol!r}"
        )
    mapping = resolve_symbol_target_order_type_map(config_dir)
    order_type = mapping.get(symbol)
    if order_type is None:
        raise Phase8ExecutionSchemaOrderTypeAuthorityError(
            f"symbol {symbol!r} has no config/settings.yaml market_type mapping"
        )
    return order_type


def _make_sqlite_expected_time_in_force_for_symbol(symbol_map: dict[str, str]):
    """Builds a connection-local, deterministic SQLite scalar function
    closed over `symbol_map` (captured once, at registration time, from the
    committed `config/settings.yaml`) -- raw SQL triggers therefore prove
    `symbol -> market_type -> expected target_time_in_force` against the
    exact same authority the Python builder uses, never a value a caller's
    raw SQL could itself invent. A non-`str` symbol (wrong runtime type) or
    a symbol absent from the captured mapping fails closed by returning
    `None`, which `NEW.target_time_in_force != COALESCE(..., '{sentinel}')`
    then always treats as a mismatch."""

    def _expected_time_in_force_for_symbol(symbol: object) -> str | None:
        if type(symbol) is not str:
            return None
        return symbol_map.get(symbol)

    return _expected_time_in_force_for_symbol


def register_phase8_execution_sql_functions(
    conn: sqlite3.Connection, *, config_dir: Path = DEFAULT_CONFIG_DIR
) -> None:
    """Register deterministic functions required by Phase 8 schema triggers.

    `config_dir` (defaults to the committed `config/settings.yaml`
    directory) is captured once here into `phase8_expected_time_in_force_
    for_symbol`'s closure -- a config-load failure, a duplicated symbol
    entry, or an unsupported `market_type` raises `Phase8ExecutionSchema
    TimeInForceAuthorityError` fail-closed before any DDL/DML this
    connection's caller might otherwise go on to execute.
    """

    conn.create_function("sha256_hex", 1, _sqlite_sha256_hex, deterministic=True)
    conn.create_function(
        "is_canonical_utc_iso", 1, _sqlite_is_canonical_utc_iso, deterministic=True
    )
    conn.create_function(
        "is_canonical_identifier", 1, _sqlite_is_canonical_identifier, deterministic=True
    )
    conn.create_aggregate(_EXACT_FILL_AUTHORITY_FUNCTION, 11, _ExactFillAuthorityAggregate)
    symbol_time_in_force_map = resolve_symbol_time_in_force_map(config_dir)
    conn.create_function(
        _EXPECTED_TIME_IN_FORCE_FUNCTION,
        1,
        _make_sqlite_expected_time_in_force_for_symbol(symbol_time_in_force_map),
        deterministic=True,
    )
    entry_time_in_force_map, protective_order_type_map = _resolve_entry_execution_terms_maps(
        config_dir
    )
    conn.create_function(
        _EXPECTED_ENTRY_TIME_IN_FORCE_FUNCTION,
        1,
        _make_sqlite_expected_entry_time_in_force_for_symbol(entry_time_in_force_map),
        deterministic=True,
    )
    conn.create_function(
        _EXPECTED_ENTRY_PROTECTIVE_ORDER_TYPE_FUNCTION,
        1,
        _make_sqlite_expected_entry_protective_order_type_for_symbol(protective_order_type_map),
        deterministic=True,
    )
    _, policy_buffer_bps, config_policy_hash = build_execution_policy_canonical_content(config_dir)
    conn.create_function(
        _EXPECTED_PROTECTIVE_LIMIT_BUFFER_BPS_FUNCTION,
        0,
        lambda buffer_bps=policy_buffer_bps: buffer_bps,
        deterministic=True,
    )
    conn.create_function(
        _EXPECTED_CONFIG_POLICY_HASH_FUNCTION,
        0,
        lambda config_hash=config_policy_hash: config_hash,
        deterministic=True,
    )
    conn.create_function(
        _EXPECTED_CONFIG_POLICY_SCHEMA_VERSION_FUNCTION,
        0,
        lambda: EXECUTION_POLICY_HASH_SCHEMA_VERSION,
        deterministic=True,
    )
    conn.create_function(
        _COMPUTE_PROTECTIVE_STOP_LIMIT_PRICE_SCALED_FUNCTION,
        2,
        compute_protective_stop_limit_price_scaled,
        deterministic=True,
    )


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)
    ).fetchone()
    return row is not None


def compute_owned_schema_fingerprint_v2(conn: sqlite3.Connection) -> str:
    """Hashes only v2's own owned table/triggers -- disjoint from every
    object v1's own `compute_owned_schema_fingerprint` hashes -- mirroring
    `phase7e_admission_verdict_schema.compute_owned_schema_fingerprint_v2`'s
    exact enumerated-object convention."""
    owned = sorted(EXPECTED_NEW_TABLES_V2 | EXPECTED_ACTIVE_TRIGGERS_V2)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def verify_v2_schema_authority(conn: sqlite3.Connection) -> None:
    """The one public, SELECT-only verification of Phase 8 execution v2's
    full schema-authority chain -- usable by a read-only caller (e.g. a
    resolver) that must never itself hold or recompute the source-pinned
    fingerprint constants. Verifies, in order: v1's own ledger checksum,
    the Phase 7B predecessor chain `verify_phase7b_successor` already
    enforces, each Phase 7E predecessor's own ledger checksum/live
    fingerprint, and v2's own ledger checksum plus a three-way comparison
    of its live fingerprint, its recorded ledger fingerprint, and the
    immutable source-pinned `OWNED_SCHEMA_FINGERPRINT_V2` -- never merely
    comparing live to ledger alone, since a coordinated schema+ledger
    tamper could otherwise forge both consistently. Raises a
    `Phase8ExecutionSchemaError` subclass fail-closed on any drift; never
    executes DDL/DML."""
    v1_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION,),
    ).fetchone()
    if v1_row is None or v1_row["migration_checksum"] != MIGRATION_CHECKSUM:
        raise Phase8ExecutionSchemaDriftError(
            f"missing or invalid {MIGRATION_VERSION!r} schema ledger evidence"
        )
    v5_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (phase7b_schema.MIGRATION_VERSION_V5,),
    ).fetchone()
    if v5_row is None:
        raise Phase8ExecutionSchemaV2PrerequisiteError("missing Phase 7B v5 ledger evidence")
    verify_phase7b_successor(conn, phase7b_schema.compute_owned_schema_fingerprint(conn), v5_row)
    for version, checksum, fingerprint_fn, source_pinned_fingerprint in (
        (
            phase7e_schema.MIGRATION_VERSION,
            phase7e_schema.MIGRATION_CHECKSUM,
            phase7e_schema.compute_owned_schema_fingerprint,
            _PHASE7E_V1_FINGERPRINT,
        ),
        (
            phase7e_schema.MIGRATION_VERSION_V2,
            phase7e_schema.MIGRATION_CHECKSUM_V2,
            phase7e_schema.compute_owned_schema_fingerprint_v2,
            _PHASE7E_V2_FINGERPRINT,
        ),
        (
            phase7e_schema.MIGRATION_VERSION_V3,
            phase7e_schema.MIGRATION_CHECKSUM_V3,
            phase7e_schema.compute_owned_schema_fingerprint_v3,
            _PHASE7E_V3_FINGERPRINT,
        ),
    ):
        predecessor = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (version,),
        ).fetchone()
        if (
            predecessor is None
            or predecessor["migration_checksum"] != checksum
            or not (
                predecessor["schema_fingerprint"]
                == fingerprint_fn(conn)
                == source_pinned_fingerprint
            )
        ):
            raise Phase8ExecutionSchemaDriftError(
                f"Phase 7E predecessor {version!r} ledger/live/source-pinned authority has drifted"
            )
    v2_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V2,),
    ).fetchone()
    if v2_row is None:
        raise Phase8ExecutionSchemaV2PrerequisiteError(
            f"missing {MIGRATION_VERSION_V2!r} ledger evidence"
        )
    if v2_row["migration_checksum"] != MIGRATION_CHECKSUM_V2:
        raise Phase8ExecutionSchemaDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V2!r} has checksum "
            f"{v2_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V2!r}"
        )
    live_fingerprint = compute_owned_schema_fingerprint_v2(conn)
    if not (live_fingerprint == v2_row["schema_fingerprint"] == OWNED_SCHEMA_FINGERPRINT_V2):
        raise Phase8ExecutionSchemaDriftError(
            f"live {MIGRATION_VERSION_V2!r} schema fingerprint {live_fingerprint!r}, ledger "
            f"fingerprint {v2_row['schema_fingerprint']!r}, and the immutable source-pinned "
            f"fingerprint {OWNED_SCHEMA_FINGERPRINT_V2!r} do not all three agree"
        )


def migrate_phase8_execution_schema_v2(
    conn: sqlite3.Connection, *, fail_at: str | None = None, now: datetime | None = None
) -> str:
    """Idempotent Phase 8 execution schema v2 migration entry point. Requires
    `migrate_phase8_execution_schema` (v1, `MIGRATION_VERSION`) to have
    already applied on this connection, and every table `executable_entry_
    specs` FOREIGN KEYs against (`triggers`, `entry_reservations`,
    `contingent_protective_authorizations`, `orders`, `admission_verdicts`)
    to already exist -- raises `Phase8ExecutionSchemaV2PrerequisiteError`
    fail-closed otherwise. Raises `Phase8ExecutionSchemaDriftError` if v1's
    own recorded checksum/live fingerprint disagrees with what v1 itself
    recorded at its own APPLY time (v1 must never be silently built on top
    of once drifted), or if a prior application of this v2 migration itself
    has drifted. Returns `"APPLIED"` the first time it runs, `"NOOP"` on
    every subsequent call.

    `now` is an injectable clock seam (defaults to a real UTC wall-clock
    read only if omitted). `fail_at` is a test-only instrumentation seam
    (one of `"after_table"`, `"after_triggers"`, `"after_ledger"`) proving
    atomic rollback at each migration phase; never set by any production
    caller.
    """
    applied_at = _require_utc(now if now is not None else datetime.now(UTC))
    register_phase8_execution_sql_functions(conn)

    missing = [t for t in _PREREQUISITE_TABLES_V2 if not _table_exists(conn, t)]
    if missing:
        raise Phase8ExecutionSchemaV2PrerequisiteError(
            f"missing prerequisite table(s) for {MIGRATION_VERSION_V2!r}: {missing!r}"
        )

    conn.execute("BEGIN IMMEDIATE")
    try:
        v1_row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION,),
        ).fetchone()
        if v1_row is None:
            raise Phase8ExecutionSchemaV2PrerequisiteError(
                f"migrate_phase8_execution_schema(conn) ({MIGRATION_VERSION!r}) must run before "
                f"migrate_phase8_execution_schema_v2(conn) on this connection"
            )
        if v1_row["migration_checksum"] != MIGRATION_CHECKSUM:
            raise Phase8ExecutionSchemaDriftError(
                f"schema_migrations row for {MIGRATION_VERSION!r} has checksum "
                f"{v1_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM!r}"
            )
        v5_row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (phase7b_schema.MIGRATION_VERSION_V5,),
        ).fetchone()
        if v5_row is None:
            raise Phase8ExecutionSchemaV2PrerequisiteError("missing Phase 7B v5 ledger evidence")
        verify_phase7b_successor(
            conn, phase7b_schema.compute_owned_schema_fingerprint(conn), v5_row
        )
        for version, checksum, fingerprint in (
            (
                phase7e_schema.MIGRATION_VERSION,
                phase7e_schema.MIGRATION_CHECKSUM,
                phase7e_schema.compute_owned_schema_fingerprint,
            ),
            (
                phase7e_schema.MIGRATION_VERSION_V2,
                phase7e_schema.MIGRATION_CHECKSUM_V2,
                phase7e_schema.compute_owned_schema_fingerprint_v2,
            ),
            (
                phase7e_schema.MIGRATION_VERSION_V3,
                phase7e_schema.MIGRATION_CHECKSUM_V3,
                phase7e_schema.compute_owned_schema_fingerprint_v3,
            ),
        ):
            predecessor = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (version,),
            ).fetchone()
            if (
                predecessor is None
                or predecessor["migration_checksum"] != checksum
                or predecessor["schema_fingerprint"] != fingerprint(conn)
            ):
                raise Phase8ExecutionSchemaDriftError(
                    f"Phase 7E predecessor {version!r} ledger/live authority has drifted"
                )

        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V2,),
        ).fetchone()
        if existing is not None:
            if existing["migration_checksum"] != MIGRATION_CHECKSUM_V2:
                raise Phase8ExecutionSchemaDriftError(
                    f"schema_migrations row for {MIGRATION_VERSION_V2!r} has checksum "
                    f"{existing['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V2!r}"
                )
            live_fingerprint = compute_owned_schema_fingerprint_v2(conn)
            if not (
                live_fingerprint == existing["schema_fingerprint"] == OWNED_SCHEMA_FINGERPRINT_V2
            ):
                raise Phase8ExecutionSchemaDriftError(
                    f"live {MIGRATION_VERSION_V2!r} schema fingerprint {live_fingerprint!r} "
                    f"disagrees with the fingerprint {existing['schema_fingerprint']!r} recorded "
                    f"when {MIGRATION_VERSION_V2!r} was applied -- a table/trigger this migration "
                    "owns was dropped or altered outside this migration"
                )
            conn.execute("COMMIT")
            return "NOOP_ALREADY_APPLIED"

        for stmt in NEW_TABLE_DDL_V2:
            conn.execute(stmt)
        if fail_at == "after_table":
            raise InjectedPhase8ExecutionMigrationFailure("after_table")

        for stmt in TRIGGER_DDL_V2:
            conn.execute(stmt)
        if fail_at == "after_triggers":
            raise InjectedPhase8ExecutionMigrationFailure("after_triggers")

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise RuntimeError(
                f"phase8 execution v2 migration produced FK violations: {violations}"
            )

        fingerprint = compute_owned_schema_fingerprint_v2(conn)
        if fingerprint != OWNED_SCHEMA_FINGERPRINT_V2:
            raise Phase8ExecutionSchemaDriftError(
                f"new {MIGRATION_VERSION_V2!r} fingerprint {fingerprint!r} does not match "
                "the source-pinned owned-schema fingerprint"
            )
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V2,
                MIGRATION_CHECKSUM_V2,
                fingerprint,
                _exact_epoch_microseconds(applied_at),
                "phase-8",
            ),
        )
        if fail_at == "after_ledger":
            raise InjectedPhase8ExecutionMigrationFailure("after_ledger")
        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise


# --- v3: close-reservation fill-progression trigger successor plus the
# append-only execution_batches replay ledger (Task 5B). Phase 7B's own
# `trg_close_reservation_state_transition` permits only RESERVED->CLAIMED
# and RESERVED->RELEASED -- no close reservation could ever progress
# through a broker fill. This is the one sanctioned successor: it drops and
# replaces exactly that trigger, adding CLAIMED->SUBMITTED,
# SUBMITTED->PARTIALLY_FILLED|FILLED, and PARTIALLY_FILLED->FILLED --
# mirroring entry_reservations' own `trg_entry_reservation_state_transition`
# -- and touches nothing else. `execution_batches` is a genuinely new,
# disjoint, append-only table storing `ExecutionLifecycleStore.
# ingest_execution_batch`'s own deterministic content-bound receipts for
# zero-DML exact replay, mirroring `executable_entry_specs`'s v2 append-only
# convention. Every sealed Phase 7 migration body/checksum and Phase 8
# v1/v2 DDL/checksum/fingerprint are left completely untouched.

MIGRATION_VERSION_V3 = "phase_8_execution_v3"
_CLOSE_STATE_TRIGGER_NAME = "trg_close_reservation_state_transition"
_EXECUTION_BATCHES_TABLE = "execution_batches"

DROP_CLOSE_STATE_TRANSITION_TRIGGER_DDL = f"DROP TRIGGER {_CLOSE_STATE_TRIGGER_NAME}"

CLOSE_STATE_TRANSITION_TRIGGER_DDL_V3 = f"""
CREATE TRIGGER {_CLOSE_STATE_TRIGGER_NAME}
    BEFORE UPDATE OF state ON close_reservations
    WHEN NOT (
        NEW.state = OLD.state
        OR (OLD.state = 'RESERVED' AND NEW.state = 'CLAIMED')
        OR (OLD.state = 'RESERVED' AND NEW.state = 'RELEASED'
            AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL
            AND NEW.release_reason IN ('parent_hold_resolved_authorization_expired','authorization_expired_before_dispatch','verified_safety_quantity_became_zero','operator_abandonment','migration_anomaly_quarantined'))
        OR (OLD.state = 'CLAIMED' AND NEW.state = 'SUBMITTED')
        OR (OLD.state = 'SUBMITTED' AND NEW.state IN ('PARTIALLY_FILLED','FILLED'))
        OR (OLD.state = 'PARTIALLY_FILLED' AND NEW.state = 'FILLED')
    )
    BEGIN SELECT RAISE(ABORT, 'illegal close reservation state transition'); END
"""  # noqa: E501

NEW_TABLE_DDL_V3: list[str] = [
    """
    CREATE TABLE IF NOT EXISTS execution_batches (
        batch_id TEXT PRIMARY KEY CHECK (length(batch_id) = 64 AND batch_id NOT GLOB '*[^0-9a-f]*'),
        input_fingerprint TEXT NOT NULL UNIQUE
            CHECK (length(input_fingerprint) = 64 AND input_fingerprint NOT GLOB '*[^0-9a-f]*'),
        canonical_json TEXT NOT NULL CHECK (json_valid(canonical_json)),
        event_at TEXT NOT NULL CHECK (is_canonical_utc_iso(event_at) = 1),
        protection_expires_at TEXT NOT NULL CHECK (is_canonical_utc_iso(protection_expires_at) = 1),
        accepted_order_ids_json TEXT NOT NULL CHECK (json_valid(accepted_order_ids_json)),
        accepted_fill_ids_json TEXT NOT NULL CHECK (json_valid(accepted_fill_ids_json)),
        newly_applied_fill_ids_json TEXT NOT NULL CHECK (json_valid(newly_applied_fill_ids_json)),
        materialized_episode_ids_json TEXT NOT NULL CHECK (json_valid(materialized_episode_ids_json)),
        materialized_protective_stop_ids_json TEXT NOT NULL
            CHECK (json_valid(materialized_protective_stop_ids_json)),
        closed_episode_ids_json TEXT NOT NULL CHECK (json_valid(closed_episode_ids_json)),
        created_at TEXT NOT NULL CHECK (is_canonical_utc_iso(created_at) = 1)
    )
    """,  # noqa: E501
]

TRIGGER_DDL_V3: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_execution_batches_immutable_update
    BEFORE UPDATE ON execution_batches
    BEGIN
        SELECT RAISE(ABORT, 'execution_batches is append-only: UPDATE is never permitted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_execution_batches_immutable_delete
    BEFORE DELETE ON execution_batches
    BEGIN
        SELECT RAISE(ABORT, 'execution_batches is append-only: DELETE is never permitted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_execution_batches_content_binding
    BEFORE INSERT ON execution_batches
    WHEN NEW.batch_id != sha256_hex(NEW.canonical_json)
    OR NEW.canonical_json IS NOT json_object(
        'accepted_fill_ids', json(NEW.accepted_fill_ids_json),
        'accepted_order_ids', json(NEW.accepted_order_ids_json),
        'closed_episode_ids', json(NEW.closed_episode_ids_json),
        'created_at', NEW.created_at,
        'event_at', NEW.event_at,
        'input_fingerprint', NEW.input_fingerprint,
        'materialized_episode_ids', json(NEW.materialized_episode_ids_json),
        'materialized_protective_stop_ids', json(NEW.materialized_protective_stop_ids_json),
        'newly_applied_fill_ids', json(NEW.newly_applied_fill_ids_json),
        'protection_expires_at', NEW.protection_expires_at
    )
    BEGIN
        SELECT RAISE(ABORT,
            'execution_batches row does not match its own independently-recomputed content hash');
    END
    """,  # noqa: E501
]

MIGRATION_CHECKSUM_V3: str = hashlib.sha256(
    "\n".join(
        [DROP_CLOSE_STATE_TRANSITION_TRIGGER_DDL, CLOSE_STATE_TRANSITION_TRIGGER_DDL_V3]
        + NEW_TABLE_DDL_V3
        + TRIGGER_DDL_V3
    ).encode("utf-8")
).hexdigest()

EXPECTED_NEW_TABLES_V3: set[str] = {_EXECUTION_BATCHES_TABLE}
EXPECTED_ACTIVE_TRIGGERS_V3: set[str] = {
    _CLOSE_STATE_TRIGGER_NAME,
    "trg_execution_batches_immutable_update",
    "trg_execution_batches_immutable_delete",
    "trg_execution_batches_content_binding",
}

# Source-pinned predecessor/successor fingerprints, computed once from the
# live schema and pinned here so a future drift (someone editing the DDL
# above, or the live database, without updating this constant) fails closed
# rather than silently re-pinning itself.
_PREDECESSOR_CLOSE_STATE_TRIGGER_FINGERPRINT = (
    "703acb218c499d80d54dcb86cd250fac006e25f5c838513ebb85bab820c11a93"
)
_SUCCESSOR_PHASE7B_FINGERPRINT_V3 = (
    "0e1a0397504a5d5d0550b368e39039b3f5547bfd3c46e4fa2719a9a0595acd96"
)
OWNED_SCHEMA_FINGERPRINT_V3 = "a9971b81c224651a39d9ad66422debe07b09e47664d77dc4b44955a65deafd86"


class Phase8ExecutionSchemaV3PrerequisiteError(Phase8ExecutionSchemaError):
    """Raised when `migrate_phase8_execution_schema_v3` runs before its
    required v1/v2 predecessors (or their full Phase 7B/7E authority chain)
    have already applied on this connection."""


def _verify_v2_authority_under_v3(conn: sqlite3.Connection) -> None:
    """Verify v2 and its immutable predecessors after v3's sanctioned
    replacement changed Phase 7B's aggregate fingerprint."""

    v1_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION,),
    ).fetchone()
    if (
        v1_row is None
        or v1_row["migration_checksum"] != MIGRATION_CHECKSUM
        or not (
            v1_row["schema_fingerprint"]
            == compute_owned_schema_fingerprint(conn)
            == _SUCCESSOR_TRIGGER_FINGERPRINT
        )
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v1 authority has drifted under v3")
    current_phase7b = phase7b_schema.compute_owned_schema_fingerprint(conn)
    if current_phase7b != _SUCCESSOR_PHASE7B_FINGERPRINT_V3:
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 v3 sanctioned Phase 7B aggregate fingerprint has drifted"
        )
    v5_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (phase7b_schema.MIGRATION_VERSION_V5,),
    ).fetchone()
    if v5_row is None:
        raise Phase8ExecutionSchemaV3PrerequisiteError("missing Phase 7B v5 ledger evidence")
    phase7b_schema._verify_v5_ledger_fingerprint_is_sanctioned_pre_v6_predecessor(v5_row)
    phase7b_schema._verify_v6_ledger_and_fingerprint(conn)
    for version, checksum, fingerprint_fn, source_fingerprint in zip(
        (
            phase7d_schema.MIGRATION_VERSION,
            phase7d_schema.MIGRATION_VERSION_V2,
            phase7d_schema.MIGRATION_VERSION_V3,
            phase7d_schema.MIGRATION_VERSION_V4,
            phase7d_schema.MIGRATION_VERSION_V5,
            phase7d_schema.MIGRATION_VERSION_V6,
            phase7d_schema.MIGRATION_VERSION_V7,
        ),
        (
            phase7d_schema.MIGRATION_CHECKSUM,
            phase7d_schema.MIGRATION_CHECKSUM_V2,
            phase7d_schema.MIGRATION_CHECKSUM_V3,
            phase7d_schema.MIGRATION_CHECKSUM_V4,
            phase7d_schema.MIGRATION_CHECKSUM_V5,
            phase7d_schema.MIGRATION_CHECKSUM_V6,
            phase7d_schema.MIGRATION_CHECKSUM_V7,
        ),
        (
            phase7d_schema.compute_owned_schema_fingerprint,
            phase7d_schema.compute_owned_schema_fingerprint_v2,
            phase7d_schema.compute_owned_schema_fingerprint_v3,
            phase7d_schema.compute_owned_schema_fingerprint_v4,
            phase7d_schema.compute_owned_schema_fingerprint_v5,
            phase7d_schema.compute_owned_schema_fingerprint_v6,
            phase7d_schema.compute_owned_schema_fingerprint_v7,
        ),
        _PHASE7D_SOURCE_FINGERPRINTS,
        strict=True,
    ):
        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (version,),
        ).fetchone()
        if (
            row is None
            or row["migration_checksum"] != checksum
            or not (row["schema_fingerprint"] == fingerprint_fn(conn) == source_fingerprint)
        ):
            raise Phase8ExecutionSchemaDriftError(
                f"Phase 7D predecessor {version!r} authority has drifted under v3"
            )
    for version, checksum, fingerprint_fn, source_pinned_fingerprint in (
        (
            phase7e_schema.MIGRATION_VERSION,
            phase7e_schema.MIGRATION_CHECKSUM,
            phase7e_schema.compute_owned_schema_fingerprint,
            _PHASE7E_V1_FINGERPRINT,
        ),
        (
            phase7e_schema.MIGRATION_VERSION_V2,
            phase7e_schema.MIGRATION_CHECKSUM_V2,
            phase7e_schema.compute_owned_schema_fingerprint_v2,
            _PHASE7E_V2_FINGERPRINT,
        ),
        (
            phase7e_schema.MIGRATION_VERSION_V3,
            phase7e_schema.MIGRATION_CHECKSUM_V3,
            phase7e_schema.compute_owned_schema_fingerprint_v3,
            _PHASE7E_V3_FINGERPRINT,
        ),
    ):
        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (version,),
        ).fetchone()
        if (
            row is None
            or row["migration_checksum"] != checksum
            or not (row["schema_fingerprint"] == fingerprint_fn(conn) == source_pinned_fingerprint)
        ):
            raise Phase8ExecutionSchemaDriftError(
                f"Phase 7E predecessor {version!r} authority has drifted under v3"
            )
    v2_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V2,),
    ).fetchone()
    live_v2 = compute_owned_schema_fingerprint_v2(conn)
    if (
        v2_row is None
        or v2_row["migration_checksum"] != MIGRATION_CHECKSUM_V2
        or not (v2_row["schema_fingerprint"] == live_v2 == OWNED_SCHEMA_FINGERPRINT_V2)
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v2 authority has drifted under v3")


def compute_owned_schema_fingerprint_v3(conn: sqlite3.Connection) -> str:
    """Hashes only v3's own owned trigger/table/triggers -- disjoint from
    every object v1/v2's own fingerprint functions hash."""
    owned = sorted(EXPECTED_NEW_TABLES_V3 | EXPECTED_ACTIVE_TRIGGERS_V3)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def verify_v3_schema_authority(conn: sqlite3.Connection) -> None:
    """The one public, SELECT-only verification of Phase 8 execution v3's
    full schema-authority chain, mirroring `verify_v2_schema_authority`."""
    _verify_v2_authority_under_v3(conn)
    v3_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V3,),
    ).fetchone()
    if v3_row is None or v3_row["migration_checksum"] != MIGRATION_CHECKSUM_V3:
        raise Phase8ExecutionSchemaDriftError(
            f"missing or invalid {MIGRATION_VERSION_V3!r} schema ledger evidence"
        )
    live_fingerprint = compute_owned_schema_fingerprint_v3(conn)
    if not (live_fingerprint == v3_row["schema_fingerprint"] == OWNED_SCHEMA_FINGERPRINT_V3):
        raise Phase8ExecutionSchemaDriftError(
            f"live {MIGRATION_VERSION_V3!r} schema fingerprint {live_fingerprint!r}, ledger "
            f"fingerprint {v3_row['schema_fingerprint']!r}, and the immutable source-pinned "
            f"fingerprint {OWNED_SCHEMA_FINGERPRINT_V3!r} do not all three agree"
        )


def migrate_phase8_execution_schema_v3(
    conn: sqlite3.Connection, *, fail_at: str | None = None, now: datetime | None = None
) -> str:
    """Idempotent Phase 8 execution schema v3 migration entry point.

    Requires `migrate_phase8_execution_schema_v2` (and its full v1/Phase 7B/
    Phase 7E authority chain) to have already applied on this connection --
    raises `Phase8ExecutionSchemaV3PrerequisiteError`/`Phase8ExecutionSchema
    DriftError` fail-closed otherwise. Returns `"APPLIED"` the first time it
    runs, `"NOOP_ALREADY_APPLIED"` on every subsequent call. `now`/`fail_at`
    mirror v1/v2's own injectable clock/failure seams.
    """
    applied_at = _require_utc(now if now is not None else datetime.now(UTC))
    register_phase8_execution_sql_functions(conn)
    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V3,),
        ).fetchone()
        if existing is not None:
            verify_v3_schema_authority(conn)
            conn.execute("COMMIT")
            return "NOOP_ALREADY_APPLIED"
        try:
            verify_v2_schema_authority(conn)
        except Phase8ExecutionSchemaError as exc:
            raise Phase8ExecutionSchemaV3PrerequisiteError(
                f"migrate_phase8_execution_schema_v3 requires v2's full authority chain: {exc}"
            ) from exc

        predecessor = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
            (_CLOSE_STATE_TRIGGER_NAME,),
        ).fetchone()
        predecessor_material = (
            "" if predecessor is None else f"{predecessor['name']}:{predecessor['sql']}"
        )
        predecessor_fingerprint = hashlib.sha256(predecessor_material.encode("utf-8")).hexdigest()
        if predecessor_fingerprint != _PREDECESSOR_CLOSE_STATE_TRIGGER_FINGERPRINT:
            raise Phase8ExecutionSchemaPrerequisiteError(
                f"unexpected close-reservation state-transition predecessor trigger fingerprint "
                f"{predecessor_fingerprint!r}"
            )

        conn.execute(DROP_CLOSE_STATE_TRANSITION_TRIGGER_DDL)
        conn.execute(CLOSE_STATE_TRANSITION_TRIGGER_DDL_V3)
        if fail_at == "after_trigger":
            raise InjectedPhase8ExecutionMigrationFailure("after_trigger")

        for stmt in NEW_TABLE_DDL_V3:
            conn.execute(stmt)
        if fail_at == "after_table":
            raise InjectedPhase8ExecutionMigrationFailure("after_table")

        for stmt in TRIGGER_DDL_V3:
            conn.execute(stmt)
        if fail_at == "after_triggers":
            raise InjectedPhase8ExecutionMigrationFailure("after_triggers")

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise RuntimeError(
                f"phase8 execution v3 migration produced FK violations: {violations}"
            )

        fingerprint = compute_owned_schema_fingerprint_v3(conn)
        if fingerprint != OWNED_SCHEMA_FINGERPRINT_V3:
            raise Phase8ExecutionSchemaDriftError(
                f"new {MIGRATION_VERSION_V3!r} fingerprint {fingerprint!r} does not match "
                "the source-pinned owned-schema fingerprint"
            )
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V3,
                MIGRATION_CHECKSUM_V3,
                fingerprint,
                _exact_epoch_microseconds(applied_at),
                "phase-8",
            ),
        )
        if fail_at == "after_ledger":
            raise InjectedPhase8ExecutionMigrationFailure("after_ledger")
        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise


# --- v4: additive, immutable `protective_exit_handoffs` durable evidence for
# Task 5C's protective-stop to strategy-exit handoff (Task 5C1 schema-only
# sub-slice). Genuinely new, disjoint from every table/trigger v1/v2/v3 own
# or fingerprint -- touches no existing DDL, checksum, or fingerprint. This
# packet adds no store/writer/resolver (`ProtectiveExitHandoffStore` is a
# later, separately bound packet); it only mints the schema authority that
# store will read/write against.
#
# One immutable row per PREPARED handoff, keyed deterministically off the
# strategy-exit close reservation that PREPARE creates
# (`build_protective_exit_handoff_id`). `canonical_json`/`content_hash` bind
# only the PREPARE-time identity/economics (never `state`/`resolved_at`/
# `reconciliation_json`/`ambiguity_reconciled_at`/`ambiguity_reconciliation_
# json`, which change exactly once (twice for the AMBIGUOUS reconciliation
# path) at resolution) -- `trg_protective_exit_handoffs_outcome_transition`
# and `trg_protective_exit_handoffs_ambiguous_reconciliation_transition` are
# the only two places that own those columns' legality, mirroring how every
# other column is frozen for the row's lifetime. The relationship-shape
# trigger binds a PREPARED row to the exact real Phase 7/7C rows the brief
# requires: the strategy-exit reservation naming its own supersession
# target, the now-`SUBMITTED` protective close reservation (the real Task 5B
# lifecycle successor of `CLAIMED` once its target order is broker-submitted
# -- see `migrate_phase8_execution_schema_v3`'s own `CLAIMED`->`SUBMITTED`
# transition), the still-ACTIVE protective stop and OPEN episode, the still
# broker-`submitted`, zero-fill protective target order priced at the
# stop's own `stop_price`, the parent BUY entry order, and the local-only
# `pending_submit`, zero-fill MARKET SELL replacement order (no broker
# identity) -- both close reservations bound to the exact same parent entry
# reservation, and `prepared_at` bound to the strategy-exit reservation's own
# legal `created_at`/`expires_at` interval. Task 5C1 v4 remediation
# (all-five-strategy time-in-force authority): the target and replacement
# orders' `time_in_force` are bound to the row's own immutable `target_
# time_in_force` snapshot (`day` or `gtc`, never a hardcoded `day` literal),
# which itself must equal the symbol's committed `config/settings.yaml`
# `market_type`-derived expected value (`equity` -> `day`, `crypto` -> `gtc`,
# the same authority Phase 7C's own close-reservation admission uses) --
# resolved via a connection-local SQLite function captured from that
# committed configuration, never an untrusted caller string alone. A `gtc`
# (crypto) target must be `stop_limit`; Alpaca crypto has no plain STOP. A
# partial unique index enforces that at most one `PREPARED`/`AMBIGUOUS`
# handoff may exist per superseded (protective) close reservation at a time
# -- reuse after a terminal `ABORTED` outcome remains possible once the
# underlying protective stop returns to `ACTIVE`.

MIGRATION_VERSION_V4 = "phase_8_execution_v4"
_HANDOFF_TABLE = "protective_exit_handoffs"
_HANDOFF_ID_PREFIX = "peh-"
_SINGLE_ACTIVE_OWNER_INDEX = "ux_protective_exit_handoffs_single_active_owner"
_SINGLE_ACTIVE_EPISODE_OWNER_INDEX = "ux_protective_exit_handoffs_single_active_episode_owner"

NEW_TABLE_DDL_V4: list[str] = [
    """
    CREATE TABLE IF NOT EXISTS protective_exit_handoffs (
        handoff_id TEXT PRIMARY KEY
            CHECK (is_canonical_identifier(handoff_id) = 1),
        strategy_exit_close_reservation_id TEXT NOT NULL UNIQUE
            CHECK (is_canonical_identifier(strategy_exit_close_reservation_id) = 1)
            REFERENCES close_reservations(close_reservation_id),
        superseded_close_reservation_id TEXT NOT NULL
            CHECK (is_canonical_identifier(superseded_close_reservation_id) = 1)
            REFERENCES close_reservations(close_reservation_id),
        protective_stop_id TEXT NOT NULL
            CHECK (is_canonical_identifier(protective_stop_id) = 1)
            REFERENCES protective_stops(protective_stop_id),
        position_episode_id TEXT NOT NULL
            CHECK (is_canonical_identifier(position_episode_id) = 1)
            REFERENCES position_episodes(position_episode_id),
        parent_entry_client_order_id TEXT NOT NULL
            CHECK (is_canonical_identifier(parent_entry_client_order_id) = 1)
            REFERENCES orders(client_order_id),
        strategy_id TEXT NOT NULL CHECK (is_canonical_identifier(strategy_id) = 1),
        symbol TEXT NOT NULL CHECK (is_canonical_identifier(symbol) = 1),
        quantity_scale INTEGER NOT NULL
            CHECK (typeof(quantity_scale) = 'integer' AND quantity_scale BETWEEN 0 AND 8),
        price_scale INTEGER NOT NULL
            CHECK (typeof(price_scale) = 'integer' AND price_scale BETWEEN 0 AND 8),
        replacement_quantity_scaled INTEGER NOT NULL
            CHECK (typeof(replacement_quantity_scaled) = 'integer'
                   AND replacement_quantity_scaled BETWEEN 1 AND 4503599627370495),
        target_client_order_id TEXT NOT NULL
            CHECK (is_canonical_identifier(target_client_order_id) = 1)
            REFERENCES orders(client_order_id),
        target_broker_order_id TEXT NOT NULL
            CHECK (is_canonical_identifier(target_broker_order_id) = 1),
        target_order_type TEXT NOT NULL CHECK (target_order_type IN ('stop', 'stop_limit')),
        target_time_in_force TEXT NOT NULL CHECK (target_time_in_force IN ('day', 'gtc')),
        target_stop_price_scaled INTEGER NOT NULL
            CHECK (typeof(target_stop_price_scaled) = 'integer'
                   AND target_stop_price_scaled BETWEEN 1 AND 4503599627370495),
        target_limit_price_scaled INTEGER CHECK (
            (target_limit_price_scaled IS NULL AND target_order_type = 'stop')
            OR (
                target_order_type = 'stop_limit'
                AND typeof(target_limit_price_scaled) = 'integer'
                AND target_limit_price_scaled BETWEEN 1 AND 4503599627370495
            )
        ),
        replacement_client_order_id TEXT NOT NULL UNIQUE
            CHECK (is_canonical_identifier(replacement_client_order_id) = 1)
            REFERENCES orders(client_order_id),
        state TEXT NOT NULL CHECK (state IN
            ('PREPARED', 'CONFIRMED', 'ABORTED', 'FILLED_INSTEAD', 'AMBIGUOUS')),
        prepared_at TEXT NOT NULL CHECK (is_canonical_utc_iso(prepared_at) = 1),
        resolved_at TEXT CHECK (
            resolved_at IS NULL
            OR (typeof(resolved_at) = 'text' AND is_canonical_utc_iso(resolved_at) = 1)
        ),
        reconciliation_json TEXT CHECK (
            reconciliation_json IS NULL
            OR (typeof(reconciliation_json) = 'text' AND json_valid(reconciliation_json) = 1)
        ),
        ambiguity_reconciled_at TEXT CHECK (
            ambiguity_reconciled_at IS NULL
            OR (typeof(ambiguity_reconciled_at) = 'text' AND is_canonical_utc_iso(ambiguity_reconciled_at) = 1)
        ),
        ambiguity_reconciliation_json TEXT CHECK (
            ambiguity_reconciliation_json IS NULL
            OR (typeof(ambiguity_reconciliation_json) = 'text'
                AND json_valid(ambiguity_reconciliation_json) = 1)
        ),
        canonical_json TEXT NOT NULL
            CHECK (typeof(canonical_json) = 'text' AND json_valid(canonical_json) = 1),
        content_hash TEXT NOT NULL
            CHECK (length(content_hash) = 64 AND content_hash NOT GLOB '*[^0-9a-f]*'),
        CHECK ((state = 'PREPARED') = (resolved_at IS NULL)),
        CHECK ((state = 'PREPARED') = (reconciliation_json IS NULL)),
        CHECK ((ambiguity_reconciled_at IS NULL) = (ambiguity_reconciliation_json IS NULL)),
        CHECK (ambiguity_reconciled_at IS NULL OR state != 'PREPARED'),
        CHECK (ambiguity_reconciled_at IS NULL OR state != 'AMBIGUOUS'),
        CHECK (strategy_exit_close_reservation_id != superseded_close_reservation_id),
        CHECK (target_client_order_id != replacement_client_order_id),
        -- Alpaca crypto has no plain STOP order type (module docstring
        -- precedent in phase7b_close_reservation_store.py) -- a 'gtc'
        -- target_time_in_force (crypto) is legal only paired with
        -- 'stop_limit'; 'day' (equity) retains both 'stop' and
        -- 'stop_limit'.
        CHECK (target_time_in_force = 'day' OR target_order_type = 'stop_limit')
    )
    """,  # noqa: E501
]

INDEX_DDL_V4: list[str] = [
    f"""
    CREATE UNIQUE INDEX IF NOT EXISTS {_SINGLE_ACTIVE_OWNER_INDEX}
    ON protective_exit_handoffs (superseded_close_reservation_id)
    WHERE state IN ('PREPARED', 'AMBIGUOUS')
    """,
    f"""
    CREATE UNIQUE INDEX IF NOT EXISTS {_SINGLE_ACTIVE_EPISODE_OWNER_INDEX}
    ON protective_exit_handoffs (position_episode_id)
    WHERE state IN ('PREPARED', 'AMBIGUOUS')
    """,
]

_ORDER_STATUS_VALUES: frozenset[str] = frozenset(
    {
        "pending_submit",
        "submitted",
        "held",
        "partially_filled",
        "filled",
        "pending_cancel",
        "canceled",
        "rejected",
        "expired",
    }
)
_ORDER_STATUS_VALUES_SQL = (
    "('pending_submit','submitted','held','partially_filled','filled',"
    "'pending_cancel','canceled','rejected','expired')"
)

# ABORTED means the real handler's `REJECTED_NO_CHANGE`: nothing was ever
# released, canceled, or submitted, so the target protective order is
# exactly as PREPARE observed it -- still broker-`submitted`, still
# zero-fill, still carrying its original stop/limit/TIF economics. Neither
# `partially_filled` (a positive fill) nor `pending_cancel` (an in-flight
# mutation) is accepted: both would mean something already happened to the
# target that PREPARE's own zero-fill, broker-submitted projection no
# longer holds for.
_ABORTED_TARGET_ORDER_STATUS = "submitted"

# Finding 2's narrow handoff-bound close-reservation successor authority:
# the exact release_reason/released_at pair each of the three new close-
# reservation RELEASED transitions requires, bound to the exact
# `protective_exit_handoffs` row (and its own `resolved_at`) that
# authorizes it -- never an arbitrary release.
_HANDOFF_CONFIRMED_RELEASE_REASON = "protective_exit_handoff_confirmed_supersession"
_HANDOFF_ABORTED_RELEASE_REASON = "protective_exit_handoff_aborted_abandonment"
_HANDOFF_FILLED_INSTEAD_RELEASE_REASON = "protective_exit_handoff_filled_instead_abandonment"

_PREPARED_AT_EPOCH_US_SQL = """(
    (CAST(strftime('%s', NEW.prepared_at) AS INTEGER) * 1000000)
    + CASE WHEN instr(NEW.prepared_at, '.') = 0 THEN 0
           ELSE CAST(substr(NEW.prepared_at, instr(NEW.prepared_at, '.') + 1, 6) AS INTEGER)
      END
)"""

_PARENT_ENTRY_RESERVATION_SUBQUERY = """(
              SELECT entry_reservation_id FROM entry_reservations
              WHERE claimed_client_order_id = NEW.parent_entry_client_order_id
                AND strategy_id = NEW.strategy_id
                AND symbol = NEW.symbol
                AND position_episode_id = NEW.position_episode_id
                AND quantity_scale = NEW.quantity_scale
                AND price_scale = NEW.price_scale
                AND original_quantity = NEW.replacement_quantity_scaled
                AND filled_quantity = NEW.replacement_quantity_scaled
          )"""


def _target_order_matches_prepared_economics_sql(
    status_predicate: str, *, zero_fill: bool, extra_predicate: str = ""
) -> str:
    """Re-verifies a `protective_exit_handoffs` row's target order against
    its own immutable, PREPARE-time-bound snapshot columns (`target_order_
    type`/`target_time_in_force`/`target_stop_price_scaled`/`target_limit_
    price_scaled`) -- never the current, independently-mutable `protective_
    stops` row, which can be rewritten in lockstep with the target order
    after PREPARED and would otherwise let a terminal transition silently
    re-validate against forged economics instead of what PREPARE itself
    proved. Binds exact client/broker identity, strategy/symbol, SELL
    STOP/STOP_LIMIT DAY/GTC shape (against the row's own immutable `target_
    time_in_force` snapshot, never a hardcoded literal), and (when
    `zero_fill`) still-zero fill accounting. Shared by CONFIRMED's
    canceled-target check, ABORTED's still-live-target check, and
    FILLED_INSTEAD's filled-target check (via `extra_predicate`), so none
    can silently drift from what PREPARE itself proved or from each
    other."""
    fill_clause = (
        "\n          AND o.filled_quantity = 0\n          AND o.filled_avg_price IS NULL"
        if zero_fill
        else ""
    )
    extra_clause = f"\n          AND {extra_predicate}" if extra_predicate else ""
    return f"""EXISTS (
        SELECT 1 FROM orders o
        WHERE o.client_order_id = NEW.target_client_order_id
          AND o.broker_order_id = NEW.target_broker_order_id
          AND o.strategy_id = NEW.strategy_id
          AND o.symbol = NEW.symbol
          AND o.side = 'sell'
          AND o.order_type = NEW.target_order_type
          AND o.order_type IN ('stop', 'stop_limit')
          AND o.time_in_force = NEW.target_time_in_force
          AND {status_predicate}{fill_clause}{extra_clause}
          AND o.quantity = CAST(NEW.replacement_quantity_scaled AS REAL) / POW(10, NEW.quantity_scale)
          AND o.stop_price = CAST(NEW.target_stop_price_scaled AS REAL) / POW(10, NEW.price_scale)
          AND (
              (NEW.target_order_type = 'stop' AND o.limit_price IS NULL
               AND NEW.target_limit_price_scaled IS NULL)
              OR (
                  NEW.target_order_type = 'stop_limit'
                  AND o.limit_price IS NOT NULL
                  AND NEW.target_limit_price_scaled IS NOT NULL
                  AND o.limit_price = CAST(NEW.target_limit_price_scaled AS REAL) / POW(10, NEW.price_scale)
              )
          )
    )"""  # noqa: E501


_UNCHANGED_LIVE_EVIDENCE_SQL = f"""(
        {_target_order_matches_prepared_economics_sql(
            f"o.status = '{_ABORTED_TARGET_ORDER_STATUS}'", zero_fill=True
        )}
        AND EXISTS (
            SELECT 1 FROM orders
            WHERE client_order_id = NEW.replacement_client_order_id
              AND status = 'pending_submit'
              AND broker_order_id IS NULL
              AND filled_quantity = 0
              AND filled_avg_price IS NULL
        )
        AND EXISTS (
            SELECT 1 FROM close_reservations
            WHERE close_reservation_id = NEW.superseded_close_reservation_id
              AND state = 'SUBMITTED'
        )
        AND EXISTS (
            SELECT 1 FROM protective_stops
            WHERE protective_stop_id = NEW.protective_stop_id
              AND state = 'ACTIVE'
              AND covered_quantity = NEW.replacement_quantity_scaled
        )
    )"""


def _typed_reconciliation_authority_clause(
    json_column: str, *, allow_pending_replacement_in_aborted: bool = False
) -> str:
    """Shared typed, state-specific, evidence-bound legality clause for one
    resolution JSON column (`reconciliation_json` for the ordinary PREPARED
    resolution; `ambiguity_reconciliation_json` for the reconciliation-only
    AMBIGUOUS transition) -- mirrors `ReplacementResult`/
    `ReplacementReconciliationEvidence` (`tradebot.execution.
    replacement_models`): every field must be canonical non-blank text
    (never a JSON integer/boolean/null in place of a string), `target_status`/
    `replacement_status` must be one of the closed `OrderStatus` vocabulary,
    `replacement_client_order_id` (when present) must equal the handoff's
    own `replacement_client_order_id` (never an unrelated identity), the
    object must carry exactly these five keys, and each claimed status is
    independently re-verified against the live `orders` row it names --
    never merely internally self-consistent JSON. `CONFIRMED`/
    `FILLED_INSTEAD`/`ABORTED` each additionally require their own
    authoritative target/replacement/protective-stop lifecycle, verified
    against the target's own immutable PREPARE-time snapshot (`target_
    order_type`/`target_time_in_force`/`target_stop_price_scaled`/`target_
    limit_price_scaled`) rather than any current, independently-mutable
    row. `AMBIGUOUS` additionally requires the claimed replacement
    projection to be compatible with a genuine handler-owned order: a
    canonical non-NULL broker identity and a live status other than local
    `pending_submit` -- truthful evidence for the untouched, PREPARE-time
    local replacement row is never itself observed ambiguity. Task 5C3 v7
    successor (`allow_pending_replacement_in_aborted`): the ordinary
    outcome-transition trigger additionally accepts an ABORTED claim that
    truthfully names the handoff's own still-`pending_submit` replacement
    order (a genuine race where the replacement was locally minted before
    the handler observed `REJECTED_NO_CHANGE`) -- never a partial claim
    (one of the pair present, the other absent), a claim naming a
    different order, or a claim asserting any status other than
    `pending_submit`. The default (`False`) preserves the exact v4-sealed
    NULL/NULL-only clause byte-for-byte, including for the v4-owned
    ambiguous-reconciliation trigger, which never opts in."""
    j = json_column
    if allow_pending_replacement_in_aborted:
        _aborted_replacement_clause = f"""(
                (
                    json_extract({j}, '$.replacement_client_order_id') IS NULL
                    AND json_extract({j}, '$.replacement_status') IS NULL
                )
                OR (
                    json_extract({j}, '$.replacement_client_order_id')
                        = NEW.replacement_client_order_id
                    AND json_extract({j}, '$.replacement_status') = 'pending_submit'
                )
            )"""
    else:
        _aborted_replacement_clause = f"json_extract({j}, '$.replacement_client_order_id') IS NULL"
    return f"""(
            {j} IS NOT NULL
            AND typeof(json_extract({j}, '$.reason')) = 'text'
            AND length(json_extract({j}, '$.reason')) > 0
            AND typeof(json_extract({j}, '$.target_client_order_id')) = 'text'
            AND json_extract({j}, '$.target_client_order_id') = NEW.target_client_order_id
            AND typeof(json_extract({j}, '$.target_status')) = 'text'
            AND json_extract({j}, '$.target_status') IN {_ORDER_STATUS_VALUES_SQL}
            AND (
                (json_extract({j}, '$.replacement_client_order_id') IS NULL
                 AND json_extract({j}, '$.replacement_status') IS NULL)
                OR (
                    typeof(json_extract({j}, '$.replacement_client_order_id')) = 'text'
                    AND is_canonical_identifier(
                        json_extract({j}, '$.replacement_client_order_id')) = 1
                    AND json_extract({j}, '$.replacement_client_order_id')
                        = NEW.replacement_client_order_id
                    AND typeof(json_extract({j}, '$.replacement_status')) = 'text'
                    AND json_extract({j}, '$.replacement_status') IN {_ORDER_STATUS_VALUES_SQL}
                )
            )
            AND {j} IS json_object(
                'reason', json_extract({j}, '$.reason'),
                'replacement_client_order_id',
                    json_extract({j}, '$.replacement_client_order_id'),
                'replacement_status', json_extract({j}, '$.replacement_status'),
                'target_client_order_id', json_extract({j}, '$.target_client_order_id'),
                'target_status', json_extract({j}, '$.target_status')
            )
            AND EXISTS (
                SELECT 1 FROM orders
                WHERE client_order_id = NEW.target_client_order_id
                  AND status = json_extract({j}, '$.target_status')
            )
            AND (
                json_extract({j}, '$.replacement_client_order_id') IS NULL
                OR EXISTS (
                    SELECT 1 FROM orders
                    WHERE client_order_id = NEW.replacement_client_order_id
                      AND status = json_extract({j}, '$.replacement_status')
                )
            )
            AND (
                NEW.state != 'CONFIRMED'
                OR (
                    json_extract({j}, '$.target_status') = 'canceled'
                    AND json_extract({j}, '$.replacement_client_order_id') IS NOT NULL
                    AND json_extract({j}, '$.replacement_status') = 'submitted'
                    AND {_target_order_matches_prepared_economics_sql(
                        "o.status = 'canceled'", zero_fill=True
                    )}
                    AND EXISTS (
                        SELECT 1 FROM orders
                        WHERE client_order_id = NEW.replacement_client_order_id
                          AND status = 'submitted'
                          AND broker_order_id IS NOT NULL
                          AND is_canonical_identifier(broker_order_id) = 1
                          AND broker_order_id != NEW.target_broker_order_id
                          AND strategy_id = NEW.strategy_id
                          AND symbol = NEW.symbol
                          AND side = 'sell'
                          AND order_type = 'market'
                          AND time_in_force = NEW.target_time_in_force
                          AND limit_price IS NULL
                          AND stop_price IS NULL
                          AND filled_quantity = 0
                          AND filled_avg_price IS NULL
                          AND quantity
                              = CAST(NEW.replacement_quantity_scaled AS REAL)
                                / POW(10, NEW.quantity_scale)
                    )
                    AND EXISTS (
                        SELECT 1 FROM protective_stops
                        WHERE protective_stop_id = NEW.protective_stop_id
                          AND state = 'SUPERSEDED' AND covered_quantity = 0
                    )
                    AND EXISTS (
                        SELECT 1 FROM close_reservations
                        WHERE close_reservation_id = NEW.strategy_exit_close_reservation_id
                          AND state = 'SUBMITTED'
                    )
                    AND EXISTS (
                        SELECT 1 FROM close_reservations
                        WHERE close_reservation_id = NEW.superseded_close_reservation_id
                          AND state = 'SUBMITTED'
                    )
                )
            )
            AND (
                NEW.state != 'FILLED_INSTEAD'
                OR (
                    json_extract({j}, '$.target_status') = 'filled'
                    AND json_extract({j}, '$.replacement_client_order_id') IS NULL
                    AND {_target_order_matches_prepared_economics_sql(
                        "o.status = 'filled'",
                        zero_fill=False,
                        extra_predicate=(
                            "o.filled_avg_price IS NOT NULL AND o.filled_quantity = "
                            "CAST(NEW.replacement_quantity_scaled AS REAL) "
                            "/ POW(10, NEW.quantity_scale)"
                        ),
                    )}
                    AND (
                        SELECT {_EXACT_FILL_AUTHORITY_FUNCTION}(
                            f.symbol, f.side, f.quantity, f.price,
                            NEW.symbol, 'sell', NEW.quantity_scale, NEW.price_scale,
                            NEW.replacement_quantity_scaled,
                            o2.filled_quantity, o2.filled_avg_price
                        )
                        FROM fills f
                        JOIN orders o2 ON o2.client_order_id = NEW.target_client_order_id
                        WHERE f.client_order_id = NEW.target_client_order_id
                    ) = 1
                    AND EXISTS (
                        SELECT 1 FROM close_reservations
                        WHERE close_reservation_id = NEW.superseded_close_reservation_id
                          AND state = 'FILLED'
                          AND filled_quantity = NEW.replacement_quantity_scaled
                          AND remaining_quantity = 0
                    )
                    AND EXISTS (
                        SELECT 1 FROM protective_stops
                        WHERE protective_stop_id = NEW.protective_stop_id
                          AND state = 'SUPERSEDED' AND covered_quantity = 0
                    )
                    AND EXISTS (
                        SELECT 1 FROM position_episodes
                        WHERE position_episode_id = NEW.position_episode_id AND state = 'CLOSED'
                    )
                    AND EXISTS (
                        SELECT 1 FROM close_reservations
                        WHERE close_reservation_id = NEW.strategy_exit_close_reservation_id
                          AND state = 'CLAIMED'
                    )
                )
            )
            AND (
                NEW.state != 'ABORTED'
                OR (
                    json_extract({j}, '$.target_status') = '{_ABORTED_TARGET_ORDER_STATUS}'
                    AND {_aborted_replacement_clause}
                    AND {_UNCHANGED_LIVE_EVIDENCE_SQL}
                )
            )
            AND (
                NEW.state != 'AMBIGUOUS'
                OR (
                    json_extract({j}, '$.replacement_client_order_id') IS NOT NULL
                    AND json_extract({j}, '$.replacement_status') != 'pending_submit'
                    AND EXISTS (
                        SELECT 1 FROM orders
                        WHERE client_order_id = NEW.replacement_client_order_id
                          AND status = json_extract({j}, '$.replacement_status')
                          AND status != 'pending_submit'
                          AND broker_order_id IS NOT NULL
                          AND is_canonical_identifier(broker_order_id) = 1
                    )
                )
            )
        )"""


TRIGGER_DDL_V4: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_protective_exit_handoffs_immutable_delete
    BEFORE DELETE ON protective_exit_handoffs
    BEGIN
        SELECT RAISE(ABORT, 'protective_exit_handoffs is never deleted');
    END
    """,
    f"""
    CREATE TRIGGER IF NOT EXISTS trg_protective_exit_handoffs_prepared_shape
    BEFORE INSERT ON protective_exit_handoffs
    WHEN NEW.handoff_id != ('{_HANDOFF_ID_PREFIX}' || NEW.strategy_exit_close_reservation_id)
    OR NEW.state != 'PREPARED'
    OR NEW.canonical_json IS NOT json_object(
        'handoff_id', NEW.handoff_id,
        'parent_entry_client_order_id', NEW.parent_entry_client_order_id,
        'position_episode_id', NEW.position_episode_id,
        'prepared_at', NEW.prepared_at,
        'price_scale', NEW.price_scale,
        'protective_stop_id', NEW.protective_stop_id,
        'quantity_scale', NEW.quantity_scale,
        'replacement_client_order_id', NEW.replacement_client_order_id,
        'replacement_quantity_scaled', NEW.replacement_quantity_scaled,
        'strategy_exit_close_reservation_id', NEW.strategy_exit_close_reservation_id,
        'strategy_id', NEW.strategy_id,
        'superseded_close_reservation_id', NEW.superseded_close_reservation_id,
        'symbol', NEW.symbol,
        'target_broker_order_id', NEW.target_broker_order_id,
        'target_client_order_id', NEW.target_client_order_id,
        'target_limit_price_scaled', NEW.target_limit_price_scaled,
        'target_order_type', NEW.target_order_type,
        'target_stop_price_scaled', NEW.target_stop_price_scaled,
        'target_time_in_force', NEW.target_time_in_force
    )
    OR NEW.content_hash != sha256_hex(NEW.canonical_json)
    OR NEW.target_time_in_force != COALESCE(
        {_EXPECTED_TIME_IN_FORCE_FUNCTION}(NEW.symbol), '{_UNRESOLVED_TIME_IN_FORCE_SENTINEL}'
    )
    OR NOT EXISTS (
        SELECT 1 FROM close_reservations
        WHERE close_reservation_id = NEW.strategy_exit_close_reservation_id
          AND reservation_kind = 'strategy_exit'
          AND supersedes_close_reservation_id = NEW.superseded_close_reservation_id
          AND position_episode_id = NEW.position_episode_id
          AND strategy_id = NEW.strategy_id
          AND symbol = NEW.symbol
          AND quantity_scale = NEW.quantity_scale
          AND price_scale = NEW.price_scale
          AND granted_quantity = NEW.replacement_quantity_scaled
          AND state = 'CLAIMED'
          AND claimed_client_order_id = NEW.replacement_client_order_id
          AND parent_entry_reservation_id = {_PARENT_ENTRY_RESERVATION_SUBQUERY}
          AND created_at = NEW.prepared_at
          AND claimed_at = {_PREPARED_AT_EPOCH_US_SQL}
          AND NEW.prepared_at < expires_at
    ) OR NOT EXISTS (
        SELECT 1 FROM close_reservations
        WHERE close_reservation_id = NEW.superseded_close_reservation_id
          AND reservation_kind = 'protective_stop'
          AND position_episode_id = NEW.position_episode_id
          AND strategy_id = NEW.strategy_id
          AND symbol = NEW.symbol
          AND quantity_scale = NEW.quantity_scale
          AND price_scale = NEW.price_scale
          AND granted_quantity = NEW.replacement_quantity_scaled
          AND state = 'SUBMITTED'
          AND claimed_client_order_id = NEW.target_client_order_id
          AND parent_entry_reservation_id = {_PARENT_ENTRY_RESERVATION_SUBQUERY}
    ) OR NOT EXISTS (
        SELECT 1 FROM protective_stops
        WHERE protective_stop_id = NEW.protective_stop_id
          AND close_reservation_id = NEW.superseded_close_reservation_id
          AND position_episode_id = NEW.position_episode_id
          AND state = 'ACTIVE'
          AND quantity_scale = NEW.quantity_scale
          AND price_scale = NEW.price_scale
          AND covered_quantity = NEW.replacement_quantity_scaled
          AND parent_entry_reservation_id = {_PARENT_ENTRY_RESERVATION_SUBQUERY}
    ) OR NOT EXISTS (
        SELECT 1 FROM position_episodes
        WHERE position_episode_id = NEW.position_episode_id
          AND strategy_id = NEW.strategy_id
          AND symbol = NEW.symbol
          AND state = 'OPEN'
          AND quantity_scale = NEW.quantity_scale
    ) OR NOT {_target_order_matches_prepared_economics_sql("o.status = 'submitted'", zero_fill=True)}
    OR NOT EXISTS (
        -- Binds the immutable snapshot's own target_order_type/target_
        -- time_in_force/target_stop_price_scaled/target_limit_price_scaled
        -- to the still-live protective_stops row's genuine economics at
        -- PREPARE time -- proof the snapshot is truthful evidence, never
        -- an arbitrary caller-supplied value the helper check above could
        -- not itself detect (it only re-verifies the *order*, not the
        -- protective stop, against the snapshot).
        SELECT 1 FROM protective_stops ps
        WHERE ps.protective_stop_id = NEW.protective_stop_id
          AND ps.price_scale = NEW.price_scale
          AND ps.stop_price = NEW.target_stop_price_scaled
          AND (
              (NEW.target_order_type = 'stop' AND ps.limit_price IS NULL
               AND NEW.target_limit_price_scaled IS NULL)
              OR (
                  NEW.target_order_type = 'stop_limit'
                  AND ps.limit_price IS NOT NULL
                  AND NEW.target_limit_price_scaled IS NOT NULL
                  AND ps.limit_price = NEW.target_limit_price_scaled
              )
          )
    ) OR NOT EXISTS (
        SELECT 1 FROM orders
        WHERE client_order_id = NEW.replacement_client_order_id
          AND strategy_id = NEW.strategy_id
          AND symbol = NEW.symbol
          AND side = 'sell'
          AND order_type = 'market'
          AND time_in_force = NEW.target_time_in_force
          AND status = 'pending_submit'
          AND broker_order_id IS NULL
          AND limit_price IS NULL
          AND stop_price IS NULL
          AND filled_quantity = 0
          AND filled_avg_price IS NULL
          AND quantity = CAST(NEW.replacement_quantity_scaled AS REAL) / POW(10, NEW.quantity_scale)
    ) OR NOT EXISTS (
        SELECT 1 FROM orders
        WHERE client_order_id = NEW.parent_entry_client_order_id
          AND strategy_id = NEW.strategy_id
          AND symbol = NEW.symbol
          AND side = 'buy'
    )
    BEGIN
        SELECT RAISE(ABORT,
            'protective_exit_handoffs PREPARED row does not match its referenced Phase 7 evidence');
    END
    """,  # noqa: E501
    f"""
    CREATE TRIGGER IF NOT EXISTS trg_protective_exit_handoffs_outcome_transition
    BEFORE UPDATE ON protective_exit_handoffs
    WHEN OLD.state != 'AMBIGUOUS' AND NOT (
        OLD.state = 'PREPARED'
        AND NEW.state IN ('CONFIRMED', 'ABORTED', 'FILLED_INSTEAD', 'AMBIGUOUS')
        AND NEW.handoff_id = OLD.handoff_id
        AND NEW.strategy_exit_close_reservation_id = OLD.strategy_exit_close_reservation_id
        AND NEW.superseded_close_reservation_id = OLD.superseded_close_reservation_id
        AND NEW.protective_stop_id = OLD.protective_stop_id
        AND NEW.position_episode_id = OLD.position_episode_id
        AND NEW.parent_entry_client_order_id = OLD.parent_entry_client_order_id
        AND NEW.strategy_id = OLD.strategy_id
        AND NEW.symbol = OLD.symbol
        AND NEW.quantity_scale = OLD.quantity_scale
        AND NEW.price_scale = OLD.price_scale
        AND NEW.replacement_quantity_scaled = OLD.replacement_quantity_scaled
        AND NEW.target_client_order_id = OLD.target_client_order_id
        AND NEW.target_broker_order_id = OLD.target_broker_order_id
        AND NEW.target_order_type = OLD.target_order_type
        AND NEW.target_time_in_force = OLD.target_time_in_force
        AND NEW.target_stop_price_scaled = OLD.target_stop_price_scaled
        AND NEW.target_limit_price_scaled IS OLD.target_limit_price_scaled
        AND NEW.replacement_client_order_id = OLD.replacement_client_order_id
        AND NEW.prepared_at = OLD.prepared_at
        AND NEW.canonical_json = OLD.canonical_json
        AND NEW.content_hash = OLD.content_hash
        AND NEW.ambiguity_reconciled_at IS NULL
        AND NEW.ambiguity_reconciliation_json IS NULL
        AND NEW.resolved_at IS NOT NULL
        AND NEW.resolved_at > OLD.prepared_at
        AND {_typed_reconciliation_authority_clause("NEW.reconciliation_json")}
    )
    BEGIN
        SELECT RAISE(ABORT, 'illegal protective_exit_handoffs state transition or mutation');
    END
    """,  # noqa: E501
    f"""
    CREATE TRIGGER IF NOT EXISTS trg_protective_exit_handoffs_ambiguous_reconciliation_transition
    BEFORE UPDATE ON protective_exit_handoffs
    WHEN OLD.state = 'AMBIGUOUS' AND NOT (
        NEW.state IN ('CONFIRMED', 'ABORTED', 'FILLED_INSTEAD')
        AND NEW.handoff_id = OLD.handoff_id
        AND NEW.strategy_exit_close_reservation_id = OLD.strategy_exit_close_reservation_id
        AND NEW.superseded_close_reservation_id = OLD.superseded_close_reservation_id
        AND NEW.protective_stop_id = OLD.protective_stop_id
        AND NEW.position_episode_id = OLD.position_episode_id
        AND NEW.parent_entry_client_order_id = OLD.parent_entry_client_order_id
        AND NEW.strategy_id = OLD.strategy_id
        AND NEW.symbol = OLD.symbol
        AND NEW.quantity_scale = OLD.quantity_scale
        AND NEW.price_scale = OLD.price_scale
        AND NEW.replacement_quantity_scaled = OLD.replacement_quantity_scaled
        AND NEW.target_client_order_id = OLD.target_client_order_id
        AND NEW.target_broker_order_id = OLD.target_broker_order_id
        AND NEW.target_order_type = OLD.target_order_type
        AND NEW.target_time_in_force = OLD.target_time_in_force
        AND NEW.target_stop_price_scaled = OLD.target_stop_price_scaled
        AND NEW.target_limit_price_scaled IS OLD.target_limit_price_scaled
        AND NEW.replacement_client_order_id = OLD.replacement_client_order_id
        AND NEW.prepared_at = OLD.prepared_at
        AND NEW.canonical_json = OLD.canonical_json
        AND NEW.content_hash = OLD.content_hash
        AND NEW.resolved_at = OLD.resolved_at
        AND NEW.reconciliation_json = OLD.reconciliation_json
        AND OLD.ambiguity_reconciled_at IS NULL
        AND OLD.ambiguity_reconciliation_json IS NULL
        AND NEW.ambiguity_reconciled_at IS NOT NULL
        AND NEW.ambiguity_reconciled_at > OLD.resolved_at
        AND {_typed_reconciliation_authority_clause("NEW.ambiguity_reconciliation_json")}
    )
    BEGIN
        SELECT RAISE(ABORT,
            'illegal protective_exit_handoffs ambiguous-reconciliation transition');
    END
    """,  # noqa: E501
]

# Finding 2's narrow handoff-bound close-reservation successor authority:
# v4 drops and replaces v3's own `trg_close_reservation_state_transition`
# (already once transferred from Phase 7B's own namespace at v3) with the
# one sanctioned successor that additionally permits exactly three new
# relationship-proven transitions, all coupled to the same handoff
# transaction -- the old protective close reservation's `SUBMITTED ->
# RELEASED` only for a matching `CONFIRMED` handoff, and the new
# strategy-exit close reservation's `CLAIMED -> RELEASED` only for a
# matching `ABORTED` or `FILLED_INSTEAD` handoff -- and preserves every
# pre-existing legal transition byte-for-byte. This is the same
# drop/replace/fingerprint ownership-transfer convention v1 already uses
# for Phase 7B's event-time trigger (`verify_phase7b_successor`) and v3
# already uses for this exact trigger's own prior transfer
# (`_verify_v2_authority_under_v3`) -- v4 now transfers ownership of this
# trigger a second time, from v3's namespace to v4's own. The actual
# releases are never caller-issued: `trg_protective_exit_handoffs_
# confirmed_release`/`_aborted_release`/`_filled_instead_release` below
# perform them atomically, in the same statement/transaction as the
# handoff's own terminal transition, so no commit boundary can ever
# observe a terminal handoff without its complete release already applied.
DROP_CLOSE_STATE_TRANSITION_TRIGGER_DDL_V4 = f"DROP TRIGGER {_CLOSE_STATE_TRIGGER_NAME}"

CLOSE_STATE_TRANSITION_TRIGGER_DDL_V4 = f"""
CREATE TRIGGER {_CLOSE_STATE_TRIGGER_NAME}
    BEFORE UPDATE OF state ON close_reservations
    WHEN NOT (
        NEW.state = OLD.state
        OR (OLD.state = 'RESERVED' AND NEW.state = 'CLAIMED')
        OR (OLD.state = 'RESERVED' AND NEW.state = 'RELEASED'
            AND NEW.claimed_client_order_id IS NULL AND NEW.claimed_at IS NULL
            AND NEW.release_reason IN ('parent_hold_resolved_authorization_expired','authorization_expired_before_dispatch','verified_safety_quantity_became_zero','operator_abandonment','migration_anomaly_quarantined'))
        OR (OLD.state = 'CLAIMED' AND NEW.state = 'SUBMITTED')
        OR (OLD.state = 'SUBMITTED' AND NEW.state IN ('PARTIALLY_FILLED','FILLED'))
        OR (OLD.state = 'PARTIALLY_FILLED' AND NEW.state = 'FILLED')
        OR (OLD.state = 'SUBMITTED' AND NEW.state = 'RELEASED'
            AND NEW.claimed_client_order_id IS OLD.claimed_client_order_id
            AND NEW.claimed_at IS OLD.claimed_at
            AND NEW.release_reason = '{_HANDOFF_CONFIRMED_RELEASE_REASON}'
            AND NEW.released_at IS NOT NULL
            AND EXISTS (
                SELECT 1 FROM protective_exit_handoffs
                WHERE superseded_close_reservation_id = NEW.close_reservation_id
                  AND state = 'CONFIRMED'
                  AND COALESCE(ambiguity_reconciled_at, resolved_at) = NEW.released_at
            ))
        OR (OLD.state = 'CLAIMED' AND NEW.state = 'RELEASED'
            AND NEW.claimed_client_order_id IS OLD.claimed_client_order_id
            AND NEW.claimed_at IS OLD.claimed_at
            AND NEW.release_reason = '{_HANDOFF_ABORTED_RELEASE_REASON}'
            AND NEW.released_at IS NOT NULL
            AND EXISTS (
                SELECT 1 FROM protective_exit_handoffs
                WHERE strategy_exit_close_reservation_id = NEW.close_reservation_id
                  AND state = 'ABORTED'
                  AND COALESCE(ambiguity_reconciled_at, resolved_at) = NEW.released_at
            ))
        OR (OLD.state = 'CLAIMED' AND NEW.state = 'RELEASED'
            AND NEW.claimed_client_order_id IS OLD.claimed_client_order_id
            AND NEW.claimed_at IS OLD.claimed_at
            AND NEW.release_reason = '{_HANDOFF_FILLED_INSTEAD_RELEASE_REASON}'
            AND NEW.released_at IS NOT NULL
            AND EXISTS (
                SELECT 1 FROM protective_exit_handoffs
                WHERE strategy_exit_close_reservation_id = NEW.close_reservation_id
                  AND state = 'FILLED_INSTEAD'
                  AND COALESCE(ambiguity_reconciled_at, resolved_at) = NEW.released_at
            ))
    )
    BEGIN SELECT RAISE(ABORT, 'illegal close reservation state transition'); END
"""  # noqa: E501

# Finding 96f8c89's fail-closed, v4-owned atomic release mechanism: rather
# than relying on any caller to issue a second, separate release UPDATE
# after the handoff transition (the prior defect this remediates), these
# three state-specific `AFTER UPDATE OF state` triggers perform the exact
# release the narrow successor guard above already sanctions, in the same
# statement as the handoff's own terminal transition -- so a caller who
# issues only the terminal handoff UPDATE and commits immediately always
# observes the complete release already applied. Each fires only once,
# because the handoff's own `trg_protective_exit_handoffs_outcome_
# transition`/`_ambiguous_reconciliation_transition` triggers already
# forbid any further `state`-touching UPDATE once a handoff has resolved
# to a terminal state, so `NEW.state = '<terminal>'` can never recur for
# the same row. If the referenced close reservation is not in the exact
# predecessor state the successor guard requires (e.g. already released,
# or never actually reached `SUBMITTED`/`CLAIMED`), that guard itself
# raises and aborts the entire statement -- including the handoff's own
# transition -- so the whole outcome remains fail-closed and atomic.
TRIGGER_DDL_V4_CLOSE_RESERVATION_RELEASE: list[str] = [
    f"""
    CREATE TRIGGER IF NOT EXISTS trg_protective_exit_handoffs_confirmed_release
    AFTER UPDATE OF state ON protective_exit_handoffs
    WHEN NEW.state = 'CONFIRMED'
    BEGIN
        UPDATE close_reservations
        SET state = 'RELEASED',
            release_reason = '{_HANDOFF_CONFIRMED_RELEASE_REASON}',
            released_at = COALESCE(NEW.ambiguity_reconciled_at, NEW.resolved_at)
        WHERE close_reservation_id = NEW.superseded_close_reservation_id;
    END
    """,
    f"""
    CREATE TRIGGER IF NOT EXISTS trg_protective_exit_handoffs_aborted_release
    AFTER UPDATE OF state ON protective_exit_handoffs
    WHEN NEW.state = 'ABORTED'
    BEGIN
        UPDATE close_reservations
        SET state = 'RELEASED',
            release_reason = '{_HANDOFF_ABORTED_RELEASE_REASON}',
            released_at = COALESCE(NEW.ambiguity_reconciled_at, NEW.resolved_at)
        WHERE close_reservation_id = NEW.strategy_exit_close_reservation_id;
    END
    """,
    f"""
    CREATE TRIGGER IF NOT EXISTS trg_protective_exit_handoffs_filled_instead_release
    AFTER UPDATE OF state ON protective_exit_handoffs
    WHEN NEW.state = 'FILLED_INSTEAD'
    BEGIN
        UPDATE close_reservations
        SET state = 'RELEASED',
            release_reason = '{_HANDOFF_FILLED_INSTEAD_RELEASE_REASON}',
            released_at = COALESCE(NEW.ambiguity_reconciled_at, NEW.resolved_at)
        WHERE close_reservation_id = NEW.strategy_exit_close_reservation_id;
    END
    """,
]

# The three release triggers own their own object identities (checked into
# `EXPECTED_ACTIVE_TRIGGERS_V4`/`compute_owned_schema_fingerprint_v4` below
# like every other v4-owned trigger) but are executed and checksummed
# together with the rest of `TRIGGER_DDL_V4` -- appended rather than kept
# as a second independently-applied list so no separate migration-loop
# wiring is needed.
TRIGGER_DDL_V4.extend(TRIGGER_DDL_V4_CLOSE_RESERVATION_RELEASE)

MIGRATION_CHECKSUM_V4: str = hashlib.sha256(
    "\n".join(
        [DROP_CLOSE_STATE_TRANSITION_TRIGGER_DDL_V4, CLOSE_STATE_TRANSITION_TRIGGER_DDL_V4]
        + NEW_TABLE_DDL_V4
        + TRIGGER_DDL_V4
        + INDEX_DDL_V4
    ).encode("utf-8")
).hexdigest()

EXPECTED_NEW_TABLES_V4: set[str] = {_HANDOFF_TABLE}
EXPECTED_ACTIVE_TRIGGERS_V4: set[str] = {
    "trg_protective_exit_handoffs_immutable_delete",
    "trg_protective_exit_handoffs_prepared_shape",
    "trg_protective_exit_handoffs_outcome_transition",
    "trg_protective_exit_handoffs_ambiguous_reconciliation_transition",
    "trg_protective_exit_handoffs_confirmed_release",
    "trg_protective_exit_handoffs_aborted_release",
    "trg_protective_exit_handoffs_filled_instead_release",
    _CLOSE_STATE_TRIGGER_NAME,
}
EXPECTED_NEW_INDEXES_V4: set[str] = {
    _SINGLE_ACTIVE_OWNER_INDEX,
    _SINGLE_ACTIVE_EPISODE_OWNER_INDEX,
}
# The set of v4-owned objects that must be verified absent before v4's
# first APPLY (finding 6) -- excludes `_CLOSE_STATE_TRIGGER_NAME`, which
# legitimately already exists (owned by v3) before this migration's own
# verified drop/replace ownership transfer, unlike every other object in
# `EXPECTED_ACTIVE_TRIGGERS_V4`, which must be genuinely absent.
_NO_FIRST_APPLY_ADOPTION_CHECK_NAMES: set[str] = (
    EXPECTED_NEW_TABLES_V4 | EXPECTED_ACTIVE_TRIGGERS_V4 | EXPECTED_NEW_INDEXES_V4
) - {_CLOSE_STATE_TRIGGER_NAME}
OWNED_SCHEMA_FINGERPRINT_V4 = "82d400d6189f283123c27f758a530c7f5e215c5a9d726ac82d9967e74972e28c"

_PREREQUISITE_TABLES_V4: tuple[str, ...] = (
    "close_reservations",
    "protective_stops",
    "position_episodes",
    "entry_reservations",
    "orders",
)


class Phase8ExecutionSchemaV4PrerequisiteError(Phase8ExecutionSchemaError):
    """Raised when `migrate_phase8_execution_schema_v4` runs before its
    required v1/v2/v3 predecessors (and their full Phase 7B/7D/7E authority
    chain) have already applied on this connection."""


_HANDOFF_CANONICAL_CONTENT_FIELDS: tuple[str, ...] = (
    "handoff_id",
    "parent_entry_client_order_id",
    "position_episode_id",
    "prepared_at",
    "price_scale",
    "protective_stop_id",
    "quantity_scale",
    "replacement_client_order_id",
    "replacement_quantity_scaled",
    "strategy_exit_close_reservation_id",
    "strategy_id",
    "superseded_close_reservation_id",
    "symbol",
    "target_broker_order_id",
    "target_client_order_id",
    "target_limit_price_scaled",
    "target_order_type",
    "target_stop_price_scaled",
    "target_time_in_force",
)
_TARGET_ORDER_TYPE_VALUES: frozenset[str] = frozenset({"stop", "stop_limit"})


_MAX_SOURCE_ID_LENGTH_FOR_HANDOFF_ID = _MAX_CANONICAL_IDENTIFIER_LENGTH - len(_HANDOFF_ID_PREFIX)


def build_protective_exit_handoff_id(strategy_exit_close_reservation_id: str) -> str:
    """Deterministic identity for the one `protective_exit_handoffs` row a
    single PREPARE of `strategy_exit_close_reservation_id` mints -- keyed
    by that column alone, matching its own `UNIQUE` constraint. A caller
    retrying the same trusted PREPARE always derives the same handoff id.
    Rejects a `strategy_exit_close_reservation_id` longer than
    `_MAX_SOURCE_ID_LENGTH_FOR_HANDOFF_ID` characters before returning --
    otherwise the `{_HANDOFF_ID_PREFIX!r}`-prefixed result could exceed the
    schema's own 128-character canonical-identifier limit and be rejected
    by `protective_exit_handoffs.handoff_id`'s own CHECK constraint."""
    _require_canonical_identifier(
        "strategy_exit_close_reservation_id", strategy_exit_close_reservation_id
    )
    if len(strategy_exit_close_reservation_id) > _MAX_SOURCE_ID_LENGTH_FOR_HANDOFF_ID:
        raise ValueError(
            "strategy_exit_close_reservation_id must be at most "
            f"{_MAX_SOURCE_ID_LENGTH_FOR_HANDOFF_ID} characters so its "
            f"{_HANDOFF_ID_PREFIX!r}-prefixed derived handoff_id remains a valid canonical "
            f"identifier, got length {len(strategy_exit_close_reservation_id)!r}"
        )
    return f"{_HANDOFF_ID_PREFIX}{strategy_exit_close_reservation_id}"


def build_protective_exit_handoff_canonical_content(
    *,
    handoff_id: str,
    strategy_exit_close_reservation_id: str,
    superseded_close_reservation_id: str,
    protective_stop_id: str,
    position_episode_id: str,
    parent_entry_client_order_id: str,
    strategy_id: str,
    symbol: str,
    quantity_scale: int,
    price_scale: int,
    replacement_quantity_scaled: int,
    target_client_order_id: str,
    target_broker_order_id: str,
    target_order_type: str,
    target_time_in_force: str,
    target_stop_price_scaled: int,
    target_limit_price_scaled: int | None,
    replacement_client_order_id: str,
    prepared_at: str,
    config_dir: Path = DEFAULT_CONFIG_DIR,
) -> tuple[str, str]:
    """Canonical-JSON + SHA-256 content binding for one PREPARED
    `protective_exit_handoffs` row's immutable identity/economics -- never
    `state`/`resolved_at`/`reconciliation_json`, which change exactly once
    at resolution and are owned entirely by the outcome-transition trigger,
    not this content hash. `target_order_type`/`target_time_in_force`/
    `target_stop_price_scaled`/`target_limit_price_scaled` are the
    immutable target-order snapshot every terminal/reconciliation branch
    re-verifies against, independent of the current, mutable `orders`/
    `protective_stops` rows. No SQLite. Task 5C1 v4 remediation
    (all-five-strategy time-in-force authority): `target_time_in_force`
    must equal `resolve_expected_target_time_in_force(symbol, config_dir)`,
    and `target_order_type` must equal `resolve_expected_target_order_type(
    symbol, config_dir)` -- the same committed `config/settings.yaml`-
    derived authority, never an untrusted caller string alone (independent-
    review remediation, Finding 1: this bidirectional order-type check
    replaces a prior one-directional check that only rejected a crypto
    ('gtc') target claiming plain 'stop', silently accepting the opposite
    divergence of an equity ('day') target claiming 'stop_limit'). Reading
    `config_dir`'s `settings.yaml` is the only I/O this function performs.
    Returns `(canonical_json, content_hash)`."""
    for name, value in (
        ("handoff_id", handoff_id),
        ("strategy_exit_close_reservation_id", strategy_exit_close_reservation_id),
        ("superseded_close_reservation_id", superseded_close_reservation_id),
        ("protective_stop_id", protective_stop_id),
        ("position_episode_id", position_episode_id),
        ("strategy_id", strategy_id),
        ("symbol", symbol),
        ("parent_entry_client_order_id", parent_entry_client_order_id),
        ("target_client_order_id", target_client_order_id),
        ("target_broker_order_id", target_broker_order_id),
        ("replacement_client_order_id", replacement_client_order_id),
    ):
        _require_canonical_identifier(name, value)
    _require_canonical_utc_iso("prepared_at", prepared_at)
    if handoff_id != build_protective_exit_handoff_id(strategy_exit_close_reservation_id):
        raise ValueError("handoff_id must match the deterministic supersession-derived identity")
    if strategy_exit_close_reservation_id == superseded_close_reservation_id:
        raise ValueError(
            "strategy_exit_close_reservation_id must not equal superseded_close_reservation_id"
        )
    if target_client_order_id == replacement_client_order_id:
        raise ValueError("target_client_order_id must not equal replacement_client_order_id")
    _require_scale("quantity_scale", quantity_scale)
    _require_scale("price_scale", price_scale)
    _require_positive_int("replacement_quantity_scaled", replacement_quantity_scaled)
    if replacement_quantity_scaled > _MAX_INJECTIVE_SCALED_REAL_INTEGER:
        raise ValueError("replacement_quantity_scaled exceeds injective SQLite REAL scaling limit")
    if target_order_type not in _TARGET_ORDER_TYPE_VALUES:
        raise ValueError(
            f"target_order_type must be one of {sorted(_TARGET_ORDER_TYPE_VALUES)!r}, "
            f"got {target_order_type!r}"
        )
    expected_time_in_force = resolve_expected_target_time_in_force(symbol, config_dir)
    if target_time_in_force != expected_time_in_force:
        raise Phase8ExecutionSchemaTimeInForceAuthorityError(
            "target_time_in_force must equal the config-resolved expected value "
            f"{expected_time_in_force!r} for symbol {symbol!r}, got {target_time_in_force!r}"
        )
    expected_order_type = resolve_expected_target_order_type(symbol, config_dir)
    if target_order_type != expected_order_type:
        raise Phase8ExecutionSchemaOrderTypeAuthorityError(
            "target_order_type must equal the config-resolved expected value "
            f"{expected_order_type!r} for symbol {symbol!r}, got {target_order_type!r}"
        )
    _require_positive_int("target_stop_price_scaled", target_stop_price_scaled)
    if target_stop_price_scaled > _MAX_INJECTIVE_SCALED_REAL_INTEGER:
        raise ValueError("target_stop_price_scaled exceeds injective SQLite REAL scaling limit")
    if target_order_type == "stop":
        if target_limit_price_scaled is not None:
            raise ValueError(
                "target_limit_price_scaled must be None when target_order_type is 'stop'"
            )
    else:
        if target_limit_price_scaled is None:
            raise ValueError(
                "target_limit_price_scaled is required when target_order_type is 'stop_limit'"
            )
        _require_positive_int("target_limit_price_scaled", target_limit_price_scaled)
        if target_limit_price_scaled > _MAX_INJECTIVE_SCALED_REAL_INTEGER:
            raise ValueError(
                "target_limit_price_scaled exceeds injective SQLite REAL scaling limit"
            )

    payload = {
        "handoff_id": handoff_id,
        "parent_entry_client_order_id": parent_entry_client_order_id,
        "position_episode_id": position_episode_id,
        "prepared_at": prepared_at,
        "price_scale": price_scale,
        "protective_stop_id": protective_stop_id,
        "quantity_scale": quantity_scale,
        "replacement_client_order_id": replacement_client_order_id,
        "replacement_quantity_scaled": replacement_quantity_scaled,
        "strategy_exit_close_reservation_id": strategy_exit_close_reservation_id,
        "strategy_id": strategy_id,
        "superseded_close_reservation_id": superseded_close_reservation_id,
        "symbol": symbol,
        "target_broker_order_id": target_broker_order_id,
        "target_client_order_id": target_client_order_id,
        "target_limit_price_scaled": target_limit_price_scaled,
        "target_order_type": target_order_type,
        "target_stop_price_scaled": target_stop_price_scaled,
        "target_time_in_force": target_time_in_force,
    }
    if list(payload) != sorted(_HANDOFF_CANONICAL_CONTENT_FIELDS):
        raise AssertionError("protective_exit_handoffs canonical payload key set drifted")
    canonical_json = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    content_hash = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    return canonical_json, content_hash


def build_protective_exit_reconciliation_content(
    *,
    reason: str,
    target_client_order_id: str,
    target_status: str,
    replacement_client_order_id: str | None = None,
    replacement_status: str | None = None,
) -> str:
    """Pure canonical-JSON binding for the typed reconciliation evidence a
    resolved `protective_exit_handoffs` row carries -- the exact shape
    `ReplacementReconciliationEvidence` (`tradebot.execution.
    replacement_models`) exposes. `replacement_client_order_id` and
    `replacement_status` are either both present or both absent, mirroring
    that model's own validator. No I/O, no SQLite."""
    _require_text("reason", reason)
    _require_canonical_identifier("target_client_order_id", target_client_order_id)
    if target_status not in _ORDER_STATUS_VALUES:
        raise ValueError(f"target_status must be a known OrderStatus value, got {target_status!r}")
    if (replacement_client_order_id is None) != (replacement_status is None):
        raise ValueError(
            "replacement_client_order_id and replacement_status must both be present or "
            "both be absent"
        )
    if replacement_client_order_id is not None:
        _require_canonical_identifier("replacement_client_order_id", replacement_client_order_id)
        if replacement_status not in _ORDER_STATUS_VALUES:
            raise ValueError(
                f"replacement_status must be a known OrderStatus value, got {replacement_status!r}"
            )
    payload = {
        "reason": reason,
        "replacement_client_order_id": replacement_client_order_id,
        "replacement_status": replacement_status,
        "target_client_order_id": target_client_order_id,
        "target_status": target_status,
    }
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)


def compute_owned_schema_fingerprint_v4(conn: sqlite3.Connection) -> str:
    """Hashes only v4's own owned table/triggers/index -- disjoint from every
    object v1/v2's own fingerprint functions hash. Unlike v1/v2, this is
    *not* disjoint from v3's own `compute_owned_schema_fingerprint_v3`
    (both enumerate `_CLOSE_STATE_TRIGGER_NAME`) -- that overlap is exactly
    the ownership transfer finding 2 requires; see `_verify_v3_authority_
    under_v4`, which is what actually re-verifies v3 correctly once this
    transfer has happened."""
    owned = sorted(EXPECTED_NEW_TABLES_V4 | EXPECTED_ACTIVE_TRIGGERS_V4 | EXPECTED_NEW_INDEXES_V4)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


# Source-pinned predecessor/successor fingerprints for finding 2's
# ownership transfer of `_CLOSE_STATE_TRIGGER_NAME` from v3's namespace to
# v4's own -- computed once from the live schema and pinned here, mirroring
# every other such constant in this module (e.g.
# `_PREDECESSOR_CLOSE_STATE_TRIGGER_FINGERPRINT`/
# `_SUCCESSOR_PHASE7B_FINGERPRINT_V3` above).
_PREDECESSOR_CLOSE_STATE_TRIGGER_FINGERPRINT_V4 = (
    "50d6e80cd0e257d8e8f6b53f67f076f0702799ffa146d46dac58b9d3e9ad9535"
)
_SUCCESSOR_CLOSE_STATE_TRIGGER_FINGERPRINT_V4 = (
    "c055a7b7024446ecf16480fd1b7a626c1cbc4cdde400275dec292c78174a173b"
)
_SUCCESSOR_V3_FINGERPRINT_UNDER_V4 = (
    "3525db98cee81cdf674cf140e92c27f6830ae4b5f2deb016ff37275289dda60b"
)


def _compute_v3_fingerprint_excluding_close_state_trigger(conn: sqlite3.Connection) -> str:
    """v3's own owned-object fingerprint, recomputed over exactly the
    objects v3 still owns once `_CLOSE_STATE_TRIGGER_NAME` has been
    transferred to v4 -- `compute_owned_schema_fingerprint_v3` itself is
    left completely untouched (it still hashes v3's original full set,
    which now legitimately disagrees with `OWNED_SCHEMA_FINGERPRINT_V3`
    live once v4 has run, exactly as Phase 7B's own aggregate fingerprint
    legitimately disagrees with its pre-v3-transfer value)."""
    owned = sorted(
        (EXPECTED_NEW_TABLES_V3 | EXPECTED_ACTIVE_TRIGGERS_V3) - {_CLOSE_STATE_TRIGGER_NAME}
    )
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


_SUCCESSOR_PHASE7B_FINGERPRINT_V4 = (
    "7a9a40fa3074ab7ca7bc36db6181d1111ceaf27591991a8d22e9cfbc1d6d7fbb"
)


def _verify_v2_authority_under_v4(conn: sqlite3.Connection) -> None:
    """Independently re-verifies exactly what `_verify_v2_authority_under_
    v3` verifies, one further ownership-transfer layer down: Phase 7B's own
    `compute_owned_schema_fingerprint` enumerates `_CLOSE_STATE_TRIGGER_NAME`
    by name (not by transferred-ownership tracking), so v4's second
    transfer of that same trigger changes Phase 7B's live aggregate
    fingerprint a second time -- `_SUCCESSOR_PHASE7B_FINGERPRINT_V3` no
    longer agrees with it. This is a deliberate, minimal duplication of
    `_verify_v2_authority_under_v3`'s body (never a modification of that
    sealed v3 function or its own pinned constants) with only that one
    comparison's expected value changed to `_SUCCESSOR_PHASE7B_FINGERPRINT_
    V4`."""
    v1_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION,),
    ).fetchone()
    if (
        v1_row is None
        or v1_row["migration_checksum"] != MIGRATION_CHECKSUM
        or not (
            v1_row["schema_fingerprint"]
            == compute_owned_schema_fingerprint(conn)
            == _SUCCESSOR_TRIGGER_FINGERPRINT
        )
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v1 authority has drifted under v4")
    current_phase7b = phase7b_schema.compute_owned_schema_fingerprint(conn)
    if current_phase7b != _SUCCESSOR_PHASE7B_FINGERPRINT_V4:
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 v4 sanctioned Phase 7B aggregate fingerprint has drifted"
        )
    v5_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (phase7b_schema.MIGRATION_VERSION_V5,),
    ).fetchone()
    if v5_row is None:
        raise Phase8ExecutionSchemaV3PrerequisiteError("missing Phase 7B v5 ledger evidence")
    phase7b_schema._verify_v5_ledger_fingerprint_is_sanctioned_pre_v6_predecessor(v5_row)
    phase7b_schema._verify_v6_ledger_and_fingerprint(conn)
    for version, checksum, fingerprint_fn, source_fingerprint in zip(
        (
            phase7d_schema.MIGRATION_VERSION,
            phase7d_schema.MIGRATION_VERSION_V2,
            phase7d_schema.MIGRATION_VERSION_V3,
            phase7d_schema.MIGRATION_VERSION_V4,
            phase7d_schema.MIGRATION_VERSION_V5,
            phase7d_schema.MIGRATION_VERSION_V6,
            phase7d_schema.MIGRATION_VERSION_V7,
        ),
        (
            phase7d_schema.MIGRATION_CHECKSUM,
            phase7d_schema.MIGRATION_CHECKSUM_V2,
            phase7d_schema.MIGRATION_CHECKSUM_V3,
            phase7d_schema.MIGRATION_CHECKSUM_V4,
            phase7d_schema.MIGRATION_CHECKSUM_V5,
            phase7d_schema.MIGRATION_CHECKSUM_V6,
            phase7d_schema.MIGRATION_CHECKSUM_V7,
        ),
        (
            phase7d_schema.compute_owned_schema_fingerprint,
            phase7d_schema.compute_owned_schema_fingerprint_v2,
            phase7d_schema.compute_owned_schema_fingerprint_v3,
            phase7d_schema.compute_owned_schema_fingerprint_v4,
            phase7d_schema.compute_owned_schema_fingerprint_v5,
            phase7d_schema.compute_owned_schema_fingerprint_v6,
            phase7d_schema.compute_owned_schema_fingerprint_v7,
        ),
        _PHASE7D_SOURCE_FINGERPRINTS,
        strict=True,
    ):
        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (version,),
        ).fetchone()
        if (
            row is None
            or row["migration_checksum"] != checksum
            or not (row["schema_fingerprint"] == fingerprint_fn(conn) == source_fingerprint)
        ):
            raise Phase8ExecutionSchemaDriftError(
                f"Phase 7D predecessor {version!r} authority has drifted under v4"
            )
    for version, checksum, fingerprint_fn, source_pinned_fingerprint in (
        (
            phase7e_schema.MIGRATION_VERSION,
            phase7e_schema.MIGRATION_CHECKSUM,
            phase7e_schema.compute_owned_schema_fingerprint,
            _PHASE7E_V1_FINGERPRINT,
        ),
        (
            phase7e_schema.MIGRATION_VERSION_V2,
            phase7e_schema.MIGRATION_CHECKSUM_V2,
            phase7e_schema.compute_owned_schema_fingerprint_v2,
            _PHASE7E_V2_FINGERPRINT,
        ),
        (
            phase7e_schema.MIGRATION_VERSION_V3,
            phase7e_schema.MIGRATION_CHECKSUM_V3,
            phase7e_schema.compute_owned_schema_fingerprint_v3,
            _PHASE7E_V3_FINGERPRINT,
        ),
    ):
        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (version,),
        ).fetchone()
        if (
            row is None
            or row["migration_checksum"] != checksum
            or not (row["schema_fingerprint"] == fingerprint_fn(conn) == source_pinned_fingerprint)
        ):
            raise Phase8ExecutionSchemaDriftError(
                f"Phase 7E predecessor {version!r} authority has drifted under v4"
            )
    v2_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V2,),
    ).fetchone()
    live_v2 = compute_owned_schema_fingerprint_v2(conn)
    if (
        v2_row is None
        or v2_row["migration_checksum"] != MIGRATION_CHECKSUM_V2
        or not (v2_row["schema_fingerprint"] == live_v2 == OWNED_SCHEMA_FINGERPRINT_V2)
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v2 authority has drifted under v4")


def _verify_v3_authority_under_v4(conn: sqlite3.Connection) -> None:
    """Verify v3 (and its full v1/v2/Phase 7B/7D/7E predecessor chain)
    after v4's sanctioned ownership transfer of `_CLOSE_STATE_TRIGGER_NAME`
    changed v3's own live aggregate fingerprint (and, transitively, Phase
    7B's own) -- mirrors `_verify_v2_authority_under_v3`'s exact same
    pattern one layer up."""
    _verify_v2_authority_under_v4(conn)
    v3_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V3,),
    ).fetchone()
    if (
        v3_row is None
        or v3_row["migration_checksum"] != MIGRATION_CHECKSUM_V3
        or v3_row["schema_fingerprint"] != OWNED_SCHEMA_FINGERPRINT_V3
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v3 ledger authority has drifted under v4")
    live_v3_reduced = _compute_v3_fingerprint_excluding_close_state_trigger(conn)
    if live_v3_reduced != _SUCCESSOR_V3_FINGERPRINT_UNDER_V4:
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 v3's remaining owned trigger authority has drifted under v4's transfer"
        )
    close_state_row = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
        (_CLOSE_STATE_TRIGGER_NAME,),
    ).fetchone()
    close_state_material = (
        "" if close_state_row is None else f"{close_state_row['name']}:{close_state_row['sql']}"
    )
    live_close_state_fingerprint = hashlib.sha256(close_state_material.encode("utf-8")).hexdigest()
    if live_close_state_fingerprint != _SUCCESSOR_CLOSE_STATE_TRIGGER_FINGERPRINT_V4:
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 v4's sanctioned close-reservation state-transition trigger has drifted"
        )


def verify_v4_schema_authority(conn: sqlite3.Connection) -> None:
    """The one public, SELECT-only verification of Phase 8 execution v4's
    full schema-authority chain, mirroring `verify_v3_schema_authority`.
    Calls `_verify_v3_authority_under_v4` rather than `verify_v3_schema_
    authority` directly: v4's own sanctioned ownership transfer of
    `_CLOSE_STATE_TRIGGER_NAME` (finding 2) changed that trigger's live
    content, which `verify_v3_schema_authority` would otherwise (correctly)
    treat as drift."""
    _verify_v3_authority_under_v4(conn)
    v4_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V4,),
    ).fetchone()
    if v4_row is None or v4_row["migration_checksum"] != MIGRATION_CHECKSUM_V4:
        raise Phase8ExecutionSchemaDriftError(
            f"missing or invalid {MIGRATION_VERSION_V4!r} schema ledger evidence"
        )
    live_fingerprint = compute_owned_schema_fingerprint_v4(conn)
    if not (live_fingerprint == v4_row["schema_fingerprint"] == OWNED_SCHEMA_FINGERPRINT_V4):
        raise Phase8ExecutionSchemaDriftError(
            f"live {MIGRATION_VERSION_V4!r} schema fingerprint {live_fingerprint!r}, ledger "
            f"fingerprint {v4_row['schema_fingerprint']!r}, and the immutable source-pinned "
            f"fingerprint {OWNED_SCHEMA_FINGERPRINT_V4!r} do not all three agree"
        )


def migrate_phase8_execution_schema_v4(
    conn: sqlite3.Connection, *, fail_at: str | None = None, now: datetime | None = None
) -> str:
    """Idempotent Phase 8 execution schema v4 migration entry point.

    Requires `migrate_phase8_execution_schema_v3` (and its full v1/v2/Phase
    7B/Phase 7D/Phase 7E authority chain) to have already applied on this
    connection -- raises `Phase8ExecutionSchemaV4PrerequisiteError`/
    `Phase8ExecutionSchemaDriftError` fail-closed otherwise. Returns
    `"APPLIED"` the first time it runs, `"NOOP_ALREADY_APPLIED"` on every
    subsequent call. `now`/`fail_at` mirror v1/v2/v3's own injectable
    clock/failure seams. Adds no store, writer, or resolver -- only the
    schema authority a later `ProtectiveExitHandoffStore` packet reads and
    writes against.
    """
    applied_at = _require_utc(now if now is not None else datetime.now(UTC))
    register_phase8_execution_sql_functions(conn)

    missing = [t for t in _PREREQUISITE_TABLES_V4 if not _table_exists(conn, t)]
    if missing:
        raise Phase8ExecutionSchemaV4PrerequisiteError(
            f"missing prerequisite table(s) for {MIGRATION_VERSION_V4!r}: {missing!r}"
        )

    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V4,),
        ).fetchone()
        if existing is not None:
            verify_v4_schema_authority(conn)
            conn.execute("COMMIT")
            return "NOOP_ALREADY_APPLIED"
        try:
            verify_v3_schema_authority(conn)
        except Phase8ExecutionSchemaError as exc:
            raise Phase8ExecutionSchemaV4PrerequisiteError(
                f"migrate_phase8_execution_schema_v4 requires v3's full authority chain: {exc}"
            ) from exc

        owned_names = sorted(_NO_FIRST_APPLY_ADOPTION_CHECK_NAMES)
        placeholders = ",".join("?" * len(owned_names))
        preexisting = conn.execute(
            f"SELECT name FROM sqlite_master WHERE name IN ({placeholders})", owned_names
        ).fetchall()
        if preexisting:
            raise Phase8ExecutionSchemaDriftError(
                f"{MIGRATION_VERSION_V4!r}-owned object(s) "
                f"{sorted(r['name'] for r in preexisting)!r} already exist before this "
                "migration's first APPLY -- refusing to adopt a precreated object"
            )

        predecessor = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
            (_CLOSE_STATE_TRIGGER_NAME,),
        ).fetchone()
        predecessor_material = (
            "" if predecessor is None else f"{predecessor['name']}:{predecessor['sql']}"
        )
        predecessor_fingerprint = hashlib.sha256(predecessor_material.encode("utf-8")).hexdigest()
        if predecessor_fingerprint != _PREDECESSOR_CLOSE_STATE_TRIGGER_FINGERPRINT_V4:
            raise Phase8ExecutionSchemaPrerequisiteError(
                "unexpected close-reservation state-transition predecessor trigger fingerprint "
                f"{predecessor_fingerprint!r}"
            )
        conn.execute(DROP_CLOSE_STATE_TRANSITION_TRIGGER_DDL_V4)
        conn.execute(CLOSE_STATE_TRANSITION_TRIGGER_DDL_V4)
        if fail_at == "after_close_state_trigger":
            raise InjectedPhase8ExecutionMigrationFailure("after_close_state_trigger")

        for stmt in NEW_TABLE_DDL_V4:
            conn.execute(stmt)
        if fail_at == "after_table":
            raise InjectedPhase8ExecutionMigrationFailure("after_table")

        for stmt in TRIGGER_DDL_V4:
            conn.execute(stmt)
        if fail_at == "after_triggers":
            raise InjectedPhase8ExecutionMigrationFailure("after_triggers")

        for stmt in INDEX_DDL_V4:
            conn.execute(stmt)
        if fail_at == "after_indexes":
            raise InjectedPhase8ExecutionMigrationFailure("after_indexes")

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise RuntimeError(
                f"phase8 execution v4 migration produced FK violations: {violations}"
            )

        fingerprint = compute_owned_schema_fingerprint_v4(conn)
        if fingerprint != OWNED_SCHEMA_FINGERPRINT_V4:
            raise Phase8ExecutionSchemaDriftError(
                f"new {MIGRATION_VERSION_V4!r} fingerprint {fingerprint!r} does not match "
                "the source-pinned owned-schema fingerprint"
            )
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V4,
                MIGRATION_CHECKSUM_V4,
                fingerprint,
                _exact_epoch_microseconds(applied_at),
                "phase-8",
            ),
        )
        if fail_at == "after_ledger":
            raise InjectedPhase8ExecutionMigrationFailure("after_ledger")
        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise


# --- v5: standalone `executable_entry_protective_specs` (all-five entry
# protection, Task 1B). Complete, disjoint replacement writer for v2's own
# `executable_entry_specs`, which is frozen from all new writes but keeps its
# exact DDL/checksum/fingerprint untouched -- no FK/JOIN dependency on it
# anywhere below. Genuinely new, standalone table/triggers; touches no
# existing v1-v4 DDL, checksum, or fingerprint.

from tradebot.execution.admission.store import (  # noqa: E402
    _V6_OWNED_TABLE_NAME,
    _V6_OWNED_TRIGGER_NAMES,
    MIGRATION_VERSION_V6,
    OWNED_SCHEMA_FINGERPRINT_V6,
    UnsupportedMarketTypeForEntryExecutionError,
    compute_owned_schema_fingerprint_v6,
    resolve_entry_execution_terms,
)


def compute_protective_stop_limit_price_scaled(
    protective_stop_price_scaled: int, buffer_bps: int
) -> int:
    """Exact, deterministic Python-integer floor: floor(stop * (10_000 - buffer_bps) / 10_000).
    Pure integer arithmetic (`*`, `//`) on Python's arbitrary-precision int -- exact for every value
    in the schema's declared domain (protective_stop_price_scaled up to 4_503_599_627_370_495, i.e.
    2**52 - 1; the product with a bps factor up to 9_999 is ~4.5e19, far beyond SQLite's signed
    64-bit INTEGER range of ~9.22e18 -- this is why the SQL-side check cannot use naive INTEGER
    multiplication). Fail-closed (raises ValueError, never clamps) unless the result is strictly
    between 0 and protective_stop_price_scaled."""
    _require_positive_int("protective_stop_price_scaled", protective_stop_price_scaled)
    _require_positive_int("buffer_bps", buffer_bps)
    if buffer_bps >= 10_000:
        raise ValueError(f"buffer_bps must be strictly less than 10,000, got {buffer_bps!r}")
    limit = protective_stop_price_scaled * (10_000 - buffer_bps) // 10_000
    if not (0 < limit < protective_stop_price_scaled):
        raise ValueError(
            f"computed limit {limit!r} is not strictly between 0 and "
            f"protective_stop_price_scaled {protective_stop_price_scaled!r}"
        )
    return limit


class Phase8ExecutionSchemaConfigPolicyError(Phase8ExecutionSchemaError, ValueError):
    """Raised by `build_execution_policy_canonical_content` on a `config/settings.yaml` load
    failure -- fail-closed, never a silently-defaulted policy."""


EXECUTION_POLICY_HASH_SCHEMA_VERSION = 1
"""Bumped only if the canonical-content shape below changes; persisted per row
(config_policy_schema_version) so a historical row's hash can always be recomputed and
authenticated from its own persisted (buffer_bps, schema_version) pair, independent of live config
config/settings.yaml currently contains."""


def build_execution_policy_canonical_content_from_persisted(
    buffer_bps: int, schema_version: int
) -> tuple[str, str]:
    """The same (canonical_json, config_policy_hash) pair `build_execution_policy_canonical_content`
    returns, computed purely from a row's own already-persisted (policy_buffer_bps, schema_version)
    columns -- no config_dir, no I/O. Can never disagree with the live builder for a row minted
    under the same schema_version, because both build the identical canonical_json shape from the
    identical field set."""
    canonical_json = json.dumps(
        {
            "domain": "phase8_execution_policy",
            "schema_version": schema_version,
            "crypto_protective_stop_limit_buffer_bps": buffer_bps,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return canonical_json, _sqlite_sha256_hex(canonical_json)


def build_execution_policy_canonical_content(
    config_dir: Path = DEFAULT_CONFIG_DIR,
) -> tuple[str, int, str]:
    """Returns (canonical_json, buffer_bps, config_policy_hash) for the committed
    config/settings.yaml `execution:` section, at EXECUTION_POLICY_HASH_SCHEMA_VERSION. Raises
    Phase8ExecutionSchemaConfigPolicyError fail-closed on a config-load failure."""
    try:
        settings = load_settings(config_dir)
    except Exception as exc:  # noqa: BLE001 -- deliberately catches any config-load failure
        raise Phase8ExecutionSchemaConfigPolicyError(
            f"failed to load config/settings.yaml execution policy from {config_dir!r}: {exc!r}"
        ) from exc
    buffer_bps = settings.execution.crypto_protective_stop_limit_buffer_bps
    canonical_json, config_policy_hash = build_execution_policy_canonical_content_from_persisted(
        buffer_bps, EXECUTION_POLICY_HASH_SCHEMA_VERSION
    )
    return canonical_json, buffer_bps, config_policy_hash


def resolve_expected_entry_execution_terms(
    symbol: str, config_dir: Path = DEFAULT_CONFIG_DIR
) -> tuple[str, str, str]:
    """Thin re-export of `store.resolve_entry_execution_terms` -- the one committed
    `config/settings.yaml`-derived (entry_order_type, entry_time_in_force,
    protective_order_type) authority, owned in `store.py` (the lowest of the layers that need it)
    and re-exported here so callers of this module never need a second import."""
    return resolve_entry_execution_terms(symbol, config_dir=config_dir)


MIGRATION_VERSION_V5 = "phase_8_execution_v5"
_PROTECTIVE_ENTRY_SPEC_TABLE = "executable_entry_protective_specs"
_PROTECTIVE_ENTRY_SPEC_ID_PREFIX = "xep-"
_PROTECTIVE_ENTRY_TIME_IN_FORCE_VALUES: frozenset[str] = frozenset({"day", "gtc"})
_PROTECTIVE_ORDER_TYPE_VALUES: frozenset[str] = frozenset({"stop", "stop_limit"})

NEW_TABLE_DDL_V5: list[str] = [
    """
    CREATE TABLE IF NOT EXISTS executable_entry_protective_specs (
        spec_id TEXT PRIMARY KEY,
        trigger_key TEXT NOT NULL UNIQUE REFERENCES triggers(trigger_key),
        verdict_id TEXT NOT NULL UNIQUE REFERENCES admission_verdicts(verdict_id),
        verdict_hash TEXT NOT NULL CHECK (length(verdict_hash) = 64),
        entry_reservation_id TEXT NOT NULL UNIQUE
            REFERENCES entry_reservations(entry_reservation_id),
        contingent_authorization_id TEXT NOT NULL UNIQUE
            REFERENCES contingent_protective_authorizations(contingent_authorization_id),
        parent_client_order_id TEXT NOT NULL UNIQUE REFERENCES orders(client_order_id),
        canonical_identity TEXT NOT NULL,
        strategy_id TEXT NOT NULL,
        symbol TEXT NOT NULL,
        quantity_scale INTEGER NOT NULL CHECK (typeof(quantity_scale) = 'integer' AND quantity_scale BETWEEN 0 AND 8),
        price_scale INTEGER NOT NULL CHECK (typeof(price_scale) = 'integer' AND price_scale BETWEEN 0 AND 8),
        entry_quantity_scaled INTEGER NOT NULL CHECK (typeof(entry_quantity_scaled) = 'integer' AND entry_quantity_scaled BETWEEN 1 AND 4503599627370495),
        entry_limit_price_scaled INTEGER NOT NULL CHECK (typeof(entry_limit_price_scaled) = 'integer' AND entry_limit_price_scaled BETWEEN 1 AND 4503599627370495),
        protective_stop_price_scaled INTEGER NOT NULL CHECK (typeof(protective_stop_price_scaled) = 'integer' AND protective_stop_price_scaled BETWEEN 1 AND 4503599627370495),
        entry_time_in_force TEXT NOT NULL CHECK (entry_time_in_force IN ('day', 'gtc')),
        protective_order_type TEXT NOT NULL CHECK (protective_order_type IN ('stop', 'stop_limit')),
        protective_limit_price_scaled INTEGER CHECK (
            (protective_limit_price_scaled IS NULL AND protective_order_type = 'stop')
            OR (protective_order_type = 'stop_limit'
                AND typeof(protective_limit_price_scaled) = 'integer'
                AND protective_limit_price_scaled BETWEEN 1 AND 4503599627370495)
        ),
        policy_buffer_bps INTEGER NOT NULL
            CHECK (typeof(policy_buffer_bps) = 'integer' AND policy_buffer_bps BETWEEN 1 AND 9999),
        config_policy_schema_version INTEGER NOT NULL
            CHECK (typeof(config_policy_schema_version) = 'integer' AND config_policy_schema_version >= 1),
        config_policy_hash TEXT NOT NULL
            CHECK (length(config_policy_hash) = 64 AND config_policy_hash NOT GLOB '*[^0-9a-f]*'),
        canonical_json TEXT NOT NULL CHECK (json_valid(canonical_json)),
        spec_hash TEXT NOT NULL CHECK (length(spec_hash) = 64 AND spec_hash NOT GLOB '*[^0-9a-f]*'),
        created_at TEXT NOT NULL CHECK (is_canonical_utc_iso(created_at) = 1),
        CHECK (protective_stop_price_scaled < entry_limit_price_scaled),
        CHECK (protective_order_type = 'stop' OR protective_limit_price_scaled < protective_stop_price_scaled),
        CHECK (entry_time_in_force = 'day' OR protective_order_type = 'stop_limit')
    )
    """,  # noqa: E501
]

TRIGGER_DDL_V5: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_executable_entry_protective_specs_immutable_update
    BEFORE UPDATE ON executable_entry_protective_specs
    BEGIN
        SELECT RAISE(ABORT,
            'executable_entry_protective_specs is append-only: UPDATE is never permitted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_executable_entry_protective_specs_immutable_delete
    BEFORE DELETE ON executable_entry_protective_specs
    BEGIN
        SELECT RAISE(ABORT,
            'executable_entry_protective_specs is append-only: DELETE is never permitted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_executable_entry_protective_specs_relationship_shape
    BEFORE INSERT ON executable_entry_protective_specs
    WHEN NEW.spec_id != ('xep-' || NEW.trigger_key)
    OR NEW.canonical_json IS NOT json_object(
        'canonical_identity', NEW.canonical_identity,
        'config_policy_hash', NEW.config_policy_hash,
        'config_policy_schema_version', NEW.config_policy_schema_version,
        'contingent_authorization_id', NEW.contingent_authorization_id,
        'created_at', NEW.created_at,
        'entry_limit_price_scaled', NEW.entry_limit_price_scaled,
        'entry_quantity_scaled', NEW.entry_quantity_scaled,
        'entry_reservation_id', NEW.entry_reservation_id,
        'entry_time_in_force', NEW.entry_time_in_force,
        'parent_client_order_id', NEW.parent_client_order_id,
        'policy_buffer_bps', NEW.policy_buffer_bps,
        'price_scale', NEW.price_scale,
        'protective_limit_price_scaled', NEW.protective_limit_price_scaled,
        'protective_order_type', NEW.protective_order_type,
        'protective_stop_price_scaled', NEW.protective_stop_price_scaled,
        'quantity_scale', NEW.quantity_scale,
        'spec_id', NEW.spec_id,
        'strategy_id', NEW.strategy_id,
        'symbol', NEW.symbol,
        'trigger_key', NEW.trigger_key,
        'verdict_hash', NEW.verdict_hash,
        'verdict_id', NEW.verdict_id
    )
    OR NEW.spec_hash != sha256_hex(NEW.canonical_json)
    OR NOT EXISTS (
        SELECT 1 FROM entry_reservations
        WHERE entry_reservation_id = NEW.entry_reservation_id
          AND trigger_key = NEW.trigger_key
          AND strategy_id = NEW.strategy_id
          AND symbol = NEW.symbol
          AND quantity_scale = NEW.quantity_scale
          AND price_scale = NEW.price_scale
          AND original_quantity = NEW.entry_quantity_scaled
          AND max_limit_price = NEW.entry_limit_price_scaled
    ) OR NOT EXISTS (
        SELECT 1 FROM admission_verdicts
        WHERE verdict_id = NEW.verdict_id
          AND trigger_key = NEW.trigger_key
          AND verdict_hash = NEW.verdict_hash
          AND entry_reservation_id = NEW.entry_reservation_id
          AND contingent_authorization_id = NEW.contingent_authorization_id
          AND outcome = 'ADMITTED'
          AND candidate_symbol = NEW.symbol
          AND candidate_quantity_scaled = NEW.entry_quantity_scaled
          AND quantity_scale = NEW.quantity_scale
          AND price_scale = NEW.price_scale
    ) OR NOT EXISTS (
        SELECT 1 FROM contingent_protective_authorizations
        WHERE contingent_authorization_id = NEW.contingent_authorization_id
          AND entry_reservation_id = NEW.entry_reservation_id
          AND symbol = NEW.symbol
          AND strategy_id = NEW.strategy_id
          AND quantity_scale = NEW.quantity_scale
          AND authorized_quantity = NEW.entry_quantity_scaled
          AND parent_client_order_id = NEW.parent_client_order_id
          AND state = 'CLAIMED'
    ) OR NOT EXISTS (
        SELECT 1 FROM orders
        WHERE client_order_id = NEW.parent_client_order_id
          AND canonical_identity = NEW.canonical_identity
          AND strategy_id = NEW.strategy_id
          AND symbol = NEW.symbol
          AND side = 'buy'
          AND order_type = 'limit'
          AND time_in_force = NEW.entry_time_in_force
          AND status = 'pending_submit'
          AND quantity = CAST(NEW.entry_quantity_scaled AS REAL) / POW(10, NEW.quantity_scale)
          AND limit_price = CAST(NEW.entry_limit_price_scaled AS REAL) / POW(10, NEW.price_scale)
    )
    OR NEW.protective_order_type != phase8_expected_entry_protective_order_type_for_symbol(NEW.symbol)
    OR NEW.entry_time_in_force != phase8_expected_entry_time_in_force_for_symbol(NEW.symbol)
    OR NEW.policy_buffer_bps != phase8_expected_protective_limit_buffer_bps()
    OR NEW.config_policy_hash != phase8_expected_config_policy_hash()
    OR NEW.config_policy_schema_version != phase8_expected_config_policy_schema_version()
    OR (NEW.protective_order_type = 'stop_limit'
        AND NEW.protective_limit_price_scaled != phase8_compute_protective_stop_limit_price_scaled(
            NEW.protective_stop_price_scaled, NEW.policy_buffer_bps))
    BEGIN
        SELECT RAISE(ABORT,
            'executable_entry_protective_specs row does not match its referenced admission evidence');
    END
    """,  # noqa: E501
]

MIGRATION_CHECKSUM_V5: str = hashlib.sha256(
    "\n".join(NEW_TABLE_DDL_V5 + TRIGGER_DDL_V5).encode("utf-8")
).hexdigest()

EXPECTED_NEW_TABLES_V5: set[str] = {_PROTECTIVE_ENTRY_SPEC_TABLE}
EXPECTED_ACTIVE_TRIGGERS_V5: set[str] = {
    "trg_executable_entry_protective_specs_immutable_update",
    "trg_executable_entry_protective_specs_immutable_delete",
    "trg_executable_entry_protective_specs_relationship_shape",
}
_NO_FIRST_APPLY_ADOPTION_CHECK_NAMES_V5: set[str] = (
    EXPECTED_NEW_TABLES_V5 | EXPECTED_ACTIVE_TRIGGERS_V5
)
OWNED_SCHEMA_FINGERPRINT_V5 = "80ea7ce17e6f072d16200a2a3d3fe06c6f7d4c7e8136268b644cf0b64fbc0c6d"


class Phase8ExecutionSchemaV5PrerequisiteError(Phase8ExecutionSchemaError):
    """Raised when `migrate_phase8_execution_schema_v5` runs before v4's full authority chain
    has already applied on this connection."""


def build_executable_entry_protective_spec_id(trigger_key: str) -> str:
    """Deterministic identity for the one `executable_entry_protective_specs` row an admitted
    trigger mints -- keyed by `trigger_key` alone, matching that column's own `UNIQUE(trigger_key)`
    constraint. A fresh, disjoint id derivation from v2's own `'xes-'` scheme."""
    _require_no_delimiter("trigger_key", trigger_key)
    return f"{_PROTECTIVE_ENTRY_SPEC_ID_PREFIX}{trigger_key}"


def build_executable_entry_protective_spec_canonical_content(
    *,
    spec_id: str,
    trigger_key: str,
    verdict_id: str,
    verdict_hash: str,
    entry_reservation_id: str,
    contingent_authorization_id: str,
    parent_client_order_id: str,
    canonical_identity: str,
    strategy_id: str,
    symbol: str,
    quantity_scale: int,
    price_scale: int,
    entry_quantity_scaled: int,
    entry_limit_price_scaled: int,
    protective_stop_price_scaled: int,
    entry_time_in_force: str,
    protective_order_type: str,
    protective_limit_price_scaled: int | None,
    policy_buffer_bps: int,
    config_policy_schema_version: int,
    config_policy_hash: str,
    created_at: str,
) -> tuple[str, str]:
    """Pure canonical-JSON + SHA-256 content binding for one executable entry-and-protective
    submission specification. Returns `(canonical_json, spec_hash)`. No I/O, no SQLite -- every
    value is exactly what the caller passes in, never reconstructed later."""
    for name, value in (
        ("spec_id", spec_id),
        ("trigger_key", trigger_key),
        ("verdict_id", verdict_id),
        ("entry_reservation_id", entry_reservation_id),
        ("contingent_authorization_id", contingent_authorization_id),
        ("parent_client_order_id", parent_client_order_id),
        ("strategy_id", strategy_id),
        ("symbol", symbol),
    ):
        _require_no_delimiter(name, value)
    _require_text("canonical_identity", canonical_identity)
    _require_canonical_utc_iso("created_at", created_at)
    if spec_id != build_executable_entry_protective_spec_id(trigger_key):
        raise ValueError("spec_id must match the deterministic trigger-derived identity")
    for name, value in (("verdict_hash", verdict_hash), ("config_policy_hash", config_policy_hash)):
        if (
            type(value) is not str
            or len(value) != 64
            or any(char not in "0123456789abcdef" for char in value)
        ):
            raise ValueError(f"{name} must be a 64-character hex digest, got {value!r}")
    if entry_time_in_force not in _PROTECTIVE_ENTRY_TIME_IN_FORCE_VALUES:
        allowed_time_in_force = sorted(_PROTECTIVE_ENTRY_TIME_IN_FORCE_VALUES)
        raise ValueError(
            f"entry_time_in_force must be one of {allowed_time_in_force!r}, "
            f"got {entry_time_in_force!r}"
        )
    if protective_order_type not in _PROTECTIVE_ORDER_TYPE_VALUES:
        raise ValueError(
            f"protective_order_type must be one of {sorted(_PROTECTIVE_ORDER_TYPE_VALUES)!r}, "
            f"got {protective_order_type!r}"
        )
    if entry_time_in_force != "day" and protective_order_type != "stop_limit":
        raise ValueError(
            "protective_order_type must be 'stop_limit' whenever entry_time_in_force is not 'day'"
        )
    _require_scale("quantity_scale", quantity_scale)
    _require_scale("price_scale", price_scale)
    _require_positive_int("entry_quantity_scaled", entry_quantity_scaled)
    _require_positive_int("entry_limit_price_scaled", entry_limit_price_scaled)
    _require_positive_int("protective_stop_price_scaled", protective_stop_price_scaled)
    for name, value in (
        ("entry_quantity_scaled", entry_quantity_scaled),
        ("entry_limit_price_scaled", entry_limit_price_scaled),
        ("protective_stop_price_scaled", protective_stop_price_scaled),
    ):
        if value > _MAX_INJECTIVE_SCALED_REAL_INTEGER:
            raise ValueError(f"{name} exceeds injective SQLite REAL scaling limit")
    if protective_stop_price_scaled >= entry_limit_price_scaled:
        raise ValueError(
            "protective_stop_price_scaled must be strictly less than entry_limit_price_scaled, "
            f"got {protective_stop_price_scaled!r} >= {entry_limit_price_scaled!r}"
        )
    if protective_order_type == "stop":
        if protective_limit_price_scaled is not None:
            raise ValueError(
                "protective_limit_price_scaled must be None when protective_order_type is 'stop'"
            )
    else:
        if protective_limit_price_scaled is None:
            raise ValueError(
                "protective_limit_price_scaled is required when protective_order_type is "
                "'stop_limit'"
            )
        _require_positive_int("protective_limit_price_scaled", protective_limit_price_scaled)
        if protective_limit_price_scaled > _MAX_INJECTIVE_SCALED_REAL_INTEGER:
            raise ValueError(
                "protective_limit_price_scaled exceeds injective SQLite REAL scaling limit"
            )
        if protective_limit_price_scaled >= protective_stop_price_scaled:
            raise ValueError(
                "protective_limit_price_scaled must be strictly less than "
                f"protective_stop_price_scaled, got {protective_limit_price_scaled!r} >= "
                f"{protective_stop_price_scaled!r}"
            )
    _require_positive_int("policy_buffer_bps", policy_buffer_bps)
    if policy_buffer_bps >= 10_000:
        raise ValueError(
            f"policy_buffer_bps must be strictly less than 10,000, got {policy_buffer_bps!r}"
        )
    _require_positive_int("config_policy_schema_version", config_policy_schema_version)

    payload = {
        "spec_id": spec_id,
        "trigger_key": trigger_key,
        "verdict_id": verdict_id,
        "verdict_hash": verdict_hash,
        "entry_reservation_id": entry_reservation_id,
        "contingent_authorization_id": contingent_authorization_id,
        "parent_client_order_id": parent_client_order_id,
        "canonical_identity": canonical_identity,
        "strategy_id": strategy_id,
        "symbol": symbol,
        "quantity_scale": quantity_scale,
        "price_scale": price_scale,
        "entry_quantity_scaled": entry_quantity_scaled,
        "entry_limit_price_scaled": entry_limit_price_scaled,
        "protective_stop_price_scaled": protective_stop_price_scaled,
        "entry_time_in_force": entry_time_in_force,
        "protective_order_type": protective_order_type,
        "protective_limit_price_scaled": protective_limit_price_scaled,
        "policy_buffer_bps": policy_buffer_bps,
        "config_policy_schema_version": config_policy_schema_version,
        "config_policy_hash": config_policy_hash,
        "created_at": created_at,
    }
    canonical_json = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    spec_hash = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    return canonical_json, spec_hash


_EXPECTED_ENTRY_TIME_IN_FORCE_FUNCTION = "phase8_expected_entry_time_in_force_for_symbol"
_EXPECTED_ENTRY_PROTECTIVE_ORDER_TYPE_FUNCTION = (
    "phase8_expected_entry_protective_order_type_for_symbol"
)
_EXPECTED_PROTECTIVE_LIMIT_BUFFER_BPS_FUNCTION = "phase8_expected_protective_limit_buffer_bps"
_EXPECTED_CONFIG_POLICY_HASH_FUNCTION = "phase8_expected_config_policy_hash"
_EXPECTED_CONFIG_POLICY_SCHEMA_VERSION_FUNCTION = "phase8_expected_config_policy_schema_version"
_COMPUTE_PROTECTIVE_STOP_LIMIT_PRICE_SCALED_FUNCTION = (
    "phase8_compute_protective_stop_limit_price_scaled"
)


def _resolve_entry_execution_terms_maps(
    config_dir: Path = DEFAULT_CONFIG_DIR,
) -> tuple[dict[str, str], dict[str, str]]:
    """Builds the `{symbol: entry_time_in_force}` and `{symbol: protective_order_type}` maps used
    to close `register_phase8_execution_sql_functions`'s two entry-shape UDFs over the committed
    `config/settings.yaml`, resolved once per configured symbol via `resolve_entry_execution_terms`
    (`store.py`'s own market-type authority) -- never a caller-supplied override. Propagates
    `UnsupportedMarketTypeForEntryExecutionError` fail-closed on any config-load failure, duplicated
    symbol, or unsupported `market_type`."""
    try:
        settings = load_settings(config_dir)
    except Exception as exc:  # noqa: BLE001 -- deliberately catches any config-load failure
        raise UnsupportedMarketTypeForEntryExecutionError(
            f"failed to load config/settings.yaml from {config_dir!r}: {exc!r}"
        ) from exc
    entry_time_in_force_map: dict[str, str] = {}
    protective_order_type_map: dict[str, str] = {}
    for entry in settings.symbols:
        _, entry_time_in_force, protective_order_type = resolve_entry_execution_terms(
            entry.symbol, config_dir=config_dir
        )
        entry_time_in_force_map[entry.symbol] = entry_time_in_force
        protective_order_type_map[entry.symbol] = protective_order_type
    return entry_time_in_force_map, protective_order_type_map


def _make_sqlite_expected_entry_time_in_force_for_symbol(symbol_map: dict[str, str]):
    """Mirrors `_make_sqlite_expected_time_in_force_for_symbol`'s existing closure-over-a-
    precomputed-map pattern exactly, just under a new name and a new source authority
    (`resolve_entry_execution_terms`, not `_MARKET_TYPE_TO_TARGET_TIME_IN_FORCE`)."""

    def _expected_entry_time_in_force_for_symbol(symbol: object) -> str | None:
        if type(symbol) is not str:
            return None
        return symbol_map.get(symbol)

    return _expected_entry_time_in_force_for_symbol


def _make_sqlite_expected_entry_protective_order_type_for_symbol(symbol_map: dict[str, str]):
    """Same closure pattern as `_make_sqlite_expected_entry_time_in_force_for_symbol`, for the
    entry's own protective-order-type authority."""

    def _expected_entry_protective_order_type_for_symbol(symbol: object) -> str | None:
        if type(symbol) is not str:
            return None
        return symbol_map.get(symbol)

    return _expected_entry_protective_order_type_for_symbol


def compute_owned_schema_fingerprint_v5(conn: sqlite3.Connection) -> str:
    """Hashes only v5's own owned table/triggers -- disjoint from every object v1-v4's own
    fingerprint functions hash -- mirroring `compute_owned_schema_fingerprint_v2`'s exact
    enumerated-object convention."""
    owned = sorted(EXPECTED_NEW_TABLES_V5 | EXPECTED_ACTIVE_TRIGGERS_V5)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def verify_v5_schema_authority(conn: sqlite3.Connection) -> None:
    """The one public, SELECT-only verification of Phase 8 execution v5's full schema-authority
    chain, mirroring `verify_v2_schema_authority`/`verify_v4_schema_authority`. Chains through
    `verify_v4_schema_authority` first, then v5's own ledger checksum plus a three-way comparison
    of its live fingerprint, its recorded ledger fingerprint, and the immutable source-pinned
    `OWNED_SCHEMA_FINGERPRINT_V5` -- never executes DDL/DML."""
    verify_v4_schema_authority(conn)
    v5_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V5,),
    ).fetchone()
    if v5_row is None:
        raise Phase8ExecutionSchemaV5PrerequisiteError(
            f"missing {MIGRATION_VERSION_V5!r} ledger evidence"
        )
    if v5_row["migration_checksum"] != MIGRATION_CHECKSUM_V5:
        raise Phase8ExecutionSchemaDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V5!r} has checksum "
            f"{v5_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V5!r}"
        )
    live_fingerprint = compute_owned_schema_fingerprint_v5(conn)
    if not (live_fingerprint == v5_row["schema_fingerprint"] == OWNED_SCHEMA_FINGERPRINT_V5):
        raise Phase8ExecutionSchemaDriftError(
            f"live {MIGRATION_VERSION_V5!r} schema fingerprint {live_fingerprint!r}, ledger "
            f"fingerprint {v5_row['schema_fingerprint']!r}, and the immutable source-pinned "
            f"fingerprint {OWNED_SCHEMA_FINGERPRINT_V5!r} do not all three agree"
        )


def migrate_phase8_execution_schema_v5(
    conn: sqlite3.Connection,
    *,
    config_dir: Path = DEFAULT_CONFIG_DIR,
    fail_at: str | None = None,
    now: datetime | None = None,
) -> str:
    """Idempotent Phase 8 execution schema v5 migration entry point.

    Requires `migrate_phase8_execution_schema_v4` (and its full v1/v2/v3/Phase 7B/Phase 7D/Phase
    7E authority chain) to have already applied on this connection -- raises
    `Phase8ExecutionSchemaV5PrerequisiteError`/`Phase8ExecutionSchemaDriftError` fail-closed
    otherwise. Returns `"APPLIED"` the first time it runs, `"NOOP_ALREADY_APPLIED"` on every
    subsequent call. `now`/`fail_at` mirror v1-v4's own injectable clock/failure seams. `config_dir`
    (defaults to the committed `config/settings.yaml` directory) is threaded into
    `register_phase8_execution_sql_functions`, which this migration's own trigger authority
    depends on (`resolve_entry_execution_terms`) -- registered unconditionally on every call
    (APPLY, NOOP, and any later runtime connection), never skipped on the NOOP branch.
    """
    applied_at = _require_utc(now if now is not None else datetime.now(UTC))
    register_phase8_execution_sql_functions(conn, config_dir=config_dir)

    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V5,),
        ).fetchone()
        if existing is not None:
            verify_v5_schema_authority(conn)
            conn.execute("COMMIT")
            return "NOOP_ALREADY_APPLIED"
        try:
            verify_v4_schema_authority(conn)
        except Phase8ExecutionSchemaError as exc:
            raise Phase8ExecutionSchemaV5PrerequisiteError(
                f"migrate_phase8_execution_schema_v5 requires v4's full authority chain: {exc}"
            ) from exc

        owned_names = sorted(_NO_FIRST_APPLY_ADOPTION_CHECK_NAMES_V5)
        placeholders = ",".join("?" * len(owned_names))
        preexisting = conn.execute(
            f"SELECT name FROM sqlite_master WHERE name IN ({placeholders})", owned_names
        ).fetchall()
        if preexisting:
            raise Phase8ExecutionSchemaDriftError(
                f"{MIGRATION_VERSION_V5!r}-owned object(s) "
                f"{sorted(r['name'] for r in preexisting)!r} already exist before this "
                "migration's first APPLY -- refusing to adopt a precreated object"
            )

        for stmt in NEW_TABLE_DDL_V5:
            conn.execute(stmt)
        if fail_at == "after_table":
            raise InjectedPhase8ExecutionMigrationFailure("after_table")

        for stmt in TRIGGER_DDL_V5:
            conn.execute(stmt)
        if fail_at == "after_triggers":
            raise InjectedPhase8ExecutionMigrationFailure("after_triggers")

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise RuntimeError(
                f"phase8 execution v5 migration produced FK violations: {violations}"
            )

        fingerprint = compute_owned_schema_fingerprint_v5(conn)
        if fingerprint != OWNED_SCHEMA_FINGERPRINT_V5:
            raise Phase8ExecutionSchemaDriftError(
                f"new {MIGRATION_VERSION_V5!r} fingerprint {fingerprint!r} does not match "
                "the source-pinned owned-schema fingerprint"
            )
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V5,
                MIGRATION_CHECKSUM_V5,
                fingerprint,
                _exact_epoch_microseconds(applied_at),
                "phase-8",
            ),
        )
        if fail_at == "after_ledger":
            raise InjectedPhase8ExecutionMigrationFailure("after_ledger")
        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise


# --- v6: minimal native-SQL companion `oto_expected_child_protective_limits`
# (all-five entry protection, Task 1C). Phase 7-owned `oto_expected_children`
# (schema.py:289-303, sealed) is never ALTERed or rewritten. This table is
# owned by Phase 8's own ledgered migration system; its owned-object name
# constants and fingerprint function are owned by store.py (the lowest of
# the three layers that need them) and imported at this module's top --
# see the `from tradebot.execution.admission.store import (...)` block
# above. Exactly four columns -- no canonical_json/content_hash/created_at:
# every fact this table carries is already re-derivable at read time by
# rejoining the immutable oto_expected_children row and the immutable v5
# row its parent_client_order_id FK points at (design Section 4, Finding
# F1/F2 fix).

NEW_TABLE_DDL_V6: list[str] = [
    """
    CREATE TABLE IF NOT EXISTS oto_expected_child_protective_limits (
        expected_child_spec_id TEXT PRIMARY KEY
            REFERENCES oto_expected_children(expected_child_spec_id),
        parent_client_order_id TEXT NOT NULL UNIQUE
            REFERENCES executable_entry_protective_specs(parent_client_order_id),
        protective_order_type TEXT NOT NULL CHECK (protective_order_type IN ('stop', 'stop_limit')),
        limit_price INTEGER CHECK (
            (limit_price IS NULL AND protective_order_type = 'stop')
            OR (protective_order_type = 'stop_limit'
                AND typeof(limit_price) = 'integer' AND limit_price BETWEEN 1 AND 4503599627370495)
        )
    )
    """,  # noqa: E501
]

TRIGGER_DDL_V6: list[str] = [
    """
    CREATE TRIGGER IF NOT EXISTS trg_oto_expected_child_protective_limits_immutable_update
    BEFORE UPDATE ON oto_expected_child_protective_limits
    BEGIN
        SELECT RAISE(ABORT,
            'oto_expected_child_protective_limits is append-only: UPDATE is never permitted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_oto_expected_child_protective_limits_immutable_delete
    BEFORE DELETE ON oto_expected_child_protective_limits
    BEGIN
        SELECT RAISE(ABORT,
            'oto_expected_child_protective_limits is append-only: DELETE is never permitted');
    END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS trg_oto_expected_child_protective_limits_relationship_shape
    BEFORE INSERT ON oto_expected_child_protective_limits
    WHEN NOT EXISTS (
        SELECT 1
        FROM oto_expected_children oec
        JOIN executable_entry_protective_specs xep
          ON xep.parent_client_order_id = NEW.parent_client_order_id
        WHERE oec.expected_child_spec_id = NEW.expected_child_spec_id
          AND oec.parent_client_order_id = NEW.parent_client_order_id
          AND oec.contingent_authorization_id = xep.contingent_authorization_id
          AND oec.symbol = xep.symbol
          AND oec.order_type = NEW.protective_order_type
          AND xep.protective_order_type = NEW.protective_order_type
          AND xep.protective_limit_price_scaled IS NEW.limit_price
          AND oec.price_scale = xep.price_scale
          AND oec.side = 'sell'
          AND oec.max_quantity = xep.entry_quantity_scaled
          AND oec.quantity_scale = xep.quantity_scale
          AND oec.stop_price = xep.protective_stop_price_scaled
          AND oec.time_in_force = xep.entry_time_in_force
          AND (
              NEW.protective_order_type != 'stop_limit'
              OR NEW.limit_price < oec.stop_price
          )
    )
    BEGIN
        SELECT RAISE(ABORT,
            'oto_expected_child_protective_limits: NEW row does not bind to the required OEC/v5 relationship shape');
    END
    """,  # noqa: E501
]

MIGRATION_CHECKSUM_V6: str = hashlib.sha256(
    "\n".join(NEW_TABLE_DDL_V6 + TRIGGER_DDL_V6).encode("utf-8")
).hexdigest()

_NO_FIRST_APPLY_ADOPTION_CHECK_NAMES_V6: set[str] = {
    _V6_OWNED_TABLE_NAME,
    *_V6_OWNED_TRIGGER_NAMES,
}


class Phase8ExecutionSchemaV6PrerequisiteError(Phase8ExecutionSchemaError):
    """Raised when `migrate_phase8_execution_schema_v6` runs before v5's full authority chain
    has already applied on this connection."""


def verify_v6_schema_authority(conn: sqlite3.Connection) -> None:
    """The one public, SELECT-only verification of Phase 8 execution v6's full schema-authority
    chain, mirroring `verify_v5_schema_authority`. Chains through `verify_v5_schema_authority`
    first, then v6's own ledger checksum plus a three-way comparison of its live fingerprint
    (`store.compute_owned_schema_fingerprint_v6`), its recorded ledger fingerprint, and the
    immutable source-pinned `store.OWNED_SCHEMA_FINGERPRINT_V6` -- never executes DDL/DML."""
    verify_v5_schema_authority(conn)
    v6_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V6,),
    ).fetchone()
    if v6_row is None:
        raise Phase8ExecutionSchemaV6PrerequisiteError(
            f"missing {MIGRATION_VERSION_V6!r} ledger evidence"
        )
    if v6_row["migration_checksum"] != MIGRATION_CHECKSUM_V6:
        raise Phase8ExecutionSchemaDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V6!r} has checksum "
            f"{v6_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V6!r}"
        )
    live_fingerprint = compute_owned_schema_fingerprint_v6(conn)
    if not (live_fingerprint == v6_row["schema_fingerprint"] == OWNED_SCHEMA_FINGERPRINT_V6):
        raise Phase8ExecutionSchemaDriftError(
            f"live {MIGRATION_VERSION_V6!r} schema fingerprint {live_fingerprint!r}, ledger "
            f"fingerprint {v6_row['schema_fingerprint']!r}, and the immutable source-pinned "
            f"fingerprint {OWNED_SCHEMA_FINGERPRINT_V6!r} do not all three agree"
        )


def migrate_phase8_execution_schema_v6(
    conn: sqlite3.Connection,
    *,
    config_dir: Path = DEFAULT_CONFIG_DIR,
    fail_at: str | None = None,
    now: datetime | None = None,
) -> str:
    """Idempotent Phase 8 execution schema v6 migration entry point.

    Requires `migrate_phase8_execution_schema_v5` (and its full v1-v4/Phase 7B/Phase 7D/Phase 7E
    authority chain) to have already applied on this connection -- raises
    `Phase8ExecutionSchemaV6PrerequisiteError`/`Phase8ExecutionSchemaDriftError` fail-closed
    otherwise. Returns `"APPLIED"` the first time it runs, `"NOOP_ALREADY_APPLIED"` on every
    subsequent call. `now`/`fail_at` mirror v1-v5's own injectable clock/failure seams.
    `config_dir` is threaded into `register_phase8_execution_sql_functions`, registered
    unconditionally on every call even though v6's own DDL needs no UDF itself -- mirroring v5's
    same unconditional registration.
    """
    applied_at = _require_utc(now if now is not None else datetime.now(UTC))
    register_phase8_execution_sql_functions(conn, config_dir=config_dir)

    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V6,),
        ).fetchone()
        if existing is not None:
            verify_v6_schema_authority(conn)
            conn.execute("COMMIT")
            return "NOOP_ALREADY_APPLIED"
        try:
            verify_v5_schema_authority(conn)
        except Phase8ExecutionSchemaError as exc:
            raise Phase8ExecutionSchemaV6PrerequisiteError(
                f"migrate_phase8_execution_schema_v6 requires v5's full authority chain: {exc}"
            ) from exc

        owned_names = sorted(_NO_FIRST_APPLY_ADOPTION_CHECK_NAMES_V6)
        placeholders = ",".join("?" * len(owned_names))
        preexisting = conn.execute(
            f"SELECT name FROM sqlite_master WHERE name IN ({placeholders})", owned_names
        ).fetchall()
        if preexisting:
            raise Phase8ExecutionSchemaDriftError(
                f"{MIGRATION_VERSION_V6!r}-owned object(s) "
                f"{sorted(r['name'] for r in preexisting)!r} already exist before this "
                "migration's first APPLY -- refusing to adopt a precreated object"
            )

        for stmt in NEW_TABLE_DDL_V6:
            conn.execute(stmt)
        if fail_at == "after_table":
            raise InjectedPhase8ExecutionMigrationFailure("after_table")

        for stmt in TRIGGER_DDL_V6:
            conn.execute(stmt)
        if fail_at == "after_triggers":
            raise InjectedPhase8ExecutionMigrationFailure("after_triggers")

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise RuntimeError(
                f"phase8 execution v6 migration produced FK violations: {violations}"
            )

        fingerprint = compute_owned_schema_fingerprint_v6(conn)
        if fingerprint != OWNED_SCHEMA_FINGERPRINT_V6:
            raise Phase8ExecutionSchemaDriftError(
                f"new {MIGRATION_VERSION_V6!r} fingerprint {fingerprint!r} does not match "
                "the source-pinned owned-schema fingerprint"
            )
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V6,
                MIGRATION_CHECKSUM_V6,
                fingerprint,
                _exact_epoch_microseconds(applied_at),
                "phase-8",
            ),
        )
        if fail_at == "after_ledger":
            raise InjectedPhase8ExecutionMigrationFailure("after_ledger")
        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise


# --- v7: sanctioned drop/replace successor of v4's own
# `trg_protective_exit_handoffs_outcome_transition` (Task 5C3 terminal
# outcome resolution). Mirrors the same ownership-transfer convention v1
# already uses for Phase 7B's event-time trigger and v4 already uses for
# `_CLOSE_STATE_TRIGGER_NAME` (v3 -> v4): one trigger is dropped and
# recreated under an identical name, its predecessor/successor fingerprints
# are source-pinned, and the owning aggregate (`compute_owned_schema_
# fingerprint_v4`, which enumerates this trigger by name) legitimately
# disagrees with `OWNED_SCHEMA_FINGERPRINT_V4` once this migration applies
# -- `_verify_v6_authority_under_v7` is the one place that correctly
# re-verifies v4 (and its full v1-v3/Phase 7B/7D/7E predecessor chain)
# against the new sanctioned aggregate, mirroring `_verify_v2_authority_
# under_v3`/`_verify_v3_authority_under_v4`'s exact same pattern one layer
# further down the chain. No sealed v1-v6 DDL, checksum, or fingerprint is
# edited; v5/v6's own owned objects are untouched and disjoint from this
# trigger.
#
# The only behavioral change: the reconciliation JSON an ABORTED outcome
# carries may now truthfully name the handoff's own still-`pending_submit`
# replacement order (a genuine race where the local replacement order was
# already minted before the handler observed `REJECTED_NO_CHANGE`), in
# addition to the original NULL/NULL claim -- never a partial claim, a
# claim naming a different order, or a claim asserting any status other
# than `pending_submit`. See `_typed_reconciliation_authority_clause`'s own
# `allow_pending_replacement_in_aborted` parameter above, which this is the
# only caller of with that flag set `True`.

MIGRATION_VERSION_V7 = "phase_8_execution_v7"
_OUTCOME_TRANSITION_TRIGGER_NAME = "trg_protective_exit_handoffs_outcome_transition"

DROP_OUTCOME_TRANSITION_TRIGGER_DDL_V7 = f"DROP TRIGGER {_OUTCOME_TRANSITION_TRIGGER_NAME}"

OUTCOME_TRANSITION_TRIGGER_DDL_V7 = f"""
CREATE TRIGGER {_OUTCOME_TRANSITION_TRIGGER_NAME}
BEFORE UPDATE ON protective_exit_handoffs
WHEN OLD.state != 'AMBIGUOUS' AND NOT (
    OLD.state = 'PREPARED'
    AND NEW.state IN ('CONFIRMED', 'ABORTED', 'FILLED_INSTEAD', 'AMBIGUOUS')
    AND NEW.handoff_id = OLD.handoff_id
    AND NEW.strategy_exit_close_reservation_id = OLD.strategy_exit_close_reservation_id
    AND NEW.superseded_close_reservation_id = OLD.superseded_close_reservation_id
    AND NEW.protective_stop_id = OLD.protective_stop_id
    AND NEW.position_episode_id = OLD.position_episode_id
    AND NEW.parent_entry_client_order_id = OLD.parent_entry_client_order_id
    AND NEW.strategy_id = OLD.strategy_id
    AND NEW.symbol = OLD.symbol
    AND NEW.quantity_scale = OLD.quantity_scale
    AND NEW.price_scale = OLD.price_scale
    AND NEW.replacement_quantity_scaled = OLD.replacement_quantity_scaled
    AND NEW.target_client_order_id = OLD.target_client_order_id
    AND NEW.target_broker_order_id = OLD.target_broker_order_id
    AND NEW.target_order_type = OLD.target_order_type
    AND NEW.target_time_in_force = OLD.target_time_in_force
    AND NEW.target_stop_price_scaled = OLD.target_stop_price_scaled
    AND NEW.target_limit_price_scaled IS OLD.target_limit_price_scaled
    AND NEW.replacement_client_order_id = OLD.replacement_client_order_id
    AND NEW.prepared_at = OLD.prepared_at
    AND NEW.canonical_json = OLD.canonical_json
    AND NEW.content_hash = OLD.content_hash
    AND NEW.ambiguity_reconciled_at IS NULL
    AND NEW.ambiguity_reconciliation_json IS NULL
    AND NEW.resolved_at IS NOT NULL
    AND NEW.resolved_at > OLD.prepared_at
    AND {_typed_reconciliation_authority_clause(
        "NEW.reconciliation_json", allow_pending_replacement_in_aborted=True
    )}
)
BEGIN
    SELECT RAISE(ABORT, 'illegal protective_exit_handoffs state transition or mutation');
END
"""  # noqa: E501

MIGRATION_CHECKSUM_V7: str = hashlib.sha256(
    (DROP_OUTCOME_TRANSITION_TRIGGER_DDL_V7 + "\n" + OUTCOME_TRANSITION_TRIGGER_DDL_V7).encode(
        "utf-8"
    )
).hexdigest()

# Source-pinned predecessor/successor fingerprints, computed once from the
# live schema and pinned here, mirroring every other such constant in this
# module (`_PREDECESSOR_CLOSE_STATE_TRIGGER_FINGERPRINT_V4`/
# `_SUCCESSOR_CLOSE_STATE_TRIGGER_FINGERPRINT_V4`/
# `_SUCCESSOR_V3_FINGERPRINT_UNDER_V4` above).
_PREDECESSOR_OUTCOME_TRANSITION_TRIGGER_FINGERPRINT_V7 = (
    "72dbd0e5c36688617aaa080486426646993a9a172c0af4565b83317abebae1d2"
)
OWNED_SCHEMA_FINGERPRINT_V7 = "f2023a31977a304d0fd31e2d92cbe609cffee14b1af563f2c7c29d7827b0ebe9"
_SUCCESSOR_V4_FINGERPRINT_UNDER_V7 = (
    "ebcdb928d2b46d4e0f2855bee14218d39732a845d725cd3cd7e4adab314799b6"
)


class Phase8ExecutionSchemaV7PrerequisiteError(Phase8ExecutionSchemaError):
    """Raised when `migrate_phase8_execution_schema_v7` runs before v6's full authority chain
    has already applied on this connection."""


def compute_owned_schema_fingerprint_v7(conn: sqlite3.Connection) -> str:
    """Hashes only v7's own owned object -- the single successor trigger, mirroring v1's own
    `compute_owned_schema_fingerprint` (a single-object aggregate, unlike v3-v6's multi-object
    `sqlite_master`-driven convention)."""
    row = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
        (_OUTCOME_TRANSITION_TRIGGER_NAME,),
    ).fetchone()
    material = "" if row is None else f"{row['name']}:{row['sql']}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def _verify_v6_authority_under_v7(conn: sqlite3.Connection) -> None:
    """Verify v4 (and its full v1-v3/Phase 7B/7D/7E predecessor chain), v5, and v6 after v7's
    sanctioned ownership transfer of `_OUTCOME_TRANSITION_TRIGGER_NAME` changed v4's own live
    aggregate fingerprint -- mirrors the `_verify_v2_authority_under_v3` and
    `_verify_v3_authority_under_v4` pattern one layer further down the chain. v4's historical
    ledger row is
    authenticated against its original, unchanged `OWNED_SCHEMA_FINGERPRINT_V4` (the ledger row
    itself is never rewritten by v7); only the *live* recomputation is re-verified against the new
    sanctioned successor aggregate. v5 and v6 own no object v7 touches, so their own ledger/live
    fingerprints are authenticated the ordinary three-way way, disjoint from v7's own change."""
    _verify_v3_authority_under_v4(conn)
    v4_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V4,),
    ).fetchone()
    if (
        v4_row is None
        or v4_row["migration_checksum"] != MIGRATION_CHECKSUM_V4
        or v4_row["schema_fingerprint"] != OWNED_SCHEMA_FINGERPRINT_V4
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v4 ledger authority has drifted under v7")
    live_v4 = compute_owned_schema_fingerprint_v4(conn)
    if live_v4 != _SUCCESSOR_V4_FINGERPRINT_UNDER_V7:
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 v4's sanctioned owned-object aggregate has drifted under v7's trigger "
            "successor"
        )
    v5_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V5,),
    ).fetchone()
    live_v5 = compute_owned_schema_fingerprint_v5(conn)
    if (
        v5_row is None
        or v5_row["migration_checksum"] != MIGRATION_CHECKSUM_V5
        or not (v5_row["schema_fingerprint"] == live_v5 == OWNED_SCHEMA_FINGERPRINT_V5)
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v5 authority has drifted under v7")
    v6_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V6,),
    ).fetchone()
    live_v6 = compute_owned_schema_fingerprint_v6(conn)
    if (
        v6_row is None
        or v6_row["migration_checksum"] != MIGRATION_CHECKSUM_V6
        or not (v6_row["schema_fingerprint"] == live_v6 == OWNED_SCHEMA_FINGERPRINT_V6)
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v6 authority has drifted under v7")


def verify_v7_schema_authority(conn: sqlite3.Connection) -> None:
    """The one public, SELECT-only verification of Phase 8 execution v7's full schema-authority
    chain, mirroring `verify_v4_schema_authority`. Calls `_verify_v6_authority_under_v7` rather
    than `verify_v6_schema_authority` directly: v7's own sanctioned ownership transfer of
    `_OUTCOME_TRANSITION_TRIGGER_NAME` changed that trigger's live content, which `verify_v6_
    schema_authority` (via its own `verify_v4_schema_authority` -> `compute_owned_schema_
    fingerprint_v4` chain) would otherwise (correctly) treat as drift."""
    _verify_v6_authority_under_v7(conn)
    v7_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V7,),
    ).fetchone()
    if v7_row is None:
        raise Phase8ExecutionSchemaV7PrerequisiteError(
            f"missing {MIGRATION_VERSION_V7!r} ledger evidence"
        )
    if v7_row["migration_checksum"] != MIGRATION_CHECKSUM_V7:
        raise Phase8ExecutionSchemaDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V7!r} has checksum "
            f"{v7_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V7!r}"
        )
    live_fingerprint = compute_owned_schema_fingerprint_v7(conn)
    if not (live_fingerprint == v7_row["schema_fingerprint"] == OWNED_SCHEMA_FINGERPRINT_V7):
        raise Phase8ExecutionSchemaDriftError(
            f"live {MIGRATION_VERSION_V7!r} schema fingerprint {live_fingerprint!r}, ledger "
            f"fingerprint {v7_row['schema_fingerprint']!r}, and the immutable source-pinned "
            f"fingerprint {OWNED_SCHEMA_FINGERPRINT_V7!r} do not all three agree"
        )


def migrate_phase8_execution_schema_v7(
    conn: sqlite3.Connection,
    *,
    config_dir: Path = DEFAULT_CONFIG_DIR,
    fail_at: str | None = None,
    now: datetime | None = None,
) -> str:
    """Idempotent Phase 8 execution schema v7 migration entry point.

    Requires `migrate_phase8_execution_schema_v6` (and its full v1-v5/Phase 7B/Phase 7D/Phase 7E
    authority chain) to have already applied on this connection -- raises
    `Phase8ExecutionSchemaV7PrerequisiteError`/`Phase8ExecutionSchemaDriftError` fail-closed
    otherwise. Returns `"APPLIED"` the first time it runs, `"NOOP_ALREADY_APPLIED"` on every
    subsequent call. `now`/`fail_at` mirror v1-v6's own injectable clock/failure seams.
    `config_dir` is threaded into `register_phase8_execution_sql_functions`, registered
    unconditionally on every call even though v7's own DDL needs no UDF itself -- mirroring v5/v6's
    same unconditional registration. Drops and recreates only
    `trg_protective_exit_handoffs_outcome_transition` (Task 5C3); no new table, index, or other
    trigger, and no v1-v6 DDL/checksum/fingerprint byte is edited.
    """
    applied_at = _require_utc(now if now is not None else datetime.now(UTC))
    register_phase8_execution_sql_functions(conn, config_dir=config_dir)

    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V7,),
        ).fetchone()
        if existing is not None:
            verify_v7_schema_authority(conn)
            conn.execute("COMMIT")
            return "NOOP_ALREADY_APPLIED"

        # Predecessor identity is checked before v6's full authority chain
        # (rather than after) so an unexpected/tampered/already-successor
        # predecessor trigger is always reported as exactly that -- a
        # narrow, specific `Phase8ExecutionSchemaPrerequisiteError` --
        # rather than being masked by the broader, less specific v6-chain
        # failure `compute_owned_schema_fingerprint_v4` would otherwise
        # (also correctly, but less informatively) raise first, since this
        # trigger is itself one of v4's own owned objects.
        predecessor = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
            (_OUTCOME_TRANSITION_TRIGGER_NAME,),
        ).fetchone()
        predecessor_material = (
            "" if predecessor is None else f"{predecessor['name']}:{predecessor['sql']}"
        )
        predecessor_fingerprint = hashlib.sha256(predecessor_material.encode("utf-8")).hexdigest()
        if predecessor_fingerprint != _PREDECESSOR_OUTCOME_TRANSITION_TRIGGER_FINGERPRINT_V7:
            raise Phase8ExecutionSchemaPrerequisiteError(
                "unexpected protective_exit_handoffs outcome-transition predecessor trigger "
                f"fingerprint {predecessor_fingerprint!r}"
            )
        try:
            verify_v6_schema_authority(conn)
        except Phase8ExecutionSchemaError as exc:
            raise Phase8ExecutionSchemaV7PrerequisiteError(
                f"migrate_phase8_execution_schema_v7 requires v6's full authority chain: {exc}"
            ) from exc

        conn.execute(DROP_OUTCOME_TRANSITION_TRIGGER_DDL_V7)
        conn.execute(OUTCOME_TRANSITION_TRIGGER_DDL_V7)
        if fail_at == "after_trigger":
            raise InjectedPhase8ExecutionMigrationFailure("after_trigger")

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise RuntimeError(
                f"phase8 execution v7 migration produced FK violations: {violations}"
            )

        live_v4 = compute_owned_schema_fingerprint_v4(conn)
        if live_v4 != _SUCCESSOR_V4_FINGERPRINT_UNDER_V7:
            raise Phase8ExecutionSchemaDriftError(
                "new v7 successor trigger does not produce the sanctioned v4-under-v7 aggregate"
            )
        fingerprint = compute_owned_schema_fingerprint_v7(conn)
        if fingerprint != OWNED_SCHEMA_FINGERPRINT_V7:
            raise Phase8ExecutionSchemaDriftError(
                f"new {MIGRATION_VERSION_V7!r} fingerprint {fingerprint!r} does not match "
                "the source-pinned owned-schema fingerprint"
            )
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V7,
                MIGRATION_CHECKSUM_V7,
                fingerprint,
                _exact_epoch_microseconds(applied_at),
                "phase-8",
            ),
        )
        if fail_at == "after_ledger":
            raise InjectedPhase8ExecutionMigrationFailure("after_ledger")
        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise


# ---------------------------------------------------------------------------
# v8: counters-are-authoritative close-reservation release (Task 5C4). v4's
# three state-specific release triggers (`trg_protective_exit_handoffs_
# confirmed_release`/`_aborted_release`/`_filled_instead_release`) only ever
# moved the released `close_reservations` row's own `state`/`release_reason`/
# `released_at` -- `remaining_quantity` (the column every real exposure
# computation actually sums) was left at the released row's own full granted
# amount forever, silently overstating live exposure after every terminal
# handoff outcome. v8 transfers ownership of exactly those three same-named
# triggers from v4's namespace to its own (the same drop/replace convention
# v1's `verify_phase7b_successor`, v3's `_verify_v2_authority_under_v3`, v4's
# `_verify_v3_authority_under_v4`, and v7's `_verify_v6_authority_under_v7`
# already use) so each terminal release now also atomically sets
# `released_quantity` to the released row's own exact predecessor
# `remaining_quantity` and zeroes `remaining_quantity` itself, guarded by the
# released row's exact predecessor identity/state/counters and a
# `changes() = 1` postcondition -- never a caller-issued second UPDATE, never
# a partial/ambiguous release. No v1-v7 DDL, checksum, or fingerprint byte is
# edited; `_OUTCOME_TRANSITION_TRIGGER_NAME` (v7's own owned object) is
# untouched.
MIGRATION_VERSION_V8 = "phase_8_execution_v8"

_CONFIRMED_RELEASE_TRIGGER_NAME = "trg_protective_exit_handoffs_confirmed_release"
_ABORTED_RELEASE_TRIGGER_NAME = "trg_protective_exit_handoffs_aborted_release"
_FILLED_INSTEAD_RELEASE_TRIGGER_NAME = "trg_protective_exit_handoffs_filled_instead_release"
_V8_RELEASE_TRIGGER_NAMES: tuple[str, str, str] = (
    _CONFIRMED_RELEASE_TRIGGER_NAME,
    _ABORTED_RELEASE_TRIGGER_NAME,
    _FILLED_INSTEAD_RELEASE_TRIGGER_NAME,
)

DROP_RELEASE_TRIGGER_DDL_V8: list[str] = [
    f"DROP TRIGGER {name}" for name in _V8_RELEASE_TRIGGER_NAMES
]

# Each successor keeps every v4 permission/relationship/time condition
# byte-for-behavior (the exact same `WHEN NEW.state = '<terminal>'` guard,
# the exact same released row selector, the exact same reason constant, the
# exact same `COALESCE(NEW.ambiguity_reconciled_at, NEW.resolved_at)` time
# expression) and adds only the counters-authoritative UPDATE columns plus a
# guard clause requiring the released row's exact predecessor identity,
# state, and untouched counters (`filled_quantity = 0`, `released_quantity =
# 0`, `remaining_quantity = granted_quantity`) -- so a nonzero fill, a
# pre-released/partial release, a wrong `remaining_quantity`/`granted_
# quantity` shape, or the wrong reservation/owner can never match, and the
# `changes() = 1` postcondition (the same idiom `trg_position_episode_
# opening_links_entry_reservation`/`trg_close_reservation_link_safety_
# authorization`/`trg_close_reservation_claim_consumes_safety_authorization`
# already use in Phase 7B's own schema) makes the whole handoff transition
# roll back atomically whenever the guard doesn't match exactly one row.
RELEASE_TRIGGER_DDL_V8: list[str] = [
    f"""
    CREATE TRIGGER {_CONFIRMED_RELEASE_TRIGGER_NAME}
    AFTER UPDATE OF state ON protective_exit_handoffs
    WHEN NEW.state = 'CONFIRMED'
    BEGIN
        UPDATE close_reservations
        SET state = 'RELEASED',
            release_reason = '{_HANDOFF_CONFIRMED_RELEASE_REASON}',
            released_at = COALESCE(NEW.ambiguity_reconciled_at, NEW.resolved_at),
            released_quantity = remaining_quantity,
            remaining_quantity = 0
        WHERE close_reservation_id = NEW.superseded_close_reservation_id
          AND state = 'SUBMITTED'
          AND filled_quantity = 0
          AND released_quantity = 0
          AND remaining_quantity = granted_quantity
          AND typeof(requested_quantity) = 'integer' AND typeof(granted_quantity) = 'integer'
          AND typeof(filled_quantity) = 'integer' AND typeof(released_quantity) = 'integer'
          AND typeof(remaining_quantity) = 'integer' AND typeof(quantity_scale) = 'integer'
          AND quantity_scale = NEW.quantity_scale
          AND requested_quantity = NEW.replacement_quantity_scaled
          AND granted_quantity = NEW.replacement_quantity_scaled;

        SELECT RAISE(ABORT, 'phase8 v8: confirmed release predecessor counters/identity mismatch')
        WHERE (SELECT changes()) != 1;
    END
    """,  # noqa: E501
    f"""
    CREATE TRIGGER {_ABORTED_RELEASE_TRIGGER_NAME}
    AFTER UPDATE OF state ON protective_exit_handoffs
    WHEN NEW.state = 'ABORTED'
    BEGIN
        UPDATE close_reservations
        SET state = 'RELEASED',
            release_reason = '{_HANDOFF_ABORTED_RELEASE_REASON}',
            released_at = COALESCE(NEW.ambiguity_reconciled_at, NEW.resolved_at),
            released_quantity = remaining_quantity,
            remaining_quantity = 0
        WHERE close_reservation_id = NEW.strategy_exit_close_reservation_id
          AND state = 'CLAIMED'
          AND filled_quantity = 0
          AND released_quantity = 0
          AND remaining_quantity = granted_quantity
          AND typeof(requested_quantity) = 'integer' AND typeof(granted_quantity) = 'integer'
          AND typeof(filled_quantity) = 'integer' AND typeof(released_quantity) = 'integer'
          AND typeof(remaining_quantity) = 'integer' AND typeof(quantity_scale) = 'integer'
          AND quantity_scale = NEW.quantity_scale
          AND requested_quantity = NEW.replacement_quantity_scaled
          AND granted_quantity = NEW.replacement_quantity_scaled;

        SELECT RAISE(ABORT, 'phase8 v8: aborted release predecessor counters/identity mismatch')
        WHERE (SELECT changes()) != 1;
    END
    """,  # noqa: E501
    f"""
    CREATE TRIGGER {_FILLED_INSTEAD_RELEASE_TRIGGER_NAME}
    AFTER UPDATE OF state ON protective_exit_handoffs
    WHEN NEW.state = 'FILLED_INSTEAD'
    BEGIN
        UPDATE close_reservations
        SET state = 'RELEASED',
            release_reason = '{_HANDOFF_FILLED_INSTEAD_RELEASE_REASON}',
            released_at = COALESCE(NEW.ambiguity_reconciled_at, NEW.resolved_at),
            released_quantity = remaining_quantity,
            remaining_quantity = 0
        WHERE close_reservation_id = NEW.strategy_exit_close_reservation_id
          AND state = 'CLAIMED'
          AND filled_quantity = 0
          AND released_quantity = 0
          AND remaining_quantity = granted_quantity
          AND typeof(requested_quantity) = 'integer' AND typeof(granted_quantity) = 'integer'
          AND typeof(filled_quantity) = 'integer' AND typeof(released_quantity) = 'integer'
          AND typeof(remaining_quantity) = 'integer' AND typeof(quantity_scale) = 'integer'
          AND quantity_scale = NEW.quantity_scale
          AND requested_quantity = NEW.replacement_quantity_scaled
          AND granted_quantity = NEW.replacement_quantity_scaled;

        SELECT RAISE(ABORT, 'phase8 v8: filled-instead release predecessor counters/identity mismatch')
        WHERE (SELECT changes()) != 1;
    END
    """,  # noqa: E501
]

MIGRATION_CHECKSUM_V8: str = hashlib.sha256(
    "\n".join(DROP_RELEASE_TRIGGER_DDL_V8 + RELEASE_TRIGGER_DDL_V8).encode("utf-8")
).hexdigest()

_V8_OWNED_TRIGGER_NAMES: frozenset[str] = frozenset(_V8_RELEASE_TRIGGER_NAMES)

# Source-pinned predecessor fingerprints for finding [Task 5C4]'s ownership
# transfer of the three release triggers from v4's namespace to v8's own --
# each computed once from the live (v4-through-v7-migrated) schema and
# pinned here individually, mirroring `_PREDECESSOR_CLOSE_STATE_TRIGGER_
# FINGERPRINT_V4`/`_PREDECESSOR_OUTCOME_TRANSITION_TRIGGER_FINGERPRINT_V7`.
_PREDECESSOR_CONFIRMED_RELEASE_TRIGGER_FINGERPRINT_V8 = (
    "af0341ab37fbfcd7da7683a784fc95cba479e26b7400e7eb00b79b7d628940a6"
)
_PREDECESSOR_ABORTED_RELEASE_TRIGGER_FINGERPRINT_V8 = (
    "4e40861b3ad30c26717003dd72b135c54d4526bb842e0fa93ac36436f7c2d217"
)
_PREDECESSOR_FILLED_INSTEAD_RELEASE_TRIGGER_FINGERPRINT_V8 = (
    "e0e32a55dbbae6ebfe9b36d99791dae544a2f93bd6f8c23d66a0e532bc437563"
)
_PREDECESSOR_RELEASE_TRIGGER_FINGERPRINTS_V8: dict[str, str] = {
    _CONFIRMED_RELEASE_TRIGGER_NAME: _PREDECESSOR_CONFIRMED_RELEASE_TRIGGER_FINGERPRINT_V8,
    _ABORTED_RELEASE_TRIGGER_NAME: _PREDECESSOR_ABORTED_RELEASE_TRIGGER_FINGERPRINT_V8,
    _FILLED_INSTEAD_RELEASE_TRIGGER_NAME: _PREDECESSOR_FILLED_INSTEAD_RELEASE_TRIGGER_FINGERPRINT_V8,  # noqa: E501
}

OWNED_SCHEMA_FINGERPRINT_V8 = "09e170f7e93c112c2477a1b0d46ecf0d892920ccb289b4f507e353121a70534e"
_SUCCESSOR_V4_FINGERPRINT_UNDER_V8 = (
    "d1822207ae28b367cb30c6dadc712adebf0ca6a4e042ac78148ef4d405a21663"
)


class Phase8ExecutionSchemaV8PrerequisiteError(Phase8ExecutionSchemaError):
    """Raised when `migrate_phase8_execution_schema_v8` runs before v7's full authority chain
    has already applied on this connection."""


def compute_owned_schema_fingerprint_v8(conn: sqlite3.Connection) -> str:
    """Hashes only v8's own owned objects -- the three release triggers, mirroring v4's own
    multi-object `compute_owned_schema_fingerprint_v4` convention."""
    owned = sorted(_V8_OWNED_TRIGGER_NAMES)
    placeholders = ",".join("?" * len(owned))
    rows = conn.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders}) ORDER BY name",
        owned,
    ).fetchall()
    return hashlib.sha256(
        "\n".join(f"{r['name']}:{r['sql']}" for r in rows).encode("utf-8")
    ).hexdigest()


def _verify_v7_authority_under_v8(conn: sqlite3.Connection) -> None:
    """Verify v4 (and its full v1-v3/Phase 7B/7D/7E predecessor chain), v5, v6, and v7 after v8's
    sanctioned ownership transfer of the three release triggers changed v4's own live aggregate
    fingerprint a second time (v7 already changed it once, transferring `_OUTCOME_TRANSITION_
    TRIGGER_NAME`) -- mirrors `_verify_v6_authority_under_v7`'s exact same pattern one layer
    further down the chain. v4's historical ledger row is authenticated against its original,
    unchanged `OWNED_SCHEMA_FINGERPRINT_V4` (the ledger row itself is never rewritten by v8); only
    the *live* recomputation is re-verified against the new sanctioned successor aggregate. v5 and
    v6 own no object v7 or v8 touches, so their own ledger/live fingerprints are authenticated the
    ordinary three-way way. v7's own owned object (`_OUTCOME_TRANSITION_TRIGGER_NAME`) is untouched
    by v8, so v7's ledger row and live fingerprint are both re-authenticated against v7's own
    original, unchanged `OWNED_SCHEMA_FINGERPRINT_V7`."""
    _verify_v3_authority_under_v4(conn)
    v4_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V4,),
    ).fetchone()
    if (
        v4_row is None
        or v4_row["migration_checksum"] != MIGRATION_CHECKSUM_V4
        or v4_row["schema_fingerprint"] != OWNED_SCHEMA_FINGERPRINT_V4
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v4 ledger authority has drifted under v8")
    live_v4 = compute_owned_schema_fingerprint_v4(conn)
    if live_v4 != _SUCCESSOR_V4_FINGERPRINT_UNDER_V8:
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 v4's sanctioned owned-object aggregate has drifted under v8's release-"
            "trigger successors"
        )
    v5_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V5,),
    ).fetchone()
    live_v5 = compute_owned_schema_fingerprint_v5(conn)
    if (
        v5_row is None
        or v5_row["migration_checksum"] != MIGRATION_CHECKSUM_V5
        or not (v5_row["schema_fingerprint"] == live_v5 == OWNED_SCHEMA_FINGERPRINT_V5)
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v5 authority has drifted under v8")
    v6_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V6,),
    ).fetchone()
    live_v6 = compute_owned_schema_fingerprint_v6(conn)
    if (
        v6_row is None
        or v6_row["migration_checksum"] != MIGRATION_CHECKSUM_V6
        or not (v6_row["schema_fingerprint"] == live_v6 == OWNED_SCHEMA_FINGERPRINT_V6)
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v6 authority has drifted under v8")
    v7_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V7,),
    ).fetchone()
    if (
        v7_row is None
        or v7_row["migration_checksum"] != MIGRATION_CHECKSUM_V7
        or v7_row["schema_fingerprint"] != OWNED_SCHEMA_FINGERPRINT_V7
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v7 ledger authority has drifted under v8")
    live_v7 = compute_owned_schema_fingerprint_v7(conn)
    if live_v7 != OWNED_SCHEMA_FINGERPRINT_V7:
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 v7's owned outcome-transition trigger source has drifted under v8"
        )


def verify_v8_schema_authority(conn: sqlite3.Connection) -> None:
    """The one public, SELECT-only verification of Phase 8 execution v8's full schema-authority
    chain, mirroring `verify_v7_schema_authority`. Calls `_verify_v7_authority_under_v8` rather
    than `verify_v7_schema_authority` directly: v8's own sanctioned ownership transfer of the three
    release triggers changed v4's own live aggregate content a second time, which `verify_v7_
    schema_authority` (via its own `verify_v6_schema_authority` -> `compute_owned_schema_
    fingerprint_v4` chain) would otherwise (correctly) treat as drift."""
    _verify_v7_authority_under_v8(conn)
    v8_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V8,),
    ).fetchone()
    if v8_row is None:
        raise Phase8ExecutionSchemaV8PrerequisiteError(
            f"missing {MIGRATION_VERSION_V8!r} ledger evidence"
        )
    if v8_row["migration_checksum"] != MIGRATION_CHECKSUM_V8:
        raise Phase8ExecutionSchemaDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V8!r} has checksum "
            f"{v8_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V8!r}"
        )
    live_fingerprint = compute_owned_schema_fingerprint_v8(conn)
    if not (live_fingerprint == v8_row["schema_fingerprint"] == OWNED_SCHEMA_FINGERPRINT_V8):
        raise Phase8ExecutionSchemaDriftError(
            f"live {MIGRATION_VERSION_V8!r} schema fingerprint {live_fingerprint!r}, ledger "
            f"fingerprint {v8_row['schema_fingerprint']!r}, and the immutable source-pinned "
            f"fingerprint {OWNED_SCHEMA_FINGERPRINT_V8!r} do not all three agree"
        )


def migrate_phase8_execution_schema_v8(
    conn: sqlite3.Connection,
    *,
    config_dir: Path = DEFAULT_CONFIG_DIR,
    fail_at: str | None = None,
    now: datetime | None = None,
) -> str:
    """Idempotent Phase 8 execution schema v8 migration entry point.

    Requires `migrate_phase8_execution_schema_v7` (and its full v1-v6/Phase 7B/Phase 7D/Phase 7E
    authority chain) to have already applied on this connection -- raises
    `Phase8ExecutionSchemaV8PrerequisiteError`/`Phase8ExecutionSchemaDriftError` fail-closed
    otherwise. Returns `"APPLIED"` the first time it runs, `"NOOP_ALREADY_APPLIED"` on every
    subsequent call (SELECT-only; no DDL/DML). `now`/`fail_at` mirror v1-v7's own injectable
    clock/failure seams. `config_dir` is threaded into `register_phase8_execution_sql_functions`,
    registered unconditionally on every call even though v8's own DDL needs no UDF itself --
    mirroring v5/v6/v7's same unconditional registration.

    Drops and recreates exactly the three v4-owned `protective_exit_handoffs` release triggers
    (Task 5C4's counters-are-authoritative boundary) -- no new table, index, or other trigger, and
    no v1-v7 DDL/checksum/fingerprint byte is edited. Predecessor identity is checked before v7's
    full authority chain (rather than after), mirroring v4's and v7's own ordering, so a tampered
    or already-transferred predecessor trigger is always reported as exactly that -- a narrow,
    specific `Phase8ExecutionSchemaPrerequisiteError` -- rather than being masked by the broader,
    less specific v7-chain failure `compute_owned_schema_fingerprint_v4` would otherwise (also
    correctly, but less informatively) raise first.
    """
    applied_at = _require_utc(now if now is not None else datetime.now(UTC))
    register_phase8_execution_sql_functions(conn, config_dir=config_dir)

    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V8,),
        ).fetchone()
        if existing is not None:
            verify_v8_schema_authority(conn)
            conn.execute("COMMIT")
            return "NOOP_ALREADY_APPLIED"

        for name, expected_fingerprint in _PREDECESSOR_RELEASE_TRIGGER_FINGERPRINTS_V8.items():
            predecessor = conn.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
                (name,),
            ).fetchone()
            predecessor_material = (
                "" if predecessor is None else f"{predecessor['name']}:{predecessor['sql']}"
            )
            predecessor_fingerprint = hashlib.sha256(
                predecessor_material.encode("utf-8")
            ).hexdigest()
            if predecessor_fingerprint != expected_fingerprint:
                raise Phase8ExecutionSchemaPrerequisiteError(
                    f"unexpected {name!r} predecessor trigger fingerprint "
                    f"{predecessor_fingerprint!r}"
                )

        try:
            verify_v7_schema_authority(conn)
        except Phase8ExecutionSchemaError as exc:
            raise Phase8ExecutionSchemaV8PrerequisiteError(
                f"migrate_phase8_execution_schema_v8 requires v7's full authority chain: {exc}"
            ) from exc

        for stmt in DROP_RELEASE_TRIGGER_DDL_V8:
            conn.execute(stmt)
        for stmt in RELEASE_TRIGGER_DDL_V8:
            conn.execute(stmt)
        if fail_at == "after_triggers":
            raise InjectedPhase8ExecutionMigrationFailure("after_triggers")

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise RuntimeError(
                f"phase8 execution v8 migration produced FK violations: {violations}"
            )

        live_v4 = compute_owned_schema_fingerprint_v4(conn)
        if live_v4 != _SUCCESSOR_V4_FINGERPRINT_UNDER_V8:
            raise Phase8ExecutionSchemaDriftError(
                "new v8 successor triggers do not produce the sanctioned v4-under-v8 aggregate"
            )
        fingerprint = compute_owned_schema_fingerprint_v8(conn)
        if fingerprint != OWNED_SCHEMA_FINGERPRINT_V8:
            raise Phase8ExecutionSchemaDriftError(
                f"new {MIGRATION_VERSION_V8!r} fingerprint {fingerprint!r} does not match "
                "the source-pinned owned-schema fingerprint"
            )
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V8,
                MIGRATION_CHECKSUM_V8,
                fingerprint,
                _exact_epoch_microseconds(applied_at),
                "phase-8",
            ),
        )
        if fail_at == "after_ledger":
            raise InjectedPhase8ExecutionMigrationFailure("after_ledger")
        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise


# ---------------------------------------------------------------------------
# v9: sanctioned drop/replace successor of v4's own `trg_protective_exit_
# handoffs_ambiguous_reconciliation_transition` (Task 5C4A2). The shared
# `_typed_reconciliation_authority_clause` that trigger reused from v4/v7's
# own ordinary PREPARED-origin outcome trigger requires the ABORTED/
# FILLED_INSTEAD branches' replacement fields to be NULL/NULL -- correct for
# an ordinary PREPARED-origin transition (no replacement has been submitted
# yet when the target is simply canceled/rejected with nothing to reconcile),
# but wrong for reconciling *out of* AMBIGUOUS: reaching AMBIGUOUS in the
# first place already required a genuine, broker-acknowledged replacement
# order (see `_typed_reconciliation_authority_clause`'s own AMBIGUOUS
# branch), so a truthful ABORTED/FILLED_INSTEAD reconciliation of that
# ambiguity must name that same replacement's own terminal, zero-fill
# outcome -- never claim it never existed. v9 transfers ownership of exactly
# this one trigger from v4's namespace to its own (the same drop/replace
# convention v1/v3/v4/v7/v8 already use) so its WHEN clause instead calls the
# new `_typed_ambiguity_reconciliation_authority_clause`, whose CONFIRMED
# branch is byte-identical to the sealed clause's own (already exercised by
# `TestProtectiveExitHandoffsAmbiguousReconciliation.
# test_ambiguous_reconciles_to_confirmed_terminal_outcome`) and whose
# ABORTED/FILLED_INSTEAD branches require the same-ID replacement to be a
# genuine terminal (canceled/rejected/expired), zero-fill, standalone SELL
# MARKET order with a canonical broker identity distinct from the target's
# own. No v1-v8 DDL, checksum, or fingerprint byte is edited; v5/v6/v7/v8's
# own owned objects are untouched.
_AMBIGUITY_REPLACEMENT_TERMINAL_STATUSES_SQL = "('canceled', 'rejected', 'expired')"


def _ambiguity_replacement_terminal_shape_sql(json_column: str) -> str:
    """Shared same-ID terminal-replacement shape for `_typed_ambiguity_
    reconciliation_authority_clause`'s ABORTED/FILLED_INSTEAD branches: a
    genuine, broker-acknowledged, zero-fill, standalone SELL MARKET order
    sharing the target's own strategy/symbol/quantity/time-in-force with a
    canonical broker identity distinct from the target's own -- never the
    target's own order replayed back, and never a still-`pending_submit`
    local mint (which observed ambiguity already proved false)."""
    j = json_column
    return f"""EXISTS (
        SELECT 1 FROM orders
        WHERE client_order_id = NEW.replacement_client_order_id
          AND status = json_extract({j}, '$.replacement_status')
          AND status IN {_AMBIGUITY_REPLACEMENT_TERMINAL_STATUSES_SQL}
          AND broker_order_id IS NOT NULL
          AND is_canonical_identifier(broker_order_id) = 1
          AND broker_order_id != NEW.target_broker_order_id
          AND strategy_id = NEW.strategy_id
          AND symbol = NEW.symbol
          AND side = 'sell'
          AND order_type = 'market'
          AND time_in_force = NEW.target_time_in_force
          AND limit_price IS NULL
          AND stop_price IS NULL
          AND filled_quantity = 0
          AND filled_avg_price IS NULL
          AND quantity = CAST(NEW.replacement_quantity_scaled AS REAL) / POW(10, NEW.quantity_scale)
    )"""  # noqa: E501


def _typed_ambiguity_reconciliation_authority_clause(json_column: str) -> str:
    """Typed, state-specific, evidence-bound legality clause for the
    `ambiguity_reconciliation_json` column, used only by v9's own
    `trg_protective_exit_handoffs_ambiguous_reconciliation_transition`
    successor. Shares `_typed_reconciliation_authority_clause`'s shape
    validation (five canonical keys, typed reason/target fields, closed
    `OrderStatus` vocabulary, live-row re-verification) but -- unlike that
    clause -- always requires the replacement fields to be present: an
    AMBIGUOUS handoff always has a genuine broker-acknowledged replacement,
    so a reconciliation JSON silently omitting it could never be truthful
    evidence. CONFIRMED's branch is byte-identical to the sealed clause's own
    (the exact canceled-target/submitted-same-ID-replacement graph).
    ABORTED/FILLED_INSTEAD instead require `_ambiguity_replacement_terminal_
    shape_sql`'s same-ID terminal replacement, plus (respectively) the
    still-ACTIVE protective stop/OPEN episode/CLAIMED exit-reservation
    predecessor v8's ABORTED release trigger requires, or the already-
    SUPERSEDED stop/CLOSED episode/CLAIMED exit-reservation predecessor v8's
    FILLED_INSTEAD release trigger requires."""
    j = json_column
    return f"""(
            {j} IS NOT NULL
            AND typeof(json_extract({j}, '$.reason')) = 'text'
            AND length(json_extract({j}, '$.reason')) > 0
            AND typeof(json_extract({j}, '$.target_client_order_id')) = 'text'
            AND json_extract({j}, '$.target_client_order_id') = NEW.target_client_order_id
            AND typeof(json_extract({j}, '$.target_status')) = 'text'
            AND json_extract({j}, '$.target_status') IN {_ORDER_STATUS_VALUES_SQL}
            AND typeof(json_extract({j}, '$.replacement_client_order_id')) = 'text'
            AND is_canonical_identifier(json_extract({j}, '$.replacement_client_order_id')) = 1
            AND json_extract({j}, '$.replacement_client_order_id') = NEW.replacement_client_order_id
            AND typeof(json_extract({j}, '$.replacement_status')) = 'text'
            AND json_extract({j}, '$.replacement_status') IN {_ORDER_STATUS_VALUES_SQL}
            AND {j} IS json_object(
                'reason', json_extract({j}, '$.reason'),
                'replacement_client_order_id',
                    json_extract({j}, '$.replacement_client_order_id'),
                'replacement_status', json_extract({j}, '$.replacement_status'),
                'target_client_order_id', json_extract({j}, '$.target_client_order_id'),
                'target_status', json_extract({j}, '$.target_status')
            )
            AND EXISTS (
                SELECT 1 FROM orders
                WHERE client_order_id = NEW.target_client_order_id
                  AND status = json_extract({j}, '$.target_status')
            )
            AND EXISTS (
                SELECT 1 FROM orders
                WHERE client_order_id = NEW.replacement_client_order_id
                  AND status = json_extract({j}, '$.replacement_status')
            )
            AND (
                NEW.state != 'CONFIRMED'
                OR (
                    json_extract({j}, '$.target_status') = 'canceled'
                    AND json_extract({j}, '$.replacement_status') = 'submitted'
                    AND {_target_order_matches_prepared_economics_sql(
                        "o.status = 'canceled'", zero_fill=True
                    )}
                    AND EXISTS (
                        SELECT 1 FROM orders
                        WHERE client_order_id = NEW.replacement_client_order_id
                          AND status = 'submitted'
                          AND broker_order_id IS NOT NULL
                          AND is_canonical_identifier(broker_order_id) = 1
                          AND broker_order_id != NEW.target_broker_order_id
                          AND strategy_id = NEW.strategy_id
                          AND symbol = NEW.symbol
                          AND side = 'sell'
                          AND order_type = 'market'
                          AND time_in_force = NEW.target_time_in_force
                          AND limit_price IS NULL
                          AND stop_price IS NULL
                          AND filled_quantity = 0
                          AND filled_avg_price IS NULL
                          AND quantity
                              = CAST(NEW.replacement_quantity_scaled AS REAL)
                                / POW(10, NEW.quantity_scale)
                    )
                    AND EXISTS (
                        SELECT 1 FROM protective_stops
                        WHERE protective_stop_id = NEW.protective_stop_id
                          AND state = 'SUPERSEDED' AND covered_quantity = 0
                    )
                    AND EXISTS (
                        SELECT 1 FROM close_reservations
                        WHERE close_reservation_id = NEW.strategy_exit_close_reservation_id
                          AND state = 'SUBMITTED'
                    )
                    AND EXISTS (
                        SELECT 1 FROM close_reservations
                        WHERE close_reservation_id = NEW.superseded_close_reservation_id
                          AND state = 'SUBMITTED'
                    )
                )
            )
            AND (
                NEW.state != 'ABORTED'
                OR (
                    json_extract({j}, '$.target_status') = '{_ABORTED_TARGET_ORDER_STATUS}'
                    AND {_target_order_matches_prepared_economics_sql(
                        f"o.status = '{_ABORTED_TARGET_ORDER_STATUS}'", zero_fill=True
                    )}
                    AND json_extract({j}, '$.replacement_status')
                        IN {_AMBIGUITY_REPLACEMENT_TERMINAL_STATUSES_SQL}
                    AND {_ambiguity_replacement_terminal_shape_sql(j)}
                    AND EXISTS (
                        SELECT 1 FROM protective_stops
                        WHERE protective_stop_id = NEW.protective_stop_id
                          AND state = 'ACTIVE' AND covered_quantity = NEW.replacement_quantity_scaled
                    )
                    AND EXISTS (
                        SELECT 1 FROM position_episodes
                        WHERE position_episode_id = NEW.position_episode_id AND state = 'OPEN'
                    )
                    AND EXISTS (
                        SELECT 1 FROM close_reservations
                        WHERE close_reservation_id = NEW.superseded_close_reservation_id
                          AND state = 'SUBMITTED'
                    )
                    AND EXISTS (
                        SELECT 1 FROM close_reservations
                        WHERE close_reservation_id = NEW.strategy_exit_close_reservation_id
                          AND state = 'CLAIMED'
                    )
                )
            )
            AND (
                NEW.state != 'FILLED_INSTEAD'
                OR (
                    json_extract({j}, '$.target_status') = 'filled'
                    AND {_target_order_matches_prepared_economics_sql(
                        "o.status = 'filled'",
                        zero_fill=False,
                        extra_predicate=(
                            "o.filled_avg_price IS NOT NULL AND o.filled_quantity = "
                            "CAST(NEW.replacement_quantity_scaled AS REAL) "
                            "/ POW(10, NEW.quantity_scale)"
                        ),
                    )}
                    AND (
                        SELECT {_EXACT_FILL_AUTHORITY_FUNCTION}(
                            f.symbol, f.side, f.quantity, f.price,
                            NEW.symbol, 'sell', NEW.quantity_scale, NEW.price_scale,
                            NEW.replacement_quantity_scaled,
                            o2.filled_quantity, o2.filled_avg_price
                        )
                        FROM fills f
                        JOIN orders o2 ON o2.client_order_id = NEW.target_client_order_id
                        WHERE f.client_order_id = NEW.target_client_order_id
                    ) = 1
                    AND json_extract({j}, '$.replacement_status')
                        IN {_AMBIGUITY_REPLACEMENT_TERMINAL_STATUSES_SQL}
                    AND {_ambiguity_replacement_terminal_shape_sql(j)}
                    AND EXISTS (
                        SELECT 1 FROM close_reservations
                        WHERE close_reservation_id = NEW.superseded_close_reservation_id
                          AND state = 'FILLED'
                          AND filled_quantity = NEW.replacement_quantity_scaled
                          AND remaining_quantity = 0
                    )
                    AND EXISTS (
                        SELECT 1 FROM protective_stops
                        WHERE protective_stop_id = NEW.protective_stop_id
                          AND state = 'SUPERSEDED' AND covered_quantity = 0
                    )
                    AND EXISTS (
                        SELECT 1 FROM position_episodes
                        WHERE position_episode_id = NEW.position_episode_id AND state = 'CLOSED'
                    )
                    AND EXISTS (
                        SELECT 1 FROM close_reservations
                        WHERE close_reservation_id = NEW.strategy_exit_close_reservation_id
                          AND state = 'CLAIMED'
                    )
                )
            )
        )"""  # noqa: E501


MIGRATION_VERSION_V9 = "phase_8_execution_v9"
_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME = (
    "trg_protective_exit_handoffs_ambiguous_reconciliation_transition"
)

DROP_AMBIGUOUS_RECONCILIATION_TRIGGER_DDL_V9 = (
    f"DROP TRIGGER {_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME}"
)

AMBIGUOUS_RECONCILIATION_TRIGGER_DDL_V9 = f"""
CREATE TRIGGER {_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME}
BEFORE UPDATE ON protective_exit_handoffs
WHEN OLD.state = 'AMBIGUOUS' AND NOT (
    NEW.state IN ('CONFIRMED', 'ABORTED', 'FILLED_INSTEAD')
    AND NEW.handoff_id = OLD.handoff_id
    AND NEW.strategy_exit_close_reservation_id = OLD.strategy_exit_close_reservation_id
    AND NEW.superseded_close_reservation_id = OLD.superseded_close_reservation_id
    AND NEW.protective_stop_id = OLD.protective_stop_id
    AND NEW.position_episode_id = OLD.position_episode_id
    AND NEW.parent_entry_client_order_id = OLD.parent_entry_client_order_id
    AND NEW.strategy_id = OLD.strategy_id
    AND NEW.symbol = OLD.symbol
    AND NEW.quantity_scale = OLD.quantity_scale
    AND NEW.price_scale = OLD.price_scale
    AND NEW.replacement_quantity_scaled = OLD.replacement_quantity_scaled
    AND NEW.target_client_order_id = OLD.target_client_order_id
    AND NEW.target_broker_order_id = OLD.target_broker_order_id
    AND NEW.target_order_type = OLD.target_order_type
    AND NEW.target_time_in_force = OLD.target_time_in_force
    AND NEW.target_stop_price_scaled = OLD.target_stop_price_scaled
    AND NEW.target_limit_price_scaled IS OLD.target_limit_price_scaled
    AND NEW.replacement_client_order_id = OLD.replacement_client_order_id
    AND NEW.prepared_at = OLD.prepared_at
    AND NEW.canonical_json = OLD.canonical_json
    AND NEW.content_hash = OLD.content_hash
    AND NEW.resolved_at = OLD.resolved_at
    AND NEW.reconciliation_json = OLD.reconciliation_json
    AND OLD.ambiguity_reconciled_at IS NULL
    AND OLD.ambiguity_reconciliation_json IS NULL
    AND NEW.ambiguity_reconciled_at IS NOT NULL
    AND NEW.ambiguity_reconciled_at > OLD.resolved_at
    AND {_typed_ambiguity_reconciliation_authority_clause("NEW.ambiguity_reconciliation_json")}
)
BEGIN
    SELECT RAISE(ABORT,
        'illegal protective_exit_handoffs ambiguous-reconciliation transition');
END
"""  # noqa: E501

MIGRATION_CHECKSUM_V9: str = hashlib.sha256(
    (
        DROP_AMBIGUOUS_RECONCILIATION_TRIGGER_DDL_V9
        + "\n"
        + AMBIGUOUS_RECONCILIATION_TRIGGER_DDL_V9
    ).encode("utf-8")
).hexdigest()

# Source-pinned predecessor/successor fingerprints, computed once from the
# live (v4-through-v8-migrated) schema and pinned here, mirroring every
# other such constant in this module (`_PREDECESSOR_OUTCOME_TRANSITION_
# TRIGGER_FINGERPRINT_V7`/`_SUCCESSOR_V4_FINGERPRINT_UNDER_V7`/
# `_PREDECESSOR_RELEASE_TRIGGER_FINGERPRINTS_V8`/`_SUCCESSOR_V4_FINGERPRINT_
# UNDER_V8` above).
_PREDECESSOR_AMBIGUOUS_RECONCILIATION_TRIGGER_FINGERPRINT_V9 = (
    "c5f4cec291d6fbe02211a06deda0d318891e7d5e6b0af47fddbef307964a71fd"
)
OWNED_SCHEMA_FINGERPRINT_V9 = "cd7d0c46e590c466d44a10aeae4f6e9f7390b5b94d5a69ded82cd2fdf7a78822"
_SUCCESSOR_V4_FINGERPRINT_UNDER_V9 = (
    "e3c6ca13da61c7c45b6938ba4370fbf408c19cfddd69098f8f2cf6097406f345"
)


class Phase8ExecutionSchemaV9PrerequisiteError(Phase8ExecutionSchemaError):
    """Raised when `migrate_phase8_execution_schema_v9` runs before v8's full authority chain
    has already applied on this connection."""


def compute_owned_schema_fingerprint_v9(conn: sqlite3.Connection) -> str:
    """Hashes only v9's own owned object -- the single ambiguity-reconciliation successor
    trigger, mirroring v7's own single-object `compute_owned_schema_fingerprint_v7`."""
    row = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
        (_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME,),
    ).fetchone()
    material = "" if row is None else f"{row['name']}:{row['sql']}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def _verify_v8_authority_under_v9(conn: sqlite3.Connection) -> None:
    """Verify v4 (and its full v1-v3/Phase 7B/7D/7E predecessor chain), v5, v6, v7, and v8 after
    v9's sanctioned ownership transfer of `_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME` changed v4's own
    live aggregate fingerprint a third time (v7 and v8 each already changed it once) -- mirrors
    `_verify_v7_authority_under_v8`'s exact same pattern one layer further down the chain. v4's
    historical ledger row is authenticated against its original, unchanged `OWNED_SCHEMA_
    FINGERPRINT_V4` (the ledger row itself is never rewritten by v9); only the *live* recomputation
    is re-verified against the new sanctioned successor aggregate. v5, v6, and v7 own no object v9
    touches, so their own ledger/live fingerprints are authenticated the ordinary three-way way.
    v8's own owned objects (the three release triggers) are untouched by v9, so v8's ledger row and
    live fingerprint are both re-authenticated against v8's own original, unchanged `OWNED_SCHEMA_
    FINGERPRINT_V8`. This never calls the public `verify_v8_schema_authority` directly: that
    function's own chain (via `_verify_v7_authority_under_v8` -> `compute_owned_schema_fingerprint_
    v4`) checks v4's live aggregate against `_SUCCESSOR_V4_FINGERPRINT_UNDER_V8`, which v9's own
    transfer has already (legitimately) moved past."""
    _verify_v3_authority_under_v4(conn)
    v4_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V4,),
    ).fetchone()
    if (
        v4_row is None
        or v4_row["migration_checksum"] != MIGRATION_CHECKSUM_V4
        or v4_row["schema_fingerprint"] != OWNED_SCHEMA_FINGERPRINT_V4
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v4 ledger authority has drifted under v9")
    live_v4 = compute_owned_schema_fingerprint_v4(conn)
    if live_v4 != _SUCCESSOR_V4_FINGERPRINT_UNDER_V9:
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 v4's sanctioned owned-object aggregate has drifted under v9's ambiguous-"
            "reconciliation trigger successor"
        )
    v5_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V5,),
    ).fetchone()
    live_v5 = compute_owned_schema_fingerprint_v5(conn)
    if (
        v5_row is None
        or v5_row["migration_checksum"] != MIGRATION_CHECKSUM_V5
        or not (v5_row["schema_fingerprint"] == live_v5 == OWNED_SCHEMA_FINGERPRINT_V5)
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v5 authority has drifted under v9")
    v6_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V6,),
    ).fetchone()
    live_v6 = compute_owned_schema_fingerprint_v6(conn)
    if (
        v6_row is None
        or v6_row["migration_checksum"] != MIGRATION_CHECKSUM_V6
        or not (v6_row["schema_fingerprint"] == live_v6 == OWNED_SCHEMA_FINGERPRINT_V6)
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v6 authority has drifted under v9")
    v7_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V7,),
    ).fetchone()
    if (
        v7_row is None
        or v7_row["migration_checksum"] != MIGRATION_CHECKSUM_V7
        or v7_row["schema_fingerprint"] != OWNED_SCHEMA_FINGERPRINT_V7
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v7 ledger authority has drifted under v9")
    live_v7 = compute_owned_schema_fingerprint_v7(conn)
    if live_v7 != OWNED_SCHEMA_FINGERPRINT_V7:
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 v7's owned outcome-transition trigger source has drifted under v9"
        )
    v8_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V8,),
    ).fetchone()
    if (
        v8_row is None
        or v8_row["migration_checksum"] != MIGRATION_CHECKSUM_V8
        or v8_row["schema_fingerprint"] != OWNED_SCHEMA_FINGERPRINT_V8
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v8 ledger authority has drifted under v9")
    live_v8 = compute_owned_schema_fingerprint_v8(conn)
    if live_v8 != OWNED_SCHEMA_FINGERPRINT_V8:
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 v8's owned release-trigger source has drifted under v9"
        )


def verify_v9_schema_authority(conn: sqlite3.Connection) -> None:
    """The one public, SELECT-only verification of Phase 8 execution v9's full schema-authority
    chain, mirroring `verify_v8_schema_authority`. Calls `_verify_v8_authority_under_v9` rather
    than `verify_v8_schema_authority` directly: v9's own sanctioned ownership transfer of
    `_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME` changed v4's own live aggregate content a third time,
    which `verify_v8_schema_authority` (via its own `_verify_v7_authority_under_v8` ->
    `compute_owned_schema_fingerprint_v4` chain) would otherwise (correctly) treat as drift."""
    _verify_v8_authority_under_v9(conn)
    v9_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V9,),
    ).fetchone()
    if v9_row is None:
        raise Phase8ExecutionSchemaV9PrerequisiteError(
            f"missing {MIGRATION_VERSION_V9!r} ledger evidence"
        )
    if v9_row["migration_checksum"] != MIGRATION_CHECKSUM_V9:
        raise Phase8ExecutionSchemaDriftError(
            f"schema_migrations row for {MIGRATION_VERSION_V9!r} has checksum "
            f"{v9_row['migration_checksum']!r}, expected {MIGRATION_CHECKSUM_V9!r}"
        )
    live_fingerprint = compute_owned_schema_fingerprint_v9(conn)
    if not (live_fingerprint == v9_row["schema_fingerprint"] == OWNED_SCHEMA_FINGERPRINT_V9):
        raise Phase8ExecutionSchemaDriftError(
            f"live {MIGRATION_VERSION_V9!r} schema fingerprint {live_fingerprint!r}, ledger "
            f"fingerprint {v9_row['schema_fingerprint']!r}, and the immutable source-pinned "
            f"fingerprint {OWNED_SCHEMA_FINGERPRINT_V9!r} do not all three agree"
        )


def migrate_phase8_execution_schema_v9(
    conn: sqlite3.Connection,
    *,
    config_dir: Path = DEFAULT_CONFIG_DIR,
    fail_at: str | None = None,
    now: datetime | None = None,
) -> str:
    """Idempotent Phase 8 execution schema v9 migration entry point.

    Requires `migrate_phase8_execution_schema_v8` (and its full v1-v7/Phase 7B/Phase 7D/Phase 7E
    authority chain) to have already applied on this connection -- raises
    `Phase8ExecutionSchemaV9PrerequisiteError`/`Phase8ExecutionSchemaDriftError` fail-closed
    otherwise. Returns `"APPLIED"` the first time it runs, `"NOOP_ALREADY_APPLIED"` on every
    subsequent call (SELECT-only; no DDL/DML). `now`/`fail_at` mirror v1-v8's own injectable
    clock/failure seams. `config_dir` is threaded into `register_phase8_execution_sql_functions`,
    registered unconditionally on every call even though v9's own DDL needs no new UDF itself --
    mirroring v5/v6/v7/v8's same unconditional registration.

    Drops and recreates exactly the one v4-owned `trg_protective_exit_handoffs_ambiguous_
    reconciliation_transition` trigger (finding [Task 5C4A2]'s AMBIGUOUS-reconciliation replacement-
    evidence fix) -- no new table, index, or other trigger, and no v1-v8 DDL/checksum/fingerprint
    byte is edited. Predecessor identity is checked before v8's full authority chain (rather than
    after), mirroring v4's/v7's/v8's own ordering, so a tampered or already-transferred predecessor
    trigger is always reported as exactly that -- a narrow, specific
    `Phase8ExecutionSchemaPrerequisiteError` -- rather than being masked by the broader, less
    specific v8-chain failure `compute_owned_schema_fingerprint_v4` would otherwise (also
    correctly, but less informatively) raise first.
    """
    applied_at = _require_utc(now if now is not None else datetime.now(UTC))
    register_phase8_execution_sql_functions(conn, config_dir=config_dir)

    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (MIGRATION_VERSION_V9,),
        ).fetchone()
        if existing is not None:
            phase7b_v7 = conn.execute(
                "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                (phase7b_schema.MIGRATION_VERSION_V7,),
            ).fetchone()
            if phase7b_v7 is None:
                verify_v9_schema_authority(conn)
            else:
                verify_v9_schema_authority_under_phase7b_v7(conn)
            conn.execute("COMMIT")
            return "NOOP_ALREADY_APPLIED"

        predecessor = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='trigger' AND name=?",
            (_AMBIGUOUS_RECONCILIATION_TRIGGER_NAME,),
        ).fetchone()
        predecessor_material = (
            "" if predecessor is None else f"{predecessor['name']}:{predecessor['sql']}"
        )
        predecessor_fingerprint = hashlib.sha256(predecessor_material.encode("utf-8")).hexdigest()
        if predecessor_fingerprint != _PREDECESSOR_AMBIGUOUS_RECONCILIATION_TRIGGER_FINGERPRINT_V9:
            raise Phase8ExecutionSchemaPrerequisiteError(
                "unexpected protective_exit_handoffs ambiguous-reconciliation predecessor trigger "
                f"fingerprint {predecessor_fingerprint!r}"
            )

        try:
            verify_v8_schema_authority(conn)
        except Phase8ExecutionSchemaError as exc:
            raise Phase8ExecutionSchemaV9PrerequisiteError(
                f"migrate_phase8_execution_schema_v9 requires v8's full authority chain: {exc}"
            ) from exc

        conn.execute(DROP_AMBIGUOUS_RECONCILIATION_TRIGGER_DDL_V9)
        conn.execute(AMBIGUOUS_RECONCILIATION_TRIGGER_DDL_V9)
        if fail_at == "after_trigger":
            raise InjectedPhase8ExecutionMigrationFailure("after_trigger")

        violations = conn.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise RuntimeError(
                f"phase8 execution v9 migration produced FK violations: {violations}"
            )

        live_v4 = compute_owned_schema_fingerprint_v4(conn)
        if live_v4 != _SUCCESSOR_V4_FINGERPRINT_UNDER_V9:
            raise Phase8ExecutionSchemaDriftError(
                "new v9 successor trigger does not produce the sanctioned v4-under-v9 aggregate"
            )
        fingerprint = compute_owned_schema_fingerprint_v9(conn)
        if fingerprint != OWNED_SCHEMA_FINGERPRINT_V9:
            raise Phase8ExecutionSchemaDriftError(
                f"new {MIGRATION_VERSION_V9!r} fingerprint {fingerprint!r} does not match "
                "the source-pinned owned-schema fingerprint"
            )
        conn.execute(
            "INSERT INTO schema_migrations (migration_version, migration_checksum, "
            "schema_fingerprint, applied_at, application_version) VALUES (?, ?, ?, ?, ?)",
            (
                MIGRATION_VERSION_V9,
                MIGRATION_CHECKSUM_V9,
                fingerprint,
                _exact_epoch_microseconds(applied_at),
                "phase-8",
            ),
        )
        if fail_at == "after_ledger":
            raise InjectedPhase8ExecutionMigrationFailure("after_ledger")
        conn.execute("COMMIT")
        return "APPLIED"
    except Exception:
        conn.execute("ROLLBACK")
        raise


# Post-v9 Phase 7B v7 successor. All historical pins and verifiers above are
# sealed and remain unchanged; this authority level accepts exactly one new
# Phase 7B aggregate while independently re-verifying every Phase 8 ledger.
_SUCCESSOR_PHASE7B_FINGERPRINT_UNDER_PHASE7B_V7 = (
    "471606d78214e5048baf5f5f391747182c09132cbd443b95bc5f21513b63a19b"
)


def verify_v9_schema_authority_under_phase7b_v7(conn: sqlite3.Connection) -> None:
    """Verify the complete Phase 8 v1-v9 chain under the exact Phase 7B v7 aggregate."""
    known_phase7b_versions = {
        phase7b_schema.MIGRATION_VERSION,
        phase7b_schema.MIGRATION_VERSION_V2,
        phase7b_schema.MIGRATION_VERSION_V3,
        phase7b_schema.MIGRATION_VERSION_V4,
        phase7b_schema.MIGRATION_VERSION_V5,
        phase7b_schema.MIGRATION_VERSION_V6,
        phase7b_schema.MIGRATION_VERSION_V7,
    }
    observed_phase7b_versions = {
        row["migration_version"]
        for row in conn.execute(
            "SELECT migration_version FROM schema_migrations "
            "WHERE migration_version LIKE 'phase_7b_%'"
        ).fetchall()
    }
    unknown_phase7b_versions = observed_phase7b_versions - known_phase7b_versions
    if unknown_phase7b_versions:
        raise Phase8ExecutionSchemaDriftError(
            f"unknown Phase 7B successor ledger(s): {sorted(unknown_phase7b_versions)!r}"
        )
    v1_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION,),
    ).fetchone()
    live_v1 = compute_owned_schema_fingerprint(conn)
    if (
        v1_row is None
        or v1_row["migration_checksum"] != MIGRATION_CHECKSUM
        or not (v1_row["schema_fingerprint"] == live_v1 == _SUCCESSOR_TRIGGER_FINGERPRINT)
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v1 authority has drifted under Phase 7B v7")

    current_phase7b = phase7b_schema.compute_owned_schema_fingerprint(conn)
    if current_phase7b != _SUCCESSOR_PHASE7B_FINGERPRINT_UNDER_PHASE7B_V7:
        raise Phase8ExecutionSchemaDriftError(
            "Phase 8 sanctioned Phase 7B v7 aggregate fingerprint has drifted"
        )
    v5_phase7b = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (phase7b_schema.MIGRATION_VERSION_V5,),
    ).fetchone()
    if v5_phase7b is None:
        raise Phase8ExecutionSchemaDriftError("missing Phase 7B v5 ledger under v7")
    phase7b_schema._verify_v5_ledger_fingerprint_is_sanctioned_pre_v6_predecessor(v5_phase7b)
    phase7b_schema._verify_v6_ledger_and_fingerprint(conn)
    phase7b_schema._verify_v7_ledger_and_fingerprint(conn)

    for version, checksum, fingerprint_fn, source_fingerprint in zip(
        (
            phase7d_schema.MIGRATION_VERSION,
            phase7d_schema.MIGRATION_VERSION_V2,
            phase7d_schema.MIGRATION_VERSION_V3,
            phase7d_schema.MIGRATION_VERSION_V4,
            phase7d_schema.MIGRATION_VERSION_V5,
            phase7d_schema.MIGRATION_VERSION_V6,
            phase7d_schema.MIGRATION_VERSION_V7,
        ),
        (
            phase7d_schema.MIGRATION_CHECKSUM,
            phase7d_schema.MIGRATION_CHECKSUM_V2,
            phase7d_schema.MIGRATION_CHECKSUM_V3,
            phase7d_schema.MIGRATION_CHECKSUM_V4,
            phase7d_schema.MIGRATION_CHECKSUM_V5,
            phase7d_schema.MIGRATION_CHECKSUM_V6,
            phase7d_schema.MIGRATION_CHECKSUM_V7,
        ),
        (
            phase7d_schema.compute_owned_schema_fingerprint,
            phase7d_schema.compute_owned_schema_fingerprint_v2,
            phase7d_schema.compute_owned_schema_fingerprint_v3,
            phase7d_schema.compute_owned_schema_fingerprint_v4,
            phase7d_schema.compute_owned_schema_fingerprint_v5,
            phase7d_schema.compute_owned_schema_fingerprint_v6,
            phase7d_schema.compute_owned_schema_fingerprint_v7,
        ),
        _PHASE7D_SOURCE_FINGERPRINTS,
        strict=True,
    ):
        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (version,),
        ).fetchone()
        if (
            row is None
            or row["migration_checksum"] != checksum
            or not (row["schema_fingerprint"] == fingerprint_fn(conn) == source_fingerprint)
        ):
            raise Phase8ExecutionSchemaDriftError(
                f"Phase 7D predecessor {version!r} drifted under Phase 7B v7"
            )
    for version, checksum, fingerprint_fn, source_fingerprint in (
        (
            phase7e_schema.MIGRATION_VERSION,
            phase7e_schema.MIGRATION_CHECKSUM,
            phase7e_schema.compute_owned_schema_fingerprint,
            _PHASE7E_V1_FINGERPRINT,
        ),
        (
            phase7e_schema.MIGRATION_VERSION_V2,
            phase7e_schema.MIGRATION_CHECKSUM_V2,
            phase7e_schema.compute_owned_schema_fingerprint_v2,
            _PHASE7E_V2_FINGERPRINT,
        ),
        (
            phase7e_schema.MIGRATION_VERSION_V3,
            phase7e_schema.MIGRATION_CHECKSUM_V3,
            phase7e_schema.compute_owned_schema_fingerprint_v3,
            _PHASE7E_V3_FINGERPRINT,
        ),
    ):
        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (version,),
        ).fetchone()
        if (
            row is None
            or row["migration_checksum"] != checksum
            or not (row["schema_fingerprint"] == fingerprint_fn(conn) == source_fingerprint)
        ):
            raise Phase8ExecutionSchemaDriftError(
                f"Phase 7E predecessor {version!r} drifted under Phase 7B v7"
            )

    phase8_authorities = (
        (
            MIGRATION_VERSION_V2,
            MIGRATION_CHECKSUM_V2,
            compute_owned_schema_fingerprint_v2,
            OWNED_SCHEMA_FINGERPRINT_V2,
        ),
        (
            MIGRATION_VERSION_V5,
            MIGRATION_CHECKSUM_V5,
            compute_owned_schema_fingerprint_v5,
            OWNED_SCHEMA_FINGERPRINT_V5,
        ),
        (
            MIGRATION_VERSION_V6,
            MIGRATION_CHECKSUM_V6,
            compute_owned_schema_fingerprint_v6,
            OWNED_SCHEMA_FINGERPRINT_V6,
        ),
        (
            MIGRATION_VERSION_V7,
            MIGRATION_CHECKSUM_V7,
            compute_owned_schema_fingerprint_v7,
            OWNED_SCHEMA_FINGERPRINT_V7,
        ),
        (
            MIGRATION_VERSION_V8,
            MIGRATION_CHECKSUM_V8,
            compute_owned_schema_fingerprint_v8,
            OWNED_SCHEMA_FINGERPRINT_V8,
        ),
        (
            MIGRATION_VERSION_V9,
            MIGRATION_CHECKSUM_V9,
            compute_owned_schema_fingerprint_v9,
            OWNED_SCHEMA_FINGERPRINT_V9,
        ),
    )
    for version, checksum, fingerprint_fn, source_fingerprint in phase8_authorities:
        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (version,),
        ).fetchone()
        if (
            row is None
            or row["migration_checksum"] != checksum
            or not (row["schema_fingerprint"] == fingerprint_fn(conn) == source_fingerprint)
        ):
            raise Phase8ExecutionSchemaDriftError(
                f"Phase 8 authority {version!r} drifted under Phase 7B v7"
            )

    v3_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V3,),
    ).fetchone()
    if (
        v3_row is None
        or v3_row["migration_checksum"] != MIGRATION_CHECKSUM_V3
        or v3_row["schema_fingerprint"] != OWNED_SCHEMA_FINGERPRINT_V3
        or _compute_v3_fingerprint_excluding_close_state_trigger(conn)
        != _SUCCESSOR_V3_FINGERPRINT_UNDER_V4
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v3 authority drifted under Phase 7B v7")
    v4_row = conn.execute(
        "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
        "WHERE migration_version=?",
        (MIGRATION_VERSION_V4,),
    ).fetchone()
    if (
        v4_row is None
        or v4_row["migration_checksum"] != MIGRATION_CHECKSUM_V4
        or v4_row["schema_fingerprint"] != OWNED_SCHEMA_FINGERPRINT_V4
        or compute_owned_schema_fingerprint_v4(conn) != _SUCCESSOR_V4_FINGERPRINT_UNDER_V9
    ):
        raise Phase8ExecutionSchemaDriftError("Phase 8 v4 authority drifted under Phase 7B v7")
