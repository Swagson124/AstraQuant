"""Atomic materialization of durable OTO protective-order provenance.

This writer consumes only already-journaled broker evidence and Phase 7
admission authority.  It never talks to a broker and owns one
``Phase7BUnitOfWork`` transaction per public call.
"""

from __future__ import annotations

import math
import sqlite3
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Literal

from tradebot.core.identity import (
    build_oto_close_reservation_id,
    build_oto_position_episode_id,
    build_oto_protective_stop_id,
)
from tradebot.core.models import OrderSide
from tradebot.core.scaled_decimal import RoundingDirection, from_scaled_int, to_scaled_int
from tradebot.execution.admission.oto_protection_models import (
    LifecycleIds,
    OtoProtectionConflictError,
    OtoProtectionEvidenceError,
    OtoProtectionExpiryError,
    OtoProtectionLifecycleError,
    OtoProtectionNotFoundError,
    OtoProtectionRecord,
    OtoProtectionStateError,
)
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork
from tradebot.execution.idempotency import build_canonical_identity

_LIVE_CHILD_STATUSES = frozenset({"submitted", "partially_filled"})
_PARENT_FILLED_STATES = frozenset({"filled", "partially_filled"})

_ROW_EXISTS_IDENTIFIERS = {
    ("position_episodes", "position_episode_id"),
    ("close_reservations", "close_reservation_id"),
    ("protective_stops", "protective_stop_id"),
}


def _canonical_first_materialization_expiry(value: datetime) -> datetime:
    """Return canonical UTC expiry metadata without consulting wall time.

    Wall-time expiry applies only after replay lookup proves this is a first
    materialization; persisted replays must remain valid after their original
    expiry passes.
    """

    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise OtoProtectionExpiryError(
            f"expires_at must be an exact timezone-aware UTC datetime, got {value!r}"
        )
    return value.astimezone(UTC)


def _canonical_event_at(value: object) -> datetime:
    """Require the exact UTC event time used by one materialization."""

    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise OtoProtectionExpiryError(
            f"clock() must return an exact timezone-aware UTC datetime, got {value!r}"
        )
    return value.astimezone(UTC)


def _epoch_microseconds(value: datetime) -> int:
    """Convert a canonical event time without floating-point rounding."""

    delta = value - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _parse_utc_timestamp(field: str, raw: object) -> datetime:
    if type(raw) is not str:
        raise OtoProtectionEvidenceError(f"{field} must be an ISO-8601 UTC string")
    try:
        value = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise OtoProtectionEvidenceError(f"{field} is not valid ISO-8601: {raw!r}") from exc
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise OtoProtectionEvidenceError(f"{field} must be timezone-aware UTC")
    return value.astimezone(UTC)


def _require_db_int(field: str, value: object) -> int:
    if type(value) is not int:
        raise OtoProtectionEvidenceError(f"{field} must be an exact SQLite INTEGER")
    return value


def _scaled_numeric(
    field: str,
    value: object,
    scale: object,
    *,
    positive: bool,
) -> int:
    """Convert journal numeric evidence only when it is exactly representable."""

    if type(value) is bool or type(value) not in (int, float, str, Decimal):
        raise OtoProtectionEvidenceError(f"{field} must be numeric, not {type(value).__name__}")
    if type(value) is float and not math.isfinite(value):
        raise OtoProtectionEvidenceError(f"{field} must be finite")
    try:
        decimal_value = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise OtoProtectionEvidenceError(f"{field} must be a finite decimal number") from exc
    if not decimal_value.is_finite():
        raise OtoProtectionEvidenceError(f"{field} must be finite")
    if decimal_value.is_zero() and decimal_value.is_signed():
        raise OtoProtectionEvidenceError(f"{field} must not be signed zero")
    if positive and decimal_value <= 0:
        raise OtoProtectionEvidenceError(f"{field} must be positive")
    if not positive and decimal_value < 0:
        raise OtoProtectionEvidenceError(f"{field} must be nonnegative")
    try:
        scaled = to_scaled_int(decimal_value, scale, RoundingDirection.FLOOR)
        canonical = from_scaled_int(scaled, scale)
    except ValueError as exc:
        raise OtoProtectionEvidenceError(f"{field} has an invalid scale or magnitude") from exc
    if canonical != decimal_value:
        raise OtoProtectionEvidenceError(
            f"{field}={value!r} is not exactly representable at scale {scale!r}"
        )
    return scaled


def _require_canonical_broker_id(field: str, value: object) -> str:
    if type(value) is not str:
        raise OtoProtectionEvidenceError(f"{field} must be a canonical broker identifier")
    try:
        encoded = value.encode("ascii")
    except UnicodeEncodeError as exc:
        raise OtoProtectionEvidenceError(f"{field} must contain printable ASCII only") from exc
    if not 1 <= len(encoded) <= 128 or any(byte < 0x21 or byte > 0x7E for byte in encoded):
        raise OtoProtectionEvidenceError(f"{field} must be 1..128 printable non-space ASCII bytes")
    return value


def _row_exists(
    conn: sqlite3.Connection,
    table: Literal["position_episodes", "close_reservations", "protective_stops"],
    key_column: Literal["position_episode_id", "close_reservation_id", "protective_stop_id"],
    key: str,
) -> bool:
    """Return whether one allowlisted lifecycle row exists by its fixed key."""

    if (table, key_column) not in _ROW_EXISTS_IDENTIFIERS:
        raise ValueError("table and key_column must be an allowlisted lifecycle identifier pair")
    return (
        conn.execute(f"SELECT 1 FROM {table} WHERE {key_column} = ?", (key,)).fetchone() is not None
    )


def _raise_conflict_if_any_partial_chain(conn: sqlite3.Connection, ids: LifecycleIds) -> None:
    """Reject crash-shaped partial lifecycle materialization before any DML."""

    present = {
        "episode": _row_exists(conn, "position_episodes", "position_episode_id", ids.episode_id),
        "close": _row_exists(conn, "close_reservations", "close_reservation_id", ids.close_id),
        "stop": _row_exists(conn, "protective_stops", "protective_stop_id", ids.stop_id),
    }
    if any(present.values()) and not all(present.values()):
        raise OtoProtectionConflictError(f"partial OTO protection chain: {present!r}")


def _raise_conflict_if_competing_close_obligation(
    conn: sqlite3.Connection, ids: LifecycleIds
) -> None:
    """Reject a nonterminal close obligation other than this OTO child close."""

    rows = conn.execute(
        """
        SELECT close_reservation_id, reservation_kind, state
        FROM close_reservations
        WHERE position_episode_id = ?
          AND close_reservation_id != ?
          AND state IN (
              'RESERVED', 'CLAIMED', 'SUBMITTED', 'PARTIALLY_FILLED',
              'UNCONFIRMED', 'CANCELLATION_PENDING'
          )
        ORDER BY close_reservation_id
        """,
        (ids.episode_id, ids.close_id),
    ).fetchall()
    if rows:
        obligations = [
            (row["close_reservation_id"], row["reservation_kind"], row["state"]) for row in rows
        ]
        raise OtoProtectionConflictError(
            f"competing nonterminal close obligation(s): {obligations!r}"
        )


def _row_to_record(row: sqlite3.Row) -> OtoProtectionRecord:
    return OtoProtectionRecord(
        position_episode_id=row["position_episode_id"],
        entry_reservation_id=row["entry_reservation_id"],
        contingent_authorization_id=row["contingent_authorization_id"],
        expected_child_spec_id=row["expected_child_spec_id"],
        parent_client_order_id=row["parent_client_order_id"],
        opening_fill_id=row["opening_fill_id"],
        child_client_order_id=row["child_client_order_id"],
        close_reservation_id=row["close_reservation_id"],
        protective_stop_id=row["protective_stop_id"],
        strategy_id=row["strategy_id"],
        symbol=row["symbol"],
        covered_quantity=_require_db_int(
            "protective_stops.covered_quantity", row["covered_quantity"]
        ),
        quantity_scale=_require_db_int("protective_stops.quantity_scale", row["quantity_scale"]),
        stop_price=_require_db_int("protective_stops.stop_price", row["stop_price"]),
        limit_price=(
            None
            if row["limit_price"] is None
            else _require_db_int("protective_stops.limit_price", row["limit_price"])
        ),
        price_scale=_require_db_int("protective_stops.price_scale", row["price_scale"]),
        expires_at=_parse_utc_timestamp("close_reservations.expires_at", row["expires_at"]),
    )


def _load_existing_record(
    conn: sqlite3.Connection, parent_client_order_id: str
) -> OtoProtectionRecord | None:
    row = conn.execute(
        """
        SELECT pe.position_episode_id, er.entry_reservation_id,
               cpa.contingent_authorization_id, oec.expected_child_spec_id,
               er.claimed_client_order_id AS parent_client_order_id,
               pe.opening_fill_id, oc.child_client_order_id,
               cr.close_reservation_id, ps.protective_stop_id,
               pe.strategy_id, pe.symbol, ps.covered_quantity,
               ps.quantity_scale, ps.stop_price, ps.limit_price, ps.price_scale, cr.expires_at,
               ps.state AS protective_stop_state, cpa.state AS cpa_state,
               child_order.status AS child_order_status
        FROM entry_reservations AS er
        JOIN position_episodes AS pe
          ON pe.opening_entry_reservation_id = er.entry_reservation_id
        JOIN contingent_protective_authorizations AS cpa
          ON cpa.entry_reservation_id = er.entry_reservation_id
         AND cpa.position_episode_id = pe.position_episode_id
        JOIN oto_expected_children AS oec
          ON oec.contingent_authorization_id = cpa.contingent_authorization_id
        JOIN oto_children AS oc
          ON oc.expected_child_spec_id = oec.expected_child_spec_id
        JOIN orders AS child_order
          ON child_order.client_order_id = oc.child_client_order_id
        JOIN close_reservations AS cr
          ON cr.position_episode_id = pe.position_episode_id
         AND cr.originating_contingent_authorization_id = cpa.contingent_authorization_id
         AND cr.parent_entry_reservation_id = er.entry_reservation_id
         AND cr.claimed_client_order_id = oc.child_client_order_id
        JOIN protective_stops AS ps
          ON ps.close_reservation_id = cr.close_reservation_id
         AND ps.position_episode_id = pe.position_episode_id
        WHERE er.claimed_client_order_id = ?
          AND cr.reservation_kind = 'protective_stop'
          AND ps.protection_mode = 'oto_stop_attached'
        """,
        (parent_client_order_id,),
    ).fetchone()
    if row is None:
        return None
    if row["cpa_state"] != "CONVERTED":
        raise OtoProtectionStateError(
            f"materialized contingent authorization is {row['cpa_state']!r}, not CONVERTED"
        )
    if row["child_order_status"] not in _LIVE_CHILD_STATUSES:
        raise OtoProtectionStateError(
            f"materialized child order is {row['child_order_status']!r}, not live"
        )
    if row["protective_stop_state"] != "ACTIVE":
        raise OtoProtectionStateError(
            f"materialized protective stop is {row['protective_stop_state']!r}, not ACTIVE"
        )
    return _row_to_record(row)


def _verify_exact_replay(
    record: OtoProtectionRecord, opening_fill_id: str, expires_at: datetime
) -> OtoProtectionRecord:
    mismatches: dict[str, tuple[object, object]] = {}
    if record.opening_fill_id != opening_fill_id:
        mismatches["opening_fill_id"] = (record.opening_fill_id, opening_fill_id)
    if record.expires_at != expires_at:
        mismatches["expires_at"] = (record.expires_at, expires_at)
    if mismatches:
        raise OtoProtectionConflictError(f"OTO protection replay disagrees: {mismatches!r}")
    return record


def _raise_conflict_for_partial_materialization(
    conn: sqlite3.Connection, entry: sqlite3.Row, parent: sqlite3.Row
) -> LifecycleIds | None:
    """Reject any deterministic lifecycle residue before a new write begins."""

    episode_id = build_oto_position_episode_id(parent["client_order_id"])
    expected = conn.execute(
        """
        SELECT oec.expected_child_spec_id
        FROM contingent_protective_authorizations AS cpa
        JOIN oto_expected_children AS oec
          ON oec.contingent_authorization_id = cpa.contingent_authorization_id
        WHERE cpa.entry_reservation_id = ?
        """,
        (entry["entry_reservation_id"],),
    ).fetchone()
    if expected is None:
        if _row_exists(conn, "position_episodes", "position_episode_id", episode_id):
            raise OtoProtectionConflictError("partial OTO protection chain has an episode only")
        return None
    expected_child_spec_id = expected["expected_child_spec_id"]
    ids = LifecycleIds(
        episode_id=episode_id,
        close_id=build_oto_close_reservation_id(expected_child_spec_id),
        stop_id=build_oto_protective_stop_id(expected_child_spec_id),
    )
    _raise_conflict_if_any_partial_chain(conn, ids)
    return ids


def _load_and_validate_parent(
    conn: sqlite3.Connection, parent_client_order_id: str
) -> tuple[sqlite3.Row, sqlite3.Row]:
    if type(parent_client_order_id) is not str or not parent_client_order_id:
        raise OtoProtectionEvidenceError("parent_client_order_id must be a nonempty exact str")
    entry = conn.execute(
        "SELECT * FROM entry_reservations WHERE claimed_client_order_id = ?",
        (parent_client_order_id,),
    ).fetchone()
    if entry is None:
        raise OtoProtectionNotFoundError(
            f"no entry reservation claims parent {parent_client_order_id!r}"
        )
    parent = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?", (parent_client_order_id,)
    ).fetchone()
    if parent is None:
        raise OtoProtectionNotFoundError(f"parent order {parent_client_order_id!r} is absent")
    if entry["expected_client_order_id"] != parent_client_order_id:
        raise OtoProtectionEvidenceError("entry expected/claimed parent identity disagrees")
    if entry["state"] not in {"SUBMITTED", "PARTIALLY_FILLED", "FILLED"}:
        raise OtoProtectionStateError(f"entry reservation state {entry['state']!r} is not fillable")
    if _require_db_int("entry_reservations.released_quantity", entry["released_quantity"]) != 0:
        raise OtoProtectionStateError("entry reservation has released quantity")
    if parent["strategy_id"] != entry["strategy_id"] or parent["symbol"] != entry["symbol"]:
        raise OtoProtectionEvidenceError("parent order strategy/symbol disagrees with entry")
    if parent["side"] != "buy":
        raise OtoProtectionEvidenceError("opening parent order must be buy-side")
    if parent["status"] not in _PARENT_FILLED_STATES:
        raise OtoProtectionStateError(f"parent order state {parent['status']!r} is not filled")
    _require_canonical_broker_id("orders.broker_order_id", parent["broker_order_id"])
    envelope = conn.execute(
        "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
        (entry["trigger_key"],),
    ).fetchone()
    if envelope is None:
        raise OtoProtectionNotFoundError("parent trigger signal envelope is absent")
    expected_canonical_identity = build_canonical_identity(
        entry["strategy_id"],
        entry["symbol"],
        OrderSide.BUY,
        _parse_utc_timestamp("trigger_signal_envelopes.decision_time", envelope["decision_time"]),
    )
    if parent["canonical_identity"] != expected_canonical_identity:
        raise OtoProtectionEvidenceError("parent canonical identity disagrees with its envelope")
    quantity_scale = _require_db_int("entry_reservations.quantity_scale", entry["quantity_scale"])
    parent_quantity = _scaled_numeric(
        "orders.quantity", parent["quantity"], quantity_scale, positive=True
    )
    if parent_quantity != _require_db_int(
        "entry_reservations.original_quantity", entry["original_quantity"]
    ):
        raise OtoProtectionEvidenceError("parent quantity disagrees with reserved quantity")
    return entry, parent


def _load_and_validate_parent_fills(
    conn: sqlite3.Connection, parent: sqlite3.Row, opening_fill_id: str
) -> list[sqlite3.Row]:
    if type(opening_fill_id) is not str or not opening_fill_id:
        raise OtoProtectionEvidenceError("opening_fill_id must be a nonempty exact str")
    opening_row = conn.execute(
        "SELECT * FROM fills WHERE fill_id = ?", (opening_fill_id,)
    ).fetchone()
    if opening_row is None:
        raise OtoProtectionNotFoundError(f"opening fill {opening_fill_id!r} is absent")
    if opening_row["client_order_id"] != parent["client_order_id"]:
        raise OtoProtectionEvidenceError("opening fill belongs to a different parent")
    rows = conn.execute(
        "SELECT * FROM fills WHERE client_order_id = ? ORDER BY filled_at, fill_id",
        (parent["client_order_id"],),
    ).fetchall()
    if not rows or not any(row["fill_id"] == opening_fill_id for row in rows):
        raise OtoProtectionNotFoundError(
            f"opening fill {opening_fill_id!r} is absent for parent order"
        )
    entry = conn.execute(
        "SELECT * FROM entry_reservations WHERE claimed_client_order_id = ?",
        (parent["client_order_id"],),
    ).fetchone()
    if entry is None:
        raise OtoProtectionNotFoundError("parent entry reservation disappeared")
    quantity_scale = _require_db_int("entry_reservations.quantity_scale", entry["quantity_scale"])
    price_scale = _require_db_int("entry_reservations.price_scale", entry["price_scale"])
    total_quantity = 0
    weighted_price = 0
    for row in rows:
        if row["client_order_id"] != parent["client_order_id"]:
            raise OtoProtectionEvidenceError("fill belongs to a different parent")
        if row["symbol"] != parent["symbol"] or row["side"] != "buy":
            raise OtoProtectionEvidenceError("fill symbol/side disagrees with parent")
        quantity = _scaled_numeric("fills.quantity", row["quantity"], quantity_scale, positive=True)
        price = _scaled_numeric("fills.price", row["price"], price_scale, positive=True)
        _parse_utc_timestamp("fills.filled_at", row["filled_at"])
        total_quantity += quantity
        weighted_price += quantity * price
    parent_quantity = _scaled_numeric(
        "orders.quantity", parent["quantity"], quantity_scale, positive=True
    )
    parent_filled = _scaled_numeric(
        "orders.filled_quantity", parent["filled_quantity"], quantity_scale, positive=True
    )
    if total_quantity > parent_quantity:
        raise OtoProtectionEvidenceError("journaled fills overfill the parent order")
    if total_quantity != parent_filled:
        raise OtoProtectionEvidenceError(
            "journaled fill total disagrees with parent filled quantity"
        )
    # A weighted average of exact fills/quantities need not itself be exact
    # at price_scale (e.g. 3 @ $440.00 + 7 @ $450.01 averages to a repeating
    # decimal) -- only each individual fill price must be exact (already
    # enforced above via `_scaled_numeric`). Floor to price_scale, matching
    # the authoritative weighted-numerator technique in
    # `ExecutionLifecycleStore` and `SimulatedExecutionHandler`.
    expected_average = weighted_price // total_quantity
    actual_average = _scaled_numeric(
        "orders.filled_avg_price", parent["filled_avg_price"], price_scale, positive=True
    )
    if expected_average != actual_average:
        raise OtoProtectionEvidenceError("parent average price disagrees with exact fill economics")
    return [opening_row, *(row for row in rows if row["fill_id"] != opening_fill_id)]


def _verify_replay_synchronization(
    conn: sqlite3.Connection,
    entry: sqlite3.Row,
    parent: sqlite3.Row,
    fills: list[sqlite3.Row],
    record: OtoProtectionRecord,
) -> None:
    """Prove already-persisted entry/episode evidence is still exactly

    synchronized with the freshly revalidated parent/fill aggregate before a
    replay returns its ACTIVE record. Read-only: issues no DML and never
    reapplies first-materialization wall-clock expiry freshness.
    """

    quantity_scale = _require_db_int("entry_reservations.quantity_scale", entry["quantity_scale"])
    price_scale = _require_db_int("entry_reservations.price_scale", entry["price_scale"])
    filled = _scaled_numeric(
        "orders.filled_quantity", parent["filled_quantity"], quantity_scale, positive=True
    )
    original = _require_db_int("entry_reservations.original_quantity", entry["original_quantity"])
    remaining = original - filled
    expected_state = "FILLED" if remaining == 0 else "PARTIALLY_FILLED"
    if (
        entry["state"] != expected_state
        or _require_db_int("entry_reservations.filled_quantity", entry["filled_quantity"]) != filled
        or _require_db_int("entry_reservations.remaining_quantity", entry["remaining_quantity"])
        != remaining
        or _require_db_int("entry_reservations.released_quantity", entry["released_quantity"]) != 0
    ):
        raise OtoProtectionEvidenceError(
            "persisted entry reservation disagrees with exact fill economics"
        )

    episode = conn.execute(
        "SELECT * FROM position_episodes WHERE position_episode_id = ?",
        (record.position_episode_id,),
    ).fetchone()
    if episode is None:
        raise OtoProtectionEvidenceError("materialized position episode is absent")
    avg_price = _scaled_numeric(
        "orders.filled_avg_price", parent["filled_avg_price"], price_scale, positive=True
    )
    opening_fill = fills[0]
    if (
        episode["state"] != "OPEN"
        or episode["opening_entry_reservation_id"] != entry["entry_reservation_id"]
        or episode["opening_fill_id"] != opening_fill["fill_id"]
        or _require_db_int("position_episodes.quantity_scale", episode["quantity_scale"])
        != quantity_scale
        or _require_db_int("position_episodes.price_scale", episode["price_scale"]) != price_scale
        or _require_db_int(
            "position_episodes.max_attributed_quantity_reached",
            episode["max_attributed_quantity_reached"],
        )
        != filled
        or _require_db_int(
            "position_episodes.actual_avg_entry_price", episode["actual_avg_entry_price"]
        )
        != avg_price
    ):
        raise OtoProtectionEvidenceError(
            "materialized position episode disagrees with exact fill economics"
        )

    close = conn.execute(
        "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
        (record.close_reservation_id,),
    ).fetchone()
    stop = conn.execute(
        "SELECT * FROM protective_stops WHERE protective_stop_id = ?",
        (record.protective_stop_id,),
    ).fetchone()
    child = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?",
        (record.child_client_order_id,),
    ).fetchone()
    if close is None or stop is None or child is None:
        raise OtoProtectionEvidenceError("materialized protection accounting is incomplete")
    close_granted = _require_db_int(
        "close_reservations.granted_quantity", close["granted_quantity"]
    )
    close_filled = _require_db_int("close_reservations.filled_quantity", close["filled_quantity"])
    close_released = _require_db_int(
        "close_reservations.released_quantity", close["released_quantity"]
    )
    close_remaining = _require_db_int(
        "close_reservations.remaining_quantity", close["remaining_quantity"]
    )
    child_quantity = _scaled_numeric(
        "child orders.quantity", child["quantity"], quantity_scale, positive=True
    )
    child_filled = _scaled_numeric(
        "child orders.filled_quantity", child["filled_quantity"], quantity_scale, positive=False
    )
    child_stop = _scaled_numeric(
        "child orders.stop_price", child["stop_price"], price_scale, positive=True
    )
    child_limit = (
        None
        if child["limit_price"] is None
        else _scaled_numeric(
            "child orders.limit_price", child["limit_price"], price_scale, positive=True
        )
    )
    stop_limit = (
        None
        if stop["limit_price"] is None
        else _require_db_int("protective_stops.limit_price", stop["limit_price"])
    )
    expected_close_states = {"PARTIALLY_FILLED"} if child_filled else {"CLAIMED", "SUBMITTED"}
    if (
        close["position_episode_id"] != record.position_episode_id
        or close["parent_entry_reservation_id"] != entry["entry_reservation_id"]
        or close["reservation_kind"] != "protective_stop"
        or close["claimed_client_order_id"] != record.child_client_order_id
        or close["quantity_scale"] != quantity_scale
        or close_granted != child_quantity
        or close_filled != child_filled
        or close_remaining != close_granted - close_filled - close_released
        or close["state"] not in expected_close_states
        or stop["state"] != "ACTIVE"
        or stop["position_episode_id"] != record.position_episode_id
        or stop["close_reservation_id"] != record.close_reservation_id
        or stop["quantity_scale"] != quantity_scale
        or _require_db_int("protective_stops.stop_price", stop["stop_price"]) != child_stop
        or stop_limit != child_limit
        or record.stop_price != child_stop
        or record.limit_price != child_limit
        or _require_db_int("protective_stops.covered_quantity", stop["covered_quantity"])
        != close_remaining
    ):
        raise OtoProtectionEvidenceError(
            "materialized protection accounting disagrees with current lifecycle"
        )


def _synchronize_entry_reservation(
    conn: sqlite3.Connection,
    entry: sqlite3.Row,
    parent: sqlite3.Row,
    fills: list[sqlite3.Row],
) -> sqlite3.Row:
    del fills
    quantity_scale = _require_db_int("entry_reservations.quantity_scale", entry["quantity_scale"])
    filled = _scaled_numeric(
        "orders.filled_quantity", parent["filled_quantity"], quantity_scale, positive=True
    )
    original = _require_db_int("entry_reservations.original_quantity", entry["original_quantity"])
    if filled > original:
        raise OtoProtectionEvidenceError("parent fill exceeds entry reservation")
    remaining = original - filled
    derived_state = "FILLED" if remaining == 0 else "PARTIALLY_FILLED"
    expected_parent_state = "filled" if remaining == 0 else "partially_filled"
    if parent["status"] != expected_parent_state:
        raise OtoProtectionEvidenceError("parent status disagrees with exact fill economics")
    if (
        entry["state"] == derived_state
        and entry["filled_quantity"] == filled
        and entry["remaining_quantity"] == remaining
    ):
        return entry
    conn.execute(
        "UPDATE entry_reservations SET state = ?, filled_quantity = ?, remaining_quantity = ? "
        "WHERE entry_reservation_id = ?",
        (derived_state, filled, remaining, entry["entry_reservation_id"]),
    )
    row = conn.execute(
        "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
        (entry["entry_reservation_id"],),
    ).fetchone()
    if row is None:
        raise OtoProtectionEvidenceError("synchronized entry reservation could not be read back")
    return row


def _open_position_episode(
    conn: sqlite3.Connection,
    entry: sqlite3.Row,
    parent: sqlite3.Row,
    fills: list[sqlite3.Row],
) -> sqlite3.Row:
    if not fills:
        raise OtoProtectionNotFoundError("validated opening-fill collection is empty")
    opening_fill = fills[0]
    opening_fill_id = opening_fill["fill_id"]
    quantity_scale = _require_db_int("entry_reservations.quantity_scale", entry["quantity_scale"])
    price_scale = _require_db_int("entry_reservations.price_scale", entry["price_scale"])
    filled = _scaled_numeric(
        "orders.filled_quantity", parent["filled_quantity"], quantity_scale, positive=True
    )
    avg_price = _scaled_numeric(
        "orders.filled_avg_price", parent["filled_avg_price"], price_scale, positive=True
    )
    episode_id = build_oto_position_episode_id(parent["client_order_id"])
    conn.execute(
        """
        INSERT INTO position_episodes (
            position_episode_id, symbol, strategy_id, opened_at, state,
            max_attributed_quantity_reached, quantity_scale,
            actual_avg_entry_price, price_scale, opening_entry_reservation_id,
            opening_fill_id
        ) VALUES (?, ?, ?, ?, 'OPEN', ?, ?, ?, ?, ?, ?)
        """,
        (
            episode_id,
            entry["symbol"],
            entry["strategy_id"],
            _parse_utc_timestamp("fills.filled_at", opening_fill["filled_at"]).isoformat(),
            filled,
            quantity_scale,
            avg_price,
            price_scale,
            entry["entry_reservation_id"],
            opening_fill_id,
        ),
    )
    row = conn.execute(
        "SELECT * FROM position_episodes WHERE position_episode_id = ?", (episode_id,)
    ).fetchone()
    if row is None:
        raise OtoProtectionEvidenceError("new position episode could not be read back")
    return row


def _load_and_validate_oto_authority(
    conn: sqlite3.Connection, entry: sqlite3.Row, episode: sqlite3.Row
) -> tuple[sqlite3.Row, sqlite3.Row, sqlite3.Row, sqlite3.Row, int | None]:
    cpa = conn.execute(
        "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
        (entry["entry_reservation_id"],),
    ).fetchone()
    if cpa is None:
        raise OtoProtectionNotFoundError("contingent protective authorization is absent")
    if cpa["state"] != "CONVERTED":
        raise OtoProtectionStateError(f"contingent authorization is {cpa['state']!r}")
    if cpa["position_episode_id"] not in {None, episode["position_episode_id"]}:
        raise OtoProtectionConflictError("contingent authorization already names an episode")
    expected = conn.execute(
        "SELECT * FROM oto_expected_children WHERE contingent_authorization_id = ?",
        (cpa["contingent_authorization_id"],),
    ).fetchone()
    if expected is None:
        raise OtoProtectionNotFoundError("expected OTO child specification is absent")
    child_link = conn.execute(
        "SELECT * FROM oto_children WHERE expected_child_spec_id = ?",
        (expected["expected_child_spec_id"],),
    ).fetchone()
    if child_link is None:
        raise OtoProtectionNotFoundError("resolved OTO child link is absent")
    child = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?", (child_link["child_client_order_id"],)
    ).fetchone()
    if child is None:
        raise OtoProtectionNotFoundError("resolved child order is absent")

    has_limit_companion = (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' "
            "AND name='oto_expected_child_protective_limits'"
        ).fetchone()
        is not None
    )
    expected_limit: int | None = None
    if has_limit_companion:
        companion = conn.execute(
            "SELECT protective_order_type, limit_price "
            "FROM oto_expected_child_protective_limits WHERE expected_child_spec_id=?",
            (expected["expected_child_spec_id"],),
        ).fetchone()
        if companion is None or companion["protective_order_type"] != expected["order_type"]:
            raise OtoProtectionEvidenceError(
                "protective child limit authority is absent or drifted"
            )
        if companion["limit_price"] is not None:
            expected_limit = _require_db_int(
                "oto_expected_child_protective_limits.limit_price",
                companion["limit_price"],
            )
        if expected["order_type"] == "stop_limit":
            expected_stop = _require_db_int("expected.stop_price", expected["stop_price"])
            if expected_limit is None or expected_limit <= 0 or expected_limit >= expected_stop:
                raise OtoProtectionEvidenceError(
                    "STOP_LIMIT child has invalid durable limit authority"
                )
        elif expected_limit is not None:
            raise OtoProtectionEvidenceError("plain STOP child has unexpected limit authority")
    elif expected["order_type"] != "stop":
        raise OtoProtectionEvidenceError("STOP_LIMIT child lacks durable limit authority")

    quantity_scale = _require_db_int("entry_reservations.quantity_scale", entry["quantity_scale"])
    price_scale = _require_db_int("entry_reservations.price_scale", entry["price_scale"])
    filled = _require_db_int("entry_reservations.filled_quantity", entry["filled_quantity"])
    if any(
        _require_db_int(name, value) != filled
        for name, value in (
            ("cpa.activated_quantity", cpa["activated_quantity"]),
            ("cpa.converted_quantity", cpa["converted_quantity"]),
            ("oto_expected_children.max_quantity", expected["max_quantity"]),
            (
                "position_episodes.max_attributed_quantity_reached",
                episode["max_attributed_quantity_reached"],
            ),
        )
    ):
        raise OtoProtectionEvidenceError("OTO authority quantity does not cover the opening fill")
    authorized = _require_db_int("cpa.authorized_quantity", cpa["authorized_quantity"])
    released = _require_db_int("cpa.released_quantity", cpa["released_quantity"])
    remaining = _require_db_int("entry.remaining_quantity", entry["remaining_quantity"])
    if authorized != filled + remaining + released:
        raise OtoProtectionEvidenceError("contingent authorization accounting is inconsistent")
    if (
        cpa["parent_client_order_id"] != entry["claimed_client_order_id"]
        or expected["parent_client_order_id"] != entry["claimed_client_order_id"]
        or cpa["symbol"] != entry["symbol"]
        or expected["symbol"] != entry["symbol"]
        or child["symbol"] != entry["symbol"]
        or cpa["strategy_id"] != entry["strategy_id"]
        or child["strategy_id"] != entry["strategy_id"]
    ):
        raise OtoProtectionEvidenceError("OTO parent/strategy/symbol authority disagrees")
    if (
        _require_db_int("cpa.quantity_scale", cpa["quantity_scale"]) != quantity_scale
        or _require_db_int("expected.quantity_scale", expected["quantity_scale"]) != quantity_scale
        or _require_db_int("expected.price_scale", expected["price_scale"]) != price_scale
    ):
        raise OtoProtectionEvidenceError("OTO authority scales disagree")
    if child["side"] != "sell" or child["side"] != expected["side"]:
        raise OtoProtectionEvidenceError("resolved OTO child must be sell-side")
    if (
        child["order_type"] != expected["order_type"]
        or child["time_in_force"] != expected["time_in_force"]
    ):
        raise OtoProtectionEvidenceError("resolved OTO child terms disagree")
    if child["status"] not in _LIVE_CHILD_STATUSES:
        raise OtoProtectionStateError(f"resolved child state {child['status']!r} is not live")
    _require_canonical_broker_id("child orders.broker_order_id", child["broker_order_id"])
    child_quantity = _scaled_numeric(
        "child orders.quantity", child["quantity"], quantity_scale, positive=True
    )
    child_filled = _scaled_numeric(
        "child orders.filled_quantity", child["filled_quantity"], quantity_scale, positive=False
    )
    child_stop = _scaled_numeric(
        "child orders.stop_price", child["stop_price"], price_scale, positive=True
    )
    child_limit = (
        None
        if child["limit_price"] is None
        else _scaled_numeric(
            "child orders.limit_price", child["limit_price"], price_scale, positive=True
        )
    )
    if child_quantity != expected["max_quantity"] or child_stop != expected["stop_price"]:
        raise OtoProtectionEvidenceError(
            "resolved child quantity/stop disagrees with expected child"
        )
    if child_limit != expected_limit:
        raise OtoProtectionEvidenceError(
            "resolved child limit disagrees with durable protective limit authority"
        )
    if child["status"] == "submitted" and child_filled != 0:
        raise OtoProtectionEvidenceError("submitted OTO child must have zero filled quantity")
    if child["status"] == "partially_filled" and not 0 < child_filled < child_quantity:
        raise OtoProtectionEvidenceError("partially filled OTO child has inconsistent quantity")

    conn.execute(
        "UPDATE contingent_protective_authorizations SET position_episode_id = ? "
        "WHERE contingent_authorization_id = ? AND position_episode_id IS NULL",
        (episode["position_episode_id"], cpa["contingent_authorization_id"]),
    )
    linked_cpa = conn.execute(
        "SELECT * FROM contingent_protective_authorizations WHERE contingent_authorization_id = ?",
        (cpa["contingent_authorization_id"],),
    ).fetchone()
    if linked_cpa is None or linked_cpa["position_episode_id"] != episode["position_episode_id"]:
        raise OtoProtectionEvidenceError("contingent authorization episode link failed")
    return linked_cpa, expected, child_link, child, expected_limit


def _synchronize_partial_entry_protection(
    conn: sqlite3.Connection,
    entry: sqlite3.Row,
    episode: sqlite3.Row,
    parent: sqlite3.Row,
) -> None:
    """Resize every mutable OTO authority owner to the authenticated open quantity."""

    quantity_scale = _require_db_int("entry.quantity_scale", entry["quantity_scale"])
    price_scale = _require_db_int("entry.price_scale", entry["price_scale"])
    filled = _require_db_int("entry.filled_quantity", entry["filled_quantity"])
    original = _require_db_int("entry.original_quantity", entry["original_quantity"])
    remaining = _require_db_int("entry.remaining_quantity", entry["remaining_quantity"])
    released = _require_db_int("entry.released_quantity", entry["released_quantity"])
    if filled <= 0 or filled + remaining + released != original:
        raise OtoProtectionEvidenceError("partial-entry quantity chain is inconsistent")
    avg_price = _scaled_numeric(
        "orders.filled_avg_price", parent["filled_avg_price"], price_scale, positive=True
    )
    cpa = conn.execute(
        "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id=?",
        (entry["entry_reservation_id"],),
    ).fetchone()
    if (
        cpa is None
        or cpa["state"] not in {"FULLY_ACTIVE", "CONVERTED"}
        or cpa["authorized_quantity"] != original
        or cpa["released_quantity"] != released
        or cpa["position_episode_id"] not in {None, episode["position_episode_id"]}
    ):
        raise OtoProtectionEvidenceError("contingent authority cannot be resized safely")
    expected = conn.execute(
        "SELECT * FROM oto_expected_children WHERE contingent_authorization_id=?",
        (cpa["contingent_authorization_id"],),
    ).fetchone()
    if expected is None:
        raise OtoProtectionNotFoundError("expected OTO child specification is absent")
    child_link = conn.execute(
        "SELECT * FROM oto_children WHERE expected_child_spec_id=?",
        (expected["expected_child_spec_id"],),
    ).fetchone()
    if child_link is None:
        raise OtoProtectionNotFoundError("resolved OTO child link is absent")
    child = conn.execute(
        "SELECT * FROM orders WHERE client_order_id=?",
        (child_link["child_client_order_id"],),
    ).fetchone()
    if child is None or child["status"] not in {*_LIVE_CHILD_STATUSES, "held"}:
        raise OtoProtectionStateError("resolved OTO child is not live")
    child_filled = _scaled_numeric(
        "child orders.filled_quantity", child["filled_quantity"], quantity_scale, positive=False
    )
    if child_filled > filled:
        raise OtoProtectionEvidenceError("protective child fill exceeds partial entry fill")

    conn.execute(
        "UPDATE contingent_protective_authorizations SET state='CONVERTED', "
        "activated_quantity=?, converted_quantity=?, position_episode_id=? "
        "WHERE contingent_authorization_id=?",
        (filled, filled, episode["position_episode_id"], cpa["contingent_authorization_id"]),
    )
    conn.execute(
        "UPDATE oto_expected_children SET max_quantity=? WHERE expected_child_spec_id=?",
        (filled, expected["expected_child_spec_id"]),
    )
    conn.execute(
        "UPDATE position_episodes SET max_attributed_quantity_reached=?, "
        "actual_avg_entry_price=? WHERE position_episode_id=?",
        (filled, avg_price, episode["position_episode_id"]),
    )
    conn.execute(
        "UPDATE orders SET quantity=?, status='submitted' WHERE client_order_id=?",
        (float(from_scaled_int(filled, quantity_scale)), child_link["child_client_order_id"]),
    )

    close_id = build_oto_close_reservation_id(expected["expected_child_spec_id"])
    close = conn.execute(
        "SELECT * FROM close_reservations WHERE close_reservation_id=?", (close_id,)
    ).fetchone()
    if close is None:
        return
    close_filled = _require_db_int("close.filled_quantity", close["filled_quantity"])
    close_released = _require_db_int("close.released_quantity", close["released_quantity"])
    close_remaining = filled - close_filled - close_released
    if close_remaining < 0 or close["reservation_kind"] != "protective_stop":
        raise OtoProtectionEvidenceError("existing protection cannot be resized safely")
    conn.execute(
        "UPDATE close_reservations SET requested_quantity=?, granted_quantity=?, "
        "remaining_quantity=? WHERE close_reservation_id=?",
        (filled, filled, close_remaining, close_id),
    )
    conn.execute(
        "UPDATE protective_stops SET covered_quantity=? WHERE close_reservation_id=?",
        (close_remaining, close_id),
    )


def _materialize_close_and_stop(
    conn: sqlite3.Connection,
    entry: sqlite3.Row,
    episode: sqlite3.Row,
    authority: tuple[sqlite3.Row, sqlite3.Row, sqlite3.Row, sqlite3.Row, int | None],
    expires_at: datetime,
    event_at: datetime,
) -> OtoProtectionRecord:
    cpa, expected, child_link, child, expected_limit = authority
    quantity_scale = _require_db_int("expected.quantity_scale", expected["quantity_scale"])
    price_scale = _require_db_int("expected.price_scale", expected["price_scale"])
    child_quantity = _scaled_numeric(
        "child orders.quantity", child["quantity"], quantity_scale, positive=True
    )
    child_filled = _scaled_numeric(
        "child orders.filled_quantity", child["filled_quantity"], quantity_scale, positive=False
    )
    covered = child_quantity - child_filled
    if covered <= 0:
        raise OtoProtectionEvidenceError("resolved child has no remaining protective quantity")
    close_id = build_oto_close_reservation_id(expected["expected_child_spec_id"])
    stop_id = build_oto_protective_stop_id(expected["expected_child_spec_id"])
    event_at_iso = event_at.isoformat()
    identity_values = (
        child_link["child_client_order_id"],
        "oto_child_v1",
        1,
        "oto_expected_child",
        expected["expected_child_spec_id"],
    )
    if entry["state"] == "PARTIALLY_FILLED":
        conn.execute(
            """
            INSERT INTO close_reservations (
                close_reservation_id, trigger_key, position_episode_id,
                parent_entry_reservation_id, originating_contingent_authorization_id,
                reservation_kind, strategy_id, symbol, quantity_scale, price_scale,
                requested_quantity, granted_quantity, remaining_quantity, state,
                created_at, expires_at, expected_client_order_id,
                client_order_id_scheme, client_order_id_scheme_version,
                identity_source_type, identity_source_id
            ) VALUES (?, ?, ?, ?, ?, 'protective_stop', ?, ?, ?, ?, ?, ?, ?, 'RESERVED', ?, ?,
                      ?, ?, ?, ?, ?)
            """,
            (
                close_id,
                entry["trigger_key"],
                episode["position_episode_id"],
                entry["entry_reservation_id"],
                cpa["contingent_authorization_id"],
                entry["strategy_id"],
                entry["symbol"],
                quantity_scale,
                price_scale,
                covered,
                covered,
                covered,
                event_at_iso,
                expires_at.isoformat(),
                *identity_values,
            ),
        )
    else:
        conn.execute(
            """
            INSERT INTO close_reservations (
                close_reservation_id, trigger_key, position_episode_id,
                parent_entry_reservation_id, originating_contingent_authorization_id,
                reservation_kind, strategy_id, symbol, quantity_scale, price_scale,
                requested_quantity, granted_quantity, remaining_quantity, state,
                created_at, expires_at
            ) VALUES (?, ?, ?, ?, ?, 'protective_stop', ?, ?, ?, ?, ?, ?, ?, 'RESERVED', ?, ?)
            """,
            (
                close_id,
                entry["trigger_key"],
                episode["position_episode_id"],
                entry["entry_reservation_id"],
                cpa["contingent_authorization_id"],
                entry["strategy_id"],
                entry["symbol"],
                quantity_scale,
                price_scale,
                covered,
                covered,
                covered,
                event_at_iso,
                expires_at.isoformat(),
            ),
        )
        conn.execute(
            "UPDATE close_reservations SET expected_client_order_id = ?, "
            "client_order_id_scheme = 'oto_child_v1', client_order_id_scheme_version = 1, "
            "identity_source_type = 'oto_expected_child', identity_source_id = ? "
            "WHERE close_reservation_id = ?",
            (*identity_values[0:1], identity_values[4], close_id),
        )
    conn.execute(
        "UPDATE close_reservations SET claimed_client_order_id = expected_client_order_id, "
        "claimed_at = ?, state = 'CLAIMED' WHERE close_reservation_id = ?",
        (_epoch_microseconds(event_at), close_id),
    )
    conn.execute(
        """
        INSERT INTO protective_stops (
            protective_stop_id, position_episode_id, parent_entry_reservation_id,
            close_reservation_id, protection_mode, state, stop_price, limit_price,
            price_scale, covered_quantity, quantity_scale, updated_at
        ) VALUES (?, ?, ?, ?, 'oto_stop_attached', 'ACTIVE', ?, ?, ?, ?, ?, ?)
        """,
        (
            stop_id,
            episode["position_episode_id"],
            entry["entry_reservation_id"],
            close_id,
            _require_db_int("expected.stop_price", expected["stop_price"]),
            expected_limit,
            price_scale,
            covered,
            quantity_scale,
            event_at_iso,
        ),
    )
    row = conn.execute(
        """
        SELECT pe.position_episode_id, er.entry_reservation_id,
               cpa.contingent_authorization_id, oec.expected_child_spec_id,
               er.claimed_client_order_id AS parent_client_order_id,
               pe.opening_fill_id, oc.child_client_order_id,
               cr.close_reservation_id, ps.protective_stop_id,
               pe.strategy_id, pe.symbol, ps.covered_quantity,
               ps.quantity_scale, ps.stop_price, ps.limit_price, ps.price_scale, cr.expires_at
        FROM position_episodes pe
        JOIN entry_reservations er ON er.entry_reservation_id = pe.opening_entry_reservation_id
        JOIN contingent_protective_authorizations cpa
          ON cpa.entry_reservation_id = er.entry_reservation_id
         AND cpa.position_episode_id = pe.position_episode_id
        JOIN oto_expected_children oec
          ON oec.contingent_authorization_id = cpa.contingent_authorization_id
        JOIN oto_children oc ON oc.expected_child_spec_id = oec.expected_child_spec_id
        JOIN close_reservations cr ON cr.close_reservation_id = ?
        JOIN protective_stops ps ON ps.protective_stop_id = ?
        WHERE pe.position_episode_id = ?
        """,
        (close_id, stop_id, episode["position_episode_id"]),
    ).fetchone()
    if row is None:
        raise OtoProtectionEvidenceError("materialized OTO chain could not be read back")
    return _row_to_record(row)


def _translate_known_integrity_error(
    exc: sqlite3.IntegrityError,
) -> OtoProtectionLifecycleError | None:
    """Map only lifecycle-writer trigger failures whose meanings are stable."""

    message = str(exc)
    if message.startswith("close reservation insertion requires"):
        return OtoProtectionConflictError(
            "close reservation authority conflicts with OTO lifecycle"
        )
    if message.startswith("expected client-order identity may only be assigned once"):
        return OtoProtectionConflictError("OTO close reservation identity conflicts with lifecycle")
    if message.startswith("opening evidence must reference a matching"):
        return OtoProtectionConflictError("opening evidence conflicts with a partial OTO lifecycle")
    return None


def _raise_translated_integrity_error(exc: sqlite3.IntegrityError) -> None:
    """Raise a typed lifecycle failure only for a recognized SQLite boundary."""

    translated = _translate_known_integrity_error(exc)
    if translated is not None:
        raise translated from exc
    raise exc


class OtoProtectionLifecycleStore:
    """Materialize one filled entry's complete OTO protection chain."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._uow = Phase7BUnitOfWork(conn)
        self._clock = clock if clock is not None else (lambda: datetime.now(UTC))

    def materialize_from_entry_fill(
        self,
        *,
        parent_client_order_id: str,
        opening_fill_id: str,
        expires_at: datetime,
    ) -> OtoProtectionRecord:
        canonical_expiry = _canonical_first_materialization_expiry(expires_at)
        try:
            with self._uow.transaction() as conn:
                return _materialize_from_entry_fill_on_connection(
                    conn,
                    parent_client_order_id=parent_client_order_id,
                    opening_fill_id=opening_fill_id,
                    expires_at=canonical_expiry,
                    clock=self._clock,
                )
        except sqlite3.IntegrityError as exc:
            _raise_translated_integrity_error(exc)


def _materialize_from_entry_fill_on_connection(
    conn: sqlite3.Connection,
    *,
    parent_client_order_id: str,
    opening_fill_id: str,
    expires_at: datetime,
    clock: Callable[[], datetime],
) -> OtoProtectionRecord:
    """The exact materialization body a caller-owned open transaction runs.

    `expires_at` must already be canonicalized. Extracted so a caller that
    already owns a retained transaction (e.g. ``ExecutionLifecycleStore``)
    can drive the identical logic without ``Phase7BUnitOfWork.transaction()``
    opening a second, nested ``BEGIN`` -- see
    ``materialize_oto_protection_on_connection`` below.
    """

    existing = _load_existing_record(conn, parent_client_order_id)
    if existing is not None:
        _raise_conflict_if_competing_close_obligation(
            conn,
            LifecycleIds(
                episode_id=existing.position_episode_id,
                close_id=existing.close_reservation_id,
                stop_id=existing.protective_stop_id,
            ),
        )
        replay_entry, replay_parent = _load_and_validate_parent(conn, parent_client_order_id)
        replay_fills = _load_and_validate_parent_fills(
            conn, replay_parent, existing.opening_fill_id
        )
        replay_entry = _synchronize_entry_reservation(
            conn, replay_entry, replay_parent, replay_fills
        )
        replay_episode = conn.execute(
            "SELECT * FROM position_episodes WHERE position_episode_id=?",
            (existing.position_episode_id,),
        ).fetchone()
        if replay_episode is None:
            raise OtoProtectionEvidenceError("materialized position episode is absent")
        close = conn.execute(
            "SELECT granted_quantity FROM close_reservations WHERE close_reservation_id=?",
            (existing.close_reservation_id,),
        ).fetchone()
        if close is None:
            raise OtoProtectionEvidenceError("materialized close reservation is absent")
        filled = _scaled_numeric(
            "orders.filled_quantity",
            replay_parent["filled_quantity"],
            replay_entry["quantity_scale"],
            positive=True,
        )
        if close["granted_quantity"] > filled:
            raise OtoProtectionEvidenceError("protective authority exceeds current entry fill")
        if close["granted_quantity"] < filled:
            _synchronize_partial_entry_protection(conn, replay_entry, replay_episode, replay_parent)
            existing = _load_existing_record(conn, parent_client_order_id)
            if existing is None:
                raise OtoProtectionEvidenceError(
                    "synchronized OTO protection record could not be read back"
                )
        _verify_replay_synchronization(conn, replay_entry, replay_parent, replay_fills, existing)
        return _verify_exact_replay(existing, opening_fill_id, expires_at)
    entry, parent = _load_and_validate_parent(conn, parent_client_order_id)
    ids = _raise_conflict_for_partial_materialization(conn, entry, parent)
    event_at = _canonical_event_at(clock())
    if expires_at <= event_at:
        raise OtoProtectionExpiryError("expires_at must be in the future on first materialization")
    fills = _load_and_validate_parent_fills(conn, parent, opening_fill_id)
    entry = _synchronize_entry_reservation(conn, entry, parent, fills)
    episode = _open_position_episode(conn, entry, parent, fills)
    if ids is not None:
        _raise_conflict_if_competing_close_obligation(conn, ids)
    if entry["filled_quantity"] < entry["original_quantity"]:
        _synchronize_partial_entry_protection(conn, entry, episode, parent)
    authority = _load_and_validate_oto_authority(conn, entry, episode)
    return _materialize_close_and_stop(conn, entry, episode, authority, expires_at, event_at)


def materialize_oto_protection_on_connection(
    conn: sqlite3.Connection,
    *,
    parent_client_order_id: str,
    opening_fill_id: str,
    expires_at: datetime,
    event_at: datetime,
) -> OtoProtectionRecord:
    """Caller-connection-neutral OTO materialization for a caller that
    already owns an open transaction (e.g. ``ExecutionLifecycleStore``'s own
    ``Phase7BUnitOfWork``). Never opens its own transaction or PRAGMA --
    identical outcome to ``OtoProtectionLifecycleStore.materialize_from_
    entry_fill``, just without that method's own transaction ownership.
    `event_at` replaces the wall-clock read a fresh top-level call would
    perform on first materialization; an exact replay never consults it.
    """

    canonical_expiry = _canonical_first_materialization_expiry(expires_at)
    canonical_event_at = _canonical_event_at(event_at)
    try:
        return _materialize_from_entry_fill_on_connection(
            conn,
            parent_client_order_id=parent_client_order_id,
            opening_fill_id=opening_fill_id,
            expires_at=canonical_expiry,
            clock=lambda: canonical_event_at,
        )
    except sqlite3.IntegrityError as exc:
        _raise_translated_integrity_error(exc)
