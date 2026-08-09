"""ProtectiveExitHandoffStore: Task 5C2's atomic protective-exit handoff
preparation.

Binds the real Phase 7C strategy-exit reservation/admission and a local
`pending_submit` MARKET SELL replacement order to the still-live protective
target in exactly one durable v4 `PREPARED` transaction. No handler method
is called, and no existing protection is released, superseded, or otherwise
mutated here — this module only *prepares* the handoff evidence; outcome
resolution and ambiguity reconciliation are Task 5C3/5C4.

`prepare()` never invents strategy/symbol/quantity/price/TIF identity: every
value is derived from authenticated durable rows, independently re-acquired
broker evidence, the existing Phase 7 deterministic order-identity
machinery, and the approved v4 canonical builders
(`tradebot.execution.admission.phase8_execution_schema`). The caller-supplied
`target: Order` is handler-observed evidence to authenticate against those
rows, never an authority in its own right.

This module composes exactly one underscore-private seam owned by
`phase7b_close_reservation_store.py`
(`_prepare_protective_exit_supersession_on_connection`) to create and admit
the new strategy-exit reservation while excluding the exact protective
target order it supersedes from ordinary symbol-wide closability — never a
public exclusion/bypass/callback capability, and never a re-implementation
of that seam's own relationship-graph proof (task-5c2-review-report.md
Important 3). This module never imports `tradebot.backtest`,
`tradebot.execution.handler`, or any raw broker order-submission surface —
see tests/test_architecture_boundaries.py and
tests/test_protective_exit_handoff.py's own architecture proofs.
"""

from __future__ import annotations

import datetime as _datetime_module
import math
import sqlite3
from datetime import datetime, timedelta

from tradebot.core.models import Order, OrderSide, OrderType, TimeInForce
from tradebot.core.portfolio_snapshot import BrokerOnlyEvidence
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.execution.admission.phase7b_close_reservation_models import (
    CloseReservationBasisMismatchError,
    CloseReservationExpiredError,
)
from tradebot.execution.admission.phase7b_close_reservation_store import (
    Phase7BCloseReservationStore,
    _prepare_protective_exit_supersession_on_connection,
    _resolve_time_in_force,
)
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork
from tradebot.execution.admission.phase8_execution_schema import (
    _is_canonical_identifier_value,
    build_protective_exit_handoff_canonical_content,
    build_protective_exit_handoff_id,
    verify_v4_schema_authority,
)
from tradebot.execution.admission.protective_exit_handoff_models import (
    PreparedProtectiveExitHandoff,
    ProtectiveExitHandoffIncoherentBrokerEvidenceError,
    ProtectiveExitHandoffIntegrityError,
    ProtectiveExitHandoffNotFoundError,
    ProtectiveExitHandoffRecord,
    ProtectiveExitHandoffRelationshipMismatchError,
    ProtectiveExitHandoffReplayConflictError,
    ProtectiveExitHandoffStateError,
    ProtectiveExitHandoffTargetEvidenceMismatchError,
    ProtectiveExitHandoffValidationError,
)
from tradebot.execution.broker_evidence_adapter import (
    DEFAULT_MAX_SNAPSHOT_RETRIES,
    BrokerEvidenceAdapter,
    BrokerEvidenceSource,
)
from tradebot.execution.idempotency import build_canonical_identity
from tradebot.execution.instruction_models import AdmittedOrderInstruction

_TARGET_COMPARISON_FIELDS = (
    "client_order_id",
    "symbol",
    "side",
    "quantity",
    "order_type",
    "time_in_force",
    "status",
    "limit_price",
    "stop_price",
    "broker_order_id",
    "filled_quantity",
    "filled_avg_price",
)


def _require_utc_datetime(name: str, value: object) -> datetime:
    if (
        type(value) is not _datetime_module.datetime
        or value.tzinfo is None
        or value.utcoffset() != timedelta(0)
    ):
        raise ProtectiveExitHandoffValidationError(
            f"{name} must be a timezone-aware UTC datetime, got {value!r}"
        )
    return value


def _require_nonempty_str(name: str, value: object) -> str:
    if type(value) is not str or not value.strip():
        raise ProtectiveExitHandoffValidationError(
            f"{name} must be a nonempty exact str, got {value!r}"
        )
    return value


def _validate_prepare_arguments(
    *,
    trigger_key: object,
    protective_close_reservation_id: object,
    target: object,
    evaluated_at: object,
    expires_at: object,
) -> None:
    _require_nonempty_str("trigger_key", trigger_key)
    _require_nonempty_str("protective_close_reservation_id", protective_close_reservation_id)
    if type(target) is not Order:
        raise ProtectiveExitHandoffValidationError(
            f"target must be an exact tradebot.core.models.Order, got {target!r}"
        )
    evaluated_at = _require_utc_datetime("evaluated_at", evaluated_at)
    expires_at = _require_utc_datetime("expires_at", expires_at)
    if evaluated_at >= expires_at:
        raise ProtectiveExitHandoffValidationError(
            f"expires_at ({expires_at.isoformat()!r}) must be strictly after evaluated_at "
            f"({evaluated_at.isoformat()!r})"
        )


def _order_row_projection(row: sqlite3.Row) -> dict[str, object]:
    return {
        "client_order_id": row["client_order_id"],
        "symbol": row["symbol"],
        "side": row["side"],
        "quantity": row["quantity"],
        "order_type": row["order_type"],
        "time_in_force": row["time_in_force"],
        "status": row["status"],
        "limit_price": row["limit_price"],
        "stop_price": row["stop_price"],
        "broker_order_id": row["broker_order_id"],
        "filled_quantity": row["filled_quantity"],
        "filled_avg_price": row["filled_avg_price"],
    }


def _order_object_projection(order: Order) -> dict[str, object]:
    return {
        "client_order_id": order.client_order_id,
        "symbol": order.symbol,
        "side": order.side.value,
        "quantity": order.quantity,
        "order_type": order.order_type.value,
        "time_in_force": order.time_in_force.value,
        "status": order.status.value,
        "limit_price": order.limit_price,
        "stop_price": order.stop_price,
        "broker_order_id": order.broker_order_id,
        "filled_quantity": order.filled_quantity,
        "filled_avg_price": order.filled_avg_price,
    }


def _authenticate_caller_target(target: Order, target_row: sqlite3.Row) -> None:
    """Authenticates the caller-supplied handler-observed `target` against
    the durable local target order row -- never trusted as an authority in
    its own right (module docstring)."""
    expected = _order_row_projection(target_row)
    actual = _order_object_projection(target)
    mismatches = {
        field: (actual[field], expected[field])
        for field in _TARGET_COMPARISON_FIELDS
        if actual[field] != expected[field]
    }
    if mismatches:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"caller-supplied target disagrees with the durable target order row on: "
            f"{mismatches!r}"
        )


def _authenticate_broker_target(
    broker_evidence: BrokerOnlyEvidence, target_row: sqlite3.Row, target_client_order_id: str
) -> None:
    """Authenticates the independently re-acquired broker-open target on
    its own merits -- order_type/time_in_force/prices/status/fill/broker
    identity -- never merely trusted because the local journal row or
    handler-observed target already agrees (task-5c2-review-report.md
    Important 2)."""
    matches = [
        order
        for order in broker_evidence.broker_open_orders
        if order.client_order_id == target_client_order_id
    ]
    if len(matches) != 1:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"expected exactly one broker-open order for {target_client_order_id!r}, found "
            f"{len(matches)}"
        )
    broker_order = matches[0]
    if type(broker_order) is not Order:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"broker-open order for {target_client_order_id!r} has unexpected runtime type "
            f"{type(broker_order)!r}"
        )
    expected = _order_row_projection(target_row)
    actual = _order_object_projection(broker_order)
    mismatches = {
        field: (actual[field], expected[field])
        for field in _TARGET_COMPARISON_FIELDS
        if actual[field] != expected[field]
    }
    if mismatches:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"stabilized broker-open order for {target_client_order_id!r} disagrees with the "
            f"durable target order row on: {mismatches!r}"
        )


def _verify_handoff_row_integrity(conn: sqlite3.Connection, row: sqlite3.Row) -> None:
    """`get()`'s own proof that a persisted `protective_exit_handoffs` row
    is still trustworthy: the protective stop it superseded still carries
    the exact scale/stop/limit-price economics this row's immutable
    target-order snapshot claims, and the row's own `canonical_json`/
    `content_hash` are reproducible from its own live projected fields --
    never merely trusted because they are internally self-consistent
    (task-5c2-review-report.md Important 2)."""
    stop_row = conn.execute(
        "SELECT * FROM protective_stops WHERE protective_stop_id = ?",
        (row["protective_stop_id"],),
    ).fetchone()
    if stop_row is None:
        raise ProtectiveExitHandoffIntegrityError(
            f"protective_exit_handoffs {row['handoff_id']!r} references protective_stop_id "
            f"{row['protective_stop_id']!r} with no matching protective_stops row"
        )
    if (
        stop_row["quantity_scale"] != row["quantity_scale"]
        or stop_row["price_scale"] != row["price_scale"]
        or stop_row["stop_price"] != row["target_stop_price_scaled"]
        or stop_row["limit_price"] != row["target_limit_price_scaled"]
    ):
        raise ProtectiveExitHandoffIntegrityError(
            f"protective_stops {row['protective_stop_id']!r} disagrees with "
            f"protective_exit_handoffs {row['handoff_id']!r}'s own immutable target-order "
            "snapshot"
        )

    try:
        canonical_json, content_hash = build_protective_exit_handoff_canonical_content(
            handoff_id=row["handoff_id"],
            strategy_exit_close_reservation_id=row["strategy_exit_close_reservation_id"],
            superseded_close_reservation_id=row["superseded_close_reservation_id"],
            protective_stop_id=row["protective_stop_id"],
            position_episode_id=row["position_episode_id"],
            parent_entry_client_order_id=row["parent_entry_client_order_id"],
            strategy_id=row["strategy_id"],
            symbol=row["symbol"],
            quantity_scale=row["quantity_scale"],
            price_scale=row["price_scale"],
            replacement_quantity_scaled=row["replacement_quantity_scaled"],
            target_client_order_id=row["target_client_order_id"],
            target_broker_order_id=row["target_broker_order_id"],
            target_order_type=row["target_order_type"],
            target_time_in_force=row["target_time_in_force"],
            target_stop_price_scaled=row["target_stop_price_scaled"],
            target_limit_price_scaled=row["target_limit_price_scaled"],
            replacement_client_order_id=row["replacement_client_order_id"],
            prepared_at=row["prepared_at"],
        )
    except ValueError as exc:
        raise ProtectiveExitHandoffIntegrityError(
            f"protective_exit_handoffs {row['handoff_id']!r}'s own projected fields no longer "
            f"reproduce a valid canonical payload: {exc}"
        ) from exc

    if canonical_json != row["canonical_json"] or content_hash != row["content_hash"]:
        raise ProtectiveExitHandoffIntegrityError(
            f"protective_exit_handoffs {row['handoff_id']!r}'s persisted canonical_json/"
            "content_hash could not be reproduced from its own projected fields"
        )


def _require_row(
    conn: sqlite3.Connection, sql: str, params: tuple, description: str
) -> sqlite3.Row:
    row = conn.execute(sql, params).fetchone()
    if row is None:
        raise ProtectiveExitHandoffNotFoundError(
            f"protective_exit_handoffs referenced {description} with no matching row"
        )
    return row


def _verify_referenced_graph_authority(conn: sqlite3.Connection, row: sqlite3.Row) -> None:
    """`get()`'s own proof that every durable row the persisted
    `protective_exit_handoffs` row's snapshot transitively depends on --
    the parent entry order/reservation, the OPEN episode, the superseded
    protective and newly-claimed strategy-exit close reservations, the
    ACTIVE protective stop, the target and replacement orders, and the
    CONVERTED OTO authorization/resolved child -- still mutually agrees
    with that snapshot, not merely that the row is internally
    self-consistent (`_verify_handoff_row_integrity`) (task-5c2-review-
    report.md Important: 'get() still does not verify the complete
    referenced relationship graph'). Never trusts a referenced row's
    identity/economics because the row it points at happens to exist;
    every field this preparation itself bound together at `prepare()`
    time is re-authenticated here, using the exact live states Task 5C2's
    own narrow scope (prepare/get only, no outcome resolution) leaves
    every referenced row in."""
    handoff_id = row["handoff_id"]
    quantity_scale = row["quantity_scale"]
    price_scale = row["price_scale"]
    expected_quantity_units = float(
        from_scaled_int(row["replacement_quantity_scaled"], quantity_scale)
    )

    parent_order_row = _require_row(
        conn,
        "SELECT * FROM orders WHERE client_order_id = ?",
        (row["parent_entry_client_order_id"],),
        f"parent_entry_client_order_id {row['parent_entry_client_order_id']!r} in orders",
    )
    parent_filled_avg_price = parent_order_row["filled_avg_price"]
    if (
        parent_order_row["strategy_id"] != row["strategy_id"]
        or parent_order_row["symbol"] != row["symbol"]
        or parent_order_row["side"] != "buy"
        or parent_order_row["status"] != "filled"
        or parent_order_row["quantity"] != expected_quantity_units
        or parent_order_row["filled_quantity"] != parent_order_row["quantity"]
        or parent_order_row["order_type"] != "limit"
        # a real BUY entry leg's time_in_force must exactly equal the
        # handoff's own persisted target_time_in_force -- itself always the
        # config-resolved market mapping for the symbol (equities DAY;
        # BTC/USD GTC) and the expected child's own time_in_force -- never a
        # single hardcoded 'day' value blessing every parent regardless of
        # market.
        or parent_order_row["time_in_force"] != row["target_time_in_force"]
        or row["target_time_in_force"] != _resolve_time_in_force(row["symbol"])
        or parent_order_row["stop_price"] is not None
        or parent_order_row["limit_price"] is None
        # broker_order_id is historical provenance, never a recovery
        # selector/economic input -- but a real FILLED parent entry order
        # still always carries its own non-null, canonical value.
        or not _is_canonical_identifier_value(parent_order_row["broker_order_id"])
        # a real fill price is a finite, positive number that may only ever
        # be at or below the BUY limit ("price improvement"), never above it.
        or type(parent_filled_avg_price) is not float
        or not math.isfinite(parent_filled_avg_price)
        or parent_filled_avg_price <= 0
        or parent_filled_avg_price > parent_order_row["limit_price"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"parent entry order {row['parent_entry_client_order_id']!r} disagrees with "
            f"protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )

    parent_reservation_row = _require_row(
        conn,
        "SELECT * FROM entry_reservations WHERE claimed_client_order_id = ?",
        (row["parent_entry_client_order_id"],),
        f"parent_entry_client_order_id {row['parent_entry_client_order_id']!r} in "
        "entry_reservations",
    )
    if (
        parent_reservation_row["strategy_id"] != row["strategy_id"]
        or parent_reservation_row["symbol"] != row["symbol"]
        or parent_reservation_row["quantity_scale"] != quantity_scale
        or parent_reservation_row["price_scale"] != price_scale
        or parent_reservation_row["position_episode_id"] != row["position_episode_id"]
        or parent_reservation_row["state"] != "FILLED"
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"entry_reservations row claimed by {row['parent_entry_client_order_id']!r} "
            f"disagrees with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )
    if (
        parent_reservation_row["remaining_quantity"] != 0
        or parent_reservation_row["released_quantity"] != 0
        or parent_reservation_row["filled_quantity"] != parent_reservation_row["original_quantity"]
        # exact scaled arithmetic: the fully-filled entry reservation's own
        # original_quantity is the quantity this handoff's replacement was
        # granted against -- not merely internally self-consistent.
        or parent_reservation_row["original_quantity"] != row["replacement_quantity_scaled"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"entry_reservations row claimed by {row['parent_entry_client_order_id']!r} is not "
            f"fully, cleanly FILLED as protective_exit_handoffs {handoff_id!r}'s own immutable "
            "snapshot requires"
        )
    # the parent order's own limit_price is durably bound to the entry
    # reservation's own max_limit_price -- never merely compared to itself
    # (its filled_avg_price) or trusted as a fixture constant.
    expected_parent_limit_price = float(
        from_scaled_int(parent_reservation_row["max_limit_price"], price_scale)
    )
    if parent_order_row["limit_price"] != expected_parent_limit_price:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"parent entry order {row['parent_entry_client_order_id']!r}'s limit_price disagrees "
            "with its own entry_reservations row's max_limit_price"
        )
    parent_entry_reservation_id = parent_reservation_row["entry_reservation_id"]

    # canonical_identity durably encodes its own strategy/symbol/side/
    # decision_time -- never assumed reconstructible from created_at (a real
    # parent entry's decision_time need not equal the moment its local
    # journal row was written). Its sole durable, authoritative source is
    # the parent entry reservation's own trigger_key ->
    # trigger_signal_envelopes.decision_time.
    entry_envelope_row = _require_row(
        conn,
        "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
        (parent_reservation_row["trigger_key"],),
        f"entry_reservations trigger_key {parent_reservation_row['trigger_key']!r} in "
        "trigger_signal_envelopes",
    )
    try:
        parent_entry_decision_time = _datetime_module.datetime.fromisoformat(
            entry_envelope_row["decision_time"]
        )
        expected_parent_entry_identity = build_canonical_identity(
            parent_order_row["strategy_id"],
            parent_order_row["symbol"],
            OrderSide.BUY,
            parent_entry_decision_time,
        )
    except ValueError as exc:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"entry_reservations trigger_key {parent_reservation_row['trigger_key']!r}'s "
            "trigger_signal_envelopes decision_time cannot rebuild a valid canonical identity"
        ) from exc
    if parent_order_row["canonical_identity"] != expected_parent_entry_identity:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"parent entry order {row['parent_entry_client_order_id']!r}'s canonical_identity "
            f"disagrees with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )

    episode_row = _require_row(
        conn,
        "SELECT * FROM position_episodes WHERE position_episode_id = ?",
        (row["position_episode_id"],),
        f"position_episode_id {row['position_episode_id']!r} in position_episodes",
    )
    if (
        episode_row["strategy_id"] != row["strategy_id"]
        or episode_row["symbol"] != row["symbol"]
        or episode_row["quantity_scale"] != quantity_scale
        or episode_row["state"] != "OPEN"
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"position_episode {row['position_episode_id']!r} disagrees with "
            f"protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )

    superseded_row = _require_row(
        conn,
        "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
        (row["superseded_close_reservation_id"],),
        f"superseded_close_reservation_id {row['superseded_close_reservation_id']!r} in "
        "close_reservations",
    )
    if (
        superseded_row["reservation_kind"] != "protective_stop"
        or superseded_row["strategy_id"] != row["strategy_id"]
        or superseded_row["symbol"] != row["symbol"]
        or superseded_row["quantity_scale"] != quantity_scale
        or superseded_row["price_scale"] != price_scale
        or superseded_row["position_episode_id"] != row["position_episode_id"]
        or superseded_row["parent_entry_reservation_id"] != parent_entry_reservation_id
        or superseded_row["claimed_client_order_id"] != row["target_client_order_id"]
        or superseded_row["granted_quantity"] != row["replacement_quantity_scaled"]
        or superseded_row["state"] != "SUBMITTED"
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"superseded close_reservation {row['superseded_close_reservation_id']!r} disagrees "
            f"with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )

    exit_row = _require_row(
        conn,
        "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
        (row["strategy_exit_close_reservation_id"],),
        f"strategy_exit_close_reservation_id {row['strategy_exit_close_reservation_id']!r} in "
        "close_reservations",
    )
    if (
        exit_row["reservation_kind"] != "strategy_exit"
        or exit_row["strategy_id"] != row["strategy_id"]
        or exit_row["symbol"] != row["symbol"]
        or exit_row["quantity_scale"] != quantity_scale
        or exit_row["price_scale"] != price_scale
        or exit_row["position_episode_id"] != row["position_episode_id"]
        or exit_row["parent_entry_reservation_id"] != parent_entry_reservation_id
        or exit_row["supersedes_close_reservation_id"] != row["superseded_close_reservation_id"]
        or exit_row["claimed_client_order_id"] != row["replacement_client_order_id"]
        or exit_row["granted_quantity"] != row["replacement_quantity_scaled"]
        or exit_row["state"] != "CLAIMED"
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"strategy-exit close_reservation {row['strategy_exit_close_reservation_id']!r} "
            f"disagrees with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )

    stop_row = _require_row(
        conn,
        "SELECT * FROM protective_stops WHERE protective_stop_id = ?",
        (row["protective_stop_id"],),
        f"protective_stop_id {row['protective_stop_id']!r} in protective_stops",
    )
    if (
        stop_row["position_episode_id"] != row["position_episode_id"]
        or stop_row["parent_entry_reservation_id"] != parent_entry_reservation_id
        or stop_row["close_reservation_id"] != row["superseded_close_reservation_id"]
        or stop_row["covered_quantity"] != row["replacement_quantity_scaled"]
        or stop_row["state"] != "ACTIVE"
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"protective_stops {row['protective_stop_id']!r} disagrees with "
            f"protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )

    target_row = _require_row(
        conn,
        "SELECT * FROM orders WHERE client_order_id = ?",
        (row["target_client_order_id"],),
        f"target_client_order_id {row['target_client_order_id']!r} in orders",
    )
    expected_target_limit_price = (
        None
        if row["target_limit_price_scaled"] is None
        else float(from_scaled_int(row["target_limit_price_scaled"], price_scale))
    )
    expected_target = {
        "strategy_id": row["strategy_id"],
        "symbol": row["symbol"],
        "side": "sell",
        "quantity": expected_quantity_units,
        "order_type": row["target_order_type"],
        "time_in_force": row["target_time_in_force"],
        "status": "submitted",
        "stop_price": float(from_scaled_int(row["target_stop_price_scaled"], price_scale)),
        "limit_price": expected_target_limit_price,
        "broker_order_id": row["target_broker_order_id"],
        "filled_quantity": 0.0,
        "filled_avg_price": None,
    }
    target_mismatches = {
        field: (target_row[field], expected)
        for field, expected in expected_target.items()
        if target_row[field] != expected
    }
    if target_mismatches:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {row['target_client_order_id']!r} disagrees with "
            f"protective_exit_handoffs {handoff_id!r}'s own immutable snapshot on: "
            f"{target_mismatches!r}"
        )

    replacement_row = _require_row(
        conn,
        "SELECT * FROM orders WHERE client_order_id = ?",
        (row["replacement_client_order_id"],),
        f"replacement_client_order_id {row['replacement_client_order_id']!r} in orders",
    )
    expected_replacement = {
        "strategy_id": row["strategy_id"],
        "symbol": row["symbol"],
        "side": "sell",
        "quantity": expected_quantity_units,
        "order_type": "market",
        "time_in_force": row["target_time_in_force"],
        "status": "pending_submit",
        "limit_price": None,
        "stop_price": None,
        "broker_order_id": None,
        "filled_quantity": 0.0,
        "filled_avg_price": None,
    }
    replacement_mismatches = {
        field: (replacement_row[field], expected)
        for field, expected in expected_replacement.items()
        if replacement_row[field] != expected
    }
    if replacement_mismatches:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"replacement order {row['replacement_client_order_id']!r} disagrees with "
            f"protective_exit_handoffs {handoff_id!r}'s own immutable snapshot on: "
            f"{replacement_mismatches!r}"
        )

    oto_row = _require_row(
        conn,
        "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
        (parent_entry_reservation_id,),
        f"parent_entry_reservation_id {parent_entry_reservation_id!r} in "
        "contingent_protective_authorizations",
    )
    if (
        oto_row["state"] != "CONVERTED"
        or oto_row["strategy_id"] != row["strategy_id"]
        or oto_row["symbol"] != row["symbol"]
        or oto_row["quantity_scale"] != quantity_scale
        or oto_row["position_episode_id"] != row["position_episode_id"]
        or oto_row["parent_client_order_id"] != row["parent_entry_client_order_id"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"contingent_protective_authorizations {oto_row['contingent_authorization_id']!r} "
            f"disagrees with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )
    if (
        oto_row["authorized_quantity"]
        != oto_row["activated_quantity"] + oto_row["released_quantity"]
        or oto_row["released_quantity"] != 0
        or oto_row["activated_quantity"] != oto_row["converted_quantity"]
        # exact scaled arithmetic: authorized/activated/converted are bound
        # to the quantity this handoff's replacement was granted against --
        # not merely internally self-consistent with each other.
        or oto_row["authorized_quantity"] != row["replacement_quantity_scaled"]
        or oto_row["converted_quantity"] != row["replacement_quantity_scaled"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"contingent_protective_authorizations {oto_row['contingent_authorization_id']!r} is "
            f"not cleanly CONVERTED as protective_exit_handoffs {handoff_id!r}'s own immutable "
            "snapshot requires"
        )

    child_row = conn.execute(
        "SELECT oec.* FROM oto_children oc "
        "JOIN oto_expected_children oec "
        "ON oec.expected_child_spec_id = oc.expected_child_spec_id "
        "WHERE oc.child_client_order_id = ?",
        (row["target_client_order_id"],),
    ).fetchone()
    if (
        child_row is None
        or child_row["contingent_authorization_id"] != oto_row["contingent_authorization_id"]
        or child_row["parent_client_order_id"] != row["parent_entry_client_order_id"]
        or child_row["symbol"] != row["symbol"]
        or child_row["side"] != "sell"
        or child_row["quantity_scale"] != quantity_scale
        or child_row["price_scale"] != price_scale
        or child_row["max_quantity"] != row["replacement_quantity_scaled"]
        or child_row["order_type"] != target_row["order_type"]
        or child_row["time_in_force"] != row["target_time_in_force"]
        or child_row["stop_price"] != row["target_stop_price_scaled"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"resolved OTO child for target order {row['target_client_order_id']!r} disagrees "
            f"with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )


def _row_to_handoff_record(
    conn: sqlite3.Connection, row: sqlite3.Row
) -> ProtectiveExitHandoffRecord:
    parent_row = conn.execute(
        "SELECT entry_reservation_id FROM entry_reservations WHERE claimed_client_order_id = ?",
        (row["parent_entry_client_order_id"],),
    ).fetchone()
    if parent_row is None:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"protective_exit_handoffs {row['handoff_id']!r} references "
            f"parent_entry_client_order_id {row['parent_entry_client_order_id']!r} with no "
            "matching entry_reservations row"
        )
    return ProtectiveExitHandoffRecord(
        handoff_id=row["handoff_id"],
        strategy_exit_close_reservation_id=row["strategy_exit_close_reservation_id"],
        superseded_close_reservation_id=row["superseded_close_reservation_id"],
        protective_stop_id=row["protective_stop_id"],
        position_episode_id=row["position_episode_id"],
        parent_entry_reservation_id=parent_row["entry_reservation_id"],
        strategy_id=row["strategy_id"],
        symbol=row["symbol"],
        quantity_scale=row["quantity_scale"],
        price_scale=row["price_scale"],
        replacement_quantity_scaled=row["replacement_quantity_scaled"],
        target_client_order_id=row["target_client_order_id"],
        target_broker_order_id=row["target_broker_order_id"],
        replacement_client_order_id=row["replacement_client_order_id"],
        target_order_type=row["target_order_type"],
        target_time_in_force=row["target_time_in_force"],
        target_stop_price_scaled=row["target_stop_price_scaled"],
        target_limit_price_scaled=row["target_limit_price_scaled"],
        state=row["state"],
        prepared_at=_datetime_module.datetime.fromisoformat(row["prepared_at"]),
        resolved_at=(
            _datetime_module.datetime.fromisoformat(row["resolved_at"])
            if row["resolved_at"]
            else None
        ),
        ambiguity_reconciled_at=(
            _datetime_module.datetime.fromisoformat(row["ambiguity_reconciled_at"])
            if row["ambiguity_reconciled_at"]
            else None
        ),
        canonical_reconciliation_json=row["reconciliation_json"],
        canonical_json=row["canonical_json"],
        content_hash=row["content_hash"],
    )


class ProtectiveExitHandoffStore:
    """Public API: `prepare()` and `get()` only (Task 5C2's narrow
    deliverable — outcome resolution/ambiguity reconciliation are Task
    5C3/5C4). Owns exactly one `Phase7BUnitOfWork` per `prepare()` call;
    never opens or closes `conn` itself. `broker` is the same mandatory,
    structural `BrokerEvidenceSource` dependency Phase 7C's own stores
    require — there is no code path here through which a caller can hand in
    a pre-built portfolio DTO in its place."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        broker: BrokerEvidenceSource,
        *,
        max_broker_retries: int = DEFAULT_MAX_SNAPSHOT_RETRIES,
    ) -> None:
        self._conn = conn
        self._uow = Phase7BUnitOfWork(conn)
        self._broker_evidence_adapter = BrokerEvidenceAdapter(broker, max_broker_retries)
        self._close_reservation_store = Phase7BCloseReservationStore(
            conn, broker, max_broker_retries=max_broker_retries
        )

    def get(self, handoff_id: str) -> ProtectiveExitHandoffRecord | None:
        """Returns the persisted `protective_exit_handoffs` row for
        `handoff_id`, or `None` if no such row exists."""
        if type(handoff_id) is not str:
            raise ProtectiveExitHandoffValidationError(
                f"handoff_id must be an exact str, got {handoff_id!r}"
            )
        verify_v4_schema_authority(self._conn)
        row = self._conn.execute(
            "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
        ).fetchone()
        if row is None:
            return None
        _verify_handoff_row_integrity(self._conn, row)
        _verify_referenced_graph_authority(self._conn, row)
        return _row_to_handoff_record(self._conn, row)

    def prepare(
        self,
        *,
        trigger_key: str,
        protective_close_reservation_id: str,
        target: Order,
        evaluated_at: datetime,
        expires_at: datetime,
    ) -> PreparedProtectiveExitHandoff:
        """Prepares (or, on an exact replay, idempotently re-returns) one
        durable v4 `PREPARED` protective-exit handoff, atomically creating
        and admitting the real Phase 7C strategy-exit close reservation and
        its local `pending_submit` MARKET SELL replacement order, bound to
        the still-live protective target. No handler method is called and
        no existing protection is released, superseded, or otherwise
        mutated."""
        _validate_prepare_arguments(
            trigger_key=trigger_key,
            protective_close_reservation_id=protective_close_reservation_id,
            target=target,
            evaluated_at=evaluated_at,
            expires_at=expires_at,
        )

        broker_evidence = self._broker_evidence_adapter.acquire()
        if not broker_evidence.is_coherent:
            raise ProtectiveExitHandoffIncoherentBrokerEvidenceError(
                f"broker evidence for protective_close_reservation "
                f"{protective_close_reservation_id!r} did not stabilize after "
                f"{broker_evidence.retry_count} attempt(s) — refusing to prepare against "
                "unconfirmed evidence, no transaction opened"
            )

        with self._uow.transaction() as conn:
            return self._prepare_on_connection(
                conn,
                trigger_key=trigger_key,
                protective_close_reservation_id=protective_close_reservation_id,
                target=target,
                evaluated_at=evaluated_at,
                expires_at=expires_at,
                broker_evidence=broker_evidence,
            )

    def _prepare_on_connection(
        self,
        conn: sqlite3.Connection,
        *,
        trigger_key: str,
        protective_close_reservation_id: str,
        target: Order,
        evaluated_at: datetime,
        expires_at: datetime,
        broker_evidence: BrokerOnlyEvidence,
    ) -> PreparedProtectiveExitHandoff:
        verify_v4_schema_authority(conn)

        reservation_row = conn.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
            (protective_close_reservation_id,),
        ).fetchone()
        if reservation_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no close_reservations row for {protective_close_reservation_id!r}"
            )
        if reservation_row["reservation_kind"] != "protective_stop":
            raise ProtectiveExitHandoffStateError(
                f"close_reservation {protective_close_reservation_id!r} has reservation_kind "
                f"{reservation_row['reservation_kind']!r}, not protective_stop"
            )
        if reservation_row["state"] != "SUBMITTED":
            raise ProtectiveExitHandoffStateError(
                f"close_reservation {protective_close_reservation_id!r} is in state "
                f"{reservation_row['state']!r}, not SUBMITTED"
            )

        protective_expires_at = _datetime_module.datetime.fromisoformat(
            reservation_row["expires_at"]
        )
        if evaluated_at >= protective_expires_at:
            raise CloseReservationExpiredError(
                f"protective close_reservation {protective_close_reservation_id!r} expired at "
                f"{protective_expires_at.isoformat()!r}, evaluated_at="
                f"{evaluated_at.isoformat()!r}"
            )

        position_episode_id = reservation_row["position_episode_id"]
        parent_entry_reservation_id = reservation_row["parent_entry_reservation_id"]
        strategy_id = reservation_row["strategy_id"]
        symbol = reservation_row["symbol"]
        quantity_scale = reservation_row["quantity_scale"]
        price_scale = reservation_row["price_scale"]
        granted_quantity = reservation_row["granted_quantity"]
        target_client_order_id = reservation_row["claimed_client_order_id"]
        if target_client_order_id is None:
            raise ProtectiveExitHandoffStateError(
                f"close_reservation {protective_close_reservation_id!r} is SUBMITTED but has "
                "no claimed_client_order_id"
            )

        target_row = conn.execute(
            "SELECT * FROM orders WHERE client_order_id = ?", (target_client_order_id,)
        ).fetchone()
        if target_row is None:
            raise ProtectiveExitHandoffStateError(
                f"orders row for target_client_order_id {target_client_order_id!r} does not exist"
            )
        if target_row["status"] != "submitted" or target_row["filled_quantity"] != 0:
            raise ProtectiveExitHandoffStateError(
                f"target order {target_client_order_id!r} is not local submitted/zero-fill "
                f"(status={target_row['status']!r}, "
                f"filled_quantity={target_row['filled_quantity']!r})"
            )

        _authenticate_caller_target(target, target_row)
        _authenticate_broker_target(broker_evidence, target_row, target_client_order_id)

        stop_row = conn.execute(
            "SELECT * FROM protective_stops WHERE close_reservation_id = ?",
            (protective_close_reservation_id,),
        ).fetchone()
        if stop_row is None or stop_row["state"] != "ACTIVE":
            raise ProtectiveExitHandoffStateError(
                f"no ACTIVE protective_stops row for close_reservation "
                f"{protective_close_reservation_id!r}"
            )
        if (
            stop_row["quantity_scale"] != quantity_scale
            or stop_row["price_scale"] != price_scale
            or stop_row["covered_quantity"] != granted_quantity
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"protective_stops {stop_row['protective_stop_id']!r} disagrees with the "
                f"protective close reservation's own quantity_scale/price_scale/granted_quantity"
            )

        expected_order_type = "stop_limit" if stop_row["limit_price"] is not None else "stop"
        if target_row["order_type"] != expected_order_type:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r}'s order_type "
                f"{target_row['order_type']!r} disagrees with protective_stops "
                f"{stop_row['protective_stop_id']!r}'s own shape ({expected_order_type!r})"
            )
        expected_stop_price = float(from_scaled_int(stop_row["stop_price"], price_scale))
        if target_row["stop_price"] != expected_stop_price:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r}'s stop_price "
                f"{target_row['stop_price']!r} disagrees with protective_stops "
                f"{stop_row['protective_stop_id']!r}'s own stop_price {expected_stop_price!r}"
            )
        if expected_order_type == "stop_limit":
            expected_limit_price = float(from_scaled_int(stop_row["limit_price"], price_scale))
            if target_row["limit_price"] != expected_limit_price:
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    f"target order {target_client_order_id!r}'s limit_price "
                    f"{target_row['limit_price']!r} disagrees with protective_stops "
                    f"{stop_row['protective_stop_id']!r}'s own limit_price "
                    f"{expected_limit_price!r}"
                )

        expected_time_in_force = _resolve_time_in_force(symbol)
        if target_row["time_in_force"] != expected_time_in_force:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r}'s time_in_force "
                f"{target_row['time_in_force']!r} disagrees with the config-resolved expected "
                f"value {expected_time_in_force!r} for symbol {symbol!r}"
            )

        episode_row = conn.execute(
            "SELECT * FROM position_episodes WHERE position_episode_id = ?",
            (position_episode_id,),
        ).fetchone()
        if episode_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no position_episodes row for {position_episode_id!r}"
            )
        if episode_row["state"] != "OPEN":
            raise ProtectiveExitHandoffStateError(
                f"position_episode {position_episode_id!r} is in state {episode_row['state']!r}, "
                "not OPEN"
            )
        if (
            episode_row["strategy_id"] != strategy_id
            or episode_row["symbol"] != symbol
            or episode_row["quantity_scale"] != quantity_scale
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"position_episode {position_episode_id!r} disagrees with the protective close "
                "reservation's own strategy_id/symbol/quantity_scale"
            )

        parent_row = conn.execute(
            "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
            (parent_entry_reservation_id,),
        ).fetchone()
        if parent_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no entry_reservations row for {parent_entry_reservation_id!r}"
            )
        if (
            parent_row["strategy_id"] != strategy_id
            or parent_row["symbol"] != symbol
            or parent_row["quantity_scale"] != quantity_scale
            or parent_row["price_scale"] != price_scale
            or parent_row["claimed_client_order_id"] is None
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"entry_reservation {parent_entry_reservation_id!r} disagrees with the "
                "protective close reservation's own basis"
            )
        parent_entry_client_order_id = parent_row["claimed_client_order_id"]

        oto_row = conn.execute(
            "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
            (parent_entry_reservation_id,),
        ).fetchone()
        if oto_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                "no contingent_protective_authorizations row for entry_reservation "
                f"{parent_entry_reservation_id!r}"
            )
        if oto_row["state"] != "CONVERTED":
            raise ProtectiveExitHandoffStateError(
                f"contingent_protective_authorizations {oto_row['contingent_authorization_id']!r} "
                f"is in state {oto_row['state']!r}, not CONVERTED"
            )

        child_row = conn.execute(
            "SELECT oec.* FROM oto_children oc "
            "JOIN oto_expected_children oec "
            "ON oec.expected_child_spec_id = oc.expected_child_spec_id "
            "WHERE oc.child_client_order_id = ?",
            (target_client_order_id,),
        ).fetchone()
        if (
            child_row is None
            or child_row["contingent_authorization_id"] != oto_row["contingent_authorization_id"]
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"orders {target_client_order_id!r} is not the resolved OTO child of "
                f"contingent_protective_authorizations {oto_row['contingent_authorization_id']!r}"
            )
        if child_row["order_type"] != target_row["order_type"]:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"oto_expected_children order_type {child_row['order_type']!r} disagrees with "
                f"target order {target_client_order_id!r}'s own order_type "
                f"{target_row['order_type']!r}"
            )

        existing_reservation_row = conn.execute(
            "SELECT * FROM close_reservations WHERE trigger_key = ? "
            "AND reservation_kind = 'strategy_exit' AND safety_authorization_id IS NULL",
            (trigger_key,),
        ).fetchone()
        if existing_reservation_row is not None and (
            existing_reservation_row["created_at"] != evaluated_at.isoformat()
            or existing_reservation_row["expires_at"] != expires_at.isoformat()
            or existing_reservation_row["supersedes_close_reservation_id"]
            != protective_close_reservation_id
        ):
            raise ProtectiveExitHandoffReplayConflictError(
                f"a strategy-exit close_reservations row already exists for trigger_key "
                f"{trigger_key!r} with a disagreeing evaluated_at/expires_at/superseded "
                "protective close reservation"
            )

        try:
            new_reservation = _prepare_protective_exit_supersession_on_connection(
                self._close_reservation_store,
                conn,
                trigger_key=trigger_key,
                position_episode_id=position_episode_id,
                parent_entry_reservation_id=parent_entry_reservation_id,
                strategy_id=strategy_id,
                symbol=symbol,
                quantity_scale=quantity_scale,
                price_scale=price_scale,
                granted_quantity=granted_quantity,
                protective_close_reservation_id=protective_close_reservation_id,
                evaluated_at=evaluated_at,
                expires_at=expires_at,
                broker_evidence=broker_evidence,
            )
        except CloseReservationBasisMismatchError as exc:
            raise ProtectiveExitHandoffReplayConflictError(str(exc)) from exc

        target_broker_order_id = target_row["broker_order_id"]
        target_stop_price_scaled = stop_row["stop_price"]
        target_limit_price_scaled = stop_row["limit_price"]
        prepared_at_iso = evaluated_at.isoformat()
        handoff_id = build_protective_exit_handoff_id(new_reservation.close_reservation_id)

        canonical_json, content_hash = build_protective_exit_handoff_canonical_content(
            handoff_id=handoff_id,
            strategy_exit_close_reservation_id=new_reservation.close_reservation_id,
            superseded_close_reservation_id=protective_close_reservation_id,
            protective_stop_id=stop_row["protective_stop_id"],
            position_episode_id=position_episode_id,
            parent_entry_client_order_id=parent_entry_client_order_id,
            strategy_id=strategy_id,
            symbol=symbol,
            quantity_scale=quantity_scale,
            price_scale=price_scale,
            replacement_quantity_scaled=granted_quantity,
            target_client_order_id=target_client_order_id,
            target_broker_order_id=target_broker_order_id,
            target_order_type=expected_order_type,
            target_time_in_force=expected_time_in_force,
            target_stop_price_scaled=target_stop_price_scaled,
            target_limit_price_scaled=target_limit_price_scaled,
            replacement_client_order_id=new_reservation.claimed_client_order_id,
            prepared_at=prepared_at_iso,
        )

        existing_handoff_row = conn.execute(
            "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
        ).fetchone()
        if existing_handoff_row is not None:
            if existing_handoff_row["content_hash"] != content_hash:
                raise ProtectiveExitHandoffReplayConflictError(
                    f"protective_exit_handoffs {handoff_id!r} already exists with a disagreeing "
                    "content_hash"
                )
            record = _row_to_handoff_record(conn, existing_handoff_row)
        else:
            conn.execute(
                """
                INSERT INTO protective_exit_handoffs (
                    handoff_id, strategy_exit_close_reservation_id,
                    superseded_close_reservation_id, protective_stop_id, position_episode_id,
                    parent_entry_client_order_id, strategy_id, symbol, quantity_scale,
                    price_scale, replacement_quantity_scaled, target_client_order_id,
                    target_broker_order_id, target_order_type, target_time_in_force,
                    target_stop_price_scaled, target_limit_price_scaled,
                    replacement_client_order_id, state, prepared_at, canonical_json,
                    content_hash
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PREPARED', ?, ?, ?)
                """,
                (
                    handoff_id,
                    new_reservation.close_reservation_id,
                    protective_close_reservation_id,
                    stop_row["protective_stop_id"],
                    position_episode_id,
                    parent_entry_client_order_id,
                    strategy_id,
                    symbol,
                    quantity_scale,
                    price_scale,
                    granted_quantity,
                    target_client_order_id,
                    target_broker_order_id,
                    expected_order_type,
                    expected_time_in_force,
                    target_stop_price_scaled,
                    target_limit_price_scaled,
                    new_reservation.claimed_client_order_id,
                    prepared_at_iso,
                    canonical_json,
                    content_hash,
                ),
            )
            final_row = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if final_row is None:
                raise ProtectiveExitHandoffNotFoundError(
                    f"just-inserted protective_exit_handoffs {handoff_id!r} could not be read "
                    "back in the same transaction"
                )
            record = _row_to_handoff_record(conn, final_row)

        envelope_row = conn.execute(
            "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
            (trigger_key,),
        ).fetchone()
        if envelope_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no trigger_signal_envelopes row for trigger_key {trigger_key!r}"
            )
        source_bar_end = _datetime_module.datetime.fromisoformat(envelope_row["decision_time"])

        replacement = AdmittedOrderInstruction(
            instruction_id=record.replacement_client_order_id,
            parent_instruction_id=None,
            strategy_id=strategy_id,
            symbol=symbol,
            side=OrderSide.SELL,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce(expected_time_in_force),
            quantity=float(from_scaled_int(granted_quantity, quantity_scale)),
            limit_price=None,
            stop_price=None,
            source_bar_end=source_bar_end,
        )
        return PreparedProtectiveExitHandoff(record=record, replacement=replacement)
