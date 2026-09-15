"""Atomic ingestion of execution evidence into the shared durable lifecycle."""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from datetime import datetime
from decimal import Decimal
from enum import Enum

from tradebot.core.models import Fill, Order, OrderStatus
from tradebot.core.scaled_decimal import RoundingDirection, to_scaled_int
from tradebot.execution.admission.execution_batch_receipt import (
    _json_tuple,
    _receipt_from_row,
    _stored_utc,
    _utc,
)
from tradebot.execution.admission.execution_batch_receipt import (
    find_unique_application_receipt as find_unique_application_receipt,
)
from tradebot.execution.admission.execution_lifecycle_models import (
    ExecutionLifecycleConflictError,
    ExecutionLifecycleEvidenceError,
    ExecutionLifecycleNotFoundError,
    ExecutionLifecycleReceipt,
    ExecutionLifecycleStateError,
)
from tradebot.execution.admission.oto_protection_models import OtoProtectionLifecycleError
from tradebot.execution.admission.oto_protection_store import (
    materialize_oto_protection_on_connection,
)
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork
from tradebot.execution.admission.phase8_execution_schema import (
    MIGRATION_VERSION_V6,
    MIGRATION_VERSION_V7,
    MIGRATION_VERSION_V8,
    MIGRATION_VERSION_V9,
    migrate_phase8_execution_schema_v3,
    migrate_phase8_execution_schema_v6,
    migrate_phase8_execution_schema_v7,
    migrate_phase8_execution_schema_v8,
    migrate_phase8_execution_schema_v9,
    verify_v3_schema_authority,
    verify_v9_schema_authority,
    verify_v9_schema_authority_under_phase7b_v7,
)

_ORDER_TRANSITIONS = {
    "pending_submit": frozenset({"submitted"}),
    "held": frozenset({"submitted", "partially_filled", "filled"}),
    "submitted": frozenset({"partially_filled", "filled"}),
    "partially_filled": frozenset({"partially_filled", "filled", "canceled"}),
}


def _text(field: str, value: object) -> str:
    if (
        type(value) is not str
        or not value
        or value != value.strip()
        or any(ord(char) < 0x21 or ord(char) > 0x7E for char in value)
    ):
        raise ExecutionLifecycleEvidenceError(f"{field} must be canonical printable ASCII")
    return value


def _decimal(field: str, value: object, *, positive: bool = True) -> Decimal:
    if type(value) is not float or not math.isfinite(value):
        raise ExecutionLifecycleEvidenceError(f"{field} must be an exact finite float")
    result = Decimal(str(value))
    if (positive and result <= 0) or (not positive and result < 0):
        relation = "positive" if positive else "nonnegative"
        raise ExecutionLifecycleEvidenceError(f"{field} must be {relation}")
    return result


def _scaled(field: str, value: object, scale: object, *, positive: bool = True) -> int:
    if type(scale) is not int:
        raise ExecutionLifecycleEvidenceError(f"{field} scale must be an exact int")
    decimal = _decimal(field, value, positive=positive)
    try:
        scaled = to_scaled_int(decimal, scale, RoundingDirection.FLOOR)
    except ValueError as exc:
        raise ExecutionLifecycleEvidenceError(f"{field} is not safely scalable: {exc}") from exc
    if Decimal(scaled).scaleb(-scale) != decimal:
        raise ExecutionLifecycleEvidenceError(f"{field} is not exact at scale {scale}")
    return scaled


def _model_value(value: object) -> object:
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, datetime):
        return _utc("model timestamp", value).isoformat()
    if type(value) is float:
        return str(_decimal("model numeric", value, positive=False))
    return value


def _canonical_input(
    orders: tuple[Order, ...],
    fills: tuple[Fill, ...],
    event_at: datetime,
    protection_expires_at: datetime,
) -> tuple[str, str]:
    order_payloads = []
    for order in sorted(orders, key=lambda item: item.client_order_id):
        payload = {key: _model_value(value) for key, value in order.model_dump().items()}
        order_payloads.append(payload)
    fill_payloads = []
    for fill in sorted(fills, key=lambda item: item.fill_id):
        payload = {key: _model_value(value) for key, value in fill.model_dump().items()}
        fill_payloads.append(payload)
    canonical = json.dumps(
        {
            "event_at": event_at.isoformat(),
            "fills": fill_payloads,
            "orders": order_payloads,
            "protection_expires_at": protection_expires_at.isoformat(),
        },
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return canonical, hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class ExecutionLifecycleStore:
    """Persist one handler-produced order/fill batch in one transaction."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        if type(conn) is not sqlite3.Connection:
            raise TypeError("conn must be an exact sqlite3.Connection")
        self._conn = conn
        self._uow = Phase7BUnitOfWork(conn)
        migration_ledger_exists = (
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_migrations'"
            ).fetchone()
            is not None
        )
        self._uses_v6_authority = migration_ledger_exists and (
            conn.execute(
                "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                (MIGRATION_VERSION_V6,),
            ).fetchone()
            is not None
        )
        if self._uses_v6_authority:
            from tradebot.execution.admission.phase7b_schema import (
                MIGRATION_VERSION_V7 as PHASE7B_PARTIAL_ENTRY_MIGRATION_VERSION,
            )

            uses_partial_entry_authority = (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (PHASE7B_PARTIAL_ENTRY_MIGRATION_VERSION,),
                ).fetchone()
                is not None
            )
            if uses_partial_entry_authority:
                from tradebot.execution.admission.phase8_execution_schema import (
                    verify_v9_schema_authority_under_phase7b_v7,
                )

                verify_v9_schema_authority_under_phase7b_v7(conn)
                return
            # v9's own sanctioned ambiguous-reconciliation trigger ownership
            # transfer changes v4's live owned-object aggregate a third time
            # (v7 and v8 each already changed it once), which v6/v7/v8's own
            # NOOP re-verification (unaware of v9) would then (correctly)
            # treat as drift -- so once v9 has already applied, v6/v7/v8's
            # migrations are never re-invoked; only v9's own NOOP
            # re-verification (already ownership-transfer-aware) runs.
            uses_v9_authority = (
                conn.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                    (MIGRATION_VERSION_V9,),
                ).fetchone()
                is not None
            )
            if not uses_v9_authority:
                # v8's own sanctioned release-trigger ownership transfer
                # changes v4's live owned-object aggregate a second time (v7
                # already changed it once), which v6/v7's own NOOP
                # re-verification (unaware of v8) would then (correctly) treat
                # as drift -- so once v8 has already applied, v6/v7's
                # migrations are never re-invoked; only v8's own NOOP
                # re-verification (already ownership-transfer-aware) runs.
                uses_v8_authority = (
                    conn.execute(
                        "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                        (MIGRATION_VERSION_V8,),
                    ).fetchone()
                    is not None
                )
                if not uses_v8_authority:
                    # v7's own sanctioned successor-trigger ownership transfer
                    # changes v4's live owned-object aggregate, which v6's own
                    # NOOP re-verification (unaware of v7) would then
                    # (correctly) treat as drift -- so once v7 has already
                    # applied, v6's migration is never re-invoked; only v7's
                    # own NOOP re-verification (already ownership-transfer-
                    # aware) runs.
                    uses_v7_authority = (
                        conn.execute(
                            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                            (MIGRATION_VERSION_V7,),
                        ).fetchone()
                        is not None
                    )
                    if not uses_v7_authority:
                        migrate_phase8_execution_schema_v6(conn)
                    migrate_phase8_execution_schema_v7(conn)
                migrate_phase8_execution_schema_v8(conn)
            migrate_phase8_execution_schema_v9(conn)
        else:
            migrate_phase8_execution_schema_v3(conn)

    def ingest_execution_batch(
        self,
        *,
        fills: tuple[Fill, ...],
        orders: tuple[Order, ...],
        event_at: datetime,
        protection_expires_at: datetime,
    ) -> ExecutionLifecycleReceipt:
        event_at = _utc("event_at", event_at)
        protection_expires_at = _utc("protection_expires_at", protection_expires_at)
        if protection_expires_at <= event_at:
            raise ExecutionLifecycleEvidenceError("protection_expires_at must be after event_at")
        if type(orders) is not tuple or not orders:
            raise ExecutionLifecycleEvidenceError("orders must be a nonempty exact tuple")
        if type(fills) is not tuple:
            raise ExecutionLifecycleEvidenceError("fills must be an exact tuple")
        self._validate_models(orders, fills, event_at)
        if self._uses_v6_authority and self._batch_requires_partial_oto_authority(
            self._conn, orders
        ):
            from tradebot.execution.admission.phase7b_schema import (
                migrate_phase7b_partial_entry_protection_v7,
            )

            migrate_phase7b_partial_entry_protection_v7(self._conn)
        _, input_fingerprint = _canonical_input(orders, fills, event_at, protection_expires_at)

        with self._uow.transaction() as conn:
            if self._uses_v6_authority:
                from tradebot.execution.admission.phase7b_schema import (
                    MIGRATION_VERSION_V7 as PHASE7B_PARTIAL_ENTRY_MIGRATION_VERSION,
                )

                uses_partial_entry_authority = (
                    conn.execute(
                        "SELECT 1 FROM schema_migrations WHERE migration_version=?",
                        (PHASE7B_PARTIAL_ENTRY_MIGRATION_VERSION,),
                    ).fetchone()
                    is not None
                )
                if uses_partial_entry_authority:
                    verify_v9_schema_authority_under_phase7b_v7(conn)
                else:
                    verify_v9_schema_authority(conn)
            else:
                verify_v3_schema_authority(conn)
            replay = conn.execute(
                "SELECT * FROM execution_batches WHERE input_fingerprint=?",
                (input_fingerprint,),
            ).fetchone()
            if replay is not None:
                if (
                    replay["event_at"] != event_at.isoformat()
                    or replay["protection_expires_at"] != protection_expires_at.isoformat()
                ):
                    raise ExecutionLifecycleConflictError(
                        "persisted execution batch metadata conflicts with replay"
                    )
                receipt = _receipt_from_row(replay, replay=True)
                self._validate_replay_sources(
                    conn,
                    orders,
                    fills,
                    event_at,
                    protection_expires_at,
                    replay,
                    receipt,
                )
                return receipt

            links = {
                order.client_order_id: self._link(conn, order.client_order_id) for order in orders
            }
            fills_by_order: dict[str, list[Fill]] = {order.client_order_id: [] for order in orders}
            for fill in fills:
                if fill.client_order_id not in fills_by_order:
                    raise ExecutionLifecycleEvidenceError(
                        f"fill {fill.fill_id!r} has no supplied order snapshot"
                    )
                fills_by_order[fill.client_order_id].append(fill)

            # A same-bar OTO child may arrive FILLED while its durable Phase 7
            # row is still HELD. Make it live before the parent materializer
            # validates the resolved child, still inside this transaction.
            for order in orders:
                if links[order.client_order_id][0] == "oto_pending":
                    self._stage_oto_child(conn, order, event_at)

            newly_applied: list[str] = []
            materialized_episodes: list[str] = []
            materialized_stops: list[str] = []
            closed_episodes: list[str] = []
            ordered = sorted(
                orders,
                key=lambda item: (
                    0 if links[item.client_order_id][0] == "entry" else 1,
                    item.client_order_id,
                ),
            )
            for order in ordered:
                link_kind, reservation = self._link(conn, order.client_order_id)
                if link_kind == "oto_pending":
                    raise ExecutionLifecycleStateError(
                        "OTO child remains unlinked because its parent did not materialize"
                    )
                new_ids = self._apply_order(
                    conn,
                    order,
                    fills_by_order[order.client_order_id],
                    reservation,
                    link_kind,
                    event_at,
                )
                newly_applied.extend(new_ids)
                if link_kind == "entry" and (
                    order.status is OrderStatus.FILLED
                    or (
                        order.status is OrderStatus.PARTIALLY_FILLED
                        and self._batch_has_oto_child_snapshot(conn, reservation, orders)
                    )
                ):
                    opening = conn.execute(
                        "SELECT fill_id FROM fills WHERE client_order_id=? "
                        "ORDER BY filled_at, fill_id LIMIT 1",
                        (order.client_order_id,),
                    ).fetchone()
                    if opening is None:
                        raise ExecutionLifecycleEvidenceError("filled entry has no opening fill")
                    record = materialize_oto_protection_on_connection(
                        conn,
                        parent_client_order_id=order.client_order_id,
                        opening_fill_id=opening["fill_id"],
                        expires_at=protection_expires_at,
                        event_at=event_at,
                    )
                    materialized_episodes.append(record.position_episode_id)
                    materialized_stops.append(record.protective_stop_id)
                if link_kind == "close":
                    closed = self._advance_close_accounting(conn, reservation, order, event_at)
                    if closed is not None:
                        closed_episodes.append(closed)

            accepted_order_ids = tuple(sorted(order.client_order_id for order in orders))
            accepted_fill_ids = tuple(sorted(fill.fill_id for fill in fills))
            outcome = {
                "accepted_fill_ids": list(accepted_fill_ids),
                "accepted_order_ids": list(accepted_order_ids),
                "closed_episode_ids": sorted(set(closed_episodes)),
                "created_at": event_at.isoformat(),
                "event_at": event_at.isoformat(),
                "input_fingerprint": input_fingerprint,
                "materialized_episode_ids": sorted(set(materialized_episodes)),
                "materialized_protective_stop_ids": sorted(set(materialized_stops)),
                "newly_applied_fill_ids": sorted(set(newly_applied)),
                "protection_expires_at": protection_expires_at.isoformat(),
            }
            canonical = json.dumps(outcome, sort_keys=True, separators=(",", ":"))
            batch_id = hashlib.sha256(canonical.encode()).hexdigest()
            conn.execute(
                "INSERT INTO execution_batches VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    batch_id,
                    input_fingerprint,
                    canonical,
                    event_at.isoformat(),
                    protection_expires_at.isoformat(),
                    json.dumps(outcome["accepted_order_ids"], separators=(",", ":")),
                    json.dumps(outcome["accepted_fill_ids"], separators=(",", ":")),
                    json.dumps(outcome["newly_applied_fill_ids"], separators=(",", ":")),
                    json.dumps(outcome["materialized_episode_ids"], separators=(",", ":")),
                    json.dumps(outcome["materialized_protective_stop_ids"], separators=(",", ":")),
                    json.dumps(outcome["closed_episode_ids"], separators=(",", ":")),
                    event_at.isoformat(),
                ),
            )
            row = conn.execute(
                "SELECT * FROM execution_batches WHERE batch_id=?", (batch_id,)
            ).fetchone()
            if row is None:
                raise ExecutionLifecycleStateError("execution batch could not be read back")
            return _receipt_from_row(row, replay=False)

    @staticmethod
    def _validate_models(
        orders: tuple[Order, ...], fills: tuple[Fill, ...], event_at: datetime
    ) -> None:
        order_ids: set[str] = set()
        for order in orders:
            if type(order) is not Order:
                raise ExecutionLifecycleEvidenceError("orders must contain exact Order models")
            _text("Order.client_order_id", order.client_order_id)
            _text("Order.symbol", order.symbol)
            _decimal("Order.quantity", order.quantity)
            _decimal("Order.filled_quantity", order.filled_quantity, positive=False)
            if type(order.status) is not OrderStatus:
                raise ExecutionLifecycleEvidenceError("Order.status must be an exact OrderStatus")
            if order.status is not OrderStatus.PENDING_SUBMIT:
                _text("Order.broker_order_id", order.broker_order_id)
                if order.submitted_at is None or order.updated_at is None:
                    raise ExecutionLifecycleEvidenceError(
                        "submitted/held/fill order requires submitted_at and updated_at"
                    )
            if order.filled_quantity > order.quantity:
                raise ExecutionLifecycleEvidenceError("order filled quantity exceeds quantity")
            if order.client_order_id in order_ids:
                raise ExecutionLifecycleEvidenceError("duplicate order identity in batch")
            order_ids.add(order.client_order_id)
            if (
                order.updated_at is not None
                and _utc("Order.updated_at", order.updated_at) > event_at
            ):
                raise ExecutionLifecycleEvidenceError("order update occurs after event_at")
            if order.submitted_at is not None:
                submitted = _utc("Order.submitted_at", order.submitted_at)
                if submitted > event_at:
                    raise ExecutionLifecycleEvidenceError("order submission occurs after event_at")
        fill_ids: set[str] = set()
        for fill in fills:
            if type(fill) is not Fill:
                raise ExecutionLifecycleEvidenceError("fills must contain exact Fill models")
            _text("Fill.fill_id", fill.fill_id)
            _text("Fill.client_order_id", fill.client_order_id)
            _text("Fill.symbol", fill.symbol)
            _decimal("Fill.quantity", fill.quantity)
            _decimal("Fill.price", fill.price)
            if _utc("Fill.filled_at", fill.filled_at) > event_at:
                raise ExecutionLifecycleEvidenceError("fill occurs after event_at")
            if fill.fill_id in fill_ids:
                raise ExecutionLifecycleEvidenceError("duplicate fill identity in batch")
            fill_ids.add(fill.fill_id)

    def _validate_replay_sources(
        self,
        conn: sqlite3.Connection,
        orders: tuple[Order, ...],
        fills: tuple[Fill, ...],
        event_at: datetime,
        protection_expires_at: datetime,
        batch_row: sqlite3.Row,
        receipt: ExecutionLifecycleReceipt,
    ) -> None:
        expected_order_ids = tuple(sorted(order.client_order_id for order in orders))
        expected_fill_ids = tuple(sorted(fill.fill_id for fill in fills))
        persisted_new_fill_ids = _json_tuple(
            batch_row["newly_applied_fill_ids_json"], "newly_applied_fill_ids"
        )
        if (
            receipt.accepted_order_ids != expected_order_ids
            or receipt.accepted_fill_ids != expected_fill_ids
            or not set(persisted_new_fill_ids).issubset(expected_fill_ids)
        ):
            raise ExecutionLifecycleConflictError(
                "persisted execution batch inputs/outcomes disagree"
            )

        supplied_fills = {fill.fill_id: fill for fill in fills}
        for fill_id, fill in supplied_fills.items():
            row = conn.execute("SELECT * FROM fills WHERE fill_id=?", (fill_id,)).fetchone()
            if row is None:
                raise ExecutionLifecycleConflictError("replay fill row is absent")
            expected = (
                fill.client_order_id,
                fill.symbol,
                fill.side.value,
                Decimal(str(fill.quantity)),
                Decimal(str(fill.price)),
                fill.filled_at.isoformat(),
            )
            actual = (
                row["client_order_id"],
                row["symbol"],
                row["side"],
                Decimal(str(row["quantity"])),
                Decimal(str(row["price"])),
                row["filled_at"],
            )
            if actual != expected:
                raise ExecutionLifecycleConflictError("replay fill evidence has drifted")

        materialized_episode_ids: set[str] = set()
        materialized_stop_ids: set[str] = set()
        permitted_closed_episode_ids: set[str] = set()
        for order in orders:
            kind, reservation = self._link(conn, order.client_order_id)
            if kind == "oto_pending":
                raise ExecutionLifecycleConflictError("replay OTO child is no longer linked")
            row = conn.execute(
                "SELECT * FROM orders WHERE client_order_id=?", (order.client_order_id,)
            ).fetchone()
            if row is None:
                raise ExecutionLifecycleConflictError("replay order row is absent")
            self._validate_immutable_order(row, order)
            current_status = row["status"]
            supplied_status = order.status.value
            if (
                row["broker_order_id"] != order.broker_order_id
                or (
                    current_status != supplied_status
                    and current_status not in _ORDER_TRANSITIONS.get(supplied_status, ())
                )
                or order.updated_at is None
                or row["updated_at"] is None
                or _stored_utc("orders.updated_at", row["updated_at"]) < order.updated_at
            ):
                raise ExecutionLifecycleConflictError("replay order lifecycle evidence has drifted")
            scale = reservation["quantity_scale"]
            price_scale = reservation["price_scale"]
            durable = conn.execute(
                "SELECT * FROM fills WHERE client_order_id=? ORDER BY filled_at,fill_id",
                (order.client_order_id,),
            ).fetchall()
            current_total = 0
            current_weighted = 0
            historical_total = 0
            historical_weighted = 0
            supplied_total = _scaled(
                "Order.filled_quantity", order.filled_quantity, scale, positive=False
            )
            for fill_row in durable:
                if fill_row["symbol"] != order.symbol or fill_row["side"] != order.side.value:
                    raise ExecutionLifecycleConflictError(
                        "replay durable fill identity has drifted"
                    )
                quantity = _scaled("fills.quantity", fill_row["quantity"], scale)
                price = _scaled("fills.price", fill_row["price"], price_scale)
                current_total += quantity
                current_weighted += quantity * price
                if historical_total < supplied_total:
                    historical_total += quantity
                    historical_weighted += quantity * price
                    if (
                        historical_total > supplied_total
                        or _stored_utc("fills.filled_at", fill_row["filled_at"]) > order.updated_at
                    ):
                        raise ExecutionLifecycleConflictError(
                            "replay historical fill prefix has drifted"
                        )
            if historical_total != supplied_total:
                raise ExecutionLifecycleConflictError("replay historical fill prefix is absent")
            if supplied_total:
                # See `_apply_order`: a weighted average of exact fills need
                # not itself be exact at price_scale -- only floor equality
                # against the reported average is required.
                if (
                    order.filled_avg_price is None
                    or _scaled("Order.filled_avg_price", order.filled_avg_price, price_scale)
                    != historical_weighted // supplied_total
                ):
                    raise ExecutionLifecycleConflictError(
                        "replay historical fill average has drifted"
                    )
            elif order.filled_avg_price is not None:
                raise ExecutionLifecycleConflictError(
                    "replay zero-fill order has a historical average"
                )
            total_order = _scaled("Order.quantity", order.quantity, scale)
            supplied_expected_status = (
                "filled" if supplied_total == total_order else "partially_filled"
            )
            if supplied_total and supplied_status != supplied_expected_status:
                raise ExecutionLifecycleConflictError("replay historical fill status has drifted")
            if not supplied_total and supplied_status in {"partially_filled", "filled"}:
                raise ExecutionLifecycleConflictError("replay historical fill status has drifted")

            current_order_total = _scaled(
                "orders.filled_quantity", row["filled_quantity"], scale, positive=False
            )
            if current_total != current_order_total:
                raise ExecutionLifecycleConflictError("replay cumulative fill quantity has drifted")
            if current_total:
                if (
                    row["filled_avg_price"] is None
                    or _scaled("orders.filled_avg_price", row["filled_avg_price"], price_scale)
                    != current_weighted // current_total
                ):
                    raise ExecutionLifecycleConflictError(
                        "replay cumulative fill average has drifted"
                    )
                expected_current_status = (
                    "filled" if current_total == total_order else "partially_filled"
                )
                if current_status != expected_current_status:
                    raise ExecutionLifecycleConflictError(
                        "replay cumulative fill status has drifted"
                    )
            elif row["filled_avg_price"] is not None:
                raise ExecutionLifecycleConflictError(
                    "replay zero-fill durable order has an average"
                )
            authorized = (
                reservation["original_quantity"]
                if kind == "entry"
                else reservation["granted_quantity"]
            )
            remaining = authorized - current_total - reservation["released_quantity"]
            expected_state = (
                "FILLED"
                if current_total and remaining == 0
                else "PARTIALLY_FILLED" if current_total else "SUBMITTED"
            )
            reservation_table = "entry_reservations" if kind == "entry" else "close_reservations"
            current_reservation = conn.execute(
                f"SELECT * FROM {reservation_table} " "WHERE claimed_client_order_id=?",
                (order.client_order_id,),
            ).fetchone()
            if (
                current_reservation is None
                or current_reservation["state"] != expected_state
                or current_reservation["filled_quantity"] != current_total
                or current_reservation["remaining_quantity"] != remaining
            ):
                raise ExecutionLifecycleConflictError("replay reservation accounting has drifted")
            if kind == "entry" and (
                supplied_status == "filled"
                or (
                    supplied_status == "partially_filled"
                    and self._batch_has_oto_child_snapshot(conn, reservation, orders)
                )
            ):
                opening = conn.execute(
                    "SELECT fill_id FROM fills WHERE client_order_id=? "
                    "ORDER BY filled_at,fill_id LIMIT 1",
                    (order.client_order_id,),
                ).fetchone()
                if opening is None:
                    raise ExecutionLifecycleConflictError("replay opening fill is absent")
                try:
                    record = materialize_oto_protection_on_connection(
                        conn,
                        parent_client_order_id=order.client_order_id,
                        opening_fill_id=opening["fill_id"],
                        expires_at=protection_expires_at,
                        event_at=event_at,
                    )
                except OtoProtectionLifecycleError as exc:
                    raise ExecutionLifecycleConflictError(
                        "replay OTO lifecycle evidence has drifted"
                    ) from exc
                materialized_episode_ids.add(record.position_episode_id)
                materialized_stop_ids.add(record.protective_stop_id)
            if kind == "close" and supplied_status == "filled":
                permitted_closed_episode_ids.add(reservation["position_episode_id"])

        if (
            receipt.materialized_episode_ids != tuple(sorted(materialized_episode_ids))
            or receipt.materialized_protective_stop_ids != tuple(sorted(materialized_stop_ids))
            or not set(receipt.closed_episode_ids).issubset(permitted_closed_episode_ids)
        ):
            raise ExecutionLifecycleConflictError(
                "persisted execution batch inputs/outcomes disagree"
            )

    @staticmethod
    def _link(conn: sqlite3.Connection, client_order_id: str) -> tuple[str, sqlite3.Row]:
        entry = conn.execute(
            "SELECT * FROM entry_reservations WHERE claimed_client_order_id=?",
            (client_order_id,),
        ).fetchall()
        close = conn.execute(
            "SELECT * FROM close_reservations WHERE claimed_client_order_id=?",
            (client_order_id,),
        ).fetchall()
        if len(entry) + len(close) > 1:
            raise ExecutionLifecycleConflictError("order is linked to multiple reservations")
        if entry:
            return "entry", entry[0]
        if close:
            return "close", close[0]
        pending = conn.execute(
            "SELECT oec.* FROM oto_children oc JOIN oto_expected_children oec "
            "ON oec.expected_child_spec_id=oc.expected_child_spec_id "
            "WHERE oc.child_client_order_id=?",
            (client_order_id,),
        ).fetchall()
        if len(pending) == 1:
            return "oto_pending", pending[0]
        raise ExecutionLifecycleNotFoundError(
            f"order {client_order_id!r} has no Phase 7 reservation authority"
        )

    @staticmethod
    def _batch_requires_partial_oto_authority(
        conn: sqlite3.Connection, orders: tuple[Order, ...]
    ) -> bool:
        for order in orders:
            if order.status is not OrderStatus.PARTIALLY_FILLED:
                continue
            reservation = conn.execute(
                "SELECT * FROM entry_reservations WHERE claimed_client_order_id=?",
                (order.client_order_id,),
            ).fetchone()
            if reservation is not None and ExecutionLifecycleStore._batch_has_oto_child_snapshot(
                conn, reservation, orders
            ):
                return True
        return False

    @staticmethod
    def _batch_has_oto_child_snapshot(
        conn: sqlite3.Connection,
        reservation: sqlite3.Row,
        orders: tuple[Order, ...],
    ) -> bool:
        for order in orders:
            present = conn.execute(
                "SELECT 1 FROM contingent_protective_authorizations cpa "
                "JOIN oto_expected_children oec ON oec.contingent_authorization_id="
                "cpa.contingent_authorization_id "
                "JOIN oto_children oc ON oc.expected_child_spec_id=oec.expected_child_spec_id "
                "WHERE cpa.entry_reservation_id=? AND oc.child_client_order_id=? LIMIT 1",
                (reservation["entry_reservation_id"], order.client_order_id),
            ).fetchone()
            if present is not None:
                return True
        return False

    @staticmethod
    def _stage_oto_child(conn: sqlite3.Connection, order: Order, event_at: datetime) -> None:
        row = conn.execute(
            "SELECT * FROM orders WHERE client_order_id=?", (order.client_order_id,)
        ).fetchone()
        if row is None or row["status"] not in {"held", "submitted"}:
            raise ExecutionLifecycleStateError("pending OTO child is not held/submitted")
        if row["broker_order_id"] != order.broker_order_id:
            raise ExecutionLifecycleConflictError("OTO child broker identity changed")
        conn.execute(
            "UPDATE orders SET quantity=?, status='submitted', "
            "submitted_at=COALESCE(submitted_at, ?), updated_at=? WHERE client_order_id=?",
            (
                order.quantity,
                event_at.isoformat(),
                event_at.isoformat(),
                order.client_order_id,
            ),
        )

    @staticmethod
    def _validate_immutable_order(row: sqlite3.Row, order: Order) -> None:
        comparisons = {
            "symbol": order.symbol,
            "side": order.side.value,
            "order_type": order.order_type.value,
            "time_in_force": order.time_in_force.value,
        }
        for field, expected in comparisons.items():
            if row[field] != expected:
                raise ExecutionLifecycleConflictError(f"order immutable {field} disagrees")
        for field, expected in (
            ("quantity", order.quantity),
            ("limit_price", order.limit_price),
            ("stop_price", order.stop_price),
        ):
            actual = row[field]
            if (actual is None) != (expected is None) or (
                actual is not None and Decimal(str(actual)) != Decimal(str(expected))
            ):
                raise ExecutionLifecycleConflictError(f"order immutable {field} disagrees")
        if row["broker_order_id"] not in {None, order.broker_order_id}:
            raise ExecutionLifecycleConflictError("order broker identity is immutable")

    def _apply_order(
        self,
        conn: sqlite3.Connection,
        order: Order,
        fills: list[Fill],
        reservation: sqlite3.Row,
        kind: str,
        event_at: datetime,
    ) -> list[str]:
        row = conn.execute(
            "SELECT * FROM orders WHERE client_order_id=?", (order.client_order_id,)
        ).fetchone()
        if row is None:
            raise ExecutionLifecycleNotFoundError("admitted journal order is absent")
        self._validate_immutable_order(row, order)
        was_ingested = conn.execute(
            "SELECT 1 FROM execution_batches eb, json_each(eb.accepted_order_ids_json) ids "
            "WHERE ids.value=? LIMIT 1",
            (order.client_order_id,),
        ).fetchone()
        if was_ingested is not None and row["updated_at"] is not None:
            if order.updated_at is None or order.updated_at < _stored_utc(
                "orders.updated_at", row["updated_at"]
            ):
                raise ExecutionLifecycleStateError("order lifecycle timestamp regressed")
        old_status = row["status"]
        new_status = order.status.value
        if new_status != old_status and new_status not in _ORDER_TRANSITIONS.get(old_status, ()):
            raise ExecutionLifecycleStateError(
                f"illegal order transition {old_status!r} -> {new_status!r}"
            )
        scale = reservation["quantity_scale"]
        price_scale = reservation["price_scale"]
        new_fill_ids: list[str] = []
        for fill in fills:
            if fill.symbol != order.symbol or fill.side is not order.side:
                raise ExecutionLifecycleEvidenceError("fill symbol/side disagrees with order")
            existing = conn.execute(
                "SELECT * FROM fills WHERE fill_id=?", (fill.fill_id,)
            ).fetchone()
            values = (
                fill.client_order_id,
                fill.symbol,
                fill.side.value,
                fill.quantity,
                fill.price,
                fill.filled_at.isoformat(),
            )
            if existing is not None:
                persisted = tuple(
                    existing[key]
                    for key in (
                        "client_order_id",
                        "symbol",
                        "side",
                        "quantity",
                        "price",
                        "filled_at",
                    )
                )
                if any(
                    Decimal(str(a)) != Decimal(str(b)) if type(a) in {int, float} else a != b
                    for a, b in zip(persisted, values, strict=True)
                ):
                    raise ExecutionLifecycleConflictError(
                        "fill identity conflicts with durable row"
                    )
                continue
            conn.execute(
                "INSERT INTO fills (fill_id,client_order_id,symbol,side,quantity,price,filled_at) "
                "VALUES (?,?,?,?,?,?,?)",
                (fill.fill_id,) + values,
            )
            new_fill_ids.append(fill.fill_id)
        durable = conn.execute(
            "SELECT * FROM fills WHERE client_order_id=? ORDER BY filled_at,fill_id",
            (order.client_order_id,),
        ).fetchall()
        total = 0
        weighted = 0
        for fill_row in durable:
            if fill_row["symbol"] != order.symbol or fill_row["side"] != order.side.value:
                raise ExecutionLifecycleEvidenceError("durable fill identity disagrees with order")
            quantity = _scaled("fills.quantity", fill_row["quantity"], scale)
            price = _scaled("fills.price", fill_row["price"], price_scale)
            total += quantity
            weighted += quantity * price
        order_filled = _scaled(
            "Order.filled_quantity", order.filled_quantity, scale, positive=False
        )
        if total != order_filled:
            raise ExecutionLifecycleEvidenceError("order cumulative quantity disagrees with fills")
        if total == 0:
            if (
                fills
                or order.filled_avg_price is not None
                or new_status in {"partially_filled", "filled"}
            ):
                raise ExecutionLifecycleEvidenceError("zero-fill order has fill-only evidence")
        else:
            # A weighted average of exact fills/quantities need not itself be
            # exact at price_scale (e.g. 1 @ $10.00 + 2 @ $10.01 averages to
            # a repeating decimal) -- only each individual fill price must
            # be exact (already enforced above via `_scaled`). Floor to
            # price_scale, matching the authoritative weighted-numerator
            # technique in `backtest/execution.py`'s `SimulatedExecutionHandler`.
            if (
                order.filled_avg_price is None
                or _scaled("Order.filled_avg_price", order.filled_avg_price, price_scale)
                != weighted // total
            ):
                raise ExecutionLifecycleEvidenceError("order weighted average disagrees with fills")
            total_order = _scaled("Order.quantity", order.quantity, scale)
            expected_status = "filled" if total == total_order else "partially_filled"
            if total > total_order or new_status != expected_status:
                raise ExecutionLifecycleEvidenceError("order fill status disagrees with aggregate")
        updated = order.updated_at or event_at
        conn.execute(
            "UPDATE orders SET status=?,broker_order_id=COALESCE(?,broker_order_id),"
            "filled_quantity=?,filled_avg_price=?,submitted_at=COALESCE(submitted_at,?),"
            "updated_at=? WHERE client_order_id=?",
            (
                new_status,
                order.broker_order_id,
                order.filled_quantity,
                order.filled_avg_price,
                order.submitted_at.isoformat() if order.submitted_at else event_at.isoformat(),
                updated.isoformat(),
                order.client_order_id,
            ),
        )
        authorized = (
            reservation["original_quantity"] if kind == "entry" else reservation["granted_quantity"]
        )
        released = reservation["released_quantity"]
        remaining = authorized - total - released
        if remaining < 0:
            raise ExecutionLifecycleEvidenceError("reservation fill exceeds authorized quantity")
        state = (
            "FILLED" if total and remaining == 0 else "PARTIALLY_FILLED" if total else "SUBMITTED"
        )
        table = "entry_reservations" if kind == "entry" else "close_reservations"
        if reservation["state"] == "CLAIMED" and state != "SUBMITTED":
            conn.execute(
                f"UPDATE {table} SET state='SUBMITTED' WHERE claimed_client_order_id=?",
                (order.client_order_id,),
            )
        conn.execute(
            f"UPDATE {table} "
            "SET state=?,filled_quantity=?,remaining_quantity=? WHERE claimed_client_order_id=?",
            (state, total, remaining, order.client_order_id),
        )
        return new_fill_ids

    @staticmethod
    def _advance_close_accounting(
        conn: sqlite3.Connection,
        reservation: sqlite3.Row,
        order: Order,
        event_at: datetime,
    ) -> str | None:
        current = conn.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id=?",
            (reservation["close_reservation_id"],),
        ).fetchone()
        if current is None:
            raise ExecutionLifecycleNotFoundError("close reservation disappeared")
        if current["reservation_kind"] == "protective_stop":
            stop = conn.execute(
                "SELECT * FROM protective_stops WHERE close_reservation_id=?",
                (current["close_reservation_id"],),
            ).fetchone()
            if stop is None:
                raise ExecutionLifecycleNotFoundError("protective close has no protective stop")
            stop_state = "SUPERSEDED" if current["remaining_quantity"] == 0 else "ACTIVE"
            conn.execute(
                "UPDATE protective_stops SET state=?,covered_quantity=?,updated_at=? "
                "WHERE protective_stop_id=?",
                (
                    stop_state,
                    current["remaining_quantity"],
                    event_at.isoformat(),
                    stop["protective_stop_id"],
                ),
            )
        episode = conn.execute(
            "SELECT * FROM position_episodes WHERE position_episode_id=?",
            (current["position_episode_id"],),
        ).fetchone()
        if episode is None:
            raise ExecutionLifecycleNotFoundError("close reservation episode is absent")
        entry = conn.execute(
            "SELECT filled_quantity,quantity_scale FROM entry_reservations "
            "WHERE entry_reservation_id=?",
            (current["parent_entry_reservation_id"],),
        ).fetchone()
        if entry is None or entry["quantity_scale"] != current["quantity_scale"]:
            raise ExecutionLifecycleEvidenceError("close parent entry/scales disagree")
        total_exit = conn.execute(
            "SELECT COALESCE(SUM(filled_quantity),0) AS total FROM close_reservations "
            "WHERE position_episode_id=? AND parent_entry_reservation_id=?",
            (current["position_episode_id"], current["parent_entry_reservation_id"]),
        ).fetchone()["total"]
        if type(total_exit) is not int or total_exit > entry["filled_quantity"]:
            raise ExecutionLifecycleEvidenceError("episode exit fills exceed entry fills")
        if total_exit == entry["filled_quantity"]:
            if episode["state"] == "OPEN":
                conn.execute(
                    "UPDATE position_episodes SET state='CLOSED',closed_at=? "
                    "WHERE position_episode_id=?",
                    (event_at.isoformat(), current["position_episode_id"]),
                )
            elif episode["state"] != "CLOSED" or episode["closed_at"] != event_at.isoformat():
                raise ExecutionLifecycleConflictError("episode closure conflicts with replay")
            return current["position_episode_id"]
        if episode["state"] != "OPEN":
            raise ExecutionLifecycleStateError("non-flat episode is not OPEN")
        return None
