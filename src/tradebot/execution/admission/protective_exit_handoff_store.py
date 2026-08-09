"""ProtectiveExitHandoffStore: atomic protective-exit handoff preparation
(Task 5C2).

Creates the real Phase 7C strategy-exit reservation and local
`pending_submit` MARKET SELL replacement, then binds both to the
still-live protective target in one durable v4 `PREPARED`
`protective_exit_handoffs` transaction (`phase8_execution_schema`,
Task 5C1). This module implements exactly `prepare()` and `get()` — no
handler method is called and no existing protection is canceled, released,
or superseded during this slice; `resolve()`/outcome persistence/ambiguity
reconciliation are Task 5C3/5C4.

Every identity/economic value this module persists is derived from
authenticated durable rows, stabilized broker evidence, the Phase 7
deterministic order identity (`execution.idempotency`), and the approved v4
canonical-content builder — never invented from the caller-supplied
`target: Order`, which is handler-observed evidence to *authenticate*, not
an authority to invent strategy/symbol/quantity/price/TIF from.
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, TimeInForce
from tradebot.core.scaled_decimal import RoundingDirection, from_scaled_int, to_scaled_int
from tradebot.execution.admission.phase7b_close_reservation_store import (
    Phase7BCloseReservationStore,
    prepare_strategy_exit_supersession_on_connection,
)
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork
from tradebot.execution.admission.phase8_execution_schema import (
    Phase8ExecutionSchemaError,
    build_protective_exit_handoff_canonical_content,
    build_protective_exit_handoff_id,
    resolve_expected_target_time_in_force,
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
    ProtectiveExitHandoffSchemaAuthorityError,
    ProtectiveExitHandoffStateError,
    ProtectiveExitHandoffTargetEvidenceMismatchError,
    ProtectiveExitHandoffValidationError,
    ReplacementOrderInstruction,
)
from tradebot.execution.broker_evidence_adapter import (
    DEFAULT_MAX_SNAPSHOT_RETRIES,
    BrokerEvidenceAdapter,
    BrokerEvidenceSource,
)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_TARGET_ORDER_TYPES = (OrderType.STOP, OrderType.STOP_LIMIT)


def _require_utc(name: str, value: object) -> datetime:
    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ProtectiveExitHandoffValidationError(
            f"{name} must be an exact timezone-aware UTC datetime, got {value!r}"
        )
    return value


def _require_nonempty_str(name: str, value: object) -> str:
    if type(value) is not str or not value.strip():
        raise ProtectiveExitHandoffValidationError(f"{name} must be a non-empty str, got {value!r}")
    return value


def _parse_utc_timestamp(field_label: str, raw_value: object) -> datetime:
    if type(raw_value) is not str:
        raise ProtectiveExitHandoffIntegrityError(f"{field_label} must be persisted text evidence")
    try:
        parsed = datetime.fromisoformat(raw_value)
    except ValueError as exc:
        raise ProtectiveExitHandoffIntegrityError(
            f"{field_label} {raw_value!r} could not be parsed as an ISO-8601 timestamp"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ProtectiveExitHandoffIntegrityError(
            f"{field_label} {raw_value!r} must be a timezone-aware UTC timestamp"
        )
    return parsed


def _exact_scaled(field_label: str, value: object, scale: int) -> int:
    """Converts a durable/handler-observed numeric field to a scaled
    integer only when it is exactly representable at `scale` — mirrors
    `oto_protection_store._scaled_numeric`'s hardened conversion exactly
    (never a lookalike type, never NaN/Infinity, never a silently-rounded
    value)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"{field_label} must be an exact int or float, got {value!r}"
        )
    decimal_value = Decimal(str(value))
    if not decimal_value.is_finite():
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(f"{field_label} must be finite")
    scaled = to_scaled_int(decimal_value, scale, RoundingDirection.FLOOR)
    if from_scaled_int(scaled, scale) != decimal_value:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"{field_label}={value!r} is not exactly representable at scale {scale!r}"
        )
    return scaled


def _datetime_to_epoch_us(value: datetime) -> int:
    delta = value - _EPOCH
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


class ProtectiveExitHandoffStore:
    """Public API. Owns exactly one `Phase7BUnitOfWork` per caller-supplied
    connection; never opens or closes the connection itself. `broker` is a
    mandatory, structurally non-forgeable `BrokerEvidenceSource` dependency,
    exactly mirroring `Phase7BCloseReservationStore`'s own CRITICAL-1
    convention: there is no parameter anywhere in this class through which
    a caller can hand in a pre-built portfolio/broker DTO in its place."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        broker: BrokerEvidenceSource,
        *,
        max_broker_retries: int = DEFAULT_MAX_SNAPSHOT_RETRIES,
    ) -> None:
        self._uow = Phase7BUnitOfWork(conn)
        self._broker_evidence_adapter = BrokerEvidenceAdapter(broker, max_broker_retries)
        self._close_store = Phase7BCloseReservationStore(
            conn, broker, max_broker_retries=max_broker_retries
        )

    # ------------------------------------------------------------------
    # get()
    # ------------------------------------------------------------------

    def get(self, handoff_id: str) -> ProtectiveExitHandoffRecord | None:
        """Returns the `protective_exit_handoffs` row at `handoff_id`, or
        `None` if no such row exists. Verifies v4 schema authority and the
        row's own canonical JSON/hash/relationship evidence before
        returning; raises a typed integrity error rather than returning
        partial data for malformed/tampered evidence."""
        _require_nonempty_str("handoff_id", handoff_id)
        conn = self._uow.conn
        _verify_schema_authority(conn)
        row = conn.execute(
            "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
        ).fetchone()
        if row is None:
            return None
        return _build_record_from_row(conn, row)

    # ------------------------------------------------------------------
    # prepare()
    # ------------------------------------------------------------------

    def prepare(
        self,
        *,
        trigger_key: str,
        protective_close_reservation_id: str,
        target: Order,
        evaluated_at: datetime,
        expires_at: datetime,
    ) -> PreparedProtectiveExitHandoff:
        """Prepares (or, on an exact retry, idempotently replays) one
        atomic protective-exit handoff transaction. See module docstring."""
        _require_nonempty_str("trigger_key", trigger_key)
        _require_nonempty_str("protective_close_reservation_id", protective_close_reservation_id)
        if not isinstance(target, Order):
            raise ProtectiveExitHandoffValidationError(
                f"target must be a tradebot.core.models.Order, got {type(target)!r}"
            )
        _require_utc("evaluated_at", evaluated_at)
        _require_utc("expires_at", expires_at)
        if evaluated_at >= expires_at:
            raise ProtectiveExitHandoffValidationError(
                f"evaluated_at {evaluated_at.isoformat()!r} must be strictly before "
                f"expires_at {expires_at.isoformat()!r}"
            )

        broker_evidence = self._broker_evidence_adapter.acquire()
        if not broker_evidence.is_coherent:
            raise ProtectiveExitHandoffIncoherentBrokerEvidenceError(
                f"broker evidence for protective close_reservation "
                f"{protective_close_reservation_id!r} did not stabilize after "
                f"{broker_evidence.retry_count} attempt(s) — refusing to prepare against "
                "unconfirmed evidence, no transaction opened"
            )

        with self._uow.transaction() as conn:
            _verify_schema_authority(conn)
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
        broker_evidence,
    ) -> PreparedProtectiveExitHandoff:
        evidence = _load_and_bind_protective_evidence(
            conn,
            protective_close_reservation_id=protective_close_reservation_id,
            target=target,
            broker_evidence=broker_evidence,
        )

        admitted = prepare_strategy_exit_supersession_on_connection(
            self._close_store,
            conn,
            trigger_key=trigger_key,
            position_episode_id=evidence.position_episode_id,
            parent_entry_reservation_id=evidence.parent_entry_reservation_id,
            strategy_id=evidence.strategy_id,
            symbol=evidence.symbol,
            quantity_scale=evidence.quantity_scale,
            price_scale=evidence.price_scale,
            granted_quantity=evidence.replacement_quantity_scaled,
            protective_close_reservation_id=protective_close_reservation_id,
            evaluated_at=evaluated_at,
            expires_at=expires_at,
            broker_evidence=broker_evidence,
        )
        replacement_client_order_id = admitted.claimed_client_order_id
        if replacement_client_order_id is None:
            raise ProtectiveExitHandoffIntegrityError(
                "the just-admitted strategy-exit close reservation carries no "
                "claimed_client_order_id"
            )

        envelope_row = conn.execute(
            "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
            (trigger_key,),
        ).fetchone()
        if envelope_row is None:
            raise ProtectiveExitHandoffIntegrityError(
                f"no trigger_signal_envelopes row for trigger_key {trigger_key!r} despite the "
                "strategy-exit reservation itself having just required one"
            )
        decision_time = _parse_utc_timestamp(
            "trigger_signal_envelopes.decision_time", envelope_row["decision_time"]
        )

        handoff_id = build_protective_exit_handoff_id(admitted.close_reservation_id)
        canonical_json, content_hash = build_protective_exit_handoff_canonical_content(
            handoff_id=handoff_id,
            strategy_exit_close_reservation_id=admitted.close_reservation_id,
            superseded_close_reservation_id=protective_close_reservation_id,
            protective_stop_id=evidence.protective_stop_id,
            position_episode_id=evidence.position_episode_id,
            parent_entry_client_order_id=evidence.parent_entry_client_order_id,
            strategy_id=evidence.strategy_id,
            symbol=evidence.symbol,
            quantity_scale=evidence.quantity_scale,
            price_scale=evidence.price_scale,
            replacement_quantity_scaled=evidence.replacement_quantity_scaled,
            target_client_order_id=evidence.target_client_order_id,
            target_broker_order_id=evidence.target_broker_order_id,
            target_order_type=evidence.target_order_type,
            target_time_in_force=evidence.target_time_in_force,
            target_stop_price_scaled=evidence.target_stop_price_scaled,
            target_limit_price_scaled=evidence.target_limit_price_scaled,
            replacement_client_order_id=replacement_client_order_id,
            prepared_at=evaluated_at.isoformat(),
        )

        existing_row = conn.execute(
            "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
        ).fetchone()
        if existing_row is not None:
            if existing_row["content_hash"] != content_hash:
                raise ProtectiveExitHandoffReplayConflictError(
                    f"protective_exit_handoffs row {handoff_id!r} already exists with a "
                    "disagreeing content_hash — a genuine conflicting retry"
                )
            record = _build_record_from_row(conn, existing_row)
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
                    admitted.close_reservation_id,
                    protective_close_reservation_id,
                    evidence.protective_stop_id,
                    evidence.position_episode_id,
                    evidence.parent_entry_client_order_id,
                    evidence.strategy_id,
                    evidence.symbol,
                    evidence.quantity_scale,
                    evidence.price_scale,
                    evidence.replacement_quantity_scaled,
                    evidence.target_client_order_id,
                    evidence.target_broker_order_id,
                    evidence.target_order_type,
                    evidence.target_time_in_force,
                    evidence.target_stop_price_scaled,
                    evidence.target_limit_price_scaled,
                    replacement_client_order_id,
                    evaluated_at.isoformat(),
                    canonical_json,
                    content_hash,
                ),
            )
            inserted_row = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if inserted_row is None:
                raise ProtectiveExitHandoffIntegrityError(
                    f"just-inserted protective_exit_handoffs row {handoff_id!r} could not be "
                    "read back in the same transaction"
                )
            record = _build_record_from_row(conn, inserted_row)

        replacement_order_row = conn.execute(
            "SELECT * FROM orders WHERE client_order_id = ?", (replacement_client_order_id,)
        ).fetchone()
        if replacement_order_row is None:
            raise ProtectiveExitHandoffIntegrityError(
                f"replacement order {replacement_client_order_id!r} could not be read back"
            )
        replacement_quantity = from_scaled_int(
            evidence.replacement_quantity_scaled, evidence.quantity_scale
        )
        replacement = ReplacementOrderInstruction(
            instruction_id=replacement_client_order_id,
            parent_instruction_id=None,
            strategy_id=evidence.strategy_id,
            symbol=evidence.symbol,
            side=OrderSide.SELL,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce(evidence.target_time_in_force),
            quantity=float(replacement_quantity),
            limit_price=None,
            stop_price=None,
            source_bar_end=decision_time,
        )
        return PreparedProtectiveExitHandoff(record=record, replacement=replacement)


def _verify_schema_authority(conn: sqlite3.Connection) -> None:
    try:
        verify_v4_schema_authority(conn)
    except Phase8ExecutionSchemaError as exc:
        raise ProtectiveExitHandoffSchemaAuthorityError(
            f"protective_exit_handoffs v4 schema authority has drifted: {exc}"
        ) from exc


class _ProtectiveEvidence:
    """Pure data holder for the authenticated evidence `_prepare_on_
    connection` binds `prepare_strategy_exit_supersession_on_connection`
    and the v4 canonical-content builder to. Not a Pydantic model — purely
    an internal-to-this-module carrier, never returned to a caller."""

    def __init__(
        self,
        *,
        position_episode_id: str,
        parent_entry_reservation_id: str,
        parent_entry_client_order_id: str,
        protective_stop_id: str,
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
    ) -> None:
        self.position_episode_id = position_episode_id
        self.parent_entry_reservation_id = parent_entry_reservation_id
        self.parent_entry_client_order_id = parent_entry_client_order_id
        self.protective_stop_id = protective_stop_id
        self.strategy_id = strategy_id
        self.symbol = symbol
        self.quantity_scale = quantity_scale
        self.price_scale = price_scale
        self.replacement_quantity_scaled = replacement_quantity_scaled
        self.target_client_order_id = target_client_order_id
        self.target_broker_order_id = target_broker_order_id
        self.target_order_type = target_order_type
        self.target_time_in_force = target_time_in_force
        self.target_stop_price_scaled = target_stop_price_scaled
        self.target_limit_price_scaled = target_limit_price_scaled


def _load_and_bind_protective_evidence(
    conn: sqlite3.Connection,
    *,
    protective_close_reservation_id: str,
    target: Order,
    broker_evidence,
) -> _ProtectiveEvidence:
    protective_row = conn.execute(
        "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
        (protective_close_reservation_id,),
    ).fetchone()
    if protective_row is None:
        raise ProtectiveExitHandoffNotFoundError(
            f"no close_reservations row for {protective_close_reservation_id!r}"
        )
    if protective_row["reservation_kind"] != "protective_stop":
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"close_reservation {protective_close_reservation_id!r} has reservation_kind "
            f"{protective_row['reservation_kind']!r}, not protective_stop"
        )
    if protective_row["state"] != "SUBMITTED":
        raise ProtectiveExitHandoffStateError(
            f"close_reservation {protective_close_reservation_id!r} is in state "
            f"{protective_row['state']!r}, not SUBMITTED"
        )
    target_client_order_id = protective_row["claimed_client_order_id"]
    if target_client_order_id is None:
        raise ProtectiveExitHandoffIntegrityError(
            f"close_reservation {protective_close_reservation_id!r} is SUBMITTED but has no "
            "claimed_client_order_id"
        )
    strategy_id = protective_row["strategy_id"]
    symbol = protective_row["symbol"]
    quantity_scale = protective_row["quantity_scale"]
    price_scale = protective_row["price_scale"]
    replacement_quantity_scaled = protective_row["remaining_quantity"]
    if replacement_quantity_scaled <= 0:
        raise ProtectiveExitHandoffStateError(
            f"close_reservation {protective_close_reservation_id!r} has non-positive "
            f"remaining_quantity {replacement_quantity_scaled!r} — nothing to hand off"
        )

    episode_row = conn.execute(
        "SELECT * FROM position_episodes WHERE position_episode_id = ?",
        (protective_row["position_episode_id"],),
    ).fetchone()
    if episode_row is None:
        raise ProtectiveExitHandoffNotFoundError(
            f"no position_episodes row for {protective_row['position_episode_id']!r}"
        )
    if episode_row["state"] != "OPEN":
        raise ProtectiveExitHandoffStateError(
            f"position_episode {protective_row['position_episode_id']!r} is in state "
            f"{episode_row['state']!r}, not OPEN"
        )
    if (
        episode_row["strategy_id"] != strategy_id
        or episode_row["symbol"] != symbol
        or episode_row["quantity_scale"] != quantity_scale
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"position_episode {protective_row['position_episode_id']!r} disagrees with "
            f"close_reservation {protective_close_reservation_id!r} on "
            "strategy_id/symbol/quantity_scale"
        )

    parent_entry_reservation_id = protective_row["parent_entry_reservation_id"]
    if parent_entry_reservation_id is None:
        raise ProtectiveExitHandoffIntegrityError(
            f"close_reservation {protective_close_reservation_id!r} has no "
            "parent_entry_reservation_id"
        )
    parent_row = conn.execute(
        "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
        (parent_entry_reservation_id,),
    ).fetchone()
    if parent_row is None:
        raise ProtectiveExitHandoffNotFoundError(
            f"no entry_reservations row for {parent_entry_reservation_id!r}"
        )
    parent_entry_client_order_id = parent_row["claimed_client_order_id"]
    if parent_entry_client_order_id is None:
        raise ProtectiveExitHandoffIntegrityError(
            f"parent entry_reservation {parent_entry_reservation_id!r} has no "
            "claimed_client_order_id"
        )
    if (
        parent_row["strategy_id"] != strategy_id
        or parent_row["symbol"] != symbol
        or parent_row["position_episode_id"] != protective_row["position_episode_id"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"parent entry_reservation {parent_entry_reservation_id!r} disagrees with "
            f"close_reservation {protective_close_reservation_id!r} on "
            "strategy_id/symbol/position_episode_id"
        )
    parent_order_row = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?", (parent_entry_client_order_id,)
    ).fetchone()
    if parent_order_row is None:
        raise ProtectiveExitHandoffNotFoundError(
            f"no orders row for parent entry client_order_id {parent_entry_client_order_id!r}"
        )
    if (
        parent_order_row["side"] != OrderSide.BUY.value
        or parent_order_row["strategy_id"] != strategy_id
        or parent_order_row["symbol"] != symbol
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"parent order {parent_entry_client_order_id!r} disagrees with parent "
            f"entry_reservation {parent_entry_reservation_id!r} on side/strategy_id/symbol"
        )

    cpa_row = conn.execute(
        "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
        (parent_entry_reservation_id,),
    ).fetchone()
    if cpa_row is None:
        raise ProtectiveExitHandoffNotFoundError(
            f"no contingent_protective_authorizations row for parent entry_reservation "
            f"{parent_entry_reservation_id!r}"
        )
    if cpa_row["state"] != "CONVERTED":
        raise ProtectiveExitHandoffStateError(
            f"contingent_protective_authorizations {cpa_row['contingent_authorization_id']!r} "
            f"is in state {cpa_row['state']!r}, not CONVERTED"
        )
    if cpa_row["strategy_id"] != strategy_id or cpa_row["symbol"] != symbol:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "contingent_protective_authorizations disagrees with the protective close "
            "reservation on strategy_id/symbol"
        )
    expected_child_row = conn.execute(
        "SELECT * FROM oto_expected_children WHERE contingent_authorization_id = ?",
        (cpa_row["contingent_authorization_id"],),
    ).fetchone()
    if expected_child_row is None:
        raise ProtectiveExitHandoffNotFoundError(
            "no oto_expected_children row for contingent_authorization_id "
            f"{cpa_row['contingent_authorization_id']!r}"
        )
    child_row = conn.execute(
        "SELECT * FROM oto_children WHERE expected_child_spec_id = ?",
        (expected_child_row["expected_child_spec_id"],),
    ).fetchone()
    if child_row is None:
        raise ProtectiveExitHandoffNotFoundError(
            "no oto_children row for expected_child_spec_id "
            f"{expected_child_row['expected_child_spec_id']!r}"
        )
    if child_row["child_client_order_id"] != target_client_order_id:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"resolved OTO child {child_row['child_client_order_id']!r} disagrees with the "
            f"protective close reservation's own target {target_client_order_id!r}"
        )

    stop_row = conn.execute(
        "SELECT * FROM protective_stops WHERE close_reservation_id = ?",
        (protective_close_reservation_id,),
    ).fetchone()
    if stop_row is None:
        raise ProtectiveExitHandoffNotFoundError(
            f"no protective_stops row for close_reservation_id "
            f"{protective_close_reservation_id!r}"
        )
    if stop_row["state"] != "ACTIVE":
        raise ProtectiveExitHandoffStateError(
            f"protective_stops {stop_row['protective_stop_id']!r} is in state "
            f"{stop_row['state']!r}, not ACTIVE"
        )
    if (
        stop_row["position_episode_id"] != protective_row["position_episode_id"]
        or stop_row["parent_entry_reservation_id"] != parent_entry_reservation_id
        or stop_row["quantity_scale"] != quantity_scale
        or stop_row["price_scale"] != price_scale
        or stop_row["covered_quantity"] != replacement_quantity_scaled
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"protective_stops {stop_row['protective_stop_id']!r} disagrees with "
            f"close_reservation {protective_close_reservation_id!r} on "
            "episode/parent/scales/covered_quantity"
        )
    target_stop_price_scaled = stop_row["stop_price"]
    target_limit_price_scaled = stop_row["limit_price"]

    target_order_row = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?", (target_client_order_id,)
    ).fetchone()
    if target_order_row is None:
        raise ProtectiveExitHandoffNotFoundError(f"no orders row for {target_client_order_id!r}")
    if target_order_row["status"] != OrderStatus.SUBMITTED.value:
        raise ProtectiveExitHandoffStateError(
            f"target order {target_client_order_id!r} is in status "
            f"{target_order_row['status']!r}, not submitted"
        )
    if (
        target_order_row["side"] != OrderSide.SELL.value
        or target_order_row["strategy_id"] != strategy_id
        or target_order_row["symbol"] != symbol
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {target_client_order_id!r} disagrees with the protective close "
            "reservation on side/strategy_id/symbol"
        )
    target_order_type = target_order_row["order_type"]
    if target_order_type not in (order_type.value for order_type in _TARGET_ORDER_TYPES):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {target_client_order_id!r} has order_type "
            f"{target_order_type!r}, not stop/stop_limit"
        )
    if (
        _exact_scaled("orders.filled_quantity", target_order_row["filled_quantity"], quantity_scale)
        != 0
        or target_order_row["filled_avg_price"] is not None
    ):
        raise ProtectiveExitHandoffStateError(
            f"target order {target_client_order_id!r} is not zero-fill"
        )
    target_broker_order_id = target_order_row["broker_order_id"]
    if type(target_broker_order_id) is not str or not target_broker_order_id.strip():
        raise ProtectiveExitHandoffIntegrityError(
            f"target order {target_client_order_id!r} has no canonical broker_order_id"
        )
    if (
        _exact_scaled("orders.quantity", target_order_row["quantity"], quantity_scale)
        != replacement_quantity_scaled
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {target_client_order_id!r}'s own quantity disagrees with the "
            "protective close reservation's own remaining_quantity"
        )
    if target_order_row["stop_price"] is None or (
        _exact_scaled("orders.stop_price", target_order_row["stop_price"], price_scale)
        != target_stop_price_scaled
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {target_client_order_id!r}'s own stop_price disagrees with "
            f"protective_stops {stop_row['protective_stop_id']!r}'s own stop_price"
        )
    if (target_order_row["limit_price"] is None) != (target_limit_price_scaled is None):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {target_client_order_id!r}'s own limit_price presence disagrees "
            f"with protective_stops {stop_row['protective_stop_id']!r}'s own limit_price"
        )
    if target_limit_price_scaled is not None and (
        _exact_scaled("orders.limit_price", target_order_row["limit_price"], price_scale)
        != target_limit_price_scaled
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {target_client_order_id!r}'s own limit_price disagrees with "
            f"protective_stops {stop_row['protective_stop_id']!r}'s own limit_price"
        )
    if (target_order_type == OrderType.STOP.value) != (target_limit_price_scaled is None):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {target_client_order_id!r}'s order_type {target_order_type!r} "
            "disagrees with its own limit_price presence"
        )

    expected_time_in_force = resolve_expected_target_time_in_force(symbol)
    target_time_in_force = target_order_row["time_in_force"]
    if target_time_in_force != expected_time_in_force:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {target_client_order_id!r}'s own time_in_force "
            f"{target_time_in_force!r} disagrees with config-resolved expected value "
            f"{expected_time_in_force!r} for symbol {symbol!r}"
        )
    if expected_time_in_force == "gtc" and target_order_type != OrderType.STOP_LIMIT.value:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {target_client_order_id!r} must be stop_limit for a crypto "
            f"('gtc') target_time_in_force, got {target_order_type!r}"
        )

    _authenticate_handler_observed_target(
        target,
        target_client_order_id=target_client_order_id,
        target_broker_order_id=target_broker_order_id,
        symbol=symbol,
        order_type=target_order_type,
        time_in_force=target_time_in_force,
        quantity_scale=quantity_scale,
        price_scale=price_scale,
        replacement_quantity_scaled=replacement_quantity_scaled,
        target_stop_price_scaled=target_stop_price_scaled,
        target_limit_price_scaled=target_limit_price_scaled,
    )
    _authenticate_stabilized_broker_target(
        broker_evidence,
        target_client_order_id=target_client_order_id,
        target_broker_order_id=target_broker_order_id,
        symbol=symbol,
        quantity_scale=quantity_scale,
        price_scale=price_scale,
        replacement_quantity_scaled=replacement_quantity_scaled,
        target_stop_price_scaled=target_stop_price_scaled,
        target_limit_price_scaled=target_limit_price_scaled,
    )

    return _ProtectiveEvidence(
        position_episode_id=protective_row["position_episode_id"],
        parent_entry_reservation_id=parent_entry_reservation_id,
        parent_entry_client_order_id=parent_entry_client_order_id,
        protective_stop_id=stop_row["protective_stop_id"],
        strategy_id=strategy_id,
        symbol=symbol,
        quantity_scale=quantity_scale,
        price_scale=price_scale,
        replacement_quantity_scaled=replacement_quantity_scaled,
        target_client_order_id=target_client_order_id,
        target_broker_order_id=target_broker_order_id,
        target_order_type=target_order_type,
        target_time_in_force=target_time_in_force,
        target_stop_price_scaled=target_stop_price_scaled,
        target_limit_price_scaled=target_limit_price_scaled,
    )


def _authenticate_handler_observed_target(
    target: Order,
    *,
    target_client_order_id: str,
    target_broker_order_id: str,
    symbol: str,
    order_type: str,
    time_in_force: str,
    quantity_scale: int,
    price_scale: int,
    replacement_quantity_scaled: int,
    target_stop_price_scaled: int,
    target_limit_price_scaled: int | None,
) -> None:
    """Cross-checks the caller-supplied, handler-observed `target` against
    the authenticated durable `orders` row it must describe. `target` is
    evidence to authenticate, never an authority — every field must agree
    exactly with what this module already derived from durable rows."""
    mismatches: dict[str, tuple[object, object]] = {}
    if target.client_order_id != target_client_order_id:
        mismatches["client_order_id"] = (target.client_order_id, target_client_order_id)
    if target.symbol != symbol:
        mismatches["symbol"] = (target.symbol, symbol)
    if target.side != OrderSide.SELL:
        mismatches["side"] = (target.side, OrderSide.SELL)
    if target.order_type.value != order_type:
        mismatches["order_type"] = (target.order_type.value, order_type)
    if target.time_in_force.value != time_in_force:
        mismatches["time_in_force"] = (target.time_in_force.value, time_in_force)
    if target.status != OrderStatus.SUBMITTED:
        mismatches["status"] = (target.status, OrderStatus.SUBMITTED)
    if target.broker_order_id != target_broker_order_id:
        mismatches["broker_order_id"] = (target.broker_order_id, target_broker_order_id)
    if target.filled_quantity != 0.0 or target.filled_avg_price is not None:
        mismatches["fill_state"] = (
            (target.filled_quantity, target.filled_avg_price),
            (0.0, None),
        )
    if _exact_scaled("target.quantity", target.quantity, quantity_scale) != (
        replacement_quantity_scaled
    ):
        mismatches["quantity"] = (target.quantity, replacement_quantity_scaled)
    if target.stop_price is None or _exact_scaled(
        "target.stop_price", target.stop_price, price_scale
    ) != (target_stop_price_scaled):
        mismatches["stop_price"] = (target.stop_price, target_stop_price_scaled)
    if (target.limit_price is None) != (target_limit_price_scaled is None) or (
        target.limit_price is not None
        and target_limit_price_scaled is not None
        and _exact_scaled("target.limit_price", target.limit_price, price_scale)
        != target_limit_price_scaled
    ):
        mismatches["limit_price"] = (target.limit_price, target_limit_price_scaled)
    if mismatches:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"handler-observed target order disagrees with the authenticated durable target "
            f"order on: {mismatches!r}"
        )


def _authenticate_stabilized_broker_target(
    broker_evidence,
    *,
    target_client_order_id: str,
    target_broker_order_id: str,
    symbol: str,
    quantity_scale: int,
    price_scale: int,
    replacement_quantity_scaled: int,
    target_stop_price_scaled: int,
    target_limit_price_scaled: int | None,
) -> None:
    """Proves the still-live protective target genuinely appears in the
    already-stabilized (`BrokerEvidenceAdapter.acquire()`, is_coherent=True)
    broker-open-orders evidence — never merely the local `orders` row."""
    broker_order = next(
        (
            order
            for order in broker_evidence.broker_open_orders
            if order.client_order_id == target_client_order_id
        ),
        None,
    )
    if broker_order is None:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"target order {target_client_order_id!r} is not present in the stabilized "
            "broker-open-orders evidence"
        )
    mismatches: dict[str, tuple[object, object]] = {}
    if broker_order.broker_order_id != target_broker_order_id:
        mismatches["broker_order_id"] = (broker_order.broker_order_id, target_broker_order_id)
    if broker_order.symbol != symbol:
        mismatches["symbol"] = (broker_order.symbol, symbol)
    if broker_order.side != OrderSide.SELL:
        mismatches["side"] = (broker_order.side, OrderSide.SELL)
    if broker_order.status != OrderStatus.SUBMITTED:
        mismatches["status"] = (broker_order.status, OrderStatus.SUBMITTED)
    if broker_order.filled_quantity != 0.0:
        mismatches["filled_quantity"] = (broker_order.filled_quantity, 0.0)
    if (
        _exact_scaled("broker_order.quantity", broker_order.quantity, quantity_scale)
        != replacement_quantity_scaled
    ):
        mismatches["quantity"] = (broker_order.quantity, replacement_quantity_scaled)
    if broker_order.stop_price is None or _exact_scaled(
        "broker_order.stop_price", broker_order.stop_price, price_scale
    ) != (target_stop_price_scaled):
        mismatches["stop_price"] = (broker_order.stop_price, target_stop_price_scaled)
    if (broker_order.limit_price is None) != (target_limit_price_scaled is None) or (
        broker_order.limit_price is not None
        and target_limit_price_scaled is not None
        and _exact_scaled("broker_order.limit_price", broker_order.limit_price, price_scale)
        != target_limit_price_scaled
    ):
        mismatches["limit_price"] = (broker_order.limit_price, target_limit_price_scaled)
    if mismatches:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"stabilized broker-open target order disagrees with the authenticated durable "
            f"target order on: {mismatches!r}"
        )


def _build_record_from_row(
    conn: sqlite3.Connection, row: sqlite3.Row
) -> ProtectiveExitHandoffRecord:
    """Reconstructs a `ProtectiveExitHandoffRecord` from a raw
    `protective_exit_handoffs` row, re-verifying its canonical JSON/hash
    round-trips through the approved builder (proving the row's own
    `target_time_in_force` still agrees with the committed config
    authority) and that its `parent_entry_client_order_id` still resolves
    to a real `entry_reservations` row — never returning partial data for
    malformed/tampered evidence."""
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
    if canonical_json != row["canonical_json"] or content_hash != row["content_hash"]:
        raise ProtectiveExitHandoffIntegrityError(
            f"protective_exit_handoffs row {row['handoff_id']!r} canonical_json/content_hash "
            "does not round-trip through the approved builder — malformed or tampered evidence"
        )

    parent_row = conn.execute(
        "SELECT entry_reservation_id FROM entry_reservations WHERE claimed_client_order_id = ? "
        "AND strategy_id = ? AND symbol = ? AND position_episode_id = ?",
        (
            row["parent_entry_client_order_id"],
            row["strategy_id"],
            row["symbol"],
            row["position_episode_id"],
        ),
    ).fetchone()
    if parent_row is None:
        raise ProtectiveExitHandoffIntegrityError(
            f"protective_exit_handoffs row {row['handoff_id']!r}'s own "
            f"parent_entry_client_order_id {row['parent_entry_client_order_id']!r} does not "
            "resolve to a real, relationship-matching entry_reservations row"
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
        prepared_at=_parse_utc_timestamp(
            "protective_exit_handoffs.prepared_at", row["prepared_at"]
        ),
        resolved_at=(
            None
            if row["resolved_at"] is None
            else _parse_utc_timestamp("protective_exit_handoffs.resolved_at", row["resolved_at"])
        ),
        ambiguity_reconciled_at=(
            None
            if row["ambiguity_reconciled_at"] is None
            else _parse_utc_timestamp(
                "protective_exit_handoffs.ambiguity_reconciled_at",
                row["ambiguity_reconciled_at"],
            )
        ),
        canonical_reconciliation_json=row["reconciliation_json"],
        canonical_json=row["canonical_json"],
        content_hash=row["content_hash"],
    )
