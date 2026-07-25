"""Phase7BEntryReservationStore: Slice 3's one public operation,
admit_entry_reservation() — Phase 7B Slice 3, Entry Reservation Admission
Reconciliation (PROJECT.md §16).

Reconciles Phase 7A's `AdmissionStore.t2a_presubmit_admission`, which already
treats order-journaling and reservation-claim as one atomic unit, with the
Phase 7B identity model: expected-client-order-identity assignment, the
internal `orders` row, the reservation claim, and its linked
`contingent_protective_authorizations` transition all happen inside exactly
one `Phase7BUnitOfWork` transaction. `client_order_id` is never
caller-supplied — every identity input is read from persisted, authoritative
rows (the reservation itself and its linked `trigger_signal_envelopes` row),
using the existing, live-Alpaca-verified `execution.idempotency.
generate_client_order_id`.

Entry-reservation creation remains `AdmissionStore.t1_decision_and_initial_
reservation`'s job, unmodified. This module never inserts `entry_reservations`
rows, never writes `trigger_signal_envelopes` (no production writer for that
table exists anywhere — PROJECT.md §16, PHASE_7B_ARCHITECTURE.md), and never
touches `close_reservations`, holds, safety authorizations, or the broker.

`order_type`/`time_in_force` have no column on `entry_reservations` at all —
mirroring `AdmissionStore.t2a_presubmit_admission`'s own precedent of taking
`time_in_force` from the caller rather than the reservation, this module uses
fixed internal defaults (`limit` / `day`) for the equity entries this slice is
exercised against today. This is a narrow, deliberately scoped placeholder,
not a general policy: a future orchestration layer (whichever slice actually
wires strategy-to-admission dispatch) must supply the real per-symbol value
before crypto entries (which reject `day`, per PROJECT.md §11) are admitted
through this path.
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta

from tradebot.core.models import OrderSide
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.execution.admission.phase7b_entry_reservation_models import (
    ContingentAuthorizationConflictError,
    ContingentAuthorizationNotFoundError,
    EntryReservationBlockedByHoldError,
    EntryReservationNotFoundError,
    EntryReservationRecord,
    EnvelopeEvidenceInvalidError,
    EnvelopeMismatchError,
    EnvelopeNotFoundError,
    IdentityConflictError,
    InvalidReservationStateError,
    OrderJournalConflictError,
    PreexistingOrderBypassedAdmissionError,
    PreexistingOrderConflictError,
    ReservationPersistenceInvariantError,
)
from tradebot.execution.admission.phase7b_schema import now_epoch_us
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork
from tradebot.execution.admission.store import CONTINGENT_AUTHORIZATION_TRANSITIONS
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id

# trg_entry_reservation_claim_blocked_by_hold's exact RAISE(ABORT, ...) message
# (phase7b_schema.TRIGGER_DDL) — the sole authority for hold enforcement; no
# earlier precheck exists (carry-forward item, PROJECT.md §16: "the trigger
# remains authoritative; do not replace it with a pre-check").
_HOLD_BLOCK_MESSAGE_FRAGMENT = "entry reservation dispatch blocked"

_ENTRY_ORDER_TYPE = "limit"
_ENTRY_TIME_IN_FORCE = "day"

_ADMITTABLE_STATES = frozenset({"RESERVED", "CLAIMED"})
_ORDER_IDENTITY_FIELDS = (
    "canonical_identity",
    "strategy_id",
    "symbol",
    "side",
    "quantity",
    "order_type",
    "time_in_force",
    "limit_price",
    "stop_price",
)


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _row_to_record(row: sqlite3.Row) -> EntryReservationRecord:
    return EntryReservationRecord(
        entry_reservation_id=row["entry_reservation_id"],
        trigger_key=row["trigger_key"],
        strategy_id=row["strategy_id"],
        symbol=row["symbol"],
        state=row["state"],
        expected_client_order_id=row["expected_client_order_id"],
        claimed_client_order_id=row["claimed_client_order_id"],
        client_order_id_scheme=row["client_order_id_scheme"],
        client_order_id_scheme_version=row["client_order_id_scheme_version"],
        identity_source_type=row["identity_source_type"],
        identity_source_id=row["identity_source_id"],
        validation_revision=row["validation_revision"],
    )


def _parse_decision_time(raw_decision_time: str | None) -> datetime:
    """Parses trigger_signal_envelopes.decision_time as a timezone-aware UTC
    timestamp. Never lets a raw ValueError/TypeError escape from malformed,
    missing, naive, or non-UTC-offset persisted evidence."""
    try:
        parsed = datetime.fromisoformat(raw_decision_time)
    except (ValueError, TypeError) as exc:
        raise EnvelopeEvidenceInvalidError(
            f"trigger_signal_envelopes.decision_time {raw_decision_time!r} could not be "
            "parsed as an ISO-8601 timestamp"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise EnvelopeEvidenceInvalidError(
            f"trigger_signal_envelopes.decision_time {raw_decision_time!r} must be a "
            "timezone-aware UTC timestamp"
        )
    return parsed


class EntryReservationRepository:
    def get(
        self, conn: sqlite3.Connection, entry_reservation_id: str
    ) -> EntryReservationRecord | None:
        row = conn.execute(
            "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
            (entry_reservation_id,),
        ).fetchone()
        return _row_to_record(row) if row is not None else None


class Phase7BEntryReservationStore:
    """Public API. Owns exactly one Phase7BUnitOfWork per caller-supplied
    connection; never opens or closes the connection itself."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._uow = Phase7BUnitOfWork(conn)
        self._reservations = EntryReservationRepository()

    def get_entry_reservation(self, entry_reservation_id: str) -> EntryReservationRecord | None:
        return self._reservations.get(self._uow.conn, entry_reservation_id)

    def admit_entry_reservation(self, entry_reservation_id: str) -> EntryReservationRecord:
        with self._uow.transaction() as conn:
            reservation_row = conn.execute(
                "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
                (entry_reservation_id,),
            ).fetchone()
            if reservation_row is None:
                raise EntryReservationNotFoundError(
                    f"no entry_reservations row for {entry_reservation_id!r}"
                )

            state = reservation_row["state"]
            if state not in _ADMITTABLE_STATES:
                raise InvalidReservationStateError(
                    f"entry_reservation {entry_reservation_id!r} is in state {state!r}, "
                    "not RESERVED or CLAIMED"
                )
            if reservation_row["permanently_quarantined_at"] is not None:
                raise InvalidReservationStateError(
                    f"entry_reservation {entry_reservation_id!r} is permanently quarantined"
                )
            if state == "RESERVED" and reservation_row["expected_client_order_id"] is not None:
                raise ReservationPersistenceInvariantError(
                    f"entry_reservation {entry_reservation_id!r} is RESERVED but already has "
                    "an expected_client_order_id — a shape this operation's atomic design "
                    "cannot itself produce"
                )

            envelope_row = conn.execute(
                "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (reservation_row["trigger_key"],),
            ).fetchone()
            if envelope_row is None:
                raise EnvelopeNotFoundError(
                    f"no trigger_signal_envelopes row for trigger_key "
                    f"{reservation_row['trigger_key']!r}"
                )
            if (
                envelope_row["strategy_id"] != reservation_row["strategy_id"]
                or envelope_row["symbol"] != reservation_row["symbol"]
            ):
                raise EnvelopeMismatchError(
                    f"trigger_signal_envelopes row for trigger_key "
                    f"{reservation_row['trigger_key']!r} has strategy_id/symbol "
                    f"({envelope_row['strategy_id']!r}, {envelope_row['symbol']!r}) disagreeing "
                    f"with entry_reservation {entry_reservation_id!r}'s own "
                    f"({reservation_row['strategy_id']!r}, {reservation_row['symbol']!r})"
                )

            decision_time = _parse_decision_time(envelope_row["decision_time"])
            client_order_id = generate_client_order_id(
                reservation_row["strategy_id"],
                reservation_row["symbol"],
                OrderSide.BUY,
                decision_time,
            )

            if state == "CLAIMED":
                return self._verify_replay(conn, reservation_row, client_order_id, decision_time)

            return self._admit_reserved(conn, reservation_row, client_order_id, decision_time)

    def _verify_replay(
        self,
        conn: sqlite3.Connection,
        reservation_row: sqlite3.Row,
        client_order_id: str,
        decision_time: datetime,
    ) -> EntryReservationRecord:
        entry_reservation_id = reservation_row["entry_reservation_id"]
        if (
            reservation_row["expected_client_order_id"] != client_order_id
            or reservation_row["claimed_client_order_id"] != client_order_id
            or reservation_row["client_order_id_scheme"] != "strategy_signal_v1"
            or reservation_row["client_order_id_scheme_version"] != 1
            or reservation_row["identity_source_type"] != "trigger_signal_envelope"
            or reservation_row["identity_source_id"] != reservation_row["trigger_key"]
        ):
            raise IdentityConflictError(
                f"entry_reservation {entry_reservation_id!r} is CLAIMED but its persisted "
                "identity disagrees with the independently recomputed canonical identity — "
                f"expected_client_order_id={reservation_row['expected_client_order_id']!r}, "
                f"claimed_client_order_id={reservation_row['claimed_client_order_id']!r}, "
                f"client_order_id_scheme={reservation_row['client_order_id_scheme']!r}, "
                f"client_order_id_scheme_version="
                f"{reservation_row['client_order_id_scheme_version']!r}, "
                f"identity_source_type={reservation_row['identity_source_type']!r}, "
                f"identity_source_id={reservation_row['identity_source_id']!r} vs. recomputed "
                f"client_order_id={client_order_id!r}"
            )

        order_row = conn.execute(
            "SELECT * FROM orders WHERE client_order_id = ?", (client_order_id,)
        ).fetchone()
        if order_row is None:
            raise ReservationPersistenceInvariantError(
                f"entry_reservation {entry_reservation_id!r} is CLAIMED at "
                f"{client_order_id!r} but no orders row exists"
            )

        expected_quantity = float(
            from_scaled_int(reservation_row["original_quantity"], reservation_row["quantity_scale"])
        )
        expected_limit_price = float(
            from_scaled_int(reservation_row["max_limit_price"], reservation_row["price_scale"])
        )
        expected_canonical_identity = build_canonical_identity(
            reservation_row["strategy_id"], reservation_row["symbol"], OrderSide.BUY, decision_time
        )
        expected = {
            "canonical_identity": expected_canonical_identity,
            "strategy_id": reservation_row["strategy_id"],
            "symbol": reservation_row["symbol"],
            "side": OrderSide.BUY.value,
            "quantity": expected_quantity,
            "order_type": _ENTRY_ORDER_TYPE,
            "time_in_force": _ENTRY_TIME_IN_FORCE,
            "limit_price": expected_limit_price,
            "stop_price": None,
        }
        mismatches = {
            field: (order_row[field], expected[field])
            for field in _ORDER_IDENTITY_FIELDS
            if order_row[field] != expected[field]
        }
        if mismatches:
            raise OrderJournalConflictError(
                f"orders row {client_order_id!r} disagrees with entry_reservation "
                f"{entry_reservation_id!r}'s recomputed values on: {mismatches!r}"
            )

        auth_row = conn.execute(
            "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
            (entry_reservation_id,),
        ).fetchone()
        if auth_row is None:
            raise ContingentAuthorizationNotFoundError(
                f"no contingent_protective_authorizations row for entry_reservation_id "
                f"{entry_reservation_id!r}"
            )
        if auth_row["state"] != "CLAIMED" or auth_row["parent_client_order_id"] != client_order_id:
            raise ContingentAuthorizationConflictError(
                f"contingent_protective_authorizations {auth_row['contingent_authorization_id']!r} "
                f"linked to CLAIMED entry_reservation {entry_reservation_id!r} is not consistently "
                f"CLAIMED with parent_client_order_id={client_order_id!r} "
                f"(state={auth_row['state']!r}, "
                f"parent_client_order_id={auth_row['parent_client_order_id']!r})"
            )

        return _row_to_record(reservation_row)

    def _admit_reserved(
        self,
        conn: sqlite3.Connection,
        reservation_row: sqlite3.Row,
        client_order_id: str,
        decision_time: datetime,
    ) -> EntryReservationRecord:
        entry_reservation_id = reservation_row["entry_reservation_id"]
        strategy_id = reservation_row["strategy_id"]
        symbol = reservation_row["symbol"]
        trigger_key = reservation_row["trigger_key"]

        existing_order = conn.execute(
            "SELECT status FROM orders WHERE client_order_id = ?", (client_order_id,)
        ).fetchone()
        if existing_order is not None:
            # The reservation is still RESERVED: because admission is atomic, a
            # prior successful call would already have claimed it, and a failed
            # one would have rolled its own insert back. This row necessarily
            # originates outside this operation — never adopted, regardless of
            # status (PROJECT.md §16).
            if existing_order["status"] == "pending_submit":
                raise PreexistingOrderConflictError(
                    f"an orders row already exists at {client_order_id!r} (status "
                    "pending_submit) while entry_reservation "
                    f"{entry_reservation_id!r} is still RESERVED"
                )
            raise PreexistingOrderBypassedAdmissionError(
                f"an orders row already exists at {client_order_id!r} with status "
                f"{existing_order['status']!r} (past pending_submit) while entry_reservation "
                f"{entry_reservation_id!r} is still RESERVED — this order may have already "
                "reached the broker without passing through risk admission"
            )

        conn.execute(
            "UPDATE entry_reservations SET expected_client_order_id = ?, "
            "client_order_id_scheme = 'strategy_signal_v1', client_order_id_scheme_version = 1, "
            "identity_source_type = 'trigger_signal_envelope', identity_source_id = ? "
            "WHERE entry_reservation_id = ?",
            (client_order_id, trigger_key, entry_reservation_id),
        )

        quantity = float(
            from_scaled_int(reservation_row["original_quantity"], reservation_row["quantity_scale"])
        )
        limit_price = float(
            from_scaled_int(reservation_row["max_limit_price"], reservation_row["price_scale"])
        )
        canonical_identity = build_canonical_identity(
            strategy_id, symbol, OrderSide.BUY, decision_time
        )
        now = _now_iso()
        conn.execute(
            """
            INSERT INTO orders (
                client_order_id, canonical_identity, strategy_id, symbol, side,
                quantity, order_type, time_in_force, status, limit_price, stop_price,
                broker_order_id, filled_quantity, filled_avg_price, submitted_at,
                updated_at, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending_submit', ?, NULL, NULL, 0, NULL, NULL, ?, ?)
            """,
            (
                client_order_id,
                canonical_identity,
                strategy_id,
                symbol,
                OrderSide.BUY.value,
                quantity,
                _ENTRY_ORDER_TYPE,
                _ENTRY_TIME_IN_FORCE,
                limit_price,
                now,
                now,
            ),
        )

        try:
            conn.execute(
                "UPDATE entry_reservations SET "
                "claimed_client_order_id = expected_client_order_id, claimed_at = ?, "
                "state = 'CLAIMED' WHERE entry_reservation_id = ?",
                (now_epoch_us(), entry_reservation_id),
            )
        except sqlite3.IntegrityError as exc:
            if _HOLD_BLOCK_MESSAGE_FRAGMENT in str(exc):
                raise EntryReservationBlockedByHoldError(
                    f"cannot claim entry_reservation {entry_reservation_id!r}: {exc}"
                ) from exc
            raise ReservationPersistenceInvariantError(
                f"claim of entry_reservation {entry_reservation_id!r} was rejected despite "
                f"passing every precondition this module checks: {exc}"
            ) from exc

        auth_row = conn.execute(
            "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
            (entry_reservation_id,),
        ).fetchone()
        if auth_row is None:
            raise ContingentAuthorizationNotFoundError(
                f"no contingent_protective_authorizations row for entry_reservation_id "
                f"{entry_reservation_id!r} — T1 always creates exactly one atomically with "
                "the entry reservation"
            )
        if auth_row["state"] != "PENDING_ENTRY" or auth_row["parent_client_order_id"] is not None:
            raise ContingentAuthorizationConflictError(
                f"contingent_protective_authorizations "
                f"{auth_row['contingent_authorization_id']!r} linked to RESERVED "
                f"entry_reservation {entry_reservation_id!r} is not in the one valid pre-claim "
                f"shape (state={auth_row['state']!r}, "
                f"parent_client_order_id={auth_row['parent_client_order_id']!r})"
            )
        if "CLAIMED" not in CONTINGENT_AUTHORIZATION_TRANSITIONS.get("PENDING_ENTRY", frozenset()):
            raise ReservationPersistenceInvariantError(
                "PENDING_ENTRY -> CLAIMED is not in CONTINGENT_AUTHORIZATION_TRANSITIONS"
            )
        conn.execute(
            "UPDATE contingent_protective_authorizations SET state = 'CLAIMED', "
            "parent_client_order_id = ?, updated_at = ? WHERE contingent_authorization_id = ?",
            (client_order_id, now, auth_row["contingent_authorization_id"]),
        )

        final_row = conn.execute(
            "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
            (entry_reservation_id,),
        ).fetchone()
        if final_row is None:
            raise ReservationPersistenceInvariantError(
                f"just-admitted entry_reservation {entry_reservation_id!r} could not be read "
                "back in the same transaction"
            )
        return _row_to_record(final_row)
