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
reservation`'s job. This module never inserts `entry_reservations` rows and
never writes `trigger_signal_envelopes`; Slice 4's signal-intake store is the
production envelope writer. It never touches `close_reservations`, holds,
safety authorizations, or the broker.

`order_type`/`time_in_force` have no column on `entry_reservations` at all —
mirroring `AdmissionStore.t2a_presubmit_admission`'s own precedent of taking
`time_in_force` from the caller rather than the reservation, they are resolved
from `store.resolve_entry_execution_terms`, the single committed
market-type-to-execution-terms authority (`store.
MARKET_TYPE_TO_ENTRY_EXECUTION_TERMS`), keyed by the symbol's `market_type` as
resolved from the authoritative `config/settings.yaml` (via
`core.config.load_settings`, through that resolver). `"equity"` and `"crypto"`
are both mapped. A symbol resolving to anything else — or a symbol absent from
`config/settings.yaml` entirely — raises `UnsupportedMarketTypeForAdmissionError`
before any mutation and before branching between first admission and a
CLAIMED replay. Extending support to another market type requires adding its
entry to that one shared mapping in `store.py`, never a caller-supplied
override or a second, duplicated mapping here.

The linked `contingent_protective_authorizations` row's full protective basis
(`strategy_id`, `symbol`, `quantity_scale`, `authorized_quantity` against the
reservation's `original_quantity`, and `position_episode_id` when both sides
are non-`NULL`) is validated against the reservation before any mutation, on
both the first-admission and CLAIMED-replay paths — distinct from, and
additional to, the lifecycle-state-specific checks (`PENDING_ENTRY`/`CLAIMED`
shape) each path already performs.
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

from tradebot.core.config import DEFAULT_CONFIG_DIR
from tradebot.core.models import OrderSide, SignalAction
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.execution.admission.phase7b_entry_reservation_models import (
    ContingentAuthorizationConflictError,
    ContingentAuthorizationNotFoundError,
    EntryReservationBlockedByHoldError,
    EntryReservationNotFoundError,
    EntryReservationRecord,
    EntryReservationSignalActionMismatchError,
    EnvelopeEvidenceInvalidError,
    EnvelopeMismatchError,
    EnvelopeNotFoundError,
    IdentityConflictError,
    InvalidReservationStateError,
    OrderJournalConflictError,
    PreexistingOrderBypassedAdmissionError,
    PreexistingOrderConflictError,
    ReservationPersistenceInvariantError,
    UnsupportedMarketTypeForAdmissionError,
)
from tradebot.execution.admission.phase7b_schema import now_epoch_us
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork
from tradebot.execution.admission.store import (
    CONTINGENT_AUTHORIZATION_TRANSITIONS,
    UnsupportedMarketTypeForEntryExecutionError,
    resolve_entry_execution_terms,
)
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id

# trg_entry_reservation_claim_blocked_by_hold's exact RAISE(ABORT, ...) message
# (phase7b_schema.TRIGGER_DDL) — the sole authority for hold enforcement; no
# earlier precheck exists (carry-forward item, PROJECT.md §16: "the trigger
# remains authoritative; do not replace it with a pre-check").
_HOLD_BLOCK_MESSAGE_FRAGMENT = "entry reservation dispatch blocked"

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


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _datetime_to_epoch_us(value: datetime) -> int:
    """Same conversion `now_epoch_us()` applies to the real wall clock,
    applied instead to an explicit caller-supplied `evaluated_at` (Task 5D
    Critical 1 remediation) -- lets `entry_reservations.claimed_at` agree
    with a trusted historical instant during replay."""
    delta = value - _EPOCH
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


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


def _resolve_execution_terms(symbol: str, config_dir: Path = DEFAULT_CONFIG_DIR) -> tuple[str, str]:
    """Resolves (order_type, time_in_force) for `symbol` via the single
    committed `store.resolve_entry_execution_terms` authority — never a
    caller-supplied value, never a second, duplicated mapping. A market_type
    that resolver does not support (or a symbol absent from
    `config/settings.yaml` entirely) raises
    UnsupportedMarketTypeForAdmissionError before any mutation.
    """
    try:
        order_type, time_in_force, _protective_order_type = resolve_entry_execution_terms(
            symbol, config_dir=config_dir
        )
    except UnsupportedMarketTypeForEntryExecutionError as exc:
        raise UnsupportedMarketTypeForAdmissionError(str(exc)) from exc
    return order_type, time_in_force


def _validate_authorization_basis(reservation_row: sqlite3.Row, auth_row: sqlite3.Row) -> None:
    """Validates the linked contingent_protective_authorizations row's full
    protective basis against the reservation it is supposed to protect —
    distinct from (and checked before) the lifecycle-state-specific checks
    in _admit_reserved/_verify_replay. position_episode_id is compared only
    when both sides are non-NULL: entry_reservations.position_episode_id is
    ordinarily NULL at T1 creation time (no upstream caller has a real
    episode to link yet), but a caller-supplied value is genuinely
    admissible — trg_entry_reservation_insert_shape does not constrain this
    column at all, and T1's own INSERT passes it straight through to both
    entry_reservations and the linked contingent_protective_authorizations
    row atomically (store.py). A two-sided mismatch is therefore a real,
    reachable case, not merely a defensive one; the NULL-skip only covers
    the equally legitimate case where no episode has been supplied at all."""
    entry_reservation_id = reservation_row["entry_reservation_id"]
    mismatches: dict[str, tuple[object, object]] = {}
    if auth_row["strategy_id"] != reservation_row["strategy_id"]:
        mismatches["strategy_id"] = (auth_row["strategy_id"], reservation_row["strategy_id"])
    if auth_row["symbol"] != reservation_row["symbol"]:
        mismatches["symbol"] = (auth_row["symbol"], reservation_row["symbol"])
    if auth_row["quantity_scale"] != reservation_row["quantity_scale"]:
        mismatches["quantity_scale"] = (
            auth_row["quantity_scale"],
            reservation_row["quantity_scale"],
        )
    if auth_row["authorized_quantity"] != reservation_row["original_quantity"]:
        mismatches["authorized_quantity_vs_original_quantity"] = (
            auth_row["authorized_quantity"],
            reservation_row["original_quantity"],
        )
    if (
        auth_row["position_episode_id"] is not None
        and reservation_row["position_episode_id"] is not None
        and auth_row["position_episode_id"] != reservation_row["position_episode_id"]
    ):
        mismatches["position_episode_id"] = (
            auth_row["position_episode_id"],
            reservation_row["position_episode_id"],
        )
    if mismatches:
        raise ContingentAuthorizationConflictError(
            f"contingent_protective_authorizations {auth_row['contingent_authorization_id']!r} "
            f"linked to entry_reservation {entry_reservation_id!r} disagrees with it on its "
            f"protective basis: {mismatches!r}"
        )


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

    def __init__(self, conn: sqlite3.Connection, config_dir: Path = DEFAULT_CONFIG_DIR) -> None:
        self._uow = Phase7BUnitOfWork(conn)
        self._reservations = EntryReservationRepository()
        self._config_dir = config_dir

    def get_entry_reservation(self, entry_reservation_id: str) -> EntryReservationRecord | None:
        return self._reservations.get(self._uow.conn, entry_reservation_id)

    def admit_entry_reservation(
        self, entry_reservation_id: str, *, evaluated_at: datetime | None = None
    ) -> EntryReservationRecord:
        with self._uow.transaction() as conn:
            return self._admit_entry_reservation_using_connection(
                conn, entry_reservation_id, evaluated_at=evaluated_at
            )

    def _admit_entry_reservation_using_connection(
        self,
        conn: sqlite3.Connection,
        entry_reservation_id: str,
        *,
        evaluated_at: datetime | None = None,
    ) -> EntryReservationRecord:
        """Narrow internal primitive: identical body to
        `admit_entry_reservation`, but assumes `conn` already has an
        active, caller-owned transaction rather than opening its own via
        `Phase7BUnitOfWork.transaction()`. Exists so a trusted orchestrator
        can compose entry-reservation admission with other admission-table
        writes inside one retained transaction. The public method above is
        the only caller-facing API and delegates here unchanged.

        `evaluated_at`, when supplied (Task 5D Critical 1 remediation), is
        the trusted event time a caller composing this primitive against
        historical-clock evidence must thread through so the freshly
        journaled parent order and claim agree with the same historical
        instant every other admission-layer evidence uses -- never the
        real wall clock the claim genuinely ran at. Omitting it preserves
        the exact pre-existing real-wall-clock behavior."""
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

        # Fail-closed market boundary (PROJECT.md §16 remediation):
        # resolved from the committed config/settings.yaml, through the
        # shared store.resolve_entry_execution_terms authority, and enforced
        # before any mutation and before branching between first admission
        # and a CLAIMED replay, so a symbol with no supported market_type
        # can neither enter nor replay through this operation.
        order_type, time_in_force = _resolve_execution_terms(
            reservation_row["symbol"], config_dir=self._config_dir
        )

        auth_row = conn.execute(
            "SELECT * FROM contingent_protective_authorizations " "WHERE entry_reservation_id = ?",
            (entry_reservation_id,),
        ).fetchone()
        if auth_row is None:
            raise ContingentAuthorizationNotFoundError(
                f"no contingent_protective_authorizations row for entry_reservation_id "
                f"{entry_reservation_id!r} — T1 always creates exactly one atomically "
                "with the entry reservation"
            )
        _validate_authorization_basis(reservation_row, auth_row)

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
        if envelope_row["action"] != SignalAction.ENTER_LONG.value:
            raise EntryReservationSignalActionMismatchError(
                f"entry_reservation {entry_reservation_id!r} requires an ENTER_LONG "
                f"strategy_signal envelope, got action={envelope_row['action']!r}"
            )

        decision_time = _parse_decision_time(envelope_row["decision_time"])
        client_order_id = generate_client_order_id(
            reservation_row["strategy_id"],
            reservation_row["symbol"],
            OrderSide.BUY,
            decision_time,
        )

        if state == "CLAIMED":
            return self._verify_replay(
                conn,
                reservation_row,
                auth_row,
                client_order_id,
                decision_time,
                order_type,
                time_in_force,
            )

        return self._admit_reserved(
            conn,
            reservation_row,
            auth_row,
            client_order_id,
            decision_time,
            order_type,
            time_in_force,
            evaluated_at=evaluated_at,
        )

    def _verify_replay(
        self,
        conn: sqlite3.Connection,
        reservation_row: sqlite3.Row,
        auth_row: sqlite3.Row,
        client_order_id: str,
        decision_time: datetime,
        order_type: str,
        time_in_force: str,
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
            "order_type": order_type,
            "time_in_force": time_in_force,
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
        auth_row: sqlite3.Row,
        client_order_id: str,
        decision_time: datetime,
        order_type: str,
        time_in_force: str,
        *,
        evaluated_at: datetime | None = None,
    ) -> EntryReservationRecord:
        """`evaluated_at`, when supplied (Task 5D Critical 1 remediation),
        replaces the wall-clock read (`_now_iso()`/`now_epoch_us()`) for
        this fresh claim's own parent-order timestamps and
        `entry_reservations.claimed_at`/`contingent_protective_
        authorizations.updated_at` -- see `_admit_entry_reservation_using_
        connection`'s docstring for its full meaning. Omitting it preserves
        the exact pre-existing real-wall-clock behavior."""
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

        # Lifecycle-state-specific shape (the protective basis itself was
        # already validated in the shared prefix, before this method ran).
        if auth_row["state"] != "PENDING_ENTRY" or auth_row["parent_client_order_id"] is not None:
            raise ContingentAuthorizationConflictError(
                f"contingent_protective_authorizations "
                f"{auth_row['contingent_authorization_id']!r} linked to RESERVED "
                f"entry_reservation {entry_reservation_id!r} is not in the one valid pre-claim "
                f"shape (state={auth_row['state']!r}, "
                f"parent_client_order_id={auth_row['parent_client_order_id']!r})"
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
        now = evaluated_at.isoformat() if evaluated_at is not None else _now_iso()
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
                order_type,
                time_in_force,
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
                (
                    (
                        _datetime_to_epoch_us(evaluated_at)
                        if evaluated_at is not None
                        else now_epoch_us()
                    ),
                    entry_reservation_id,
                ),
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
