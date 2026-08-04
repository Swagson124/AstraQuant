"""AdmissionStore: the one place admission-owned tables are mutated.

Architecture review (this implementation round, item 8): "execution must
not contain raw SQL for admission tables" — execution/oto_submitter.py and
any future execution/ workflow code call methods on this class; they never
open a connection or write SQL against triggers/reservations/contingent
authorizations/oto_* tables themselves. This module is also the one place
that writes to the journal's `orders` table *from within an admission
transaction* — a deliberate, narrow, documented exception: T2a/T2b must
insert/update an `orders` row atomically with admission rows in the same
commit, which `execution.journal.OrderJournal` (Phase 4, its own
connection-per-call) cannot participate in. `_insert_order_row`/
`_update_order_row` below mirror OrderJournal's insert shape exactly
(same columns, same values) rather than reimplementing journal logic —
they exist only because atomicity requires writing within this
transaction, not because the journal's design was wrong for Phase 4's
purposes.

admission/ never imports brokers/ (enforced by
tests/test_architecture_boundaries.py) — every method here is pure
database mechanics; nothing calls out to a broker.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from tradebot.core.identity import build_expected_child_spec_id
from tradebot.core.models import SignalAction
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.models import (
    ExpectedChildSpec,
    ResolvedChildEvidence,
    T2bIngestionOutcome,
    T2bResult,
)
from tradebot.execution.admission.schema import init_schema

DEFAULT_DB_PATH = Path(__file__).resolve().parents[4] / "data" / "journal.sqlite3"

_EQUITY_OTO_TIME_IN_FORCE = "day"
"""Sole production time_in_force value t2a_presubmit_admission's equity-only
OTO entry path (and the stop-loss child it presubmits) ever uses --
matching order_type="limit" (already hardcoded in t2a_presubmit_admission)
and phase7b_entry_reservation_store._MARKET_TYPE_EXECUTION_TERMS's own
("limit", "day") equity mapping. Not imported from that module directly:
phase7b_entry_reservation_store imports CONTINGENT_AUTHORIZATION_TRANSITIONS
from this one, so the reverse import would be circular. This is the same
literal value, not a second, independently-drifting source of truth
(14th-round independent-review remediation, Finding 1)."""

# --- contingent_protective_authorizations exact transition table
# (architecture review, this implementation round, item 4). Public (no
# leading underscore): Phase 7B Slice 3's admission-reconciliation store
# imports this exact table by reference rather than duplicating its values,
# to avoid drift between the two modules (PROJECT.md §16). ---
CONTINGENT_AUTHORIZATION_TRANSITIONS: dict[str, frozenset[str]] = {
    "PENDING_ENTRY": frozenset({"CLAIMED"}),
    "CLAIMED": frozenset({"PARTIALLY_ACTIVE", "FULLY_ACTIVE", "RELEASED"}),
    "PARTIALLY_ACTIVE": frozenset({"FULLY_ACTIVE", "CONVERTED", "RELEASED", "TERMINAL"}),
    "FULLY_ACTIVE": frozenset({"CONVERTED", "TERMINAL"}),
    "CONVERTED": frozenset(),
    "RELEASED": frozenset(),
    "TERMINAL": frozenset(),
}

# --- cancellation_intents exact transition table (Phase 7A audit
# amendment, item 4): T7 previously performed an unconditional UPDATE with
# no existence check and no transition validation — a cancellation_intent_id
# for a row that didn't exist silently "succeeded", and a stale/reordered
# call could regress a terminal outcome back to an earlier state. Every
# terminal state (the three CONFIRMED_* outcomes and RESOLVED_MANUALLY) has
# no outgoing transitions; a same-state replay is handled separately as an
# idempotent no-op, not as a table lookup.
_CANCELLATION_INTENT_TRANSITIONS: dict[str, frozenset[str]] = {
    "REQUESTED": frozenset(
        {
            "SUBMITTED_TO_BROKER",
            "CONFIRMED_CANCELED",
            "CONFIRMED_FILLED_INSTEAD",
            "CONFIRMED_PARTIAL_THEN_CANCELED",
            "AMBIGUOUS",
        }
    ),
    "SUBMITTED_TO_BROKER": frozenset(
        {
            "CONFIRMED_CANCELED",
            "CONFIRMED_FILLED_INSTEAD",
            "CONFIRMED_PARTIAL_THEN_CANCELED",
            "AMBIGUOUS",
        }
    ),
    "AMBIGUOUS": frozenset(
        {
            "RESOLVED_MANUALLY",
            "CONFIRMED_CANCELED",
            "CONFIRMED_FILLED_INSTEAD",
            "CONFIRMED_PARTIAL_THEN_CANCELED",
        }
    ),
    "CONFIRMED_CANCELED": frozenset(),
    "CONFIRMED_FILLED_INSTEAD": frozenset(),
    "CONFIRMED_PARTIAL_THEN_CANCELED": frozenset(),
    "RESOLVED_MANUALLY": frozenset(),
}


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


class InvalidStateTransitionError(Exception):
    """Raised when a caller attempts a transition not present in the
    reviewed transition table — never silently allowed."""


class InvalidContingentAuthorizationQuantityError(Exception):
    """Raised when a contingent-authorization state transition's caller-
    supplied `activated_quantity`/`released_quantity`/`converted_quantity`
    are missing where the target state requires them, supplied where the
    target state forbids them, of the wrong type, non-monotonic (would
    decrease an already-durably-recorded quantity), or violate this
    table's own quantity-lifecycle shape for the target state (11th-round
    independent-review remediation, Finding 2: the prior `state`-only
    transition let a `CONVERTED` row keep its default
    `activated_quantity=0`/`released_quantity=0`/`converted_quantity=0`
    forever, an impossible shape for a materialized, executed OTO child).
    Never silently defaults a missing quantity to zero."""


class ReservationConflictError(Exception):
    """Raised when T2a is asked to claim a reservation that is already
    claimed by a *different* client_order_id — a real conflict, not a safe
    idempotent replay."""


class AdmissionRowMissingError(Exception):
    """Raised when a caller-referenced admission row that must already
    exist (a risk_decisions row a trigger is being blocked against, a
    cancellation_intents row an outcome is being resolved against) is
    absent — never treated as a silent no-op. This is deliberately
    distinct from the plain ValueError this module raises for "no such
    reservation/spec" caller-usage errors: an AdmissionRowMissingError
    means a row that Phase 7A's own prior steps should have durably
    created is missing, which is an invariant violation, not a bad
    argument (Phase 7A audit amendment, items 2 and 4)."""


class T2aBindingViolationError(Exception):
    """14th-round independent-review remediation, Finding 1 (CRITICAL):
    raised when a T2a caller's own asserted values -- the contingent
    authorization it names, or the parent order's strategy_id/symbol/
    quantity/limit_price/time_in_force/canonical_identity/expected-child
    economics -- disagree with the entry_reservation's (and its exactly
    one linked contingent_protective_authorizations row's) own durably
    persisted truth. Previously, T2a proved only the reservation's own
    state/claimed_client_order_id and blindly trusted every other caller
    value: a caller could claim entry_reservation er1 while naming
    cpa-er2 (a different, unrelated reservation's own contingent
    authorization) and an oversized parent quantity, and T2a would
    insert/transition against whatever it was told, with no proof any of
    it belonged to er1 at all. Raised before any mutation in the same
    transaction, so the whole T2a call rolls back with no partial
    order/reservation/CPA write."""


class StrategySignalEnvelopePrerequisiteError(AdmissionRowMissingError):
    """Raised when T1 cannot prove its required strategy-signal envelope
    (Phase 7B Slice 5). Phase7BSignalIntakeStore.record_strategy_signal
    must run strictly before T1 for every strategy_signal trigger_key,
    atomically co-creating the triggers row and its trigger_signal_
    envelopes row — T1 itself never creates or adopts a strategy_signal
    trigger, whether the trigger row is entirely absent, the envelope row
    is absent while a bare trigger already exists, or the requested and
    already-persisted trigger types disagree about being strategy_signal.
    A missing Phase 7B evidence table (trigger_signal_envelopes not yet
    migrated in) is treated the same way: fail closed, never adopt."""


class StrategySignalEntryReservationActionMismatchError(Exception):
    """Raised when T1 is asked to create an entry reservation for a
    strategy_signal trigger whose authoritative envelope action is not
    SignalAction.ENTER_LONG (Phase 7B Slice 6). Only an ENTER_LONG signal
    may reserve entry capacity — EXIT_LONG, ENTER_SHORT, EXIT_SHORT, or any
    other persisted action must never be allowed to claim one, whether on
    first admission or on replay. This check runs before the risk-decision
    replay query and before every T1 write, so it can never be bypassed by
    a prior risk_decisions row for the same trigger_key."""


class AdmissionStore:
    def __init__(self, db_path: Path = DEFAULT_DB_PATH) -> None:
        self._db_path = db_path

    @contextmanager
    def _unit_of_work(self):
        """TradingUnitOfWork: one sqlite3 connection, one BEGIN IMMEDIATE,
        one commit or rollback. Schema initialization runs BEFORE the
        transaction starts (Connection.executescript() implicitly commits
        any open transaction, so it cannot run after BEGIN IMMEDIATE)."""
        conn = open_connection(self._db_path)
        try:
            init_schema(conn)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
        except Exception:
            conn.rollback()
            raise
        else:
            conn.commit()
        finally:
            conn.close()

    # --- shared order-row helpers (see module docstring) ---

    def _insert_order_row(
        self,
        conn: sqlite3.Connection,
        *,
        client_order_id: str,
        canonical_identity: str,
        strategy_id: str,
        symbol: str,
        side: str,
        quantity: float,
        order_type: str,
        time_in_force: str,
        status: str,
        limit_price: float | None = None,
        stop_price: float | None = None,
        broker_order_id: str | None = None,
        filled_quantity: float = 0.0,
    ) -> None:
        now = _now_iso()
        conn.execute(
            """
            INSERT INTO orders (
                client_order_id, canonical_identity, strategy_id, symbol, side,
                quantity, order_type, time_in_force, status, limit_price, stop_price,
                broker_order_id, filled_quantity, filled_avg_price, submitted_at,
                updated_at, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?)
            """,
            (
                client_order_id,
                canonical_identity,
                strategy_id,
                symbol,
                side,
                quantity,
                order_type,
                time_in_force,
                status,
                limit_price,
                stop_price,
                broker_order_id,
                filled_quantity,
                now,
                now,
                now,
            ),
        )

    def _update_order_row(
        self,
        conn: sqlite3.Connection,
        *,
        client_order_id: str,
        status: str,
        broker_order_id: str | None = None,
        filled_quantity: float | None = None,
    ) -> None:
        row = conn.execute(
            "SELECT filled_quantity FROM orders WHERE client_order_id = ?", (client_order_id,)
        ).fetchone()
        if row is None:
            raise ValueError(f"_update_order_row: no existing order row for {client_order_id!r}")
        new_filled = filled_quantity if filled_quantity is not None else row["filled_quantity"]
        conn.execute(
            "UPDATE orders SET status = ?, broker_order_id = COALESCE(?, broker_order_id), "
            "filled_quantity = ?, updated_at = ? WHERE client_order_id = ?",
            (status, broker_order_id, new_filled, _now_iso(), client_order_id),
        )

    # --- T1: decision_and_initial_reservation (Phase 7A primitive) ---

    @staticmethod
    def _guard_strategy_signal_envelope_prerequisite(
        conn: sqlite3.Connection,
        trigger_key: str,
        trigger_type: str,
        entry_reservation: dict | None,
    ) -> None:
        """Phase 7B Slice 5: fail-closed T1 prerequisite. Never lets T1
        create or adopt a strategy_signal trigger — that trigger and its
        trigger_signal_envelopes row must already exist together, written
        atomically by Phase7BSignalIntakeStore.record_strategy_signal.
        Runs before T1's risk_decisions replay lookup and before its own
        `INSERT OR IGNORE INTO triggers`, so a missing/deleted envelope is
        caught even when a prior risk_decisions row would otherwise let a
        replay shortcut past it. Does not parse or duplicate-check Slice 4
        payload/hash/policy contents — only proves the envelope exists and
        agrees about trigger_type.

        Phase 7B Slice 6: also reads the same envelope row's authoritative
        `action`. When entry_reservation is requested, only an ENTER_LONG
        envelope may proceed — every other action raises
        StrategySignalEntryReservationActionMismatchError here, before the
        risk_decisions replay lookup and before any T1 write."""
        existing_trigger = conn.execute(
            "SELECT trigger_type FROM triggers WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        persisted_type = existing_trigger["trigger_type"] if existing_trigger is not None else None
        if trigger_type != "strategy_signal" and persisted_type != "strategy_signal":
            return

        evidence_table = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' "
            "AND name = 'trigger_signal_envelopes'"
        ).fetchone()
        if evidence_table is None:
            raise StrategySignalEnvelopePrerequisiteError(
                f"trigger_key {trigger_key!r} requires a strategy_signal envelope but the "
                "Phase 7B trigger_signal_envelopes evidence table is not present"
            )
        envelope_row = conn.execute(
            "SELECT action FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()

        if (
            existing_trigger is None
            or envelope_row is None
            or persisted_type != "strategy_signal"
            or trigger_type != "strategy_signal"
        ):
            raise StrategySignalEnvelopePrerequisiteError(
                f"trigger_key {trigger_key!r}: T1 cannot create or adopt a strategy_signal "
                "trigger — Phase7BSignalIntakeStore.record_strategy_signal must already have "
                f"recorded both the triggers row and its trigger_signal_envelopes row "
                f"(requested trigger_type={trigger_type!r}, persisted trigger_type="
                f"{persisted_type!r}, envelope present={envelope_row is not None})"
            )

        if (
            entry_reservation is not None
            and envelope_row["action"] != SignalAction.ENTER_LONG.value
        ):
            raise StrategySignalEntryReservationActionMismatchError(
                f"trigger_key {trigger_key!r}: entry_reservation requires an ENTER_LONG "
                f"strategy_signal envelope, got action={envelope_row['action']!r}"
            )

    def t1_decision_and_initial_reservation(
        self,
        *,
        trigger_key: str,
        trigger_type: str,
        decision_state: str,
        decision_json: str | None = None,
        entry_reservation: dict | None = None,
    ) -> str:
        """Durably records a decision, atomically with the entry
        reservation it authorizes (if any). Idempotent on trigger_key: an
        existing risk_decisions row is returned unchanged, never
        re-decided (single-shot-per-trigger, architecture review item 4).

        The exposure-limit math that would decide `decision_state` and the
        contents of `entry_reservation` is Phase 7B's ExposureLedger — not
        implemented here. This method's only job is the atomic, durable
        write of whatever decision it is given.
        """
        with self._unit_of_work() as conn:
            return self._t1_decision_and_initial_reservation_using_connection(
                conn,
                trigger_key=trigger_key,
                trigger_type=trigger_type,
                decision_state=decision_state,
                decision_json=decision_json,
                entry_reservation=entry_reservation,
            )

    @staticmethod
    def _t1_decision_and_initial_reservation_using_connection(
        conn: sqlite3.Connection,
        *,
        trigger_key: str,
        trigger_type: str,
        decision_state: str,
        decision_json: str | None = None,
        entry_reservation: dict | None = None,
    ) -> str:
        """Narrow internal primitive: identical body to
        `t1_decision_and_initial_reservation`, but assumes `conn` already
        has an active, caller-owned transaction rather than opening its
        own via `_unit_of_work()`. Exists so a trusted orchestrator (e.g.
        a future `RiskContextService`) can compose this write with other
        admission-table writes inside one retained transaction, without
        `AdmissionStore` ever nesting a second `BEGIN`. The public method
        above is the only caller-facing API and delegates here unchanged;
        behavior is identical either way."""
        AdmissionStore._guard_strategy_signal_envelope_prerequisite(
            conn, trigger_key, trigger_type, entry_reservation
        )

        existing = conn.execute(
            "SELECT state FROM risk_decisions WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        if existing is not None:
            return existing["state"]

        now = _now_iso()
        conn.execute(
            "INSERT OR IGNORE INTO triggers "
            "(trigger_id, trigger_key, trigger_type, created_at) VALUES (?, ?, ?, ?)",
            (f"trg-id-{trigger_key}", trigger_key, trigger_type, now),
        )
        evaluation_id = f"eval-{uuid4().hex}"
        conn.execute(
            "INSERT INTO risk_decision_evaluation_log "
            "(evaluation_id, trigger_key, outcome, detail_json, evaluated_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (evaluation_id, trigger_key, decision_state, decision_json or "{}", now),
        )

        reservation_id = None
        reservation_kind = None
        if entry_reservation is not None:
            reservation_id = entry_reservation["entry_reservation_id"]
            reservation_kind = "entry"
            conn.execute(
                """
                INSERT INTO entry_reservations (
                    entry_reservation_id, trigger_key, position_episode_id, strategy_id,
                    symbol, quantity_scale, price_scale, money_scale, original_quantity,
                    remaining_quantity, max_limit_price, original_notional,
                    original_risk_amount, state, created_at, expires_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'RESERVED', ?, ?)
                """,
                (
                    reservation_id,
                    trigger_key,
                    entry_reservation.get("position_episode_id"),
                    entry_reservation["strategy_id"],
                    entry_reservation["symbol"],
                    entry_reservation["quantity_scale"],
                    entry_reservation["price_scale"],
                    entry_reservation["money_scale"],
                    entry_reservation["original_quantity"],
                    entry_reservation["original_quantity"],
                    entry_reservation["max_limit_price"],
                    entry_reservation["original_notional"],
                    entry_reservation["original_risk_amount"],
                    now,
                    entry_reservation["expires_at"],
                ),
            )
            # Contingent protective authorization is created atomically with
            # the entry reservation (architecture review item 4).
            conn.execute(
                """
                INSERT INTO contingent_protective_authorizations (
                    contingent_authorization_id, entry_reservation_id, position_episode_id,
                    symbol, strategy_id, quantity_scale, authorized_quantity, state,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING_ENTRY', ?, ?)
                """,
                (
                    f"cpa-{reservation_id}",
                    reservation_id,
                    entry_reservation.get("position_episode_id"),
                    entry_reservation["symbol"],
                    entry_reservation["strategy_id"],
                    entry_reservation["quantity_scale"],
                    entry_reservation["original_quantity"],
                    now,
                    now,
                ),
            )

        conn.execute(
            "INSERT INTO risk_decisions "
            "(trigger_key, state, latest_evaluation_id, decision_json, reservation_id, "
            "reservation_kind, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                trigger_key,
                decision_state,
                evaluation_id,
                decision_json,
                reservation_id,
                reservation_kind,
                now,
            ),
        )
        return decision_state

    # --- T2a: oto_presubmit_admission ---

    def t2a_presubmit_admission(
        self,
        *,
        entry_reservation_id: str,
        contingent_authorization_id: str,
        parent_client_order_id: str,
        canonical_identity: str,
        strategy_id: str,
        symbol: str,
        quantity: float,
        limit_price: float,
        time_in_force: str,
        expected_child: ExpectedChildSpec,
    ) -> str:
        """T2a: claims the entry reservation and contingent authorization,
        journals the parent PENDING_SUBMIT order, and records the expected
        child specification — all in one commit, entirely before any
        broker call. Idempotent: retrying with the same
        parent_client_order_id after a prior successful T2a is a no-op
        that returns the already-admitted expected_child_spec_id, never a
        second claim or a second journal row.
        """
        with self._unit_of_work() as conn:
            existing_expected = conn.execute(
                "SELECT expected_child_spec_id FROM oto_expected_children "
                "WHERE parent_client_order_id = ?",
                (parent_client_order_id,),
            ).fetchone()
            if existing_expected is not None:
                return existing_expected["expected_child_spec_id"]

            reservation = conn.execute(
                "SELECT state, claimed_client_order_id, strategy_id, symbol, quantity_scale, "
                "price_scale, original_quantity, max_limit_price, position_episode_id "
                "FROM entry_reservations WHERE entry_reservation_id = ?",
                (entry_reservation_id,),
            ).fetchone()
            if reservation is None:
                raise ValueError(f"No entry_reservation {entry_reservation_id!r}")
            if reservation["state"] not in ("RESERVED", "CLAIMED"):
                raise ReservationConflictError(
                    f"entry_reservation {entry_reservation_id!r} is in state "
                    f"{reservation['state']!r}, not claimable"
                )
            if (
                reservation["state"] == "CLAIMED"
                and reservation["claimed_client_order_id"] != parent_client_order_id
            ):
                raise ReservationConflictError(
                    f"entry_reservation {entry_reservation_id!r} is already claimed by "
                    f"{reservation['claimed_client_order_id']!r}, not {parent_client_order_id!r}"
                )

            # 14th-round independent-review remediation, Finding 1
            # (CRITICAL): the exact accepted repro claimed entry_
            # reservation er1 while naming cpa-er2 -- a real, PENDING_
            # ENTRY contingent_protective_authorizations row, just not
            # er1's own. contingent_protective_authorizations.
            # entry_reservation_id is UNIQUE (schema.py), so the CPA
            # this reservation actually owns is looked up here by that
            # column -- never by trusting the caller's own contingent_
            # authorization_id as a bare primary-key lookup -- and the
            # caller's id is then required to name that exact row.
            cpa_row = conn.execute(
                "SELECT contingent_authorization_id, strategy_id, symbol, quantity_scale, "
                "authorized_quantity, released_quantity, position_episode_id "
                "FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
                (entry_reservation_id,),
            ).fetchone()
            if cpa_row is None:
                raise AdmissionRowMissingError(
                    "t2a_presubmit_admission: no contingent_protective_authorizations row "
                    f"for entry_reservation {entry_reservation_id!r} — T1 must run first"
                )
            if cpa_row["contingent_authorization_id"] != contingent_authorization_id:
                raise T2aBindingViolationError(
                    f"contingent_authorization_id {contingent_authorization_id!r} does not "
                    f"belong to entry_reservation {entry_reservation_id!r} — its own "
                    f"contingent_protective_authorizations row is "
                    f"{cpa_row['contingent_authorization_id']!r}"
                )
            self._require_cpa_matches_reservation(entry_reservation_id, reservation, cpa_row)
            self._require_parent_order_terms_agree(
                reservation,
                strategy_id=strategy_id,
                symbol=symbol,
                quantity=quantity,
                limit_price=limit_price,
                time_in_force=time_in_force,
                canonical_identity=canonical_identity,
            )
            self._require_expected_child_binds_to_cpa(cpa_row, expected_child)

            # The parent order row must exist BEFORE anything that
            # FOREIGN KEY-references orders(client_order_id) — both
            # entry_reservations.claimed_client_order_id and
            # contingent_protective_authorizations.parent_client_order_id
            # do, so the order insert comes first within this transaction.
            self._insert_order_row(
                conn,
                client_order_id=parent_client_order_id,
                canonical_identity=canonical_identity,
                strategy_id=strategy_id,
                symbol=symbol,
                side="buy",
                quantity=quantity,
                order_type="limit",
                time_in_force=time_in_force,
                status="pending_submit",
                limit_price=limit_price,
            )

            conn.execute(
                "UPDATE entry_reservations SET state = 'CLAIMED', claimed_client_order_id = ? "
                "WHERE entry_reservation_id = ?",
                (parent_client_order_id, entry_reservation_id),
            )
            self._transition_contingent_authorization(conn, contingent_authorization_id, "CLAIMED")
            conn.execute(
                "UPDATE contingent_protective_authorizations SET parent_client_order_id = ? "
                "WHERE contingent_authorization_id = ?",
                (parent_client_order_id, contingent_authorization_id),
            )

            expected_child_spec_id = build_expected_child_spec_id(
                parent_client_order_id, "stop_child"
            )
            conn.execute(
                """
                INSERT INTO oto_expected_children (
                    expected_child_spec_id, parent_client_order_id, contingent_authorization_id,
                    symbol, side, max_quantity, quantity_scale, stop_price, price_scale,
                    order_type, time_in_force, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    expected_child_spec_id,
                    parent_client_order_id,
                    contingent_authorization_id,
                    expected_child.symbol,
                    expected_child.side,
                    expected_child.max_quantity,
                    expected_child.quantity_scale,
                    expected_child.stop_price,
                    expected_child.price_scale,
                    expected_child.order_type,
                    expected_child.time_in_force,
                    _now_iso(),
                ),
            )
            return expected_child_spec_id

    @staticmethod
    def _require_cpa_matches_reservation(
        entry_reservation_id: str, reservation: sqlite3.Row, cpa_row: sqlite3.Row
    ) -> None:
        """14th-round independent-review remediation, Finding 1: defense-in-
        depth proof that the CPA now proven to belong to this exact
        entry_reservation (by entry_reservation_id, just above) also agrees
        with it on the protective basis T1 atomically created them both
        with — mirrors phase7b_entry_reservation_store._validate_
        authorization_basis's own field set (that module cannot be
        imported here without a circular import, since it itself imports
        from this one)."""
        mismatches: dict[str, tuple[object, object]] = {}
        if cpa_row["strategy_id"] != reservation["strategy_id"]:
            mismatches["strategy_id"] = (cpa_row["strategy_id"], reservation["strategy_id"])
        if cpa_row["symbol"] != reservation["symbol"]:
            mismatches["symbol"] = (cpa_row["symbol"], reservation["symbol"])
        if cpa_row["quantity_scale"] != reservation["quantity_scale"]:
            mismatches["quantity_scale"] = (
                cpa_row["quantity_scale"],
                reservation["quantity_scale"],
            )
        if cpa_row["authorized_quantity"] != reservation["original_quantity"]:
            mismatches["authorized_quantity_vs_original_quantity"] = (
                cpa_row["authorized_quantity"],
                reservation["original_quantity"],
            )
        if (
            cpa_row["position_episode_id"] is not None
            and reservation["position_episode_id"] is not None
            and cpa_row["position_episode_id"] != reservation["position_episode_id"]
        ):
            mismatches["position_episode_id"] = (
                cpa_row["position_episode_id"],
                reservation["position_episode_id"],
            )
        if mismatches:
            raise T2aBindingViolationError(
                f"contingent_protective_authorizations "
                f"{cpa_row['contingent_authorization_id']!r} linked to entry_reservation "
                f"{entry_reservation_id!r} disagrees with it on its protective basis: "
                f"{mismatches!r}"
            )

    @staticmethod
    def _require_parent_order_terms_agree(
        reservation: sqlite3.Row,
        *,
        strategy_id: str,
        symbol: str,
        quantity: float,
        limit_price: float,
        time_in_force: str,
        canonical_identity: str,
    ) -> None:
        """14th-round independent-review remediation, Finding 1: the
        parent order's own strategy_id/symbol/quantity/time_in_force/
        canonical_identity are proven against the entry_reservation's own
        persisted truth here, before any mutation — never journaled from
        raw caller trust. quantity is required to exactly equal the
        reservation's own original_quantity (the one quantity T2a ever
        claims a reservation for — entry_reservations.remaining_quantity
        always equals original_quantity at T2a's own pre-fill claim time,
        since T2a only ever runs against a RESERVED/still-unfilled
        reservation); limit_price is bounded at (never above) the
        reservation's own max_limit_price ceiling, matching that column's
        name. canonical_identity is proven by its strategy_id|symbol|side
        prefix — the fourth segment (decision_time) is not asserted on
        here: unlike Phase 7B's fully envelope-derived entry-admission
        path, an entry_reservation claimed via this OTO path is not
        required to trace back to a strategy_signal trigger (T1's own
        _guard_strategy_signal_envelope_prerequisite only applies when
        trigger_type is or was 'strategy_signal'), so a trigger_signal_
        envelopes join is not a sound universal precondition here."""
        if strategy_id != reservation["strategy_id"]:
            raise T2aBindingViolationError(
                f"strategy_id {strategy_id!r} disagrees with entry_reservation's own "
                f"strategy_id {reservation['strategy_id']!r}"
            )
        if symbol != reservation["symbol"]:
            raise T2aBindingViolationError(
                f"symbol {symbol!r} disagrees with entry_reservation's own symbol "
                f"{reservation['symbol']!r}"
            )
        expected_quantity = float(
            from_scaled_int(reservation["original_quantity"], reservation["quantity_scale"])
        )
        if quantity != expected_quantity:
            raise T2aBindingViolationError(
                f"quantity {quantity!r} disagrees with entry_reservation's own "
                f"original_quantity {expected_quantity!r} (scale "
                f"{reservation['quantity_scale']!r})"
            )
        max_limit_price = float(
            from_scaled_int(reservation["max_limit_price"], reservation["price_scale"])
        )
        if limit_price > max_limit_price:
            raise T2aBindingViolationError(
                f"limit_price {limit_price!r} exceeds entry_reservation's own max_limit_price "
                f"ceiling {max_limit_price!r} (scale {reservation['price_scale']!r})"
            )
        if time_in_force != _EQUITY_OTO_TIME_IN_FORCE:
            raise T2aBindingViolationError(
                f"time_in_force {time_in_force!r} disagrees with the one production "
                f"time_in_force this equity-only OTO entry path ever uses, "
                f"{_EQUITY_OTO_TIME_IN_FORCE!r}"
            )
        expected_prefix = f"{reservation['strategy_id']}|{reservation['symbol']}|buy|"
        if not canonical_identity.startswith(expected_prefix):
            raise T2aBindingViolationError(
                f"canonical_identity {canonical_identity!r} does not start with the expected "
                f"strategy_id|symbol|side prefix {expected_prefix!r}"
            )

    @staticmethod
    def _require_expected_child_binds_to_cpa(
        cpa_row: sqlite3.Row, expected_child: ExpectedChildSpec
    ) -> None:
        """14th-round independent-review remediation, Finding 1: binds the
        persisted oto_expected_children row's own symbol/quantity_scale/
        max_quantity to the CPA's own (now proven-to-belong) protective
        basis and protectable quantity, before any mutation — narrowing
        the window t2b_response_ingestion's own pre-existing
        _authorization_quantity_mismatch check (13th round) already
        closes at T2b time, so a mismatch is caught here too, before the
        parent is ever journaled or a broker RPC is even attempted.
        order_type/time_in_force are bound to the one values
        OtoSubmitter.submit ever constructs."""
        if expected_child.symbol != cpa_row["symbol"]:
            raise T2aBindingViolationError(
                f"expected_child symbol {expected_child.symbol!r} disagrees with its "
                f"contingent_protective_authorizations row's own symbol {cpa_row['symbol']!r}"
            )
        if expected_child.quantity_scale != cpa_row["quantity_scale"]:
            raise T2aBindingViolationError(
                f"expected_child quantity_scale {expected_child.quantity_scale!r} disagrees "
                "with its contingent_protective_authorizations row's own quantity_scale "
                f"{cpa_row['quantity_scale']!r}"
            )
        protectable_quantity = cpa_row["authorized_quantity"] - cpa_row["released_quantity"]
        if expected_child.max_quantity != protectable_quantity:
            raise T2aBindingViolationError(
                f"expected_child max_quantity {expected_child.max_quantity!r} disagrees with "
                "its contingent_protective_authorizations row's own protectable quantity "
                f"{protectable_quantity!r} (authorized {cpa_row['authorized_quantity']!r} minus "
                f"released {cpa_row['released_quantity']!r})"
            )
        if expected_child.order_type != "stop":
            raise T2aBindingViolationError(
                f"expected_child order_type {expected_child.order_type!r} disagrees with the "
                "one order_type OtoSubmitter.submit ever constructs, 'stop'"
            )
        if expected_child.time_in_force != _EQUITY_OTO_TIME_IN_FORCE:
            raise T2aBindingViolationError(
                f"expected_child time_in_force {expected_child.time_in_force!r} disagrees with "
                f"the one production time_in_force this equity-only OTO path ever uses, "
                f"{_EQUITY_OTO_TIME_IN_FORCE!r}"
            )

    # --- T2b: oto_response_ingestion ---

    def t2b_response_ingestion(
        self,
        *,
        parent_client_order_id: str,
        parent_broker_order_id: str,
        parent_status: str,
        parent_filled_quantity: float,
        children: list[ResolvedChildEvidence],
    ) -> T2bResult:
        """T2b: ingests the synchronous submit response (or crash-recovery
        evidence) for one OTO parent. Strictly idempotent (architecture
        review item 3): validates exactly one child matching the expected
        specification before accepting it; a repeat call with identical
        evidence is a no-op; zero children, multiple children, or any
        specification mismatch blocks the associated trigger rather than
        guessing; a *conflicting* replay (different child identity for the
        same expected spec) is never silently overwritten.
        """
        with self._unit_of_work() as conn:
            expected_row = conn.execute(
                "SELECT * FROM oto_expected_children WHERE parent_client_order_id = ?",
                (parent_client_order_id,),
            ).fetchone()
            if expected_row is None:
                raise ValueError(
                    f"t2b_response_ingestion: no oto_expected_children row for "
                    f"{parent_client_order_id!r} — T2a must run first"
                )

            trigger_key = self._trigger_key_for_parent(conn, parent_client_order_id)

            # Blocked-path parent-evidence preservation (Phase 7A audit
            # amendment, item 6): the parent's own broker evidence
            # (broker_order_id/status/filled_quantity) came from the same
            # synchronous response or crash-recovery lookup as the
            # malformed child data, and is independently trustworthy — it
            # is retained on every blocked path below for reconciliation
            # and operator diagnosis. Only the *child* evidence is ever
            # withheld. This never links or accepts an invalid child row.
            def _preserve_parent_evidence() -> None:
                self._update_order_row(
                    conn,
                    client_order_id=parent_client_order_id,
                    status=parent_status,
                    broker_order_id=parent_broker_order_id,
                    filled_quantity=parent_filled_quantity,
                )

            if len(children) == 0:
                _preserve_parent_evidence()
                self._block_trigger(conn, trigger_key, "INTEGRITY_BLOCKED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_ZERO_CHILDREN,
                    detail="Nested response contained zero children for an OTO parent.",
                )
            if len(children) > 1:
                _preserve_parent_evidence()
                self._block_trigger(conn, trigger_key, "INTEGRITY_BLOCKED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_MULTIPLE_CHILDREN,
                    detail=f"Nested response contained {len(children)} children, expected 1.",
                )

            child = children[0]
            mismatch = self._spec_mismatch(expected_row, child)
            if mismatch is not None:
                _preserve_parent_evidence()
                self._block_trigger(conn, trigger_key, "INTEGRITY_BLOCKED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH,
                    detail=mismatch,
                )

            # 13th-round independent-review remediation, Finding 2:
            # `_spec_mismatch` only ever binds `child` to the caller-
            # persisted `oto_expected_children` row -- it never ties either
            # of those back to the *authorization's own* economically-
            # protectable quantity. Without this, a caller could persist
            # (at T2a) an `expected_child` sized nothing like what the CPA
            # actually authorizes, and a broker-confirmed child matching
            # that wrong spec would still convert the CPA at its full real
            # quantity -- the exact accepted repro: a CPA authorizing 100.0
            # real shares converts to CONVERTED while the real protective
            # child covers only 0.0001 shares. The CPA row is re-fetched
            # fresh here (never assumed from whatever T2a saw) so a
            # legitimate release that races in between T2a and T2b is
            # caught too, not just a spec that was already wrong at T2a
            # time. Every comparison is by economic quantity
            # (`from_scaled_int`), and quantity_scale identity is required
            # even when two different scales would coincidentally produce
            # the same economic value -- a same-value spoof through a
            # different scale is never silently accepted.
            cpa_row_for_quantity_check = conn.execute(
                "SELECT quantity_scale, authorized_quantity, released_quantity "
                "FROM contingent_protective_authorizations WHERE contingent_authorization_id = ?",
                (expected_row["contingent_authorization_id"],),
            ).fetchone()
            if cpa_row_for_quantity_check is None:
                raise AdmissionRowMissingError(
                    "t2b_response_ingestion: no contingent_protective_authorizations row for "
                    f"{expected_row['contingent_authorization_id']!r} — T1 must run first"
                )
            authorization_mismatch = self._authorization_quantity_mismatch(
                cpa_row_for_quantity_check, expected_row
            )
            if authorization_mismatch is not None:
                _preserve_parent_evidence()
                self._block_trigger(conn, trigger_key, "INTEGRITY_BLOCKED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH,
                    detail=authorization_mismatch,
                )

            existing_child = conn.execute(
                "SELECT child_client_order_id FROM oto_children WHERE expected_child_spec_id = ?",
                (expected_row["expected_child_spec_id"],),
            ).fetchone()
            if existing_child is not None:
                if existing_child["child_client_order_id"] == child.child_client_order_id:
                    self._activate_and_convert_contingent_authorization(
                        conn, expected_row["contingent_authorization_id"]
                    )
                    return T2bResult(
                        outcome=T2bIngestionOutcome.ALREADY_RESOLVED_MATCHING,
                        detail="Identical evidence already recorded — safe no-op replay.",
                    )
                _preserve_parent_evidence()
                self._block_trigger(conn, trigger_key, "MANUAL_RESOLUTION_REQUIRED")
                return T2bResult(
                    outcome=T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_REPLAY,
                    detail=(
                        f"Existing child {existing_child['child_client_order_id']!r} conflicts "
                        f"with replayed evidence for {child.child_client_order_id!r} — never "
                        "overwritten."
                    ),
                )

            # First successful ingestion.
            self._update_order_row(
                conn,
                client_order_id=parent_client_order_id,
                status=parent_status,
                broker_order_id=parent_broker_order_id,
                filled_quantity=parent_filled_quantity,
            )
            # child.quantity/child.stop_price are scaled integers
            # (core.scaled_decimal), matching every other admission-layer
            # value — but orders.quantity/orders.stop_price are the
            # journal's real-unit REAL columns (execution/journal.py, a
            # Phase 4 contract this table intentionally mirrors, see this
            # module's docstring). Phase 7A audit amendment item 1: these
            # must be converted at this exact seam, exactly once — not
            # reinterpreted as already being real units.
            real_child_quantity = float(from_scaled_int(child.quantity, child.quantity_scale))
            real_child_stop_price = float(from_scaled_int(child.stop_price, child.price_scale))
            self._insert_order_row(
                conn,
                client_order_id=child.child_client_order_id,
                canonical_identity=f"{parent_client_order_id}|stop_child",
                strategy_id=self._strategy_id_for_parent(conn, parent_client_order_id),
                symbol=child.symbol,
                side=child.side,
                quantity=real_child_quantity,
                order_type=child.order_type,
                time_in_force=child.time_in_force,
                status=child.status,
                stop_price=None,
                broker_order_id=child.broker_child_order_id,
            )
            conn.execute(
                "UPDATE orders SET stop_price = ? WHERE client_order_id = ?",
                (real_child_stop_price, child.child_client_order_id),
            )
            conn.execute(
                """
                INSERT INTO oto_children (
                    expected_child_spec_id, child_client_order_id, resolved_at,
                    last_nested_check_at, reconciliation_evidence_json
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    expected_row["expected_child_spec_id"],
                    child.child_client_order_id,
                    _now_iso(),
                    _now_iso(),
                    child.evidence,
                ),
            )
            conn.execute(
                "UPDATE entry_reservations SET state = 'SUBMITTED' "
                "WHERE claimed_client_order_id = ?",
                (parent_client_order_id,),
            )
            self._activate_and_convert_contingent_authorization(
                conn, expected_row["contingent_authorization_id"]
            )
            return T2bResult(
                outcome=T2bIngestionOutcome.RESOLVED,
                detail=f"Child {child.child_client_order_id!r} resolved and journaled.",
            )

    def _activate_and_convert_contingent_authorization(
        self, conn: sqlite3.Connection, contingent_authorization_id: str
    ) -> None:
        """12th-round independent-review remediation, Finding 2: a
        successful T2b (fresh or an idempotent replay of the same
        already-resolved child) must atomically advance the linked CPA
        through the real transition table (`CLAIMED`/`PARTIALLY_ACTIVE` ->
        `FULLY_ACTIVE` -> `CONVERTED`) to its terminal `CONVERTED` state,
        in this exact transaction — never left at `CLAIMED` forever, and
        never derived from the T2b caller's own `ResolvedChildEvidence.
        quantity` (which a caller could fabricate). The activated/
        converted quantity is instead derived strictly from the CPA row's
        own durably-recorded `authorized_quantity`/`released_quantity`,
        set at T1 long before any T2a/T2b caller ever runs — an OTO
        child's real broker-confirmed quantity is proven equal to the
        expected spec by `_spec_mismatch` already; this binds the
        *authorization's* own economic size, not the broker response.

        A CPA already `CONVERTED` (the normal replay case) is left to the
        idempotent same-state branch inside
        `_transition_contingent_authorization`, which independently
        verifies the persisted quantities still agree rather than
        re-mutating anything. A CPA in any other terminal state (e.g.
        `RELEASED`, from an out-of-band release that raced ahead of this
        T2b) has no `FULLY_ACTIVE`/`CONVERTED` transition in
        `CONTINGENT_AUTHORIZATION_TRANSITIONS` and fails closed — the
        raised `InvalidStateTransitionError` propagates out of the
        enclosing unit-of-work and rolls back the whole T2b call, leaving
        no half-converted state.
        """
        cpa_row = conn.execute(
            "SELECT state, authorized_quantity, released_quantity "
            "FROM contingent_protective_authorizations "
            "WHERE contingent_authorization_id = ?",
            (contingent_authorization_id,),
        ).fetchone()
        if cpa_row is None:
            raise AdmissionRowMissingError(
                "_activate_and_convert_contingent_authorization: no "
                f"contingent_protective_authorizations row for "
                f"{contingent_authorization_id!r} — T2a must run first"
            )
        target_activated = cpa_row["authorized_quantity"] - cpa_row["released_quantity"]
        if cpa_row["state"] != "CONVERTED":
            self._transition_contingent_authorization(
                conn,
                contingent_authorization_id,
                "FULLY_ACTIVE",
                activated_quantity=target_activated,
                released_quantity=cpa_row["released_quantity"],
            )
        self._transition_contingent_authorization(
            conn,
            contingent_authorization_id,
            "CONVERTED",
            activated_quantity=target_activated,
            released_quantity=cpa_row["released_quantity"],
            converted_quantity=target_activated,
        )

    @staticmethod
    def _spec_mismatch(expected_row: sqlite3.Row, child: ResolvedChildEvidence) -> str | None:
        checks = (
            ("symbol", expected_row["symbol"], child.symbol),
            ("side", expected_row["side"], child.side),
            ("quantity", expected_row["max_quantity"], child.quantity),
            ("quantity_scale", expected_row["quantity_scale"], child.quantity_scale),
            ("stop_price", expected_row["stop_price"], child.stop_price),
            ("price_scale", expected_row["price_scale"], child.price_scale),
            ("order_type", expected_row["order_type"], child.order_type),
            ("time_in_force", expected_row["time_in_force"], child.time_in_force),
        )
        for field, expected, actual in checks:
            if expected != actual:
                return f"{field} mismatch: expected {expected!r}, got {actual!r}"
        return None

    @staticmethod
    def _authorization_quantity_mismatch(
        cpa_row: sqlite3.Row, expected_row: sqlite3.Row
    ) -> str | None:
        """13th-round independent-review remediation, Finding 2: the
        `oto_expected_children` row this parent's child was checked
        against by `_spec_mismatch` must itself economically equal the
        CPA's own currently-protectable quantity
        (`authorized_quantity - released_quantity`, in the CPA's own
        `quantity_scale`) -- never merely internally self-consistent with
        whatever a caller happened to persist at T2a. `child` is not
        re-checked here directly: `_spec_mismatch` (run immediately before
        this, in the same T2b call) already proved `child` and
        `expected_row` economically identical, so binding `expected_row`
        to the CPA transitively binds `child` to it too."""
        cpa_scale = cpa_row["quantity_scale"]
        expected_scale = expected_row["quantity_scale"]
        if expected_scale != cpa_scale:
            return (
                f"expected_child quantity_scale {expected_scale!r} disagrees with its "
                f"contingent authorization's own quantity_scale {cpa_scale!r}"
            )
        cpa_protectable_quantity = from_scaled_int(
            cpa_row["authorized_quantity"] - cpa_row["released_quantity"], cpa_scale
        )
        expected_quantity = from_scaled_int(expected_row["max_quantity"], expected_scale)
        if expected_quantity != cpa_protectable_quantity:
            return (
                f"expected_child max_quantity {expected_quantity} disagrees with its "
                f"contingent authorization's protectable quantity {cpa_protectable_quantity} "
                f"(authorized {from_scaled_int(cpa_row['authorized_quantity'], cpa_scale)} minus "
                f"released {from_scaled_int(cpa_row['released_quantity'], cpa_scale)})"
            )
        return None

    @staticmethod
    def _trigger_key_for_parent(conn: sqlite3.Connection, parent_client_order_id: str) -> str:
        row = conn.execute(
            "SELECT trigger_key FROM entry_reservations WHERE claimed_client_order_id = ?",
            (parent_client_order_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"No entry_reservation claimed by {parent_client_order_id!r}")
        return row["trigger_key"]

    @staticmethod
    def _strategy_id_for_parent(conn: sqlite3.Connection, parent_client_order_id: str) -> str:
        row = conn.execute(
            "SELECT strategy_id FROM entry_reservations WHERE claimed_client_order_id = ?",
            (parent_client_order_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"No entry_reservation claimed by {parent_client_order_id!r}")
        return row["strategy_id"]

    def _block_trigger(self, conn: sqlite3.Connection, trigger_key: str, state: str) -> None:
        """Phase 7A audit amendment, item 2: previously an unconditional
        UPDATE — a trigger_key with no risk_decisions row (should never
        happen given T1 always inserts one, but "should never happen" is
        exactly what a durable invariant guard exists for) silently
        reported success while blocking nothing. rowcount is checked and
        this raises rather than letting T2b's caller believe the trigger
        was blocked when it wasn't; the raise propagates out of the
        enclosing unit-of-work, which rolls back the whole transaction —
        no successful T2bResult is ever returned in that case."""
        cursor = conn.execute(
            "UPDATE risk_decisions SET state = ?, updated_at = ? WHERE trigger_key = ?",
            (state, _now_iso(), trigger_key),
        )
        if cursor.rowcount != 1:
            raise AdmissionRowMissingError(
                f"_block_trigger: expected exactly one risk_decisions row for "
                f"trigger_key {trigger_key!r}, affected {cursor.rowcount}"
            )

    # --- contingent_protective_authorizations transitions (item 4;
    # quantity-lifecycle binding, 11th-round independent-review
    # remediation, Finding 2) ---

    # Target states whose real-world meaning requires an explicit
    # activated_quantity/released_quantity (and, for CONVERTED,
    # converted_quantity) — never silently defaulted to zero. CLAIMED
    # (freshly claimed, nothing yet activated) and TERMINAL (abandonment
    # from whatever quantities already stand) both leave the existing
    # quantities untouched instead.
    _QUANTITY_REQUIRED_STATES = frozenset(
        {"PARTIALLY_ACTIVE", "FULLY_ACTIVE", "CONVERTED", "RELEASED"}
    )

    def _transition_contingent_authorization(
        self,
        conn: sqlite3.Connection,
        contingent_authorization_id: str,
        new_state: str,
        *,
        activated_quantity: int | None = None,
        released_quantity: int | None = None,
        converted_quantity: int | None = None,
    ) -> None:
        row = conn.execute(
            "SELECT state, authorized_quantity, activated_quantity, released_quantity, "
            "converted_quantity FROM contingent_protective_authorizations "
            "WHERE contingent_authorization_id = ?",
            (contingent_authorization_id,),
        ).fetchone()
        if row is None:
            raise ValueError(
                f"No contingent_protective_authorization {contingent_authorization_id!r}"
            )
        current = row["state"]
        authorized = row["authorized_quantity"]
        stored_activated = row["activated_quantity"]
        stored_released = row["released_quantity"]
        stored_converted = row["converted_quantity"]

        # Every shape/CHECK-lifecycle validation below derives the exact
        # activated_quantity/released_quantity/converted_quantity this call
        # would persist for `new_state`, regardless of whether this is a
        # fresh transition or an idempotent replay of the already-current
        # state -- so a replay is judged by the exact same rules a fresh
        # transition would be, and the two code paths can never drift.
        if new_state not in self._QUANTITY_REQUIRED_STATES:
            if (
                activated_quantity is not None
                or released_quantity is not None
                or converted_quantity is not None
            ):
                raise InvalidContingentAuthorizationQuantityError(
                    f"contingent_protective_authorizations: {current!r} -> {new_state!r} never "
                    "takes an activated_quantity/released_quantity/converted_quantity — this "
                    "transition leaves the existing quantities untouched"
                )
            final_activated = 0 if new_state == "CLAIMED" else stored_activated
            final_released = 0 if new_state == "CLAIMED" else stored_released
            final_converted = 0 if new_state == "CLAIMED" else stored_converted
        else:
            if activated_quantity is None or released_quantity is None:
                raise InvalidContingentAuthorizationQuantityError(
                    f"contingent_protective_authorizations: {current!r} -> {new_state!r} "
                    "requires an explicit activated_quantity and released_quantity — never "
                    "silently defaulted to zero"
                )
            if new_state == "CONVERTED" and converted_quantity is None:
                raise InvalidContingentAuthorizationQuantityError(
                    "contingent_protective_authorizations: ... -> 'CONVERTED' requires an "
                    "explicit converted_quantity — never silently defaulted to zero"
                )
            if new_state != "CONVERTED" and converted_quantity is not None:
                raise InvalidContingentAuthorizationQuantityError(
                    f"contingent_protective_authorizations: {current!r} -> {new_state!r} never "
                    "takes a converted_quantity — conversion only ever happens exactly at the "
                    "'CONVERTED' transition itself"
                )
            final_converted = converted_quantity if new_state == "CONVERTED" else 0

            for name, value in (
                ("activated_quantity", activated_quantity),
                ("released_quantity", released_quantity),
                ("converted_quantity", final_converted),
            ):
                if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                    raise InvalidContingentAuthorizationQuantityError(
                        f"{name} must be a non-negative int, got {value!r}"
                    )
            if activated_quantity < stored_activated or released_quantity < stored_released:
                raise InvalidContingentAuthorizationQuantityError(
                    f"contingent_protective_authorizations {contingent_authorization_id!r}: "
                    f"activated_quantity/released_quantity can never decrease (currently "
                    f"{stored_activated}/{stored_released}, requested "
                    f"{activated_quantity}/{released_quantity})"
                )
            # Defense-in-depth re-validation of this table's own CHECK-
            # constrained quantity lifecycle (never trusted as a
            # write-time-only guarantee — mirrors the adapter's own
            # re-validation elsewhere in this codebase).
            if (
                activated_quantity > authorized
                or released_quantity > authorized
                or activated_quantity + released_quantity > authorized
                or final_converted > activated_quantity
            ):
                raise InvalidContingentAuthorizationQuantityError(
                    f"contingent_protective_authorizations {contingent_authorization_id!r}: "
                    f"activated_quantity {activated_quantity}/released_quantity "
                    f"{released_quantity}/converted_quantity {final_converted} disagree with "
                    f"authorized_quantity {authorized}"
                )

            if new_state == "PARTIALLY_ACTIVE":
                if activated_quantity <= 0 or activated_quantity + released_quantity >= authorized:
                    raise InvalidContingentAuthorizationQuantityError(
                        "contingent_protective_authorizations: 'PARTIALLY_ACTIVE' requires "
                        "activated_quantity > 0 and activated_quantity + released_quantity to "
                        "remain strictly below authorized_quantity — a fully-accounted-for "
                        "authorization is 'FULLY_ACTIVE', not 'PARTIALLY_ACTIVE'"
                    )
            elif new_state == "FULLY_ACTIVE":
                if activated_quantity <= 0 or activated_quantity + released_quantity != authorized:
                    raise InvalidContingentAuthorizationQuantityError(
                        "contingent_protective_authorizations: 'FULLY_ACTIVE' requires "
                        "activated_quantity > 0 and activated_quantity + released_quantity to "
                        "exactly equal authorized_quantity"
                    )
            elif new_state == "CONVERTED":
                if activated_quantity <= 0 or activated_quantity + released_quantity != authorized:
                    raise InvalidContingentAuthorizationQuantityError(
                        "contingent_protective_authorizations: 'CONVERTED' requires "
                        "activated_quantity > 0 and activated_quantity + released_quantity to "
                        "exactly equal authorized_quantity — every authorized share must already "
                        "be accounted for, as activated or released, before conversion"
                    )
                if final_converted != activated_quantity:
                    raise InvalidContingentAuthorizationQuantityError(
                        "contingent_protective_authorizations: 'CONVERTED' requires "
                        "converted_quantity to exactly equal activated_quantity — a materialized "
                        "OTO child either converts in full or the authorization is not really "
                        "'CONVERTED'"
                    )
            elif new_state == "RELEASED":
                # 12th-round independent-review remediation, Finding 3:
                # PARTIALLY_ACTIVE/FULLY_ACTIVE/CONVERTED each require
                # every authorized share to be exactly accounted for —
                # RELEASED had no such requirement at all, letting
                # activated_quantity=0/released_quantity=0 (nothing
                # genuinely released, nothing accounted for) reach a
                # terminal state that claims the authorization is fully
                # resolved. released_quantity > 0 is required because a
                # RELEASED authorization that released nothing is a
                # contradiction — that shape (activated_quantity ==
                # authorized_quantity, released_quantity == 0) belongs to
                # FULLY_ACTIVE/CONVERTED, never RELEASED.
                if released_quantity <= 0 or activated_quantity + released_quantity != authorized:
                    raise InvalidContingentAuthorizationQuantityError(
                        "contingent_protective_authorizations: 'RELEASED' requires "
                        "released_quantity > 0 and activated_quantity + released_quantity to "
                        "exactly equal authorized_quantity — every authorized share must "
                        "already be accounted for, as activated or released, and something must "
                        "genuinely have been released"
                    )
            final_activated = activated_quantity
            final_released = released_quantity

        # Idempotent replay: an identical state whose derived final
        # quantities exactly match what is already durably persisted is a
        # safe no-op — never re-raise InvalidStateTransitionError merely
        # because CONTINGENT_AUTHORIZATION_TRANSITIONS has no same-state
        # self-edge. A replay whose derived quantities disagree with the
        # already-persisted row is a real conflict, never silently
        # overwritten.
        if current == new_state:
            if (final_activated, final_released, final_converted) == (
                stored_activated,
                stored_released,
                stored_converted,
            ):
                return
            raise InvalidContingentAuthorizationQuantityError(
                f"contingent_protective_authorizations {contingent_authorization_id!r} is "
                f"already in state {current!r} with quantities "
                f"{(stored_activated, stored_released, stored_converted)!r}, disagreeing with "
                f"this replay's own {(final_activated, final_released, final_converted)!r} — "
                "never silently overwritten"
            )

        allowed = CONTINGENT_AUTHORIZATION_TRANSITIONS.get(current, frozenset())
        if new_state not in allowed:
            raise InvalidStateTransitionError(
                f"contingent_protective_authorizations: {current!r} -> {new_state!r} is not a "
                f"permitted transition (allowed from {current!r}: {sorted(allowed)})"
            )

        conn.execute(
            "UPDATE contingent_protective_authorizations SET state = ?, updated_at = ?, "
            "activated_quantity = ?, released_quantity = ?, converted_quantity = ? "
            "WHERE contingent_authorization_id = ?",
            (
                new_state,
                _now_iso(),
                final_activated,
                final_released,
                final_converted,
                contingent_authorization_id,
            ),
        )

    def transition_contingent_authorization(
        self,
        contingent_authorization_id: str,
        new_state: str,
        *,
        activated_quantity: int | None = None,
        released_quantity: int | None = None,
        converted_quantity: int | None = None,
    ) -> None:
        """Public entry point for transitioning a contingent protective
        authorization outside the T2a flow (e.g. later phases converting
        PARTIALLY_ACTIVE -> CONVERTED as fills accrue). Validated against
        the exact transition table above; an invalid transition raises
        rather than silently applying.

        `activated_quantity`/`released_quantity`/`converted_quantity` are
        exact scaled integers (`contingent_protective_authorizations.
        quantity_scale`, the same scale as `authorized_quantity`) —
        required exactly for the transitions whose target state's real
        meaning depends on them (`PARTIALLY_ACTIVE`/`FULLY_ACTIVE`/
        `CONVERTED`/`RELEASED`), forbidden for the others (`CLAIMED`/
        `TERMINAL`, which never change the existing quantities). 11th-round
        independent-review remediation, Finding 2: the prior state-only
        API let a `CONVERTED` row keep its default all-zero quantities
        forever, an impossible shape for a materialized, executed OTO
        child — this call now atomically validates and persists them
        together with the state, fail-closed on any impossible input."""
        with self._unit_of_work() as conn:
            self._transition_contingent_authorization(
                conn,
                contingent_authorization_id,
                new_state,
                activated_quantity=activated_quantity,
                released_quantity=released_quantity,
                converted_quantity=converted_quantity,
            )

    # --- T5: cancellation_intent ---

    def t5_record_cancellation_intent(
        self,
        *,
        cancellation_intent_id: str,
        target_client_order_id: str,
        step_id: str | None = None,
    ) -> None:
        """T5: durably records a cancellation attempt as REQUESTED before
        any broker cancel RPC — mirrors OrderManager.submit_order's
        existing PENDING_SUBMIT-before-broker-call pattern."""
        with self._unit_of_work() as conn:
            existing = conn.execute(
                "SELECT state FROM cancellation_intents WHERE cancellation_intent_id = ?",
                (cancellation_intent_id,),
            ).fetchone()
            if existing is not None:
                return
            conn.execute(
                "INSERT INTO cancellation_intents "
                "(cancellation_intent_id, target_client_order_id, step_id, state, requested_at) "
                "VALUES (?, ?, ?, 'REQUESTED', ?)",
                (cancellation_intent_id, target_client_order_id, step_id, _now_iso()),
            )

    # --- T7: cancellation_outcome_resolution ---

    def t7_cancellation_outcome_resolution(
        self,
        *,
        cancellation_intent_id: str,
        resolved_state: str,
        evidence: str,
        resolved_by: str | None = None,
    ) -> None:
        """T7: durably records the resolved (or still-ambiguous) outcome
        of a cancellation attempt. Reservation-quantity release, contingent
        authorization conversion, and fallback-protection installation are
        Phase 7C concerns layered on top of this primitive — this method
        only makes the cancellation_intents row's own state transition
        atomic and durable.

        Phase 7A audit amendment, item 4: previously an unconditional
        UPDATE with no existence check and no transition validation — a
        cancellation_intent_id for a row that doesn't exist silently
        "succeeded" (zero rows affected, no error), and nothing prevented
        a stale or reordered call from regressing a terminal outcome
        (a confirmed cancellation, RESOLVED_MANUALLY) back to an earlier
        state. This now: raises AdmissionRowMissingError if the target row
        doesn't exist; treats a replay of the row's *current* state as a
        safe idempotent no-op rather than a transition; and validates
        every real transition against _CANCELLATION_INTENT_TRANSITIONS,
        raising InvalidStateTransitionError for anything not explicitly
        permitted — including every regression out of a terminal state.
        """
        with self._unit_of_work() as conn:
            row = conn.execute(
                "SELECT state FROM cancellation_intents WHERE cancellation_intent_id = ?",
                (cancellation_intent_id,),
            ).fetchone()
            if row is None:
                raise AdmissionRowMissingError(
                    f"t7_cancellation_outcome_resolution: no cancellation_intents row for "
                    f"{cancellation_intent_id!r} — t5_record_cancellation_intent must run first"
                )
            current = row["state"]
            if current == resolved_state:
                # Idempotent same-state replay — a safe no-op, not a
                # transition subject to the allowed-transition table.
                return
            allowed = _CANCELLATION_INTENT_TRANSITIONS.get(current, frozenset())
            if resolved_state not in allowed:
                raise InvalidStateTransitionError(
                    f"cancellation_intents: {current!r} -> {resolved_state!r} is not a "
                    f"permitted transition (allowed from {current!r}: {sorted(allowed)})"
                )
            cursor = conn.execute(
                "UPDATE cancellation_intents SET state = ?, resolved_at = ?, "
                "resolution_evidence_json = ?, resolved_by = ? WHERE cancellation_intent_id = ?",
                (resolved_state, _now_iso(), evidence, resolved_by, cancellation_intent_id),
            )
            if cursor.rowcount != 1:
                raise AdmissionRowMissingError(
                    f"t7_cancellation_outcome_resolution: expected exactly one "
                    f"cancellation_intents row for {cancellation_intent_id!r}, affected "
                    f"{cursor.rowcount}"
                )

    # --- account-activity cursor (architecture review v5.1 item 6) ---

    def get_account_activity_cursor(self) -> str | None:
        with self._unit_of_work() as conn:
            row = conn.execute(
                "SELECT opaque_cursor FROM account_activity_cursor WHERE id = 1"
            ).fetchone()
            return row["opaque_cursor"] if row is not None else None

    def apply_account_activity_page(
        self, activities: list[dict], opaque_next_cursor: str | None
    ) -> int:
        """Idempotently applies every activity in `activities` (each a
        dict with activity_id/baseline_adjustment/high_water_adjustment/
        money_scale) not already recorded in account_activity_applications,
        then advances the cursor to `opaque_next_cursor` — atomically.
        Returns the number of newly-applied activities (0 for an empty or
        fully already-applied page, which never invents a new cursor
        value — it simply writes back whatever `opaque_next_cursor` the
        caller supplies, which for an empty page is expected to be the
        same cursor that was read).

        money_scale (Phase 7A audit amendment, item 3) is recorded
        alongside each activity's adjustment amounts rather than assumed —
        two activities applied under different money scales must remain
        independently interpretable after persistence and reload, exactly
        like every other scaled-integer value in this store (never a
        single implicit shared scale, core.scaled_decimal's governing
        rule).
        """
        with self._unit_of_work() as conn:
            applied = 0
            now = _now_iso()
            for activity in activities:
                existing = conn.execute(
                    "SELECT 1 FROM account_activity_applications WHERE activity_id = ?",
                    (activity["activity_id"],),
                ).fetchone()
                if existing is not None:
                    continue
                conn.execute(
                    "INSERT INTO account_activity_applications "
                    "(activity_id, applied_at, baseline_adjustment, high_water_adjustment, "
                    "money_scale) VALUES (?, ?, ?, ?, ?)",
                    (
                        activity["activity_id"],
                        now,
                        activity["baseline_adjustment"],
                        activity["high_water_adjustment"],
                        activity["money_scale"],
                    ),
                )
                applied += 1

            conn.execute(
                "INSERT INTO account_activity_cursor (id, opaque_cursor, updated_at) "
                "VALUES (1, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET opaque_cursor = excluded.opaque_cursor, "
                "updated_at = excluded.updated_at",
                (opaque_next_cursor, now),
            )
            return applied
