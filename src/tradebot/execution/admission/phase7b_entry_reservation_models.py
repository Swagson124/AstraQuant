"""Typed inputs/outputs and domain exceptions for
tradebot.execution.admission.phase7b_entry_reservation_store.

Phase 7B Slice 3 — Entry Reservation Admission Reconciliation (PROJECT.md
§16). Plain typed containers only, mirroring phase7b_models.py's convention:
no custom cross-field validators here. Phase 7B's architecture is explicit
that invariants "are enforced by the database itself, not by application code
discipline" (PHASE_7B_ARCHITECTURE.md) — a parallel Python-side validation
layer would risk drifting from the approved CHECK constraints and triggers
rather than reinforcing them. Every timestamp mirrors
phase7b_schema.NEW_TABLE_DDL / FINAL_ENTRY_RESERVATIONS_DDL exactly.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class EntryReservationRecord(BaseModel):
    """Typed mirror of one entry_reservations row, post-migration shape."""

    model_config = ConfigDict(frozen=True)

    entry_reservation_id: str
    trigger_key: str
    strategy_id: str
    symbol: str
    state: str
    expected_client_order_id: str | None
    claimed_client_order_id: str | None
    client_order_id_scheme: str | None
    client_order_id_scheme_version: int | None
    identity_source_type: str | None
    identity_source_id: str | None
    validation_revision: int


class Phase7BReservationError(Exception):
    """Base class for every domain exception this module raises. Never
    raised directly."""


class EntryReservationNotFoundError(Phase7BReservationError):
    """Raised when an operation references an entry_reservation_id that does
    not exist."""


class InvalidReservationStateError(Phase7BReservationError):
    """Raised when the reservation is not in a state admit_entry_reservation
    can act on: neither RESERVED nor CLAIMED, permanently quarantined, or a
    RESERVED row that already carries an expected_client_order_id — a shape
    no code path in this slice can produce (a crash between identity
    assignment and claim rolls both back together, within the same
    transaction), so its presence indicates state Slice 3 itself did not
    create."""


class UnsupportedMarketTypeForAdmissionError(Phase7BReservationError):
    """Raised when the reservation's symbol resolves — via the committed
    config/settings.yaml, through the existing typed configuration loader —
    to anything other than exactly an "equity" market_type, including a
    symbol absent from config/settings.yaml entirely. Checked before any
    mutation and before branching between first admission and a CLAIMED
    replay, so a crypto (or otherwise unresolved) reservation can neither
    enter nor replay through this equity-only operation."""


class EntryReservationBlockedByHoldError(Phase7BReservationError):
    """Raised when claiming the reservation is rejected because an ACTIVE
    trigger_integrity_holds row exists for the trigger_key
    (trg_entry_reservation_claim_blocked_by_hold). The trigger is the sole
    authority for this — there is no earlier precheck; this exception is
    always a translation of the trigger's own rejection."""


class EnvelopeNotFoundError(Phase7BReservationError):
    """Raised when no trigger_signal_envelopes row exists for the
    reservation's trigger_key."""


class EnvelopeMismatchError(Phase7BReservationError):
    """Raised when a trigger_signal_envelopes row exists for the trigger_key
    but its strategy_id/symbol disagree with the reservation's own —
    mismatched persisted evidence, never reported as merely "not found"."""


class EntryReservationSignalActionMismatchError(Phase7BReservationError):
    """Raised when an entry reservation's authoritative signal envelope is
    not exactly ``enter_long``. The entry-admission operation always derives
    a BUY identity, so exit, short, and corrupt actions must fail closed
    before identity derivation, replay, or mutation."""


class EnvelopeEvidenceInvalidError(Phase7BReservationError):
    """Raised when the envelope's own persisted decision_time cannot be
    parsed as a valid timezone-aware UTC timestamp (missing, malformed, naive,
    or a non-UTC offset) — corrupt persisted evidence, never allowed to
    escape as a raw ValueError/TypeError from datetime parsing or from
    execution.idempotency.generate_client_order_id's own UTC-awareness
    check."""


class IdentityConflictError(Phase7BReservationError):
    """Raised on a CLAIMED reservation whose persisted identity — the
    expected/claimed client_order_id value, client_order_id_scheme,
    client_order_id_scheme_version, identity_source_type, or
    identity_source_id — disagrees with what this call independently
    recomputes from the reservation and its envelope. A row whose identity
    value matches but whose scheme/source metadata does not (e.g. a
    legacy_migration_v1 row) is exactly this conflict, not a valid replay."""


class OrderJournalConflictError(Phase7BReservationError):
    """Raised when an existing orders row at the canonical client_order_id
    disagrees with this call's own values on any of: canonical_identity,
    strategy_id, symbol, side, quantity, order_type, time_in_force,
    limit_price, stop_price."""


class PreexistingOrderConflictError(Phase7BReservationError):
    """Raised when an orders row already exists at the canonical
    client_order_id while the reservation is still RESERVED and that row's
    status is still pending_submit. Because admission is atomic, a prior
    successful invocation of this same operation would already have claimed
    the reservation, and a failed invocation would have rolled the insert
    back — so this row necessarily originates outside this operation (e.g.
    Phase 4's OrderManager, sharing the same orders table). Never adopted."""


class PreexistingOrderBypassedAdmissionError(Phase7BReservationError):
    """Raised in the same circumstance as PreexistingOrderConflictError, but
    the pre-existing order's status has already progressed past
    pending_submit — meaning it may have already reached the broker without
    ever passing through risk admission (CLAUDE.md rule #3: "Every order
    passes the RiskManager. No bypass path."). Distinct from the plain
    conflict case because it warrants louder, more specific surfacing."""


class ContingentAuthorizationNotFoundError(Phase7BReservationError):
    """Raised when no contingent_protective_authorizations row is linked to
    this entry_reservation_id — T1 always creates exactly one atomically
    with the entry reservation, so its absence indicates the row was created
    outside that path or has since been removed."""


class ContingentAuthorizationConflictError(Phase7BReservationError):
    """Raised when the linked contingent_protective_authorizations row is not
    in the one valid pre-claim shape (state == PENDING_ENTRY and
    parent_client_order_id IS NULL) on the RESERVED path, or disagrees with
    the reservation's own claimed identity on the CLAIMED replay path. Never
    adopted, overwritten, or silently reconciled — any of the six other
    states (CLAIMED, PARTIALLY_ACTIVE, FULLY_ACTIVE, CONVERTED, RELEASED,
    TERMINAL), or a PENDING_ENTRY row that already carries a
    parent_client_order_id, raises this."""


class ReservationPersistenceInvariantError(Phase7BReservationError):
    """Raised when a row this module just wrote inside the current
    transaction cannot be read back by its own primary key, or when a
    database trigger rejects a write despite every precondition this module
    checks having passed — under correct semantics neither should happen;
    this exists so either failure surfaces as a typed exception instead of
    propagating a raw sqlite3.IntegrityError, and so it is never a bare
    `assert` a `python -O` run could strip."""
