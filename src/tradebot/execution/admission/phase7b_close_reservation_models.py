"""Typed inputs/outputs and domain exceptions for
tradebot.execution.admission.phase7b_close_reservation_store.

Phase 7C — Close-Reservation and Protective-Stop Lifecycle. Plain typed
containers only, mirroring phase7b_entry_reservation_models.py's convention:
no custom cross-field validators here. Phase 7B/7C's architecture is explicit
that invariants "are enforced by the database itself, not by application code
discipline" (PHASE_7B_ARCHITECTURE.md) — a parallel Python-side validation
layer would risk drifting from the approved CHECK constraints and triggers
rather than reinforcing them.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class CloseReservationRecord(BaseModel):
    """Typed mirror of the identity/lifecycle-relevant subset of one
    close_reservations row — the same reduced-field convention
    EntryReservationRecord uses, not an exhaustive column-for-column copy."""

    model_config = ConfigDict(frozen=True)

    close_reservation_id: str
    trigger_key: str
    position_episode_id: str
    parent_entry_reservation_id: str | None
    reservation_kind: str
    strategy_id: str
    symbol: str
    state: str
    requested_quantity: int
    granted_quantity: int
    remaining_quantity: int
    released_quantity: int
    safety_authorization_id: str | None
    consumption_evidence_id: str | None
    expected_client_order_id: str | None
    claimed_client_order_id: str | None
    client_order_id_scheme: str | None
    client_order_id_scheme_version: int | None
    identity_source_type: str | None
    identity_source_id: str | None
    released_at: str | None
    release_reason: str | None
    validation_revision: int
    supersedes_close_reservation_id: str | None


class Phase7CCloseReservationError(Exception):
    """Base class for every domain exception this module raises. Never
    raised directly."""


class CloseReservationNotFoundError(Phase7CCloseReservationError):
    """Raised when an operation references a close_reservation_id that does
    not exist."""


class InvalidCloseReservationStateError(Phase7CCloseReservationError):
    """Raised when the reservation is not in a state the requested operation
    can act on (e.g. not RESERVED/CLAIMED for admission, not RESERVED for
    release), or is permanently quarantined, or a RESERVED row already
    carries an expected_client_order_id — a shape no code path in this
    module can itself produce, since identity assignment and claim happen
    atomically in the same transaction."""


class CloseReservationBasisMismatchError(Phase7CCloseReservationError):
    """Raised when a create_*_close_reservation() call for a trigger_key (or
    safety_authorization_id) that already has a linked close_reservations row
    disagrees with that existing row's basis — a genuine conflicting-retry
    case, never silently adopted as though it were the same request."""


class CloseReservationKindMismatchError(Phase7CCloseReservationError):
    """Raised when the reservation's persisted reservation_kind does not
    match the operation attempting to act on it — e.g. calling the ordinary
    strategy-exit admission operation on a protective_stop reservation, or
    vice versa."""


class PositionEpisodeNotFoundError(Phase7CCloseReservationError):
    """Raised when no position_episodes row exists for a supplied
    position_episode_id."""


class PositionEpisodeNotOpenError(Phase7CCloseReservationError):
    """Raised when the referenced position_episodes row exists but is not in
    state OPEN."""


class PositionEpisodeMismatchError(Phase7CCloseReservationError):
    """Raised when the referenced position_episodes row's strategy_id/symbol
    disagree with the close reservation being created for it."""


class EnvelopeNotFoundError(Phase7CCloseReservationError):
    """Raised when no trigger_signal_envelopes row exists for the
    reservation's trigger_key."""


class EnvelopeMismatchError(Phase7CCloseReservationError):
    """Raised when a trigger_signal_envelopes row exists for the trigger_key
    but its strategy_id/symbol disagree with the reservation's own —
    mismatched persisted evidence, never reported as merely "not found"."""


class CloseReservationSignalActionMismatchError(Phase7CCloseReservationError):
    """Raised when an ordinary strategy-exit close reservation's
    authoritative signal envelope is not exactly ``exit_long``. Preserves
    long-only semantics: this module never derives a SELL identity for any
    other action."""


class EnvelopeEvidenceInvalidError(Phase7CCloseReservationError):
    """Raised when the envelope's own persisted decision_time cannot be
    parsed as a valid timezone-aware UTC timestamp (missing, malformed,
    naive, or a non-UTC offset) — corrupt persisted evidence, never allowed
    to escape as a raw ValueError/TypeError."""


class IdentityConflictError(Phase7CCloseReservationError):
    """Raised on a CLAIMED reservation whose persisted identity — the
    expected/claimed client_order_id value, client_order_id_scheme,
    client_order_id_scheme_version, identity_source_type, or
    identity_source_id — disagrees with what this call independently
    recomputes."""


class OrderJournalConflictError(Phase7CCloseReservationError):
    """Raised when an existing orders row at the canonical client_order_id
    disagrees with this call's own recomputed values."""


class PreexistingOrderConflictError(Phase7CCloseReservationError):
    """Raised when an orders row already exists at the canonical
    client_order_id while the reservation is still RESERVED and that row's
    status is still pending_submit. Because admission is atomic, a prior
    successful invocation would already have claimed the reservation — this
    row necessarily originates outside this operation. Never adopted."""


class PreexistingOrderBypassedAdmissionError(Phase7CCloseReservationError):
    """Raised in the same circumstance as PreexistingOrderConflictError, but
    the pre-existing order's status has already progressed past
    pending_submit — meaning it may have already reached the broker without
    ever passing through risk admission (CLAUDE.md rule #3)."""


class UnsupportedMarketTypeForCloseAdmissionError(Phase7CCloseReservationError):
    """Raised when the reservation's symbol resolves — via the committed
    config/settings.yaml — to a market_type this operation has no execution
    terms for (currently only "equity" and "crypto" are mapped), including a
    symbol absent from config/settings.yaml entirely."""


class CloseReservationBlockedByHoldError(Phase7CCloseReservationError):
    """Raised when claiming an ordinary close reservation is rejected
    because an ACTIVE trigger_integrity_holds row exists for the
    trigger_key (trg_close_reservation_claim_gate). The trigger is the sole
    authority for this — there is no earlier precheck; this exception is
    always a translation of the trigger's own rejection."""


class SafetyAuthorizationNotFoundError(Phase7CCloseReservationError):
    """Raised when no hold_safety_authorizations row exists for a supplied
    safety_authorization_id."""


class SafetyAuthorizationExpiredAtEvaluationError(Phase7CCloseReservationError):
    """Raised when admitting a RESERVED safety-authorized close reservation
    and the linked hold_safety_authorizations row's own `expires_at`
    (INTEGER epoch-microseconds) is at or before the caller-supplied
    canonical `evaluated_at` — never the ambient database `claimed_at`
    the claim-writing trigger itself uses, which ties expiry enforcement to
    whenever the write happens to occur rather than the evaluation time a
    caller actually reasoned about. Evaluated with `>=`, matching every
    other expiry boundary in this module: an authorization is already
    expired exactly at its own `expires_at` boundary. No order row is ever
    created and no CLAIMED replay ever re-runs this check."""


class SafetyAuthorizationNotEligibleError(Phase7CCloseReservationError):
    """Raised when the referenced hold_safety_authorizations row exists but
    is not eligible to back a new or claimed protective_stop close
    reservation: not AUTHORIZED, already linked to a different reservation,
    expired, its parent hold not ACTIVE, or its relational basis
    (trigger_key/position_episode_id/strategy_id/symbol/order_type)
    disagrees with the reservation."""


class ConsumptionEvidenceNotFoundError(Phase7CCloseReservationError):
    """Raised when claiming a safety-authorized close reservation cannot
    find any safety_consumption_evidence row linked to the safety
    authorization and this reservation. Production computation of this
    evidence (competing-obligations/protective-coverage/safely-closable-
    quantity analysis against a live exposure ledger) is a carried-forward
    architecture gap — see phase7b_close_reservation_store module docstring
    — this module only consumes already-produced, already-verified
    evidence; it never computes it."""


class ConsumptionEvidenceNotEligibleError(Phase7CCloseReservationError):
    """Raised when a safety_consumption_evidence row is found but is not
    eligible to back this claim: verifier_status is not VERIFIED, it is
    already consumed, it has expired (valid_until_at <= evaluation time), it
    is not yet valid (computed_at > evaluation time), its
    final_quantized_quantity disagrees with the reservation's own
    granted_quantity, or its instrument_policy_hash/quantity_scale/
    quantity_increment_scaled disagree with the authorization's own."""


class OrderSpecificationRequiredError(Phase7CCloseReservationError):
    """Raised when admitting a safety-authorized close reservation without a
    caller-supplied stop_price (order_type 'stop'/'stop_limit') or
    limit_price (order_type 'stop_limit'). Unlike ordinary strategy-exit
    closes (which always submit a plain market order), no persisted
    authority anywhere in this schema carries a protective stop's actual
    trigger price — ATR/stop-distance evidence remains an open architecture
    item (PHASE_7B_ARCHITECTURE.md, Slice 13) — so this module cannot derive
    one itself and never invents a default."""


class OrderSpecificationMismatchError(Phase7CCloseReservationError):
    """Raised when a caller-supplied order_type for a safety-authorized
    admission disagrees with the linked hold_safety_authorizations row's own
    order_type — the authorization is the sole authority for which order
    shape it may back."""


class AmbiguousEmergencyExitKindError(Phase7CCloseReservationError):
    """Raised when creating a safety-authorized close reservation for a
    hold_safety_authorizations row whose purpose is 'emergency_exit' (which
    maps to either daily_loss_liquidation or drawdown_liquidation) without
    the caller disambiguating via an explicit reservation_kind. Never
    defaulted — an ordinary caller must state which liquidation kind this
    is."""


class ReleaseReasonNotPermittedError(Phase7CCloseReservationError):
    """Raised when release_close_reservation() is called with a
    release_reason other than 'operator_abandonment' — the only
    application-initiated release reason this API exposes. The remaining
    schema-legal reasons (parent_hold_resolved_authorization_expired,
    authorization_expired_before_dispatch, verified_safety_quantity_became_
    zero, migration_anomaly_quarantined) are always produced by a reciprocal
    database trigger or the Phase 7B migration, never directly by an
    application caller."""


class ReservationPersistenceInvariantError(Phase7CCloseReservationError):
    """Raised when a row this module just wrote inside the current
    transaction cannot be read back by its own primary key, or when a
    database trigger rejects a write despite every precondition this module
    checks having passed — under correct semantics neither should happen;
    this exists so either failure surfaces as a typed exception instead of
    propagating a raw sqlite3.IntegrityError, and so it is never a bare
    `assert` a `python -O` run could strip."""


class InvalidReservationQuantityError(Phase7CCloseReservationError):
    """Raised when a caller-supplied `granted_quantity`/`requested_quantity`
    for a new close reservation is not an exact positive Python `int` —
    zero, negative, `bool`, or any coercible lookalike (`float`, `Decimal`,
    numeric `str`, ...). Always raised before any transaction opens."""


class CloseReservationJournalReadError(Phase7CCloseReservationError):
    """Wraps a raw `sqlite3.Error` raised while reading journaled orders
    (via `execution.journal.list_orders_using_connection`) through the
    caller-owned connection during ordinary close-reservation admission —
    this module's only journal-read error-translation responsibility,
    mirroring `execution.risk_evidence_composer.RiskEvidenceComposer`'s own
    `RiskEvidenceComposerJournalReadError`."""


class IncoherentBrokerEvidenceError(Phase7CCloseReservationError):
    """Raised when `BrokerEvidenceAdapter.acquire()` returns
    `BrokerOnlyEvidence.is_coherent=False` — the bounded double-read retry
    never observed two consecutive identical broker reads before exhausting
    its retries (e.g. a position alternating between flat and a real
    holding on successive reads). The last read is never trusted merely
    because it is the most recent one: a capital-safety quantity decision
    must never be based on evidence the broker itself could not confirm was
    stable. Raised immediately after acquisition, strictly before the
    caller-owned SQLite transaction ever opens — no `BEGIN`, no order row,
    no reservation-state mutation."""


class SellOrderExposureEvidenceInvalidError(Phase7CCloseReservationError):
    """Raised when a broker/journal order's own `quantity` or
    `filled_quantity` fails hardened validation while computing still-live
    SELL exposure: a non-exact numeric runtime type (including `bool`), a
    non-finite (NaN/Infinity) value, a negative value, or `filled_quantity`
    exceeding `quantity`. Live SELL exposure must never be understated by
    silently accepting corrupt evidence; admission is refused outright
    (no order, no mutation) rather than computing a smaller-than-real
    committed quantity from it."""


class CloseReservationExpiredError(Phase7CCloseReservationError):
    """Raised when `close_reservations.expires_at` is at or before the
    caller-supplied canonical evaluation time. Evaluated with `>=`: a
    reservation is already expired exactly at its own `expires_at`
    boundary, never admitted "one instant late" by an off-by-one."""


class EnvelopeEconomicallyExpiredError(Phase7CCloseReservationError):
    """Raised when `trigger_signal_envelopes.economic_expiry_at` is at or
    before the caller-supplied canonical evaluation time — the strategy
    decision this ordinary close reservation is derived from is no longer
    economically valid to act on. Evaluated with `>=`, matching
    CloseReservationExpiredError's own boundary convention."""


class NoBrokerLongHoldingForCloseError(Phase7CCloseReservationError):
    """Raised when the caller-supplied broker-grounded `PortfolioSnapshot`
    shows no positive long holding for the reservation's symbol at all
    (no Position row, a flat/zero position, or a short). An ordinary
    strategy-exit close is EXIT_LONG-only and must never submit a SELL
    against a broker holding that cannot support it — this is a
    deterministic no-op/reject: no order row is ever created."""


class InsufficientClosableQuantityError(Phase7CCloseReservationError):
    """Raised when the reservation's own `remaining_quantity` exceeds the
    broker-grounded long quantity still available to close, after
    subtracting every other RESERVED/CLAIMED close obligation already
    outstanding against the same `position_episode_id`. Never admitted
    partially or rounded — admission is refused outright rather than
    silently submitting a smaller SELL than the reservation records."""


class OrderSpecificationInvalidError(Phase7CCloseReservationError):
    """Raised when a caller-supplied safety-authorized order specification
    (`order_type`/`stop_price`/`limit_price`) fails hardened validation:
    a non-exact runtime type (including `bool`), a non-finite (NaN/Infinity)
    price, a non-positive price, a plain STOP order carrying a spurious
    `limit_price`, or a STOP_LIMIT SELL whose `limit_price` exceeds its own
    `stop_price` (the conventional sell stop-limit relationship: once the
    stop triggers, the limit leg must not be priced above the trigger, or
    it may never fill as price continues falling). Always raised before any
    one-shot safety authorization or consumption evidence is touched."""


class UnsupportedOrderTypeForMarketError(Phase7CCloseReservationError):
    """Raised when a caller-supplied `order_type` is not supported for the
    reservation's symbol's configured `market_type` — e.g. plain STOP for
    crypto (Alpaca crypto supports only stop_limit, never a bare stop)."""


class ParentEntryReservationNotFoundError(Phase7CCloseReservationError):
    """Raised when a pending_entry_partial_close creation or admission
    references a parent_entry_reservation_id with no entry_reservations
    row."""


class ParentEntryReservationNotEligibleError(Phase7CCloseReservationError):
    """Raised when the referenced parent entry_reservations row exists but
    is not eligible to back a pending_entry_partial_close: permanently
    quarantined, not yet claimed (no claimed_client_order_id), or — at
    creation and at fresh (RESERVED) admission — not in the one exact
    eligible live state, PARTIALLY_FILLED. This is a strict allowlist, not
    a denylist: CLAIMED, SUBMITTED, FILLED, RELEASED, UNCONFIRMED, and
    CANCELLATION_PENDING are all equally ineligible. A parent that has
    since reached FILLED (fully filled, no longer genuinely partial) must
    never back a *new* pending_entry_partial_close claim — that belongs to
    the ordinary strategy_exit path — and this is re-checked fresh, from a
    live re-read, every time a RESERVED reservation is admitted, not only
    once at creation. A RELEASED parent has nothing to close. An
    already-CLAIMED close reservation's own replay never re-runs this
    check: its own SELL order already exists, and the parent's later,
    benign progression (e.g. finishing its own fill) must not retroactively
    invalidate it."""


class ParentEntryReservationMismatchError(Phase7CCloseReservationError):
    """Raised when the parent entry_reservations row's own strategy_id or
    symbol disagrees with the pending_entry_partial_close request/
    reservation it is supposed to back."""


class ParentEntryEnvelopeNotFoundError(Phase7CCloseReservationError):
    """Raised when no trigger_signal_envelopes row exists for the parent
    entry reservation's own trigger_key — the sole identity source a
    pending_entry_partial_close's derived SELL client_order_id is bound
    to."""


class ParentEntryEnvelopeMismatchError(Phase7CCloseReservationError):
    """Raised when the parent entry reservation's own trigger_signal_
    envelopes row exists but its strategy_id/symbol disagree with the
    parent entry reservation's own — corrupt persisted evidence."""


class ParentEntryEnvelopeActionMismatchError(Phase7CCloseReservationError):
    """Raised when the parent entry reservation's own signal envelope is
    not exactly ``enter_long``. A pending_entry_partial_close's identity is
    always derived from the entry decision that opened the position being
    partially closed; any other action is corrupt or mismatched evidence."""


class ParentEntryReservationEpisodeNotLinkedError(Phase7CCloseReservationError):
    """Raised when the parent entry reservation's own position_episode_id
    is NULL — no position_episodes row has yet been opened for it (episode
    opening on partial fill is a separate, not-yet-implemented production
    writer; see phase7b_close_reservation_store module docstring). A
    pending_entry_partial_close's own position_episode_id is always derived
    from the parent, never caller-supplied, so it cannot be created until
    that link exists."""


class ParentEntryOrderNotFoundError(Phase7CCloseReservationError):
    """Raised when the parent entry reservation's own claimed_client_order_id
    is not present in the freshly acquired, broker/journal-merged
    nonterminal-order evidence — the order is already fully terminal (or
    otherwise unobservable), so there is no live partial-fill evidence left
    to derive a safely closable quantity from."""


class ParentEntryOrderMismatchError(Phase7CCloseReservationError):
    """Raised when the parent entry reservation's own claimed order is found
    in nonterminal-order evidence but its side or symbol disagrees with the
    parent entry reservation's own — corrupt persisted/broker evidence,
    never silently trusted."""


class ParentOrderEvidenceInvalidError(Phase7CCloseReservationError):
    """Raised when the parent entry reservation's own claimed order's
    `quantity`/`filled_quantity` fails the same hardened validation
    SellOrderExposureEvidenceInvalidError applies to SELL exposure: a
    non-exact numeric runtime type (including `bool`), a non-finite
    (NaN/Infinity) value, a negative value, or `filled_quantity` exceeding
    `quantity`. Never silently accepted as a smaller-than-real fill."""


class ZeroFillError(Phase7CCloseReservationError):
    """Raised when the parent entry reservation's own claimed order shows
    zero (or non-positive, after conservative floor-rounding) filled
    quantity — there is nothing yet to close. Never admitted as a
    deterministic no-op order; no reservation is created."""


class ParentFillFullyReservedError(Phase7CCloseReservationError):
    """Raised when the parent entry reservation's own filled quantity is
    positive, but every unit of it is already claimed by other active
    (RESERVED/CLAIMED) pending_entry_partial_close reservations against the
    same parent — nothing remains to back a new request."""


class NoClosableQuantityForPendingEntryPartialCloseError(Phase7CCloseReservationError):
    """Raised when the computed maximum safely closable quantity for a
    pending_entry_partial_close request — the lesser of (a) broker-held
    long quantity for the symbol minus every other already-committed SELL
    obligation, and (b) the parent's own verified filled quantity minus
    every other active pending_entry_partial_close reservation already
    claimed against that same parent — is not strictly positive. Never
    admitted partially or rounded; no reservation is created and no
    existing reservation's remaining_quantity is treated as satisfied."""


class ProtectiveSupersessionEvidenceError(Phase7CCloseReservationError):
    """Raised by the underscore-private Task 5C2 protective-exit
    supersession composition seam
    (`_prepare_protective_exit_supersession_on_connection` and its own
    `_authenticate_protective_supersession_evidence` primitive) when it
    cannot independently prove, from the caller-owned connection alone,
    the exact real Phase 7C relationship graph a proposed handoff claims:
    a SUBMITTED protective close reservation, its ACTIVE protective stop,
    the parent entry's CONVERTED contingent protective authorization and
    resolved OTO child, the OPEN position episode, and the parent entry
    reservation itself, all mutually bound on strategy/symbol/episode/
    parent/scale/quantity/price identity. Never raised by any public
    Phase7BCloseReservationStore method, and never satisfied merely
    because a caller (even ProtectiveExitHandoffStore's own prelude)
    already checked -- this seam always re-proves it from `conn` itself."""


class CloseReservationReleaseConflictError(Phase7CCloseReservationError):
    """Raised when `release_close_reservation()` is replayed against a
    close_reservation already RELEASED (or otherwise terminal) under a
    conflicting shape — a different `release_reason`, or a state release
    could never have produced — rather than being silently treated as the
    same idempotent request. An exact-shape replay of an already-RELEASED
    row with the same `operator_abandonment` reason is a no-op success, not
    this error."""
