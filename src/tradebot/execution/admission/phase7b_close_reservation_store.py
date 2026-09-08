"""Phase7BCloseReservationStore: Phase 7C's close-reservation and
protective-stop lifecycle.

Turns the already-approved v5.28 close_reservations/hold_safety_authorizations/
safety_consumption_evidence schema mechanics (PHASE_7B_ARCHITECTURE.md,
"Close-reservation admission") into real production behavior, for exactly the
two named flows: ordinary strategy-exit closes and safety-authorized
protective-stop (and other safety-authorized) closes. Unlike entry
reservations — whose *creation* is already Phase 7A's
`AdmissionStore.t1_decision_and_initial_reservation` job, with this codebase's
Phase 7B layer only reconciling admission — no production writer of
close_reservations exists yet anywhere in this repository, so this module owns
both creation and admission for close reservations, mirroring
`phase7b_entry_reservation_store.py`'s conventions throughout (typed
exceptions, one `Phase7BUnitOfWork` transaction per public operation,
database triggers as sole enforcement authority, no parallel Python-side
CHECK-constraint reimplementation).

client_order_id is never caller-supplied for the ordinary path — it is
deterministically derived from the reservation's own persisted
`trigger_signal_envelopes` decision evidence via the existing, live-Alpaca-
verified `execution.idempotency.generate_client_order_id`, exactly as
`Phase7BEntryReservationStore` already does for entries, with `OrderSide.SELL`
in place of `OrderSide.BUY`. For the safety-authorized path, the identity is
not derived here at all: `hold_safety_authorizations.expected_client_order_id`
is already fixed at authorization-creation time (outside this module's
scope), and this store only copies it onto the linked close reservation,
exactly as `trg_close_reservation_expected_client_order_id_assignment`'s
`safety_authorization_v1` branch requires.

Ordinary strategy-exit admission always submits a plain MARKET order — a
close reservation carries no price column at all (unlike entry_reservations'
own `max_limit_price`), so there is no persisted price authority to resolve a
limit order against, and an immediate exit is the honest, uncomplicated
default. `time_in_force` is resolved from the committed `config/settings.yaml`
market_type ("day" for equity, "gtc" for crypto — Alpaca crypto rejects "day",
PROJECT.md §11), mirroring `_resolve_execution_terms`'s precedent but covering
both currently-configured market types since a market order needs no
per-market-type order_type branching the way entry's limit-day mapping did.

**Carried-forward architecture gap — safety-authorized order pricing and
consumption-evidence computation.** Neither `hold_safety_authorizations` nor
`close_reservations` carries a protective stop's actual trigger price (no
ATR/stop-distance authority exists yet, per PHASE_7B_ARCHITECTURE.md's Slice
13 carry-forward), so `admit_safety_authorized_close_reservation` requires the
caller to supply `order_type`/`stop_price`/`limit_price` explicitly — this
module never invents one. Separately, no production component in this
repository yet computes `safety_consumption_evidence` (that requires a live
competing-obligations/protective-coverage/safely-closable-quantity analysis
against a real exposure ledger — squarely future `RiskContextService`
territory, not a close-reservation-lifecycle concern). This module therefore
only *consumes* an already-produced, already-VERIFIED
`safety_consumption_evidence` row at claim time; it never produces one. A
caller attempting to claim a safety-authorized reservation before any such
evidence exists gets a typed `ConsumptionEvidenceNotFoundError`, not a
silently-invented bypass. Likewise, nothing in this module creates
`trigger_integrity_holds` or `hold_safety_authorizations` rows — those remain
the future risk-evaluation-attempt/evidence lifecycle's job; this module's
safety-authorized creation operation requires one to already exist and be
AUTHORIZED.

Position-episode linkage: both creation operations require the referenced
`position_episodes` row to already exist, be `OPEN`, and agree with the
reservation's own `strategy_id`/`symbol` — checked at the application layer
before any mutation, mirroring `trg_safety_authorization_creation_relationships`'s
own episode-openness requirement (which the DB already enforces for the
safety-authorized path at the hold_safety_authorizations layer) and this
module's own precondition for the ordinary strategy-exit path (which the
schema does not otherwise constrain at all, since `trg_close_reservation_
insert_shape` never references `position_episodes`).

Release: `release_close_reservation()` exposes only the one release_reason a
direct application caller may ever supply — `operator_abandonment`. Every
other schema-legal RESERVED->RELEASED reason
(`parent_hold_resolved_authorization_expired`,
`authorization_expired_before_dispatch`, `verified_safety_quantity_became_
zero`, `migration_anomaly_quarantined`) is always produced by a reciprocal
database trigger or the Phase 7B migration, never directly by this API.
"""

from __future__ import annotations

import math
import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from tradebot.core.config import DEFAULT_CONFIG_DIR, load_settings
from tradebot.core.models import Order, OrderSide, OrderType, SignalAction
from tradebot.core.portfolio_snapshot import (
    BrokerOnlyEvidence,
    PortfolioSnapshot,
    merge_broker_and_journal_evidence,
)
from tradebot.core.scaled_decimal import (
    RoundingDirection,
    floor_quantity,
    from_scaled_int,
    to_scaled_int,
)
from tradebot.execution.admission.phase7b_close_reservation_models import (
    AmbiguousEmergencyExitKindError,
    CloseReservationBasisMismatchError,
    CloseReservationBlockedByHoldError,
    CloseReservationExpiredError,
    CloseReservationJournalReadError,
    CloseReservationKindMismatchError,
    CloseReservationNotFoundError,
    CloseReservationRecord,
    CloseReservationReleaseConflictError,
    CloseReservationSignalActionMismatchError,
    ConsumptionEvidenceNotEligibleError,
    ConsumptionEvidenceNotFoundError,
    EnvelopeEconomicallyExpiredError,
    EnvelopeEvidenceInvalidError,
    EnvelopeMismatchError,
    EnvelopeNotFoundError,
    IdentityConflictError,
    IncoherentBrokerEvidenceError,
    InsufficientClosableQuantityError,
    InvalidCloseReservationStateError,
    InvalidReservationQuantityError,
    NoBrokerLongHoldingForCloseError,
    NoClosableQuantityForPendingEntryPartialCloseError,
    OrderJournalConflictError,
    OrderSpecificationInvalidError,
    OrderSpecificationMismatchError,
    OrderSpecificationRequiredError,
    ParentEntryEnvelopeActionMismatchError,
    ParentEntryEnvelopeMismatchError,
    ParentEntryEnvelopeNotFoundError,
    ParentEntryOrderMismatchError,
    ParentEntryOrderNotFoundError,
    ParentEntryReservationEpisodeNotLinkedError,
    ParentEntryReservationMismatchError,
    ParentEntryReservationNotEligibleError,
    ParentEntryReservationNotFoundError,
    ParentFillFullyReservedError,
    ParentOrderEvidenceInvalidError,
    PositionEpisodeMismatchError,
    PositionEpisodeNotFoundError,
    PositionEpisodeNotOpenError,
    PreexistingOrderBypassedAdmissionError,
    PreexistingOrderConflictError,
    ProtectiveSupersessionEvidenceError,
    ReleaseReasonNotPermittedError,
    ReservationPersistenceInvariantError,
    SafetyAuthorizationExpiredAtEvaluationError,
    SafetyAuthorizationNotEligibleError,
    SafetyAuthorizationNotFoundError,
    SellOrderExposureEvidenceInvalidError,
    UnsupportedMarketTypeForCloseAdmissionError,
    UnsupportedOrderTypeForMarketError,
    ZeroFillError,
)
from tradebot.execution.admission.phase7b_schema import new_id, now_epoch_us
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork
from tradebot.execution.broker_evidence_adapter import (
    DEFAULT_MAX_SNAPSHOT_RETRIES,
    BrokerEvidenceAdapter,
    BrokerEvidenceSource,
)
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.execution.journal import list_orders_using_connection

# trg_close_reservation_claim_gate's exact ordinary-path RAISE(ABORT, ...)
# message fragment (phase7b_schema.TRIGGER_DDL) — the sole authority for
# ordinary hold enforcement; no earlier precheck exists, mirroring
# phase7b_entry_reservation_store's own precedent.
_ORDINARY_HOLD_BLOCK_MESSAGE_FRAGMENT = "ordinary close reservation blocked"

_ADMITTABLE_STATES = frozenset({"RESERVED", "CLAIMED"})
_ONLY_RELEASE_REASON = "operator_abandonment"

# entry_reservations.state values a parent entry reservation may be in for a
# pending_entry_partial_close to be *created* against it — claimed (an order
# exists) and not yet terminal. FILLED belongs to the ordinary strategy_exit
# path (the entry is done); RESERVED has no order yet at all.
_ELIGIBLE_PENDING_PARENT_STATES = frozenset({"PARTIALLY_FILLED"})

# Fresh creation and RESERVED admission require an exact live
# PARTIALLY_FILLED parent. A CLAIMED replay may outlive later parent
# progression because the child SELL order already exists; its immutable
# parent/episode binding is still verified before replay succeeds.

# Order_type is fixed at 'market' for every ordinary strategy-exit close —
# see module docstring — so only time_in_force varies by market_type.
_MARKET_TYPE_TIME_IN_FORCE: dict[str, str] = {
    "equity": "day",
    "crypto": "gtc",
}

_PURPOSE_TO_KINDS: dict[str, frozenset[str]] = {
    "protective_stop_restoration": frozenset({"protective_stop"}),
    "emergency_exit": frozenset({"daily_loss_liquidation", "drawdown_liquidation"}),
}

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

# Alpaca crypto has no plain STOP order type (module docstring precedent,
# core.models.OrderType docstring) — only stop_limit. Equity has no such
# restriction among the order types this module ever admits.
_CRYPTO_UNSUPPORTED_SAFETY_ORDER_TYPES = frozenset({OrderType.STOP})

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _require_utc(name: str, value: datetime) -> None:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be a timezone-aware UTC datetime, got {value!r}")


def _datetime_to_epoch_us(value: datetime) -> int:
    delta = value - _EPOCH
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _merge_journal_evidence(
    conn: sqlite3.Connection, broker_evidence: BrokerOnlyEvidence
) -> PortfolioSnapshot:
    """The second half of the one production admission-time acquisition path
    (CRITICAL 1): `broker_evidence` must already have been acquired via
    `BrokerEvidenceAdapter.acquire()` *before* the caller-owned SQLite
    transaction this `conn` belongs to was opened — see
    `admit_ordinary_close_reservation`'s docstring. This function only reads
    journal evidence through that same already-open transaction
    (`list_orders_using_connection`) and combines it with the broker
    evidence via the same pure `merge_broker_and_journal_evidence` authority
    `execution.risk_evidence_composer.RiskEvidenceComposer` uses. There is no
    public parameter anywhere in this module through which a caller can hand
    in a `PortfolioSnapshot` (or any other DTO) as a substitute for this
    acquisition — the only way to influence what this call sees is to
    control what the configured `BrokerInterface`/journal actually report,
    which is the whole point: coherence proofs on a caller-supplied DTO can
    never establish provenance, only self-consistency."""
    try:
        journal_orders = list_orders_using_connection(conn)
    except sqlite3.Error as exc:
        raise CloseReservationJournalReadError(
            "journal read failed while acquiring closable-quantity evidence"
        ) from exc
    return merge_broker_and_journal_evidence(broker_evidence, journal_orders)


def _broker_long_quantity_scaled(
    portfolio_snapshot: PortfolioSnapshot, symbol: str, quantity_scale: int
) -> int:
    """The broker-grounded long quantity for `symbol`, floored to
    `quantity_scale`. A missing Position row (flat) or a non-positive
    quantity (short — `Position.quantity` may be negative, core.models.
    Position docstring) both resolve to exactly zero: neither can back an
    EXIT_LONG close."""
    position = next((p for p in portfolio_snapshot.positions if p.symbol == symbol), None)
    if position is None:
        return 0
    quantity_decimal = Decimal(str(position.quantity))
    if quantity_decimal <= 0:
        return 0
    return floor_quantity(quantity_decimal, quantity_scale)


def _order_field_to_conservative_scaled_int(
    client_order_id: str,
    field_name: str,
    value: object,
    quantity_scale: int,
    direction: RoundingDirection,
    error_cls: type[Exception] = SellOrderExposureEvidenceInvalidError,
) -> int:
    """Converts one order's own `quantity`/`filled_quantity` field to a
    scaled integer via `to_scaled_int` alone — which builds its result
    directly from the Decimal's own `(sign, digits, exponent)` tuple, never
    through a context-consulting arithmetic operation (`core.scaled_decimal`
    module docstring) — so this conversion is exact and reproducible
    regardless of the ambient Decimal context's precision, rounding mode,
    or trap configuration. Never performs a Decimal `+`/`-` on the raw
    field: that is exactly the operation a hostile low-precision context
    (e.g. `prec=1`) can silently round, understating real exposure. Rejects
    a non-exact numeric runtime type (including `bool`), a non-finite
    (NaN/Infinity) value, and a negative value before any conversion.
    `error_cls` lets callers outside the SELL-exposure computation (e.g. a
    parent entry reservation's own BUY order) raise their own typed
    exception through the exact same hardened conversion, rather than a
    generically-named SELL one."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise error_cls(
            f"order {client_order_id!r}'s {field_name} must be an exact int or float, "
            f"got {value!r}"
        )
    decimal_value = Decimal(str(value))
    if not decimal_value.is_finite():
        raise error_cls(f"order {client_order_id!r}'s {field_name} must be finite, got {value!r}")
    if decimal_value < 0:
        raise error_cls(
            f"order {client_order_id!r}'s {field_name} must not be negative, got {value!r}"
        )
    return to_scaled_int(decimal_value, quantity_scale, direction)


def _live_sell_order_exposure_scaled(
    portfolio_snapshot: PortfolioSnapshot,
    *,
    symbol: str,
    quantity_scale: int,
    exclude_client_order_ids: frozenset[str],
) -> int:
    """Conservative still-live SELL exposure for `symbol` from
    `portfolio_snapshot.nonterminal_orders` — the already-merged,
    already-de-duplicated-by-client_order_id broker-open-orders +
    journal-only-nonterminal-orders view `merge_broker_and_journal_evidence`
    produces (a mirrored broker+journal row at the same client_order_id
    counts once; a cancellation-pending order is `OrderStatus.PENDING_CANCEL`
    — non-terminal, per `core.models.OrderStatus.is_terminal` — and is
    therefore always included here, fail-closed, until it is genuinely
    terminal). `exclude_client_order_ids` removes every order that already
    backs an active close_reservations row counted separately by the
    caller, so a CLAIMED reservation and its own backing order are never
    double counted.

    Each order's own `quantity` and `filled_quantity` are independently
    converted to scaled integers — `quantity` rounded CEIL (never
    understate the order's own gross size), `filled_quantity` rounded FLOOR
    (never overstate how much has already filled, which would understate
    the live remainder) — *before* any subtraction or accumulation, and
    every subsequent step is exact Python `int` arithmetic. No Decimal `+`
    or `-` is ever performed on a raw order field: under a hostile
    low-precision ambient Decimal context, `Decimal('0.6') + Decimal('0.6')`
    can itself round to `Decimal('1')` before this function ever reaches
    `to_scaled_int`, silently understating real exposure — converting each
    field independently first, then summing only already-integer results,
    closes that gap entirely."""
    total = 0
    for order in portfolio_snapshot.nonterminal_orders:
        if order.symbol != symbol or order.side != OrderSide.SELL:
            continue
        if order.client_order_id in exclude_client_order_ids:
            continue
        quantity_scaled = _order_field_to_conservative_scaled_int(
            order.client_order_id,
            "quantity",
            order.quantity,
            quantity_scale,
            RoundingDirection.CEIL,
        )
        filled_scaled = _order_field_to_conservative_scaled_int(
            order.client_order_id,
            "filled_quantity",
            order.filled_quantity,
            quantity_scale,
            RoundingDirection.FLOOR,
        )
        if filled_scaled > quantity_scaled:
            raise SellOrderExposureEvidenceInvalidError(
                f"order {order.client_order_id!r} has filled_quantity "
                f"{order.filled_quantity!r} exceeding its own quantity {order.quantity!r}"
            )
        remaining_scaled = quantity_scaled - filled_scaled
        if remaining_scaled > 0:
            total += remaining_scaled
    return total


def _symbol_wide_committed_sell_quantity_scaled(
    conn: sqlite3.Connection,
    portfolio_snapshot: PortfolioSnapshot,
    *,
    symbol: str,
    quantity_scale: int,
    exclude_close_reservation_id: str,
    extra_exclude_client_order_id: str | None = None,
) -> int:
    """CRITICAL 2's conservative, de-duplicated, symbol-wide (not merely
    same-episode) closable-quantity authority: the total SELL exposure
    already committed against `symbol`'s broker-grounded long holding,
    before admitting `exclude_close_reservation_id`'s own SELL. Combines,
    with no double counting:

    - every other active (RESERVED/CLAIMED) close_reservations row for this
      *symbol* — across every position_episode_id, not just the reservation
      being admitted's own episode — read in the same caller-owned
      transaction this admission call itself runs in, so a concurrent close
      obligation already committed inside this same transaction's view is
      always accounted for;
    - every still-live SELL order for this symbol from
      `portfolio_snapshot.nonterminal_orders` (broker open orders, journal-
      only nonterminal orders, and cancellation-pending orders alike — see
      `_live_sell_order_exposure_scaled`), excluding any order that already
      backs one of the close_reservations rows just summed (its
      `claimed_client_order_id`), so a CLAIMED reservation and its own
      backing order are never double counted.

    A close_reservations row found at a disagreeing quantity_scale for the
    same symbol is corrupt persisted data — a genuine capital-safety
    ambiguity this module cannot silently resolve by summing anyway — and
    fails closed via `ReservationPersistenceInvariantError` rather than
    admitting anything.

    `extra_exclude_client_order_id` is the one narrow, already-authenticated
    addition Task 5C2's protective-exit handoff seam uses: the exact
    protective target order it has independently proven is being
    superseded, excluded from live SELL exposure the same way a CLAIMED
    reservation's own backing order already is. Never a caller-supplied
    list, and never reachable through any public method.
    """
    reservation_rows = conn.execute(
        "SELECT close_reservation_id, remaining_quantity, quantity_scale, claimed_client_order_id, "
        "state FROM close_reservations WHERE symbol = ? AND close_reservation_id != ? "
        "AND state IN ('RESERVED', 'CLAIMED')",
        (symbol, exclude_close_reservation_id),
    ).fetchall()

    reservation_total = 0
    backing_client_order_ids: set[str] = set()
    for row in reservation_rows:
        if row["quantity_scale"] != quantity_scale:
            raise ReservationPersistenceInvariantError(
                f"close_reservations for symbol {symbol!r} disagree on quantity_scale: found "
                f"{row['quantity_scale']!r} on {row['close_reservation_id']!r}, expected "
                f"{quantity_scale!r}"
            )
        if row["state"] == "CLAIMED" and row["claimed_client_order_id"] is None:
            raise ReservationPersistenceInvariantError(
                f"close_reservation {row['close_reservation_id']!r} is CLAIMED but has no "
                "claimed_client_order_id — corrupt persisted state, refusing to compute "
                "closable quantity from it"
            )
        reservation_total += row["remaining_quantity"]
        if row["claimed_client_order_id"] is not None:
            backing_client_order_ids.add(row["claimed_client_order_id"])

    exclude_client_order_ids = frozenset(backing_client_order_ids)
    if extra_exclude_client_order_id is not None:
        exclude_client_order_ids = exclude_client_order_ids | {extra_exclude_client_order_id}
    order_total = _live_sell_order_exposure_scaled(
        portfolio_snapshot,
        symbol=symbol,
        quantity_scale=quantity_scale,
        exclude_client_order_ids=exclude_client_order_ids,
    )
    return reservation_total + order_total


def _parent_fill_and_available_scaled(
    conn: sqlite3.Connection,
    portfolio_snapshot: PortfolioSnapshot,
    parent_row: sqlite3.Row,
    *,
    exclude_close_reservation_id: str,
) -> tuple[int, int]:
    """The pending_entry_partial_close-specific half of CRITICAL 2's dual
    cap: the parent entry reservation's own verified filled quantity
    (conservatively floor-rounded, from the same broker/journal-merged
    nonterminal-order evidence `_live_sell_order_exposure_scaled` already
    trusts for SELL exposure), and the quantity of it still available after
    subtracting every other active (RESERVED/CLAIMED)
    pending_entry_partial_close reservation already claimed against this
    same parent. Never the parent's own persisted `entry_reservations.
    filled_quantity` column — no production writer updates that column yet,
    so the only trustworthy fill evidence is the parent's own claimed order
    as freshly observed at the broker (preferred) or journal (fallback),
    exactly mirroring how every other quantity decision in this module is
    grounded. Returns `(filled_quantity_scaled, available_scaled)`;
    `available_scaled` may be zero or negative, left for the caller to
    reject with a precise, purpose-specific exception."""
    client_order_id = parent_row["claimed_client_order_id"]
    order = next(
        (o for o in portfolio_snapshot.nonterminal_orders if o.client_order_id == client_order_id),
        None,
    )
    if order is None:
        raise ParentEntryOrderNotFoundError(
            f"parent entry_reservation {parent_row['entry_reservation_id']!r}'s claimed order "
            f"{client_order_id!r} is not present in the freshly acquired broker/journal "
            "nonterminal-order evidence — it may already be fully terminal"
        )
    if order.side != OrderSide.BUY or order.symbol != parent_row["symbol"]:
        raise ParentEntryOrderMismatchError(
            f"parent entry_reservation {parent_row['entry_reservation_id']!r}'s claimed order "
            f"{client_order_id!r} has side/symbol ({order.side.value!r}, {order.symbol!r}) "
            f"disagreeing with the parent's own (buy, {parent_row['symbol']!r})"
        )

    quantity_scale = parent_row["quantity_scale"]
    quantity_scaled = _order_field_to_conservative_scaled_int(
        client_order_id,
        "quantity",
        order.quantity,
        quantity_scale,
        RoundingDirection.CEIL,
        ParentOrderEvidenceInvalidError,
    )
    filled_scaled = _order_field_to_conservative_scaled_int(
        client_order_id,
        "filled_quantity",
        order.filled_quantity,
        quantity_scale,
        RoundingDirection.FLOOR,
        ParentOrderEvidenceInvalidError,
    )
    if filled_scaled > quantity_scaled:
        raise ParentOrderEvidenceInvalidError(
            f"parent entry_reservation {parent_row['entry_reservation_id']!r}'s claimed order "
            f"{client_order_id!r} has filled_quantity {order.filled_quantity!r} exceeding its "
            f"own quantity {order.quantity!r}"
        )
    if filled_scaled <= 0:
        raise ZeroFillError(
            f"parent entry_reservation {parent_row['entry_reservation_id']!r}'s claimed order "
            f"{client_order_id!r} shows no positive filled quantity — nothing to close"
        )

    other_reserved_row = conn.execute(
        "SELECT COALESCE(SUM(remaining_quantity), 0) FROM close_reservations "
        "WHERE parent_entry_reservation_id = ? AND close_reservation_id != ? "
        "AND state IN ('RESERVED', 'CLAIMED')",
        (parent_row["entry_reservation_id"], exclude_close_reservation_id),
    ).fetchone()
    other_reserved = other_reserved_row[0]
    available_scaled = filled_scaled - other_reserved
    if available_scaled < 0:
        raise ReservationPersistenceInvariantError(
            f"parent entry_reservation {parent_row['entry_reservation_id']!r} has "
            f"{other_reserved!r} scaled units already reserved by other active "
            f"pending_entry_partial_close reservations, exceeding its own freshly observed "
            f"filled quantity {filled_scaled!r} — corrupt persisted state, refusing to compute "
            "closable quantity from it"
        )
    return filled_scaled, available_scaled


def _parse_utc_timestamp(field_label: str, raw_value: str | None) -> datetime:
    """Parses a persisted ISO-8601 text column as a timezone-aware UTC
    timestamp. Never lets a raw ValueError/TypeError escape from malformed,
    missing, naive, or non-UTC-offset persisted evidence."""
    try:
        parsed = datetime.fromisoformat(raw_value)
    except (ValueError, TypeError) as exc:
        raise EnvelopeEvidenceInvalidError(
            f"{field_label} {raw_value!r} could not be parsed as an ISO-8601 timestamp"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise EnvelopeEvidenceInvalidError(
            f"{field_label} {raw_value!r} must be a timezone-aware UTC timestamp"
        )
    return parsed


def _build_safety_canonical_identity(
    strategy_id: str, symbol: str, safety_authorization_id: str
) -> str:
    """Deterministic, ambient-clock-free canonical identity string for a
    safety-authorized order — bound only to persisted authorization
    identity, never to `datetime.now()`. Distinct from
    `build_canonical_identity` (the ordinary strategy-signal-decision-time
    scheme): a safety authorization's `expected_client_order_id` is already
    fixed at authorization-creation time outside this module's scope (module
    docstring), and no `decision_time` evidence is guaranteed to exist for
    every hold-triggering trigger_key (e.g. a protective_stop_breach trigger
    carries no trigger_signal_envelopes row at all)."""
    return "|".join(
        [strategy_id, symbol, OrderSide.SELL.value, "safety_authorization", safety_authorization_id]
    )


_NUMERIC_PRICE_TYPES = (int, float)


def _require_exact_positive_quantity(field_label: str, value: object) -> int:
    """Strictly rejects zero, `bool`, negative, or any coercible non-`int`
    quantity (`float`, `Decimal`, numeric `str`, ...) before any transaction
    opens — a caller-created reservation's quantity must be an exact,
    positive Python `int`, never a lookalike this module would otherwise
    silently accept into a persisted reservation."""
    if isinstance(value, bool) or type(value) is not int:
        raise InvalidReservationQuantityError(f"{field_label} must be an exact int, got {value!r}")
    if value <= 0:
        raise InvalidReservationQuantityError(f"{field_label} must be positive, got {value!r}")
    return value


def _require_valid_price(field_label: str, value: object) -> float:
    """Hardened price validation: exact numeric runtime type (rejecting
    `bool`, `str`, `Decimal`, and any other lookalike), finite (rejecting
    NaN/Infinity), and strictly positive. Returns the value coerced to
    `float` only after every check has passed."""
    if isinstance(value, bool) or not isinstance(value, _NUMERIC_PRICE_TYPES):
        raise OrderSpecificationInvalidError(
            f"{field_label} must be an exact int or float, got {value!r}"
        )
    numeric = float(value)
    if not math.isfinite(numeric):
        raise OrderSpecificationInvalidError(f"{field_label} must be finite, got {value!r}")
    if numeric <= 0:
        raise OrderSpecificationInvalidError(f"{field_label} must be positive, got {value!r}")
    return numeric


def _validate_safety_order_specification(
    *, order_type: OrderType, stop_price: object, limit_price: object
) -> tuple[float, float | None]:
    """Complete, hardened validation of a safety-authorized order
    specification, run to completion before any one-shot authorization or
    consumption evidence is touched (CRITICAL 2). Returns the validated
    `(stop_price, limit_price)` pair as exact floats.

    Deliberately does not construct a `core.models.Order` here: `Order`
    itself does not reject non-finite (NaN/Infinity) or `bool`-typed
    prices (module docstring gap, out of this remediation's narrow scope),
    and has no notion of the sell stop-limit price relationship or
    market-type order-type support this admission needs — both of which
    this function checks directly instead. The final validated
    `(order_type, stop_price, limit_price)` still flows into the real
    `orders` row this module writes, which is itself governed by the
    schema's own CHECK constraints, the closest approximation to a
    canonical order authority this table has."""
    if type(order_type) is not OrderType or order_type not in (
        OrderType.STOP,
        OrderType.STOP_LIMIT,
    ):
        raise OrderSpecificationRequiredError(
            f"order_type must be exactly OrderType.STOP or OrderType.STOP_LIMIT for a "
            f"safety-authorized close admission, got {order_type!r}"
        )
    if stop_price is None:
        raise OrderSpecificationRequiredError(
            "stop_price is required for a safety-authorized close admission"
        )
    validated_stop_price = _require_valid_price("stop_price", stop_price)

    if order_type == OrderType.STOP:
        if limit_price is not None:
            raise OrderSpecificationInvalidError(
                "limit_price must not be supplied when order_type is 'stop'"
            )
        return validated_stop_price, None

    if limit_price is None:
        raise OrderSpecificationRequiredError(
            "limit_price is required when order_type is 'stop_limit'"
        )
    validated_limit_price = _require_valid_price("limit_price", limit_price)
    if validated_limit_price > validated_stop_price:
        raise OrderSpecificationInvalidError(
            "a sell stop_limit's limit_price must not exceed its own stop_price "
            f"(got limit_price={validated_limit_price!r} > stop_price={validated_stop_price!r})"
        )
    return validated_stop_price, validated_limit_price


def _row_to_record(row: sqlite3.Row) -> CloseReservationRecord:
    return CloseReservationRecord(
        close_reservation_id=row["close_reservation_id"],
        trigger_key=row["trigger_key"],
        position_episode_id=row["position_episode_id"],
        parent_entry_reservation_id=row["parent_entry_reservation_id"],
        reservation_kind=row["reservation_kind"],
        strategy_id=row["strategy_id"],
        symbol=row["symbol"],
        state=row["state"],
        requested_quantity=row["requested_quantity"],
        granted_quantity=row["granted_quantity"],
        remaining_quantity=row["remaining_quantity"],
        released_quantity=row["released_quantity"],
        safety_authorization_id=row["safety_authorization_id"],
        consumption_evidence_id=row["consumption_evidence_id"],
        expected_client_order_id=row["expected_client_order_id"],
        claimed_client_order_id=row["claimed_client_order_id"],
        client_order_id_scheme=row["client_order_id_scheme"],
        client_order_id_scheme_version=row["client_order_id_scheme_version"],
        identity_source_type=row["identity_source_type"],
        identity_source_id=row["identity_source_id"],
        released_at=row["released_at"],
        release_reason=row["release_reason"],
        validation_revision=row["validation_revision"],
        supersedes_close_reservation_id=row["supersedes_close_reservation_id"],
    )


def _require_pending_parent_child_binding(
    conn: sqlite3.Connection,
    reservation_row: sqlite3.Row,
    parent_row: sqlite3.Row,
    *,
    require_live_parent: bool,
) -> sqlite3.Row:
    """Fail closed unless a pending close remains bound to its exact live parent."""
    parent_id = parent_row["entry_reservation_id"]
    close_id = reservation_row["close_reservation_id"]
    if require_live_parent and (
        parent_row["permanently_quarantined_at"] is not None
        or parent_row["state"] not in _ELIGIBLE_PENDING_PARENT_STATES
        or parent_row["claimed_client_order_id"] is None
    ):
        raise ParentEntryReservationNotEligibleError(
            f"parent entry_reservation {parent_id!r} is not an eligible live partially-filled "
            f"parent for close_reservation {close_id!r} (state={parent_row['state']!r}, "
            f"permanently_quarantined_at={parent_row['permanently_quarantined_at']!r}, "
            f"claimed_client_order_id={parent_row['claimed_client_order_id']!r})"
        )

    binding_mismatches = {
        field: (reservation_row[field], parent_row[parent_field])
        for field, parent_field in (
            ("parent_entry_reservation_id", "entry_reservation_id"),
            ("position_episode_id", "position_episode_id"),
            ("strategy_id", "strategy_id"),
            ("symbol", "symbol"),
            ("quantity_scale", "quantity_scale"),
            ("price_scale", "price_scale"),
        )
        if reservation_row[field] != parent_row[parent_field]
    }
    if binding_mismatches:
        raise ParentEntryReservationMismatchError(
            f"pending close_reservation {close_id!r} disagrees with parent "
            f"entry_reservation {parent_id!r}: {binding_mismatches!r}"
        )

    quantity_fields = (
        reservation_row["requested_quantity"],
        reservation_row["granted_quantity"],
        reservation_row["filled_quantity"],
        reservation_row["remaining_quantity"],
        reservation_row["released_quantity"],
    )
    if any(type(value) is not int for value in quantity_fields) or not (
        reservation_row["requested_quantity"] > 0
        and reservation_row["requested_quantity"] == reservation_row["granted_quantity"]
        and reservation_row["filled_quantity"] == 0
        and reservation_row["remaining_quantity"] == reservation_row["granted_quantity"]
        and reservation_row["released_quantity"] == 0
    ):
        raise ReservationPersistenceInvariantError(
            f"pending close_reservation {close_id!r} has a noncanonical economic/lifecycle "
            "quantity basis"
        )

    episode_id = parent_row["position_episode_id"]
    if episode_id is None:
        raise ParentEntryReservationEpisodeNotLinkedError(
            f"parent entry_reservation {parent_id!r} has no linked position_episode_id"
        )
    episode_row = conn.execute(
        "SELECT * FROM position_episodes WHERE position_episode_id = ?", (episode_id,)
    ).fetchone()
    if episode_row is None:
        raise PositionEpisodeNotFoundError(f"no position_episodes row for {episode_id!r}")
    if episode_row["state"] != "OPEN":
        raise PositionEpisodeNotOpenError(
            f"position_episode {episode_id!r} is in state {episode_row['state']!r}, not OPEN"
        )
    episode_mismatches = {
        field: (episode_row[field], expected)
        for field, expected in (
            ("opening_entry_reservation_id", parent_id),
            ("strategy_id", parent_row["strategy_id"]),
            ("symbol", parent_row["symbol"]),
            ("quantity_scale", parent_row["quantity_scale"]),
        )
        if episode_row[field] != expected
    }
    if episode_mismatches:
        raise ParentEntryReservationMismatchError(
            f"position_episode {episode_id!r} does not reciprocally bind parent "
            f"entry_reservation {parent_id!r}: {episode_mismatches!r}"
        )
    return episode_row


def _parse_decision_time(raw_decision_time: str | None) -> datetime:
    """Parses trigger_signal_envelopes.decision_time as a timezone-aware UTC
    timestamp. Never lets a raw ValueError/TypeError escape from malformed,
    missing, naive, or non-UTC-offset persisted evidence."""
    return _parse_utc_timestamp("trigger_signal_envelopes.decision_time", raw_decision_time)


def _resolve_market_type(symbol: str, config_dir: Path = DEFAULT_CONFIG_DIR) -> str | None:
    """Resolves `symbol`'s own `market_type` from `config_dir`'s own
    `settings.yaml` -- `config_dir` defaults to the committed
    `DEFAULT_CONFIG_DIR` (preserving every pre-existing caller's exact
    behavior), but a caller holding a specific run's own authoritative
    runtime config snapshot (e.g. `tradebot.backtest.runner`'s capital-
    safety classification, via `_verify_protective_fill_closure_graph_
    authority`) must pass that snapshot explicitly here -- never silently
    fall back to the committed default when a real run's own config could
    genuinely diverge from it."""
    settings = load_settings(config_dir)
    return next((entry.market_type for entry in settings.symbols if entry.symbol == symbol), None)


def _resolve_time_in_force(symbol: str, config_dir: Path = DEFAULT_CONFIG_DIR) -> str:
    """Resolves time_in_force for `symbol`'s ordinary market-order close from
    the authoritative `config_dir`'s own committed config/settings.yaml —
    never a caller-supplied value. `config_dir` defaults to
    `DEFAULT_CONFIG_DIR` for backward compatibility; see `_resolve_market_
    type`'s own docstring for when a caller must pass its own explicit
    snapshot instead. A symbol whose market_type this module has no
    mapping for (currently only "equity"/"crypto" are mapped), including a
    symbol absent from config/settings.yaml entirely, is a configuration gap
    this module cannot silently paper over, so it raises a typed
    UnsupportedMarketTypeForCloseAdmissionError instead."""
    market_type = _resolve_market_type(symbol, config_dir=config_dir)
    time_in_force = _MARKET_TYPE_TIME_IN_FORCE.get(market_type) if market_type is not None else None
    if time_in_force is None:
        raise UnsupportedMarketTypeForCloseAdmissionError(
            f"symbol {symbol!r} resolves to market_type {market_type!r} in "
            "config/settings.yaml, which this close-admission operation does not support "
            f"(supported market types: {sorted(_MARKET_TYPE_TIME_IN_FORCE)})"
        )
    return time_in_force


def _require_order_type_supported_for_market(
    symbol: str, order_type: OrderType, config_dir: Path = DEFAULT_CONFIG_DIR
) -> None:
    market_type = _resolve_market_type(symbol, config_dir=config_dir)
    if market_type == "crypto" and order_type in _CRYPTO_UNSUPPORTED_SAFETY_ORDER_TYPES:
        raise UnsupportedOrderTypeForMarketError(
            f"order_type {order_type.value!r} is not supported for symbol {symbol!r} "
            f"(market_type={market_type!r}) — crypto requires stop_limit, never a plain stop"
        )


class Phase7BCloseReservationStore:
    """Public API. Owns exactly one Phase7BUnitOfWork per caller-supplied
    connection; never opens or closes the connection itself.

    `broker` is a mandatory configured `BrokerInterface` dependency (CRITICAL
    1) — the same structural, non-forgeable broker-evidence acquisition
    convention `execution.risk_evidence_composer.RiskEvidenceComposer`
    already requires. There is no code path anywhere in this class through
    which a caller can hand in a pre-built `PortfolioSnapshot` (or any other
    portfolio DTO) in place of this acquisition; `admit_ordinary_close_
    reservation` always calls this broker (via `BrokerEvidenceAdapter`) and
    the caller-owned transaction's own journal read itself. All broker
    access stays behind `BrokerInterface`; only a fake broker belongs in
    tests."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        broker: BrokerEvidenceSource,
        *,
        max_broker_retries: int = DEFAULT_MAX_SNAPSHOT_RETRIES,
        config_dir: Path = DEFAULT_CONFIG_DIR,
    ) -> None:
        self._uow = Phase7BUnitOfWork(conn)
        self._broker_evidence_adapter = BrokerEvidenceAdapter(broker, max_broker_retries)
        # Independent-review remediation (Finding 2, fourth pass): the one
        # authoritative directory every config-resolved field this store's
        # own TIF/market-type resolvers (`_resolve_time_in_force`/
        # `_resolve_market_type`/`_require_order_type_supported_for_market`)
        # use is resolved from -- defaults to the committed `DEFAULT_CONFIG_
        # DIR` for every pre-existing caller's exact prior behavior; a
        # caller composing this store for a specific run whose own runtime
        # config genuinely diverges from the committed default (e.g.
        # `ProtectiveExitHandoffStore`, threading its own caller's snapshot)
        # must pass that exact snapshot explicitly.
        self._config_dir = config_dir

    def get_close_reservation(self, close_reservation_id: str) -> CloseReservationRecord | None:
        row = self._uow.conn.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
            (close_reservation_id,),
        ).fetchone()
        return _row_to_record(row) if row is not None else None

    # ------------------------------------------------------------------
    # Creation
    # ------------------------------------------------------------------

    def create_strategy_exit_reservation(
        self,
        *,
        trigger_key: str,
        position_episode_id: str,
        strategy_id: str,
        symbol: str,
        quantity_scale: int,
        granted_quantity: int,
        requested_quantity: int | None = None,
        price_scale: int = 2,
        expires_at: datetime,
        parent_entry_reservation_id: str | None = None,
    ) -> CloseReservationRecord:
        """Creates (or, on an exact-basis retry, idempotently returns) a
        RESERVED strategy_exit close reservation for `trigger_key`."""
        _require_exact_positive_quantity("granted_quantity", granted_quantity)
        if requested_quantity is not None:
            _require_exact_positive_quantity("requested_quantity", requested_quantity)
        else:
            requested_quantity = granted_quantity

        with self._uow.transaction() as conn:
            return self._create_strategy_exit_reservation_on_connection(
                conn,
                trigger_key=trigger_key,
                position_episode_id=position_episode_id,
                strategy_id=strategy_id,
                symbol=symbol,
                quantity_scale=quantity_scale,
                granted_quantity=granted_quantity,
                requested_quantity=requested_quantity,
                price_scale=price_scale,
                expires_at=expires_at,
                parent_entry_reservation_id=parent_entry_reservation_id,
                created_at=datetime.now(UTC),
            )

    def _create_strategy_exit_reservation_on_connection(
        self,
        conn: sqlite3.Connection,
        *,
        trigger_key: str,
        position_episode_id: str,
        strategy_id: str,
        symbol: str,
        quantity_scale: int,
        granted_quantity: int,
        requested_quantity: int,
        price_scale: int,
        expires_at: datetime,
        parent_entry_reservation_id: str | None,
        created_at: datetime,
        supersedes_close_reservation_id: str | None = None,
    ) -> CloseReservationRecord:
        """Connection-accepting primitive extracted from
        `create_strategy_exit_reservation` (Task 5C2): identical creation/
        replay behavior, parameterized by an explicit `created_at` (instead
        of always reading the wall clock) and an optional
        `supersedes_close_reservation_id` written on creation and required
        to agree on replay. `create_strategy_exit_reservation` itself always
        supplies `created_at=datetime.now(UTC)` and
        `supersedes_close_reservation_id=None`, preserving its existing
        public wall-clock behavior exactly; the Task 5C2 protective-exit
        handoff seam is the only other caller, supplying
        `created_at=evaluated_at` and the exact protective close
        reservation it supersedes."""
        existing = conn.execute(
            "SELECT * FROM close_reservations WHERE trigger_key = ? "
            "AND reservation_kind = 'strategy_exit' AND safety_authorization_id IS NULL",
            (trigger_key,),
        ).fetchone()
        if existing is not None:
            mismatches = {
                field: (existing[field], expected)
                for field, expected in (
                    ("position_episode_id", position_episode_id),
                    ("strategy_id", strategy_id),
                    ("symbol", symbol),
                    ("quantity_scale", quantity_scale),
                    ("requested_quantity", requested_quantity),
                    ("granted_quantity", granted_quantity),
                    ("price_scale", price_scale),
                    ("expires_at", expires_at.isoformat()),
                    ("parent_entry_reservation_id", parent_entry_reservation_id),
                    ("supersedes_close_reservation_id", supersedes_close_reservation_id),
                )
                if existing[field] != expected
            }
            if mismatches:
                raise CloseReservationBasisMismatchError(
                    f"a close_reservations row already exists for trigger_key "
                    f"{trigger_key!r} with a disagreeing basis: {mismatches!r}"
                )
            return _row_to_record(existing)

        episode_row = conn.execute(
            "SELECT * FROM position_episodes WHERE position_episode_id = ?",
            (position_episode_id,),
        ).fetchone()
        if episode_row is None:
            raise PositionEpisodeNotFoundError(
                f"no position_episodes row for {position_episode_id!r}"
            )
        if episode_row["state"] != "OPEN":
            raise PositionEpisodeNotOpenError(
                f"position_episode {position_episode_id!r} is in state "
                f"{episode_row['state']!r}, not OPEN"
            )
        if episode_row["strategy_id"] != strategy_id or episode_row["symbol"] != symbol:
            raise PositionEpisodeMismatchError(
                f"position_episode {position_episode_id!r} has strategy_id/symbol "
                f"({episode_row['strategy_id']!r}, {episode_row['symbol']!r}) disagreeing "
                f"with the requested close reservation's own ({strategy_id!r}, {symbol!r})"
            )

        envelope_row = conn.execute(
            "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        if envelope_row is None:
            raise EnvelopeNotFoundError(
                f"no trigger_signal_envelopes row for trigger_key {trigger_key!r}"
            )
        if envelope_row["strategy_id"] != strategy_id or envelope_row["symbol"] != symbol:
            raise EnvelopeMismatchError(
                f"trigger_signal_envelopes row for trigger_key {trigger_key!r} has "
                f"strategy_id/symbol ({envelope_row['strategy_id']!r}, "
                f"{envelope_row['symbol']!r}) disagreeing with the requested close "
                f"reservation's own ({strategy_id!r}, {symbol!r})"
            )
        if envelope_row["action"] != SignalAction.EXIT_LONG.value:
            raise CloseReservationSignalActionMismatchError(
                f"strategy_exit close reservation for trigger_key {trigger_key!r} requires "
                f"an EXIT_LONG strategy_signal envelope, got action={envelope_row['action']!r}"
            )

        close_reservation_id = new_id("cr")
        conn.execute(
            """
            INSERT INTO close_reservations (
                close_reservation_id, trigger_key, position_episode_id,
                parent_entry_reservation_id, reservation_kind, strategy_id, symbol,
                quantity_scale, price_scale, requested_quantity, granted_quantity,
                remaining_quantity, state, created_at, expires_at,
                supersedes_close_reservation_id
            ) VALUES (?, ?, ?, ?, 'strategy_exit', ?, ?, ?, ?, ?, ?, ?, 'RESERVED', ?, ?, ?)
            """,
            (
                close_reservation_id,
                trigger_key,
                position_episode_id,
                parent_entry_reservation_id,
                strategy_id,
                symbol,
                quantity_scale,
                price_scale,
                requested_quantity,
                granted_quantity,
                granted_quantity,
                created_at.isoformat(),
                expires_at.isoformat(),
                supersedes_close_reservation_id,
            ),
        )
        created_row = conn.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
            (close_reservation_id,),
        ).fetchone()
        if created_row is None:
            raise ReservationPersistenceInvariantError(
                f"just-created close_reservation {close_reservation_id!r} could not be "
                "read back in the same transaction"
            )
        return _row_to_record(created_row)

    def create_safety_authorized_close_reservation(
        self,
        *,
        safety_authorization_id: str,
        reservation_kind: str,
        granted_quantity: int,
        requested_quantity: int | None = None,
        price_scale: int = 2,
        expires_at: datetime,
    ) -> CloseReservationRecord:
        """Creates (or, if the authorization is already linked, idempotently
        returns) a RESERVED close reservation backed by an already-AUTHORIZED
        hold_safety_authorizations row. Never creates the authorization
        itself — see module docstring's carried-forward gap."""
        _require_exact_positive_quantity("granted_quantity", granted_quantity)
        if requested_quantity is not None:
            _require_exact_positive_quantity("requested_quantity", requested_quantity)
        else:
            requested_quantity = granted_quantity

        with self._uow.transaction() as conn:
            hsa_row = conn.execute(
                "SELECT * FROM hold_safety_authorizations WHERE safety_authorization_id = ?",
                (safety_authorization_id,),
            ).fetchone()
            if hsa_row is None:
                raise SafetyAuthorizationNotFoundError(
                    f"no hold_safety_authorizations row for {safety_authorization_id!r}"
                )

            allowed_kinds = _PURPOSE_TO_KINDS.get(hsa_row["purpose"])
            if allowed_kinds is None or reservation_kind not in allowed_kinds:
                if hsa_row["purpose"] == "emergency_exit" and reservation_kind not in (
                    allowed_kinds or frozenset()
                ):
                    raise AmbiguousEmergencyExitKindError(
                        f"hold_safety_authorizations {safety_authorization_id!r} has purpose "
                        "'emergency_exit', which requires an explicit reservation_kind in "
                        f"{sorted(_PURPOSE_TO_KINDS['emergency_exit'])}, got "
                        f"{reservation_kind!r}"
                    )
                raise CloseReservationKindMismatchError(
                    f"hold_safety_authorizations {safety_authorization_id!r} has purpose "
                    f"{hsa_row['purpose']!r}, which does not permit reservation_kind "
                    f"{reservation_kind!r}"
                )

            if hsa_row["linked_close_reservation_id"] is not None:
                linked_row = conn.execute(
                    "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
                    (hsa_row["linked_close_reservation_id"],),
                ).fetchone()
                if linked_row is not None:
                    mismatches = {
                        field: (linked_row[field], expected)
                        for field, expected in (
                            ("safety_authorization_id", safety_authorization_id),
                            ("reservation_kind", reservation_kind),
                            ("requested_quantity", requested_quantity),
                            ("granted_quantity", granted_quantity),
                            ("price_scale", price_scale),
                            ("expires_at", expires_at.isoformat()),
                        )
                        if linked_row[field] != expected
                    }
                    if not mismatches:
                        return _row_to_record(linked_row)
                raise CloseReservationBasisMismatchError(
                    f"hold_safety_authorizations {safety_authorization_id!r} is already linked "
                    f"to close_reservation {hsa_row['linked_close_reservation_id']!r}, which "
                    "disagrees with this request's own basis"
                )

            if hsa_row["state"] != "AUTHORIZED":
                raise SafetyAuthorizationNotEligibleError(
                    f"hold_safety_authorizations {safety_authorization_id!r} is in state "
                    f"{hsa_row['state']!r}, not AUTHORIZED"
                )
            if hsa_row["expires_at"] is not None and hsa_row["expires_at"] <= now_epoch_us():
                raise SafetyAuthorizationNotEligibleError(
                    f"hold_safety_authorizations {safety_authorization_id!r} has already expired"
                )
            hold_row = conn.execute(
                "SELECT state FROM trigger_integrity_holds WHERE hold_id = ?",
                (hsa_row["hold_id"],),
            ).fetchone()
            if hold_row is None or hold_row["state"] != "ACTIVE":
                raise SafetyAuthorizationNotEligibleError(
                    f"hold_safety_authorizations {safety_authorization_id!r}'s parent hold "
                    f"{hsa_row['hold_id']!r} is not ACTIVE"
                )
            if granted_quantity <= 0 or granted_quantity > hsa_row["max_authorized_quantity"]:
                raise SafetyAuthorizationNotEligibleError(
                    f"granted_quantity {granted_quantity!r} is not in (0, "
                    f"{hsa_row['max_authorized_quantity']!r}]"
                )
            if granted_quantity % hsa_row["quantity_increment_scaled"] != 0:
                raise SafetyAuthorizationNotEligibleError(
                    f"granted_quantity {granted_quantity!r} is not a multiple of "
                    f"quantity_increment_scaled {hsa_row['quantity_increment_scaled']!r}"
                )

            episode_row = conn.execute(
                "SELECT * FROM position_episodes WHERE position_episode_id = ?",
                (hsa_row["position_episode_id"],),
            ).fetchone()
            if episode_row is None:
                raise PositionEpisodeNotFoundError(
                    f"no position_episodes row for {hsa_row['position_episode_id']!r}"
                )
            if episode_row["state"] != "OPEN":
                raise PositionEpisodeNotOpenError(
                    f"position_episode {hsa_row['position_episode_id']!r} is in state "
                    f"{episode_row['state']!r}, not OPEN"
                )

            close_reservation_id = new_id("cr")
            now = _now_iso()
            conn.execute(
                """
                INSERT INTO close_reservations (
                    close_reservation_id, trigger_key, position_episode_id,
                    reservation_kind, strategy_id, symbol, quantity_scale, price_scale,
                    requested_quantity, granted_quantity, remaining_quantity, state,
                    created_at, expires_at, safety_authorization_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'RESERVED', ?, ?, ?)
                """,
                (
                    close_reservation_id,
                    hsa_row["trigger_key"],
                    hsa_row["position_episode_id"],
                    reservation_kind,
                    hsa_row["strategy_id"],
                    hsa_row["symbol"],
                    hsa_row["quantity_scale"],
                    price_scale,
                    requested_quantity,
                    granted_quantity,
                    granted_quantity,
                    now,
                    expires_at.isoformat(),
                    safety_authorization_id,
                ),
            )
            created_row = conn.execute(
                "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
                (close_reservation_id,),
            ).fetchone()
            if created_row is None:
                raise ReservationPersistenceInvariantError(
                    f"just-created close_reservation {close_reservation_id!r} could not be "
                    "read back in the same transaction"
                )
            return _row_to_record(created_row)

    # ------------------------------------------------------------------
    # Ordinary (strategy_exit) admission
    # ------------------------------------------------------------------

    def admit_ordinary_close_reservation(
        self,
        close_reservation_id: str,
        *,
        evaluated_at: datetime,
    ) -> CloseReservationRecord:
        """Admits a RESERVED ordinary strategy-exit close reservation into a
        pending_submit MARKET SELL order, or idempotently verifies a replay
        of an already-CLAIMED one.

        This call is the sole production acquisition point for the
        broker-grounded portfolio evidence it evaluates (CRITICAL 1) — there
        is no `portfolio_snapshot` parameter, or any other way, for a caller
        to substitute its own DTO. `self._broker_evidence_adapter.acquire()`
        (a mandatory, constructor-configured `BrokerEvidenceAdapter` over a
        real `BrokerInterface`) always runs first, before the caller-owned
        SQLite transaction even opens. `BrokerOnlyEvidence.is_coherent=False`
        (the bounded double-read retry never observed two consecutive
        identical reads before exhausting its retries) is refused outright
        via `IncoherentBrokerEvidenceError` immediately after acquisition —
        strictly before any transaction opens, so an unconfirmed last read
        (e.g. a position alternating between flat and a real holding) can
        never back an admission decision. Journal evidence is then read
        through that same transaction and combined via the same
        `merge_broker_and_journal_evidence` authority
        `execution.risk_evidence_composer.RiskEvidenceComposer` uses. Before
        this call ever creates an order, it independently recomputes the
        symbol-wide conservative closable quantity still available for the
        reservation's symbol (CRITICAL 2 — `_symbol_wide_committed_sell_
        quantity_scaled`: every other active close obligation for this
        symbol across every position_episode_id, plus every still-live SELL
        order from broker-open-orders/journal-nonterminal/cancellation-
        pending evidence, de-duplicated against any order that already backs
        one of those reservations), and refuses admission outright — no
        order row, no state mutation — if that available quantity cannot
        cover the reservation's own `remaining_quantity` (including a
        flat/short/zero broker holding, which always resolves to zero
        available quantity).

        `evaluated_at` is the one caller-supplied/captured canonical UTC
        evaluation time this call uses to check both
        `trigger_signal_envelopes.economic_expiry_at` and
        `close_reservations.expires_at` — never `datetime.now()` as a hidden
        evaluation authority. Both boundaries are inclusive-of-expiry
        (`evaluated_at >= expires_at` is already expired). Neither check
        applies to an already-CLAIMED replay: an order already exists: this
        call only re-verifies its recorded identity."""
        _require_utc("evaluated_at", evaluated_at)
        broker_evidence = self._broker_evidence_adapter.acquire()
        if not broker_evidence.is_coherent:
            raise IncoherentBrokerEvidenceError(
                f"broker evidence for close_reservation {close_reservation_id!r} did not "
                f"stabilize after {broker_evidence.retry_count} attempt(s) — refusing to admit "
                "against unconfirmed evidence, no transaction opened"
            )

        with self._uow.transaction() as conn:
            return self._admit_ordinary_close_reservation_on_connection(
                conn,
                close_reservation_id,
                evaluated_at=evaluated_at,
                broker_evidence=broker_evidence,
            )

    def _admit_ordinary_close_reservation_on_connection(
        self,
        conn: sqlite3.Connection,
        close_reservation_id: str,
        *,
        evaluated_at: datetime,
        broker_evidence: BrokerOnlyEvidence,
        clock_at: datetime | None = None,
        protective_client_order_id_to_exclude: str | None = None,
    ) -> CloseReservationRecord:
        """Connection-accepting primitive extracted from
        `admit_ordinary_close_reservation` (Task 5C2): identical admission/
        replay behavior, given already-acquired `broker_evidence` (never
        re-acquired here) and two optional handoff-only refinements.
        `clock_at`, when supplied, replaces the wall-clock read
        (`_now_iso()`/`now_epoch_us()`) for the newly-admitted order's own
        timestamps and claim time — `admit_ordinary_close_reservation`
        itself never supplies it, preserving its existing wall-clock
        behavior exactly. `protective_client_order_id_to_exclude`, when
        supplied, is the one already-authenticated protective target order
        the Task 5C2 handoff seam excludes from symbol-wide committed SELL
        exposure — never a general exclusion capability (task-5c2-review-
        report.md Important 3)."""
        canonical_portfolio_snapshot = _merge_journal_evidence(conn, broker_evidence)
        reservation_row = conn.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
            (close_reservation_id,),
        ).fetchone()
        if reservation_row is None:
            raise CloseReservationNotFoundError(
                f"no close_reservations row for {close_reservation_id!r}"
            )
        if reservation_row["reservation_kind"] != "strategy_exit" or (
            reservation_row["safety_authorization_id"] is not None
        ):
            raise CloseReservationKindMismatchError(
                f"close_reservation {close_reservation_id!r} has reservation_kind "
                f"{reservation_row['reservation_kind']!r} "
                f"(safety_authorization_id={reservation_row['safety_authorization_id']!r}), "
                "not an ordinary strategy_exit reservation"
            )

        state = reservation_row["state"]
        if state not in _ADMITTABLE_STATES:
            raise InvalidCloseReservationStateError(
                f"close_reservation {close_reservation_id!r} is in state {state!r}, "
                "not RESERVED or CLAIMED"
            )
        if reservation_row["permanently_quarantined_at"] is not None:
            raise InvalidCloseReservationStateError(
                f"close_reservation {close_reservation_id!r} is permanently quarantined"
            )
        if state == "RESERVED" and reservation_row["expected_client_order_id"] is not None:
            raise ReservationPersistenceInvariantError(
                f"close_reservation {close_reservation_id!r} is RESERVED but already has "
                "an expected_client_order_id — a shape this operation's atomic design "
                "cannot itself produce"
            )

        strategy_id = reservation_row["strategy_id"]
        symbol = reservation_row["symbol"]
        trigger_key = reservation_row["trigger_key"]
        time_in_force = _resolve_time_in_force(symbol, config_dir=self._config_dir)

        envelope_row = conn.execute(
            "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        if envelope_row is None:
            raise EnvelopeNotFoundError(
                f"no trigger_signal_envelopes row for trigger_key {trigger_key!r}"
            )
        if envelope_row["strategy_id"] != strategy_id or envelope_row["symbol"] != symbol:
            raise EnvelopeMismatchError(
                f"trigger_signal_envelopes row for trigger_key {trigger_key!r} has "
                f"strategy_id/symbol ({envelope_row['strategy_id']!r}, "
                f"{envelope_row['symbol']!r}) disagreeing with close_reservation "
                f"{close_reservation_id!r}'s own ({strategy_id!r}, {symbol!r})"
            )
        if envelope_row["action"] != SignalAction.EXIT_LONG.value:
            raise CloseReservationSignalActionMismatchError(
                f"close_reservation {close_reservation_id!r} requires an EXIT_LONG "
                f"strategy_signal envelope, got action={envelope_row['action']!r}"
            )

        decision_time = _parse_decision_time(envelope_row["decision_time"])
        client_order_id = generate_client_order_id(
            strategy_id, symbol, OrderSide.SELL, decision_time
        )

        if state == "RESERVED":
            expires_at = _parse_utc_timestamp(
                "close_reservations.expires_at", reservation_row["expires_at"]
            )
            if evaluated_at >= expires_at:
                raise CloseReservationExpiredError(
                    f"close_reservation {close_reservation_id!r} expired at "
                    f"{expires_at.isoformat()!r}, evaluated_at={evaluated_at.isoformat()!r}"
                )
            economic_expiry_at = _parse_utc_timestamp(
                "trigger_signal_envelopes.economic_expiry_at",
                envelope_row["economic_expiry_at"],
            )
            if evaluated_at >= economic_expiry_at:
                raise EnvelopeEconomicallyExpiredError(
                    f"close_reservation {close_reservation_id!r}'s envelope economically "
                    f"expired at {economic_expiry_at.isoformat()!r}, "
                    f"evaluated_at={evaluated_at.isoformat()!r}"
                )

            quantity_scale = reservation_row["quantity_scale"]
            broker_quantity_scaled = _broker_long_quantity_scaled(
                canonical_portfolio_snapshot, symbol, quantity_scale
            )
            if broker_quantity_scaled <= 0:
                raise NoBrokerLongHoldingForCloseError(
                    f"close_reservation {close_reservation_id!r}: portfolio_snapshot shows "
                    f"no positive long holding for symbol {symbol!r} — refusing to admit an "
                    "EXIT_LONG close with no order created"
                )
            other_committed = _symbol_wide_committed_sell_quantity_scaled(
                conn,
                canonical_portfolio_snapshot,
                symbol=symbol,
                quantity_scale=quantity_scale,
                exclude_close_reservation_id=close_reservation_id,
                extra_exclude_client_order_id=protective_client_order_id_to_exclude,
            )
            available_scaled = broker_quantity_scaled - other_committed
            if reservation_row["remaining_quantity"] > available_scaled:
                raise InsufficientClosableQuantityError(
                    f"close_reservation {close_reservation_id!r} requests "
                    f"remaining_quantity={reservation_row['remaining_quantity']!r} but only "
                    f"{available_scaled!r} (scaled at quantity_scale={quantity_scale!r}) is "
                    f"safely closable: broker long quantity={broker_quantity_scaled!r} minus "
                    f"{other_committed!r} already committed to other SELL obligations "
                    f"(close reservations across every episode, broker open orders, and "
                    f"journal-nonterminal orders) for symbol {symbol!r}"
                )

        if state == "CLAIMED":
            return self._verify_ordinary_replay(
                conn,
                reservation_row,
                client_order_id,
                decision_time,
                time_in_force,
                reservation_row["trigger_key"],
            )
        return self._admit_ordinary_reserved(
            conn,
            reservation_row,
            client_order_id,
            decision_time,
            time_in_force,
            reservation_row["trigger_key"],
            clock_at=clock_at,
        )

    def _verify_ordinary_replay(
        self,
        conn: sqlite3.Connection,
        reservation_row: sqlite3.Row,
        client_order_id: str,
        decision_time: datetime,
        time_in_force: str,
        identity_source_id: str,
    ) -> CloseReservationRecord:
        """Shared by both ordinary close kinds — `strategy_exit` (whose
        `identity_source_id` is its own `trigger_key`) and
        `pending_entry_partial_close` (whose `identity_source_id` is its
        *parent* entry reservation's `trigger_key`, per
        `trg_close_reservation_expected_client_order_id_assignment`'s own
        per-kind identity-source rule) — never a parallel, near-duplicate
        implementation for the second kind."""
        close_reservation_id = reservation_row["close_reservation_id"]
        if (
            reservation_row["expected_client_order_id"] != client_order_id
            or reservation_row["claimed_client_order_id"] != client_order_id
            or reservation_row["client_order_id_scheme"] != "strategy_signal_v1"
            or reservation_row["client_order_id_scheme_version"] != 1
            or reservation_row["identity_source_type"] != "trigger_signal_envelope"
            or reservation_row["identity_source_id"] != identity_source_id
        ):
            raise IdentityConflictError(
                f"close_reservation {close_reservation_id!r} is CLAIMED but its persisted "
                "identity disagrees with the independently recomputed canonical identity"
            )

        order_row = conn.execute(
            "SELECT * FROM orders WHERE client_order_id = ?", (client_order_id,)
        ).fetchone()
        if order_row is None:
            raise ReservationPersistenceInvariantError(
                f"close_reservation {close_reservation_id!r} is CLAIMED at "
                f"{client_order_id!r} but no orders row exists"
            )

        expected_quantity = float(
            from_scaled_int(
                reservation_row["remaining_quantity"], reservation_row["quantity_scale"]
            )
        )
        expected_canonical_identity = build_canonical_identity(
            reservation_row["strategy_id"],
            reservation_row["symbol"],
            OrderSide.SELL,
            decision_time,
        )
        expected = {
            "canonical_identity": expected_canonical_identity,
            "strategy_id": reservation_row["strategy_id"],
            "symbol": reservation_row["symbol"],
            "side": OrderSide.SELL.value,
            "quantity": expected_quantity,
            "order_type": OrderType.MARKET.value,
            "time_in_force": time_in_force,
            "limit_price": None,
            "stop_price": None,
        }
        mismatches = {
            field: (order_row[field], expected[field])
            for field in _ORDER_IDENTITY_FIELDS
            if order_row[field] != expected[field]
        }
        if mismatches:
            raise OrderJournalConflictError(
                f"orders row {client_order_id!r} disagrees with close_reservation "
                f"{close_reservation_id!r}'s recomputed values on: {mismatches!r}"
            )
        return _row_to_record(reservation_row)

    def _admit_ordinary_reserved(
        self,
        conn: sqlite3.Connection,
        reservation_row: sqlite3.Row,
        client_order_id: str,
        decision_time: datetime,
        time_in_force: str,
        identity_source_id: str,
        *,
        clock_at: datetime | None = None,
    ) -> CloseReservationRecord:
        """See `_verify_ordinary_replay`'s docstring: shared by both
        ordinary close kinds, parameterized only by `identity_source_id`.
        `clock_at`, when supplied (Task 5C2's protective-exit handoff seam
        only), replaces the wall-clock read for the new order's own
        timestamps and the reservation's claim time — every other caller
        leaves it `None` and keeps this call's existing wall-clock
        behavior exactly."""
        close_reservation_id = reservation_row["close_reservation_id"]
        strategy_id = reservation_row["strategy_id"]
        symbol = reservation_row["symbol"]

        existing_order = conn.execute(
            "SELECT status FROM orders WHERE client_order_id = ?", (client_order_id,)
        ).fetchone()
        if existing_order is not None:
            if existing_order["status"] == "pending_submit":
                raise PreexistingOrderConflictError(
                    f"an orders row already exists at {client_order_id!r} (status "
                    f"pending_submit) while close_reservation {close_reservation_id!r} is "
                    "still RESERVED"
                )
            raise PreexistingOrderBypassedAdmissionError(
                f"an orders row already exists at {client_order_id!r} with status "
                f"{existing_order['status']!r} (past pending_submit) while close_reservation "
                f"{close_reservation_id!r} is still RESERVED — this order may have already "
                "reached the broker without passing through risk admission"
            )

        conn.execute(
            "UPDATE close_reservations SET expected_client_order_id = ?, "
            "client_order_id_scheme = 'strategy_signal_v1', client_order_id_scheme_version = 1, "
            "identity_source_type = 'trigger_signal_envelope', identity_source_id = ? "
            "WHERE close_reservation_id = ?",
            (client_order_id, identity_source_id, close_reservation_id),
        )

        quantity = float(
            from_scaled_int(
                reservation_row["remaining_quantity"], reservation_row["quantity_scale"]
            )
        )
        canonical_identity = build_canonical_identity(
            strategy_id, symbol, OrderSide.SELL, decision_time
        )
        now = clock_at.isoformat() if clock_at is not None else _now_iso()
        conn.execute(
            """
            INSERT INTO orders (
                client_order_id, canonical_identity, strategy_id, symbol, side,
                quantity, order_type, time_in_force, status, limit_price, stop_price,
                broker_order_id, filled_quantity, filled_avg_price, submitted_at,
                updated_at, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, 'market', ?, 'pending_submit', NULL, NULL, NULL, 0, NULL,
                      NULL, ?, ?)
            """,
            (
                client_order_id,
                canonical_identity,
                strategy_id,
                symbol,
                OrderSide.SELL.value,
                quantity,
                time_in_force,
                now,
                now,
            ),
        )

        claimed_at = _datetime_to_epoch_us(clock_at) if clock_at is not None else now_epoch_us()
        try:
            conn.execute(
                "UPDATE close_reservations SET "
                "claimed_client_order_id = expected_client_order_id, claimed_at = ?, "
                "state = 'CLAIMED' WHERE close_reservation_id = ?",
                (claimed_at, close_reservation_id),
            )
        except sqlite3.IntegrityError as exc:
            if _ORDINARY_HOLD_BLOCK_MESSAGE_FRAGMENT in str(exc):
                raise CloseReservationBlockedByHoldError(
                    f"cannot claim close_reservation {close_reservation_id!r}: {exc}"
                ) from exc
            raise ReservationPersistenceInvariantError(
                f"claim of close_reservation {close_reservation_id!r} was rejected despite "
                f"passing every precondition this module checks: {exc}"
            ) from exc

        final_row = conn.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
            (close_reservation_id,),
        ).fetchone()
        if final_row is None:
            raise ReservationPersistenceInvariantError(
                f"just-admitted close_reservation {close_reservation_id!r} could not be read "
                "back in the same transaction"
            )
        return _row_to_record(final_row)

    # ------------------------------------------------------------------
    # pending_entry_partial_close creation and admission
    # ------------------------------------------------------------------

    def create_pending_entry_partial_close_reservation(
        self,
        *,
        trigger_key: str,
        parent_entry_reservation_id: str,
        strategy_id: str,
        symbol: str,
        price_scale: int = 2,
        expires_at: datetime,
    ) -> CloseReservationRecord:
        """Creates (or, on an exact-basis retry, idempotently returns) a
        RESERVED pending_entry_partial_close reservation for the entry BUY
        reservation `parent_entry_reservation_id` — the case where a parent
        entry order has already partially filled and a close is needed
        before that entry's own lifecycle reaches a terminal state.

        Unlike `create_strategy_exit_reservation`, this call accepts no
        `granted_quantity`/`requested_quantity`/`quantity_scale` parameter
        at all — a caller-selected or caller-fabricated closable quantity is
        never accepted. `quantity_scale` and `position_episode_id` are
        always read from the parent entry reservation's own persisted rows,
        never supplied here. The maximum safely closable quantity is
        derived entirely from this call's own fresh acquisition of broker
        evidence (the same CRITICAL-1 ordering `admit_ordinary_close_
        reservation` uses: `BrokerEvidenceAdapter.acquire()` runs before
        this caller-owned transaction ever opens, and `is_coherent=False`
        is refused immediately, before any mutation) combined with the
        parent's own authoritative journal state, as the lesser of two
        independently computed caps: (a) broker-held long quantity for
        `symbol` minus every other already-committed SELL obligation
        symbol-wide (`_symbol_wide_committed_sell_quantity_scaled` — the
        same CRITICAL 2 authority `admit_ordinary_close_reservation` uses),
        and (b) the parent's own verified filled quantity minus every other
        active pending_entry_partial_close reservation already claimed
        against that same parent (`_parent_fill_and_available_scaled`).
        Neither cap is ever exceeded; the computed quantity becomes both
        this reservation's `requested_quantity` and `granted_quantity`."""
        broker_evidence = self._broker_evidence_adapter.acquire()
        if not broker_evidence.is_coherent:
            raise IncoherentBrokerEvidenceError(
                f"broker evidence for a pending_entry_partial_close reservation against parent "
                f"entry_reservation {parent_entry_reservation_id!r} did not stabilize after "
                f"{broker_evidence.retry_count} attempt(s) — refusing to admit against "
                "unconfirmed evidence, no transaction opened"
            )

        with self._uow.transaction() as conn:
            canonical_portfolio_snapshot = _merge_journal_evidence(conn, broker_evidence)

            existing = conn.execute(
                "SELECT * FROM close_reservations WHERE trigger_key = ? "
                "AND reservation_kind = 'pending_entry_partial_close' "
                "AND safety_authorization_id IS NULL",
                (trigger_key,),
            ).fetchone()

            parent_row = conn.execute(
                "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
                (parent_entry_reservation_id,),
            ).fetchone()
            if parent_row is None:
                raise ParentEntryReservationNotFoundError(
                    f"no entry_reservations row for parent_entry_reservation_id "
                    f"{parent_entry_reservation_id!r}"
                )
            if parent_row["strategy_id"] != strategy_id or parent_row["symbol"] != symbol:
                raise ParentEntryReservationMismatchError(
                    f"parent entry_reservation {parent_entry_reservation_id!r} has "
                    f"strategy_id/symbol ({parent_row['strategy_id']!r}, {parent_row['symbol']!r}) "
                    f"disagreeing with the requested close reservation's own "
                    f"({strategy_id!r}, {symbol!r})"
                )
            if price_scale != parent_row["price_scale"]:
                raise ParentEntryReservationMismatchError(
                    f"parent entry_reservation {parent_entry_reservation_id!r} has price_scale "
                    f"{parent_row['price_scale']!r}, disagreeing with the requested close "
                    f"reservation's own {price_scale!r}"
                )
            if (existing is None or existing["state"] != "CLAIMED") and (
                parent_row["permanently_quarantined_at"] is not None
                or parent_row["state"] not in _ELIGIBLE_PENDING_PARENT_STATES
                or parent_row["claimed_client_order_id"] is None
            ):
                raise ParentEntryReservationNotEligibleError(
                    f"parent entry_reservation {parent_entry_reservation_id!r} is not eligible "
                    f"to back a pending_entry_partial_close (state={parent_row['state']!r}, "
                    f"permanently_quarantined_at={parent_row['permanently_quarantined_at']!r}, "
                    f"claimed_client_order_id={parent_row['claimed_client_order_id']!r})"
                )

            position_episode_id = parent_row["position_episode_id"]
            if position_episode_id is None:
                raise ParentEntryReservationEpisodeNotLinkedError(
                    f"parent entry_reservation {parent_entry_reservation_id!r} has no linked "
                    "position_episode_id — no position_episodes row has been opened for it yet"
                )
            episode_row = conn.execute(
                "SELECT * FROM position_episodes WHERE position_episode_id = ?",
                (position_episode_id,),
            ).fetchone()
            if episode_row is None:
                raise PositionEpisodeNotFoundError(
                    f"no position_episodes row for {position_episode_id!r}"
                )
            if episode_row["state"] != "OPEN":
                raise PositionEpisodeNotOpenError(
                    f"position_episode {position_episode_id!r} is in state "
                    f"{episode_row['state']!r}, not OPEN"
                )
            episode_mismatches = {
                field: (episode_row[field], expected)
                for field, expected in (
                    ("opening_entry_reservation_id", parent_entry_reservation_id),
                    ("strategy_id", parent_row["strategy_id"]),
                    ("symbol", parent_row["symbol"]),
                    ("quantity_scale", parent_row["quantity_scale"]),
                )
                if episode_row[field] != expected
            }
            if episode_mismatches:
                raise ParentEntryReservationMismatchError(
                    f"position_episode {position_episode_id!r} does not reciprocally bind "
                    f"parent entry_reservation {parent_entry_reservation_id!r}: "
                    f"{episode_mismatches!r}"
                )

            parent_envelope_row = conn.execute(
                "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (parent_row["trigger_key"],),
            ).fetchone()
            if parent_envelope_row is None:
                raise ParentEntryEnvelopeNotFoundError(
                    f"no trigger_signal_envelopes row for parent entry_reservation "
                    f"{parent_entry_reservation_id!r}'s own trigger_key "
                    f"{parent_row['trigger_key']!r}"
                )
            if (
                parent_envelope_row["strategy_id"] != parent_row["strategy_id"]
                or parent_envelope_row["symbol"] != parent_row["symbol"]
            ):
                raise ParentEntryEnvelopeMismatchError(
                    f"trigger_signal_envelopes row for parent entry_reservation "
                    f"{parent_entry_reservation_id!r}'s trigger_key "
                    f"{parent_row['trigger_key']!r} has strategy_id/symbol "
                    f"({parent_envelope_row['strategy_id']!r}, {parent_envelope_row['symbol']!r}) "
                    f"disagreeing with the parent's own "
                    f"({parent_row['strategy_id']!r}, {parent_row['symbol']!r})"
                )
            if parent_envelope_row["action"] != SignalAction.ENTER_LONG.value:
                raise ParentEntryEnvelopeActionMismatchError(
                    f"parent entry_reservation {parent_entry_reservation_id!r} requires an "
                    f"ENTER_LONG strategy_signal envelope, got "
                    f"action={parent_envelope_row['action']!r}"
                )

            if existing is not None:
                _require_pending_parent_child_binding(
                    conn,
                    existing,
                    parent_row,
                    require_live_parent=existing["state"] != "CLAIMED",
                )
                mismatches = {
                    field: (existing[field], expected)
                    for field, expected in (
                        ("parent_entry_reservation_id", parent_entry_reservation_id),
                        ("position_episode_id", position_episode_id),
                        ("strategy_id", strategy_id),
                        ("symbol", symbol),
                        ("quantity_scale", parent_row["quantity_scale"]),
                        ("price_scale", price_scale),
                        ("expires_at", expires_at.isoformat()),
                    )
                    if existing[field] != expected
                }
                if mismatches:
                    raise CloseReservationBasisMismatchError(
                        f"a close_reservations row already exists for trigger_key "
                        f"{trigger_key!r} with a disagreeing basis: {mismatches!r}"
                    )
                if existing["state"] == "CLAIMED":
                    decision_time = _parse_decision_time(parent_envelope_row["decision_time"])
                    client_order_id = generate_client_order_id(
                        strategy_id, symbol, OrderSide.SELL, decision_time
                    )
                    return self._verify_ordinary_replay(
                        conn,
                        existing,
                        client_order_id,
                        decision_time,
                        _resolve_time_in_force(symbol, config_dir=self._config_dir),
                        parent_row["trigger_key"],
                    )
                if existing["state"] != "RESERVED" or any(
                    existing[field] is not None
                    for field in (
                        "claimed_client_order_id",
                        "claimed_at",
                        "expected_client_order_id",
                        "client_order_id_scheme",
                        "client_order_id_scheme_version",
                        "identity_source_type",
                        "identity_source_id",
                        "released_at",
                        "release_reason",
                    )
                ):
                    raise CloseReservationBasisMismatchError(
                        f"existing pending close_reservation {existing['close_reservation_id']!r} "
                        "has a noncanonical creation-replay lifecycle basis"
                    )

            quantity_scale = parent_row["quantity_scale"]
            _filled_scaled, cap_b = _parent_fill_and_available_scaled(
                conn,
                canonical_portfolio_snapshot,
                parent_row,
                exclude_close_reservation_id=(
                    existing["close_reservation_id"] if existing is not None else ""
                ),
            )
            if cap_b <= 0:
                raise ParentFillFullyReservedError(
                    f"parent entry_reservation {parent_entry_reservation_id!r}'s entire filled "
                    f"quantity {_filled_scaled!r} is already claimed by other active "
                    "pending_entry_partial_close reservations against it"
                )

            broker_quantity_scaled = _broker_long_quantity_scaled(
                canonical_portfolio_snapshot, symbol, quantity_scale
            )
            if broker_quantity_scaled <= 0:
                raise NoBrokerLongHoldingForCloseError(
                    f"pending_entry_partial_close for parent entry_reservation "
                    f"{parent_entry_reservation_id!r}: portfolio_snapshot shows no positive "
                    f"long holding for symbol {symbol!r} — refusing to create a reservation "
                    "with no order created"
                )
            other_committed = _symbol_wide_committed_sell_quantity_scaled(
                conn,
                canonical_portfolio_snapshot,
                symbol=symbol,
                quantity_scale=quantity_scale,
                exclude_close_reservation_id=(
                    existing["close_reservation_id"] if existing is not None else ""
                ),
            )
            cap_a = broker_quantity_scaled - other_committed

            granted_quantity = min(cap_a, cap_b)
            if granted_quantity <= 0:
                raise NoClosableQuantityForPendingEntryPartialCloseError(
                    f"pending_entry_partial_close for parent entry_reservation "
                    f"{parent_entry_reservation_id!r}: computed maximum safely closable "
                    f"quantity is {granted_quantity!r} (symbol-wide cap={cap_a!r} = broker long "
                    f"{broker_quantity_scaled!r} minus {other_committed!r} already committed; "
                    f"parent-attributable cap={cap_b!r} of filled {_filled_scaled!r}) — refusing "
                    "to create a reservation, no mutation"
                )

            if existing is not None:
                quantity_mismatches = {
                    field: (existing[field], granted_quantity)
                    for field in ("requested_quantity", "granted_quantity", "remaining_quantity")
                    if existing[field] != granted_quantity
                }
                if quantity_mismatches:
                    raise CloseReservationBasisMismatchError(
                        f"existing pending close_reservation {existing['close_reservation_id']!r} "
                        f"has a disagreeing economic basis: {quantity_mismatches!r}"
                    )
                return _row_to_record(existing)

            close_reservation_id = new_id("cr")
            now = _now_iso()
            conn.execute(
                """
                INSERT INTO close_reservations (
                    close_reservation_id, trigger_key, position_episode_id,
                    parent_entry_reservation_id, reservation_kind, strategy_id, symbol,
                    quantity_scale, price_scale, requested_quantity, granted_quantity,
                    remaining_quantity, state, created_at, expires_at
                ) VALUES (?, ?, ?, ?, 'pending_entry_partial_close', ?, ?, ?, ?, ?, ?, ?,
                          'RESERVED', ?, ?)
                """,
                (
                    close_reservation_id,
                    trigger_key,
                    position_episode_id,
                    parent_entry_reservation_id,
                    strategy_id,
                    symbol,
                    quantity_scale,
                    price_scale,
                    granted_quantity,
                    granted_quantity,
                    granted_quantity,
                    now,
                    expires_at.isoformat(),
                ),
            )
            created_row = conn.execute(
                "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
                (close_reservation_id,),
            ).fetchone()
            if created_row is None:
                raise ReservationPersistenceInvariantError(
                    f"just-created close_reservation {close_reservation_id!r} could not be "
                    "read back in the same transaction"
                )
            return _row_to_record(created_row)

    def admit_pending_entry_partial_close_reservation(
        self,
        close_reservation_id: str,
        *,
        evaluated_at: datetime,
    ) -> CloseReservationRecord:
        """Admits a RESERVED pending_entry_partial_close reservation into a
        pending_submit MARKET SELL order, or idempotently verifies a replay
        of an already-CLAIMED one — the pending_entry_partial_close
        counterpart of `admit_ordinary_close_reservation`.

        Identity is bound to the *parent* entry reservation's own
        `trigger_signal_envelopes` row (`decision_time`, hence the derived
        `client_order_id`, and `identity_source_id`), never to this close
        reservation's own `trigger_key` — exactly as
        `trg_close_reservation_expected_client_order_id_assignment`'s
        pending_entry_partial_close branch requires. The same CRITICAL-1
        (broker evidence acquired and confirmed coherent before this
        transaction ever opens) and CRITICAL-2 (fresh, independently
        recomputed dual-cap safely-closable-quantity check —
        `_symbol_wide_committed_sell_quantity_scaled` and
        `_parent_fill_and_available_scaled` together, never a caller-
        supplied or previously-computed value) guarantees apply, evaluated
        only on the RESERVED path; a CLAIMED replay only re-verifies its
        already-recorded identity."""
        _require_utc("evaluated_at", evaluated_at)
        broker_evidence = self._broker_evidence_adapter.acquire()
        if not broker_evidence.is_coherent:
            raise IncoherentBrokerEvidenceError(
                f"broker evidence for close_reservation {close_reservation_id!r} did not "
                f"stabilize after {broker_evidence.retry_count} attempt(s) — refusing to admit "
                "against unconfirmed evidence, no transaction opened"
            )

        with self._uow.transaction() as conn:
            canonical_portfolio_snapshot = _merge_journal_evidence(conn, broker_evidence)
            reservation_row = conn.execute(
                "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
                (close_reservation_id,),
            ).fetchone()
            if reservation_row is None:
                raise CloseReservationNotFoundError(
                    f"no close_reservations row for {close_reservation_id!r}"
                )
            if reservation_row["reservation_kind"] != "pending_entry_partial_close" or (
                reservation_row["safety_authorization_id"] is not None
            ):
                raise CloseReservationKindMismatchError(
                    f"close_reservation {close_reservation_id!r} has reservation_kind "
                    f"{reservation_row['reservation_kind']!r} "
                    f"(safety_authorization_id={reservation_row['safety_authorization_id']!r}), "
                    "not a pending_entry_partial_close reservation"
                )

            state = reservation_row["state"]
            if state not in _ADMITTABLE_STATES:
                raise InvalidCloseReservationStateError(
                    f"close_reservation {close_reservation_id!r} is in state {state!r}, "
                    "not RESERVED or CLAIMED"
                )
            if reservation_row["permanently_quarantined_at"] is not None:
                raise InvalidCloseReservationStateError(
                    f"close_reservation {close_reservation_id!r} is permanently quarantined"
                )
            if state == "RESERVED" and reservation_row["expected_client_order_id"] is not None:
                raise ReservationPersistenceInvariantError(
                    f"close_reservation {close_reservation_id!r} is RESERVED but already has "
                    "an expected_client_order_id — a shape this operation's atomic design "
                    "cannot itself produce"
                )

            parent_entry_reservation_id = reservation_row["parent_entry_reservation_id"]
            if parent_entry_reservation_id is None:
                raise ReservationPersistenceInvariantError(
                    f"close_reservation {close_reservation_id!r} is reservation_kind "
                    "pending_entry_partial_close but has no parent_entry_reservation_id"
                )
            parent_row = conn.execute(
                "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
                (parent_entry_reservation_id,),
            ).fetchone()
            if parent_row is None:
                raise ParentEntryReservationNotFoundError(
                    f"no entry_reservations row for parent_entry_reservation_id "
                    f"{parent_entry_reservation_id!r}"
                )
            if (
                parent_row["strategy_id"] != reservation_row["strategy_id"]
                or parent_row["symbol"] != reservation_row["symbol"]
            ):
                raise ParentEntryReservationMismatchError(
                    f"parent entry_reservation {parent_entry_reservation_id!r} has "
                    f"strategy_id/symbol ({parent_row['strategy_id']!r}, {parent_row['symbol']!r}) "
                    f"disagreeing with close_reservation {close_reservation_id!r}'s own "
                    f"({reservation_row['strategy_id']!r}, {reservation_row['symbol']!r})"
                )
            if state == "RESERVED" and (
                parent_row["permanently_quarantined_at"] is not None
                or parent_row["state"] not in _ELIGIBLE_PENDING_PARENT_STATES
                or parent_row["claimed_client_order_id"] is None
            ):
                raise ParentEntryReservationNotEligibleError(
                    f"parent entry_reservation {parent_entry_reservation_id!r} is not eligible "
                    f"to back a pending_entry_partial_close admission "
                    f"(state={parent_row['state']!r}, "
                    f"permanently_quarantined_at={parent_row['permanently_quarantined_at']!r}, "
                    f"claimed_client_order_id={parent_row['claimed_client_order_id']!r})"
                )

            _require_pending_parent_child_binding(
                conn,
                reservation_row,
                parent_row,
                require_live_parent=state != "CLAIMED",
            )

            parent_envelope_row = conn.execute(
                "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (parent_row["trigger_key"],),
            ).fetchone()
            if parent_envelope_row is None:
                raise ParentEntryEnvelopeNotFoundError(
                    f"no trigger_signal_envelopes row for parent entry_reservation "
                    f"{parent_entry_reservation_id!r}'s own trigger_key "
                    f"{parent_row['trigger_key']!r}"
                )
            if (
                parent_envelope_row["strategy_id"] != parent_row["strategy_id"]
                or parent_envelope_row["symbol"] != parent_row["symbol"]
            ):
                raise ParentEntryEnvelopeMismatchError(
                    f"trigger_signal_envelopes row for parent entry_reservation "
                    f"{parent_entry_reservation_id!r}'s trigger_key "
                    f"{parent_row['trigger_key']!r} has strategy_id/symbol "
                    f"({parent_envelope_row['strategy_id']!r}, {parent_envelope_row['symbol']!r}) "
                    f"disagreeing with the parent's own "
                    f"({parent_row['strategy_id']!r}, {parent_row['symbol']!r})"
                )
            if parent_envelope_row["action"] != SignalAction.ENTER_LONG.value:
                raise ParentEntryEnvelopeActionMismatchError(
                    f"parent entry_reservation {parent_entry_reservation_id!r} requires an "
                    f"ENTER_LONG strategy_signal envelope, got "
                    f"action={parent_envelope_row['action']!r}"
                )

            decision_time = _parse_decision_time(parent_envelope_row["decision_time"])
            strategy_id = reservation_row["strategy_id"]
            symbol = reservation_row["symbol"]
            client_order_id = generate_client_order_id(
                strategy_id, symbol, OrderSide.SELL, decision_time
            )
            time_in_force = _resolve_time_in_force(symbol, config_dir=self._config_dir)

            if state == "RESERVED":
                expires_at = _parse_utc_timestamp(
                    "close_reservations.expires_at", reservation_row["expires_at"]
                )
                if evaluated_at >= expires_at:
                    raise CloseReservationExpiredError(
                        f"close_reservation {close_reservation_id!r} expired at "
                        f"{expires_at.isoformat()!r}, evaluated_at={evaluated_at.isoformat()!r}"
                    )

                quantity_scale = reservation_row["quantity_scale"]
                _filled_scaled, cap_b = _parent_fill_and_available_scaled(
                    conn,
                    canonical_portfolio_snapshot,
                    parent_row,
                    exclude_close_reservation_id=close_reservation_id,
                )
                broker_quantity_scaled = _broker_long_quantity_scaled(
                    canonical_portfolio_snapshot, symbol, quantity_scale
                )
                if broker_quantity_scaled <= 0:
                    raise NoBrokerLongHoldingForCloseError(
                        f"close_reservation {close_reservation_id!r}: portfolio_snapshot shows "
                        f"no positive long holding for symbol {symbol!r} — refusing to admit an "
                        "EXIT_LONG close with no order created"
                    )
                other_committed = _symbol_wide_committed_sell_quantity_scaled(
                    conn,
                    canonical_portfolio_snapshot,
                    symbol=symbol,
                    quantity_scale=quantity_scale,
                    exclude_close_reservation_id=close_reservation_id,
                )
                cap_a = broker_quantity_scaled - other_committed
                available_scaled = min(cap_a, cap_b)
                if reservation_row["remaining_quantity"] > available_scaled:
                    raise InsufficientClosableQuantityError(
                        f"close_reservation {close_reservation_id!r} requests "
                        f"remaining_quantity={reservation_row['remaining_quantity']!r} but only "
                        f"{available_scaled!r} (scaled at quantity_scale={quantity_scale!r}) is "
                        f"safely closable: symbol-wide cap={cap_a!r} (broker long "
                        f"{broker_quantity_scaled!r} minus {other_committed!r} already "
                        f"committed), parent-attributable cap={cap_b!r} (of filled "
                        f"{_filled_scaled!r}) for parent entry_reservation "
                        f"{parent_entry_reservation_id!r}"
                    )

            if state == "CLAIMED":
                return self._verify_ordinary_replay(
                    conn,
                    reservation_row,
                    client_order_id,
                    decision_time,
                    time_in_force,
                    parent_row["trigger_key"],
                )
            return self._admit_ordinary_reserved(
                conn,
                reservation_row,
                client_order_id,
                decision_time,
                time_in_force,
                parent_row["trigger_key"],
            )

    # ------------------------------------------------------------------
    # Safety-authorized admission
    # ------------------------------------------------------------------

    def admit_safety_authorized_close_reservation(
        self,
        close_reservation_id: str,
        *,
        order_type: OrderType,
        stop_price: float | None = None,
        limit_price: float | None = None,
        evaluated_at: datetime,
    ) -> CloseReservationRecord:
        """Admits a RESERVED safety-authorized close reservation, or
        idempotently verifies a replay of an already-CLAIMED one.

        The order specification (`order_type`/`stop_price`/`limit_price`) is
        fully, hardenedly validated — exact runtime types, finiteness,
        positivity, STOP-vs-STOP_LIMIT price shape, and the sell
        stop-limit price relationship — before this call ever opens a
        transaction, so an invalid specification can never consume the
        one-shot `hold_safety_authorizations`/`safety_consumption_evidence`
        it would otherwise claim (CRITICAL 2). `evaluated_at` is the one
        caller-supplied canonical UTC evaluation time used for every
        freshness/expiry comparison this call makes — never
        `datetime.now()` as a hidden evaluation authority."""
        _require_utc("evaluated_at", evaluated_at)
        validated_stop_price, validated_limit_price = _validate_safety_order_specification(
            order_type=order_type, stop_price=stop_price, limit_price=limit_price
        )

        with self._uow.transaction() as conn:
            reservation_row = conn.execute(
                "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
                (close_reservation_id,),
            ).fetchone()
            if reservation_row is None:
                raise CloseReservationNotFoundError(
                    f"no close_reservations row for {close_reservation_id!r}"
                )
            if reservation_row["safety_authorization_id"] is None:
                raise CloseReservationKindMismatchError(
                    f"close_reservation {close_reservation_id!r} has no safety_authorization_id "
                    "— not a safety-authorized reservation"
                )

            state = reservation_row["state"]
            if state not in _ADMITTABLE_STATES:
                raise InvalidCloseReservationStateError(
                    f"close_reservation {close_reservation_id!r} is in state {state!r}, "
                    "not RESERVED or CLAIMED"
                )
            if reservation_row["permanently_quarantined_at"] is not None:
                raise InvalidCloseReservationStateError(
                    f"close_reservation {close_reservation_id!r} is permanently quarantined"
                )
            if state == "RESERVED" and reservation_row["expected_client_order_id"] is not None:
                raise ReservationPersistenceInvariantError(
                    f"close_reservation {close_reservation_id!r} is RESERVED but already has "
                    "an expected_client_order_id — a shape this operation's atomic design "
                    "cannot itself produce"
                )

            _require_order_type_supported_for_market(
                reservation_row["symbol"], order_type, config_dir=self._config_dir
            )

            if state == "RESERVED":
                expires_at = _parse_utc_timestamp(
                    "close_reservations.expires_at", reservation_row["expires_at"]
                )
                if evaluated_at >= expires_at:
                    raise CloseReservationExpiredError(
                        f"close_reservation {close_reservation_id!r} expired at "
                        f"{expires_at.isoformat()!r}, evaluated_at={evaluated_at.isoformat()!r}"
                    )

            safety_authorization_id = reservation_row["safety_authorization_id"]
            hsa_row = conn.execute(
                "SELECT * FROM hold_safety_authorizations WHERE safety_authorization_id = ?",
                (safety_authorization_id,),
            ).fetchone()
            if hsa_row is None:
                raise SafetyAuthorizationNotFoundError(
                    f"no hold_safety_authorizations row for {safety_authorization_id!r}"
                )
            self._validate_authorization_basis(reservation_row, hsa_row)
            if state == "RESERVED" and hsa_row["expires_at"] is not None:
                evaluated_at_us = _datetime_to_epoch_us(evaluated_at)
                if hsa_row["expires_at"] <= evaluated_at_us:
                    raise SafetyAuthorizationExpiredAtEvaluationError(
                        f"hold_safety_authorizations {safety_authorization_id!r} expires_at "
                        f"{hsa_row['expires_at']!r} (epoch us) is at or before canonical "
                        f"evaluated_at={evaluated_at.isoformat()!r} "
                        f"({evaluated_at_us!r} epoch us) — refusing to admit close_reservation "
                        f"{close_reservation_id!r}, no order created"
                    )
            if order_type.value != hsa_row["order_type"]:
                raise OrderSpecificationMismatchError(
                    f"order_type {order_type.value!r} disagrees with "
                    f"hold_safety_authorizations {safety_authorization_id!r}'s own "
                    f"order_type {hsa_row['order_type']!r}"
                )

            client_order_id = hsa_row["expected_client_order_id"]

            if state == "CLAIMED":
                return self._verify_safety_replay(
                    conn,
                    reservation_row,
                    hsa_row,
                    client_order_id,
                    order_type,
                    validated_stop_price,
                    validated_limit_price,
                )
            return self._admit_safety_reserved(
                conn,
                reservation_row,
                hsa_row,
                client_order_id,
                order_type,
                validated_stop_price,
                validated_limit_price,
                evaluated_at,
            )

    @staticmethod
    def _validate_authorization_basis(reservation_row: sqlite3.Row, hsa_row: sqlite3.Row) -> None:
        close_reservation_id = reservation_row["close_reservation_id"]
        mismatches: dict[str, tuple[object, object]] = {}
        basis_fields = (
            "trigger_key",
            "position_episode_id",
            "strategy_id",
            "symbol",
            "quantity_scale",
        )
        for field in basis_fields:
            if reservation_row[field] != hsa_row[field]:
                mismatches[field] = (reservation_row[field], hsa_row[field])
        if mismatches:
            raise SafetyAuthorizationNotEligibleError(
                f"hold_safety_authorizations {hsa_row['safety_authorization_id']!r} linked to "
                f"close_reservation {close_reservation_id!r} disagrees with it on: "
                f"{mismatches!r}"
            )

    def _find_eligible_evidence(
        self,
        conn: sqlite3.Connection,
        reservation_row: sqlite3.Row,
        hsa_row: sqlite3.Row,
        evaluated_at_us: int,
    ) -> sqlite3.Row:
        close_reservation_id = reservation_row["close_reservation_id"]
        safety_authorization_id = hsa_row["safety_authorization_id"]
        evidence_row = conn.execute(
            "SELECT * FROM safety_consumption_evidence WHERE safety_authorization_id = ? "
            "AND linked_close_reservation_id = ? AND consumed_by_close_reservation_id IS NULL "
            "ORDER BY attempt_number DESC LIMIT 1",
            (safety_authorization_id, close_reservation_id),
        ).fetchone()
        if evidence_row is None:
            raise ConsumptionEvidenceNotFoundError(
                f"no unconsumed safety_consumption_evidence row for safety_authorization "
                f"{safety_authorization_id!r} linked to close_reservation "
                f"{close_reservation_id!r} — production computation of this evidence is not "
                "yet implemented (see phase7b_close_reservation_store module docstring)"
            )
        problems: dict[str, tuple[object, object]] = {}
        if evidence_row["verifier_status"] != "VERIFIED":
            problems["verifier_status"] = (evidence_row["verifier_status"], "VERIFIED")
        if evidence_row["instrument_policy_hash"] != hsa_row["instrument_policy_hash"]:
            problems["instrument_policy_hash"] = (
                evidence_row["instrument_policy_hash"],
                hsa_row["instrument_policy_hash"],
            )
        if evidence_row["quantity_scale"] != hsa_row["quantity_scale"]:
            problems["quantity_scale"] = (evidence_row["quantity_scale"], hsa_row["quantity_scale"])
        if evidence_row["quantity_increment_scaled"] != hsa_row["quantity_increment_scaled"]:
            problems["quantity_increment_scaled"] = (
                evidence_row["quantity_increment_scaled"],
                hsa_row["quantity_increment_scaled"],
            )
        if evidence_row["final_quantized_quantity"] != reservation_row["granted_quantity"]:
            problems["final_quantized_quantity"] = (
                evidence_row["final_quantized_quantity"],
                reservation_row["granted_quantity"],
            )
        if evidence_row["computed_at"] > evaluated_at_us:
            problems["computed_at"] = (evidence_row["computed_at"], evaluated_at_us)
        if evidence_row["valid_until_at"] <= evaluated_at_us:
            problems["valid_until_at"] = (evidence_row["valid_until_at"], evaluated_at_us)
        if problems:
            raise ConsumptionEvidenceNotEligibleError(
                f"safety_consumption_evidence {evidence_row['consumption_evidence_id']!r} is "
                f"not eligible to back this claim: {problems!r}"
            )
        return evidence_row

    def _verify_safety_replay(
        self,
        conn: sqlite3.Connection,
        reservation_row: sqlite3.Row,
        hsa_row: sqlite3.Row,
        client_order_id: str,
        order_type: OrderType,
        stop_price: float,
        limit_price: float | None,
    ) -> CloseReservationRecord:
        close_reservation_id = reservation_row["close_reservation_id"]
        safety_authorization_id = hsa_row["safety_authorization_id"]
        if (
            reservation_row["expected_client_order_id"] != client_order_id
            or reservation_row["claimed_client_order_id"] != client_order_id
            or reservation_row["client_order_id_scheme"] != "safety_authorization_v1"
            or reservation_row["client_order_id_scheme_version"] != 1
            or reservation_row["identity_source_type"] != "safety_authorization"
            or reservation_row["identity_source_id"] != safety_authorization_id
            or reservation_row["consumption_evidence_id"] is None
        ):
            raise IdentityConflictError(
                f"close_reservation {close_reservation_id!r} is CLAIMED but its persisted "
                "identity disagrees with the independently recomputed canonical identity"
            )

        # Reciprocal-link corruption check: a genuinely CLAIMED safety close
        # must have consumed exactly this hold_safety_authorizations row and
        # exactly its own linked safety_consumption_evidence row, at matching
        # client_order_id/timestamp. Any disagreement is corrupt persisted
        # state, never silently trusted (IMPORTANT 5).
        if (
            hsa_row["state"] != "CONSUMED"
            or hsa_row["consumed_close_reservation_id"] != close_reservation_id
            or hsa_row["consumed_client_order_id"] != client_order_id
            or hsa_row["consumed_at"] != reservation_row["claimed_at"]
        ):
            raise IdentityConflictError(
                f"close_reservation {close_reservation_id!r} is CLAIMED but "
                f"hold_safety_authorizations {safety_authorization_id!r} does not reciprocally "
                "show it CONSUMED at matching client_order_id/timestamp"
            )
        evidence_row = conn.execute(
            "SELECT * FROM safety_consumption_evidence WHERE consumption_evidence_id = ?",
            (reservation_row["consumption_evidence_id"],),
        ).fetchone()
        if (
            evidence_row is None
            or evidence_row["safety_authorization_id"] != safety_authorization_id
            or evidence_row["linked_close_reservation_id"] != close_reservation_id
            or evidence_row["consumed_by_close_reservation_id"] != close_reservation_id
            or evidence_row["consumed_at"] != reservation_row["claimed_at"]
        ):
            raise IdentityConflictError(
                f"close_reservation {close_reservation_id!r} is CLAIMED but its linked "
                "safety_consumption_evidence does not reciprocally show it consumed at a "
                "matching timestamp"
            )

        order_row = conn.execute(
            "SELECT * FROM orders WHERE client_order_id = ?", (client_order_id,)
        ).fetchone()
        if order_row is None:
            raise ReservationPersistenceInvariantError(
                f"close_reservation {close_reservation_id!r} is CLAIMED at "
                f"{client_order_id!r} but no orders row exists"
            )

        expected_quantity = float(
            from_scaled_int(
                reservation_row["remaining_quantity"], reservation_row["quantity_scale"]
            )
        )
        time_in_force = _resolve_time_in_force(
            reservation_row["symbol"], config_dir=self._config_dir
        )
        expected_canonical_identity = _build_safety_canonical_identity(
            reservation_row["strategy_id"], reservation_row["symbol"], safety_authorization_id
        )
        expected = {
            "canonical_identity": expected_canonical_identity,
            "strategy_id": reservation_row["strategy_id"],
            "symbol": reservation_row["symbol"],
            "side": OrderSide.SELL.value,
            "quantity": expected_quantity,
            "order_type": order_type.value,
            "time_in_force": time_in_force,
            "limit_price": limit_price,
            "stop_price": stop_price,
        }
        mismatches = {
            field: (order_row[field], expected[field])
            for field in expected
            if order_row[field] != expected[field]
        }
        if mismatches:
            raise OrderJournalConflictError(
                f"orders row {client_order_id!r} disagrees with close_reservation "
                f"{close_reservation_id!r}'s recomputed values on: {mismatches!r}"
            )
        return _row_to_record(reservation_row)

    def _admit_safety_reserved(
        self,
        conn: sqlite3.Connection,
        reservation_row: sqlite3.Row,
        hsa_row: sqlite3.Row,
        client_order_id: str,
        order_type: OrderType,
        stop_price: float,
        limit_price: float | None,
        evaluated_at: datetime,
    ) -> CloseReservationRecord:
        close_reservation_id = reservation_row["close_reservation_id"]
        safety_authorization_id = hsa_row["safety_authorization_id"]
        strategy_id = reservation_row["strategy_id"]
        symbol = reservation_row["symbol"]
        claimed_at = now_epoch_us()

        evidence_row = self._find_eligible_evidence(
            conn, reservation_row, hsa_row, _datetime_to_epoch_us(evaluated_at)
        )

        existing_order = conn.execute(
            "SELECT status FROM orders WHERE client_order_id = ?", (client_order_id,)
        ).fetchone()
        if existing_order is not None:
            if existing_order["status"] == "pending_submit":
                raise PreexistingOrderConflictError(
                    f"an orders row already exists at {client_order_id!r} (status "
                    f"pending_submit) while close_reservation {close_reservation_id!r} is "
                    "still RESERVED"
                )
            raise PreexistingOrderBypassedAdmissionError(
                f"an orders row already exists at {client_order_id!r} with status "
                f"{existing_order['status']!r} (past pending_submit) while close_reservation "
                f"{close_reservation_id!r} is still RESERVED — this order may have already "
                "reached the broker without passing through risk admission"
            )

        conn.execute(
            "UPDATE close_reservations SET expected_client_order_id = ?, "
            "client_order_id_scheme = 'safety_authorization_v1', "
            "client_order_id_scheme_version = 1, "
            "identity_source_type = 'safety_authorization', identity_source_id = ? "
            "WHERE close_reservation_id = ?",
            (client_order_id, safety_authorization_id, close_reservation_id),
        )

        quantity = float(
            from_scaled_int(
                reservation_row["remaining_quantity"], reservation_row["quantity_scale"]
            )
        )
        time_in_force = _resolve_time_in_force(symbol, config_dir=self._config_dir)
        canonical_identity = _build_safety_canonical_identity(
            strategy_id, symbol, safety_authorization_id
        )
        now = _now_iso()
        conn.execute(
            """
            INSERT INTO orders (
                client_order_id, canonical_identity, strategy_id, symbol, side,
                quantity, order_type, time_in_force, status, limit_price, stop_price,
                broker_order_id, filled_quantity, filled_avg_price, submitted_at,
                updated_at, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending_submit', ?, ?, NULL, 0, NULL, NULL, ?, ?)
            """,
            (
                client_order_id,
                canonical_identity,
                strategy_id,
                symbol,
                OrderSide.SELL.value,
                quantity,
                order_type.value,
                time_in_force,
                limit_price,
                stop_price,
                now,
                now,
            ),
        )

        try:
            conn.execute(
                "UPDATE close_reservations SET "
                "claimed_client_order_id = expected_client_order_id, claimed_at = ?, "
                "state = 'CLAIMED', consumption_evidence_id = ? WHERE close_reservation_id = ?",
                (claimed_at, evidence_row["consumption_evidence_id"], close_reservation_id),
            )
        except sqlite3.IntegrityError as exc:
            raise ReservationPersistenceInvariantError(
                f"claim of close_reservation {close_reservation_id!r} was rejected despite "
                f"passing every precondition this module checks: {exc}"
            ) from exc

        final_row = conn.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
            (close_reservation_id,),
        ).fetchone()
        if final_row is None:
            raise ReservationPersistenceInvariantError(
                f"just-admitted close_reservation {close_reservation_id!r} could not be read "
                "back in the same transaction"
            )
        return _row_to_record(final_row)

    # ------------------------------------------------------------------
    # Release
    # ------------------------------------------------------------------

    def release_close_reservation(
        self, close_reservation_id: str, *, release_reason: str = _ONLY_RELEASE_REASON
    ) -> CloseReservationRecord:
        if release_reason != _ONLY_RELEASE_REASON:
            raise ReleaseReasonNotPermittedError(
                f"release_reason must be {_ONLY_RELEASE_REASON!r}, got {release_reason!r} — "
                "every other schema-legal release reason is produced only by a reciprocal "
                "database trigger or the Phase 7B migration"
            )

        with self._uow.transaction() as conn:
            reservation_row = conn.execute(
                "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
                (close_reservation_id,),
            ).fetchone()
            if reservation_row is None:
                raise CloseReservationNotFoundError(
                    f"no close_reservations row for {close_reservation_id!r}"
                )
            if reservation_row["state"] == "RELEASED":
                if reservation_row["release_reason"] == release_reason:
                    return _row_to_record(reservation_row)
                raise CloseReservationReleaseConflictError(
                    f"close_reservation {close_reservation_id!r} is already RELEASED with "
                    f"release_reason={reservation_row['release_reason']!r}, which disagrees "
                    f"with this replay's own release_reason={release_reason!r}"
                )
            if reservation_row["state"] != "RESERVED":
                raise InvalidCloseReservationStateError(
                    f"close_reservation {close_reservation_id!r} is in state "
                    f"{reservation_row['state']!r}, not RESERVED"
                )

            conn.execute(
                "UPDATE close_reservations SET state = 'RELEASED', released_at = ?, "
                "release_reason = ? WHERE close_reservation_id = ?",
                (_now_iso(), release_reason, close_reservation_id),
            )
            final_row = conn.execute(
                "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
                (close_reservation_id,),
            ).fetchone()
            if final_row is None:
                raise ReservationPersistenceInvariantError(
                    f"just-released close_reservation {close_reservation_id!r} could not be "
                    "read back in the same transaction"
                )
            return _row_to_record(final_row)


# ---------------------------------------------------------------------------
# Task 5C2 — the one narrow, underscore-private protective-exit supersession
# composition seam (task-5c2-prepare-brief.md / task-5c2-rebuild-brief.md /
# task-5c2-review-report.md Important 3). Never exported from the admission
# package `__init__`, never given a public/non-underscored name, and never
# accepts a caller-supplied exclusion list, bypass boolean, or callback —
# the only thing it excludes from ordinary symbol-wide closability is the
# exact protective target order it has itself independently proven, from
# `conn` alone, is genuinely being superseded.
# ---------------------------------------------------------------------------


def _authenticate_protective_supersession_evidence(
    conn: sqlite3.Connection,
    broker_evidence: BrokerOnlyEvidence,
    *,
    protective_close_reservation_id: str,
    position_episode_id: str,
    parent_entry_reservation_id: str,
    strategy_id: str,
    symbol: str,
    quantity_scale: int,
    price_scale: int,
    granted_quantity: int,
) -> str:
    """Independently proves the exact real Phase 7C protective-exit
    relationship graph a proposed handoff claims -- the exact SUBMITTED
    protective close reservation, its ACTIVE protective stop, the parent
    entry's CONVERTED contingent protective authorization and resolved OTO
    child, the OPEN position episode, and the parent entry reservation
    itself -- purely from `conn` and independently re-acquired
    `broker_evidence`, never trusting that any caller already checked.
    Returns the protective target's own `claimed_client_order_id` once
    every relationship below has been proven; raises
    `ProtectiveSupersessionEvidenceError` (or a more specific existing
    Phase 7C not-found/state exception) the moment any proof fails,
    before anything is created or claimed."""
    reservation_row = conn.execute(
        "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
        (protective_close_reservation_id,),
    ).fetchone()
    if reservation_row is None:
        raise CloseReservationNotFoundError(
            f"no close_reservations row for {protective_close_reservation_id!r}"
        )
    if reservation_row["reservation_kind"] != "protective_stop":
        raise CloseReservationKindMismatchError(
            f"close_reservation {protective_close_reservation_id!r} has reservation_kind "
            f"{reservation_row['reservation_kind']!r}, not protective_stop"
        )
    if reservation_row["state"] != "SUBMITTED":
        raise InvalidCloseReservationStateError(
            f"close_reservation {protective_close_reservation_id!r} is in state "
            f"{reservation_row['state']!r}, not SUBMITTED"
        )
    basis_mismatches = {
        field: (reservation_row[field], expected)
        for field, expected in (
            ("position_episode_id", position_episode_id),
            ("parent_entry_reservation_id", parent_entry_reservation_id),
            ("strategy_id", strategy_id),
            ("symbol", symbol),
            ("quantity_scale", quantity_scale),
            ("price_scale", price_scale),
            ("granted_quantity", granted_quantity),
        )
        if reservation_row[field] != expected
    }
    if basis_mismatches:
        raise ProtectiveSupersessionEvidenceError(
            f"close_reservation {protective_close_reservation_id!r} disagrees with the "
            f"requested supersession's own basis: {basis_mismatches!r}"
        )
    target_client_order_id = reservation_row["claimed_client_order_id"]
    if target_client_order_id is None:
        raise ReservationPersistenceInvariantError(
            f"close_reservation {protective_close_reservation_id!r} is SUBMITTED but has no "
            "claimed_client_order_id"
        )

    stop_row = conn.execute(
        "SELECT * FROM protective_stops WHERE close_reservation_id = ?",
        (protective_close_reservation_id,),
    ).fetchone()
    if stop_row is None or stop_row["state"] != "ACTIVE":
        raise ProtectiveSupersessionEvidenceError(
            f"no ACTIVE protective_stops row for close_reservation "
            f"{protective_close_reservation_id!r}"
        )
    stop_mismatches = {
        field: (stop_row[field], expected)
        for field, expected in (
            ("position_episode_id", position_episode_id),
            ("parent_entry_reservation_id", parent_entry_reservation_id),
            ("quantity_scale", quantity_scale),
            ("price_scale", price_scale),
            ("covered_quantity", granted_quantity),
        )
        if stop_row[field] != expected
    }
    if stop_mismatches:
        raise ProtectiveSupersessionEvidenceError(
            f"protective_stops {stop_row['protective_stop_id']!r} disagrees with the "
            f"requested supersession's own basis: {stop_mismatches!r}"
        )

    episode_row = conn.execute(
        "SELECT * FROM position_episodes WHERE position_episode_id = ?",
        (position_episode_id,),
    ).fetchone()
    if episode_row is None:
        raise PositionEpisodeNotFoundError(f"no position_episodes row for {position_episode_id!r}")
    if episode_row["state"] != "OPEN":
        raise PositionEpisodeNotOpenError(
            f"position_episode {position_episode_id!r} is in state {episode_row['state']!r}, "
            "not OPEN"
        )
    if (
        episode_row["strategy_id"] != strategy_id
        or episode_row["symbol"] != symbol
        or episode_row["quantity_scale"] != quantity_scale
    ):
        raise ProtectiveSupersessionEvidenceError(
            f"position_episode {position_episode_id!r} disagrees with the requested "
            "supersession's own strategy_id/symbol/quantity_scale"
        )

    parent_row = conn.execute(
        "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
        (parent_entry_reservation_id,),
    ).fetchone()
    if parent_row is None:
        raise ParentEntryReservationNotFoundError(
            f"no entry_reservations row for {parent_entry_reservation_id!r}"
        )
    if (
        parent_row["strategy_id"] != strategy_id
        or parent_row["symbol"] != symbol
        or parent_row["quantity_scale"] != quantity_scale
        or parent_row["price_scale"] != price_scale
        or parent_row["claimed_client_order_id"] is None
    ):
        raise ProtectiveSupersessionEvidenceError(
            f"entry_reservation {parent_entry_reservation_id!r} disagrees with the requested "
            "supersession's own basis"
        )

    oto_row = conn.execute(
        "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
        (parent_entry_reservation_id,),
    ).fetchone()
    if oto_row is None or oto_row["state"] != "CONVERTED":
        raise ProtectiveSupersessionEvidenceError(
            "no CONVERTED contingent_protective_authorizations row for entry_reservation "
            f"{parent_entry_reservation_id!r}"
        )
    if (
        oto_row["position_episode_id"] != position_episode_id
        or oto_row["strategy_id"] != strategy_id
        or oto_row["symbol"] != symbol
    ):
        raise ProtectiveSupersessionEvidenceError(
            f"contingent_protective_authorizations {oto_row['contingent_authorization_id']!r} "
            "disagrees with the requested supersession's own basis"
        )

    child_row = conn.execute(
        "SELECT oec.* FROM oto_children oc "
        "JOIN oto_expected_children oec ON oec.expected_child_spec_id = oc.expected_child_spec_id "
        "WHERE oc.child_client_order_id = ?",
        (target_client_order_id,),
    ).fetchone()
    if (
        child_row is None
        or child_row["contingent_authorization_id"] != oto_row["contingent_authorization_id"]
    ):
        raise ProtectiveSupersessionEvidenceError(
            f"orders {target_client_order_id!r} is not the resolved OTO child of "
            f"contingent_protective_authorizations {oto_row['contingent_authorization_id']!r}"
        )

    target_row = conn.execute(
        "SELECT * FROM orders WHERE client_order_id = ?", (target_client_order_id,)
    ).fetchone()
    if target_row is None:
        raise ReservationPersistenceInvariantError(
            f"close_reservation {protective_close_reservation_id!r}'s claimed_client_order_id "
            f"{target_client_order_id!r} has no orders row"
        )
    if target_row["status"] != "submitted" or target_row["filled_quantity"] != 0:
        raise ProtectiveSupersessionEvidenceError(
            f"orders {target_client_order_id!r} is not local submitted/zero-fill "
            f"(status={target_row['status']!r}, filled_quantity={target_row['filled_quantity']!r})"
        )
    if child_row["order_type"] != target_row["order_type"]:
        raise ProtectiveSupersessionEvidenceError(
            f"oto_expected_children order_type {child_row['order_type']!r} disagrees with "
            f"orders {target_client_order_id!r}'s own order_type {target_row['order_type']!r}"
        )

    broker_matches = [
        order
        for order in broker_evidence.broker_open_orders
        if order.client_order_id == target_client_order_id
    ]
    if len(broker_matches) != 1:
        raise ProtectiveSupersessionEvidenceError(
            f"expected exactly one stabilized broker-open order for {target_client_order_id!r}, "
            f"found {len(broker_matches)}"
        )
    broker_order = broker_matches[0]
    if type(broker_order) is not Order:
        raise ProtectiveSupersessionEvidenceError(
            f"broker-open order for {target_client_order_id!r} has unexpected runtime type "
            f"{type(broker_order)!r}"
        )
    if (
        broker_order.symbol != symbol
        or broker_order.side.value != "sell"
        or broker_order.status.value != "submitted"
        or broker_order.filled_quantity != 0
        or broker_order.broker_order_id != target_row["broker_order_id"]
        or broker_order.quantity != target_row["quantity"]
        or broker_order.order_type.value != target_row["order_type"]
        or broker_order.time_in_force.value != target_row["time_in_force"]
        or broker_order.stop_price != target_row["stop_price"]
        or broker_order.limit_price != target_row["limit_price"]
        or broker_order.filled_avg_price != target_row["filled_avg_price"]
    ):
        raise ProtectiveSupersessionEvidenceError(
            f"stabilized broker-open order for {target_client_order_id!r} disagrees with the "
            "durable local target order row's own economics"
        )

    return target_client_order_id


def _prepare_protective_exit_supersession_on_connection(
    close_store: Phase7BCloseReservationStore,
    conn: sqlite3.Connection,
    *,
    trigger_key: str,
    position_episode_id: str,
    parent_entry_reservation_id: str,
    strategy_id: str,
    symbol: str,
    quantity_scale: int,
    price_scale: int,
    granted_quantity: int,
    protective_close_reservation_id: str,
    evaluated_at: datetime,
    expires_at: datetime,
    broker_evidence: BrokerOnlyEvidence,
) -> CloseReservationRecord:
    """The one narrow, underscore-private composition seam Task 5C2's
    `ProtectiveExitHandoffStore.prepare()` is permitted to use to create and
    admit a strategy-exit close reservation that excludes the exact
    protective target order it supersedes from ordinary symbol-wide
    closability -- never a public exclusion/bypass/callback capability
    (task-5c2-review-report.md Important 3). Always independently proves the
    full relationship graph itself (`_authenticate_protective_supersession_
    evidence`) before creating or admitting anything; a direct hostile call
    missing any proof creates nothing."""
    target_client_order_id = _authenticate_protective_supersession_evidence(
        conn,
        broker_evidence,
        protective_close_reservation_id=protective_close_reservation_id,
        position_episode_id=position_episode_id,
        parent_entry_reservation_id=parent_entry_reservation_id,
        strategy_id=strategy_id,
        symbol=symbol,
        quantity_scale=quantity_scale,
        price_scale=price_scale,
        granted_quantity=granted_quantity,
    )
    new_reservation = close_store._create_strategy_exit_reservation_on_connection(
        conn,
        trigger_key=trigger_key,
        position_episode_id=position_episode_id,
        strategy_id=strategy_id,
        symbol=symbol,
        quantity_scale=quantity_scale,
        granted_quantity=granted_quantity,
        requested_quantity=granted_quantity,
        price_scale=price_scale,
        expires_at=expires_at,
        parent_entry_reservation_id=parent_entry_reservation_id,
        created_at=evaluated_at,
        supersedes_close_reservation_id=protective_close_reservation_id,
    )
    return close_store._admit_ordinary_close_reservation_on_connection(
        conn,
        new_reservation.close_reservation_id,
        evaluated_at=evaluated_at,
        broker_evidence=broker_evidence,
        clock_at=evaluated_at,
        protective_client_order_id_to_exclude=target_client_order_id,
    )


def _confirm_protective_exit_supersession_on_connection(
    conn: sqlite3.Connection,
    *,
    strategy_exit_close_reservation_id: str,
    superseded_close_reservation_id: str,
    protective_stop_id: str,
    position_episode_id: str,
    parent_entry_reservation_id: str,
    strategy_id: str,
    symbol: str,
    quantity_scale: int,
    price_scale: int,
    granted_quantity: int,
) -> None:
    """The "confirm" half of the protective-exit supersession lifecycle,
    mirroring `_prepare_protective_exit_supersession_on_connection`'s
    "prepare" half (Phase 8 Task 5D): durably stages the strategy-exit
    close_reservations row's SUBMITTED claim and the superseded
    protective_stops row's SUPERSEDED projection that a genuinely CONFIRMED
    protective-stop replacement requires, before
    `ProtectiveExitHandoffStore.resolve()`'s own fresh authentication will
    accept it (`ProtectiveExitHandoffStore.stage_confirmed_replacement`'s
    sole caller).

    Never trusts a caller-supplied identity: independently re-derives and
    verifies the exact CLAIMED strategy-exit close reservation and ACTIVE
    superseded protective stop this confirmation targets against `conn`'s
    own durable rows before writing anything, and fails closed with zero DML
    on any mismatch or unexpected state. Idempotent: an already-SUBMITTED/
    SUPERSEDED durable projection matching these exact identities is a
    zero-DML no-op, never a duplicate write."""
    reservation_row = conn.execute(
        "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
        (strategy_exit_close_reservation_id,),
    ).fetchone()
    if reservation_row is None:
        raise CloseReservationNotFoundError(
            f"no close_reservations row for {strategy_exit_close_reservation_id!r}"
        )
    if reservation_row["reservation_kind"] != "strategy_exit":
        raise CloseReservationKindMismatchError(
            f"close_reservation {strategy_exit_close_reservation_id!r} has reservation_kind "
            f"{reservation_row['reservation_kind']!r}, not strategy_exit"
        )
    basis_mismatches = {
        field: (reservation_row[field], expected)
        for field, expected in (
            ("position_episode_id", position_episode_id),
            ("parent_entry_reservation_id", parent_entry_reservation_id),
            ("strategy_id", strategy_id),
            ("symbol", symbol),
            ("quantity_scale", quantity_scale),
            ("price_scale", price_scale),
            ("granted_quantity", granted_quantity),
            ("supersedes_close_reservation_id", superseded_close_reservation_id),
        )
        if reservation_row[field] != expected
    }
    if basis_mismatches:
        raise ProtectiveSupersessionEvidenceError(
            f"close_reservation {strategy_exit_close_reservation_id!r} disagrees with the "
            f"requested confirmation's own basis: {basis_mismatches!r}"
        )

    stop_row = conn.execute(
        "SELECT * FROM protective_stops WHERE protective_stop_id = ?", (protective_stop_id,)
    ).fetchone()
    if stop_row is None:
        raise ProtectiveSupersessionEvidenceError(
            f"no protective_stops row for {protective_stop_id!r}"
        )
    # `covered_quantity` is state-dependent (ACTIVE: still `granted_quantity`;
    # SUPERSEDED: already released to zero by a prior staging call) -- never
    # compared against a single fixed expectation regardless of state.
    stop_mismatches = {
        field: (stop_row[field], expected)
        for field, expected in (
            ("close_reservation_id", superseded_close_reservation_id),
            ("position_episode_id", position_episode_id),
            ("parent_entry_reservation_id", parent_entry_reservation_id),
            ("quantity_scale", quantity_scale),
            ("price_scale", price_scale),
        )
        if stop_row[field] != expected
    }
    if stop_mismatches:
        raise ProtectiveSupersessionEvidenceError(
            f"protective_stops {protective_stop_id!r} disagrees with the requested "
            f"confirmation's own basis: {stop_mismatches!r}"
        )

    if reservation_row["state"] == "SUBMITTED" and stop_row["state"] == "SUPERSEDED":
        if stop_row["covered_quantity"] != 0:
            raise ProtectiveSupersessionEvidenceError(
                f"protective_stops {protective_stop_id!r} is SUPERSEDED with a nonzero "
                "covered_quantity"
            )
        # Already staged (or already resolved -- resolve()'s own release
        # triggers never touch protective_stops/exit-reservation state) --
        # replay-safe zero-DML no-op.
        return
    if reservation_row["state"] != "CLAIMED":
        raise InvalidCloseReservationStateError(
            f"close_reservation {strategy_exit_close_reservation_id!r} is in state "
            f"{reservation_row['state']!r}, not CLAIMED"
        )
    if stop_row["state"] != "ACTIVE" or stop_row["covered_quantity"] != granted_quantity:
        raise ProtectiveSupersessionEvidenceError(
            f"protective_stops {protective_stop_id!r} is not ACTIVE with the requested "
            "confirmation's own granted_quantity as its covered_quantity"
        )

    conn.execute(
        "UPDATE close_reservations SET state = 'SUBMITTED' WHERE close_reservation_id = ?",
        (strategy_exit_close_reservation_id,),
    )
    conn.execute(
        "UPDATE protective_stops SET state = 'SUPERSEDED', covered_quantity = 0 "
        "WHERE protective_stop_id = ?",
        (protective_stop_id,),
    )
