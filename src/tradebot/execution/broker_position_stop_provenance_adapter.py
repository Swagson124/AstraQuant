"""Read-only SQLite resolver for a broker-held SPY/QQQ position's own
protective-stop-distance provenance (independent-review remediation, 6th
round Finding 3; rewritten for 7th round Findings 1/2/4, 8th round Finding
1, and 9th round Findings 1/2/3).

PROJECT.md §20's honest carry-forward left every real broker-held SPY/QQQ
position fail-closed with ``MissingStopDistanceProvenanceError`` -- safe,
but incomplete: an ordinary reconciled holding blocked every new entry,
and the SPY+QQQ combined open-risk cap could never be evaluated at all
once either symbol had a real position. This module supplies the missing,
narrow, durable authority.

Long-only fail-closed quantity (9th round Finding 1): PROJECT.md's current
strategies are explicitly long-only. A broker-reported non-positive
(zero, or negative/short) ``Position.quantity`` fails closed immediately,
before any schema evidence is even read -- never resolved via absolute
value, which would wrongly treat a SELL stop as protecting a short (a
SELL *increases* a short position; it does not protect one). No
speculative short-position path is ever built.

Broker-groundedness (7th round Finding 1): a local ``protective_stops``
ACTIVE row is never, by itself, sufficient provenance -- it is journal
intent, not confirmation. This resolver requires exactly one currently
live (nonterminal, working) broker-side protective SELL stop/stop-limit
order -- drawn from the same canonical ``PortfolioSnapshot.broker_open_
orders`` the composing caller already acquired via one
``BrokerEvidenceAdapter.acquire()`` call, never a fresh broker read or
transaction here -- whose symbol/quantity/stop-price exactly agree with
the local chain, and whose identity is reached only through a fully
proven local chain: the one currently-OPEN ``position_episodes`` row;
its one genuinely FILLED/PARTIALLY_FILLED parent ``entry_reservations``
row; the one claimed/submitted/active ``close_reservations`` row (kind
``protective_stop``) whose ``claimed_client_order_id`` names that exact
broker order; and the one ACTIVE ``protective_stops`` row naming all of
the above and the same stop price. A position protected only by a
``post_fill_best_effort_synthetic`` (software-managed, no resting broker
order) protective stop has no broker order to verify against and is
refused rather than guessed -- this resolver supports only the
broker-order-backed protection paths this schema can actually prove.

Complete local/OTO identity binding (9th round Finding 2): the entry
order's own ``strategy_id``/``order_type``/``quantity``/
``filled_quantity``/``limit_price``/``canonical_identity``, the close
order's own ``strategy_id``/``order_type``/``canonical_identity``, and
the full ``oto_expected_children``/``contingent_protective_
authorizations`` economic/identity chain are all bound to the already-
proven episode/reservation identity and to each other -- never left
entirely unchecked or checked only by loose set membership. Every entry
order is journaled as a `limit` BUY order (both
``phase7b_entry_reservation_store._resolve_execution_terms``'s equity
mapping and ``AdmissionStore.t2a_presubmit_admission``'s OTO path agree:
`order_type="limit"` for SPY/QQQ), and its `quantity`/`limit_price`
always equal ``entry_reservations.original_quantity``/``max_limit_price``
exactly (``phase7b_entry_reservation_store._admit_reserved`` sets both
directly from the reservation). ``orders.canonical_identity`` is proven
via a prefix cross-check against the same ``strategy_id``/``symbol``/
``side`` already established for that row (the exact ``decision_time``
segment is not independently reconstructible from this schema and is not
asserted on).

Partial protective-fill lifecycle (9th round Finding 3): a genuinely
partial protective-stop fill (entry fully filled, protective stop
partially filled/resting, current broker position reduced accordingly)
is a legitimate, reconcilable state -- the covering invariant is ``entry
filled_quantity - close (exit) filled_quantity == covered_quantity``,
computed with exact context-independent arithmetic
(``core.exposure_ledger._exact_difference``, which itself rejects an
impossible negative result), never the narrower ``entry filled_quantity
== covered_quantity`` the prior round enforced. ``close remaining_
quantity == covered_quantity`` remains separately required. A close
reservation's own ``granted_quantity`` can never exceed the entry's own
``filled_quantity`` -- a close reservation is never authorized to sell
more than was actually bought.

Broker entry-price authority (7th round Finding 2): the open-risk stop
distance is always derived from the broker-reported ``Position.avg_entry_
price`` -- never the local ``position_episodes.actual_avg_entry_price``
alone. The local value is still read and required to agree with the
broker's exactly (a real, if convenient, integrity cross-check available
from what is already persisted); any disagreement -- in either
direction -- fails closed rather than silently trusting either source
alone or averaging/preferring the local figure.

All price/quantity subtraction and comparison in this module is exact,
scaled-integer/coefficient arithmetic via ``core.exposure_ledger.
_exact_difference``/``_exact_product`` -- never the ambient-context-
consulting Decimal ``-`` operator (7th round Finding 4).

Broker remains the sole source of truth for the position's existence and
quantity (CLAUDE.md rule #5); SQLite here supplies journaled provenance
only when identity/quantity/episode/order relationships are all proven,
never a caller-supplied or recomputed stop value. Mirrors
``execution.spy_qqq_open_risk_adapter.SpyQqqOpenRiskAdapter``'s own
one-read, caller-owned-connection contract exactly: one query, no own
transaction guarantee (the composing caller already holds one), fail-
closed translation of every ``sqlite3.Error``. No second broker call or
database transaction/read pass is ever opened by this module.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from decimal import Decimal

from pydantic import ValidationError

from tradebot.core.exposure_ledger import _exact_difference, _exact_product
from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, Position
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.core.spy_qqq_open_risk_evidence import PositionStopRiskEvidence

_ACTIVE_PROTECTIVE_STOP_STATE = "ACTIVE"
_OPEN_EPISODE_STATE = "OPEN"

_BROKER_GROUNDED_PROTECTION_MODES = frozenset(
    {"oto_stop_attached", "post_fill_best_effort_broker_stop"}
)
"""The only ``protective_stops.protection_mode`` values this resolver can
ever prove against a broker order. ``post_fill_best_effort_synthetic`` is
a software-managed stop with no resting broker order to verify -- there is
no provable broker-grounded path for it, so it is refused, never treated
as equivalent (independent-review remediation, 7th round, Finding 1)."""

_FILLED_ENTRY_RESERVATION_STATES = frozenset({"FILLED", "PARTIALLY_FILLED"})
"""A protective stop can only genuinely protect shares that were actually
acquired -- an unfilled (``RESERVED``/``CLAIMED``/``SUBMITTED``) or
released/cancelled entry reservation can never justify an existing
broker position's stop provenance."""

_ACTIVE_CLOSE_RESERVATION_STATES = frozenset({"CLAIMED", "SUBMITTED", "PARTIALLY_FILLED"})
"""An unclaimed ``RESERVED`` close intent has never been submitted to the
broker and names no order; ``RELEASED``/``UNCONFIRMED``/
``CANCELLATION_PENDING`` are all abandoned or in-doubt. ``FILLED`` means
the close has already fully executed -- the position it protected should
already be closed, so a broker still reporting the position open under a
``FILLED`` close reservation is exactly the 8th-round Finding 1 exploit,
never treated as still-active coverage. Only a close reservation that has
actually been claimed and has not yet fully executed can be cross-checked
against a still-open broker position."""

_BUY_ORDER_SIDE = "buy"
_SELL_ORDER_SIDE = "sell"
_LIVE_ENTRY_ORDER_STATUSES = frozenset({"filled", "partially_filled"})
_PROTECTIVE_ORDER_TYPE_TEXT = frozenset({"stop", "stop_limit"})

_LIVE_PROTECTIVE_ORDER_STATUSES = frozenset({OrderStatus.SUBMITTED, OrderStatus.PARTIALLY_FILLED})
"""The only broker order statuses this resolver treats as a currently
live, working protective stop. ``HELD`` (a contingent OTO child not yet
workable) is deliberately excluded: this resolver only ever runs once the
parent entry reservation is FILLED/PARTIALLY_FILLED, at which point a
genuinely active OTO stop child must already have transitioned off HELD;
``PENDING_CANCEL`` is excluded because an order being cancelled is no
longer reliably protective."""

_PROTECTIVE_ORDER_TYPES = frozenset({OrderType.STOP, OrderType.STOP_LIMIT})

_ENTRY_ORDER_TYPE = "limit"
"""The one order_type value a SPY/QQQ entry BUY order is ever journaled
with, in both production entry paths this resolver's local chain can
originate from: ``phase7b_entry_reservation_store._resolve_execution_
terms``'s equity market-type mapping (`("limit", "day")`), and
``AdmissionStore.t2a_presubmit_admission``'s OTO-attached path (`order_
type="limit"`, hardcoded). Independent-review remediation, 9th round,
Finding 2 -- previously entirely unchecked."""

_OTO_EXPECTED_CHILD_ORDER_TYPE = "stop"
"""The one order_type value ``execution.oto_submitter.OtoSubmitter.
submit`` ever builds an ``ExpectedChildSpec`` with (`order_type="stop"`,
hardcoded) -- the schema's own CHECK additionally allows `stop_limit`,
but no production writer ever uses it. Independent-review remediation,
9th round, Finding 2."""

_CANONICAL_IDENTITY_DELIMITER = "|"
"""Mirrors ``execution.idempotency.build_canonical_identity``'s own join
format (`strategy_id|symbol|side|decision_time`)."""


class BrokerPositionStopProvenanceError(RuntimeError):
    """Base class for fail-closed broker-position stop-provenance
    resolution failures."""


class BrokerPositionStopProvenanceIntegrityError(BrokerPositionStopProvenanceError):
    """Raised when the underlying SQLite read fails or returns a
    storage-class value that violates this resolver's schema contract."""


class BrokerPositionStopProvenanceUnresolvedError(BrokerPositionStopProvenanceError):
    """Raised when no single, unambiguous, fully-covering, currently-
    active, broker-order-confirmed protective stop can be proven for a
    broker-reported position -- missing, duplicate/conflicting,
    stale/closed/superseded, quantity-incomplete, identity-mismatched,
    or not-broker-grounded provenance are all this same fail-closed
    outcome, never silently treated as "no risk"."""


def _reconstruct_canonical_position(value: object) -> Position | None:
    """Same bottom-up defense ``risk.exposure_ledger``/
    ``execution.spy_qqq_open_risk_adapter`` already apply to a broker-
    reported ``Position`` -- discards any hostile subclass a
    ``model_construct`` bypass smuggled into ``quantity``/
    ``avg_entry_price`` before either value is ever compared against
    durably persisted coverage or entry-price provenance."""
    if type(value) is not Position:
        return None
    try:
        field_values = {name: getattr(value, name) for name in Position.model_fields}
        return Position.model_validate(field_values, strict=True)
    except (AttributeError, TypeError, ValidationError, ValueError):
        return None


def _reconstruct_canonical_order(value: object) -> Order | None:
    """Same bottom-up defense applied to one candidate broker-open
    ``Order`` before its ``symbol``/``side``/``order_type``/``status``/
    ``stop_price``/``quantity``/``filled_quantity`` are ever trusted as
    the broker's own confirmation of a protective stop."""
    if type(value) is not Order:
        return None
    try:
        field_values = {name: getattr(value, name) for name in Order.model_fields}
        return Order.model_validate(field_values, strict=True)
    except (AttributeError, TypeError, ValidationError, ValueError):
        return None


def _require_storage_int(row: sqlite3.Row, column: str) -> int:
    value = row[column]
    if isinstance(value, bool) or not isinstance(value, int):
        raise BrokerPositionStopProvenanceIntegrityError(
            f"{column} must be a SQLite INTEGER storage-class value, got {value!r} "
            f"({type(value).__name__})"
        )
    return value


def _require_canonical_identity_prefix(
    row: sqlite3.Row, column: str, *, strategy_id: str, symbol: str, side: str, label: str
) -> None:
    """Independent-review remediation, 9th round, Finding 2: the local
    ``orders.canonical_identity`` column must at least name the same
    ``strategy_id``/``symbol``/``side`` this resolver has already
    independently proven for the same row -- a raw column-only tamper of
    ``strategy_id``/``symbol``/``side`` that leaves ``canonical_identity``
    untouched (or vice versa) is caught here. ``decision_time`` (the
    fourth, final segment) is not independently reconstructible from this
    schema alone and is intentionally not checked."""
    value = row[column]
    if type(value) is not str or not value:
        raise BrokerPositionStopProvenanceIntegrityError(
            f"{label} canonical_identity must be a non-empty SQLite TEXT value, got {value!r}"
        )
    parts = value.split(_CANONICAL_IDENTITY_DELIMITER)
    if len(parts) != 4 or parts[0] != strategy_id or parts[1] != symbol or parts[2] != side:
        raise BrokerPositionStopProvenanceUnresolvedError(
            f"{label} canonical_identity {value!r} disagrees with its own proven "
            f"strategy_id/symbol/side ({strategy_id!r}, {symbol!r}, {side!r})"
        )


class BrokerPositionStopProvenanceAdapter:
    """Resolves one broker-reported SPY/QQQ ``Position``'s stop-distance
    provenance from one caller-owned SQLite connection plus the same
    caller-owned canonical ``broker_open_orders`` evidence."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def resolve(
        self, position: Position, broker_open_orders: Sequence[Order]
    ) -> PositionStopRiskEvidence:
        """Returns the one authoritative ``PositionStopRiskEvidence`` for
        ``position``, or raises ``BrokerPositionStopProvenanceUnresolvedError``/
        ``BrokerPositionStopProvenanceIntegrityError`` fail-closed.
        ``broker_open_orders`` must be the exact ``PortfolioSnapshot.
        broker_open_orders`` (or ``BrokerOnlyEvidence.broker_open_orders``)
        already acquired by the composing caller for this same admission
        evaluation -- this method never acquires broker evidence itself."""
        canonical_position = _reconstruct_canonical_position(position)
        if canonical_position is None:
            raise BrokerPositionStopProvenanceIntegrityError(
                "broker position does not satisfy canonical Position semantics"
            )

        # Independent-review remediation, 9th round, Finding 1: this
        # resolver supports only long positions (PROJECT.md: current
        # strategies are explicitly long-only). A broker-reported
        # non-positive quantity must fail closed -- never resolved via
        # absolute value, which would wrongly treat a SELL stop as
        # protecting a short (a SELL increases a short, it does not
        # protect it). No speculative short-position path is ever built.
        if canonical_position.quantity <= 0:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s broker-reported Position.quantity "
                f"{canonical_position.quantity} is not strictly positive -- this resolver "
                "supports only long positions; a non-positive quantity is never treated as a "
                "protected long"
            )

        row = self._fetch_row(canonical_position.symbol)

        if row["parent_entry_reservation_id"] is None or row["reservation_symbol"] is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s active protective_stops row has no resolvable "
                "parent_entry_reservation_id -- broken order-identity relationship"
            )
        if row["reservation_symbol"] != canonical_position.symbol:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"protective stop's parent entry_reservations row symbol "
                f"{row['reservation_symbol']!r} disagrees with the broker-reported symbol "
                f"{canonical_position.symbol!r}"
            )
        if row["reservation_episode_id"] != row["position_episode_id"]:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"protective stop's parent entry_reservations row belongs to position_episode_id "
                f"{row['reservation_episode_id']!r}, disagreeing with the protective stop's own "
                f"{row['position_episode_id']!r} -- broken episode/order identity relationship"
            )
        if row["reservation_state"] not in _FILLED_ENTRY_RESERVATION_STATES:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s parent entry_reservations row is in state "
                f"{row['reservation_state']!r}, not FILLED/PARTIALLY_FILLED -- an unfilled or "
                "released entry reservation can never justify an existing broker position's "
                "protective stop"
            )
        if row["reservation_strategy_id"] != row["episode_strategy_id"]:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s parent entry_reservations row strategy_id "
                f"{row['reservation_strategy_id']!r} disagrees with its own position_episodes "
                f"row's strategy_id {row['episode_strategy_id']!r}"
            )

        # Independent-review remediation, 8th round, Finding 1: the entry
        # reservation's claimed_client_order_id must resolve to a real,
        # broker-confirmed local `orders` row -- a local journal claim
        # naming no broker_order_id was never actually submitted, only
        # journal intent.
        if row["entry_claimed_client_order_id"] is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s parent entry_reservations row has no "
                "claimed_client_order_id -- no local order identity to verify against"
            )
        if row["entry_order_symbol"] is None:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s parent entry_reservations row claimed_client_"
                f"order_id {row['entry_claimed_client_order_id']!r} names no local orders row -- "
                "broken order-identity relationship"
            )
        if row["entry_order_symbol"] != canonical_position.symbol:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"entry order {row['entry_claimed_client_order_id']!r} symbol "
                f"{row['entry_order_symbol']!r} disagrees with the broker-reported symbol "
                f"{canonical_position.symbol!r}"
            )
        if row["entry_order_side"] != _BUY_ORDER_SIDE:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"entry order {row['entry_claimed_client_order_id']!r} has side "
                f"{row['entry_order_side']!r}, not {_BUY_ORDER_SIDE!r}"
            )
        if row["entry_order_broker_order_id"] is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"entry order {row['entry_claimed_client_order_id']!r} has no broker_order_id -- "
                "never confirmed by the broker, only a local journal intent"
            )
        if row["entry_order_status"] not in _LIVE_ENTRY_ORDER_STATUSES:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"entry order {row['entry_claimed_client_order_id']!r} has status "
                f"{row['entry_order_status']!r}, not filled/partially_filled -- cannot justify "
                "an existing broker position"
            )

        # Independent-review remediation, 9th round, Finding 2: the entry
        # order's own strategy_id/order_type must agree with the already-
        # proven episode identity and the one order_type SPY/QQQ entries
        # are ever journaled with -- previously entirely unchecked.
        if row["entry_order_strategy_id"] != row["episode_strategy_id"]:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"entry order {row['entry_claimed_client_order_id']!r} strategy_id "
                f"{row['entry_order_strategy_id']!r} disagrees with its own position_episodes "
                f"row's strategy_id {row['episode_strategy_id']!r}"
            )
        if row["entry_order_order_type"] != _ENTRY_ORDER_TYPE:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"entry order {row['entry_claimed_client_order_id']!r} order_type "
                f"{row['entry_order_order_type']!r} disagrees with the one order_type SPY/QQQ "
                f"entry orders are ever journaled with, {_ENTRY_ORDER_TYPE!r}"
            )

        # Independent-review remediation, 9th round, Finding 2: the entry
        # order's own quantity/filled_quantity/limit_price/
        # canonical_identity must agree exactly with the entry
        # reservation's own original_quantity/filled_quantity/
        # max_limit_price (production always journals the order directly
        # from these reservation fields) and with the already-proven
        # strategy_id/symbol/side.
        entry_reservation_quantity_scale = _require_storage_int(
            row, "entry_reservation_quantity_scale"
        )
        entry_reservation_original_quantity_scaled = _require_storage_int(
            row, "entry_reservation_original_quantity"
        )
        entry_filled_quantity_scaled = _require_storage_int(
            row, "entry_reservation_filled_quantity"
        )
        try:
            entry_reservation_original_quantity = from_scaled_int(
                entry_reservation_original_quantity_scaled, entry_reservation_quantity_scale
            )
            entry_filled_quantity = from_scaled_int(
                entry_filled_quantity_scaled, entry_reservation_quantity_scale
            )
        except ValueError as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s parent entry_reservations row original_"
                "quantity/filled_quantity is not a valid canonical scaled integer"
            ) from exc

        entry_order_quantity = Decimal(str(row["entry_order_quantity"]))
        if entry_order_quantity != entry_reservation_original_quantity:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"entry order {row['entry_claimed_client_order_id']!r} quantity "
                f"{entry_order_quantity} disagrees with its parent entry_reservations row's "
                f"own original_quantity {entry_reservation_original_quantity}"
            )
        entry_order_filled_quantity = Decimal(str(row["entry_order_filled_quantity"]))
        if entry_order_filled_quantity != entry_filled_quantity:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"entry order {row['entry_claimed_client_order_id']!r} filled_quantity "
                f"{entry_order_filled_quantity} disagrees with its parent entry_reservations "
                f"row's own filled_quantity {entry_filled_quantity}"
            )

        entry_reservation_price_scale = _require_storage_int(row, "entry_reservation_price_scale")
        entry_reservation_max_limit_price_scaled = _require_storage_int(
            row, "entry_reservation_max_limit_price"
        )
        try:
            entry_reservation_max_limit_price = from_scaled_int(
                entry_reservation_max_limit_price_scaled, entry_reservation_price_scale
            )
        except ValueError as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s parent entry_reservations row max_limit_price "
                "is not a valid canonical scaled integer"
            ) from exc
        if row["entry_order_limit_price"] is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"entry order {row['entry_claimed_client_order_id']!r} has no limit_price"
            )
        entry_order_limit_price = Decimal(str(row["entry_order_limit_price"]))
        if entry_order_limit_price != entry_reservation_max_limit_price:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"entry order {row['entry_claimed_client_order_id']!r} limit_price "
                f"{entry_order_limit_price} disagrees with its parent entry_reservations row's "
                f"own max_limit_price {entry_reservation_max_limit_price}"
            )

        _require_canonical_identity_prefix(
            row,
            "entry_order_canonical_identity",
            strategy_id=row["entry_order_strategy_id"],
            symbol=canonical_position.symbol,
            side=_BUY_ORDER_SIDE,
            label=f"entry order {row['entry_claimed_client_order_id']!r}",
        )

        if row["protection_mode"] not in _BROKER_GROUNDED_PROTECTION_MODES:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s active protective_stops row has "
                f"protection_mode {row['protection_mode']!r}, which has no broker-side order "
                "to verify against -- only a broker-order-backed protection path can ever be "
                "resolved"
            )

        if row["close_reservation_symbol"] is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s active protective_stops row's "
                "close_reservations row could not be found -- broken protective-stop/close-"
                "reservation identity relationship"
            )
        if row["close_reservation_kind"] != "protective_stop":
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row has "
                f"reservation_kind {row['close_reservation_kind']!r}, not 'protective_stop'"
            )
        if row["close_reservation_symbol"] != canonical_position.symbol:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"protective stop's close_reservations row symbol "
                f"{row['close_reservation_symbol']!r} disagrees with the broker-reported "
                f"symbol {canonical_position.symbol!r}"
            )
        if row["close_reservation_episode_id"] != row["position_episode_id"]:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"protective stop's close_reservations row belongs to position_episode_id "
                f"{row['close_reservation_episode_id']!r}, disagreeing with the protective "
                f"stop's own {row['position_episode_id']!r}"
            )
        if (
            row["close_reservation_parent_entry_reservation_id"]
            != row["parent_entry_reservation_id"]
        ):
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row "
                f"parent_entry_reservation_id "
                f"{row['close_reservation_parent_entry_reservation_id']!r} disagrees with the "
                f"protective stop's own parent_entry_reservation_id "
                f"{row['parent_entry_reservation_id']!r}"
            )
        if row["close_reservation_strategy_id"] != row["episode_strategy_id"]:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row strategy_id "
                f"{row['close_reservation_strategy_id']!r} disagrees with its own "
                f"position_episodes row's strategy_id {row['episode_strategy_id']!r}"
            )
        if row["close_reservation_state"] not in _ACTIVE_CLOSE_RESERVATION_STATES:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row is in state "
                f"{row['close_reservation_state']!r} -- an unclaimed RESERVED, released, "
                "cancellation-pending, or already-FILLED close intent can never be treated as "
                "still-active broker-grounded provenance for a broker-reported open position"
            )
        if row["claimed_client_order_id"] is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row has no "
                "claimed_client_order_id -- no broker order identity to verify against"
            )

        is_oto_stop_attached = row["protection_mode"] == "oto_stop_attached"

        # Independent-review remediation, 8th round, Finding 1 (identity),
        # extended by 9th round, Finding 2 (the full contingent-
        # authorization chain): the exact OTO chain -- contingent_
        # protective_authorizations/oto_expected_children/oto_children --
        # is required for protection_mode 'oto_stop_attached'; a
        # protective_stops row claiming this mode with no materialized OTO
        # expectation/authorization/resolution is never proof of anything,
        # only journal intent.
        if is_oto_stop_attached:
            if row["oto_expected_child_spec_id"] is None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s protection_mode is 'oto_stop_attached' "
                    "but no oto_expected_children row names its parent entry order -- an "
                    "OTO-attached stop must have a materialized OTO expectation"
                )
            if row["oto_expected_child_symbol"] != canonical_position.symbol:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"oto_expected_children row for {row['entry_claimed_client_order_id']!r} "
                    f"has symbol {row['oto_expected_child_symbol']!r}, disagreeing with the "
                    f"broker-reported symbol {canonical_position.symbol!r}"
                )
            if row["oto_expected_contingent_authorization_id"] is None or (
                row["cpa_entry_reservation_id"] is None
            ):
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row names no "
                    "resolvable contingent_protective_authorizations row"
                )
            if row["cpa_entry_reservation_id"] != row["parent_entry_reservation_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    f"entry_reservation_id {row['cpa_entry_reservation_id']!r} disagrees with "
                    f"the protective stop's own parent_entry_reservation_id "
                    f"{row['parent_entry_reservation_id']!r}"
                )
            if row["cpa_symbol"] != canonical_position.symbol:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    f"symbol {row['cpa_symbol']!r} disagrees with the broker-reported symbol "
                    f"{canonical_position.symbol!r}"
                )
            if row["cpa_strategy_id"] != row["episode_strategy_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    f"strategy_id {row['cpa_strategy_id']!r} disagrees with its own "
                    f"position_episodes row's strategy_id {row['episode_strategy_id']!r}"
                )
            if row["cpa_parent_client_order_id"] != row["entry_claimed_client_order_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    f"parent_client_order_id {row['cpa_parent_client_order_id']!r} disagrees "
                    f"with the entry_reservations row's own claimed_client_order_id "
                    f"{row['entry_claimed_client_order_id']!r}"
                )
            if (
                row["cpa_position_episode_id"] is not None
                and row["cpa_position_episode_id"] != row["position_episode_id"]
            ):
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    f"position_episode_id {row['cpa_position_episode_id']!r} disagrees with the "
                    f"protective stop's own {row['position_episode_id']!r}"
                )
            if row["cpa_state"] != "CONVERTED":
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    f"is in state {row['cpa_state']!r}, not 'CONVERTED' -- a resolved, "
                    "broker-live OTO child requires its authorization to have already converted"
                )
            if row["oto_child_client_order_id"] is None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row has no resolved "
                    "oto_children row -- an OTO-attached stop must have a materialized, "
                    "resolved child order"
                )
            if row["oto_child_client_order_id"] != row["claimed_client_order_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s resolved OTO child order "
                    f"{row['oto_child_client_order_id']!r} disagrees with the close_"
                    f"reservations row's own claimed_client_order_id "
                    f"{row['claimed_client_order_id']!r}"
                )

        actual_avg_entry_price = row["actual_avg_entry_price"]
        if actual_avg_entry_price is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s OPEN position_episode has no recorded "
                "actual_avg_entry_price -- cannot derive a stop distance"
            )
        episode_price_scale = _require_storage_int(row, "episode_price_scale")
        stop_price_scaled = _require_storage_int(row, "stop_price")
        stop_price_scale = _require_storage_int(row, "stop_price_scale")
        covered_quantity_scaled = _require_storage_int(row, "covered_quantity")
        stop_quantity_scale = _require_storage_int(row, "stop_quantity_scale")
        if not isinstance(actual_avg_entry_price, int) or isinstance(actual_avg_entry_price, bool):
            raise BrokerPositionStopProvenanceIntegrityError(
                "actual_avg_entry_price must be a SQLite INTEGER storage-class value, got "
                f"{actual_avg_entry_price!r} ({type(actual_avg_entry_price).__name__})"
            )

        try:
            local_entry_price = from_scaled_int(actual_avg_entry_price, episode_price_scale)
            stop_price = from_scaled_int(stop_price_scaled, stop_price_scale)
            covered_quantity = from_scaled_int(covered_quantity_scaled, stop_quantity_scale)
        except ValueError as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s persisted scaled price/quantity values are not "
                "valid canonical scaled integers"
            ) from exc

        # Independent-review remediation, 9th round, Finding 2: the
        # oto_expected_children row's own max_quantity/stop_price/
        # order_type/time_in_force -- the OTO chain's *economic* terms,
        # as opposed to the identity checks above -- must agree with the
        # entry order's own quantity, the protective stop's own price, the
        # one order_type production ever submits, and the resolved close
        # order's own time_in_force.
        if is_oto_stop_attached:
            oto_expected_quantity_scale = _require_storage_int(row, "oto_expected_quantity_scale")
            oto_expected_max_quantity_scaled = _require_storage_int(
                row, "oto_expected_max_quantity"
            )
            try:
                oto_expected_max_quantity = from_scaled_int(
                    oto_expected_max_quantity_scaled, oto_expected_quantity_scale
                )
            except ValueError as exc:
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row max_quantity is "
                    "not a valid canonical scaled integer"
                ) from exc
            if oto_expected_max_quantity != entry_order_quantity:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row max_quantity "
                    f"{oto_expected_max_quantity} disagrees with the entry order's own quantity "
                    f"{entry_order_quantity}"
                )

            oto_expected_price_scale = _require_storage_int(row, "oto_expected_price_scale")
            oto_expected_stop_price_scaled = _require_storage_int(row, "oto_expected_stop_price")
            try:
                oto_expected_stop_price = from_scaled_int(
                    oto_expected_stop_price_scaled, oto_expected_price_scale
                )
            except ValueError as exc:
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row stop_price is "
                    "not a valid canonical scaled integer"
                ) from exc
            if oto_expected_stop_price != stop_price:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row stop_price "
                    f"{oto_expected_stop_price} disagrees with the locally recorded protective "
                    f"stop price {stop_price}"
                )

            if row["oto_expected_order_type"] != _OTO_EXPECTED_CHILD_ORDER_TYPE:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row order_type "
                    f"{row['oto_expected_order_type']!r} disagrees with the one order_type "
                    f"production ever submits an OTO stop child with, "
                    f"{_OTO_EXPECTED_CHILD_ORDER_TYPE!r}"
                )
            if row["oto_expected_time_in_force"] != row["close_order_time_in_force"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row time_in_force "
                    f"{row['oto_expected_time_in_force']!r} disagrees with the resolved close "
                    f"order's own time_in_force {row['close_order_time_in_force']!r}"
                )

        broker_quantity = Decimal(str(canonical_position.quantity))
        if covered_quantity != broker_quantity:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s active protective stop covers "
                f"{covered_quantity} shares, disagreeing with the broker-reported "
                f"{broker_quantity} -- quantity-incomplete or broker/local divergence, never "
                "treated as fully protected"
            )

        # Independent-review remediation, 8th round, Finding 1: the close
        # reservation's own remaining_quantity -- the shares it still has
        # yet to close -- must exactly equal what is currently covered/
        # broker-reported open. FILLED/RELEASED coverage, or a partial
        # fill whose broker position never actually reduced to match, are
        # both refused rather than trusted at face value.
        close_reservation_quantity_scale = _require_storage_int(
            row, "close_reservation_quantity_scale"
        )
        close_remaining_quantity_scaled = _require_storage_int(
            row, "close_reservation_remaining_quantity"
        )
        try:
            close_remaining_quantity = from_scaled_int(
                close_remaining_quantity_scaled, close_reservation_quantity_scale
            )
        except ValueError as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s close_reservations row remaining_quantity is "
                "not a valid canonical scaled integer"
            ) from exc
        if close_remaining_quantity != covered_quantity:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row remaining_quantity "
                f"{close_remaining_quantity} disagrees with its protective stop's "
                f"covered_quantity {covered_quantity} -- filled, released, or otherwise no-"
                "longer-open coverage can never protect a still-open broker position"
            )

        close_granted_quantity_scaled = _require_storage_int(
            row, "close_reservation_granted_quantity"
        )
        close_filled_quantity_scaled = _require_storage_int(
            row, "close_reservation_filled_quantity"
        )
        try:
            close_granted_quantity = from_scaled_int(
                close_granted_quantity_scaled, close_reservation_quantity_scale
            )
            close_filled_quantity = from_scaled_int(
                close_filled_quantity_scaled, close_reservation_quantity_scale
            )
        except ValueError as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s close_reservations row granted_quantity/"
                "filled_quantity is not a valid canonical scaled integer"
            ) from exc

        # Independent-review remediation, 9th round, Finding 3: replaces
        # the prior (8th round, Finding 1) `entry filled_quantity ==
        # covered_quantity` invariant, which falsely blocked a legitimate
        # partial protective-fill lifecycle (entry fully filled, the
        # protective exit itself only partially filled). The shares
        # actually filled at entry, minus the shares already sold at the
        # stop, must exactly explain what is currently covered/broker-
        # reported open -- computed with exact, context-independent
        # arithmetic; `_exact_difference` itself rejects an impossible
        # negative result (more sold at the stop than was ever filled at
        # entry).
        try:
            net_open_quantity = _exact_difference(entry_filled_quantity, close_filled_quantity)
        except ValueError as exc:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row filled_quantity "
                f"{close_filled_quantity} exceeds its parent entry_reservations row's own "
                f"filled_quantity {entry_filled_quantity} -- impossible total, more shares sold "
                "at the stop than were ever filled at entry"
            ) from exc
        if net_open_quantity != covered_quantity:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s parent entry_reservations row filled_quantity "
                f"{entry_filled_quantity} minus close filled_quantity {close_filled_quantity} = "
                f"{net_open_quantity}, disagreeing with covered_quantity {covered_quantity} -- "
                "the shares actually filled at entry, less what has already been sold at the "
                "stop, must exactly explain what is currently protected, or fail closed"
            )

        # Independent-review remediation, 9th round, Finding 3: a close
        # reservation can never be granted authority to sell more shares
        # than were actually filled at entry, even when its own filled/
        # remaining/released shape otherwise stays internally consistent
        # (e.g. via a released remainder).
        if close_granted_quantity > entry_filled_quantity:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row granted_quantity "
                f"{close_granted_quantity} exceeds entry filled_quantity {entry_filled_quantity} "
                "-- a close reservation can never be granted more than what was actually filled "
                "at entry"
            )

        matched_order = self._resolve_broker_order(
            canonical_position=canonical_position,
            claimed_client_order_id=row["claimed_client_order_id"],
            broker_open_orders=broker_open_orders,
            stop_price=stop_price,
            broker_quantity=broker_quantity,
        )

        # Independent-review remediation, 8th round, Finding 1: the close
        # reservation's own claimed_client_order_id must resolve to a
        # real, broker-confirmed local `orders` row whose own recorded
        # identity/status/quantities agree exactly with the broker order
        # this resolver already matched -- never trusted merely because a
        # broker order of the same client_order_id happens to exist.
        if row["close_order_symbol"] is None:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s close_reservations row claimed_client_order_id "
                f"{row['claimed_client_order_id']!r} names no local orders row -- broken order-"
                "identity relationship"
            )
        if row["close_order_broker_order_id"] is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} has no broker_order_id -- "
                "never confirmed by the broker, only a local journal intent"
            )
        if row["close_order_broker_order_id"] != matched_order.broker_order_id:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} broker_order_id "
                f"{row['close_order_broker_order_id']!r} disagrees with the matched broker "
                f"order's own broker_order_id {matched_order.broker_order_id!r}"
            )
        if row["close_order_symbol"] != canonical_position.symbol:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} symbol "
                f"{row['close_order_symbol']!r} disagrees with the broker-reported symbol "
                f"{canonical_position.symbol!r}"
            )
        if row["close_order_side"] != _SELL_ORDER_SIDE:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} has side "
                f"{row['close_order_side']!r}, not {_SELL_ORDER_SIDE!r}"
            )
        # Independent-review remediation, 9th round, Finding 2: the local
        # close order's own strategy_id must agree with the already-
        # proven episode identity -- previously entirely unchecked.
        if row["close_order_strategy_id"] != row["episode_strategy_id"]:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} strategy_id "
                f"{row['close_order_strategy_id']!r} disagrees with its own position_episodes "
                f"row's strategy_id {row['episode_strategy_id']!r}"
            )
        if row["close_order_order_type"] not in _PROTECTIVE_ORDER_TYPE_TEXT:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} has order_type "
                f"{row['close_order_order_type']!r}, not stop/stop_limit"
            )
        # Independent-review remediation, 9th round, Finding 2: the local
        # close order's own order_type must exactly match the matched
        # canonical broker order's own order_type -- membership in
        # {stop, stop_limit} alone (checked above) is not enough; a local
        # order_type substituted for a *different* still-protective-
        # looking type than what the broker actually confirmed must fail
        # closed.
        if row["close_order_order_type"] != matched_order.order_type.value:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} order_type "
                f"{row['close_order_order_type']!r} disagrees with the matched broker order's "
                f"own order_type {matched_order.order_type.value!r}"
            )
        if row["close_order_status"] != matched_order.status.value:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} has status "
                f"{row['close_order_status']!r}, disagreeing with the broker's own live status "
                f"{matched_order.status.value!r}"
            )
        local_close_order_quantity = Decimal(str(row["close_order_quantity"]))
        if local_close_order_quantity != Decimal(str(matched_order.quantity)):
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} quantity "
                f"{local_close_order_quantity} disagrees with the matched broker order's own "
                f"quantity {matched_order.quantity}"
            )
        local_close_order_filled_quantity = Decimal(str(row["close_order_filled_quantity"]))
        if local_close_order_filled_quantity != Decimal(str(matched_order.filled_quantity)):
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} filled_quantity "
                f"{local_close_order_filled_quantity} disagrees with the matched broker order's "
                f"own filled_quantity {matched_order.filled_quantity}"
            )
        if row["close_order_stop_price"] is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} has no stop_price"
            )
        local_close_order_stop_price = Decimal(str(row["close_order_stop_price"]))
        if local_close_order_stop_price != stop_price:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} stop_price "
                f"{local_close_order_stop_price} disagrees with the locally recorded protective "
                f"stop price {stop_price}"
            )

        _require_canonical_identity_prefix(
            row,
            "close_order_canonical_identity",
            strategy_id=row["close_order_strategy_id"],
            symbol=canonical_position.symbol,
            side=_SELL_ORDER_SIDE,
            label=f"local orders row {row['claimed_client_order_id']!r}",
        )

        # Independent-review remediation, 8th round, Finding 1: the close
        # reservation's own granted/filled quantities must exactly agree
        # with the matched broker order's own total/filled quantity -- a
        # partial fill the local ledger never records loses this
        # agreement and fails closed, rather than being silently trusted.
        if close_granted_quantity != Decimal(str(matched_order.quantity)):
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row granted_quantity "
                f"{close_granted_quantity} disagrees with the matched broker order's own "
                f"quantity {matched_order.quantity}"
            )
        if close_filled_quantity != Decimal(str(matched_order.filled_quantity)):
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row filled_quantity "
                f"{close_filled_quantity} disagrees with the matched broker order's own "
                f"filled_quantity {matched_order.filled_quantity}"
            )

        # Independent-review remediation, 7th round, Finding 2: the broker
        # is always the source of truth for the entry price. The local
        # basis is still required to exactly agree -- never averaged,
        # never preferred over the broker's own figure.
        broker_entry_price = Decimal(str(canonical_position.avg_entry_price))
        if broker_entry_price != local_entry_price:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s local position_episodes."
                f"actual_avg_entry_price {local_entry_price} disagrees with the broker-"
                f"reported Position.avg_entry_price {broker_entry_price} -- the broker is "
                "always the source of truth for entry price; local provenance must exactly "
                "agree or fail closed"
            )

        try:
            stop_distance = _exact_difference(broker_entry_price, stop_price)
        except ValueError as exc:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s active protective stop price {stop_price} is "
                f"not strictly below its broker-authoritative entry price {broker_entry_price} "
                "-- non-positive stop distance can never be genuine open-risk provenance"
            ) from exc
        if stop_distance <= 0:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s active protective stop price {stop_price} is "
                f"not strictly below its broker-authoritative entry price {broker_entry_price} "
                "-- non-positive stop distance can never be genuine open-risk provenance"
            )

        try:
            return PositionStopRiskEvidence(
                symbol=canonical_position.symbol,
                quantity=broker_quantity,
                stop_distance=stop_distance,
                open_risk_amount=_exact_product(broker_quantity, stop_distance),
            )
        except ValidationError as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s resolved provenance could not build a valid "
                "PositionStopRiskEvidence"
            ) from exc

    def _resolve_broker_order(
        self,
        *,
        canonical_position: Position,
        claimed_client_order_id: str,
        broker_open_orders: Sequence[Order],
        stop_price: Decimal,
        broker_quantity: Decimal,
    ) -> Order:
        """Independent-review remediation, 7th round, Finding 1: require
        exactly one current broker-side protective stop order -- drawn
        only from the caller's own already-acquired canonical
        ``broker_open_orders`` evidence, never a fresh broker call -- that
        the claimed close-reservation names, and that exactly agrees with
        the local chain's symbol/quantity/stop price."""
        candidates = [
            order
            for order in broker_open_orders
            if order.client_order_id == claimed_client_order_id
        ]
        if not candidates:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s claimed_client_order_id "
                f"{claimed_client_order_id!r} names no order in the canonical broker open-"
                "order evidence -- cancelled, missing, or replaced broker order can never be "
                "treated as protective"
            )
        if len(candidates) > 1:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s claimed_client_order_id "
                f"{claimed_client_order_id!r} matches {len(candidates)} broker open orders -- "
                "ambiguous provenance"
            )
        canonical_order = _reconstruct_canonical_order(candidates[0])
        if canonical_order is None:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s matched broker open order does not satisfy "
                "canonical Order semantics"
            )
        if canonical_order.symbol != canonical_position.symbol:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"broker order {claimed_client_order_id!r} symbol {canonical_order.symbol!r} "
                f"disagrees with the broker-reported position symbol "
                f"{canonical_position.symbol!r}"
            )
        if canonical_order.side != OrderSide.SELL:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"broker order {claimed_client_order_id!r} has side {canonical_order.side!r}, "
                "not SELL -- a protective stop on a long position must be a SELL order"
            )
        if canonical_order.order_type not in _PROTECTIVE_ORDER_TYPES:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"broker order {claimed_client_order_id!r} has order_type "
                f"{canonical_order.order_type!r}, not stop/stop_limit"
            )
        if canonical_order.status not in _LIVE_PROTECTIVE_ORDER_STATUSES:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"broker order {claimed_client_order_id!r} has status "
                f"{canonical_order.status!r}, not a supported live/nonterminal protective "
                "status"
            )
        if canonical_order.stop_price is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"broker order {claimed_client_order_id!r} has no stop_price"
            )
        broker_order_stop_price = Decimal(str(canonical_order.stop_price))
        if broker_order_stop_price != stop_price:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"broker order {claimed_client_order_id!r} stop_price "
                f"{broker_order_stop_price} disagrees with the locally recorded protective "
                f"stop price {stop_price}"
            )
        order_quantity = Decimal(str(canonical_order.quantity))
        order_filled_quantity = Decimal(str(canonical_order.filled_quantity))
        try:
            resting_quantity = _exact_difference(order_quantity, order_filled_quantity)
        except ValueError as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"broker order {claimed_client_order_id!r} has filled_quantity exceeding its "
                "own quantity"
            ) from exc
        if resting_quantity != broker_quantity:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"broker order {claimed_client_order_id!r} resting quantity {resting_quantity} "
                f"disagrees with the broker-reported position quantity {broker_quantity} -- "
                "partial coverage or broker/local divergence, never treated as fully "
                "protected"
            )
        return canonical_order

    def _fetch_row(self, symbol: str) -> sqlite3.Row:
        try:
            cursor = self._conn.execute(
                "SELECT pe.position_episode_id AS position_episode_id, "
                "pe.symbol AS episode_symbol, "
                "pe.strategy_id AS episode_strategy_id, "
                "pe.actual_avg_entry_price AS actual_avg_entry_price, "
                "pe.price_scale AS episode_price_scale, "
                "ps.protective_stop_id AS protective_stop_id, "
                "ps.protection_mode AS protection_mode, "
                "ps.stop_price AS stop_price, "
                "ps.price_scale AS stop_price_scale, "
                "ps.covered_quantity AS covered_quantity, "
                "ps.quantity_scale AS stop_quantity_scale, "
                "ps.parent_entry_reservation_id AS parent_entry_reservation_id, "
                "ps.close_reservation_id AS close_reservation_id, "
                "er.symbol AS reservation_symbol, "
                "er.position_episode_id AS reservation_episode_id, "
                "er.state AS reservation_state, "
                "er.strategy_id AS reservation_strategy_id, "
                "er.claimed_client_order_id AS entry_claimed_client_order_id, "
                "er.original_quantity AS entry_reservation_original_quantity, "
                "er.filled_quantity AS entry_reservation_filled_quantity, "
                "er.quantity_scale AS entry_reservation_quantity_scale, "
                "er.max_limit_price AS entry_reservation_max_limit_price, "
                "er.price_scale AS entry_reservation_price_scale, "
                "eo.symbol AS entry_order_symbol, "
                "eo.side AS entry_order_side, "
                "eo.strategy_id AS entry_order_strategy_id, "
                "eo.order_type AS entry_order_order_type, "
                "eo.quantity AS entry_order_quantity, "
                "eo.filled_quantity AS entry_order_filled_quantity, "
                "eo.limit_price AS entry_order_limit_price, "
                "eo.canonical_identity AS entry_order_canonical_identity, "
                "eo.status AS entry_order_status, "
                "eo.broker_order_id AS entry_order_broker_order_id, "
                "cr.symbol AS close_reservation_symbol, "
                "cr.position_episode_id AS close_reservation_episode_id, "
                "cr.parent_entry_reservation_id AS close_reservation_parent_entry_reservation_id, "
                "cr.reservation_kind AS close_reservation_kind, "
                "cr.state AS close_reservation_state, "
                "cr.strategy_id AS close_reservation_strategy_id, "
                "cr.claimed_client_order_id AS claimed_client_order_id, "
                "cr.quantity_scale AS close_reservation_quantity_scale, "
                "cr.granted_quantity AS close_reservation_granted_quantity, "
                "cr.filled_quantity AS close_reservation_filled_quantity, "
                "cr.remaining_quantity AS close_reservation_remaining_quantity, "
                "co.symbol AS close_order_symbol, "
                "co.side AS close_order_side, "
                "co.strategy_id AS close_order_strategy_id, "
                "co.order_type AS close_order_order_type, "
                "co.time_in_force AS close_order_time_in_force, "
                "co.canonical_identity AS close_order_canonical_identity, "
                "co.status AS close_order_status, "
                "co.broker_order_id AS close_order_broker_order_id, "
                "co.quantity AS close_order_quantity, "
                "co.filled_quantity AS close_order_filled_quantity, "
                "co.stop_price AS close_order_stop_price, "
                "oec.expected_child_spec_id AS oto_expected_child_spec_id, "
                "oec.symbol AS oto_expected_child_symbol, "
                "oec.contingent_authorization_id AS oto_expected_contingent_authorization_id, "
                "oec.max_quantity AS oto_expected_max_quantity, "
                "oec.quantity_scale AS oto_expected_quantity_scale, "
                "oec.stop_price AS oto_expected_stop_price, "
                "oec.price_scale AS oto_expected_price_scale, "
                "oec.order_type AS oto_expected_order_type, "
                "oec.time_in_force AS oto_expected_time_in_force, "
                "cpa.entry_reservation_id AS cpa_entry_reservation_id, "
                "cpa.position_episode_id AS cpa_position_episode_id, "
                "cpa.parent_client_order_id AS cpa_parent_client_order_id, "
                "cpa.symbol AS cpa_symbol, "
                "cpa.strategy_id AS cpa_strategy_id, "
                "cpa.state AS cpa_state, "
                "oc.child_client_order_id AS oto_child_client_order_id "
                "FROM position_episodes pe "
                "LEFT JOIN protective_stops ps "
                "ON ps.position_episode_id = pe.position_episode_id "
                "AND ps.state = ? "
                "LEFT JOIN entry_reservations er "
                "ON er.entry_reservation_id = ps.parent_entry_reservation_id "
                "LEFT JOIN orders eo "
                "ON eo.client_order_id = er.claimed_client_order_id "
                "LEFT JOIN close_reservations cr "
                "ON cr.close_reservation_id = ps.close_reservation_id "
                "LEFT JOIN orders co "
                "ON co.client_order_id = cr.claimed_client_order_id "
                "LEFT JOIN oto_expected_children oec "
                "ON oec.parent_client_order_id = er.claimed_client_order_id "
                "LEFT JOIN contingent_protective_authorizations cpa "
                "ON cpa.contingent_authorization_id = oec.contingent_authorization_id "
                "LEFT JOIN oto_children oc "
                "ON oc.expected_child_spec_id = oec.expected_child_spec_id "
                "WHERE pe.symbol = ? AND pe.state = ? "
                "ORDER BY pe.position_episode_id, ps.protective_stop_id",
                (_ACTIVE_PROTECTIVE_STOP_STATE, symbol, _OPEN_EPISODE_STATE),
            )
        except sqlite3.Error as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"position-episode/protective-stop SQLite read failed for {symbol!r}"
            ) from exc

        primary_error: sqlite3.Error | None = None
        rows: tuple[sqlite3.Row, ...] = ()
        try:
            rows = tuple(cursor.fetchall())
        except sqlite3.Error as exc:
            primary_error = exc
        finally:
            try:
                cursor.close()
            except sqlite3.Error as close_exc:
                if primary_error is None:
                    primary_error = close_exc
        if primary_error is not None:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"position-episode/protective-stop SQLite read failed for {symbol!r}"
            ) from primary_error

        if not rows:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"no OPEN position_episode found for broker-held {symbol!r} -- a real "
                "broker-held position has no local episode to bind its protective stop to"
            )

        episode_ids = {row["position_episode_id"] for row in rows}
        if len(episode_ids) > 1:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{symbol!r} has {len(episode_ids)} OPEN position_episodes -- ambiguous, "
                "conflicting provenance sources"
            )

        stop_ids = {
            row["protective_stop_id"] for row in rows if row["protective_stop_id"] is not None
        }
        if not stop_ids:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{symbol!r}'s OPEN position_episode has no currently ACTIVE protective_stops "
                "row -- missing, stale, cancelled, superseded, or otherwise unprotected"
            )
        if len(stop_ids) > 1:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{symbol!r} has {len(stop_ids)} currently ACTIVE protective_stops rows for "
                "the same position_episode -- ambiguous, conflicting provenance sources"
            )

        row = rows[0]
        if row["episode_symbol"] != symbol:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"position_episodes row symbol {row['episode_symbol']!r} disagrees with the "
                f"broker-reported symbol {symbol!r}"
            )
        return row
