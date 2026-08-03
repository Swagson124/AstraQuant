"""Read-only SQLite resolver for a broker-held SPY/QQQ position's own
protective-stop-distance provenance (independent-review remediation, 6th
round Finding 3; rewritten for 7th round Findings 1/2/4).

PROJECT.md §20's honest carry-forward left every real broker-held SPY/QQQ
position fail-closed with ``MissingStopDistanceProvenanceError`` -- safe,
but incomplete: an ordinary reconciled holding blocked every new entry,
and the SPY+QQQ combined open-risk cap could never be evaluated at all
once either symbol had a real position. This module supplies the missing,
narrow, durable authority.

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

_ACTIVE_CLOSE_RESERVATION_STATES = frozenset({"CLAIMED", "SUBMITTED", "PARTIALLY_FILLED", "FILLED"})
"""An unclaimed ``RESERVED`` close intent has never been submitted to the
broker and names no order; ``RELEASED``/``UNCONFIRMED``/
``CANCELLATION_PENDING`` are all abandoned or in-doubt. Only a close
reservation that has actually been claimed against a real
``claimed_client_order_id`` can be cross-checked against a broker order."""

_LIVE_PROTECTIVE_ORDER_STATUSES = frozenset({OrderStatus.SUBMITTED, OrderStatus.PARTIALLY_FILLED})
"""The only broker order statuses this resolver treats as a currently
live, working protective stop. ``HELD`` (a contingent OTO child not yet
workable) is deliberately excluded: this resolver only ever runs once the
parent entry reservation is FILLED/PARTIALLY_FILLED, at which point a
genuinely active OTO stop child must already have transitioned off HELD;
``PENDING_CANCEL`` is excluded because an order being cancelled is no
longer reliably protective."""

_PROTECTIVE_ORDER_TYPES = frozenset({OrderType.STOP, OrderType.STOP_LIMIT})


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
        if row["close_reservation_state"] not in _ACTIVE_CLOSE_RESERVATION_STATES:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row is in state "
                f"{row['close_reservation_state']!r} -- an unclaimed RESERVED, released, or "
                "cancellation-pending close intent can never be broker-grounded provenance"
            )
        if row["claimed_client_order_id"] is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row has no "
                "claimed_client_order_id -- no broker order identity to verify against"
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

        broker_quantity = Decimal(str(canonical_position.quantity)).copy_abs()
        if covered_quantity != broker_quantity:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s active protective stop covers "
                f"{covered_quantity} shares, disagreeing with the broker-reported "
                f"{broker_quantity} -- quantity-incomplete or broker/local divergence, never "
                "treated as fully protected"
            )

        matched_order = self._resolve_broker_order(
            canonical_position=canonical_position,
            claimed_client_order_id=row["claimed_client_order_id"],
            broker_open_orders=broker_open_orders,
            stop_price=stop_price,
            broker_quantity=broker_quantity,
        )
        del matched_order  # fully validated by `_resolve_broker_order`; not needed further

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
                "cr.symbol AS close_reservation_symbol, "
                "cr.position_episode_id AS close_reservation_episode_id, "
                "cr.reservation_kind AS close_reservation_kind, "
                "cr.state AS close_reservation_state, "
                "cr.claimed_client_order_id AS claimed_client_order_id "
                "FROM position_episodes pe "
                "LEFT JOIN protective_stops ps "
                "ON ps.position_episode_id = pe.position_episode_id "
                "AND ps.state = ? "
                "LEFT JOIN entry_reservations er "
                "ON er.entry_reservation_id = ps.parent_entry_reservation_id "
                "LEFT JOIN close_reservations cr "
                "ON cr.close_reservation_id = ps.close_reservation_id "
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
