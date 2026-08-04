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

Complete local/OTO identity binding (9th round Finding 2; entry
``canonical_identity`` completed to full reconstruction, 10th round
reviewer addendum): the entry order's own ``strategy_id``/``order_type``/
``quantity``/``filled_quantity``/``limit_price``/``canonical_identity``,
the close order's own ``strategy_id``/``order_type``/``canonical_
identity``, and the full ``oto_expected_children``/``contingent_
protective_authorizations`` economic/identity chain are all bound to the
already-proven episode/reservation identity and to each other -- never
left entirely unchecked or checked only by loose set membership. Every
entry order is journaled as a `limit` BUY order (both
``phase7b_entry_reservation_store._resolve_execution_terms``'s equity
mapping and ``AdmissionStore.t2a_presubmit_admission``'s OTO path agree:
`order_type="limit"` for SPY/QQQ), and its `quantity`/`limit_price`
always equal ``entry_reservations.original_quantity``/``max_limit_price``
exactly (``phase7b_entry_reservation_store._admit_reserved`` sets both
directly from the reservation). ``orders.canonical_identity`` is proven
by *full* reconstruction, not a prefix cross-check: every entry
reservation's own ``trigger_key`` names the real ``trigger_signal_
envelopes`` row (production always mints one atomically with the
triggering ``strategy_signal``) whose own ``decision_time`` is the exact,
real fourth segment production journals the entry order's
``canonical_identity`` with (``execution.idempotency.
build_canonical_identity``, the same call both real entry-admission paths
make) -- recomputed here via that envelope's own persisted
``decision_time`` and required to match byte-for-byte, never merely a
same-prefix approximation.

OTO/non-OTO close-order identity schemes (10th round, Finding 2): a close
order's real ``canonical_identity`` scheme depends on its protection
mode, and is never the entry scheme at all -- an OTO stop child is always
exactly ``f"{parent_client_order_id}|stop_child"``
(``AdmissionStore.t2b_response_ingestion``'s own literal); a
``post_fill_best_effort_broker_stop`` close is always exactly
``phase7b_close_reservation_store._build_safety_canonical_identity``'s
own ``strategy_id|symbol|sell|safety_authorization|safety_authorization_
id`` scheme. Both are recomputed here from already-proven inputs and
required to match exactly.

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

import json
import math
import sqlite3
from collections.abc import Sequence
from decimal import Decimal

from pydantic import ValidationError

from tradebot.core.exposure_ledger import _exact_difference, _exact_product, _exact_sum
from tradebot.core.identity import build_expected_child_spec_id
from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, Position
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.core.spy_qqq_open_risk_evidence import PositionStopRiskEvidence
from tradebot.execution.admission.phase7b_close_reservation_store import (
    _build_safety_canonical_identity,
)
from tradebot.execution.admission.phase7b_entry_reservation_models import (
    EnvelopeEvidenceInvalidError,
)
from tradebot.execution.admission.phase7b_entry_reservation_store import _parse_decision_time
from tradebot.execution.idempotency import build_canonical_identity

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

_OTO_CHILD_CANONICAL_IDENTITY_SUFFIX = "|stop_child"
"""Mirrors ``AdmissionStore.t2b_response_ingestion``'s own exact literal
(``canonical_identity=f"{parent_client_order_id}|stop_child"``) -- an OTO
stop child's real canonical_identity scheme, entirely distinct from the
ordinary entry ``strategy_id|symbol|side|decision_time`` scheme
(independent-review remediation, 10th round, Finding 2)."""

_EXIT_EVIDENCE_ORDER_STATUSES = frozenset({"partially_filled", "filled"})
"""The only local `orders.status` values that can ever legitimately
explain a nonzero `close_reservations.filled_quantity` for a *prior*
(non-active) exit evidence row -- independent-review remediation, 11th
round, Finding 1. `pending_submit`/`submitted`/any other status has never
actually executed a fill at the broker."""

_SAFETY_AUTHORIZATION_PROTECTIVE_STOP_PURPOSE = "protective_stop_restoration"
"""The one `hold_safety_authorizations.purpose` value that ever legitimately
backs a `protective_stop` close reservation --
`phase7b_close_reservation_store._PURPOSE_TO_KINDS` maps
`'protective_stop_restoration'` to exactly `{'protective_stop'}`
(`'emergency_exit'` backs only `daily_loss_liquidation`/
`drawdown_liquidation`, never a protective stop). Independent-review
remediation, 11th round, Finding 4."""

_SAFETY_CONSUMPTION_EVIDENCE_VERIFIED_STATUS = "VERIFIED"

_NON_OTO_EQUITY_TIME_IN_FORCE = "day"
"""The one time_in_force value SPY/QQQ (the only symbols this resolver
supports -- both ``equity``) ever resolve to via either committed
market-type mapping this resolver's local chain can originate from:
``phase7b_entry_reservation_store._resolve_execution_terms``'s equity
entry mapping and ``phase7b_close_reservation_store._resolve_time_in_
force``'s equity close mapping (both: `{"equity": "day"}`). Applies to a
non-OTO entry/close pair; an OTO-attached pair's real time_in_force is
caller-supplied to ``OtoSubmitter.submit`` (not yet wired to a fixed
production value -- Phase 7C), so it is instead cross-checked for
internal consistency against ``oto_expected_children.time_in_force``,
never against this constant (independent-review remediation, 10th round,
Finding 1)."""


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

        # Independent-review remediation, 10th round, reviewer addendum:
        # the entry order's own canonical_identity was previously proven
        # only by a strategy_id/symbol/side prefix cross-check --
        # decision_time (the fourth, final segment) was wrongly asserted
        # to be "not independently reconstructible from this schema" and
        # left entirely unchecked, so a forged decision_time segment
        # (with the correct prefix) was previously accepted. It is in
        # fact reconstructible: the entry reservation's own trigger_key
        # names the real trigger_signal_envelopes row (production always
        # mints one atomically with the triggering strategy_signal) whose
        # own decision_time is the exact, real authority production
        # journals the entry order's canonical_identity from
        # (execution.idempotency.build_canonical_identity).
        if row["entry_trigger_envelope_decision_time"] is None:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s parent entry_reservations row's trigger_key "
                f"{row['entry_reservation_trigger_key']!r} names no matching trigger_signal_"
                "envelopes row -- a filled entry reservation must be traceable to the real "
                "envelope that authorized it"
            )
        try:
            entry_decision_time = _parse_decision_time(row["entry_trigger_envelope_decision_time"])
        except EnvelopeEvidenceInvalidError as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s trigger_signal_envelopes row decision_time "
                f"{row['entry_trigger_envelope_decision_time']!r} is not a valid canonical "
                "timestamp"
            ) from exc
        try:
            expected_entry_order_canonical_identity = build_canonical_identity(
                row["entry_order_strategy_id"],
                canonical_position.symbol,
                OrderSide.BUY,
                entry_decision_time,
            )
        except ValueError as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"entry order {row['entry_claimed_client_order_id']!r} strategy_id/symbol "
                "cannot form a valid canonical identity"
            ) from exc
        if row["entry_order_canonical_identity"] != expected_entry_order_canonical_identity:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"entry order {row['entry_claimed_client_order_id']!r} canonical_identity "
                f"{row['entry_order_canonical_identity']!r} disagrees with the real identity "
                "recomputed from its own proven strategy_id/symbol/side and its trigger_"
                "signal_envelopes row's own decision_time, "
                f"{expected_entry_order_canonical_identity!r}"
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
            # Independent-review remediation, 10th round, Finding 2: the
            # real, deterministic identity of an OTO child's specification
            # (core.identity.build_expected_child_spec_id(parent_client_
            # order_id, 'stop_child') -- AdmissionStore.t2a_presubmit_
            # admission's own exact call) was never independently
            # recomputed here, so an arbitrary expected_child_spec_id was
            # previously accepted at face value.
            expected_oto_expected_child_spec_id = build_expected_child_spec_id(
                row["entry_claimed_client_order_id"], "stop_child"
            )
            if row["oto_expected_child_spec_id"] != expected_oto_expected_child_spec_id:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row "
                    f"expected_child_spec_id {row['oto_expected_child_spec_id']!r} disagrees "
                    "with the real, deterministic identity recomputed from its own parent "
                    f"client_order_id, {expected_oto_expected_child_spec_id!r}"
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
            # Independent-review remediation, 10th round, Finding 2: the
            # close_reservations row itself (the one that actually reserves
            # the shares -- schema docstring) was never bound to the CPA
            # that authorized it, so an OTO-attached close reservation with
            # a NULL or unrelated originating_contingent_authorization_id
            # was previously accepted at face value.
            if (
                row["close_reservation_originating_contingent_authorization_id"]
                != row["oto_expected_contingent_authorization_id"]
            ):
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s close_reservations row "
                    "originating_contingent_authorization_id "
                    f"{row['close_reservation_originating_contingent_authorization_id']!r} "
                    "disagrees with the proven contingent_protective_authorizations row's own "
                    "contingent_authorization_id "
                    f"{row['oto_expected_contingent_authorization_id']!r}"
                )
            # Independent-review remediation, 10th round, Finding 2: a
            # CONVERTED, broker-live authorization (checked immediately
            # below) is resolving against an already-proven OPEN
            # position_episode -- by this point in the lifecycle the
            # episode linkage must be established, so NULL is no longer an
            # accepted "not yet linked" case the way it legitimately is at
            # T1 creation time before any episode exists.
            if row["cpa_position_episode_id"] is None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    "has no position_episode_id -- a resolved, broker-live OTO child requires "
                    "its authorization to already be linked to the episode it protects"
                )
            if row["cpa_position_episode_id"] != row["position_episode_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    f"position_episode_id {row['cpa_position_episode_id']!r} disagrees with the "
                    f"protective stop's own {row['position_episode_id']!r}"
                )
            # Independent-review remediation, 10th round, Finding 2: T1
            # (`AdmissionStore._t1_decision_and_initial_reservation_using_
            # connection`) always creates entry_reservations.original_
            # quantity and contingent_protective_authorizations.
            # authorized_quantity/quantity_scale from the exact same input
            # values, atomically, in the same transaction -- a real
            # structural production guarantee that previously went
            # entirely unchecked, allowing an authorization's own
            # authorized_quantity to be shrunk independently of the entry
            # it is supposed to protect.
            if row["cpa_quantity_scale"] != entry_reservation_quantity_scale:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    f"quantity_scale {row['cpa_quantity_scale']!r} disagrees with its parent "
                    "entry_reservations row's own quantity_scale "
                    f"{entry_reservation_quantity_scale!r}"
                )
            cpa_authorized_quantity_scaled = _require_storage_int(row, "cpa_authorized_quantity")
            cpa_activated_quantity_scaled = _require_storage_int(row, "cpa_activated_quantity")
            cpa_released_quantity_scaled = _require_storage_int(row, "cpa_released_quantity")
            cpa_converted_quantity_scaled = _require_storage_int(row, "cpa_converted_quantity")
            try:
                cpa_authorized_quantity = from_scaled_int(
                    cpa_authorized_quantity_scaled, row["cpa_quantity_scale"]
                )
                cpa_activated_quantity = from_scaled_int(
                    cpa_activated_quantity_scaled, row["cpa_quantity_scale"]
                )
                cpa_released_quantity = from_scaled_int(
                    cpa_released_quantity_scaled, row["cpa_quantity_scale"]
                )
                cpa_converted_quantity = from_scaled_int(
                    cpa_converted_quantity_scaled, row["cpa_quantity_scale"]
                )
            except ValueError as exc:
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    "authorized/activated/released/converted quantity is not a valid canonical "
                    "scaled integer"
                ) from exc
            if cpa_authorized_quantity != entry_reservation_original_quantity:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    f"authorized_quantity {cpa_authorized_quantity} disagrees with its parent "
                    f"entry_reservations row's own original_quantity "
                    f"{entry_reservation_original_quantity}"
                )
            if (
                cpa_activated_quantity > cpa_authorized_quantity
                or cpa_released_quantity > cpa_authorized_quantity
                or cpa_activated_quantity + cpa_released_quantity > cpa_authorized_quantity
                or cpa_converted_quantity > cpa_activated_quantity
            ):
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s contingent_protective_authorizations row "
                    f"activated_quantity {cpa_activated_quantity}/released_quantity "
                    f"{cpa_released_quantity}/converted_quantity {cpa_converted_quantity} "
                    f"disagree with its own authorized_quantity {cpa_authorized_quantity} -- "
                    "defense-in-depth re-validation of this table's own CHECK-constrained "
                    "quantity lifecycle"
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
        elif row["close_reservation_originating_contingent_authorization_id"] is not None:
            # Independent-review remediation, 10th round, Finding 2: a
            # non-OTO (post_fill_best_effort_broker_stop) close never
            # originates from a contingent_protective_authorizations row --
            # it originates from a hold_safety_authorizations row instead
            # (its own, separately-checked safety_authorization_id column)
            # -- so a non-NULL originating_contingent_authorization_id here
            # is itself a fail-closed identity-chain integrity violation.
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations row names an "
                "originating_contingent_authorization_id "
                f"{row['close_reservation_originating_contingent_authorization_id']!r} but "
                f"protection_mode is {row['protection_mode']!r}, not 'oto_stop_attached' -- a "
                "non-OTO close reservation never originates from a contingent protective "
                "authorization"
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
            # Independent-review remediation, 11th round, Finding 3: the
            # SELECT never read oto_expected_children.side at all -- a real
            # `CHECK (side = 'sell')` exists on that column, but a row
            # reaching this schema via any path that bypasses storage-level
            # CHECK enforcement (e.g. legacy/migrated data) was previously
            # accepted regardless of its actual side. Independently proven
            # here against both the one real value ('sell') and the
            # already-proven materialized close order's own side, never
            # trusted merely because the column's CHECK constraint exists.
            if row["oto_expected_child_side"] != _SELL_ORDER_SIDE:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row side "
                    f"{row['oto_expected_child_side']!r} disagrees with the one side an OTO "
                    f"stop child is ever expected with, {_SELL_ORDER_SIDE!r}"
                )
            if row["oto_expected_child_side"] != row["close_order_side"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row side "
                    f"{row['oto_expected_child_side']!r} disagrees with the materialized close "
                    f"order's own side {row['close_order_side']!r}"
                )

            oto_expected_quantity_scale = _require_storage_int(row, "oto_expected_quantity_scale")
            # Independent-review remediation, 11th round, Finding 3: scale
            # metadata is itself part of this row's expected identity, not
            # merely an input to Decimal normalization -- T2a always mints
            # oto_expected_children.quantity_scale/price_scale from the
            # exact same quantity_scale/price_scale used for the entry
            # reservation/protective stop it belongs to
            # (OtoSubmitter.submit's single quantity_scale/price_scale
            # argument feeds both). A forged scale whose rescaled value
            # still normalizes to the same Decimal would otherwise pass the
            # value-only comparison below undetected.
            if oto_expected_quantity_scale != entry_reservation_quantity_scale:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row quantity_scale "
                    f"{oto_expected_quantity_scale} disagrees with its parent entry_reservations "
                    f"row's own quantity_scale {entry_reservation_quantity_scale}"
                )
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
            # Independent-review remediation, 11th round, Finding 3: same
            # scale-identity binding as quantity_scale above, but against
            # the protective stop's own price_scale -- OtoSubmitter.submit's
            # single price_scale argument feeds both the expected child's
            # stop_price and the (later, separately journaled) protective
            # stop's own price_scale.
            if oto_expected_price_scale != stop_price_scale:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row price_scale "
                    f"{oto_expected_price_scale} disagrees with its protective_stops row's own "
                    f"price_scale {stop_price_scale}"
                )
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
            # Independent-review remediation, 10th round, Finding 1: the
            # expected order_type above was only ever compared against the
            # constant -- never against the *materialized* close order this
            # resolver actually matched, so a materialized/broker-confirmed
            # stop_limit child (the schema's own CHECK still permits it,
            # even though no production writer ever produces it) was
            # previously accepted for an OTO-attached stop whose expectation
            # is always exactly 'stop'. Binding these together additionally
            # transitively pins the matched broker order's own order_type
            # (already required equal to close_order_order_type below) to
            # 'stop' as well -- explicitly rejecting a materialized
            # stop_limit OTO child, never trusting T2b's own write-time
            # `_spec_mismatch` guard as the only defense.
            if row["oto_expected_order_type"] != row["close_order_order_type"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row order_type "
                    f"{row['oto_expected_order_type']!r} disagrees with the materialized close "
                    f"order's own order_type {row['close_order_order_type']!r}"
                )
            if row["oto_expected_time_in_force"] != row["close_order_time_in_force"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s oto_expected_children row time_in_force "
                    f"{row['oto_expected_time_in_force']!r} disagrees with the resolved close "
                    f"order's own time_in_force {row['close_order_time_in_force']!r}"
                )
            # Independent-review remediation, 10th round, Finding 1: the
            # entry (OTO parent) order's own time_in_force was previously
            # entirely unchecked. `OtoSubmitter.submit` builds the parent
            # order and its `ExpectedChildSpec` from the exact same
            # `time_in_force` local variable in the same call -- a real,
            # structural production guarantee -- so the entry order's
            # time_in_force must agree with the already-proven oto_expected_
            # children row's own time_in_force, never an invented constant
            # (no production caller wires a fixed OTO time_in_force yet).
            if row["entry_order_time_in_force"] != row["oto_expected_time_in_force"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"entry order {row['entry_claimed_client_order_id']!r} time_in_force "
                    f"{row['entry_order_time_in_force']!r} disagrees with the oto_expected_"
                    f"children row's own time_in_force {row['oto_expected_time_in_force']!r}"
                )
        else:
            # Independent-review remediation, 10th round, Finding 1: a
            # non-OTO (post_fill_best_effort_broker_stop) entry always
            # resolves through phase7b_entry_reservation_store._resolve_
            # execution_terms's equity mapping, which -- for SPY/QQQ, the
            # only symbols this resolver supports -- always yields exactly
            # this constant.
            if row["entry_order_time_in_force"] != _NON_OTO_EQUITY_TIME_IN_FORCE:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"entry order {row['entry_claimed_client_order_id']!r} time_in_force "
                    f"{row['entry_order_time_in_force']!r} disagrees with the one time_in_force "
                    f"SPY/QQQ equity entries are ever resolved with, "
                    f"{_NON_OTO_EQUITY_TIME_IN_FORCE!r}"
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

        # Independent-review remediation, 10th round, Finding 3: the
        # active close reservation's own filled_quantity alone ignores
        # every earlier, already-finalized or superseded exit against the
        # same episode/parent entry -- a prior strategy_exit that already
        # sold shares, or a protective close that partially filled before
        # being replaced/superseded, both genuinely reduced the position
        # and must count toward "already sold," even though neither is
        # the currently-ACTIVE close_reservations row this resolver
        # otherwise reads. `total_exit_filled_quantity` is computed in the
        # same single SELECT (a scalar subquery, never a second read pass
        # or a join that could multiply/duplicate rows) as the sum of
        # filled_quantity across every close_reservations row -- active,
        # finalized, or superseded -- scoped to this exact position_
        # episode_id/parent_entry_reservation_id pair, so unrelated
        # episodes/entries are excluded and the active row is counted
        # exactly once (it is itself a member of that same summed set,
        # not added on top of it).
        # Independent-review remediation, 11th round, Finding 1: the prior
        # scalar SUM(cr2.filled_quantity) trusted every close_reservations
        # row against this episode/parent entry at face value -- storage
        # alone permits a RESERVED, unclaimed row (or any other unsubmitted/
        # released/cancellation-only shape) to carry a nonzero
        # filled_quantity (no CHECK constraint binds filled_quantity to
        # state), so a bogus row could inflate/deflate the net-exit total
        # with no execution ever having happened. Each candidate row's own
        # filled_quantity is now independently authenticated: a zero
        # filled_quantity needs no proof (it changes nothing), but any
        # nonzero filled_quantity is accepted only when the row is genuinely
        # claimed and that claim resolves to a real, broker-confirmed local
        # `orders` row whose own symbol/strategy_id/side/status/
        # filled_quantity all agree -- fail-closed otherwise, never silently
        # excluded (an unauthenticated nonzero fill must block resolution,
        # not merely be dropped from the sum).
        #
        # Independent-review remediation, 12th round, Finding 1: even a
        # genuinely claimed, broker-order-id-bearing, status/filled_
        # quantity-agreeing `orders` row is still only journal intent --
        # storage alone permits its `filled_quantity` to be a phantom
        # number with zero backing `fills` rows, or for the exact same
        # broker execution to be represented twice by two distinct local
        # `orders` rows (two different retried/duplicated client_order_
        # ids sharing one real `broker_order_id`). Each nonzero
        # contributor is now additionally required to have real `fills`
        # rows, scoped to its own `client_order_id`, whose symbol/side
        # match the order and whose quantities sum exactly to it, with no
        # extraneous/mismatched fills row under that same client_order_id
        # -- and no `broker_order_id` may ever be claimed as authentic
        # evidence by two distinct contributing close orders.
        #
        # Independent-review remediation, 13th round, Finding 1: the prior
        # `broker_order_id` dedup check ran only after the zero-fill
        # `continue` below, so a zero-`filled_quantity` candidate -- most
        # importantly the currently-ACTIVE, still-resting protective close
        # order itself, which is always a member of this same scanned set
        # -- never registered its own `broker_order_id` at all. That let
        # the exact same real broker execution be claimed twice: once by
        # the active row (contributing nothing, so never checked) and once
        # by a distinct historical close order (contributing its full
        # filled_quantity), simultaneously representing one broker order as
        # both a still-live stop and a completed exit. Registration and
        # conflict-checking now happen unconditionally for every candidate
        # that has a `broker_order_id` at all, before the zero-fill
        # `continue` -- a zero-filled candidate still occupies its
        # broker_order_id's identity within this scope even though it
        # contributes no quantity. Also, 13th round, Finding 1: the prior
        # matching-side `SUM(f2.quantity)` trusted the aggregate alone --
        # a hostile pair of fills (e.g. +4 and -1) can sum to the same
        # total a single genuine fill would, while one of them is not a
        # real, positive broker execution at all. The SQL SUM is no longer
        # consulted; every individual matching fill's own quantity is
        # independently authenticated (storage class, finiteness, strict
        # positivity) below, and the aggregate is computed here in Python
        # from only those validated values.
        try:
            exit_candidates = json.loads(row["exit_reservation_candidates_json"])
        except (TypeError, ValueError) as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s exit-reservation candidate evidence is not "
                "valid JSON"
            ) from exc
        if not isinstance(exit_candidates, list):
            raise BrokerPositionStopProvenanceIntegrityError(
                f"{canonical_position.symbol!r}'s exit-reservation candidate evidence is not a "
                "JSON array"
            )

        # 14th-round independent-review remediation, Finding 2: this
        # running total was previously accumulated with ordinary
        # `+=`, which consults the ambient (caller-controllable)
        # Decimal context -- a hostile low-precision/rounding-mode
        # context could silently round 3 + 0.04 to 3, masking a real
        # discrepancy. Every contribution is instead collected here and
        # summed once via `_exact_sum`, which is fully independent of
        # the ambient context (core.exposure_ledger).
        exit_candidate_filled_quantities: list[Decimal] = []
        seen_contributor_broker_order_ids: dict[str, str] = {}
        for candidate in exit_candidates:
            candidate_close_reservation_id = candidate["close_reservation_id"]
            candidate_filled_quantity_scaled = candidate["filled_quantity"]
            candidate_quantity_scale = candidate["quantity_scale"]
            if isinstance(candidate_filled_quantity_scaled, bool) or not isinstance(
                candidate_filled_quantity_scaled, int
            ):
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"close_reservations row {candidate_close_reservation_id!r} filled_quantity "
                    "is not a SQLite INTEGER storage-class value"
                )
            if isinstance(candidate_quantity_scale, bool) or not isinstance(
                candidate_quantity_scale, int
            ):
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"close_reservations row {candidate_close_reservation_id!r} quantity_scale "
                    "is not a SQLite INTEGER storage-class value"
                )
            try:
                candidate_filled_quantity = from_scaled_int(
                    candidate_filled_quantity_scaled, candidate_quantity_scale
                )
            except ValueError as exc:
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"close_reservations row {candidate_close_reservation_id!r} filled_quantity "
                    "is not a valid canonical scaled integer"
                ) from exc

            candidate_order_broker_order_id = candidate["order_broker_order_id"]
            candidate_claimed_client_order_id = candidate["claimed_client_order_id"]
            if candidate_order_broker_order_id is not None:
                prior_claimant = seen_contributor_broker_order_ids.get(
                    candidate_order_broker_order_id
                )
                if (
                    prior_claimant is not None
                    and prior_claimant != candidate_claimed_client_order_id
                ):
                    raise BrokerPositionStopProvenanceUnresolvedError(
                        f"broker_order_id {candidate_order_broker_order_id!r} is claimed as "
                        f"exit evidence by both {prior_claimant!r} and "
                        f"{candidate_claimed_client_order_id!r} -- the same broker execution "
                        "can never be counted twice, or simultaneously represent both a live "
                        "and a historical close order, across distinct close orders"
                    )
                seen_contributor_broker_order_ids[candidate_order_broker_order_id] = (
                    candidate_claimed_client_order_id
                )

            if candidate_filled_quantity == 0:
                continue

            if candidate["claimed_client_order_id"] is None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"close_reservations row {candidate_close_reservation_id!r} has nonzero "
                    f"filled_quantity {candidate_filled_quantity} but no claimed_client_order_id "
                    "-- an unclaimed/unsubmitted/RESERVED close reservation can never have "
                    "genuinely executed a fill"
                )
            if candidate["order_broker_order_id"] is None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"close_reservations row {candidate_close_reservation_id!r} claims "
                    f"client_order_id {candidate['claimed_client_order_id']!r} with nonzero "
                    f"filled_quantity {candidate_filled_quantity} but its orders row has no "
                    "broker_order_id -- never confirmed by the broker, only a local journal "
                    "intent"
                )
            if (
                candidate["order_symbol"] != candidate["symbol"]
                or candidate["order_strategy_id"] != candidate["strategy_id"]
            ):
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"close_reservations row {candidate_close_reservation_id!r}'s orders row "
                    f"symbol {candidate['order_symbol']!r}/strategy_id "
                    f"{candidate['order_strategy_id']!r} disagrees with its own symbol/"
                    f"strategy_id {candidate['symbol']!r}/{candidate['strategy_id']!r}"
                )
            if candidate["order_side"] != _SELL_ORDER_SIDE:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"close_reservations row {candidate_close_reservation_id!r}'s orders row "
                    f"has side {candidate['order_side']!r}, not {_SELL_ORDER_SIDE!r}"
                )
            if candidate["order_status"] not in _EXIT_EVIDENCE_ORDER_STATUSES:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"close_reservations row {candidate_close_reservation_id!r}'s orders row "
                    f"has status {candidate['order_status']!r}, not a status that can ever "
                    "explain a nonzero fill"
                )
            order_filled_quantity_raw = candidate["order_filled_quantity"]
            if order_filled_quantity_raw is None:
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"close_reservations row {candidate_close_reservation_id!r}'s orders row "
                    "has no filled_quantity"
                )
            order_filled_quantity = Decimal(str(order_filled_quantity_raw))
            if order_filled_quantity != candidate_filled_quantity:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"close_reservations row {candidate_close_reservation_id!r} filled_quantity "
                    f"{candidate_filled_quantity} disagrees with its own orders row's "
                    f"filled_quantity {order_filled_quantity}"
                )

            # 12th-round independent-review remediation, Finding 1: the
            # order row's own filled_quantity is still only journal
            # intent -- require real fills evidence, scoped to this exact
            # client_order_id, before trusting it.
            fills_total_count = candidate["order_fills_total_count"]
            fills_matching_count = candidate["order_fills_matching_count"]
            if (
                isinstance(fills_total_count, bool)
                or not isinstance(fills_total_count, int)
                or isinstance(fills_matching_count, bool)
                or not isinstance(fills_matching_count, int)
            ):
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"close_reservations row {candidate_close_reservation_id!r}'s orders row "
                    "fills evidence is not a SQLite INTEGER storage-class value"
                )
            if fills_matching_count == 0:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"close_reservations row {candidate_close_reservation_id!r} claims "
                    f"client_order_id {candidate['claimed_client_order_id']!r} with nonzero "
                    f"filled_quantity {candidate_filled_quantity} but its orders row has zero "
                    "matching fills rows -- no authentic broker execution evidence backs this fill"
                )
            if fills_total_count != fills_matching_count:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"close_reservations row {candidate_close_reservation_id!r}'s orders row "
                    f"client_order_id {candidate['claimed_client_order_id']!r} has "
                    f"{fills_total_count} fills rows but only {fills_matching_count} agree with "
                    "its own symbol/side -- mismatched fills evidence"
                )
            fills_matching_quantities = candidate["order_fills_matching_quantities"]
            if (
                not isinstance(fills_matching_quantities, list)
                or len(fills_matching_quantities) != fills_matching_count
            ):
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"close_reservations row {candidate_close_reservation_id!r}'s orders row "
                    "fills quantity evidence disagrees with its own matching fills count"
                )
            # 14th-round independent-review remediation, Finding 2: same
            # ambient-context hazard as `exit_candidate_filled_quantities`
            # below -- collected and summed once via `_exact_sum`, never
            # accumulated with ordinary `+=`.
            matching_fill_quantities: list[Decimal] = []
            for raw_fill_quantity in fills_matching_quantities:
                if isinstance(raw_fill_quantity, bool) or not isinstance(
                    raw_fill_quantity, (int, float)
                ):
                    raise BrokerPositionStopProvenanceIntegrityError(
                        f"close_reservations row {candidate_close_reservation_id!r}'s orders "
                        "row has a fills row whose quantity is not a SQLite numeric "
                        "storage-class value"
                    )
                if isinstance(raw_fill_quantity, float) and not math.isfinite(raw_fill_quantity):
                    raise BrokerPositionStopProvenanceIntegrityError(
                        f"close_reservations row {candidate_close_reservation_id!r}'s orders "
                        "row has a fills row whose quantity is not a finite number"
                    )
                fill_quantity = Decimal(str(raw_fill_quantity))
                if fill_quantity <= 0:
                    raise BrokerPositionStopProvenanceUnresolvedError(
                        f"close_reservations row {candidate_close_reservation_id!r}'s orders "
                        f"row has a fills row with quantity {fill_quantity}, not strictly "
                        "positive -- no authentic broker execution ever reports a "
                        "non-positive fill"
                    )
                matching_fill_quantities.append(fill_quantity)
            fills_quantity_sum = _exact_sum(matching_fill_quantities)
            if fills_quantity_sum != candidate_filled_quantity:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"close_reservations row {candidate_close_reservation_id!r}'s orders row "
                    f"client_order_id {candidate['claimed_client_order_id']!r} has fills summing "
                    f"to {fills_quantity_sum}, disagreeing with filled_quantity "
                    f"{candidate_filled_quantity}"
                )

            exit_candidate_filled_quantities.append(candidate_filled_quantity)

        total_exit_filled_quantity = _exact_sum(exit_candidate_filled_quantities)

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
            net_open_quantity = _exact_difference(entry_filled_quantity, total_exit_filled_quantity)
        except ValueError as exc:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s close_reservations rows' total filled_quantity "
                f"{total_exit_filled_quantity} (across every exit against this episode/parent "
                "entry) exceeds its parent entry_reservations row's own filled_quantity "
                f"{entry_filled_quantity} -- impossible total, more shares sold across all exits "
                "than were ever filled at entry"
            ) from exc
        if net_open_quantity != covered_quantity:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s parent entry_reservations row filled_quantity "
                f"{entry_filled_quantity} minus the total filled_quantity across every exit "
                f"against this episode/parent entry {total_exit_filled_quantity} = "
                f"{net_open_quantity}, disagreeing with covered_quantity {covered_quantity} -- "
                "the shares actually filled at entry, less everything already sold across every "
                "exit (active, finalized, or superseded), must exactly explain what is currently "
                "protected, or fail closed"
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
        # Independent-review remediation, 10th round, Finding 1: the local
        # close order's own time_in_force was never checked against the
        # matched broker order's own time_in_force -- a local+OTO-expected
        # time_in_force of 'day' while the broker order itself stayed
        # 'gtc' was previously accepted at face value.
        if row["close_order_time_in_force"] != matched_order.time_in_force.value:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} time_in_force "
                f"{row['close_order_time_in_force']!r} disagrees with the matched broker "
                f"order's own time_in_force {matched_order.time_in_force.value!r}"
            )
        if not is_oto_stop_attached and row["close_order_time_in_force"] != (
            _NON_OTO_EQUITY_TIME_IN_FORCE
        ):
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"local orders row {row['claimed_client_order_id']!r} time_in_force "
                f"{row['close_order_time_in_force']!r} disagrees with the one time_in_force "
                f"SPY/QQQ equity closes are ever resolved with, {_NON_OTO_EQUITY_TIME_IN_FORCE!r}"
            )

        # Independent-review remediation, 10th round, Finding 2: a close
        # order's real canonical_identity scheme depends on its protection
        # mode -- an OTO stop child is always exactly
        # f"{parent_client_order_id}|stop_child" (AdmissionStore.
        # t2b_response_ingestion's own literal), never the ordinary entry
        # strategy_id|symbol|side|decision_time scheme the prior round's
        # `_require_canonical_identity_prefix` wrongly applied here too --
        # rejecting the real value while accepting a fabricated one shaped
        # like the entry scheme.
        if is_oto_stop_attached:
            expected_close_order_canonical_identity = (
                f"{row['entry_claimed_client_order_id']}{_OTO_CHILD_CANONICAL_IDENTITY_SUFFIX}"
            )
            if row["close_order_canonical_identity"] != expected_close_order_canonical_identity:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"local orders row {row['claimed_client_order_id']!r} canonical_identity "
                    f"{row['close_order_canonical_identity']!r} disagrees with the real OTO "
                    f"stop-child scheme recomputed from its own proven parent order, "
                    f"{expected_close_order_canonical_identity!r}"
                )
        else:
            # A post_fill_best_effort_broker_stop close's real scheme is
            # phase7b_close_reservation_store._build_safety_canonical_
            # identity's strategy_id|symbol|sell|safety_authorization|
            # safety_authorization_id -- reconstructed here from the
            # already-proven strategy_id/symbol and this row's own
            # safety_authorization_id column; a NULL safety_authorization_id
            # fails closed below rather than being passed into the real
            # builder.
            if row["close_reservation_safety_authorization_id"] is None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s close_reservations row has no "
                    "safety_authorization_id -- a non-OTO broker-grounded protective stop "
                    "must be traceable to a real safety authorization"
                )
            expected_close_order_canonical_identity = _build_safety_canonical_identity(
                row["close_order_strategy_id"],
                canonical_position.symbol,
                row["close_reservation_safety_authorization_id"],
            )
            if row["close_order_canonical_identity"] != expected_close_order_canonical_identity:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"local orders row {row['claimed_client_order_id']!r} canonical_identity "
                    f"{row['close_order_canonical_identity']!r} disagrees with the real "
                    "safety-authorization scheme recomputed from its own proven strategy_id/"
                    f"symbol/safety_authorization_id, {expected_close_order_canonical_identity!r}"
                )

            # Independent-review remediation, 11th round, Finding 4: a
            # non-NULL safety_authorization_id column alone (an FK
            # existence check) was never proof that the real hold_safety_
            # authorizations row it names actually authorized and
            # reciprocally consumed *this* close -- mirrors the exact
            # invariants phase7b_close_reservation_store.
            # _validate_authorization_basis/_verify_safety_replay/
            # trg_close_reservation_claim_consumes_safety_authorization
            # prove at claim time, independently re-proven here.
            safety_authorization_id = row["close_reservation_safety_authorization_id"]
            if row["hsa_state"] is None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s close_reservations row names "
                    f"safety_authorization_id {safety_authorization_id!r} but no hold_safety_"
                    "authorizations row exists for it"
                )
            if row["hsa_state"] != "CONSUMED":
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} is in state "
                    f"{row['hsa_state']!r}, not 'CONSUMED' -- a materialized safety close "
                    "requires its authorization to have already been consumed"
                )
            if row["hsa_position_episode_id"] != row["position_episode_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} position_episode_id "
                    f"{row['hsa_position_episode_id']!r} disagrees with the protective stop's own "
                    f"{row['position_episode_id']!r}"
                )
            if row["hsa_strategy_id"] != row["episode_strategy_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} strategy_id "
                    f"{row['hsa_strategy_id']!r} disagrees with its own position_episodes row's "
                    f"strategy_id {row['episode_strategy_id']!r}"
                )
            if row["hsa_symbol"] != canonical_position.symbol:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} symbol "
                    f"{row['hsa_symbol']!r} disagrees with the broker-reported symbol "
                    f"{canonical_position.symbol!r}"
                )
            if row["hsa_side"] != _SELL_ORDER_SIDE:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} has side "
                    f"{row['hsa_side']!r}, not {_SELL_ORDER_SIDE!r}"
                )
            if row["hsa_order_type"] != row["close_order_order_type"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} order_type "
                    f"{row['hsa_order_type']!r} disagrees with the materialized close order's own "
                    f"order_type {row['close_order_order_type']!r}"
                )
            if row["hsa_purpose"] != _SAFETY_AUTHORIZATION_PROTECTIVE_STOP_PURPOSE:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} purpose "
                    f"{row['hsa_purpose']!r} disagrees with the one purpose that ever backs a "
                    f"protective_stop close, {_SAFETY_AUTHORIZATION_PROTECTIVE_STOP_PURPOSE!r}"
                )
            if row["hsa_trigger_key"] != row["close_reservation_trigger_key"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} trigger_key "
                    f"{row['hsa_trigger_key']!r} disagrees with its close_reservations row's own "
                    f"trigger_key {row['close_reservation_trigger_key']!r}"
                )
            if row["hsa_quantity_scale"] != close_reservation_quantity_scale:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} quantity_scale "
                    f"{row['hsa_quantity_scale']!r} disagrees with its close_reservations row's "
                    f"own quantity_scale {close_reservation_quantity_scale!r}"
                )
            hsa_max_authorized_quantity_scaled = _require_storage_int(
                row, "hsa_max_authorized_quantity"
            )
            try:
                hsa_max_authorized_quantity = from_scaled_int(
                    hsa_max_authorized_quantity_scaled, row["hsa_quantity_scale"]
                )
            except ValueError as exc:
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"hold_safety_authorizations {safety_authorization_id!r} "
                    "max_authorized_quantity is not a valid canonical scaled integer"
                ) from exc
            if hsa_max_authorized_quantity < close_granted_quantity:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} "
                    f"max_authorized_quantity {hsa_max_authorized_quantity} is less than the "
                    f"close reservation's own granted_quantity {close_granted_quantity}"
                )
            if row["hsa_expected_client_order_id"] != row["claimed_client_order_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} "
                    f"expected_client_order_id {row['hsa_expected_client_order_id']!r} disagrees "
                    "with the close_reservations row's own claimed_client_order_id "
                    f"{row['claimed_client_order_id']!r}"
                )
            if row["hsa_consumed_close_reservation_id"] != row["close_reservation_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} "
                    f"consumed_close_reservation_id {row['hsa_consumed_close_reservation_id']!r} "
                    "does not reciprocally show it was consumed by the resolving close_"
                    f"reservations row {row['close_reservation_id']!r}"
                )
            if row["hsa_consumed_client_order_id"] != row["claimed_client_order_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} "
                    f"consumed_client_order_id {row['hsa_consumed_client_order_id']!r} disagrees "
                    f"with the close_reservations row's own claimed_client_order_id "
                    f"{row['claimed_client_order_id']!r}"
                )
            if row["hsa_consumed_at"] != row["close_reservation_claimed_at"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"hold_safety_authorizations {safety_authorization_id!r} consumed_at "
                    f"{row['hsa_consumed_at']!r} disagrees with the close_reservations row's own "
                    f"claimed_at {row['close_reservation_claimed_at']!r}"
                )

            # Independent-review remediation, 11th round, Finding 4:
            # phase7b_close_reservation_store treats safety_consumption_
            # evidence as the actual consumption authority -- claim-time
            # admission requires an eligible, VERIFIED evidence row before
            # a safety close can ever be claimed
            # (_find_eligible_evidence/_admit_safety_reserved), and the
            # database's own trg_close_reservation_claim_consumes_safety_
            # authorization atomically links it. Never independently
            # re-derived here, only proven to exist and reciprocally agree.
            close_reservation_consumption_evidence_id = row[
                "close_reservation_consumption_evidence_id"
            ]
            if close_reservation_consumption_evidence_id is None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s close_reservations row has no "
                    "consumption_evidence_id -- a materialized safety close must be traceable to "
                    "the real consumption evidence that authorized it"
                )
            if row["sce_consumption_evidence_id"] is None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s close_reservations row names "
                    f"consumption_evidence_id {close_reservation_consumption_evidence_id!r} but "
                    "no safety_consumption_evidence row exists for it"
                )
            if (
                row["sce_safety_authorization_id"]
                != row["close_reservation_safety_authorization_id"]
            ):
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"safety_consumption_evidence {close_reservation_consumption_evidence_id!r} "
                    f"safety_authorization_id {row['sce_safety_authorization_id']!r} disagrees "
                    "with the close_reservations row's own safety_authorization_id "
                    f"{row['close_reservation_safety_authorization_id']!r}"
                )
            if row["sce_linked_close_reservation_id"] != row["close_reservation_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"safety_consumption_evidence {close_reservation_consumption_evidence_id!r} "
                    f"linked_close_reservation_id {row['sce_linked_close_reservation_id']!r} "
                    f"disagrees with the resolving close_reservations row "
                    f"{row['close_reservation_id']!r}"
                )
            if row["sce_consumed_by_close_reservation_id"] != row["close_reservation_id"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"safety_consumption_evidence {close_reservation_consumption_evidence_id!r} "
                    "consumed_by_close_reservation_id "
                    f"{row['sce_consumed_by_close_reservation_id']!r} disagrees with the "
                    f"resolving close_reservations row {row['close_reservation_id']!r}"
                )
            if row["sce_consumed_at"] != row["close_reservation_claimed_at"]:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"safety_consumption_evidence {close_reservation_consumption_evidence_id!r} "
                    f"consumed_at {row['sce_consumed_at']!r} disagrees with the close_"
                    f"reservations row's own claimed_at {row['close_reservation_claimed_at']!r}"
                )
            if row["sce_verifier_status"] != _SAFETY_CONSUMPTION_EVIDENCE_VERIFIED_STATUS:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"safety_consumption_evidence {close_reservation_consumption_evidence_id!r} "
                    f"verifier_status {row['sce_verifier_status']!r} is not "
                    f"{_SAFETY_CONSUMPTION_EVIDENCE_VERIFIED_STATUS!r}"
                )
            if row["sce_final_quantized_quantity"] is None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"safety_consumption_evidence {close_reservation_consumption_evidence_id!r} "
                    "has no final_quantized_quantity"
                )
            sce_final_quantized_quantity_scaled = _require_storage_int(
                row, "sce_final_quantized_quantity"
            )
            try:
                sce_final_quantized_quantity = from_scaled_int(
                    sce_final_quantized_quantity_scaled, close_reservation_quantity_scale
                )
            except ValueError as exc:
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"safety_consumption_evidence {close_reservation_consumption_evidence_id!r} "
                    "final_quantized_quantity is not a valid canonical scaled integer"
                ) from exc
            if sce_final_quantized_quantity != close_granted_quantity:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"safety_consumption_evidence {close_reservation_consumption_evidence_id!r} "
                    f"final_quantized_quantity {sce_final_quantized_quantity} disagrees with the "
                    f"close_reservations row's own granted_quantity {close_granted_quantity}"
                )

        # Independent-review remediation, 10th round, Finding 1: bind
        # order_type/limit_price exactly across every applicable
        # authority -- the protective_stops row's own limit_price, the
        # local close order's own limit_price, and the matched broker
        # order's own limit_price. For 'stop' (the only order_type an
        # OTO-attached chain can now reach, per the binding above), every
        # limit_price must be NULL -- a stop order has no limit leg. For
        # 'stop_limit' (only reachable via a non-OTO broker-grounded
        # close), every limit_price must be present, agree exactly, and
        # satisfy the same sell stop-limit safety relation phase7b_close_
        # reservation_store._validate_safety_order_specification enforces
        # at write time (limit_price <= stop_price) -- re-validated here,
        # never trusted as a write-time-only guarantee, since a corrupted
        # row could otherwise smuggle an unbound worst-case execution
        # price past this resolver.
        resolved_order_type = row["close_order_order_type"]
        if resolved_order_type == OrderType.STOP.value:
            if row["protective_stop_limit_price"] is not None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s active protective_stops row has a "
                    f"limit_price {row['protective_stop_limit_price']!r} set for order_type "
                    "'stop' -- a stop order has no limit leg"
                )
            if row["close_order_limit_price"] is not None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"local orders row {row['claimed_client_order_id']!r} has a limit_price "
                    f"{row['close_order_limit_price']!r} set for order_type 'stop' -- a stop "
                    "order has no limit leg"
                )
            if matched_order.limit_price is not None:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"broker order {row['claimed_client_order_id']!r} has a limit_price "
                    f"{matched_order.limit_price!r} set for order_type 'stop' -- a stop order "
                    "has no limit leg"
                )
            risk_bound_price = stop_price
        else:
            if (
                row["protective_stop_limit_price"] is None
                or row["close_order_limit_price"] is None
                or matched_order.limit_price is None
            ):
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s order_type is 'stop_limit' but at least "
                    "one of protective_stops.limit_price/local orders.limit_price/the matched "
                    "broker order's own limit_price is NULL -- a stop_limit order's worst-case "
                    "execution price can never be bounded without all three"
                )
            protective_stop_limit_price_scaled = _require_storage_int(
                row, "protective_stop_limit_price"
            )
            try:
                protective_stop_limit_price = from_scaled_int(
                    protective_stop_limit_price_scaled, stop_price_scale
                )
            except ValueError as exc:
                raise BrokerPositionStopProvenanceIntegrityError(
                    f"{canonical_position.symbol!r}'s active protective_stops row limit_price is "
                    "not a valid canonical scaled integer"
                ) from exc
            close_order_limit_price = Decimal(str(row["close_order_limit_price"]))
            broker_limit_price = Decimal(str(matched_order.limit_price))
            if (
                protective_stop_limit_price != close_order_limit_price
                or protective_stop_limit_price != broker_limit_price
            ):
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s stop_limit limit_price disagrees across "
                    f"protective_stops ({protective_stop_limit_price}), the local close order "
                    f"({close_order_limit_price}), and the matched broker order "
                    f"({broker_limit_price}) -- all three must agree exactly"
                )
            if protective_stop_limit_price > stop_price:
                raise BrokerPositionStopProvenanceUnresolvedError(
                    f"{canonical_position.symbol!r}'s sell stop_limit limit_price "
                    f"{protective_stop_limit_price} exceeds its own stop_price {stop_price} -- "
                    "a sell stop-limit's limit_price must never exceed its own stop_price"
                )
            risk_bound_price = protective_stop_limit_price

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

        # Independent-review remediation, 10th round, Finding 1: a
        # stop_limit order's worst-case guaranteed execution price is its
        # own limit_price, not its stop_price -- once triggered, it can
        # only ever fill at limit_price or better, and may not fill at all
        # below it. Bounding risk from stop_price alone (the prior round's
        # behavior) understates real exposure for any stop_limit whose
        # limit sits meaningfully below its stop; `risk_bound_price` is
        # stop_price for a plain 'stop' and limit_price for a 'stop_limit'
        # (bound above).
        try:
            stop_distance = _exact_difference(broker_entry_price, risk_bound_price)
        except ValueError as exc:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s active protective stop's worst-case execution "
                f"price {risk_bound_price} is not strictly below its broker-authoritative entry "
                f"price {broker_entry_price} -- non-positive stop distance can never be genuine "
                "open-risk provenance"
            ) from exc
        if stop_distance <= 0:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s active protective stop's worst-case execution "
                f"price {risk_bound_price} is not strictly below its broker-authoritative entry "
                f"price {broker_entry_price} -- non-positive stop distance can never be genuine "
                "open-risk provenance"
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
                "ps.limit_price AS protective_stop_limit_price, "
                "ps.price_scale AS stop_price_scale, "
                "ps.covered_quantity AS covered_quantity, "
                "ps.quantity_scale AS stop_quantity_scale, "
                "ps.parent_entry_reservation_id AS parent_entry_reservation_id, "
                "ps.close_reservation_id AS close_reservation_id, "
                "er.symbol AS reservation_symbol, "
                "er.position_episode_id AS reservation_episode_id, "
                "er.state AS reservation_state, "
                "er.strategy_id AS reservation_strategy_id, "
                "er.trigger_key AS entry_reservation_trigger_key, "
                "tse.decision_time AS entry_trigger_envelope_decision_time, "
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
                "eo.time_in_force AS entry_order_time_in_force, "
                "eo.status AS entry_order_status, "
                "eo.broker_order_id AS entry_order_broker_order_id, "
                "cr.symbol AS close_reservation_symbol, "
                "cr.position_episode_id AS close_reservation_episode_id, "
                "cr.parent_entry_reservation_id AS close_reservation_parent_entry_reservation_id, "
                "cr.originating_contingent_authorization_id AS "
                "close_reservation_originating_contingent_authorization_id, "
                "cr.safety_authorization_id AS close_reservation_safety_authorization_id, "
                "cr.reservation_kind AS close_reservation_kind, "
                "cr.state AS close_reservation_state, "
                "cr.strategy_id AS close_reservation_strategy_id, "
                "cr.claimed_client_order_id AS claimed_client_order_id, "
                "cr.trigger_key AS close_reservation_trigger_key, "
                "cr.claimed_at AS close_reservation_claimed_at, "
                "cr.consumption_evidence_id AS close_reservation_consumption_evidence_id, "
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
                "co.limit_price AS close_order_limit_price, "
                "(SELECT COALESCE(json_group_array(json_object("
                "'close_reservation_id', cr2.close_reservation_id, "
                "'state', cr2.state, "
                "'claimed_client_order_id', cr2.claimed_client_order_id, "
                "'strategy_id', cr2.strategy_id, "
                "'symbol', cr2.symbol, "
                "'quantity_scale', cr2.quantity_scale, "
                "'filled_quantity', cr2.filled_quantity, "
                "'order_broker_order_id', o2.broker_order_id, "
                "'order_symbol', o2.symbol, "
                "'order_strategy_id', o2.strategy_id, "
                "'order_side', o2.side, "
                "'order_status', o2.status, "
                "'order_filled_quantity', o2.filled_quantity, "
                "'order_fills_total_count', (SELECT COUNT(*) FROM fills f2 "
                "WHERE f2.client_order_id = o2.client_order_id), "
                "'order_fills_matching_count', (SELECT COUNT(*) FROM fills f2 "
                "WHERE f2.client_order_id = o2.client_order_id "
                "AND f2.symbol = o2.symbol AND f2.side = o2.side), "
                "'order_fills_matching_quantities', "
                "(SELECT COALESCE(json_group_array(f2.quantity), '[]') "
                "FROM fills f2 WHERE f2.client_order_id = o2.client_order_id "
                "AND f2.symbol = o2.symbol AND f2.side = o2.side)"
                ")), '[]') "
                "FROM close_reservations cr2 "
                "LEFT JOIN orders o2 ON o2.client_order_id = cr2.claimed_client_order_id "
                "WHERE cr2.position_episode_id = ps.position_episode_id "
                "AND cr2.parent_entry_reservation_id = ps.parent_entry_reservation_id) "
                "AS exit_reservation_candidates_json, "
                "oec.expected_child_spec_id AS oto_expected_child_spec_id, "
                "oec.symbol AS oto_expected_child_symbol, "
                "oec.side AS oto_expected_child_side, "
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
                "cpa.quantity_scale AS cpa_quantity_scale, "
                "cpa.authorized_quantity AS cpa_authorized_quantity, "
                "cpa.activated_quantity AS cpa_activated_quantity, "
                "cpa.released_quantity AS cpa_released_quantity, "
                "cpa.converted_quantity AS cpa_converted_quantity, "
                "oc.child_client_order_id AS oto_child_client_order_id, "
                "hsa.state AS hsa_state, "
                "hsa.position_episode_id AS hsa_position_episode_id, "
                "hsa.strategy_id AS hsa_strategy_id, "
                "hsa.symbol AS hsa_symbol, "
                "hsa.side AS hsa_side, "
                "hsa.order_type AS hsa_order_type, "
                "hsa.purpose AS hsa_purpose, "
                "hsa.trigger_key AS hsa_trigger_key, "
                "hsa.quantity_scale AS hsa_quantity_scale, "
                "hsa.max_authorized_quantity AS hsa_max_authorized_quantity, "
                "hsa.expected_client_order_id AS hsa_expected_client_order_id, "
                "hsa.consumed_close_reservation_id AS hsa_consumed_close_reservation_id, "
                "hsa.consumed_client_order_id AS hsa_consumed_client_order_id, "
                "hsa.consumed_at AS hsa_consumed_at, "
                "sce.consumption_evidence_id AS sce_consumption_evidence_id, "
                "sce.safety_authorization_id AS sce_safety_authorization_id, "
                "sce.linked_close_reservation_id AS sce_linked_close_reservation_id, "
                "sce.consumed_by_close_reservation_id AS sce_consumed_by_close_reservation_id, "
                "sce.consumed_at AS sce_consumed_at, "
                "sce.verifier_status AS sce_verifier_status, "
                "sce.final_quantized_quantity AS sce_final_quantized_quantity "
                "FROM position_episodes pe "
                "LEFT JOIN protective_stops ps "
                "ON ps.position_episode_id = pe.position_episode_id "
                "AND ps.state = ? "
                "LEFT JOIN entry_reservations er "
                "ON er.entry_reservation_id = ps.parent_entry_reservation_id "
                "LEFT JOIN trigger_signal_envelopes tse "
                "ON tse.trigger_key = er.trigger_key "
                "AND tse.strategy_id = er.strategy_id AND tse.symbol = er.symbol "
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
                "LEFT JOIN hold_safety_authorizations hsa "
                "ON hsa.safety_authorization_id = cr.safety_authorization_id "
                "LEFT JOIN safety_consumption_evidence sce "
                "ON sce.consumption_evidence_id = cr.consumption_evidence_id "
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
