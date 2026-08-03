"""Read-only SQLite resolver for a broker-held SPY/QQQ position's own
protective-stop-distance provenance (independent-review remediation, 6th
round, Finding 3).

PROJECT.md §20's honest carry-forward left every real broker-held SPY/QQQ
position fail-closed with ``MissingStopDistanceProvenanceError`` -- safe,
but incomplete: an ordinary reconciled holding blocked every new entry,
and the SPY+QQQ combined open-risk cap could never be evaluated at all
once either symbol had a real position. This module supplies the missing,
narrow, durable authority: for one broker-reported ``Position``, resolve
its exact stop distance from the *one* currently-active protective stop
bound to its *one* currently-open local position episode -- both already
part of this codebase's existing position-episode/protective-stop schema
(``execution/admission/schema.py``) -- or fail closed with a specific,
typed reason.

Broker remains the sole source of truth for the position's existence and
quantity (CLAUDE.md rule #5); SQLite here supplies journaled provenance
only when identity/quantity/episode/order relationships are all proven,
never a caller-supplied or recomputed stop value. Mirrors
``execution.spy_qqq_open_risk_adapter.SpyQqqOpenRiskAdapter``'s own
one-read, caller-owned-connection contract exactly: one query, no own
transaction guarantee (the composing caller already holds one), fail-
closed translation of every ``sqlite3.Error``.
"""

from __future__ import annotations

import sqlite3
from decimal import Decimal

from pydantic import ValidationError

from tradebot.core.exposure_ledger import _exact_product
from tradebot.core.models import Position
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.core.spy_qqq_open_risk_evidence import PositionStopRiskEvidence

_ACTIVE_PROTECTIVE_STOP_STATE = "ACTIVE"
_OPEN_EPISODE_STATE = "OPEN"


class BrokerPositionStopProvenanceError(RuntimeError):
    """Base class for fail-closed broker-position stop-provenance
    resolution failures."""


class BrokerPositionStopProvenanceIntegrityError(BrokerPositionStopProvenanceError):
    """Raised when the underlying SQLite read fails or returns a
    storage-class value that violates this resolver's schema contract."""


class BrokerPositionStopProvenanceUnresolvedError(BrokerPositionStopProvenanceError):
    """Raised when no single, unambiguous, fully-covering, currently-
    active protective stop can be proven for a broker-reported position --
    missing, duplicate/conflicting, stale/closed/superseded, quantity-
    incomplete, or identity-mismatched provenance are all this same
    fail-closed outcome, never silently treated as "no risk"."""


def _reconstruct_canonical_position(value: object) -> Position | None:
    """Same bottom-up defense ``risk.exposure_ledger``/
    ``execution.spy_qqq_open_risk_adapter`` already apply to a broker-
    reported ``Position`` -- discards any hostile subclass a
    ``model_construct`` bypass smuggled into ``quantity`` before that
    value is ever compared against durably persisted coverage
    (independent-review remediation, 6th round, Finding 1's own pattern,
    applied fresh here rather than trusting a caller's own reconstruction
    -- this module has no other dependency on ``risk.exposure_ledger``)."""
    if type(value) is not Position:
        return None
    try:
        field_values = {name: getattr(value, name) for name in Position.model_fields}
        return Position.model_validate(field_values, strict=True)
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
    provenance from one caller-owned SQLite connection."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def resolve(self, position: Position) -> PositionStopRiskEvidence:
        """Returns the one authoritative ``PositionStopRiskEvidence`` for
        ``position``, or raises ``BrokerPositionStopProvenanceUnresolvedError``/
        ``BrokerPositionStopProvenanceIntegrityError`` fail-closed."""
        canonical_position = _reconstruct_canonical_position(position)
        if canonical_position is None:
            raise BrokerPositionStopProvenanceIntegrityError(
                "broker position does not satisfy canonical Position semantics"
            )

        try:
            cursor = self._conn.execute(
                "SELECT pe.position_episode_id AS position_episode_id, "
                "pe.symbol AS episode_symbol, "
                "pe.actual_avg_entry_price AS actual_avg_entry_price, "
                "pe.price_scale AS episode_price_scale, "
                "ps.protective_stop_id AS protective_stop_id, "
                "ps.stop_price AS stop_price, "
                "ps.price_scale AS stop_price_scale, "
                "ps.covered_quantity AS covered_quantity, "
                "ps.quantity_scale AS stop_quantity_scale, "
                "ps.parent_entry_reservation_id AS parent_entry_reservation_id, "
                "er.symbol AS reservation_symbol, "
                "er.position_episode_id AS reservation_episode_id "
                "FROM position_episodes pe "
                "LEFT JOIN protective_stops ps "
                "ON ps.position_episode_id = pe.position_episode_id "
                "AND ps.state = ? "
                "LEFT JOIN entry_reservations er "
                "ON er.entry_reservation_id = ps.parent_entry_reservation_id "
                "WHERE pe.symbol = ? AND pe.state = ? "
                "ORDER BY pe.position_episode_id, ps.protective_stop_id",
                (_ACTIVE_PROTECTIVE_STOP_STATE, canonical_position.symbol, _OPEN_EPISODE_STATE),
            )
        except sqlite3.Error as exc:
            raise BrokerPositionStopProvenanceIntegrityError(
                f"position-episode/protective-stop SQLite read failed for "
                f"{canonical_position.symbol!r}"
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
                f"position-episode/protective-stop SQLite read failed for "
                f"{canonical_position.symbol!r}"
            ) from primary_error

        if not rows:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"no OPEN position_episode found for broker-held {canonical_position.symbol!r} "
                "-- a real broker-held position has no local episode to bind its protective "
                "stop to"
            )

        episode_ids = {row["position_episode_id"] for row in rows}
        if len(episode_ids) > 1:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r} has {len(episode_ids)} OPEN position_episodes -- "
                "ambiguous, conflicting provenance sources"
            )

        stop_ids = {
            row["protective_stop_id"] for row in rows if row["protective_stop_id"] is not None
        }
        if not stop_ids:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s OPEN position_episode has no currently ACTIVE "
                "protective_stops row -- missing, stale, cancelled, superseded, or otherwise "
                "unprotected"
            )
        if len(stop_ids) > 1:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r} has {len(stop_ids)} currently ACTIVE "
                "protective_stops rows for the same position_episode -- ambiguous, "
                "conflicting provenance sources"
            )

        row = rows[0]
        if row["episode_symbol"] != canonical_position.symbol:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"position_episodes row symbol {row['episode_symbol']!r} disagrees with the "
                f"broker-reported symbol {canonical_position.symbol!r}"
            )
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
            entry_price = from_scaled_int(actual_avg_entry_price, episode_price_scale)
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

        stop_distance = entry_price - stop_price
        if stop_distance <= 0:
            raise BrokerPositionStopProvenanceUnresolvedError(
                f"{canonical_position.symbol!r}'s active protective stop price {stop_price} is "
                f"not strictly below its recorded entry price {entry_price} -- non-positive "
                "stop distance can never be genuine open-risk provenance"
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
