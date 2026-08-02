"""Read-only SQLite adapter for the Phase 7B exposure ledger."""

from __future__ import annotations

import sqlite3
from datetime import datetime
from decimal import DecimalException

from pydantic import ValidationError

from tradebot.core.exposure_ledger import EntryExposureObligation, ExposureLedgerSnapshot
from tradebot.core.models import Order, OrderSide
from tradebot.core.portfolio_snapshot import PortfolioSnapshot
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.risk.exposure_ledger import ACTIVE_ENTRY_OBLIGATION_STATES, build_exposure_ledger


class ExposureLedgerAdapterError(RuntimeError):
    """Base class for fail-closed exposure-ledger adapter failures."""


class ExposureLedgerAdapterIntegrityError(ExposureLedgerAdapterError):
    """Raised when journal reservations and snapshot orders disagree."""


class ExposureLedgerAdapter:
    """Builds an exposure ledger from one caller-owned SQLite connection."""

    # risk.exposure_ledger.ACTIVE_ENTRY_OBLIGATION_STATES is the single Python
    # authority for which reservation states are active — sorted once here so
    # the SQL placeholders/parameters below are derived deterministically from
    # it rather than kept as a second, independently-maintained literal that
    # could silently drift from the builder's own active-state contract.
    _ACTIVE_STATES: tuple[str, ...] = tuple(sorted(ACTIVE_ENTRY_OBLIGATION_STATES))

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def build_snapshot(
        self, portfolio_snapshot: PortfolioSnapshot, *, evaluated_at: datetime
    ) -> ExposureLedgerSnapshot:
        """Read active entry obligations once, validate order backing, and build the ledger."""
        placeholders = ", ".join("?" for _ in self._ACTIVE_STATES)
        try:
            cursor = self._conn.execute(
                "SELECT entry_reservation_id, symbol, state, original_notional, money_scale, "
                "validation_revision, claimed_client_order_id, claimed_at "
                "FROM entry_reservations "
                f"WHERE state IN ({placeholders}) "
                "ORDER BY entry_reservation_id",
                self._ACTIVE_STATES,
            )
        except sqlite3.Error as exc:
            raise ExposureLedgerAdapterIntegrityError(
                "active entry reservation SQLite read failed"
            ) from exc

        primary_error: sqlite3.Error | None = None
        columns: tuple[str, ...] = ()
        rows: tuple[dict[str, object], ...] = ()
        try:
            columns = tuple(item[0] for item in cursor.description)
            rows = tuple(dict(zip(columns, row, strict=True)) for row in cursor.fetchall())
        except sqlite3.Error as exc:
            primary_error = exc
        finally:
            try:
                cursor.close()
            except sqlite3.Error as close_exc:
                if primary_error is None:
                    primary_error = close_exc

        if primary_error is not None:
            raise ExposureLedgerAdapterIntegrityError(
                "active entry reservation SQLite read failed"
            ) from primary_error

        obligations = tuple(self._to_obligation(row) for row in rows)
        self._validate_order_backing(obligations, portfolio_snapshot)
        return build_exposure_ledger(portfolio_snapshot, obligations, evaluated_at=evaluated_at)

    @staticmethod
    def _require_storage_int(value: object, field: str) -> int:
        """SQLite has no INTEGER type enforcement beyond column affinity — a
        migrated `entry_reservations` row can carry an ordinary REAL or TEXT
        storage-class value for a declared-INTEGER column (e.g.
        `original_notional = 1.5`), and `from_scaled_int` would silently
        treat that as an exact scaled amount rather than raise. Every
        integer-scaled evidence field must therefore be an exact Python
        `int` — never `bool` (a SQLite-adjacent but semantically distinct
        type) and never `float`/`str` — before any conversion runs."""
        if isinstance(value, bool) or not isinstance(value, int):
            raise ExposureLedgerAdapterIntegrityError(
                f"entry_reservations.{field} must be a SQLite INTEGER storage-class value, "
                f"got {value!r} ({type(value).__name__})"
            )
        return value

    @staticmethod
    def _to_obligation(row: dict[str, object]) -> EntryExposureObligation:
        state = row["state"]
        claimed_client_order_id = row["claimed_client_order_id"]
        claimed_at = row["claimed_at"]
        is_reserved = state == "RESERVED"
        if is_reserved:
            if claimed_client_order_id is not None or claimed_at is not None:
                raise ExposureLedgerAdapterIntegrityError(
                    "inconsistent active entry reservation claim shape"
                )
        else:
            if (
                not isinstance(claimed_client_order_id, str)
                or not claimed_client_order_id.strip()
                or claimed_at is None
            ):
                raise ExposureLedgerAdapterIntegrityError(
                    "inconsistent active entry reservation claim shape"
                )
            ExposureLedgerAdapter._require_storage_int(claimed_at, "claimed_at")

        original_notional = ExposureLedgerAdapter._require_storage_int(
            row["original_notional"], "original_notional"
        )
        money_scale = ExposureLedgerAdapter._require_storage_int(row["money_scale"], "money_scale")
        validation_revision = ExposureLedgerAdapter._require_storage_int(
            row["validation_revision"], "validation_revision"
        )
        try:
            return EntryExposureObligation(
                entry_reservation_id=row["entry_reservation_id"],
                symbol=row["symbol"],
                state=state,
                original_notional=from_scaled_int(original_notional, money_scale),
                money_scale=money_scale,
                validation_revision=validation_revision,
                claimed_client_order_id=claimed_client_order_id,
            )
        except (TypeError, ValueError, ValidationError, DecimalException) as exc:
            raise ExposureLedgerAdapterIntegrityError(
                "malformed active entry reservation row"
            ) from exc

    @staticmethod
    def _canonicalize_order(order: object) -> Order:
        """`nonterminal_orders` is caller-supplied evidence, not something
        this adapter can trust to actually be a validated `Order` — a caller
        can bypass every Pydantic validator/coercion via
        `Order.model_construct` (e.g. `side="buy"` stored as a raw `str`,
        which would never match `is OrderSide.BUY`, or an out-of-range
        `quantity`). Re-running every field through the real `Order` model
        here, before side filtering, is what turns such a bypassed instance
        into either a correctly recognized order or a typed, fail-closed
        error — never a silently ignored one or a leaked internal
        exception."""
        if type(order) is not Order:
            raise ExposureLedgerAdapterIntegrityError(
                "nonterminal_orders must contain only exact Order instances"
            )
        if order.__pydantic_extra__:
            raise ExposureLedgerAdapterIntegrityError(
                "nonterminal order evidence must not contain extra fields"
            )
        raw_fields = order.__dict__.copy()
        expected_fields = set(Order.model_fields)
        if set(raw_fields) != expected_fields:
            raise ExposureLedgerAdapterIntegrityError(
                "nonterminal order evidence does not contain the exact Order fields"
            )
        try:
            return Order(**raw_fields)
        except (TypeError, ValueError, ValidationError, AttributeError) as exc:
            raise ExposureLedgerAdapterIntegrityError(
                "malformed nonterminal order evidence"
            ) from exc

    @staticmethod
    def _validate_order_backing(
        obligations: tuple[EntryExposureObligation, ...], portfolio_snapshot: PortfolioSnapshot
    ) -> None:
        claimed = [
            (obligation.claimed_client_order_id, obligation.symbol)
            for obligation in obligations
            if obligation.claimed_client_order_id is not None
        ]
        claimed_ids = [client_order_id for client_order_id, _symbol in claimed]
        if len(claimed_ids) != len(set(claimed_ids)):
            raise ExposureLedgerAdapterIntegrityError("duplicate claimed client order ID")

        try:
            raw_orders = tuple(portfolio_snapshot.nonterminal_orders)
        except TypeError as exc:
            raise ExposureLedgerAdapterIntegrityError(
                "nonterminal_orders must be an iterable of Order instances"
            ) from exc
        canonical_orders = tuple(
            ExposureLedgerAdapter._canonicalize_order(order) for order in raw_orders
        )

        buy_orders = tuple(order for order in canonical_orders if order.side is OrderSide.BUY)
        buy_keys = [(order.client_order_id, order.symbol) for order in buy_orders]
        any_terminal_buy = any(order.status.is_terminal for order in buy_orders)

        if any_terminal_buy:
            raise ExposureLedgerAdapterIntegrityError(
                "nonterminal_orders must never contain a terminal BUY order"
            )
        if any(not symbol.strip() for _client_order_id, symbol in buy_keys):
            raise ExposureLedgerAdapterIntegrityError("malformed nonterminal BUY order evidence")
        if len(buy_keys) != len(set(buy_keys)):
            raise ExposureLedgerAdapterIntegrityError(
                "duplicate nonterminal BUY order evidence for one client order ID and symbol"
            )
        if set(claimed) != set(buy_keys):
            raise ExposureLedgerAdapterIntegrityError(
                "active claimed entry reservations must match nonterminal BUY orders exactly "
                "by client order ID and symbol"
            )
