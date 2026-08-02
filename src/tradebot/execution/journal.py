"""Local SQLite journal of orders and fills.

Per CLAUDE.md rule #5, this is a journal, never the source of truth — the
broker always wins on any discrepancy (reconciliation, a later step,
enforces that against BrokerInterface). What the journal uniquely knows
that the broker doesn't: *why* each client_order_id exists — the canonical
logical-identity string it was derived from (execution.idempotency) and
which strategy made the decision — stored for auditability and debugging,
not for correctness (the broker doesn't need or see this).

Crash safety: every write is one atomic SQLite transaction — Python's
sqlite3 connection commits on success or rolls back on any exception, so
there is no "half-written row" state to ever observe, even if the process
is killed mid-write. WAL mode is enabled for better durability than the
default rollback-journal mode, with synchronous=NORMAL: durable against an
application crash; the vanishingly rare gap it doesn't cover is an OS
crash or power loss during the exact commit instant. That tradeoff is
appropriate for a low-frequency, single-machine paper-trading journal —
not a production ledger.

Corruption handling: if the database file exists but fails
`PRAGMA integrity_check`, this raises JournalCorruptionError rather than
silently recreating an empty journal. Unlike the calendar/bar caches
(Phase 3), which are safely re-fetchable from Alpaca, the journal is the
*only* record of what this system has already attempted — silently
discarding it on corruption risks duplicate submissions or a missed
reconciliation. The safe failure is to stop and require manual inspection;
this module never deletes or overwrites a file that fails that check.

Connection-accepting read path (Phase 7B Slice 14, Task 1):
`list_orders_using_connection` reads the same `orders` table through a
caller-supplied, caller-owned connection instead of opening its own — a
future caller (e.g. `RiskEvidenceComposer`) that already owns an open
admission-schema connection against this same physical SQLite file can
read journal orders on that same connection/transaction rather than
opening a second one. It is caller-lifecycle-neutral: it never calls
`commit()`/`rollback()`/`close()`/`BEGIN` on the connection it is given,
never opens a connection of its own, and never translates a raw
`sqlite3.Error` into a typed exception — it raises exactly what SQLite
raised, unmodified. A caller that wants a typed error must translate it
itself, as `RiskEvidenceComposer` does.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from tradebot.core.models import Fill, Order, OrderSide, OrderStatus, OrderType, TimeInForce

DEFAULT_DB_PATH = Path(__file__).resolve().parents[3] / "data" / "journal.sqlite3"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    client_order_id TEXT PRIMARY KEY,
    canonical_identity TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    quantity REAL NOT NULL,
    order_type TEXT NOT NULL,
    time_in_force TEXT NOT NULL,
    status TEXT NOT NULL,
    limit_price REAL,
    stop_price REAL,
    broker_order_id TEXT,
    filled_quantity REAL NOT NULL DEFAULT 0,
    filled_avg_price REAL,
    submitted_at TEXT,
    updated_at TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fills (
    fill_id TEXT PRIMARY KEY,
    client_order_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    quantity REAL NOT NULL,
    price REAL NOT NULL,
    filled_at TEXT NOT NULL
);
"""


class JournalCorruptionError(Exception):
    """Raised when the journal database file exists but fails an integrity
    check. Never handled by silently recreating the file — the journal is
    the only record of what this system has already attempted, and
    discarding it risks duplicate order submissions."""


class OrderJournal:
    """Local SQLite journal of orders and fills. A journal, not the source
    of truth — see module docstring."""

    def __init__(self, db_path: Path = DEFAULT_DB_PATH) -> None:
        self._db_path = db_path
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._check_integrity_if_exists()
        with self._connect() as conn:
            conn.executescript(_SCHEMA)

    def _check_integrity_if_exists(self) -> None:
        if not self._db_path.exists():
            return
        conn = sqlite3.connect(self._db_path)
        try:
            try:
                result = conn.execute("PRAGMA integrity_check").fetchone()
            except sqlite3.DatabaseError as exc:
                # A file that isn't a valid SQLite database at all (e.g.
                # truncated, garbage bytes) raises here rather than
                # returning a query result.
                raise JournalCorruptionError(
                    f"Journal database at {self._db_path} is not a valid SQLite "
                    f"database: {exc}. Do not delete this file — back it up, "
                    "inspect it, and manually reconcile open orders against the "
                    "broker before resuming trading."
                ) from exc
            if result is None or result[0] != "ok":
                detail = result[0] if result else "no result from integrity_check"
                raise JournalCorruptionError(
                    f"Journal database at {self._db_path} failed integrity check: {detail}. "
                    "Do not delete this file — back it up, inspect it, and manually "
                    "reconcile open orders against the broker before resuming trading."
                )
        finally:
            conn.close()

    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self._db_path)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def record_order(self, order: Order, canonical_identity: str, strategy_id: str) -> None:
        """Insert or update the journal row for `order`, keyed by
        client_order_id. Called once at creation (PENDING_SUBMIT) and again
        on every subsequent lifecycle transition — created_at is preserved
        across updates (set only on first insert), everything else reflects
        the order's current state.
        """
        now = datetime.now(UTC).isoformat()
        with self._connect() as conn:
            existing = conn.execute(
                "SELECT created_at FROM orders WHERE client_order_id = ?",
                (order.client_order_id,),
            ).fetchone()
            created_at = existing["created_at"] if existing else now
            conn.execute(
                """
                INSERT INTO orders (
                    client_order_id, canonical_identity, strategy_id, symbol, side,
                    quantity, order_type, time_in_force, status, limit_price, stop_price,
                    broker_order_id, filled_quantity, filled_avg_price, submitted_at,
                    updated_at, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(client_order_id) DO UPDATE SET
                    canonical_identity=excluded.canonical_identity,
                    strategy_id=excluded.strategy_id,
                    status=excluded.status,
                    limit_price=excluded.limit_price,
                    stop_price=excluded.stop_price,
                    broker_order_id=excluded.broker_order_id,
                    filled_quantity=excluded.filled_quantity,
                    filled_avg_price=excluded.filled_avg_price,
                    submitted_at=excluded.submitted_at,
                    updated_at=excluded.updated_at
                """,
                (
                    order.client_order_id,
                    canonical_identity,
                    strategy_id,
                    order.symbol,
                    order.side.value,
                    order.quantity,
                    order.order_type.value,
                    order.time_in_force.value,
                    order.status.value,
                    order.limit_price,
                    order.stop_price,
                    order.broker_order_id,
                    order.filled_quantity,
                    order.filled_avg_price,
                    order.submitted_at.isoformat() if order.submitted_at else None,
                    order.updated_at.isoformat() if order.updated_at else None,
                    created_at,
                ),
            )

    def get_order(self, client_order_id: str) -> Order | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM orders WHERE client_order_id = ?", (client_order_id,)
            ).fetchone()
        return _row_to_order(row) if row is not None else None

    def list_orders(self, statuses: Iterable[OrderStatus] | None = None) -> list[Order]:
        with self._connect() as conn:
            return list_orders_using_connection(conn, statuses)

    def get_canonical_identity(self, client_order_id: str) -> str | None:
        """The human-readable audit trail for why this ID exists."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT canonical_identity FROM orders WHERE client_order_id = ?",
                (client_order_id,),
            ).fetchone()
        return row["canonical_identity"] if row is not None else None

    def get_strategy_id(self, client_order_id: str) -> str | None:
        """Which strategy's decision this client_order_id belongs to."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT strategy_id FROM orders WHERE client_order_id = ?",
                (client_order_id,),
            ).fetchone()
        return row["strategy_id"] if row is not None else None

    def record_fill(self, fill: Fill) -> None:
        """Insert `fill` if fill_id hasn't been recorded before — a no-op
        on a duplicate fill_id, so processing the same fill event twice
        (e.g. a retried poll) is always safe."""
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO fills
                    (fill_id, client_order_id, symbol, side, quantity, price, filled_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(fill_id) DO NOTHING
                """,
                (
                    fill.fill_id,
                    fill.client_order_id,
                    fill.symbol,
                    fill.side.value,
                    fill.quantity,
                    fill.price,
                    fill.filled_at.isoformat(),
                ),
            )

    def list_fills(self, client_order_id: str) -> list[Fill]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM fills WHERE client_order_id = ? ORDER BY filled_at",
                (client_order_id,),
            ).fetchall()
        return [
            Fill(
                client_order_id=row["client_order_id"],
                fill_id=row["fill_id"],
                symbol=row["symbol"],
                side=OrderSide(row["side"]),
                quantity=row["quantity"],
                price=row["price"],
                filled_at=datetime.fromisoformat(row["filled_at"]),
            )
            for row in rows
        ]


def list_orders_using_connection(
    conn: sqlite3.Connection, statuses: Iterable[OrderStatus] | None = None
) -> list[Order]:
    """Read every journaled order through `conn` — caller-owned, never
    opened/committed/rolled back/closed here. Raises a raw `sqlite3.Error`
    unmodified on failure; see the module docstring."""
    cursor = conn.execute("SELECT * FROM orders ORDER BY created_at")
    primary_error: sqlite3.Error | None = None
    rows: list[sqlite3.Row] = []
    try:
        rows = cursor.fetchall()
    except sqlite3.Error as exc:
        primary_error = exc
    finally:
        try:
            cursor.close()
        except sqlite3.Error as close_exc:
            if primary_error is None:
                primary_error = close_exc
    if primary_error is not None:
        raise primary_error

    orders = [_row_to_order(row) for row in rows]
    if statuses is not None:
        allowed = set(statuses)
        orders = [o for o in orders if o.status in allowed]
    return orders


def _row_to_order(row: sqlite3.Row) -> Order:
    return Order(
        client_order_id=row["client_order_id"],
        symbol=row["symbol"],
        side=OrderSide(row["side"]),
        quantity=row["quantity"],
        order_type=OrderType(row["order_type"]),
        time_in_force=TimeInForce(row["time_in_force"]),
        status=OrderStatus(row["status"]),
        limit_price=row["limit_price"],
        stop_price=row["stop_price"],
        broker_order_id=row["broker_order_id"],
        filled_quantity=row["filled_quantity"],
        filled_avg_price=row["filled_avg_price"],
        submitted_at=(datetime.fromisoformat(row["submitted_at"]) if row["submitted_at"] else None),
        updated_at=(datetime.fromisoformat(row["updated_at"]) if row["updated_at"] else None),
    )
