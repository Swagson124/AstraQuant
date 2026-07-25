"""Phase7BUnitOfWork: the one place Slice 2 opens a transaction against a
Phase 7B-owned table.

Always wraps a caller-supplied `sqlite3.Connection` — it never opens or
closes one itself. This is deliberate: `Phase7BAttemptStore` composes an
`AttemptRepository` and an `EvidenceRepository` that must act within
exactly one connection/transaction per operation (recording acquisition
evidence must insert the evidence row and transition the attempt's state
in the same commit, per `trg_completion_requires_evidence`); the only
structural way to guarantee that is for every repository to receive the
same connection object, never to open its own.

Cowork's Slice 1 audit findings L1/L2 are runtime-wiring requirements on
exactly this seam, both deferred out of Slice 1 because Slice 1 introduced
no runtime wiring for a caller-supplied connection to begin with
(`AdmissionStore._unit_of_work()` always opens a fresh connection it fully
owns, so neither hazard below could arise there):

L1: a connection this unit-of-work does not own the whole lifecycle of may
    already carry a caller-chosen `PRAGMA foreign_keys` value for reasons
    unrelated to Phase 7B. This class forces it ON for the duration of its
    own transaction (Phase 7B's triggers depend on FK enforcement) and
    restores exactly the value it found, never a hardcoded default.
L2: `PRAGMA foreign_keys` is a no-op in SQLite once a transaction is
    already open — silently attempting to force it ON on an
    already-in-transaction connection would appear to succeed while not
    actually enabling enforcement. Entry is rejected outright in that case,
    before anything else is touched, rather than risking that silent gap.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager


class UnitOfWorkAlreadyActiveError(Exception):
    """Raised when `Phase7BUnitOfWork.transaction()` is entered on a
    connection that is already inside a transaction (L2). Never silently
    nested and never allowed to proceed as if `PRAGMA foreign_keys` had
    taken effect, since SQLite ignores that pragma mid-transaction."""


class Phase7BUnitOfWork:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    @property
    def conn(self) -> sqlite3.Connection:
        """The wrapped connection, for read-only use outside a transaction
        (e.g. a plain lookup that needs no multi-statement atomicity).
        Writers must go through `transaction()`, never this directly."""
        return self._conn

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        if self._conn.in_transaction:
            raise UnitOfWorkAlreadyActiveError(
                "Phase7BUnitOfWork.transaction() entered on a connection "
                "already inside a transaction — refusing rather than nesting "
                "BEGIN or silently no-op'ing PRAGMA foreign_keys."
            )

        original_foreign_keys = self._conn.execute("PRAGMA foreign_keys").fetchone()[0]
        self._conn.execute("PRAGMA foreign_keys = ON")
        try:
            self._conn.execute("BEGIN IMMEDIATE")
            yield self._conn
        except Exception:
            self._conn.rollback()
            raise
        else:
            self._conn.commit()
        finally:
            self._conn.execute(f"PRAGMA foreign_keys = {'ON' if original_foreign_keys else 'OFF'}")
