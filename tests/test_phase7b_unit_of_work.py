"""Tests for tradebot.execution.admission.phase7b_unit_of_work.

Phase7BUnitOfWork always wraps a caller-supplied sqlite3.Connection (it
never opens or closes one itself) so that multiple repositories can share
exactly one connection/transaction for one logical operation. Cowork's
Slice 1 audit findings L1/L2 are runtime-wiring requirements on exactly
this seam:

L1: restore the caller's original PRAGMA foreign_keys value on exit.
L2: reject entry outright if the supplied connection is already inside a
    transaction, rather than attempting a nested BEGIN or silently no-op'ing
    PRAGMA foreign_keys (SQLite ignores that pragma mid-transaction).
"""

from __future__ import annotations

import sqlite3

import pytest

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.phase7b_unit_of_work import (
    Phase7BUnitOfWork,
    UnitOfWorkAlreadyActiveError,
)


@pytest.fixture
def conn(tmp_path) -> sqlite3.Connection:
    c = open_connection(tmp_path / "uow.sqlite3")
    yield c
    c.close()


def test_rejects_entry_when_connection_already_in_transaction(conn):
    conn.execute("BEGIN IMMEDIATE")
    uow = Phase7BUnitOfWork(conn)

    with pytest.raises(UnitOfWorkAlreadyActiveError):
        with uow.transaction():
            pass

    conn.rollback()


def _foreign_keys_value(conn: sqlite3.Connection) -> int:
    return conn.execute("PRAGMA foreign_keys").fetchone()[0]


def test_restores_original_foreign_keys_off_after_commit(conn):
    conn.execute("PRAGMA foreign_keys = OFF")
    uow = Phase7BUnitOfWork(conn)

    with uow.transaction():
        pass

    assert _foreign_keys_value(conn) == 0


def test_restores_original_foreign_keys_on_after_commit(conn):
    conn.execute("PRAGMA foreign_keys = ON")
    uow = Phase7BUnitOfWork(conn)

    with uow.transaction():
        pass

    assert _foreign_keys_value(conn) == 1


def test_foreign_keys_enforced_during_transaction_even_if_originally_off(conn):
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.executescript(
        "CREATE TABLE parent(id INTEGER PRIMARY KEY); "
        "CREATE TABLE child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id));"
    )
    uow = Phase7BUnitOfWork(conn)

    with pytest.raises(sqlite3.IntegrityError):
        with uow.transaction() as c:
            c.execute("INSERT INTO child (id, parent_id) VALUES (1, 999)")

    assert _foreign_keys_value(conn) == 0


def test_commits_on_success(conn):
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
    uow = Phase7BUnitOfWork(conn)

    with uow.transaction() as c:
        c.execute("INSERT INTO t (id) VALUES (1)")

    reopened = sqlite3.connect(conn.execute("PRAGMA database_list").fetchone()[2])
    try:
        assert reopened.execute("SELECT id FROM t").fetchall() == [(1,)]
    finally:
        reopened.close()


def test_rolls_back_and_still_restores_foreign_keys_on_exception(conn):
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
    uow = Phase7BUnitOfWork(conn)

    class _Boom(Exception):
        pass

    with pytest.raises(_Boom):
        with uow.transaction() as c:
            c.execute("INSERT INTO t (id) VALUES (1)")
            raise _Boom("simulated failure mid-operation")

    assert conn.execute("SELECT id FROM t").fetchall() == []
    assert _foreign_keys_value(conn) == 0
