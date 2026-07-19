"""Tests for tradebot.core.sqlite_util.open_connection: foreign-key
enforcement must be on for every connection this project opens through it
(Phase 7 architecture review item 13)."""

import sqlite3

import pytest

from tradebot.core.sqlite_util import open_connection


def test_foreign_keys_pragma_is_on(tmp_path):
    conn = open_connection(tmp_path / "test.sqlite3")
    try:
        (value,) = conn.execute("PRAGMA foreign_keys").fetchone()
        assert value == 1
    finally:
        conn.close()


def test_foreign_key_violation_is_rejected(tmp_path):
    conn = open_connection(tmp_path / "test.sqlite3")
    try:
        conn.execute("CREATE TABLE parent (id TEXT PRIMARY KEY)")
        conn.execute(
            "CREATE TABLE child (id TEXT PRIMARY KEY, parent_id TEXT NOT NULL "
            "REFERENCES parent(id))"
        )
        conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY constraint failed"):
            conn.execute("INSERT INTO child (id, parent_id) VALUES ('c1', 'does-not-exist')")
    finally:
        conn.close()


def test_row_factory_allows_column_name_access(tmp_path):
    conn = open_connection(tmp_path / "test.sqlite3")
    try:
        conn.execute("CREATE TABLE t (name TEXT)")
        conn.execute("INSERT INTO t (name) VALUES ('hello')")
        conn.commit()
        row = conn.execute("SELECT name FROM t").fetchone()
        assert row["name"] == "hello"
    finally:
        conn.close()


def test_creates_parent_directory(tmp_path):
    nested = tmp_path / "a" / "b" / "c" / "test.sqlite3"
    conn = open_connection(nested)
    try:
        assert nested.parent.is_dir()
    finally:
        conn.close()


def test_wal_journal_mode_enabled(tmp_path):
    conn = open_connection(tmp_path / "test.sqlite3")
    try:
        (mode,) = conn.execute("PRAGMA journal_mode").fetchone()
        assert mode.lower() == "wal"
    finally:
        conn.close()
