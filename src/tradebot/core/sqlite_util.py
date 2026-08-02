"""The one sanctioned way to open a SQLite connection anywhere in Phase 7's
admission/execution layers.

SQLite disables foreign-key enforcement per-connection by default — a
connection that never runs `PRAGMA foreign_keys=ON` will silently allow a
row that violates a declared FOREIGN KEY. That defeats the entire point of
declaring FKs (Phase 7 architecture review, item 13). This module makes
that gap structurally hard to reintroduce: every component that needs a
raw sqlite3 connection (execution/admission/store.py's TradingUnitOfWork,
the account-activity applier, and any caller of
execution/risk_evidence_composer.py's RiskEvidenceComposer) calls
`open_connection()` — never `sqlite3.connect()` directly. PortfolioAdapter,
BrokerEvidenceAdapter, and RiskEvidenceComposer itself never call
`open_connection()`: the first two never touch SQLite at all, and
RiskEvidenceComposer only reads through a connection its caller already
opened and began a transaction on.

Kept a Phase 7 concern deliberately: execution/journal.py predates this
module and manages its own connection lifecycle (WAL + synchronous=NORMAL,
no foreign_keys=ON) as an already-shipped Phase 4 contract. It is not
modified here — Phase 4's journal has no FOREIGN KEY constraints to
enforce in the first place, so the gap this module closes did not apply
to it.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path


def open_connection(db_path: Path) -> sqlite3.Connection:
    """Open a sqlite3 connection with foreign-key enforcement, WAL
    durability, and row access by column name all pre-configured. Callers
    are responsible for their own transaction boundaries (BEGIN/commit/
    rollback) and for closing the connection.
    """
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.row_factory = sqlite3.Row
    return conn
