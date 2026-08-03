"""Read-only SQLite adapter for the SPY+QQQ combined open-risk cap's
account-bound evidence (Phase 7 policy-fast slice remediation).

Builds one immutable ``core.spy_qqq_open_risk_evidence.
SpyQqqOpenRiskSnapshot`` from a caller-owned connection: one broker-
grounded ``PortfolioSnapshot`` (already-authoritative account identity and
equity) plus exactly one read over ``entry_reservations`` for the complete,
currently-active SPY/QQQ reservation set, bound together into one
self-verifying identity.

This adapter has no own transaction guarantee -- it does not check
``conn.in_transaction`` itself, exactly like ``RiskPolicyAdapter``/
``SignalEnvelopeAdapter``/``ExposureLedgerAdapter`` don't either. The one
production caller that guarantees this read happens inside the same
already-active, retained transaction as every other risk-evidence read for
a trigger is ``execution.risk_evidence_composer.RiskEvidenceComposer``,
which checks ``conn.in_transaction`` exactly once for the whole composition
before calling this adapter (and every other one) and binds the result
into ``execution.coherent_risk_evidence_bundle.CoherentRiskEvidenceBundle``.
Constructing this adapter directly, outside that composition, is not the
trusted production path -- do not add a second, standalone call site for it.

Mirrors ``execution.exposure_ledger_adapter.ExposureLedgerAdapter``'s own
one-read contract and defenses exactly (storage-class validation, cursor
lifecycle, fail-closed translation of every ``sqlite3.Error``) rather than
inventing a second, independently-maintained pattern.
"""

from __future__ import annotations

import sqlite3
from datetime import datetime
from decimal import Decimal, DecimalException

from pydantic import ValidationError

from tradebot.core.portfolio_snapshot import PortfolioSnapshot
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.core.spy_qqq_open_risk_evidence import (
    ACTIVE_ENTRY_RISK_STATES,
    SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
    SpyQqqEntryRiskEvidence,
    SpyQqqOpenRiskSnapshot,
    compute_spy_qqq_open_risk_snapshot_identity,
)
from tradebot.risk.account_exclusivity import require_entry_safe
from tradebot.risk.broker_snapshot_authority import require_entry_snapshot_authoritative


class SpyQqqOpenRiskAdapterError(RuntimeError):
    """Base class for fail-closed SPY/QQQ open-risk adapter failures."""


class SpyQqqOpenRiskAdapterIntegrityError(SpyQqqOpenRiskAdapterError):
    """Raised when persisted active-entry-reservation evidence is missing
    or corrupt."""


class SpyQqqOpenRiskAdapter:
    """Builds one account-bound SPY/QQQ open-risk snapshot from one
    caller-owned SQLite connection."""

    _SPY_QQQ_SYMBOLS: tuple[str, ...] = ("QQQ", "SPY")
    _ACTIVE_STATES: tuple[str, ...] = tuple(sorted(ACTIVE_ENTRY_RISK_STATES))

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def build_snapshot(
        self, portfolio_snapshot: PortfolioSnapshot, *, evaluated_at: datetime
    ) -> SpyQqqOpenRiskSnapshot:
        """Read the complete active SPY/QQQ entry-reservation risk set
        once, and bind it to ``portfolio_snapshot``'s already-authoritative
        account identity/equity."""
        require_entry_snapshot_authoritative(portfolio_snapshot, evaluated_at=evaluated_at)
        require_entry_safe(portfolio_snapshot)
        if portfolio_snapshot.account.currency != "USD":
            raise SpyQqqOpenRiskAdapterIntegrityError(
                "SPY/QQQ open-risk evidence requires a USD-denominated account, got "
                f"{portfolio_snapshot.account.currency!r}"
            )
        if portfolio_snapshot.account.equity <= 0:
            raise SpyQqqOpenRiskAdapterIntegrityError(
                "SPY/QQQ open-risk evidence requires strictly positive account equity"
            )

        symbol_placeholders = ", ".join("?" for _ in self._SPY_QQQ_SYMBOLS)
        state_placeholders = ", ".join("?" for _ in self._ACTIVE_STATES)
        try:
            cursor = self._conn.execute(
                "SELECT entry_reservation_id, symbol, state, original_risk_amount, money_scale "
                "FROM entry_reservations "
                f"WHERE symbol IN ({symbol_placeholders}) AND state IN ({state_placeholders}) "
                "ORDER BY entry_reservation_id",
                (*self._SPY_QQQ_SYMBOLS, *self._ACTIVE_STATES),
            )
        except sqlite3.Error as exc:
            raise SpyQqqOpenRiskAdapterIntegrityError(
                "active SPY/QQQ entry reservation SQLite read failed"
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
            raise SpyQqqOpenRiskAdapterIntegrityError(
                "active SPY/QQQ entry reservation SQLite read failed"
            ) from primary_error

        entries = tuple(self._to_entry_risk_evidence(row) for row in rows)
        seen_ids = {entry.entry_reservation_id for entry in entries}
        if len(seen_ids) != len(entries):
            raise SpyQqqOpenRiskAdapterIntegrityError(
                "duplicate entry_reservation_id in active SPY/QQQ entry reservation evidence"
            )

        account_equity = self._require_storage_equity(portfolio_snapshot)
        identity = compute_spy_qqq_open_risk_snapshot_identity(
            schema_version=SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
            account_snapshot_identity=portfolio_snapshot.account_snapshot_identity,
            account_equity=account_equity,
            active_entry_risk=entries,
            computed_at=evaluated_at,
        )
        try:
            return SpyQqqOpenRiskSnapshot(
                schema_version=SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
                account_snapshot_identity=portfolio_snapshot.account_snapshot_identity,
                account_equity=account_equity,
                active_entry_risk=entries,
                computed_at=evaluated_at,
                snapshot_identity=identity,
            )
        except ValidationError as exc:
            raise SpyQqqOpenRiskAdapterIntegrityError(
                "active SPY/QQQ entry reservation evidence could not build a valid snapshot"
            ) from exc

    @staticmethod
    def _require_storage_equity(portfolio_snapshot: PortfolioSnapshot) -> Decimal:
        equity = portfolio_snapshot.account.equity
        if isinstance(equity, bool) or not isinstance(equity, (int, float)):
            raise SpyQqqOpenRiskAdapterIntegrityError(
                f"account.equity must be a real numeric value, got {equity!r}"
            )
        try:
            return Decimal(str(equity))
        except DecimalException as exc:
            raise SpyQqqOpenRiskAdapterIntegrityError(
                f"account.equity {equity!r} could not be converted to an exact Decimal"
            ) from exc

    @staticmethod
    def _require_storage_int(value: object, field: str) -> int:
        """Same defense ``ExposureLedgerAdapter._require_storage_int``
        performs: SQLite has no INTEGER type enforcement beyond column
        affinity, so a migrated row can carry an ordinary REAL or TEXT
        storage-class value for a declared-INTEGER column."""
        if isinstance(value, bool) or not isinstance(value, int):
            raise SpyQqqOpenRiskAdapterIntegrityError(
                f"entry_reservations.{field} must be a SQLite INTEGER storage-class value, "
                f"got {value!r} ({type(value).__name__})"
            )
        return value

    @staticmethod
    def _to_entry_risk_evidence(row: dict[str, object]) -> SpyQqqEntryRiskEvidence:
        original_risk_amount = SpyQqqOpenRiskAdapter._require_storage_int(
            row["original_risk_amount"], "original_risk_amount"
        )
        money_scale = SpyQqqOpenRiskAdapter._require_storage_int(row["money_scale"], "money_scale")
        try:
            return SpyQqqEntryRiskEvidence(
                entry_reservation_id=row["entry_reservation_id"],
                symbol=row["symbol"],
                state=row["state"],
                original_risk_amount=from_scaled_int(original_risk_amount, money_scale),
                money_scale=money_scale,
            )
        except (TypeError, ValueError, ValidationError, DecimalException) as exc:
            raise SpyQqqOpenRiskAdapterIntegrityError(
                "malformed active SPY/QQQ entry reservation row"
            ) from exc
