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

from tradebot.core.models import AccountInfo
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


def _reconstruct_canonical_account(value: object) -> AccountInfo | None:
    """Bottom-up reconstruction of the broker account -- the same defense
    ``risk.exposure_ledger._reconstruct_canonical_account``/``risk.
    broker_snapshot_authority._reconstruct_canonical_model``/``execution.
    admission.risk_context_service._reconstruct_canonical_broker_account``
    already apply to broker-account evidence elsewhere in this codebase.
    Strict pydantic re-validation of every field's *value* (never the
    original object identity) discards any hostile subclass a
    ``model_construct`` bypass smuggled in (e.g. a ``float`` subclass
    whose own ``__str__`` lies about its underlying numeric value) before
    any equity value is ever read back out of it (independent-review
    remediation, 5th round, Finding 1). Reaching this function with a
    value that fails reconstruction is structurally unreachable in
    production: ``require_entry_snapshot_authoritative`` (called
    immediately above, in ``build_snapshot``) already performs the
    identical reconstruction and raises first for any account that would
    fail it here -- the ``None`` fallback is defense in depth only, never
    relied on to detect a real violation."""
    if type(value) is not AccountInfo:
        return None
    try:
        field_values = {name: getattr(value, name) for name in AccountInfo.model_fields}
        return AccountInfo.model_validate(field_values, strict=True)
    except (AttributeError, TypeError, ValidationError, ValueError):
        return None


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
        # Independent-review remediation, 6th round, Finding 1 (IMPORTANT):
        # the `require_entry_snapshot_authoritative` call above already
        # performs a bottom-up canonical reconstruction of
        # `portfolio_snapshot.account` internally (that is how its own
        # identity check stays honest against a hostile float subclass
        # whose `__str__` lies), but this adapter previously performed its
        # own, second, independent reconstruction and then silently fell
        # back to the original, unreconstructed object whenever that
        # second reconstruction returned `None` -- letting `account_equity`
        # below be derived from whatever the original object currently
        # reports, never proven to agree with what authority validated.
        # `canonical_account` is the one reconstructed representation
        # every check/derivation below reads from now on; a reconstruction
        # failure here is never papered over with the original object.
        canonical_account = _reconstruct_canonical_account(portfolio_snapshot.account)
        if canonical_account is None:
            raise SpyQqqOpenRiskAdapterIntegrityError(
                "broker account does not satisfy canonical AccountInfo semantics"
            )
        if canonical_account.currency != "USD":
            raise SpyQqqOpenRiskAdapterIntegrityError(
                "SPY/QQQ open-risk evidence requires a USD-denominated account, got "
                f"{canonical_account.currency!r}"
            )
        if canonical_account.equity <= 0:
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

        account_equity = self._require_storage_equity(canonical_account)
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
    def _require_storage_equity(account: AccountInfo) -> Decimal:
        equity = account.equity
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
