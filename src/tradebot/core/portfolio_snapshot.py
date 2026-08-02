"""PortfolioSnapshot: the immutable DTO that crosses the execution/risk
purity boundary (Phase 7 architecture review v5 §11, this implementation
round item 7 layering).

Lives in core/ deliberately: execution/portfolio_adapter.py (broker I/O)
produces it; risk/ (pure evaluation, Phase 7B) consumes it as a plain
argument. Neither side imports the other through this type — core/ has no
dependency on either.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Sequence
from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, StrictBool, StrictInt, StrictStr, model_validator

from tradebot.core.models import AccountInfo, Order, Position
from tradebot.core.position_reconstruction import POSITION_QUANTITY_EPSILON, compute_local_positions

BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION = 2
"""The one broker-snapshot evidence schema this codebase produces and
trusts. Not caller-selectable in production: PortfolioSnapshot always
binds this exact value into its own account_snapshot_identity, and
risk.broker_snapshot_authority independently rejects any other value
(including a numerically-equal bool/str/float) before trusting evidence."""


def _canonical_json(payload: object) -> str:
    """Deterministic JSON rendering used as both the identity hash input
    and a total-order sort key for positions/orders. ``allow_nan=False``
    makes ``json.dumps`` itself reject NaN/Infinity instead of silently
    emitting the non-standard ``NaN``/``Infinity`` tokens Python's default
    encoder would otherwise write."""
    try:
        return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            "broker snapshot identity payload contains a non-finite "
            "(NaN/Infinity) number or non-JSON value"
        ) from exc


def _canonical_account(account: AccountInfo) -> dict[str, object]:
    return {
        "account_id": account.account_id,
        "is_active": account.is_active,
        "is_trading_blocked": account.is_trading_blocked,
        "currency": account.currency,
        "cash": account.cash,
        "equity": account.equity,
        "buying_power": account.buying_power,
    }


def _canonical_position(position: Position) -> dict[str, object]:
    return {
        "symbol": position.symbol,
        "quantity": position.quantity,
        "avg_entry_price": position.avg_entry_price,
        "current_price": position.current_price,
    }


def _canonical_order(order: Order) -> dict[str, object]:
    return {
        "client_order_id": order.client_order_id,
        "symbol": order.symbol,
        "side": order.side.value,
        "quantity": order.quantity,
        "order_type": order.order_type.value,
        "time_in_force": order.time_in_force.value,
        "status": order.status.value,
        "limit_price": order.limit_price,
        "stop_price": order.stop_price,
        "broker_order_id": order.broker_order_id,
        "filled_quantity": order.filled_quantity,
        "filled_avg_price": order.filled_avg_price,
        "submitted_at": order.submitted_at.isoformat() if order.submitted_at is not None else None,
        "updated_at": order.updated_at.isoformat() if order.updated_at is not None else None,
    }


def _sorted_canonical(items: list[dict[str, object]]) -> list[dict[str, object]]:
    """Sort by each item's own full canonical JSON so broker return order
    never affects identity, while exact duplicates sort adjacently and are
    never dropped (this is a sort, not a de-duplication)."""
    return sorted(items, key=_canonical_json)


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


def compute_account_snapshot_identity(
    *,
    schema_version: int,
    assembly_started_at: datetime,
    assembly_completed_at: datetime,
    is_coherent: bool,
    retry_count: int,
    account: AccountInfo,
    positions: Sequence[Position],
    broker_open_orders: Sequence[Order],
) -> str:
    """Lowercase SHA-256 over one canonical version-2 JSON object binding
    schema version, the full assembly interval, coherence/retry metadata,
    account, every broker position field, and every final broker-open-order
    field.

    Journal state, locally reconstructed positions, merged journal-only
    orders, and human-readable integrity strings never enter this payload
    — only the exact final broker-only read does. Positions and open
    orders are canonicalized and sorted by their own full content
    (``_sorted_canonical``) so broker return order cannot alter identity,
    while duplicate entries are preserved rather than collapsed.
    """
    if type(schema_version) is not int or schema_version != BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION:
        raise ValueError(
            "schema_version must be exactly "
            f"{BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION!r}, got {schema_version!r}"
        )
    _require_utc("assembly_started_at", assembly_started_at)
    _require_utc("assembly_completed_at", assembly_completed_at)

    payload = {
        "schema_version": schema_version,
        "assembly_started_at": assembly_started_at.isoformat(),
        "assembly_completed_at": assembly_completed_at.isoformat(),
        "is_coherent": is_coherent,
        "retry_count": retry_count,
        "account": _canonical_account(account),
        "positions": _sorted_canonical([_canonical_position(p) for p in positions]),
        "broker_open_orders": _sorted_canonical([_canonical_order(o) for o in broker_open_orders]),
    }
    canonical = _canonical_json(payload)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class LocalPositionQuantity(BaseModel):
    """One locally reconstructed signed position quantity."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    symbol: str
    quantity: float

    @model_validator(mode="after")
    def _validate(self) -> LocalPositionQuantity:
        if not self.symbol.strip():
            raise ValueError("LocalPositionQuantity.symbol must not be empty")
        if not math.isfinite(self.quantity):
            raise ValueError("LocalPositionQuantity.quantity must be finite")
        if abs(self.quantity) <= POSITION_QUANTITY_EPSILON:
            raise ValueError("LocalPositionQuantity.quantity must represent a non-flat position")
        return self


class AccountExclusivityEvidence(BaseModel):
    """Journal-attributed evidence needed to evaluate new-entry safety.

    All tuples are sorted and unique so identical evidence has one stable
    representation. ``journal_known_broker_open_client_order_ids`` is an
    explicit subset of the broker-open IDs; the difference is therefore the
    set of broker orders the local journal cannot explain.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    broker_open_client_order_ids: tuple[str, ...]
    journal_known_broker_open_client_order_ids: tuple[str, ...]
    local_positions: tuple[LocalPositionQuantity, ...]

    @model_validator(mode="after")
    def _validate(self) -> AccountExclusivityEvidence:
        broker_ids = self.broker_open_client_order_ids
        known_ids = self.journal_known_broker_open_client_order_ids
        for label, identifiers in (
            ("broker_open_client_order_ids", broker_ids),
            ("journal_known_broker_open_client_order_ids", known_ids),
        ):
            if any(not identifier.strip() for identifier in identifiers):
                raise ValueError(f"{label} must contain only nonempty identifiers")
            if len(set(identifiers)) != len(identifiers):
                raise ValueError(f"{label} must be unique")
            if tuple(sorted(identifiers)) != identifiers:
                raise ValueError(f"{label} must be sorted")
        if not set(known_ids).issubset(broker_ids):
            raise ValueError(
                "journal-known broker-open identifiers must be a subset of broker-open "
                "identifiers"
            )
        symbols = tuple(position.symbol for position in self.local_positions)
        if len(set(symbols)) != len(symbols):
            raise ValueError("local_positions symbols must be unique")
        if tuple(sorted(symbols)) != symbols:
            raise ValueError("local_positions must be sorted by symbol")
        return self


class PortfolioSnapshot(BaseModel):
    """A snapshot assembled from potentially several broker calls, whose
    coherence (or lack of it) is recorded explicitly rather than implied
    by a single fresh timestamp (v5 §10 — "a fresh final timestamp must
    never make old or mixed components appear fresh")."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: StrictInt = BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION
    """Pinned to BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION and checked exactly
    by ``_validate`` below — not caller-selectable in production."""

    assembly_started_at: datetime
    assembly_completed_at: datetime
    """Captured immediately after the final broker read that established
    (or failed to establish) coherence — before ``OrderJournal.list_orders()``
    or any journal-derived computation, so a slow journal read can never
    widen the interval this snapshot's identity is bound to."""
    is_coherent: StrictBool
    """False when the bounded double-read retry (PortfolioAdapter) could
    not observe two consecutive identical reads of account/positions/open
    orders — see that module's docstring for the exact algorithm."""
    retry_count: StrictInt

    account: AccountInfo
    positions: tuple[Position, ...]
    broker_open_orders: tuple[Order, ...]
    """The exact final broker-only open-order objects from the read that
    established this snapshot's coherence — bound into
    ``account_snapshot_identity``. Distinct from ``nonterminal_orders``,
    which additionally merges journal-only rows the broker doesn't yet
    know about; those merged rows never alter broker content identity."""
    nonterminal_orders: tuple[Order, ...]
    """Merged broker open orders + local journal nonterminal orders (e.g.
    a PENDING_SUBMIT row the broker doesn't know about yet) — never broker
    open orders alone."""

    integrity_flags: tuple[str, ...]
    """Human-readable discrepancy/integrity notes accumulated during
    assembly — e.g. an order present in the journal but absent at the
    broker. Non-exhaustive in Phase 7A: full reconciliation-grade
    integrity classification is Phase 7B/7C's ExposureLedger/attribution
    logic; this module only records what it can observe while building
    the snapshot itself.
    """

    account_exclusivity: AccountExclusivityEvidence
    """Local attribution evidence derived from the same journal read used
    to merge ``nonterminal_orders``. Consumed by the pure Slice 7 new-entry
    gate; it does not itself make a policy decision."""

    account_snapshot_identity: StrictStr
    """Lowercase SHA-256 binding this snapshot's broker-only content — see
    ``compute_account_snapshot_identity``. It must be supplied explicitly
    and match the recomputation exactly, so ordinary construction can never
    produce a snapshot whose stored identity disagrees with its own content.
    ``risk.broker_snapshot_authority`` never trusts this field at face
    value — it independently repeats the same recomputation, which is what
    catches a snapshot built through an unsafe ``model_construct``/
    ``model_copy(update=...)`` bypass that changed content without
    updating the (then stale) stored identity."""

    @model_validator(mode="after")
    def _validate(self) -> PortfolioSnapshot:
        if (
            type(self.schema_version) is not int
            or self.schema_version != BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION
        ):
            raise ValueError(
                "PortfolioSnapshot.schema_version must be exactly "
                f"{BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION!r}, got {self.schema_version!r}"
            )
        _require_utc("PortfolioSnapshot.assembly_started_at", self.assembly_started_at)
        _require_utc("PortfolioSnapshot.assembly_completed_at", self.assembly_completed_at)
        if self.assembly_completed_at < self.assembly_started_at:
            raise ValueError(
                "PortfolioSnapshot.assembly_completed_at must not precede " "assembly_started_at"
            )
        if self.retry_count < 1:
            raise ValueError("PortfolioSnapshot.retry_count must be at least 1")
        expected_identity = compute_account_snapshot_identity(
            schema_version=self.schema_version,
            assembly_started_at=self.assembly_started_at,
            assembly_completed_at=self.assembly_completed_at,
            is_coherent=self.is_coherent,
            retry_count=self.retry_count,
            account=self.account,
            positions=self.positions,
            broker_open_orders=self.broker_open_orders,
        )
        if self.account_snapshot_identity != expected_identity:
            raise ValueError(
                "PortfolioSnapshot.account_snapshot_identity does not match its "
                "recomputed canonical broker-only identity"
            )
        return self


class BrokerOnlyEvidence(BaseModel):
    """Immutable evidence produced by the broker-only double-read/retry/
    coherence algorithm (Phase 7B Slice 14, Task 2), before any journal
    access. This is exactly what `execution.broker_evidence_adapter.
    BrokerEvidenceAdapter.acquire()` returns — the same self-verification
    contract `PortfolioSnapshot` already has, over broker-only content
    alone."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: StrictInt = BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION
    assembly_started_at: datetime
    assembly_completed_at: datetime
    is_coherent: StrictBool
    retry_count: StrictInt
    account: AccountInfo
    positions: tuple[Position, ...]
    broker_open_orders: tuple[Order, ...]
    account_snapshot_identity: StrictStr

    @model_validator(mode="after")
    def _validate(self) -> BrokerOnlyEvidence:
        if (
            type(self.schema_version) is not int
            or self.schema_version != BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION
        ):
            raise ValueError(
                "BrokerOnlyEvidence.schema_version must be exactly "
                f"{BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION!r}, got {self.schema_version!r}"
            )
        _require_utc("BrokerOnlyEvidence.assembly_started_at", self.assembly_started_at)
        _require_utc("BrokerOnlyEvidence.assembly_completed_at", self.assembly_completed_at)
        if self.assembly_completed_at < self.assembly_started_at:
            raise ValueError(
                "BrokerOnlyEvidence.assembly_completed_at must not precede " "assembly_started_at"
            )
        if self.retry_count < 1:
            raise ValueError("BrokerOnlyEvidence.retry_count must be at least 1")
        expected_identity = compute_account_snapshot_identity(
            schema_version=self.schema_version,
            assembly_started_at=self.assembly_started_at,
            assembly_completed_at=self.assembly_completed_at,
            is_coherent=self.is_coherent,
            retry_count=self.retry_count,
            account=self.account,
            positions=self.positions,
            broker_open_orders=self.broker_open_orders,
        )
        if self.account_snapshot_identity != expected_identity:
            raise ValueError(
                "BrokerOnlyEvidence.account_snapshot_identity does not match its "
                "recomputed canonical broker-only identity"
            )
        return self


def merge_broker_and_journal_evidence(
    broker_evidence: BrokerOnlyEvidence, journal_orders: Sequence[Order]
) -> PortfolioSnapshot:
    """Pure post-broker merge: journal-nonterminal-order merge into
    `nonterminal_orders`, journal-only integrity flags, and
    `account_exclusivity` derivation via `compute_local_positions`. Zero
    I/O — `journal_orders` is plain data, not a journal/broker object.
    `broker_evidence.account_snapshot_identity` flows through unchanged as
    `PortfolioSnapshot.account_snapshot_identity`: nothing here can alter
    broker-only content identity (Phase 7B Slice 14, Task 2)."""
    open_orders = broker_evidence.broker_open_orders
    journal_nonterminal = [o for o in journal_orders if not o.status.is_terminal]
    merged_by_id = {o.client_order_id: o for o in open_orders}
    integrity_flags: list[str] = []
    for jo in journal_nonterminal:
        if jo.client_order_id not in merged_by_id:
            merged_by_id[jo.client_order_id] = jo
            integrity_flags.append(
                f"journal-only nonterminal order not yet visible at broker: "
                f"{jo.client_order_id!r} (status={jo.status.value})"
            )

    if not broker_evidence.is_coherent:
        integrity_flags.append(
            f"snapshot did not stabilize after {broker_evidence.retry_count} attempts"
        )

    broker_open_ids = tuple(sorted(order.client_order_id for order in open_orders))
    journal_ids = {order.client_order_id for order in journal_orders}
    local_positions = compute_local_positions(journal_orders)
    account_exclusivity = AccountExclusivityEvidence(
        broker_open_client_order_ids=broker_open_ids,
        journal_known_broker_open_client_order_ids=tuple(
            identifier for identifier in broker_open_ids if identifier in journal_ids
        ),
        local_positions=tuple(
            LocalPositionQuantity(symbol=symbol, quantity=quantity)
            for symbol, quantity in sorted(local_positions.items())
        ),
    )

    return PortfolioSnapshot(
        schema_version=broker_evidence.schema_version,
        assembly_started_at=broker_evidence.assembly_started_at,
        assembly_completed_at=broker_evidence.assembly_completed_at,
        is_coherent=broker_evidence.is_coherent,
        retry_count=broker_evidence.retry_count,
        account=broker_evidence.account,
        positions=broker_evidence.positions,
        broker_open_orders=broker_evidence.broker_open_orders,
        nonterminal_orders=tuple(merged_by_id.values()),
        integrity_flags=tuple(integrity_flags),
        account_exclusivity=account_exclusivity,
        account_snapshot_identity=broker_evidence.account_snapshot_identity,
    )
