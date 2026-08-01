"""PortfolioSnapshot: the immutable DTO that crosses the execution/risk
purity boundary (Phase 7 architecture review v5 §11, this implementation
round item 7 layering).

Lives in core/ deliberately: execution/portfolio_adapter.py (broker I/O)
produces it; risk/ (pure evaluation, Phase 7B) consumes it as a plain
argument. Neither side imports the other through this type — core/ has no
dependency on either.
"""

from __future__ import annotations

import math
from datetime import datetime

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.core.models import AccountInfo, Order, Position
from tradebot.core.position_reconstruction import POSITION_QUANTITY_EPSILON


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

    model_config = ConfigDict(frozen=True)

    assembly_started_at: datetime
    assembly_completed_at: datetime
    is_coherent: bool
    """False when the bounded double-read retry (PortfolioAdapter) could
    not observe two consecutive identical reads of account/positions/open
    orders — see that module's docstring for the exact algorithm."""
    retry_count: int

    account: AccountInfo
    positions: tuple[Position, ...]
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
