"""PortfolioSnapshot: the immutable DTO that crosses the execution/risk
purity boundary (Phase 7 architecture review v5 §11, this implementation
round item 7 layering).

Lives in core/ deliberately: execution/portfolio_adapter.py (broker I/O)
produces it; risk/ (pure evaluation, Phase 7B) consumes it as a plain
argument. Neither side imports the other through this type — core/ has no
dependency on either.
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict

from tradebot.core.models import AccountInfo, Order, Position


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
