"""SDK-independent nested-order and order-history result types.

Phase 7A Step 0 empirical spike (PROJECT.md): Alpaca's `Order` model
carries a `legs` field, but this project's broker-agnostic `core.models
.Order` has no child-leg collection — adding one there would be a
compatibility-impacting change to a Phase 1-6 contract for a Phase 7-only
concept. These types exist instead: broker-agnostic, additive, and the
only shape that crosses out of brokers/alpaca/ carrying nested-order
evidence (D4) — no Alpaca SDK request or response type escapes the
adapter.
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict

from tradebot.core.models import Order


class NestedOrderView(BaseModel):
    """One parent order with its child legs explicitly resolved — never
    assembled from a response that merely happened to include legs by
    default (Phase 7A Step 0 spike: some Alpaca calls include legs without
    an explicit nested flag, but this is not a guaranteed contract)."""

    model_config = ConfigDict(frozen=True)

    parent: Order
    children: tuple[Order, ...]


class OrderHistoryQuery(BaseModel):
    """Broker-agnostic order-history query. Concrete brokers translate
    this into their own SDK request shape internally — callers outside
    brokers/ never construct a raw broker-specific request object."""

    model_config = ConfigDict(frozen=True)

    status: Literal["open", "closed", "all"]
    after: str | None = None
    """ISO-8601 UTC timestamp, exclusive lower bound — broker-specific
    inclusivity semantics were not empirically verified (Phase 7A Step 0
    spike), so callers should not depend on exact boundary behavior."""
    until: str | None = None
    limit: int | None = None
    direction: Literal["asc", "desc"] = "desc"
    include_nested_legs: bool = False


class OrderHistoryResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    orders: tuple[NestedOrderView, ...]
    retrieval_evidence: str
    """Free-text description of the query actually issued, for audit —
    e.g. which endpoint, which parameters, when."""
