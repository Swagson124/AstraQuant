"""OrderManager: the single execution path from a validated trading
decision to a broker-confirmed, journaled Order (CLAUDE.md rule #1).

Wires together three pieces built in earlier Phase 4 steps — none of which
know about each other:
- execution.idempotency: derives a deterministic client_order_id from an
  order's logical identity (never generated here).
- execution.journal.OrderJournal: the local durability layer.
- brokers.base.BrokerInterface: the only way an order is actually
  submitted — this module depends only on that abstraction, never a
  concrete broker (D4; enforced by tests/test_architecture_boundaries.py).

Duplicate-submission safety (CLAUDE.md rule #9) has two layers, matching
execution/idempotency.py's documented design:
1. Fast path: if the journal already has a row for this decision's
   client_order_id, the decision has already been submitted by this or a
   prior process run — that row is returned as-is, no broker call made.
2. Backstop: if the journal has no row (e.g. the process crashed after a
   successful broker submission but before the journal write landed),
   submission is attempted again with the SAME deterministic ID. Nothing
   here inspects broker-specific error types to guess whether a prior
   attempt secretly succeeded — that would require importing a concrete
   broker's exception hierarchy, breaking broker-agnosticism. The broker's
   own duplicate-client-order-id rejection is the actual safety net for
   that race, exactly as execution/idempotency.py documents; resolving it
   locally is what startup reconciliation (a later step) is for.

Startup reconciliation against broker-reported positions/orders, and any
"was this actually a duplicate" recovery logic, are explicitly out of
scope for this step.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.brokers.base import BrokerInterface
from tradebot.core.logging_config import get_logger
from tradebot.core.models import Order, OrderSide, OrderType, TimeInForce
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.execution.journal import OrderJournal

logger = get_logger("execution.order_manager")


class OrderRequest(BaseModel):
    """A validated trading decision awaiting a client_order_id.

    Deliberately distinct from core.models.Order: Order requires a
    client_order_id already assigned, which is precisely what
    OrderManager.submit_order derives from this request's identity fields
    (strategy_id, symbol, side, decision_time) — never supplied by the
    caller, so two requests describing the same decision always collapse
    onto the same order.
    """

    model_config = ConfigDict(frozen=True)

    strategy_id: str
    symbol: str
    side: OrderSide
    decision_time: datetime
    quantity: float
    order_type: OrderType
    time_in_force: TimeInForce
    limit_price: float | None = None
    stop_price: float | None = None

    @model_validator(mode="after")
    def _validate(self) -> OrderRequest:
        if not self.strategy_id.strip():
            raise ValueError("OrderRequest.strategy_id must not be empty")
        if not self.symbol.strip():
            raise ValueError("OrderRequest.symbol must not be empty")
        if self.quantity <= 0:
            raise ValueError(f"OrderRequest.quantity must be positive, got {self.quantity}")
        if self.decision_time.tzinfo is None or self.decision_time.utcoffset() != timedelta(0):
            raise ValueError(
                f"OrderRequest.decision_time must be timezone-aware UTC, got {self.decision_time!r}"
            )
        return self


class OrderManager:
    """Turns a validated OrderRequest into a broker-confirmed, journaled
    Order — the single execution path (CLAUDE.md rule #1)."""

    def __init__(self, broker: BrokerInterface, journal: OrderJournal) -> None:
        self._broker = broker
        self._journal = journal

    def submit_order(self, request: OrderRequest) -> Order:
        """Submit `request`, or return the already-journaled Order if this
        exact decision was submitted before. Raises whatever the broker
        raises on failure; nothing is journaled when submission fails, so
        a subsequent retry re-attempts submission with the same
        deterministic client_order_id."""
        canonical_identity = build_canonical_identity(
            request.strategy_id, request.symbol, request.side, request.decision_time
        )
        client_order_id = generate_client_order_id(
            request.strategy_id, request.symbol, request.side, request.decision_time
        )

        existing = self._journal.get_order(client_order_id)
        if existing is not None:
            logger.info(
                "Duplicate submission prevented — order already journaled",
                extra={"client_order_id": client_order_id, "status": existing.status.value},
            )
            return existing

        order = Order(
            client_order_id=client_order_id,
            symbol=request.symbol,
            side=request.side,
            quantity=request.quantity,
            order_type=request.order_type,
            time_in_force=request.time_in_force,
            limit_price=request.limit_price,
            stop_price=request.stop_price,
        )

        logger.info(
            "Submitting order",
            extra={
                "client_order_id": client_order_id,
                "strategy_id": request.strategy_id,
                "symbol": request.symbol,
                "side": request.side.value,
                "quantity": request.quantity,
                "order_type": request.order_type.value,
            },
        )
        try:
            confirmed = self._broker.submit_order(order)
        except Exception:
            logger.error(
                "Order submission failed — not journaled; a retry with the same "
                "decision will re-attempt submission with the same client_order_id",
                extra={"client_order_id": client_order_id},
                exc_info=True,
            )
            raise

        self._journal.record_order(confirmed, canonical_identity, request.strategy_id)
        logger.info(
            "Order submitted and journaled",
            extra={
                "client_order_id": client_order_id,
                "broker_order_id": confirmed.broker_order_id,
                "status": confirmed.status.value,
            },
        )
        return confirmed

    def sync_order_status(self, client_order_id: str) -> Order:
        """Refresh the journal's record of `client_order_id` from the
        broker — the broker is always the source of truth for order state
        (CLAUDE.md rule #5). Raises ValueError if this manager has no
        journal record for the ID. If the broker has no record of it
        either (a reconciliation-worthy discrepancy, not resolved here),
        the local journal state is returned unchanged."""
        local = self._journal.get_order(client_order_id)
        if local is None:
            raise ValueError(f"No journal record for client_order_id {client_order_id!r}")

        remote = self._broker.get_order(client_order_id)
        if remote is None:
            logger.warning(
                "Broker has no record of a journaled order — local state left "
                "unchanged; this is a reconciliation-worthy discrepancy",
                extra={"client_order_id": client_order_id, "local_status": local.status.value},
            )
            return local

        canonical_identity = self._journal.get_canonical_identity(client_order_id)
        strategy_id = self._journal.get_strategy_id(client_order_id)
        self._journal.record_order(remote, canonical_identity, strategy_id)
        logger.info(
            "Order status synchronized from broker",
            extra={
                "client_order_id": client_order_id,
                "previous_status": local.status.value,
                "current_status": remote.status.value,
            },
        )
        return remote
