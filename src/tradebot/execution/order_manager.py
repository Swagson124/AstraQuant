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

Duplicate-submission / duplicate-position safety (CLAUDE.md rule #9):
the journal always records a PENDING_SUBMIT intent row for a decision's
deterministic client_order_id BEFORE any broker call is made (closes the
crash window identified in the Phase 4 review — 2026-07-18: previously
nothing was journaled until *after* a successful broker response, so a
crash between "broker accepted the order" and "journal write landed"
left no local record at all, and a naive retry would have submitted a
second, undetected order). Every call to submit_order() then falls into
one of three cases:
1. No journal row exists: build the order, journal it as PENDING_SUBMIT,
   then submit. Ordinary first attempt.
2. A journal row exists and is already broker-confirmed (any status other
   than PENDING_SUBMIT): the decision has already been submitted — return
   that row as-is, no broker call made.
3. A journal row exists and is still PENDING_SUBMIT: its fate is unknown
   — the earlier attempt may have crashed before ever calling the broker,
   or after the broker accepted it but before the confirmation was
   journaled. Ask the broker (get_order); never guess:
   - Broker has it -> that's authoritative (CLAUDE.md rule #5). Adopt its
     state into the journal and return it. No second submission is ever
     made — this is what actually prevents a duplicate position.
   - Broker has no record -> the earlier attempt never reached it. Fall
     through to case 1 and submit for real, with the same deterministic
     ID (the ID's determinism, not this recovery check, is what makes a
     genuine double-attempt safe if it ever raced with the broker itself
     — see execution/idempotency.py).

This recovery fires naturally on the same submit_order() call path
whenever the same logical decision recurs — including after a process
restart, since the deterministic ID is re-derived identically — so no
separate "run this once at startup" method is needed. It is deliberately
distinct from Reconciler (execution/reconciliation.py): reconciliation is
read-only and never resubmits anything, by design; this recovery is the
one place a *retry of the same decision* is allowed to actually reach the
broker again, and only after confirming the broker doesn't already have
it.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.brokers.base import BrokerInterface
from tradebot.core.logging_config import get_logger
from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, TimeInForce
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
        """Submit `request`, recover a prior crashed attempt, or return the
        already-journaled Order if this exact decision already reached the
        broker — see the module docstring for the three cases. Raises
        whatever the broker raises on failure; the PENDING_SUBMIT intent
        row is already journaled by then, so a subsequent retry with the
        same decision safely recovers or re-attempts."""
        canonical_identity = build_canonical_identity(
            request.strategy_id, request.symbol, request.side, request.decision_time
        )
        client_order_id = generate_client_order_id(
            request.strategy_id, request.symbol, request.side, request.decision_time
        )

        existing = self._journal.get_order(client_order_id)
        if existing is not None:
            if existing.status != OrderStatus.PENDING_SUBMIT:
                logger.info(
                    "Duplicate submission prevented — order already journaled",
                    extra={"client_order_id": client_order_id, "status": existing.status.value},
                )
                return existing

            recovered = self._recover_pending_submission(
                client_order_id, canonical_identity, request.strategy_id
            )
            if recovered is not None:
                return recovered
            # Broker confirmed it has no record of this ID — the earlier
            # attempt never reached it. Fall through and submit for real.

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
        # Journal the PENDING_SUBMIT intent BEFORE any broker interaction —
        # the crash-window fix. Whatever happens next (crash before the
        # broker call, crash after, or a clean success), this row already
        # durably records which decision this ID represents, which is
        # exactly what the recovery branch above needs to resolve safely.
        self._journal.record_order(order, canonical_identity, request.strategy_id)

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
                "Order submission failed after its PENDING_SUBMIT intent was "
                "already journaled — the row is preserved so a retry with the "
                "same decision can recover or safely re-attempt",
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

    def _recover_pending_submission(
        self, client_order_id: str, canonical_identity: str, strategy_id: str
    ) -> Order | None:
        """Resolve a PENDING_SUBMIT row of unknown fate by asking the
        broker — never guessing. Returns the recovered Order if the broker
        already has it (adopted into the journal as the authoritative
        state, CLAUDE.md rule #5), or None if the broker has no record at
        all, meaning it is safe for the caller to submit for real."""
        broker_order = self._broker.get_order(client_order_id)
        if broker_order is None:
            logger.warning(
                "PENDING_SUBMIT order has no record at the broker — a prior "
                "attempt never reached it; safe to (re)submit",
                extra={"client_order_id": client_order_id},
            )
            return None

        logger.warning(
            "Recovered a PENDING_SUBMIT order from a prior crash — the broker "
            "already has it; adopting its state into the journal, no second "
            "submission will be made",
            extra={
                "client_order_id": client_order_id,
                "broker_order_id": broker_order.broker_order_id,
                "recovered_status": broker_order.status.value,
            },
        )
        self._journal.record_order(broker_order, canonical_identity, strategy_id)
        return broker_order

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
