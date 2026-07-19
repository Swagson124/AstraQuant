"""Startup reconciliation: compare the local SQLite journal against the
broker (the source of truth, CLAUDE.md rule #5) before trading resumes.

Broker-agnostic by construction (D4): this module imports only
brokers.base.BrokerInterface, never a concrete broker — enforced by
tests/test_architecture_boundaries.py.

Reconciler.run() is read-mostly. It NEVER calls
BrokerInterface.submit_order() or .cancel_order() — under no discrepancy
type does this module place, cancel, or otherwise correct anything at the
broker. The one write it performs is local: when a known order's status
differs between journal and broker, it delegates to the existing
OrderManager.sync_order_status() (itself broker-read + journal-write only)
to pull the broker's status into the journal — bookkeeping, not a trade.
Every other discrepancy (an order or position we cannot explain locally)
is reported only. Fabricating a canonical_identity/strategy_id for an
order this system didn't decide to place would corrupt the audit trail,
so unknown orders are never adopted into the journal.

On order-history completeness (why get_order() is trusted as
authoritative, not just list_open_orders()):
BrokerInterface.get_order() is documented (brokers/base.py) as "the
current state of the order, or None if the broker has no record of it" —
a full-history lookup, not an open-orders-only one. A terminal order
(filled/canceled/rejected/expired) legitimately and expectedly falls out
of list_open_orders() the instant it settles; that absence alone proves
nothing. AlpacaBroker implements get_order() via
get_order_by_client_id, which Alpaca's API does not filter by status —
consistent with test_alpaca_broker.py's existing coverage of fetching
orders by client_order_id regardless of state, and with
OrderManager.sync_order_status() already relying on get_order() to
observe a SUBMITTED order transitioning all the way to FILLED. Live-
verified 2026-07-18 (Phase 4 step 8 smoke test) against a real Alpaca
paper order through SUBMITTED and CANCELED. Not independently verified
for very old/purged orders (no long-retention scenario has been tested
against the real API); if a broker's get_order() ever turned out to have
a limited lookback window, ORDER_MISSING_AT_BROKER could false-positive
for that broker, and this module has no way to detect or work around that
from outside BrokerInterface. Only a None from get_order() — never mere
absence from list_open_orders() — is treated as "missing."

On positions, shorts, and fractional quantities:
No local position ledger exists yet (no portfolio/ module as of Phase 4),
so "the local position" is *computed* here from the journal's filled
orders (sum of filled_quantity, signed by side). That signing is what
makes a short position fall out correctly: a net-sell with no offsetting
prior buy nets negative, matching how core.models.Position already
represents shorts (its own docstring: "quantity may be negative to
represent a short"). None of SPEC.md's 5 initial strategies are expected
to short (all are long-only), but this computation makes no long-only
assumption — sign is all that distinguishes long from short, no separate
code path exists for either. Quantities are left as floats, never rounded
to whole units, so fractional crypto quantities (e.g. BTC/USD) reconcile
correctly; comparisons use a small epsilon (_POSITION_EPSILON) to absorb
float noise without masking real differences.

Failure behavior: reconciliation assumes the broker is already known
reachable (BrokerInterface.health_check() already passed — this module
does not re-run it). If a broker call fails anyway during the run, the
failure is logged at CRITICAL and re-raised as ReconciliationError —
fail closed. Discrepancies found (as opposed to a failure to complete)
are a normal, expected outcome, not an error.

The startup gate (Phase 5 step 5, CLAUDE.md rule #5): Reconciler.run_or_raise()
is the one sanctioned way a trading loop, strategy processing, or live data
consumption may begin. It runs reconciliation and raises — never returns a
"proceed anyway" signal — on either fail-closed path: reconciliation
couldn't complete (ReconciliationError, already raised by run(), let
through completely unwrapped) or it completed but found a discrepancy
(ReconciliationFailedError, raised here with the full report attached).
Neither failure is ever caught and downgraded to a warning or a return
value. Wiring run_or_raise() in before an actual trading loop begins is
Phase 10's job (no loop exists yet to gate) — this module only provides
the primitive, unconditionally.
"""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict

from tradebot.brokers.base import BrokerInterface
from tradebot.core.logging_config import get_logger
from tradebot.core.models import OrderSide, OrderStatus
from tradebot.execution.journal import OrderJournal
from tradebot.execution.order_manager import OrderManager

logger = get_logger("execution.reconciliation")

_OPEN_ORDER_STATUSES = frozenset(status for status in OrderStatus if not status.is_terminal)
_POSITION_EPSILON = 1e-8


class DiscrepancyType(StrEnum):
    """Every kind of journal/broker disagreement this module detects."""

    ORDER_UNKNOWN_LOCALLY = "order_unknown_locally"
    ORDER_MISSING_AT_BROKER = "order_missing_at_broker"
    ORDER_STATUS_MISMATCH = "order_status_mismatch"
    POSITION_UNKNOWN_LOCALLY = "position_unknown_locally"
    POSITION_MISSING_AT_BROKER = "position_missing_at_broker"
    POSITION_QUANTITY_MISMATCH = "position_quantity_mismatch"


class Discrepancy(BaseModel):
    """One disagreement between the journal and the broker."""

    model_config = ConfigDict(frozen=True)

    type: DiscrepancyType
    identifier: str
    """client_order_id for order discrepancies, symbol for position ones."""
    detail: str
    """Human-readable, states both the local and broker-reported values."""


class ReconciliationReport(BaseModel):
    """The outcome of one Reconciler.run() call."""

    model_config = ConfigDict(frozen=True)

    checked_at: datetime
    order_discrepancies: list[Discrepancy]
    position_discrepancies: list[Discrepancy]
    synced_client_order_ids: list[str]
    """Orders whose journal row was updated from the broker this run."""

    @property
    def has_discrepancies(self) -> bool:
        return bool(self.order_discrepancies or self.position_discrepancies)


class ReconciliationError(Exception):
    """Raised only when reconciliation itself could not complete (e.g. the
    broker was unreachable) — never for discrepancies found, which is a
    normal outcome reported in ReconciliationReport instead."""


class ReconciliationFailedError(Exception):
    """Raised by Reconciler.run_or_raise() when reconciliation completed
    but found one or more discrepancies — the startup gate has failed and
    nothing downstream (a trading loop, strategy processing, live data
    consumption) may begin.

    The full ReconciliationReport is attached as `.report` so a caller —
    or a human reading the traceback — can see exactly what was wrong,
    not just that something was.
    """

    def __init__(self, report: ReconciliationReport) -> None:
        self.report = report
        discrepancies = [*report.order_discrepancies, *report.position_discrepancies]
        detail = "; ".join(f"[{d.type.value}] {d.identifier}: {d.detail}" for d in discrepancies)
        super().__init__(
            f"Startup reconciliation found {len(report.order_discrepancies)} order "
            f"and {len(report.position_discrepancies)} position discrepancies — "
            f"refusing to allow trading to begin. {detail}"
        )


class Reconciler:
    """Compares the journal against the broker and reports discrepancies.
    Never places, cancels, or otherwise corrects anything at the broker."""

    def __init__(
        self, broker: BrokerInterface, journal: OrderJournal, order_manager: OrderManager
    ) -> None:
        self._broker = broker
        self._journal = journal
        self._order_manager = order_manager

    def run(self) -> ReconciliationReport:
        logger.info("Starting startup reconciliation")
        try:
            order_discrepancies, synced = self._reconcile_orders()
            position_discrepancies = self._reconcile_positions()
        except Exception as exc:
            logger.critical(
                "Reconciliation failed — broker could not be queried; refusing to "
                "treat this as a clean startup",
                exc_info=True,
            )
            raise ReconciliationError(
                f"Reconciliation could not complete: {type(exc).__name__}: {exc}"
            ) from exc

        report = ReconciliationReport(
            checked_at=datetime.now(UTC),
            order_discrepancies=order_discrepancies,
            position_discrepancies=position_discrepancies,
            synced_client_order_ids=synced,
        )
        if report.has_discrepancies:
            logger.warning(
                "Reconciliation completed with discrepancies",
                extra={
                    "order_discrepancy_count": len(order_discrepancies),
                    "position_discrepancy_count": len(position_discrepancies),
                    "synced_count": len(synced),
                },
            )
        else:
            logger.info("Reconciliation completed — journal and broker are in sync")
        return report

    def run_or_raise(self) -> ReconciliationReport:
        """The startup gate: run reconciliation and raise if it is not
        safe to proceed. No trading loop, strategy processing, or live
        data consumption may begin before this returns successfully.

        Three distinct, all fail-closed, failure modes:
        - reconciliation itself couldn't complete (broker unreachable,
          etc.) — the ReconciliationError already raised by run()
          propagates completely unwrapped and uncaught here, preserving
          its original traceback and __cause__.
        - run() returned something that isn't actually a
          ReconciliationReport — raises ReconciliationError. Checked by
          isinstance, not duck-typed attribute access: an object that
          merely happens to expose has_discrepancies=False would
          otherwise sail past a bare `if report.has_discrepancies` check
          and be returned as if it were a genuine clean report.
        - reconciliation completed but found a discrepancy — raises
          ReconciliationFailedError with the full report attached.

        Never catches any failure mode and downgrades it to a warning or
        a return value; all three are always exceptions.
        """
        report = self.run()
        if not isinstance(report, ReconciliationReport):
            raise ReconciliationError(
                f"Reconciler.run() returned {report!r}, not a "
                "ReconciliationReport — refusing to treat this as a clean "
                "startup."
            )
        if report.has_discrepancies:
            raise ReconciliationFailedError(report)
        return report

    def _reconcile_orders(self) -> tuple[list[Discrepancy], list[str]]:
        discrepancies: list[Discrepancy] = []
        synced: list[str] = []

        local_open_ids = {
            o.client_order_id for o in self._journal.list_orders(statuses=_OPEN_ORDER_STATUSES)
        }
        broker_open = {o.client_order_id: o for o in self._broker.list_open_orders()}

        for client_order_id in sorted(local_open_ids | broker_open.keys()):
            journal_order = self._journal.get_order(client_order_id)
            broker_order = broker_open.get(client_order_id)
            if broker_order is None:
                # Absent from the *open* list proves nothing by itself — see
                # module docstring "On order-history completeness". Only a
                # None from get_order() (full-history lookup) means missing.
                broker_order = self._broker.get_order(client_order_id)

            if journal_order is None:
                discrepancies.append(
                    Discrepancy(
                        type=DiscrepancyType.ORDER_UNKNOWN_LOCALLY,
                        identifier=client_order_id,
                        detail=(
                            f"Broker reports status={broker_order.status.value} for "
                            f"{client_order_id}, but the local journal has no record "
                            "of it."
                        ),
                    )
                )
                logger.error(
                    "Order known to broker but missing from local journal",
                    extra={
                        "client_order_id": client_order_id,
                        "broker_status": broker_order.status.value,
                    },
                )
                continue

            if broker_order is None:
                discrepancies.append(
                    Discrepancy(
                        type=DiscrepancyType.ORDER_MISSING_AT_BROKER,
                        identifier=client_order_id,
                        detail=(
                            f"Journal has {client_order_id} as status="
                            f"{journal_order.status.value}, but the broker has no "
                            "record of it at all (not just absent from the "
                            "open-orders list)."
                        ),
                    )
                )
                logger.error(
                    "Order in local journal has no record at broker",
                    extra={
                        "client_order_id": client_order_id,
                        "local_status": journal_order.status.value,
                    },
                )
                continue

            if journal_order.status != broker_order.status:
                discrepancies.append(
                    Discrepancy(
                        type=DiscrepancyType.ORDER_STATUS_MISMATCH,
                        identifier=client_order_id,
                        detail=(
                            f"Journal status={journal_order.status.value}, broker "
                            f"status={broker_order.status.value} for {client_order_id}."
                        ),
                    )
                )
                logger.warning(
                    "Order status mismatch between journal and broker — syncing "
                    "journal from broker (broker is the source of truth)",
                    extra={
                        "client_order_id": client_order_id,
                        "local_status": journal_order.status.value,
                        "broker_status": broker_order.status.value,
                    },
                )
                self._order_manager.sync_order_status(client_order_id)
                synced.append(client_order_id)

        return discrepancies, synced

    def _reconcile_positions(self) -> list[Discrepancy]:
        discrepancies: list[Discrepancy] = []
        computed = self._compute_local_positions()
        broker_positions = {p.symbol: p for p in self._broker.get_positions()}

        for symbol in sorted(set(computed) | set(broker_positions)):
            local_qty = computed.get(symbol, 0.0)
            broker_position = broker_positions.get(symbol)
            broker_qty = broker_position.quantity if broker_position is not None else 0.0

            if broker_position is None:
                discrepancies.append(
                    Discrepancy(
                        type=DiscrepancyType.POSITION_MISSING_AT_BROKER,
                        identifier=symbol,
                        detail=(
                            f"Journal-derived net position for {symbol} is "
                            f"{local_qty} (negative means short), but the broker "
                            "reports no position at all."
                        ),
                    )
                )
                logger.error(
                    "Journal implies a position the broker does not report",
                    extra={"symbol": symbol, "local_quantity": local_qty},
                )
            elif abs(local_qty) <= _POSITION_EPSILON:
                discrepancies.append(
                    Discrepancy(
                        type=DiscrepancyType.POSITION_UNKNOWN_LOCALLY,
                        identifier=symbol,
                        detail=(
                            f"Broker reports a position of {broker_qty} in {symbol} "
                            "(negative means short), but the local journal's filled "
                            "orders imply no position at all."
                        ),
                    )
                )
                logger.error(
                    "Broker reports a position the local journal cannot explain",
                    extra={"symbol": symbol, "broker_quantity": broker_qty},
                )
            elif abs(local_qty - broker_qty) > _POSITION_EPSILON:
                discrepancies.append(
                    Discrepancy(
                        type=DiscrepancyType.POSITION_QUANTITY_MISMATCH,
                        identifier=symbol,
                        detail=(
                            f"Journal-derived net position for {symbol} is "
                            f"{local_qty}, broker reports {broker_qty} (sign "
                            "indicates long/short; fractional values are normal "
                            "for crypto)."
                        ),
                    )
                )
                logger.error(
                    "Position quantity mismatch between journal and broker",
                    extra={
                        "symbol": symbol,
                        "local_quantity": local_qty,
                        "broker_quantity": broker_qty,
                    },
                )

        return discrepancies

    def _compute_local_positions(self) -> dict[str, float]:
        """Derive each symbol's expected net position from the journal's
        filled-order history — see module docstring "On positions, shorts,
        and fractional quantities"."""
        net: dict[str, float] = {}
        for order in self._journal.list_orders():
            if order.filled_quantity <= 0:
                continue
            signed = (
                order.filled_quantity if order.side == OrderSide.BUY else -order.filled_quantity
            )
            net[order.symbol] = net.get(order.symbol, 0.0) + signed
        return {symbol: qty for symbol, qty in net.items() if abs(qty) > _POSITION_EPSILON}
