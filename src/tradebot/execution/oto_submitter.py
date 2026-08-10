"""OtoSubmitter: orchestrates T2a -> broker RPC -> T2b for an OTO
entry with a STOP or STOP_LIMIT protective child (Phase 7 architecture review v5
§2/§3, v5.1 items 1-4, this implementation round item 1).

Deliberately built against `OtoOrderPort` — a narrow protocol this module
owns — rather than `brokers.base.BrokerInterface` directly: `submit_order`
today accepts one `Order`, with no shape for an attached OTO stop child
(Phase 7A Step 0 spike: Alpaca's `order_class="oto"` + `stop_loss=...`
submission has no equivalent in this codebase's broker abstraction yet).
Extending `BrokerInterface`/`AlpacaBroker` with real OTO submission is
Phase 7C's "execution workflows" work, not Phase 7A's — this module
implements the *orchestration mechanics* (the T2a/T2b transaction split,
held outside any broker RPC) against an injectable port so those
mechanics are fully tested now, without wiring a real order-submission
path yet. No production code path in this module can place a live or
paper order — nothing here imports brokers/alpaca or constructs an
alpaca-py request.

Layering (architecture review item 8, this round): this module never
writes raw SQL — every admission-table mutation goes through
`AdmissionStore`. It also never imports brokers/alpaca directly; the
`OtoOrderPort` protocol is the only broker-shaped dependency, injected by
the caller (Phase 7C's concern to satisfy with a real implementation).
"""

from __future__ import annotations

from typing import Protocol

from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.execution.admission.models import ExpectedChildSpec, ResolvedChildEvidence, T2bResult
from tradebot.execution.admission.store import AdmissionStore


class OtoParentSubmissionResult:
    """What a successful (or crash-recovered) OTO submission attempt
    yields: the parent's confirmed broker state plus exactly the evidence
    T2b needs for its one expected child."""

    __slots__ = (
        "broker_order_id",
        "status",
        "filled_quantity",
        "child",
    )

    def __init__(
        self,
        *,
        broker_order_id: str,
        status: str,
        filled_quantity: float,
        child: ResolvedChildEvidence,
    ) -> None:
        self.broker_order_id = broker_order_id
        self.status = status
        self.filled_quantity = filled_quantity
        self.child = child


class OtoOrderPort(Protocol):
    """The only broker-shaped dependency this module has. A real
    implementation (Phase 7C) would translate this into an Alpaca OTO
    submission; tests inject a fake."""

    def submit_oto(
        self,
        *,
        client_order_id: str,
        symbol: str,
        quantity: float,
        limit_price: float,
        time_in_force: str,
        stop_price: float,
        child_order_type: str,
        child_limit_price: float | None,
    ) -> OtoParentSubmissionResult: ...

    def recover_oto(self, *, client_order_id: str) -> OtoParentSubmissionResult | None:
        """Explicit-nested recovery lookup after a lost response (T2a
        committed, but the caller doesn't know whether the broker RPC
        itself succeeded). Returns None if the broker has no record at
        all — safe to retry the submission for real."""
        ...


class OtoSubmitter:
    def __init__(self, port: OtoOrderPort, store: AdmissionStore) -> None:
        self._port = port
        self._store = store

    def submit(
        self,
        *,
        entry_reservation_id: str,
        contingent_authorization_id: str,
        parent_client_order_id: str,
        canonical_identity: str,
        strategy_id: str,
        symbol: str,
        quantity: int,
        limit_price: int,
        stop_price: int,
        protective_order_type: str,
        protective_limit_price: int | None,
        time_in_force: str,
        quantity_scale: int,
        price_scale: int,
    ) -> T2bResult:
        """T2a, then the broker RPC (held outside any SQLite transaction),
        then T2b. If the RPC itself raises, this method does not guess at
        the outcome — it re-raises, leaving T2a's durable state as the
        recovery anchor for a later call to `recover`.

        `quantity`/`limit_price`/`stop_price`/`protective_limit_price` are
        scaled integers (core.scaled_decimal), matching every other
        admission-layer value — never raw floats — so the expected/actual
        child-spec comparison in T2b compares like units. They are
        converted to real values only at the two boundaries that need them:
        the journaled `orders` row (core.models.Order.quantity/limit_price
        are floats) and the broker port call. `protective_order_type` is
        the protective child's own order type ("stop" | "stop_limit");
        `protective_limit_price` must be None for "stop" and a scaled
        integer for "stop_limit" — this method does not itself enforce
        that pairing, T2a's own binding validation does.
        """
        real_quantity = float(from_scaled_int(quantity, quantity_scale))
        real_limit_price = float(from_scaled_int(limit_price, price_scale))
        real_stop_price = float(from_scaled_int(stop_price, price_scale))
        real_protective_limit_price = (
            float(from_scaled_int(protective_limit_price, price_scale))
            if protective_limit_price is not None
            else None
        )

        expected_child = ExpectedChildSpec(
            parent_client_order_id=parent_client_order_id,
            symbol=symbol,
            max_quantity=quantity,
            quantity_scale=quantity_scale,
            stop_price=stop_price,
            price_scale=price_scale,
            order_type=protective_order_type,
            limit_price=protective_limit_price,
            time_in_force=time_in_force,
        )
        self._store.t2a_presubmit_admission(
            entry_reservation_id=entry_reservation_id,
            contingent_authorization_id=contingent_authorization_id,
            parent_client_order_id=parent_client_order_id,
            canonical_identity=canonical_identity,
            strategy_id=strategy_id,
            symbol=symbol,
            quantity=real_quantity,
            limit_price=real_limit_price,
            time_in_force=time_in_force,
            expected_child=expected_child,
        )

        # No SQLite transaction is held across this call (architecture
        # review item 1 / this round's explicit correction).
        result = self._port.submit_oto(
            client_order_id=parent_client_order_id,
            symbol=symbol,
            quantity=real_quantity,
            limit_price=real_limit_price,
            time_in_force=time_in_force,
            stop_price=real_stop_price,
            child_order_type=protective_order_type,
            child_limit_price=real_protective_limit_price,
        )

        return self._store.t2b_response_ingestion(
            parent_client_order_id=parent_client_order_id,
            parent_broker_order_id=result.broker_order_id,
            parent_status=result.status,
            parent_filled_quantity=result.filled_quantity,
            children=[result.child],
        )

    def recover(self, *, parent_client_order_id: str) -> T2bResult | None:
        """Resume after a crash/lost response between T2a's commit and
        T2b. Queries the injected port's explicit-nested recovery lookup
        (never trusting default response expansion — v5.1 item 7) and, if
        evidence exists, completes T2b from it. Returns None if the
        broker has no record at all (T2a's PENDING_SUBMIT parent never
        actually reached the broker — safe to resubmit for real via
        `submit`, not recovered here).
        """
        recovered = self._port.recover_oto(client_order_id=parent_client_order_id)
        if recovered is None:
            return None
        return self._store.t2b_response_ingestion(
            parent_client_order_id=parent_client_order_id,
            parent_broker_order_id=recovered.broker_order_id,
            parent_status=recovered.status,
            parent_filled_quantity=recovered.filled_quantity,
            children=[recovered.child],
        )
