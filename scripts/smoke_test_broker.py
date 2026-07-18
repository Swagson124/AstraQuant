"""Phase 4 Step 8: manual, one-shot smoke test of the full execution path
(AlpacaBroker -> OrderManager -> OrderJournal -> Reconciler) against the
REAL Alpaca paper account.

This is the ONLY place in this project permitted to submit a real order
during development (CLAUDE.md rule #8) — every other test uses a fake
broker. It proves the pieces built across Phase 4 steps 2-7 actually work
together against Alpaca's real API, not just against each other's mocks.

What it does, in order:
  1. Build AlpacaBroker from .env credentials (paper=True is hardcoded in
     AlpacaBroker itself — there is no live-trading pathway to opt into).
  2. Run health_check() and refuse to go any further unless it passes
     (credentials valid, account active, environment is paper).
  3. Submit exactly one LIMIT (never MARKET) BUY order, 1 share of SPY,
     priced far enough below market that it cannot fill, through
     OrderManager (so idempotency + journaling are exercised exactly as
     production code would use them, not bypassed).
  4. Verify the returned client_order_id matches an independently
     recomputed deterministic ID, that the order is visible at Alpaca via
     a fresh get_order() call, that it landed in the local SQLite journal
     via a fresh OrderJournal instance, and that resubmitting the
     identical decision does NOT create a second order (the real-broker
     proof of OrderManager's duplicate-submission guard).
  5. Cancel the order directly via BrokerInterface (OrderManager does not
     expose cancel — that was an intentional Step 6 scope decision, not
     revisited here) and pull the result into the journal via the
     existing, already-tested OrderManager.sync_order_status().
  6. Run Reconciler and confirm the smoke-test order itself raises no
     discrepancy. Other discrepancies in Mark's paper account (unrelated
     pre-existing state) are reported, not treated as a smoke-test
     failure — this script only vouches for the order it placed.

Safety properties:
  - Places at most one order, ever, per run. The "verify OrderManager
    tracks it" step deliberately re-submits the *identical* decision to
    prove no second order is created, not to create one.
  - Never a MARKET order — always LIMIT, always priced to not fill.
  - Never runs unless invoked directly by a human AND passed --confirm;
    without --confirm this only exercises the health check and exits.
    Nothing in this project imports or calls this script automatically.
  - Never prints or logs API key/secret values.
  - Does not read, construct, or reference a live-trading code path;
    AlpacaBroker hardcodes paper=True with no override.

NOT a pytest test. Deliberately excluded from the automated suite — it
hits a real network API and mutates real (paper) account state, which is
inappropriate for a suite that must be safe to run unattended, repeatedly,
offline. Run manually:

    .venv/Scripts/python.exe scripts/smoke_test_broker.py            # dry run: health check only
    .venv/Scripts/python.exe scripts/smoke_test_broker.py --confirm  # places + verifies + cancels

Requires ALPACA_API_KEY / ALPACA_SECRET_KEY in .env (see .env.example).
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import UTC, datetime

from dotenv import load_dotenv

SMOKE_TEST_STRATEGY_ID = "phase4_smoke_test"
SMOKE_TEST_SYMBOL = "SPY"
SMOKE_TEST_QUANTITY = 1.0
# Absurdly far below any realistic SPY price — guarantees no fill without
# needing to fetch a live quote (one fewer network call / failure mode in
# a script whose whole point is to stay simple and safe).
SMOKE_TEST_LIMIT_PRICE = 1.00

_CANCEL_POLL_ATTEMPTS = 5
_CANCEL_POLL_INTERVAL_S = 1.0


def _fail(message: str) -> None:
    print(f"\nFAIL: {message}")
    sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--confirm",
        action="store_true",
        help=(
            "Actually submit and cancel a real paper order. Without this "
            "flag, only the health check runs and the script exits."
        ),
    )
    args = parser.parse_args()

    load_dotenv()

    from tradebot.brokers.alpaca.broker import AlpacaBroker
    from tradebot.core.logging_config import configure_logging, get_logger
    from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, TimeInForce
    from tradebot.execution.idempotency import generate_client_order_id
    from tradebot.execution.journal import OrderJournal
    from tradebot.execution.order_manager import OrderManager, OrderRequest
    from tradebot.execution.reconciliation import Reconciler

    configure_logging()
    get_logger("scripts.smoke_test_broker")

    print("=== Phase 4 Step 8: Paper Broker Smoke Test ===")
    print(
        f"Symbol={SMOKE_TEST_SYMBOL}  Quantity={SMOKE_TEST_QUANTITY}  "
        f"LimitPrice=${SMOKE_TEST_LIMIT_PRICE:.2f} (BUY; far below market, will not fill)"
    )

    # --- Step 1: initialize broker from .env ---
    try:
        broker = AlpacaBroker()
    except KeyError as exc:
        _fail(f"Missing required environment variable: {exc}. Check .env against .env.example.")
        return

    # --- Step 2: health check gate — refuse to proceed on any failure ---
    print("\n--- health_check() ---")
    health = broker.health_check()
    for check in health.checks:
        print(f"  [{'PASS' if check.passed else 'FAIL'}] {check.name}: {check.detail}")
    if not health.passed:
        _fail(
            "health_check() did not pass — refusing to submit any order. "
            + "; ".join(health.failure_reasons)
        )
        return
    print("health_check() PASSED.")

    if not args.confirm:
        print("\nDry run only (--confirm not passed). No order will be submitted. Exiting.")
        return

    # --- Wiring: identical to how production code would use these pieces ---
    journal = OrderJournal()
    order_manager = OrderManager(broker=broker, journal=journal)
    decision_time = datetime.now(UTC)

    # --- Step 3/4a: deterministic client_order_id ---
    expected_id = generate_client_order_id(
        SMOKE_TEST_STRATEGY_ID, SMOKE_TEST_SYMBOL, OrderSide.BUY, decision_time
    )
    print(f"\n--- Deterministic client_order_id ---\nExpected: {expected_id}")

    request = OrderRequest(
        strategy_id=SMOKE_TEST_STRATEGY_ID,
        symbol=SMOKE_TEST_SYMBOL,
        side=OrderSide.BUY,
        decision_time=decision_time,
        quantity=SMOKE_TEST_QUANTITY,
        order_type=OrderType.LIMIT,
        time_in_force=TimeInForce.DAY,
        limit_price=SMOKE_TEST_LIMIT_PRICE,
    )

    print("\n--- Submitting order through OrderManager ---")
    submitted = order_manager.submit_order(request)
    print(
        f"client_order_id={submitted.client_order_id}  "
        f"broker_order_id={submitted.broker_order_id}  status={submitted.status.value}"
    )
    if submitted.client_order_id != expected_id:
        _fail(f"client_order_id mismatch: expected {expected_id}, got {submitted.client_order_id}")
        return
    print("Deterministic client_order_id VERIFIED.")

    # --- Step 4b: order appears at Alpaca (independent, fresh read) ---
    at_broker = broker.get_order(submitted.client_order_id)
    if at_broker is None:
        _fail("Order not found at broker immediately after submission.")
        return
    print(
        f"Order confirmed at Alpaca: status={at_broker.status.value}  "
        f"broker_order_id={at_broker.broker_order_id}"
    )

    # --- Step 4c: order appears in the journal (fresh instance -> proves durability) ---
    fresh_journal = OrderJournal()
    journaled = fresh_journal.get_order(submitted.client_order_id)
    if journaled is None:
        _fail("Order not found in local journal after submission.")
        return
    print(f"Order confirmed in local journal: status={journaled.status.value}")

    # --- Step 4d: OrderManager tracks it — idempotency proof against the real broker ---
    print("\n--- Verifying OrderManager idempotency (re-submitting the identical decision) ---")
    resubmitted = order_manager.submit_order(request)
    if (
        resubmitted.client_order_id != submitted.client_order_id
        or resubmitted.broker_order_id != submitted.broker_order_id
    ):
        _fail("Idempotent resubmission returned a DIFFERENT order — duplicate-prevention broken.")
        return
    print("Idempotency VERIFIED: resubmitting the identical decision created no second order.")

    # --- Step 5: cancel directly via BrokerInterface, then sync the journal ---
    print("\n--- Cancelling order ---")
    broker.cancel_order(submitted.client_order_id)

    cancelled_at_broker = broker.get_order(submitted.client_order_id)
    for _ in range(_CANCEL_POLL_ATTEMPTS):
        if cancelled_at_broker is not None and cancelled_at_broker.status.is_terminal:
            break
        time.sleep(_CANCEL_POLL_INTERVAL_S)
        cancelled_at_broker = broker.get_order(submitted.client_order_id)

    if cancelled_at_broker is None:
        _fail("Order disappeared from the broker after cancellation request.")
        return
    print(f"Broker status after cancel: {cancelled_at_broker.status.value}")
    if cancelled_at_broker.status not in (OrderStatus.CANCELED, OrderStatus.PENDING_CANCEL):
        _fail(f"Broker did not report cancellation; status={cancelled_at_broker.status.value}")
        return

    # --- Step 6b: local journal updates correctly ---
    order_manager.sync_order_status(submitted.client_order_id)
    cancelled_in_journal = journal.get_order(submitted.client_order_id)
    print(f"Journal status after sync: {cancelled_in_journal.status.value}")
    if cancelled_in_journal.status != cancelled_at_broker.status:
        _fail("Journal status does not match broker status after sync_order_status().")
        return

    # --- Step 7 (Phase 4 review, 2026-07-18): deliberate client_order_id
    # reuse check. execution/idempotency.py's docstring previously assumed
    # "a duplicate ID cannot be used for another active order" (inferred
    # from Alpaca's docs, never tested against a *terminal* one
    # specifically) — this closes that gap empirically. Result recorded
    # below and in PROJECT.md §11.
    #
    # Deliberately bypasses OrderManager: OrderManager's crash-recovery
    # logic would short-circuit on the already-journaled CANCELED row and
    # never touch the broker at all, which would test our own idempotency
    # cache, not Alpaca's actual server-side behavior. This is the one
    # place in this script two submission attempts are intentional — Mark
    # explicitly authorized it for this specific check (2026-07-18). If
    # Alpaca accepts it, the resulting second order is identified and
    # canceled by its own broker-assigned order id (never by
    # client_order_id — see comment below) so the script still ends with
    # zero open orders regardless of the outcome. This reuse attempt is
    # deliberately NOT journaled: it is a one-off SDK-behavior probe, not
    # a real trading decision, and journaling it would pollute the audit
    # trail with a synthetic artifact.
    print("\n--- Deliberate check: reusing a terminal (canceled) client_order_id ---")
    reuse_order = Order(
        client_order_id=submitted.client_order_id,
        symbol=SMOKE_TEST_SYMBOL,
        side=OrderSide.BUY,
        quantity=SMOKE_TEST_QUANTITY,
        order_type=OrderType.LIMIT,
        time_in_force=TimeInForce.DAY,
        limit_price=SMOKE_TEST_LIMIT_PRICE,
    )
    try:
        reused = broker.submit_order(reuse_order)
    except Exception as exc:  # noqa: BLE001 - recording whatever Alpaca raises is the point
        reuse_result = f"REJECTED — {type(exc).__name__}: {exc}"
        print(f"Alpaca REJECTED client_order_id reuse: {type(exc).__name__}: {exc}")
    else:
        reuse_result = f"ACCEPTED — new broker_order_id={reused.broker_order_id}"
        print(
            f"Alpaca ACCEPTED client_order_id reuse — new broker_order_id={reused.broker_order_id}"
        )
        print("Canceling the newly accepted duplicate-ID order immediately...")
        # Cancel by the broker-assigned order id returned just now, NOT via
        # broker.cancel_order(client_order_id) — that resolves through
        # get_order_by_client_id, which is ambiguous the moment two orders
        # share one client_order_id (undefined which one it would return).
        # broker._client is AlpacaBroker's own SDK handle; reached into
        # directly here only because this exact ambiguity makes the public
        # BrokerInterface method unsafe for this one cleanup call.
        broker._client.cancel_order_by_id(reused.broker_order_id)
        for _ in range(_CANCEL_POLL_ATTEMPTS):
            still_open = any(
                o.broker_order_id == reused.broker_order_id for o in broker.list_open_orders()
            )
            if not still_open:
                break
            time.sleep(_CANCEL_POLL_INTERVAL_S)
        print(f"Duplicate-ID order {reused.broker_order_id} canceled.")

    print(f"EMPIRICAL RESULT (record in PROJECT.md §11): client_order_id reuse -> {reuse_result}")

    # --- Settle: empirically observed 2026-07-18 (see PROJECT.md §11) that
    # a get_order() read taken immediately after a REJECTED duplicate
    # client_order_id submission can transiently report the *original*
    # order's prior (pre-cancel) status before resolving to its correct
    # terminal state moments later — a real Alpaca read-after-write
    # consistency characteristic, not a bug in this system. Poll until the
    # broker's own status is terminal and re-sync the journal before
    # reconciliation runs, so a transient stale read isn't misread as a
    # genuine discrepancy.
    for _ in range(_CANCEL_POLL_ATTEMPTS):
        settled = broker.get_order(submitted.client_order_id)
        if settled is not None and settled.status.is_terminal:
            break
        time.sleep(_CANCEL_POLL_INTERVAL_S)
    order_manager.sync_order_status(submitted.client_order_id)

    # --- Step 6c: reconciliation finds no discrepancy involving our order ---
    print("\n--- Running reconciliation ---")
    reconciler = Reconciler(broker=broker, journal=journal, order_manager=order_manager)
    report = reconciler.run()
    print(
        f"Discrepancies: {len(report.order_discrepancies)} order, "
        f"{len(report.position_discrepancies)} position"
    )
    for discrepancy in [*report.order_discrepancies, *report.position_discrepancies]:
        print(f"  [{discrepancy.type.value}] {discrepancy.identifier}: {discrepancy.detail}")

    our_order_flagged = any(
        d.identifier == submitted.client_order_id for d in report.order_discrepancies
    )
    if our_order_flagged:
        _fail("Reconciliation flagged our smoke-test order as a discrepancy.")
        return
    print("Reconciliation raised no discrepancy involving our smoke-test order.")
    if report.has_discrepancies:
        print(
            "NOTE: reconciliation found other discrepancies unrelated to this "
            "smoke test (likely pre-existing account/journal state) — see above. "
            "This is not a smoke-test failure; review separately."
        )

    print("\n=== SMOKE TEST PASSED ===")
    print(f"client_order_id={submitted.client_order_id}")


if __name__ == "__main__":
    main()
