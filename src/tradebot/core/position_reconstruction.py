"""Shared signed local-position reconstruction from journaled fill history.

Extracted from execution.reconciliation.Reconciler._compute_local_positions
(Phase 7A audit amendment, item 8) into one canonical implementation so a
later caller never re-derives the same signed-sum logic independently and
risks it drifting out of sync with the Reconciler's. Deliberately still
consumes `Order.filled_quantity` from the journal, not the `fills` table
— see execution.reconciliation's module docstring, "On positions, shorts,
and fractional quantities", for why that source and float-with-epsilon
comparison were chosen; this extraction preserves that behavior exactly,
it does not change it.

Deferred obligation (Phase 7A audit amendment, item 8 — recorded here and
in PROJECT.md §15.3): a future `AccountExclusivityValidator` (not
implemented by this amendment) must compare the union of broker-reported
symbols and this function's locally-reconstructed symbols, treat a symbol
absent from either side as zero (never KeyError or silently skip), avoid
raw float equality (use an explicit epsilon or a scale-safe/exact integer
comparison once positions are admission-layer scaled values rather than
journal floats), and block new entries whenever it finds a foreign order,
an unknown position, or a quantity mismatch. None of that validation
exists yet — this module only provides the shared reconstruction the
future validator would consume.
"""

from __future__ import annotations

from collections.abc import Iterable

from tradebot.core.models import Order, OrderSide

POSITION_QUANTITY_EPSILON = 1e-8
"""The one tolerance for comparing/netting position quantities across
core.position_reconstruction, execution.reconciliation, and (Phase 7B
Slice 7) risk.account_exclusivity — a single public constant so no caller
re-derives its own value and risks it drifting out of sync."""


def compute_local_positions(orders: Iterable[Order]) -> dict[str, float]:
    """Derive each symbol's expected net position from filled orders'
    `filled_quantity`, signed by side (BUY positive, SELL negative — this
    is what makes a net-sell with no offsetting prior buy net negative,
    matching core.models.Position's own "quantity may be negative to
    represent a short" contract). Symbols whose net signed quantity is
    within `POSITION_QUANTITY_EPSILON` of zero are omitted entirely (flat,
    not a zero-quantity position) — callers must treat an absent symbol as
    flat, not as "unknown."
    """
    net: dict[str, float] = {}
    for order in orders:
        if order.filled_quantity <= 0:
            continue
        signed = order.filled_quantity if order.side == OrderSide.BUY else -order.filled_quantity
        net[order.symbol] = net.get(order.symbol, 0.0) + signed
    return {symbol: qty for symbol, qty in net.items() if abs(qty) > POSITION_QUANTITY_EPSILON}
