"""Deterministic, idempotent client order ID generation.

client_order_id is derived from an order's *logical identity* — which
strategy decided to trade, which symbol, which direction, and which bar
close the decision was based on — never from a random UUID or an in-memory
counter. That means the exact same ID can always be re-derived after a
crash, purely from those four inputs, with no dependency on any journal
entry having survived. Re-submitting an order with this ID after a
crash-and-restart is then safe by construction: the broker's own
duplicate-client-order-id rejection is what actually prevents a double
fill (CLAUDE.md rule #9). Live-verified for Alpaca 2026-07-18 (PROJECT.md
§11, Phase 4 review step 2) to be a *permanent* rejection — attempting to
reuse a client_order_id is rejected ("client_order_id must be unique")
even once the original order is fully terminal (canceled), not merely
while it's active as originally assumed. This module's only job is making
sure "the same decision" always produces "the same ID," and "a different
decision" always produces a different one; execution/order_manager.py's
crash-window recovery (journaling PENDING_SUBMIT before submission) is
what makes a retry actually safe to attempt in the first place, rather
than relying on this rejection as the primary safeguard.

strategy_id is part of the hash input specifically so two different
strategies independently deciding to trade the same symbol, same side, on
the same bar close never collide — each gets its own ID.

Deliberately excludes quantity, order_type, and price from the identity:
those are execution *details* of carrying out a decision, not part of the
decision itself. If risk sizing recalculates a slightly different quantity
on retry (e.g. equity moved between attempts), the ID must still match the
first attempt, or idempotency breaks.

Broker-agnostic: nothing here knows about Alpaca. hashlib.sha256 is used
instead of Python's built-in hash() specifically because str hashing is
randomized per-process (PYTHONHASHSEED) unless disabled — hash() would
silently break "reproducible after a crash and restart" the moment a new
process (with a new random seed) computed it. The only broker-specific
constraint (e.g. Alpaca's 128-character max client_order_id length) is
validated by the concrete broker at submission time, not here — a future
broker with a different limit doesn't require touching this function.
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta

from tradebot.core.models import OrderSide

_DELIMITER = "|"
_PREFIX = "tb"
_HASH_HEX_LENGTH = 32  # 128 bits — collision risk is negligible at any realistic order volume


def build_canonical_identity(
    strategy_id: str,
    symbol: str,
    side: OrderSide,
    decision_time: datetime,
) -> str:
    """Build the human-readable logical-identity string that
    generate_client_order_id() hashes.

    Exposed separately (not just an internal detail) so callers — the
    order journal (execution/journal.py) in particular — can store *why* a
    given client_order_id exists alongside the ID itself, for auditability
    and debugging. The hash remains the authoritative ID used by the
    broker; this string is never sent to a broker.
    """
    if not strategy_id.strip():
        raise ValueError("strategy_id must not be empty")
    if not symbol.strip():
        raise ValueError("symbol must not be empty")
    for name, value in (("strategy_id", strategy_id), ("symbol", symbol)):
        if _DELIMITER in value:
            raise ValueError(f"{name} must not contain {_DELIMITER!r}, got {value!r}")
    if decision_time.tzinfo is None or decision_time.utcoffset() != timedelta(0):
        raise ValueError(f"decision_time must be timezone-aware UTC, got {decision_time!r}")

    return _DELIMITER.join([strategy_id, symbol, side.value, decision_time.isoformat()])


def generate_client_order_id(
    strategy_id: str,
    symbol: str,
    side: OrderSide,
    decision_time: datetime,
) -> str:
    """Deterministically derive a client_order_id from an order's logical
    identity: which strategy, which symbol, which side, and which bar-close
    the decision was based on.

    Calling this again with identical arguments (e.g. after a crash and
    restart re-processes the same bar) always returns the identical ID.
    """
    canonical = build_canonical_identity(strategy_id, symbol, side, decision_time)
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"{_PREFIX}-{digest[:_HASH_HEX_LENGTH]}"
