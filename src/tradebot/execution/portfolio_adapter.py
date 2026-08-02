"""PortfolioAdapter: the coherent-snapshot algorithm (Phase 7 architecture
review v5 §10, this implementation round item 7 layering).

Owns all broker + journal I/O for building a PortfolioSnapshot — the only
place that does. risk/ (Phase 7B) will consume the resulting DTO as a
plain argument and never call BrokerInterface or OrderJournal itself.

Algorithm: double-read account/positions/open-orders, compare, and retry
(bounded) if anything changed between the two reads — a fill landing
between two broker calls is exactly the race this closes. Journal
nonterminal orders (which may include a PENDING_SUBMIT row the broker
doesn't know about yet) are merged in after coherence is established on
the broker-only reads, since the journal is a single local read with no
equivalent race against itself.

Deliberately does NOT decide entry-vs-exit fail-closed policy when
coherence can't be established after the retry budget — that's a Phase
7B/7C risk-pipeline decision (v5 §10: entries fail closed, exits may
proceed on a conservative reading). This module's job is only to report
`is_coherent` honestly; every caller decides what to do with it.
"""

from __future__ import annotations

from datetime import UTC, datetime

from tradebot.brokers.base import BrokerInterface
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    AccountExclusivityEvidence,
    LocalPositionQuantity,
    PortfolioSnapshot,
    compute_account_snapshot_identity,
)
from tradebot.core.position_reconstruction import compute_local_positions
from tradebot.execution.journal import OrderJournal

DEFAULT_MAX_SNAPSHOT_RETRIES = 3


class PortfolioAdapter:
    def __init__(
        self,
        broker: BrokerInterface,
        journal: OrderJournal,
        max_retries: int = DEFAULT_MAX_SNAPSHOT_RETRIES,
    ) -> None:
        self._broker = broker
        self._journal = journal
        self._max_retries = max_retries

    def build_snapshot(self) -> PortfolioSnapshot:
        started_at = datetime.now(UTC)
        is_coherent = False
        attempt = 0
        account = positions = open_orders = None

        for attempt in range(1, self._max_retries + 1):
            account_a, positions_a, orders_a = self._read_once()
            account_b, positions_b, orders_b = self._read_once()
            if (
                account_a == account_b
                and _as_keyed_set(positions_a, key=lambda p: p.symbol)
                == _as_keyed_set(positions_b, key=lambda p: p.symbol)
                and _as_keyed_set(orders_a, key=lambda o: o.client_order_id)
                == _as_keyed_set(orders_b, key=lambda o: o.client_order_id)
            ):
                account, positions, open_orders = account_b, positions_b, orders_b
                is_coherent = True
                break
            # Unstable — retry the whole broker-side sequence from scratch.
            account, positions, open_orders = account_b, positions_b, orders_b

        # Stamped immediately after the final broker read and before any
        # journal access — a slow or changed journal read must never widen
        # the broker acquisition interval this snapshot's identity binds.
        broker_completed_at = datetime.now(UTC)
        broker_open_orders = tuple(open_orders)
        account_snapshot_identity = compute_account_snapshot_identity(
            schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
            assembly_started_at=started_at,
            assembly_completed_at=broker_completed_at,
            is_coherent=is_coherent,
            retry_count=attempt,
            account=account,
            positions=positions,
            broker_open_orders=broker_open_orders,
        )

        journal_orders = self._journal.list_orders()
        journal_nonterminal = [o for o in journal_orders if not o.status.is_terminal]
        merged_by_id = {o.client_order_id: o for o in open_orders}
        integrity_flags: list[str] = []
        for jo in journal_nonterminal:
            if jo.client_order_id not in merged_by_id:
                merged_by_id[jo.client_order_id] = jo
                integrity_flags.append(
                    f"journal-only nonterminal order not yet visible at broker: "
                    f"{jo.client_order_id!r} (status={jo.status.value})"
                )

        if not is_coherent:
            integrity_flags.append(f"snapshot did not stabilize after {self._max_retries} attempts")

        broker_open_ids = tuple(sorted(order.client_order_id for order in open_orders))
        journal_ids = {order.client_order_id for order in journal_orders}
        local_positions = compute_local_positions(journal_orders)
        account_exclusivity = AccountExclusivityEvidence(
            broker_open_client_order_ids=broker_open_ids,
            journal_known_broker_open_client_order_ids=tuple(
                identifier for identifier in broker_open_ids if identifier in journal_ids
            ),
            local_positions=tuple(
                LocalPositionQuantity(symbol=symbol, quantity=quantity)
                for symbol, quantity in sorted(local_positions.items())
            ),
        )

        return PortfolioSnapshot(
            assembly_started_at=started_at,
            assembly_completed_at=broker_completed_at,
            is_coherent=is_coherent,
            retry_count=attempt,
            account=account,
            positions=tuple(positions),
            broker_open_orders=broker_open_orders,
            nonterminal_orders=tuple(merged_by_id.values()),
            integrity_flags=tuple(integrity_flags),
            account_exclusivity=account_exclusivity,
            account_snapshot_identity=account_snapshot_identity,
        )

    def _read_once(self):
        account = self._broker.get_account()
        positions = self._broker.get_positions()
        open_orders = self._broker.list_open_orders()
        return account, positions, open_orders


def _as_keyed_set(items, key) -> frozenset:
    """Structural comparison independent of the broker's own return order
    — a Position/Order list is not guaranteed to come back in a stable
    order between two calls even when nothing actually changed."""
    return frozenset((key(item), item) for item in items)
