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

Phase 7B Slice 14, Task 2: the broker-only double-read/retry/coherence
algorithm now lives in `execution.broker_evidence_adapter.
BrokerEvidenceAdapter` (SQLite-free), and the post-broker merge logic lives
in the pure `core.portfolio_snapshot.merge_broker_and_journal_evidence()`.
This class's own public constructor and `build_snapshot()` signature and
behavior are completely unchanged — it now simply delegates to both, so a
future caller can also complete every broker RPC first, structurally, and
only then touch SQLite, via `BrokerEvidenceAdapter` directly, never through
this class.
"""

from __future__ import annotations

from tradebot.brokers.base import BrokerInterface
from tradebot.core.portfolio_snapshot import PortfolioSnapshot, merge_broker_and_journal_evidence
from tradebot.execution.broker_evidence_adapter import (
    DEFAULT_MAX_SNAPSHOT_RETRIES,
    BrokerEvidenceAdapter,
)
from tradebot.execution.journal import OrderJournal

__all__ = ["DEFAULT_MAX_SNAPSHOT_RETRIES", "PortfolioAdapter"]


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
        broker_evidence = BrokerEvidenceAdapter(
            self._broker, max_retries=self._max_retries
        ).acquire()
        journal_orders = self._journal.list_orders()
        return merge_broker_and_journal_evidence(broker_evidence, journal_orders)
