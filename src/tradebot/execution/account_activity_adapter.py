"""AccountActivityAdapter: applies one page of broker account activities
idempotently via AdmissionStore (Phase 7 architecture review v5.1 item 6).

Built against `AccountActivityProvider` — a narrow protocol this module
owns — never brokers/alpaca directly, matching oto_submitter.py's pattern.
A real provider (Phase 7D, the account-activity endpoint confirmed
reachable but unexercised against real non-trade data by the Phase 7A
Step 0 spike) is not implemented here.

Baseline/high-water-mark adjustment policy (which activity types count,
how realized-vs-unrealized movement is classified) is Phase 7D's daily-
loss/drawdown design — this module's job is only the mechanical,
idempotent application of whatever adjustments the provider already
classified, plus the opaque-cursor bookkeeping.
"""

from __future__ import annotations

from typing import Protocol

from tradebot.core.account_activity import AccountActivityPage
from tradebot.execution.admission.store import AdmissionStore


class AccountActivityProvider(Protocol):
    def get_activities_since(self, cursor: str | None) -> AccountActivityPage: ...


class AccountActivityAdapter:
    def __init__(self, provider: AccountActivityProvider, store: AdmissionStore) -> None:
        self._provider = provider
        self._store = store

    def sync(self) -> AccountActivityPage:
        cursor = self._store.get_account_activity_cursor()
        page = self._provider.get_activities_since(cursor)
        self._store.apply_account_activity_page(
            activities=[
                {
                    "activity_id": a.activity_id,
                    # Phase 7A foundation only: uniform 1:1 adjustment.
                    # Phase 7D decides which activity_types adjust the
                    # baseline vs. the high-water mark and by how much.
                    "baseline_adjustment": a.amount,
                    "high_water_adjustment": a.amount,
                    "money_scale": a.money_scale,
                }
                for a in page.activities
            ],
            opaque_next_cursor=page.opaque_next_cursor,
        )
        return page
