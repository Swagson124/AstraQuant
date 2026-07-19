"""Broker-agnostic account-activity DTOs (Phase 7 architecture review v5
§10, v5.1 item 6).

The cursor is opaque everywhere outside the concrete adapter that talks to
a broker's activities endpoint — no page-token shape is encoded in these
types, since Alpaca's actual pagination semantics were not empirically
verified during the Phase 7A Step 0 spike (every query against the paper
account's fresh, empty activity history returned zero rows).
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict


class AccountActivity(BaseModel):
    model_config = ConfigDict(frozen=True)

    activity_id: str
    """The broker's own unique activity id — the idempotency key for
    account_activity_applications."""
    activity_type: str
    amount: int
    """Scaled integer, money_scale."""
    money_scale: int
    occurred_at: datetime


class AccountActivityPage(BaseModel):
    model_config = ConfigDict(frozen=True)

    activities: tuple[AccountActivity, ...]
    opaque_next_cursor: str | None
    """Never parsed or reconstructed outside the concrete adapter. An
    empty successful response must return this unchanged from whatever
    cursor was passed in — never a synthesized new value."""
    retrieval_window_started_at: datetime
    retrieval_window_completed_at: datetime
    evidence: str
