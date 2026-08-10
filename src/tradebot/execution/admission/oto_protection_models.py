"""Typed OTO protective-order lifecycle results and failures."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from pydantic import BaseModel, ConfigDict


@dataclass(frozen=True)
class LifecycleIds:
    """Deterministic primary keys for one materialized OTO protection chain."""

    episode_id: str
    close_id: str
    stop_id: str


class OtoProtectionRecord(BaseModel):
    """The complete durable lifecycle chain for one OTO protective order."""

    model_config = ConfigDict(frozen=True)

    position_episode_id: str
    entry_reservation_id: str
    contingent_authorization_id: str
    expected_child_spec_id: str
    parent_client_order_id: str
    opening_fill_id: str
    child_client_order_id: str
    close_reservation_id: str
    protective_stop_id: str
    strategy_id: str
    symbol: str
    covered_quantity: int
    quantity_scale: int
    stop_price: int
    limit_price: int | None
    price_scale: int
    expires_at: datetime


class OtoProtectionLifecycleError(Exception):
    """Base class for lifecycle materialization failures."""


class OtoProtectionNotFoundError(OtoProtectionLifecycleError):
    """Required durable evidence is absent."""


class OtoProtectionEvidenceError(OtoProtectionLifecycleError):
    """Durable evidence is malformed or internally inconsistent."""


class OtoProtectionStateError(OtoProtectionLifecycleError):
    """A required row is in an unsafe lifecycle state."""


class OtoProtectionConflictError(OtoProtectionLifecycleError):
    """A retry conflicts with already-materialized durable state."""


class OtoProtectionExpiryError(OtoProtectionLifecycleError):
    """First materialization received noncanonical or expired metadata."""
