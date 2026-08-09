"""Frozen contract for ``ExecutionLifecycleStore.ingest_execution_batch``.

The receipt identifies a deterministic content-bound batch and the exact
outcomes it proved -- never a mutable internal row -- so a caller can prove
what a call did (or, on exact replay, already did) without a second query.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class ExecutionLifecycleError(RuntimeError):
    """Base class for every ``ExecutionLifecycleStore`` failure."""


class ExecutionLifecycleEvidenceError(ExecutionLifecycleError):
    """Raised when supplied order/fill evidence is malformed, hostile, or
    disagrees with already-durable journal/reservation evidence."""


class ExecutionLifecycleStateError(ExecutionLifecycleError):
    """Raised when evidence implies an impossible lifecycle transition."""


class ExecutionLifecycleConflictError(ExecutionLifecycleError):
    """Raised when a batch, fill, or order identity is reused inconsistently."""


class ExecutionLifecycleNotFoundError(ExecutionLifecycleError):
    """Raised when evidence references admission state that does not exist."""


class ExecutionLifecycleReceipt(BaseModel):
    """The immutable outcome of one ``ingest_execution_batch`` call.

    ``newly_applied_fill_ids`` is empty on an exact zero-DML replay -- every
    other field stays identical to the original call's receipt.
    """

    model_config = ConfigDict(frozen=True)

    batch_id: str
    accepted_order_ids: tuple[str, ...]
    accepted_fill_ids: tuple[str, ...]
    newly_applied_fill_ids: tuple[str, ...]
    materialized_episode_ids: tuple[str, ...]
    materialized_protective_stop_ids: tuple[str, ...]
    closed_episode_ids: tuple[str, ...]
    is_replay: bool
