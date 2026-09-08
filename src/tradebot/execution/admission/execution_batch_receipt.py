"""Shared, non-mutating `execution_batches` receipt-proof primitive.

`find_unique_application_receipt` is the one authoritative, read-only proof
that a given fill/order pair was genuinely, uniquely newly-applied by exactly
one `execution_batches` ledger row -- reproducing that row's own
canonical_json/content_hash the identical way `ExecutionLifecycleStore.
ingest_execution_batch`'s own replay-detection path already trusts.

Lives in its own module, disjoint from both `execution_lifecycle_store.py`
(the mutating writer) and `protective_exit_handoff_store.py` (a non-mutating
reader that must never depend on the writer -- see
`tests/test_protective_exit_handoff.py::TestReconcileAmbiguity::
test_no_handler_lifecycle_or_broker_execution_surface_referenced`'s own
architecture-boundary proof), so both modules can share this exact proof
without either depending on the other. `execution_lifecycle_store.py` itself
imports and re-exports this function (and its private row/timestamp
helpers) for its own internal use -- this module is the single source of
truth, never duplicated logic maintained in two places.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import UTC, datetime, timedelta

from tradebot.execution.admission.execution_lifecycle_models import (
    ExecutionLifecycleConflictError,
    ExecutionLifecycleEvidenceError,
    ExecutionLifecycleReceipt,
)


def _utc(field: str, value: object) -> datetime:
    if type(value) is not datetime or value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ExecutionLifecycleEvidenceError(
            f"{field} must be an exact timezone-aware UTC datetime, got {value!r}"
        )
    return value.astimezone(UTC)


def _stored_utc(field: str, value: object) -> datetime:
    if type(value) is not str:
        raise ExecutionLifecycleConflictError(f"durable {field} must be timestamp text")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ExecutionLifecycleConflictError(f"durable {field} is malformed") from exc
    try:
        return _utc(field, parsed)
    except ExecutionLifecycleEvidenceError as exc:
        raise ExecutionLifecycleConflictError(f"durable {field} is not UTC") from exc


def _json_tuple(raw: object, field: str) -> tuple[str, ...]:
    if type(raw) is not str:
        raise ExecutionLifecycleConflictError(f"persisted {field} must be text")
    try:
        values = json.loads(raw)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ExecutionLifecycleConflictError(f"persisted {field} is invalid JSON") from exc
    if type(values) is not list or any(type(item) is not str for item in values):
        raise ExecutionLifecycleConflictError(f"persisted {field} has invalid shape")
    result = tuple(values)
    if result != tuple(sorted(set(result))):
        raise ExecutionLifecycleConflictError(f"persisted {field} is not canonical")
    return result


def _receipt_from_row(row: sqlite3.Row, *, replay: bool) -> ExecutionLifecycleReceipt:
    canonical = row["canonical_json"]
    accepted_order_ids = _json_tuple(row["accepted_order_ids_json"], "accepted_order_ids")
    accepted_fill_ids = _json_tuple(row["accepted_fill_ids_json"], "accepted_fill_ids")
    persisted_new_fill_ids = _json_tuple(
        row["newly_applied_fill_ids_json"], "newly_applied_fill_ids"
    )
    materialized_episode_ids = _json_tuple(
        row["materialized_episode_ids_json"], "materialized_episode_ids"
    )
    materialized_stop_ids = _json_tuple(
        row["materialized_protective_stop_ids_json"],
        "materialized_protective_stop_ids",
    )
    closed_episode_ids = _json_tuple(row["closed_episode_ids_json"], "closed_episode_ids")
    rebuilt = json.dumps(
        {
            "accepted_fill_ids": list(accepted_fill_ids),
            "accepted_order_ids": list(accepted_order_ids),
            "closed_episode_ids": list(closed_episode_ids),
            "created_at": row["created_at"],
            "event_at": row["event_at"],
            "input_fingerprint": row["input_fingerprint"],
            "materialized_episode_ids": list(materialized_episode_ids),
            "materialized_protective_stop_ids": list(materialized_stop_ids),
            "newly_applied_fill_ids": list(persisted_new_fill_ids),
            "protection_expires_at": row["protection_expires_at"],
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    if (
        type(canonical) is not str
        or canonical != rebuilt
        or hashlib.sha256(canonical.encode()).hexdigest() != row["batch_id"]
    ):
        raise ExecutionLifecycleConflictError(
            "persisted execution batch projections/content hash disagree"
        )
    return ExecutionLifecycleReceipt(
        batch_id=row["batch_id"],
        accepted_order_ids=accepted_order_ids,
        accepted_fill_ids=accepted_fill_ids,
        newly_applied_fill_ids=() if replay else persisted_new_fill_ids,
        materialized_episode_ids=materialized_episode_ids,
        materialized_protective_stop_ids=materialized_stop_ids,
        closed_episode_ids=closed_episode_ids,
        is_replay=replay,
    )


def find_unique_application_receipt(
    conn: sqlite3.Connection,
    *,
    order_id: str,
    fill_id: str,
    not_before: datetime,
    not_after: datetime,
) -> ExecutionLifecycleReceipt | None:
    """The one non-mutating, read-only proof that `fill_id` (bound to
    `order_id`) was genuinely, uniquely newly-applied by exactly one
    `execution_batches` row -- reproducing that row's own canonical_json/
    content_hash via the identical `_receipt_from_row` authority
    `ExecutionLifecycleStore.ingest_execution_batch`'s own replay-detection
    path already trusts, never a second, weaker definition of "this fill
    was genuinely ingested here".

    Uniqueness is proven globally across the entire ledger -- never merely
    "the only match inside a caller-chosen time window", which could
    silently hide a second, competing receipt for the identical fill/order
    pair that happens to fall outside that window. `fill_id` must appear
    in that one batch's own `accepted_fill_ids` *and* `newly_applied_fill_
    ids` (never merely one or the other); its own `event_at` is then
    required to satisfy `not_before <= event_at <= not_after` -- a
    genuinely unique but chronologically out-of-bounds receipt still fails
    closed, never silently re-searched for a different, more convenient
    match. Returns `None` for zero or more than one globally-matching
    batch, any unreproducible/malformed one, or an in-bounds-count but
    out-of-chronology result; the validated `ExecutionLifecycleReceipt`
    only on an exact, unambiguous, in-bounds match. Performs no DML."""
    rows = conn.execute(
        "SELECT * FROM execution_batches eb WHERE "
        "EXISTS (SELECT 1 FROM json_each(eb.accepted_order_ids_json) je WHERE je.value = ?) "
        "AND EXISTS (SELECT 1 FROM json_each(eb.accepted_fill_ids_json) je WHERE je.value = ?) "
        "AND EXISTS (SELECT 1 FROM json_each(eb.newly_applied_fill_ids_json) je "
        "WHERE je.value = ?)",
        (order_id, fill_id, fill_id),
    ).fetchall()
    if len(rows) != 1:
        return None
    try:
        receipt = _receipt_from_row(rows[0], replay=False)
        event_at = _stored_utc("execution_batches event_at", rows[0]["event_at"])
    except ExecutionLifecycleConflictError:
        return None
    if not (not_before <= event_at <= not_after):
        return None
    return receipt
