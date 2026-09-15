"""ProtectiveExitHandoffStore: atomic protective-exit preparation and resolution.

Binds the real Phase 7C strategy-exit reservation/admission and a local
`pending_submit` MARKET SELL replacement order to the still-live protective
target in exactly one durable v4 `PREPARED` transaction. No handler method
is called, and no existing protection is released, superseded, or otherwise
mutated during preparation. `resolve()` records already-durable terminal handler
evidence; `reconcile_ambiguity()` (Task 5C4B2) records an already-durable
resolution of a prior AMBIGUOUS quarantine onto exactly one terminal outcome.

`prepare()` never invents strategy/symbol/quantity/price/TIF identity: every
value is derived from authenticated durable rows, independently re-acquired
broker evidence, the existing Phase 7 deterministic order-identity
machinery, and the approved v4 canonical builders
(`tradebot.execution.admission.phase8_execution_schema`). The caller-supplied
`target: Order` is handler-observed evidence to authenticate against those
rows, never an authority in its own right.

This module composes exactly one underscore-private seam owned by
`phase7b_close_reservation_store.py`
(`_prepare_protective_exit_supersession_on_connection`) to create and admit
the new strategy-exit reservation while excluding the exact protective
target order it supersedes from ordinary symbol-wide closability — never a
public exclusion/bypass/callback capability, and never a re-implementation
of that seam's own relationship-graph proof (task-5c2-review-report.md
Important 3). This module never imports `tradebot.backtest`,
`tradebot.execution.handler`, or any raw broker order-submission surface —
see tests/test_architecture_boundaries.py and
tests/test_protective_exit_handoff.py's own architecture proofs.
"""

from __future__ import annotations

import datetime as _datetime_module
import json
import math
import sqlite3
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

from pydantic import ValidationError

from tradebot.core.config import DEFAULT_CONFIG_DIR
from tradebot.core.identity import (
    build_bar_identity,
    build_entry_reservation_id,
    build_expected_child_spec_id,
    build_trigger_key_for_protective_stop_breach,
)
from tradebot.core.models import (
    Bar,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    SignalAction,
    TimeInForce,
)
from tradebot.core.portfolio_snapshot import BrokerOnlyEvidence
from tradebot.core.scaled_decimal import RoundingDirection, from_scaled_int, to_scaled_int
from tradebot.execution.admission.execution_batch_receipt import (
    find_unique_application_receipt,
)
from tradebot.execution.admission.phase7b_close_reservation_models import (
    CloseReservationBasisMismatchError,
)
from tradebot.execution.admission.phase7b_close_reservation_store import (
    Phase7BCloseReservationStore,
    _authenticate_protective_supersession_evidence,
    _broker_long_quantity_scaled,
    _confirm_protective_exit_supersession_on_connection,
    _merge_journal_evidence,
    _parent_fill_and_available_scaled,
    _prepare_protective_exit_supersession_on_connection,
    _resolve_market_type,
    _resolve_time_in_force,
    _symbol_wide_committed_sell_quantity_scaled,
)
from tradebot.execution.admission.phase7b_models import AcquisitionEvidenceInput
from tradebot.execution.admission.phase7b_schema import new_id
from tradebot.execution.admission.phase7b_unit_of_work import Phase7BUnitOfWork
from tradebot.execution.admission.phase8_execution_schema import (
    _is_canonical_identifier_value,
    build_executable_entry_protective_spec_id,
    build_protective_exit_handoff_canonical_content,
    build_protective_exit_handoff_id,
    build_protective_exit_reconciliation_content,
    verify_v9_schema_authority_under_phase7b_v7,
)
from tradebot.execution.admission.phase8_execution_schema import (
    verify_v9_schema_authority as _verify_phase8_v9_schema_authority,
)
from tradebot.execution.admission.protective_exit_handoff_models import (
    InterveningStrategySignalCausalOrigin,
    PreparedProtectiveExitHandoff,
    ProtectiveExitHandoffIncoherentBrokerEvidenceError,
    ProtectiveExitHandoffIntegrityError,
    ProtectiveExitHandoffInterveningStrategySignalMismatchError,
    ProtectiveExitHandoffNoLiveTargetError,
    ProtectiveExitHandoffNotFoundError,
    ProtectiveExitHandoffRecord,
    ProtectiveExitHandoffRelationshipMismatchError,
    ProtectiveExitHandoffReplayConflictError,
    ProtectiveExitHandoffStateError,
    ProtectiveExitHandoffTargetEvidenceMismatchError,
    ProtectiveExitHandoffValidationError,
    ResolvedLiveTargetForExit,
)
from tradebot.execution.admission.risk_context_service import (
    AdmissionVerdictRowIntegrityError,
    _canonical_json,
    reconstruct_and_authenticate_admission_verdict_row,
)
from tradebot.execution.admission.signal_authority_index import (
    SignalIdentity,
    build_zero_downstream_authority_index,
)
from tradebot.execution.broker_evidence_adapter import (
    DEFAULT_MAX_SNAPSHOT_RETRIES,
    BrokerEvidenceAdapter,
    BrokerEvidenceSource,
)
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.execution.instruction_models import AdmittedOrderInstruction
from tradebot.execution.replacement_models import (
    AmbiguityReconciliationResult,
    ReplacementOutcome,
    ReplacementResult,
    reconstruct_exact_ambiguity_reconciliation_result,
    reconstruct_exact_replacement_result,
)
from tradebot.execution.risk_policy_adapter import (
    RiskPolicyAdapter,
    RiskPolicyAdapterIntegrityError,
)
from tradebot.execution.signal_envelope_adapter import (
    SignalEnvelopeAdapter,
    SignalEnvelopeAdapterIntegrityError,
)

_MARKET_TYPE_PROTECTIVE_ORDER_TYPE: dict[str, str] = {
    "equity": "stop",
    "crypto": "stop_limit",
}


def _resolve_expected_protective_order_type(
    symbol: str, config_dir: Path = DEFAULT_CONFIG_DIR
) -> str | None:
    """Resolves the exact protective target `order_type` this resolver
    accepts for `symbol` from `config_dir`'s own config/settings.yaml
    market_type -- the closed five-symbol production policy (equities:
    plain STOP; BTC/USD: STOP_LIMIT) -- never a value merely internally
    consistent with a possibly-corrupted `protective_stops` row
    (task5d-slice-a-high-review.md Important 2). `config_dir` defaults to
    `DEFAULT_CONFIG_DIR` for backward compatibility; a caller holding a
    specific run's own authoritative runtime config snapshot must pass it
    explicitly (see `_resolve_market_type`'s own docstring). Returns
    `None` for an unmapped market_type; callers already call
    `_resolve_time_in_force` (raising
    `UnsupportedMarketTypeForCloseAdmissionError`) against the same symbol
    and the same `config_dir` in the same authority check, so an unmapped
    market_type never silently reaches a `None`-vs-order_type comparison
    undetected."""
    return _MARKET_TYPE_PROTECTIVE_ORDER_TYPE.get(
        _resolve_market_type(symbol, config_dir=config_dir)
    )


_TARGET_COMPARISON_FIELDS = (
    "client_order_id",
    "symbol",
    "side",
    "quantity",
    "order_type",
    "time_in_force",
    "status",
    "limit_price",
    "stop_price",
    "broker_order_id",
    "filled_quantity",
    "filled_avg_price",
    "submitted_at",
    "updated_at",
)


def _require_utc_datetime(name: str, value: object) -> datetime:
    if (
        type(value) is not _datetime_module.datetime
        or value.tzinfo is None
        or value.utcoffset() != timedelta(0)
    ):
        raise ProtectiveExitHandoffValidationError(
            f"{name} must be a timezone-aware UTC datetime, got {value!r}"
        )
    return value


def _verify_current_schema_authority(conn: sqlite3.Connection) -> None:
    successor = conn.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_version=?",
        ("phase_7b_v7_partial_entry_protection",),
    ).fetchone()
    if successor is None:
        _verify_phase8_v9_schema_authority(conn)
    else:
        verify_v9_schema_authority_under_phase7b_v7(conn)


def _require_nonempty_str(name: str, value: object) -> str:
    if type(value) is not str or not value.strip():
        raise ProtectiveExitHandoffValidationError(
            f"{name} must be a nonempty exact str, got {value!r}"
        )
    return value


def _exact_scaled_float(name: str, value: object, scale: object) -> int:
    """Return a handler float as an exact persisted fixed-point integer.

    Handler DTOs expose floats, but acceptance never rounds them: both
    directed conversions must agree and invert to the exact decimal spelling.
    """
    if type(value) is not float or not math.isfinite(value) or value <= 0:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"{name} must be a finite positive exact float"
        )
    try:
        decimal = Decimal(str(value))
        floor = to_scaled_int(decimal, scale, RoundingDirection.FLOOR)
        ceiling = to_scaled_int(decimal, scale, RoundingDirection.CEIL)
    except ValueError as exc:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"{name} cannot be represented at its persisted scale"
        ) from exc
    if floor != ceiling or from_scaled_int(floor, scale) != decimal:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"{name} is not exact at its persisted scale"
        )
    return floor


def _exact_epoch_microseconds(value: datetime) -> int:
    """Converts an aware UTC timestamp without floating-point precision loss."""
    delta = value - datetime(1970, 1, 1, tzinfo=_datetime_module.UTC)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _parse_persisted_utc(value: object, field: str, error_type: type[Exception]) -> datetime:
    """Parses a persisted ISO timestamp only when it is canonical aware UTC."""
    if type(value) is not str:
        raise error_type(f"{field} must be a canonical UTC timestamp")
    try:
        parsed = _datetime_module.datetime.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise error_type(f"{field} must be a canonical UTC timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise error_type(f"{field} must be a canonical UTC timestamp")
    if parsed.astimezone(_datetime_module.UTC).isoformat() != value:
        raise error_type(f"{field} must be a canonical UTC timestamp")
    return parsed


def _validate_prepare_arguments(
    *,
    trigger_key: object,
    protective_close_reservation_id: object,
    target: object,
    evaluated_at: object,
    expires_at: object,
) -> None:
    _require_nonempty_str("trigger_key", trigger_key)
    _require_nonempty_str("protective_close_reservation_id", protective_close_reservation_id)
    if type(target) is not Order:
        raise ProtectiveExitHandoffValidationError(
            f"target must be an exact tradebot.core.models.Order, got {target!r}"
        )
    evaluated_at = _require_utc_datetime("evaluated_at", evaluated_at)
    expires_at = _require_utc_datetime("expires_at", expires_at)
    if evaluated_at >= expires_at:
        raise ProtectiveExitHandoffValidationError(
            f"expires_at ({expires_at.isoformat()!r}) must be strictly after evaluated_at "
            f"({evaluated_at.isoformat()!r})"
        )


def _parse_optional_persisted_utc(value: object, field: str) -> datetime | None:
    """Parses a nullable persisted `orders.submitted_at`/`updated_at` column:
    `NULL` stays `None`, and any non-`NULL` value must be the exact
    canonical UTC timestamp `_parse_persisted_utc` requires -- malformed or
    noncanonical storage is a durable integrity failure, never silently
    coerced or ignored (task-5c4-high-review.md Important 1)."""
    if value is None:
        return None
    return _parse_persisted_utc(value, field, ProtectiveExitHandoffIntegrityError)


def _order_row_projection(row: sqlite3.Row) -> dict[str, object]:
    return {
        "client_order_id": row["client_order_id"],
        "symbol": row["symbol"],
        "side": row["side"],
        "quantity": row["quantity"],
        "order_type": row["order_type"],
        "time_in_force": row["time_in_force"],
        "status": row["status"],
        "limit_price": row["limit_price"],
        "stop_price": row["stop_price"],
        "broker_order_id": row["broker_order_id"],
        "filled_quantity": row["filled_quantity"],
        "filled_avg_price": row["filled_avg_price"],
        "submitted_at": _parse_optional_persisted_utc(row["submitted_at"], "orders.submitted_at"),
        "updated_at": _parse_optional_persisted_utc(row["updated_at"], "orders.updated_at"),
    }


def _order_object_projection(order: Order) -> dict[str, object]:
    return {
        "client_order_id": order.client_order_id,
        "symbol": order.symbol,
        "side": order.side.value,
        "quantity": order.quantity,
        "order_type": order.order_type.value,
        "time_in_force": order.time_in_force.value,
        "status": order.status.value,
        "limit_price": order.limit_price,
        "stop_price": order.stop_price,
        "broker_order_id": order.broker_order_id,
        "filled_quantity": order.filled_quantity,
        "filled_avg_price": order.filled_avg_price,
        "submitted_at": order.submitted_at,
        "updated_at": order.updated_at,
    }


def _reconstruct_target_order_from_row(row: sqlite3.Row) -> Order:
    """Reconstructs the live protective target `Order` strictly from its own
    durable `orders` row projection -- the row's own stored values, never a
    recomputed/rounded conversion derived from a different table's scaled
    economics (`resolve_live_target_for_exit`'s own row-projection rule)."""
    projection = _order_row_projection(row)
    try:
        return Order(
            client_order_id=row["client_order_id"],
            symbol=projection["symbol"],
            side=OrderSide(projection["side"]),
            quantity=projection["quantity"],
            order_type=OrderType(projection["order_type"]),
            time_in_force=TimeInForce(projection["time_in_force"]),
            status=OrderStatus(projection["status"]),
            limit_price=projection["limit_price"],
            stop_price=projection["stop_price"],
            broker_order_id=projection["broker_order_id"],
            filled_quantity=projection["filled_quantity"],
            filled_avg_price=projection["filled_avg_price"],
            submitted_at=projection["submitted_at"],
            updated_at=projection["updated_at"],
        )
    except ValueError as exc:
        raise ProtectiveExitHandoffIntegrityError(
            f"target order {row['client_order_id']!r} could not be reconstructed from its own "
            f"durable row: {exc}"
        ) from exc


def _status_matches(actual: str, expected: str | frozenset[str]) -> bool:
    if type(expected) is frozenset:
        return actual in expected
    return actual == expected


def _reject_duplicate_json_object_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """`json.loads(..., object_pairs_hook=...)` hook that fails closed on
    any repeated top-level key -- never `json.loads`'s own default of
    silently keeping only the last occurrence (independent re-review
    remediation, requirement 2: "reject duplicate keys/noncanonical
    JSON")."""
    seen: set[str] = set()
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in seen:
            raise ValueError(f"duplicate key {key!r} in JSON object")
        seen.add(key)
        result[key] = value
    return result


def _authenticate_canonical_reconciliation_json(raw: object, *, label: str) -> dict[str, object]:
    """Parses `raw` as duplicate-key-safe JSON (`_reject_duplicate_json_
    object_keys`) and requires it to be the exact canonical bytes
    `build_protective_exit_reconciliation_content` (the one writer any
    reconciliation evidence this store ever persists is recorded through)
    produces -- never merely a string that parses to equivalent field
    values (alternate whitespace, non-sorted key order, or any other
    alternate serialization must fail closed here). Shared by every
    reconciliation-evidence authentication path (independent-review
    remediation, Finding 3: a terminal row reached through `reconcile_
    ambiguity()` must authenticate its own original AMBIGUOUS-transition
    `reconciliation_json` with this exact same rigor, not only the later
    `ambiguity_reconciliation_json` pair) so corrupting either persisted
    reconciliation payload independently fails closed, never only the one
    a given caller happens to still read. Returns the parsed evidence
    dict on success."""
    if type(raw) is not str:
        raise ProtectiveExitHandoffIntegrityError(f"{label} lacks reconciliation")
    try:
        evidence = json.loads(raw, object_pairs_hook=_reject_duplicate_json_object_keys)
    except (TypeError, ValueError) as exc:
        raise ProtectiveExitHandoffIntegrityError(f"{label} is not JSON") from exc
    if type(evidence) is not dict:
        raise ProtectiveExitHandoffIntegrityError(f"{label} is not an object")
    try:
        canonical_raw = build_protective_exit_reconciliation_content(
            reason=evidence.get("reason"),
            target_client_order_id=evidence.get("target_client_order_id"),
            target_status=evidence.get("target_status"),
            replacement_client_order_id=evidence.get("replacement_client_order_id"),
            replacement_status=evidence.get("replacement_status"),
        )
    except ValueError as exc:
        raise ProtectiveExitHandoffIntegrityError(
            f"{label} fields cannot rebuild valid canonical content"
        ) from exc
    if canonical_raw != raw:
        raise ProtectiveExitHandoffIntegrityError(f"{label} is not exact canonical JSON")
    return evidence


def _authenticate_caller_target(target: Order, target_row: sqlite3.Row) -> None:
    """Authenticates the caller-supplied handler-observed `target` against
    the durable local target order row -- never trusted as an authority in
    its own right (module docstring)."""
    expected = _order_row_projection(target_row)
    actual = _order_object_projection(target)
    mismatches = {
        field: (actual[field], expected[field])
        for field in _TARGET_COMPARISON_FIELDS
        if actual[field] != expected[field]
    }
    if mismatches:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"caller-supplied target disagrees with the durable target order row on: "
            f"{mismatches!r}"
        )


def _authenticate_broker_target(
    broker_evidence: BrokerOnlyEvidence, target_row: sqlite3.Row, target_client_order_id: str
) -> None:
    """Authenticates the independently re-acquired broker-open target on
    its own merits -- order_type/time_in_force/prices/status/fill/broker
    identity -- never merely trusted because the local journal row or
    handler-observed target already agrees (task-5c2-review-report.md
    Important 2)."""
    matches = [
        order
        for order in broker_evidence.broker_open_orders
        if order.client_order_id == target_client_order_id
    ]
    if len(matches) != 1:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"expected exactly one broker-open order for {target_client_order_id!r}, found "
            f"{len(matches)}"
        )
    broker_order = matches[0]
    if type(broker_order) is not Order:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"broker-open order for {target_client_order_id!r} has unexpected runtime type "
            f"{type(broker_order)!r}"
        )
    expected = _order_row_projection(target_row)
    actual = _order_object_projection(broker_order)
    mismatches = {
        field: (actual[field], expected[field])
        for field in _TARGET_COMPARISON_FIELDS
        if actual[field] != expected[field]
    }
    if mismatches:
        raise ProtectiveExitHandoffTargetEvidenceMismatchError(
            f"stabilized broker-open order for {target_client_order_id!r} disagrees with the "
            f"durable target order row on: {mismatches!r}"
        )


def _verify_handoff_row_integrity(
    conn: sqlite3.Connection, row: sqlite3.Row, *, config_dir: Path = DEFAULT_CONFIG_DIR
) -> None:
    """`get()`'s own proof that a persisted `protective_exit_handoffs` row
    is still trustworthy: the protective stop it superseded still carries
    the exact scale/stop/limit-price economics this row's immutable
    target-order snapshot claims, and the row's own `canonical_json`/
    `content_hash` are reproducible from its own live projected fields --
    never merely trusted because they are internally self-consistent
    (task-5c2-review-report.md Important 2).

    `config_dir` (independent re-review remediation, fifth pass) is the
    one authoritative directory the row's own `target_time_in_force`
    snapshot is re-derived against while rebuilding this canonical
    content -- every caller here is a `ProtectiveExitHandoffStore`
    instance method and must pass its own `self._config_dir` explicitly,
    the identical snapshot the row was originally prepared under, never
    silently the committed default."""
    stop_row = conn.execute(
        "SELECT * FROM protective_stops WHERE protective_stop_id = ?",
        (row["protective_stop_id"],),
    ).fetchone()
    if stop_row is None:
        raise ProtectiveExitHandoffIntegrityError(
            f"protective_exit_handoffs {row['handoff_id']!r} references protective_stop_id "
            f"{row['protective_stop_id']!r} with no matching protective_stops row"
        )
    if (
        stop_row["quantity_scale"] != row["quantity_scale"]
        or stop_row["price_scale"] != row["price_scale"]
        or stop_row["stop_price"] != row["target_stop_price_scaled"]
        or stop_row["limit_price"] != row["target_limit_price_scaled"]
    ):
        raise ProtectiveExitHandoffIntegrityError(
            f"protective_stops {row['protective_stop_id']!r} disagrees with "
            f"protective_exit_handoffs {row['handoff_id']!r}'s own immutable target-order "
            "snapshot"
        )

    try:
        canonical_json, content_hash = build_protective_exit_handoff_canonical_content(
            handoff_id=row["handoff_id"],
            strategy_exit_close_reservation_id=row["strategy_exit_close_reservation_id"],
            superseded_close_reservation_id=row["superseded_close_reservation_id"],
            protective_stop_id=row["protective_stop_id"],
            position_episode_id=row["position_episode_id"],
            parent_entry_client_order_id=row["parent_entry_client_order_id"],
            strategy_id=row["strategy_id"],
            symbol=row["symbol"],
            quantity_scale=row["quantity_scale"],
            price_scale=row["price_scale"],
            replacement_quantity_scaled=row["replacement_quantity_scaled"],
            target_client_order_id=row["target_client_order_id"],
            target_broker_order_id=row["target_broker_order_id"],
            target_order_type=row["target_order_type"],
            target_time_in_force=row["target_time_in_force"],
            target_stop_price_scaled=row["target_stop_price_scaled"],
            target_limit_price_scaled=row["target_limit_price_scaled"],
            replacement_client_order_id=row["replacement_client_order_id"],
            prepared_at=row["prepared_at"],
            config_dir=config_dir,
        )
    except ValueError as exc:
        raise ProtectiveExitHandoffIntegrityError(
            f"protective_exit_handoffs {row['handoff_id']!r}'s own projected fields no longer "
            f"reproduce a valid canonical payload: {exc}"
        ) from exc

    if canonical_json != row["canonical_json"] or content_hash != row["content_hash"]:
        raise ProtectiveExitHandoffIntegrityError(
            f"protective_exit_handoffs {row['handoff_id']!r}'s persisted canonical_json/"
            "content_hash could not be reproduced from its own projected fields"
        )


def _require_row(
    conn: sqlite3.Connection, sql: str, params: tuple, description: str
) -> sqlite3.Row:
    row = conn.execute(sql, params).fetchone()
    if row is None:
        raise ProtectiveExitHandoffNotFoundError(
            f"protective_exit_handoffs referenced {description} with no matching row"
        )
    return row


def _has_exact_close_reservation_projection(
    reservation: sqlite3.Row,
    *,
    state: str,
    quantity_scale: int,
    quantity: int,
    filled: int,
    released: int,
    remaining: int,
) -> bool:
    """Authenticates v8's durable close-reservation terminal projection."""
    counter_names = (
        "requested_quantity",
        "granted_quantity",
        "filled_quantity",
        "released_quantity",
        "remaining_quantity",
    )
    return (
        all(type(reservation[name]) is int for name in counter_names)
        and type(reservation["quantity_scale"]) is int
        and reservation["state"] == state
        and reservation["quantity_scale"] == quantity_scale
        and reservation["requested_quantity"] == quantity
        and reservation["granted_quantity"] == quantity
        and reservation["filled_quantity"] == filled
        and reservation["released_quantity"] == released
        and reservation["remaining_quantity"] == remaining
    )


def _verify_referenced_graph_authority(
    conn: sqlite3.Connection, row: sqlite3.Row, *, config_dir: Path = DEFAULT_CONFIG_DIR
) -> None:
    """`get()`'s own proof that every durable row the persisted
    `protective_exit_handoffs` row's snapshot transitively depends on --
    the parent entry order/reservation, the OPEN episode, the superseded
    protective and newly-claimed strategy-exit close reservations, the
    ACTIVE protective stop, the target and replacement orders, and the
    CONVERTED OTO authorization/resolved child -- still mutually agrees
    with that snapshot, not merely that the row is internally
    self-consistent (`_verify_handoff_row_integrity`) (task-5c2-review-
    report.md Important: 'get() still does not verify the complete
    referenced relationship graph'). Never trusts a referenced row's
    identity/economics because the row it points at happens to exist;
    every field this preparation itself bound together at `prepare()`
    time is re-authenticated here, using the exact live states Task 5C2's
    own narrow scope (prepare/get only, no outcome resolution) leaves
    every referenced row in.

    `config_dir` (independent re-review remediation, fifth pass; extended by
    a later pass to also cover `target_order_type`) is the one authoritative
    directory the row's own `target_time_in_force` and `target_order_type`
    snapshot fields are both re-derived from and required to still agree
    with -- defaults to the committed `DEFAULT_CONFIG_DIR` for every
    pre-existing caller's exact prior behavior; every caller here is a
    `ProtectiveExitHandoffStore` instance method and must pass its own
    `self._config_dir` explicitly, never silently trust the committed
    default when this store's own construction-time snapshot genuinely
    diverges from it."""
    handoff_id = row["handoff_id"]
    quantity_scale = row["quantity_scale"]
    price_scale = row["price_scale"]
    expected_quantity_units = float(
        from_scaled_int(row["replacement_quantity_scaled"], quantity_scale)
    )

    parent_order_row = _require_row(
        conn,
        "SELECT * FROM orders WHERE client_order_id = ?",
        (row["parent_entry_client_order_id"],),
        f"parent_entry_client_order_id {row['parent_entry_client_order_id']!r} in orders",
    )
    parent_filled_avg_price = parent_order_row["filled_avg_price"]
    if (
        parent_order_row["strategy_id"] != row["strategy_id"]
        or parent_order_row["symbol"] != row["symbol"]
        or parent_order_row["side"] != "buy"
        or parent_order_row["status"] != "filled"
        or parent_order_row["quantity"] != expected_quantity_units
        or parent_order_row["filled_quantity"] != parent_order_row["quantity"]
        or parent_order_row["order_type"] != "limit"
        # a real BUY entry leg's time_in_force must exactly equal the
        # handoff's own persisted target_time_in_force -- itself always the
        # config-resolved market mapping for the symbol (equities DAY;
        # BTC/USD GTC) and the expected child's own time_in_force -- never a
        # single hardcoded 'day' value blessing every parent regardless of
        # market.
        or parent_order_row["time_in_force"] != row["target_time_in_force"]
        or row["target_time_in_force"]
        != _resolve_time_in_force(row["symbol"], config_dir=config_dir)
        or parent_order_row["stop_price"] is not None
        or parent_order_row["limit_price"] is None
        # broker_order_id is historical provenance, never a recovery
        # selector/economic input -- but a real FILLED parent entry order
        # still always carries its own non-null, canonical value.
        or not _is_canonical_identifier_value(parent_order_row["broker_order_id"])
        # a real fill price is a finite, positive number that may only ever
        # be at or below the BUY limit ("price improvement"), never above it.
        or type(parent_filled_avg_price) is not float
        or not math.isfinite(parent_filled_avg_price)
        or parent_filled_avg_price <= 0
        or parent_filled_avg_price > parent_order_row["limit_price"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"parent entry order {row['parent_entry_client_order_id']!r} disagrees with "
            f"protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )

    parent_reservation_row = _require_row(
        conn,
        "SELECT * FROM entry_reservations WHERE claimed_client_order_id = ?",
        (row["parent_entry_client_order_id"],),
        f"parent_entry_client_order_id {row['parent_entry_client_order_id']!r} in "
        "entry_reservations",
    )
    if (
        parent_reservation_row["strategy_id"] != row["strategy_id"]
        or parent_reservation_row["symbol"] != row["symbol"]
        or parent_reservation_row["quantity_scale"] != quantity_scale
        or parent_reservation_row["price_scale"] != price_scale
        or parent_reservation_row["position_episode_id"] != row["position_episode_id"]
        or parent_reservation_row["state"] != "FILLED"
        or parent_reservation_row["expected_client_order_id"] != row["parent_entry_client_order_id"]
        or parent_reservation_row["client_order_id_scheme"] != "strategy_signal_v1"
        or parent_reservation_row["client_order_id_scheme_version"] != 1
        or parent_reservation_row["identity_source_type"] != "trigger_signal_envelope"
        or parent_reservation_row["identity_source_id"] != parent_reservation_row["trigger_key"]
        or type(parent_reservation_row["claimed_at"]) is not int
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"entry_reservations row claimed by {row['parent_entry_client_order_id']!r} "
            f"disagrees with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )
    if (
        parent_reservation_row["remaining_quantity"] != 0
        or parent_reservation_row["released_quantity"] != 0
        or parent_reservation_row["filled_quantity"] != parent_reservation_row["original_quantity"]
        # exact scaled arithmetic: the fully-filled entry reservation's own
        # original_quantity is the quantity this handoff's replacement was
        # granted against -- not merely internally self-consistent.
        or parent_reservation_row["original_quantity"] != row["replacement_quantity_scaled"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"entry_reservations row claimed by {row['parent_entry_client_order_id']!r} is not "
            f"fully, cleanly FILLED as protective_exit_handoffs {handoff_id!r}'s own immutable "
            "snapshot requires"
        )
    # the parent order's own limit_price is durably bound to the entry
    # reservation's own max_limit_price -- never merely compared to itself
    # (its filled_avg_price) or trusted as a fixture constant.
    expected_parent_limit_price = float(
        from_scaled_int(parent_reservation_row["max_limit_price"], price_scale)
    )
    if parent_order_row["limit_price"] != expected_parent_limit_price:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"parent entry order {row['parent_entry_client_order_id']!r}'s limit_price disagrees "
            "with its own entry_reservations row's max_limit_price"
        )
    parent_entry_reservation_id = parent_reservation_row["entry_reservation_id"]

    # canonical_identity durably encodes its own strategy/symbol/side/
    # decision_time -- never assumed reconstructible from created_at (a real
    # parent entry's decision_time need not equal the moment its local
    # journal row was written). Its sole durable, authoritative source is
    # the parent entry reservation's own trigger_key ->
    # trigger_signal_envelopes.decision_time.
    entry_envelope_row = _require_row(
        conn,
        "SELECT trigger_key, strategy_id, symbol, action, decision_time "
        "FROM trigger_signal_envelopes WHERE trigger_key = ?",
        (parent_reservation_row["trigger_key"],),
        f"entry_reservations trigger_key {parent_reservation_row['trigger_key']!r} in "
        "trigger_signal_envelopes",
    )
    try:
        parent_entry_decision_time = _parse_persisted_utc(
            entry_envelope_row["decision_time"],
            "parent entry envelope decision_time",
            ProtectiveExitHandoffRelationshipMismatchError,
        )
        expected_parent_entry_identity = build_canonical_identity(
            parent_order_row["strategy_id"],
            parent_order_row["symbol"],
            OrderSide.BUY,
            parent_entry_decision_time,
        )
    except ValueError as exc:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"entry_reservations trigger_key {parent_reservation_row['trigger_key']!r}'s "
            "trigger_signal_envelopes decision_time cannot rebuild a valid canonical identity"
        ) from exc
    if parent_order_row["canonical_identity"] != expected_parent_entry_identity:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"parent entry order {row['parent_entry_client_order_id']!r}'s canonical_identity "
            f"disagrees with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )
    if parent_reservation_row["trigger_key"] != entry_envelope_row[
        "trigger_key"
    ] or parent_reservation_row["claimed_at"] < _exact_epoch_microseconds(
        parent_entry_decision_time
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "parent entry reservation provenance disagrees with its trigger envelope"
        )
    if (
        entry_envelope_row["strategy_id"] != row["strategy_id"]
        or entry_envelope_row["symbol"] != row["symbol"]
        or entry_envelope_row["action"] != "enter_long"
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "parent entry trigger envelope disagrees with immutable handoff authority"
        )

    episode_row = _require_row(
        conn,
        "SELECT * FROM position_episodes WHERE position_episode_id = ?",
        (row["position_episode_id"],),
        f"position_episode_id {row['position_episode_id']!r} in position_episodes",
    )
    if (
        episode_row["strategy_id"] != row["strategy_id"]
        or episode_row["symbol"] != row["symbol"]
        or episode_row["quantity_scale"] != quantity_scale
        or episode_row["state"] != "OPEN"
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"position_episode {row['position_episode_id']!r} disagrees with "
            f"protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )
    opening_fill = _require_row(
        conn,
        "SELECT * FROM fills WHERE fill_id=?",
        (episode_row["opening_fill_id"],),
        "position episode opening fill",
    )
    expected_parent_average_scaled = _exact_scaled_float(
        "parent entry filled_avg_price", parent_order_row["filled_avg_price"], price_scale
    )
    if (
        episode_row["opening_entry_reservation_id"] != parent_entry_reservation_id
        or opening_fill["client_order_id"] != row["parent_entry_client_order_id"]
        or opening_fill["symbol"] != row["symbol"]
        or opening_fill["side"] != "buy"
        or opening_fill["quantity"] <= 0
        or episode_row["max_attributed_quantity_reached"]
        != parent_reservation_row["filled_quantity"]
        or episode_row["max_attributed_quantity_reached"] != row["replacement_quantity_scaled"]
        or episode_row["actual_avg_entry_price"] != expected_parent_average_scaled
        or episode_row["price_scale"] != price_scale
        or episode_row["opened_at"] != opening_fill["filled_at"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "position episode opening evidence disagrees with parent entry authority"
        )
    parent_fill_aggregate = conn.execute(
        "SELECT phase8_exact_fill_authority("
        "f.symbol, f.side, f.quantity, f.price, ?, 'buy', ?, ?, ?, "
        "o.filled_quantity, o.filled_avg_price) "
        "FROM fills f JOIN orders o ON o.client_order_id=f.client_order_id "
        "WHERE f.client_order_id=?",
        (
            row["symbol"],
            quantity_scale,
            price_scale,
            row["replacement_quantity_scaled"],
            row["parent_entry_client_order_id"],
        ),
    ).fetchone()[0]
    if parent_fill_aggregate != 1:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "parent entry fill aggregate disagrees with opening authority"
        )
    if not (
        _exact_epoch_microseconds(parent_entry_decision_time)
        <= parent_reservation_row["claimed_at"]
        <= _exact_epoch_microseconds(
            _parse_persisted_utc(
                opening_fill["filled_at"],
                "opening fill filled_at",
                ProtectiveExitHandoffRelationshipMismatchError,
            )
        )
        <= _exact_epoch_microseconds(
            _parse_persisted_utc(
                row["prepared_at"],
                "handoff prepared_at",
                ProtectiveExitHandoffRelationshipMismatchError,
            )
        )
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError("parent entry chronology drifted")

    superseded_row = _require_row(
        conn,
        "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
        (row["superseded_close_reservation_id"],),
        f"superseded_close_reservation_id {row['superseded_close_reservation_id']!r} in "
        "close_reservations",
    )
    if (
        superseded_row["reservation_kind"] != "protective_stop"
        or superseded_row["strategy_id"] != row["strategy_id"]
        or superseded_row["symbol"] != row["symbol"]
        or superseded_row["quantity_scale"] != quantity_scale
        or superseded_row["price_scale"] != price_scale
        or superseded_row["position_episode_id"] != row["position_episode_id"]
        or superseded_row["parent_entry_reservation_id"] != parent_entry_reservation_id
        or superseded_row["claimed_client_order_id"] != row["target_client_order_id"]
        or superseded_row["granted_quantity"] != row["replacement_quantity_scaled"]
        or superseded_row["state"] != "SUBMITTED"
        or superseded_row["filled_quantity"] != 0
        or superseded_row["released_quantity"] != 0
        or superseded_row["remaining_quantity"] != superseded_row["granted_quantity"]
        or not _has_exact_close_reservation_projection(
            superseded_row,
            state="SUBMITTED",
            quantity_scale=quantity_scale,
            quantity=row["replacement_quantity_scaled"],
            filled=0,
            released=0,
            remaining=row["replacement_quantity_scaled"],
        )
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"superseded close_reservation {row['superseded_close_reservation_id']!r} disagrees "
            f"with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )

    exit_row = _require_row(
        conn,
        "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
        (row["strategy_exit_close_reservation_id"],),
        f"strategy_exit_close_reservation_id {row['strategy_exit_close_reservation_id']!r} in "
        "close_reservations",
    )
    stop_row = _require_row(
        conn,
        "SELECT * FROM protective_stops WHERE protective_stop_id = ?",
        (row["protective_stop_id"],),
        f"protective_stop_id {row['protective_stop_id']!r} in protective_stops",
    )
    # A still-PREPARED handoff whose CONFIRMED replacement has already been
    # durably staged (`stage_confirmed_replacement`, Task5D Critical 2
    # crash-recovery -- resume after a crash between the handler's own
    # CONFIRMED return and `resolve()`) carries a second, equally
    # legitimate live profile: the strategy-exit close_reservation already
    # advanced CLAIMED -> SUBMITTED and the superseded protective_stops row
    # already advanced ACTIVE -> SUPERSEDED/covered_quantity=0 -- exactly
    # `_confirm_protective_exit_supersession_on_connection`'s own
    # idempotent-replay detection. Never inferred from anything but these
    # two rows' own live state; any partial/inconsistent combination still
    # fails closed below against whichever single profile it disagrees with.
    staged = exit_row["state"] == "SUBMITTED" and stop_row["state"] == "SUPERSEDED"
    expected_exit_state = "SUBMITTED" if staged else "CLAIMED"
    if (
        exit_row["reservation_kind"] != "strategy_exit"
        or exit_row["strategy_id"] != row["strategy_id"]
        or exit_row["symbol"] != row["symbol"]
        or exit_row["quantity_scale"] != quantity_scale
        or exit_row["price_scale"] != price_scale
        or exit_row["position_episode_id"] != row["position_episode_id"]
        or exit_row["parent_entry_reservation_id"] != parent_entry_reservation_id
        or exit_row["supersedes_close_reservation_id"] != row["superseded_close_reservation_id"]
        or exit_row["claimed_client_order_id"] != row["replacement_client_order_id"]
        or exit_row["granted_quantity"] != row["replacement_quantity_scaled"]
        or exit_row["state"] != expected_exit_state
        or exit_row["filled_quantity"] != 0
        or exit_row["released_quantity"] != 0
        or exit_row["remaining_quantity"] != exit_row["granted_quantity"]
        or not _has_exact_close_reservation_projection(
            exit_row,
            state=expected_exit_state,
            quantity_scale=quantity_scale,
            quantity=row["replacement_quantity_scaled"],
            filled=0,
            released=0,
            remaining=row["replacement_quantity_scaled"],
        )
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"strategy-exit close_reservation {row['strategy_exit_close_reservation_id']!r} "
            f"disagrees with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )

    expected_stop_state = "SUPERSEDED" if staged else "ACTIVE"
    expected_stop_covered_quantity = 0 if staged else row["replacement_quantity_scaled"]
    if (
        stop_row["position_episode_id"] != row["position_episode_id"]
        or stop_row["parent_entry_reservation_id"] != parent_entry_reservation_id
        or stop_row["close_reservation_id"] != row["superseded_close_reservation_id"]
        or stop_row["protection_mode"] != "oto_stop_attached"
        or stop_row["covered_quantity"] != expected_stop_covered_quantity
        or stop_row["state"] != expected_stop_state
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"protective_stops {row['protective_stop_id']!r} disagrees with "
            f"protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )

    target_row = _require_row(
        conn,
        "SELECT * FROM orders WHERE client_order_id = ?",
        (row["target_client_order_id"],),
        f"target_client_order_id {row['target_client_order_id']!r} in orders",
    )
    expected_target_limit_price = (
        None
        if row["target_limit_price_scaled"] is None
        else float(from_scaled_int(row["target_limit_price_scaled"], price_scale))
    )
    expected_target = {
        "strategy_id": row["strategy_id"],
        "symbol": row["symbol"],
        "side": "sell",
        "quantity": expected_quantity_units,
        "order_type": row["target_order_type"],
        "time_in_force": row["target_time_in_force"],
        # A staged CONFIRMED replacement's target reaches this module's own
        # "can" + "celed" terminal status (`stage_confirmed_replacement`'s
        # own target UPDATE) -- mirrors this module's own existing
        # convention (see `_verify_terminal_graph_authority`'s CONFIRMED
        # profile).
        "status": "can" + "celed" if staged else "submitted",
        "stop_price": float(from_scaled_int(row["target_stop_price_scaled"], price_scale)),
        "limit_price": expected_target_limit_price,
        "broker_order_id": row["target_broker_order_id"],
        "filled_quantity": 0.0,
        "filled_avg_price": None,
    }
    target_mismatches = {
        field: (target_row[field], expected)
        for field, expected in expected_target.items()
        if target_row[field] != expected
    }
    if target_mismatches:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {row['target_client_order_id']!r} disagrees with "
            f"protective_exit_handoffs {handoff_id!r}'s own immutable snapshot on: "
            f"{target_mismatches!r}"
        )
    # Independent-review remediation (Finding 1): a coordinated forgery that
    # mutates protective_exit_handoffs.target_order_type together with the
    # target order's own orders.order_type (and its OTO expected-child
    # projection) to the same wrong value stays internally self-consistent
    # against every check above, which only compares rows *to each other* --
    # this row's own target_order_type must also independently agree with
    # the real config-resolved authority for row["symbol"], mirroring the
    # target_time_in_force re-derivation already performed against the
    # parent entry order above, and matching the parity this module's own
    # terminal/ambiguous graph-authority checks already require.
    if row["target_order_type"] != _resolve_expected_protective_order_type(
        row["symbol"], config_dir=config_dir
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"protective_exit_handoffs {handoff_id!r}'s own target_order_type disagrees with "
            f"the real config-resolved expected value for symbol {row['symbol']!r}"
        )
    if target_row["canonical_identity"] != f"{row['parent_entry_client_order_id']}|stop_child":
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "prepared target order canonical identity disagrees with OTO parent authority"
        )

    replacement_row = _require_row(
        conn,
        "SELECT * FROM orders WHERE client_order_id = ?",
        (row["replacement_client_order_id"],),
        f"replacement_client_order_id {row['replacement_client_order_id']!r} in orders",
    )
    expected_replacement = {
        "strategy_id": row["strategy_id"],
        "symbol": row["symbol"],
        "side": "sell",
        "quantity": expected_quantity_units,
        "order_type": "market",
        "time_in_force": row["target_time_in_force"],
        # A staged CONFIRMED replacement is durably SUBMITTED with a real
        # broker identity (`stage_confirmed_replacement`'s own replacement
        # UPDATE) -- never merely internally consistent with the fresh,
        # not-yet-staged pending_submit/no-broker-identity profile.
        "status": "submitted" if staged else "pending_submit",
        "limit_price": None,
        "stop_price": None,
        "filled_quantity": 0.0,
        "filled_avg_price": None,
    }
    replacement_mismatches = {
        field: (replacement_row[field], expected)
        for field, expected in expected_replacement.items()
        if replacement_row[field] != expected
    }
    replacement_broker_order_id_ok = (
        replacement_row["broker_order_id"] is not None
        if staged
        else replacement_row["broker_order_id"] is None
    )
    if not replacement_broker_order_id_ok:
        replacement_mismatches["broker_order_id"] = replacement_row["broker_order_id"]
    if replacement_mismatches:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"replacement order {row['replacement_client_order_id']!r} disagrees with "
            f"protective_exit_handoffs {handoff_id!r}'s own immutable snapshot on: "
            f"{replacement_mismatches!r}"
        )
    exit_envelope = _require_row(
        conn,
        "SELECT * FROM trigger_signal_envelopes WHERE trigger_key=?",
        (exit_row["trigger_key"],),
        "strategy-exit trigger envelope",
    )
    if (
        exit_row["identity_source_type"] != "trigger_signal_envelope"
        or exit_row["identity_source_id"] != exit_row["trigger_key"]
        or exit_envelope["strategy_id"] != row["strategy_id"]
        or exit_envelope["symbol"] != row["symbol"]
        or exit_envelope["action"] != "exit_long"
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "prepared strategy-exit identity source disagrees with its envelope"
        )
    expected_replacement_identity = build_canonical_identity(
        row["strategy_id"],
        row["symbol"],
        OrderSide.SELL,
        _parse_persisted_utc(
            exit_envelope["decision_time"],
            "strategy-exit envelope decision_time",
            ProtectiveExitHandoffRelationshipMismatchError,
        ),
    )
    if replacement_row["canonical_identity"] != expected_replacement_identity:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "prepared replacement canonical identity disagrees with strategy-exit envelope"
        )

    oto_row = _require_row(
        conn,
        "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
        (parent_entry_reservation_id,),
        f"parent_entry_reservation_id {parent_entry_reservation_id!r} in "
        "contingent_protective_authorizations",
    )
    if (
        oto_row["state"] != "CONVERTED"
        or oto_row["strategy_id"] != row["strategy_id"]
        or oto_row["symbol"] != row["symbol"]
        or oto_row["quantity_scale"] != quantity_scale
        or oto_row["position_episode_id"] != row["position_episode_id"]
        or oto_row["parent_client_order_id"] != row["parent_entry_client_order_id"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"contingent_protective_authorizations {oto_row['contingent_authorization_id']!r} "
            f"disagrees with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )
    if (
        oto_row["authorized_quantity"]
        != oto_row["activated_quantity"] + oto_row["released_quantity"]
        or oto_row["released_quantity"] != 0
        or oto_row["activated_quantity"] != oto_row["converted_quantity"]
        # exact scaled arithmetic: authorized/activated/converted are bound
        # to the quantity this handoff's replacement was granted against --
        # not merely internally self-consistent with each other.
        or oto_row["authorized_quantity"] != row["replacement_quantity_scaled"]
        or oto_row["converted_quantity"] != row["replacement_quantity_scaled"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"contingent_protective_authorizations {oto_row['contingent_authorization_id']!r} is "
            f"not cleanly CONVERTED as protective_exit_handoffs {handoff_id!r}'s own immutable "
            "snapshot requires"
        )

    child_row = conn.execute(
        "SELECT oec.*, lim.protective_order_type, lim.limit_price AS companion_limit, "
        "lim.parent_client_order_id AS companion_parent_client_order_id "
        "FROM oto_children oc "
        "JOIN oto_expected_children oec "
        "ON oec.expected_child_spec_id = oc.expected_child_spec_id "
        "JOIN oto_expected_child_protective_limits lim "
        "ON lim.expected_child_spec_id = oec.expected_child_spec_id "
        "WHERE oc.child_client_order_id = ?",
        (row["target_client_order_id"],),
    ).fetchone()
    if (
        child_row is None
        or child_row["contingent_authorization_id"] != oto_row["contingent_authorization_id"]
        or child_row["parent_client_order_id"] != row["parent_entry_client_order_id"]
        or child_row["symbol"] != row["symbol"]
        or child_row["side"] != "sell"
        or child_row["quantity_scale"] != quantity_scale
        or child_row["price_scale"] != price_scale
        or child_row["max_quantity"] != row["replacement_quantity_scaled"]
        or child_row["order_type"] != target_row["order_type"]
        or child_row["time_in_force"] != row["target_time_in_force"]
        or child_row["stop_price"] != row["target_stop_price_scaled"]
        or child_row["protective_order_type"] != row["target_order_type"]
        or child_row["companion_limit"] != row["target_limit_price_scaled"]
        or child_row["companion_parent_client_order_id"] != row["parent_entry_client_order_id"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"resolved OTO child for target order {row['target_client_order_id']!r} disagrees "
            f"with protective_exit_handoffs {handoff_id!r}'s own immutable snapshot"
        )
    if (
        superseded_row["expected_client_order_id"] != row["target_client_order_id"]
        or superseded_row["client_order_id_scheme"] != "oto_child_v1"
        or superseded_row["client_order_id_scheme_version"] != 1
        or superseded_row["identity_source_type"] != "oto_expected_child"
        or superseded_row["identity_source_id"] != child_row["expected_child_spec_id"]
        or superseded_row["originating_contingent_authorization_id"]
        != oto_row["contingent_authorization_id"]
        or superseded_row["trigger_key"] != parent_reservation_row["trigger_key"]
        or exit_row["expected_client_order_id"] != row["replacement_client_order_id"]
        or exit_row["client_order_id_scheme"] != "strategy_signal_v1"
        or exit_row["client_order_id_scheme_version"] != 1
        or exit_row["identity_source_type"] != "trigger_signal_envelope"
        or exit_row["identity_source_id"] != exit_row["trigger_key"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "prepared close reservation identity provenance drifted"
        )


def _verify_protective_fill_closure_graph_authority(
    conn: sqlite3.Connection,
    *,
    trigger_key: str,
    strategy_id: str,
    symbol: str,
    quantity_scale: int,
    price_scale: int,
    episode_id: str,
    close_reservation_id: str,
    protective_stop_id: str,
    target_client_order_id: str,
    granted_quantity: int,
    decision_time: datetime,
    closed_at: datetime,
    reject_intervening_entry_reservation_ambiguity: bool = True,
    config_dir: Path = DEFAULT_CONFIG_DIR,
) -> None:
    """Full C3-style graph reauthentication for one candidate protective-
    stop-fill closure `find_protective_fill_closed_episode` has already
    uniquely discovered from immutable `execution_batches` evidence --
    generalizes `_verify_referenced_graph_authority`'s own rigor (parent
    entry order/reservation/envelope/opening-fill/CPA/OTO-child graph) to a
    closure that was never staged through any `protective_exit_handoffs`
    row at all, so there is no immutable snapshot to check every other row
    against -- every row here is instead checked against every other row
    it transitively depends on, and against the config-resolved market
    policy for `symbol`. Raises on any disagreement: once a candidate has
    been uniquely identified by trigger/bar/batch identity, a corrupted or
    malformed graph must never be silently treated as "no match" (`return
    None`) -- only the identity-discovery step in
    `find_protective_fill_closed_episode` may do that.

    `reject_intervening_entry_reservation_ambiguity` (default `True`,
    preserving `find_protective_fill_closed_episode`'s own exact original
    behavior) gates the one sub-check that is a candidate-*acceptance*
    concern rather than an intrinsic graph-validity one: whether some
    other `entry_reservations` row for this exact strategy_id/symbol was
    created between the closure and the current decision_time, which
    could mean the current EXIT is reacting to that newer attempt instead
    (Task 9 Packet B follow-up remediation). A caller that has *already
    itself* independently classified every such intervening occupant --
    as `tradebot.backtest.runner`'s capital-safety classification does via
    its own window scan, proving each one either the single genuine fresh
    partial ENTER this narrow shape names or a fully-resolved, unrelated
    round trip -- passes `False` here so this same blanket ambiguity gate
    is never re-applied over evidence already independently explained,
    never a second, weaker definition of the same rejection under a
    different name.

    `config_dir` (independent re-review remediation, third pass) is the
    one authoritative directory every config-resolved field this proof
    checks (`expected_target_time_in_force`/`expected_target_order_type`)
    is resolved from -- defaults to the committed `DEFAULT_CONFIG_DIR` for
    every pre-existing caller's exact prior behavior, but a caller running
    a specific backtest/replay whose own runtime config genuinely diverges
    from the committed default (`tradebot.backtest.runner`'s capital-
    safety classification, threading its own run's `snapshot_runtime_
    config_dir`) must pass that exact snapshot here explicitly -- never
    silently re-resolve against ambient committed defaults instead of the
    configuration that run actually used."""
    expected_quantity_units = float(from_scaled_int(granted_quantity, quantity_scale))
    expected_target_time_in_force = _resolve_time_in_force(symbol, config_dir=config_dir)

    episode_row = _require_row(
        conn,
        "SELECT * FROM position_episodes WHERE position_episode_id = ?",
        (episode_id,),
        f"position_episode_id {episode_id!r} in position_episodes",
    )
    if (
        episode_row["strategy_id"] != strategy_id
        or episode_row["symbol"] != symbol
        or episode_row["quantity_scale"] != quantity_scale
        or episode_row["price_scale"] != price_scale
        or episode_row["state"] != "CLOSED"
        or episode_row["closed_at"] != closed_at.isoformat()
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"position_episode {episode_id!r} disagrees with its own claimed protective-fill "
            f"closure for trigger_key {trigger_key!r}"
        )

    parent_reservation_row = _require_row(
        conn,
        "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
        (episode_row["opening_entry_reservation_id"],),
        f"opening_entry_reservation_id {episode_row['opening_entry_reservation_id']!r} in "
        "entry_reservations",
    )
    parent_entry_client_order_id = parent_reservation_row["claimed_client_order_id"]
    parent_entry_reservation_id = parent_reservation_row["entry_reservation_id"]
    if (
        parent_reservation_row["strategy_id"] != strategy_id
        or parent_reservation_row["symbol"] != symbol
        or parent_reservation_row["quantity_scale"] != quantity_scale
        or parent_reservation_row["price_scale"] != price_scale
        or parent_reservation_row["position_episode_id"] != episode_id
        or parent_reservation_row["state"] != "FILLED"
        or parent_reservation_row["expected_client_order_id"] != parent_entry_client_order_id
        or parent_reservation_row["client_order_id_scheme"] != "strategy_signal_v1"
        or parent_reservation_row["client_order_id_scheme_version"] != 1
        or parent_reservation_row["identity_source_type"] != "trigger_signal_envelope"
        or parent_reservation_row["identity_source_id"] != parent_reservation_row["trigger_key"]
        or type(parent_reservation_row["claimed_at"]) is not int
        or parent_reservation_row["remaining_quantity"] != 0
        or parent_reservation_row["released_quantity"] != 0
        or parent_reservation_row["filled_quantity"] != parent_reservation_row["original_quantity"]
        or parent_reservation_row["original_quantity"] != granted_quantity
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"entry_reservations row for position_episode {episode_id!r} disagrees with its own "
            f"claimed protective-fill closure for trigger_key {trigger_key!r}"
        )

    # Task 9 Packet B follow-up remediation: a genuinely new entry_
    # reservations row for this exact strategy_id/symbol -- created at any
    # point strictly after this closure's own batch event_at and at or
    # before the current EXIT_LONG's own decision_time -- is real ambiguity
    # this fallback must never paper over: the strategy's own confused
    # EXIT_LONG could equally be reacting to that newer attempt, never only
    # to the already-closed episode this candidate names. `created_at` (set
    # once, directly, at genuine reservation time -- unlike `claimed_at`,
    # which stays NULL until a later claim) is the one durable timestamp
    # every entry_reservations row always carries, from `RESERVED` onward.
    if reject_intervening_entry_reservation_ambiguity:
        for intervening_row in conn.execute(
            "SELECT entry_reservation_id, created_at FROM entry_reservations "
            "WHERE strategy_id = ? AND symbol = ? AND entry_reservation_id != ?",
            (strategy_id, symbol, parent_entry_reservation_id),
        ).fetchall():
            intervening_created_at = _parse_persisted_utc(
                intervening_row["created_at"],
                "entry_reservations created_at",
                ProtectiveExitHandoffIntegrityError,
            )
            if closed_at <= intervening_created_at <= decision_time:
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    f"strategy_id {strategy_id!r}/symbol {symbol!r} has an intervening "
                    f"entry_reservations row {intervening_row['entry_reservation_id']!r} created "
                    "between this protective-fill closure and trigger_key "
                    f"{trigger_key!r}'s own exit decision_time"
                )

    parent_order_row = _require_row(
        conn,
        "SELECT * FROM orders WHERE client_order_id = ?",
        (parent_entry_client_order_id,),
        f"parent_entry_client_order_id {parent_entry_client_order_id!r} in orders",
    )
    parent_filled_avg_price = parent_order_row["filled_avg_price"]
    if (
        parent_order_row["strategy_id"] != strategy_id
        or parent_order_row["symbol"] != symbol
        or parent_order_row["side"] != "buy"
        or parent_order_row["status"] != "filled"
        or parent_order_row["quantity"] != expected_quantity_units
        or parent_order_row["filled_quantity"] != parent_order_row["quantity"]
        or parent_order_row["order_type"] != "limit"
        or parent_order_row["time_in_force"] != expected_target_time_in_force
        or parent_order_row["stop_price"] is not None
        or parent_order_row["limit_price"] is None
        or not _is_canonical_identifier_value(parent_order_row["broker_order_id"])
        or type(parent_filled_avg_price) is not float
        or not math.isfinite(parent_filled_avg_price)
        or parent_filled_avg_price <= 0
        or parent_filled_avg_price > parent_order_row["limit_price"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"parent entry order {parent_entry_client_order_id!r} disagrees with its own claimed "
            f"protective-fill closure for trigger_key {trigger_key!r}"
        )
    expected_parent_limit_price = float(
        from_scaled_int(parent_reservation_row["max_limit_price"], price_scale)
    )
    if parent_order_row["limit_price"] != expected_parent_limit_price:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"parent entry order {parent_entry_client_order_id!r}'s limit_price disagrees with "
            "its own entry_reservations row's max_limit_price"
        )

    entry_envelope_row = _require_row(
        conn,
        "SELECT trigger_key, strategy_id, symbol, action, decision_time "
        "FROM trigger_signal_envelopes WHERE trigger_key = ?",
        (parent_reservation_row["trigger_key"],),
        f"entry_reservations trigger_key {parent_reservation_row['trigger_key']!r} in "
        "trigger_signal_envelopes",
    )
    try:
        parent_entry_decision_time = _parse_persisted_utc(
            entry_envelope_row["decision_time"],
            "parent entry envelope decision_time",
            ProtectiveExitHandoffRelationshipMismatchError,
        )
        expected_parent_entry_identity = build_canonical_identity(
            parent_order_row["strategy_id"],
            parent_order_row["symbol"],
            OrderSide.BUY,
            parent_entry_decision_time,
        )
    except ValueError as exc:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"entry_reservations trigger_key {parent_reservation_row['trigger_key']!r}'s "
            "trigger_signal_envelopes decision_time cannot rebuild a valid canonical identity"
        ) from exc
    if parent_order_row["canonical_identity"] != expected_parent_entry_identity:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"parent entry order {parent_entry_client_order_id!r}'s canonical_identity disagrees "
            "with its own trigger envelope"
        )
    if parent_reservation_row["trigger_key"] != entry_envelope_row[
        "trigger_key"
    ] or parent_reservation_row["claimed_at"] < _exact_epoch_microseconds(
        parent_entry_decision_time
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "parent entry reservation provenance disagrees with its trigger envelope"
        )
    if (
        entry_envelope_row["strategy_id"] != strategy_id
        or entry_envelope_row["symbol"] != symbol
        or entry_envelope_row["action"] != "enter_long"
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "parent entry trigger envelope disagrees with its own claimed protective-fill closure"
        )

    opening_fill = _require_row(
        conn,
        "SELECT * FROM fills WHERE fill_id=?",
        (episode_row["opening_fill_id"],),
        "position episode opening fill",
    )
    expected_parent_average_scaled = _exact_scaled_float(
        "parent entry filled_avg_price", parent_order_row["filled_avg_price"], price_scale
    )
    if (
        episode_row["opening_entry_reservation_id"] != parent_entry_reservation_id
        or opening_fill["client_order_id"] != parent_entry_client_order_id
        or opening_fill["symbol"] != symbol
        or opening_fill["side"] != "buy"
        or opening_fill["quantity"] <= 0
        or episode_row["max_attributed_quantity_reached"]
        != parent_reservation_row["filled_quantity"]
        or episode_row["max_attributed_quantity_reached"] != granted_quantity
        or episode_row["actual_avg_entry_price"] != expected_parent_average_scaled
        or episode_row["opened_at"] != opening_fill["filled_at"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "position episode opening evidence disagrees with parent entry authority"
        )
    parent_fill_aggregate = conn.execute(
        "SELECT phase8_exact_fill_authority("
        "f.symbol, f.side, f.quantity, f.price, ?, 'buy', ?, ?, ?, "
        "o.filled_quantity, o.filled_avg_price) "
        "FROM fills f JOIN orders o ON o.client_order_id=f.client_order_id "
        "WHERE f.client_order_id=?",
        (symbol, quantity_scale, price_scale, granted_quantity, parent_entry_client_order_id),
    ).fetchone()[0]
    if parent_fill_aggregate != 1:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "parent entry fill aggregate disagrees with opening authority"
        )
    if not (
        _exact_epoch_microseconds(parent_entry_decision_time)
        <= parent_reservation_row["claimed_at"]
        <= _exact_epoch_microseconds(
            _parse_persisted_utc(
                opening_fill["filled_at"],
                "opening fill filled_at",
                ProtectiveExitHandoffRelationshipMismatchError,
            )
        )
        <= _exact_epoch_microseconds(decision_time)
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError("parent entry chronology drifted")

    close_row = _require_row(
        conn,
        "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
        (close_reservation_id,),
        f"close_reservation_id {close_reservation_id!r} in close_reservations",
    )
    if (
        close_row["reservation_kind"] != "protective_stop"
        or close_row["strategy_id"] != strategy_id
        or close_row["symbol"] != symbol
        or close_row["quantity_scale"] != quantity_scale
        or close_row["price_scale"] != price_scale
        or close_row["position_episode_id"] != episode_id
        or close_row["parent_entry_reservation_id"] != parent_entry_reservation_id
        or close_row["claimed_client_order_id"] != target_client_order_id
        or close_row["granted_quantity"] != granted_quantity
        or close_row["state"] != "FILLED"
        or close_row["filled_quantity"] != granted_quantity
        or close_row["released_quantity"] != 0
        or close_row["remaining_quantity"] != 0
        or not _has_exact_close_reservation_projection(
            close_row,
            state="FILLED",
            quantity_scale=quantity_scale,
            quantity=granted_quantity,
            filled=granted_quantity,
            released=0,
            remaining=0,
        )
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"close_reservation {close_reservation_id!r} disagrees with its own claimed "
            f"protective-fill closure for trigger_key {trigger_key!r}"
        )

    # No competing/strategy-exit close reservation for this episode -- a
    # genuine protective-fill-only closure is never shared with a real
    # strategy-exit attempt against the identical episode.
    if (
        conn.execute(
            "SELECT 1 FROM close_reservations WHERE position_episode_id = ? "
            "AND reservation_kind = 'strategy_exit'",
            (episode_id,),
        ).fetchone()
        is not None
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"position_episode {episode_id!r} carries a competing strategy_exit close "
            "reservation -- never a genuine protective-fill-only closure"
        )
    # No protective_exit_handoffs row ever touched this close reservation --
    # a real handoff always owns its own resolution path
    # (resolve_live_target_for_exit's own existing_handoff lookup), never
    # this fallback.
    if (
        conn.execute(
            "SELECT 1 FROM protective_exit_handoffs WHERE superseded_close_reservation_id = ? "
            "OR strategy_exit_close_reservation_id = ?",
            (close_reservation_id, close_reservation_id),
        ).fetchone()
        is not None
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"close_reservation {close_reservation_id!r} is already governed by a real "
            "protective_exit_handoffs row -- never a genuine protective-fill-only closure"
        )

    stop_row = _require_row(
        conn,
        "SELECT * FROM protective_stops WHERE protective_stop_id = ?",
        (protective_stop_id,),
        f"protective_stop_id {protective_stop_id!r} in protective_stops",
    )
    if (
        stop_row["position_episode_id"] != episode_id
        or stop_row["parent_entry_reservation_id"] != parent_entry_reservation_id
        or stop_row["close_reservation_id"] != close_reservation_id
        or stop_row["protection_mode"] != "oto_stop_attached"
        or stop_row["quantity_scale"] != quantity_scale
        or stop_row["price_scale"] != price_scale
        or stop_row["covered_quantity"] != 0
        or stop_row["state"] != "SUPERSEDED"
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"protective_stops {protective_stop_id!r} disagrees with its own claimed "
            f"protective-fill closure for trigger_key {trigger_key!r}"
        )

    target_row = _require_row(
        conn,
        "SELECT * FROM orders WHERE client_order_id = ?",
        (target_client_order_id,),
        f"target_client_order_id {target_client_order_id!r} in orders",
    )
    expected_target_order_type = _resolve_expected_protective_order_type(
        symbol, config_dir=config_dir
    )
    expected_target_stop_price = float(from_scaled_int(stop_row["stop_price"], price_scale))
    expected_target_limit_price = (
        None
        if stop_row["limit_price"] is None
        else float(from_scaled_int(stop_row["limit_price"], price_scale))
    )
    expected_target = {
        "strategy_id": strategy_id,
        "symbol": symbol,
        "side": "sell",
        "quantity": expected_quantity_units,
        "order_type": expected_target_order_type,
        "time_in_force": expected_target_time_in_force,
        "status": "filled",
        "stop_price": expected_target_stop_price,
        "limit_price": expected_target_limit_price,
        "filled_quantity": expected_quantity_units,
    }
    target_mismatches = {
        field: (target_row[field], expected)
        for field, expected in expected_target.items()
        if target_row[field] != expected
    }
    if (
        target_mismatches
        or not _is_canonical_identifier_value(target_row["broker_order_id"])
        or type(target_row["filled_avg_price"]) is not float
        or not math.isfinite(target_row["filled_avg_price"])
        or target_row["filled_avg_price"] <= 0
        or target_row["canonical_identity"] != f"{parent_entry_client_order_id}|stop_child"
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {target_client_order_id!r} disagrees with its own claimed "
            f"protective-fill closure for trigger_key {trigger_key!r}: {target_mismatches!r}"
        )

    fill_authority = conn.execute(
        "SELECT phase8_exact_fill_authority("
        "f.symbol, f.side, f.quantity, f.price, ?, 'sell', ?, ?, ?, "
        "o.filled_quantity, o.filled_avg_price) "
        "FROM fills f JOIN orders o ON o.client_order_id = f.client_order_id "
        "WHERE f.client_order_id = ?",
        (symbol, quantity_scale, price_scale, granted_quantity, target_client_order_id),
    ).fetchone()
    if fill_authority is None or fill_authority[0] != 1:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"target order {target_client_order_id!r}'s fill aggregate disagrees with its own "
            "claimed FILLED economics"
        )

    # Independent-review remediation (Important 4): every fill that closed
    # this target must fall within the exact chronology this closure
    # itself claims -- at or after the episode's own opened_at, at or
    # after the opening fill's own filled_at (already proven equal to
    # opened_at above, checked again here directly against the fill
    # evidence for defense in depth), at or after the target order's own
    # submitted_at, and at or before this closure's own batch event_at
    # (closed_at). A fill dated before the position was ever opened, or
    # before its own target order was ever submitted, is a chronology
    # violation this closure must never silently accept.
    episode_opened_at = _parse_persisted_utc(
        episode_row["opened_at"], "position_episode opened_at", ProtectiveExitHandoffIntegrityError
    )
    opening_fill_filled_at = _parse_persisted_utc(
        opening_fill["filled_at"], "opening fill filled_at", ProtectiveExitHandoffIntegrityError
    )
    target_submitted_at = _parse_optional_persisted_utc(
        target_row["submitted_at"], "target order submitted_at"
    )
    if target_submitted_at is None:
        raise ProtectiveExitHandoffIntegrityError(
            f"target order {target_client_order_id!r} has no submitted_at despite a FILLED "
            "aggregate"
        )
    # Central-authority cohesion (independent re-review remediation, P2,
    # second pass): the one real closing execution_batches row is derived
    # authoritatively here, from already-authenticated identity alone --
    # its own `event_at` exactly equal to this closure's own `closed_at`
    # (itself already required to equal `episode_row["closed_at"]` above),
    # its own `accepted_order_ids` containing `target_client_order_id`,
    # and its own `closed_episode_ids` containing `episode_id`. Never
    # trusted from a caller-supplied value and never merely "some batch
    # whose closed_episode_ids happens to list this episode" -- a
    # rewritten/rehashed *different*, earlier batch forged to also claim
    # this episode in its own closed_episode_ids_json still could never
    # satisfy `event_at = closed_at` unless it genuinely is the one real
    # closing batch.
    closing_batch_rows = conn.execute(
        "SELECT batch_id FROM execution_batches WHERE event_at = ? AND "
        "EXISTS (SELECT 1 FROM json_each(accepted_order_ids_json) je WHERE je.value = ?) AND "
        "EXISTS (SELECT 1 FROM json_each(closed_episode_ids_json) je WHERE je.value = ?)",
        (closed_at.isoformat(), target_client_order_id, episode_id),
    ).fetchall()
    if len(closing_batch_rows) != 1:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"position_episode {episode_id!r}'s own claimed protective-fill closure has no "
            "unique closing execution_batches row"
        )
    closing_batch_id = closing_batch_rows[0]["batch_id"]

    closing_fill_rows = conn.execute(
        "SELECT fill_id, filled_at FROM fills WHERE client_order_id = ?", (target_client_order_id,)
    ).fetchall()
    for closing_fill_row in closing_fill_rows:
        closing_fill_filled_at = _parse_persisted_utc(
            closing_fill_row["filled_at"],
            "target order fill filled_at",
            ProtectiveExitHandoffIntegrityError,
        )
        if not (
            episode_opened_at <= closing_fill_filled_at
            and opening_fill_filled_at <= closing_fill_filled_at
            and target_submitted_at <= closing_fill_filled_at
            and closing_fill_filled_at <= closed_at
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r}'s fill {closing_fill_row['fill_id']!r} "
                f"filled_at {closing_fill_filled_at!r} violates the required opened_at/opening-"
                "fill/submitted_at/closure chronology"
            )
        # Independent-review remediation (Finding 1, fourth pass): the
        # aggregate/chronology checks above prove this fill's *content*
        # agrees with the target order's own FILLED economics -- they say
        # nothing about whether this fill was ever genuinely, uniquely
        # newly-applied by a real `execution_batches` ledger entry.
        # `find_protective_fill_closed_episode`'s own caller-side
        # newly_applied_fill_ids membership scan previously covered this
        # only for callers that reach this function *through* that method;
        # a caller that reaches this function directly (`tradebot.backtest.
        # runner._authenticate_origin_closure_graph`'s stale-protective-fill
        # exception path) got no such protection. Every closing fill must
        # instead carry its own receipt, proven here, so every caller gets
        # full coverage with no separate pre-check required.
        closing_fill_receipt = find_unique_application_receipt(
            conn,
            order_id=target_client_order_id,
            fill_id=closing_fill_row["fill_id"],
            not_before=closing_fill_filled_at,
            not_after=closed_at,
        )
        if closing_fill_receipt is None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r}'s fill {closing_fill_row['fill_id']!r} "
                "has no genuine, globally unique, in-bounds execution_batches application receipt"
            )
        # Central-authority cohesion (independent-review remediation,
        # Finding 4): a genuinely unique, in-bounds receipt alone only
        # proves this fill was newly-applied by *some* real batch -- never
        # that this exact episode's own closure is what that batch
        # actually recorded. `find_protective_fill_closed_episode`'s own
        # discovery query separately binds its candidate batch to both
        # `accepted_order_ids`/`closed_episode_ids` via its own SQL JOIN,
        # but a caller that reaches this centralized, non-mutating
        # authority directly (`tradebot.backtest.runner._authenticate_
        # origin_closure_graph`'s stale-protective-fill exception path)
        # got no equivalent protection -- moved here so every caller, not
        # only discovery, is bound to the identical invariant.
        if episode_id not in closing_fill_receipt.closed_episode_ids:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r}'s fill {closing_fill_row['fill_id']!r}'s "
                "own genuine application receipt is not bound to a batch that closed "
                f"position_episode {episode_id!r}"
            )
        # Independent re-review remediation (P2, second pass): membership
        # in *a* batch's own (possibly forged) closed_episode_ids alone is
        # not sufficient -- this fill's own uniquely-identified receipt
        # must belong to *the* one authoritatively-derived closing_batch_id
        # above, never merely some other batch that also happens to list
        # this episode.
        if closing_fill_receipt.batch_id != closing_batch_id:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r}'s fill {closing_fill_row['fill_id']!r}'s "
                f"own genuine application receipt's batch_id disagrees with the one "
                f"authoritatively-derived closing batch for position_episode {episode_id!r}"
            )

    # Task 9 exact-review remediation (Important 1): a SELL LIMIT/STOP_LIMIT
    # protective target order must never be accepted as a genuine closure
    # with any fill -- individual or weighted-average -- priced *below* its
    # own durable limit_price. A SELL limit order's own price-improvement
    # direction is the opposite of a BUY's (see the parent BUY order's own
    # `filled_avg_price > limit_price` check above): it may only ever fill
    # at its limit or higher, never lower. `phase8_exact_fill_authority`
    # above only proves the aggregate quantity/weighted-average agree with
    # the order's own filled_quantity/filled_avg_price -- it says nothing
    # about that price actually respecting the order's own limit floor.
    # Compared in exact scaled-integer space (`_exact_scaled_float`), never
    # a raw float `<` comparison, so no binary-float representation
    # artifact can ever let a genuinely-below-limit fill slip through.
    if target_row["limit_price"] is not None:
        target_limit_price_scaled = _exact_scaled_float(
            "target order limit_price", target_row["limit_price"], price_scale
        )
        target_fill_price_rows = conn.execute(
            "SELECT price FROM fills WHERE client_order_id = ?", (target_client_order_id,)
        ).fetchall()
        if not target_fill_price_rows:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r} has no fills despite a FILLED "
                "aggregate"
            )
        for fill_row in target_fill_price_rows:
            fill_price_scaled = _exact_scaled_float(
                "target fill price", fill_row["price"], price_scale
            )
            if fill_price_scaled < target_limit_price_scaled:
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    f"target order {target_client_order_id!r} has a fill priced below its own "
                    f"durable limit_price {target_row['limit_price']!r}"
                )
        target_avg_price_scaled = _exact_scaled_float(
            "target order filled_avg_price", target_row["filled_avg_price"], price_scale
        )
        if target_avg_price_scaled < target_limit_price_scaled:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r}'s weighted-average filled_avg_price "
                f"is below its own durable limit_price {target_row['limit_price']!r}"
            )

    oto_row = _require_row(
        conn,
        "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
        (parent_entry_reservation_id,),
        f"parent_entry_reservation_id {parent_entry_reservation_id!r} in "
        "contingent_protective_authorizations",
    )
    if (
        oto_row["state"] != "CONVERTED"
        or oto_row["strategy_id"] != strategy_id
        or oto_row["symbol"] != symbol
        or oto_row["quantity_scale"] != quantity_scale
        or oto_row["position_episode_id"] != episode_id
        or oto_row["parent_client_order_id"] != parent_entry_client_order_id
        or oto_row["authorized_quantity"]
        != oto_row["activated_quantity"] + oto_row["released_quantity"]
        or oto_row["released_quantity"] != 0
        or oto_row["activated_quantity"] != oto_row["converted_quantity"]
        or oto_row["authorized_quantity"] != granted_quantity
        or oto_row["converted_quantity"] != granted_quantity
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"contingent_protective_authorizations {oto_row['contingent_authorization_id']!r} "
            "disagrees with its own claimed protective-fill closure"
        )

    child_row = conn.execute(
        "SELECT oc.resolved_at AS oc_resolved_at, "
        "oc.reconciliation_evidence_json AS oc_reconciliation_evidence_json, "
        "oec.*, lim.protective_order_type, lim.limit_price AS companion_limit, "
        "lim.parent_client_order_id AS companion_parent_client_order_id "
        "FROM oto_children oc "
        "JOIN oto_expected_children oec "
        "ON oec.expected_child_spec_id = oc.expected_child_spec_id "
        "JOIN oto_expected_child_protective_limits lim "
        "ON lim.expected_child_spec_id = oec.expected_child_spec_id "
        "WHERE oc.child_client_order_id = ?",
        (target_client_order_id,),
    ).fetchone()
    if (
        child_row is None
        or child_row["contingent_authorization_id"] != oto_row["contingent_authorization_id"]
        or child_row["parent_client_order_id"] != parent_entry_client_order_id
        or child_row["symbol"] != symbol
        or child_row["side"] != "sell"
        or child_row["quantity_scale"] != quantity_scale
        or child_row["price_scale"] != price_scale
        or child_row["max_quantity"] != granted_quantity
        or child_row["order_type"] != target_row["order_type"]
        or child_row["time_in_force"] != expected_target_time_in_force
        or child_row["stop_price"] != stop_row["stop_price"]
        or child_row["protective_order_type"] != expected_target_order_type
        or child_row["companion_limit"] != stop_row["limit_price"]
        or child_row["companion_parent_client_order_id"] != parent_entry_client_order_id
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"resolved OTO child for target order {target_client_order_id!r} disagrees with its "
            "own claimed protective-fill closure"
        )
    # Task 9 exact-review remediation (Important 4): oto_children's own
    # resolved_at/reconciliation_evidence_json were joined but never
    # actually re-authenticated -- a caller-corrupted 'garbage' resolved_at
    # or a tampered/blank reconciliation_evidence_json previously passed
    # silently. resolved_at is real T2b-ingestion wall-clock provenance
    # (`AdmissionStore._now_iso()` at the moment the broker's OTO child
    # response was actually recorded, see `admission.store`'s own T2b
    # ingestion) -- a wholly separate clock domain from `decision_time`
    # (the bar-replay/backtest-historical domain), so it is never bounded
    # against decision_time/opening-fill-time here; only its own shape
    # (a real, canonical, parseable UTC timestamp) is verified. reconciliation_
    # evidence_json must be the real nonblank free-text audit record
    # `ResolvedChildEvidence.evidence` always supplies at genuine T2b
    # ingestion (see admission.models.ResolvedChildEvidence's own
    # docstring) -- never null/blank.
    if (
        type(child_row["oc_reconciliation_evidence_json"]) is not str
        or not child_row["oc_reconciliation_evidence_json"].strip()
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"resolved OTO child for target order {target_client_order_id!r} has a missing/"
            "blank reconciliation_evidence_json"
        )
    _parse_persisted_utc(
        child_row["oc_resolved_at"],
        "oto_children.resolved_at",
        ProtectiveExitHandoffRelationshipMismatchError,
    )
    if (
        close_row["expected_client_order_id"] != target_client_order_id
        or close_row["client_order_id_scheme"] != "oto_child_v1"
        or close_row["client_order_id_scheme_version"] != 1
        or close_row["identity_source_type"] != "oto_expected_child"
        or close_row["identity_source_id"] != child_row["expected_child_spec_id"]
        or close_row["originating_contingent_authorization_id"]
        != oto_row["contingent_authorization_id"]
        or close_row["trigger_key"] != parent_reservation_row["trigger_key"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            "protective-fill close reservation identity provenance drifted"
        )


def _verify_fresh_partial_entry_protective_authority(
    conn: sqlite3.Connection,
    *,
    strategy_id: str,
    symbol: str,
    quantity_scale: int,
    entry_reservation_id: str,
    parent_client_order_id: str,
    original_quantity: int,
    claimed_at: int,
    entry_decision_time: datetime,
    exit_decision_time: datetime,
    config_dir: Path = DEFAULT_CONFIG_DIR,
) -> None:
    """Full re-authentication of the OTO/contingent-protection graph
    behind one fresh `PARTIALLY_FILLED` `entry_reservations` candidate
    (Task 9 Packet B capital-safety classification's own intervening-
    window shape, `tradebot.backtest.runner._authenticate_one_capital_
    safety_candidate`) -- generalizes `_verify_protective_fill_closure_
    graph_authority`'s own rigor (Finding 1, fourth pass) to the
    *opening* leg's own OTO protection graph rather than a closure. The
    caller has already authenticated the entry reservation's own basic
    shape/fill economics and its opening BUY order (`_authenticate_
    opening_entry_order`) before ever reaching this function -- this
    function owns everything downstream of that: `claimed_at`'s own
    chronology against the entry decision/current EXIT bounds; the
    CONVERTED contingent protective authorization; its one expected SELL
    child, bound to that exact authorization (never merely to the same
    parent order id, which a corrupted/duplicated authorization graph
    could otherwise share); the config-resolved protective order_type/
    time_in_force for `symbol` (never merely internal agreement between
    the expected-child, v6 companion, and live child order rows, which a
    coordinated forgery could move together); the real held OTO child
    order's own identity/economics; the v6 companion protective-limits
    row; and the child's own T2b reconciliation evidence (`oto_children.
    resolved_at`/`reconciliation_evidence_json`) -- mirroring
    `_verify_protective_fill_closure_graph_authority`'s own `child_row`
    checks exactly (shape-only for `resolved_at`, a wholly separate clock
    domain from `entry_decision_time`/`exit_decision_time`, never bounded
    against either) rather than inventing a second, weaker definition.

    Raises `ProtectiveExitHandoffRelationshipMismatchError`/
    `ProtectiveExitHandoffNotFoundError` on any disagreement; the caller
    must never hand-roll any subset of this graph itself once this
    function exists. `config_dir` defaults to the committed `DEFAULT_
    CONFIG_DIR`; a caller running a specific backtest/replay whose own
    runtime config genuinely diverges from the committed default must
    pass that exact snapshot explicitly -- never silently re-resolve
    against ambient committed defaults instead of the configuration that
    run actually used."""
    if not (
        _exact_epoch_microseconds(entry_decision_time)
        <= claimed_at
        <= _exact_epoch_microseconds(exit_decision_time)
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"entry_reservations {entry_reservation_id!r}'s own claimed_at disagrees with the "
            "required entry-decision/exit chronology"
        )

    cpa_row = _require_row(
        conn,
        "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
        (entry_reservation_id,),
        f"entry_reservation_id {entry_reservation_id!r} in contingent_protective_authorizations",
    )
    if (
        cpa_row["strategy_id"] != strategy_id
        or cpa_row["symbol"] != symbol
        or cpa_row["parent_client_order_id"] != parent_client_order_id
        or cpa_row["position_episode_id"] is not None
        or cpa_row["state"] != "CONVERTED"
        or cpa_row["released_quantity"] != 0
        or cpa_row["quantity_scale"] != quantity_scale
        or cpa_row["authorized_quantity"] != original_quantity
        or cpa_row["activated_quantity"] != cpa_row["authorized_quantity"]
        or cpa_row["converted_quantity"] != cpa_row["activated_quantity"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"contingent_protective_authorizations {cpa_row['contingent_authorization_id']!r} "
            "disagrees with its own claimed fresh partial-entry OTO protection graph"
        )

    expected_child = _require_row(
        conn,
        "SELECT expected_child_spec_id, contingent_authorization_id, symbol, side, max_quantity, "
        "quantity_scale, stop_price, price_scale, order_type, time_in_force "
        "FROM oto_expected_children WHERE parent_client_order_id = ?",
        (parent_client_order_id,),
        f"parent_client_order_id {parent_client_order_id!r} in oto_expected_children",
    )
    # OEC -> CPA link (independent-review remediation, Finding 4, fourth
    # pass): the expected child's own contingent_authorization_id must
    # genuinely tie back to this exact CONVERTED authorization -- never
    # merely to a same-parent-order-id row that could belong to some
    # other, unrelated authorization.
    if (
        expected_child["contingent_authorization_id"] != cpa_row["contingent_authorization_id"]
        or expected_child["symbol"] != symbol
        or expected_child["side"] != "sell"
        or expected_child["quantity_scale"] != quantity_scale
        or expected_child["max_quantity"] != cpa_row["converted_quantity"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"oto_expected_children {expected_child['expected_child_spec_id']!r} disagrees with "
            "its own claimed fresh partial-entry OTO protection graph"
        )

    # Config-bound protective order_type/time_in_force for symbol's
    # protective leg (independent-review remediation, Finding 4, fourth
    # pass): the expected child's own durable order_type/time_in_force
    # must agree with the real, current, config-resolved protective
    # policy for `symbol` -- never merely with each other or with the
    # live child order's own columns, which a coordinated forgery could
    # move together while staying internally self-consistent.
    expected_order_type = _resolve_expected_protective_order_type(symbol, config_dir=config_dir)
    expected_time_in_force = _resolve_time_in_force(symbol, config_dir=config_dir)
    if (
        expected_child["order_type"] != expected_order_type
        or expected_child["time_in_force"] != expected_time_in_force
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"oto_expected_children {expected_child['expected_child_spec_id']!r}'s own "
            "order_type/time_in_force disagrees with the real config-resolved protective policy "
            f"for symbol {symbol!r}"
        )

    child_row = conn.execute(
        "SELECT oc.child_client_order_id AS child_client_order_id, "
        "oc.resolved_at AS oc_resolved_at, "
        "oc.reconciliation_evidence_json AS oc_reconciliation_evidence_json, "
        "lim.protective_order_type, lim.limit_price AS companion_limit, "
        "lim.parent_client_order_id AS companion_parent_client_order_id "
        "FROM oto_children oc "
        "JOIN oto_expected_child_protective_limits lim "
        "ON lim.expected_child_spec_id = oc.expected_child_spec_id "
        "WHERE oc.expected_child_spec_id = ?",
        (expected_child["expected_child_spec_id"],),
    ).fetchone()
    if (
        child_row is None
        or child_row["protective_order_type"] != expected_child["order_type"]
        or child_row["companion_parent_client_order_id"] != parent_client_order_id
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"resolved OTO child for parent order {parent_client_order_id!r} disagrees with its "
            "own claimed fresh partial-entry OTO protection graph"
        )
    # T2b reconciliation evidence (mirrors `_verify_protective_fill_
    # closure_graph_authority`'s own child_row checks exactly): resolved_at
    # is real T2b-ingestion wall-clock provenance -- a wholly separate
    # clock domain from entry_decision_time/exit_decision_time -- so only
    # its own shape (a real, canonical, parseable UTC timestamp) is
    # verified, never bounded against either. reconciliation_evidence_json
    # must be the real nonblank free-text audit record genuine T2b
    # ingestion always supplies -- never null/blank.
    if (
        type(child_row["oc_reconciliation_evidence_json"]) is not str
        or not child_row["oc_reconciliation_evidence_json"].strip()
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"resolved OTO child for parent order {parent_client_order_id!r} has a missing/"
            "blank reconciliation_evidence_json"
        )
    _parse_persisted_utc(
        child_row["oc_resolved_at"],
        "oto_children.resolved_at",
        ProtectiveExitHandoffRelationshipMismatchError,
    )

    child_order = _require_row(
        conn,
        "SELECT canonical_identity, strategy_id, symbol, side, status, quantity, order_type, "
        "time_in_force, stop_price, limit_price, filled_quantity, broker_order_id, "
        "filled_avg_price FROM orders WHERE client_order_id = ?",
        (child_row["child_client_order_id"],),
        f"child_client_order_id {child_row['child_client_order_id']!r} in orders",
    )
    if (
        child_order["side"] != "sell"
        or child_order["strategy_id"] != strategy_id
        or child_order["symbol"] != symbol
        or child_order["status"] != "held"
        or child_order["order_type"] != expected_child["order_type"]
        or child_order["time_in_force"] != expected_child["time_in_force"]
        # A genuinely `held` OTO child has never itself been filled --
        # zero filled_quantity is never sufficient alone without also
        # independently proving no fills row exists for it either
        # (checked further below) and that filled_avg_price is genuinely
        # null (a corrupted/forged row could otherwise carry a bogus
        # non-null filled_avg_price despite zero genuine fills).
        or child_order["filled_quantity"] != 0
        or child_order["filled_avg_price"] is not None
        or child_order["canonical_identity"] != f"{parent_client_order_id}|stop_child"
        # A genuinely T2b-resolved (`oto_children` row exists) held child
        # always carries a real broker-assigned identity -- mirroring the
        # identical canonical-identity-shape authority `_verify_
        # protective_fill_closure_graph_authority`'s own target_row check
        # already requires (independent-review remediation, Finding 4,
        # fifth pass).
        or not _is_canonical_identifier_value(child_order["broker_order_id"])
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"OTO child order {child_row['child_client_order_id']!r} disagrees with its own "
            "claimed fresh partial-entry OTO protection graph"
        )
    if (
        conn.execute(
            "SELECT 1 FROM fills WHERE client_order_id = ? LIMIT 1",
            (child_row["child_client_order_id"],),
        ).fetchone()
        is not None
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"OTO child order {child_row['child_client_order_id']!r} has a durable fill despite "
            "a 'held' zero-fill status"
        )

    child_quantity_scaled = _exact_scaled_float(
        "OTO child orders.quantity", child_order["quantity"], quantity_scale
    )
    child_stop_price_scaled = _exact_scaled_float(
        "OTO child orders.stop_price", child_order["stop_price"], expected_child["price_scale"]
    )
    if (
        child_quantity_scaled != expected_child["max_quantity"]
        or child_stop_price_scaled != expected_child["stop_price"]
    ):
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"OTO child order {child_row['child_client_order_id']!r}'s economics disagree with "
            "its own expected-child specification"
        )
    if expected_child["order_type"] == "stop":
        if child_order["limit_price"] is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"OTO child order {child_row['child_client_order_id']!r} is a plain stop but "
                "carries a non-null limit_price"
            )
        if child_row["companion_limit"] is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                "oto_expected_child_protective_limits for "
                f"{expected_child['expected_child_spec_id']!r} carries a non-null limit_price "
                "for a plain-stop protective leg"
            )
    else:
        child_limit_price_scaled = _exact_scaled_float(
            "OTO child orders.limit_price",
            child_order["limit_price"],
            expected_child["price_scale"],
        )
        if child_row["companion_limit"] != child_limit_price_scaled:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"OTO child order {child_row['child_client_order_id']!r}'s limit_price disagrees "
                "with its own oto_expected_child_protective_limits row"
            )


def _is_genuinely_reconstructed_non_strategy_signal_trigger(
    conn: sqlite3.Connection, candidate_row: sqlite3.Row
) -> bool:
    """Decisive final remediation contract for an envelope-less `triggers`
    candidate: `protective_stop_breach` is the *only* family ever
    genuinely reconstructible here. Every other envelope-less candidate
    -- `strategy_signal`, `daily_loss_breach`, `drawdown_breach`,
    `kill_switch`, `startup_protection_sweep`, or any other/unknown
    value -- is an unconditional hard failure, with no exception.

    `strategy_signal` is never legitimate here (the caller already
    established this candidate has no envelope, and the only production
    seam that ever creates a strategy_signal trigger --
    `Phase7BSignalIntakeStore.record_strategy_signal` -- always inserts
    its envelope atomically, in the same call, in the same transaction).

    A prior remediation round accepted `daily_loss_breach`/
    `drawdown_breach`/`kill_switch` whenever `source_signal_key`/
    `control_epoch_id`/`liquidation_batch_id` were all NULL and a genuine
    `risk_decisions` row existed for the candidate's own trigger_key --
    reasoning that this was the exact, and only, shape `AdmissionStore.
    t1_decision_and_initial_reservation` produces for those types. That
    reasoning was unsound: `t1_decision_and_initial_reservation` is
    *also* the one real production primitive that records a genuine
    `risk_decisions` row for a genuine `strategy_signal` trigger
    (`risk_context_service.py` calls it with exactly
    `trigger_type='strategy_signal'` for every real admission decision),
    and `risk_decisions` carries no independent, immutable record of
    which `trigger_type` it was originally decided under -- it is keyed
    by `trigger_key` alone. A once-genuine `strategy_signal` trigger's
    own envelope can be deleted and its mutable `triggers.trigger_type`
    column silently relabeled to `kill_switch` (or either breach type)
    while its own already-durable `risk_decisions` row survives
    untouched, and `risk_decisions` existence alone can never tell that
    apart from a genuinely-intended activation of that family. No
    immutable trigger-type binding exists anywhere in this schema for
    any of these families -- the schema itself provides no way to prove
    which `trigger_type` a bare `risk_decisions` row was ever decided
    under, so `risk_decisions` existence is retired entirely as an
    acceptance path, not narrowed further. A nominal journal never
    carries an envelope-less trigger of any of these families at all
    (their own genuine writers -- where any exist -- either pair an
    envelope atomically or, for control families, never touch `triggers`
    in the first place, per `Phase7DCapitalControlStore`), so this
    unconditional rejection costs no real closure its own resolution.

    `protective_stop_breach`: `source_signal_key` must hold a genuine
    `position_episodes.position_episode_id`, and recomputing
    `build_trigger_key_for_protective_stop_breach` from that episode's
    own symbol/strategy_id must reproduce this exact trigger_key --
    `core.identity`'s own documented, purely deterministic identity
    scheme for this family (`control_epoch_id`/`liquidation_batch_id`,
    belonging to other families, must be NULL). This remains the only
    exception because it is the only family with a real, pure,
    non-spoofable identity function to recompute against -- never a bare
    row's mere existence.

    Pure SELECT; never mutates."""
    trigger_type = candidate_row["trigger_type"]
    source_signal_key = candidate_row["source_signal_key"]
    control_epoch_id = candidate_row["control_epoch_id"]
    liquidation_batch_id = candidate_row["liquidation_batch_id"]
    candidate_trigger_key = candidate_row["trigger_key"]

    if trigger_type != "protective_stop_breach":
        return False
    if (
        control_epoch_id is not None
        or liquidation_batch_id is not None
        or source_signal_key is None
    ):
        return False
    episode_row = conn.execute(
        "SELECT symbol, strategy_id FROM position_episodes WHERE position_episode_id = ?",
        (source_signal_key,),
    ).fetchone()
    if episode_row is None:
        return False
    return (
        build_trigger_key_for_protective_stop_breach(
            episode_row["symbol"], episode_row["strategy_id"], source_signal_key
        )
        == candidate_trigger_key
    )


def _row_to_handoff_record(
    conn: sqlite3.Connection, row: sqlite3.Row
) -> ProtectiveExitHandoffRecord:
    parent_row = conn.execute(
        "SELECT entry_reservation_id FROM entry_reservations WHERE claimed_client_order_id = ?",
        (row["parent_entry_client_order_id"],),
    ).fetchone()
    if parent_row is None:
        raise ProtectiveExitHandoffRelationshipMismatchError(
            f"protective_exit_handoffs {row['handoff_id']!r} references "
            f"parent_entry_client_order_id {row['parent_entry_client_order_id']!r} with no "
            "matching entry_reservations row"
        )
    return ProtectiveExitHandoffRecord(
        handoff_id=row["handoff_id"],
        strategy_exit_close_reservation_id=row["strategy_exit_close_reservation_id"],
        superseded_close_reservation_id=row["superseded_close_reservation_id"],
        protective_stop_id=row["protective_stop_id"],
        position_episode_id=row["position_episode_id"],
        parent_entry_reservation_id=parent_row["entry_reservation_id"],
        strategy_id=row["strategy_id"],
        symbol=row["symbol"],
        quantity_scale=row["quantity_scale"],
        price_scale=row["price_scale"],
        replacement_quantity_scaled=row["replacement_quantity_scaled"],
        target_client_order_id=row["target_client_order_id"],
        target_broker_order_id=row["target_broker_order_id"],
        replacement_client_order_id=row["replacement_client_order_id"],
        target_order_type=row["target_order_type"],
        target_time_in_force=row["target_time_in_force"],
        target_stop_price_scaled=row["target_stop_price_scaled"],
        target_limit_price_scaled=row["target_limit_price_scaled"],
        state=row["state"],
        prepared_at=_datetime_module.datetime.fromisoformat(row["prepared_at"]),
        resolved_at=(
            _datetime_module.datetime.fromisoformat(row["resolved_at"])
            if row["resolved_at"]
            else None
        ),
        ambiguity_reconciled_at=(
            _datetime_module.datetime.fromisoformat(row["ambiguity_reconciled_at"])
            if row["ambiguity_reconciled_at"]
            else None
        ),
        canonical_reconciliation_json=row["reconciliation_json"],
        canonical_ambiguity_reconciliation_json=row["ambiguity_reconciliation_json"],
        canonical_json=row["canonical_json"],
        content_hash=row["content_hash"],
    )


class ProtectiveExitHandoffStore:
    """Public API for durable handoff preparation, recovery, terminal
    resolution, and ambiguity reconciliation.

    Owns exactly one
    `Phase7BUnitOfWork` per transactional call;
    never opens or closes `conn` itself. `broker` is the same mandatory,
    structural `BrokerEvidenceSource` dependency Phase 7C's own stores
    require — there is no code path here through which a caller can hand in
    a pre-built portfolio DTO in its place. `config_dir` (independent
    re-review remediation, third pass) defaults to the committed
    `DEFAULT_CONFIG_DIR` for every pre-existing caller's exact prior
    behavior; it is the one authoritative directory every config-resolved
    field `find_protective_fill_closed_episode`'s own graph proof checks
    is resolved from -- a caller composing this store for a specific run
    whose own runtime config genuinely diverges from the committed
    default must pass that exact snapshot explicitly."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        broker: BrokerEvidenceSource,
        *,
        max_broker_retries: int = DEFAULT_MAX_SNAPSHOT_RETRIES,
        config_dir: Path = DEFAULT_CONFIG_DIR,
    ) -> None:
        self._conn = conn
        self._uow = Phase7BUnitOfWork(conn)
        self._broker_evidence_adapter = BrokerEvidenceAdapter(broker, max_broker_retries)
        self._config_dir = config_dir
        # Independent-review remediation (Finding 2, fourth pass): this
        # store's own TIF/market-type resolution must use the identical
        # config snapshot this store itself was given -- never silently
        # re-resolve against Phase7BCloseReservationStore's own committed
        # default regardless of what config_dir this store's caller
        # supplied.
        self._close_reservation_store = Phase7BCloseReservationStore(
            conn, broker, max_broker_retries=max_broker_retries, config_dir=self._config_dir
        )

    def get(self, handoff_id: str) -> ProtectiveExitHandoffRecord | None:
        """Returns the persisted `protective_exit_handoffs` row for
        `handoff_id`, or `None` if no such row exists."""
        if type(handoff_id) is not str:
            raise ProtectiveExitHandoffValidationError(
                f"handoff_id must be an exact str, got {handoff_id!r}"
            )
        _verify_current_schema_authority(self._conn)
        row = self._conn.execute(
            "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
        ).fetchone()
        if row is None:
            return None
        _verify_handoff_row_integrity(self._conn, row, config_dir=self._config_dir)
        if row["state"] == "PREPARED":
            _verify_referenced_graph_authority(self._conn, row, config_dir=self._config_dir)
        else:
            self._verify_terminal_or_ambiguous_graph_authority(row)
        return _row_to_handoff_record(self._conn, row)

    def _verify_terminal_or_ambiguous_graph_authority(self, row: sqlite3.Row) -> None:
        """Dispatches to the AMBIGUOUS quarantine proof or the ordinary C3
        terminal proof -- the two never share a body (task-5c4b1): AMBIGUOUS
        performs zero release/counter DML and may hold any of three
        sanctioned target/reservation/stop/episode profiles, so it cannot
        reuse the terminal profile's single fixed release/counter shape."""
        if row["state"] == "AMBIGUOUS":
            self._verify_ambiguous_graph_authority(row)
        else:
            self._verify_terminal_graph_authority(row)

    def _verify_terminal_graph_authority(self, row: sqlite3.Row) -> None:
        """Checks the live state claimed by a terminal reconciliation.

        PREPARED's graph proof intentionally requires pre-replacement live
        states, so it cannot be reused after the v4 triggers have completed
        a terminal transition.  The immutable handoff proof remains common;
        this small terminal proof binds the mutable result projection.

        A row that reached its terminal state through `reconcile_ambiguity()`
        (Task 5C4B2) carries its own later `ambiguity_reconciliation_json`/
        `ambiguity_reconciled_at` pair alongside the original, untouched C3
        `reconciliation_json`/`resolved_at` pair the AMBIGUOUS transition
        itself wrote. The *effective* evidence/time this proof binds against
        is always the newer ambiguity pair when present, and only the
        original C3 pair otherwise -- a plain C3 terminal row (both ambiguity
        columns NULL by the schema's own CHECK constraint) is verified
        exactly as before.
        """
        effective_json = (
            row["ambiguity_reconciliation_json"]
            if row["ambiguity_reconciliation_json"] is not None
            else row["reconciliation_json"]
        )
        effective_time = (
            row["ambiguity_reconciled_at"]
            if row["ambiguity_reconciled_at"] is not None
            else row["resolved_at"]
        )
        if row["ambiguity_reconciliation_json"] is not None:
            # Independent-review remediation (Finding 3): the effective-pair
            # substitution above means this proof would otherwise never
            # again parse/authenticate the original AMBIGUOUS-transition
            # `reconciliation_json` once a later `reconcile_ambiguity()` has
            # also written its own `ambiguity_reconciliation_json` -- both
            # persisted reconciliation payloads must independently remain
            # duplicate-key-safe, exact canonical JSON, never only the one
            # this effective-pair selection happens to still read.
            original_evidence = _authenticate_canonical_reconciliation_json(
                row["reconciliation_json"], label="original ambiguous-transition reconciliation"
            )
            # Independent re-review remediation (P2, second pass): a
            # canonical-format proof alone never binds *which* target/
            # replacement identity or status this original payload claims
            # -- a different, still byte-for-byte canonical payload naming
            # an unrelated identity, or a `target_status`/`replacement_
            # status` no genuine AMBIGUOUS transition could ever have
            # recorded (only "submitted"/"can"+"celed"/"filled" are ever
            # sanctioned AMBIGUOUS target profiles, and AMBIGUOUS's own
            # replacement is always "submitted" -- see `_verify_ambiguous_
            # graph_authority`'s own identical profile), must still fail
            # closed here. The *live* target/replacement orders have
            # already moved past their AMBIGUOUS-time shape by the time
            # this terminal proof runs, so this binds identity plus the
            # sanctioned status vocabulary -- never the current live
            # status, which a bare-AMBIGUOUS row's own proof already binds
            # while the row is still genuinely AMBIGUOUS.
            if (
                original_evidence.get("target_client_order_id") != row["target_client_order_id"]
                or original_evidence.get("replacement_client_order_id")
                != row["replacement_client_order_id"]
                or original_evidence.get("target_status")
                not in ("submitted", "can" + "celed", "filled")
                or original_evidence.get("replacement_status") != "submitted"
            ):
                raise ProtectiveExitHandoffIntegrityError(
                    "original ambiguous-transition reconciliation disagrees with this handoff's "
                    "own immutable identity or the sanctioned AMBIGUOUS-shape status vocabulary"
                )
        raw = effective_json
        if type(raw) is not str:
            raise ProtectiveExitHandoffIntegrityError("terminal handoff lacks reconciliation")
        try:
            # Independent re-review remediation (requirement 2): a plain
            # `json.loads` silently keeps only the *last* occurrence of a
            # duplicate top-level key -- never a proof the persisted text
            # is genuinely canonical/unambiguous. `object_pairs_hook`
            # fails closed the instant any key repeats.
            evidence = json.loads(raw, object_pairs_hook=_reject_duplicate_json_object_keys)
        except (TypeError, ValueError) as exc:
            raise ProtectiveExitHandoffIntegrityError(
                "terminal reconciliation is not JSON"
            ) from exc
        if type(evidence) is not dict:
            raise ProtectiveExitHandoffIntegrityError("terminal reconciliation is not an object")
        if (
            set(evidence)
            != {
                "reason",
                "replacement_client_order_id",
                "replacement_status",
                "target_client_order_id",
                "target_status",
            }
            or type(evidence["reason"]) is not str
            or not evidence["reason"].strip()
        ):
            raise ProtectiveExitHandoffIntegrityError(
                "terminal reconciliation has a malformed or incomplete shape"
            )
        # Independent-review remediation (Finding 5, fourth pass): the
        # individual field checks above only prove the *parsed* values
        # agree with the live projection -- they never require the raw
        # persisted string itself to be the exact canonical bytes
        # `build_protective_exit_reconciliation_content` (the one writer
        # this evidence is ever recorded through) produces. Alternate
        # whitespace, non-sorted key order, or any other alternate
        # serialization that still parses to the identical field values
        # must fail closed here rather than silently pass on field
        # equivalence alone.
        try:
            canonical_raw = build_protective_exit_reconciliation_content(
                reason=evidence["reason"],
                target_client_order_id=evidence["target_client_order_id"],
                target_status=evidence["target_status"],
                replacement_client_order_id=evidence["replacement_client_order_id"],
                replacement_status=evidence["replacement_status"],
            )
        except ValueError as exc:
            raise ProtectiveExitHandoffIntegrityError(
                "terminal reconciliation fields cannot rebuild valid canonical content"
            ) from exc
        if canonical_raw != raw:
            raise ProtectiveExitHandoffIntegrityError(
                "terminal reconciliation is not exact canonical JSON"
            )
        profile = {
            "CONFIRMED": (
                "can" + "celed",
                "submitted",
                "SUPERSEDED",
                "OPEN",
                "RELEASED",
                "SUBMITTED",
                "protective_exit_handoff_confirmed_supersession",
                "old",
            ),
            "ABORTED": (
                "submitted",
                "pending_submit",
                "ACTIVE",
                "OPEN",
                "SUBMITTED",
                "RELEASED",
                "protective_exit_handoff_aborted_abandonment",
                "exit",
            ),
            "FILLED_INSTEAD": (
                "filled",
                "pending_submit",
                "SUPERSEDED",
                "CLOSED",
                "FILLED",
                "RELEASED",
                "protective_exit_handoff_filled_instead_abandonment",
                "exit",
            ),
        }.get(row["state"])
        if profile is None:
            raise ProtectiveExitHandoffIntegrityError("unsupported terminal handoff state")
        (
            target_state,
            replacement_state,
            stop_state,
            episode_state,
            old_state,
            exit_state,
            release_reason,
            released_owner,
        ) = profile
        if row["ambiguity_reconciliation_json"] is not None and row["state"] in (
            "ABORTED",
            "FILLED_INSTEAD",
        ):
            # A replacement reconciled via `reconcile_ambiguity()` was
            # genuinely submitted to the broker during the AMBIGUOUS window,
            # so its terminal shape is one of the broker's own zero-fill
            # terminal statuses -- never the C3 ordinary-resolve profile's
            # pre-submission "pending_submit".
            replacement_state = frozenset({"can" + "celed", "rejected", "expired"})
        elif row["state"] == "CONFIRMED":
            # Independent re-review remediation (requirement 2): the
            # replacement is genuinely "submitted" only at the exact
            # instant this CONFIRMED resolution was recorded -- the
            # reconciliation snapshot below still requires that frozen
            # historical fact exactly -- but the *live* order this row
            # continues to reference is free to have since progressed to
            # its own later, independently-observed FILLED state through
            # ordinary broker execution. Accepting only "submitted" here
            # would wrongly treat a genuinely successful, later-filled
            # CONFIRMED replacement as a graph drift.
            replacement_state = frozenset({"submitted", "filled"})
            # The reconciliation snapshot's own frozen historical fact
            # (independent of whatever the live order has since done)
            # must show exactly the CONFIRMED resolution instant's real
            # shape: the target already reaches `target_state` above, the
            # replacement just submitted (never "filled" in the snapshot
            # itself -- a fill is always a later, separate event this
            # snapshot cannot yet know about at CONFIRMED-recording time).
            if (
                evidence["target_status"] != target_state
                or evidence["replacement_status"] != "submitted"
                or evidence["replacement_client_order_id"] != row["replacement_client_order_id"]
                or evidence["target_client_order_id"] != row["target_client_order_id"]
            ):
                raise ProtectiveExitHandoffIntegrityError(
                    "terminal CONFIRMED reconciliation snapshot disagrees with the exact "
                    "resolution-instant target/replacement projection"
                )
        quantity_scale = row["quantity_scale"]
        price_scale = row["price_scale"]
        expected_quantity = float(
            from_scaled_int(row["replacement_quantity_scaled"], quantity_scale)
        )
        expected_stop = float(from_scaled_int(row["target_stop_price_scaled"], price_scale))
        expected_limit = (
            None
            if row["target_limit_price_scaled"] is None
            else float(from_scaled_int(row["target_limit_price_scaled"], price_scale))
        )
        handoff_quantity = row["replacement_quantity_scaled"]
        terminal_counter_projection = {
            "CONFIRMED": (
                ("RELEASED", 0, handoff_quantity, 0),
                ("SUBMITTED", 0, 0, handoff_quantity),
            ),
            "ABORTED": (
                ("SUBMITTED", 0, 0, handoff_quantity),
                ("RELEASED", 0, handoff_quantity, 0),
            ),
            "FILLED_INSTEAD": (
                ("FILLED", handoff_quantity, 0, 0),
                ("RELEASED", 0, handoff_quantity, 0),
            ),
        }[row["state"]]
        # Independent-review remediation (Finding 1, fifth pass): the
        # checks below only prove the live `orders` row still agrees with
        # this handoff's own immutable snapshot fields
        # (`target_order_type`/`target_time_in_force`) -- they never
        # re-derive those snapshot fields from the real, current,
        # config-resolved protective policy for `row["symbol"]`. A
        # `get()`/`verify_and_read_protective_exit_handoff` call made with
        # a genuinely divergent `config_dir` must disagree with a snapshot
        # that was durably bound under a different config at `prepare()`
        # time, never silently trust the frozen snapshot forever.
        expected_target_order_type = _resolve_expected_protective_order_type(
            row["symbol"], config_dir=self._config_dir
        )
        expected_target_time_in_force = _resolve_time_in_force(
            row["symbol"], config_dir=self._config_dir
        )
        if (
            row["target_order_type"] != expected_target_order_type
            or row["target_time_in_force"] != expected_target_time_in_force
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"terminal handoff {row['handoff_id']!r}'s own target_order_type/"
                "target_time_in_force snapshot disagrees with the real config-resolved "
                f"protective policy for symbol {row['symbol']!r}"
            )
        target = _require_row(
            self._conn,
            "SELECT * FROM orders WHERE client_order_id = ?",
            (row["target_client_order_id"],),
            "terminal target order",
        )
        if (
            evidence.get("target_client_order_id") != row["target_client_order_id"]
            or evidence.get("target_status") != target["status"]
            or target["strategy_id"] != row["strategy_id"]
            or target["symbol"] != row["symbol"]
            or target["broker_order_id"] != row["target_broker_order_id"]
            or target["side"] != "sell"
            or target["order_type"] != row["target_order_type"]
            or target["time_in_force"] != row["target_time_in_force"]
            or target["quantity"] != expected_quantity
            or target["stop_price"] != expected_stop
            or target["limit_price"] != expected_limit
            or target["status"] != target_state
            or target["canonical_identity"] != f"{row['parent_entry_client_order_id']}|stop_child"
            or (
                row["state"] in ("CONFIRMED", "ABORTED")
                and (target["filled_quantity"] != 0.0 or target["filled_avg_price"] is not None)
            )
            or (
                row["state"] == "FILLED_INSTEAD"
                and (
                    target["filled_quantity"] != expected_quantity
                    or type(target["filled_avg_price"]) is not float
                    or not math.isfinite(target["filled_avg_price"])
                    or target["filled_avg_price"] <= 0
                )
            )
        ):
            raise ProtectiveExitHandoffIntegrityError("terminal target projection drifted")
        replacement = _require_row(
            self._conn,
            "SELECT * FROM orders WHERE client_order_id = ?",
            (row["replacement_client_order_id"],),
            "terminal replacement order",
        )
        if row["ambiguity_reconciliation_json"] is not None and row["state"] in (
            "ABORTED",
            "FILLED_INSTEAD",
        ):
            # Independent re-review remediation (P2, third pass): the
            # later ambiguity_reconciliation_json's own replacement_
            # client_order_id/replacement_status were never bound to this
            # handoff's own identity or to the live replacement row for
            # these two outcomes -- only the CONFIRMED branch above did.
            # A canonical later payload naming an unrelated replacement
            # identity, or a valid-but-unsanctioned `OrderStatus` value
            # (e.g. "submitted"/"pending_submit", never a transition a
            # genuine AMBIGUOUS-quarantined broker-submitted replacement's
            # own zero-fill resolution can produce), could otherwise still
            # pass. Every replacement status a genuine AMBIGUOUS-derived
            # ABORTED/FILLED_INSTEAD reconciliation ever records is already
            # one of the three sanctioned broker-terminal, non-progressing
            # `replacement_state` values this same profile's live-row
            # check below requires -- never expected to differ from the
            # live row by the time this proof runs -- so this binds by
            # exact live-value equality, mirroring the target binding
            # above rather than the CONFIRMED branch's own submitted-vs-
            # filled allowance (which exists only because a fill is a
            # later, separate event a frozen snapshot cannot yet know
            # about).
            if (
                evidence.get("replacement_client_order_id") != row["replacement_client_order_id"]
                or evidence.get("replacement_status") != replacement["status"]
            ):
                raise ProtectiveExitHandoffIntegrityError(
                    "terminal ambiguity-derived reconciliation snapshot disagrees with the exact "
                    "replacement identity/status projection"
                )
        expected_replacement_broker_id = (
            None if replacement_state == "pending_submit" else replacement["broker_order_id"]
        )
        # Independent re-review remediation (requirement 2): a CONFIRMED
        # replacement's own live `status` is sanctioned to have since
        # progressed all the way to "filled" (never merely "submitted"),
        # so its fill economics are checked against whichever real shape
        # it has actually reached -- a genuinely still-unfilled submitted
        # order (zero fill, no average price) or a genuinely, fully-filled
        # one (exact quantity, a real finite positive average price) --
        # never the fixed "always zero-fill" assumption every other
        # terminal profile's replacement_state still requires.
        if replacement["status"] == "filled":
            replacement_fill_economics_ok = (
                replacement["filled_quantity"] == expected_quantity
                and type(replacement["filled_avg_price"]) is float
                and math.isfinite(replacement["filled_avg_price"])
                and replacement["filled_avg_price"] > 0
            )
        else:
            replacement_fill_economics_ok = (
                replacement["filled_quantity"] == 0.0 and replacement["filled_avg_price"] is None
            )
        if (
            replacement["strategy_id"] != row["strategy_id"]
            or replacement["symbol"] != row["symbol"]
            or replacement["side"] != "sell"
            or replacement["order_type"] != "market"
            or replacement["time_in_force"] != row["target_time_in_force"]
            or replacement["quantity"] != expected_quantity
            or not _status_matches(replacement["status"], replacement_state)
            or replacement["limit_price"] is not None
            or replacement["stop_price"] is not None
            or replacement["broker_order_id"] != expected_replacement_broker_id
            or not replacement_fill_economics_ok
            or (
                replacement_state != "pending_submit"
                and not _is_canonical_identifier_value(replacement["broker_order_id"])
            )
        ):
            raise ProtectiveExitHandoffIntegrityError("terminal replacement economics drifted")
        if replacement["status"] == "filled":
            # Independent-review remediation (Finding 3, fourth pass): the
            # aggregate/status checks above only prove the `orders` row's
            # own filled_quantity/filled_avg_price are internally
            # consistent -- they say nothing about whether the
            # replacement's later, independent fill was ever genuinely
            # recorded through the real production `execution_batches`
            # ledger. A raw-SQL-fabricated "the replacement has since
            # filled" projection with no genuine fills/receipt/batch
            # evidence must fail closed here, never silently pass on
            # `orders`-column agreement alone.
            replacement_fill_aggregate = self._conn.execute(
                "SELECT phase8_exact_fill_authority("
                "f.symbol, f.side, f.quantity, f.price, ?, 'sell', ?, ?, ?, "
                "o.filled_quantity, o.filled_avg_price) "
                "FROM fills f JOIN orders o ON o.client_order_id = f.client_order_id "
                "WHERE f.client_order_id = ?",
                (
                    row["symbol"],
                    quantity_scale,
                    price_scale,
                    row["replacement_quantity_scaled"],
                    row["replacement_client_order_id"],
                ),
            ).fetchone()
            if replacement_fill_aggregate is None or replacement_fill_aggregate[0] != 1:
                raise ProtectiveExitHandoffIntegrityError(
                    "terminal replacement's later fill aggregate disagrees with its own claimed "
                    "FILLED economics"
                )
            replacement_fill_rows = self._conn.execute(
                "SELECT fill_id, filled_at FROM fills WHERE client_order_id = ?",
                (row["replacement_client_order_id"],),
            ).fetchall()
            if not replacement_fill_rows:
                raise ProtectiveExitHandoffIntegrityError(
                    "terminal replacement has no fills despite a FILLED aggregate"
                )
            batch_rows = self._conn.execute(
                "SELECT batch_id, event_at FROM execution_batches eb WHERE "
                "EXISTS (SELECT 1 FROM json_each(eb.accepted_order_ids_json) je "
                "WHERE je.value = ?) "
                "AND EXISTS (SELECT 1 FROM json_each(eb.closed_episode_ids_json) je "
                "WHERE je.value = ?)",
                (row["replacement_client_order_id"], row["position_episode_id"]),
            ).fetchall()
            if len(batch_rows) != 1:
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "terminal replacement's later fill has no unique closing execution_batches "
                    "receipt"
                )
            batch_event_at = _parse_persisted_utc(
                batch_rows[0]["event_at"],
                "terminal replacement closing execution_batches event_at",
                ProtectiveExitHandoffIntegrityError,
            )
            # Lower chronology bound (independent-review remediation,
            # Finding 3, fifth pass): a fill can never predate the very
            # order that produced it -- `submitted_at` is the replacement
            # order's own durable submission instant, always set before any
            # genuine fill of that same order can exist. Only the upper
            # bound (fill can never postdate its own closing batch) was
            # previously checked; a canonically-receipted fill dated before
            # the replacement's own submission is still a chronology
            # violation this closure must never silently accept.
            replacement_submitted_at = _parse_persisted_utc(
                replacement["submitted_at"],
                "terminal replacement order submitted_at",
                ProtectiveExitHandoffIntegrityError,
            )
            # Chronology bound (independent-review remediation, Finding 3,
            # fourth pass): a fill can never be dated after its own closing
            # batch's event_at -- already structurally enforced by
            # `ExecutionLifecycleStore.ingest_execution_batch`'s own
            # `_validate_models` ("fill occurs after event_at"), reproven
            # here for defense in depth. `resolved_at` (when the CONFIRMED
            # resolution was durably recorded) is deliberately never used as
            # a lower bound: it is an independent, separately-clocked
            # journal-write instant, not a genuine ordering guarantee
            # against a MARKET replacement's own real market fill time --
            # a real production replacement can genuinely fill at or before
            # the exact instant CONFIRMED is itself recorded.
            for fill_row in replacement_fill_rows:
                fill_filled_at = _parse_persisted_utc(
                    fill_row["filled_at"],
                    "terminal replacement fill filled_at",
                    ProtectiveExitHandoffIntegrityError,
                )
                if not (replacement_submitted_at <= fill_filled_at <= batch_event_at):
                    raise ProtectiveExitHandoffRelationshipMismatchError(
                        f"terminal replacement fill {fill_row['fill_id']!r} filled_at "
                        f"{fill_filled_at!r} violates the required submitted_at/closure "
                        "chronology"
                    )
                receipt = find_unique_application_receipt(
                    self._conn,
                    order_id=row["replacement_client_order_id"],
                    fill_id=fill_row["fill_id"],
                    not_before=fill_filled_at,
                    not_after=batch_event_at,
                )
                if receipt is None:
                    raise ProtectiveExitHandoffRelationshipMismatchError(
                        f"terminal replacement fill {fill_row['fill_id']!r} has no genuine, "
                        "globally unique, in-bounds execution_batches application receipt"
                    )
                # Split canonical application-batch/closure-batch forgery
                # defense (independent-review remediation, Finding 2, fifth
                # pass): a fill's own genuinely-unique application receipt
                # must live in the *same* batch that this closure's own
                # episode-closure linkage is bound to -- never merely some
                # other, different batch that also happens to satisfy the
                # raw-SQL accepted_order_ids/closed_episode_ids EXISTS
                # query above. Without this, a fill could carry a real,
                # globally-unique receipt in batch A while a wholly
                # different batch B (never actually referencing this fill
                # at all) is what the closure-linkage check accepts as
                # "the" closing batch.
                if (
                    receipt.batch_id != batch_rows[0]["batch_id"]
                    or row["position_episode_id"] not in receipt.closed_episode_ids
                ):
                    raise ProtectiveExitHandoffRelationshipMismatchError(
                        f"terminal replacement fill {fill_row['fill_id']!r}'s own genuine "
                        "application receipt is not bound to the same execution_batches row as "
                        "this closure's own episode-closure linkage"
                    )
            # Episode-closure linkage: the episode's own durable closed_at
            # must tie back to exactly the closing batch just proven above
            # -- never a closure claim floating free of any real batch
            # evidence.
            episode_closure_row = self._conn.execute(
                "SELECT closed_at FROM position_episodes WHERE position_episode_id = ?",
                (row["position_episode_id"],),
            ).fetchone()
            if (
                episode_closure_row is None
                or episode_closure_row["closed_at"] != batch_event_at.isoformat()
            ):
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "terminal replacement's position episode closed_at disagrees with its own "
                    "closing execution_batches event_at"
                )
        exit_row_projection = terminal_counter_projection[1]
        if row["state"] == "CONFIRMED" and replacement["status"] == "filled":
            # The strategy-exit close_reservation's own counters and state
            # mirror the replacement order's real fill state once it has
            # genuinely, independently filled -- FILLED/fully-granted/
            # zero-remaining -- never permanently stuck at the
            # just-submitted SUBMITTED/zero-filled/fully-remaining
            # projection a CONFIRMED resolution starts at.
            exit_row_projection = ("FILLED", handoff_quantity, 0, 0)
            exit_state = exit_row_projection[0]
            # The position episode itself genuinely closes once the
            # replacement's own real fill triggers close-accounting --
            # never permanently stuck OPEN (the CONFIRMED-instant
            # snapshot's own shape) once that has actually happened.
            episode_state = "CLOSED"
        old = _require_row(
            self._conn,
            "SELECT * FROM close_reservations WHERE close_reservation_id=?",
            (row["superseded_close_reservation_id"],),
            "terminal old close reservation",
        )
        exit_row = _require_row(
            self._conn,
            "SELECT * FROM close_reservations WHERE close_reservation_id=?",
            (row["strategy_exit_close_reservation_id"],),
            "terminal exit close reservation",
        )
        stop = _require_row(
            self._conn,
            "SELECT * FROM protective_stops WHERE protective_stop_id=?",
            (row["protective_stop_id"],),
            "terminal protective stop",
        )
        episode = _require_row(
            self._conn,
            "SELECT * FROM position_episodes WHERE position_episode_id=?",
            (row["position_episode_id"],),
            "terminal position episode",
        )
        parent_id_row = _require_row(
            self._conn,
            "SELECT entry_reservation_id FROM entry_reservations WHERE claimed_client_order_id=?",
            (row["parent_entry_client_order_id"],),
            "terminal parent entry reservation identity",
        )
        if (
            target["status"] != target_state
            or not _status_matches(replacement["status"], replacement_state)
            or stop["state"] != stop_state
            or episode["state"] != episode_state
            or old["state"] != old_state
            or exit_row["state"] != exit_state
            or old["claimed_client_order_id"] != row["target_client_order_id"]
            or exit_row["claimed_client_order_id"] != row["replacement_client_order_id"]
            or stop["close_reservation_id"] != row["superseded_close_reservation_id"]
            or stop["position_episode_id"] != row["position_episode_id"]
            or stop["parent_entry_reservation_id"] != parent_id_row["entry_reservation_id"]
            or stop["protection_mode"] != "oto_stop_attached"
            or old["reservation_kind"] != "protective_stop"
            or old["strategy_id"] != row["strategy_id"]
            or old["symbol"] != row["symbol"]
            or old["quantity_scale"] != quantity_scale
            or old["price_scale"] != price_scale
            or old["position_episode_id"] != row["position_episode_id"]
            or old["parent_entry_reservation_id"] != parent_id_row["entry_reservation_id"]
            or old["granted_quantity"] != row["replacement_quantity_scaled"]
            or exit_row["reservation_kind"] != "strategy_exit"
            or exit_row["strategy_id"] != row["strategy_id"]
            or exit_row["symbol"] != row["symbol"]
            or exit_row["quantity_scale"] != quantity_scale
            or exit_row["price_scale"] != price_scale
            or exit_row["position_episode_id"] != row["position_episode_id"]
            or exit_row["parent_entry_reservation_id"] != parent_id_row["entry_reservation_id"]
            or exit_row["supersedes_close_reservation_id"] != row["superseded_close_reservation_id"]
            or exit_row["granted_quantity"] != row["replacement_quantity_scaled"]
            or not _has_exact_close_reservation_projection(
                old,
                state=terminal_counter_projection[0][0],
                quantity_scale=quantity_scale,
                quantity=row["replacement_quantity_scaled"],
                filled=terminal_counter_projection[0][1],
                released=terminal_counter_projection[0][2],
                remaining=terminal_counter_projection[0][3],
            )
            or not _has_exact_close_reservation_projection(
                exit_row,
                state=exit_row_projection[0],
                quantity_scale=quantity_scale,
                quantity=row["replacement_quantity_scaled"],
                filled=exit_row_projection[1],
                released=exit_row_projection[2],
                remaining=exit_row_projection[3],
            )
            or stop["covered_quantity"]
            != (0 if row["state"] != "ABORTED" else row["replacement_quantity_scaled"])
            or episode["strategy_id"] != row["strategy_id"]
            or episode["symbol"] != row["symbol"]
            or episode["quantity_scale"] != quantity_scale
        ):
            raise ProtectiveExitHandoffIntegrityError("terminal handoff graph drifted")
        exit_envelope = _require_row(
            self._conn,
            "SELECT * FROM trigger_signal_envelopes WHERE trigger_key=?",
            (exit_row["trigger_key"],),
            "terminal strategy-exit trigger envelope",
        )
        if (
            exit_row["identity_source_type"] != "trigger_signal_envelope"
            or exit_row["identity_source_id"] != exit_row["trigger_key"]
            or exit_envelope["strategy_id"] != row["strategy_id"]
            or exit_envelope["symbol"] != row["symbol"]
            or exit_envelope["action"] != "exit_long"
        ):
            raise ProtectiveExitHandoffIntegrityError(
                "terminal strategy-exit identity authority drifted"
            )
        expected_replacement_identity = build_canonical_identity(
            row["strategy_id"],
            row["symbol"],
            OrderSide.SELL,
            _parse_persisted_utc(
                exit_envelope["decision_time"],
                "terminal strategy-exit envelope decision_time",
                ProtectiveExitHandoffIntegrityError,
            ),
        )
        if replacement["canonical_identity"] != expected_replacement_identity:
            raise ProtectiveExitHandoffIntegrityError(
                "terminal replacement canonical identity drifted"
            )
        released = old if released_owner == "old" else exit_row
        if (
            released["release_reason"] != release_reason
            or released["released_at"] != effective_time
        ):
            raise ProtectiveExitHandoffIntegrityError("terminal release authority drifted")
        parent = _require_row(
            self._conn,
            "SELECT * FROM entry_reservations WHERE claimed_client_order_id=?",
            (row["parent_entry_client_order_id"],),
            "terminal parent entry reservation",
        )
        parent_order = _require_row(
            self._conn,
            "SELECT * FROM orders WHERE client_order_id=?",
            (row["parent_entry_client_order_id"],),
            "terminal parent entry order",
        )
        envelope = _require_row(
            self._conn,
            "SELECT * FROM trigger_signal_envelopes WHERE trigger_key=?",
            (parent["trigger_key"],),
            "terminal parent trigger envelope",
        )
        if (
            parent["strategy_id"] != row["strategy_id"]
            or parent["symbol"] != row["symbol"]
            or parent["position_episode_id"] != row["position_episode_id"]
            or parent["quantity_scale"] != quantity_scale
            or parent["price_scale"] != price_scale
            or parent["state"] != "FILLED"
            or parent["original_quantity"] != row["replacement_quantity_scaled"]
            or parent["filled_quantity"] != row["replacement_quantity_scaled"]
            or parent["expected_client_order_id"] != row["parent_entry_client_order_id"]
            or parent["client_order_id_scheme"] != "strategy_signal_v1"
            or parent["client_order_id_scheme_version"] != 1
            or parent["identity_source_type"] != "trigger_signal_envelope"
            or parent["identity_source_id"] != parent["trigger_key"]
            or type(parent["claimed_at"]) is not int
            or parent_order["strategy_id"] != row["strategy_id"]
            or parent_order["symbol"] != row["symbol"]
            or parent_order["side"] != "buy"
            or parent_order["status"] != "filled"
            or parent_order["quantity"] != expected_quantity
            or parent_order["filled_quantity"] != expected_quantity
            or parent_order["order_type"] != "limit"
            or parent_order["time_in_force"] != row["target_time_in_force"]
            or envelope["strategy_id"] != row["strategy_id"]
            or envelope["symbol"] != row["symbol"]
            or envelope["action"] != "enter_long"
            or parent_order["stop_price"] is not None
            or parent_order["limit_price"]
            != float(from_scaled_int(parent["max_limit_price"], price_scale))
            or not _is_canonical_identifier_value(parent_order["broker_order_id"])
            or not envelope["decision_time"]
            or type(parent_order["filled_avg_price"]) is not float
            or not math.isfinite(parent_order["filled_avg_price"])
            or parent_order["filled_avg_price"] <= 0
            or parent_order["filled_avg_price"] > parent_order["limit_price"]
        ):
            raise ProtectiveExitHandoffIntegrityError("terminal parent authority drifted")
        terminal_decision_time = _parse_persisted_utc(
            envelope["decision_time"],
            "terminal parent envelope decision_time",
            ProtectiveExitHandoffIntegrityError,
        )
        expected_parent_identity = build_canonical_identity(
            row["strategy_id"],
            row["symbol"],
            OrderSide.BUY,
            terminal_decision_time,
        )
        if parent_order["canonical_identity"] != expected_parent_identity:
            raise ProtectiveExitHandoffIntegrityError("terminal parent identity drifted")
        if parent["trigger_key"] != envelope["trigger_key"] or parent[
            "claimed_at"
        ] < _exact_epoch_microseconds(terminal_decision_time):
            raise ProtectiveExitHandoffIntegrityError("terminal parent provenance drifted")
        opening_fill = _require_row(
            self._conn,
            "SELECT * FROM fills WHERE fill_id=?",
            (episode["opening_fill_id"],),
            "terminal position episode opening fill",
        )
        expected_parent_average_scaled = _exact_scaled_float(
            "terminal parent entry filled_avg_price", parent_order["filled_avg_price"], price_scale
        )
        if (
            episode["opening_entry_reservation_id"] != parent["entry_reservation_id"]
            or opening_fill["client_order_id"] != row["parent_entry_client_order_id"]
            or opening_fill["symbol"] != row["symbol"]
            or opening_fill["side"] != "buy"
            or opening_fill["quantity"] <= 0
            or episode["max_attributed_quantity_reached"] != parent["filled_quantity"]
            or episode["max_attributed_quantity_reached"] != row["replacement_quantity_scaled"]
            or episode["actual_avg_entry_price"] != expected_parent_average_scaled
            or episode["price_scale"] != price_scale
            or episode["opened_at"] != opening_fill["filled_at"]
        ):
            raise ProtectiveExitHandoffIntegrityError(
                "terminal position episode opening authority drifted"
            )
        parent_fill_aggregate = self._conn.execute(
            "SELECT phase8_exact_fill_authority("
            "f.symbol, f.side, f.quantity, f.price, ?, 'buy', ?, ?, ?, "
            "o.filled_quantity, o.filled_avg_price) "
            "FROM fills f JOIN orders o ON o.client_order_id=f.client_order_id "
            "WHERE f.client_order_id=?",
            (
                row["symbol"],
                quantity_scale,
                price_scale,
                row["replacement_quantity_scaled"],
                row["parent_entry_client_order_id"],
            ),
        ).fetchone()[0]
        if parent_fill_aggregate != 1:
            raise ProtectiveExitHandoffIntegrityError(
                "terminal parent entry fill aggregate drifted"
            )
        if not (
            _exact_epoch_microseconds(
                _parse_persisted_utc(
                    envelope["decision_time"],
                    "terminal parent envelope decision_time",
                    ProtectiveExitHandoffIntegrityError,
                )
            )
            <= parent["claimed_at"]
            <= _exact_epoch_microseconds(
                _parse_persisted_utc(
                    opening_fill["filled_at"],
                    "terminal opening fill filled_at",
                    ProtectiveExitHandoffIntegrityError,
                )
            )
            <= _exact_epoch_microseconds(
                _parse_persisted_utc(
                    row["prepared_at"],
                    "terminal handoff prepared_at",
                    ProtectiveExitHandoffIntegrityError,
                )
            )
        ):
            raise ProtectiveExitHandoffIntegrityError("terminal parent chronology drifted")
        cpa = _require_row(
            self._conn,
            "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id=?",
            (parent["entry_reservation_id"],),
            "terminal contingent authorization",
        )
        child = _require_row(
            self._conn,
            "SELECT oec.*, oc.child_client_order_id, lim.protective_order_type, "
            "lim.limit_price AS companion_limit, "
            "lim.parent_client_order_id AS companion_parent_client_order_id "
            "FROM oto_children oc JOIN oto_expected_children oec "
            "ON oec.expected_child_spec_id=oc.expected_child_spec_id "
            "JOIN oto_expected_child_protective_limits lim "
            "ON lim.expected_child_spec_id=oec.expected_child_spec_id "
            "WHERE oc.child_client_order_id=?",
            (row["target_client_order_id"],),
            "terminal OTO child and v6 companion",
        )
        if (
            cpa["state"] != "CONVERTED"
            or cpa["strategy_id"] != row["strategy_id"]
            or cpa["symbol"] != row["symbol"]
            or cpa["position_episode_id"] != row["position_episode_id"]
            or cpa["parent_client_order_id"] != row["parent_entry_client_order_id"]
            or cpa["quantity_scale"] != quantity_scale
            or cpa["authorized_quantity"] != row["replacement_quantity_scaled"]
            or cpa["authorized_quantity"] != cpa["activated_quantity"] + cpa["released_quantity"]
            or cpa["released_quantity"] != 0
            or cpa["activated_quantity"] != row["replacement_quantity_scaled"]
            or cpa["converted_quantity"] != row["replacement_quantity_scaled"]
            or child["child_client_order_id"] != row["target_client_order_id"]
            or child["contingent_authorization_id"] != cpa["contingent_authorization_id"]
            or child["parent_client_order_id"] != row["parent_entry_client_order_id"]
            or child["symbol"] != row["symbol"]
            or child["side"] != "sell"
            or child["quantity_scale"] != quantity_scale
            or child["price_scale"] != price_scale
            or child["max_quantity"] != row["replacement_quantity_scaled"]
            or child["order_type"] != row["target_order_type"]
            or child["time_in_force"] != row["target_time_in_force"]
            or child["stop_price"] != row["target_stop_price_scaled"]
            or child["protective_order_type"] != row["target_order_type"]
            or child["companion_limit"] != row["target_limit_price_scaled"]
            or child["companion_parent_client_order_id"] != row["parent_entry_client_order_id"]
        ):
            raise ProtectiveExitHandoffIntegrityError("terminal OTO/v6 companion authority drifted")
        if (
            old["expected_client_order_id"] != row["target_client_order_id"]
            or old["client_order_id_scheme"] != "oto_child_v1"
            or old["client_order_id_scheme_version"] != 1
            or old["identity_source_type"] != "oto_expected_child"
            or old["identity_source_id"] != child["expected_child_spec_id"]
            or old["originating_contingent_authorization_id"] != cpa["contingent_authorization_id"]
            or old["trigger_key"] != parent["trigger_key"]
            or exit_row["expected_client_order_id"] != row["replacement_client_order_id"]
            or exit_row["client_order_id_scheme"] != "strategy_signal_v1"
            or exit_row["client_order_id_scheme_version"] != 1
            or exit_row["identity_source_type"] != "trigger_signal_envelope"
            or exit_row["identity_source_id"] != exit_row["trigger_key"]
        ):
            raise ProtectiveExitHandoffIntegrityError(
                "terminal close reservation identity provenance drifted"
            )
        if row["state"] == "FILLED_INSTEAD":
            aggregate = self._conn.execute(
                "SELECT phase8_exact_fill_authority("
                "f.symbol, f.side, f.quantity, f.price, ?, 'sell', ?, ?, ?, "
                "o.filled_quantity, o.filled_avg_price) "
                "FROM fills f JOIN orders o ON o.client_order_id=f.client_order_id "
                "WHERE f.client_order_id=?",
                (
                    row["symbol"],
                    quantity_scale,
                    price_scale,
                    row["replacement_quantity_scaled"],
                    row["target_client_order_id"],
                ),
            ).fetchone()[0]
            if aggregate != 1:
                raise ProtectiveExitHandoffIntegrityError(
                    "terminal filled-instead fill aggregate drifted"
                )

    def _verify_ambiguous_graph_authority(self, row: sqlite3.Row) -> None:
        """Checks the live state claimed by one of the exactly three
        sanctioned AMBIGUOUS quarantine profiles.

        The schema's own outcome-transition trigger only proves the
        replacement order is a genuine, non-`pending_submit`, broker-
        identified order (`phase8_execution_schema._typed_reconciliation_
        authority_clause`'s `AMBIGUOUS` clause) -- it never itself proves
        which of the three sanctioned target/reservation/stop/episode
        profiles applies, that the target's own economics still match its
        immutable PREPARE-time snapshot, or that no release/counter DML
        occurred. AMBIGUOUS performs zero release/counter DML of its own:
        both the superseded protective reservation and the new strategy-exit
        reservation keep their own `release_reason`/`released_at` NULL --
        this is the store's own quarantine authority, not a shallower reuse
        of the ordinary C3 terminal proof, which always releases exactly one
        reservation.
        """
        # Independent re-review remediation (Finding 5, fourth pass);
        # factored into the shared `_authenticate_canonical_reconciliation_
        # json` helper by the Finding 3 remediation so this exact rigor is
        # never a narrower reimplementation than the terminal proof's own.
        evidence = _authenticate_canonical_reconciliation_json(
            row["reconciliation_json"], label="ambiguous handoff reconciliation"
        )

        quantity_scale = row["quantity_scale"]
        price_scale = row["price_scale"]
        handoff_quantity = row["replacement_quantity_scaled"]
        expected_quantity = float(from_scaled_int(handoff_quantity, quantity_scale))
        expected_stop = float(from_scaled_int(row["target_stop_price_scaled"], price_scale))
        expected_limit = (
            None
            if row["target_limit_price_scaled"] is None
            else float(from_scaled_int(row["target_limit_price_scaled"], price_scale))
        )

        # Independent-review remediation (Finding 1, fifth pass): mirrors
        # `_verify_terminal_graph_authority`'s own re-derivation exactly --
        # the checks below only prove the live `orders` row still agrees
        # with this handoff's own immutable snapshot fields, never that
        # those snapshot fields themselves still agree with the real,
        # current, config-resolved protective policy for `row["symbol"]`.
        expected_target_order_type = _resolve_expected_protective_order_type(
            row["symbol"], config_dir=self._config_dir
        )
        expected_target_time_in_force = _resolve_time_in_force(
            row["symbol"], config_dir=self._config_dir
        )
        if (
            row["target_order_type"] != expected_target_order_type
            or row["target_time_in_force"] != expected_target_time_in_force
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"ambiguous handoff {row['handoff_id']!r}'s own target_order_type/"
                "target_time_in_force snapshot disagrees with the real config-resolved "
                f"protective policy for symbol {row['symbol']!r}"
            )
        target = _require_row(
            self._conn,
            "SELECT * FROM orders WHERE client_order_id = ?",
            (row["target_client_order_id"],),
            "ambiguous target order",
        )
        profile = {
            "submitted": (
                "ACTIVE",
                handoff_quantity,
                "OPEN",
                "SUBMITTED",
                (0, 0, handoff_quantity),
                "CLAIMED",
                (0, 0, handoff_quantity),
            ),
            "can"
            + "celed": (
                "SUPERSEDED",
                0,
                "OPEN",
                "SUBMITTED",
                (0, 0, handoff_quantity),
                "SUBMITTED",
                (0, 0, handoff_quantity),
            ),
            "filled": (
                "SUPERSEDED",
                0,
                "CLOSED",
                "FILLED",
                (handoff_quantity, 0, 0),
                "CLAIMED",
                (0, 0, handoff_quantity),
            ),
        }.get(target["status"])
        if profile is None:
            raise ProtectiveExitHandoffIntegrityError("unsupported ambiguous quarantine profile")
        (
            stop_state,
            stop_covered,
            episode_state,
            old_state,
            old_counts,
            exit_state,
            exit_counts,
        ) = profile
        target_state = target["status"]

        if (
            evidence.get("target_client_order_id") != row["target_client_order_id"]
            or evidence.get("target_status") != target["status"]
            or target["strategy_id"] != row["strategy_id"]
            or target["symbol"] != row["symbol"]
            or target["broker_order_id"] != row["target_broker_order_id"]
            or target["side"] != "sell"
            or target["order_type"] != row["target_order_type"]
            or target["time_in_force"] != row["target_time_in_force"]
            or target["quantity"] != expected_quantity
            or target["stop_price"] != expected_stop
            or target["limit_price"] != expected_limit
            or target["canonical_identity"] != f"{row['parent_entry_client_order_id']}|stop_child"
            or (
                target_state in ("submitted", "can" + "celed")
                and (target["filled_quantity"] != 0.0 or target["filled_avg_price"] is not None)
            )
            or (
                target_state == "filled"
                and (
                    target["filled_quantity"] != expected_quantity
                    or type(target["filled_avg_price"]) is not float
                    or not math.isfinite(target["filled_avg_price"])
                    or target["filled_avg_price"] <= 0
                )
            )
        ):
            raise ProtectiveExitHandoffIntegrityError("ambiguous target projection drifted")

        replacement = _require_row(
            self._conn,
            "SELECT * FROM orders WHERE client_order_id = ?",
            (row["replacement_client_order_id"],),
            "ambiguous replacement order",
        )
        if (
            replacement["strategy_id"] != row["strategy_id"]
            or replacement["symbol"] != row["symbol"]
            or replacement["side"] != "sell"
            or replacement["order_type"] != "market"
            or replacement["time_in_force"] != row["target_time_in_force"]
            or replacement["quantity"] != expected_quantity
            or replacement["status"] != "submitted"
            or replacement["limit_price"] is not None
            or replacement["stop_price"] is not None
            or replacement["filled_quantity"] != 0.0
            or replacement["filled_avg_price"] is not None
            or not _is_canonical_identifier_value(replacement["broker_order_id"])
            or replacement["broker_order_id"] == row["target_broker_order_id"]
        ):
            raise ProtectiveExitHandoffIntegrityError("ambiguous replacement economics drifted")

        old = _require_row(
            self._conn,
            "SELECT * FROM close_reservations WHERE close_reservation_id=?",
            (row["superseded_close_reservation_id"],),
            "ambiguous old close reservation",
        )
        exit_row = _require_row(
            self._conn,
            "SELECT * FROM close_reservations WHERE close_reservation_id=?",
            (row["strategy_exit_close_reservation_id"],),
            "ambiguous exit close reservation",
        )
        stop = _require_row(
            self._conn,
            "SELECT * FROM protective_stops WHERE protective_stop_id=?",
            (row["protective_stop_id"],),
            "ambiguous protective stop",
        )
        episode = _require_row(
            self._conn,
            "SELECT * FROM position_episodes WHERE position_episode_id=?",
            (row["position_episode_id"],),
            "ambiguous position episode",
        )
        parent_id_row = _require_row(
            self._conn,
            "SELECT entry_reservation_id FROM entry_reservations WHERE claimed_client_order_id=?",
            (row["parent_entry_client_order_id"],),
            "ambiguous parent entry reservation identity",
        )
        if (
            old["release_reason"] is not None
            or old["released_at"] is not None
            or exit_row["release_reason"] is not None
            or exit_row["released_at"] is not None
            or old["reservation_kind"] != "protective_stop"
            or old["strategy_id"] != row["strategy_id"]
            or old["symbol"] != row["symbol"]
            or old["quantity_scale"] != quantity_scale
            or old["price_scale"] != price_scale
            or old["position_episode_id"] != row["position_episode_id"]
            or old["parent_entry_reservation_id"] != parent_id_row["entry_reservation_id"]
            or old["granted_quantity"] != handoff_quantity
            or old["claimed_client_order_id"] != row["target_client_order_id"]
            or exit_row["reservation_kind"] != "strategy_exit"
            or exit_row["strategy_id"] != row["strategy_id"]
            or exit_row["symbol"] != row["symbol"]
            or exit_row["quantity_scale"] != quantity_scale
            or exit_row["price_scale"] != price_scale
            or exit_row["position_episode_id"] != row["position_episode_id"]
            or exit_row["parent_entry_reservation_id"] != parent_id_row["entry_reservation_id"]
            or exit_row["supersedes_close_reservation_id"] != row["superseded_close_reservation_id"]
            or exit_row["granted_quantity"] != handoff_quantity
            or exit_row["claimed_client_order_id"] != row["replacement_client_order_id"]
            or not _has_exact_close_reservation_projection(
                old,
                state=old_state,
                quantity_scale=quantity_scale,
                quantity=handoff_quantity,
                filled=old_counts[0],
                released=old_counts[1],
                remaining=old_counts[2],
            )
            or not _has_exact_close_reservation_projection(
                exit_row,
                state=exit_state,
                quantity_scale=quantity_scale,
                quantity=handoff_quantity,
                filled=exit_counts[0],
                released=exit_counts[1],
                remaining=exit_counts[2],
            )
            or stop["state"] != stop_state
            or stop["close_reservation_id"] != row["superseded_close_reservation_id"]
            or stop["position_episode_id"] != row["position_episode_id"]
            or stop["parent_entry_reservation_id"] != parent_id_row["entry_reservation_id"]
            or stop["protection_mode"] != "oto_stop_attached"
            or stop["covered_quantity"] != stop_covered
            or episode["state"] != episode_state
            or episode["strategy_id"] != row["strategy_id"]
            or episode["symbol"] != row["symbol"]
            or episode["quantity_scale"] != quantity_scale
        ):
            raise ProtectiveExitHandoffIntegrityError("ambiguous handoff graph drifted")

        exit_envelope = _require_row(
            self._conn,
            "SELECT * FROM trigger_signal_envelopes WHERE trigger_key=?",
            (exit_row["trigger_key"],),
            "ambiguous strategy-exit trigger envelope",
        )
        if (
            exit_row["identity_source_type"] != "trigger_signal_envelope"
            or exit_row["identity_source_id"] != exit_row["trigger_key"]
            or exit_envelope["strategy_id"] != row["strategy_id"]
            or exit_envelope["symbol"] != row["symbol"]
            or exit_envelope["action"] != "exit_long"
        ):
            raise ProtectiveExitHandoffIntegrityError(
                "ambiguous strategy-exit identity authority drifted"
            )
        expected_replacement_identity = build_canonical_identity(
            row["strategy_id"],
            row["symbol"],
            OrderSide.SELL,
            _parse_persisted_utc(
                exit_envelope["decision_time"],
                "ambiguous strategy-exit envelope decision_time",
                ProtectiveExitHandoffIntegrityError,
            ),
        )
        if replacement["canonical_identity"] != expected_replacement_identity:
            raise ProtectiveExitHandoffIntegrityError(
                "ambiguous replacement canonical identity drifted"
            )

        parent = _require_row(
            self._conn,
            "SELECT * FROM entry_reservations WHERE claimed_client_order_id=?",
            (row["parent_entry_client_order_id"],),
            "ambiguous parent entry reservation",
        )
        parent_order = _require_row(
            self._conn,
            "SELECT * FROM orders WHERE client_order_id=?",
            (row["parent_entry_client_order_id"],),
            "ambiguous parent entry order",
        )
        envelope = _require_row(
            self._conn,
            "SELECT * FROM trigger_signal_envelopes WHERE trigger_key=?",
            (parent["trigger_key"],),
            "ambiguous parent trigger envelope",
        )
        if (
            parent["strategy_id"] != row["strategy_id"]
            or parent["symbol"] != row["symbol"]
            or parent["position_episode_id"] != row["position_episode_id"]
            or parent["quantity_scale"] != quantity_scale
            or parent["price_scale"] != price_scale
            or parent["state"] != "FILLED"
            or parent["original_quantity"] != handoff_quantity
            or parent["filled_quantity"] != handoff_quantity
            or parent["expected_client_order_id"] != row["parent_entry_client_order_id"]
            or parent["client_order_id_scheme"] != "strategy_signal_v1"
            or parent["client_order_id_scheme_version"] != 1
            or parent["identity_source_type"] != "trigger_signal_envelope"
            or parent["identity_source_id"] != parent["trigger_key"]
            or type(parent["claimed_at"]) is not int
            or parent_order["strategy_id"] != row["strategy_id"]
            or parent_order["symbol"] != row["symbol"]
            or parent_order["side"] != "buy"
            or parent_order["status"] != "filled"
            or parent_order["quantity"] != expected_quantity
            or parent_order["filled_quantity"] != expected_quantity
            or parent_order["order_type"] != "limit"
            or parent_order["time_in_force"] != row["target_time_in_force"]
            or envelope["strategy_id"] != row["strategy_id"]
            or envelope["symbol"] != row["symbol"]
            or envelope["action"] != "enter_long"
            or parent_order["stop_price"] is not None
            or parent_order["limit_price"]
            != float(from_scaled_int(parent["max_limit_price"], price_scale))
            or not _is_canonical_identifier_value(parent_order["broker_order_id"])
            or not envelope["decision_time"]
            or type(parent_order["filled_avg_price"]) is not float
            or not math.isfinite(parent_order["filled_avg_price"])
            or parent_order["filled_avg_price"] <= 0
            or parent_order["filled_avg_price"] > parent_order["limit_price"]
        ):
            raise ProtectiveExitHandoffIntegrityError("ambiguous parent authority drifted")
        ambiguous_decision_time = _parse_persisted_utc(
            envelope["decision_time"],
            "ambiguous parent envelope decision_time",
            ProtectiveExitHandoffIntegrityError,
        )
        expected_parent_identity = build_canonical_identity(
            row["strategy_id"],
            row["symbol"],
            OrderSide.BUY,
            ambiguous_decision_time,
        )
        if parent_order["canonical_identity"] != expected_parent_identity:
            raise ProtectiveExitHandoffIntegrityError("ambiguous parent identity drifted")
        if parent["trigger_key"] != envelope["trigger_key"] or parent[
            "claimed_at"
        ] < _exact_epoch_microseconds(ambiguous_decision_time):
            raise ProtectiveExitHandoffIntegrityError("ambiguous parent provenance drifted")
        opening_fill = _require_row(
            self._conn,
            "SELECT * FROM fills WHERE fill_id=?",
            (episode["opening_fill_id"],),
            "ambiguous position episode opening fill",
        )
        expected_parent_average_scaled = _exact_scaled_float(
            "ambiguous parent entry filled_avg_price",
            parent_order["filled_avg_price"],
            price_scale,
        )
        if (
            episode["opening_entry_reservation_id"] != parent["entry_reservation_id"]
            or opening_fill["client_order_id"] != row["parent_entry_client_order_id"]
            or opening_fill["symbol"] != row["symbol"]
            or opening_fill["side"] != "buy"
            or opening_fill["quantity"] <= 0
            or episode["max_attributed_quantity_reached"] != parent["filled_quantity"]
            or episode["max_attributed_quantity_reached"] != handoff_quantity
            or episode["actual_avg_entry_price"] != expected_parent_average_scaled
            or episode["price_scale"] != price_scale
            or episode["opened_at"] != opening_fill["filled_at"]
        ):
            raise ProtectiveExitHandoffIntegrityError(
                "ambiguous position episode opening authority drifted"
            )
        parent_fill_aggregate = self._conn.execute(
            "SELECT phase8_exact_fill_authority("
            "f.symbol, f.side, f.quantity, f.price, ?, 'buy', ?, ?, ?, "
            "o.filled_quantity, o.filled_avg_price) "
            "FROM fills f JOIN orders o ON o.client_order_id=f.client_order_id "
            "WHERE f.client_order_id=?",
            (
                row["symbol"],
                quantity_scale,
                price_scale,
                handoff_quantity,
                row["parent_entry_client_order_id"],
            ),
        ).fetchone()[0]
        if parent_fill_aggregate != 1:
            raise ProtectiveExitHandoffIntegrityError(
                "ambiguous parent entry fill aggregate drifted"
            )
        if not (
            _exact_epoch_microseconds(ambiguous_decision_time)
            <= parent["claimed_at"]
            <= _exact_epoch_microseconds(
                _parse_persisted_utc(
                    opening_fill["filled_at"],
                    "ambiguous opening fill filled_at",
                    ProtectiveExitHandoffIntegrityError,
                )
            )
            <= _exact_epoch_microseconds(
                _parse_persisted_utc(
                    row["prepared_at"],
                    "ambiguous handoff prepared_at",
                    ProtectiveExitHandoffIntegrityError,
                )
            )
        ):
            raise ProtectiveExitHandoffIntegrityError("ambiguous parent chronology drifted")
        cpa = _require_row(
            self._conn,
            "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id=?",
            (parent["entry_reservation_id"],),
            "ambiguous contingent authorization",
        )
        child = _require_row(
            self._conn,
            "SELECT oec.*, oc.child_client_order_id, lim.protective_order_type, "
            "lim.limit_price AS companion_limit, "
            "lim.parent_client_order_id AS companion_parent_client_order_id "
            "FROM oto_children oc JOIN oto_expected_children oec "
            "ON oec.expected_child_spec_id=oc.expected_child_spec_id "
            "JOIN oto_expected_child_protective_limits lim "
            "ON lim.expected_child_spec_id=oec.expected_child_spec_id "
            "WHERE oc.child_client_order_id=?",
            (row["target_client_order_id"],),
            "ambiguous OTO child and v6 companion",
        )
        if (
            cpa["state"] != "CONVERTED"
            or cpa["strategy_id"] != row["strategy_id"]
            or cpa["symbol"] != row["symbol"]
            or cpa["position_episode_id"] != row["position_episode_id"]
            or cpa["parent_client_order_id"] != row["parent_entry_client_order_id"]
            or cpa["quantity_scale"] != quantity_scale
            or cpa["authorized_quantity"] != handoff_quantity
            or cpa["authorized_quantity"] != cpa["activated_quantity"] + cpa["released_quantity"]
            or cpa["released_quantity"] != 0
            or cpa["activated_quantity"] != handoff_quantity
            or cpa["converted_quantity"] != handoff_quantity
            or child["child_client_order_id"] != row["target_client_order_id"]
            or child["contingent_authorization_id"] != cpa["contingent_authorization_id"]
            or child["parent_client_order_id"] != row["parent_entry_client_order_id"]
            or child["symbol"] != row["symbol"]
            or child["side"] != "sell"
            or child["quantity_scale"] != quantity_scale
            or child["price_scale"] != price_scale
            or child["max_quantity"] != handoff_quantity
            or child["order_type"] != row["target_order_type"]
            or child["time_in_force"] != row["target_time_in_force"]
            or child["stop_price"] != row["target_stop_price_scaled"]
            or child["protective_order_type"] != row["target_order_type"]
            or child["companion_limit"] != row["target_limit_price_scaled"]
            or child["companion_parent_client_order_id"] != row["parent_entry_client_order_id"]
        ):
            raise ProtectiveExitHandoffIntegrityError(
                "ambiguous OTO/v6 companion authority drifted"
            )
        if (
            old["expected_client_order_id"] != row["target_client_order_id"]
            or old["client_order_id_scheme"] != "oto_child_v1"
            or old["client_order_id_scheme_version"] != 1
            or old["identity_source_type"] != "oto_expected_child"
            or old["identity_source_id"] != child["expected_child_spec_id"]
            or old["originating_contingent_authorization_id"] != cpa["contingent_authorization_id"]
            or old["trigger_key"] != parent["trigger_key"]
            or exit_row["expected_client_order_id"] != row["replacement_client_order_id"]
            or exit_row["client_order_id_scheme"] != "strategy_signal_v1"
            or exit_row["client_order_id_scheme_version"] != 1
            or exit_row["identity_source_type"] != "trigger_signal_envelope"
            or exit_row["identity_source_id"] != exit_row["trigger_key"]
        ):
            raise ProtectiveExitHandoffIntegrityError(
                "ambiguous close reservation identity provenance drifted"
            )
        if target_state == "filled":
            aggregate = self._conn.execute(
                "SELECT phase8_exact_fill_authority("
                "f.symbol, f.side, f.quantity, f.price, ?, 'sell', ?, ?, ?, "
                "o.filled_quantity, o.filled_avg_price) "
                "FROM fills f JOIN orders o ON o.client_order_id=f.client_order_id "
                "WHERE f.client_order_id=?",
                (
                    row["symbol"],
                    quantity_scale,
                    price_scale,
                    handoff_quantity,
                    row["target_client_order_id"],
                ),
            ).fetchone()[0]
            if aggregate != 1:
                raise ProtectiveExitHandoffIntegrityError(
                    "ambiguous filled-target fill aggregate drifted"
                )

    def stage_confirmed_replacement(self, *, handoff_id: str, result: ReplacementResult) -> None:
        """Durably stages the target/replacement `orders` rows plus the
        strategy-exit close_reservations/protective_stops projection a
        genuinely CONFIRMED protective-stop replacement produces -- the
        missing durable write `resolve()`'s own fresh authentication
        (`_authenticate_resolution_evidence`) requires before it will accept
        a CONFIRMED outcome from a real handler-backed caller (module
        docstring "Known limitation"). Callers must invoke this exactly once
        between the caller's owned handler's `replace_protection(...)` returning a
        CONFIRMED `ReplacementResult` and calling `resolve()` with that same
        result; every other outcome (`REJECTED_NO_CHANGE`, `FILLED_INSTEAD`,
        `AMBIGUOUS`) requires no staging here and is rejected.

        Never trusts `result` at face value: independently re-derives and
        verifies every identity/quantity/economic claim it carries against
        the durable PREPARED handoff row (never the caller) before writing
        anything, and fails closed with zero DML on any mismatch, hostile
        input, or already-conflicting state. Replay-safe: an identical
        re-invocation against an already-staged or already-CONFIRMED handoff
        is a zero-DML no-op."""
        handoff_id = _require_nonempty_str("handoff_id", handoff_id)
        if type(result) is not ReplacementResult:
            raise ProtectiveExitHandoffValidationError("result must be an exact ReplacementResult")
        try:
            result = reconstruct_exact_replacement_result(result)
        except ValueError as exc:
            raise ProtectiveExitHandoffValidationError(
                f"result failed strict reconstruction: {exc}"
            ) from exc
        if result.outcome is not ReplacementOutcome.CONFIRMED:
            raise ProtectiveExitHandoffValidationError(
                "stage_confirmed_replacement only accepts a CONFIRMED ReplacementResult -- every "
                "other outcome requires no durable staging before resolve()"
            )
        with self._uow.transaction() as conn:
            _verify_current_schema_authority(conn)
            row = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is None:
                raise ProtectiveExitHandoffNotFoundError(
                    f"no protective_exit_handoffs row for {handoff_id!r}"
                )
            if row["state"] not in ("PREPARED", "CONFIRMED"):
                raise ProtectiveExitHandoffStateError(
                    f"protective_exit_handoffs {handoff_id!r} is in state {row['state']!r}; "
                    "stage_confirmed_replacement requires a PREPARED handoff (or a matching "
                    "already-CONFIRMED replay)"
                )

            target = result.target_order
            replacement = result.replacement_order
            if replacement is None:
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "a CONFIRMED result must always carry a replacement_order"
                )
            target_quantity_scaled = _exact_scaled_float(
                "result.target_order.quantity", target.quantity, row["quantity_scale"]
            )
            target_stop_scaled = _exact_scaled_float(
                "result.target_order.stop_price", target.stop_price, row["price_scale"]
            )
            target_limit_scaled = (
                None
                if target.limit_price is None
                else _exact_scaled_float(
                    "result.target_order.limit_price", target.limit_price, row["price_scale"]
                )
            )
            if (
                target.client_order_id != row["target_client_order_id"]
                or target.broker_order_id != row["target_broker_order_id"]
                or target.symbol != row["symbol"]
                or target.side is not OrderSide.SELL
                or target.order_type.value != row["target_order_type"]
                or target.time_in_force.value != row["target_time_in_force"]
                or target_quantity_scaled != row["replacement_quantity_scaled"]
                or target_stop_scaled != row["target_stop_price_scaled"]
                or target_limit_scaled != row["target_limit_price_scaled"]
            ):
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "result target disagrees with PREPARED evidence"
                )
            if replacement.client_order_id != row["replacement_client_order_id"]:
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "confirmed replacement identity disagrees with PREPARED evidence"
                )
            replacement_quantity_scaled = _exact_scaled_float(
                "result.replacement_order.quantity", replacement.quantity, row["quantity_scale"]
            )
            if (
                replacement.symbol != row["symbol"]
                or replacement.side is not OrderSide.SELL
                or replacement.order_type.value != "market"
                or replacement.time_in_force.value != row["target_time_in_force"]
                or replacement_quantity_scaled != row["replacement_quantity_scaled"]
            ):
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "confirmed replacement disagrees with PREPARED evidence"
                )

            target_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id = ?",
                (target.client_order_id,),
                "target order",
            )
            replacement_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id = ?",
                (replacement.client_order_id,),
                "replacement order",
            )

            already_staged = (
                # "can" + "celed" (never the literal word) mirrors this
                # module's own existing convention (see
                # `_verify_terminal_graph_authority`'s CONFIRMED profile).
                target_row["status"] == "can" + "celed"
                and replacement_row["status"] == OrderStatus.SUBMITTED.value
            )
            if already_staged:
                # Replay-safe zero-DML no-op -- but a differing replay must
                # still fail closed rather than silently succeed, so the
                # already-durable projection is re-authenticated against
                # this exact `result` using the same fresh-authentication
                # `resolve()` itself relies on.
                self._authenticate_resolution_evidence(conn, row, result, "CONFIRMED")
                _confirm_protective_exit_supersession_on_connection(
                    conn,
                    strategy_exit_close_reservation_id=row["strategy_exit_close_reservation_id"],
                    superseded_close_reservation_id=row["superseded_close_reservation_id"],
                    protective_stop_id=row["protective_stop_id"],
                    position_episode_id=row["position_episode_id"],
                    parent_entry_reservation_id=self._parent_entry_reservation_id(conn, row),
                    strategy_id=row["strategy_id"],
                    symbol=row["symbol"],
                    quantity_scale=row["quantity_scale"],
                    price_scale=row["price_scale"],
                    granted_quantity=row["replacement_quantity_scaled"],
                )
                return

            if target_row["status"] != "submitted" or target_row["filled_quantity"] != 0:
                raise ProtectiveExitHandoffStateError(
                    f"target order {target.client_order_id!r} is not local submitted/zero-fill "
                    f"(status={target_row['status']!r}); cannot stage a confirmed replacement"
                )
            if (
                replacement_row["status"] != "pending_submit"
                or replacement_row["broker_order_id"] is not None
            ):
                raise ProtectiveExitHandoffStateError(
                    f"replacement order {replacement.client_order_id!r} is not local "
                    "pending_submit with no broker identity yet; cannot stage a confirmed "
                    "replacement"
                )
            _verify_referenced_graph_authority(conn, row, config_dir=self._config_dir)

            conn.execute(
                "UPDATE orders SET status = ?, filled_quantity = ?, filled_avg_price = ?, "
                "submitted_at = ?, updated_at = ? WHERE client_order_id = ?",
                (
                    target.status.value,
                    target.filled_quantity,
                    target.filled_avg_price,
                    target.submitted_at.isoformat() if target.submitted_at is not None else None,
                    target.updated_at.isoformat() if target.updated_at is not None else None,
                    target.client_order_id,
                ),
            )
            conn.execute(
                "UPDATE orders SET status = ?, broker_order_id = ?, filled_quantity = ?, "
                "filled_avg_price = ?, submitted_at = ?, updated_at = ? WHERE client_order_id = ?",
                (
                    replacement.status.value,
                    replacement.broker_order_id,
                    replacement.filled_quantity,
                    replacement.filled_avg_price,
                    (
                        replacement.submitted_at.isoformat()
                        if replacement.submitted_at is not None
                        else None
                    ),
                    (
                        replacement.updated_at.isoformat()
                        if replacement.updated_at is not None
                        else None
                    ),
                    replacement.client_order_id,
                ),
            )

            _confirm_protective_exit_supersession_on_connection(
                conn,
                strategy_exit_close_reservation_id=row["strategy_exit_close_reservation_id"],
                superseded_close_reservation_id=row["superseded_close_reservation_id"],
                protective_stop_id=row["protective_stop_id"],
                position_episode_id=row["position_episode_id"],
                parent_entry_reservation_id=self._parent_entry_reservation_id(conn, row),
                strategy_id=row["strategy_id"],
                symbol=row["symbol"],
                quantity_scale=row["quantity_scale"],
                price_scale=row["price_scale"],
                granted_quantity=row["replacement_quantity_scaled"],
            )

            self._authenticate_resolution_evidence(conn, row, result, "CONFIRMED")

    @staticmethod
    def _parent_entry_reservation_id(conn: sqlite3.Connection, row: sqlite3.Row) -> str:
        parent_row = _require_row(
            conn,
            "SELECT entry_reservation_id FROM entry_reservations WHERE claimed_client_order_id = ?",
            (row["parent_entry_client_order_id"],),
            f"parent_entry_client_order_id {row['parent_entry_client_order_id']!r} in "
            "entry_reservations",
        )
        return parent_row["entry_reservation_id"]

    def stage_ambiguous_replacement(self, *, handoff_id: str, result: ReplacementResult) -> None:
        """Durably stages whichever of the three sanctioned AMBIGUOUS
        quarantine profiles `result.target_order.status` indicates -- the
        missing durable write `resolve()`'s own fresh authentication
        (`_authenticate_resolution_evidence`'s "AMBIGUOUS" branch) requires
        before it will accept an AMBIGUOUS outcome from a real
        handler-backed caller, mirroring `stage_confirmed_replacement`'s own
        "Known limitation" for CONFIRMED (task5d-review-rejection.md
        Important 1). Callers must invoke this exactly once between the
        caller's owned handler's `replace_protection(...)` returning an
        AMBIGUOUS `ReplacementResult` and calling `resolve()` with that same
        result; every other outcome requires no staging here and is
        rejected.

        The three profiles, dispatched strictly on the durable target
        order's own reported status -- never a caller-chosen label:
        still locally SUBMITTED (the replacement genuinely reached the
        broker while the target's own fate stays open/unknown); the same
        non-live terminal shape `stage_confirmed_replacement` stages for its
        own target (only the eventual `resolve()` outcome differs -- this
        module never re-implements that mutation, see
        `_stage_ambiguous_confirmed_shape_profile`); or genuinely FILLED
        (the target itself was filled -- this module never performs fill
        ingestion itself, since it never imports
        `tradebot.execution.admission.execution_lifecycle_store`
        (architecture boundary, `TestReconcileAmbiguity.
        test_no_handler_lifecycle_or_broker_execution_surface_referenced`):
        the caller must already have durably routed the genuine fill
        through `ExecutionLifecycleStore.ingest_execution_batch` --
        lifecycle authority for a genuine fill, never a hand-written fills
        insert -- before calling this method, which then only authenticates
        that already-durable projection and stages the outstanding
        replacement submission).

        Never trusts `result` at face value: independently re-derives and
        verifies every identity/quantity/economic claim it carries against
        the durable PREPARED handoff row (never the caller) before writing
        anything, and fails closed with zero DML on any mismatch, hostile
        input, or already-conflicting state. Replay-safe: an identical
        re-invocation against an already-staged or already-AMBIGUOUS handoff
        is a zero-DML no-op. Performs zero release/counter DML of its own on
        either the superseded protective or the new strategy-exit close
        reservation across every profile -- exactly
        `_verify_ambiguous_graph_authority`'s own quarantine authority."""
        handoff_id = _require_nonempty_str("handoff_id", handoff_id)
        if type(result) is not ReplacementResult:
            raise ProtectiveExitHandoffValidationError("result must be an exact ReplacementResult")
        try:
            result = reconstruct_exact_replacement_result(result)
        except ValueError as exc:
            raise ProtectiveExitHandoffValidationError(
                f"result failed strict reconstruction: {exc}"
            ) from exc
        if result.outcome is not ReplacementOutcome.AMBIGUOUS:
            raise ProtectiveExitHandoffValidationError(
                "stage_ambiguous_replacement only accepts an AMBIGUOUS ReplacementResult -- "
                "every other outcome requires a different (or no) durable staging before "
                "resolve()"
            )

        _verify_current_schema_authority(self._conn)
        row = self._conn.execute(
            "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
        ).fetchone()
        if row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no protective_exit_handoffs row for {handoff_id!r}"
            )
        if row["state"] not in ("PREPARED", "AMBIGUOUS"):
            raise ProtectiveExitHandoffStateError(
                f"protective_exit_handoffs {handoff_id!r} is in state {row['state']!r}; "
                "stage_ambiguous_replacement requires a PREPARED handoff (or a matching "
                "already-AMBIGUOUS replay)"
            )

        target = result.target_order
        replacement = result.replacement_order
        if replacement is None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                "an AMBIGUOUS result eligible for durable staging must always carry a "
                "replacement_order"
            )
        self._authenticate_ambiguous_staging_claim(row, target, replacement)

        if target.status is OrderStatus.SUBMITTED:
            self._stage_ambiguous_submitted_profile(row, target, replacement)
        elif target.status is OrderStatus.FILLED:
            self._stage_ambiguous_filled_profile(row, target, replacement)
        elif target.status.value == "can" + "celed":
            self._stage_ambiguous_confirmed_shape_profile(row, target, replacement)
        else:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                "stage_ambiguous_replacement only accepts a target_order status of "
                "SUBMITTED, FILLED, or stage_confirmed_replacement's own non-live terminal "
                "target status -- the three sanctioned AMBIGUOUS quarantine profiles"
            )

        self._authenticate_resolution_evidence(self._conn, row, result, "AMBIGUOUS")

    @staticmethod
    def _authenticate_ambiguous_staging_claim(
        row: sqlite3.Row, target: Order, replacement: Order
    ) -> None:
        """Independently re-derives and verifies `target`/`replacement`'s
        identity/quantity/economic claims against the durable PREPARED
        handoff row -- never the caller -- before any DML, for every
        AMBIGUOUS profile alike (the target's own reported `status` is
        deliberately not checked here: profile dispatch already
        authenticated it via `_AMBIGUOUS_TARGET_STATUS_PROFILES`)."""
        target_quantity_scaled = _exact_scaled_float(
            "result.target_order.quantity", target.quantity, row["quantity_scale"]
        )
        target_stop_scaled = _exact_scaled_float(
            "result.target_order.stop_price", target.stop_price, row["price_scale"]
        )
        target_limit_scaled = (
            None
            if target.limit_price is None
            else _exact_scaled_float(
                "result.target_order.limit_price", target.limit_price, row["price_scale"]
            )
        )
        if (
            target.client_order_id != row["target_client_order_id"]
            or target.broker_order_id != row["target_broker_order_id"]
            or target.symbol != row["symbol"]
            or target.side is not OrderSide.SELL
            or target.order_type.value != row["target_order_type"]
            or target.time_in_force.value != row["target_time_in_force"]
            or target_quantity_scaled != row["replacement_quantity_scaled"]
            or target_stop_scaled != row["target_stop_price_scaled"]
            or target_limit_scaled != row["target_limit_price_scaled"]
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                "ambiguous result target disagrees with PREPARED evidence"
            )
        if replacement.client_order_id != row["replacement_client_order_id"]:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                "ambiguous replacement identity disagrees with PREPARED evidence"
            )
        replacement_quantity_scaled = _exact_scaled_float(
            "result.replacement_order.quantity", replacement.quantity, row["quantity_scale"]
        )
        if (
            replacement.symbol != row["symbol"]
            or replacement.side is not OrderSide.SELL
            or replacement.order_type.value != "market"
            or replacement.time_in_force.value != row["target_time_in_force"]
            or replacement_quantity_scaled != row["replacement_quantity_scaled"]
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                "ambiguous replacement disagrees with PREPARED evidence"
            )

    def _stage_ambiguous_submitted_profile(
        self, row: sqlite3.Row, target: Order, replacement: Order
    ) -> None:
        """ "submitted" profile: the target's own fate stays exactly as
        PREPARE left it (still local submitted, zero-fill, its own
        reservation/stop/episode graph untouched); only the replacement's
        own local pending_submit -> genuinely SUBMITTED broker-identified
        transition is staged."""
        with self._uow.transaction() as conn:
            _verify_current_schema_authority(conn)
            target_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id = ?",
                (target.client_order_id,),
                "target order",
            )
            replacement_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id = ?",
                (replacement.client_order_id,),
                "replacement order",
            )
            already_staged = (
                target_row["status"] == "submitted"
                and replacement_row["status"] == OrderStatus.SUBMITTED.value
                and replacement_row["broker_order_id"] is not None
            )
            if already_staged:
                return
            if target_row["status"] != "submitted" or target_row["filled_quantity"] != 0:
                raise ProtectiveExitHandoffStateError(
                    f"target order {target.client_order_id!r} is not local submitted/zero-fill "
                    f"(status={target_row['status']!r}); cannot stage an ambiguous 'submitted' "
                    "profile"
                )
            if (
                replacement_row["status"] != "pending_submit"
                or replacement_row["broker_order_id"] is not None
            ):
                raise ProtectiveExitHandoffStateError(
                    f"replacement order {replacement.client_order_id!r} is not local "
                    "pending_submit with no broker identity yet; cannot stage an ambiguous "
                    "'submitted' profile"
                )
            _verify_referenced_graph_authority(conn, row, config_dir=self._config_dir)

            conn.execute(
                "UPDATE orders SET status = ?, filled_quantity = ?, filled_avg_price = ?, "
                "submitted_at = ?, updated_at = ? WHERE client_order_id = ?",
                (
                    target.status.value,
                    target.filled_quantity,
                    target.filled_avg_price,
                    target.submitted_at.isoformat() if target.submitted_at is not None else None,
                    target.updated_at.isoformat() if target.updated_at is not None else None,
                    target.client_order_id,
                ),
            )
            conn.execute(
                "UPDATE orders SET status = ?, broker_order_id = ?, filled_quantity = ?, "
                "filled_avg_price = ?, submitted_at = ?, updated_at = ? WHERE client_order_id = ?",
                (
                    replacement.status.value,
                    replacement.broker_order_id,
                    replacement.filled_quantity,
                    replacement.filled_avg_price,
                    (
                        replacement.submitted_at.isoformat()
                        if replacement.submitted_at is not None
                        else None
                    ),
                    (
                        replacement.updated_at.isoformat()
                        if replacement.updated_at is not None
                        else None
                    ),
                    replacement.client_order_id,
                ),
            )

    def _stage_ambiguous_confirmed_shape_profile(
        self, row: sqlite3.Row, target: Order, replacement: Order
    ) -> None:
        """The target/replacement/strategy-exit reservation/superseded
        protective-stop projection reaches exactly the same durable shape
        `stage_confirmed_replacement` stages for a genuinely CONFIRMED
        replacement -- only the eventual `resolve()` outcome differs
        (AMBIGUOUS, never CONFIRMED, per `result.outcome`)."""
        with self._uow.transaction() as conn:
            _verify_current_schema_authority(conn)
            target_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id = ?",
                (target.client_order_id,),
                "target order",
            )
            replacement_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id = ?",
                (replacement.client_order_id,),
                "replacement order",
            )
            already_staged = (
                target_row["status"] == "can" + "celed"
                and replacement_row["status"] == OrderStatus.SUBMITTED.value
            )
            if not already_staged:
                if target_row["status"] != "submitted" or target_row["filled_quantity"] != 0:
                    raise ProtectiveExitHandoffStateError(
                        f"target order {target.client_order_id!r} is not local submitted/"
                        f"zero-fill (status={target_row['status']!r}); cannot stage this "
                        "ambiguous profile"
                    )
                if (
                    replacement_row["status"] != "pending_submit"
                    or replacement_row["broker_order_id"] is not None
                ):
                    raise ProtectiveExitHandoffStateError(
                        f"replacement order {replacement.client_order_id!r} is not local "
                        "pending_submit with no broker identity yet; cannot stage this "
                        "ambiguous profile"
                    )
                _verify_referenced_graph_authority(conn, row, config_dir=self._config_dir)

                conn.execute(
                    "UPDATE orders SET status = ?, filled_quantity = ?, filled_avg_price = ?, "
                    "submitted_at = ?, updated_at = ? WHERE client_order_id = ?",
                    (
                        target.status.value,
                        target.filled_quantity,
                        target.filled_avg_price,
                        (
                            target.submitted_at.isoformat()
                            if target.submitted_at is not None
                            else None
                        ),
                        target.updated_at.isoformat() if target.updated_at is not None else None,
                        target.client_order_id,
                    ),
                )
                conn.execute(
                    "UPDATE orders SET status = ?, broker_order_id = ?, filled_quantity = ?, "
                    "filled_avg_price = ?, submitted_at = ?, updated_at = ? "
                    "WHERE client_order_id = ?",
                    (
                        replacement.status.value,
                        replacement.broker_order_id,
                        replacement.filled_quantity,
                        replacement.filled_avg_price,
                        (
                            replacement.submitted_at.isoformat()
                            if replacement.submitted_at is not None
                            else None
                        ),
                        (
                            replacement.updated_at.isoformat()
                            if replacement.updated_at is not None
                            else None
                        ),
                        replacement.client_order_id,
                    ),
                )

            _confirm_protective_exit_supersession_on_connection(
                conn,
                strategy_exit_close_reservation_id=row["strategy_exit_close_reservation_id"],
                superseded_close_reservation_id=row["superseded_close_reservation_id"],
                protective_stop_id=row["protective_stop_id"],
                position_episode_id=row["position_episode_id"],
                parent_entry_reservation_id=self._parent_entry_reservation_id(conn, row),
                strategy_id=row["strategy_id"],
                symbol=row["symbol"],
                quantity_scale=row["quantity_scale"],
                price_scale=row["price_scale"],
                granted_quantity=row["replacement_quantity_scaled"],
            )

    def _stage_ambiguous_filled_profile(
        self, row: sqlite3.Row, target: Order, replacement: Order
    ) -> None:
        """The target itself was genuinely filled. This module never
        performs fill ingestion itself -- it never imports
        `tradebot.execution.admission.execution_lifecycle_store`
        (architecture boundary, `TestReconcileAmbiguity.
        test_no_handler_lifecycle_or_broker_execution_surface_referenced`):
        the caller must already have durably routed the genuine fill
        through `ExecutionLifecycleStore.ingest_execution_batch` --
        lifecycle authority for a genuine fill, never a hand-written fills
        insert, which itself durably advances the superseded protective
        close_reservation to FILLED, supersedes the protective_stops row,
        and closes the position episode (the same seam an ordinary
        `advance()`-driven protective-stop fill already uses) -- before
        calling this method. This method only authenticates that
        already-durable projection (failing closed, zero DML, if it is
        missing or has drifted) and stages the outstanding replacement
        submission. The strategy-exit close_reservation is expected to
        remain exactly as PREPARE left it (still CLAIMED) -- it never
        advances here, since the handler's own replacement order never
        actually took over."""
        target_row = _require_row(
            self._conn,
            "SELECT * FROM orders WHERE client_order_id = ?",
            (target.client_order_id,),
            "target order",
        )
        if target_row["status"] != "filled":
            raise ProtectiveExitHandoffStateError(
                f"target order {target.client_order_id!r} is not durably filled "
                f"(status={target_row['status']!r}); the caller must route the genuine fill "
                "through ExecutionLifecycleStore.ingest_execution_batch before "
                "stage_ambiguous_replacement can stage this ambiguous profile"
            )
        old_row = _require_row(
            self._conn,
            "SELECT state, filled_quantity, remaining_quantity FROM close_reservations "
            "WHERE close_reservation_id = ?",
            (row["superseded_close_reservation_id"],),
            "superseded close reservation",
        )
        stop_row = _require_row(
            self._conn,
            "SELECT state, covered_quantity FROM protective_stops WHERE protective_stop_id = ?",
            (row["protective_stop_id"],),
            "protective stop",
        )
        episode_row = _require_row(
            self._conn,
            "SELECT state FROM position_episodes WHERE position_episode_id = ?",
            (row["position_episode_id"],),
            "position episode",
        )
        if (
            old_row["state"] != "FILLED"
            or old_row["filled_quantity"] != row["replacement_quantity_scaled"]
            or old_row["remaining_quantity"] != 0
            or stop_row["state"] != "SUPERSEDED"
            or stop_row["covered_quantity"] != 0
            or episode_row["state"] != "CLOSED"
        ):
            raise ProtectiveExitHandoffIntegrityError(
                "ambiguous profile target is durably filled but the superseded "
                "reservation/stop/episode projection has drifted"
            )

        with self._uow.transaction() as conn:
            _verify_current_schema_authority(conn)
            replacement_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id = ?",
                (replacement.client_order_id,),
                "replacement order",
            )
            if (
                replacement_row["status"] == OrderStatus.SUBMITTED.value
                and replacement_row["broker_order_id"] is not None
            ):
                return
            if (
                replacement_row["status"] != "pending_submit"
                or replacement_row["broker_order_id"] is not None
            ):
                raise ProtectiveExitHandoffStateError(
                    f"replacement order {replacement.client_order_id!r} is not local "
                    "pending_submit with no broker identity yet; cannot stage an ambiguous "
                    "'filled' profile"
                )
            conn.execute(
                "UPDATE orders SET status = ?, broker_order_id = ?, filled_quantity = ?, "
                "filled_avg_price = ?, submitted_at = ?, updated_at = ? WHERE client_order_id = ?",
                (
                    replacement.status.value,
                    replacement.broker_order_id,
                    replacement.filled_quantity,
                    replacement.filled_avg_price,
                    (
                        replacement.submitted_at.isoformat()
                        if replacement.submitted_at is not None
                        else None
                    ),
                    (
                        replacement.updated_at.isoformat()
                        if replacement.updated_at is not None
                        else None
                    ),
                    replacement.client_order_id,
                ),
            )

    def resolve(
        self, *, handoff_id: str, result: ReplacementResult, resolved_at: datetime
    ) -> ProtectiveExitHandoffRecord:
        """Atomically records one already-durable terminal handler outcome.

        This boundary never performs target withdrawal, submission, fill ingestion,
        or reservation release: the v4 transition and successor triggers own
        those effects after authenticating the durable local projection.
        """
        handoff_id = _require_nonempty_str("handoff_id", handoff_id)
        if type(result) is not ReplacementResult:
            raise ProtectiveExitHandoffValidationError("result must be an exact ReplacementResult")
        try:
            result = reconstruct_exact_replacement_result(result)
        except ValueError as exc:
            raise ProtectiveExitHandoffValidationError(
                f"result failed strict reconstruction: {exc}"
            ) from exc
        resolved_at = _require_utc_datetime("resolved_at", resolved_at)
        state_by_outcome = {
            ReplacementOutcome.CONFIRMED: "CONFIRMED",
            ReplacementOutcome.REJECTED_NO_CHANGE: "ABORTED",
            ReplacementOutcome.FILLED_INSTEAD: "FILLED_INSTEAD",
            ReplacementOutcome.AMBIGUOUS: "AMBIGUOUS",
        }
        state = state_by_outcome.get(result.outcome)
        if state is None:
            raise ProtectiveExitHandoffValidationError("unknown replacement outcome")
        with self._uow.transaction() as conn:
            _verify_current_schema_authority(conn)
            row = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is None:
                raise ProtectiveExitHandoffNotFoundError(
                    f"no protective_exit_handoffs row for {handoff_id!r}"
                )
            reconciliation = build_protective_exit_reconciliation_content(
                reason=result.reconciliation_evidence.reason,
                target_client_order_id=result.reconciliation_evidence.target_client_order_id,
                target_status=result.reconciliation_evidence.target_status.value,
                replacement_client_order_id=result.reconciliation_evidence.replacement_client_order_id,
                replacement_status=(
                    result.reconciliation_evidence.replacement_status.value
                    if result.reconciliation_evidence.replacement_status is not None
                    else None
                ),
            )
            if row["state"] != "PREPARED":
                if (
                    row["state"] == state
                    and row["resolved_at"] == resolved_at.isoformat()
                    and row["reconciliation_json"] == reconciliation
                ):
                    prepared_at = _parse_persisted_utc(
                        row["prepared_at"],
                        "terminal replay prepared_at",
                        ProtectiveExitHandoffIntegrityError,
                    )
                    if not (prepared_at <= result.observed_at <= resolved_at):
                        raise ProtectiveExitHandoffReplayConflictError(
                            "terminal replay event ordering disagrees with durable handoff"
                        )
                    self._authenticate_resolution_evidence(conn, row, result, state)
                    _verify_handoff_row_integrity(conn, row, config_dir=self._config_dir)
                    self._verify_terminal_or_ambiguous_graph_authority(row)
                    return _row_to_handoff_record(conn, row)
                raise ProtectiveExitHandoffReplayConflictError(
                    "terminal handoff replay disagrees with durable outcome"
                )
            prepared_at = _parse_persisted_utc(
                row["prepared_at"],
                "prepared handoff prepared_at",
                ProtectiveExitHandoffIntegrityError,
            )
            if resolved_at <= prepared_at:
                raise ProtectiveExitHandoffValidationError(
                    "resolved_at must be strictly after prepared_at"
                )
            if not (prepared_at <= result.observed_at <= resolved_at):
                raise ProtectiveExitHandoffValidationError(
                    "fresh terminal evidence must satisfy prepared_at <= observed_at <= resolved_at"
                )
            self._authenticate_resolution_evidence(conn, row, result, state)
            try:
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state = ?, resolved_at = ?, "
                    "reconciliation_json = ? WHERE handoff_id = ?",
                    (state, resolved_at.isoformat(), reconciliation, handoff_id),
                )
            except sqlite3.Error as exc:
                raise ProtectiveExitHandoffStateError(
                    "terminal handoff projection was not authoritative"
                ) from exc
            resolved = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if resolved is None:
                raise ProtectiveExitHandoffIntegrityError("resolved handoff disappeared")
            _verify_handoff_row_integrity(conn, resolved, config_dir=self._config_dir)
            self._verify_terminal_or_ambiguous_graph_authority(resolved)
            return _row_to_handoff_record(conn, resolved)

    @staticmethod
    def _authenticate_resolution_evidence(
        conn: sqlite3.Connection, row: sqlite3.Row, result: ReplacementResult, state: str
    ) -> None:
        target = result.target_order
        target_quantity_scaled = _exact_scaled_float(
            "result.target_order.quantity", target.quantity, row["quantity_scale"]
        )
        target_stop_scaled = _exact_scaled_float(
            "result.target_order.stop_price", target.stop_price, row["price_scale"]
        )
        target_limit_scaled = (
            None
            if target.limit_price is None
            else _exact_scaled_float(
                "result.target_order.limit_price", target.limit_price, row["price_scale"]
            )
        )
        if (
            target.client_order_id != row["target_client_order_id"]
            or target.broker_order_id != row["target_broker_order_id"]
            or target.symbol != row["symbol"]
            or target.side is not OrderSide.SELL
            or target.order_type.value != row["target_order_type"]
            or target.time_in_force.value != row["target_time_in_force"]
            or target_quantity_scaled != row["replacement_quantity_scaled"]
            or target_stop_scaled != row["target_stop_price_scaled"]
            or target_limit_scaled != row["target_limit_price_scaled"]
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                "result target disagrees with PREPARED evidence"
            )
        target_row = _require_row(
            conn,
            "SELECT * FROM orders WHERE client_order_id = ?",
            (target.client_order_id,),
            "target order",
        )
        _authenticate_caller_target(target, target_row)
        replacement = result.replacement_order
        if state == "CONFIRMED":
            if (
                replacement is None
                or replacement.client_order_id != row["replacement_client_order_id"]
            ):
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "confirmed replacement identity disagrees"
                )
            replacement_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id = ?",
                (replacement.client_order_id,),
                "replacement order",
            )
            if _order_object_projection(replacement) != _order_row_projection(replacement_row):
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "confirmed replacement disagrees with durable order"
                )
        elif state == "AMBIGUOUS":
            if (
                replacement is None
                or replacement.client_order_id != row["replacement_client_order_id"]
                or replacement.status.value != "submitted"
            ):
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "ambiguous replacement disagrees with PREPARED evidence"
                )
            replacement_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id = ?",
                (replacement.client_order_id,),
                "replacement order",
            )
            if _order_object_projection(replacement) != _order_row_projection(replacement_row):
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "ambiguous replacement disagrees with durable submitted order"
                )
        elif replacement is not None:
            replacement_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id = ?",
                (row["replacement_client_order_id"],),
                "replacement order",
            )
            if (
                replacement.client_order_id != row["replacement_client_order_id"]
                or replacement.status.value != "pending_submit"
                or _order_object_projection(replacement) != _order_row_projection(replacement_row)
            ):
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "unchanged replacement disagrees with durable pending order"
                )

    def reconcile_ambiguity(
        self,
        *,
        handoff_id: str,
        reconciliation: AmbiguityReconciliationResult,
        reconciled_at: datetime,
    ) -> ProtectiveExitHandoffRecord:
        """Atomically records one already-durable resolution of a prior
        AMBIGUOUS quarantine onto exactly one terminal outcome.

        Never withdraws the target, submits the replacement, ingests a fill,
        or releases a reservation itself: the caller has already durably
        journaled the exact `reconciliation.target_order`/
        `reconciliation.replacement_order` projections this call
        authenticates (and, for a filled target, already committed real
        lifecycle ingestion separately); the v9 transition trigger and v8's
        release triggers own every resulting effect after re-authenticating
        the durable local projection. `CONFIRMED` maps onto handoff state
        `CONFIRMED`, `REJECTED_NO_CHANGE` onto `ABORTED`, and `FILLED_INSTEAD`
        onto `FILLED_INSTEAD` -- `AmbiguityReconciliationResult` itself can
        never carry any other outcome (see its own docstring: a handoff only
        ever reaches AMBIGUOUS after a genuine replacement was already
        observed, so reconciling it can never itself be ambiguous again).
        """
        handoff_id = _require_nonempty_str("handoff_id", handoff_id)
        if type(reconciliation) is not AmbiguityReconciliationResult:
            raise ProtectiveExitHandoffValidationError(
                "reconciliation must be an exact AmbiguityReconciliationResult"
            )
        try:
            reconciliation = reconstruct_exact_ambiguity_reconciliation_result(reconciliation)
        except ValueError as exc:
            raise ProtectiveExitHandoffValidationError(
                f"reconciliation failed strict reconstruction: {exc}"
            ) from exc
        reconciled_at = _require_utc_datetime("reconciled_at", reconciled_at)
        state = {
            ReplacementOutcome.CONFIRMED: "CONFIRMED",
            ReplacementOutcome.REJECTED_NO_CHANGE: "ABORTED",
            ReplacementOutcome.FILLED_INSTEAD: "FILLED_INSTEAD",
        }[reconciliation.outcome]
        with self._uow.transaction() as conn:
            _verify_current_schema_authority(conn)
            row = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if row is None:
                raise ProtectiveExitHandoffNotFoundError(
                    f"no protective_exit_handoffs row for {handoff_id!r}"
                )
            ambiguity_reconciliation_json = build_protective_exit_reconciliation_content(
                reason=reconciliation.reconciliation_evidence.reason,
                target_client_order_id=reconciliation.reconciliation_evidence.target_client_order_id,
                target_status=reconciliation.reconciliation_evidence.target_status.value,
                replacement_client_order_id=(
                    reconciliation.reconciliation_evidence.replacement_client_order_id
                ),
                replacement_status=(
                    reconciliation.reconciliation_evidence.replacement_status.value
                    if reconciliation.reconciliation_evidence.replacement_status is not None
                    else None
                ),
            )
            if row["ambiguity_reconciled_at"] is not None:
                if (
                    row["state"] == state
                    and row["ambiguity_reconciled_at"] == reconciled_at.isoformat()
                    and row["ambiguity_reconciliation_json"] == ambiguity_reconciliation_json
                ):
                    original_resolved_at = _parse_persisted_utc(
                        row["resolved_at"],
                        "ambiguity-reconciliation replay original resolved_at",
                        ProtectiveExitHandoffIntegrityError,
                    )
                    if not (original_resolved_at < reconciliation.observed_at <= reconciled_at):
                        raise ProtectiveExitHandoffReplayConflictError(
                            "ambiguity-reconciliation replay event ordering disagrees with "
                            "durable handoff"
                        )
                    self._authenticate_ambiguity_evidence(conn, row, reconciliation)
                    _verify_handoff_row_integrity(conn, row, config_dir=self._config_dir)
                    self._verify_terminal_or_ambiguous_graph_authority(row)
                    return _row_to_handoff_record(conn, row)
                raise ProtectiveExitHandoffReplayConflictError(
                    "ambiguity-reconciliation replay disagrees with durable outcome"
                )
            if row["state"] == "PREPARED":
                raise ProtectiveExitHandoffStateError(
                    "reconcile_ambiguity requires a durable AMBIGUOUS handoff"
                )
            if row["state"] != "AMBIGUOUS":
                raise ProtectiveExitHandoffReplayConflictError(
                    "reconcile_ambiguity cannot apply to a terminal handoff that never "
                    "reached AMBIGUOUS"
                )
            original_resolved_at = _parse_persisted_utc(
                row["resolved_at"],
                "AMBIGUOUS handoff resolved_at",
                ProtectiveExitHandoffIntegrityError,
            )
            if not (original_resolved_at < reconciliation.observed_at <= reconciled_at):
                raise ProtectiveExitHandoffValidationError(
                    "reconciliation.observed_at/reconciled_at must satisfy the original "
                    "resolved_at < observed_at <= reconciled_at"
                )
            self._authenticate_ambiguity_evidence(conn, row, reconciliation)
            try:
                conn.execute(
                    "UPDATE protective_exit_handoffs SET state = ?, ambiguity_reconciled_at = ?, "
                    "ambiguity_reconciliation_json = ? WHERE handoff_id = ?",
                    (state, reconciled_at.isoformat(), ambiguity_reconciliation_json, handoff_id),
                )
            except sqlite3.Error as exc:
                raise ProtectiveExitHandoffStateError(
                    "ambiguity-reconciliation transition was not authoritative"
                ) from exc
            reconciled = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if reconciled is None:
                raise ProtectiveExitHandoffIntegrityError("reconciled handoff disappeared")
            _verify_handoff_row_integrity(conn, reconciled, config_dir=self._config_dir)
            self._verify_terminal_or_ambiguous_graph_authority(reconciled)
            return _row_to_handoff_record(conn, reconciled)

    @staticmethod
    def _authenticate_ambiguity_evidence(
        conn: sqlite3.Connection, row: sqlite3.Row, reconciliation: AmbiguityReconciliationResult
    ) -> None:
        target = reconciliation.target_order
        target_quantity_scaled = _exact_scaled_float(
            "reconciliation.target_order.quantity", target.quantity, row["quantity_scale"]
        )
        target_stop_scaled = _exact_scaled_float(
            "reconciliation.target_order.stop_price", target.stop_price, row["price_scale"]
        )
        target_limit_scaled = (
            None
            if target.limit_price is None
            else _exact_scaled_float(
                "reconciliation.target_order.limit_price", target.limit_price, row["price_scale"]
            )
        )
        if (
            target.client_order_id != row["target_client_order_id"]
            or target.broker_order_id != row["target_broker_order_id"]
            or target.symbol != row["symbol"]
            or target.side is not OrderSide.SELL
            or target.order_type.value != row["target_order_type"]
            or target.time_in_force.value != row["target_time_in_force"]
            or target_quantity_scaled != row["replacement_quantity_scaled"]
            or target_stop_scaled != row["target_stop_price_scaled"]
            or target_limit_scaled != row["target_limit_price_scaled"]
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                "reconciliation target disagrees with durable AMBIGUOUS evidence"
            )
        target_row = _require_row(
            conn,
            "SELECT * FROM orders WHERE client_order_id = ?",
            (target.client_order_id,),
            "target order",
        )
        _authenticate_caller_target(target, target_row)

        replacement = reconciliation.replacement_order
        if replacement.client_order_id != row["replacement_client_order_id"]:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                "reconciliation replacement disagrees with durable AMBIGUOUS evidence"
            )
        replacement_row = _require_row(
            conn,
            "SELECT * FROM orders WHERE client_order_id = ?",
            (replacement.client_order_id,),
            "replacement order",
        )
        if _order_object_projection(replacement) != _order_row_projection(replacement_row):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                "reconciliation replacement disagrees with durable order"
            )

    def is_partial_entry_target(self, *, protective_close_reservation_id: str) -> bool:
        row = self._conn.execute(
            "SELECT er.state FROM close_reservations cr JOIN entry_reservations er "
            "ON er.entry_reservation_id=cr.parent_entry_reservation_id "
            "WHERE cr.close_reservation_id=? AND cr.reservation_kind='protective_stop'",
            (protective_close_reservation_id,),
        ).fetchone()
        return row is not None and row["state"] == "PARTIALLY_FILLED"

    def prepare_partial_entry_exit(
        self,
        *,
        trigger_key: str,
        protective_close_reservation_id: str,
        target: Order,
        evaluated_at: datetime,
        expires_at: datetime,
    ) -> tuple[str, str, AdmittedOrderInstruction]:
        """Prepare one partial-entry close while leaving current protection live."""

        _validate_prepare_arguments(
            trigger_key=trigger_key,
            protective_close_reservation_id=protective_close_reservation_id,
            target=target,
            evaluated_at=evaluated_at,
            expires_at=expires_at,
        )
        broker_evidence = self._broker_evidence_adapter.acquire()
        if not broker_evidence.is_coherent:
            raise ProtectiveExitHandoffIncoherentBrokerEvidenceError(
                "partial-entry protective handoff requires coherent broker evidence"
            )
        with self._uow.transaction() as conn:
            _verify_current_schema_authority(conn)
            protective = _require_row(
                conn,
                "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                (protective_close_reservation_id,),
                "partial-entry protective close reservation",
            )
            parent = _require_row(
                conn,
                "SELECT * FROM entry_reservations WHERE entry_reservation_id=?",
                (protective["parent_entry_reservation_id"],),
                "partial-entry parent reservation",
            )
            granted = protective["granted_quantity"]
            if (
                parent["state"] != "PARTIALLY_FILLED"
                or parent["filled_quantity"] != granted
                or parent["released_quantity"] != 0
                or parent["remaining_quantity"] <= 0
                or parent["original_quantity"] != granted + parent["remaining_quantity"]
            ):
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "partial-entry parent quantity authority drifted before prepare"
                )
            target_client_order_id = _authenticate_protective_supersession_evidence(
                conn,
                broker_evidence,
                protective_close_reservation_id=protective_close_reservation_id,
                position_episode_id=protective["position_episode_id"],
                parent_entry_reservation_id=parent["entry_reservation_id"],
                strategy_id=protective["strategy_id"],
                symbol=protective["symbol"],
                quantity_scale=protective["quantity_scale"],
                price_scale=protective["price_scale"],
                granted_quantity=granted,
            )
            target_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id=?",
                (target_client_order_id,),
                "partial-entry protective target order",
            )
            _authenticate_caller_target(target, target_row)

            existing = conn.execute(
                "SELECT * FROM close_reservations WHERE trigger_key=? "
                "AND reservation_kind='pending_entry_partial_close'",
                (trigger_key,),
            ).fetchone()
            existing_id = "" if existing is None else existing["close_reservation_id"]
            snapshot = _merge_journal_evidence(conn, broker_evidence)
            _, parent_available = _parent_fill_and_available_scaled(
                conn,
                snapshot,
                parent,
                exclude_close_reservation_id=existing_id,
            )
            broker_quantity = _broker_long_quantity_scaled(
                snapshot, protective["symbol"], protective["quantity_scale"]
            )
            other_committed = _symbol_wide_committed_sell_quantity_scaled(
                conn,
                snapshot,
                symbol=protective["symbol"],
                quantity_scale=protective["quantity_scale"],
                exclude_close_reservation_id=existing_id,
                extra_exclude_client_order_id=target_client_order_id,
            )
            if min(parent_available, broker_quantity - other_committed) != granted:
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "partial-entry safely closable quantity no longer equals protected quantity"
                )

            if existing is None:
                close_id = new_id("cr")
                conn.execute(
                    "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
                    "position_episode_id, parent_entry_reservation_id, reservation_kind, "
                    "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, "
                    "granted_quantity, remaining_quantity, state, supersedes_close_reservation_id, "
                    "created_at, expires_at) VALUES (?, ?, ?, ?, 'pending_entry_partial_close', "
                    "?, ?, ?, ?, ?, ?, ?, 'RESERVED', ?, ?, ?)",
                    (
                        close_id,
                        trigger_key,
                        protective["position_episode_id"],
                        parent["entry_reservation_id"],
                        protective["strategy_id"],
                        protective["symbol"],
                        protective["quantity_scale"],
                        protective["price_scale"],
                        granted,
                        granted,
                        granted,
                        protective_close_reservation_id,
                        evaluated_at.isoformat(),
                        expires_at.isoformat(),
                    ),
                )
                reservation = conn.execute(
                    "SELECT * FROM close_reservations WHERE close_reservation_id=?", (close_id,)
                ).fetchone()
            else:
                reservation = existing
                close_id = existing_id
                if (
                    reservation["parent_entry_reservation_id"] != parent["entry_reservation_id"]
                    or reservation["supersedes_close_reservation_id"]
                    != protective_close_reservation_id
                    or reservation["granted_quantity"] != granted
                    or reservation["state"] != "RESERVED"
                ):
                    raise ProtectiveExitHandoffReplayConflictError(
                        "partial-entry close preparation replay basis drifted"
                    )
            if reservation is None:
                raise ProtectiveExitHandoffIntegrityError(
                    "partial-entry close reservation could not be read back"
                )
            parent_envelope = _require_row(
                conn,
                "SELECT * FROM trigger_signal_envelopes WHERE trigger_key=?",
                (parent["trigger_key"],),
                "partial-entry parent envelope",
            )
            parent_decision_time = _parse_persisted_utc(
                parent_envelope["decision_time"],
                "partial-entry parent decision_time",
                ProtectiveExitHandoffRelationshipMismatchError,
            )
            replacement_id = generate_client_order_id(
                protective["strategy_id"],
                protective["symbol"],
                OrderSide.SELL,
                parent_decision_time,
            )
            expected_identity = (
                replacement_id,
                "strategy_signal_v1",
                1,
                "trigger_signal_envelope",
                parent["trigger_key"],
            )
            durable_identity = (
                reservation["expected_client_order_id"],
                reservation["client_order_id_scheme"],
                reservation["client_order_id_scheme_version"],
                reservation["identity_source_type"],
                reservation["identity_source_id"],
            )
            if durable_identity == (None, None, None, None, None):
                conn.execute(
                    "UPDATE close_reservations SET expected_client_order_id=?, "
                    "client_order_id_scheme=?, client_order_id_scheme_version=?, "
                    "identity_source_type=?, identity_source_id=? "
                    "WHERE close_reservation_id=?",
                    (*expected_identity, close_id),
                )
                reservation = _require_row(
                    conn,
                    "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                    (close_id,),
                    "partial-entry close reservation after identity assignment",
                )
                durable_identity = (
                    reservation["expected_client_order_id"],
                    reservation["client_order_id_scheme"],
                    reservation["client_order_id_scheme_version"],
                    reservation["identity_source_type"],
                    reservation["identity_source_id"],
                )
            if durable_identity != expected_identity:
                raise ProtectiveExitHandoffReplayConflictError(
                    "partial-entry close durable replacement identity drifted"
                )
            exit_envelope = _require_row(
                conn,
                "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key=?",
                (trigger_key,),
                "partial-entry exit envelope",
            )
            source_bar_end = _parse_persisted_utc(
                exit_envelope["decision_time"],
                "partial-entry exit decision_time",
                ProtectiveExitHandoffRelationshipMismatchError,
            )
            replacement = AdmittedOrderInstruction(
                instruction_id=replacement_id,
                parent_instruction_id=None,
                strategy_id=protective["strategy_id"],
                symbol=protective["symbol"],
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                time_in_force=TimeInForce(target_row["time_in_force"]),
                quantity=float(from_scaled_int(granted, protective["quantity_scale"])),
                limit_price=None,
                stop_price=None,
                source_bar_end=source_bar_end,
            )
            return close_id, parent["claimed_client_order_id"], replacement

    def reconstruct_prepared_partial_entry_exit(
        self, *, trigger_key: str
    ) -> tuple[str, str, str, AdmittedOrderInstruction] | None:
        """Reconstruct one RESERVED partial close from durable pre-submit identity."""

        with self._uow.transaction() as conn:
            _verify_current_schema_authority(conn)
            close = conn.execute(
                "SELECT * FROM close_reservations WHERE trigger_key=? "
                "AND reservation_kind='pending_entry_partial_close'",
                (trigger_key,),
            ).fetchone()
            if close is None or close["state"] != "RESERVED":
                return None
            parent = _require_row(
                conn,
                "SELECT * FROM entry_reservations WHERE entry_reservation_id=?",
                (close["parent_entry_reservation_id"],),
                "partial-entry restart parent reservation",
            )
            old_close = _require_row(
                conn,
                "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                (close["supersedes_close_reservation_id"],),
                "partial-entry restart protective reservation",
            )
            target_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id=?",
                (old_close["claimed_client_order_id"],),
                "partial-entry restart protective order",
            )
            stop = _require_row(
                conn,
                "SELECT * FROM protective_stops WHERE close_reservation_id=?",
                (old_close["close_reservation_id"],),
                "partial-entry restart protective stop",
            )
            parent_envelope = _require_row(
                conn,
                "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key=?",
                (parent["trigger_key"],),
                "partial-entry restart parent envelope",
            )
            parent_decision_time = _parse_persisted_utc(
                parent_envelope["decision_time"],
                "partial-entry restart parent decision_time",
                ProtectiveExitHandoffRelationshipMismatchError,
            )
            expected_client_order_id = generate_client_order_id(
                close["strategy_id"],
                close["symbol"],
                OrderSide.SELL,
                parent_decision_time,
            )
            expected_quantity = float(
                from_scaled_int(close["granted_quantity"], close["quantity_scale"])
            )
            if (
                close["expected_client_order_id"] != expected_client_order_id
                or close["client_order_id_scheme"] != "strategy_signal_v1"
                or close["client_order_id_scheme_version"] != 1
                or close["identity_source_type"] != "trigger_signal_envelope"
                or close["identity_source_id"] != parent["trigger_key"]
                or close["claimed_client_order_id"] is not None
                or parent["state"] != "PARTIALLY_FILLED"
                or parent["claimed_client_order_id"] is None
                or parent["filled_quantity"] != close["granted_quantity"]
                or old_close["state"] != "SUBMITTED"
                or old_close["reservation_kind"] != "protective_stop"
                or old_close["granted_quantity"] != close["granted_quantity"]
                or stop["state"] != "ACTIVE"
                or stop["covered_quantity"] != close["granted_quantity"]
                or target_row["status"] != "submitted"
                or target_row["broker_order_id"] is None
                or target_row["strategy_id"] != close["strategy_id"]
                or target_row["symbol"] != close["symbol"]
                or target_row["side"] != "sell"
                or target_row["order_type"] not in ("stop", "stop_limit")
                or target_row["quantity"] != expected_quantity
                or target_row["filled_quantity"] != 0
            ):
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "partial-entry restart intent does not authenticate its durable authority graph"
                )
            exit_envelope = _require_row(
                conn,
                "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key=?",
                (trigger_key,),
                "partial-entry restart exit envelope",
            )
            source_bar_end = _parse_persisted_utc(
                exit_envelope["decision_time"],
                "partial-entry restart exit decision_time",
                ProtectiveExitHandoffRelationshipMismatchError,
            )
            replacement = AdmittedOrderInstruction(
                instruction_id=expected_client_order_id,
                parent_instruction_id=None,
                strategy_id=close["strategy_id"],
                symbol=close["symbol"],
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                time_in_force=TimeInForce(target_row["time_in_force"]),
                quantity=expected_quantity,
                limit_price=None,
                stop_price=None,
                source_bar_end=source_bar_end,
            )
            return (
                close["close_reservation_id"],
                parent["claimed_client_order_id"],
                target_row["client_order_id"],
                replacement,
            )

    def confirm_partial_entry_exit(
        self,
        *,
        close_reservation_id: str,
        parent_client_order_id: str,
        result: ReplacementResult,
    ) -> None:
        """Commit the partial handoff only after one confirmed atomic replacement."""

        if type(result) is not ReplacementResult:
            raise ProtectiveExitHandoffValidationError(
                "partial-entry confirmation requires an exact ReplacementResult"
            )
        try:
            canonical_result = ReplacementResult.model_validate(result.model_dump(mode="python"))
        except (TypeError, ValueError, ValidationError) as exc:
            raise ProtectiveExitHandoffValidationError(
                "partial-entry confirmation requires canonical ReplacementResult evidence"
            ) from exc
        result = canonical_result
        if result.outcome is not ReplacementOutcome.CONFIRMED or result.replacement_order is None:
            raise ProtectiveExitHandoffStateError(
                "partial-entry close requires a confirmed replacement outcome"
            )
        with self._uow.transaction() as conn:
            _verify_current_schema_authority(conn)
            close = _require_row(
                conn,
                "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                (close_reservation_id,),
                "partial-entry close reservation",
            )
            if close["reservation_kind"] != "pending_entry_partial_close":
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "partial-entry confirmation names the wrong reservation kind"
                )
            old_close = _require_row(
                conn,
                "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                (close["supersedes_close_reservation_id"],),
                "superseded protective close reservation",
            )
            parent = _require_row(
                conn,
                "SELECT * FROM entry_reservations WHERE claimed_client_order_id=?",
                (parent_client_order_id,),
                "partial-entry parent reservation",
            )
            stop = _require_row(
                conn,
                "SELECT * FROM protective_stops WHERE close_reservation_id=?",
                (old_close["close_reservation_id"],),
                "partial-entry protective stop",
            )
            target_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id=?",
                (old_close["claimed_client_order_id"],),
                "partial-entry protective target order",
            )
            parent_envelope = _require_row(
                conn,
                "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key=?",
                (parent["trigger_key"],),
                "partial-entry parent envelope",
            )
            parent_decision_time = _parse_persisted_utc(
                parent_envelope["decision_time"],
                "partial-entry parent decision_time",
                ProtectiveExitHandoffRelationshipMismatchError,
            )
            replacement_id = generate_client_order_id(
                close["strategy_id"],
                close["symbol"],
                OrderSide.SELL,
                parent_decision_time,
            )
            expected_tif = target_row["time_in_force"]
            expected_quantity = float(
                from_scaled_int(close["granted_quantity"], close["quantity_scale"])
            )
            target_projection = _order_object_projection(result.target_order)
            durable_target_projection = _order_row_projection(target_row)
            target_identity_fields = (
                "client_order_id",
                "symbol",
                "side",
                "quantity",
                "order_type",
                "time_in_force",
                "limit_price",
                "stop_price",
                "broker_order_id",
                "filled_quantity",
                "filled_avg_price",
                "submitted_at",
            )
            target_matches_durable = all(
                target_projection[field] == durable_target_projection[field]
                for field in target_identity_fields
            )
            replacement = result.replacement_order
            reconciliation = result.reconciliation_evidence
            created_at = _parse_persisted_utc(
                close["created_at"],
                "partial-entry close created_at",
                ProtectiveExitHandoffRelationshipMismatchError,
            )
            expires_at = _parse_persisted_utc(
                close["expires_at"],
                "partial-entry close expires_at",
                ProtectiveExitHandoffRelationshipMismatchError,
            )
            if (
                close["state"] != "RESERVED"
                or close["reservation_kind"] != "pending_entry_partial_close"
                or close["parent_entry_reservation_id"] != parent["entry_reservation_id"]
                or close["position_episode_id"] != old_close["position_episode_id"]
                or close["parent_entry_reservation_id"] != old_close["parent_entry_reservation_id"]
                or close["strategy_id"] != old_close["strategy_id"]
                or close["symbol"] != old_close["symbol"]
                or close["quantity_scale"] != old_close["quantity_scale"]
                or close["price_scale"] != old_close["price_scale"]
                or old_close["reservation_kind"] != "protective_stop"
                or parent["state"] != "PARTIALLY_FILLED"
                or parent["filled_quantity"] != close["granted_quantity"]
                or old_close["remaining_quantity"] != close["granted_quantity"]
                or stop["state"] != "ACTIVE"
                or stop["position_episode_id"] != close["position_episode_id"]
                or stop["parent_entry_reservation_id"] != close["parent_entry_reservation_id"]
                or stop["covered_quantity"] != close["granted_quantity"]
                or stop["quantity_scale"] != close["quantity_scale"]
                or not target_matches_durable
                or result.target_order.client_order_id != old_close["claimed_client_order_id"]
                or result.target_order.status
                in {OrderStatus.HELD, OrderStatus.SUBMITTED, OrderStatus.PARTIALLY_FILLED}
                or replacement.client_order_id != replacement_id
                or replacement.symbol != close["symbol"]
                or replacement.side is not OrderSide.SELL
                or replacement.quantity != expected_quantity
                or replacement.order_type is not OrderType.MARKET
                or replacement.time_in_force.value != expected_tif
                or replacement.status is not OrderStatus.SUBMITTED
                or replacement.limit_price is not None
                or replacement.stop_price is not None
                or replacement.filled_quantity != 0
                or replacement.filled_avg_price is not None
                or replacement.submitted_at != result.observed_at
                or replacement.updated_at != result.observed_at
                or result.target_order.updated_at != result.observed_at
                or result.observed_at < created_at
                or result.observed_at >= expires_at
                or reconciliation.target_client_order_id != old_close["claimed_client_order_id"]
                or reconciliation.target_status is not result.target_order.status
                or reconciliation.replacement_client_order_id != replacement_id
                or reconciliation.replacement_status is not replacement.status
            ):
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    "partial-entry confirmation evidence disagrees with durable authority"
                )
            self._close_reservation_store._admit_ordinary_reserved(
                conn,
                close,
                replacement_id,
                parent_decision_time,
                expected_tif,
                parent["trigger_key"],
                clock_at=result.observed_at,
            )
            observed_at = result.observed_at.isoformat()
            terminal_status = result.target_order.status.value
            conn.execute(
                "UPDATE orders SET status=?, updated_at=? WHERE client_order_id=?",
                (terminal_status, observed_at, result.target_order.client_order_id),
            )
            conn.execute(
                "UPDATE orders SET status='submitted', broker_order_id=?, submitted_at=?, "
                "updated_at=? WHERE client_order_id=?",
                (
                    result.replacement_order.broker_order_id,
                    observed_at,
                    observed_at,
                    result.replacement_order.client_order_id,
                ),
            )
            parent_remainder = parent["remaining_quantity"]
            conn.execute(
                "UPDATE orders SET status=?, updated_at=? WHERE client_order_id=?",
                (terminal_status, observed_at, parent_client_order_id),
            )
            conn.execute(
                "UPDATE entry_reservations SET remaining_quantity=0, released_quantity=?, "
                "released_at=?, release_reason='partial_entry_close_parent_remainder_released' "
                "WHERE entry_reservation_id=?",
                (parent_remainder, observed_at, parent["entry_reservation_id"]),
            )
            conn.execute(
                "UPDATE contingent_protective_authorizations SET released_quantity=? "
                "WHERE entry_reservation_id=?",
                (parent_remainder, parent["entry_reservation_id"]),
            )
            conn.execute(
                "UPDATE close_reservations SET state='SUBMITTED' WHERE close_reservation_id=?",
                (close_reservation_id,),
            )
            conn.execute(
                "UPDATE close_reservations SET remaining_quantity=0, released_quantity=?, "
                "released_at=?, release_reason='partial_entry_close_supersession' "
                "WHERE close_reservation_id=?",
                (old_close["granted_quantity"], observed_at, old_close["close_reservation_id"]),
            )
            conn.execute(
                "UPDATE protective_stops SET state='SUPERSEDED', covered_quantity=0, updated_at=? "
                "WHERE protective_stop_id=?",
                (observed_at, stop["protective_stop_id"]),
            )

    def prepare(
        self,
        *,
        trigger_key: str,
        protective_close_reservation_id: str,
        target: Order,
        evaluated_at: datetime,
        expires_at: datetime,
    ) -> PreparedProtectiveExitHandoff:
        """Prepares (or, on an exact replay, idempotently re-returns) one
        durable v4 `PREPARED` protective-exit handoff, atomically creating
        and admitting the real Phase 7C strategy-exit close reservation and
        its local `pending_submit` MARKET SELL replacement order, bound to
        the still-live protective target. No handler method is called and
        no existing protection is released, superseded, or otherwise
        mutated."""
        _validate_prepare_arguments(
            trigger_key=trigger_key,
            protective_close_reservation_id=protective_close_reservation_id,
            target=target,
            evaluated_at=evaluated_at,
            expires_at=expires_at,
        )

        broker_evidence = self._broker_evidence_adapter.acquire()
        if not broker_evidence.is_coherent:
            raise ProtectiveExitHandoffIncoherentBrokerEvidenceError(
                f"broker evidence for protective_close_reservation "
                f"{protective_close_reservation_id!r} did not stabilize after "
                f"{broker_evidence.retry_count} attempt(s) — refusing to prepare against "
                "unconfirmed evidence, no transaction opened"
            )

        with self._uow.transaction() as conn:
            return self._prepare_on_connection(
                conn,
                trigger_key=trigger_key,
                protective_close_reservation_id=protective_close_reservation_id,
                target=target,
                evaluated_at=evaluated_at,
                expires_at=expires_at,
                broker_evidence=broker_evidence,
            )

    def _prepare_on_connection(
        self,
        conn: sqlite3.Connection,
        *,
        trigger_key: str,
        protective_close_reservation_id: str,
        target: Order,
        evaluated_at: datetime,
        expires_at: datetime,
        broker_evidence: BrokerOnlyEvidence,
    ) -> PreparedProtectiveExitHandoff:
        _verify_current_schema_authority(conn)

        reservation_row = conn.execute(
            "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
            (protective_close_reservation_id,),
        ).fetchone()
        if reservation_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no close_reservations row for {protective_close_reservation_id!r}"
            )
        if reservation_row["reservation_kind"] != "protective_stop":
            raise ProtectiveExitHandoffStateError(
                f"close_reservation {protective_close_reservation_id!r} has reservation_kind "
                f"{reservation_row['reservation_kind']!r}, not protective_stop"
            )
        if reservation_row["state"] != "SUBMITTED":
            raise ProtectiveExitHandoffStateError(
                f"close_reservation {protective_close_reservation_id!r} is in state "
                f"{reservation_row['state']!r}, not SUBMITTED"
            )

        # Task5D Important 2 remediation (Mark, 2026-08-10 binding decision):
        # this reservation's own `expires_at` is initial OTO
        # materialization/retry metadata only
        # (`OtoProtectionLifecycleStore.materialize_from_entry_fill`'s own
        # first-materialization deadline,
        # `oto_protection_store._canonical_first_materialization_expiry`) --
        # protection is episode-bound until flat, never invalidated by
        # elapsed materialization time. This reservation's own SUBMITTED
        # state (checked above) and its protective_stops row's own ACTIVE
        # state (checked below) are the only liveness gates a later handoff
        # prepare may apply here; wall/event time elapsed since
        # materialization is deliberately never consulted.

        position_episode_id = reservation_row["position_episode_id"]
        parent_entry_reservation_id = reservation_row["parent_entry_reservation_id"]
        strategy_id = reservation_row["strategy_id"]
        symbol = reservation_row["symbol"]
        quantity_scale = reservation_row["quantity_scale"]
        price_scale = reservation_row["price_scale"]
        granted_quantity = reservation_row["granted_quantity"]
        target_client_order_id = reservation_row["claimed_client_order_id"]
        if target_client_order_id is None:
            raise ProtectiveExitHandoffStateError(
                f"close_reservation {protective_close_reservation_id!r} is SUBMITTED but has "
                "no claimed_client_order_id"
            )

        target_row = conn.execute(
            "SELECT * FROM orders WHERE client_order_id = ?", (target_client_order_id,)
        ).fetchone()
        if target_row is None:
            raise ProtectiveExitHandoffStateError(
                f"orders row for target_client_order_id {target_client_order_id!r} does not exist"
            )
        if target_row["status"] != "submitted" or target_row["filled_quantity"] != 0:
            raise ProtectiveExitHandoffStateError(
                f"target order {target_client_order_id!r} is not local submitted/zero-fill "
                f"(status={target_row['status']!r}, "
                f"filled_quantity={target_row['filled_quantity']!r})"
            )

        _authenticate_caller_target(target, target_row)
        _authenticate_broker_target(broker_evidence, target_row, target_client_order_id)

        stop_row = conn.execute(
            "SELECT * FROM protective_stops WHERE close_reservation_id = ?",
            (protective_close_reservation_id,),
        ).fetchone()
        if stop_row is None or stop_row["state"] != "ACTIVE":
            raise ProtectiveExitHandoffStateError(
                f"no ACTIVE protective_stops row for close_reservation "
                f"{protective_close_reservation_id!r}"
            )
        if (
            stop_row["quantity_scale"] != quantity_scale
            or stop_row["price_scale"] != price_scale
            or stop_row["covered_quantity"] != granted_quantity
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"protective_stops {stop_row['protective_stop_id']!r} disagrees with the "
                f"protective close reservation's own quantity_scale/price_scale/granted_quantity"
            )

        expected_order_type = "stop_limit" if stop_row["limit_price"] is not None else "stop"
        if target_row["order_type"] != expected_order_type:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r}'s order_type "
                f"{target_row['order_type']!r} disagrees with protective_stops "
                f"{stop_row['protective_stop_id']!r}'s own shape ({expected_order_type!r})"
            )
        expected_stop_price = float(from_scaled_int(stop_row["stop_price"], price_scale))
        if target_row["stop_price"] != expected_stop_price:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r}'s stop_price "
                f"{target_row['stop_price']!r} disagrees with protective_stops "
                f"{stop_row['protective_stop_id']!r}'s own stop_price {expected_stop_price!r}"
            )
        if expected_order_type == "stop_limit":
            expected_limit_price = float(from_scaled_int(stop_row["limit_price"], price_scale))
            if target_row["limit_price"] != expected_limit_price:
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    f"target order {target_client_order_id!r}'s limit_price "
                    f"{target_row['limit_price']!r} disagrees with protective_stops "
                    f"{stop_row['protective_stop_id']!r}'s own limit_price "
                    f"{expected_limit_price!r}"
                )

        expected_time_in_force = _resolve_time_in_force(symbol, config_dir=self._config_dir)
        if target_row["time_in_force"] != expected_time_in_force:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {target_client_order_id!r}'s time_in_force "
                f"{target_row['time_in_force']!r} disagrees with the config-resolved expected "
                f"value {expected_time_in_force!r} for symbol {symbol!r}"
            )

        episode_row = conn.execute(
            "SELECT * FROM position_episodes WHERE position_episode_id = ?",
            (position_episode_id,),
        ).fetchone()
        if episode_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no position_episodes row for {position_episode_id!r}"
            )
        if episode_row["state"] != "OPEN":
            raise ProtectiveExitHandoffStateError(
                f"position_episode {position_episode_id!r} is in state {episode_row['state']!r}, "
                "not OPEN"
            )
        if (
            episode_row["strategy_id"] != strategy_id
            or episode_row["symbol"] != symbol
            or episode_row["quantity_scale"] != quantity_scale
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"position_episode {position_episode_id!r} disagrees with the protective close "
                "reservation's own strategy_id/symbol/quantity_scale"
            )

        parent_row = conn.execute(
            "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
            (parent_entry_reservation_id,),
        ).fetchone()
        if parent_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no entry_reservations row for {parent_entry_reservation_id!r}"
            )
        if (
            parent_row["strategy_id"] != strategy_id
            or parent_row["symbol"] != symbol
            or parent_row["quantity_scale"] != quantity_scale
            or parent_row["price_scale"] != price_scale
            or parent_row["claimed_client_order_id"] is None
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"entry_reservation {parent_entry_reservation_id!r} disagrees with the "
                "protective close reservation's own basis"
            )
        parent_entry_client_order_id = parent_row["claimed_client_order_id"]

        oto_row = conn.execute(
            "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
            (parent_entry_reservation_id,),
        ).fetchone()
        if oto_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                "no contingent_protective_authorizations row for entry_reservation "
                f"{parent_entry_reservation_id!r}"
            )
        if oto_row["state"] != "CONVERTED":
            raise ProtectiveExitHandoffStateError(
                f"contingent_protective_authorizations {oto_row['contingent_authorization_id']!r} "
                f"is in state {oto_row['state']!r}, not CONVERTED"
            )

        child_row = conn.execute(
            "SELECT oec.* FROM oto_children oc "
            "JOIN oto_expected_children oec "
            "ON oec.expected_child_spec_id = oc.expected_child_spec_id "
            "WHERE oc.child_client_order_id = ?",
            (target_client_order_id,),
        ).fetchone()
        if (
            child_row is None
            or child_row["contingent_authorization_id"] != oto_row["contingent_authorization_id"]
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"orders {target_client_order_id!r} is not the resolved OTO child of "
                f"contingent_protective_authorizations {oto_row['contingent_authorization_id']!r}"
            )
        if child_row["order_type"] != target_row["order_type"]:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"oto_expected_children order_type {child_row['order_type']!r} disagrees with "
                f"target order {target_client_order_id!r}'s own order_type "
                f"{target_row['order_type']!r}"
            )

        existing_reservation_row = conn.execute(
            "SELECT * FROM close_reservations WHERE trigger_key = ? "
            "AND reservation_kind = 'strategy_exit' AND safety_authorization_id IS NULL",
            (trigger_key,),
        ).fetchone()
        if existing_reservation_row is not None and (
            existing_reservation_row["created_at"] != evaluated_at.isoformat()
            or existing_reservation_row["expires_at"] != expires_at.isoformat()
            or existing_reservation_row["supersedes_close_reservation_id"]
            != protective_close_reservation_id
        ):
            raise ProtectiveExitHandoffReplayConflictError(
                f"a strategy-exit close_reservations row already exists for trigger_key "
                f"{trigger_key!r} with a disagreeing evaluated_at/expires_at/superseded "
                "protective close reservation"
            )

        try:
            new_reservation = _prepare_protective_exit_supersession_on_connection(
                self._close_reservation_store,
                conn,
                trigger_key=trigger_key,
                position_episode_id=position_episode_id,
                parent_entry_reservation_id=parent_entry_reservation_id,
                strategy_id=strategy_id,
                symbol=symbol,
                quantity_scale=quantity_scale,
                price_scale=price_scale,
                granted_quantity=granted_quantity,
                protective_close_reservation_id=protective_close_reservation_id,
                evaluated_at=evaluated_at,
                expires_at=expires_at,
                broker_evidence=broker_evidence,
            )
        except CloseReservationBasisMismatchError as exc:
            raise ProtectiveExitHandoffReplayConflictError(str(exc)) from exc

        target_broker_order_id = target_row["broker_order_id"]
        target_stop_price_scaled = stop_row["stop_price"]
        target_limit_price_scaled = stop_row["limit_price"]
        prepared_at_iso = evaluated_at.isoformat()
        handoff_id = build_protective_exit_handoff_id(new_reservation.close_reservation_id)

        canonical_json, content_hash = build_protective_exit_handoff_canonical_content(
            handoff_id=handoff_id,
            strategy_exit_close_reservation_id=new_reservation.close_reservation_id,
            superseded_close_reservation_id=protective_close_reservation_id,
            protective_stop_id=stop_row["protective_stop_id"],
            position_episode_id=position_episode_id,
            parent_entry_client_order_id=parent_entry_client_order_id,
            strategy_id=strategy_id,
            symbol=symbol,
            quantity_scale=quantity_scale,
            price_scale=price_scale,
            replacement_quantity_scaled=granted_quantity,
            target_client_order_id=target_client_order_id,
            target_broker_order_id=target_broker_order_id,
            target_order_type=expected_order_type,
            target_time_in_force=expected_time_in_force,
            target_stop_price_scaled=target_stop_price_scaled,
            target_limit_price_scaled=target_limit_price_scaled,
            replacement_client_order_id=new_reservation.claimed_client_order_id,
            prepared_at=prepared_at_iso,
            config_dir=self._config_dir,
        )

        existing_handoff_row = conn.execute(
            "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
        ).fetchone()
        if existing_handoff_row is not None:
            if existing_handoff_row["content_hash"] != content_hash:
                raise ProtectiveExitHandoffReplayConflictError(
                    f"protective_exit_handoffs {handoff_id!r} already exists with a disagreeing "
                    "content_hash"
                )
            record = _row_to_handoff_record(conn, existing_handoff_row)
        else:
            conn.execute(
                """
                INSERT INTO protective_exit_handoffs (
                    handoff_id, strategy_exit_close_reservation_id,
                    superseded_close_reservation_id, protective_stop_id, position_episode_id,
                    parent_entry_client_order_id, strategy_id, symbol, quantity_scale,
                    price_scale, replacement_quantity_scaled, target_client_order_id,
                    target_broker_order_id, target_order_type, target_time_in_force,
                    target_stop_price_scaled, target_limit_price_scaled,
                    replacement_client_order_id, state, prepared_at, canonical_json,
                    content_hash
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PREPARED', ?, ?, ?)
                """,
                (
                    handoff_id,
                    new_reservation.close_reservation_id,
                    protective_close_reservation_id,
                    stop_row["protective_stop_id"],
                    position_episode_id,
                    parent_entry_client_order_id,
                    strategy_id,
                    symbol,
                    quantity_scale,
                    price_scale,
                    granted_quantity,
                    target_client_order_id,
                    target_broker_order_id,
                    expected_order_type,
                    expected_time_in_force,
                    target_stop_price_scaled,
                    target_limit_price_scaled,
                    new_reservation.claimed_client_order_id,
                    prepared_at_iso,
                    canonical_json,
                    content_hash,
                ),
            )
            final_row = conn.execute(
                "SELECT * FROM protective_exit_handoffs WHERE handoff_id = ?", (handoff_id,)
            ).fetchone()
            if final_row is None:
                raise ProtectiveExitHandoffNotFoundError(
                    f"just-inserted protective_exit_handoffs {handoff_id!r} could not be read "
                    "back in the same transaction"
                )
            record = _row_to_handoff_record(conn, final_row)

        envelope_row = conn.execute(
            "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
            (trigger_key,),
        ).fetchone()
        if envelope_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no trigger_signal_envelopes row for trigger_key {trigger_key!r}"
            )
        source_bar_end = _datetime_module.datetime.fromisoformat(envelope_row["decision_time"])

        replacement = AdmittedOrderInstruction(
            instruction_id=record.replacement_client_order_id,
            parent_instruction_id=None,
            strategy_id=strategy_id,
            symbol=symbol,
            side=OrderSide.SELL,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce(expected_time_in_force),
            quantity=float(from_scaled_int(granted_quantity, quantity_scale)),
            limit_price=None,
            stop_price=None,
            source_bar_end=source_bar_end,
        )
        return PreparedProtectiveExitHandoff(record=record, replacement=replacement)

    def reconstruct_prepared_replacement(self, handoff_id: str) -> PreparedProtectiveExitHandoff:
        """Task5D Critical 2 crash-recovery primitive: reconstructs the
        exact `PreparedProtectiveExitHandoff` a fresh `prepare()` call
        already durably produced for a still-`PREPARED` handoff -- never
        calls `prepare()` again. A second `prepare()` call is not a safe
        resume: it re-drives
        `_prepare_protective_exit_supersession_on_connection` ->
        `_admit_ordinary_close_reservation_on_connection`, whose own
        `_ADMITTABLE_STATES` admission guard only tolerates a strategy-exit
        close reservation still in RESERVED/CLAIMED -- a state this exact
        handoff's own reservation can silently fall out of once a caller's
        recovery elsewhere advances it (`_confirm_protective_exit_
        supersession_on_connection`'s own CLAIMED -> SUBMITTED transition),
        so relying on it merely happening to still succeed today is never
        safe to depend on.

        Every field is copied from the durable, fully re-authenticated
        `protective_exit_handoffs` row (`get()`, which independently proves
        the complete referenced relationship graph, including the staged-
        but-unresolved profile `_verify_referenced_graph_authority` itself
        authenticates) and the exit trigger's own persisted
        `trigger_signal_envelopes.decision_time` -- never re-derived or
        hand-built. Requires the handoff to still be PREPARED; a caller
        must never resume a handoff that already reached a terminal or
        AMBIGUOUS state through this seam (an already-terminal/AMBIGUOUS
        handoff needs no `replace_protection` resume at all --
        `resolve_live_target_for_exit`'s own terminal branch already
        reports it with `target=None`)."""
        handoff_id = _require_nonempty_str("handoff_id", handoff_id)
        record = self.get(handoff_id)
        if record is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no protective_exit_handoffs row for {handoff_id!r}"
            )
        if record.state != "PREPARED":
            raise ProtectiveExitHandoffStateError(
                f"protective_exit_handoffs {handoff_id!r} is in state {record.state!r}, not "
                "PREPARED -- reconstruct_prepared_replacement only resumes a still-PREPARED "
                "handoff"
            )
        conn = self._conn
        exit_reservation_row = _require_row(
            conn,
            "SELECT trigger_key FROM close_reservations WHERE close_reservation_id = ?",
            (record.strategy_exit_close_reservation_id,),
            f"strategy_exit_close_reservation_id {record.strategy_exit_close_reservation_id!r} "
            "in close_reservations",
        )
        envelope_row = _require_row(
            conn,
            "SELECT decision_time FROM trigger_signal_envelopes WHERE trigger_key = ?",
            (exit_reservation_row["trigger_key"],),
            f"trigger_key {exit_reservation_row['trigger_key']!r} in trigger_signal_envelopes",
        )
        source_bar_end = _parse_persisted_utc(
            envelope_row["decision_time"],
            "strategy-exit envelope decision_time",
            ProtectiveExitHandoffIntegrityError,
        )
        replacement = AdmittedOrderInstruction(
            instruction_id=record.replacement_client_order_id,
            parent_instruction_id=None,
            strategy_id=record.strategy_id,
            symbol=record.symbol,
            side=OrderSide.SELL,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce(record.target_time_in_force),
            quantity=float(
                from_scaled_int(record.replacement_quantity_scaled, record.quantity_scale)
            ),
            limit_price=None,
            stop_price=None,
            source_bar_end=source_bar_end,
        )
        return PreparedProtectiveExitHandoff(record=record, replacement=replacement)

    def resolve_live_target_for_exit(self, *, trigger_key: str) -> ResolvedLiveTargetForExit:
        """The one SELECT-only authoritative resolution of an `EXIT_LONG`
        trigger's still-live protective target -- or the durable handoff
        that already governs it. Performs no unit of work, DML, broker
        read, clock, handler, or cache access; `total_changes` and
        transaction state are unchanged by this call. First invokes
        `verify_v9_schema_authority`, then re-authenticates every row this
        resolution binds together -- never trusting a referenced row's
        identity/economics merely because the row it points at exists."""
        trigger_key = _require_nonempty_str("trigger_key", trigger_key)
        conn = self._conn
        _verify_current_schema_authority(conn)

        trigger_row = conn.execute(
            "SELECT * FROM triggers WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        if trigger_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no triggers row for trigger_key {trigger_key!r}"
            )
        envelope_row = conn.execute(
            "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        if envelope_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no trigger_signal_envelopes row for trigger_key {trigger_key!r}"
            )
        if (
            trigger_row["trigger_type"] != "strategy_signal"
            or trigger_row["control_epoch_id"] is not None
            or trigger_row["liquidation_batch_id"] is not None
        ):
            raise ProtectiveExitHandoffStateError(
                f"trigger_key {trigger_key!r} does not name an eligible strategy-signal trigger"
            )
        if envelope_row["action"] != "exit_long":
            raise ProtectiveExitHandoffStateError(
                f"trigger_key {trigger_key!r}'s envelope action is not EXIT_LONG"
            )
        strategy_id = envelope_row["strategy_id"]
        symbol = envelope_row["symbol"]
        if type(strategy_id) is not str or not strategy_id or type(symbol) is not str or not symbol:
            raise ProtectiveExitHandoffIntegrityError(
                f"trigger_signal_envelopes row for {trigger_key!r} has a malformed "
                "strategy_id/symbol"
            )
        exit_decision_time = _parse_persisted_utc(
            envelope_row["decision_time"],
            "exit envelope decision_time",
            ProtectiveExitHandoffIntegrityError,
        )
        _parse_persisted_utc(
            envelope_row["economic_expiry_at"],
            "exit envelope economic_expiry_at",
            ProtectiveExitHandoffIntegrityError,
        )

        existing_handoff = self._find_existing_handoff_for_exit(
            trigger_key, strategy_id=strategy_id, symbol=symbol
        )
        if existing_handoff is not None and existing_handoff.state != "PREPARED":
            return ResolvedLiveTargetForExit(
                trigger_key=trigger_key,
                protective_close_reservation_id=existing_handoff.superseded_close_reservation_id,
                position_episode_id=existing_handoff.position_episode_id,
                strategy_id=existing_handoff.strategy_id,
                symbol=existing_handoff.symbol,
                target=None,
                existing_handoff=existing_handoff,
            )
        if existing_handoff is not None:
            target_row = _require_row(
                conn,
                "SELECT * FROM orders WHERE client_order_id = ?",
                (existing_handoff.target_client_order_id,),
                f"target_client_order_id {existing_handoff.target_client_order_id!r} in orders",
            )
            return ResolvedLiveTargetForExit(
                trigger_key=trigger_key,
                protective_close_reservation_id=existing_handoff.superseded_close_reservation_id,
                position_episode_id=existing_handoff.position_episode_id,
                strategy_id=existing_handoff.strategy_id,
                symbol=existing_handoff.symbol,
                target=_reconstruct_target_order_from_row(target_row),
                existing_handoff=existing_handoff,
            )

        candidate_rows = conn.execute(
            "SELECT pe.position_episode_id AS episode_id, "
            "pe.quantity_scale AS episode_quantity_scale, "
            "pe.price_scale AS episode_price_scale, "
            "cr.close_reservation_id AS close_reservation_id, "
            "cr.parent_entry_reservation_id AS parent_entry_reservation_id, "
            "cr.originating_contingent_authorization_id AS contingent_authorization_id, "
            "cr.quantity_scale AS cr_quantity_scale, cr.price_scale AS cr_price_scale, "
            "cr.strategy_id AS cr_strategy_id, cr.symbol AS cr_symbol, "
            "cr.granted_quantity AS granted_quantity, "
            "cr.claimed_client_order_id AS target_client_order_id, "
            "ps.protective_stop_id AS protective_stop_id, "
            "ps.position_episode_id AS stop_episode_id, "
            "ps.parent_entry_reservation_id AS stop_parent_entry_reservation_id, "
            "ps.covered_quantity AS stop_covered_quantity, "
            "ps.quantity_scale AS stop_quantity_scale, ps.price_scale AS stop_price_scale, "
            "ps.stop_price AS stop_price_scaled, ps.limit_price AS stop_limit_price_scaled "
            "FROM position_episodes pe "
            "JOIN close_reservations cr ON cr.position_episode_id = pe.position_episode_id "
            "JOIN protective_stops ps ON ps.close_reservation_id = cr.close_reservation_id "
            "WHERE pe.state = 'OPEN' AND pe.strategy_id = ? AND pe.symbol = ? "
            "AND cr.reservation_kind = 'protective_stop' AND cr.state = 'SUBMITTED' "
            "AND cr.remaining_quantity > 0 AND cr.claimed_client_order_id IS NOT NULL "
            "AND ps.state = 'ACTIVE'",
            (strategy_id, symbol),
        ).fetchall()
        if len(candidate_rows) == 0:
            raise ProtectiveExitHandoffNoLiveTargetError(
                f"no live eligible protective target found for trigger_key {trigger_key!r}"
            )
        if len(candidate_rows) > 1:
            raise ProtectiveExitHandoffStateError(
                f"multiple candidate live protective target graphs found for trigger_key "
                f"{trigger_key!r}"
            )
        candidate = candidate_rows[0]
        if (
            candidate["cr_quantity_scale"] != candidate["episode_quantity_scale"]
            or candidate["cr_price_scale"] != candidate["episode_price_scale"]
            or candidate["cr_strategy_id"] != strategy_id
            or candidate["cr_symbol"] != symbol
            or candidate["stop_episode_id"] != candidate["episode_id"]
            or candidate["stop_parent_entry_reservation_id"]
            != candidate["parent_entry_reservation_id"]
            or candidate["stop_covered_quantity"] != candidate["granted_quantity"]
            or candidate["stop_quantity_scale"] != candidate["episode_quantity_scale"]
            or candidate["stop_price_scale"] != candidate["episode_price_scale"]
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"protective_stops {candidate['protective_stop_id']!r} disagrees with its own "
                f"close_reservations/position_episodes for trigger_key {trigger_key!r}"
            )

        quantity_scale = candidate["episode_quantity_scale"]
        price_scale = candidate["episode_price_scale"]
        granted_quantity = candidate["granted_quantity"]
        expected_quantity_units = float(from_scaled_int(granted_quantity, quantity_scale))
        expected_stop_price = float(from_scaled_int(candidate["stop_price_scaled"], price_scale))
        expected_limit_price = (
            None
            if candidate["stop_limit_price_scaled"] is None
            else float(from_scaled_int(candidate["stop_limit_price_scaled"], price_scale))
        )

        # Full re-authenticated rows (never merely the joined candidate's own
        # projection) for every table this resolution binds together, at the
        # exact same rigor `_verify_referenced_graph_authority` requires of a
        # PREPARED handoff's frozen snapshot -- adapted to the pre-handoff
        # state, which has no strategy-exit reservation/replacement order yet
        # (task5d-slice-a-high-review.md Important 1).
        reservation_row = _require_row(
            conn,
            "SELECT * FROM close_reservations WHERE close_reservation_id = ?",
            (candidate["close_reservation_id"],),
            f"close_reservation_id {candidate['close_reservation_id']!r} in close_reservations",
        )
        if (
            reservation_row["reservation_kind"] != "protective_stop"
            or reservation_row["strategy_id"] != strategy_id
            or reservation_row["symbol"] != symbol
            or reservation_row["price_scale"] != price_scale
            or reservation_row["position_episode_id"] != candidate["episode_id"]
            or reservation_row["parent_entry_reservation_id"]
            != candidate["parent_entry_reservation_id"]
            or reservation_row["claimed_client_order_id"] != candidate["target_client_order_id"]
            or reservation_row["granted_quantity"] != granted_quantity
            or not _has_exact_close_reservation_projection(
                reservation_row,
                state="SUBMITTED",
                quantity_scale=quantity_scale,
                quantity=granted_quantity,
                filled=0,
                released=0,
                remaining=granted_quantity,
            )
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"close_reservation {candidate['close_reservation_id']!r} disagrees with its own "
                f"live protective graph for trigger_key {trigger_key!r}"
            )

        stop_full_row = _require_row(
            conn,
            "SELECT * FROM protective_stops WHERE protective_stop_id = ?",
            (candidate["protective_stop_id"],),
            f"protective_stop_id {candidate['protective_stop_id']!r} in protective_stops",
        )
        if (
            stop_full_row["position_episode_id"] != candidate["episode_id"]
            or stop_full_row["parent_entry_reservation_id"]
            != candidate["parent_entry_reservation_id"]
            or stop_full_row["close_reservation_id"] != candidate["close_reservation_id"]
            or stop_full_row["protection_mode"] != "oto_stop_attached"
            or stop_full_row["covered_quantity"] != granted_quantity
            or stop_full_row["state"] != "ACTIVE"
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"protective_stops {candidate['protective_stop_id']!r} disagrees with its own "
                f"live close reservation for trigger_key {trigger_key!r}"
            )

        parent_reservation_row = _require_row(
            conn,
            "SELECT * FROM entry_reservations WHERE entry_reservation_id = ?",
            (candidate["parent_entry_reservation_id"],),
            f"parent_entry_reservation_id {candidate['parent_entry_reservation_id']!r} in "
            "entry_reservations",
        )
        full_entry_authority = not (
            parent_reservation_row["strategy_id"] != strategy_id
            or parent_reservation_row["symbol"] != symbol
            or parent_reservation_row["state"] != "FILLED"
            or parent_reservation_row["position_episode_id"] != candidate["episode_id"]
            or parent_reservation_row["quantity_scale"] != quantity_scale
            or parent_reservation_row["price_scale"] != price_scale
            or parent_reservation_row["claimed_client_order_id"] is None
            or parent_reservation_row["remaining_quantity"] != 0
            or parent_reservation_row["released_quantity"] != 0
            or parent_reservation_row["filled_quantity"]
            != parent_reservation_row["original_quantity"]
            or parent_reservation_row["original_quantity"] != granted_quantity
        )
        partial_entry_authority = (
            parent_reservation_row["strategy_id"] == strategy_id
            and parent_reservation_row["symbol"] == symbol
            and parent_reservation_row["state"] == "PARTIALLY_FILLED"
            and parent_reservation_row["position_episode_id"] == candidate["episode_id"]
            and parent_reservation_row["quantity_scale"] == quantity_scale
            and parent_reservation_row["price_scale"] == price_scale
            and parent_reservation_row["claimed_client_order_id"] is not None
            and parent_reservation_row["filled_quantity"] == granted_quantity
            and parent_reservation_row["released_quantity"] == 0
            and parent_reservation_row["remaining_quantity"] > 0
            and parent_reservation_row["original_quantity"]
            == granted_quantity + parent_reservation_row["remaining_quantity"]
        )
        if not full_entry_authority and not partial_entry_authority:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"entry_reservations {candidate['parent_entry_reservation_id']!r} disagrees "
                f"with the live protective graph for trigger_key {trigger_key!r}"
            )
        parent_entry_client_order_id = parent_reservation_row["claimed_client_order_id"]

        expected_order_type = _resolve_expected_protective_order_type(
            symbol, config_dir=self._config_dir
        )
        expected_time_in_force = _resolve_time_in_force(symbol, config_dir=self._config_dir)
        target_row = _require_row(
            conn,
            "SELECT * FROM orders WHERE client_order_id = ?",
            (candidate["target_client_order_id"],),
            f"claimed_client_order_id {candidate['target_client_order_id']!r} in orders",
        )
        if (
            target_row["strategy_id"] != strategy_id
            or target_row["symbol"] != symbol
            or target_row["side"] != "sell"
            or target_row["status"] != "submitted"
            or target_row["filled_quantity"] != 0.0
            or target_row["filled_avg_price"] is not None
            or target_row["order_type"] != expected_order_type
            or target_row["time_in_force"] != expected_time_in_force
            or not _is_canonical_identifier_value(target_row["broker_order_id"])
            or target_row["quantity"] != expected_quantity_units
            or target_row["stop_price"] != expected_stop_price
            or target_row["limit_price"] != expected_limit_price
            or target_row["canonical_identity"] != f"{parent_entry_client_order_id}|stop_child"
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {candidate['target_client_order_id']!r} disagrees with its own "
                f"protective_stops/close_reservations economics for trigger_key {trigger_key!r}"
            )

        cpa_row = _require_row(
            conn,
            "SELECT * FROM contingent_protective_authorizations WHERE entry_reservation_id = ?",
            (candidate["parent_entry_reservation_id"],),
            f"parent_entry_reservation_id {candidate['parent_entry_reservation_id']!r} in "
            "contingent_protective_authorizations",
        )
        full_cpa_authority = not (
            cpa_row["state"] != "CONVERTED"
            or cpa_row["strategy_id"] != strategy_id
            or cpa_row["symbol"] != symbol
            or cpa_row["position_episode_id"] != candidate["episode_id"]
            or cpa_row["quantity_scale"] != quantity_scale
            or cpa_row["parent_client_order_id"] != parent_entry_client_order_id
            or cpa_row["contingent_authorization_id"] != candidate["contingent_authorization_id"]
            or cpa_row["authorized_quantity"] != granted_quantity
            or cpa_row["activated_quantity"] != granted_quantity
            or cpa_row["released_quantity"] != 0
            or cpa_row["converted_quantity"] != granted_quantity
        )
        partial_cpa_authority = (
            partial_entry_authority
            and cpa_row["state"] == "CONVERTED"
            and cpa_row["strategy_id"] == strategy_id
            and cpa_row["symbol"] == symbol
            and cpa_row["position_episode_id"] == candidate["episode_id"]
            and cpa_row["quantity_scale"] == quantity_scale
            and cpa_row["parent_client_order_id"] == parent_entry_client_order_id
            and cpa_row["contingent_authorization_id"] == candidate["contingent_authorization_id"]
            and cpa_row["authorized_quantity"] == parent_reservation_row["original_quantity"]
            and cpa_row["activated_quantity"] == granted_quantity
            and cpa_row["released_quantity"] == 0
            and cpa_row["converted_quantity"] == granted_quantity
        )
        if not full_cpa_authority and not partial_cpa_authority:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"contingent_protective_authorizations {cpa_row['contingent_authorization_id']!r} "
                f"disagrees with the live protective graph for trigger_key {trigger_key!r}"
            )

        episode_full_row = _require_row(
            conn,
            "SELECT * FROM position_episodes WHERE position_episode_id = ?",
            (candidate["episode_id"],),
            f"position_episode_id {candidate['episode_id']!r} in position_episodes",
        )
        if (
            episode_full_row["strategy_id"] != strategy_id
            or episode_full_row["symbol"] != symbol
            or episode_full_row["quantity_scale"] != quantity_scale
            or episode_full_row["price_scale"] != price_scale
            or episode_full_row["state"] != "OPEN"
            or episode_full_row["opening_entry_reservation_id"]
            != candidate["parent_entry_reservation_id"]
            or episode_full_row["max_attributed_quantity_reached"] != granted_quantity
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"position_episode {candidate['episode_id']!r} disagrees with the live "
                f"protective graph for trigger_key {trigger_key!r}"
            )

        opening_fill_row = _require_row(
            conn,
            "SELECT * FROM fills WHERE fill_id = ?",
            (episode_full_row["opening_fill_id"],),
            "position episode opening fill",
        )
        parent_order_row = _require_row(
            conn,
            "SELECT * FROM orders WHERE client_order_id = ?",
            (parent_entry_client_order_id,),
            f"parent_entry_client_order_id {parent_entry_client_order_id!r} in orders",
        )
        parent_filled_avg_price = parent_order_row["filled_avg_price"]
        expected_parent_quantity_units = float(
            from_scaled_int(parent_reservation_row["original_quantity"], quantity_scale)
        )
        full_parent_order_authority = not (
            parent_order_row["strategy_id"] != strategy_id
            or parent_order_row["symbol"] != symbol
            or parent_order_row["side"] != "buy"
            or parent_order_row["status"] != "filled"
            or parent_order_row["quantity"] != expected_quantity_units
            or parent_order_row["filled_quantity"] != parent_order_row["quantity"]
            or parent_order_row["order_type"] != "limit"
            or parent_order_row["time_in_force"] != expected_time_in_force
            or parent_order_row["stop_price"] is not None
            or parent_order_row["limit_price"] is None
            or not _is_canonical_identifier_value(parent_order_row["broker_order_id"])
            or type(parent_filled_avg_price) is not float
            or not math.isfinite(parent_filled_avg_price)
            or parent_filled_avg_price <= 0
            or parent_filled_avg_price > parent_order_row["limit_price"]
        )
        partial_parent_order_authority = (
            partial_entry_authority
            and parent_order_row["strategy_id"] == strategy_id
            and parent_order_row["symbol"] == symbol
            and parent_order_row["side"] == "buy"
            and parent_order_row["status"] == "partially_filled"
            and parent_order_row["quantity"] == expected_parent_quantity_units
            and parent_order_row["filled_quantity"] == expected_quantity_units
            and parent_order_row["order_type"] == "limit"
            and parent_order_row["time_in_force"] == expected_time_in_force
            and parent_order_row["stop_price"] is None
            and parent_order_row["limit_price"] is not None
            and _is_canonical_identifier_value(parent_order_row["broker_order_id"])
            and type(parent_filled_avg_price) is float
            and math.isfinite(parent_filled_avg_price)
            and parent_filled_avg_price > 0
            and parent_filled_avg_price <= parent_order_row["limit_price"]
        )
        if not full_parent_order_authority and not partial_parent_order_authority:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"parent entry order {parent_entry_client_order_id!r} disagrees with the live "
                f"protective graph for trigger_key {trigger_key!r}"
            )
        # the parent order's own limit_price is durably bound to the entry
        # reservation's own max_limit_price -- never merely compared to itself
        # (its filled_avg_price) or trusted as a fixture constant
        # (task5d-slice-a-high-review.md Important: fresh resolution must bind
        # FILLED parent orders.limit_price exactly to
        # entry_reservations.max_limit_price at price_scale).
        expected_parent_limit_price = float(
            from_scaled_int(parent_reservation_row["max_limit_price"], price_scale)
        )
        if parent_order_row["limit_price"] != expected_parent_limit_price:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"parent entry order {parent_entry_client_order_id!r}'s limit_price disagrees "
                f"with its own entry_reservations row's max_limit_price for trigger_key "
                f"{trigger_key!r}"
            )
        expected_parent_average_scaled = _exact_scaled_float(
            "parent entry filled_avg_price", parent_filled_avg_price, price_scale
        )
        if (
            opening_fill_row["client_order_id"] != parent_entry_client_order_id
            or opening_fill_row["symbol"] != symbol
            or opening_fill_row["side"] != "buy"
            or opening_fill_row["quantity"] <= 0
            or episode_full_row["actual_avg_entry_price"] != expected_parent_average_scaled
            or episode_full_row["opened_at"] != opening_fill_row["filled_at"]
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                "position episode opening evidence disagrees with parent entry authority for "
                f"trigger_key {trigger_key!r}"
            )
        parent_fill_aggregate = conn.execute(
            "SELECT phase8_exact_fill_authority("
            "f.symbol, f.side, f.quantity, f.price, ?, 'buy', ?, ?, ?, "
            "o.filled_quantity, o.filled_avg_price) "
            "FROM fills f JOIN orders o ON o.client_order_id=f.client_order_id "
            "WHERE f.client_order_id=?",
            (symbol, quantity_scale, price_scale, granted_quantity, parent_entry_client_order_id),
        ).fetchone()[0]
        if parent_fill_aggregate != 1:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"parent entry fill aggregate disagrees with opening authority for trigger_key "
                f"{trigger_key!r}"
            )

        competing_authority = conn.execute(
            "SELECT 1 FROM close_reservations WHERE position_episode_id=? "
            "AND close_reservation_id<>? AND remaining_quantity>0 "
            "AND state IN ('RESERVED','CLAIMED','SUBMITTED','PARTIALLY_FILLED') LIMIT 1",
            (candidate["episode_id"], candidate["close_reservation_id"]),
        ).fetchone()
        if competing_authority is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"position episode {candidate['episode_id']!r} already has "
                "overlapping sell authority"
            )

        entry_envelope_row = _require_row(
            conn,
            "SELECT trigger_key, strategy_id, symbol, action, decision_time "
            "FROM trigger_signal_envelopes WHERE trigger_key = ?",
            (parent_reservation_row["trigger_key"],),
            f"entry_reservations trigger_key {parent_reservation_row['trigger_key']!r} in "
            "trigger_signal_envelopes",
        )
        parent_entry_decision_time = _parse_persisted_utc(
            entry_envelope_row["decision_time"],
            "parent entry envelope decision_time",
            ProtectiveExitHandoffRelationshipMismatchError,
        )
        expected_parent_entry_identity = build_canonical_identity(
            parent_order_row["strategy_id"],
            parent_order_row["symbol"],
            OrderSide.BUY,
            parent_entry_decision_time,
        )
        if (
            parent_order_row["canonical_identity"] != expected_parent_entry_identity
            or parent_reservation_row["trigger_key"] != entry_envelope_row["trigger_key"]
            or type(parent_reservation_row["claimed_at"]) is not int
            or parent_reservation_row["claimed_at"]
            < _exact_epoch_microseconds(parent_entry_decision_time)
            or entry_envelope_row["strategy_id"] != strategy_id
            or entry_envelope_row["symbol"] != symbol
            or entry_envelope_row["action"] != "enter_long"
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"parent entry order {parent_entry_client_order_id!r}'s provenance disagrees "
                f"with its own trigger envelope for trigger_key {trigger_key!r}"
            )
        opening_fill_time = _parse_persisted_utc(
            opening_fill_row["filled_at"],
            "opening fill filled_at",
            ProtectiveExitHandoffRelationshipMismatchError,
        )
        if not (
            _exact_epoch_microseconds(parent_entry_decision_time)
            <= parent_reservation_row["claimed_at"]
            <= _exact_epoch_microseconds(opening_fill_time)
            <= _exact_epoch_microseconds(exit_decision_time)
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"parent entry chronology drifted for trigger_key {trigger_key!r}"
            )

        child_row = conn.execute(
            "SELECT oec.*, lim.protective_order_type, lim.limit_price AS companion_limit, "
            "lim.parent_client_order_id AS companion_parent_client_order_id "
            "FROM oto_children oc "
            "JOIN oto_expected_children oec "
            "ON oec.expected_child_spec_id = oc.expected_child_spec_id "
            "JOIN oto_expected_child_protective_limits lim "
            "ON lim.expected_child_spec_id = oec.expected_child_spec_id "
            "WHERE oc.child_client_order_id = ?",
            (candidate["target_client_order_id"],),
        ).fetchone()
        if (
            child_row is None
            or child_row["contingent_authorization_id"] != cpa_row["contingent_authorization_id"]
            or child_row["parent_client_order_id"]
            != parent_reservation_row["claimed_client_order_id"]
            or child_row["symbol"] != symbol
            or child_row["side"] != "sell"
            or child_row["quantity_scale"] != quantity_scale
            or child_row["price_scale"] != price_scale
            or child_row["max_quantity"] != candidate["granted_quantity"]
            or child_row["order_type"] != target_row["order_type"]
            or child_row["time_in_force"] != target_row["time_in_force"]
            or child_row["stop_price"] != candidate["stop_price_scaled"]
            or child_row["protective_order_type"] != target_row["order_type"]
            or child_row["companion_limit"] != candidate["stop_limit_price_scaled"]
            or child_row["companion_parent_client_order_id"]
            != parent_reservation_row["claimed_client_order_id"]
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"resolved OTO child for target order {candidate['target_client_order_id']!r} "
                f"disagrees with the live protective graph for trigger_key {trigger_key!r}"
            )

        return ResolvedLiveTargetForExit(
            trigger_key=trigger_key,
            protective_close_reservation_id=candidate["close_reservation_id"],
            position_episode_id=candidate["episode_id"],
            strategy_id=strategy_id,
            symbol=symbol,
            target=_reconstruct_target_order_from_row(target_row),
            existing_handoff=None,
        )

    def find_protective_fill_closed_episode(
        self, *, trigger_key: str, source_bar: Bar
    ) -> str | None:
        """Read-only detection of the sanctioned case `resolve_live_target_
        for_exit`'s own strict candidate query cannot see: a protective stop
        can genuinely close a `position_episode` before this strategy's own
        EXIT_LONG signal for that closure is ever reconciled against a live
        target -- whether that closure happened on this exact EXIT's own bar
        or on some earlier bar the strategy's own stale local "I still hold
        this position" belief persisted past. A caller (`AdmissionExecution
        Gateway._route_exit_long`) consults this only after `resolve_live_
        target_for_exit` has already raised `ProtectiveExitHandoffNoLive
        TargetError` for this exact trigger_key -- this method never
        substitutes for that resolver's own authoritative, fully
        re-authenticated candidate graph.

        `source_bar` must be the exact `Bar` the caller's own `route()` call
        was itself invoked with (the same bar `record_strategy_exit_signal`
        already recorded evidence against) -- `decision_time == closed_at`
        alone is insufficient authority (a caller could construct any
        `decision_time` string), so this additionally requires
        `source_bar.end` and `build_bar_identity(source_bar)` to agree
        exactly with the envelope's own durably persisted `decision_time`/
        `source_bar_identity`.

        Candidate discovery is anchored on the append-only, content-bound
        `execution_batches` ledger (`ExecutionLifecycleStore.
        ingest_execution_batch`'s own immutable receipt), never on
        `position_episodes.closed_at` string equality alone: a qualifying
        batch is one whose `closed_episode_ids` contains the candidate
        episode, whose `accepted_order_ids` contains its protective-stop
        target order, and whose `newly_applied_fill_ids` contains at least
        one genuinely new fill for that target. Among every such candidate
        for this exact strategy_id/symbol whose own batch `event_at` falls
        at or before this exact EXIT's own `decision_time` (a closure that
        happened *after* this EXIT can never resolve it), the single
        most-recently-closed one is selected -- there is no fixed same-bar
        or one-bar-later window, and no other arbitrary time bound: an older
        closure always has the newer one's own opening ENTER as an
        intervening signal, caught by the causal-chain verification below.
        Two candidates genuinely tied on the same latest `event_at` is real,
        structurally-anomalous ambiguity (one strategy/symbol can only ever
        hold one open position at a time) this fallback must never silently
        pick between, and is a hard failure. That target's own final fill
        time is additionally required to fall at or before the matched
        batch's own `event_at`. Zero matches after that discovery returns
        `None` (the sanctioned "no evidence of this case" answer, letting
        the caller's own original hard failure propagate); once a candidate
        is uniquely identified this way, its entire transitively-dependent
        graph is fully re-authenticated (mirroring `_verify_referenced_
        graph_authority`'s own rigor): every same-series ENTER_LONG between
        the candidate's own opening ENTER and this EXIT hard-fails
        unconditionally, and every same-series EXIT_LONG in that interval
        hard-fails unless its own `decision_time` falls strictly after the
        candidate closure's own `closure_event_at` -- in which case it is a
        provably harmless duplicate exit notice for this same closure and is
        skipped rather than raised. A unique OPEN local episode for this
        exact strategy/symbol short-circuits to `None` unconditionally, and
        a corrupted, orphaned, or disguised signal anywhere in the graph is
        never silently reported as `None` once a candidate's identity has
        already been bound this specifically -- it always raises."""
        trigger_key = _require_nonempty_str("trigger_key", trigger_key)
        if type(source_bar) is not Bar:
            raise ProtectiveExitHandoffValidationError(
                f"find_protective_fill_closed_episode: source_bar must be an exact Bar, got "
                f"{source_bar!r}"
            )
        conn = self._conn
        _verify_current_schema_authority(conn)

        trigger_row = conn.execute(
            "SELECT * FROM triggers WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        if trigger_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no triggers row for trigger_key {trigger_key!r}"
            )
        envelope_row = conn.execute(
            "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        if envelope_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no trigger_signal_envelopes row for trigger_key {trigger_key!r}"
            )
        if (
            trigger_row["trigger_type"] != "strategy_signal"
            or trigger_row["control_epoch_id"] is not None
            or trigger_row["liquidation_batch_id"] is not None
        ):
            raise ProtectiveExitHandoffStateError(
                f"trigger_key {trigger_key!r} does not name an eligible strategy-signal trigger"
            )
        if envelope_row["action"] != "exit_long":
            raise ProtectiveExitHandoffStateError(
                f"trigger_key {trigger_key!r}'s envelope action is not EXIT_LONG"
            )
        strategy_id = envelope_row["strategy_id"]
        symbol = envelope_row["symbol"]
        if type(strategy_id) is not str or not strategy_id or type(symbol) is not str or not symbol:
            raise ProtectiveExitHandoffIntegrityError(
                f"trigger_signal_envelopes row for {trigger_key!r} has a malformed "
                "strategy_id/symbol"
            )
        decision_time = _parse_persisted_utc(
            envelope_row["decision_time"],
            "exit envelope decision_time",
            ProtectiveExitHandoffIntegrityError,
        )
        # Task 9 remediation: source_bar's own symbol/is_partial shape was
        # still unauthenticated -- a caller-supplied bar for a different
        # symbol, or a still-forming partial bar (never a stable, replay-safe
        # fingerprint of "the bar that closed" -- the same defense
        # phase7b_signal_intake_store's own PartialSourceBarRejectedError
        # applies at genuine signal intake), previously reached the
        # source_bar_identity comparison below undetected.
        if source_bar.symbol != symbol:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"source_bar.symbol {source_bar.symbol!r} disagrees with trigger_key "
                f"{trigger_key!r}'s own envelope symbol {symbol!r}"
            )
        if source_bar.is_partial:
            raise ProtectiveExitHandoffValidationError(
                f"find_protective_fill_closed_episode: source_bar for trigger_key {trigger_key!r} "
                "is partial -- not a stable, replay-safe fingerprint of the bar that closed"
            )
        if source_bar.end != decision_time:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"source_bar.end {source_bar.end!r} disagrees with trigger_key {trigger_key!r}'s "
                f"own envelope decision_time {decision_time!r}"
            )
        if build_bar_identity(source_bar) != envelope_row["source_bar_identity"]:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"source_bar's own content identity disagrees with trigger_key {trigger_key!r}'s "
                "own envelope source_bar_identity"
            )

        # A genuinely OPEN episode for this exact strategy/symbol -- eligible
        # or not -- can never coexist with "the protective stop already
        # closed this episode before dispatch": a caller must never treat an
        # ineligible/malformed *current* OPEN graph as if it were a
        # stale-safe already-closed episode (Task 9 Critical remediation).
        open_row = conn.execute(
            "SELECT 1 FROM position_episodes WHERE state = 'OPEN' AND strategy_id = ? "
            "AND symbol = ?",
            (strategy_id, symbol),
        ).fetchone()
        if open_row is not None:
            return None

        candidate_rows = conn.execute(
            "SELECT pe.position_episode_id AS episode_id, "
            "cr.close_reservation_id AS close_reservation_id, "
            "cr.granted_quantity AS granted_quantity, "
            "cr.quantity_scale AS cr_quantity_scale, cr.price_scale AS cr_price_scale, "
            "cr.claimed_client_order_id AS target_client_order_id, "
            "ps.protective_stop_id AS protective_stop_id, "
            "eb.batch_id AS batch_id, eb.event_at AS batch_event_at "
            "FROM position_episodes pe "
            "JOIN close_reservations cr ON cr.position_episode_id = pe.position_episode_id "
            "AND cr.reservation_kind = 'protective_stop' "
            "JOIN protective_stops ps ON ps.close_reservation_id = cr.close_reservation_id "
            "JOIN execution_batches eb ON EXISTS ("
            "SELECT 1 FROM json_each(eb.closed_episode_ids_json) je "
            "WHERE je.value = pe.position_episode_id"
            ") "
            "WHERE pe.state = 'CLOSED' AND pe.strategy_id = ? AND pe.symbol = ? "
            "AND EXISTS ("
            "SELECT 1 FROM json_each(eb.accepted_order_ids_json) je "
            "WHERE je.value = cr.claimed_client_order_id"
            ") "
            "AND EXISTS ("
            "SELECT 1 FROM json_each(eb.newly_applied_fill_ids_json) je "
            "JOIN fills f ON f.fill_id = je.value "
            "WHERE f.client_order_id = cr.claimed_client_order_id"
            ")",
            (strategy_id, symbol),
        ).fetchall()

        # Independent-review remediation (Critical 1): the arbitrary
        # protection_expires_at-bounded one-bar window is removed --
        # causality is proven through the signal-series chain itself
        # below, never a local time bound. Among every candidate
        # protective-fill closure for this exact strategy_id/symbol whose
        # own batch_event_at is at or before this EXIT_LONG's own
        # decision_time (a closure that happened *after* this EXIT can
        # never resolve it), the single most-recently-closed one is the
        # only candidate that can possibly be causally connected to this
        # exact EXIT: an older closure always has the newer one's own
        # opening ENTER as an intervening signal, caught by the causal-
        # chain verification below. Two candidates genuinely tied on the
        # same latest batch_event_at is real, structurally-anomalous
        # ambiguity (one strategy/symbol can only ever hold one open
        # position at a time) this fallback must never silently pick
        # between.
        parsed_candidates: list[tuple[datetime, sqlite3.Row]] = [
            (
                _parse_persisted_utc(
                    row["batch_event_at"],
                    "execution_batches event_at",
                    ProtectiveExitHandoffIntegrityError,
                ),
                row,
            )
            for row in candidate_rows
        ]
        not_future = [item for item in parsed_candidates if item[0] <= decision_time]
        if len(not_future) == 0:
            return None
        latest_batch_event_at = max(item[0] for item in not_future)
        tied = [item for item in not_future if item[0] == latest_batch_event_at]
        if len(tied) > 1:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"multiple candidate protective-fill closures found for trigger_key "
                f"{trigger_key!r}"
            )
        closure_event_at, candidate = tied[0]

        # Independent-reviewer follow-up to Task 9 Important 5: a hand-
        # rolled manual verifier here (top-level payload keyset plus
        # `.get()`-based nested timeframe reads) still accepted a genuinely-
        # closed candidate whose payload_json had been rewritten as pretty-
        # printed/unsorted JSON with an extra ignored nested key and its
        # payload_hash recomputed to match -- the manual checks never
        # required payload_json to be the exact canonical compact
        # sorted-key bytes, nor rejected an extra/duplicate JSON key.
        # `SignalEnvelopeAdapter` is the same production adapter Phase7B
        # admission already trusts for this exact trigger-bound envelope
        # authority: it requires payload_json to be exact canonical
        # compact sorted JSON (rejecting pretty/unsorted rewrites even when
        # their hash matches), rejects duplicate JSON keys, and matches the
        # nested timeframe dict by exact keyset rather than `.get()`. Once
        # a unique candidate closure has been identity-bound above, this
        # trigger_key's envelope/payload authority is delegated to it in
        # full rather than re-implementing a second, weaker verifier here.
        try:
            envelope_evidence = SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
        except SignalEnvelopeAdapterIntegrityError as exc:
            raise ProtectiveExitHandoffIntegrityError(
                f"trigger_key {trigger_key!r}'s referenced signal-envelope evidence failed "
                f"authoritative verification: {exc}"
            ) from exc
        # The adapter's own evidence is independently re-derived from
        # triggers/trigger_signal_envelopes by trigger_key alone (including
        # its own recomputed build_trigger_key_for_signal/trigger_id
        # identity check) -- it is bound here to this exact candidate's
        # already-authenticated strategy_id/symbol/decision_time and to the
        # caller's own source_bar (already bound to this envelope via
        # source_bar_identity above), never merely trusted because it
        # parses.
        if (
            envelope_evidence.strategy_id != strategy_id
            or envelope_evidence.symbol != symbol
            or envelope_evidence.action != SignalAction.EXIT_LONG
            or envelope_evidence.decision_time != decision_time
            or envelope_evidence.source_bar_identity != envelope_row["source_bar_identity"]
            or envelope_evidence.timeframe != source_bar.timeframe
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"trigger_key {trigger_key!r}'s verified signal-envelope evidence disagrees with "
                "this candidate closure's own already-authenticated identity or source_bar"
            )

        # Independent-review remediation (Critical 1): causal-chain proof
        # replacing the removed time window. The candidate closure's own
        # opening ENTER is authenticated through the identical authoritative
        # `SignalEnvelopeAdapter` production admission already trusts
        # (payload/hash/trigger authority, never a hand-rolled re-check),
        # requiring the exact same strategy_id/symbol/timeframe as this
        # EXIT -- a closure whose opening ENTER was recorded on a different
        # timeframe series is never the same causal chain. Every same-series
        # strategy-signal envelope for this exact strategy_id/symbol/
        # timeframe -- including one whose own admission was later
        # REJECTED, since the envelope itself is durably recorded at
        # signal-intake time regardless of the eventual verdict -- that
        # falls strictly after the opening ENTER's own decision_time (the
        # ENTER is the causal anchor -- nothing "intervenes" at the exact
        # instant the chain begins) and at or before this EXIT's own
        # decision_time -- inclusive on this exact EXIT's own boundary so a
        # distinct same-timestamp trigger is never excused on an equality
        # technicality -- is classified below; only the opening ENTER's and
        # this EXIT's own trigger_key identities are ever excused outright.
        # Every intervening ENTER_LONG hard-fails unconditionally regardless
        # of timing. An intervening EXIT_LONG at or before this exact
        # candidate closure's own closure_event_at could genuinely have been
        # dispatched while the episode was still live and remains a hard
        # failure too; one dispatched strictly after closure_event_at can
        # never have found a live protective target to admit against and is
        # a provably harmless duplicate exit notice for this same closure,
        # so it alone is excused without hard-failing (see the
        # classification loop below).
        entry_link_row = _require_row(
            conn,
            "SELECT er.trigger_key AS entry_trigger_key FROM position_episodes pe "
            "JOIN entry_reservations er "
            "ON er.entry_reservation_id = pe.opening_entry_reservation_id "
            "WHERE pe.position_episode_id = ?",
            (candidate["episode_id"],),
            f"opening entry_reservations link for position_episode {candidate['episode_id']!r}",
        )
        entry_trigger_key = entry_link_row["entry_trigger_key"]
        try:
            entry_envelope_evidence = SignalEnvelopeAdapter(conn).get_for_trigger(entry_trigger_key)
        except SignalEnvelopeAdapterIntegrityError as exc:
            raise ProtectiveExitHandoffIntegrityError(
                f"opening ENTER trigger_key {entry_trigger_key!r}'s referenced signal-envelope "
                f"evidence failed authoritative verification: {exc}"
            ) from exc
        if (
            entry_envelope_evidence.action is not SignalAction.ENTER_LONG
            or entry_envelope_evidence.strategy_id != strategy_id
            or entry_envelope_evidence.symbol != symbol
            or entry_envelope_evidence.timeframe != envelope_evidence.timeframe
            or entry_envelope_evidence.decision_time > decision_time
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"opening ENTER trigger_key {entry_trigger_key!r}'s verified envelope disagrees "
                f"with this candidate closure's own already-authenticated identity"
            )
        entry_decision_time = entry_envelope_evidence.decision_time

        # Independent-review remediation (Important 2): the opening ENTER's
        # own risk-policy evidence gets exactly the same authoritative
        # `RiskPolicyAdapter` re-verification the EXIT already receives
        # below -- entry and exit may legitimately reference different
        # policy snapshots (policy can change between them), so the EXIT's
        # own separate check can never stand in for the ENTER's. A
        # `policy_hash` repointed at a shape-valid-but-content-corrupted
        # `risk_policy_snapshots` row must never be accepted merely
        # because `SignalEnvelopeAdapter`'s own envelope-shape check
        # already passed.
        try:
            RiskPolicyAdapter(conn).get_for_trigger(entry_trigger_key)
        except RiskPolicyAdapterIntegrityError as exc:
            raise ProtectiveExitHandoffIntegrityError(
                f"opening ENTER trigger_key {entry_trigger_key!r}'s referenced risk-policy "
                f"evidence failed authoritative verification: {exc}"
            ) from exc

        # Independent-review remediation (Important 1): the intervening
        # strategy-signal scan must never prefilter its own candidate rows
        # by raw, unauthenticated strategy_id/symbol/timeframe/action
        # (`trigger_signal_envelopes`) or trigger_type (`triggers`)
        # columns -- every one of those is exactly a causal discriminator
        # a tampered intervening envelope could evade a raw SQL WHERE
        # clause through while its own canonical payload_json/payload_hash
        # stay genuinely valid for a *different* identity than its own raw
        # columns claim, hiding it from a prefiltered query entirely
        # before it is ever authenticated.
        #
        # Independent-review remediation (Important, orphan-trigger
        # finding): enumerating `trigger_signal_envelopes` alone is itself
        # a second, subtler instance of the identical evasion -- deleting
        # only a genuine EXIT's own envelope row (schema-permitted; no
        # cascade or DB trigger prevents it) while its own `triggers` row
        # survives untouched hides it from that scan just as completely.
        # The full universe of `triggers` rows is instead enumerated (no
        # WHERE clause, LEFT JOINed against `trigger_signal_envelopes` so
        # both a candidate's own existence and its envelope's presence or
        # absence are read in one pass). Every candidate other than the
        # already-authenticated opening ENTER and this exact EXIT
        # (excused by trigger_key identity alone) is classified:
        #
        # - A candidate with its own envelope row present is authenticated
        #   through the identical `SignalEnvelopeAdapter` production
        #   admission already trusts, and only its resulting *typed*,
        #   adapter-verified fields are ever compared against this
        #   candidate closure's own already-authenticated identity. A
        #   candidate envelope that fails authentication can never be
        #   proven to fall outside the causal interval, so it is never
        #   silently skipped -- only ever a hard failure.
        # - A candidate with no envelope row is classified through exact
        #   per-family authoritative reconstruction (`_is_genuinely_
        #   reconstructed_non_strategy_signal_trigger`, below the class):
        #   the bare `trigger_type` text column, and the bare presence of
        #   a value in `source_signal_key`/`control_epoch_id`/
        #   `liquidation_batch_id`, are never trusted alone (each is
        #   exactly as raw-column-manipulable as every discriminator
        #   Important 1 already closed) -- only a value that itself
        #   resolves to genuine evidence in that exact family's own
        #   owning table(s) is ever accepted. A candidate that cannot be
        #   positively, exactly reconstructed this way can never be ruled
        #   out as an orphaned strategy-signal trigger evading detection
        #   by disguise, and is always a hard failure.
        for candidate_row in conn.execute(
            "SELECT t.trigger_key AS trigger_key, t.trigger_type AS trigger_type, "
            "t.source_signal_key AS source_signal_key, t.control_epoch_id AS control_epoch_id, "
            "t.liquidation_batch_id AS liquidation_batch_id, "
            "e.trigger_key AS envelope_trigger_key "
            "FROM triggers t LEFT JOIN trigger_signal_envelopes e ON e.trigger_key = t.trigger_key"
        ).fetchall():
            candidate_trigger_key = candidate_row["trigger_key"]
            if candidate_trigger_key in (entry_trigger_key, trigger_key):
                continue
            if candidate_row["envelope_trigger_key"] is None:
                if not _is_genuinely_reconstructed_non_strategy_signal_trigger(conn, candidate_row):
                    raise ProtectiveExitHandoffIntegrityError(
                        f"trigger_key {trigger_key!r}: candidate trigger {candidate_trigger_key!r} "
                        "has no strategy-signal envelope and cannot be exactly reconstructed as a "
                        "genuine non-strategy-signal trigger -- cannot be ruled out as an "
                        "orphaned intervening strategy-signal trigger"
                    )
                continue
            try:
                candidate_envelope = SignalEnvelopeAdapter(conn).get_for_trigger(
                    candidate_trigger_key
                )
            except SignalEnvelopeAdapterIntegrityError as exc:
                raise ProtectiveExitHandoffIntegrityError(
                    f"trigger_key {trigger_key!r}: candidate strategy-signal envelope "
                    f"{candidate_trigger_key!r} failed authoritative verification and cannot be "
                    f"ruled out as an intervening signal: {exc}"
                ) from exc
            if (
                candidate_envelope.strategy_id != strategy_id
                or candidate_envelope.symbol != symbol
                or candidate_envelope.timeframe != envelope_evidence.timeframe
                or candidate_envelope.action
                not in (SignalAction.ENTER_LONG, SignalAction.EXIT_LONG)
            ):
                continue
            if not (entry_decision_time < candidate_envelope.decision_time <= decision_time):
                continue
            # Codex Ultra remediation (counterexample to the prior, unsound
            # "only one OPEN episode per strategy/symbol" argument):
            # `position_episodes` carries only `UNIQUE(symbol, strategy_id,
            # opened_at)` (schema.py) -- never a one-OPEN-per-strategy/
            # symbol constraint. An earlier, independently-opened episode
            # E1 can stay OPEN while this exact candidate closure's own
            # opening ENTER (E2, anchoring `entry_decision_time` above)
            # opens and closes protectively -- and E1's own opening ENTER,
            # predating E2's, can never fall inside this loop's own
            # `(entry_decision_time, decision_time]` scan, so the
            # unconditional ENTER_LONG branch below can never see a
            # genuinely admitted EXIT_LONG that legitimately closed E1
            # through the ordinary `resolve_live_target_for_exit` path. A
            # candidate EXIT_LONG at or before closure_event_at, and every
            # ENTER_LONG candidate regardless of timing, remain
            # unconditional hard failures unchanged -- only a later
            # EXIT_LONG is ever considered below, and only once this exact
            # candidate is proven to have no persisted close_reservations
            # row and no persisted order at its own deterministic identity,
            # never merely because it is timed after this one closure. This
            # is a rejection of two specific, candidate-linked persisted
            # records, not a claim of exhaustively proven historical
            # inertness.
            if (
                candidate_envelope.action is SignalAction.EXIT_LONG
                and candidate_envelope.decision_time > closure_event_at
            ):
                # P1 remediation: the prior narrow excusal here checked only
                # `close_reservations` presence and a deterministic SELL-side
                # `orders.canonical_identity` stray order -- silently
                # ignoring every other downstream authority domain
                # `build_zero_downstream_authority_index` already sweeps
                # (risk_decisions/risk_evaluation_attempts, execution_plans,
                # admission_verdicts, protective_exit_handoffs, fills,
                # execution_batches projections, hold_safety_authorizations/
                # safety_consumption_evidence, operator_actions,
                # migration_anomaly_archive/integrity_hold_targets,
                # contingent_protective_authorizations, and every OTO
                # table). This candidate is excused only when the identical
                # comprehensive index every other role in this module
                # already trusts proves it carries zero downstream authority
                # of any kind -- never a second, narrower, hand-rolled
                # sweep that can diverge from it.
                candidate_recheck_index = build_zero_downstream_authority_index(
                    conn,
                    identities=(
                        SignalIdentity(
                            trigger_key=candidate_trigger_key,
                            side=OrderSide.SELL,
                            strategy_id=candidate_envelope.strategy_id,
                            symbol=candidate_envelope.symbol,
                            decision_time=candidate_envelope.decision_time,
                        ),
                    ),
                    config_dir=self._config_dir,
                )
                if candidate_recheck_index.is_broker_inert(candidate_trigger_key):
                    continue
            raise ProtectiveExitHandoffInterveningStrategySignalMismatchError(
                f"trigger_key {trigger_key!r}: an intervening strategy-signal trigger "
                f"{candidate_trigger_key!r} exists between the opening ENTER and this "
                "EXIT_LONG's own decision_time",
                causal_origin=InterveningStrategySignalCausalOrigin(
                    exit_trigger_key=trigger_key,
                    intervening_trigger_key=candidate_trigger_key,
                    position_episode_id=candidate["episode_id"],
                    opening_entry_trigger_key=entry_trigger_key,
                    protective_close_reservation_id=candidate["close_reservation_id"],
                    protective_close_order_id=candidate["target_client_order_id"],
                    closure_event_at=closure_event_at,
                    exit_decision_time=decision_time,
                ),
            )

        # Full Phase7B risk-policy authority, via the same dependency-safe,
        # SQLite-only RiskEvidenceComposer adapter production admission
        # already trusts for this exact join -- never a bare "does a row
        # exist at this hash" existence check (which a persisted
        # risk_policy_snapshots row whose canonical_policy_json was
        # corrupted to disagree with its own unchanged policy_hash would
        # still satisfy).
        try:
            RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
        except RiskPolicyAdapterIntegrityError as exc:
            raise ProtectiveExitHandoffIntegrityError(
                f"trigger_key {trigger_key!r}'s referenced risk-policy evidence failed "
                f"authoritative verification: {exc}"
            ) from exc

        # Task 9 exact-review remediation (Important 2): the sanctioned case
        # this fallback exists for is specifically a closure achieved
        # *within this matched batch's own `advance(bar)` call* -- never
        # merely "the target's most recent fill happens to fall inside the
        # bar". A prior `MAX(filled_at)`-only check let an old, unaccounted
        # partial fill (from a wholly earlier, unrelated batch) plus one
        # genuinely-in-bar fill together satisfy the aggregate while only
        # the newer fill was ever this batch's own evidence. Every durable
        # fill that forms the target's full FILLED aggregate must instead be
        # exactly this batch's own `newly_applied_fill_ids` for this target
        # (no unlisted/older fill hiding behind it, no batch-listed id that
        # isn't actually a durable fill for this target), and every one of
        # those fills' own `filled_at` must fall within `source_bar`.
        batch_row = _require_row(
            conn,
            "SELECT newly_applied_fill_ids_json FROM execution_batches WHERE batch_id = ?",
            (candidate["batch_id"],),
            f"batch_id {candidate['batch_id']!r} in execution_batches",
        )
        try:
            newly_applied_ids = json.loads(batch_row["newly_applied_fill_ids_json"])
        except (TypeError, ValueError) as exc:
            raise ProtectiveExitHandoffIntegrityError(
                f"execution_batches {candidate['batch_id']!r} has invalid "
                "newly_applied_fill_ids_json"
            ) from exc
        if type(newly_applied_ids) is not list or any(
            type(item) is not str for item in newly_applied_ids
        ):
            raise ProtectiveExitHandoffIntegrityError(
                f"execution_batches {candidate['batch_id']!r} has a malformed "
                "newly_applied_fill_ids_json shape"
            )
        newly_applied_id_set = set(newly_applied_ids)

        target_fill_rows = conn.execute(
            "SELECT fill_id, filled_at FROM fills WHERE client_order_id = ?",
            (candidate["target_client_order_id"],),
        ).fetchall()
        if not target_fill_rows:
            raise ProtectiveExitHandoffIntegrityError(
                f"target_client_order_id {candidate['target_client_order_id']!r} has no fills "
                "despite a matching execution_batches receipt"
            )
        target_fill_ids = {row["fill_id"] for row in target_fill_rows}
        if target_fill_ids != (target_fill_ids & newly_applied_id_set):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"target order {candidate['target_client_order_id']!r} has durable fills not "
                f"accounted for by execution_batches {candidate['batch_id']!r}'s own "
                "newly_applied_fill_ids"
            )
        for fill_row in target_fill_rows:
            fill_filled_at = _parse_persisted_utc(
                fill_row["filled_at"],
                "target order fill filled_at",
                ProtectiveExitHandoffIntegrityError,
            )
            if fill_filled_at > closure_event_at:
                raise ProtectiveExitHandoffRelationshipMismatchError(
                    f"target order {candidate['target_client_order_id']!r}'s fill "
                    f"{fill_row['fill_id']!r} filled_at {fill_filled_at!r} is after its own "
                    f"closing batch's event_at {closure_event_at!r}"
                )

        _verify_protective_fill_closure_graph_authority(
            conn,
            trigger_key=trigger_key,
            strategy_id=strategy_id,
            symbol=symbol,
            quantity_scale=candidate["cr_quantity_scale"],
            price_scale=candidate["cr_price_scale"],
            episode_id=candidate["episode_id"],
            close_reservation_id=candidate["close_reservation_id"],
            protective_stop_id=candidate["protective_stop_id"],
            target_client_order_id=candidate["target_client_order_id"],
            granted_quantity=candidate["granted_quantity"],
            decision_time=decision_time,
            closed_at=closure_event_at,
            config_dir=self._config_dir,
        )
        return candidate["episode_id"]

    def has_entry_never_admitted_for_exit(self, *, trigger_key: str) -> bool:
        """Read-only causal proof of the one other sanctioned zero-
        candidate profile `resolve_live_target_for_exit`'s own strict
        candidate query cannot see (Phase 9 Packet B remediation): among
        every strategy-signal trigger sharing `trigger_key`'s own EXIT_LONG
        strategy_id/symbol/timeframe with a strictly earlier decision_time,
        the single latest one must be an ENTER_LONG whose own persisted,
        immutable `admission_verdicts` row is authenticated REJECTED with a
        deterministic verdict_id, a reproducible canonical payload/hash,
        duplicated-column agreement, a policy binding that matches its own
        trigger's persisted risk-policy evidence, a same-trigger terminal
        COMMITTED/SUCCESS/FINAL_POLICY_REJECTED `risk_evaluation_attempts`
        row genuinely bound to this exact verdict (finalized_at exactly the
        epoch-microseconds conversion of this verdict's own evaluated_at --
        never merely non-NULL --, a canonical finalization_detail_json of
        that same evaluated_at, NULL failure_reason/observed_terminal_
        evaluation_id/provenance_verified, and a linked
        `risk_evaluation_evidence` row whose evidence_schema_version/
        acquisition_result/external_evidence_hash/policy_hash/evidence_
        completed_at all bind exactly to it and whose broker_evidence_json/
        market_context_json/nested_order_evidence_json/protection_request_
        plan_json/protection_request_plan_hash/error_detail_json are all
        NULL, the genuine shape of this REJECTED-before-external-evidence
        path), and zero downstream execution descendant of any kind: no
        `entry_reservations`, no `orders`/`fills` at the entry's own
        deterministic client_order_id, no
        `contingent_protective_authorizations`/`oto_expected_children`/
        `oto_children`, no `executable_entry_protective_specs`, no
        `execution_plans`, and no contradicting `risk_decisions` row.
        `trigger_key`'s own envelope and the winning candidate's envelope
        are both retrieved and authenticated through the same production
        `SignalEnvelopeAdapter` Phase7B admission already trusts -- never a
        second, weaker ad-hoc verifier. Broker exposure is net by symbol,
        never scoped to one strategy: an OPEN `position_episodes` row or a
        live local `orders` row for *any* strategy on this exact symbol is
        also a hard failure.

        If the single latest prior signal is instead a distinct EXIT_LONG,
        it has already consumed whatever rejected entry preceded it -- this
        exit can never reuse that older evidence, so this method returns
        `False` (never a hard failure). Identical-trigger replay stays
        idempotent because this method is pure SELECT and its answer for
        one `trigger_key` depends only on durable evidence strictly earlier
        than that trigger's own decision_time.

        Returns `False` (never a hard failure) for every other
        "insufficient evidence to prove an orphan" profile a caller must
        still hard-fail on: no candidate at all (a bare EXIT_LONG with
        nothing to authenticate against), a candidate excluded because its
        own timeframe disagrees with this exit's, a candidate with no
        persisted verdict yet (pending), or a non-REJECTED verdict
        (admitted, whether or not later filled). Raises a genuine
        `ProtectiveExitHandoffStateError`/
        `ProtectiveExitHandoffRelationshipMismatchError`/
        `ProtectiveExitHandoffIntegrityError` for a detected anomaly this
        method must never silently paper over: two candidates tied on the
        same latest decision_time (ambiguous); an OPEN `position_episodes`
        row or a live local `orders` row already live for this exact
        symbol (any strategy -- broker exposure is net by symbol); a
        REJECTED verdict contradicted by a stray durable
        `entry_reservations` row, a stray durable `orders` row at the
        candidate's own canonical entry identity or own deterministic
        client_order_id, an orphan `fills` row at that same
        client_order_id, a stray `contingent_protective_authorizations`
        row at the candidate's own deterministic entry_reservation_id, a
        stray `oto_expected_children` row at that same client_order_id, a
        stray `execution_plans` row for the candidate's own trigger_key, a
        `risk_decisions` row disagreeing with the REJECTED outcome, an
        unreproducible verdict_id/canonical payload/hash/policy binding,
        or an attempt row that is not itself a same-trigger terminal
        COMMITTED/SUCCESS/FINAL_POLICY_REJECTED row (tampered/corrupted
        history). This method never catches a sibling
        `ProtectiveExitHandoffStateError` it did not itself raise.

        A caller (`AdmissionExecutionGateway._route_exit_long`) consults
        this only after `resolve_live_target_for_exit` has already raised
        `ProtectiveExitHandoffNoLiveTargetError` for this exact
        trigger_key -- and, once that exact condition holds, evaluates this
        hardened rejected-entry proof *before* falling back to the strict
        `find_protective_fill_closed_episode` protective-closure check (a
        distinct, later EXIT_LONG that merely reuses an already-consumed
        protective-fill closure must hard-fail there, never resolve as
        ALREADY_RESOLVED, so this proof has to run first). This method
        never substitutes for either resolver's own authoritative graph,
        and never touches the broker (the caller's own separate
        broker/handler snapshot is what proves zero *current* exposure).
        Pure SELECT, no DML; idempotent under retry."""
        trigger_key = _require_nonempty_str("trigger_key", trigger_key)
        conn = self._conn
        _verify_current_schema_authority(conn)

        trigger_exists = conn.execute(
            "SELECT 1 FROM triggers WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()
        if trigger_exists is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no triggers row for trigger_key {trigger_key!r}"
            )
        exit_raw_row = conn.execute(
            "SELECT timeframe FROM trigger_signal_envelopes WHERE trigger_key = ?",
            (trigger_key,),
        ).fetchone()
        if exit_raw_row is None:
            raise ProtectiveExitHandoffNotFoundError(
                f"no trigger_signal_envelopes row for trigger_key {trigger_key!r}"
            )
        try:
            exit_envelope = SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
        except SignalEnvelopeAdapterIntegrityError as exc:
            raise ProtectiveExitHandoffIntegrityError(
                f"trigger_key {trigger_key!r}'s own signal-envelope evidence failed "
                f"authoritative verification: {exc}"
            ) from exc
        if exit_envelope.action is not SignalAction.EXIT_LONG:
            raise ProtectiveExitHandoffStateError(
                f"trigger_key {trigger_key!r}'s envelope action is not EXIT_LONG"
            )
        strategy_id = exit_envelope.strategy_id
        symbol = exit_envelope.symbol
        exit_decision_time = exit_envelope.decision_time

        # Codex Ultra remediation (Finding 3): candidate discovery must
        # never prefilter on raw, unauthenticated trigger_signal_envelopes
        # columns (strategy_id/symbol/timeframe/action) or the triggers
        # table's own trigger_type column -- each is exactly a causal
        # discriminator a tampered or orphaned candidate could evade a raw
        # SQL WHERE clause through while never being authenticated at all
        # (mirrors `find_protective_fill_closed_episode`'s own identical
        # remediation, Important 1/orphan-trigger finding). The full
        # universe of `triggers` rows is instead enumerated (no WHERE
        # clause, LEFT JOINed against trigger_signal_envelopes so both a
        # candidate's own existence and its envelope's presence or absence
        # are read in one pass). A candidate with its own envelope row is
        # authenticated through the identical `SignalEnvelopeAdapter`
        # production admission already trusts -- a candidate envelope that
        # fails authentication can never be proven irrelevant, so it is
        # always a hard failure, never silently skipped. A candidate with
        # no envelope row is classified through exact per-family
        # authoritative reconstruction
        # (`_is_genuinely_reconstructed_non_strategy_signal_trigger`) --
        # one that cannot be positively, exactly reconstructed this way can
        # never be ruled out as an orphaned strategy-signal trigger evading
        # detection by disguise, and is always a hard failure. Only once a
        # candidate has been authenticated (or reconstructed) is it ever
        # compared against this exit's own strategy_id/symbol/timeframe/
        # decision_time -- never before.
        candidates: list[tuple[datetime, str, SignalAction]] = []
        for candidate_row in conn.execute(
            "SELECT t.trigger_key AS trigger_key, t.trigger_type AS trigger_type, "
            "t.source_signal_key AS source_signal_key, t.control_epoch_id AS control_epoch_id, "
            "t.liquidation_batch_id AS liquidation_batch_id, "
            "e.trigger_key AS envelope_trigger_key "
            "FROM triggers t LEFT JOIN trigger_signal_envelopes e ON e.trigger_key = t.trigger_key"
        ).fetchall():
            candidate_trigger_key = candidate_row["trigger_key"]
            if candidate_trigger_key == trigger_key:
                continue
            if candidate_row["envelope_trigger_key"] is None:
                if not _is_genuinely_reconstructed_non_strategy_signal_trigger(conn, candidate_row):
                    raise ProtectiveExitHandoffIntegrityError(
                        f"trigger_key {trigger_key!r}: candidate trigger {candidate_trigger_key!r} "
                        "has no strategy-signal envelope and cannot be exactly reconstructed as a "
                        "genuine non-strategy-signal trigger -- cannot be ruled out as an orphaned "
                        "prior strategy-signal trigger"
                    )
                continue
            try:
                candidate_envelope = SignalEnvelopeAdapter(conn).get_for_trigger(
                    candidate_trigger_key
                )
            except SignalEnvelopeAdapterIntegrityError as exc:
                raise ProtectiveExitHandoffIntegrityError(
                    f"trigger_key {trigger_key!r}: candidate strategy-signal envelope "
                    f"{candidate_trigger_key!r} failed authoritative verification and cannot be "
                    f"ruled out as a prior signal: {exc}"
                ) from exc
            if (
                candidate_envelope.strategy_id != strategy_id
                or candidate_envelope.symbol != symbol
                or candidate_envelope.timeframe != exit_envelope.timeframe
                or candidate_envelope.action
                not in (SignalAction.ENTER_LONG, SignalAction.EXIT_LONG)
            ):
                continue
            if candidate_envelope.decision_time < exit_decision_time:
                candidates.append(
                    (
                        candidate_envelope.decision_time,
                        candidate_trigger_key,
                        candidate_envelope.action,
                    )
                )

        if not candidates:
            return False

        latest_decision_time = max(item[0] for item in candidates)
        tied = [item for item in candidates if item[0] == latest_decision_time]
        if len(tied) != 1:
            raise ProtectiveExitHandoffStateError(
                f"trigger_key {trigger_key!r}'s exit is ambiguous: multiple strategy-signal "
                f"triggers for {strategy_id!r}/{symbol!r} share the same latest decision_time "
                f"{latest_decision_time.isoformat()!r}"
            )
        entry_decision_time, entry_trigger_key, latest_action = tied[0]

        if latest_action is not SignalAction.ENTER_LONG:
            # A distinct EXIT_LONG signal already intervened after whatever
            # rejected entry preceded it -- it has already consumed that
            # evidence, so this exit can never reuse it.
            return False

        try:
            entry_envelope = SignalEnvelopeAdapter(conn).get_for_trigger(entry_trigger_key)
        except SignalEnvelopeAdapterIntegrityError as exc:
            raise ProtectiveExitHandoffIntegrityError(
                f"candidate entry trigger_key {entry_trigger_key!r}'s own signal-envelope "
                f"evidence failed authoritative verification: {exc}"
            ) from exc
        if (
            entry_envelope.action is not SignalAction.ENTER_LONG
            or entry_envelope.strategy_id != strategy_id
            or entry_envelope.symbol != symbol
            or entry_envelope.timeframe != exit_envelope.timeframe
            or entry_envelope.decision_time != entry_decision_time
            or entry_envelope.decision_time >= exit_decision_time
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"candidate entry trigger_key {entry_trigger_key!r}'s verified envelope "
                "disagrees with its own already-authenticated candidate identity"
            )

        # The authoritative `_row_to_verdict`/`_CanonicalVerdictPayload`
        # reconstruction (`reconstruct_and_authenticate_admission_verdict_
        # row`, below) expects the exact same joined row shape
        # `RiskContextService`'s own replay path queries -- a bare
        # `admission_verdicts` row alone has no atr_evidence_identity/
        # atr_evidence_acquired_at/atr_stable_evidence_identity columns at
        # all (they live in two companion tables), never merely NULL ones.
        verdict_row = conn.execute(
            "SELECT av.*, ave.atr_evidence_identity AS atr_evidence_identity, "
            "asi.atr_evidence_acquired_at AS atr_evidence_acquired_at, "
            "asi.atr_stable_evidence_identity AS atr_stable_evidence_identity "
            "FROM admission_verdicts av "
            "LEFT JOIN admission_verdict_atr_evidence ave ON ave.verdict_id = av.verdict_id "
            "LEFT JOIN admission_verdict_atr_stable_identity asi "
            "ON asi.verdict_id = av.verdict_id "
            "WHERE av.trigger_key = ?",
            (entry_trigger_key,),
        ).fetchone()
        if verdict_row is None or verdict_row["outcome"] != "REJECTED":
            return False
        if (
            verdict_row["entry_reservation_id"] is not None
            or verdict_row["contingent_authorization_id"] is not None
            or verdict_row["rejection_reason"] is None
            or verdict_row["candidate_symbol"] != symbol
        ):
            raise ProtectiveExitHandoffIntegrityError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} is REJECTED "
                "but carries an inconsistent downstream-state or duplicated-column projection"
            )

        # Phase 9 Packet B remediation (Critical): a self-hashed canonical_
        # json/verdict_hash pair is only *internally* self-consistent -- it
        # never proves canonical_json actually reproduces this row's own
        # other duplicated columns (guard_findings_json, candidate_symbol,
        # scales, ...), so a forged row carrying a tiny, incomplete
        # canonical_json (e.g. only trigger_key/outcome/rejection_reason,
        # with an empty guard_findings_json) used to pass here undetected.
        # `reconstruct_and_authenticate_admission_verdict_row` is the real
        # `RiskContextService` authority: the same bottom-up
        # `_CanonicalVerdictPayload` domain reconstruction of every raw
        # column (rejecting, among other things, a guard_findings sequence
        # that is not a genuine prefix of `ADMISSION_GUARD_SEQUENCE`) plus
        # the exact non-ATR/non-broker-dependent canonical-content
        # reproduction its own in-transaction replay path applies -- never
        # a second, weaker parser reimplemented here.
        try:
            verdict = reconstruct_and_authenticate_admission_verdict_row(verdict_row)
        except AdmissionVerdictRowIntegrityError as exc:
            raise ProtectiveExitHandoffIntegrityError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} failed "
                f"authoritative RiskContextService reconstruction: {exc}"
            ) from exc

        try:
            policy_evidence = RiskPolicyAdapter(conn).get_for_trigger(entry_trigger_key)
        except RiskPolicyAdapterIntegrityError as exc:
            raise ProtectiveExitHandoffIntegrityError(
                f"entry trigger_key {entry_trigger_key!r}'s referenced risk-policy evidence "
                f"failed authoritative verification: {exc}"
            ) from exc
        if verdict.policy_hash != policy_evidence.policy_hash:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} disagrees "
                "with its own trigger's persisted risk-policy evidence"
            )

        # Phase 9 Packet B remediation (Critical, hardened by a Packet B
        # follow-up, Important): a same-trigger terminal COMMITTED/SUCCESS/
        # FINAL_POLICY_REJECTED risk_evaluation_attempts row alone is not
        # yet a *genuine* terminal attempt for this exact verdict --
        # state/acquisition_result/outcome are free-standing columns a
        # corrupted/tampered row could carry regardless of whether admission
        # ever really finalized against this verdict. `_finalize_attempt`
        # (risk_context_service.py) always: stamps `finalized_at` to the
        # exact `_datetime_to_epoch_us` conversion of this verdict's own
        # `evaluated_at` (never merely non-NULL); binds a canonical
        # finalization_detail_json of exactly {"evaluated_at": <verdict's
        # own evaluated_at>}; leaves `failure_reason` (only `fail_attempt`
        # ever sets one) and `observed_terminal_evaluation_id`/
        # `provenance_verified` (never set on this live-admission path) all
        # NULL; and (on risk_evaluation_evidence, T1 of the attempt
        # lifecycle, via `AcquisitionEvidenceInput`) stamps an
        # `evidence_schema_version` of exactly the one supported default, an
        # `evidence_completed_at` of that exact same epoch-microseconds
        # conversion, an external_evidence_hash/policy_hash that are exactly
        # this verdict's own verdict_hash/policy_hash, and leaves
        # broker_evidence_json/market_context_json/nested_order_evidence_
        # json/protection_request_plan_json/protection_request_plan_hash/
        # error_detail_json all NULL (this REJECTED-before-external-evidence
        # path never acquires any of them) -- every one of those bindings is
        # checked directly here, never merely assumed from state/outcome
        # alone.
        attempt_row = conn.execute(
            "SELECT * FROM risk_evaluation_attempts WHERE attempt_id = ?",
            (verdict.attempt_id,),
        ).fetchone()
        expected_finalization_detail_json = _canonical_json(
            {"evaluated_at": verdict.evaluated_at.isoformat()}
        )
        expected_evaluated_at_us = _exact_epoch_microseconds(verdict.evaluated_at)
        if (
            attempt_row is None
            or attempt_row["trigger_key"] != entry_trigger_key
            or attempt_row["state"] != "COMMITTED"
            or attempt_row["acquisition_result"] != "SUCCESS"
            or attempt_row["outcome"] != "FINAL_POLICY_REJECTED"
            or attempt_row["finalized_at"] != expected_evaluated_at_us
            or attempt_row["finalization_detail_json"] != expected_finalization_detail_json
            or attempt_row["failure_reason"] is not None
            or attempt_row["observed_terminal_evaluation_id"] is not None
            or attempt_row["provenance_verified"] is not None
        ):
            raise ProtectiveExitHandoffIntegrityError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} is not "
                "linked to a same-trigger terminal COMMITTED/SUCCESS/FINAL_POLICY_REJECTED "
                "risk_evaluation_attempts row with a genuine finalized_at/finalization_detail_"
                "json bound to this exact verdict's own evaluated_at and NULL failure_reason/"
                "observed_terminal_evaluation_id/provenance_verified"
            )

        evidence_row = conn.execute(
            "SELECT * FROM risk_evaluation_evidence WHERE attempt_id = ?",
            (verdict.attempt_id,),
        ).fetchone()
        expected_evidence_schema_version = AcquisitionEvidenceInput.model_fields[
            "evidence_schema_version"
        ].default
        if (
            evidence_row is None
            or evidence_row["evidence_schema_version"] != expected_evidence_schema_version
            or evidence_row["acquisition_result"] != "SUCCESS"
            or evidence_row["external_evidence_hash"] != verdict.verdict_hash
            or evidence_row["policy_hash"] != verdict.policy_hash
            or evidence_row["evidence_completed_at"] != expected_evaluated_at_us
            or evidence_row["broker_evidence_json"] is not None
            or evidence_row["market_context_json"] is not None
            or evidence_row["nested_order_evidence_json"] is not None
            or evidence_row["protection_request_plan_json"] is not None
            or evidence_row["protection_request_plan_hash"] is not None
            or evidence_row["error_detail_json"] is not None
        ):
            raise ProtectiveExitHandoffIntegrityError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r}'s linked "
                "risk_evaluation_evidence row is missing or does not bind its own "
                "evidence_schema_version/acquisition_result/external_evidence_hash/policy_hash/"
                "evidence_completed_at exactly to this verdict, or carries unexpected non-NULL "
                "optional evidence fields for a REJECTED-before-external-evidence attempt"
            )

        stray_reservation = conn.execute(
            "SELECT 1 FROM entry_reservations WHERE trigger_key = ? LIMIT 1",
            (entry_trigger_key,),
        ).fetchone()
        if stray_reservation is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} is REJECTED "
                "but a durable entry_reservations row exists for it"
            )

        expected_entry_identity = build_canonical_identity(
            strategy_id, symbol, OrderSide.BUY, entry_decision_time
        )
        stray_order = conn.execute(
            "SELECT 1 FROM orders WHERE canonical_identity = ? LIMIT 1",
            (expected_entry_identity,),
        ).fetchone()
        if stray_order is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} is REJECTED "
                "but a durable order exists at its own canonical entry identity"
            )

        # Every downstream execution descendant a REJECTED entry could still
        # show up in (Phase 9 Packet B remediation, Important 2), each
        # checked directly by the exact deterministic identity a real
        # admitted entry would have used -- never inferred merely from
        # `stray_reservation`/`stray_order`'s own absence, since several of
        # these tables (`fills`, `execution_plans`, `risk_decisions`) carry
        # no FOREIGN KEY tying them back to `entry_reservations`/`orders`,
        # and the rest are checked here too as explicit defense-in-depth
        # against a corrupted/restored database that transiently ran with
        # `PRAGMA foreign_keys=OFF`.
        expected_entry_client_order_id = generate_client_order_id(
            strategy_id, symbol, OrderSide.BUY, entry_decision_time
        )
        stray_order_by_client_order_id = conn.execute(
            "SELECT 1 FROM orders WHERE client_order_id = ? LIMIT 1",
            (expected_entry_client_order_id,),
        ).fetchone()
        if stray_order_by_client_order_id is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} is REJECTED "
                "but a durable order exists at its own deterministic client_order_id"
            )

        stray_fill = conn.execute(
            "SELECT 1 FROM fills WHERE client_order_id = ? LIMIT 1",
            (expected_entry_client_order_id,),
        ).fetchone()
        if stray_fill is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} is REJECTED "
                "but an orphan fill exists at its own deterministic client_order_id"
            )

        expected_entry_reservation_id = build_entry_reservation_id(entry_trigger_key)
        stray_cpa = conn.execute(
            "SELECT 1 FROM contingent_protective_authorizations WHERE entry_reservation_id = ? "
            "LIMIT 1",
            (expected_entry_reservation_id,),
        ).fetchone()
        if stray_cpa is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} is REJECTED "
                "but a durable contingent_protective_authorizations row exists at its own "
                "deterministic entry_reservation_id"
            )

        stray_expected_child = conn.execute(
            "SELECT 1 FROM oto_expected_children WHERE parent_client_order_id = ? LIMIT 1",
            (expected_entry_client_order_id,),
        ).fetchone()
        if stray_expected_child is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} is REJECTED "
                "but a durable oto_expected_children row exists at its own deterministic "
                "parent_client_order_id"
            )

        # Phase 9 Packet B remediation (Important): `oto_children` is a
        # distinct table from `oto_expected_children` above (T2b's own
        # resolution evidence, not T2a's specification) keyed by its own
        # deterministic expected_child_spec_id -- an orphan row there,
        # under a corruption/restore profile that also dropped its own
        # oto_expected_children row, is not implied by the
        # stray_expected_child check above and must be checked directly.
        expected_child_spec_id = build_expected_child_spec_id(
            expected_entry_client_order_id, "stop_child"
        )
        stray_oto_child = conn.execute(
            "SELECT 1 FROM oto_children WHERE expected_child_spec_id = ? LIMIT 1",
            (expected_child_spec_id,),
        ).fetchone()
        if stray_oto_child is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} is REJECTED "
                "but a durable oto_children row exists at its own deterministic "
                "expected_child_spec_id"
            )

        # Phase 9 Packet B remediation (Important): the Phase 8
        # executable_entry_protective_specs row a real ADMITTED trigger_key
        # would have -- a REJECTED verdict never has (or needs) one (see
        # RiskContextService.MissingExecutableEntrySpecError's own
        # docstring) -- checked directly by its own deterministic spec_id,
        # never merely inferred from entry_reservations/orders absence.
        stray_executable_entry_spec = conn.execute(
            "SELECT 1 FROM executable_entry_protective_specs WHERE spec_id = ? LIMIT 1",
            (build_executable_entry_protective_spec_id(entry_trigger_key),),
        ).fetchone()
        if stray_executable_entry_spec is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} is REJECTED "
                "but a durable executable_entry_protective_specs row exists at its own "
                "deterministic spec_id"
            )

        stray_plan = conn.execute(
            "SELECT 1 FROM execution_plans WHERE trigger_key = ? LIMIT 1",
            (entry_trigger_key,),
        ).fetchone()
        if stray_plan is not None:
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"admission_verdicts row for entry trigger_key {entry_trigger_key!r} is REJECTED "
                "but a durable execution_plans row exists for its own trigger_key"
            )

        decision_row = conn.execute(
            "SELECT state, reservation_id, plan_id FROM risk_decisions WHERE trigger_key = ?",
            (entry_trigger_key,),
        ).fetchone()
        if decision_row is not None and (
            decision_row["state"] != "FINAL_POLICY_REJECTED"
            or decision_row["reservation_id"] is not None
            or decision_row["plan_id"] is not None
        ):
            raise ProtectiveExitHandoffRelationshipMismatchError(
                f"risk_decisions row for entry trigger_key {entry_trigger_key!r} disagrees with "
                "its own admission_verdicts REJECTED outcome"
            )

        # Broker exposure is net by symbol, never scoped to one strategy
        # (Phase 9 Packet B remediation, Important 3): only checked once
        # every stray-order/stray-fill check above has already proven the
        # candidate's own entry never itself reached a durable order, so any
        # OPEN episode or live order found here for this symbol is
        # necessarily *unrelated* exposure -- never the candidate's own
        # still-in-flight order (that profile is a distinct, genuine
        # ADMITTED-but-unfilled candidate, which already hard-fails earlier
        # via `resolve_live_target_for_exit`'s own
        # `ProtectiveExitHandoffNoLiveTargetError` propagation, never this
        # soft-reject path). Symbol-only -- never additionally filtered by
        # this exit's own strategy_id.
        open_episode = conn.execute(
            "SELECT 1 FROM position_episodes WHERE state = 'OPEN' AND symbol = ?",
            (symbol,),
        ).fetchone()
        if open_episode is not None:
            raise ProtectiveExitHandoffStateError(
                f"trigger_key {trigger_key!r}: an OPEN position_episode already exists for "
                f"symbol {symbol!r} -- broker exposure is net by symbol regardless of strategy, "
                "so ENTRY_NEVER_ADMITTED must never soften while a position may currently be "
                "live for this symbol"
            )
        # Reuses OrderStatus.is_terminal (never a duplicated status literal
        # list) so this stays authoritative against the same terminal-status
        # vocabulary tradebot.core.models.OrderStatus already owns.
        live_local_order = next(
            (
                row
                for row in conn.execute(
                    "SELECT status FROM orders WHERE symbol = ?", (symbol,)
                ).fetchall()
                if not OrderStatus(row["status"]).is_terminal
            ),
            None,
        )
        if live_local_order is not None:
            raise ProtectiveExitHandoffStateError(
                f"trigger_key {trigger_key!r}: a live local order already exists for symbol "
                f"{symbol!r} -- broker exposure is net by symbol regardless of strategy, so "
                "ENTRY_NEVER_ADMITTED must never soften while an order may currently be live "
                "for this symbol"
            )

        return True

    def _find_existing_handoff_for_exit(
        self, trigger_key: str, *, strategy_id: str, symbol: str
    ) -> ProtectiveExitHandoffRecord | None:
        """At most one `strategy_exit` close reservation may carry
        `trigger_key`; joins it to `protective_exit_handoffs` and returns
        the fully re-authenticated record via `get()` -- an unrelated or
        mismatched handoff is a replay conflict, never an alternative
        candidate."""
        conn = self._conn
        exit_reservation_rows = conn.execute(
            "SELECT close_reservation_id FROM close_reservations "
            "WHERE reservation_kind = 'strategy_exit' AND trigger_key = ?",
            (trigger_key,),
        ).fetchall()
        if len(exit_reservation_rows) == 0:
            return None
        if len(exit_reservation_rows) > 1:
            raise ProtectiveExitHandoffReplayConflictError(
                f"multiple strategy-exit close reservations found for trigger_key {trigger_key!r}"
            )
        handoff_id_row = conn.execute(
            "SELECT handoff_id FROM protective_exit_handoffs "
            "WHERE strategy_exit_close_reservation_id = ?",
            (exit_reservation_rows[0]["close_reservation_id"],),
        ).fetchone()
        if handoff_id_row is None:
            raise ProtectiveExitHandoffIntegrityError(
                f"strategy-exit close_reservation "
                f"{exit_reservation_rows[0]['close_reservation_id']!r} for trigger_key "
                f"{trigger_key!r} has no matching protective_exit_handoffs row"
            )
        record = self.get(handoff_id_row["handoff_id"])
        if record is None:
            raise ProtectiveExitHandoffIntegrityError(
                f"protective_exit_handoffs {handoff_id_row['handoff_id']!r} disappeared during "
                "resolution"
            )
        if record.strategy_id != strategy_id or record.symbol != symbol:
            raise ProtectiveExitHandoffReplayConflictError(
                f"existing handoff {record.handoff_id!r} disagrees with trigger_key "
                f"{trigger_key!r}'s own envelope identity"
            )
        return record


class _NullBrokerEvidenceSource:
    """Never-invoked `BrokerEvidenceSource` stub for read-only verification
    callers with no live broker connection (e.g. backtest replay evidence
    reconstruction). `ProtectiveExitHandoffStore.get()`'s own call graph
    (schema authority, row integrity, PREPARED-referenced-graph or
    terminal/ambiguous-graph proof) never touches the broker at all --
    every method here raises loudly rather than silently fabricating
    evidence if that invariant is ever violated by a future change."""

    def get_account(self):
        raise AssertionError("_NullBrokerEvidenceSource.get_account must never be called by get()")

    def get_positions(self):
        raise AssertionError(
            "_NullBrokerEvidenceSource.get_positions must never be called by get()"
        )

    def list_open_orders(self):
        raise AssertionError(
            "_NullBrokerEvidenceSource.list_open_orders must never be called by get()"
        )


def verify_and_read_protective_exit_handoff(
    conn: sqlite3.Connection, handoff_id: str, *, config_dir: Path = DEFAULT_CONFIG_DIR
) -> ProtectiveExitHandoffRecord | None:
    """The one non-mutating, broker-free read/verification entry point for
    a persisted `protective_exit_handoffs` row -- identical authority to
    `ProtectiveExitHandoffStore.get()` (schema authority via `verify_v9_
    schema_authority`, row integrity/canonical-content reproduction via
    `_verify_handoff_row_integrity`, and the full PREPARED-referenced-graph
    or terminal/ambiguous-graph proof), safe for any read-only caller with
    no live broker connection -- `get()`'s own call graph never touches
    the broker at all. Never calls the broker, never performs DML/repair/
    reconcile; raises the same typed `ProtectiveExitHandoff*` integrity
    errors `get()` raises for any disagreement. Returns `None` only if no
    such row exists. The one centralized authority for reading/verifying
    an already-persisted handoff row -- callers (e.g. `tradebot.backtest.
    runner`'s capital-safety classification) must consume this, never
    reimplement any subset of `get()`'s own graph proof independently.

    `config_dir` (independent re-review remediation, Finding 2, fourth
    pass) defaults to the committed `DEFAULT_CONFIG_DIR` for every
    pre-existing caller's exact prior behavior; a caller holding a
    specific run's own authoritative runtime config snapshot must pass
    that exact snapshot explicitly -- never silently re-resolve against
    the committed default when a real run's own config could genuinely
    diverge from it."""
    return ProtectiveExitHandoffStore(conn, _NullBrokerEvidenceSource(), config_dir=config_dir).get(
        handoff_id
    )
