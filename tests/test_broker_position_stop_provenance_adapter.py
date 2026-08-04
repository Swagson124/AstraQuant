"""Tests for tradebot.execution.broker_position_stop_provenance_adapter
(independent-review remediation, 6th round Finding 3; rewritten for 7th
round Findings 1/2/4): real SQLite, the real admission schema, no
broker/paper/live action."""

from __future__ import annotations

import decimal
import sqlite3
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from tradebot.core.identity import build_expected_child_spec_id
from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, Position, TimeInForce
from tradebot.core.scaled_decimal import RoundingDirection, to_scaled_int
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.phase7b_close_reservation_store import (
    _build_safety_canonical_identity,
)
from tradebot.execution.admission.phase7b_schema import NEW_TABLE_DDL
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.broker_position_stop_provenance_adapter import (
    BrokerPositionStopProvenanceAdapter,
    BrokerPositionStopProvenanceIntegrityError,
    BrokerPositionStopProvenanceUnresolvedError,
)

_NOW = "2026-08-03T00:00:00+00:00"

# 10th-round remediation: SPY/QQQ (equity) is the only market_type this
# resolver ever supports, and `_resolve_execution_terms`/
# `_resolve_time_in_force` (phase7b_entry_reservation_store.py,
# phase7b_close_reservation_store.py) both resolve equity's time_in_force
# to exactly this one committed constant -- never a fixture-invented value.
_EQUITY_TIME_IN_FORCE = "day"


def _scaled(value: Decimal, scale: int) -> int:
    return to_scaled_int(value, scale, RoundingDirection.FLOOR)


def _epoch_us(iso: str = _NOW) -> int:
    delta = datetime.fromisoformat(iso) - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


def _canonical_identity(strategy_id: str, symbol: str, side: str) -> str:
    """Mirrors `execution.idempotency.build_canonical_identity`'s own
    `strategy_id|symbol|side|decision_time` join format (that module's
    `_DELIMITER`/field order) closely enough for the resolver's own
    prefix-based `canonical_identity` cross-check -- the exact
    `decision_time` value is not independently reconstructible from this
    schema and is not asserted on. This is the real scheme for an *entry*
    order in both production paths; it was never the real scheme for a
    *close* order (10th-round remediation, Finding 2) -- see
    `_oto_child_canonical_identity`/`_build_safety_canonical_identity`
    below for the two real close-order schemes."""
    return f"{strategy_id}|{symbol}|{side}|{_NOW}"


def _oto_child_canonical_identity(parent_client_order_id: str) -> str:
    """The real, exact scheme `AdmissionStore.t2b_response_ingestion`
    journals an OTO stop child's `orders.canonical_identity` with
    (store.py: `canonical_identity=f"{parent_client_order_id}|stop_child"`)
    -- never the ordinary `strategy_id|symbol|side|decision_time` entry
    scheme (10th-round remediation, Finding 2)."""
    return f"{parent_client_order_id}|stop_child"


def _seed_protected_position(
    conn,
    *,
    symbol: str = "SPY",
    strategy_id: str = "momentum",
    entry_price: Decimal = Decimal("450.00"),
    quantity: Decimal = Decimal("10"),
    stop_price: Decimal = Decimal("440.00"),
    covered_quantity: Decimal | None = None,
    price_scale: int = 2,
    quantity_scale: int = 0,
    episode_state: str = "OPEN",
    stop_state: str = "ACTIVE",
    protection_mode: str = "oto_stop_attached",
    reservation_symbol: str | None = None,
    reservation_episode_id: str | None = None,
    reservation_state: str = "FILLED",
    entry_reservation_strategy_id: str | None = None,
    entry_filled_quantity: Decimal | None = None,
    entry_order_broker_order_id: str | None = "__default__",
    entry_order_status: str | None = None,
    entry_order_strategy_id: str | None = None,
    entry_order_type: str = "limit",
    entry_order_quantity: Decimal | None = None,
    entry_order_limit_price: Decimal | None = None,
    entry_order_canonical_identity: str | None = None,
    entry_order_time_in_force: str | None = None,
    close_reservation_symbol: str | None = None,
    close_reservation_episode_id: str | None = None,
    close_reservation_kind: str = "protective_stop",
    close_reservation_state: str = "CLAIMED",
    close_reservation_strategy_id: str | None = None,
    close_reservation_parent_entry_reservation_id: str | None = "__default__",
    close_reservation_safety_authorization_id: str | None = "__default__",
    close_reservation_originating_contingent_authorization_id: str | None = "__default__",
    close_granted_quantity: Decimal | None = None,
    close_filled_quantity: Decimal = Decimal("0"),
    close_released_quantity: Decimal = Decimal("0"),
    close_order_broker_order_id: str | None = "__default__",
    close_order_status: str = "submitted",
    close_order_strategy_id: str | None = None,
    close_order_order_type: str = "stop",
    close_order_time_in_force: str | None = None,
    close_order_canonical_identity: str | None = None,
    close_order_limit_price: Decimal | None = None,
    protective_stop_limit_price: Decimal | None = None,
    claimed_client_order_id: str | None = "__default__",
    suffix: str = "1",
    skip_entry_reservation: bool = False,
    include_oto_chain: bool | None = None,
    oto_child_client_order_id: str | None = "__default__",
    oto_expected_max_quantity: Decimal | None = None,
    oto_expected_stop_price: Decimal | None = None,
    oto_expected_order_type: str = "stop",
    oto_expected_time_in_force: str | None = None,
    oto_expected_child_spec_id: str | None = None,
    cpa_state: str = "CONVERTED",
    cpa_entry_reservation_id: str | None = "__default__",
    cpa_parent_client_order_id: str | None = "__default__",
    cpa_position_episode_id: str | None = "__default__",
    cpa_quantity_scale: int | None = None,
    cpa_authorized_quantity: Decimal | None = None,
    cpa_activated_quantity: Decimal = Decimal("0"),
    cpa_released_quantity: Decimal = Decimal("0"),
    cpa_converted_quantity: Decimal = Decimal("0"),
    include_trigger_envelope: bool = True,
    entry_trigger_decision_time: str | None = None,
    hsa_state: str = "CONSUMED",
    hsa_position_episode_id: str | None = "__default__",
    hsa_strategy_id: str | None = "__default__",
    hsa_symbol: str | None = "__default__",
    hsa_side: str = "sell",
    hsa_order_type: str | None = "__default__",
    hsa_purpose: str = "protective_stop_restoration",
    hsa_quantity_scale: int | None = "__default__",
    hsa_max_authorized_quantity: Decimal | None = "__default__",
    hsa_trigger_key: str | None = "__default__",
    hsa_expected_client_order_id: str | None = "__default__",
    hsa_consumed_close_reservation_id: str | None = "__default__",
    hsa_consumed_client_order_id: str | None = "__default__",
    hsa_consumed_at: int | None = "__default__",
    skip_hold_safety_authorization: bool = False,
    sce_verifier_status: str = "VERIFIED",
    sce_final_quantized_quantity: Decimal | None = "__default__",
    sce_safety_authorization_id: str | None = "__default__",
    sce_linked_close_reservation_id: str | None = "__default__",
    sce_consumed_by_close_reservation_id: str | None = "__default__",
    sce_consumed_at: int | None = "__default__",
    skip_consumption_evidence: bool = False,
    close_order_skip_fill_rows: bool = False,
    close_order_fill_quantities_override: list[Decimal] | None = None,
    close_order_add_unrelated_fill: bool = False,
) -> dict[str, str]:
    """Seeds a complete, durable local provenance chain: an OPEN
    position_episode; a genuinely FILLED entry_reservations row claimed
    against a real local BUY `orders` row (broker_order_id set); a
    CLAIMED close_reservations row (kind `protective_stop`) claimed
    against a real local SELL stop `orders` row (broker_order_id set);
    an ACTIVE protective_stops row naming both; and, for the default
    `oto_stop_attached` protection_mode, the full
    contingent_protective_authorizations/oto_expected_children/
    oto_children chain the resolver requires (independent-review
    remediation, 8th round, Finding 1, and 9th round, Finding 2). Every
    optional override lets a test break exactly one link to prove the
    resolver's own fail-closed behavior.

    `entry_reservations.original_quantity` is always the entry order's own
    `quantity` (never `entry_filled_quantity`) -- mirroring production
    (`phase7b_entry_reservation_store._admit_reserved`/
    `AdmissionStore.t2a_presubmit_admission` both set the journaled order's
    `quantity` from `original_quantity`), with `remaining_quantity` derived
    so the schema's own `filled_quantity + remaining_quantity +
    released_quantity = original_quantity` CHECK holds for a genuinely
    partial entry fill.
    """
    if covered_quantity is None:
        covered_quantity = quantity
    if entry_filled_quantity is None:
        entry_filled_quantity = quantity
    if close_granted_quantity is None:
        close_granted_quantity = quantity
    if include_oto_chain is None:
        include_oto_chain = protection_mode == "oto_stop_attached"
    reservation_symbol = symbol if reservation_symbol is None else reservation_symbol
    close_reservation_symbol = (
        symbol if close_reservation_symbol is None else close_reservation_symbol
    )
    entry_reservation_strategy_id = (
        strategy_id if entry_reservation_strategy_id is None else entry_reservation_strategy_id
    )
    close_reservation_strategy_id = (
        strategy_id if close_reservation_strategy_id is None else close_reservation_strategy_id
    )
    entry_order_strategy_id = (
        strategy_id if entry_order_strategy_id is None else entry_order_strategy_id
    )
    close_order_strategy_id = (
        strategy_id if close_order_strategy_id is None else close_order_strategy_id
    )
    if entry_order_status is None:
        entry_order_status = "filled" if reservation_state == "FILLED" else "partially_filled"
    if entry_order_quantity is None:
        entry_order_quantity = quantity
    if entry_order_limit_price is None:
        entry_order_limit_price = entry_price
    if oto_expected_max_quantity is None:
        oto_expected_max_quantity = entry_order_quantity
    if oto_expected_stop_price is None:
        oto_expected_stop_price = stop_price
    # 10th-round remediation, Finding 1: SPY/QQQ (equity) always resolves
    # to time_in_force 'day' in both real committed market-type mappings
    # (`_resolve_execution_terms`/`_resolve_time_in_force`); the OTO
    # parent/expected-child pair are additionally bound to the exact same
    # `time_in_force` local variable in `OtoSubmitter.submit`, so a
    # realistic fixture keeps all three equal by default.
    if close_order_time_in_force is None:
        close_order_time_in_force = _EQUITY_TIME_IN_FORCE
    if oto_expected_time_in_force is None:
        oto_expected_time_in_force = close_order_time_in_force
    if entry_order_time_in_force is None:
        entry_order_time_in_force = (
            oto_expected_time_in_force
            if protection_mode == "oto_stop_attached"
            else _EQUITY_TIME_IN_FORCE
        )
    if cpa_quantity_scale is None:
        cpa_quantity_scale = quantity_scale
    if cpa_authorized_quantity is None:
        cpa_authorized_quantity = quantity

    trigger_key = f"trigger-{symbol.lower()}-{suffix}"
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'strategy_signal', ?)",
        (f"trg-{symbol.lower()}-{suffix}", trigger_key, _NOW),
    )

    # 10th-round remediation, reviewer addendum: production always mints a
    # trigger_signal_envelopes row atomically with the triggering
    # strategy_signal -- its own decision_time is the real, deterministic
    # authority the entry order's canonical_identity is built from
    # (execution.idempotency.build_canonical_identity). Seeded here (real
    # DDL borrowed from phase7b_schema.NEW_TABLE_DDL, applied by `_connect`
    # below -- not the full migration) so the default fixture matches real
    # production content; `include_trigger_envelope=False` or an
    # `entry_trigger_decision_time` override lets a test break exactly
    # this link.
    if include_trigger_envelope:
        policy_hash = f"policy-{trigger_key}"
        conn.execute(
            "INSERT INTO risk_policy_snapshots "
            "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
            "first_recorded_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (policy_hash, 1, "{}", 1, _NOW),
        )
        conn.execute(
            "INSERT INTO trigger_signal_envelopes "
            "(trigger_key, schema_version, strategy_id, symbol, action, decision_time, "
            "timeframe, source_bar_identity, payload_json, payload_hash, policy_hash, "
            "economic_expiry_at, recorded_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                trigger_key,
                1,
                entry_reservation_strategy_id,
                reservation_symbol,
                "buy",
                _NOW if entry_trigger_decision_time is None else entry_trigger_decision_time,
                "5m",
                f"bar-{trigger_key}",
                "{}",
                f"hash-{trigger_key}",
                policy_hash,
                _NOW,
                _NOW,
            ),
        )

    position_episode_id = f"pe-{symbol.lower()}-{suffix}"
    conn.execute(
        "INSERT INTO position_episodes "
        "(position_episode_id, symbol, strategy_id, opened_at, state, "
        "quantity_scale, actual_avg_entry_price, price_scale) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            position_episode_id,
            symbol,
            strategy_id,
            _NOW,
            episode_state,
            quantity_scale,
            _scaled(entry_price, price_scale),
            price_scale,
        ),
    )

    entry_reservation_id = f"er-{symbol.lower()}-{suffix}"
    reservation_episode_id_value = (
        position_episode_id if reservation_episode_id is None else reservation_episode_id
    )
    entry_client_order_id = f"eo-{symbol.lower()}-{suffix}"
    resolved_entry_order_broker_order_id = (
        f"broker-{entry_client_order_id}"
        if entry_order_broker_order_id == "__default__"
        else entry_order_broker_order_id
    )
    resolved_entry_order_canonical_identity = (
        _canonical_identity(entry_order_strategy_id, reservation_symbol, "buy")
        if entry_order_canonical_identity is None
        else entry_order_canonical_identity
    )
    if not skip_entry_reservation:
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, limit_price, broker_order_id, "
            "filled_quantity, created_at) "
            "VALUES (?, ?, ?, ?, 'buy', ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                entry_client_order_id,
                resolved_entry_order_canonical_identity,
                entry_order_strategy_id,
                reservation_symbol,
                float(entry_order_quantity),
                entry_order_type,
                entry_order_time_in_force,
                entry_order_status,
                float(entry_order_limit_price),
                resolved_entry_order_broker_order_id,
                float(entry_filled_quantity),
                _NOW,
            ),
        )
        entry_reservation_remaining_quantity = quantity - entry_filled_quantity
        conn.execute(
            "INSERT INTO entry_reservations "
            "(entry_reservation_id, trigger_key, position_episode_id, strategy_id, symbol, "
            "quantity_scale, price_scale, money_scale, original_quantity, filled_quantity, "
            "remaining_quantity, released_quantity, max_limit_price, original_notional, "
            "original_risk_amount, state, claimed_client_order_id, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?)",
            (
                entry_reservation_id,
                trigger_key,
                reservation_episode_id_value,
                entry_reservation_strategy_id,
                reservation_symbol,
                quantity_scale,
                price_scale,
                price_scale,
                _scaled(quantity, quantity_scale),
                _scaled(entry_filled_quantity, quantity_scale),
                _scaled(entry_reservation_remaining_quantity, quantity_scale),
                _scaled(entry_price, price_scale),
                _scaled(quantity * entry_price, price_scale),
                _scaled(quantity * (entry_price - stop_price), price_scale),
                reservation_state,
                entry_client_order_id,
                _NOW,
                _NOW,
            ),
        )

    # Moved ahead of close_reservations (originally created after
    # protective_stops): close_reservations.originating_contingent_
    # authorization_id is a real FOREIGN KEY against this row (10th-round
    # remediation, Finding 2), so under `PRAGMA foreign_keys = ON`
    # (core.sqlite_util.open_connection) the CPA row must exist first.
    contingent_authorization_id = f"cpa-{symbol.lower()}-{suffix}"
    expected_child_spec_id: str | None = None
    if include_oto_chain and not skip_entry_reservation:
        resolved_cpa_entry_reservation_id = (
            entry_reservation_id
            if cpa_entry_reservation_id == "__default__"
            else cpa_entry_reservation_id
        )
        resolved_cpa_parent_client_order_id = (
            entry_client_order_id
            if cpa_parent_client_order_id == "__default__"
            else cpa_parent_client_order_id
        )
        resolved_cpa_position_episode_id = (
            position_episode_id
            if cpa_position_episode_id == "__default__"
            else cpa_position_episode_id
        )
        conn.execute(
            "INSERT INTO contingent_protective_authorizations "
            "(contingent_authorization_id, entry_reservation_id, position_episode_id, "
            "parent_client_order_id, symbol, strategy_id, quantity_scale, "
            "authorized_quantity, activated_quantity, released_quantity, converted_quantity, "
            "state, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                contingent_authorization_id,
                resolved_cpa_entry_reservation_id,
                resolved_cpa_position_episode_id,
                resolved_cpa_parent_client_order_id,
                symbol,
                strategy_id,
                cpa_quantity_scale,
                _scaled(cpa_authorized_quantity, cpa_quantity_scale),
                _scaled(cpa_activated_quantity, cpa_quantity_scale),
                _scaled(cpa_released_quantity, cpa_quantity_scale),
                _scaled(cpa_converted_quantity, cpa_quantity_scale),
                cpa_state,
                _NOW,
                _NOW,
            ),
        )
        # The real, exact scheme `AdmissionStore.t2a_presubmit_admission`
        # mints this identity with (core.identity.
        # build_expected_child_spec_id(parent_client_order_id, 'stop_child'))
        # -- never a fixture-invented id (10th-round remediation, Finding 2).
        expected_child_spec_id = (
            build_expected_child_spec_id(entry_client_order_id, "stop_child")
            if oto_expected_child_spec_id is None
            else oto_expected_child_spec_id
        )
        conn.execute(
            "INSERT INTO oto_expected_children "
            "(expected_child_spec_id, parent_client_order_id, contingent_authorization_id, "
            "symbol, side, max_quantity, quantity_scale, stop_price, price_scale, "
            "order_type, time_in_force, created_at) "
            "VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, ?, ?, ?, ?)",
            (
                expected_child_spec_id,
                entry_client_order_id,
                contingent_authorization_id,
                symbol,
                _scaled(oto_expected_max_quantity, quantity_scale),
                quantity_scale,
                _scaled(oto_expected_stop_price, price_scale),
                price_scale,
                oto_expected_order_type,
                oto_expected_time_in_force,
                _NOW,
            ),
        )

    resolved_claimed_client_order_id = (
        f"co-{symbol.lower()}-{suffix}"
        if claimed_client_order_id == "__default__"
        else claimed_client_order_id
    )
    resolved_close_order_broker_order_id = (
        f"broker-{resolved_claimed_client_order_id}"
        if close_order_broker_order_id == "__default__"
        else close_order_broker_order_id
    )
    # 10th-round remediation, Finding 2: a close order's real
    # canonical_identity scheme depends on its protection_mode -- an OTO
    # stop child is always `f"{parent_client_order_id}|stop_child"`
    # (`AdmissionStore.t2b_response_ingestion`), never the ordinary entry
    # `strategy_id|symbol|side|decision_time` scheme; a post-fill
    # broker-stop close is always `_build_safety_canonical_identity`'s
    # `strategy_id|symbol|sell|safety_authorization|safety_authorization_id`
    # scheme (`phase7b_close_reservation_store._admit_safety_reserved`).
    # Defaults to None even for a non-OTO close (rather than a fabricated
    # id) so the default fixture never has to satisfy `close_reservations.
    # safety_authorization_id`'s real FOREIGN KEY against
    # hold_safety_authorizations (SQLite never enforces a FOREIGN KEY on a
    # NULL value) -- a test exercising a real, non-NULL safety_
    # authorization_id must seed its own matching hold_safety_
    # authorizations row explicitly.
    resolved_close_reservation_safety_authorization_id = (
        None
        if close_reservation_safety_authorization_id == "__default__"
        else close_reservation_safety_authorization_id
    )
    if close_order_canonical_identity is not None:
        resolved_close_order_canonical_identity = close_order_canonical_identity
    elif protection_mode == "oto_stop_attached":
        resolved_close_order_canonical_identity = _oto_child_canonical_identity(
            entry_client_order_id
        )
    elif resolved_close_reservation_safety_authorization_id is not None:
        resolved_close_order_canonical_identity = _build_safety_canonical_identity(
            close_order_strategy_id, symbol, resolved_close_reservation_safety_authorization_id
        )
    else:
        # No real hold_safety_authorizations row is seeded by default (it
        # would need a full trigger_integrity_holds/hold_safety_
        # authorizations FK chain, out of this narrow adapter's scope) --
        # `_build_safety_canonical_identity` requires a non-None id, so a
        # default fixture with no safety_authorization_id builds the same
        # strategy/symbol/side/marker prefix by hand instead. The resolver
        # only asserts on that prefix when the id column is NULL.
        resolved_close_order_canonical_identity = (
            f"{close_order_strategy_id}|{symbol}|sell|safety_authorization|unset"
        )
    if resolved_claimed_client_order_id is not None:
        # close_reservations.claimed_client_order_id carries a FOREIGN KEY
        # against the journal's own `orders` table -- a matching row must
        # exist first. Broker-order *confirmation* still comes only from
        # the caller-supplied `broker_open_orders` evidence passed to
        # `resolve()`; this local row is the separate, independently-
        # verified journal record the resolver now also proves (8th
        # round, Finding 1).
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, stop_price, limit_price, "
            "broker_order_id, filled_quantity, created_at) "
            "VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                resolved_claimed_client_order_id,
                resolved_close_order_canonical_identity,
                close_order_strategy_id,
                symbol,
                float(close_granted_quantity),
                close_order_order_type,
                close_order_time_in_force,
                close_order_status,
                float(stop_price),
                None if close_order_limit_price is None else float(close_order_limit_price),
                resolved_close_order_broker_order_id,
                float(close_filled_quantity),
                _NOW,
            ),
        )
        if close_filled_quantity > 0:
            close_fill_quantities = (
                [close_filled_quantity]
                if close_order_fill_quantities_override is None
                else close_order_fill_quantities_override
            )
            if not close_order_skip_fill_rows:
                for idx, fill_quantity in enumerate(close_fill_quantities):
                    conn.execute(
                        "INSERT INTO fills "
                        "(fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (
                            f"fill-{resolved_claimed_client_order_id}-{idx}",
                            resolved_claimed_client_order_id,
                            symbol,
                            "sell",
                            float(fill_quantity),
                            1.0,
                            _NOW,
                        ),
                    )
            if close_order_add_unrelated_fill:
                conn.execute(
                    "INSERT INTO fills "
                    "(fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"fill-{resolved_claimed_client_order_id}-unrelated",
                        resolved_claimed_client_order_id,
                        "UNRELATED",
                        "sell",
                        1.0,
                        1.0,
                        _NOW,
                    ),
                )

    close_reservation_id = f"cr-{symbol.lower()}-{suffix}"
    resolved_close_parent_entry_reservation_id = (
        entry_reservation_id
        if close_reservation_parent_entry_reservation_id == "__default__"
        else close_reservation_parent_entry_reservation_id
    )
    close_remaining_quantity = (
        close_granted_quantity - close_filled_quantity - close_released_quantity
    )
    resolved_close_reservation_originating_contingent_authorization_id = (
        (
            contingent_authorization_id
            if (
                protection_mode == "oto_stop_attached"
                and include_oto_chain
                and not skip_entry_reservation
            )
            else None
        )
        if close_reservation_originating_contingent_authorization_id == "__default__"
        else close_reservation_originating_contingent_authorization_id
    )
    # 11th-round independent-review remediation, Finding 4: claimed_at is
    # only ever non-NULL once a reservation has genuinely been claimed
    # (mirrors close_reservations' own real state-shape contract) --
    # this resolver now binds hold_safety_authorizations.consumed_at
    # against this exact value for a non-OTO safety close.
    resolved_close_reservation_claimed_at = (
        _epoch_us() if resolved_claimed_client_order_id is not None else None
    )
    is_non_oto_safety_close = (
        protection_mode == "post_fill_best_effort_broker_stop"
        and resolved_close_reservation_safety_authorization_id is not None
    )
    resolved_close_reservation_consumption_evidence_id = (
        f"sce-{symbol.lower()}-{suffix}"
        if is_non_oto_safety_close and not skip_consumption_evidence
        else None
    )
    conn.execute(
        "INSERT INTO close_reservations "
        "(close_reservation_id, trigger_key, position_episode_id, parent_entry_reservation_id, "
        "originating_contingent_authorization_id, safety_authorization_id, "
        "reservation_kind, strategy_id, symbol, quantity_scale, price_scale, "
        "requested_quantity, granted_quantity, filled_quantity, remaining_quantity, "
        "released_quantity, state, claimed_client_order_id, claimed_at, "
        "consumption_evidence_id, created_at, expires_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            close_reservation_id,
            trigger_key,
            (
                position_episode_id
                if close_reservation_episode_id is None
                else close_reservation_episode_id
            ),
            resolved_close_parent_entry_reservation_id,
            resolved_close_reservation_originating_contingent_authorization_id,
            resolved_close_reservation_safety_authorization_id,
            close_reservation_kind,
            close_reservation_strategy_id,
            close_reservation_symbol,
            quantity_scale,
            price_scale,
            _scaled(close_granted_quantity, quantity_scale),
            _scaled(close_granted_quantity, quantity_scale),
            _scaled(close_filled_quantity, quantity_scale),
            _scaled(close_remaining_quantity, quantity_scale),
            _scaled(close_released_quantity, quantity_scale),
            close_reservation_state,
            resolved_claimed_client_order_id,
            resolved_close_reservation_claimed_at,
            resolved_close_reservation_consumption_evidence_id,
            _NOW,
            _NOW,
        ),
    )

    # 11th-round independent-review remediation, Finding 4: a non-OTO
    # (post_fill_best_effort_broker_stop) close with a real
    # safety_authorization_id gets a fully valid, reciprocally-linked
    # hold_safety_authorizations/safety_consumption_evidence chain seeded
    # by default (mirroring what production's own
    # trg_close_reservation_claim_consumes_safety_authorization/
    # _admit_safety_reserved atomically guarantee) -- unless the caller
    # opts out via skip_hold_safety_authorization/skip_consumption_evidence
    # or overrides individual fields to break exactly one link.
    if is_non_oto_safety_close and not skip_hold_safety_authorization:
        resolved_hsa_position_episode_id = (
            position_episode_id
            if hsa_position_episode_id == "__default__"
            else hsa_position_episode_id
        )
        resolved_hsa_strategy_id = (
            close_order_strategy_id if hsa_strategy_id == "__default__" else hsa_strategy_id
        )
        resolved_hsa_symbol = symbol if hsa_symbol == "__default__" else hsa_symbol
        resolved_hsa_order_type = (
            close_order_order_type if hsa_order_type == "__default__" else hsa_order_type
        )
        resolved_hsa_quantity_scale = (
            quantity_scale if hsa_quantity_scale == "__default__" else hsa_quantity_scale
        )
        resolved_hsa_max_authorized_quantity = (
            close_granted_quantity
            if hsa_max_authorized_quantity == "__default__"
            else hsa_max_authorized_quantity
        )
        resolved_hsa_trigger_key = (
            trigger_key if hsa_trigger_key == "__default__" else hsa_trigger_key
        )
        resolved_hsa_expected_client_order_id = (
            resolved_claimed_client_order_id
            if hsa_expected_client_order_id == "__default__"
            else hsa_expected_client_order_id
        )
        resolved_hsa_consumed_close_reservation_id = (
            close_reservation_id
            if hsa_consumed_close_reservation_id == "__default__"
            else hsa_consumed_close_reservation_id
        )
        resolved_hsa_consumed_client_order_id = (
            resolved_claimed_client_order_id
            if hsa_consumed_client_order_id == "__default__"
            else hsa_consumed_client_order_id
        )
        resolved_hsa_consumed_at = (
            resolved_close_reservation_claimed_at
            if hsa_consumed_at == "__default__"
            else hsa_consumed_at
        )

        hold_id = f"hold-{symbol.lower()}-{suffix}"
        conn.execute(
            "INSERT INTO trigger_integrity_holds "
            "(hold_id, hold_type, trigger_key, reason, detail_json, created_at, state) "
            "VALUES (?, 'MIGRATION_ANOMALY', ?, 'episode_relationship_mismatch', '{}', ?, "
            "'ACTIVE')",
            (hold_id, resolved_hsa_trigger_key, _epoch_us()),
        )
        conn.execute(
            "INSERT INTO hold_safety_authorizations "
            "(safety_authorization_id, hold_id, trigger_key, position_episode_id, strategy_id, "
            "symbol, side, order_type, purpose, quantity_scale, quantity_increment_scaled, "
            "instrument_policy_hash, initial_unprotected_quantity, max_authorized_quantity, "
            "creation_evidence_json, creation_evidence_hash, expected_client_order_id, "
            "client_order_id_scheme, client_order_id_scheme_version, authorized_at, "
            "linked_close_reservation_id, consumed_close_reservation_id, "
            "consumed_client_order_id, consumed_at, state) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'safety_authorization_v1', "
            "1, ?, ?, ?, ?, ?, ?)",
            (
                resolved_close_reservation_safety_authorization_id,
                hold_id,
                resolved_hsa_trigger_key,
                resolved_hsa_position_episode_id,
                resolved_hsa_strategy_id,
                resolved_hsa_symbol,
                hsa_side,
                resolved_hsa_order_type,
                hsa_purpose,
                resolved_hsa_quantity_scale,
                1,
                f"policy-{symbol.lower()}",
                _scaled(close_granted_quantity, quantity_scale) or 1,
                _scaled(resolved_hsa_max_authorized_quantity, resolved_hsa_quantity_scale),
                "{}",
                f"hash-{close_reservation_id}",
                resolved_hsa_expected_client_order_id,
                _epoch_us(),
                resolved_hsa_consumed_close_reservation_id,
                resolved_hsa_consumed_close_reservation_id,
                resolved_hsa_consumed_client_order_id,
                resolved_hsa_consumed_at,
                hsa_state,
            ),
        )

        if not skip_consumption_evidence:
            resolved_sce_final_quantized_quantity = (
                close_granted_quantity
                if sce_final_quantized_quantity == "__default__"
                else sce_final_quantized_quantity
            )
            resolved_sce_safety_authorization_id = (
                resolved_close_reservation_safety_authorization_id
                if sce_safety_authorization_id == "__default__"
                else sce_safety_authorization_id
            )
            resolved_sce_linked_close_reservation_id = (
                close_reservation_id
                if sce_linked_close_reservation_id == "__default__"
                else sce_linked_close_reservation_id
            )
            resolved_sce_consumed_by_close_reservation_id = (
                close_reservation_id
                if sce_consumed_by_close_reservation_id == "__default__"
                else sce_consumed_by_close_reservation_id
            )
            resolved_sce_consumed_at = (
                resolved_close_reservation_claimed_at
                if sce_consumed_at == "__default__"
                else sce_consumed_at
            )
            conn.execute(
                "INSERT INTO safety_consumption_evidence "
                "(consumption_evidence_id, safety_authorization_id, "
                "linked_close_reservation_id, attempt_number, account_snapshot_identity, "
                "exposure_ledger_snapshot_identity, current_open_long_quantity, "
                "competing_obligations_json, protective_coverage_json, "
                "cancellation_ambiguity_json, instrument_policy_hash, authorization_maximum, "
                "computed_safely_closable_quantity, final_quantized_quantity, quantity_scale, "
                "quantity_increment_scaled, computed_at, valid_until_at, "
                "canonical_evidence_json, canonical_evidence_hash, verifier_version, "
                "verifier_status, consumed_by_close_reservation_id, consumed_at) "
                "VALUES (?, ?, ?, 1, ?, ?, ?, '{}', '{}', '{}', ?, ?, ?, ?, ?, 1, ?, ?, '{}', ?, "
                "'v1', ?, ?, ?)",
                (
                    resolved_close_reservation_consumption_evidence_id,
                    resolved_sce_safety_authorization_id,
                    resolved_sce_linked_close_reservation_id,
                    f"acct-{close_reservation_id}",
                    f"ledger-{close_reservation_id}",
                    _scaled(close_granted_quantity, quantity_scale),
                    f"policy-{symbol.lower()}",
                    _scaled(resolved_hsa_max_authorized_quantity, resolved_hsa_quantity_scale),
                    _scaled(close_granted_quantity, quantity_scale),
                    (
                        None
                        if resolved_sce_final_quantized_quantity is None
                        else _scaled(resolved_sce_final_quantized_quantity, quantity_scale)
                    ),
                    quantity_scale,
                    _epoch_us(),
                    _epoch_us("2026-08-04T00:00:00+00:00"),
                    f"hash-sce-{close_reservation_id}",
                    sce_verifier_status,
                    resolved_sce_consumed_by_close_reservation_id,
                    resolved_sce_consumed_at,
                ),
            )

    protective_stop_id = f"ps-{symbol.lower()}-{suffix}"
    conn.execute(
        "INSERT INTO protective_stops "
        "(protective_stop_id, position_episode_id, parent_entry_reservation_id, "
        "close_reservation_id, protection_mode, state, stop_price, limit_price, price_scale, "
        "covered_quantity, quantity_scale, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            protective_stop_id,
            position_episode_id,
            entry_reservation_id,
            close_reservation_id,
            protection_mode,
            stop_state,
            _scaled(stop_price, price_scale),
            (
                None
                if protective_stop_limit_price is None
                else _scaled(protective_stop_limit_price, price_scale)
            ),
            price_scale,
            _scaled(covered_quantity, quantity_scale),
            quantity_scale,
            _NOW,
        ),
    )

    if include_oto_chain and not skip_entry_reservation:
        resolved_oto_child_client_order_id = (
            resolved_claimed_client_order_id
            if oto_child_client_order_id == "__default__"
            else oto_child_client_order_id
        )
        if resolved_oto_child_client_order_id is not None:
            conn.execute(
                "INSERT INTO oto_children "
                "(expected_child_spec_id, child_client_order_id, resolved_at) "
                "VALUES (?, ?, ?)",
                (expected_child_spec_id, resolved_oto_child_client_order_id, _NOW),
            )

    conn.commit()
    return {
        "position_episode_id": position_episode_id,
        "entry_reservation_id": entry_reservation_id,
        "close_reservation_id": close_reservation_id,
        "protective_stop_id": protective_stop_id,
        "trigger_key": trigger_key,
        "claimed_client_order_id": resolved_claimed_client_order_id,
        "entry_client_order_id": entry_client_order_id,
    }


def _position(
    symbol: str = "SPY", quantity: float = 10.0, avg_entry_price: float = 450.0
) -> Position:
    return Position(
        symbol=symbol, quantity=quantity, avg_entry_price=avg_entry_price, current_price=451.0
    )


def _broker_stop_order(
    *,
    symbol: str = "SPY",
    client_order_id: str = "co-spy-1",
    quantity: Decimal = Decimal("10"),
    filled_quantity: Decimal = Decimal("0"),
    stop_price: Decimal = Decimal("440.00"),
    status: OrderStatus = OrderStatus.SUBMITTED,
    side: OrderSide = OrderSide.SELL,
    order_type: OrderType = OrderType.STOP,
    time_in_force: TimeInForce = TimeInForce.DAY,
    limit_price: Decimal | None = None,
    broker_order_id: str | None = "__default__",
) -> Order:
    resolved_broker_order_id = (
        f"broker-{client_order_id}" if broker_order_id == "__default__" else broker_order_id
    )
    return Order(
        client_order_id=client_order_id,
        symbol=symbol,
        side=side,
        quantity=float(quantity),
        order_type=order_type,
        time_in_force=time_in_force,
        status=status,
        stop_price=float(stop_price),
        limit_price=None if limit_price is None else float(limit_price),
        filled_quantity=float(filled_quantity),
        broker_order_id=resolved_broker_order_id,
    )


def _seed_prior_close_reservation(
    conn,
    *,
    symbol: str,
    suffix: str,
    position_episode_id: str,
    parent_entry_reservation_id: str,
    strategy_id: str = "momentum",
    quantity_scale: int = 0,
    price_scale: int = 2,
    reservation_kind: str = "strategy_exit",
    state: str = "FILLED",
    granted_quantity: Decimal,
    filled_quantity: Decimal,
    released_quantity: Decimal = Decimal("0"),
    claimed_client_order_id: str | None = "__default__",
    order_symbol: str | None = None,
    order_strategy_id: str | None = None,
    order_side: str = "sell",
    order_status: str | None = None,
    order_broker_order_id: str | None = "__default__",
    order_filled_quantity: Decimal | None = None,
    skip_order: bool = False,
    skip_fill_rows: bool = False,
    fill_quantities_override: list[Decimal] | None = None,
    add_unrelated_fill: bool = False,
) -> str:
    """10th-round remediation, Finding 3: seeds a standalone
    close_reservations row against the same episode/parent entry as the
    resolved position but *not* named by the active protective_stops row
    (`protective_stops.close_reservation_id` is UNIQUE -- it can only ever
    name one) -- an earlier, already-finalized strategy exit or a
    superseded protective close, both of which genuinely reduced the
    position and must count toward "already sold" even though neither is
    the currently-ACTIVE close reservation this resolver's other checks
    otherwise verify end-to-end.

    11th-round independent-review remediation, Finding 1: a nonzero
    `filled_quantity` is only ever authentic when the row is genuinely
    claimed and that claim resolves to a real, broker-confirmed local
    `orders` row -- so, by default (whenever `filled_quantity > 0` and the
    caller has not opted out via `skip_order`/an explicit `claimed_client_
    order_id=None`), this now also seeds that matching `orders` row. A
    test proving the fail-closed rejection of an inauthentic row (bogus
    RESERVED, unclaimed, missing broker_order_id, mismatched identity)
    passes `skip_order=True` and/or its own explicit overrides instead.

    12th-round independent-review remediation, Finding 1: whenever a real
    `orders` row is seeded with a nonzero `filled_quantity`, this now also
    seeds real `fills` rows backing it -- by default exactly one, summing
    to that same `filled_quantity` -- so the default fixture matches
    production's genuine fill evidence. `skip_fill_rows=True` seeds the
    order with no backing fills at all (an inauthentic "phantom" fill);
    `fill_quantities_override` replaces the single default row with
    exactly the given list of fill quantities (an empty list is the same
    as `skip_fill_rows=True`; multiple entries prove several genuine
    partial fills summing to one order); `add_unrelated_fill=True` adds
    one extra fills row under the same client_order_id but a different
    symbol -- a tampered/mismatched fill row that must never be silently
    absorbed into the authenticated sum.
    """
    close_reservation_id = f"cr-{symbol.lower()}-{suffix}"
    trigger_key = f"trigger-{symbol.lower()}-{suffix}"
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
        "VALUES (?, ?, 'strategy_signal', ?)",
        (f"trg-{symbol.lower()}-{suffix}", trigger_key, _NOW),
    )
    remaining_quantity = granted_quantity - filled_quantity - released_quantity

    resolved_claimed_client_order_id = (
        (f"co-{symbol.lower()}-{suffix}" if filled_quantity > 0 and not skip_order else None)
        if claimed_client_order_id == "__default__"
        else claimed_client_order_id
    )
    if resolved_claimed_client_order_id is not None and not skip_order:
        resolved_order_symbol = symbol if order_symbol is None else order_symbol
        resolved_order_strategy_id = strategy_id if order_strategy_id is None else order_strategy_id
        if order_status is None:
            resolved_order_status = {
                "FILLED": "filled",
                "PARTIALLY_FILLED": "partially_filled",
                "SUBMITTED": "submitted",
                "CANCELLATION_PENDING": "partially_filled",
                "RELEASED": "filled",
            }.get(state, "filled")
        else:
            resolved_order_status = order_status
        resolved_order_broker_order_id = (
            f"broker-{resolved_claimed_client_order_id}"
            if order_broker_order_id == "__default__"
            else order_broker_order_id
        )
        resolved_order_filled_quantity = (
            filled_quantity if order_filled_quantity is None else order_filled_quantity
        )
        canonical_identity = (
            f"{resolved_order_strategy_id}|{symbol}|sell|safety_authorization|{suffix}"
        )
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, stop_price, "
            "broker_order_id, filled_quantity, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, 'stop', 'day', ?, ?, ?, ?, ?)",
            (
                resolved_claimed_client_order_id,
                canonical_identity,
                resolved_order_strategy_id,
                resolved_order_symbol,
                order_side,
                float(granted_quantity),
                resolved_order_status,
                0.0,
                resolved_order_broker_order_id,
                float(resolved_order_filled_quantity),
                _NOW,
            ),
        )
        if resolved_order_filled_quantity > 0:
            fill_quantities = (
                [resolved_order_filled_quantity]
                if fill_quantities_override is None
                else fill_quantities_override
            )
            if not skip_fill_rows:
                for idx, fill_quantity in enumerate(fill_quantities):
                    conn.execute(
                        "INSERT INTO fills "
                        "(fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (
                            f"fill-{resolved_claimed_client_order_id}-{idx}",
                            resolved_claimed_client_order_id,
                            resolved_order_symbol,
                            order_side,
                            float(fill_quantity),
                            1.0,
                            _NOW,
                        ),
                    )
            if add_unrelated_fill:
                conn.execute(
                    "INSERT INTO fills "
                    "(fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"fill-{resolved_claimed_client_order_id}-unrelated",
                        resolved_claimed_client_order_id,
                        "UNRELATED",
                        order_side,
                        1.0,
                        1.0,
                        _NOW,
                    ),
                )

    conn.execute(
        "INSERT INTO close_reservations "
        "(close_reservation_id, trigger_key, position_episode_id, parent_entry_reservation_id, "
        "reservation_kind, strategy_id, symbol, quantity_scale, price_scale, "
        "requested_quantity, granted_quantity, filled_quantity, remaining_quantity, "
        "released_quantity, state, claimed_client_order_id, created_at, expires_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            close_reservation_id,
            trigger_key,
            position_episode_id,
            parent_entry_reservation_id,
            reservation_kind,
            strategy_id,
            symbol,
            quantity_scale,
            price_scale,
            _scaled(granted_quantity, quantity_scale),
            _scaled(granted_quantity, quantity_scale),
            _scaled(filled_quantity, quantity_scale),
            _scaled(remaining_quantity, quantity_scale),
            _scaled(released_quantity, quantity_scale),
            state,
            resolved_claimed_client_order_id,
            _NOW,
            _NOW,
        ),
    )
    conn.commit()
    return close_reservation_id


def _connect(tmp_path):
    db_path = tmp_path / "j.sqlite3"
    conn = open_connection(db_path)
    init_schema(conn)
    # 10th-round remediation: close_reservations.safety_authorization_id
    # is a real Phase 7B additive column (phase7b_schema.py's
    # ADDITIVE_COLUMN_DDL), not part of the Phase 7A base schema
    # init_schema() alone creates. The full phase7b migration also adds
    # entry_reservations insert-shape triggers this fixture's direct,
    # already-claimed INSERT shape predates and is not exercising -- only
    # the one additive column this resolver's SELECT now reads is applied
    # here, not the full migration.
    conn.execute("ALTER TABLE close_reservations ADD COLUMN safety_authorization_id TEXT")
    # 11th-round independent-review remediation, Finding 4: claimed_at/
    # consumption_evidence_id are real Phase 7B additive columns
    # (FINAL_CLOSE_RESERVATIONS_DDL) this resolver's SELECT now reads to
    # bind the real hold_safety_authorizations/safety_consumption_evidence
    # chain -- only these two exact additive columns, not the full v528
    # migration's rewrite of the whole table.
    conn.execute("ALTER TABLE close_reservations ADD COLUMN claimed_at INTEGER")
    conn.execute("ALTER TABLE close_reservations ADD COLUMN consumption_evidence_id TEXT")
    # 10th-round remediation, reviewer addendum: risk_policy_snapshots/
    # trigger_signal_envelopes are real Phase 7B additive tables
    # (phase7b_schema.NEW_TABLE_DDL) this resolver's SELECT now reads (via
    # entry_reservations.trigger_key) to reconstruct the entry order's own
    # decision_time authority -- only these two exact CREATE TABLE
    # statements are borrowed, not the full migration.
    # 11th-round independent-review remediation, Finding 4:
    # trigger_integrity_holds/hold_safety_authorizations/
    # safety_consumption_evidence are real Phase 7B additive tables this
    # resolver's SELECT now joins to prove the real non-OTO safety chain --
    # borrowed the same narrow way (exact CREATE TABLE/INDEX statements,
    # not the full migration or its TRIGGER_DDL).
    _BORROWED_TABLE_MARKERS = (
        "trigger_signal_envelopes",
        "risk_policy_snapshots",
        "risk_evaluation_attempts",
        "trigger_integrity_holds",
        "hold_safety_authorizations",
        "safety_consumption_evidence",
    )
    for statement in NEW_TABLE_DDL:
        if any(marker in statement for marker in _BORROWED_TABLE_MARKERS):
            conn.execute(statement)
    conn.commit()
    return conn


class TestValidProvenanceResolves:
    def test_resolves_spy_only_valid_provenance(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.symbol == "SPY"
        assert evidence.quantity == Decimal("10")
        assert evidence.stop_distance == Decimal("10.00")
        assert evidence.open_risk_amount == Decimal("100.00")

    def test_resolves_qqq_only_valid_provenance(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="QQQ", entry_price=Decimal("380.00"), stop_price=Decimal("370.00")
        )
        order = _broker_stop_order(
            symbol="QQQ",
            client_order_id=seeded["claimed_client_order_id"],
            stop_price=Decimal("370.00"),
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("QQQ", 10.0, avg_entry_price=380.0), (order,)
        )
        assert evidence.symbol == "QQQ"
        assert evidence.stop_distance == Decimal("10.00")

    def test_resolves_via_post_fill_best_effort_broker_stop_protection_mode(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.stop_distance == Decimal("10.00")

    def test_resolves_when_broker_order_and_reservation_are_partially_filled(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("13"),
            covered_quantity=Decimal("10"),
            reservation_state="PARTIALLY_FILLED",
            close_reservation_state="PARTIALLY_FILLED",
            close_granted_quantity=Decimal("13"),
            close_filled_quantity=Decimal("3"),
            close_order_status="partially_filled",
        )
        # The entry order/reservation's own quantity was 13; 3 shares have
        # already been sold at the stop, 10 remain resting -- exactly the
        # broker-reported remaining position (13 entry-filled - 3
        # protective-exit-filled = 10 covered/broker).
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("13"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.quantity == Decimal("10")

    def test_stop_distance_computation_is_exact_under_low_ambient_precision(self, tmp_path):
        conn = _connect(tmp_path)
        entry_price = Decimal("123456789012.34")
        stop_price = Decimal("0.10")
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            entry_price=entry_price,
            stop_price=stop_price,
            price_scale=2,
        )
        order = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"], stop_price=stop_price
        )
        with decimal.localcontext() as ctx:
            ctx.prec = 1
            ctx.traps[decimal.Inexact] = True
            ctx.traps[decimal.Rounded] = True
            evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
                _position("SPY", 10.0, avg_entry_price=float(entry_price)), (order,)
            )
        assert evidence.stop_distance == Decimal("123456789012.24")


class TestMissingOrAmbiguousProvenanceBlocks:
    def test_no_position_episode_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="no OPEN position_episode"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_closed_episode_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", episode_state="CLOSED")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="no OPEN position_episode"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_no_active_protective_stop_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", stop_state="PENDING")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="no currently ACTIVE"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    @pytest.mark.parametrize(
        "stop_state",
        [
            "CANCELED",
            "SUPERSEDED",
            "TRIGGERED_UNFILLED",
            "REJECTED",
            "REPLACE_PENDING",
            "REPLACE_AMBIGUOUS",
            "PARTIAL_COVERAGE",
            "PENDING_ENTRY_FILL",
        ],
    )
    def test_stale_cancelled_or_superseded_stop_blocks(self, tmp_path, stop_state):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", stop_state=stop_state)
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_duplicate_open_episodes_for_same_symbol_blocks(self, tmp_path):
        """Two different strategies both holding an OPEN episode for the
        same symbol is a genuine architecture ambiguity (§20 leaves no
        single-episode-per-symbol invariant) -- fail closed rather than
        silently pick one."""
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", strategy_id="momentum", suffix="1")
        _seed_protected_position(conn, symbol="SPY", strategy_id="mean_reversion", suffix="2")
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="ambiguous"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_duplicate_active_protective_stops_for_same_episode_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        ids = _seed_protected_position(conn, symbol="SPY", suffix="1")
        # A second, independently-minted ACTIVE protective stop for the
        # *same* episode -- two conflicting sources of truth.
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, stop_price, created_at) "
            "VALUES ('co-spy-dup', 'identity-co-spy-dup', 'momentum', 'SPY', 'sell', 10, "
            "'stop', 'gtc', 'submitted', 430.0, ?)",
            (_NOW,),
        )
        conn.execute(
            "INSERT INTO entry_reservations "
            "(entry_reservation_id, trigger_key, position_episode_id, strategy_id, symbol, "
            "quantity_scale, price_scale, money_scale, original_quantity, filled_quantity, "
            "remaining_quantity, released_quantity, max_limit_price, original_notional, "
            "original_risk_amount, state, created_at, expires_at) "
            "VALUES ('er-spy-dup', 'trigger-spy-1', ?, 'momentum', 'SPY', 0, 2, 2, 10, 10, 0, 0, "
            "45000, 450000, 10000, 'FILLED', ?, ?)",
            (ids["position_episode_id"], _NOW, _NOW),
        )
        conn.execute(
            "INSERT INTO close_reservations "
            "(close_reservation_id, trigger_key, position_episode_id, "
            "parent_entry_reservation_id, reservation_kind, strategy_id, symbol, "
            "quantity_scale, price_scale, requested_quantity, granted_quantity, "
            "filled_quantity, remaining_quantity, released_quantity, state, "
            "claimed_client_order_id, created_at, expires_at) "
            "VALUES ('cr-spy-dup', 'trigger-spy-1', ?, 'er-spy-dup', 'protective_stop', "
            "'momentum', 'SPY', 0, 2, 10, 10, 0, 10, 0, 'CLAIMED', 'co-spy-dup', ?, ?)",
            (ids["position_episode_id"], _NOW, _NOW),
        )
        conn.execute(
            "INSERT INTO protective_stops "
            "(protective_stop_id, position_episode_id, parent_entry_reservation_id, "
            "close_reservation_id, protection_mode, state, stop_price, price_scale, "
            "covered_quantity, quantity_scale, updated_at) "
            "VALUES ('ps-spy-dup', ?, 'er-spy-dup', 'cr-spy-dup', 'oto_stop_attached', "
            "'ACTIVE', 43000, 2, 10, 0, ?)",
            (ids["position_episode_id"], _NOW),
        )
        conn.commit()
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="ambiguous"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())


class TestIdentityMismatchBlocks:
    def test_mismatched_reservation_symbol_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", reservation_symbol="QQQ")
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="disagrees"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_mismatched_reservation_episode_id_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        # A second, unrelated OPEN episode for QQQ so the mismatched
        # episode id genuinely resolves to a real (but wrong) row.
        _seed_protected_position(conn, symbol="QQQ", suffix="unrelated")
        _seed_protected_position(conn, symbol="SPY", reservation_episode_id="pe-qqq-unrelated")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="episode/order identity"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_mismatched_close_reservation_symbol_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", close_reservation_symbol="QQQ")
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="disagrees"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_mismatched_close_reservation_episode_id_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="QQQ", suffix="unrelated")
        _seed_protected_position(
            conn, symbol="SPY", close_reservation_episode_id="pe-qqq-unrelated"
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagreeing with the protective stop's own",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_wrong_close_reservation_kind_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", close_reservation_kind="strategy_exit")
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="reservation_kind"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())


class TestQuantityCoverageBlocks:
    def test_partial_coverage_quantity_mismatch_blocks(self, tmp_path):
        """An ACTIVE stop that (contrary to the intended invariant)
        covers fewer shares than the broker reports must still be
        rejected -- defense in depth, not just trusting the ACTIVE
        state's own intended meaning."""
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn, symbol="SPY", quantity=Decimal("10"), covered_quantity=Decimal("6")
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="quantity-incomplete"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_broker_local_divergence_larger_broker_quantity_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn, symbol="SPY", quantity=Decimal("10"), covered_quantity=Decimal("10")
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="quantity-incomplete"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 15.0), ())

    def test_non_positive_stop_distance_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_price=Decimal("450.00"), stop_price=Decimal("460.00")
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            stop_price=Decimal("460.00"),
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="non-positive"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))


# --- Independent-review remediation, 9th round, Finding 1: a broker-
# reported non-positive (short or flat/zero) Position.quantity must never
# be accepted -- PROJECT.md's current strategies are explicitly long-only,
# and this resolver must fail closed rather than build any speculative
# short-position path. ---


class TestNonPositiveBrokerQuantityBlocks:
    def test_negative_broker_quantity_blocks(self, tmp_path):
        """The exact 9th-round exploit: a broker-reported short
        (quantity=-10) against a local chain protecting a 10-share long
        was previously ACCEPTED via Decimal(...).copy_abs() -- SELL
        increases a short rather than protecting it. Must be rejected,
        never resolved via absolute value."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", quantity=Decimal("10"))
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="not strictly positive",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", -10.0), (order,))

    def test_zero_quantity_position_is_structurally_impossible(self, tmp_path):
        """`core.models.Position` itself already forbids quantity=0 at
        construction (`_validate`'s own `quantity == 0` check) -- "a flat
        position is the absence of a Position, not a zero-quantity one".
        Documents (rather than re-tests as new behavior) that a zero
        broker quantity can never reach this resolver in the first place;
        writing a test asserting resolver-level rejection would pass
        without any resolver change, which is not a genuine regression."""
        with pytest.raises(ValidationError, match="must not be zero"):
            _position("SPY", 0.0)

    def test_noncanonical_negative_quantity_bypass_blocks(self, tmp_path):
        """A `model_construct` bypass can smuggle a `Position` whose
        `quantity` never passed the model's own validator at all -- still
        must be rejected as non-positive once reconstructed, exactly like
        an ordinarily-constructed negative quantity."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", quantity=Decimal("10"))
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        bypassed = Position.model_construct(
            symbol="SPY", quantity=-10.0, avg_entry_price=450.0, current_price=451.0
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="not strictly positive",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(bypassed, (order,))


# --- Independent-review remediation, 7th round, Finding 1: broker-
# groundedness -- a local ACTIVE protective_stops row alone (journal
# intent) must never be sufficient; a currently live, identity-matched
# broker order is always required. ---


class TestBrokerGroundednessBlocks:
    def test_zero_broker_open_orders_blocks(self, tmp_path):
        """The exact 7th-round exploit: a real local chain (FILLED entry,
        CLAIMED close reservation, ACTIVE protective stop) with *zero*
        broker open orders must never be admitted -- local journal intent
        alone is never broker-grounded provenance."""
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no order in the canonical broker open-order evidence",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_cancelled_or_replaced_broker_order_blocks(self, tmp_path):
        """The claimed client_order_id names no order among *other*,
        unrelated broker open orders -- proves this is about identity,
        not merely an empty broker_open_orders tuple."""
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY")
        unrelated_order = _broker_stop_order(symbol="QQQ", client_order_id="co-qqq-unrelated")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no order in the canonical broker open-order evidence",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(
                _position("SPY", 10.0), (unrelated_order,)
            )

    def test_ambiguous_multiple_matching_broker_orders_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order_a = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"]
        )
        order_b = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            stop_price=Decimal("441.00"),
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="ambiguous"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(
                _position("SPY", 10.0), (order_a, order_b)
            )

    def test_unfilled_entry_reservation_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="SPY", reservation_state="RESERVED")
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="not FILLED/PARTIALLY_FILLED",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_unclaimed_reserved_close_reservation_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn, symbol="SPY", close_reservation_state="RESERVED", claimed_client_order_id=None
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="unclaimed RESERVED, released, cancellation-pending, or already-FILLED",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_missing_claimed_client_order_id_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn,
            symbol="SPY",
            close_reservation_state="CLAIMED",
            claimed_client_order_id=None,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no claimed_client_order_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_synthetic_protection_mode_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(
            conn, symbol="SPY", protection_mode="post_fill_best_effort_synthetic"
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no broker-side order to verify against",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), ())

    def test_broker_order_wrong_symbol_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = _broker_stop_order(symbol="QQQ", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with the broker-reported position symbol",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_broker_order_wrong_side_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"], side=OrderSide.BUY
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="not SELL"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_broker_order_wrong_type_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = Order(
            client_order_id=seeded["claimed_client_order_id"],
            symbol="SPY",
            side=OrderSide.SELL,
            quantity=10.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            status=OrderStatus.SUBMITTED,
            limit_price=440.0,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="not stop/stop_limit"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    @pytest.mark.parametrize(
        "status",
        [
            OrderStatus.PENDING_SUBMIT,
            OrderStatus.HELD,
            OrderStatus.PENDING_CANCEL,
            OrderStatus.FILLED,
            OrderStatus.CANCELED,
            OrderStatus.REJECTED,
            OrderStatus.EXPIRED,
        ],
    )
    def test_broker_order_unsupported_status_blocks(self, tmp_path, status):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"], status=status
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="not a supported live/nonterminal protective status",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_broker_order_stop_price_mismatch_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", stop_price=Decimal("440.00"))
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            stop_price=Decimal("445.00"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with the locally recorded protective stop price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_broker_order_resting_quantity_mismatch_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", quantity=Decimal("10"))
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("10"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with the broker-reported position quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_broker_order_filled_quantity_exceeding_quantity_via_bypass_is_integrity_error(
        self, tmp_path
    ):
        """A `model_construct` bypass can smuggle a `filled_quantity` in
        excess of `quantity` past `Order`'s own validator -- must be a
        typed integrity failure, never an unguarded exception."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", quantity=Decimal("10"))
        valid_order = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"]
        )
        bypassed = Order.model_construct(
            **{**valid_order.__dict__, "quantity": 10.0, "filled_quantity": 11.0}
        )
        with pytest.raises(BrokerPositionStopProvenanceIntegrityError):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (bypassed,))


# --- Independent-review remediation, 7th round, Finding 2: broker
# entry-price authority -- the broker's own Position.avg_entry_price is
# always the source of truth; local provenance must exactly agree or the
# whole resolution fails closed. ---


class TestBrokerEntryPriceAuthorityBlocks:
    def test_broker_entry_price_higher_than_local_blocks(self, tmp_path):
        """The exact 7th-round exploit: local basis 450/stop 440 (would
        wrongly resolve distance 10) against a broker-authoritative entry
        of 500 (true distance 60) -- must reject, never silently use
        either figure alone."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_price=Decimal("450.00"), stop_price=Decimal("440.00")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with the broker-reported Position.avg_entry_price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(
                _position("SPY", 10.0, avg_entry_price=500.0), (order,)
            )

    def test_broker_entry_price_lower_than_local_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_price=Decimal("450.00"), stop_price=Decimal("440.00")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with the broker-reported Position.avg_entry_price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(
                _position("SPY", 10.0, avg_entry_price=400.0), (order,)
            )

    def test_broker_entry_price_authoritative_when_agreeing_with_local(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_price=Decimal("450.00"), stop_price=Decimal("440.00")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0, avg_entry_price=450.0), (order,)
        )
        assert evidence.stop_distance == Decimal("10.00")


# --- Independent-review remediation, 8th round, Finding 1: the complete
# local protection chain -- OTO chain rows, local order broker_order_id,
# strategy identity, entry filled_quantity, and close reservation
# quantity/state semantics -- must all be proven, not merely the
# broker-order match alone. Each test below is one of the reviewer's five
# named broken links, reproduced individually against an otherwise fully
# valid chain (real broker Position + a live matching SELL stop order). ---


class TestFullChainProofClosesEighthRoundFinding1:
    def test_missing_oto_chain_blocks(self, tmp_path):
        """The exact repro: protection_mode='oto_stop_attached' but zero
        oto_expected_children/oto_children rows -- a claimed OTO
        attachment with no materialized OTO expectation/resolution."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", include_oto_chain=False)
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no oto_expected_children row",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_oto_child_naming_a_different_order_than_the_claimed_close_blocks(self, tmp_path):
        """The OTO chain exists, but its resolved child names a different
        order than the close reservation's own claimed_client_order_id --
        two disagreeing sources of the same supposed identity."""
        conn = _connect(tmp_path)
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, stop_price, created_at) "
            "VALUES ('co-spy-different-child', 'identity-co-spy-different-child', 'momentum', "
            "'SPY', 'sell', 10, 'stop', 'gtc', 'submitted', 440.0, ?)",
            (_NOW,),
        )
        seeded = _seed_protected_position(
            conn, symbol="SPY", oto_child_client_order_id="co-spy-different-child"
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="resolved OTO child order",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_order_local_row_broker_order_id_null_blocks(self, tmp_path):
        """The exact repro: a real, live, matching broker SELL stop order
        exists, but the local `orders` row the close reservation claims
        has broker_order_id=NULL -- never actually confirmed submitted,
        only journal intent."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", close_order_broker_order_id=None)
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="has no broker_order_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_local_row_broker_order_id_null_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", entry_order_broker_order_id=None)
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* has no broker_order_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_reservation_strategy_id_changed_to_different_strategy_blocks(self, tmp_path):
        """The exact repro: entry_reservations.strategy_id substituted
        for a different strategy than the one its own position_episode
        actually belongs to."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            strategy_id="momentum",
            entry_reservation_strategy_id="mean_reversion",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="parent entry_reservations row strategy_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_reservation_strategy_id_changed_to_different_strategy_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            strategy_id="momentum",
            close_reservation_strategy_id="mean_reversion",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="close_reservations row strategy_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_reservation_parent_entry_reservation_id_substituted_blocks(self, tmp_path):
        """cr.parent_entry_reservation_id substituted for a different,
        real entry reservation than the one the protective stop itself
        names as its own parent -- two disagreeing sources of the same
        supposed identity."""
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="QQQ", suffix="unrelated")
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            close_reservation_parent_entry_reservation_id="er-qqq-unrelated",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="close_reservations row parent_entry_reservation_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_reservation_filled_quantity_shrunk_while_broker_and_stop_unchanged_blocks(
        self, tmp_path
    ):
        """The exact repro: a FILLED entry reservation's own
        filled_quantity quietly reduced from 10 to 1 (original_quantity/
        the entry order's own quantity stay 10), while the broker
        position and its protective stop's covered_quantity both stayed
        at 10 -- the reservation's own record of what was actually filled
        no longer explains the currently protected quantity (entry
        filled_quantity minus close filled_quantity must equal
        covered_quantity)."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("10"),
            entry_filled_quantity=Decimal("1"),
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="minus the total filled_quantity across every exit",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_reservation_filled_state_while_broker_position_still_open_blocks(self, tmp_path):
        """The exact repro: the close reservation's state forged to
        FILLED with filled_quantity=granted_quantity and remaining_
        quantity=0, while the broker still reports the full open position
        and a fresh SUBMITTED full protective stop -- FILLED must never
        be treated as still-active coverage."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("10"),
            close_reservation_state="FILLED",
            close_filled_quantity=Decimal("10"),
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="close_reservations row is in state 'FILLED'",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_reservation_remaining_quantity_disagrees_with_covered_quantity_blocks(
        self, tmp_path
    ):
        """A CLAIMED close reservation whose own remaining_quantity no
        longer agrees with its protective stop's covered_quantity -- a
        partial fill/release the protective stop's own covered_quantity
        was never updated to reflect."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("10"),
            close_granted_quantity=Decimal("10"),
            close_filled_quantity=Decimal("4"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("10"),
            filled_quantity=Decimal("4"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="close_reservations row remaining_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_order_local_row_quantity_disagrees_with_matched_broker_order_blocks(
        self, tmp_path
    ):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", close_order_status="partially_filled")
        # A broker order matching identity/stop-price/resting-quantity/
        # status, but whose *own* quantity/filled_quantity shape disagrees
        # with the local orders row's own recorded (quantity=10,
        # filled=0) shape -- proves the local-row-vs-broker-order
        # cross-check, not merely resting-quantity-vs-position agreement.
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("13"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="local orders row .* quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))


# --- Independent-review remediation, 9th round, Finding 3: the prior
# `entry_reservations.filled_quantity == protective_stops.covered_quantity`
# invariant falsely blocked a legitimate partial protective-fill lifecycle
# (entry fully filled, protective stop partially filled/resting, current
# broker position reduced accordingly) -- replaced with `entry
# filled_quantity - close filled_quantity == covered_quantity`, computed
# with exact context-independent arithmetic, alongside the preserved
# `close remaining_quantity == covered_quantity` check and new fail-closed
# bounds on impossible totals. ---


class TestPartialProtectiveFillLifecycleClosesNinthRoundFinding3:
    def test_partial_protective_fill_lifecycle_resolves(self, tmp_path):
        """The exact legitimate repro: entry fill 10; protective stop
        granted/total 10, PARTIALLY_FILLED by 3; local+broker protective
        order filled=3/resting=7; close remaining=7; ACTIVE stop
        covered=7; broker Position=7. Every quantity reconciles -- must
        resolve, not fail closed."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_reservation_state="PARTIALLY_FILLED",
            close_granted_quantity=Decimal("10"),
            close_filled_quantity=Decimal("3"),
            close_order_status="partially_filled",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("10"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 7.0), (order,)
        )
        assert evidence.quantity == Decimal("7")
        assert evidence.stop_distance == Decimal("10.00")

    def test_partial_entry_fill_with_no_protective_exit_yet_resolves(self, tmp_path):
        """A genuinely partial ENTRY fill (7 of an originally-reserved 10
        shares), with the protective stop covering exactly what was
        filled and nothing sold yet -- distinct from the above (a partial
        *exit*). Already correctly resolved under the prior invariant
        (7 == 7 trivially); reproduced here as an explicit regression
        guard so the new combined formula does not accidentally break the
        no-exit-yet case."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            reservation_state="PARTIALLY_FILLED",
            entry_filled_quantity=Decimal("7"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
        )
        order = _broker_stop_order(
            symbol="SPY", client_order_id=seeded["claimed_client_order_id"], quantity=Decimal("7")
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 7.0), (order,)
        )
        assert evidence.quantity == Decimal("7")

    def test_close_filled_quantity_exceeding_entry_filled_quantity_blocks(self, tmp_path):
        """Impossible total: the close (exit) reservation's own
        filled_quantity (8) exceeds the entry reservation's own
        filled_quantity (5) -- more shares sold at the stop than were
        ever bought. `_exact_difference` rejects the negative result."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("5"),
            covered_quantity=Decimal("1"),
            close_granted_quantity=Decimal("9"),
            close_filled_quantity=Decimal("8"),
            close_reservation_state="PARTIALLY_FILLED",
            close_order_status="partially_filled",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("9"),
            filled_quantity=Decimal("8"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="filled_quantity .* exceeds its parent entry_reservations",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 1.0), (order,))

    def test_close_granted_quantity_exceeding_entry_filled_quantity_blocks(self, tmp_path):
        """Impossible total: the close reservation was granted authority
        to sell 12 shares while the entry only ever filled 10 -- a close
        reservation can never be granted more than what was actually
        filled at entry, even though its filled/remaining/released shape
        stays internally self-consistent (3 filled, 7 remaining/covered,
        2 released)."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("12"),
            close_filled_quantity=Decimal("3"),
            close_released_quantity=Decimal("2"),
            close_reservation_state="PARTIALLY_FILLED",
            close_order_status="partially_filled",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("12"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="granted_quantity .* exceeds entry filled_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_covered_quantity_stale_relative_to_entry_and_close_fills_blocks(self, tmp_path):
        """A stale `covered_quantity`: it self-consistently agrees with
        both the close reservation's own remaining_quantity (5) and the
        broker-reported position (5), but that trio disagrees with what
        the entry/close fill totals actually compute to (10 filled at
        entry - 3 filled at the stop = 7) -- proving `covered_quantity`
        is independently cross-checked against the fill totals, not just
        against `remaining_quantity`/the broker position."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("5"),
            close_granted_quantity=Decimal("8"),
            close_filled_quantity=Decimal("3"),
            close_reservation_state="PARTIALLY_FILLED",
            close_order_status="partially_filled",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("8"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagreeing with covered_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 5.0), (order,))


# --- Independent-review remediation, 9th round, Finding 2: complete
# local/OTO identity binding -- the entry order's own strategy_id/
# order_type/quantity/filled_quantity/limit_price/canonical_identity, the
# close order's own strategy_id/order_type/canonical_identity, and the
# full oto_expected_children/contingent_protective_authorizations
# economic/identity chain were all previously either entirely absent from
# the SELECT or checked only by loose membership -- each mutation below
# was independently ACCEPTED before this round. ---


class TestLocalOtoIdentityBindingClosesNinthRoundFinding2:
    def test_entry_order_strategy_id_substituted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", entry_order_strategy_id="different")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* strategy_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_type_not_limit_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", entry_order_type="stop")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* order_type",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_quantity_substituted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", entry_order_quantity=Decimal("999"))
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_filled_quantity_disagrees_with_reservation_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        conn.execute(
            "UPDATE orders SET filled_quantity = 4 WHERE client_order_id = ?",
            (seeded["entry_client_order_id"],),
        )
        conn.commit()
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* filled_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_limit_price_disagrees_with_reservation_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_order_limit_price=Decimal("451.00")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* limit_price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_entry_order_canonical_identity_names_a_different_strategy_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", entry_order_canonical_identity="different|SPY|buy|" + _NOW
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* canonical_identity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_contingent_authorization_entry_reservation_id_substituted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="QQQ", suffix="unrelated", include_oto_chain=False)
        seeded = _seed_protected_position(
            conn, symbol="SPY", cpa_entry_reservation_id="er-qqq-unrelated"
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="contingent_protective_authorizations .* entry_reservation_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_contingent_authorization_state_not_converted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", cpa_state="FULLY_ACTIVE")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="contingent_protective_authorizations .* state",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_oto_expected_max_quantity_shrunk_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", oto_expected_max_quantity=Decimal("1")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="oto_expected_children .* max_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_oto_expected_stop_price_shifted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", oto_expected_stop_price=Decimal("430.00")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="oto_expected_children .* stop_price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_oto_expected_order_type_stop_limit_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", oto_expected_order_type="stop_limit")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="oto_expected_children .* order_type",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_oto_expected_time_in_force_disagrees_with_close_order_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", oto_expected_time_in_force="ioc")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="oto_expected_children .* time_in_force",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_order_strategy_id_substituted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", close_order_strategy_id="different")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="local orders row .* strategy_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_order_type_disagrees_with_canonical_broker_order_blocks(self, tmp_path):
        """The exact 9th-round exploit: the local close order's own
        order_type changed from `stop` to `stop_limit` (still a member of
        the loosely-checked protective-type set) while the canonical
        broker open order this resolver matched stays `stop` -- must be
        rejected as a broker/local order_type disagreement, not merely
        checked for set membership independently on each side. Uses the
        non-OTO protection_mode (10th-round remediation, Finding 1 pins
        every OTO-attached order_type to exactly 'stop' throughout the
        whole chain, so this specific local/broker-only divergence is no
        longer independently constructible under `oto_stop_attached`)."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            close_order_order_type="stop_limit",
            close_order_limit_price=Decimal("439.00"),
            protective_stop_limit_price=Decimal("439.00"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            order_type=OrderType.STOP,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="order_type .* disagrees with the matched broker order",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_order_canonical_identity_names_a_different_parent_blocks(self, tmp_path):
        """10th-round remediation, Finding 2: a real OTO stop child's
        canonical_identity (`f"{parent_client_order_id}|stop_child"` --
        `AdmissionStore.t2b_response_ingestion`) naming a *different*
        parent client_order_id than the proven entry order's own
        claimed_client_order_id must be rejected -- never the previous
        round's fabricated `strategy|symbol|side|decision_time` mismatch,
        which was never the real close-order scheme to begin with."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", close_order_canonical_identity="eo-spy-different|stop_child"
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="local orders row .* canonical_identity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))


# --- Independent-review remediation, 10th round, Finding 1: stop-limit/TIF
# economics unbound -- order_type/limit_price/time_in_force were not bound
# across every applicable expected/materialized/local/broker authority, and
# a stop_limit's risk bound was computed from stop_price instead of its own
# worst-case-guaranteed limit_price. ---


class TestStopLimitTifEconomicsBoundClosesTenthRoundFinding1:
    def test_oto_materialized_stop_limit_child_understating_risk_blocks(self, tmp_path):
        """The exact accepted repro: expectation STOP, materialized
        local+canonical broker child STOP_LIMIT, local limit_price NULL,
        broker limit_price=1.0, stop=440 -- a sell stop-limit 440/1 cannot
        justify risk bounded at 440. Production OTO only ever submits
        'stop' (oto_submitter.OtoSubmitter.submit hardcodes order_type=
        'stop'); a materialized stop_limit OTO child must be rejected
        outright, not merely cross-checked against itself."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            entry_price=Decimal("540.00"),
            stop_price=Decimal("440.00"),
            close_order_order_type="stop_limit",
            close_order_limit_price=Decimal("1.00"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            order_type=OrderType.STOP_LIMIT,
            limit_price=Decimal("1.00"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="oto_expected_children .* order_type",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_oto_stop_protective_stop_limit_price_set_blocks(self, tmp_path):
        """A 'stop' order has no limit leg -- protective_stops.limit_price
        set for order_type 'stop' must be rejected even when local/broker
        order_type both stay 'stop' (the local/close/broker limit_price
        checks are independent of the order_type-binding check above)."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", protective_stop_limit_price=Decimal("439.00")
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="protective_stops row has a limit_price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_broker_stop_limit_price_set_for_stop_order_blocks(self, tmp_path):
        """A broker-confirmed 'stop' order carrying a limit_price (the
        core.models.Order validator permits this -- it only requires
        limit_price for LIMIT/STOP_LIMIT, never forbids it for STOP) must
        still be rejected as an economics-unbound stop order."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            limit_price=Decimal("439.00"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="broker order .* has a limit_price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_non_oto_stop_limit_missing_local_limit_price_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            close_order_order_type="stop_limit",
            protective_stop_limit_price=Decimal("439.00"),
            close_order_limit_price=None,
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            order_type=OrderType.STOP_LIMIT,
            limit_price=Decimal("439.00"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="worst-case execution price can never be bounded",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_non_oto_stop_limit_mismatched_local_and_broker_limit_price_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            close_order_order_type="stop_limit",
            protective_stop_limit_price=Decimal("439.00"),
            close_order_limit_price=Decimal("439.00"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            order_type=OrderType.STOP_LIMIT,
            limit_price=Decimal("435.00"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="limit_price disagrees across",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_non_oto_stop_limit_unsafe_sell_relation_blocks(self, tmp_path):
        """limit_price (441) exceeds stop_price (440) -- an impossible/
        unsafe sell stop-limit relation, independently re-validated here
        rather than trusted from phase7b_close_reservation_store's own
        write-time `_validate_safety_order_specification` guard alone."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            stop_price=Decimal("440.00"),
            close_order_order_type="stop_limit",
            protective_stop_limit_price=Decimal("441.00"),
            close_order_limit_price=Decimal("441.00"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            order_type=OrderType.STOP_LIMIT,
            stop_price=Decimal("440.00"),
            limit_price=Decimal("441.00"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="exceeds its own stop_price",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_non_oto_stop_limit_legitimate_mode_resolves_using_limit_price_risk_bound(
        self, tmp_path
    ):
        """A legitimate, fully-consistent non-OTO stop_limit: limit_price
        (438) below stop_price (440), agreeing everywhere -- resolves, and
        the risk bound is the *limit* price (entry 450 - limit 438 = 12),
        never the stop price (450 - 440 = 10)."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            entry_price=Decimal("450.00"),
            stop_price=Decimal("440.00"),
            close_order_order_type="stop_limit",
            protective_stop_limit_price=Decimal("438.00"),
            close_order_limit_price=Decimal("438.00"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            order_type=OrderType.STOP_LIMIT,
            stop_price=Decimal("440.00"),
            limit_price=Decimal("438.00"),
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.stop_distance == Decimal("12.00")

    def test_entry_time_in_force_disagrees_with_oto_expected_blocks(self, tmp_path):
        """entry TIF day->gtc: the OTO parent's own time_in_force was
        never checked against the already-proven oto_expected_children
        row's own time_in_force (structurally the exact same value in
        real `OtoSubmitter.submit`)."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", entry_order_time_in_force="gtc")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* time_in_force",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_non_oto_entry_time_in_force_disagrees_with_equity_constant_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            entry_order_time_in_force="gtc",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="entry order .* time_in_force",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_local_and_oto_expected_time_in_force_day_while_broker_stayed_gtc_blocks(
        self, tmp_path
    ):
        """local+OTO TIF day while broker stayed GTC: the resolved close
        order's own time_in_force was never checked against the matched
        broker order's own time_in_force."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            time_in_force=TimeInForce.GTC,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="local orders row .* time_in_force",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_non_oto_close_time_in_force_disagrees_with_equity_constant_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            close_order_time_in_force="gtc",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            time_in_force=TimeInForce.GTC,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="local orders row .* time_in_force",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))


# --- Independent-review remediation, 10th round, Finding 2: real OTO/
# authorization identity mismatch and incomplete binding -- the real
# AdmissionStore.t2b child canonical identity/expected_child_spec_id scheme
# was rejected while a fabricated one passed; CPA quantities/episode/
# close_reservations linkage were incompletely bound. ---


class TestOtoAuthorizationIdentityCompleteClosesTenthRoundFinding2:
    def test_arbitrary_expected_child_spec_id_blocks(self, tmp_path):
        """The exact accepted repro: an arbitrary expected_child_spec_id
        ('ecs-spy-1') accepted although the real builder
        (core.identity.build_expected_child_spec_id) produces a
        completely different `ecs-<hash>` value for the same parent/role."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", oto_expected_child_spec_id="ecs-spy-1"
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="expected_child_spec_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_cpa_authorized_quantity_shrunk_blocks(self, tmp_path):
        """The exact accepted repro: CPA quantities coherently shrink
        10->1 (authorized/activated/converted all consistently 1) while
        the holding/entry order remain 10 -- T1 always creates
        contingent_protective_authorizations.authorized_quantity from the
        exact same input as entry_reservations.original_quantity,
        atomically, in the same transaction; a shrunk authorized_quantity
        disagrees with that real structural guarantee even though it
        stays internally self-consistent against its own activated/
        converted quantities."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            cpa_authorized_quantity=Decimal("1"),
            cpa_activated_quantity=Decimal("1"),
            cpa_converted_quantity=Decimal("1"),
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="contingent_protective_authorizations .* authorized_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_cpa_activated_quantity_exceeds_authorized_blocks(self, tmp_path):
        """Defense-in-depth: `activated_quantity <= authorized_quantity`
        is already a schema CHECK, so no ordinary store-layer INSERT/
        UPDATE can ever violate it -- this proves the resolver
        independently re-verifies it too, against a row a tampered
        on-disk SQLite file could otherwise carry (CHECK constraints are
        enforced by the writing engine, not re-verified on SELECT).
        `PRAGMA ignore_check_constraints` simulates exactly that: a row
        already on disk that the schema's own CHECK would have rejected
        had it been written normally."""
        conn = _connect(tmp_path)
        conn.execute("PRAGMA ignore_check_constraints = 1")
        try:
            seeded = _seed_protected_position(
                conn,
                symbol="SPY",
                quantity=Decimal("10"),
                cpa_activated_quantity=Decimal("11"),
                cpa_converted_quantity=Decimal("10"),
            )
        finally:
            conn.execute("PRAGMA ignore_check_constraints = 0")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="activated_quantity 11/released_quantity 0/converted_quantity 10",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_cpa_quantity_scale_disagrees_with_entry_reservation_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", quantity_scale=0, cpa_quantity_scale=2
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="contingent_protective_authorizations .* quantity_scale",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_cpa_position_episode_id_null_blocks(self, tmp_path):
        """The exact accepted repro: CPA episode NULL."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", cpa_position_episode_id=None)
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="contingent_protective_authorizations row has no position_episode_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_reservation_originating_contingent_authorization_id_null_blocks(self, tmp_path):
        """The exact accepted repro: close originating authorization
        NULL -- an OTO-attached close reservation must be bound to the
        exact CPA that authorized it."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn, symbol="SPY", close_reservation_originating_contingent_authorization_id=None
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="close_reservations row originating_contingent_authorization_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_close_reservation_originating_contingent_authorization_id_wrong_cpa_blocks(
        self, tmp_path
    ):
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="QQQ", suffix="unrelated")
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            close_reservation_originating_contingent_authorization_id="cpa-qqq-unrelated",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="close_reservations row originating_contingent_authorization_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_non_oto_close_reservation_names_a_contingent_authorization_blocks(self, tmp_path):
        """A non-OTO (post_fill_best_effort_broker_stop) close reservation
        never originates from a contingent_protective_authorizations row
        -- a non-NULL originating_contingent_authorization_id here is
        itself an identity-chain integrity violation."""
        conn = _connect(tmp_path)
        _seed_protected_position(conn, symbol="QQQ", suffix="unrelated")
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            close_reservation_originating_contingent_authorization_id="cpa-qqq-unrelated",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="non-OTO close reservation never originates",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_non_oto_close_canonical_identity_names_a_different_strategy_blocks(self, tmp_path):
        """10th-round remediation, Finding 2: the non-OTO real scheme
        (`_build_safety_canonical_identity`) is independently reconstructed
        and checked, not merely a loose prefix -- a strategy_id
        substitution baked into the persisted canonical_identity itself
        (while the row's own strategy_id column stays real) is rejected.
        Already coincidentally blocked pre-fix too (the old 4-segment-only
        `_require_canonical_identity_prefix` rejected this real 5-segment
        value on segment count alone, for the wrong reason) -- reproduced
        here as an explicit regression-safety guard proving the *new*,
        real-scheme-aware check independently catches the same tamper for
        the *right* reason, not a fabricated RED case."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            close_order_canonical_identity="different|SPY|sell|safety_authorization|hsa-spy-1",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="local orders row .* canonical_identity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_non_oto_close_canonical_identity_missing_safety_authorization_id_blocks(
        self, tmp_path
    ):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id=None,
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="has no safety_authorization_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_real_oto_chain_seeded_via_real_identity_builders_resolves(self, tmp_path):
        """Positive control: a fixture using the resolver's exact real
        identity schemes (`f"{parent}|stop_child"` for the close order,
        `build_expected_child_spec_id(parent, 'stop_child')` for the
        expected spec id -- both the fixture's own defaults) resolves
        cleanly end-to-end."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.stop_distance == Decimal("10.00")


# --- Independent-review remediation, 10th round, Finding 3: net quantity
# across prior exits -- entry_filled - active_close_filled ignored earlier
# finalized or superseded exits against the same episode/parent entry. ---


class TestNetQuantityAcrossPriorExitsClosesTenthRoundFinding3:
    def test_prior_strategy_exit_then_replacement_stop_resolves(self, tmp_path):
        """The exact coherent rejected lifecycle: entry FILLED10; prior
        strategy_exit close reservation FILLED3; replacement post_fill_
        best_effort_broker_stop current close granted/resting7 fill0;
        ACTIVE coverage7; broker position/open order7."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 7.0), (order,)
        )
        assert evidence.quantity == Decimal("7")

    def test_superseded_protective_partial_fill_then_replacement_resolves(self, tmp_path):
        """A superseded protective stop that partially filled (2) before
        being replaced -- entry 10, superseded fill 2, replacement fill 1,
        current covered/broker position 7 (10 - 2 - 1 = 7)."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_reservation_state="PARTIALLY_FILLED",
            close_granted_quantity=Decimal("8"),
            close_filled_quantity=Decimal("1"),
            close_order_status="partially_filled",
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="protective_stop",
            state="RELEASED",
            granted_quantity=Decimal("9"),
            filled_quantity=Decimal("2"),
            released_quantity=Decimal("7"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("8"),
            filled_quantity=Decimal("1"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 7.0), (order,)
        )
        assert evidence.quantity == Decimal("7")

    def test_impossible_aggregate_exits_exceeding_entry_blocks(self, tmp_path):
        """Neither exit's own quantities are individually impossible, but
        their sum (3 active + 8 prior = 11) exceeds the entry's own
        filled_quantity (10) -- only visible once every exit against the
        same episode/parent entry is summed together, not just the active
        one. The active close reservation's own remaining(3)/covered(3)
        and broker resting(3) all stay internally consistent, so this is
        reached only via the cross-reservation total, not the earlier
        single-reservation checks."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("3"),
            close_reservation_state="PARTIALLY_FILLED",
            close_granted_quantity=Decimal("6"),
            close_filled_quantity=Decimal("3"),
            close_order_status="partially_filled",
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("8"),
            filled_quantity=Decimal("8"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("6"),
            filled_quantity=Decimal("3"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="total filled_quantity .* exceeds its parent entry_reservations",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 3.0), (order,))

    def test_unrelated_episode_exit_excluded(self, tmp_path):
        """A close_reservations row for a *different* position_episode
        (same symbol, a separate, unrelated episode/parent entry) must
        never be summed into this episode's net quantity."""
        conn = _connect(tmp_path)
        unrelated = _seed_protected_position(conn, symbol="SPY", suffix="unrelated")
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="unrelated-prior",
            position_episode_id=unrelated["position_episode_id"],
            parent_entry_reservation_id=unrelated["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("9"),
            filled_quantity=Decimal("9"),
        )
        seeded = _seed_protected_position(conn, symbol="QQQ", suffix="main")
        order = _broker_stop_order(symbol="QQQ", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("QQQ", 10.0), (order,)
        )
        assert evidence.quantity == Decimal("10")

    def test_unrelated_parent_entry_reservation_within_same_symbol_excluded(self, tmp_path):
        """Even sharing the same symbol/episode-id namespace convention is
        not enough -- exclusion is scoped by the exact parent_entry_
        reservation_id, not merely by symbol."""
        conn = _connect(tmp_path)
        decoy = _seed_protected_position(
            conn, symbol="QQQ", suffix="decoy-parent", include_oto_chain=False
        )
        seeded = _seed_protected_position(conn, symbol="SPY", suffix="main")
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="other-parent",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=decoy["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("9"),
            filled_quantity=Decimal("9"),
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.quantity == Decimal("10")


class TestEntryDecisionTimeReconstructionClosesTenthRoundAddendum:
    """Reviewer addendum to the 10th round: the entry order's own
    canonical_identity must be proven by *full* reconstruction (including
    its real decision_time, drawn from the entry reservation's own
    trigger_signal_envelopes row), never a strategy_id/symbol/side-only
    prefix cross-check that leaves a forged decision_time segment
    entirely unchecked."""

    def test_forged_decision_time_segment_blocks(self, tmp_path):
        """The real prefix (strategy_id/symbol/side) is untouched, but the
        fourth, final decision_time segment is forged to a value that
        disagrees with the real trigger_signal_envelopes row's own
        decision_time -- a prefix-only check would have accepted this."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            entry_order_canonical_identity="momentum|SPY|buy|2099-01-01T00:00:00+00:00",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="canonical_identity .* disagrees with the real identity recomputed",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_missing_trigger_signal_envelope_blocks(self, tmp_path):
        """A filled entry reservation whose trigger_key names no real
        trigger_signal_envelopes row (e.g. a legacy/migrated row this
        schema cannot fully attest) must fail closed rather than skip the
        decision_time reconstruction silently."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", include_trigger_envelope=False)
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="names no matching trigger_signal_envelopes row",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_malformed_envelope_decision_time_blocks_as_integrity_error(self, tmp_path):
        """A structurally-corrupt (non-ISO-8601) persisted decision_time
        must fail closed as an integrity error, never propagate a raw
        ValueError/TypeError."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        conn.execute(
            "UPDATE trigger_signal_envelopes SET decision_time = 'not-a-timestamp' "
            "WHERE trigger_key = ?",
            (seeded["trigger_key"],),
        )
        conn.commit()
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceIntegrityError,
            match="not a valid canonical timestamp",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_resolves_with_a_real_non_default_decision_time(self, tmp_path):
        """A genuine, internally-consistent decision_time other than the
        fixture's own default `_NOW` must still resolve -- proving the
        recomputation uses the envelope's own real value, not a hardcoded
        constant."""
        conn = _connect(tmp_path)
        decision_time = "2026-07-15T13:30:00+00:00"
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            entry_trigger_decision_time=decision_time,
            entry_order_canonical_identity=f"momentum|SPY|buy|{decision_time}",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.quantity == Decimal("10")


# --- Independent-review remediation, 11th round, Finding 3: OTO expected
# side unread, and expected quantity_scale/price_scale identity unbound. ---


class TestOtoExpectedChildSideAndScaleIdentityClosesEleventhRoundFinding3:
    def test_forged_expected_child_side_bypassing_storage_check_blocks(self, tmp_path):
        """oto_expected_children.side has a real `CHECK (side = 'sell')`,
        but this resolver's own SELECT never read the column at all -- a
        row corrupted to 'buy' via a path that bypasses that storage-level
        check (simulated here with PRAGMA ignore_check_constraints, the
        exact repro the independent review used) was previously accepted
        at face value."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        conn.execute("PRAGMA ignore_check_constraints = ON")
        conn.execute(
            "UPDATE oto_expected_children SET side = 'buy' WHERE parent_client_order_id = ?",
            (seeded["entry_client_order_id"],),
        )
        conn.execute("PRAGMA ignore_check_constraints = OFF")
        conn.commit()
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="side"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_forged_expected_quantity_scale_with_matching_normalized_value_blocks(self, tmp_path):
        """oto_expected_children.quantity_scale is forged from 0 to 6, and
        max_quantity is rescaled in lockstep so the *normalized* Decimal
        quantity is unchanged (10) -- a resolver that only compares
        post-normalization Decimals would silently accept this forged
        scale metadata."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", quantity_scale=0)
        conn.execute(
            "UPDATE oto_expected_children SET quantity_scale = 6, max_quantity = 10000000 "
            "WHERE parent_client_order_id = ?",
            (seeded["entry_client_order_id"],),
        )
        conn.commit()
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="quantity_scale"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_forged_expected_price_scale_with_matching_normalized_value_blocks(self, tmp_path):
        """oto_expected_children.price_scale is forged from 2 to 4, and
        stop_price is rescaled in lockstep so the normalized Decimal stop
        price is unchanged (440.00)."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY", price_scale=2)
        conn.execute(
            "UPDATE oto_expected_children SET price_scale = 4, stop_price = 4400000 "
            "WHERE parent_client_order_id = ?",
            (seeded["entry_client_order_id"],),
        )
        conn.commit()
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="price_scale"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))


# --- Independent-review remediation, 11th round, Finding 1: counterfeit
# exit aggregation -- the net-exit-quantity subquery previously summed
# close_reservations.filled_quantity across every row for the episode/
# parent entry with no authentication at all, so a bogus row (RESERVED,
# unclaimed, no real order) with a nonzero filled_quantity was silently
# trusted. ---


class TestExitAggregationAuthenticityClosesEleventhRoundFinding1:
    def test_bogus_reserved_row_with_nonzero_filled_quantity_blocks(self, tmp_path):
        """Exact accepted repro: entry FILLED 10; active post-fill safety
        stop resting/covered 7; a second same episode/parent
        close_reservations row in state RESERVED, claimed_client_order_id
        NULL, filled_quantity 3. Storage alone permits this shape (no
        CHECK binds filled_quantity to state) -- the resolver must
        independently refuse to count it."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="bogus1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="RESERVED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            skip_order=True,
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no claimed_client_order_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_claimed_row_with_no_matching_order_blocks(self, tmp_path):
        """claimed_client_order_id is non-NULL but names no real orders
        row at all -- never confirmed by the broker, only a dangling
        reference."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        # claimed_client_order_id carries a real FOREIGN KEY against
        # orders(client_order_id) -- a genuinely dangling reference cannot
        # be inserted under normal FK enforcement, so this simulates a
        # legacy/migrated row (or a database briefly opened with FK
        # enforcement off) rather than a reachable-via-the-API state.
        conn.execute("PRAGMA foreign_keys = OFF")
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="dangling",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            claimed_client_order_id="co-spy-dangling",
            skip_order=True,
        )
        conn.execute("PRAGMA foreign_keys = ON")
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no broker_order_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_prior_row_order_missing_broker_order_id_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            order_broker_order_id=None,
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no broker_order_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_prior_row_order_filled_quantity_mismatch_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            order_filled_quantity=Decimal("2"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with its own orders row's filled_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_prior_row_order_side_mismatch_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            order_side="buy",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="not 'sell'",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_prior_row_order_status_unfillable_blocks(self, tmp_path):
        """An orders row with status 'pending_submit' can never
        legitimately have a nonzero filled_quantity -- a claimed-but-
        never-actually-submitted close is not authentic exit evidence."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            order_status="pending_submit",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="not a status that can ever explain a nonzero fill",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_prior_row_order_strategy_id_mismatch_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            order_strategy_id="unrelated_strategy",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="disagrees with its own symbol/strategy_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_zero_filled_quantity_row_needs_no_authentication(self, tmp_path):
        """A row that never sold anything (filled_quantity == 0) -- e.g. a
        genuinely RESERVED, never-claimed close intent -- contributes
        nothing and needs no order evidence at all."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="untouched",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="RESERVED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("0"),
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.quantity == Decimal("10")

    def test_authentic_two_prior_exits_both_count(self, tmp_path):
        """Two separate, independently-authenticated prior exits (a
        finalized strategy exit and a superseded, partially-filled
        protective close) both contribute -- distinct evidence summed
        exactly once each, never inflated by a row-multiplying join."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("13"),
            covered_quantity=Decimal("8"),
            reservation_state="PARTIALLY_FILLED",
            close_reservation_state="PARTIALLY_FILLED",
            close_granted_quantity=Decimal("9"),
            close_filled_quantity=Decimal("1"),
            close_order_status="partially_filled",
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("2"),
            filled_quantity=Decimal("2"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior2",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="protective_stop",
            state="RELEASED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("2"),
            released_quantity=Decimal("1"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("9"),
            filled_quantity=Decimal("1"),
            status=OrderStatus.PARTIALLY_FILLED,
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 8.0), (order,)
        )
        assert evidence.quantity == Decimal("8")


# --- Independent-review remediation, 11th round, Finding 4: non-OTO
# safety authorization unverified -- the prior validation only trusted a
# non-NULL close_reservations.safety_authorization_id column and
# recomputed the canonical identity string from it; it never joined/
# proved the real hold_safety_authorizations row. Unit fixtures (this
# file's own default `close_reservation_safety_authorization_id="hsa-
# spy-1"` on every non-OTO test, pre-fixture-update) previously accepted
# a made-up id with no backing row at all. ---


class TestNonOtoSafetyAuthorizationChainProvenClosesEleventhRoundFinding4:
    def test_missing_hold_safety_authorization_row_blocks(self, tmp_path):
        """The exact prior gap: safety_authorization_id names no real
        hold_safety_authorizations row at all."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-ghost",
            skip_hold_safety_authorization=True,
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="no hold_safety_authorizations row exists",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_hold_safety_authorization_not_consumed_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            hsa_state="AUTHORIZED",
            hsa_consumed_close_reservation_id=None,
            hsa_consumed_client_order_id=None,
            hsa_consumed_at=None,
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="not 'CONSUMED'",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_hold_safety_authorization_position_episode_mismatch_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        # hold_safety_authorizations.position_episode_id carries a real
        # FOREIGN KEY -- a genuinely unrelated value must still name a
        # real position_episodes row, so a second, real, unrelated
        # position is seeded first.
        unrelated = _seed_protected_position(
            conn, symbol="QQQ", suffix="unrelated", include_oto_chain=False
        )
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            hsa_position_episode_id=unrelated["position_episode_id"],
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="position_episode_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_hold_safety_authorization_purpose_mismatch_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            hsa_purpose="emergency_exit",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="purpose",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_hold_safety_authorization_reciprocal_linkage_mismatch_blocks(self, tmp_path):
        """hsa.consumed_close_reservation_id names a different (but real)
        close reservation than the one actually resolving -- FK existence
        alone never proves reciprocal semantics."""
        conn = _connect(tmp_path)
        # A plain oto_stop_attached position (no hsa auto-seeded) supplies
        # a real close_reservation_id/claimed_client_order_id that no
        # hold_safety_authorizations row has claimed yet -- avoids the
        # real UNIQUE constraints on consumed_close_reservation_id/
        # consumed_client_order_id that a second safety-authorized
        # position's own hsa row would already occupy.
        unrelated = _seed_protected_position(conn, symbol="QQQ", suffix="unrelated")
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            hsa_consumed_close_reservation_id=unrelated["close_reservation_id"],
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="reciprocally|consumed_close_reservation_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_hold_safety_authorization_consumed_client_order_id_mismatch_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        # A plain oto_stop_attached position (no hsa auto-seeded) supplies
        # a real close_reservation_id/claimed_client_order_id that no
        # hold_safety_authorizations row has claimed yet -- avoids the
        # real UNIQUE constraints on consumed_close_reservation_id/
        # consumed_client_order_id that a second safety-authorized
        # position's own hsa row would already occupy.
        unrelated = _seed_protected_position(conn, symbol="QQQ", suffix="unrelated")
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            hsa_consumed_client_order_id=unrelated["claimed_client_order_id"],
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="consumed_client_order_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_hold_safety_authorization_max_quantity_below_granted_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            close_granted_quantity=Decimal("10"),
            hsa_max_authorized_quantity=Decimal("5"),
            sce_final_quantized_quantity=Decimal("5"),
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="max_authorized_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_missing_consumption_evidence_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            skip_consumption_evidence=True,
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="consumption_evidence_id",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_consumption_evidence_final_quantity_mismatch_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            close_granted_quantity=Decimal("10"),
            sce_final_quantized_quantity=Decimal("7"),
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="final_quantized_quantity",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_consumption_evidence_not_verified_blocks(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
            sce_verifier_status="STALE",
            sce_final_quantized_quantity=None,
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError,
            match="VERIFIED",
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 10.0), (order,))

    def test_fully_valid_non_oto_safety_chain_resolves(self, tmp_path):
        """The default, fully valid, real-store-shaped chain this fixture
        now seeds by default must still resolve -- proving the added
        proof is not merely rejecting everything."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            protection_mode="post_fill_best_effort_broker_stop",
            close_reservation_safety_authorization_id="hsa-spy-1",
        )
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.stop_distance == Decimal("10.00")
        assert evidence.symbol == "SPY"


# --- Independent-review remediation, 12th round, Finding 1: the exit
# aggregate authenticated a nonzero close_reservations.filled_quantity
# only against its own local `orders` row (broker_order_id/status/
# filled_quantity) -- it never read the `fills` table at all. Storage
# permits an `orders` row to carry a nonzero `filled_quantity` with zero
# backing `fills` rows (repro A), and permits two distinct local orders
# (different client_order_id) to carry the identical broker_order_id, so
# a single real broker execution reported by two local rows was summed
# twice (repro B). Every nonzero exit contribution must now be backed by
# real `fills` rows, scoped to the exact order's own client_order_id,
# whose quantities sum exactly, with zero extraneous/mismatched rows
# under that client_order_id, and no broker_order_id may ever be claimed
# as evidence by two distinct contributing close orders. ---


class TestExitAggregationFillAuthenticityClosesTwelfthRoundFinding1:
    def test_prior_row_with_zero_backing_fills_blocks(self, tmp_path):
        """Exact accepted repro A: prior FILLED close/order filled 3 with
        a real broker_order_id, but zero fills rows -- a phantom fill
        storage alone permits (no CHECK ties orders.filled_quantity to a
        real fills aggregate)."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            skip_fill_rows=True,
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="fills"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_duplicate_broker_order_id_across_distinct_close_orders_blocks(self, tmp_path):
        """Exact accepted repro B: two prior closes/orders with distinct
        client_order_ids but the identical broker_order_id -- the same
        broker execution reported by two local rows -- each genuinely
        filled 1 (real, authentic, matching fills each). Counting both
        would double the real exit quantity against one broker fill."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("8"),
            close_granted_quantity=Decimal("8"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="dup1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("1"),
            filled_quantity=Decimal("1"),
            order_broker_order_id="broker-shared-dup",
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="dup2",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("1"),
            filled_quantity=Decimal("1"),
            order_broker_order_id="broker-shared-dup",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("8"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="broker_order_id"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 8.0), (order,))

    def test_fills_sum_mismatch_blocks(self, tmp_path):
        """The order's own filled_quantity agrees with the close
        reservation (passing the pre-existing check), but the real fills
        backing it only sum to a smaller amount -- the order row's own
        filled_quantity field cannot be trusted without independent fills
        evidence."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            fill_quantities_override=[Decimal("2")],
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="fills"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_mismatched_fill_row_under_same_client_order_id_blocks(self, tmp_path):
        """An extra fills row exists under the same client_order_id but
        names a different symbol -- a tampered or otherwise mismatched
        fill that must never be silently ignored just because the
        matching-side sum happens to still agree."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            add_unrelated_fill=True,
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="fills"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_multiple_legitimate_fills_summing_one_order_counts_exactly_once(self, tmp_path):
        """Two genuine partial fills against the same order (e.g. a
        broker execution split across two prints) sum to the order's own
        filled_quantity -- authentic, and must be accepted, not treated
        as suspicious multiplicity."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            fill_quantities_override=[Decimal("2"), Decimal("1")],
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 7.0), (order,)
        )
        assert evidence.quantity == Decimal("7")

    def test_unrelated_order_fills_never_leak_into_this_episodes_aggregate(self, tmp_path):
        """A fills row belonging to a completely different, unrelated
        order (never named by any close_reservations row in this
        episode) must never contribute to this episode's exit
        aggregate."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(conn, symbol="SPY")
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, broker_order_id, "
            "filled_quantity, created_at) "
            "VALUES (?, ?, ?, ?, 'sell', ?, 'stop', 'day', 'filled', ?, ?, ?)",
            (
                "co-spy-unrelated",
                "momentum|SPY|sell|unrelated",
                "momentum",
                "SPY",
                5.0,
                "broker-co-spy-unrelated",
                5.0,
                _NOW,
            ),
        )
        conn.execute(
            "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
            "filled_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("fill-co-spy-unrelated-0", "co-spy-unrelated", "SPY", "sell", 5.0, 1.0, _NOW),
        )
        conn.commit()
        order = _broker_stop_order(symbol="SPY", client_order_id=seeded["claimed_client_order_id"])
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 10.0), (order,)
        )
        assert evidence.quantity == Decimal("10")

    def test_duplicate_fill_id_is_impossible_at_the_schema_level(self, tmp_path):
        """fills.fill_id is the real PRIMARY KEY (journal._SCHEMA) -- a
        duplicate/tampered fill_id can never be inserted at all, so the
        aggregate can never double-count via a repeated fill_id."""
        conn = _connect(tmp_path)
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, broker_order_id, "
            "filled_quantity, created_at) "
            "VALUES ('co-spy-x', 'x', 'momentum', 'SPY', 'sell', 3.0, 'stop', 'day', "
            "'filled', 'broker-co-spy-x', 3.0, ?)",
            (_NOW,),
        )
        conn.execute(
            "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
            "filled_at) VALUES ('fill-dup', 'co-spy-x', 'SPY', 'sell', 3.0, 1.0, ?)",
            (_NOW,),
        )
        conn.commit()
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
                "filled_at) VALUES ('fill-dup', 'co-spy-x', 'SPY', 'sell', 3.0, 1.0, ?)",
                (_NOW,),
            )


class TestExactExitFillArithmeticClosesFourteenthRoundFinding2:
    """14th-round independent-review remediation, Finding 2: both
    `fills_quantity_sum` (per-order fills aggregation) and
    `total_exit_filled_quantity` (cross-close-reservation aggregation) were
    previously accumulated with ordinary `Decimal.__iadd__` (`+=`), which
    consults the *ambient* Decimal context -- a caller-controllable
    precision/rounding-mode/trap configuration entirely outside this
    resolver's control. The exact accepted repro: a close order/reservation
    with filled_quantity 3, backed by two genuinely positive fills rows 3
    and 0.04 (summing to 3.04, a real mismatch the default context
    correctly rejects) -- but a hostile `localcontext(prec=1,
    rounding=ROUND_DOWN)` silently rounded the running `+=` sum down to 3,
    matching filled_quantity and falsely accepting the mismatch. Both
    aggregations now go through `core.exposure_ledger._exact_sum`, which
    reads each operand's own exact integer coefficient/exponent directly
    (never through an ambient-context-consulting arithmetic operator), so
    the result is identical regardless of the caller's context."""

    def test_hostile_low_precision_context_never_masks_fill_sum_mismatch(self, tmp_path):
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            quantity_scale=2,
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            fill_quantities_override=[Decimal("3"), Decimal("0.04")],
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        # Default (ambient) context: the real mismatch (3.04 != 3) is
        # rejected on its own, with no hostile context involved.
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="disagreeing with filled_quantity"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))
        # A hostile low-precision, round-down context is what the pre-fix
        # ambient `+=` accumulation was vulnerable to -- must still reject.
        with decimal.localcontext() as ctx:
            ctx.prec = 1
            ctx.rounding = decimal.ROUND_DOWN
            with pytest.raises(
                BrokerPositionStopProvenanceUnresolvedError,
                match="disagreeing with filled_quantity",
            ):
                BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))
        # Every rounding mode -- not just ROUND_DOWN -- must reject too;
        # the fix is structurally context-independent, not merely immune
        # to the one accepted-repro rounding mode.
        for rounding_mode in (
            decimal.ROUND_CEILING,
            decimal.ROUND_FLOOR,
            decimal.ROUND_HALF_UP,
            decimal.ROUND_HALF_DOWN,
            decimal.ROUND_HALF_EVEN,
            decimal.ROUND_UP,
            decimal.ROUND_05UP,
        ):
            with decimal.localcontext() as ctx:
                ctx.prec = 1
                ctx.rounding = rounding_mode
                with pytest.raises(
                    BrokerPositionStopProvenanceUnresolvedError,
                    match="disagreeing with filled_quantity",
                ):
                    BrokerPositionStopProvenanceAdapter(conn).resolve(
                        _position("SPY", 7.0), (order,)
                    )

    def test_hostile_low_precision_context_never_masks_cross_reservation_sum_mismatch(
        self, tmp_path
    ):
        """Same ambient-context hazard, for `total_exit_filled_quantity`'s
        cross-close-reservation aggregation rather than one order's own
        per-fill sum: two distinct, individually-authentic close
        reservations (each internally consistent) whose *combined* total
        must disagree with `covered_quantity` under a hostile low-precision
        context exactly as it does under the default one."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("2"),
            filled_quantity=Decimal("2"),
            fill_quantities_override=[Decimal("2")],
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior2",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            quantity_scale=2,
            granted_quantity=Decimal("1.04"),
            filled_quantity=Decimal("1.04"),
            fill_quantities_override=[Decimal("1.04")],
        )
        # entry_filled_quantity (10) - total_exit_filled_quantity (2 + 1.04
        # = 3.04) = 6.96, disagreeing with the seeded covered_quantity (7)
        # -- the real mismatch a hostile low-precision context must never
        # round away.
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(
            BrokerPositionStopProvenanceUnresolvedError, match="disagreeing with covered_quantity"
        ):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))
        with decimal.localcontext() as ctx:
            ctx.prec = 1
            ctx.rounding = decimal.ROUND_DOWN
            with pytest.raises(
                BrokerPositionStopProvenanceUnresolvedError,
                match="disagreeing with covered_quantity",
            ):
                BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_hostile_low_precision_context_still_accepts_legitimate_positive_multi_fill_sum(
        self, tmp_path
    ):
        """The fix must never turn into a blanket rejection -- a genuinely
        matching multi-fill sum (1 + 2 == 3) is accepted under the default
        context and every hostile low-precision/rounding-mode context
        alike."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            fill_quantities_override=[Decimal("1"), Decimal("2")],
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 7.0), (order,)
        )
        assert evidence.quantity == Decimal("7")

        for rounding_mode in (decimal.ROUND_DOWN, decimal.ROUND_HALF_EVEN, decimal.ROUND_CEILING):
            with decimal.localcontext() as ctx:
                ctx.prec = 1
                ctx.rounding = rounding_mode
                evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
                    _position("SPY", 7.0), (order,)
                )
            assert evidence.quantity == Decimal("7")


class TestExitFillPositivityAndBrokerIdScopeClosesThirteenthRoundFinding1:
    def test_negative_fill_among_positive_fills_summing_correctly_blocks(self, tmp_path):
        """Exact accepted repro A: a prior FILLED close/order with
        filled_quantity 3, backed by two matching fills rows +4 and -1 --
        the matching-side SUM still agrees with filled_quantity (3), but
        no authentic broker execution ever reports a negative fill
        quantity. Trusting the SQL SUM alone accepted this; each
        individual fill's own quantity must be positive before it may
        contribute at all."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            fill_quantities_override=[Decimal("4"), Decimal("-1")],
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="positive"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_zero_quantity_fill_row_blocks(self, tmp_path):
        """A fills row with quantity exactly 0 -- no real broker execution
        ever reports a zero-quantity fill -- must never be silently
        absorbed into the authenticated sum, even alongside a genuine
        positive fill that alone would already explain filled_quantity."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            fill_quantities_override=[Decimal("3"), Decimal("0")],
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="positive"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_active_zero_filled_order_and_prior_exit_share_broker_order_id_blocks(self, tmp_path):
        """Exact accepted repro B: the currently-ACTIVE protective close
        order (still resting, zero filled_quantity) and an already-FILLED
        prior strategy-exit close order use distinct client_order_ids but
        report the identical broker_order_id -- the same real broker
        execution cannot simultaneously be a still-live stop and a
        completed historical exit. The zero-filled active row must never
        skip broker_order_id dedup registration just because it
        contributes no quantity."""
        conn = _connect(tmp_path)
        shared_broker_order_id = "broker-shared-active-prior"
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
            close_order_broker_order_id=shared_broker_order_id,
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            order_broker_order_id=shared_broker_order_id,
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
            broker_order_id=shared_broker_order_id,
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="broker_order_id"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 7.0), (order,))

    def test_two_zero_filled_close_rows_share_broker_order_id_blocks(self, tmp_path):
        """Two zero-filled close_reservations rows (neither contributing
        any quantity) reporting the identical broker_order_id under
        distinct client_order_ids -- still an impossible identity reuse,
        even though neither row's own filled_quantity is nonzero."""
        conn = _connect(tmp_path)
        shared_broker_order_id = "broker-shared-zero-zero"
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("3"),
            covered_quantity=Decimal("3"),
            close_granted_quantity=Decimal("3"),
            close_filled_quantity=Decimal("0"),
            close_order_broker_order_id=shared_broker_order_id,
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="RELEASED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("0"),
            released_quantity=Decimal("3"),
            claimed_client_order_id="co-spy-prior1",
            order_broker_order_id=shared_broker_order_id,
            order_filled_quantity=Decimal("0"),
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("3"),
            filled_quantity=Decimal("0"),
            broker_order_id=shared_broker_order_id,
        )
        with pytest.raises(BrokerPositionStopProvenanceUnresolvedError, match="broker_order_id"):
            BrokerPositionStopProvenanceAdapter(conn).resolve(_position("SPY", 3.0), (order,))

    def test_unrelated_episodes_sharing_broker_order_id_never_conflict(self, tmp_path):
        """A completely different position episode's close order happens
        to (re)use the identical broker_order_id string -- this resolver's
        dedup scope is strictly this episode/parent, per the query's own
        WHERE clause, so an unrelated episode's row must never be visible
        to, or conflict with, this resolution at all."""
        conn = _connect(tmp_path)
        shared_broker_order_id = "broker-shared-cross-episode"
        _seed_protected_position(
            conn,
            symbol="QQQ",
            suffix="unrelated",
            quantity=Decimal("5"),
            covered_quantity=Decimal("5"),
            close_granted_quantity=Decimal("5"),
            close_filled_quantity=Decimal("0"),
            close_order_broker_order_id=shared_broker_order_id,
        )
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            suffix="main",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            order_broker_order_id=shared_broker_order_id,
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 7.0), (order,)
        )
        assert evidence.quantity == Decimal("7")

    def test_distinct_broker_order_ids_for_active_and_prior_accepted(self, tmp_path):
        """The active zero-filled order and a genuinely FILLED prior exit
        each carry their own distinct, non-conflicting broker_order_id --
        the ordinary, legitimate case -- and must resolve exactly as
        before, never blocked by the new dedup-scope check."""
        conn = _connect(tmp_path)
        seeded = _seed_protected_position(
            conn,
            symbol="SPY",
            quantity=Decimal("10"),
            covered_quantity=Decimal("7"),
            close_granted_quantity=Decimal("7"),
            close_filled_quantity=Decimal("0"),
            close_order_broker_order_id="broker-active-only",
        )
        _seed_prior_close_reservation(
            conn,
            symbol="SPY",
            suffix="prior1",
            position_episode_id=seeded["position_episode_id"],
            parent_entry_reservation_id=seeded["entry_reservation_id"],
            reservation_kind="strategy_exit",
            state="FILLED",
            granted_quantity=Decimal("3"),
            filled_quantity=Decimal("3"),
            order_broker_order_id="broker-prior-only",
        )
        order = _broker_stop_order(
            symbol="SPY",
            client_order_id=seeded["claimed_client_order_id"],
            quantity=Decimal("7"),
            filled_quantity=Decimal("0"),
            broker_order_id="broker-active-only",
        )
        evidence = BrokerPositionStopProvenanceAdapter(conn).resolve(
            _position("SPY", 7.0), (order,)
        )
        assert evidence.quantity == Decimal("7")
