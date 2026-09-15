"""Synthetic regressions for the Cowork-approved partial-entry lifecycle."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from tests.test_admission_execution_gateway import (
    _admit_and_get_fill_setup,
    _spy_bar,
    _spy_signal,
)
from tradebot.core.models import OrderSide, OrderStatus, OrderType, SignalAction, TimeInForce
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.protective_exit_handoff_models import (
    ProtectiveExitHandoffRelationshipMismatchError,
    ProtectiveExitHandoffValidationError,
)
from tradebot.execution.admission.protective_exit_handoff_store import (
    ProtectiveExitHandoffStore,
)
from tradebot.execution.replacement_models import ReplacementOutcome, ReplacementResult


def _prepared_partial_exit(tmp_path):
    strategy, timeframe, service, handler, gateway, _db_path, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    parent_before = handler.get_order(receipt.parent_client_order_id)
    partial_bar = fill_bar.model_copy(update={"volume": parent_before.quantity / 2})
    gateway.advance(partial_bar)
    exit_signal = _spy_signal(strategy.name, timeframe, fill_end, SignalAction.EXIT_LONG)
    intake = service.record_strategy_exit_signal(
        signal=exit_signal,
        source_bar=partial_bar,
        economic_expiry_at=fill_end + timeframe.nominal_duration,
        evaluated_at=fill_end,
    )
    conn = service.open_execution_connection()
    store = ProtectiveExitHandoffStore(conn, handler, config_dir=gateway._config_dir)
    resolved = store.resolve_live_target_for_exit(trigger_key=intake.trigger_key)
    close_id, parent_id, replacement = store.prepare_partial_entry_exit(
        trigger_key=intake.trigger_key,
        protective_close_reservation_id=resolved.protective_close_reservation_id,
        target=resolved.target,
        evaluated_at=fill_end,
        expires_at=fill_end + timeframe.nominal_duration,
    )
    result = handler.replace_protection(
        target_client_order_id=resolved.target.client_order_id,
        replacement=replacement,
    )
    return conn, store, close_id, parent_id, result


def _capture_dml(conn):
    statements = []
    conn.set_trace_callback(
        lambda sql: (
            statements.append(sql)
            if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))
            else None
        )
    )
    return statements


@pytest.mark.parametrize("later_bar", [False, True], ids=["same_bar", "later_bar"])
def test_partial_entry_exit_replaces_exact_protection_and_cancels_parent_remainder(
    tmp_path, later_bar
):
    strategy, timeframe, _service, handler, gateway, db_path, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    parent_before = handler.get_order(receipt.parent_client_order_id)
    partial_bar = fill_bar.model_copy(update={"volume": parent_before.quantity / 2})
    advance_receipt = gateway.advance(partial_bar)
    assert advance_receipt.lifecycle_receipt is not None
    parent = handler.get_order(receipt.parent_client_order_id)
    protective_id = f"{receipt.parent_client_order_id}-oto-stop"
    protective = handler.get_order(protective_id)
    assert parent.status is OrderStatus.PARTIALLY_FILLED
    assert protective.status is OrderStatus.SUBMITTED
    assert protective.quantity == pytest.approx(parent.filled_quantity)
    exit_bar = partial_bar
    exit_time = fill_end
    if later_bar:
        exit_time = fill_end + timeframe.nominal_duration
        exit_bar = _spy_bar(
            timeframe=timeframe,
            start=fill_end,
            end=exit_time,
            price=parent.limit_price + 2.0,
        )
        assert gateway.advance(exit_bar).lifecycle_receipt is None
    exit_signal = _spy_signal(strategy.name, timeframe, exit_time, SignalAction.EXIT_LONG)
    route_receipt = gateway.route(
        signal=exit_signal,
        source_bar=exit_bar,
        evaluated_at=exit_time,
    )
    assert route_receipt.outcome == "HANDOFF_CONFIRMED"
    assert route_receipt.replacement_outcome is ReplacementOutcome.CONFIRMED
    parent = handler.get_order(receipt.parent_client_order_id)
    protective = handler.get_order(protective_id)
    replacement = handler.get_order(route_receipt.handoff_id)
    assert parent.status is OrderStatus.CANCELED
    assert protective.status is OrderStatus.CANCELED
    assert replacement.status is OrderStatus.SUBMITTED
    assert replacement.quantity == pytest.approx(parent.filled_quantity)
    conn = open_connection(db_path)
    try:
        entry = conn.execute(
            "SELECT * FROM entry_reservations WHERE claimed_client_order_id=?",
            (receipt.parent_client_order_id,),
        ).fetchone()
        live_sells = conn.execute(
            "SELECT COUNT(*) FROM orders WHERE symbol='SPY' AND side='sell' "
            "AND status IN ('held','submitted','partially_filled')"
        ).fetchone()[0]
        authority = conn.execute(
            "SELECT pending.state AS pending_state, "
            "pending.claimed_client_order_id AS pending_order, "
            "old.remaining_quantity AS old_remaining, old.released_quantity AS old_released, "
            "stop.state AS stop_state, stop.covered_quantity AS stop_coverage "
            "FROM close_reservations pending "
            "JOIN close_reservations old ON old.close_reservation_id="
            "pending.supersedes_close_reservation_id "
            "JOIN protective_stops stop ON stop.close_reservation_id=old.close_reservation_id "
            "WHERE pending.claimed_client_order_id=?",
            (route_receipt.handoff_id,),
        ).fetchone()
    finally:
        conn.close()
    assert entry["remaining_quantity"] == 0
    assert entry["released_quantity"] == entry["original_quantity"] - entry["filled_quantity"]
    assert live_sells == 1
    assert authority["pending_state"] == "SUBMITTED"
    assert authority["pending_order"] == route_receipt.handoff_id
    assert (authority["old_remaining"], authority["old_released"]) == (
        0,
        entry["filled_quantity"],
    )
    assert (authority["stop_state"], authority["stop_coverage"]) == ("SUPERSEDED", 0)


def test_partial_exit_prepare_is_reserved_intent_without_sell_authority(tmp_path):
    strategy, timeframe, service, handler, gateway, db_path, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    parent_before = handler.get_order(receipt.parent_client_order_id)
    partial_bar = fill_bar.model_copy(update={"volume": parent_before.quantity / 2})
    gateway.advance(partial_bar)
    exit_signal = _spy_signal(strategy.name, timeframe, fill_end, SignalAction.EXIT_LONG)
    intake = service.record_strategy_exit_signal(
        signal=exit_signal,
        source_bar=partial_bar,
        economic_expiry_at=fill_end + timeframe.nominal_duration,
        evaluated_at=fill_end,
    )
    conn = service.open_execution_connection()
    try:
        store = ProtectiveExitHandoffStore(conn, handler, config_dir=gateway._config_dir)
        resolved = store.resolve_live_target_for_exit(trigger_key=intake.trigger_key)
        close_id, _parent_id, replacement = store.prepare_partial_entry_exit(
            trigger_key=intake.trigger_key,
            protective_close_reservation_id=resolved.protective_close_reservation_id,
            target=resolved.target,
            evaluated_at=fill_end,
            expires_at=fill_end + timeframe.nominal_duration,
        )
        old_stop = conn.execute(
            "SELECT state, covered_quantity FROM protective_stops WHERE close_reservation_id=?",
            (resolved.protective_close_reservation_id,),
        ).fetchone()
        pending = conn.execute(
            "SELECT state, reservation_kind, claimed_client_order_id "
            "FROM close_reservations WHERE close_reservation_id=?",
            (close_id,),
        ).fetchone()
        pending_order = conn.execute(
            "SELECT status FROM orders WHERE client_order_id=?",
            (replacement.instruction_id,),
        ).fetchone()
    finally:
        conn.close()
    assert old_stop["state"] == "ACTIVE"
    assert old_stop["covered_quantity"] > 0
    assert pending["state"] == "RESERVED"
    assert pending["reservation_kind"] == "pending_entry_partial_close"
    assert pending["claimed_client_order_id"] is None
    assert pending_order is None
    assert handler.get_order(receipt.parent_client_order_id).status is OrderStatus.PARTIALLY_FILLED
    assert handler.get_order(resolved.target.client_order_id).status is OrderStatus.SUBMITTED


def test_partial_exit_handler_confirm_interruption_recovers_expected_identity_without_second_sell(
    tmp_path,
):
    strategy, timeframe, service, handler, gateway, db_path, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    parent_before = handler.get_order(receipt.parent_client_order_id)
    partial_bar = fill_bar.model_copy(update={"volume": parent_before.quantity / 2})
    gateway.advance(partial_bar)
    exit_signal = _spy_signal(strategy.name, timeframe, fill_end, SignalAction.EXIT_LONG)
    intake = service.record_strategy_exit_signal(
        signal=exit_signal,
        source_bar=partial_bar,
        economic_expiry_at=fill_end + timeframe.nominal_duration,
        evaluated_at=fill_end,
    )
    conn = service.open_execution_connection()
    try:
        store = ProtectiveExitHandoffStore(conn, handler, config_dir=gateway._config_dir)
        resolved = store.resolve_live_target_for_exit(trigger_key=intake.trigger_key)
        close_id, _parent_id, replacement = store.prepare_partial_entry_exit(
            trigger_key=intake.trigger_key,
            protective_close_reservation_id=resolved.protective_close_reservation_id,
            target=resolved.target,
            evaluated_at=fill_end,
            expires_at=fill_end + timeframe.nominal_duration,
        )
        result = handler.replace_protection(
            target_client_order_id=resolved.target.client_order_id,
            replacement=replacement,
        )
        assert result.outcome is ReplacementOutcome.CONFIRMED
        pending = conn.execute(
            "SELECT state, claimed_client_order_id, expected_client_order_id, "
            "client_order_id_scheme, client_order_id_scheme_version, identity_source_type, "
            "identity_source_id, strategy_id, symbol, granted_quantity, quantity_scale, "
            "supersedes_close_reservation_id FROM close_reservations "
            "WHERE close_reservation_id=?",
            (close_id,),
        ).fetchone()
        old_stop = conn.execute(
            "SELECT state, covered_quantity FROM protective_stops WHERE close_reservation_id=?",
            (resolved.protective_close_reservation_id,),
        ).fetchone()
        pending_order = conn.execute(
            "SELECT status FROM orders WHERE client_order_id=?",
            (replacement.instruction_id,),
        ).fetchone()
        before = conn.total_changes
        with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
            store.resolve_live_target_for_exit(trigger_key=intake.trigger_key)
        assert conn.total_changes == before
    finally:
        conn.close()

    broker_old = handler.get_order(resolved.target.client_order_id)
    broker_replacement = handler.get_order(replacement.instruction_id)
    assert broker_old.status is OrderStatus.CANCELED
    assert broker_replacement.status is OrderStatus.SUBMITTED
    assert broker_replacement.quantity == pytest.approx(parent_before.quantity / 2)
    assert pending["state"] == "RESERVED"
    assert pending["claimed_client_order_id"] is None
    assert pending["expected_client_order_id"] == replacement.instruction_id
    assert pending["client_order_id_scheme"] == "strategy_signal_v1"
    assert pending["client_order_id_scheme_version"] == 1
    assert pending["identity_source_type"] == "trigger_signal_envelope"
    assert pending["identity_source_id"] != intake.trigger_key
    assert pending["strategy_id"] == strategy.name
    assert pending["symbol"] == "SPY"
    assert pending["granted_quantity"] > 0
    assert pending["quantity_scale"] >= 0
    assert pending["supersedes_close_reservation_id"] == resolved.protective_close_reservation_id
    assert pending_order is None
    assert (old_stop["state"], old_stop["covered_quantity"]) == (
        "ACTIVE",
        pending["granted_quantity"],
    )

    with patch.object(
        ProtectiveExitHandoffStore,
        "prepare_partial_entry_exit",
        side_effect=AssertionError("restart must reconstruct the durable partial intent"),
    ):
        recovered = gateway.route(
            signal=exit_signal,
            source_bar=partial_bar,
            evaluated_at=fill_end,
        )

    assert recovered.outcome == "HANDOFF_CONFIRMED"
    assert recovered.handoff_id == replacement.instruction_id
    assert recovered.replacement_outcome is ReplacementOutcome.CONFIRMED
    assert handler.get_order(resolved.target.client_order_id).status is OrderStatus.CANCELED
    open_sells = [
        order
        for order in handler.list_open_orders()
        if order.symbol == "SPY" and order.side is OrderSide.SELL
    ]
    assert [order.client_order_id for order in open_sells] == [replacement.instruction_id]

    conn = open_connection(db_path)
    try:
        adopted = conn.execute(
            "SELECT state, claimed_client_order_id, expected_client_order_id "
            "FROM close_reservations WHERE close_reservation_id=?",
            (close_id,),
        ).fetchone()
        durable_order = conn.execute(
            "SELECT status, symbol, side, quantity, order_type, time_in_force, broker_order_id "
            "FROM orders WHERE client_order_id=?",
            (replacement.instruction_id,),
        ).fetchone()
    finally:
        conn.close()
    assert adopted["state"] == "SUBMITTED"
    assert adopted["claimed_client_order_id"] == replacement.instruction_id
    assert adopted["expected_client_order_id"] == replacement.instruction_id
    assert tuple(durable_order[:6]) == (
        "submitted",
        "SPY",
        "sell",
        replacement.quantity,
        "market",
        replacement.time_in_force.value,
    )
    assert durable_order["broker_order_id"] is not None


def test_partial_exit_confirmation_rejects_non_exact_result_type_before_dml(tmp_path):
    class ReplacementResultSubclass(ReplacementResult):
        pass

    conn, store, close_id, parent_id, result = _prepared_partial_exit(tmp_path)
    subclass_result = ReplacementResultSubclass.model_validate(result.model_dump(mode="python"))
    statements = _capture_dml(conn)
    try:
        with pytest.raises(ProtectiveExitHandoffValidationError, match="exact ReplacementResult"):
            store.confirm_partial_entry_exit(
                close_reservation_id=close_id,
                parent_client_order_id=parent_id,
                result=subclass_result,
            )
        assert statements == []
    finally:
        conn.close()


@pytest.mark.parametrize(
    "corruption",
    ["target_side", "replacement_order_type", "observed_at", "reconciliation"],
)
def test_partial_exit_confirmation_reconstructs_hostile_model_construct_before_dml(
    tmp_path, corruption
):
    conn, store, close_id, parent_id, result = _prepared_partial_exit(tmp_path)
    hostile_values = dict(result.__dict__)
    if corruption == "target_side":
        hostile_values["target_order"] = result.target_order.model_construct(
            **{**result.target_order.__dict__, "side": OrderSide.BUY}
        )
    elif corruption == "replacement_order_type":
        hostile_values["replacement_order"] = result.replacement_order.model_construct(
            **{**result.replacement_order.__dict__, "order_type": OrderType.STOP}
        )
    elif corruption == "observed_at":
        hostile_values["observed_at"] = result.observed_at.replace(tzinfo=None)
    else:
        hostile_values["reconciliation_evidence"] = result.reconciliation_evidence.model_construct(
            **{
                **result.reconciliation_evidence.__dict__,
                "target_status": OrderStatus.SUBMITTED,
            }
        )
    hostile = ReplacementResult.model_construct(**hostile_values)
    statements = _capture_dml(conn)
    try:
        with pytest.raises(ProtectiveExitHandoffValidationError, match="canonical"):
            store.confirm_partial_entry_exit(
                close_reservation_id=close_id,
                parent_client_order_id=parent_id,
                result=hostile,
            )
        assert statements == []
    finally:
        conn.close()


@pytest.mark.parametrize(
    "mutation",
    ["quantity", "symbol", "time_in_force", "target_broker_order_id"],
)
def test_partial_exit_confirmation_rejects_valid_durable_economics_mismatch_before_dml(
    tmp_path, mutation
):
    conn, store, close_id, parent_id, result = _prepared_partial_exit(tmp_path)
    payload = result.model_dump(mode="python")
    if mutation == "quantity":
        quantity = payload["target_order"]["quantity"] + 1.0
        payload["target_order"]["quantity"] = quantity
        payload["replacement_order"]["quantity"] = quantity
    elif mutation == "symbol":
        payload["target_order"]["symbol"] = "QQQ"
        payload["replacement_order"]["symbol"] = "QQQ"
    elif mutation == "time_in_force":
        payload["target_order"]["time_in_force"] = TimeInForce.GTC
        payload["replacement_order"]["time_in_force"] = TimeInForce.GTC
    else:
        payload["target_order"]["broker_order_id"] = "broker-other-target"
    mismatched = ReplacementResult.model_validate(payload)
    statements = _capture_dml(conn)
    try:
        with pytest.raises(
            ProtectiveExitHandoffRelationshipMismatchError,
            match="durable authority",
        ):
            store.confirm_partial_entry_exit(
                close_reservation_id=close_id,
                parent_client_order_id=parent_id,
                result=mismatched,
            )
        assert statements == []
    finally:
        conn.close()
