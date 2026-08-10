"""One real all-five entry-to-protection component path (Phase 8 Task 5)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.costs import CommissionSchedule, CompositeCostModel
from tradebot.backtest.execution import SimulatedExecutionHandler
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_settings, load_strategy_configs
from tradebot.core.identity import (
    build_atr_evidence_identity,
    build_atr_evidence_stable_identity,
    build_trigger_key_for_signal,
)
from tradebot.core.models import AccountInfo, Bar, Order, Position, Signal, SignalAction
from tradebot.core.scaled_decimal import from_scaled_int
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import Timeframe
from tradebot.execution.admission.execution_lifecycle_store import ExecutionLifecycleStore
from tradebot.execution.admission.models import T2bIngestionOutcome
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore
from tradebot.execution.admission.phase8_execution_schema import (
    build_execution_policy_canonical_content_from_persisted,
)
from tradebot.execution.admission.risk_context_service import (
    RiskContextService,
    resolve_executable_entry_submission_spec,
)
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.oto_submitter import OtoParentSubmissionResult, OtoSubmitter

EVALUATED_AT = datetime(2026, 8, 10, 6, 0, tzinfo=UTC)
ECONOMIC_EXPIRY_AT = datetime(2030, 1, 1, tzinfo=UTC)
RESERVATION_EXPIRY_AT = datetime(2030, 1, 2, tzinfo=UTC)


class _Broker(BrokerInterface):
    """Read-only, fixed broker evidence for the real risk admission path."""

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - not used by admission
        raise AssertionError("health_check is outside this component path")

    def get_account(self) -> AccountInfo:
        return AccountInfo(
            account_id="all-five-component-account",
            is_active=True,
            is_trading_blocked=False,
            currency="USD",
            cash=100_000.0,
            equity=100_000.0,
            buying_power=100_000.0,
        )

    def get_positions(self) -> list[Position]:
        return []

    def list_open_orders(self) -> list[Order]:
        return []

    def submit_order(self, order: Order) -> Order:  # pragma: no cover - forbidden
        raise AssertionError("RiskContextService must not submit to a broker")

    def cancel_order(self, client_order_id: str) -> Order:  # pragma: no cover - forbidden
        raise AssertionError("RiskContextService must not cancel a broker order")

    def get_order(self, client_order_id: str):  # pragma: no cover - forbidden
        raise AssertionError("RiskContextService must not query individual broker orders")

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - forbidden
        raise AssertionError("RiskContextService must not query nested broker orders")

    def query_order_history(self, query):  # pragma: no cover - forbidden
        raise AssertionError("RiskContextService must not query broker history")


class _AtrProvider:
    def get_atr_evidence(self, *, symbol, timeframe, decision_time, bar_identity, atr_period):
        atr_value = Decimal("1500.00") if symbol == "BTC/USD" else Decimal("3.00")
        identity = build_atr_evidence_identity(
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=atr_value,
            atr_scale=2,
            source_identity="all-five-component-atr",
            source_version="v1",
            acquired_at=EVALUATED_AT,
        )
        return AtrEvidence(
            schema_version=ATR_EVIDENCE_SCHEMA_VERSION,
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=atr_value,
            atr_scale=2,
            source_identity="all-five-component-atr",
            source_version="v1",
            acquired_at=EVALUATED_AT,
            evidence_identity=identity,
            stable_identity=build_atr_evidence_stable_identity(
                symbol=symbol,
                timeframe=timeframe,
                decision_time=decision_time,
                bar_identity=bar_identity,
                atr_period=atr_period,
                atr_value=atr_value,
                atr_scale=2,
                source_identity="all-five-component-atr",
                source_version="v1",
            ),
        )


class _SimulatedOtoPort:
    """The real submitter's narrow port, forwarded unchanged to the simulator."""

    def __init__(self, handler: SimulatedExecutionHandler) -> None:
        self._handler = handler

    def submit_oto(
        self,
        *,
        client_order_id: str,
        symbol: str,
        quantity: float,
        limit_price: float,
        time_in_force: str,
        stop_price: float,
        child_order_type: str,
        child_limit_price: float | None,
    ) -> OtoParentSubmissionResult:
        return self._handler.submit_oto(
            client_order_id=client_order_id,
            symbol=symbol,
            quantity=quantity,
            limit_price=limit_price,
            time_in_force=time_in_force,
            stop_price=stop_price,
            child_order_type=child_order_type,
            child_limit_price=child_limit_price,
        )

    def recover_oto(self, *, client_order_id: str) -> OtoParentSubmissionResult | None:
        return self._handler.recover_oto(client_order_id=client_order_id)


def _seed_real_capital_anchors(service: RiskContextService, db_path) -> None:
    """Seed the separate Phase 7 startup-owned anchors after service schema setup."""
    conn = open_connection(db_path)
    try:
        service._ensure_schema(conn)  # noqa: SLF001 - service owns migration-chain authority
        store = Phase7DCapitalControlStore(conn, clock=lambda: EVALUATED_AT)
        store.initialize_or_roll_daily_baseline(
            snapshot_acquired_at=EVALUATED_AT,
            account_equity=Decimal("100000"),
            money_scale=2,
            account_snapshot_identity="all-five-component-anchor",
        )
        store.advance_high_water_mark(
            snapshot_acquired_at=EVALUATED_AT,
            account_equity=Decimal("100000"),
            money_scale=2,
            account_snapshot_identity="all-five-component-anchor",
        )
    finally:
        conn.close()


@pytest.mark.parametrize("symbol", ["SPY", "QQQ", "GLD", "USO", "BTC/USD"])
def test_all_five_real_entry_admission_resolves_and_submits_oto_protection(tmp_path, symbol):
    """Each configured strategy traverses risk, immutable terms, T2a/T2b, and simulation."""
    configs = {config.symbol: config for config in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    strategy = configs[symbol]
    market_types = {
        item.symbol: item.market_type for item in load_settings(DEFAULT_CONFIG_DIR).symbols
    }
    timeframe = Timeframe.from_config(strategy.timeframe, market_types[symbol])
    price = 60_000.0 if symbol == "BTC/USD" else 100.0
    source_bar = Bar(
        symbol=symbol,
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        open=price,
        high=price + 1.0,
        low=price - 1.0,
        close=price,
        volume=10_000.0,
        is_partial=False,
    )
    signal = Signal(
        strategy_id=strategy.name,
        symbol=symbol,
        timeframe=timeframe,
        action=SignalAction.ENTER_LONG,
        decision_time=EVALUATED_AT,
        reason="all-five component entry",
    )
    db_path = tmp_path / f"{symbol.replace('/', '_')}.sqlite3"
    RiskContextService._reset_for_testing()
    try:
        service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_Broker(),
            atr_provider=_AtrProvider(),
            clock=lambda: EVALUATED_AT,
        )
        _seed_real_capital_anchors(service, db_path)

        verdict = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=source_bar,
            economic_expiry_at=ECONOMIC_EXPIRY_AT,
            entry_reservation_expires_at=RESERVATION_EXPIRY_AT,
            evaluated_at=EVALUATED_AT,
            ownership_token=f"all-five-owner-{symbol.replace('/', '-').lower()}",
        )
        assert verdict.outcome == "ADMITTED", verdict.rejection_reason

        trigger_key = build_trigger_key_for_signal(
            strategy.name, symbol, SignalAction.ENTER_LONG.value, EVALUATED_AT
        )
        spec = resolve_executable_entry_submission_spec(db_path, trigger_key)
        handler = SimulatedExecutionHandler(
            PortfolioLedger(BacktestConfig(starting_cash=Decimal("100000"))),
            CompositeCostModel(
                cost_models=(),
                commission_schedule=CommissionSchedule(
                    per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
                ),
            ),
            strategy_resolver=lambda client_order_id: {spec.parent_client_order_id: strategy.name}[
                client_order_id
            ],
            quantity_scales={symbol: spec.quantity_scale},
            price_scales={symbol: spec.price_scale},
        )
        submit_kwargs = dict(
            entry_reservation_id=spec.entry_reservation_id,
            contingent_authorization_id=spec.contingent_authorization_id,
            parent_client_order_id=spec.parent_client_order_id,
            canonical_identity=spec.canonical_identity,
            strategy_id=spec.strategy_id,
            symbol=spec.symbol,
            quantity=spec.entry_quantity_scaled,
            limit_price=spec.entry_limit_price_scaled,
            stop_price=spec.protective_stop_price_scaled,
            protective_order_type=spec.protective_order_type,
            protective_limit_price=spec.protective_limit_price_scaled,
            time_in_force=spec.entry_time_in_force,
            quantity_scale=spec.quantity_scale,
            price_scale=spec.price_scale,
        )
        submitter = OtoSubmitter(_SimulatedOtoPort(handler), AdmissionStore(db_path=db_path))
        result = submitter.submit(**submit_kwargs)
        assert result.outcome is T2bIngestionOutcome.RESOLVED

        parent = handler.get_order(spec.parent_client_order_id)
        child = handler.get_order(f"{spec.parent_client_order_id}-oto-stop")
        assert parent is not None and child is not None
        assert parent.client_order_id == spec.parent_client_order_id
        assert child.client_order_id == f"{spec.parent_client_order_id}-oto-stop"
        assert parent.symbol == child.symbol == symbol
        assert parent.side.value == "buy" and child.side.value == "sell"
        expected_quantity = float(from_scaled_int(spec.entry_quantity_scaled, spec.quantity_scale))
        expected_limit_price = float(
            from_scaled_int(spec.entry_limit_price_scaled, spec.price_scale)
        )
        expected_stop_price = float(
            from_scaled_int(spec.protective_stop_price_scaled, spec.price_scale)
        )
        assert parent.quantity == child.quantity == expected_quantity
        assert parent.limit_price == expected_limit_price
        assert child.stop_price == expected_stop_price
        assert parent.broker_order_id == f"sim-broker-{parent.client_order_id}"
        assert child.broker_order_id == f"sim-broker-{child.client_order_id}"
        assert parent.time_in_force.value == child.time_in_force.value == spec.entry_time_in_force
        if symbol == "BTC/USD":
            assert parent.order_type.value == "limit"
            assert parent.time_in_force.value == "gtc"
            assert child.order_type.value == "stop_limit"
            assert spec.protective_limit_price_scaled is not None
            expected_protective_limit = float(
                from_scaled_int(spec.protective_limit_price_scaled, spec.price_scale)
            )
            assert child.limit_price == expected_protective_limit
            assert child.limit_price < child.stop_price
            conn = open_connection(db_path)
            try:
                row = conn.execute(
                    "SELECT policy_buffer_bps, config_policy_schema_version, config_policy_hash "
                    "FROM executable_entry_protective_specs "
                    "WHERE trigger_key = ?",
                    (trigger_key,),
                ).fetchone()
                durable_child = conn.execute(
                    "SELECT limit_price, stop_price FROM orders WHERE client_order_id = ?",
                    (child.client_order_id,),
                ).fetchone()
            finally:
                conn.close()
            assert durable_child["limit_price"] == expected_protective_limit
            assert durable_child["stop_price"] == expected_stop_price
            recovery = submitter.recover(parent_client_order_id=spec.parent_client_order_id)
            assert recovery.outcome is T2bIngestionOutcome.ALREADY_RESOLVED_MATCHING
            policy_canonical, policy_hash = build_execution_policy_canonical_content_from_persisted(
                row["policy_buffer_bps"], row["config_policy_schema_version"]
            )
            assert json.loads(policy_canonical) == {
                "crypto_protective_stop_limit_buffer_bps": row["policy_buffer_bps"],
                "domain": "phase8_execution_policy",
                "schema_version": row["config_policy_schema_version"],
            }
            assert row["config_policy_hash"] == policy_hash == spec.config_policy_hash

            fill_end = EVALUATED_AT + timeframe.nominal_duration
            executions = handler.on_bar(
                Bar(
                    symbol=symbol,
                    timeframe=timeframe,
                    start=EVALUATED_AT,
                    end=fill_end,
                    open=expected_limit_price,
                    high=expected_limit_price + 1.0,
                    low=expected_limit_price - 1.0,
                    close=expected_limit_price,
                    volume=10_000.0,
                    is_partial=False,
                )
            )
            assert len(executions) == 1
            filled_parent = handler.get_order(spec.parent_client_order_id)
            live_child = handler.get_order(child.client_order_id)
            assert filled_parent is not None and live_child is not None
            conn = open_connection(db_path)
            try:
                receipt = ExecutionLifecycleStore(conn).ingest_execution_batch(
                    orders=(filled_parent, live_child),
                    fills=(executions[0].fill,),
                    event_at=fill_end,
                    protection_expires_at=fill_end + timedelta(days=1),
                )
                durable_stop = conn.execute(
                    "SELECT stop_price, limit_price FROM protective_stops"
                ).fetchone()
            finally:
                conn.close()
            assert receipt.materialized_episode_ids
            assert durable_stop["stop_price"] == spec.protective_stop_price_scaled
            assert durable_stop["limit_price"] == spec.protective_limit_price_scaled
        else:
            assert parent.order_type.value == "limit"
            assert parent.time_in_force.value == "day"
            assert child.order_type.value == "stop"
            assert child.limit_price is None
    finally:
        RiskContextService._reset_for_testing()
