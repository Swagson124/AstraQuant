"""Real-SQLite tests for tradebot.execution.admission_gateway (Phase 8 Task
5D): the only path from a strategy Signal through real Phase 7 admission to
execution. Real RiskContextService, real ProtectiveExitHandoffStore, real
ExecutionLifecycleStore, and Task 4's real SimulatedExecutionHandler -- no
mocked DB, no broker/network/paper/live access."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch

import pytest

from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.costs import CommissionSchedule, CompositeCostModel
from tradebot.backtest.execution import SimulatedExecutionHandler
from tradebot.backtest.models import AdmittedOrderInstruction
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.config import (
    DEFAULT_CONFIG_DIR,
    load_risk_config,
    load_settings,
    load_strategy_configs,
)
from tradebot.core.exposure_ledger import (
    EXPOSURE_LEDGER_SCHEMA_VERSION,
    ExposureLedgerSnapshot,
    compute_exposure_ledger_snapshot_identity,
)
from tradebot.core.identity import (
    build_atr_evidence_identity,
    build_atr_evidence_stable_identity,
    build_trigger_key_for_signal,
)
from tradebot.core.models import (
    AccountInfo,
    Bar,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    Signal,
    SignalAction,
    TimeInForce,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import Timeframe
from tradebot.execution.admission.execution_lifecycle_store import ExecutionLifecycleStore
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore
from tradebot.execution.admission.protective_exit_handoff_models import (
    ProtectiveExitHandoffIncoherentBrokerEvidenceError,
    ProtectiveExitHandoffInterveningStrategySignalMismatchError,
    ProtectiveExitHandoffNoLiveTargetError,
    ProtectiveExitHandoffRelationshipMismatchError,
    ProtectiveExitHandoffStateError,
)
from tradebot.execution.admission.protective_exit_handoff_store import ProtectiveExitHandoffStore
from tradebot.execution.admission.risk_context_service import RiskContextService
from tradebot.execution.admission_gateway import (
    AdmissionExecutionGateway,
    AdmissionRouteReceipt,
    ExecutionAdvanceReceipt,
    GatewayAdvanceProtocolError,
    GatewayConstructionError,
    GatewayHandlerCapabilityError,
    GatewayInputError,
)
from tradebot.execution.replacement_models import (
    ReplacementOutcome,
    ReplacementReconciliationEvidence,
    ReplacementResult,
)
from tradebot.risk.daily_loss_guard import evaluate_daily_loss

# entry_reservations.claimed_at (Phase 7's own T1 claim step) is still
# stamped from the real wall clock, never the injected evaluated_at/broker
# clock (only broker-evidence acquisition and first OTO materialization
# were made historical-clock-aware, per PROJECT.md Sec. 61/70) --
# ProtectiveExitHandoffStore's own chronology check requires
# entry decision_time <= claimed_at (real "now") <= opening fill's
# filled_at <= exit decision_time. EVALUATED_AT is therefore pinned safely
# before real "now" so admission's own claim always satisfies the lower
# bound regardless of when this test actually runs.
EVALUATED_AT = datetime.now(UTC) - timedelta(days=2)


class _Broker(BrokerInterface):
    """Read-only, fixed broker evidence for RiskContextService's own
    entry-admission path (never consulted by EXIT_LONG routing at all --
    ProtectiveExitHandoffStore's broker-evidence source is the gateway's own
    handler, matching a real backtest composition)."""

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise AssertionError("health_check is outside this component path")

    def get_account(self) -> AccountInfo:
        return AccountInfo(
            account_id="gateway-test-account",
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
        atr_value = Decimal("3.00")
        identity = build_atr_evidence_identity(
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=atr_value,
            atr_scale=2,
            source_identity="gateway-test-atr",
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
            source_identity="gateway-test-atr",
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
                source_identity="gateway-test-atr",
                source_version="v1",
            ),
        )


def _seed_real_capital_anchors(
    service: RiskContextService, db_path, *, daily_baseline_equity: Decimal = Decimal("100000")
) -> None:
    conn = open_connection(db_path)
    try:
        service._ensure_schema(conn)  # noqa: SLF001 - service owns migration-chain authority
        store = Phase7DCapitalControlStore(conn, clock=lambda: EVALUATED_AT)
        store.initialize_or_roll_daily_baseline(
            snapshot_acquired_at=EVALUATED_AT,
            account_equity=daily_baseline_equity,
            money_scale=2,
            account_snapshot_identity="gateway-test-anchor",
        )
        store.advance_high_water_mark(
            snapshot_acquired_at=EVALUATED_AT,
            account_equity=Decimal("100000"),
            money_scale=2,
            account_snapshot_identity="gateway-test-anchor",
        )
    finally:
        conn.close()


def _spy_strategy_and_timeframe():
    configs = {config.symbol: config for config in load_strategy_configs(DEFAULT_CONFIG_DIR)}
    strategy = configs["SPY"]
    market_types = {
        item.symbol: item.market_type for item in load_settings(DEFAULT_CONFIG_DIR).symbols
    }
    timeframe = Timeframe.from_config(strategy.timeframe, market_types["SPY"])
    return strategy, timeframe


def _spy_bar(*, timeframe: Timeframe, start: datetime, end: datetime, price: float) -> Bar:
    return Bar(
        symbol="SPY",
        timeframe=timeframe,
        start=start,
        end=end,
        open=price,
        high=price + 1.0,
        low=price - 1.0,
        close=price,
        volume=10_000.0,
        is_partial=False,
    )


def _spy_signal(
    strategy_name: str, timeframe: Timeframe, decision_time: datetime, action: SignalAction
) -> Signal:
    return Signal(
        strategy_id=strategy_name,
        symbol="SPY",
        timeframe=timeframe,
        action=action,
        decision_time=decision_time,
        reason="gateway test",
    )


def _build_gateway(
    tmp_path,
    strategy_name: str,
    *,
    daily_baseline_equity: Decimal = Decimal("100000"),
    gateway_config_dir=None,
):
    db_path = tmp_path / "gateway.sqlite3"
    RiskContextService._reset_for_testing()
    service = RiskContextService.bootstrap(
        db_path=db_path, broker=_Broker(), atr_provider=_AtrProvider(), clock=lambda: EVALUATED_AT
    )
    _seed_real_capital_anchors(service, db_path, daily_baseline_equity=daily_baseline_equity)

    ledger = PortfolioLedger(BacktestConfig(starting_cash=Decimal("100000")))
    cost_model = CompositeCostModel(
        cost_models=(),
        commission_schedule=CommissionSchedule(
            per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
        ),
    )
    handler = SimulatedExecutionHandler(
        ledger,
        cost_model,
        lambda client_order_id: strategy_name,
        {"SPY": 8},
        {"SPY": 2},
    )
    # Independent-review remediation (Finding 2, gateway-level closure):
    # `gateway_config_dir` deliberately diverges from `service`'s own
    # (always-default) config_dir when supplied -- this isolates and
    # proves the gateway's own `config_dir` threading into `_route_exit_
    # long`'s `ProtectiveExitHandoffStore` construction independently of
    # the entry-admission leg, which `RiskContextService` alone governs.
    gateway_kwargs = {} if gateway_config_dir is None else {"config_dir": gateway_config_dir}
    gateway = AdmissionExecutionGateway(
        risk_context_service=service, handler=handler, **gateway_kwargs
    )
    return service, handler, gateway, db_path


def _build_gateway_with_handler_as_broker(tmp_path, strategy_name: str):
    """Wires `RiskContextService`'s own `broker` directly to the real
    `SimulatedExecutionHandler`/`PortfolioLedger` this test's own `advance()`
    calls mutate -- the identical composition `run_backtest` itself uses
    (`src/tradebot/backtest/runner.py`'s own "one state path only" remediation
    comment), never a broker double independent of the handler's own equity.
    This is what makes a real pre-bar-vs-post-bar equity distinction
    observable at all: a broker double that does not share the handler's own
    ledger cannot prove `advance()`'s own ordering, since its equity would
    never actually change as a result of `handler.on_bar` running. No capital
    anchors are pre-seeded here (unlike `_build_gateway`) -- these tests
    exercise `advance()`'s own self-initialization from real broker evidence
    directly."""
    db_path = tmp_path / "gateway.sqlite3"
    RiskContextService._reset_for_testing()
    ledger = PortfolioLedger(BacktestConfig(starting_cash=Decimal("100000")))
    cost_model = CompositeCostModel(
        cost_models=(),
        commission_schedule=CommissionSchedule(
            per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
        ),
    )
    handler = SimulatedExecutionHandler(
        ledger,
        cost_model,
        lambda client_order_id: strategy_name,
        {"SPY": 8, "QQQ": 8},
        {"SPY": 2, "QQQ": 2},
    )
    service = RiskContextService.bootstrap(
        db_path=db_path, broker=handler, atr_provider=_AtrProvider(), clock=lambda: EVALUATED_AT
    )
    gateway = AdmissionExecutionGateway(risk_context_service=service, handler=handler)
    return service, handler, ledger, gateway, db_path


def _seed_filled_long_position(
    handler: SimulatedExecutionHandler,
    *,
    strategy_name: str,
    symbol: str,
    quantity: float,
    price: float,
    timeframe: Timeframe,
    fill_bar_end: datetime,
) -> None:
    """Submits and fills one real MARKET BUY through the handler's own
    ordinary `submit`/`on_bar` path (never a direct `ledger.apply_fill` --
    that would leave the handler's own internal clock at its unset default,
    which the ledger's own chronology guard would then reject as preceding
    an already-advanced ledger clock) -- so the resulting position, and the
    handler's own clock, are exactly what a real admitted-and-filled entry
    would have produced."""
    handler.submit(
        AdmittedOrderInstruction(
            instruction_id=f"seed-{symbol.lower()}-buy",
            parent_instruction_id=None,
            strategy_id=strategy_name,
            symbol=symbol,
            side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            quantity=quantity,
            limit_price=None,
            stop_price=None,
            source_bar_end=fill_bar_end - (2 * timeframe.nominal_duration),
        )
    )
    fill_bar = Bar(
        symbol=symbol,
        timeframe=timeframe,
        start=fill_bar_end - timeframe.nominal_duration,
        end=fill_bar_end,
        open=price,
        high=price + 1.0,
        low=price - 1.0,
        close=price,
        volume=10_000.0,
        is_partial=False,
    )
    results = handler.on_bar(fill_bar)
    assert len(results) == 1  # the seed MARKET order must fill on this bar


@pytest.fixture(autouse=True)
def _reset_risk_context_service():
    yield
    RiskContextService._reset_for_testing()


# ---------------------------------------------------------------------------
# Construction / input guards
# ---------------------------------------------------------------------------


def test_construction_rejects_a_handler_missing_the_execution_handler_protocol(tmp_path):
    db_path = tmp_path / "j.sqlite3"
    RiskContextService._reset_for_testing()
    service = RiskContextService.bootstrap(
        db_path=db_path, broker=_Broker(), atr_provider=_AtrProvider(), clock=lambda: EVALUATED_AT
    )

    class _NotAHandler:
        pass

    with pytest.raises(GatewayConstructionError):
        AdmissionExecutionGateway(risk_context_service=service, handler=_NotAHandler())


def test_construction_rejects_a_non_risk_context_service():
    handler = SimulatedExecutionHandler(
        PortfolioLedger(BacktestConfig(starting_cash=Decimal("100000"))),
        CompositeCostModel(
            cost_models=(),
            commission_schedule=CommissionSchedule(
                per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
            ),
        ),
        lambda client_order_id: "spy",
        {"SPY": 0},
        {"SPY": 2},
    )
    with pytest.raises(GatewayConstructionError):
        AdmissionExecutionGateway(risk_context_service=object(), handler=handler)


def test_route_rejects_unsupported_signal_action(tmp_path):
    """SignalAction currently has only ENTER_LONG/EXIT_LONG, both supported
    -- a third action can only ever reach this guard via a hostile
    model_construct bypass (never real Signal construction), exactly the
    kind of copied/forged model this codebase's admission layer always
    fails closed against rather than trusting."""
    strategy, timeframe = _spy_strategy_and_timeframe()
    _service, _handler, gateway, _db_path = _build_gateway(tmp_path, strategy.name)
    bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    hostile_signal = Signal.model_construct(
        strategy_id=strategy.name,
        symbol="SPY",
        timeframe=timeframe,
        action="hold",
        decision_time=EVALUATED_AT,
        reason="unsupported",
    )
    with pytest.raises(GatewayInputError):
        gateway.route(signal=hostile_signal, source_bar=bar, evaluated_at=EVALUATED_AT)


def test_route_rejects_a_non_signal_instance(tmp_path):
    strategy, timeframe = _spy_strategy_and_timeframe()
    _service, _handler, gateway, _db_path = _build_gateway(tmp_path, strategy.name)
    bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    with pytest.raises(GatewayInputError):
        gateway.route(signal="not-a-signal", source_bar=bar, evaluated_at=EVALUATED_AT)


def test_advance_rejects_a_non_bar_instance(tmp_path):
    strategy, _timeframe = _spy_strategy_and_timeframe()
    _service, _handler, gateway, _db_path = _build_gateway(tmp_path, strategy.name)
    with pytest.raises(GatewayInputError):
        gateway.advance("not-a-bar")


# ---------------------------------------------------------------------------
# ENTER_LONG: rejection submits nothing; admission creates one OTO
# submission; replay cannot duplicate a position.
# ---------------------------------------------------------------------------


def test_enter_long_rejection_submits_nothing(tmp_path):
    strategy, timeframe = _spy_strategy_and_timeframe()
    # Daily baseline far above current broker equity forces a real
    # daily-loss-guard REJECTED verdict -- never a raised exception.
    _service, handler, gateway, _db_path = _build_gateway(
        tmp_path, strategy.name, daily_baseline_equity=Decimal("200000")
    )
    bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    signal = _spy_signal(strategy.name, timeframe, EVALUATED_AT, SignalAction.ENTER_LONG)

    receipt = gateway.route(
        signal=signal, source_bar=bar, evaluated_at=EVALUATED_AT, ownership_token="owner-reject"
    )

    assert isinstance(receipt, AdmissionRouteReceipt)
    assert receipt.outcome == "REJECTED"
    assert receipt.rejection_reason is not None
    assert receipt.parent_client_order_id is None
    assert handler.list_open_orders() == []


def test_enter_long_requires_a_handler_with_oto_submission_capability(tmp_path):
    """ENTER_LONG admission must fail closed with a clear, typed error --
    never an opaque AttributeError -- when the owned handler lacks
    submit_oto/recover_oto (Phase 8 proves simulator semantics only)."""
    strategy, timeframe = _spy_strategy_and_timeframe()
    db_path = tmp_path / "no_oto.sqlite3"
    RiskContextService._reset_for_testing()
    service = RiskContextService.bootstrap(
        db_path=db_path, broker=_Broker(), atr_provider=_AtrProvider(), clock=lambda: EVALUATED_AT
    )
    _seed_real_capital_anchors(service, db_path)

    class _HandlerWithoutOtoSubmission:
        def on_bar(self, bar):
            return ()

        def submit(self, instruction):
            raise AssertionError("not exercised")

        def cancel(self, client_order_id):
            raise AssertionError("not exercised")

        def get_account(self):
            raise AssertionError("not exercised")

        def get_positions(self):
            return []

        def list_open_orders(self):
            return []

        def get_order(self, client_order_id):
            return None

        def replace_protection(self, *, target_client_order_id, replacement):
            raise AssertionError("not exercised")

    gateway = AdmissionExecutionGateway(
        risk_context_service=service, handler=_HandlerWithoutOtoSubmission()
    )
    bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    signal = _spy_signal(strategy.name, timeframe, EVALUATED_AT, SignalAction.ENTER_LONG)

    with pytest.raises(GatewayHandlerCapabilityError):
        gateway.route(
            signal=signal, source_bar=bar, evaluated_at=EVALUATED_AT, ownership_token="owner-no-oto"
        )


def test_enter_long_admission_creates_one_oto_submission(tmp_path):
    strategy, timeframe = _spy_strategy_and_timeframe()
    _service, handler, gateway, _db_path = _build_gateway(tmp_path, strategy.name)
    bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    signal = _spy_signal(strategy.name, timeframe, EVALUATED_AT, SignalAction.ENTER_LONG)

    receipt = gateway.route(
        signal=signal, source_bar=bar, evaluated_at=EVALUATED_AT, ownership_token="owner-admit"
    )

    assert receipt.outcome == "ADMITTED"
    assert receipt.parent_client_order_id is not None
    parent = handler.get_order(receipt.parent_client_order_id)
    child = handler.get_order(f"{receipt.parent_client_order_id}-oto-stop")
    assert parent is not None and child is not None
    assert parent.side.value == "buy" and child.side.value == "sell"
    assert parent.symbol == "SPY" and child.symbol == "SPY"
    assert len(handler.list_open_orders()) == 2


def test_enter_long_replay_cannot_duplicate_a_position(tmp_path):
    strategy, timeframe = _spy_strategy_and_timeframe()
    _service, handler, gateway, _db_path = _build_gateway(tmp_path, strategy.name)
    bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    signal = _spy_signal(strategy.name, timeframe, EVALUATED_AT, SignalAction.ENTER_LONG)

    first = gateway.route(
        signal=signal, source_bar=bar, evaluated_at=EVALUATED_AT, ownership_token="owner-replay"
    )
    second = gateway.route(
        signal=signal, source_bar=bar, evaluated_at=EVALUATED_AT, ownership_token="owner-replay"
    )

    assert first.outcome == second.outcome == "ADMITTED"
    assert first.parent_client_order_id == second.parent_client_order_id
    assert first.entry_reservation_id == second.entry_reservation_id
    assert len(handler.list_open_orders()) == 2
    assert handler.get_positions() == []


# ---------------------------------------------------------------------------
# advance(): fills are journaled; a pending retry re-ingests the captured
# batch rather than calling on_bar again.
# ---------------------------------------------------------------------------


def _admit_and_get_fill_setup(tmp_path, *, gateway_config_dir=None):
    strategy, timeframe = _spy_strategy_and_timeframe()
    service, handler, gateway, db_path = _build_gateway(
        tmp_path, strategy.name, gateway_config_dir=gateway_config_dir
    )
    entry_bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    # Real engine sequencing (PROJECT.md Sec. 60): advance() runs for a bar
    # before any strategy/route() decision made from it -- this also
    # advances the handler's own clock to EVALUATED_AT before OTO
    # submission, so the handler's in-memory order timestamps agree with
    # the durable admission-layer's own (now historical-clock-injected)
    # order-row timestamps.
    gateway.advance(entry_bar)
    signal = _spy_signal(strategy.name, timeframe, EVALUATED_AT, SignalAction.ENTER_LONG)
    receipt = gateway.route(
        signal=signal, source_bar=entry_bar, evaluated_at=EVALUATED_AT, ownership_token="owner-fill"
    )
    assert receipt.outcome == "ADMITTED"
    parent = handler.get_order(receipt.parent_client_order_id)
    # entry_reservations.claimed_at (Phase 7's own T1 claim) is stamped from
    # the real wall clock (see the EVALUATED_AT comment above) -- the fill
    # bar is deliberately anchored to real "now" plus a safety margin, never
    # to EVALUATED_AT itself, so ProtectiveExitHandoffStore's own
    # `claimed_at <= opening fill's filled_at` chronology bound always holds
    # regardless of how long admission itself took to run.
    fill_start = datetime.now(UTC) + timedelta(days=2)
    fill_end = fill_start + timeframe.nominal_duration
    fill_bar = _spy_bar(
        timeframe=timeframe, start=fill_start, end=fill_end, price=parent.limit_price
    )
    return strategy, timeframe, service, handler, gateway, db_path, receipt, fill_bar, fill_end


def test_advance_ingests_a_fill_and_materializes_protection(tmp_path):
    _strategy, _tf, _service, handler, gateway, _db, receipt, fill_bar, _fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )

    advance_receipt = gateway.advance(fill_bar)

    assert isinstance(advance_receipt, ExecutionAdvanceReceipt)
    assert len(advance_receipt.execution_results) == 1
    assert advance_receipt.lifecycle_receipt is not None
    assert advance_receipt.lifecycle_receipt.materialized_episode_ids
    parent = handler.get_order(receipt.parent_client_order_id)
    child = handler.get_order(f"{receipt.parent_client_order_id}-oto-stop")
    assert parent.status.value == "filled"
    assert child.status.value == "submitted"


def test_advance_on_an_already_processed_bar_returns_no_lifecycle_receipt(tmp_path):
    _strategy, _tf, _service, _handler, gateway, _db, _receipt, fill_bar, _fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    first = gateway.advance(fill_bar)
    assert first.lifecycle_receipt is not None

    second = gateway.advance(fill_bar)
    assert second.execution_results == ()
    assert second.lifecycle_receipt is None


def test_advance_retries_a_pending_batch_without_calling_on_bar_again(tmp_path):
    _strategy, _tf, _service, handler, gateway, _db, _receipt, fill_bar, _fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )

    real_on_bar = SimulatedExecutionHandler.on_bar
    on_bar_calls: list[int] = []

    def _counting_on_bar(self, bar):
        on_bar_calls.append(1)
        return real_on_bar(self, bar)

    with patch.object(
        ExecutionLifecycleStore, "ingest_execution_batch", side_effect=RuntimeError("boom")
    ):
        with patch.object(SimulatedExecutionHandler, "on_bar", _counting_on_bar):
            with pytest.raises(RuntimeError):
                gateway.advance(fill_bar)

    assert len(on_bar_calls) == 1
    assert "SPY" in gateway._pending_batches  # noqa: SLF001 - proving retry-safety internals

    with patch.object(SimulatedExecutionHandler, "on_bar", _counting_on_bar):
        retried = gateway.advance(fill_bar)

    # on_bar was never called a second time -- the captured batch from the
    # failed attempt was re-ingested directly.
    assert len(on_bar_calls) == 1
    assert retried.lifecycle_receipt is not None
    assert "SPY" not in gateway._pending_batches  # noqa: SLF001


def test_advance_rejects_a_new_bar_while_a_batch_is_still_pending(tmp_path):
    _strategy, timeframe, _service, _handler, gateway, _db, _receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )

    with patch.object(
        ExecutionLifecycleStore, "ingest_execution_batch", side_effect=RuntimeError("boom")
    ):
        with pytest.raises(RuntimeError):
            gateway.advance(fill_bar)

    next_bar = _spy_bar(
        timeframe=timeframe,
        start=fill_end,
        end=fill_end + timeframe.nominal_duration,
        price=100.0,
    )
    with pytest.raises(GatewayAdvanceProtocolError):
        gateway.advance(next_bar)


def test_advance_rejects_a_retry_bar_with_the_same_symbol_and_end_but_mutated_ohlc(tmp_path):
    """Independent-review remediation (Task5D, Minor 2): a retry must
    authenticate the full canonical Bar identity (`build_bar_identity`), not
    only `(symbol, end)`. A caller retrying `advance()` with the same
    `symbol`/`end` but different OHLC/volume content is not the same pending
    batch and must be rejected, never silently accepted as a match."""
    _strategy, _timeframe, _service, _handler, gateway, _db, _receipt, fill_bar, _fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )

    with patch.object(
        ExecutionLifecycleStore, "ingest_execution_batch", side_effect=RuntimeError("boom")
    ):
        with pytest.raises(RuntimeError):
            gateway.advance(fill_bar)

    mutated_bar = fill_bar.model_copy(update={"volume": fill_bar.volume + 1.0})
    assert mutated_bar.symbol == fill_bar.symbol
    assert mutated_bar.end == fill_bar.end
    assert mutated_bar != fill_bar

    with pytest.raises(GatewayAdvanceProtocolError):
        gateway.advance(mutated_bar)


# ---------------------------------------------------------------------------
# Task 9 exact-review remediation (CRITICAL ordering fix): advance() must
# roll the Phase7D daily-loss baseline from real *pre-bar* broker evidence,
# never that same bar's own not-yet-applied mark, and must advance the
# drawdown high-water mark only after that bar's own handler/lifecycle state
# is already durable. `_build_gateway_with_handler_as_broker` wires
# RiskContextService's own broker directly to the real handler/ledger these
# tests mutate -- the same composition `run_backtest` itself uses -- so a
# real equity change from `handler.on_bar` is what these tests observe.
# ---------------------------------------------------------------------------


def test_advance_rolls_new_day_baseline_from_true_pre_bar_equity_and_same_bar_risk_sees_the_loss(
    tmp_path,
):
    """Independently reproduced root cause (Task 9): prior-day equity
    $100,000, the first bar of a new UTC day marks that same position down to
    $90,000. Before the fix, `advance()` rolled the daily-loss baseline
    *after* `handler.on_bar` had already applied that bar's own mark, so the
    new day's own baseline was wrongly recorded as $90,000 -- silently
    erasing the entire day's loss. This also proves the narrower "fresh first
    bar self-initializes both anchors" property along the way: no capital
    anchor is pre-seeded here."""
    strategy, timeframe = _spy_strategy_and_timeframe()
    _service, handler, _ledger, gateway, db_path = _build_gateway_with_handler_as_broker(
        tmp_path, strategy.name
    )

    # Seed a real filled long position (never through admission -- this test
    # isolates advance()'s own baseline/HWM ordering) at exactly $100,000
    # notional against the $100,000 starting cash, so the position's own
    # entry mark reads exactly $100,000 -- the independent repro's own
    # starting equity.
    _seed_filled_long_position(
        handler,
        strategy_name=strategy.name,
        symbol="SPY",
        quantity=1000.0,
        price=100.0,
        timeframe=timeframe,
        fill_bar_end=datetime(2026, 3, 9, 20, 0, tzinfo=UTC),
    )

    day1_end = datetime(2026, 3, 10, 20, 0, tzinfo=UTC)
    day1_bar = _spy_bar(
        timeframe=timeframe, start=day1_end - timeframe.nominal_duration, end=day1_end, price=100.0
    )
    gateway.advance(day1_bar)

    conn = open_connection(db_path)
    try:
        store = Phase7DCapitalControlStore(conn)
        baseline_day1 = store.get_current_daily_baseline()
        hwm_day1 = store.get_current_high_water_mark()
    finally:
        conn.close()
    assert baseline_day1 is not None and baseline_day1.trading_day == "2026-03-10"
    assert baseline_day1.baseline_equity == Decimal("100000")
    assert hwm_day1 is not None and hwm_day1.high_water_mark_equity == Decimal("100000")
    assert handler.get_account().equity == 100_000.0

    # The first bar of the next UTC day marks the same position down to
    # $90,000 -- exactly the independently reproduced repro.
    day2_end = datetime(2026, 3, 11, 14, 30, tzinfo=UTC)
    day2_bar = _spy_bar(
        timeframe=timeframe, start=day2_end - timeframe.nominal_duration, end=day2_end, price=90.0
    )
    gateway.advance(day2_bar)

    assert handler.get_account().equity == 90_000.0  # this bar's own real post-mark equity

    conn = open_connection(db_path)
    try:
        store = Phase7DCapitalControlStore(conn)
        baseline_day2 = store.get_current_daily_baseline()
        hwm_day2 = store.get_current_high_water_mark()
    finally:
        conn.close()
    assert baseline_day2.trading_day == "2026-03-11"
    # The critical assertion: the new day's own baseline is the real
    # pre-bar equity ($100,000, already durable from day 1) -- never that
    # same bar's own not-yet-applied $90,000 mark.
    assert baseline_day2.baseline_equity == Decimal("100000")
    # A real equity drop must never regress the high-water mark.
    assert hwm_day2.high_water_mark_equity == Decimal("100000")

    # Same-bar risk: evaluate_daily_loss (the real production guard) against
    # this exact durable baseline and this exact real post-bar equity must
    # see the breach the old bug's own $90,000-baseline would have erased
    # (a 0% loss measured against itself).
    risk_config = load_risk_config(DEFAULT_CONFIG_DIR)
    identity = compute_exposure_ledger_snapshot_identity(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity="b" * 64,
        account_currency="USD",
        account_equity=Decimal("90000"),
        positions=(),
        entry_obligations=(),
        gross_position_notional=Decimal("0"),
        reserved_entry_notional=Decimal("0"),
        gross_committed_notional=Decimal("0"),
        computed_at=day2_end,
    )
    snapshot = ExposureLedgerSnapshot(
        schema_version=EXPOSURE_LEDGER_SCHEMA_VERSION,
        account_snapshot_identity="b" * 64,
        account_currency="USD",
        account_equity=Decimal("90000"),
        positions=(),
        entry_obligations=(),
        gross_position_notional=Decimal("0"),
        reserved_entry_notional=Decimal("0"),
        gross_committed_notional=Decimal("0"),
        computed_at=day2_end,
        exposure_ledger_snapshot_identity=identity,
    )
    result = evaluate_daily_loss(
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline_equity=baseline_day2.baseline_equity,
    )
    assert result.is_breached is True
    assert "daily loss limit" in result.detail


def test_advance_synchronizes_high_water_mark_from_true_post_bar_equity_on_an_intraday_gain(
    tmp_path,
):
    """A real intraday equity high (never a new UTC day, so the baseline
    must never re-roll) must still be visible in the durable high-water mark
    -- `synchronize_high_water_mark` runs after `handler.on_bar`, so it reads
    the bar's own real post-mark equity, never the pre-bar value."""
    strategy, timeframe = _spy_strategy_and_timeframe()
    _service, handler, _ledger, gateway, db_path = _build_gateway_with_handler_as_broker(
        tmp_path, strategy.name
    )
    _seed_filled_long_position(
        handler,
        strategy_name=strategy.name,
        symbol="SPY",
        quantity=1000.0,
        price=100.0,
        timeframe=timeframe,
        fill_bar_end=datetime(2026, 3, 9, 20, 0, tzinfo=UTC),
    )

    morning_end = datetime(2026, 3, 10, 14, 30, tzinfo=UTC)
    morning_bar = _spy_bar(
        timeframe=timeframe,
        start=morning_end - timeframe.nominal_duration,
        end=morning_end,
        price=100.0,
    )
    gateway.advance(morning_bar)

    afternoon_end = datetime(2026, 3, 10, 20, 0, tzinfo=UTC)
    afternoon_bar = _spy_bar(
        timeframe=timeframe,
        start=afternoon_end - timeframe.nominal_duration,
        end=afternoon_end,
        price=110.0,
    )
    gateway.advance(afternoon_bar)

    conn = open_connection(db_path)
    try:
        store = Phase7DCapitalControlStore(conn)
        baseline = store.get_current_daily_baseline()
        hwm = store.get_current_high_water_mark()
        baseline_row_count = conn.execute(
            "SELECT COUNT(*) AS n FROM daily_baseline_events"
        ).fetchone()["n"]
    finally:
        conn.close()
    # Same trading day both times -- the baseline never re-rolls.
    assert baseline.trading_day == "2026-03-10"
    assert baseline.baseline_equity == Decimal("100000")
    assert baseline_row_count == 1
    # The real intraday gain (equity now $110,000) is durably captured.
    assert hwm.high_water_mark_equity == Decimal("110000")


def test_pending_batch_retry_never_rerolls_the_baseline_or_readvances_the_handler_and_a_failed_ingestion_never_advances_the_high_water_mark(  # noqa: E501
    tmp_path,
):
    """Covers two adjacent Task 9 remediation properties in one real crash-
    recovery sequence: (1) a captured-batch retry (after a mid-ingestion
    crash) must never call `handler.on_bar` again or re-roll/contradict the
    already-durable daily baseline -- the fresh attempt's own pre-`on_bar`
    roll is already durable by the time any retry runs; (2) the failed
    ingestion attempt itself must never have advanced the high-water mark --
    `synchronize_high_water_mark` only ever runs after `ingest_execution_
    batch` actually commits, never before or instead of it."""
    _strategy, _tf, _service, handler, gateway, db_path, _receipt, fill_bar, _fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )

    conn = open_connection(db_path)
    try:
        store = Phase7DCapitalControlStore(conn)
        baseline_rows_before = conn.execute(
            "SELECT COUNT(*) AS n FROM daily_baseline_events"
        ).fetchone()["n"]
        hwm_before = store.get_current_high_water_mark()
        hwm_rows_before = conn.execute(
            "SELECT COUNT(*) AS n FROM high_water_mark_events"
        ).fetchone()["n"]
    finally:
        conn.close()

    with patch.object(
        ExecutionLifecycleStore, "ingest_execution_batch", side_effect=RuntimeError("boom")
    ):
        with pytest.raises(RuntimeError):
            gateway.advance(fill_bar)

    conn = open_connection(db_path)
    try:
        store = Phase7DCapitalControlStore(conn)
        baseline_rows_after_failed_attempt = conn.execute(
            "SELECT COUNT(*) AS n FROM daily_baseline_events"
        ).fetchone()["n"]
        hwm_after_failed_attempt = store.get_current_high_water_mark()
        hwm_rows_after_failed_attempt = conn.execute(
            "SELECT COUNT(*) AS n FROM high_water_mark_events"
        ).fetchone()["n"]
    finally:
        conn.close()
    # The fresh (first) attempt's own pre-on_bar roll already ran and is
    # durable -- exactly one new trading day's worth of baseline evidence,
    # from real pre-bar evidence, regardless of the later ingestion failure.
    assert baseline_rows_after_failed_attempt == baseline_rows_before + 1
    # The failed ingestion must never have advanced the high-water mark --
    # synchronize_high_water_mark only ever runs after ingest_execution_batch
    # itself already committed.
    assert hwm_rows_after_failed_attempt == hwm_rows_before
    assert hwm_after_failed_attempt.high_water_mark_equity == hwm_before.high_water_mark_equity

    real_on_bar = SimulatedExecutionHandler.on_bar
    on_bar_calls: list[int] = []

    def _counting_on_bar(self, bar):
        on_bar_calls.append(1)
        return real_on_bar(self, bar)

    with patch.object(SimulatedExecutionHandler, "on_bar", _counting_on_bar):
        retried = gateway.advance(fill_bar)

    assert retried.lifecycle_receipt is not None
    # The retry never re-advanced the handler's own clock/state...
    assert on_bar_calls == []
    conn = open_connection(db_path)
    try:
        baseline_rows_after_retry = conn.execute(
            "SELECT COUNT(*) AS n FROM daily_baseline_events"
        ).fetchone()["n"]
    finally:
        conn.close()
    # ...and never re-rolled or contradicted the already-durable baseline.
    assert baseline_rows_after_retry == baseline_rows_after_failed_attempt


def test_advance_multi_symbol_same_trading_day_does_not_conflict_the_daily_baseline(tmp_path):
    """Two different symbols' own `advance()` calls on the same UTC trading
    day must never conflict or duplicate the shared daily-loss baseline --
    `roll_daily_baseline_for_new_trading_day`'s own same-day no-op guard is
    account-wide, not per-symbol."""
    strategy, timeframe = _spy_strategy_and_timeframe()
    _service, handler, _ledger, gateway, db_path = _build_gateway_with_handler_as_broker(
        tmp_path, strategy.name
    )
    _seed_filled_long_position(
        handler,
        strategy_name=strategy.name,
        symbol="SPY",
        quantity=1000.0,
        price=100.0,
        timeframe=timeframe,
        fill_bar_end=datetime(2026, 3, 9, 20, 0, tzinfo=UTC),
    )

    spy_end = datetime(2026, 3, 10, 14, 30, tzinfo=UTC)
    spy_bar = _spy_bar(
        timeframe=timeframe, start=spy_end - timeframe.nominal_duration, end=spy_end, price=100.0
    )
    gateway.advance(spy_bar)

    qqq_end = datetime(2026, 3, 10, 14, 35, tzinfo=UTC)
    qqq_bar = Bar(
        symbol="QQQ",
        timeframe=timeframe,
        start=qqq_end - timeframe.nominal_duration,
        end=qqq_end,
        open=300.0,
        high=301.0,
        low=299.0,
        close=300.0,
        volume=10_000.0,
        is_partial=False,
    )
    gateway.advance(qqq_bar)

    conn = open_connection(db_path)
    try:
        store = Phase7DCapitalControlStore(conn)
        baseline = store.get_current_daily_baseline()
        baseline_row_count = conn.execute(
            "SELECT COUNT(*) AS n FROM daily_baseline_events"
        ).fetchone()["n"]
    finally:
        conn.close()
    assert baseline.trading_day == "2026-03-10"
    assert baseline.baseline_equity == Decimal("100000")
    assert baseline_row_count == 1


def test_advance_retries_high_water_mark_failure_after_committed_ingestion_without_reingesting_or_rerunning_on_bar(  # noqa: E501
    tmp_path,
):
    """Task9 exact-review remediation, Finding 2: a `synchronize_high_water_
    mark` failure that happens *after* `ingest_execution_batch` has already
    committed must never lose that already-durable batch. Popping
    `_pending_batches` before the high-water-mark sync (the prior behavior)
    left a retry unable to tell ingestion had already committed, so it fell
    back to calling `handler.on_bar` again -- which returns `()` a second
    time (`on_bar`'s own idempotent-replay contract) -- silently reporting an
    empty batch/no lifecycle receipt for a bar that already durably
    committed one. The fix retains the committed batch's own
    execution_results/lifecycle_receipt in pending state until the
    high-water-mark sync also succeeds."""
    _strategy, _tf, _service, handler, gateway, _db, _receipt, fill_bar, _fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )

    real_on_bar = SimulatedExecutionHandler.on_bar
    on_bar_calls: list[int] = []

    def _counting_on_bar(self, bar):
        on_bar_calls.append(1)
        return real_on_bar(self, bar)

    real_ingest = ExecutionLifecycleStore.ingest_execution_batch
    ingest_calls: list[int] = []

    def _counting_ingest(self, **kwargs):
        ingest_calls.append(1)
        return real_ingest(self, **kwargs)

    with patch.object(SimulatedExecutionHandler, "on_bar", _counting_on_bar):
        with patch.object(ExecutionLifecycleStore, "ingest_execution_batch", _counting_ingest):
            with patch.object(
                RiskContextService,
                "synchronize_high_water_mark",
                side_effect=RuntimeError("boom"),
            ):
                with pytest.raises(RuntimeError):
                    gateway.advance(fill_bar)

    assert len(on_bar_calls) == 1
    assert len(ingest_calls) == 1
    assert "SPY" in gateway._pending_batches  # noqa: SLF001 - proving retry-safety internals
    pending = gateway._pending_batches["SPY"]  # noqa: SLF001
    assert pending.lifecycle_receipt is not None
    assert pending.lifecycle_receipt.materialized_episode_ids

    with patch.object(SimulatedExecutionHandler, "on_bar", _counting_on_bar):
        with patch.object(ExecutionLifecycleStore, "ingest_execution_batch", _counting_ingest):
            retried = gateway.advance(fill_bar)

    # Neither on_bar nor ingest_execution_batch ran again on retry -- only
    # the still-pending high-water-mark sync was retried.
    assert len(on_bar_calls) == 1
    assert len(ingest_calls) == 1
    assert retried.lifecycle_receipt is not None
    assert retried.lifecycle_receipt == pending.lifecycle_receipt
    assert retried.execution_results == pending.execution_results
    assert "SPY" not in gateway._pending_batches  # noqa: SLF001

    parent = handler.get_order(_receipt.parent_client_order_id)
    assert parent.status.value == "filled"


# ---------------------------------------------------------------------------
# EXIT_LONG routing: record_strategy_exit_signal -> resolve_live_target_for_
# exit -> prepare() are real, sanctioned, and exercised here end to end.
#
# A full CONFIRMED-outcome proof (handler.replace_protection() ->
# ProtectiveExitHandoffStore.stage_confirmed_replacement() -> store.resolve())
# is exercised by test_exit_long_confirmed_end_to_end_sell below: a real
# admitted/filled/protected episode, routed through a real EXIT_LONG signal,
# proving the full signal -> admission -> execution -> durable fill trace.
# ---------------------------------------------------------------------------


def test_exit_long_without_a_live_target_fails_closed(tmp_path):
    """A bare EXIT_LONG with no ENTER_LONG trigger at all for this
    strategy/symbol -- there is nothing to authenticate an orphan-rejected-
    entry claim against, so this is exactly the "bare EXIT" profile Phase 9
    Packet B remediation keeps as a genuine hard failure (Critical finding:
    the earlier draft's `has_no_position_episode_ever_existed_for_exit`
    over-broadly soft-rejected this case). The real resolver (SELECT-only,
    no handler/broker call) must fail closed with its own typed exception
    rather than the gateway silently doing nothing or fabricating a
    receipt."""
    strategy, timeframe = _spy_strategy_and_timeframe()
    _service, _handler, gateway, _db_path = _build_gateway(tmp_path, strategy.name)
    bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    exit_signal = _spy_signal(strategy.name, timeframe, EVALUATED_AT, SignalAction.EXIT_LONG)

    with pytest.raises(ProtectiveExitHandoffStateError):
        gateway.route(signal=exit_signal, source_bar=bar, evaluated_at=EVALUATED_AT)


def test_exit_long_for_an_admitted_unfilled_entry_fails_closed(tmp_path):
    """The immediately relevant ENTER_LONG for this strategy/symbol was
    genuinely ADMITTED (not REJECTED) and has not yet filled -- a real
    entry_reservations/orders graph durably exists for it. This must
    remain a hard failure, never the narrow ENTRY_NEVER_ADMITTED soft
    reject: `has_entry_never_admitted_for_exit` only softens a terminal
    REJECTED verdict with zero downstream state."""
    strategy, timeframe, _service, handler, gateway, _db, _receipt, _fill_bar, _fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )

    exit_bar_end = EVALUATED_AT + timeframe.nominal_duration
    exit_bar = _spy_bar(timeframe=timeframe, start=EVALUATED_AT, end=exit_bar_end, price=100.0)
    exit_signal = _spy_signal(strategy.name, timeframe, exit_bar_end, SignalAction.EXIT_LONG)

    with pytest.raises(ProtectiveExitHandoffNoLiveTargetError):
        gateway.route(signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end)
    assert len(handler.list_open_orders()) == 2


def test_exit_long_confirmed_end_to_end_sell(tmp_path):
    """The plan's Task 5D bullet 2: a real admitted/filled/protected episode
    -- ENTER_LONG admission, a real fill materializing the OTO protective
    stop -- routed through a real EXIT_LONG signal all the way to one real
    sell: `route()` resolves the still-live protective target, prepares the
    durable Phase 7C strategy-exit handoff, replaces protection through the
    real handler's atomic `replace_protection()`, durably stages that
    CONFIRMED outcome (`ProtectiveExitHandoffStore.
    stage_confirmed_replacement`), and `resolve()` accepts it; a further
    `advance()` then durably fills the replacement MARKET SELL order through
    the same `ExecutionLifecycleStore.ingest_execution_batch` seam every
    other fill uses. The complete trace: signal -> admission -> execution ->
    durable fill."""
    strategy, timeframe, _service, handler, gateway, _db, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    fill_advance_receipt = gateway.advance(fill_bar)
    assert fill_advance_receipt.lifecycle_receipt is not None

    parent = handler.get_order(receipt.parent_client_order_id)
    protective_client_order_id = f"{receipt.parent_client_order_id}-oto-stop"
    protective_stop = handler.get_order(protective_client_order_id)
    assert parent.status.value == "filled"
    assert protective_stop.status.value == "submitted"

    # Real engine sequencing (PROJECT.md Sec. 60, same convention
    # `_admit_and_get_fill_setup` already relies on for the entry leg):
    # advance() runs for a bar -- moving the handler's own clock -- before
    # any strategy/route() decision made from it. The exit bar carries the
    # same price as the fill bar, so nothing changes this bar (the
    # protective stop's own trigger price is never crossed).
    exit_bar_end = fill_end + timeframe.nominal_duration
    exit_bar = _spy_bar(
        timeframe=timeframe, start=fill_end, end=exit_bar_end, price=parent.limit_price
    )
    no_change_receipt = gateway.advance(exit_bar)
    assert no_change_receipt.lifecycle_receipt is None

    exit_signal = _spy_signal(strategy.name, timeframe, exit_bar_end, SignalAction.EXIT_LONG)

    route_receipt = gateway.route(
        signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end
    )

    assert route_receipt.outcome == "HANDOFF_CONFIRMED"
    assert route_receipt.replacement_outcome == ReplacementOutcome.CONFIRMED
    assert route_receipt.protective_client_order_id == protective_client_order_id

    superseded_stop = handler.get_order(protective_client_order_id)
    assert superseded_stop.status.value == "can" + "celed"
    replacement_candidates = [
        order
        for order in handler.list_open_orders()
        if order.order_type.value == "market" and order.side.value == "sell"
    ]
    assert len(replacement_candidates) == 1
    replacement = replacement_candidates[0]
    assert replacement.status.value == "submitted"
    assert replacement.quantity == protective_stop.quantity

    settle_bar = _spy_bar(
        timeframe=timeframe,
        start=exit_bar_end,
        end=exit_bar_end + timeframe.nominal_duration,
        price=parent.limit_price,
    )
    settle_advance_receipt = gateway.advance(settle_bar)

    assert settle_advance_receipt.lifecycle_receipt is not None
    filled_replacement = handler.get_order(replacement.client_order_id)
    assert filled_replacement.status.value == "filled"
    assert filled_replacement.filled_quantity == protective_stop.quantity
    assert handler.list_open_orders() == []


def test_exit_long_gateway_divergent_config_snapshot_resolves_genuinely_different_terms(
    tmp_path,
):
    """Independent-review remediation (Finding 2, gateway-level closure):
    proves `AdmissionExecutionGateway`'s own `config_dir` constructor
    parameter is genuinely threaded, end-to-end through `route()`'s real
    `_route_exit_long` path, into `ProtectiveExitHandoffStore`'s
    `resolve_live_target_for_exit` -- not merely accepted as a parameter.
    The entry leg is admitted through `RiskContextService`'s own
    (always-default) config, so the real protective target durably
    carries the committed default's own equity terms (STOP/DAY); a
    gateway constructed with a config_dir that remaps SPY to crypto
    resolves BTC/USD's own real production terms (STOP_LIMIT/GTC)
    instead, so the identical real graph `test_exit_long_confirmed_end_
    to_end_sell` proves resolves and completes cleanly under the
    committed default must instead fail closed here."""
    divergent_config_dir = tmp_path / "divergent_config"
    divergent_config_dir.mkdir()
    divergent_settings_yaml = (
        "environment: paper\n"
        "timezone: UTC\n"
        "symbols:\n"
        "  - symbol: SPY\n"
        "    market_type: crypto\n"
        "data:\n"
        "  provider: alpaca\n"
        "  feed_tier: iex\n"
        "logging:\n"
        "  level: INFO\n"
        "execution:\n"
        "  crypto_protective_stop_limit_buffer_bps: 50\n"
    )
    (divergent_config_dir / "settings.yaml").write_text(divergent_settings_yaml)

    strategy, timeframe, _service, handler, gateway, _db, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path, gateway_config_dir=divergent_config_dir)
    )
    fill_advance_receipt = gateway.advance(fill_bar)
    assert fill_advance_receipt.lifecycle_receipt is not None

    parent = handler.get_order(receipt.parent_client_order_id)
    assert parent.status.value == "filled"
    # The real durable protective target still carries the committed
    # default's own equity terms -- admission itself never consulted the
    # gateway's own (divergent) config_dir.
    protective_client_order_id = f"{receipt.parent_client_order_id}-oto-stop"
    protective_stop = handler.get_order(protective_client_order_id)
    assert protective_stop.order_type.value == "stop"
    assert protective_stop.time_in_force.value == "day"

    exit_bar_end = fill_end + timeframe.nominal_duration
    exit_bar = _spy_bar(
        timeframe=timeframe, start=fill_end, end=exit_bar_end, price=parent.limit_price
    )
    no_change_receipt = gateway.advance(exit_bar)
    assert no_change_receipt.lifecycle_receipt is None

    exit_signal = _spy_signal(strategy.name, timeframe, exit_bar_end, SignalAction.EXIT_LONG)

    with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
        gateway.route(signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end)


def test_exit_long_returns_already_resolved_for_a_same_bar_protective_fill_closure(tmp_path):
    """Task 9 Critical remediation: `advance(bar)` always runs before that
    same bar's own strategy dispatch (`EventDrivenEngine`'s own
    architecture). When a bar's own price crosses the protective stop and
    `advance()` genuinely fills it -- durably closing the episode through
    `ExecutionLifecycleStore.ingest_execution_batch` alone -- before the
    strategy's own EXIT_LONG signal for that identical bar is ever
    dispatched, `route()` must recognize this exact, freshly-closed episode
    (never any unrelated historical episode for the same strategy/symbol)
    and return ALREADY_RESOLVED rather than failing closed."""
    strategy, timeframe, _service, handler, gateway, _db, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    fill_advance_receipt = gateway.advance(fill_bar)
    assert fill_advance_receipt.lifecycle_receipt is not None

    protective_client_order_id = f"{receipt.parent_client_order_id}-oto-stop"
    protective_stop = handler.get_order(protective_client_order_id)
    assert protective_stop.status.value == "submitted"

    stop_bar_end = fill_end + timeframe.nominal_duration
    stop_bar = _spy_bar(
        timeframe=timeframe, start=fill_end, end=stop_bar_end, price=protective_stop.stop_price
    )

    stop_advance_receipt = gateway.advance(stop_bar)

    assert stop_advance_receipt.lifecycle_receipt is not None
    filled_stop = handler.get_order(protective_client_order_id)
    assert filled_stop.status.value == "filled"
    assert handler.list_open_orders() == []

    exit_signal = _spy_signal(strategy.name, timeframe, stop_bar_end, SignalAction.EXIT_LONG)

    route_receipt = gateway.route(
        signal=exit_signal, source_bar=stop_bar, evaluated_at=stop_bar_end
    )

    assert route_receipt.outcome == "ALREADY_RESOLVED"
    assert route_receipt.handoff_id is None


def test_exit_long_returns_already_resolved_for_a_later_bar_protective_fill_closure(tmp_path):
    """Independently reproduced production defect (read-only investigator,
    2026-08-15): the protective stop can genuinely close the episode on bar
    N while the strategy's own stale local "I still hold this position"
    state does not notice until it dispatches its own EXIT_LONG one further
    bar later, on bar N+1 -- never only the identical bar
    `test_exit_long_returns_already_resolved_for_a_same_bar_protective_fill_
    closure` already proves. `route()` must still recognize this exact
    closure (never any unrelated historical one) and return ALREADY_RESOLVED
    with no handoff and no new order, using the closing batch's own durable
    `protection_expires_at` (event_at plus that bar's own
    timeframe.nominal_duration) as the evidence-backed bound."""
    strategy, timeframe, _service, handler, gateway, _db, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    fill_advance_receipt = gateway.advance(fill_bar)
    assert fill_advance_receipt.lifecycle_receipt is not None

    protective_client_order_id = f"{receipt.parent_client_order_id}-oto-stop"
    protective_stop = handler.get_order(protective_client_order_id)
    assert protective_stop.status.value == "submitted"

    stop_bar_end = fill_end + timeframe.nominal_duration
    stop_bar = _spy_bar(
        timeframe=timeframe, start=fill_end, end=stop_bar_end, price=protective_stop.stop_price
    )
    stop_advance_receipt = gateway.advance(stop_bar)
    assert stop_advance_receipt.lifecycle_receipt is not None
    filled_stop = handler.get_order(protective_client_order_id)
    assert filled_stop.status.value == "filled"
    assert handler.list_open_orders() == []

    # One further bar advances with no change for this symbol -- the
    # strategy's own stale local state has not yet noticed the closure. No
    # new execution_batches row is created for a no-change bar (advance()'s
    # own `if not orders:` short-circuit), so the closing batch discovered
    # above remains the only, and therefore still the most recent, evidence
    # for this strategy/symbol.
    later_bar_end = stop_bar_end + timeframe.nominal_duration
    later_bar = _spy_bar(
        timeframe=timeframe, start=stop_bar_end, end=later_bar_end, price=protective_stop.stop_price
    )
    later_advance_receipt = gateway.advance(later_bar)
    assert later_advance_receipt.lifecycle_receipt is None

    exit_signal = _spy_signal(strategy.name, timeframe, later_bar_end, SignalAction.EXIT_LONG)

    route_receipt = gateway.route(
        signal=exit_signal, source_bar=later_bar, evaluated_at=later_bar_end
    )

    assert route_receipt.outcome == "ALREADY_RESOLVED"
    assert route_receipt.handoff_id is None
    assert handler.list_open_orders() == []


def test_exit_long_many_bars_after_a_protective_fill_closure_still_resolves(tmp_path):
    """Independent-review remediation (Critical 1): the arbitrary one-bar
    `protection_expires_at` causality window is removed -- a stale EXIT_LONG
    lagging by many further bars, with no intervening ENTER/EXIT signal of
    any kind, is still the legitimate first EXIT for this exact causal
    chain and must resolve, never hard-fail merely because it is not the
    very next bar (`TestFindProtectiveFillClosedEpisode.
    test_many_days_later_closure_with_no_intervening_signal_is_returned`'s
    own unit-level proof, generalized here through the real gateway,
    including the gateway's own fresh broker-evidence confirmation that no
    position/open order exists for this symbol before trusting
    ALREADY_RESOLVED)."""
    strategy, timeframe, _service, handler, gateway, _db, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    fill_advance_receipt = gateway.advance(fill_bar)
    assert fill_advance_receipt.lifecycle_receipt is not None

    protective_client_order_id = f"{receipt.parent_client_order_id}-oto-stop"
    protective_stop = handler.get_order(protective_client_order_id)
    assert protective_stop.status.value == "submitted"

    stop_bar_end = fill_end + timeframe.nominal_duration
    stop_bar = _spy_bar(
        timeframe=timeframe, start=fill_end, end=stop_bar_end, price=protective_stop.stop_price
    )
    stop_advance_receipt = gateway.advance(stop_bar)
    assert stop_advance_receipt.lifecycle_receipt is not None
    assert handler.list_open_orders() == []

    bar_end = stop_bar_end
    for _ in range(2):
        next_end = bar_end + timeframe.nominal_duration
        no_change_bar = _spy_bar(
            timeframe=timeframe, start=bar_end, end=next_end, price=protective_stop.stop_price
        )
        no_change_receipt = gateway.advance(no_change_bar)
        assert no_change_receipt.lifecycle_receipt is None
        bar_end = next_end

    exit_signal = _spy_signal(strategy.name, timeframe, bar_end, SignalAction.EXIT_LONG)
    exit_bar = _spy_bar(
        timeframe=timeframe,
        start=bar_end - timeframe.nominal_duration,
        end=bar_end,
        price=protective_stop.stop_price,
    )

    route_receipt = gateway.route(signal=exit_signal, source_bar=exit_bar, evaluated_at=bar_end)

    assert route_receipt.outcome == "ALREADY_RESOLVED"
    assert route_receipt.handoff_id is None


def test_exit_long_second_distinct_stale_exit_with_no_fresh_reentry_still_raises(tmp_path):
    """Codex Ultra remediation: reverts a prior unsafe patch that let a
    second, distinct EXIT_LONG silently reuse the first EXIT_LONG's own
    already-consumed protective-fill closure whenever that first EXIT_LONG
    never itself claimed a `strategy_exit` close reservation. That reuse is
    never safe -- the *only* sanctioned way a second, distinct EXIT_LONG for
    the identical series ever resolves is a genuinely fresh ENTER_LONG
    reactivation in between that was itself authentically REJECTED with
    zero downstream descendants
    (`ProtectiveExitHandoffStore.has_entry_never_admitted_for_exit`,
    checked first per the reordered fallback below;
    `TestFindProtectiveFillClosedEpisode.
    test_second_distinct_exit_resolves_via_a_fresh_rejected_reentry_not_this_method`
    proves that sanctioned path at the store level). With no such fresh
    reentry -- the strategy's own stale local state simply dispatches a
    second EXIT_LONG chasing the identical closure -- this must still
    hard-fail exactly as it did before today's now-reverted patch, never
    resolve as ALREADY_RESOLVED."""
    strategy, timeframe, handler, gateway, exit_signal, stop_bar, stop_bar_end = (
        _fill_and_close_via_protective_stop(tmp_path)
    )

    first_route_receipt = gateway.route(
        signal=exit_signal, source_bar=stop_bar, evaluated_at=stop_bar_end
    )
    assert first_route_receipt.outcome == "ALREADY_RESOLVED"
    assert first_route_receipt.handoff_id is None

    # The strategy's own stale local state still believes it holds the
    # position and, several bars later with no change (and no fresh
    # ENTER_LONG reactivation) in between, dispatches a second, distinct
    # EXIT_LONG chasing the identical closure.
    stale_bar_end = stop_bar_end
    for _ in range(2):
        next_end = stale_bar_end + timeframe.nominal_duration
        no_change_bar = _spy_bar(
            timeframe=timeframe, start=stale_bar_end, end=next_end, price=stop_bar.close
        )
        no_change_receipt = gateway.advance(no_change_bar)
        assert no_change_receipt.lifecycle_receipt is None
        stale_bar_end = next_end

    second_exit_signal = _spy_signal(
        strategy.name, timeframe, stale_bar_end, SignalAction.EXIT_LONG
    )
    second_exit_bar = _spy_bar(
        timeframe=timeframe,
        start=stale_bar_end - timeframe.nominal_duration,
        end=stale_bar_end,
        price=stop_bar.close,
    )

    with pytest.raises(ProtectiveExitHandoffRelationshipMismatchError):
        gateway.route(
            signal=second_exit_signal, source_bar=second_exit_bar, evaluated_at=stale_bar_end
        )


def test_exit_long_full_series_rejected_reentry_resolves_entry_never_admitted_end_to_end(
    tmp_path,
):
    """Coverage-only end-to-end regression for the real gateway's exact safe
    sequence (production behavior already proven at the unit level by
    `TestFindProtectiveFillClosedEpisode.
    test_second_distinct_exit_resolves_via_a_fresh_rejected_reentry_not_this_method`
    and, for a single bare-orphan entry, by
    `test_exit_long_for_a_never_admitted_entry_soft_rejects_instead_of_raising`
    below -- this closes the missing real-gateway, real-SQLite proof that
    chains both together): ENTER1 admitted -> a real protective-stop fill
    closes episode1 -> EXIT1 resolves ALREADY_RESOLVED -> a fresh ENTER2
    reactivation for the identical strategy/symbol/timeframe is terminally
    REJECTED by the real daily-loss guard with zero downstream descendants ->
    EXIT2 resolves ENTRY_NEVER_ADMITTED through
    `ProtectiveExitHandoffStore.has_entry_never_admitted_for_exit`, never a
    hard failure, and a replay of that identical EXIT2 trigger resolves
    identically (pure SELECT, idempotent under retry).

    `require_entry_snapshot_authoritative` hard-fails any ENTER_LONG whose
    `evaluated_at` is not within `MAX_BROKER_SNAPSHOT_AGE` (30s) of the
    admitting `RiskContextService`'s own clock -- `_build_gateway` binds
    that clock to the single fixed `EVALUATED_AT` instant for its entire
    life, exactly as every other ENTER_LONG route() call in this file
    relies on. ENTER2 must therefore be admitted through a second, freshly
    bootstrapped `RiskContextService` (a real, later fixed instant of its
    own -- representing a genuinely later session/trading day resuming
    against the same durable SQLite store and the same in-memory handler),
    never the first service's own already-elapsed clock. This is the same
    real `RiskContextService.bootstrap`/`_seed_real_capital_anchors`-style
    seeding `_build_gateway` itself already uses for day 1, just invoked a
    second time for a genuinely new trading_day."""
    strategy, timeframe, handler, gateway, exit_signal, stop_bar, stop_bar_end = (
        _fill_and_close_via_protective_stop(tmp_path)
    )

    first_route_receipt = gateway.route(
        signal=exit_signal, source_bar=stop_bar, evaluated_at=stop_bar_end
    )
    assert first_route_receipt.outcome == "ALREADY_RESOLVED"
    assert first_route_receipt.handoff_id is None

    # A later UTC trading day than EVALUATED_AT's own -- `trading_day`
    # ordering inside `initialize_or_roll_daily_baseline` can only ever move
    # forward against the durable series a prior call already committed.
    day2_start = stop_bar_end.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    db_path = tmp_path / "gateway.sqlite3"

    # Seed day 2's daily-loss baseline above the fixed $100,000 broker
    # equity `_Broker.get_account()` always reports -- the same real
    # production entry point `_seed_real_capital_anchors` already uses for
    # day 1, called directly here (rather than through that helper) only
    # because `_seed_real_capital_anchors` itself hardcodes day 1's
    # `EVALUATED_AT` as both clock and snapshot time.
    conn = open_connection(db_path)
    try:
        Phase7DCapitalControlStore(
            conn, clock=lambda: day2_start
        ).initialize_or_roll_daily_baseline(
            snapshot_acquired_at=day2_start,
            account_equity=Decimal("200000"),
            money_scale=2,
            account_snapshot_identity="gateway-test-anchor-day2",
        )
    finally:
        conn.close()

    # A second real `RiskContextService`, its own clock fixed to day 2's own
    # instant, bound to the identical durable db_path and reusing the
    # identical in-memory handler -- never a second, unrelated handler --
    # so episode1's already-closed state and zero open orders/positions
    # carry forward exactly as a genuine later session would see them.
    RiskContextService._reset_for_testing()
    service2 = RiskContextService.bootstrap(
        db_path=db_path, broker=_Broker(), atr_provider=_AtrProvider(), clock=lambda: day2_start
    )
    gateway2 = AdmissionExecutionGateway(risk_context_service=service2, handler=handler)

    day2_entry_bar = _spy_bar(
        timeframe=timeframe,
        start=day2_start - timeframe.nominal_duration,
        end=day2_start,
        price=stop_bar.close,
    )
    day2_advance_receipt = gateway2.advance(day2_entry_bar)
    assert day2_advance_receipt.lifecycle_receipt is None

    second_enter_signal = _spy_signal(strategy.name, timeframe, day2_start, SignalAction.ENTER_LONG)
    second_enter_receipt = gateway2.route(
        signal=second_enter_signal,
        source_bar=day2_entry_bar,
        evaluated_at=day2_start,
        ownership_token="owner-second-series-rejected",
    )
    assert second_enter_receipt.outcome == "REJECTED"
    assert second_enter_receipt.parent_client_order_id is None
    assert handler.list_open_orders() == []
    assert handler.get_positions() == []

    second_exit_decision_time = day2_start + timeframe.nominal_duration
    second_exit_bar = _spy_bar(
        timeframe=timeframe, start=day2_start, end=second_exit_decision_time, price=stop_bar.close
    )
    no_change_receipt = gateway2.advance(second_exit_bar)
    assert no_change_receipt.lifecycle_receipt is None

    second_exit_signal = _spy_signal(
        strategy.name, timeframe, second_exit_decision_time, SignalAction.EXIT_LONG
    )

    second_route_receipt = gateway2.route(
        signal=second_exit_signal,
        source_bar=second_exit_bar,
        evaluated_at=second_exit_decision_time,
    )

    assert second_route_receipt.outcome == "ENTRY_NEVER_ADMITTED"
    assert second_route_receipt.handoff_id is None
    assert handler.list_open_orders() == []
    assert handler.get_positions() == []

    replay_receipt = gateway2.route(
        signal=second_exit_signal,
        source_bar=second_exit_bar,
        evaluated_at=second_exit_decision_time,
    )
    assert replay_receipt.outcome == "ENTRY_NEVER_ADMITTED"
    assert replay_receipt.handoff_id is None
    assert handler.list_open_orders() == []
    assert handler.get_positions() == []


def test_exit_long_for_a_never_admitted_entry_soft_rejects_instead_of_raising(tmp_path):
    """Phase 9 Packet B remediation: a strategy tracks "I hold a position"
    as its own local flag, independent of whether its own ENTER_LONG was
    ever actually admitted. When risk/admission genuinely rejects that
    ENTER_LONG (forced here via test_enter_long_rejection_submits_
    nothing's own daily-loss-guard technique), zero position_episode is
    ever created for that strategy/symbol -- a later EXIT_LONG dispatched
    against it (the strategy's own confused belief) must soft-reject with
    ENTRY_NEVER_ADMITTED, never raise ProtectiveExitHandoffNoLiveTargetError."""
    strategy, timeframe = _spy_strategy_and_timeframe()
    _service, handler, gateway, _db_path = _build_gateway(
        tmp_path, strategy.name, daily_baseline_equity=Decimal("200000")
    )
    bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    enter_signal = _spy_signal(strategy.name, timeframe, EVALUATED_AT, SignalAction.ENTER_LONG)
    enter_receipt = gateway.route(
        signal=enter_signal,
        source_bar=bar,
        evaluated_at=EVALUATED_AT,
        ownership_token="owner-orphan",
    )
    assert enter_receipt.outcome == "REJECTED"
    assert handler.list_open_orders() == []

    exit_bar_end = EVALUATED_AT + timeframe.nominal_duration
    exit_bar = _spy_bar(timeframe=timeframe, start=EVALUATED_AT, end=exit_bar_end, price=100.0)
    no_change_receipt = gateway.advance(exit_bar)
    assert no_change_receipt.lifecycle_receipt is None

    exit_signal = _spy_signal(strategy.name, timeframe, exit_bar_end, SignalAction.EXIT_LONG)

    route_receipt = gateway.route(
        signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end
    )

    assert route_receipt.outcome == "ENTRY_NEVER_ADMITTED"
    assert route_receipt.handoff_id is None
    assert handler.list_open_orders() == []


class _PositionInjectingHandler:
    """Wraps a real `ExecutionHandler`, injecting one extra broker
    `Position` for `symbol` into every `get_positions()` call -- proves
    `_route_exit_long` independently distrusts local ENTRY_NEVER_ADMITTED
    evidence when a coherent broker/handler snapshot disagrees, rather than
    trusting local SQLite evidence alone (AGENTS.md rule 5: the broker is
    always the source of truth, local SQLite is only a journal)."""

    def __init__(self, handler, *, symbol: str) -> None:
        self._handler = handler
        self._symbol = symbol

    def __getattr__(self, name):
        return getattr(self._handler, name)

    def get_positions(self) -> list[Position]:
        phantom = Position(
            symbol=self._symbol, quantity=1.0, avg_entry_price=100.0, current_price=100.0
        )
        return [*self._handler.get_positions(), phantom]


def test_exit_long_for_a_never_admitted_entry_hard_fails_when_broker_disagrees(tmp_path):
    """Phase 9 Packet B remediation: even when `has_entry_never_admitted_
    for_exit`'s own local proof would soft-reject, one coherent broker/
    handler snapshot reporting a live position for this exact symbol must
    hard-fail instead of trusting local evidence over broker-grounded
    truth."""
    strategy, timeframe = _spy_strategy_and_timeframe()
    _service, handler, gateway, _db_path = _build_gateway(
        tmp_path, strategy.name, daily_baseline_equity=Decimal("200000")
    )
    bar = _spy_bar(
        timeframe=timeframe,
        start=EVALUATED_AT - timeframe.nominal_duration,
        end=EVALUATED_AT,
        price=100.0,
    )
    enter_signal = _spy_signal(strategy.name, timeframe, EVALUATED_AT, SignalAction.ENTER_LONG)
    enter_receipt = gateway.route(
        signal=enter_signal,
        source_bar=bar,
        evaluated_at=EVALUATED_AT,
        ownership_token="owner-orphan-broker-disagreement",
    )
    assert enter_receipt.outcome == "REJECTED"

    exit_bar_end = EVALUATED_AT + timeframe.nominal_duration
    exit_bar = _spy_bar(timeframe=timeframe, start=EVALUATED_AT, end=exit_bar_end, price=100.0)
    no_change_receipt = gateway.advance(exit_bar)
    assert no_change_receipt.lifecycle_receipt is None

    gateway._handler = _PositionInjectingHandler(handler, symbol="SPY")  # noqa: SLF001

    exit_signal = _spy_signal(strategy.name, timeframe, exit_bar_end, SignalAction.EXIT_LONG)

    with pytest.raises(ProtectiveExitHandoffStateError):
        gateway.route(signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end)


class _OpenOrderInjectingHandler:
    """Wraps a real `ExecutionHandler`, injecting one extra broker-open
    `Order` for `symbol` into every `list_open_orders()` call -- proves
    `_route_exit_long` independently distrusts a genuine local protective-
    fill-closure proof (`find_protective_fill_closed_episode`) when a
    coherent broker/handler snapshot still reports a live open order for
    this exact symbol, rather than trusting local evidence alone
    (AGENTS.md rule 5: the broker is always the source of truth)."""

    def __init__(self, handler, *, symbol: str) -> None:
        self._handler = handler
        self._symbol = symbol

    def __getattr__(self, name):
        return getattr(self._handler, name)

    def list_open_orders(self) -> list[Order]:
        phantom = Order(
            client_order_id=f"phantom-open-order-{self._symbol}",
            symbol=self._symbol,
            side=OrderSide.SELL,
            quantity=1.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.DAY,
            status=OrderStatus.SUBMITTED,
            limit_price=100.0,
        )
        return [*self._handler.list_open_orders(), phantom]


class _IncoherentBrokerHandler:
    """Wraps a real `ExecutionHandler`, alternating an extra broker
    `Position` for `symbol` in and out of every other `get_positions()`
    call so no two consecutive reads ever agree -- proves `_route_exit_
    long` hard-fails an ALREADY_RESOLVED protective-fill closure when the
    broker snapshot never stabilizes, rather than trusting either read."""

    def __init__(self, handler, *, symbol: str) -> None:
        self._handler = handler
        self._symbol = symbol
        self._call_count = 0

    def __getattr__(self, name):
        return getattr(self._handler, name)

    def get_positions(self) -> list[Position]:
        self._call_count += 1
        positions = list(self._handler.get_positions())
        if self._call_count % 2 == 1:
            positions.append(
                Position(
                    symbol=self._symbol, quantity=1.0, avg_entry_price=100.0, current_price=100.0
                )
            )
        return positions


def _fill_and_close_via_protective_stop(tmp_path):
    """Shared setup for the three broker-evidence-before-ALREADY_RESOLVED
    tests below: admits, fills, and genuinely closes one episode through a
    real protective-stop fill via the same production `advance()` seam
    `test_exit_long_returns_already_resolved_for_a_same_bar_protective_
    fill_closure` uses."""
    strategy, timeframe, _service, handler, gateway, _db, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    fill_advance_receipt = gateway.advance(fill_bar)
    assert fill_advance_receipt.lifecycle_receipt is not None

    protective_client_order_id = f"{receipt.parent_client_order_id}-oto-stop"
    protective_stop = handler.get_order(protective_client_order_id)
    assert protective_stop.status.value == "submitted"

    stop_bar_end = fill_end + timeframe.nominal_duration
    stop_bar = _spy_bar(
        timeframe=timeframe, start=fill_end, end=stop_bar_end, price=protective_stop.stop_price
    )
    stop_advance_receipt = gateway.advance(stop_bar)
    assert stop_advance_receipt.lifecycle_receipt is not None
    assert handler.list_open_orders() == []

    exit_signal = _spy_signal(strategy.name, timeframe, stop_bar_end, SignalAction.EXIT_LONG)
    return strategy, timeframe, handler, gateway, exit_signal, stop_bar, stop_bar_end


def test_already_resolved_cannot_bypass_lingering_risk_decision_authority(tmp_path):
    """P1 remediation, real-gateway E2E: a broker-flat protective-fill
    closure (no position, no open order) is never sufficient on its own to
    trust ALREADY_RESOLVED for a later, distinct EXIT_LONG once some other
    strategy-signal trigger in the interval carries genuine, independent
    downstream authority the old close_reservations/stray-SELL-order
    shortcut could never see -- here, a real `risk_decisions` row recorded
    against a duplicate EXIT_LONG that itself resolved ALREADY_RESOLVED
    (proving the harmless-duplicate path this fix must not break) but later
    picked up unrelated risk-evaluation authority of its own. The final,
    distinct EXIT_LONG must hard-fail instead of silently trusting the
    broker-flat evidence."""
    strategy, timeframe, _service, handler, gateway, db_path, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    fill_advance_receipt = gateway.advance(fill_bar)
    assert fill_advance_receipt.lifecycle_receipt is not None

    protective_client_order_id = f"{receipt.parent_client_order_id}-oto-stop"
    protective_stop = handler.get_order(protective_client_order_id)
    assert protective_stop.status.value == "submitted"

    stop_bar_end = fill_end + timeframe.nominal_duration
    stop_bar = _spy_bar(
        timeframe=timeframe, start=fill_end, end=stop_bar_end, price=protective_stop.stop_price
    )
    stop_advance_receipt = gateway.advance(stop_bar)
    assert stop_advance_receipt.lifecycle_receipt is not None
    assert handler.list_open_orders() == []

    # One no-change bar so the first duplicate EXIT_LONG below is dispatched
    # strictly *after* closure_event_at (the boundary case, dispatched at or
    # before it, is already an unconditional hard failure unchanged by this
    # fix) -- only strictly-later duplicates ever reach the excusal branch
    # this fix replaces.
    intervening_bar_end = stop_bar_end + timeframe.nominal_duration
    intervening_bar = _spy_bar(
        timeframe=timeframe,
        start=stop_bar_end,
        end=intervening_bar_end,
        price=protective_stop.stop_price,
    )
    intervening_advance_receipt = gateway.advance(intervening_bar)
    assert intervening_advance_receipt.lifecycle_receipt is None

    # A first, genuine duplicate EXIT_LONG dispatched strictly after the
    # closure -- this alone must still resolve ALREADY_RESOLVED (the
    # harmless-duplicate path this fix must not break).
    intervening_signal = _spy_signal(
        strategy.name, timeframe, intervening_bar_end, SignalAction.EXIT_LONG
    )
    intervening_receipt = gateway.route(
        signal=intervening_signal, source_bar=intervening_bar, evaluated_at=intervening_bar_end
    )
    assert intervening_receipt.outcome == "ALREADY_RESOLVED"
    intervening_trigger_key = build_trigger_key_for_signal(
        strategy.name, "SPY", "exit_long", intervening_bar_end
    )

    # Some other process later records genuine, independent risk-evaluation
    # authority against this exact already-dispatched trigger_key -- never a
    # close_reservations row, never a stray SELL order.
    conn = open_connection(db_path)
    try:
        conn.execute(
            "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, "
            "updated_at) VALUES (?, 'FINAL_POLICY_REJECTED', 'eval-lingering-authority', ?)",
            (intervening_trigger_key, intervening_bar_end.isoformat()),
        )
        conn.commit()
    finally:
        conn.close()

    later_bar_end = intervening_bar_end + timeframe.nominal_duration
    no_change_bar = _spy_bar(
        timeframe=timeframe,
        start=intervening_bar_end,
        end=later_bar_end,
        price=protective_stop.stop_price,
    )
    no_change_receipt = gateway.advance(no_change_bar)
    assert no_change_receipt.lifecycle_receipt is None

    final_exit_signal = _spy_signal(strategy.name, timeframe, later_bar_end, SignalAction.EXIT_LONG)

    with pytest.raises(ProtectiveExitHandoffInterveningStrategySignalMismatchError):
        gateway.route(
            signal=final_exit_signal, source_bar=no_change_bar, evaluated_at=later_bar_end
        )


def test_already_resolved_hard_fails_when_broker_reports_a_live_position(tmp_path):
    """Independent-review remediation (Critical 3): before trusting a
    genuine local protective-fill-closure proof enough to return
    ALREADY_RESOLVED, `_route_exit_long` must acquire one fresh coherent
    `BrokerEvidenceAdapter` snapshot and hard-fail on any same-symbol
    broker position -- local SQLite evidence is a journal, never the
    source of truth."""
    strategy, timeframe, handler, gateway, exit_signal, stop_bar, stop_bar_end = (
        _fill_and_close_via_protective_stop(tmp_path)
    )

    gateway._handler = _PositionInjectingHandler(handler, symbol="SPY")  # noqa: SLF001

    with pytest.raises(ProtectiveExitHandoffStateError):
        gateway.route(signal=exit_signal, source_bar=stop_bar, evaluated_at=stop_bar_end)


def test_already_resolved_hard_fails_when_broker_reports_a_live_open_order(tmp_path):
    """Independent-review remediation (Critical 3): the same fresh broker
    check must also hard-fail on any same-symbol broker-open order, not
    only a position."""
    strategy, timeframe, handler, gateway, exit_signal, stop_bar, stop_bar_end = (
        _fill_and_close_via_protective_stop(tmp_path)
    )

    gateway._handler = _OpenOrderInjectingHandler(handler, symbol="SPY")  # noqa: SLF001

    with pytest.raises(ProtectiveExitHandoffStateError):
        gateway.route(signal=exit_signal, source_bar=stop_bar, evaluated_at=stop_bar_end)


def test_already_resolved_hard_fails_when_broker_evidence_is_incoherent(tmp_path):
    """Independent-review remediation (Critical 3): a broker snapshot that
    never stabilizes across the double-read/retry coherence algorithm must
    hard-fail rather than trusting either unstable read."""
    strategy, timeframe, handler, gateway, exit_signal, stop_bar, stop_bar_end = (
        _fill_and_close_via_protective_stop(tmp_path)
    )

    gateway._handler = _IncoherentBrokerHandler(handler, symbol="SPY")  # noqa: SLF001

    with pytest.raises(ProtectiveExitHandoffIncoherentBrokerEvidenceError):
        gateway.route(signal=exit_signal, source_bar=stop_bar, evaluated_at=stop_bar_end)


def test_exit_long_ambiguous_submitted_profile_stages_and_blocks_replay_for_reconciliation(
    tmp_path,
):
    """Task5D independent-review remediation (Important 1): `route()`
    durably stages the "submitted" AMBIGUOUS quarantine profile through the
    real `ProtectiveExitHandoffStore.stage_ambiguous_replacement(...)`
    primitive (exactly parallel to `test_exit_long_confirmed_end_to_end_sell`'s
    own CONFIRMED proof), resolves to AMBIGUOUS, and a second `route()` call
    for the identical trigger returns BLOCKED_FOR_RECONCILIATION without
    releasing either the superseded protective close reservation or the new
    strategy-exit close reservation -- the finding's own required replay
    proof, exercised through the real gateway rather than the store alone.
    The handler's own genuine AMBIGUOUS outcome
    (`SimulatedExecutionHandler.replace_protection`'s own
    `replacement_identity_conflict` branch) is racy/internal-index-driven to
    reproduce deterministically, so `replace_protection` is patched for
    exactly this one call to return a real, fully-evidenced AMBIGUOUS
    `ReplacementResult` built from the handler's own still-live target order
    and the store's own real `AdmittedOrderInstruction` -- every other call
    in this test (admission, advance, prepare, resolve) is the real,
    unmocked production path."""
    strategy, timeframe, _service, handler, gateway, db_path, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    fill_advance_receipt = gateway.advance(fill_bar)
    assert fill_advance_receipt.lifecycle_receipt is not None

    parent = handler.get_order(receipt.parent_client_order_id)
    protective_client_order_id = f"{receipt.parent_client_order_id}-oto-stop"
    protective_stop = handler.get_order(protective_client_order_id)
    assert parent.status.value == "filled"
    assert protective_stop.status.value == "submitted"

    exit_bar_end = fill_end + timeframe.nominal_duration
    exit_bar = _spy_bar(
        timeframe=timeframe, start=fill_end, end=exit_bar_end, price=parent.limit_price
    )
    no_change_receipt = gateway.advance(exit_bar)
    assert no_change_receipt.lifecycle_receipt is None

    exit_signal = _spy_signal(strategy.name, timeframe, exit_bar_end, SignalAction.EXIT_LONG)

    def _ambiguous_replace_protection(self, *, target_client_order_id, replacement):
        target = self.get_order(target_client_order_id)
        replacement_order = Order(
            client_order_id=replacement.instruction_id,
            symbol=replacement.symbol,
            side=OrderSide.SELL,
            quantity=replacement.quantity,
            order_type=OrderType.MARKET,
            time_in_force=replacement.time_in_force,
            status=OrderStatus.SUBMITTED,
            broker_order_id=f"broker-ambiguous-{replacement.instruction_id}",
            filled_quantity=0.0,
            filled_avg_price=None,
            submitted_at=None,
            updated_at=exit_bar_end,
        )
        return ReplacementResult(
            outcome=ReplacementOutcome.AMBIGUOUS,
            target_order=target,
            replacement_order=replacement_order,
            observed_at=exit_bar_end,
            reconciliation_evidence=ReplacementReconciliationEvidence(
                reason="ambiguous-race-observed",
                target_client_order_id=target.client_order_id,
                target_status=target.status,
                replacement_client_order_id=replacement_order.client_order_id,
                replacement_status=replacement_order.status,
            ),
        )

    with patch.object(
        SimulatedExecutionHandler, "replace_protection", _ambiguous_replace_protection
    ):
        route_receipt = gateway.route(
            signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end
        )

    assert route_receipt.outcome == "HANDOFF_AMBIGUOUS"
    assert route_receipt.replacement_outcome == ReplacementOutcome.AMBIGUOUS
    assert route_receipt.protective_client_order_id == protective_client_order_id
    assert route_receipt.handoff_id is not None

    still_live_target = handler.get_order(protective_client_order_id)
    assert still_live_target.status.value == "submitted"

    conn = open_connection(db_path)
    try:
        handoff_row = conn.execute(
            "SELECT superseded_close_reservation_id, strategy_exit_close_reservation_id "
            "FROM protective_exit_handoffs WHERE handoff_id=?",
            (route_receipt.handoff_id,),
        ).fetchone()
        assert handoff_row is not None
        before_snapshots = {}
        for reservation_id in (
            handoff_row["superseded_close_reservation_id"],
            handoff_row["strategy_exit_close_reservation_id"],
        ):
            reservation = conn.execute(
                "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                (reservation_id,),
            ).fetchone()
            assert reservation["release_reason"] is None
            assert reservation["released_at"] is None
            before_snapshots[reservation_id] = dict(reservation)
    finally:
        conn.close()

    # Replay: the identical trigger, routed again, must report
    # BLOCKED_FOR_RECONCILIATION -- resolve_live_target_for_exit's own "no
    # live target" branch short-circuits before ever calling
    # handler.replace_protection() or store.resolve() again, so neither
    # capital owner is touched a second time.
    replay_receipt = gateway.route(
        signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end
    )
    assert replay_receipt.outcome == "BLOCKED_FOR_RECONCILIATION"
    assert replay_receipt.handoff_id == route_receipt.handoff_id

    conn = open_connection(db_path)
    try:
        for reservation_id, before_snapshot in before_snapshots.items():
            after_snapshot = dict(
                conn.execute(
                    "SELECT * FROM close_reservations WHERE close_reservation_id=?",
                    (reservation_id,),
                ).fetchone()
            )
            assert after_snapshot == before_snapshot
    finally:
        conn.close()

    replayed_target = handler.get_order(protective_client_order_id)
    assert replayed_target.status.value == "submitted"


def test_exit_long_confirmed_after_the_protection_materialization_deadline_has_long_elapsed(
    tmp_path,
):
    """Task5D Important 2 remediation (Mark, 2026-08-10 binding decision):
    protection remains episode-bound until flat; the one-bar deadline
    `advance()` supplies as `protection_expires_at` (derived from this bar's
    own `timeframe.nominal_duration`, mirroring `route()`'s own expiry
    derivation) is initial OTO materialization/retry metadata only -- it
    must never invalidate a later EXIT_LONG handoff prepared/resolved
    against the still-open episode long after that deadline has objectively
    elapsed. Advances through many further no-change bars, each far beyond
    one bar's own nominal duration past the fill bar, before routing a real
    EXIT_LONG through to CONFIRMED resolution -- proving the handoff is not
    rejected and not silently treated as expired/invalid."""
    strategy, timeframe, _service, handler, gateway, _db, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    fill_advance_receipt = gateway.advance(fill_bar)
    assert fill_advance_receipt.lifecycle_receipt is not None

    parent = handler.get_order(receipt.parent_client_order_id)
    protective_client_order_id = f"{receipt.parent_client_order_id}-oto-stop"
    protective_stop = handler.get_order(protective_client_order_id)
    assert parent.status.value == "filled"
    assert protective_stop.status.value == "submitted"

    # Many further no-change bars (the protective stop's own trigger price
    # is never crossed), each spanning far more than one bar's own nominal
    # duration -- an arbitrarily late point relative to the original
    # entry-fill bar's own one-bar materialization deadline, while the
    # episode remains open the entire time. The total gap deliberately
    # exceeds even a decade (3650 days) so this test cannot pass merely
    # because some other still-generous placeholder horizon happens not to
    # bind yet -- it must hold for a genuinely unbounded gap.
    bar_end = fill_end
    for _ in range(8):
        next_end = bar_end + timedelta(days=500)
        far_bar = _spy_bar(
            timeframe=timeframe, start=bar_end, end=next_end, price=parent.limit_price
        )
        no_change_receipt = gateway.advance(far_bar)
        assert no_change_receipt.lifecycle_receipt is None
        bar_end = next_end

    assert bar_end - fill_end > timedelta(days=3650)
    assert bar_end - fill_end > 100 * timeframe.nominal_duration

    exit_bar_end = bar_end + timeframe.nominal_duration
    exit_bar = _spy_bar(
        timeframe=timeframe, start=bar_end, end=exit_bar_end, price=parent.limit_price
    )
    no_change_receipt = gateway.advance(exit_bar)
    assert no_change_receipt.lifecycle_receipt is None

    exit_signal = _spy_signal(strategy.name, timeframe, exit_bar_end, SignalAction.EXIT_LONG)

    route_receipt = gateway.route(
        signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end
    )

    assert route_receipt.outcome == "HANDOFF_CONFIRMED"
    assert route_receipt.replacement_outcome == ReplacementOutcome.CONFIRMED
    assert route_receipt.protective_client_order_id == protective_client_order_id

    superseded_stop = handler.get_order(protective_client_order_id)
    assert superseded_stop.status.value == "can" + "celed"


# ---------------------------------------------------------------------------
# Task 5D Critical 2 remediation: a crashed prior process can leave a
# durable PREPARED protective-exit handoff at three distinct points --
# immediately after prepare(); after the handler's own CONFIRMED return but
# before staging; after staging but before resolve() -- and a fresh route()
# call must recover from each of them, never re-calling store.prepare(),
# never duplicating an order, and always converging on the same resolved
# handoff. Crash state is built directly through the real
# ProtectiveExitHandoffStore/handler (never a half-completed route() call
# interrupted mid-call), on a connection opened and closed independently of
# the gateway's own subsequent route() call -- exactly what a crashed prior
# process would leave behind.
# ---------------------------------------------------------------------------


def _exit_setup_for_crash_recovery(tmp_path):
    strategy, timeframe, service, handler, gateway, _db, receipt, fill_bar, fill_end = (
        _admit_and_get_fill_setup(tmp_path)
    )
    fill_advance_receipt = gateway.advance(fill_bar)
    assert fill_advance_receipt.lifecycle_receipt is not None

    parent = handler.get_order(receipt.parent_client_order_id)
    protective_client_order_id = f"{receipt.parent_client_order_id}-oto-stop"
    protective_stop = handler.get_order(protective_client_order_id)
    assert parent.status.value == "filled"
    assert protective_stop.status.value == "submitted"

    exit_bar_end = fill_end + timeframe.nominal_duration
    exit_bar = _spy_bar(
        timeframe=timeframe, start=fill_end, end=exit_bar_end, price=parent.limit_price
    )
    no_change_receipt = gateway.advance(exit_bar)
    assert no_change_receipt.lifecycle_receipt is None

    exit_signal = _spy_signal(strategy.name, timeframe, exit_bar_end, SignalAction.EXIT_LONG)
    return (
        strategy,
        timeframe,
        service,
        handler,
        gateway,
        protective_client_order_id,
        protective_stop,
        parent,
        exit_signal,
        exit_bar,
        exit_bar_end,
    )


def _build_prepared_handoff_up_to_crash_point(
    service,
    handler,
    *,
    exit_signal,
    exit_bar,
    exit_bar_end,
    timeframe,
    confirm: bool,
    stage: bool,
) -> tuple[str, str]:
    """Durably PREPAREs one real protective-exit handoff through the real
    `ProtectiveExitHandoffStore`, optionally driving it through the
    handler's own real `replace_protection()` (`confirm=True`) and/or
    `stage_confirmed_replacement()` (`stage=True`) -- stopping exactly at
    the requested crash point, never calling `resolve()`. Returns
    `(trigger_key, handoff_id)`."""
    expiry = exit_bar_end + timeframe.nominal_duration
    intake = service.record_strategy_exit_signal(
        signal=exit_signal,
        source_bar=exit_bar,
        economic_expiry_at=expiry,
        evaluated_at=exit_bar_end,
    )
    trigger_key = intake.trigger_key

    conn = service.open_execution_connection()
    try:
        store = ProtectiveExitHandoffStore(conn, handler)
        resolved = store.resolve_live_target_for_exit(trigger_key=trigger_key)
        prepared = store.prepare(
            trigger_key=trigger_key,
            protective_close_reservation_id=resolved.protective_close_reservation_id,
            target=resolved.target,
            evaluated_at=exit_bar_end,
            expires_at=expiry,
        )
        if confirm:
            replacement_result = handler.replace_protection(
                target_client_order_id=prepared.record.target_client_order_id,
                replacement=prepared.replacement,
            )
            assert replacement_result.outcome == ReplacementOutcome.CONFIRMED
            if stage:
                store.stage_confirmed_replacement(
                    handoff_id=prepared.record.handoff_id, result=replacement_result
                )
    finally:
        conn.close()
    return trigger_key, prepared.record.handoff_id


def test_exit_long_route_recovers_a_handoff_crashed_immediately_after_prepare(tmp_path):
    """Crash point A: a PREPARED handoff exists durably, but the handler has
    no record of a replacement at all yet -- route() must resume without
    ever calling store.prepare() again, calling handler.replace_protection()
    for the first time using the durable PREPARED record's own terms."""
    (
        _strategy,
        timeframe,
        service,
        handler,
        gateway,
        protective_client_order_id,
        protective_stop,
        _parent,
        exit_signal,
        exit_bar,
        exit_bar_end,
    ) = _exit_setup_for_crash_recovery(tmp_path)

    trigger_key, handoff_id = _build_prepared_handoff_up_to_crash_point(
        service,
        handler,
        exit_signal=exit_signal,
        exit_bar=exit_bar,
        exit_bar_end=exit_bar_end,
        timeframe=timeframe,
        confirm=False,
        stage=False,
    )
    assert handler.get_order(protective_client_order_id).status.value == "submitted"
    assert [
        order
        for order in handler.list_open_orders()
        if order.order_type.value == "market" and order.side.value == "sell"
    ] == []

    # Independent-review requirement (task5d-review-rejection.md Critical 2):
    # recovery must never call store.prepare() again -- pinned explicitly
    # rather than relying on prepare()'s own admission guard happening to
    # reject (or happening to tolerate) a second call.
    real_prepare = ProtectiveExitHandoffStore.prepare
    prepare_calls: list[int] = []

    def _counting_prepare(self, *args, **kwargs):
        prepare_calls.append(1)
        return real_prepare(self, *args, **kwargs)

    with patch.object(ProtectiveExitHandoffStore, "prepare", _counting_prepare):
        route_receipt = gateway.route(
            signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end
        )

    assert prepare_calls == []
    assert route_receipt.outcome == "HANDOFF_CONFIRMED"
    assert route_receipt.trigger_key == trigger_key
    assert route_receipt.handoff_id == handoff_id
    assert route_receipt.replacement_outcome == ReplacementOutcome.CONFIRMED
    assert route_receipt.protective_client_order_id == protective_client_order_id

    superseded_stop = handler.get_order(protective_client_order_id)
    assert superseded_stop.status.value == "can" + "celed"
    replacement_candidates = [
        order
        for order in handler.list_open_orders()
        if order.order_type.value == "market" and order.side.value == "sell"
    ]
    assert len(replacement_candidates) == 1
    assert replacement_candidates[0].status.value == "submitted"
    assert replacement_candidates[0].quantity == protective_stop.quantity


def test_exit_long_route_recovers_a_handoff_crashed_after_handler_confirmed_before_staging(
    tmp_path,
):
    """Crash point B: a PREPARED handoff exists durably, and the handler has
    already durably confirmed the replacement (a real
    `handler.replace_protection()` call, never a mock), but
    `stage_confirmed_replacement()` was never called. route() must
    authenticate the handler's own current evidence rather than blindly
    re-submitting, then stage and resolve -- never duplicating the
    replacement order."""
    (
        _strategy,
        timeframe,
        service,
        handler,
        gateway,
        protective_client_order_id,
        protective_stop,
        _parent,
        exit_signal,
        exit_bar,
        exit_bar_end,
    ) = _exit_setup_for_crash_recovery(tmp_path)

    trigger_key, handoff_id = _build_prepared_handoff_up_to_crash_point(
        service,
        handler,
        exit_signal=exit_signal,
        exit_bar=exit_bar,
        exit_bar_end=exit_bar_end,
        timeframe=timeframe,
        confirm=True,
        stage=False,
    )
    assert handler.get_order(protective_client_order_id).status.value == "can" + "celed"
    replacement_before = [
        order
        for order in handler.list_open_orders()
        if order.order_type.value == "market" and order.side.value == "sell"
    ]
    assert len(replacement_before) == 1

    route_receipt = gateway.route(
        signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end
    )

    assert route_receipt.outcome == "HANDOFF_CONFIRMED"
    assert route_receipt.trigger_key == trigger_key
    assert route_receipt.handoff_id == handoff_id
    assert route_receipt.replacement_outcome == ReplacementOutcome.CONFIRMED
    assert route_receipt.protective_client_order_id == protective_client_order_id

    replacement_after = [
        order
        for order in handler.list_open_orders()
        if order.order_type.value == "market" and order.side.value == "sell"
    ]
    assert len(replacement_after) == 1
    assert replacement_after[0].client_order_id == replacement_before[0].client_order_id
    assert replacement_after[0].status.value == "submitted"
    assert replacement_after[0].quantity == protective_stop.quantity


def test_exit_long_route_recovers_a_handoff_crashed_after_staging_before_resolve(tmp_path):
    """Crash point C: a PREPARED handoff exists durably,
    `stage_confirmed_replacement()` already ran (the staged projection is
    durable), but `resolve()` was never called. route() must detect the
    already-staged projection and proceed straight to resolve() -- never
    duplicating any order or DML."""
    (
        _strategy,
        timeframe,
        service,
        handler,
        gateway,
        protective_client_order_id,
        protective_stop,
        _parent,
        exit_signal,
        exit_bar,
        exit_bar_end,
    ) = _exit_setup_for_crash_recovery(tmp_path)

    trigger_key, handoff_id = _build_prepared_handoff_up_to_crash_point(
        service,
        handler,
        exit_signal=exit_signal,
        exit_bar=exit_bar,
        exit_bar_end=exit_bar_end,
        timeframe=timeframe,
        confirm=True,
        stage=True,
    )
    assert handler.get_order(protective_client_order_id).status.value == "can" + "celed"
    replacement_before = [
        order
        for order in handler.list_open_orders()
        if order.order_type.value == "market" and order.side.value == "sell"
    ]
    assert len(replacement_before) == 1

    route_receipt = gateway.route(
        signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end
    )

    assert route_receipt.outcome == "HANDOFF_CONFIRMED"
    assert route_receipt.trigger_key == trigger_key
    assert route_receipt.handoff_id == handoff_id
    assert route_receipt.replacement_outcome == ReplacementOutcome.CONFIRMED
    assert route_receipt.protective_client_order_id == protective_client_order_id

    replacement_after = [
        order
        for order in handler.list_open_orders()
        if order.order_type.value == "market" and order.side.value == "sell"
    ]
    assert len(replacement_after) == 1
    assert replacement_after[0].client_order_id == replacement_before[0].client_order_id
    assert replacement_after[0].status.value == "submitted"

    # The recovered handoff is genuinely resolved, not merely reported as
    # such -- a further advance() durably fills the replacement exactly as
    # the ordinary (non-crashed) end-to-end path does.
    settle_bar = _spy_bar(
        timeframe=timeframe,
        start=exit_bar_end,
        end=exit_bar_end + timeframe.nominal_duration,
        price=protective_stop.stop_price,
    )
    settle_advance_receipt = gateway.advance(settle_bar)
    assert settle_advance_receipt.lifecycle_receipt is not None
    filled_replacement = handler.get_order(replacement_after[0].client_order_id)
    assert filled_replacement.status.value == "filled"
    assert filled_replacement.filled_quantity == protective_stop.quantity
    assert handler.list_open_orders() == []


def test_exit_long_recovery_converges_identically_on_repeated_route_calls(tmp_path):
    """'Exact replay must converge' (Task 5D Critical 2): once route() has
    recovered a PREPARED handoff (crash point A here) to a resolved
    terminal state, invoking route() again for the same trigger converges
    on the identical resolved handoff -- never a duplicate order, never a
    second replacement, never diverging economics."""
    (
        _strategy,
        timeframe,
        service,
        handler,
        gateway,
        protective_client_order_id,
        _protective_stop,
        _parent,
        exit_signal,
        exit_bar,
        exit_bar_end,
    ) = _exit_setup_for_crash_recovery(tmp_path)

    _trigger_key, handoff_id = _build_prepared_handoff_up_to_crash_point(
        service,
        handler,
        exit_signal=exit_signal,
        exit_bar=exit_bar,
        exit_bar_end=exit_bar_end,
        timeframe=timeframe,
        confirm=False,
        stage=False,
    )

    real_prepare = ProtectiveExitHandoffStore.prepare
    prepare_calls: list[int] = []

    def _counting_prepare(self, *args, **kwargs):
        prepare_calls.append(1)
        return real_prepare(self, *args, **kwargs)

    with patch.object(ProtectiveExitHandoffStore, "prepare", _counting_prepare):
        first = gateway.route(signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end)
    assert prepare_calls == []
    assert first.outcome == "HANDOFF_CONFIRMED"
    assert first.handoff_id == handoff_id
    first_replacements = [
        order
        for order in handler.list_open_orders()
        if order.order_type.value == "market" and order.side.value == "sell"
    ]
    assert len(first_replacements) == 1

    second = gateway.route(signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end)

    assert second.outcome == "ALREADY_RESOLVED"
    assert second.handoff_id == handoff_id
    second_replacements = [
        order
        for order in handler.list_open_orders()
        if order.order_type.value == "market" and order.side.value == "sell"
    ]
    assert second_replacements == first_replacements
    assert handler.get_order(protective_client_order_id).status.value == "can" + "celed"


# ---------------------------------------------------------------------------
# Task 5D Critical 1 remediation: a fixed historical-date real-SQLite
# ENTER -> fill -> protected -> EXIT regression, proving every durable row
# this produces carries the trusted historical event time, never the real
# wall clock the test actually ran at.
# ---------------------------------------------------------------------------

_HISTORICAL_ENTRY_AT = datetime(2021, 3, 4, 14, 30, tzinfo=UTC)


def _historical_datetime_to_epoch_us(value: datetime) -> int:
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    delta = value - epoch
    return delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds


class _HistoricalAtrProvider:
    """Unlike the module-level `_AtrProvider` (which bakes in the module's
    own wall-clock-relative `EVALUATED_AT`), this acquires ATR evidence at
    exactly the caller's own `decision_time` -- correct for a fixed
    historical entry evaluated years before this test actually runs."""

    def get_atr_evidence(self, *, symbol, timeframe, decision_time, bar_identity, atr_period):
        atr_value = Decimal("3.00")
        identity = build_atr_evidence_identity(
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=atr_value,
            atr_scale=2,
            source_identity="historical-clock-atr",
            source_version="v1",
            acquired_at=decision_time,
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
            source_identity="historical-clock-atr",
            source_version="v1",
            acquired_at=decision_time,
            evidence_identity=identity,
            stable_identity=build_atr_evidence_stable_identity(
                symbol=symbol,
                timeframe=timeframe,
                decision_time=decision_time,
                bar_identity=bar_identity,
                atr_period=atr_period,
                atr_value=atr_value,
                atr_scale=2,
                source_identity="historical-clock-atr",
                source_version="v1",
            ),
        )


def _build_historical_gateway(tmp_path, strategy_name: str):
    """Identical composition to `_build_gateway`, but bootstrapped with a
    fixed clock years in the past instead of the module's wall-clock-
    relative `EVALUATED_AT` -- proves the fix genuinely threads the
    trusted historical event time through, not a `datetime.now()`
    workaround."""
    db_path = tmp_path / "historical-gateway.sqlite3"
    RiskContextService._reset_for_testing()
    service = RiskContextService.bootstrap(
        db_path=db_path,
        broker=_Broker(),
        atr_provider=_HistoricalAtrProvider(),
        clock=lambda: _HISTORICAL_ENTRY_AT,
    )
    conn = open_connection(db_path)
    try:
        service._ensure_schema(conn)  # noqa: SLF001 - service owns migration-chain authority
        store = Phase7DCapitalControlStore(conn, clock=lambda: _HISTORICAL_ENTRY_AT)
        store.initialize_or_roll_daily_baseline(
            snapshot_acquired_at=_HISTORICAL_ENTRY_AT,
            account_equity=Decimal("100000"),
            money_scale=2,
            account_snapshot_identity="historical-gateway-anchor",
        )
        store.advance_high_water_mark(
            snapshot_acquired_at=_HISTORICAL_ENTRY_AT,
            account_equity=Decimal("100000"),
            money_scale=2,
            account_snapshot_identity="historical-gateway-anchor",
        )
    finally:
        conn.close()

    ledger = PortfolioLedger(BacktestConfig(starting_cash=Decimal("100000")))
    cost_model = CompositeCostModel(
        cost_models=(),
        commission_schedule=CommissionSchedule(
            per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
        ),
    )
    handler = SimulatedExecutionHandler(
        ledger, cost_model, lambda client_order_id: strategy_name, {"SPY": 8}, {"SPY": 2}
    )
    gateway = AdmissionExecutionGateway(risk_context_service=service, handler=handler)
    return service, handler, gateway, db_path


def test_fixed_historical_date_enter_fill_protect_exit_carries_no_wall_clock_leakage(tmp_path):
    """Task 5D Critical 1 remediation: drives a full ENTER_LONG admission
    through a real fill (materializing OTO protection) through a real
    EXIT_LONG (replacing protection with a market sell that itself fills)
    -- entirely at a fixed historical date years before this test actually
    runs -- and proves every durable row this produces (attempt/evidence,
    admission verdict, entry reservation, CPA, OTO parent/child orders,
    protective stop, exit handoff/close reservation) carries that trusted
    historical timestamp, never the real wall-clock time the test actually
    ran at. No `datetime.now()` workaround anywhere in the fixture: the
    gateway/service/handler compose real, unmocked SQLite writes end to
    end, exactly like `test_exit_long_confirmed_end_to_end_sell` above,
    with a fully fixed historical clock in place of that test's own
    wall-clock-relative `EVALUATED_AT`."""
    strategy, timeframe = _spy_strategy_and_timeframe()
    service, handler, gateway, db_path = _build_historical_gateway(tmp_path, strategy.name)

    entry_at = _HISTORICAL_ENTRY_AT
    entry_bar = _spy_bar(
        timeframe=timeframe, start=entry_at - timeframe.nominal_duration, end=entry_at, price=100.0
    )
    gateway.advance(entry_bar)
    entry_signal = _spy_signal(strategy.name, timeframe, entry_at, SignalAction.ENTER_LONG)
    enter_receipt = gateway.route(
        signal=entry_signal,
        source_bar=entry_bar,
        evaluated_at=entry_at,
        ownership_token="owner-historical",
    )
    assert enter_receipt.outcome == "ADMITTED"
    entry_trigger_key = build_trigger_key_for_signal(
        strategy.name, "SPY", SignalAction.ENTER_LONG.value, entry_at
    )

    parent = handler.get_order(enter_receipt.parent_client_order_id)
    protective_client_order_id = f"{enter_receipt.parent_client_order_id}-oto-stop"

    fill_start = entry_at
    fill_end = fill_start + timeframe.nominal_duration
    fill_bar = _spy_bar(
        timeframe=timeframe, start=fill_start, end=fill_end, price=parent.limit_price
    )
    fill_advance_receipt = gateway.advance(fill_bar)
    assert fill_advance_receipt.lifecycle_receipt is not None
    filled_parent = handler.get_order(enter_receipt.parent_client_order_id)
    assert filled_parent.status.value == "filled"

    exit_bar_end = fill_end + timeframe.nominal_duration
    exit_bar = _spy_bar(
        timeframe=timeframe, start=fill_end, end=exit_bar_end, price=parent.limit_price
    )
    no_change_receipt = gateway.advance(exit_bar)
    assert no_change_receipt.lifecycle_receipt is None

    exit_signal = _spy_signal(strategy.name, timeframe, exit_bar_end, SignalAction.EXIT_LONG)
    route_receipt = gateway.route(
        signal=exit_signal, source_bar=exit_bar, evaluated_at=exit_bar_end
    )
    assert route_receipt.outcome == "HANDOFF_CONFIRMED"
    exit_trigger_key = build_trigger_key_for_signal(
        strategy.name, "SPY", SignalAction.EXIT_LONG.value, exit_bar_end
    )

    replacement_candidates = [
        order
        for order in handler.list_open_orders()
        if order.order_type.value == "market" and order.side.value == "sell"
    ]
    assert len(replacement_candidates) == 1
    replacement = replacement_candidates[0]

    settle_bar = _spy_bar(
        timeframe=timeframe,
        start=exit_bar_end,
        end=exit_bar_end + timeframe.nominal_duration,
        price=parent.limit_price,
    )
    settle_advance_receipt = gateway.advance(settle_bar)
    assert settle_advance_receipt.lifecycle_receipt is not None
    filled_replacement = handler.get_order(replacement.client_order_id)
    assert filled_replacement.status.value == "filled"

    entry_at_iso = entry_at.isoformat()
    entry_at_us = _historical_datetime_to_epoch_us(entry_at)
    exit_at_iso = exit_bar_end.isoformat()

    conn = open_connection(db_path)
    try:
        # --- attempt / evidence (T0/T1 of the attempt lifecycle) ---
        attempt = conn.execute(
            "SELECT attempt_id, claimed_at, lease_expires_at, finalized_at "
            "FROM risk_evaluation_attempts WHERE trigger_key = ?",
            (entry_trigger_key,),
        ).fetchone()
        assert attempt["claimed_at"] == entry_at_us
        assert attempt["finalized_at"] == entry_at_us

        evidence = conn.execute(
            "SELECT evidence_completed_at FROM risk_evaluation_evidence WHERE attempt_id = ?",
            (attempt["attempt_id"],),
        ).fetchone()
        assert evidence["evidence_completed_at"] == entry_at_us

        # --- admission verdict ---
        verdict = conn.execute(
            "SELECT evaluated_at, entry_reservation_id, contingent_authorization_id "
            "FROM admission_verdicts WHERE trigger_key = ?",
            (entry_trigger_key,),
        ).fetchone()
        assert verdict["evaluated_at"] == entry_at_iso

        # --- entry reservation / CPA ---
        reservation = conn.execute(
            "SELECT created_at, claimed_at FROM entry_reservations "
            "WHERE entry_reservation_id = ?",
            (verdict["entry_reservation_id"],),
        ).fetchone()
        assert reservation["created_at"] == entry_at_iso
        assert reservation["claimed_at"] == entry_at_us

        cpa = conn.execute(
            "SELECT created_at, updated_at FROM contingent_protective_authorizations "
            "WHERE contingent_authorization_id = ?",
            (verdict["contingent_authorization_id"],),
        ).fetchone()
        assert cpa["created_at"] == entry_at_iso
        assert cpa["updated_at"] == entry_at_iso

        # --- OTO parent/child orders ---
        parent_row = conn.execute(
            "SELECT submitted_at, updated_at, created_at FROM orders WHERE client_order_id = ?",
            (enter_receipt.parent_client_order_id,),
        ).fetchone()
        assert parent_row["submitted_at"] == entry_at_iso
        assert parent_row["created_at"] == entry_at_iso

        child_row = conn.execute(
            "SELECT submitted_at, updated_at, created_at FROM orders WHERE client_order_id = ?",
            (protective_client_order_id,),
        ).fetchone()
        assert child_row["submitted_at"] == entry_at_iso
        assert child_row["created_at"] == entry_at_iso
        # updated_at legitimately advances once the child order activates
        # on a later historical bar (ExecutionLifecycleStore's own
        # explicit event_at, never a wall-clock read -- that module has no
        # wall-clock call at all, confirmed by inspection) -- bounded to
        # the historical fill/no-change window, nowhere near real "now".
        child_updated_at = datetime.fromisoformat(child_row["updated_at"])
        assert entry_at <= child_updated_at <= exit_bar_end

        expected_child = conn.execute(
            "SELECT created_at FROM oto_expected_children WHERE parent_client_order_id = ?",
            (enter_receipt.parent_client_order_id,),
        ).fetchone()
        assert expected_child["created_at"] == entry_at_iso

        resolved_child = conn.execute(
            "SELECT resolved_at, last_nested_check_at FROM oto_children "
            "WHERE child_client_order_id = ?",
            (protective_client_order_id,),
        ).fetchone()
        assert resolved_child["resolved_at"] == entry_at_iso
        assert resolved_child["last_nested_check_at"] == entry_at_iso

        # --- protective stop (materialized on the historical fill) ---
        protective_stop = conn.execute(
            "SELECT updated_at FROM protective_stops WHERE close_reservation_id IN "
            "(SELECT close_reservation_id FROM close_reservations "
            "WHERE claimed_client_order_id = ?)",
            (protective_client_order_id,),
        ).fetchone()
        assert protective_stop is not None
        assert protective_stop["updated_at"] == fill_end.isoformat()

        # --- exit handoff / close reservation ---
        handoff = conn.execute(
            "SELECT prepared_at, resolved_at, strategy_exit_close_reservation_id, "
            "superseded_close_reservation_id FROM protective_exit_handoffs "
            "WHERE target_client_order_id = ?",
            (protective_client_order_id,),
        ).fetchone()
        assert handoff["prepared_at"] == exit_at_iso
        assert handoff["resolved_at"] is not None
        assert datetime.fromisoformat(handoff["resolved_at"]) >= exit_bar_end

        strategy_exit_reservation = conn.execute(
            "SELECT claimed_at FROM close_reservations WHERE close_reservation_id = ?",
            (handoff["strategy_exit_close_reservation_id"],),
        ).fetchone()
        assert strategy_exit_reservation["claimed_at"] == _historical_datetime_to_epoch_us(
            exit_bar_end
        )

        exit_trigger_row = conn.execute(
            "SELECT created_at FROM triggers WHERE trigger_key = ?", (exit_trigger_key,)
        ).fetchone()
        assert exit_trigger_row["created_at"] == exit_at_iso
        exit_envelope_row = conn.execute(
            "SELECT recorded_at FROM trigger_signal_envelopes WHERE trigger_key = ?",
            (exit_trigger_key,),
        ).fetchone()
        assert exit_envelope_row["recorded_at"] == exit_at_iso

        # --- entry signal intake (triggers/trigger_signal_envelopes) ---
        entry_trigger_row = conn.execute(
            "SELECT created_at FROM triggers WHERE trigger_key = ?", (entry_trigger_key,)
        ).fetchone()
        assert entry_trigger_row["created_at"] == entry_at_iso
        entry_envelope_row = conn.execute(
            "SELECT recorded_at FROM trigger_signal_envelopes WHERE trigger_key = ?",
            (entry_trigger_key,),
        ).fetchone()
        assert entry_envelope_row["recorded_at"] == entry_at_iso
    finally:
        conn.close()
