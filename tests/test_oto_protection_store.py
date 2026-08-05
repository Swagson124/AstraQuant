"""OTO protective-order lifecycle contracts and production writer tests."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config
from tradebot.core.models import (
    Bar,
    Fill,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Signal,
    SignalAction,
    TimeInForce,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission.models import ExpectedChildSpec, ResolvedChildEvidence
from tradebot.execution.admission.oto_protection_models import (
    OtoProtectionConflictError,
    OtoProtectionEvidenceError,
    OtoProtectionExpiryError,
    OtoProtectionLifecycleError,
    OtoProtectionNotFoundError,
    OtoProtectionRecord,
    OtoProtectionStateError,
)
from tradebot.execution.admission.oto_protection_store import (
    OtoProtectionLifecycleStore,
    _scaled_numeric,
)
from tradebot.execution.admission.phase7b_entry_reservation_store import (
    Phase7BEntryReservationStore,
)
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.phase7b_signal_intake_models import RiskPolicySnapshotInput
from tradebot.execution.admission.phase7b_signal_intake_store import Phase7BSignalIntakeStore
from tradebot.execution.admission.phase7b_unit_of_work import UnitOfWorkAlreadyActiveError
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.execution.journal import OrderJournal

_STRATEGY_ID = "spy_oto_materialization"
_SYMBOL = "SPY"
_TIMEFRAME = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
_BAR_START = datetime(2026, 8, 4, 14, 15, tzinfo=UTC)
_BAR_END = datetime(2026, 8, 4, 14, 30, tzinfo=UTC)


@dataclass
class OtoRuntimeCase:
    """A migrated OTO chain created exclusively through production writers."""

    db_path: Path
    conn: sqlite3.Connection
    journal: OrderJournal
    parent_client_order_id: str
    child_client_order_id: str
    entry_reservation_id: str
    contingent_authorization_id: str
    expected_child_spec_id: str
    opening_fill_id: str
    strategy_id: str
    expires_at: datetime
    _t2a_prepared: bool = False
    _prepared: bool = False

    def run_signal_t1_entry_t2a(self) -> None:
        if self._t2a_prepared:
            return
        signal = Signal(
            strategy_id=self.strategy_id,
            symbol=_SYMBOL,
            timeframe=_TIMEFRAME,
            action=SignalAction.ENTER_LONG,
            decision_time=_BAR_END,
            reason="production OTO materialization fixture",
        )
        bar = Bar(
            symbol=_SYMBOL,
            timeframe=_TIMEFRAME,
            start=_BAR_START,
            end=_BAR_END,
            open=449.0,
            high=451.0,
            low=448.0,
            close=450.0,
            volume=10_000.0,
        )
        intake = Phase7BSignalIntakeStore(self.conn).record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=RiskPolicySnapshotInput(
                evaluator_version=1, policy=load_risk_config(DEFAULT_CONFIG_DIR)
            ),
            economic_expiry_at=_BAR_END + timedelta(hours=1),
        )
        admission = AdmissionStore(db_path=self.db_path)
        admission.t1_decision_and_initial_reservation(
            trigger_key=intake.trigger_key,
            trigger_type="strategy_signal",
            decision_state="ADMITTED",
            entry_reservation={
                "entry_reservation_id": self.entry_reservation_id,
                "position_episode_id": None,
                "strategy_id": self.strategy_id,
                "symbol": _SYMBOL,
                "quantity_scale": 0,
                "price_scale": 2,
                "money_scale": 2,
                "original_quantity": 10,
                "max_limit_price": 45_000,
                "original_notional": 450_000,
                "original_risk_amount": 5_000,
                "expires_at": (_BAR_END + timedelta(days=2)).isoformat(),
            },
        )
        Phase7BEntryReservationStore(self.conn).admit_entry_reservation(self.entry_reservation_id)
        actual_expected_id = admission.t2a_presubmit_admission(
            entry_reservation_id=self.entry_reservation_id,
            contingent_authorization_id=self.contingent_authorization_id,
            parent_client_order_id=self.parent_client_order_id,
            canonical_identity=build_canonical_identity(
                self.strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END
            ),
            strategy_id=self.strategy_id,
            symbol=_SYMBOL,
            quantity=10.0,
            limit_price=450.0,
            time_in_force="day",
            expected_child=ExpectedChildSpec(
                parent_client_order_id=self.parent_client_order_id,
                symbol=_SYMBOL,
                max_quantity=10,
                quantity_scale=0,
                stop_price=40_000,
                price_scale=2,
                order_type="stop",
                time_in_force="day",
            ),
        )
        assert actual_expected_id == self.expected_child_spec_id
        self._t2a_prepared = True

    def run_signal_t1_entry_t2a_t2b(self) -> None:
        if self._prepared:
            return
        self.run_signal_t1_entry_t2a()
        admission = AdmissionStore(db_path=self.db_path)
        outcome = admission.t2b_response_ingestion(
            parent_client_order_id=self.parent_client_order_id,
            parent_broker_order_id="broker-parent-1",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[
                ResolvedChildEvidence(
                    child_client_order_id=self.child_client_order_id,
                    broker_child_order_id="broker-child-1",
                    symbol=_SYMBOL,
                    side="sell",
                    quantity=10,
                    quantity_scale=0,
                    stop_price=40_000,
                    price_scale=2,
                    order_type="stop",
                    time_in_force="day",
                    status="held",
                    evidence="production fixture synchronous OTO response",
                )
            ],
        )
        assert outcome.outcome.value == "resolved"
        self._prepared = True

    def filled_parent_order(self) -> Order:
        return Order(
            client_order_id=self.parent_client_order_id,
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=10.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.DAY,
            status=OrderStatus.FILLED,
            limit_price=450.0,
            broker_order_id="broker-parent-1",
            filled_quantity=10.0,
            filled_avg_price=450.0,
            submitted_at=_BAR_END,
            updated_at=_BAR_END + timedelta(minutes=1),
        )

    def opening_fill(self) -> Fill:
        return Fill(
            client_order_id=self.parent_client_order_id,
            fill_id=self.opening_fill_id,
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=10.0,
            price=450.0,
            filled_at=_BAR_END + timedelta(minutes=1),
        )

    def live_child_order(self) -> Order:
        return Order(
            client_order_id=self.child_client_order_id,
            symbol=_SYMBOL,
            side=OrderSide.SELL,
            quantity=10.0,
            order_type=OrderType.STOP,
            time_in_force=TimeInForce.DAY,
            status=OrderStatus.SUBMITTED,
            stop_price=400.0,
            broker_order_id="broker-child-1",
            submitted_at=_BAR_END,
            updated_at=_BAR_END + timedelta(minutes=1),
        )

    def row(self, table: str, key: str) -> sqlite3.Row:
        key_columns = {
            "entry_reservations": "entry_reservation_id",
            "position_episodes": "position_episode_id",
            "close_reservations": "close_reservation_id",
            "protective_stops": "protective_stop_id",
        }
        row = self.conn.execute(
            f"SELECT * FROM {table} WHERE {key_columns[table]} = ?", (key,)
        ).fetchone()
        assert row is not None
        return row

    def materialize(self):
        return OtoProtectionLifecycleStore(self.conn).materialize_from_entry_fill(
            parent_client_order_id=self.parent_client_order_id,
            opening_fill_id=self.opening_fill_id,
            expires_at=self.expires_at,
        )

    def prepare_filled_chain(self) -> None:
        """Run the production admission path and journal live fill evidence."""

        self.run_signal_t1_entry_t2a_t2b()
        self.journal.record_order(
            self.filled_parent_order(),
            build_canonical_identity(self.strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END),
            self.strategy_id,
        )
        self.journal.record_fill(self.opening_fill())
        self.journal.record_order(
            self.live_child_order(),
            f"{self.strategy_id}|{_SYMBOL}|sell|oto-child",
            self.strategy_id,
        )


@pytest.fixture
def oto_runtime_case(tmp_path: Path) -> OtoRuntimeCase:
    db_path = tmp_path / "journal.sqlite3"
    conn = open_connection(db_path)
    init_schema(conn)
    migrate_phase7b_schema(conn)
    strategy_id = _STRATEGY_ID
    parent_client_order_id = generate_client_order_id(strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END)
    case = OtoRuntimeCase(
        db_path=db_path,
        conn=conn,
        journal=OrderJournal(db_path),
        parent_client_order_id=parent_client_order_id,
        child_client_order_id="broker-child-client-1",
        entry_reservation_id="er-oto-materialization-1",
        contingent_authorization_id="cpa-er-oto-materialization-1",
        expected_child_spec_id=(
            __import__(
                "tradebot.core.identity", fromlist=["build_expected_child_spec_id"]
            ).build_expected_child_spec_id(parent_client_order_id, "stop_child")
        ),
        opening_fill_id="fill-parent-1",
        strategy_id=strategy_id,
        expires_at=datetime.now(UTC) + timedelta(hours=1),
    )
    yield case
    conn.close()


@pytest.fixture
def valid_record_kwargs() -> dict[str, object]:
    return {
        "position_episode_id": "pe-1",
        "entry_reservation_id": "er-1",
        "contingent_authorization_id": "cpa-1",
        "expected_child_spec_id": "ecs-1",
        "parent_client_order_id": "tb-parent-1",
        "opening_fill_id": "fill-1",
        "child_client_order_id": "tb-child-1",
        "close_reservation_id": "cr-1",
        "protective_stop_id": "ps-1",
        "strategy_id": "spy_mean_reversion",
        "symbol": "SPY",
        "covered_quantity": 100,
        "quantity_scale": 0,
        "stop_price": 50000,
        "price_scale": 2,
        "expires_at": datetime(2026, 8, 4, 12, tzinfo=UTC),
    }


def test_oto_protection_record_is_frozen(valid_record_kwargs):
    record = OtoProtectionRecord(**valid_record_kwargs)

    with pytest.raises(ValidationError):
        record.covered_quantity = 0


@pytest.mark.parametrize(
    "error_type",
    [
        OtoProtectionNotFoundError,
        OtoProtectionEvidenceError,
        OtoProtectionStateError,
        OtoProtectionConflictError,
        OtoProtectionExpiryError,
    ],
)
def test_oto_protection_errors_share_the_lifecycle_base(error_type):
    assert issubclass(error_type, OtoProtectionLifecycleError)


def test_materializes_complete_oto_protection_chain_using_production_writers(
    oto_runtime_case,
):
    case = oto_runtime_case
    case.prepare_filled_chain()

    record = case.materialize()

    assert record.child_client_order_id == case.child_client_order_id
    assert case.row("entry_reservations", case.entry_reservation_id)["state"] == "FILLED"
    assert case.row("position_episodes", record.position_episode_id)["state"] == "OPEN"
    assert case.row("close_reservations", record.close_reservation_id)["state"] == "CLAIMED"
    assert case.row("protective_stops", record.protective_stop_id)["state"] == "ACTIVE"


def test_parent_canonical_identity_mismatch_is_rejected_before_every_write(
    oto_runtime_case,
):
    case = oto_runtime_case
    case.prepare_filled_chain()
    case.conn.execute(
        "UPDATE orders SET canonical_identity = 'wrong' WHERE client_order_id = ?",
        (case.parent_client_order_id,),
    )
    case.conn.commit()
    writes: list[str] = []
    case.conn.set_trace_callback(
        lambda sql: (
            writes.append(sql)
            if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))
            else None
        )
    )

    with pytest.raises(OtoProtectionEvidenceError):
        case.materialize()

    assert writes == []


def test_claimed_entry_before_t2b_is_rejected_before_every_write(oto_runtime_case):
    case = oto_runtime_case
    case.run_signal_t1_entry_t2a()
    case.journal.record_order(
        case.filled_parent_order(),
        build_canonical_identity(case.strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END),
        case.strategy_id,
    )
    case.journal.record_fill(case.opening_fill())
    writes: list[str] = []
    case.conn.set_trace_callback(
        lambda sql: (
            writes.append(sql)
            if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))
            else None
        )
    )

    with pytest.raises(OtoProtectionStateError):
        case.materialize()

    assert writes == []


@pytest.mark.parametrize(
    "value",
    [True, "not-numeric", float("nan"), float("inf"), float("-inf"), -0.0],
)
def test_scaled_economics_reject_noncanonical_runtime_values(value):
    with pytest.raises(OtoProtectionEvidenceError):
        _scaled_numeric("evidence", value, 2, positive=False)


@pytest.mark.parametrize(
    ("sql", "value"),
    [
        (
            "UPDATE orders SET quantity = ? WHERE client_order_id = ?",
            10.5,
        ),
        (
            "UPDATE fills SET quantity = ? WHERE fill_id = ?",
            11.0,
        ),
        (
            "UPDATE orders SET filled_avg_price = ? WHERE client_order_id = ?",
            449.0,
        ),
    ],
    ids=["wrong-scale", "overfill", "inconsistent-average"],
)
def test_invalid_exact_economics_are_rejected_before_every_write(oto_runtime_case, sql, value):
    case = oto_runtime_case
    case.prepare_filled_chain()
    key = case.opening_fill_id if "fills" in sql else case.parent_client_order_id
    case.conn.execute(sql, (value, key))
    case.conn.commit()
    writes: list[str] = []
    case.conn.set_trace_callback(
        lambda statement: (
            writes.append(statement)
            if statement.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))
            else None
        )
    )

    with pytest.raises(OtoProtectionEvidenceError):
        case.materialize()

    assert writes == []


def test_exact_replay_returns_same_record_with_zero_sql_writes(oto_runtime_case):
    case = oto_runtime_case
    case.prepare_filled_chain()
    first = case.materialize()
    writes: list[str] = []
    case.conn.set_trace_callback(
        lambda sql: (
            writes.append(sql)
            if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))
            else None
        )
    )

    second = case.materialize()

    assert second == first
    assert writes == []


@pytest.mark.parametrize("field", ["opening_fill_id", "expires_at"])
def test_replay_requires_exact_fill_and_expiry(oto_runtime_case, field):
    case = oto_runtime_case
    case.prepare_filled_chain()
    case.materialize()
    kwargs = {
        "parent_client_order_id": case.parent_client_order_id,
        "opening_fill_id": case.opening_fill_id,
        "expires_at": case.expires_at,
    }
    kwargs[field] = (
        "different-fill"
        if field == "opening_fill_id"
        else case.expires_at + timedelta(microseconds=1)
    )

    with pytest.raises(OtoProtectionConflictError):
        OtoProtectionLifecycleStore(case.conn).materialize_from_entry_fill(**kwargs)


@pytest.mark.parametrize(
    "expires_at",
    [
        datetime(2026, 8, 5, 12),
        datetime(2026, 8, 5, 12).astimezone(),
        datetime(2020, 1, 1, tzinfo=UTC),
    ],
)
def test_first_materialization_rejects_noncanonical_or_expired_expiry(oto_runtime_case, expires_at):
    case = oto_runtime_case
    case.prepare_filled_chain()

    with pytest.raises(OtoProtectionExpiryError):
        OtoProtectionLifecycleStore(case.conn).materialize_from_entry_fill(
            parent_client_order_id=case.parent_client_order_id,
            opening_fill_id=case.opening_fill_id,
            expires_at=expires_at,
        )


def test_materialization_owns_one_begin_immediate_and_restores_foreign_keys(
    oto_runtime_case,
):
    case = oto_runtime_case
    case.prepare_filled_chain()
    case.conn.execute("PRAGMA foreign_keys = OFF")
    statements: list[str] = []
    case.conn.set_trace_callback(statements.append)

    case.materialize()

    begins = [sql for sql in statements if sql.strip().upper() == "BEGIN IMMEDIATE"]
    assert begins == ["BEGIN IMMEDIATE"]
    assert case.conn.execute("PRAGMA foreign_keys").fetchone()[0] == 0


def test_materialization_rejects_active_caller_transaction(oto_runtime_case):
    case = oto_runtime_case
    case.prepare_filled_chain()
    case.conn.execute("BEGIN")
    try:
        with pytest.raises(UnitOfWorkAlreadyActiveError):
            case.materialize()
    finally:
        case.conn.rollback()
