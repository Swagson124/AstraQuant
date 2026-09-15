"""OTO protective-order lifecycle contracts and production writer tests."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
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
    Position,
    Signal,
    SignalAction,
    TimeInForce,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission import phase7d_schema, phase7e_admission_verdict_schema
from tradebot.execution.admission.execution_lifecycle_models import (
    ExecutionLifecycleConflictError,
    ExecutionLifecycleEvidenceError,
    ExecutionLifecycleNotFoundError,
    ExecutionLifecycleStateError,
)
from tradebot.execution.admission.execution_lifecycle_store import ExecutionLifecycleStore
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
    _raise_translated_integrity_error,
    _row_exists,
    _scaled_numeric,
)
from tradebot.execution.admission.phase7b_attempt_store import Phase7BAttemptStore
from tradebot.execution.admission.phase7b_close_reservation_store import (
    Phase7BCloseReservationStore,
)
from tradebot.execution.admission.phase7b_entry_reservation_store import (
    Phase7BEntryReservationStore,
)
from tradebot.execution.admission.phase7b_schema import (
    migrate_phase7b_partial_entry_protection_v7,
    migrate_phase7b_schema,
)
from tradebot.execution.admission.phase7b_signal_intake_models import RiskPolicySnapshotInput
from tradebot.execution.admission.phase7b_signal_intake_store import Phase7BSignalIntakeStore
from tradebot.execution.admission.phase7b_unit_of_work import UnitOfWorkAlreadyActiveError
from tradebot.execution.admission.phase8_execution_schema import (
    migrate_phase8_execution_schema,
    migrate_phase8_execution_schema_v2,
    migrate_phase8_execution_schema_v3,
    migrate_phase8_execution_schema_v4,
    migrate_phase8_execution_schema_v5,
    migrate_phase8_execution_schema_v6,
    migrate_phase8_execution_schema_v7,
    migrate_phase8_execution_schema_v8,
    migrate_phase8_execution_schema_v9,
)
from tradebot.execution.admission.risk_context_service import (
    AdmissionVerdict,
    _build_canonical_verdict_content,
    _persist_executable_entry_protective_spec_using_connection,
    _persist_verdict_using_connection,
)
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.broker_position_stop_provenance_adapter import (
    BrokerPositionStopProvenanceAdapter,
    BrokerPositionStopProvenanceUnresolvedError,
)
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.execution.journal import OrderJournal

_STRATEGY_ID = "spy_oto_materialization"
_SYMBOL = "SPY"
_TIMEFRAME = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
_BAR_START = datetime(2026, 8, 4, 14, 15, tzinfo=UTC)
_BAR_END = datetime(2026, 8, 4, 14, 30, tzinfo=UTC)


class _CreationOnlyBroker:
    """Fails loudly if ordinary-reservation creation unexpectedly reads a broker."""

    def get_account(self):
        raise AssertionError("creation-only close reservation must not read broker evidence")

    def get_positions(self):
        raise AssertionError("creation-only close reservation must not read broker evidence")

    def list_open_orders(self):
        raise AssertionError("creation-only close reservation must not read broker evidence")


_OPTIMIZED_PROBE = """
import importlib.util
import os
import sys
from pathlib import Path

root = Path.cwd()
sys.path.insert(0, str(root / "src"))
spec = importlib.util.spec_from_file_location(
    "oto_probe_fixture", root / "tests" / "test_oto_protection_store.py"
)
if spec is None or spec.loader is None:
    raise RuntimeError("unable to load isolated OTO probe fixture")
fixture_module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = fixture_module
spec.loader.exec_module(fixture_module)
case_generator = fixture_module.oto_runtime_case.__wrapped__(Path(os.environ["OTO_PROBE_DIR"]))
case = next(case_generator)
scenario = os.environ["OTO_SCENARIO"]
if os.environ.get("OTO_PROBE_CHILD") != "1":
    raise RuntimeError("OTO probe must run only as an isolated child process")
try:
    if scenario == "overfill":
        case.mutate("fill_total_mismatch")
        expected_error = fixture_module.OtoProtectionEvidenceError
    elif scenario == "terminal_child":
        case.mutate("child_terminal")
        expected_error = fixture_module.OtoProtectionStateError
    elif scenario == "partial_chain":
        case.prepare_filled_chain()
        case.seed_conflicting_partial_row("episode")
        expected_error = fixture_module.OtoProtectionConflictError
    elif scenario == "conflicting_replay":
        case.prepare_filled_chain()
        case.materialize()
        expected_error = fixture_module.OtoProtectionConflictError
    else:
        raise RuntimeError(f"unknown probe scenario: {scenario!r}")
    before = case.snapshot_business_tables()
    try:
        if scenario == "conflicting_replay":
            fixture_module.OtoProtectionLifecycleStore(case.conn).materialize_from_entry_fill(
                parent_client_order_id=case.parent_client_order_id,
                opening_fill_id=case.opening_fill_id,
                expires_at=case.expires_at + fixture_module.timedelta(microseconds=1),
            )
        else:
            case.materialize()
    except expected_error:
        pass
    else:
        raise RuntimeError(f"{scenario} did not fail closed")
    if case.snapshot_business_tables() != before:
        raise RuntimeError(f"{scenario} mutated business tables")
finally:
    try:
        next(case_generator)
    except StopIteration:
        pass
"""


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
        _seed_phase8_admission_evidence(case=self, trigger_key=intake.trigger_key)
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
                limit_price=None,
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
                    limit_price=None,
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

    def broker_position(self, quantity: float = 10.0) -> Position:
        """Return the canonical broker position matching the opening fill."""

        return Position(
            symbol=_SYMBOL,
            quantity=quantity,
            avg_entry_price=450.0,
            current_price=451.0,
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

    def snapshot_business_tables(self) -> dict[str, list[tuple[object, ...]]]:
        """Return a literal, ordered snapshot around a failed materialization."""

        tables = (
            "orders",
            "fills",
            "entry_reservations",
            "position_episodes",
            "contingent_protective_authorizations",
            "oto_expected_children",
            "oto_children",
            "close_reservations",
            "protective_stops",
        )
        return {
            table: [tuple(row) for row in self.conn.execute(f"SELECT * FROM {table} ORDER BY 1")]
            for table in tables
        }

    def mutate(self, mutation: str) -> None:
        """Inject durable corruption after the production chain is otherwise complete."""

        self.prepare_filled_chain()
        if mutation == "missing_opening_fill":
            self.conn.execute("DELETE FROM fills WHERE fill_id = ?", (self.opening_fill_id,))
        elif mutation == "fill_wrong_parent":
            self.conn.execute("PRAGMA foreign_keys = OFF")
            self.conn.execute(
                "UPDATE fills SET client_order_id = 'other-parent' WHERE fill_id = ?",
                (self.opening_fill_id,),
            )
            self.conn.commit()
            self.conn.execute("PRAGMA foreign_keys = ON")
            return
        elif mutation == "fill_wrong_side":
            self.conn.execute(
                "UPDATE fills SET side = 'sell' WHERE fill_id = ?", (self.opening_fill_id,)
            )
        elif mutation == "fill_total_mismatch":
            self.conn.execute(
                "UPDATE fills SET quantity = 11 WHERE fill_id = ?", (self.opening_fill_id,)
            )
        elif mutation == "parent_missing_broker_id":
            self.conn.execute(
                "UPDATE orders SET broker_order_id = NULL WHERE client_order_id = ?",
                (self.parent_client_order_id,),
            )
        elif mutation == "parent_noncanonical_avg_price":
            self.conn.execute(
                "UPDATE orders SET filled_avg_price = 449 WHERE client_order_id = ?",
                (self.parent_client_order_id,),
            )
        elif mutation == "cpa_not_converted":
            self.conn.execute(
                "UPDATE contingent_protective_authorizations SET state = 'RELEASED' "
                "WHERE contingent_authorization_id = ?",
                (self.contingent_authorization_id,),
            )
        elif mutation == "cpa_wrong_episode":
            self.conn.execute("PRAGMA foreign_keys = OFF")
            self.conn.execute(
                "UPDATE contingent_protective_authorizations SET position_episode_id = 'pe-other' "
                "WHERE contingent_authorization_id = ?",
                (self.contingent_authorization_id,),
            )
            self.conn.commit()
            self.conn.execute("PRAGMA foreign_keys = ON")
            return
        elif mutation == "child_unresolved":
            self.conn.execute(
                "DELETE FROM oto_children WHERE expected_child_spec_id = ?",
                (self.expected_child_spec_id,),
            )
        elif mutation == "child_held":
            self.conn.execute(
                "UPDATE orders SET status = 'held' WHERE client_order_id = ?",
                (self.child_client_order_id,),
            )
        elif mutation == "child_terminal":
            self.conn.execute(
                "UPDATE orders SET status = 'canceled' WHERE client_order_id = ?",
                (self.child_client_order_id,),
            )
        elif mutation == "child_wrong_stop":
            self.conn.execute(
                "UPDATE orders SET stop_price = 399 WHERE client_order_id = ?",
                (self.child_client_order_id,),
            )
        elif mutation == "child_incomplete_coverage":
            self.conn.execute(
                "UPDATE orders SET quantity = 9 WHERE client_order_id = ?",
                (self.child_client_order_id,),
            )
        elif mutation == "prior_exit_obligation":
            record = self.materialize()
            self.conn.execute(
                "UPDATE close_reservations SET expires_at = ? " "WHERE close_reservation_id = ?",
                ((self.expires_at + timedelta(seconds=1)).isoformat(), record.close_reservation_id),
            )
        elif mutation == "protective_stop_terminal":
            record = self.materialize()
            self.conn.execute(
                "UPDATE protective_stops SET state = 'CANCELED' WHERE protective_stop_id = ?",
                (record.protective_stop_id,),
            )
        elif mutation == "child_terminal_after_materialization":
            self.materialize()
            self.conn.execute(
                "UPDATE orders SET status = 'canceled' WHERE client_order_id = ?",
                (self.child_client_order_id,),
            )
        elif mutation == "cpa_terminal_after_materialization":
            self.materialize()
            self.conn.execute(
                "UPDATE contingent_protective_authorizations SET state = 'RELEASED' "
                "WHERE contingent_authorization_id = ?",
                (self.contingent_authorization_id,),
            )
        else:
            raise ValueError(f"unknown mutation {mutation!r}")
        self.conn.commit()

    def prepare_multi_fill_chain(self) -> None:
        """Run the production admission path with two real BUY fills (4 + 6

        @ $450) summing to the parent's recorded filled quantity, so replay
        revalidation exercises the true weighted-average aggregate path
        instead of a single trivially-equal fill.
        """

        self.run_signal_t1_entry_t2a_t2b()
        self.journal.record_order(
            self.filled_parent_order(),
            build_canonical_identity(self.strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END),
            self.strategy_id,
        )
        self.journal.record_fill(
            Fill(
                client_order_id=self.parent_client_order_id,
                fill_id=self.opening_fill_id,
                symbol=_SYMBOL,
                side=OrderSide.BUY,
                quantity=4.0,
                price=450.0,
                filled_at=_BAR_END + timedelta(minutes=1),
            )
        )
        self.journal.record_fill(
            Fill(
                client_order_id=self.parent_client_order_id,
                fill_id="fill-parent-2",
                symbol=_SYMBOL,
                side=OrderSide.BUY,
                quantity=6.0,
                price=450.0,
                filled_at=_BAR_END + timedelta(minutes=2),
            )
        )
        self.journal.record_order(
            self.live_child_order(),
            f"{self.parent_client_order_id}|stop_child",
            self.strategy_id,
        )

    def mutate_after_materialization(self, mutation: str) -> None:
        """Corrupt real durable parent/fill evidence only after a first

        production materialization has already completed, proving replay
        rechecks the same exact aggregate economics as first materialization
        rather than trusting a stale ACTIVE record.
        """

        self.prepare_filled_chain()
        self.materialize()
        if mutation == "extra_fill_overfill":
            self.journal.record_fill(
                Fill(
                    client_order_id=self.parent_client_order_id,
                    fill_id="fill-parent-extra",
                    symbol=_SYMBOL,
                    side=OrderSide.BUY,
                    quantity=2.0,
                    price=450.0,
                    filled_at=_BAR_END + timedelta(minutes=3),
                )
            )
            return
        if mutation == "fill_quantity_underfill":
            self.conn.execute(
                "UPDATE fills SET quantity = 6 WHERE fill_id = ?", (self.opening_fill_id,)
            )
        elif mutation == "parent_avg_price_disagrees":
            self.conn.execute(
                "UPDATE orders SET filled_avg_price = 449 WHERE client_order_id = ?",
                (self.parent_client_order_id,),
            )
        elif mutation == "fill_wrong_side":
            self.conn.execute(
                "UPDATE fills SET side = 'sell' WHERE fill_id = ?", (self.opening_fill_id,)
            )
        elif mutation == "fill_wrong_symbol":
            self.conn.execute(
                "UPDATE fills SET symbol = 'QQQ' WHERE fill_id = ?", (self.opening_fill_id,)
            )
        elif mutation == "fill_wrong_parent_anchor":
            self.conn.execute("PRAGMA foreign_keys = OFF")
            self.conn.execute(
                "UPDATE fills SET client_order_id = 'other-parent' WHERE fill_id = ?",
                (self.opening_fill_id,),
            )
            self.conn.commit()
            self.conn.execute("PRAGMA foreign_keys = ON")
            return
        else:
            raise ValueError(f"unknown post-materialization mutation {mutation!r}")
        self.conn.commit()

    def create_competing_strategy_exit(self) -> str:
        """Create a real ordinary exit reservation against the OTO episode."""

        record = self.materialize()
        decision_time = _BAR_END + timedelta(minutes=15)
        signal = Signal(
            strategy_id=self.strategy_id,
            symbol=_SYMBOL,
            timeframe=_TIMEFRAME,
            action=SignalAction.EXIT_LONG,
            decision_time=decision_time,
            reason="production competing ordinary exit",
        )
        bar = Bar(
            symbol=_SYMBOL,
            timeframe=_TIMEFRAME,
            start=decision_time - timedelta(minutes=15),
            end=decision_time,
            open=450.0,
            high=451.0,
            low=449.0,
            close=450.0,
            volume=10_000.0,
        )
        intake = Phase7BSignalIntakeStore(self.conn).record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=RiskPolicySnapshotInput(
                evaluator_version=1, policy=load_risk_config(DEFAULT_CONFIG_DIR)
            ),
            economic_expiry_at=decision_time + timedelta(hours=1),
        )
        reservation = Phase7BCloseReservationStore(
            self.conn, _CreationOnlyBroker()
        ).create_strategy_exit_reservation(
            trigger_key=intake.trigger_key,
            position_episode_id=record.position_episode_id,
            strategy_id=self.strategy_id,
            symbol=_SYMBOL,
            quantity_scale=record.quantity_scale,
            granted_quantity=record.covered_quantity,
            price_scale=record.price_scale,
            expires_at=self.expires_at,
            parent_entry_reservation_id=self.entry_reservation_id,
        )
        return reservation.close_reservation_id

    def seed_conflicting_partial_row(self, partial_row: str) -> None:
        """Corrupt a completed chain to model a crash between lifecycle writes."""

        record = self.materialize()
        self.conn.execute("PRAGMA foreign_keys = OFF")
        if partial_row == "episode":
            self.conn.execute(
                "DELETE FROM protective_stops WHERE protective_stop_id = ?",
                (record.protective_stop_id,),
            )
            self.conn.execute(
                "DELETE FROM close_reservations WHERE close_reservation_id = ?",
                (record.close_reservation_id,),
            )
        elif partial_row == "close_reservation":
            self.conn.execute(
                "DELETE FROM protective_stops WHERE protective_stop_id = ?",
                (record.protective_stop_id,),
            )
            self.conn.execute(
                "DELETE FROM position_episodes WHERE position_episode_id = ?",
                (record.position_episode_id,),
            )
        elif partial_row == "protective_stop":
            self.conn.execute(
                "DELETE FROM position_episodes WHERE position_episode_id = ?",
                (record.position_episode_id,),
            )
            self.conn.execute(
                "DELETE FROM close_reservations WHERE close_reservation_id = ?",
                (record.close_reservation_id,),
            )
        else:
            raise ValueError(f"unknown partial row {partial_row!r}")
        self.conn.commit()
        self.conn.execute("PRAGMA foreign_keys = ON")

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
            f"{self.parent_client_order_id}|stop_child",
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
    _upgrade_oto_case_to_phase8_v6(case)
    yield case
    conn.close()


def _upgrade_oto_case_to_phase8_v6(case: OtoRuntimeCase) -> None:
    """Apply the exact runtime predecessor chain required by v6 authority."""
    if (
        case.conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version = 'phase_8_execution_v6'"
        ).fetchone()
        is not None
    ):
        return
    phase7d_schema.migrate_phase7d_schema(case.conn)
    phase7d_schema.migrate_phase7d_schema_v2(case.conn)
    phase7d_schema.migrate_phase7d_schema_v3(case.conn)
    phase7d_schema.migrate_phase7d_schema_v4(case.conn)
    phase7d_schema.migrate_phase7d_schema_v5(case.conn)
    phase7d_schema.migrate_phase7d_schema_v6(case.conn)
    phase7d_schema.migrate_phase7d_schema_v7(case.conn)
    migrate_phase7b_schema(case.conn)
    phase7e_admission_verdict_schema.migrate_phase7e_schema(case.conn)
    phase7e_admission_verdict_schema.migrate_phase7e_schema_v2(case.conn)
    phase7e_admission_verdict_schema.migrate_phase7e_schema_v3(case.conn)
    migrate_phase8_execution_schema(case.conn)
    migrate_phase8_execution_schema_v2(case.conn)
    migrate_phase8_execution_schema_v3(case.conn)
    migrate_phase8_execution_schema_v4(case.conn)
    migrate_phase8_execution_schema_v5(case.conn, config_dir=DEFAULT_CONFIG_DIR)
    migrate_phase8_execution_schema_v6(case.conn, config_dir=DEFAULT_CONFIG_DIR)


def _upgrade_oto_case_to_phase8_v3(case: OtoRuntimeCase) -> None:
    """Compatibility name for older tests; authority is now v6, never v3."""
    _upgrade_oto_case_to_phase8_v6(case)


def _seed_phase8_admission_evidence(*, case: OtoRuntimeCase, trigger_key: str) -> None:
    """Write v5 executable evidence through the production verdict writers."""
    attempt = Phase7BAttemptStore(case.conn).claim_attempt(
        trigger_key=trigger_key,
        ownership_token=f"phase8-oto-{case.entry_reservation_id}",
        lease_duration_us=60_000_000,
    )
    policy = case.conn.execute(
        "SELECT policy_hash, schema_version, evaluator_version "
        "FROM risk_policy_snapshots ORDER BY first_recorded_at LIMIT 1"
    ).fetchone()
    reservation = case.conn.execute(
        "SELECT original_quantity, max_limit_price, price_scale FROM entry_reservations "
        "WHERE entry_reservation_id = ?",
        (case.entry_reservation_id,),
    ).fetchone()
    if policy is None or reservation is None:
        raise AssertionError("production OTO fixture did not persist Phase 7 admission evidence")
    canonical_json, verdict_hash = _build_canonical_verdict_content(
        trigger_key=trigger_key,
        policy_hash=policy["policy_hash"],
        policy_schema_version=policy["schema_version"],
        evaluator_version=policy["evaluator_version"],
        account_snapshot_identity="fixture-account-oto",
        exposure_ledger_snapshot_identity="fixture-ledger-oto",
        market_context_bar_identity="fixture-bar-oto",
        candidate_symbol=_SYMBOL,
        candidate_quantity_scaled=reservation["original_quantity"],
        candidate_notional_scaled=reservation["original_quantity"] * reservation["max_limit_price"],
        candidate_risk_amount_scaled=1,
        quantity_scale=0,
        price_scale=reservation["price_scale"],
        money_scale=4,
        guard_findings=(),
        outcome="ADMITTED",
        rejection_reason=None,
        entry_reservation_id=case.entry_reservation_id,
        contingent_authorization_id=case.contingent_authorization_id,
        control_epoch_id=None,
        liquidation_batch_id=None,
        atr_evidence_identity=None,
        atr_evidence_acquired_at=None,
        atr_stable_evidence_identity=None,
        evaluated_at=_BAR_END,
    )
    from tradebot.core.identity import build_admission_verdict_id

    verdict = AdmissionVerdict(
        verdict_id=build_admission_verdict_id(trigger_key),
        trigger_key=trigger_key,
        attempt_id=attempt.attempt_id,
        policy_hash=policy["policy_hash"],
        policy_schema_version=policy["schema_version"],
        evaluator_version=policy["evaluator_version"],
        account_snapshot_identity="fixture-account-oto",
        exposure_ledger_snapshot_identity="fixture-ledger-oto",
        market_context_bar_identity="fixture-bar-oto",
        candidate_symbol=_SYMBOL,
        candidate_quantity_scaled=reservation["original_quantity"],
        candidate_notional_scaled=reservation["original_quantity"] * reservation["max_limit_price"],
        candidate_risk_amount_scaled=1,
        quantity_scale=0,
        price_scale=reservation["price_scale"],
        money_scale=4,
        guard_findings=(),
        outcome="ADMITTED",
        rejection_reason=None,
        entry_reservation_id=case.entry_reservation_id,
        contingent_authorization_id=case.contingent_authorization_id,
        control_epoch_id=None,
        liquidation_batch_id=None,
        atr_evidence_identity=None,
        atr_evidence_acquired_at=None,
        atr_stable_evidence_identity=None,
        canonical_json=canonical_json,
        verdict_hash=verdict_hash,
        evaluated_at=_BAR_END,
    )
    _persist_verdict_using_connection(case.conn, verdict)
    _persist_executable_entry_protective_spec_using_connection(
        case.conn,
        trigger_key=trigger_key,
        verdict=verdict,
        entry_reservation_id=case.entry_reservation_id,
        contingent_authorization_id=case.contingent_authorization_id,
        parent_client_order_id=case.parent_client_order_id,
        canonical_identity=build_canonical_identity(
            case.strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END
        ),
        strategy_id=case.strategy_id,
        symbol=_SYMBOL,
        quantity_scale=0,
        price_scale=reservation["price_scale"],
        entry_quantity_scaled=reservation["original_quantity"],
        entry_limit_price_scaled=reservation["max_limit_price"],
        protective_stop_price_scaled=40_000,
        config_dir=DEFAULT_CONFIG_DIR,
    )
    case.conn.commit()


def test_execution_lifecycle_store_accepts_exact_v6_authority(oto_runtime_case):
    """A valid newest schema must not be replayed through v3's old pins."""
    store = ExecutionLifecycleStore(oto_runtime_case.conn)

    assert isinstance(store, ExecutionLifecycleStore)


def test_execution_lifecycle_ingests_full_entry_and_materializes_oto_atomically(
    oto_runtime_case,
):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    event_at = case.opening_fill().filled_at
    store = ExecutionLifecycleStore(case.conn)

    receipt = store.ingest_execution_batch(
        orders=(case.live_child_order(), case.filled_parent_order()),
        fills=(case.opening_fill(),),
        event_at=event_at,
        protection_expires_at=event_at + timedelta(hours=1),
    )

    assert receipt.newly_applied_fill_ids == (case.opening_fill_id,)
    assert len(receipt.materialized_episode_ids) == 1
    assert len(receipt.materialized_protective_stop_ids) == 1
    assert case.row("entry_reservations", case.entry_reservation_id)["state"] == "FILLED"
    close = case.conn.execute("SELECT * FROM close_reservations").fetchone()
    assert close["state"] == "SUBMITTED"
    assert case.conn.execute("SELECT COUNT(*) FROM fills").fetchone()[0] == 1


def test_execution_lifecycle_exact_replay_is_zero_dml(oto_runtime_case):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    event_at = case.opening_fill().filled_at
    store = ExecutionLifecycleStore(case.conn)
    kwargs = dict(
        orders=(case.filled_parent_order(), case.live_child_order()),
        fills=(case.opening_fill(),),
        event_at=event_at,
        protection_expires_at=event_at + timedelta(hours=1),
    )
    first = store.ingest_execution_batch(**kwargs)
    before = case.conn.total_changes

    replay = store.ingest_execution_batch(**kwargs)

    assert case.conn.total_changes == before
    assert replay.batch_id == first.batch_id
    assert replay.is_replay is True
    assert replay.newly_applied_fill_ids == ()


def test_execution_lifecycle_replay_revalidates_current_protective_coverage(
    oto_runtime_case,
):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    event_at = case.opening_fill().filled_at
    kwargs = dict(
        orders=(case.filled_parent_order(), case.live_child_order()),
        fills=(case.opening_fill(),),
        event_at=event_at,
        protection_expires_at=event_at + timedelta(hours=1),
    )
    store = ExecutionLifecycleStore(case.conn)
    store.ingest_execution_batch(**kwargs)
    case.conn.execute("UPDATE protective_stops SET covered_quantity=9")
    case.conn.commit()

    with pytest.raises(ExecutionLifecycleConflictError, match="OTO lifecycle"):
        store.ingest_execution_batch(**kwargs)


def test_execution_lifecycle_protective_fill_closes_episode(oto_runtime_case):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    entry_event = case.opening_fill().filled_at
    store = ExecutionLifecycleStore(case.conn)
    first = store.ingest_execution_batch(
        orders=(case.filled_parent_order(), case.live_child_order()),
        fills=(case.opening_fill(),),
        event_at=entry_event,
        protection_expires_at=entry_event + timedelta(hours=1),
    )
    exit_event = entry_event + timedelta(minutes=15)
    exit_fill = Fill(
        client_order_id=case.child_client_order_id,
        fill_id="fill-child-1",
        symbol=_SYMBOL,
        side=OrderSide.SELL,
        quantity=10.0,
        price=399.0,
        filled_at=exit_event,
    )
    child = case.live_child_order().model_copy(
        update={
            "status": OrderStatus.FILLED,
            "filled_quantity": 10.0,
            "filled_avg_price": 399.0,
            "updated_at": exit_event,
        }
    )

    receipt = store.ingest_execution_batch(
        orders=(child,),
        fills=(exit_fill,),
        event_at=exit_event,
        protection_expires_at=entry_event + timedelta(hours=1),
    )

    assert receipt.closed_episode_ids == first.materialized_episode_ids
    episode = case.conn.execute("SELECT * FROM position_episodes").fetchone()
    close = case.conn.execute("SELECT * FROM close_reservations").fetchone()
    stop = case.conn.execute("SELECT * FROM protective_stops").fetchone()
    assert (episode["state"], episode["closed_at"]) == ("CLOSED", exit_event.isoformat())
    assert (close["state"], close["filled_quantity"], close["remaining_quantity"]) == (
        "FILLED",
        10,
        0,
    )
    assert (stop["state"], stop["covered_quantity"]) == ("SUPERSEDED", 0)


def test_execution_lifecycle_conflicting_fill_rolls_back_every_surface(oto_runtime_case):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    event_at = case.opening_fill().filled_at
    store = ExecutionLifecycleStore(case.conn)
    store.ingest_execution_batch(
        orders=(case.filled_parent_order(), case.live_child_order()),
        fills=(case.opening_fill(),),
        event_at=event_at,
        protection_expires_at=event_at + timedelta(hours=1),
    )
    before = case.snapshot_business_tables()
    conflicting = case.opening_fill().model_copy(update={"price": 449.0})

    with pytest.raises(ExecutionLifecycleConflictError):
        store.ingest_execution_batch(
            orders=(case.filled_parent_order(),),
            fills=(conflicting,),
            event_at=event_at + timedelta(minutes=1),
            protection_expires_at=event_at + timedelta(hours=1),
        )

    assert case.snapshot_business_tables() == before


def test_execution_lifecycle_rejects_unadmitted_order(oto_runtime_case):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    order = Order(
        client_order_id="unadmitted-order",
        symbol=_SYMBOL,
        side=OrderSide.BUY,
        quantity=1.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        status=OrderStatus.SUBMITTED,
        broker_order_id="broker-unadmitted",
        submitted_at=_BAR_END,
        updated_at=_BAR_END,
    )
    with pytest.raises(ExecutionLifecycleNotFoundError):
        ExecutionLifecycleStore(case.conn).ingest_execution_batch(
            orders=(order,),
            fills=(),
            event_at=_BAR_END,
            protection_expires_at=_BAR_END + timedelta(hours=1),
        )


def test_execution_lifecycle_order_only_submission_advances_claimed_entry(oto_runtime_case):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a()
    submitted = case.filled_parent_order().model_copy(
        update={
            "status": OrderStatus.SUBMITTED,
            "filled_quantity": 0.0,
            "filled_avg_price": None,
            "updated_at": _BAR_END,
        }
    )

    ExecutionLifecycleStore(case.conn).ingest_execution_batch(
        orders=(submitted,),
        fills=(),
        event_at=_BAR_END,
        protection_expires_at=_BAR_END + timedelta(hours=1),
    )

    assert case.row("entry_reservations", case.entry_reservation_id)["state"] == "SUBMITTED"
    assert (
        case.conn.execute(
            "SELECT status FROM orders WHERE client_order_id=?", (case.parent_client_order_id,)
        ).fetchone()["status"]
        == "submitted"
    )


def test_execution_lifecycle_partial_then_full_entry_uses_exact_cumulative_fills(
    oto_runtime_case,
):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    first_at = _BAR_END + timedelta(minutes=1)
    first_fill = case.opening_fill().model_copy(update={"quantity": 4.0})
    partial = case.filled_parent_order().model_copy(
        update={
            "status": OrderStatus.PARTIALLY_FILLED,
            "filled_quantity": 4.0,
            "filled_avg_price": 450.0,
            "updated_at": first_at,
        }
    )
    store = ExecutionLifecycleStore(case.conn)

    first_kwargs = dict(
        orders=(partial,),
        fills=(first_fill,),
        event_at=first_at,
        protection_expires_at=first_at + timedelta(hours=1),
    )
    first = store.ingest_execution_batch(**first_kwargs)
    assert first.materialized_episode_ids == ()
    entry = case.row("entry_reservations", case.entry_reservation_id)
    assert (entry["state"], entry["filled_quantity"], entry["remaining_quantity"]) == (
        "PARTIALLY_FILLED",
        4,
        6,
    )

    second_at = first_at + timedelta(minutes=1)
    second_fill = Fill(
        client_order_id=case.parent_client_order_id,
        fill_id="fill-parent-2",
        symbol=_SYMBOL,
        side=OrderSide.BUY,
        quantity=6.0,
        price=450.0,
        filled_at=second_at,
    )
    full = case.filled_parent_order().model_copy(update={"updated_at": second_at})
    second = store.ingest_execution_batch(
        orders=(case.live_child_order(), full),
        fills=(second_fill,),
        event_at=second_at,
        protection_expires_at=first_at + timedelta(hours=1),
    )
    assert len(second.materialized_episode_ids) == 1
    assert (
        case.conn.execute(
            "SELECT COUNT(*) FROM fills WHERE client_order_id=?", (case.parent_client_order_id,)
        ).fetchone()[0]
        == 2
    )
    before = case.conn.total_changes
    replay = store.ingest_execution_batch(**first_kwargs)
    assert case.conn.total_changes == before
    assert replay.batch_id == first.batch_id
    assert replay.is_replay is True


def test_repeated_partial_entry_growth_returns_current_durable_and_child_quantity(
    oto_runtime_case,
):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v6(case)
    migrate_phase8_execution_schema_v7(case.conn)
    migrate_phase8_execution_schema_v8(case.conn)
    migrate_phase8_execution_schema_v9(case.conn)
    migrate_phase7b_partial_entry_protection_v7(case.conn)
    case.run_signal_t1_entry_t2a_t2b()
    first_at = _BAR_END + timedelta(minutes=1)
    first_parent = case.filled_parent_order().model_copy(
        update={
            "status": OrderStatus.PARTIALLY_FILLED,
            "filled_quantity": 4.0,
            "updated_at": first_at,
        }
    )
    first_fill = case.opening_fill().model_copy(update={"quantity": 4.0, "filled_at": first_at})
    first_child = case.live_child_order().model_copy(
        update={"quantity": 4.0, "updated_at": first_at}
    )
    case.journal.record_order(
        first_parent,
        build_canonical_identity(case.strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END),
        case.strategy_id,
    )
    case.journal.record_fill(first_fill)
    case.journal.record_order(
        first_child,
        f"{case.parent_client_order_id}|stop_child",
        case.strategy_id,
    )
    store = OtoProtectionLifecycleStore(case.conn)
    first = store.materialize_from_entry_fill(
        parent_client_order_id=case.parent_client_order_id,
        opening_fill_id=case.opening_fill_id,
        expires_at=case.expires_at,
    )
    assert first.covered_quantity == 4

    second_at = first_at + timedelta(minutes=1)
    second_parent = first_parent.model_copy(
        update={"filled_quantity": 7.0, "updated_at": second_at}
    )
    second_fill = Fill(
        client_order_id=case.parent_client_order_id,
        fill_id="fill-parent-growth-2",
        symbol=_SYMBOL,
        side=OrderSide.BUY,
        quantity=3.0,
        price=450.0,
        filled_at=second_at,
    )
    second_child = first_child.model_copy(update={"quantity": 7.0, "updated_at": second_at})
    case.journal.record_order(
        second_parent,
        build_canonical_identity(case.strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END),
        case.strategy_id,
    )
    case.journal.record_fill(second_fill)
    case.journal.record_order(
        second_child,
        f"{case.parent_client_order_id}|stop_child",
        case.strategy_id,
    )

    grown = store.materialize_from_entry_fill(
        parent_client_order_id=case.parent_client_order_id,
        opening_fill_id=case.opening_fill_id,
        expires_at=case.expires_at,
    )
    durable = case.row("protective_stops", grown.protective_stop_id)
    child = case.conn.execute(
        "SELECT quantity FROM orders WHERE client_order_id=?",
        (grown.child_client_order_id,),
    ).fetchone()

    assert grown.covered_quantity == 7
    assert durable["covered_quantity"] == grown.covered_quantity
    assert child["quantity"] == float(grown.covered_quantity)


def test_execution_lifecycle_partial_protective_fill_reduces_coverage(oto_runtime_case):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    entry_at = case.opening_fill().filled_at
    store = ExecutionLifecycleStore(case.conn)
    store.ingest_execution_batch(
        orders=(case.filled_parent_order(), case.live_child_order()),
        fills=(case.opening_fill(),),
        event_at=entry_at,
        protection_expires_at=entry_at + timedelta(hours=1),
    )
    exit_at = entry_at + timedelta(minutes=15)
    partial_fill = Fill(
        client_order_id=case.child_client_order_id,
        fill_id="fill-child-partial",
        symbol=_SYMBOL,
        side=OrderSide.SELL,
        quantity=3.0,
        price=399.0,
        filled_at=exit_at,
    )
    partial_child = case.live_child_order().model_copy(
        update={
            "status": OrderStatus.PARTIALLY_FILLED,
            "filled_quantity": 3.0,
            "filled_avg_price": 399.0,
            "updated_at": exit_at,
        }
    )

    receipt = store.ingest_execution_batch(
        orders=(partial_child,),
        fills=(partial_fill,),
        event_at=exit_at,
        protection_expires_at=entry_at + timedelta(hours=1),
    )

    assert receipt.closed_episode_ids == ()
    close = case.conn.execute("SELECT * FROM close_reservations").fetchone()
    stop = case.conn.execute("SELECT * FROM protective_stops").fetchone()
    assert (close["state"], close["filled_quantity"], close["remaining_quantity"]) == (
        "PARTIALLY_FILLED",
        3,
        7,
    )
    assert (stop["state"], stop["covered_quantity"]) == ("ACTIVE", 7)


def test_execution_lifecycle_reversed_parent_child_same_bar_round_trip(oto_runtime_case):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    event_at = case.opening_fill().filled_at
    child_fill = Fill(
        client_order_id=case.child_client_order_id,
        fill_id="fill-child-same-bar",
        symbol=_SYMBOL,
        side=OrderSide.SELL,
        quantity=10.0,
        price=399.0,
        filled_at=event_at,
    )
    child = case.live_child_order().model_copy(
        update={
            "status": OrderStatus.FILLED,
            "filled_quantity": 10.0,
            "filled_avg_price": 399.0,
            "updated_at": event_at,
        }
    )

    receipt = ExecutionLifecycleStore(case.conn).ingest_execution_batch(
        orders=(child, case.filled_parent_order()),
        fills=(child_fill, case.opening_fill()),
        event_at=event_at,
        protection_expires_at=event_at + timedelta(hours=1),
    )

    assert receipt.materialized_episode_ids == receipt.closed_episode_ids
    assert case.conn.execute("SELECT state FROM position_episodes").fetchone()[0] == "CLOSED"
    assert case.conn.execute("SELECT COUNT(*) FROM fills").fetchone()[0] == 2


def test_execution_lifecycle_failed_batch_can_retry_same_immutable_evidence(oto_runtime_case):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    event_at = case.opening_fill().filled_at
    kwargs = dict(
        orders=(case.filled_parent_order(), case.live_child_order()),
        fills=(case.opening_fill(),),
        event_at=event_at,
        protection_expires_at=event_at + timedelta(hours=1),
    )
    before = case.snapshot_business_tables()
    case.conn.execute(
        "CREATE TRIGGER fail_execution_batch BEFORE INSERT ON execution_batches "
        "BEGIN SELECT RAISE(ABORT, 'transient batch failure'); END"
    )
    case.conn.commit()
    store = ExecutionLifecycleStore(case.conn)
    with pytest.raises(sqlite3.IntegrityError, match="transient batch failure"):
        store.ingest_execution_batch(**kwargs)
    assert case.snapshot_business_tables() == before
    case.conn.execute("DROP TRIGGER fail_execution_batch")
    case.conn.commit()

    receipt = store.ingest_execution_batch(**kwargs)

    assert receipt.newly_applied_fill_ids == (case.opening_fill_id,)
    assert len(receipt.materialized_episode_ids) == 1


def test_execution_lifecycle_replay_rejects_forged_batch_projection(oto_runtime_case):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    event_at = case.opening_fill().filled_at
    kwargs = dict(
        orders=(case.filled_parent_order(), case.live_child_order()),
        fills=(case.opening_fill(),),
        event_at=event_at,
        protection_expires_at=event_at + timedelta(hours=1),
    )
    store = ExecutionLifecycleStore(case.conn)
    store.ingest_execution_batch(**kwargs)
    trigger = case.conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='trigger' "
        "AND name='trg_execution_batches_immutable_update'"
    ).fetchone()["sql"]
    case.conn.execute("DROP TRIGGER trg_execution_batches_immutable_update")
    case.conn.execute("UPDATE execution_batches SET accepted_order_ids_json='[\"forged-order\"]'")
    case.conn.execute(trigger)
    case.conn.commit()

    with pytest.raises(ExecutionLifecycleConflictError):
        store.ingest_execution_batch(**kwargs)


def test_execution_lifecycle_replay_binds_self_consistent_receipt_to_inputs(
    oto_runtime_case,
):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    event_at = case.opening_fill().filled_at
    kwargs = dict(
        orders=(case.filled_parent_order(), case.live_child_order()),
        fills=(case.opening_fill(),),
        event_at=event_at,
        protection_expires_at=event_at + timedelta(hours=1),
    )
    store = ExecutionLifecycleStore(case.conn)
    store.ingest_execution_batch(**kwargs)
    row = case.conn.execute("SELECT * FROM execution_batches").fetchone()
    payload = json.loads(row["canonical_json"])
    payload["accepted_order_ids"] = ["forged-order"]
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    trigger = case.conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='trigger' "
        "AND name='trg_execution_batches_immutable_update'"
    ).fetchone()["sql"]
    case.conn.execute("DROP TRIGGER trg_execution_batches_immutable_update")
    case.conn.execute(
        "UPDATE execution_batches SET accepted_order_ids_json=?,canonical_json=?,batch_id=?",
        ('["forged-order"]', canonical, hashlib.sha256(canonical.encode()).hexdigest()),
    )
    case.conn.execute(trigger)
    case.conn.commit()

    with pytest.raises(ExecutionLifecycleConflictError, match="batch inputs"):
        store.ingest_execution_batch(**kwargs)


def test_execution_lifecycle_replay_revalidates_durable_fill_economics(oto_runtime_case):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    event_at = case.opening_fill().filled_at
    kwargs = dict(
        orders=(case.filled_parent_order(), case.live_child_order()),
        fills=(case.opening_fill(),),
        event_at=event_at,
        protection_expires_at=event_at + timedelta(hours=1),
    )
    store = ExecutionLifecycleStore(case.conn)
    store.ingest_execution_batch(**kwargs)
    case.conn.execute("UPDATE fills SET price=449 WHERE fill_id=?", (case.opening_fill_id,))
    case.conn.commit()

    with pytest.raises(ExecutionLifecycleConflictError):
        store.ingest_execution_batch(**kwargs)


def test_execution_lifecycle_rejects_second_batch_order_timestamp_regression(
    oto_runtime_case,
):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a_t2b()
    first_at = _BAR_END + timedelta(minutes=2)
    first_fill = case.opening_fill().model_copy(update={"quantity": 4.0, "filled_at": first_at})
    partial = case.filled_parent_order().model_copy(
        update={
            "status": OrderStatus.PARTIALLY_FILLED,
            "filled_quantity": 4.0,
            "filled_avg_price": 450.0,
            "updated_at": first_at,
        }
    )
    store = ExecutionLifecycleStore(case.conn)
    store.ingest_execution_batch(
        orders=(partial,),
        fills=(first_fill,),
        event_at=first_at,
        protection_expires_at=first_at + timedelta(hours=1),
    )
    regressed = partial.model_copy(update={"updated_at": first_at - timedelta(minutes=1)})

    with pytest.raises(ExecutionLifecycleStateError, match="timestamp regressed"):
        store.ingest_execution_batch(
            orders=(regressed,),
            fills=(),
            event_at=first_at + timedelta(minutes=1),
            protection_expires_at=first_at + timedelta(hours=1),
        )


def test_execution_lifecycle_submitted_order_requires_broker_identity(oto_runtime_case):
    case = oto_runtime_case
    _upgrade_oto_case_to_phase8_v3(case)
    case.run_signal_t1_entry_t2a()
    submitted = case.filled_parent_order().model_copy(
        update={
            "status": OrderStatus.SUBMITTED,
            "broker_order_id": None,
            "filled_quantity": 0.0,
            "filled_avg_price": None,
            "updated_at": _BAR_END,
        }
    )
    with pytest.raises(ExecutionLifecycleEvidenceError, match="broker_order_id"):
        ExecutionLifecycleStore(case.conn).ingest_execution_batch(
            orders=(submitted,),
            fills=(),
            event_at=_BAR_END,
            protection_expires_at=_BAR_END + timedelta(hours=1),
        )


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
        "limit_price": None,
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


def test_first_materialization_uses_one_injected_historical_event_time(oto_runtime_case):
    case = oto_runtime_case
    case.prepare_filled_chain()
    event_at = _BAR_END + timedelta(minutes=1)
    expires_at = event_at + timedelta(hours=1)
    clock_calls = 0

    def clock() -> datetime:
        nonlocal clock_calls
        clock_calls += 1
        return event_at

    record = OtoProtectionLifecycleStore(case.conn, clock=clock).materialize_from_entry_fill(
        parent_client_order_id=case.parent_client_order_id,
        opening_fill_id=case.opening_fill_id,
        expires_at=expires_at,
    )

    close = case.row("close_reservations", record.close_reservation_id)
    stop = case.row("protective_stops", record.protective_stop_id)
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    event_delta = event_at - epoch
    expected_epoch_us = (
        event_delta.days * 86_400_000_000
        + event_delta.seconds * 1_000_000
        + event_delta.microseconds
    )
    assert clock_calls == 1
    assert close["created_at"] == event_at.isoformat()
    assert close["claimed_at"] == expected_epoch_us
    assert stop["updated_at"] == event_at.isoformat()


def test_exact_replay_does_not_consult_clock(oto_runtime_case):
    case = oto_runtime_case
    case.prepare_filled_chain()
    first = case.materialize()

    replay = OtoProtectionLifecycleStore(
        case.conn,
        clock=lambda: (_ for _ in ()).throw(AssertionError("replay clock must not be read")),
    ).materialize_from_entry_fill(
        parent_client_order_id=case.parent_client_order_id,
        opening_fill_id=case.opening_fill_id,
        expires_at=case.expires_at,
    )

    assert replay == first


@pytest.mark.parametrize(
    "clock_value",
    [
        "2026-08-04T14:31:00+00:00",
        datetime(2026, 8, 4, 14, 31),
        datetime(2026, 8, 4, 14, 31, tzinfo=timezone(timedelta(hours=1))),
    ],
)
def test_first_materialization_rejects_hostile_clock_without_mutation(
    oto_runtime_case, clock_value
):
    case = oto_runtime_case
    case.prepare_filled_chain()
    before = case.snapshot_business_tables()

    with pytest.raises(OtoProtectionExpiryError, match=r"clock\(\)"):
        OtoProtectionLifecycleStore(
            case.conn, clock=lambda: clock_value
        ).materialize_from_entry_fill(
            parent_client_order_id=case.parent_client_order_id,
            opening_fill_id=case.opening_fill_id,
            expires_at=case.expires_at,
        )

    assert case.snapshot_business_tables() == before


def test_materializes_genuine_multi_fill_parent_using_aggregate_not_opening_fill_alone(
    oto_runtime_case,
):
    """Two real BUY fills (4 + 6 @ $450) must materialize; the opening fill

    is a durable anchor, not required to equal the aggregate quantity alone.
    """

    case = oto_runtime_case
    case.run_signal_t1_entry_t2a_t2b()
    case.journal.record_order(
        case.filled_parent_order(),
        build_canonical_identity(case.strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END),
        case.strategy_id,
    )
    case.journal.record_fill(
        Fill(
            client_order_id=case.parent_client_order_id,
            fill_id=case.opening_fill_id,
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=4.0,
            price=450.0,
            filled_at=_BAR_END + timedelta(minutes=1),
        )
    )
    case.journal.record_fill(
        Fill(
            client_order_id=case.parent_client_order_id,
            fill_id="fill-parent-2",
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=6.0,
            price=450.0,
            filled_at=_BAR_END + timedelta(minutes=2),
        )
    )
    case.journal.record_order(
        case.live_child_order(),
        f"{case.parent_client_order_id}|stop_child",
        case.strategy_id,
    )

    record = case.materialize()

    assert record.child_client_order_id == case.child_client_order_id
    episode = case.row("position_episodes", record.position_episode_id)
    assert episode["opening_fill_id"] == case.opening_fill_id
    assert episode["max_attributed_quantity_reached"] == 10
    assert episode["actual_avg_entry_price"] == 45000


def test_materializes_genuine_multi_fill_parent_with_unequal_prices_and_integral_weighted_average(
    oto_runtime_case,
):
    """Two real BUY fills at different prices (4 @ $440 + 6 @ $455) whose

    exact weighted average ($449.00) is integral at price scale 2 must
    materialize using that true weighted average, not either fill's own
    price alone (and not the opening fill's own $440 price).
    """

    case = oto_runtime_case
    case.run_signal_t1_entry_t2a_t2b()
    case.journal.record_order(
        Order(
            client_order_id=case.parent_client_order_id,
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=10.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.DAY,
            status=OrderStatus.FILLED,
            limit_price=450.0,
            broker_order_id="broker-parent-1",
            filled_quantity=10.0,
            filled_avg_price=449.0,
            submitted_at=_BAR_END,
            updated_at=_BAR_END + timedelta(minutes=1),
        ),
        build_canonical_identity(case.strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END),
        case.strategy_id,
    )
    case.journal.record_fill(
        Fill(
            client_order_id=case.parent_client_order_id,
            fill_id=case.opening_fill_id,
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=4.0,
            price=440.0,
            filled_at=_BAR_END + timedelta(minutes=1),
        )
    )
    case.journal.record_fill(
        Fill(
            client_order_id=case.parent_client_order_id,
            fill_id="fill-parent-2",
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=6.0,
            price=455.0,
            filled_at=_BAR_END + timedelta(minutes=2),
        )
    )
    case.journal.record_order(
        case.live_child_order(),
        f"{case.parent_client_order_id}|stop_child",
        case.strategy_id,
    )

    record = case.materialize()

    assert record.child_client_order_id == case.child_client_order_id
    episode = case.row("position_episodes", record.position_episode_id)
    assert episode["opening_fill_id"] == case.opening_fill_id
    assert episode["max_attributed_quantity_reached"] == 10
    assert episode["actual_avg_entry_price"] == 44900


def test_materializes_multi_fill_parent_with_nondivisible_weighted_average(
    oto_runtime_case,
):
    """Two real BUY fills at different prices (3 @ $440.00 + 7 @ $450.01) whose

    exact weighted average ($447.007) is NOT integral at price scale 2 must
    still materialize, using the deterministic floor of the true weighted
    average ($447.00) rather than being rejected for non-divisibility.
    """

    case = oto_runtime_case
    case.run_signal_t1_entry_t2a_t2b()
    case.journal.record_order(
        Order(
            client_order_id=case.parent_client_order_id,
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=10.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.DAY,
            status=OrderStatus.FILLED,
            limit_price=450.0,
            broker_order_id="broker-parent-1",
            filled_quantity=10.0,
            filled_avg_price=447.0,
            submitted_at=_BAR_END,
            updated_at=_BAR_END + timedelta(minutes=1),
        ),
        build_canonical_identity(case.strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END),
        case.strategy_id,
    )
    case.journal.record_fill(
        Fill(
            client_order_id=case.parent_client_order_id,
            fill_id=case.opening_fill_id,
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=3.0,
            price=440.0,
            filled_at=_BAR_END + timedelta(minutes=1),
        )
    )
    case.journal.record_fill(
        Fill(
            client_order_id=case.parent_client_order_id,
            fill_id="fill-parent-2",
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=7.0,
            price=450.01,
            filled_at=_BAR_END + timedelta(minutes=2),
        )
    )
    case.journal.record_order(
        case.live_child_order(),
        f"{case.parent_client_order_id}|stop_child",
        case.strategy_id,
    )

    record = case.materialize()

    assert record.child_client_order_id == case.child_client_order_id
    episode = case.row("position_episodes", record.position_episode_id)
    assert episode["opening_fill_id"] == case.opening_fill_id
    assert episode["max_attributed_quantity_reached"] == 10
    assert episode["actual_avg_entry_price"] == 44700


def test_nondivisible_weighted_average_rejects_tampered_floor_price(oto_runtime_case):
    """The same non-divisible aggregate ($447.007 true average) must still

    reject any recorded filled_avg_price that disagrees with the exact
    floor ($447.00) -- floor tolerance must not become an open tamper
    window for non-divisible aggregates.
    """

    case = oto_runtime_case
    case.run_signal_t1_entry_t2a_t2b()
    case.journal.record_order(
        Order(
            client_order_id=case.parent_client_order_id,
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=10.0,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.DAY,
            status=OrderStatus.FILLED,
            limit_price=450.0,
            broker_order_id="broker-parent-1",
            filled_quantity=10.0,
            filled_avg_price=447.01,
            submitted_at=_BAR_END,
            updated_at=_BAR_END + timedelta(minutes=1),
        ),
        build_canonical_identity(case.strategy_id, _SYMBOL, OrderSide.BUY, _BAR_END),
        case.strategy_id,
    )
    case.journal.record_fill(
        Fill(
            client_order_id=case.parent_client_order_id,
            fill_id=case.opening_fill_id,
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=3.0,
            price=440.0,
            filled_at=_BAR_END + timedelta(minutes=1),
        )
    )
    case.journal.record_fill(
        Fill(
            client_order_id=case.parent_client_order_id,
            fill_id="fill-parent-2",
            symbol=_SYMBOL,
            side=OrderSide.BUY,
            quantity=7.0,
            price=450.01,
            filled_at=_BAR_END + timedelta(minutes=2),
        )
    )
    case.journal.record_order(
        case.live_child_order(),
        f"{case.parent_client_order_id}|stop_child",
        case.strategy_id,
    )

    with pytest.raises(OtoProtectionEvidenceError):
        case.materialize()


def test_production_materialized_chain_resolves_against_matching_broker_snapshot(
    oto_runtime_case,
):
    case = oto_runtime_case
    case.prepare_filled_chain()
    record = case.materialize()

    resolved = BrokerPositionStopProvenanceAdapter(case.conn).resolve(
        case.broker_position(float(record.covered_quantity)),
        [case.live_child_order()],
    )

    assert resolved.symbol == _SYMBOL
    assert resolved.quantity == record.covered_quantity
    assert resolved.stop_distance == 50.0


def test_production_materialized_chain_fails_without_live_child_broker_evidence(
    oto_runtime_case,
):
    case = oto_runtime_case
    case.prepare_filled_chain()
    case.materialize()

    with pytest.raises(BrokerPositionStopProvenanceUnresolvedError):
        BrokerPositionStopProvenanceAdapter(case.conn).resolve(case.broker_position(), [])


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


def test_real_ordinary_exit_obligation_blocks_oto_replay_before_every_write(oto_runtime_case):
    """A separate production-created exit must block an OTO replay, never over-exit."""

    case = oto_runtime_case
    case.prepare_filled_chain()
    oto_record = case.materialize()
    competing_close_id = case.create_competing_strategy_exit()
    active_exit_rows = case.conn.execute(
        "SELECT count(*) FROM close_reservations WHERE position_episode_id = ? "
        "AND state IN ('RESERVED', 'CLAIMED', 'SUBMITTED', 'PARTIALLY_FILLED', "
        "'UNCONFIRMED', 'CANCELLATION_PENDING')",
        (oto_record.position_episode_id,),
    ).fetchone()[0]
    assert active_exit_rows == 2
    assert competing_close_id != oto_record.close_reservation_id
    before = case.snapshot_business_tables()
    writes: list[str] = []
    case.conn.set_trace_callback(
        lambda sql: (
            writes.append(sql)
            if sql.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE"))
            else None
        )
    )

    with pytest.raises(OtoProtectionConflictError):
        case.materialize()

    assert writes == []
    assert case.snapshot_business_tables() == before


def test_replay_after_genuine_multi_fill_materialization_returns_same_record_with_zero_writes(
    oto_runtime_case,
):
    """Positive control: an unchanged genuine multi-fill chain must still

    replay to the identical record with zero SQL writes once replay
    revalidates exact aggregate economics.
    """

    case = oto_runtime_case
    case.prepare_multi_fill_chain()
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


@pytest.mark.parametrize(
    "mutation",
    [
        "extra_fill_overfill",
        "fill_quantity_underfill",
        "parent_avg_price_disagrees",
        "fill_wrong_side",
        "fill_wrong_symbol",
        "fill_wrong_parent_anchor",
    ],
)
def test_replay_revalidates_exact_aggregate_economics_and_rejects_corruption(
    oto_runtime_case, mutation
):
    """A replay must recheck the same exact aggregate parent/fill economics

    as first materialization, not just return a stale ACTIVE record: durable
    evidence corrupted or extended strictly after the first materialization
    must still fail closed with zero additional writes.
    """

    case = oto_runtime_case
    case.mutate_after_materialization(mutation)
    before = case.snapshot_business_tables()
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
    assert case.snapshot_business_tables() == before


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


@pytest.mark.parametrize(
    ("mutation", "error_type"),
    [
        ("missing_opening_fill", OtoProtectionNotFoundError),
        ("fill_wrong_parent", OtoProtectionEvidenceError),
        ("fill_wrong_side", OtoProtectionEvidenceError),
        ("fill_total_mismatch", OtoProtectionEvidenceError),
        ("parent_missing_broker_id", OtoProtectionEvidenceError),
        ("parent_noncanonical_avg_price", OtoProtectionEvidenceError),
        ("cpa_not_converted", OtoProtectionStateError),
        ("cpa_wrong_episode", OtoProtectionConflictError),
        ("child_unresolved", OtoProtectionNotFoundError),
        ("child_held", OtoProtectionStateError),
        ("child_terminal", OtoProtectionStateError),
        ("child_wrong_stop", OtoProtectionEvidenceError),
        ("child_incomplete_coverage", OtoProtectionEvidenceError),
        ("prior_exit_obligation", OtoProtectionConflictError),
        ("protective_stop_terminal", OtoProtectionStateError),
        ("child_terminal_after_materialization", OtoProtectionStateError),
        ("cpa_terminal_after_materialization", OtoProtectionStateError),
    ],
)
def test_invalid_evidence_rolls_back_every_write(oto_runtime_case, mutation, error_type):
    """Every corrupted durable input fails closed without lifecycle writes."""

    case = oto_runtime_case
    case.mutate(mutation)
    before = case.snapshot_business_tables()

    with pytest.raises(error_type):
        case.materialize()

    assert case.snapshot_business_tables() == before


@pytest.mark.parametrize("partial_row", ["episode", "close_reservation", "protective_stop"])
def test_partial_materialization_is_conflict_not_repair(oto_runtime_case, partial_row):
    """A crash-shaped partial deterministic chain is never silently repaired."""

    case = oto_runtime_case
    case.prepare_filled_chain()
    case.seed_conflicting_partial_row(partial_row)
    before = case.snapshot_business_tables()

    with pytest.raises(OtoProtectionConflictError):
        case.materialize()

    assert case.snapshot_business_tables() == before


def test_row_exists_rejects_non_lifecycle_sql_identifiers(oto_runtime_case):
    """The dynamic SQL helper accepts only the three deterministic lifecycle keys."""

    case = oto_runtime_case

    with pytest.raises(ValueError):
        _row_exists(case.conn, "orders", "client_order_id", case.parent_client_order_id)  # type: ignore[arg-type]


def test_recognized_integrity_failure_preserves_its_sqlite_cause():
    """Only a known lifecycle trigger is translated at the SQLite boundary."""

    original = sqlite3.IntegrityError(
        "opening evidence must reference a matching partially-or-fully filled "
        "unlinked entry reservation"
    )

    with pytest.raises(OtoProtectionConflictError) as raised:
        _raise_translated_integrity_error(original)

    assert raised.value.__cause__ is original


def test_unrecognized_sqlite_failure_is_not_reclassified():
    """Unrelated SQLite faults retain their original operational meaning."""

    original = sqlite3.IntegrityError("database disk image is malformed")

    with pytest.raises(sqlite3.IntegrityError) as raised:
        _raise_translated_integrity_error(original)

    assert raised.value is original


@pytest.mark.parametrize("optimized", [False, True], ids=["normal", "optimized"])
@pytest.mark.parametrize(
    "scenario", ["overfill", "terminal_child", "partial_chain", "conflicting_replay"]
)
def test_subprocess_fails_closed_for_lifecycle_corruption(tmp_path, scenario, optimized):
    """Capital-sensitive lifecycle failures do not depend on ``assert`` statements."""

    command = [sys.executable]
    if optimized:
        command.append("-O")
    command.extend(["-c", _OPTIMIZED_PROBE])
    try:
        result = subprocess.run(
            command,
            cwd=Path(__file__).resolve().parents[1],
            text=True,
            capture_output=True,
            check=False,
            timeout=15,
            env={
                **os.environ,
                "OTO_PROBE_CHILD": "1",
                "OTO_PROBE_DIR": str(tmp_path),
                "OTO_SCENARIO": scenario,
            },
        )
    except subprocess.TimeoutExpired as exc:
        pytest.fail(f"{scenario} probe timed out after {exc.timeout} seconds")

    mode = "optimized" if optimized else "normal"
    assert (
        result.returncode == 0
    ), f"{scenario} {mode} probe failed:\n{result.stdout}\n{result.stderr}"
