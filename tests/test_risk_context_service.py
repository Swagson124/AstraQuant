"""Tests for tradebot.execution.admission.risk_context_service: the final
trusted admission/runtime composition. Real SQLite, real adapters/stores, a
fake broker -- no network, no paper/live action."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.identity import build_atr_evidence_identity, build_trigger_key_for_signal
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
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore
from tradebot.execution.admission.risk_context_service import (
    AdmissionVerdictConflictError,
    EconomicSignalExpiredError,
    EntryReservationWindowExpiredError,
    MissingStopDistanceProvenanceError,
    RiskContextService,
    RiskContextServiceAlreadyBootstrappedError,
    RiskContextServiceConstructionForbiddenError,
    RiskContextServiceInputError,
    RiskContextServiceNotBootstrappedError,
)
from tradebot.execution.journal import OrderJournal

TIMEFRAME = Timeframe(amount=4, unit=TimeframeUnit.HOUR, anchor=AnchorMode.SESSION_OPEN)
BAR_END = datetime(2026, 7, 20, 16, 0, tzinfo=UTC)
BAR_START = BAR_END - timedelta(hours=4)
# A fixed point far past every evaluated_at these tests ever use (always
# real wall-clock "now") -- economic_expiry_at/entry_reservation_expires_at
# only need to be strictly after decision_time and after evaluated_at for a
# non-expiry-focused test to admit; BAR_END-relative values would already be
# expired relative to a real datetime.now(UTC) evaluated_at.
FAR_FUTURE_ECONOMIC_EXPIRY = datetime(2030, 1, 1, tzinfo=UTC)
FAR_FUTURE_RESERVATION_EXPIRY = datetime(2030, 1, 2, tzinfo=UTC)


def _account(**overrides) -> AccountInfo:
    defaults = dict(
        account_id="acct-1",
        is_active=True,
        is_trading_blocked=False,
        currency="USD",
        cash=100_000.0,
        equity=100_000.0,
        buying_power=100_000.0,
    )
    defaults.update(overrides)
    return AccountInfo(**defaults)


class _FakeBroker(BrokerInterface):
    def __init__(self, positions: list[Position] | None = None) -> None:
        self._reading = (_account(), positions or [], [])

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:
        return self._reading[0]

    def get_positions(self) -> list[Position]:
        return list(self._reading[1])

    def submit_order(self, order: Order) -> Order:
        raise AssertionError("must never submit orders")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("must never cancel orders")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def list_open_orders(self) -> list[Order]:
        return list(self._reading[2])

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


class _FakeAtrProvider:
    """Configured, bootstrap-owned fake ATR/market evidence authority
    (independent-review remediation, Finding 4) -- always answers with
    the exact atr_value this test module's fixtures were tuned for
    (Decimal("3.0")), bound honestly to whatever symbol/timeframe/
    decision_time/bar_identity/atr_period it is actually asked for."""

    def __init__(self, atr_value: Decimal = Decimal("3.00"), atr_scale: int = 2) -> None:
        self._atr_value = atr_value
        self._atr_scale = atr_scale
        # Captured at construction time (always strictly before any later
        # evaluated_at the test itself captures) so real wall-clock drift
        # between this fake authority's acquisition and the freshness check
        # inside risk.atr_evidence_authority can never race past
        # evaluated_at or exceed MAX_ATR_EVIDENCE_AGE.
        self._acquired_at = datetime.now(UTC)

    def get_atr_evidence(self, *, symbol, timeframe, decision_time, bar_identity, atr_period):
        acquired_at = self._acquired_at
        identity = build_atr_evidence_identity(
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=self._atr_value,
            atr_scale=self._atr_scale,
            source_identity="fake-atr-authority",
            source_version="v1",
            acquired_at=acquired_at,
        )
        return AtrEvidence(
            schema_version=ATR_EVIDENCE_SCHEMA_VERSION,
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=self._atr_value,
            atr_scale=self._atr_scale,
            source_identity="fake-atr-authority",
            source_version="v1",
            acquired_at=acquired_at,
            evidence_identity=identity,
        )


def _bar(**overrides) -> Bar:
    defaults = dict(
        symbol="GLD",
        timeframe=TIMEFRAME,
        start=BAR_START,
        end=BAR_END,
        open=180.0,
        high=182.0,
        low=179.0,
        close=181.0,
        volume=10_000.0,
        is_partial=False,
    )
    defaults.update(overrides)
    return Bar(**defaults)


def _signal(**overrides) -> Signal:
    defaults = dict(
        strategy_id="gld_trend_following",
        symbol="GLD",
        timeframe=TIMEFRAME,
        action=SignalAction.ENTER_LONG,
        decision_time=BAR_END,
        reason="test",
    )
    defaults.update(overrides)
    return Signal(**defaults)


def _initialize_anchors(
    db_path: Path,
    *,
    daily_baseline_equity: Decimal = Decimal("100000"),
    high_water_mark_equity: Decimal = Decimal("100000"),
) -> None:
    conn = open_connection(db_path)
    try:
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.phase7d_schema import (
            migrate_phase7d_schema,
            migrate_phase7d_schema_v2,
            migrate_phase7d_schema_v3,
            migrate_phase7d_schema_v4,
            migrate_phase7d_schema_v5,
            migrate_phase7d_schema_v6,
        )
        from tradebot.execution.admission.phase7e_admission_verdict_schema import (
            migrate_phase7e_schema,
        )
        from tradebot.execution.admission.schema import init_schema

        init_schema(conn)
        conn.commit()
        migrate_phase7b_schema(conn)
        migrate_phase7d_schema(conn)
        migrate_phase7d_schema_v2(conn)
        migrate_phase7d_schema_v3(conn)
        migrate_phase7d_schema_v4(conn)
        migrate_phase7d_schema_v5(conn)
        migrate_phase7d_schema_v6(conn)
        migrate_phase7e_schema(conn)
        store = Phase7DCapitalControlStore(conn)
        store.initialize_or_roll_daily_baseline(
            snapshot_acquired_at=BAR_END - timedelta(hours=1),
            account_equity=daily_baseline_equity,
            money_scale=2,
            account_snapshot_identity="seed",
        )
        store.advance_high_water_mark(
            snapshot_acquired_at=BAR_END - timedelta(hours=1),
            account_equity=high_water_mark_equity,
            money_scale=2,
            account_snapshot_identity="seed",
        )
    finally:
        conn.close()


def _seed_local_filled_position(
    db_path: Path, *, symbol: str, quantity: float, price: float
) -> None:
    """Journal a FILLED buy order for `symbol` so `risk.account_exclusivity`
    reconciles it against a matching broker-reported position -- without
    this, a real broker-held position the local journal never explains is
    (correctly) an account-exclusivity violation, not the SPY/QQQ
    stop-distance-provenance gap a test wants to isolate."""
    journal = OrderJournal(db_path=db_path)
    journal.record_order(
        Order(
            client_order_id=f"seed-{symbol.lower()}-1",
            symbol=symbol,
            side=OrderSide.BUY,
            quantity=quantity,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            status=OrderStatus.FILLED,
            filled_quantity=quantity,
            filled_avg_price=price,
        ),
        canonical_identity=f"test-seed-{symbol.lower()}-position",
        strategy_id="test-seed",
    )


@pytest.fixture(autouse=True)
def _reset_service():
    RiskContextService._reset_for_testing()
    yield
    RiskContextService._reset_for_testing()


class TestBootstrapContract:
    def test_instance_before_bootstrap_raises(self):
        with pytest.raises(RiskContextServiceNotBootstrappedError):
            RiskContextService.instance()

    def test_bootstrap_then_instance_returns_same_object(self, tmp_path):
        service = RiskContextService.bootstrap(
            db_path=tmp_path / "j.sqlite3", broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        assert RiskContextService.instance() is service

    def test_double_bootstrap_raises(self, tmp_path):
        RiskContextService.bootstrap(
            db_path=tmp_path / "j.sqlite3", broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(RiskContextServiceAlreadyBootstrappedError):
            RiskContextService.bootstrap(
                db_path=tmp_path / "j2.sqlite3",
                broker=_FakeBroker(),
                atr_provider=_FakeAtrProvider(),
            )

    def test_reset_then_bootstrap_again_succeeds(self, tmp_path):
        RiskContextService.bootstrap(
            db_path=tmp_path / "j.sqlite3", broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        RiskContextService._reset_for_testing()
        RiskContextService.bootstrap(
            db_path=tmp_path / "j2.sqlite3", broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )

    def test_public_reset_for_testing_no_longer_exists(self):
        """Finding 5 (independent review, IMPORTANT): the test-reset seam
        must be a clearly private, restricted method -- the old public
        name must be gone entirely, not merely deprecated."""
        assert not hasattr(RiskContextService, "reset_for_testing")

    def test_direct_construction_without_capability_raises(self, tmp_path):
        """Finding 5: RiskContextService.bootstrap(...) must be the sole
        production entry point -- direct construction, even with a fully
        valid authority graph, must never produce a usable instance."""
        with pytest.raises(RiskContextServiceConstructionForbiddenError):
            RiskContextService(
                db_path=tmp_path / "j.sqlite3",
                broker=_FakeBroker(),
                atr_provider=_FakeAtrProvider(),
            )

    def test_direct_construction_with_forged_capability_object_raises(self, tmp_path):
        """A caller who notices the private `_capability` parameter and
        supplies some other object (not the exact module-private
        singleton `bootstrap()` alone holds) must still be rejected --
        proving an identity check, not merely a truthy/falsy one."""
        with pytest.raises(RiskContextServiceConstructionForbiddenError):
            RiskContextService(
                db_path=tmp_path / "j.sqlite3",
                broker=_FakeBroker(),
                atr_provider=_FakeAtrProvider(),
                _capability=object(),
            )

    def test_direct_construction_cannot_create_a_second_usable_instance_with_different_wiring(
        self, tmp_path
    ):
        """Even if direct construction were only *partially* guarded, it
        must never let ordinary code stand up a second, differently-wired
        (different db_path/broker/atr_provider), independently-usable
        service alongside the real bootstrapped singleton."""
        RiskContextService.bootstrap(
            db_path=tmp_path / "real.sqlite3", broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(RiskContextServiceConstructionForbiddenError):
            RiskContextService(
                db_path=tmp_path / "rogue.sqlite3",
                broker=_FakeBroker(),
                atr_provider=_FakeAtrProvider(atr_value=Decimal("99.00")),
            )
        # The real, bootstrapped singleton is completely unaffected.
        assert RiskContextService.instance()._db_path == tmp_path / "real.sqlite3"


class TestEvaluateAndAdmitEntry:
    def test_rejects_non_enter_long_action(self, tmp_path):
        service = RiskContextService.bootstrap(
            db_path=tmp_path / "j.sqlite3", broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(RiskContextServiceInputError):
            service.evaluate_and_admit_entry(
                signal=_signal(action=SignalAction.EXIT_LONG),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )

    def test_rejects_when_daily_baseline_not_initialized(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(RiskContextServiceInputError, match="baseline"):
            service.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )

    def test_happy_path_admits_a_real_gld_entry(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        verdict = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "ADMITTED"
        assert verdict.entry_reservation_id is not None
        assert verdict.contingent_authorization_id is not None
        assert verdict.candidate_symbol == "GLD"
        assert len(verdict.verdict_hash) == 64

    def test_replay_of_same_trigger_key_returns_same_verdict(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        kwargs = dict(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        first = service.evaluate_and_admit_entry(**kwargs)
        second = service.evaluate_and_admit_entry(**kwargs)
        assert first.verdict_hash == second.verdict_hash
        assert first.entry_reservation_id == second.entry_reservation_id

    def test_replay_of_a_rejected_verdict_returns_same_verdict_without_reevaluating(self, tmp_path):
        """A crash/retry replay of a trigger already rejected (here, a
        daily-loss breach) must return the one already-persisted verdict
        -- never re-claim a second attempt or re-mint a second control
        epoch/liquidation batch for the same trigger_key."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path, daily_baseline_equity=Decimal("200000"))
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        kwargs = dict(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        first = service.evaluate_and_admit_entry(**kwargs)
        assert first.outcome == "REJECTED"
        assert first.rejection_reason is not None
        assert first.control_epoch_id is not None
        assert first.liquidation_batch_id is not None

        second = service.evaluate_and_admit_entry(**kwargs)
        assert second.verdict_hash == first.verdict_hash
        assert second.control_epoch_id == first.control_epoch_id
        assert second.liquidation_batch_id == first.liquidation_batch_id

        trigger_key = build_trigger_key_for_signal(
            signal.strategy_id, signal.symbol, signal.action.value, signal.decision_time
        )
        conn = open_connection(db_path)
        try:
            attempt_count = conn.execute(
                "SELECT COUNT(*) FROM risk_evaluation_attempts WHERE trigger_key = ?",
                (trigger_key,),
            ).fetchone()[0]
            verdict_count = conn.execute(
                "SELECT COUNT(*) FROM admission_verdicts WHERE trigger_key = ?",
                (trigger_key,),
            ).fetchone()[0]
        finally:
            conn.close()
        assert attempt_count == 1
        assert verdict_count == 1

    def test_replay_rejects_when_entry_reservation_expires_at_conflicts(self, tmp_path):
        """Finding 3 (independent review, IMPORTANT): terminal replay must
        compare every stable request basis, not just short-circuit on
        trigger_key alone -- a retry supplying a genuinely different
        entry_reservation_expires_at is a conflicting retry, never
        silently resolved to the first decision's reservation window."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        first = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert first.outcome == "ADMITTED"

        with pytest.raises(AdmissionVerdictConflictError):
            service.evaluate_and_admit_entry(
                signal=signal,
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY + timedelta(days=10),
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-2",
            )

    def test_replay_rejects_when_atr_evidence_authority_answers_differently(self, tmp_path):
        """Finding 3's own named example: with caller-supplied ATR removed
        (Finding 4), a conflicting retry must be provable via changed
        authoritative ATR provider evidence -- a second bootstrap backed
        by a differently configured ATR authority for the same trigger
        must never silently replay the first decision's stale sizing."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        signal = _signal()
        service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_FakeBroker(),
            atr_provider=_FakeAtrProvider(atr_value=Decimal("3.00")),
        )
        first = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert first.outcome == "ADMITTED"

        RiskContextService._reset_for_testing()
        service_2 = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_FakeBroker(),
            atr_provider=_FakeAtrProvider(atr_value=Decimal("4.00")),
        )
        with pytest.raises(AdmissionVerdictConflictError):
            service_2.evaluate_and_admit_entry(
                signal=signal,
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-2",
            )

    def _admit_then_corrupt_column(self, tmp_path, *, column: str, corrupt_sql_value: str):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        kwargs = dict(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        first = service.evaluate_and_admit_entry(**kwargs)
        assert first.outcome == "ADMITTED"

        # Corruption is only reachable at all with the append-only trigger
        # temporarily bypassed -- Finding 3 explicitly requires runtime
        # integrity to hold "even if migration fingerprint/immutability
        # trigger was temporarily bypassed/restored." The trigger is
        # restored using phase7e's own exact, unmodified DDL text so the
        # v1 fingerprint (which hashes that exact live sqlite_master.sql
        # string) is not itself disturbed by this test's own cleanup --
        # a hand-retyped equivalent statement would legitimately (and
        # correctly) trip Phase7ESchemaFingerprintDriftError on the very
        # next _ensure_schema() call, which is not what this test isolates.
        from tradebot.execution.admission.phase7e_admission_verdict_schema import TRIGGER_DDL

        conn = open_connection(db_path)
        try:
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
            conn.execute(
                f"UPDATE admission_verdicts SET {column} = {corrupt_sql_value} "
                "WHERE verdict_id = ?",
                (first.verdict_id,),
            )
            for stmt in TRIGGER_DDL:
                conn.execute(stmt)
            conn.commit()
        finally:
            conn.close()

        RiskContextService._reset_for_testing()
        service_2 = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(AdmissionVerdictConflictError):
            service_2.evaluate_and_admit_entry(**kwargs)

    def test_replay_rejects_forged_verdict_hash(self, tmp_path):
        self._admit_then_corrupt_column(
            tmp_path, column="verdict_hash", corrupt_sql_value="'0' || substr(verdict_hash, 2)"
        )

    def test_replay_rejects_corrupted_verdict_id(self, tmp_path):
        self._admit_then_corrupt_column(
            tmp_path, column="verdict_id", corrupt_sql_value="'vrd-corrupted-0000000000000000'"
        )

    def test_replay_rejects_column_disagreeing_with_canonical_json(self, tmp_path):
        """A duplicated column (candidate_notional_scaled exists both as
        its own SQL column and inside canonical_json's own recorded
        content) tampered independently of canonical_json must be
        detected -- proving column/canonical_json cross-agreement is
        actually checked, not just canonical_json's own self-consistency."""
        self._admit_then_corrupt_column(
            tmp_path, column="candidate_notional_scaled", corrupt_sql_value="999999999"
        )

    def test_rejects_when_existing_spy_position_lacks_stop_distance_provenance(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        _seed_local_filled_position(db_path, symbol="SPY", quantity=10.0, price=450.0)
        broker = _FakeBroker(
            positions=[
                Position(symbol="SPY", quantity=10.0, avg_entry_price=450.0, current_price=451.0)
            ]
        )
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(MissingStopDistanceProvenanceError):
            service.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )


class TestHighWaterMarkIsDurablyAdvancedByTheAdmissionPath:
    """Finding 1 (independent review, CRITICAL): the sole admission path
    must advance/replay the durable high-water mark from the current
    broker-grounded account equity, inside the same retained transaction,
    before drawdown is ever evaluated -- never leave it stale while a
    later, lower equity reading silently under-measures the true
    drawdown from the real peak."""

    def test_a_new_equity_high_is_durably_persisted_then_a_later_drop_measures_true_drawdown(
        self, tmp_path
    ):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(
            db_path,
            daily_baseline_equity=Decimal("95000"),
            high_water_mark_equity=Decimal("100000"),
        )

        high_broker = _FakeBroker()
        high_broker._reading = (
            _account(equity=150_000.0, cash=150_000.0, buying_power=150_000.0),
            [],
            [],
        )
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=high_broker, atr_provider=_FakeAtrProvider()
        )
        first_verdict = service.evaluate_and_admit_entry(
            signal=_signal(decision_time=BAR_END),
            source_bar=_bar(end=BAR_END, start=BAR_START),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert first_verdict.outcome == "ADMITTED"

        conn = open_connection(db_path)
        try:
            advanced = Phase7DCapitalControlStore(conn).get_current_high_water_mark()
        finally:
            conn.close()
        assert advanced is not None
        assert advanced.high_water_mark_equity == Decimal("150000")

        RiskContextService._reset_for_testing()
        low_broker = _FakeBroker()
        low_broker._reading = (
            _account(equity=95_000.0, cash=95_000.0, buying_power=95_000.0),
            [],
            [],
        )
        service_2 = RiskContextService.bootstrap(
            db_path=db_path, broker=low_broker, atr_provider=_FakeAtrProvider()
        )
        second_decision_time = BAR_END + timedelta(hours=4)
        second_verdict = service_2.evaluate_and_admit_entry(
            signal=_signal(decision_time=second_decision_time),
            source_bar=_bar(
                start=second_decision_time - timedelta(hours=4), end=second_decision_time
            ),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-2",
        )

        assert second_verdict.outcome == "REJECTED"
        assert second_verdict.rejection_reason is not None
        # The breach must be measured against the real $150,000 peak (a
        # true drawdown of 95000/150000 == 36.67%, well past the 10% limit)
        # -- never against the stale, un-advanced $100,000 anchor, which
        # would have wrongly measured only a 5% drawdown and stayed silent.
        assert "150000.00" in second_verdict.rejection_reason
        assert "100000" not in second_verdict.rejection_reason
        assert second_verdict.control_epoch_id is not None
        assert second_verdict.liquidation_batch_id is not None
        drawdown_findings = [
            f for f in second_verdict.guard_findings if f.guard == "drawdown_guard"
        ]
        assert len(drawdown_findings) == 1
        assert drawdown_findings[0].passed is False

        conn = open_connection(db_path)
        try:
            final = Phase7DCapitalControlStore(conn).get_current_high_water_mark()
        finally:
            conn.close()
        assert final.high_water_mark_equity == Decimal("150000")


def _row_count(db_path: Path, table: str, trigger_key: str) -> int:
    conn = open_connection(db_path)
    try:
        return conn.execute(
            f"SELECT COUNT(*) FROM {table} WHERE trigger_key = ?", (trigger_key,)
        ).fetchone()[0]
    finally:
        conn.close()


class TestExpiredSignalOrReservationNeverAdmits:
    """Finding 2 (independent review, IMPORTANT): evaluation must require
    strictly evaluated_at < economic_expiry_at AND evaluated_at <
    entry_reservation_expires_at before any broker/DB mutation -- equality
    is expired, and an expired request must never claim an attempt,
    record a signal, or persist a verdict.

    evaluated_at is real wall-clock `datetime.now(UTC)` (not a fixed far
    date) in every case here -- `risk.broker_snapshot_authority` bounds
    how far evaluated_at may lag/lead the broker evidence's own real
    assembly timestamps, so expiry boundaries are expressed as small
    offsets from a freshly captured `now`, never from an arbitrary fixed
    instant."""

    def _kwargs(self, *, evaluated_at, economic_expiry_at, entry_reservation_expires_at):
        return dict(
            signal=_signal(decision_time=BAR_END),
            source_bar=_bar(),
            economic_expiry_at=economic_expiry_at,
            entry_reservation_expires_at=entry_reservation_expires_at,
            evaluated_at=evaluated_at,
            ownership_token="owner-expiry",
        )

    def _trigger_key(self):
        return build_trigger_key_for_signal(
            "gld_trend_following", "GLD", SignalAction.ENTER_LONG.value, BAR_END
        )

    def test_admits_when_evaluated_at_is_strictly_before_both_expiries(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        now = datetime.now(UTC)
        verdict = service.evaluate_and_admit_entry(
            **self._kwargs(
                evaluated_at=now,
                economic_expiry_at=now + timedelta(hours=1),
                entry_reservation_expires_at=now + timedelta(days=1),
            )
        )
        assert verdict.outcome == "ADMITTED"

    def test_rejects_when_evaluated_at_equals_economic_expiry_at(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        now = datetime.now(UTC)
        with pytest.raises(EconomicSignalExpiredError):
            service.evaluate_and_admit_entry(
                **self._kwargs(
                    evaluated_at=now,
                    economic_expiry_at=now,
                    entry_reservation_expires_at=now + timedelta(days=1),
                )
            )
        trigger_key = self._trigger_key()
        assert _row_count(db_path, "triggers", trigger_key) == 0
        assert _row_count(db_path, "risk_evaluation_attempts", trigger_key) == 0
        assert _row_count(db_path, "admission_verdicts", trigger_key) == 0

    def test_rejects_when_evaluated_at_is_after_economic_expiry_at(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        now = datetime.now(UTC)
        with pytest.raises(EconomicSignalExpiredError):
            service.evaluate_and_admit_entry(
                **self._kwargs(
                    evaluated_at=now,
                    economic_expiry_at=now - timedelta(seconds=1),
                    entry_reservation_expires_at=now + timedelta(days=1),
                )
            )
        trigger_key = self._trigger_key()
        assert _row_count(db_path, "triggers", trigger_key) == 0
        assert _row_count(db_path, "risk_evaluation_attempts", trigger_key) == 0
        assert _row_count(db_path, "admission_verdicts", trigger_key) == 0

    def test_rejects_when_evaluated_at_equals_entry_reservation_expires_at(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        now = datetime.now(UTC)
        with pytest.raises(EntryReservationWindowExpiredError):
            service.evaluate_and_admit_entry(
                **self._kwargs(
                    evaluated_at=now,
                    economic_expiry_at=now + timedelta(hours=1),
                    entry_reservation_expires_at=now,
                )
            )
        trigger_key = self._trigger_key()
        assert _row_count(db_path, "triggers", trigger_key) == 0
        assert _row_count(db_path, "risk_evaluation_attempts", trigger_key) == 0
        assert _row_count(db_path, "admission_verdicts", trigger_key) == 0

    def test_rejects_when_evaluated_at_is_after_entry_reservation_expires_at(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        now = datetime.now(UTC)
        with pytest.raises(EntryReservationWindowExpiredError):
            service.evaluate_and_admit_entry(
                **self._kwargs(
                    evaluated_at=now,
                    economic_expiry_at=now + timedelta(hours=1),
                    entry_reservation_expires_at=now - timedelta(seconds=1),
                )
            )
        trigger_key = self._trigger_key()
        assert _row_count(db_path, "triggers", trigger_key) == 0
        assert _row_count(db_path, "risk_evaluation_attempts", trigger_key) == 0
        assert _row_count(db_path, "admission_verdicts", trigger_key) == 0
