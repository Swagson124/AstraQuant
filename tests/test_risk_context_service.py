"""Tests for tradebot.execution.admission.risk_context_service: the final
trusted admission/runtime composition. Real SQLite, real adapters/stores, a
fake broker -- no network, no paper/live action."""

from __future__ import annotations

import dataclasses
import decimal
import hashlib
import inspect
import json
import shutil
import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.atr_evidence import ATR_EVIDENCE_SCHEMA_VERSION, AtrEvidence
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config
from tradebot.core.identity import (
    build_atr_evidence_identity,
    build_atr_evidence_stable_identity,
    build_expected_child_spec_id,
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
from tradebot.core.scaled_decimal import (
    RoundingDirection,
    ceil_protective_stop_price,
    floor_buy_limit_price,
    from_scaled_int,
    to_scaled_int,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission import phase7b_schema, phase8_execution_schema
from tradebot.execution.admission import risk_context_service as rcs
from tradebot.execution.admission.phase7b_signal_intake_models import EnvelopeConflictError
from tradebot.execution.admission.phase7d_capital_control_store import Phase7DCapitalControlStore
from tradebot.execution.admission.risk_context_service import (
    AdmissionVerdict,
    AdmissionVerdictConflictError,
    AdmissionVerdictRowIntegrityError,
    EconomicSignalExpiredError,
    EntryReservationWindowExpiredError,
    MissingStopDistanceProvenanceError,
    RiskContextService,
    RiskContextServiceAlreadyBootstrappedError,
    RiskContextServiceConstructionForbiddenError,
    RiskContextServiceInputError,
    RiskContextServiceNotBootstrappedError,
)
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.journal import OrderJournal
from tradebot.risk.atr_stop_sizing import (
    AtrStopSizingInputError,
    build_atr_stop_candidate_for_strategy,
    resolve_stop_atr_multiple,
)
from tradebot.risk.policy_authority import SUPPORTED_RISK_EVALUATOR_VERSION, build_canonical_policy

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
    def __init__(
        self,
        positions: list[Position] | None = None,
        open_orders: list[Order] | None = None,
    ) -> None:
        self._reading = (_account(), positions or [], open_orders or [])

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

    def __init__(
        self,
        atr_value: Decimal = Decimal("3.00"),
        atr_scale: int = 2,
        acquired_at: datetime | None = None,
    ) -> None:
        self._atr_value = atr_value
        self._atr_scale = atr_scale
        # Captured at construction time by default (always strictly before
        # any later evaluated_at the test itself captures) so real
        # wall-clock drift between this fake authority's acquisition and
        # the freshness check inside risk.atr_evidence_authority can never
        # race past evaluated_at or exceed MAX_ATR_EVIDENCE_AGE. A test may
        # instead supply an explicit, deterministically distinct
        # `acquired_at` to prove a real reacquisition timestamp change
        # without relying on wall-clock timing between two constructions.
        self._acquired_at = acquired_at if acquired_at is not None else datetime.now(UTC)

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
        stable_identity = build_atr_evidence_stable_identity(
            symbol=symbol,
            timeframe=timeframe,
            decision_time=decision_time,
            bar_identity=bar_identity,
            atr_period=atr_period,
            atr_value=self._atr_value,
            atr_scale=self._atr_scale,
            source_identity="fake-atr-authority",
            source_version="v1",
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
            stable_identity=stable_identity,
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
    skip_daily_baseline: bool = False,
    skip_high_water_mark: bool = False,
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
            migrate_phase7d_schema_v7,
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
        migrate_phase7d_schema_v7(conn)
        migrate_phase7e_schema(conn)
        store = Phase7DCapitalControlStore(conn)
        if not skip_daily_baseline:
            store.initialize_or_roll_daily_baseline(
                snapshot_acquired_at=BAR_END - timedelta(hours=1),
                account_equity=daily_baseline_equity,
                money_scale=2,
                account_snapshot_identity="seed",
            )
        if not skip_high_water_mark:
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


def test_ensure_schema_applies_v1_through_v9_in_order(tmp_path):
    service = RiskContextService.bootstrap(
        db_path=tmp_path / "j.sqlite3", broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
    )
    conn = open_connection(tmp_path / "j.sqlite3")
    service._ensure_schema(conn)  # noqa: SLF001
    rows = conn.execute(
        "SELECT migration_version, applied_at FROM schema_migrations "
        "WHERE migration_version LIKE 'phase_8_execution_v%' ORDER BY applied_at"
    ).fetchall()
    versions = [r["migration_version"] for r in rows]
    assert versions == [
        rcs.phase8_execution_schema.MIGRATION_VERSION,
        rcs.phase8_execution_schema.MIGRATION_VERSION_V2,
        rcs.phase8_execution_schema.MIGRATION_VERSION_V3,
        rcs.phase8_execution_schema.MIGRATION_VERSION_V4,
        rcs.phase8_execution_schema.MIGRATION_VERSION_V5,
        rcs.phase8_execution_schema.MIGRATION_VERSION_V6,
        rcs.phase8_execution_schema.MIGRATION_VERSION_V7,
        rcs.phase8_execution_schema.MIGRATION_VERSION_V8,
        rcs.phase8_execution_schema.MIGRATION_VERSION_V9,
    ]
    applied_ats = [r["applied_at"] for r in rows]
    assert applied_ats == sorted(applied_ats)
    # calling twice is idempotent
    service._ensure_schema(conn)  # noqa: SLF001
    rows_second = conn.execute(
        "SELECT COUNT(*) AS n FROM schema_migrations "
        "WHERE migration_version LIKE 'phase_8_execution_v%'"
    ).fetchone()
    assert rows_second["n"] == 9


def test_ensure_schema_upgrades_existing_v6_db_to_v8(tmp_path):
    """The fast path (an existing Phase 8 DB) must chain the same
    v6 -> v7 -> v8 upgrade the fresh chain applies, not stall at an earlier
    version forever."""
    db_path = tmp_path / "j.sqlite3"
    service = RiskContextService.bootstrap(
        db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
    )
    conn = open_connection(db_path)
    try:
        service._ensure_schema(conn)  # noqa: SLF001 -- seeds the full v1-v8 chain once

        # Simulate a process restart against an already-ledgered DB: a
        # fresh bootstrap's very first _ensure_schema call must still reach
        # v8 via the phase8_started fast path, not the fresh-chain branch.
        RiskContextService._reset_for_testing()
        restarted = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        restarted._ensure_schema(conn)  # noqa: SLF001

        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (rcs.phase8_execution_schema.MIGRATION_VERSION_V8,),
        ).fetchone()
        assert row is not None
        assert row["migration_checksum"] == rcs.phase8_execution_schema.MIGRATION_CHECKSUM_V8
        assert row[
            "schema_fingerprint"
        ] == rcs.phase8_execution_schema.compute_owned_schema_fingerprint_v8(conn)
    finally:
        conn.close()


def _build_phase8_v7_only_conn(db_path: Path):
    """A DB with the full v1-v7/Phase 7B/7D/7E predecessor chain applied --
    never v8 -- so `RiskContextService._ensure_schema`'s fast path is the
    one exercised for a genuine v7 -> v8 upgrade, not merely a NOOP
    re-verification of an already-v8 chain."""
    conn = open_connection(db_path)
    from tradebot.execution.admission.phase7d_schema import (
        migrate_phase7d_schema,
        migrate_phase7d_schema_v2,
        migrate_phase7d_schema_v3,
        migrate_phase7d_schema_v4,
        migrate_phase7d_schema_v5,
        migrate_phase7d_schema_v6,
        migrate_phase7d_schema_v7,
    )
    from tradebot.execution.admission.phase7e_admission_verdict_schema import (
        migrate_phase7e_schema,
        migrate_phase7e_schema_v2,
        migrate_phase7e_schema_v3,
    )
    from tradebot.execution.admission.schema import init_schema

    init_schema(conn)
    conn.commit()
    phase7b_schema.migrate_phase7b_schema(conn)
    migrate_phase7d_schema(conn)
    migrate_phase7d_schema_v2(conn)
    migrate_phase7d_schema_v3(conn)
    migrate_phase7d_schema_v4(conn)
    migrate_phase7d_schema_v5(conn)
    migrate_phase7d_schema_v6(conn)
    migrate_phase7d_schema_v7(conn)
    migrate_phase7e_schema(conn)
    migrate_phase7e_schema_v2(conn)
    migrate_phase7e_schema_v3(conn)
    rcs.phase8_execution_schema.migrate_phase8_execution_schema(conn)
    rcs.phase8_execution_schema.migrate_phase8_execution_schema_v2(conn)
    rcs.phase8_execution_schema.migrate_phase8_execution_schema_v3(conn)
    rcs.phase8_execution_schema.migrate_phase8_execution_schema_v4(conn)
    rcs.phase8_execution_schema.migrate_phase8_execution_schema_v5(
        conn, config_dir=DEFAULT_CONFIG_DIR
    )
    rcs.phase8_execution_schema.migrate_phase8_execution_schema_v6(
        conn, config_dir=DEFAULT_CONFIG_DIR
    )
    rcs.phase8_execution_schema.migrate_phase8_execution_schema_v7(
        conn, config_dir=DEFAULT_CONFIG_DIR
    )
    conn.commit()
    return conn


def test_ensure_schema_upgrades_existing_v7_db_to_v8(tmp_path):
    """A process restart against a DB whose Phase 8 execution schema chain
    stopped exactly at v7 must reach v8 through the fast (`phase8_started`)
    path -- never the fresh-chain branch, and never re-invoking v6/v7's own
    NOOP re-verification once v8 has since applied (which would (correctly)
    report v4's live aggregate as drifted a second time)."""
    db_path = tmp_path / "j.sqlite3"
    conn = _build_phase8_v7_only_conn(db_path)
    try:
        v8_row_before = conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
            (rcs.phase8_execution_schema.MIGRATION_VERSION_V8,),
        ).fetchone()
        assert v8_row_before is None

        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        service._ensure_schema(conn)  # noqa: SLF001

        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (rcs.phase8_execution_schema.MIGRATION_VERSION_V8,),
        ).fetchone()
        assert row is not None
        assert row["migration_checksum"] == rcs.phase8_execution_schema.MIGRATION_CHECKSUM_V8
        assert row[
            "schema_fingerprint"
        ] == rcs.phase8_execution_schema.compute_owned_schema_fingerprint_v8(conn)

        # Idempotent re-invocation on the same already-v8 connection.
        service._ensure_schema(conn)  # noqa: SLF001
        count = conn.execute(
            "SELECT COUNT(*) AS n FROM schema_migrations WHERE migration_version=?",
            (rcs.phase8_execution_schema.MIGRATION_VERSION_V8,),
        ).fetchone()["n"]
        assert count == 1
    finally:
        conn.close()


def _build_phase8_v8_only_conn(db_path: Path):
    """A DB with the full v1-v8/Phase 7B/7D/7E predecessor chain applied --
    never v9 -- so `RiskContextService._ensure_schema`'s fast path is the
    one exercised for a genuine v8 -> v9 upgrade, not merely a NOOP
    re-verification of an already-v9 chain."""
    conn = _build_phase8_v7_only_conn(db_path)
    rcs.phase8_execution_schema.migrate_phase8_execution_schema_v8(
        conn, config_dir=DEFAULT_CONFIG_DIR
    )
    conn.commit()
    return conn


def test_ensure_schema_upgrades_existing_v8_db_to_v9(tmp_path):
    """A process restart against a DB whose Phase 8 execution schema chain
    stopped exactly at v8 must reach v9 through the fast (`phase8_started`)
    path -- never the fresh-chain branch, and never re-invoking v6/v7's own
    NOOP re-verification once v9 has since applied (which would (correctly)
    report v4's live aggregate as drifted a third time)."""
    db_path = tmp_path / "j.sqlite3"
    conn = _build_phase8_v8_only_conn(db_path)
    try:
        v9_row_before = conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
            (rcs.phase8_execution_schema.MIGRATION_VERSION_V9,),
        ).fetchone()
        assert v9_row_before is None

        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        service._ensure_schema(conn)  # noqa: SLF001

        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (rcs.phase8_execution_schema.MIGRATION_VERSION_V9,),
        ).fetchone()
        assert row is not None
        assert row["migration_checksum"] == rcs.phase8_execution_schema.MIGRATION_CHECKSUM_V9
        assert row[
            "schema_fingerprint"
        ] == rcs.phase8_execution_schema.compute_owned_schema_fingerprint_v9(conn)

        # Idempotent re-invocation on the same already-v9 connection.
        service._ensure_schema(conn)  # noqa: SLF001
        count = conn.execute(
            "SELECT COUNT(*) AS n FROM schema_migrations WHERE migration_version=?",
            (rcs.phase8_execution_schema.MIGRATION_VERSION_V9,),
        ).fetchone()["n"]
        assert count == 1
    finally:
        conn.close()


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

    def test_rejects_when_high_water_mark_not_initialized(self, tmp_path):
        """The pre-T0 high-water-mark checkpoint (independent-review
        remediation, 3rd round, Finding 1) now runs strictly before any
        T0/admission work, including the daily-baseline read -- so when
        neither anchor is ever initialized, the HWM checkpoint's own
        fail-closed check is what surfaces first."""
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(RiskContextServiceInputError, match="high-water mark"):
            service.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )

    def test_rejects_when_daily_baseline_not_initialized_but_hwm_is(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path, skip_daily_baseline=True)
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

    def test_upgrades_phase7d_v1_to_v6_before_replaying_phase7b(self, tmp_path):
        from tradebot.execution.admission import phase7d_schema
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.schema import init_schema

        db_path = tmp_path / "phase7d-v6-upgrade.sqlite3"
        conn = open_connection(db_path)
        try:
            init_schema(conn)
            conn.commit()
            migrate_phase7b_schema(conn)
            phase7d_schema.migrate_phase7d_schema(conn)
            phase7d_schema.migrate_phase7d_schema_v2(conn)
            phase7d_schema.migrate_phase7d_schema_v3(conn)
            phase7d_schema.migrate_phase7d_schema_v4(conn)
            phase7d_schema.migrate_phase7d_schema_v5(conn)
            phase7d_schema.migrate_phase7d_schema_v6(conn)
        finally:
            conn.close()

        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(RiskContextServiceInputError, match="high-water mark"):
            service.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )

        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
                "WHERE migration_version=?",
                (phase7d_schema.MIGRATION_VERSION_V7,),
            ).fetchone()
            assert row["migration_checksum"] == phase7d_schema.MIGRATION_CHECKSUM_V7
            assert row["schema_fingerprint"] == phase7d_schema.compute_owned_schema_fingerprint_v7(
                conn
            )
        finally:
            conn.close()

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

    def test_historical_admission_uses_bootstrap_clock_for_broker_evidence(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        evaluated_at = BAR_END + timedelta(minutes=1)
        service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_FakeBroker(),
            atr_provider=_FakeAtrProvider(acquired_at=evaluated_at),
            clock=lambda: evaluated_at,
        )

        verdict = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=evaluated_at + timedelta(minutes=5),
            entry_reservation_expires_at=evaluated_at + timedelta(minutes=10),
            evaluated_at=evaluated_at,
            ownership_token="historical-owner",
        )

        assert verdict.outcome == "ADMITTED"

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

    def test_replay_succeeds_when_only_atr_acquired_at_changed(self, tmp_path):
        """Finding 3 (independent review, 3rd round, IMPORTANT): a real
        reacquisition of economically identical ATR evidence -- same
        symbol/timeframe/decision_time/bar/period/value/scale/source
        identity/version, only `acquired_at` genuinely different -- must
        replay successfully, never be treated as a conflicting retry.
        Two independently bootstrapped services, each with its own
        `_FakeAtrProvider(atr_value=Decimal("3.00"))` instance, naturally
        capture a different real `acquired_at` at construction time (the
        exact scenario a live authority reacquiring evidence produces on
        every replay) while sharing identical economics/source."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        signal = _signal()
        now = datetime.now(UTC)
        service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_FakeBroker(),
            atr_provider=_FakeAtrProvider(atr_value=Decimal("3.00"), acquired_at=now),
        )
        first = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=now,
            ownership_token="owner-1",
        )
        assert first.outcome == "ADMITTED"

        RiskContextService._reset_for_testing()
        later = now + timedelta(seconds=5)
        service_2 = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_FakeBroker(),
            atr_provider=_FakeAtrProvider(atr_value=Decimal("3.00"), acquired_at=later),
        )
        second = service_2.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=later,
            ownership_token="owner-2",
        )
        assert second.verdict_id == first.verdict_id
        assert second.verdict_hash == first.verdict_hash
        assert second.outcome == "ADMITTED"

    def test_replay_rejects_when_atr_evidence_source_identity_changed(self, tmp_path):
        """A changed *source* (not just a changed value) is also a real
        economics/provenance change the stable identity must catch."""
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

        class _DifferentSourceAtrProvider(_FakeAtrProvider):
            def get_atr_evidence(self, **kwargs):
                evidence = super().get_atr_evidence(**kwargs)
                identity = build_atr_evidence_identity(
                    symbol=evidence.symbol,
                    timeframe=evidence.timeframe,
                    decision_time=evidence.decision_time,
                    bar_identity=evidence.bar_identity,
                    atr_period=evidence.atr_period,
                    atr_value=evidence.atr_value,
                    atr_scale=evidence.atr_scale,
                    source_identity="other-atr-authority",
                    source_version=evidence.source_version,
                    acquired_at=evidence.acquired_at,
                )
                stable_identity = build_atr_evidence_stable_identity(
                    symbol=evidence.symbol,
                    timeframe=evidence.timeframe,
                    decision_time=evidence.decision_time,
                    bar_identity=evidence.bar_identity,
                    atr_period=evidence.atr_period,
                    atr_value=evidence.atr_value,
                    atr_scale=evidence.atr_scale,
                    source_identity="other-atr-authority",
                    source_version=evidence.source_version,
                )
                return AtrEvidence(
                    schema_version=evidence.schema_version,
                    symbol=evidence.symbol,
                    timeframe=evidence.timeframe,
                    decision_time=evidence.decision_time,
                    bar_identity=evidence.bar_identity,
                    atr_period=evidence.atr_period,
                    atr_value=evidence.atr_value,
                    atr_scale=evidence.atr_scale,
                    source_identity="other-atr-authority",
                    source_version=evidence.source_version,
                    acquired_at=evidence.acquired_at,
                    evidence_identity=identity,
                    stable_identity=stable_identity,
                )

        service_2 = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_FakeBroker(),
            atr_provider=_DifferentSourceAtrProvider(atr_value=Decimal("3.00")),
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

    def _admit_then_corrupt_column(
        self,
        tmp_path,
        *,
        column: str,
        corrupt_sql_value: str,
        expected_exception: type[Exception] | tuple[type[Exception], ...] = (
            AdmissionVerdictConflictError
        ),
    ):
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
        with pytest.raises(expected_exception):
            service_2.evaluate_and_admit_entry(**kwargs)

    def test_replay_rejects_forged_verdict_hash(self, tmp_path):
        # A fixed first character (never a value that could coincidentally
        # match the real one) guarantees this always actually changes the
        # hash, unlike flipping to a hard-coded '0' -- which is a no-op,
        # and silently leaves this test green, roughly 1 in 16 times a
        # real sha256 digest already starts with '0'.
        self._admit_then_corrupt_column(
            tmp_path,
            column="verdict_hash",
            corrupt_sql_value=(
                "(CASE WHEN substr(verdict_hash, 1, 1) = 'f' THEN 'e' ELSE 'f' END) "
                "|| substr(verdict_hash, 2)"
            ),
        )

    def test_replay_rejects_corrupted_verdict_id(self, tmp_path):
        # A corrupted verdict_id also breaks the companion ATR tables' own
        # FK-based lookup (they key on verdict_id) -- independent-review
        # remediation, 4th round, Finding 2a's own guard_findings/atr-
        # fields cross-check now catches that broken linkage in
        # `_row_to_verdict` itself, before the verdict_id-vs-canonical_json
        # comparison this test originally isolated ever runs. Both are
        # legitimate fail-closed outcomes for a corrupted verdict_id.
        self._admit_then_corrupt_column(
            tmp_path,
            column="verdict_id",
            corrupt_sql_value="'vrd-corrupted-0000000000000000'",
            expected_exception=(AdmissionVerdictConflictError, AdmissionVerdictRowIntegrityError),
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

    def _admit_then_forge_consistent_row(
        self,
        tmp_path,
        *,
        column_overrides: dict[str, object],
        payload_overrides: dict[str, object] | None = None,
    ):
        """Independent-review remediation, 3rd round, Finding 2: unlike
        `_admit_then_corrupt_column` (which deliberately makes
        canonical_json/verdict_hash *disagree* with a tampered column to
        prove the existing self-consistency checks catch that), this
        helper forges a row that is internally *consistent* -- the
        tampered column(s), plus a freshly recomputed canonical_json and
        verdict_hash that fully agree with the tampered content -- to
        prove that self-consistency alone is not enough. Only a real
        exact-type/domain reconstruction (this session's fix) can catch
        this; the existing byte-for-byte recompute/compare checks are
        satisfied by construction and must not be relied on here."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        first = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert first.outcome == "ADMITTED"

        from tradebot.execution.admission.phase7e_admission_verdict_schema import TRIGGER_DDL

        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT canonical_json FROM admission_verdicts WHERE verdict_id = ?",
                (first.verdict_id,),
            ).fetchone()
            payload = json.loads(row["canonical_json"])
            payload.update(payload_overrides or {})
            forged_canonical_json = rcs._canonical_json(payload)  # noqa: SLF001
            forged_verdict_hash = hashlib.sha256(forged_canonical_json.encode("utf-8")).hexdigest()

            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
            set_clause = ", ".join(f"{col} = ?" for col in column_overrides)
            conn.execute(
                f"UPDATE admission_verdicts SET {set_clause}, canonical_json = ?, "
                "verdict_hash = ? WHERE verdict_id = ?",
                (
                    *column_overrides.values(),
                    forged_canonical_json,
                    forged_verdict_hash,
                    first.verdict_id,
                ),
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
        service_2.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-2",
        )

    def test_replay_rejects_forged_real_candidate_quantity_scaled(self, tmp_path):
        """The exact reproduction the independent review named: a forged
        `REAL` `1.5` in `candidate_quantity_scaled` (an `INTEGER NOT NULL`
        column with no `CHECK` restricting its storage class), with
        canonical_json/verdict_hash recomputed to consistently embed the
        same forged value -- SQLite's own schema does not reject this,
        and the pre-existing self-consistency checks alone would not
        either. Must raise before any hash/identity comparison ever runs,
        and must never leak a float into `AdmissionVerdict`."""
        with pytest.raises(AdmissionVerdictRowIntegrityError):
            self._admit_then_forge_consistent_row(
                tmp_path,
                column_overrides={"candidate_quantity_scaled": 1.5},
                payload_overrides={"candidate_quantity_scaled": 1.5},
            )

    def test_replay_rejects_forged_real_quantity_scale(self, tmp_path):
        """A hostile fractional `REAL` scale (`2.5`) -- scales are
        integers by contract; SQLite's INTEGER affinity only converts a
        REAL to INTEGER when it is losslessly representable, so a
        fractional value genuinely persists as REAL storage class."""
        with pytest.raises(AdmissionVerdictRowIntegrityError):
            self._admit_then_forge_consistent_row(
                tmp_path,
                column_overrides={"quantity_scale": 2.5},
                payload_overrides={"quantity_scale": 2.5},
            )

    def test_replay_rejects_negative_candidate_notional_scaled(self, tmp_path):
        with pytest.raises(AdmissionVerdictRowIntegrityError):
            self._admit_then_forge_consistent_row(
                tmp_path,
                column_overrides={"candidate_notional_scaled": -1},
                payload_overrides={"candidate_notional_scaled": -1},
            )

    def test_replay_rejects_bool_like_integer_passed_in_guard_findings(self, tmp_path):
        """`guard_findings_json`'s own `passed` field must be an exact
        JSON boolean -- a hostile `1`/`0` integer substitute (which SQLite/
        JSON's own `json_valid` CHECK does not distinguish from a real
        boolean) must never be silently accepted as truthy/falsy."""
        forged_findings = [
            {"guard": "broker_snapshot_authority", "passed": 1, "detail": "ok"},
        ]
        with pytest.raises(AdmissionVerdictRowIntegrityError):
            self._admit_then_forge_consistent_row(
                tmp_path,
                column_overrides={"guard_findings_json": json.dumps(forged_findings)},
                payload_overrides={"guard_findings": forged_findings},
            )

    def test_replay_rejects_extra_key_in_guard_finding(self, tmp_path):
        forged_findings = [
            {
                "guard": "broker_snapshot_authority",
                "passed": True,
                "detail": "ok",
                "extra_hostile_key": "x",
            },
        ]
        with pytest.raises(AdmissionVerdictRowIntegrityError):
            self._admit_then_forge_consistent_row(
                tmp_path,
                column_overrides={"guard_findings_json": json.dumps(forged_findings)},
                payload_overrides={"guard_findings": forged_findings},
            )

    def test_replay_rejects_malformed_evaluated_at_timestamp(self, tmp_path):
        """A `Z`-suffixed (or otherwise non-canonical) spelling is never
        the exact `.isoformat()` text this service ever writes -- a value
        that only parses as *equivalent* under a different spelling can
        only have originated out-of-band."""
        with pytest.raises(AdmissionVerdictRowIntegrityError):
            self._admit_then_forge_consistent_row(
                tmp_path,
                column_overrides={"evaluated_at": "2026-01-01T00:00:00Z"},
                payload_overrides={"evaluated_at": "2026-01-01T00:00:00Z"},
            )

    def test_replay_rejects_invalid_outcome_enum_value(self, tmp_path):
        """`outcome` is protected by the table's own `CHECK` constraint,
        but this proves the Python-layer domain reconstruction fails
        closed on its own too -- e.g. if that `CHECK` were ever also
        bypassed alongside the immutability trigger."""
        with pytest.raises((AdmissionVerdictRowIntegrityError, sqlite3.IntegrityError)):
            self._admit_then_forge_consistent_row(
                tmp_path,
                column_overrides={"outcome": "PENDING"},
                payload_overrides={"outcome": "PENDING"},
            )

    def test_replay_rejects_non_hex_nested_atr_stable_evidence_identity(self, tmp_path):
        """Nested ATR evidence domain (independent-review remediation, 3rd
        round, Finding 2): `admission_verdict_atr_stable_identity.atr_
        stable_evidence_identity`'s own `CHECK` only constrains `length(...)
        = 64`, never the hex charset -- a 64-character non-hex value (e.g.
        64 `'z'` characters) satisfies that `CHECK` but is not honestly a
        hex digest. canonical_json's own `atr_stable_evidence_identity`
        is recomputed to consistently embed the same forged value."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        first = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert first.outcome == "ADMITTED"
        assert first.atr_stable_evidence_identity is not None

        from tradebot.execution.admission.phase7e_admission_verdict_schema import (
            TRIGGER_DDL,
            TRIGGER_DDL_V3,
        )

        forged_stable_identity = "z" * 64
        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT canonical_json FROM admission_verdicts WHERE verdict_id = ?",
                (first.verdict_id,),
            ).fetchone()
            payload = json.loads(row["canonical_json"])
            payload["atr_stable_evidence_identity"] = forged_stable_identity
            forged_canonical_json = rcs._canonical_json(payload)  # noqa: SLF001
            forged_verdict_hash = hashlib.sha256(forged_canonical_json.encode("utf-8")).hexdigest()

            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DROP TRIGGER trg_admission_verdict_atr_stable_identity_immutable_update")
            conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
            conn.execute(
                "UPDATE admission_verdict_atr_stable_identity "
                "SET atr_stable_evidence_identity = ? WHERE verdict_id = ?",
                (forged_stable_identity, first.verdict_id),
            )
            conn.execute(
                "UPDATE admission_verdicts SET canonical_json = ?, verdict_hash = ? "
                "WHERE verdict_id = ?",
                (forged_canonical_json, forged_verdict_hash, first.verdict_id),
            )
            for stmt in TRIGGER_DDL:
                conn.execute(stmt)
            for stmt in TRIGGER_DDL_V3:
                conn.execute(stmt)
            conn.commit()
        finally:
            conn.close()

        RiskContextService._reset_for_testing()
        service_2 = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(AdmissionVerdictRowIntegrityError):
            service_2.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-2",
            )

    def test_replay_rejects_when_atr_companion_rows_deleted_despite_atr_guard_finding(
        self, tmp_path
    ):
        """Independent-review remediation, 4th round, Finding 2a
        reproduction (a): after an ADMITTED verdict with a successful
        atr_evidence_authority finding, delete both ATR companion rows,
        null all three canonical ATR fields, and recompute canonical_json/
        verdict_hash to stay internally consistent. The persisted
        guard_findings array (itself immutable, hashed content) still
        proves ATR evidence was genuinely acquired for this decision --
        replay must fail closed, never silently accept
        atr_evidence_identity=None just because the row claims it."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        first = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert first.outcome == "ADMITTED"
        assert first.atr_evidence_identity is not None

        from tradebot.execution.admission.phase7e_admission_verdict_schema import (
            TRIGGER_DDL,
            TRIGGER_DDL_V2,
            TRIGGER_DDL_V3,
        )

        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT canonical_json FROM admission_verdicts WHERE verdict_id = ?",
                (first.verdict_id,),
            ).fetchone()
            payload = json.loads(row["canonical_json"])
            payload["atr_evidence_identity"] = None
            payload["atr_evidence_acquired_at"] = None
            payload["atr_stable_evidence_identity"] = None
            forged_canonical_json = rcs._canonical_json(payload)  # noqa: SLF001
            forged_verdict_hash = hashlib.sha256(forged_canonical_json.encode("utf-8")).hexdigest()

            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DROP TRIGGER trg_admission_verdict_atr_evidence_immutable_delete")
            conn.execute("DROP TRIGGER trg_admission_verdict_atr_stable_identity_immutable_delete")
            conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
            conn.execute(
                "DELETE FROM admission_verdict_atr_evidence WHERE verdict_id = ?",
                (first.verdict_id,),
            )
            conn.execute(
                "DELETE FROM admission_verdict_atr_stable_identity WHERE verdict_id = ?",
                (first.verdict_id,),
            )
            conn.execute(
                "UPDATE admission_verdicts SET canonical_json = ?, verdict_hash = ? "
                "WHERE verdict_id = ?",
                (forged_canonical_json, forged_verdict_hash, first.verdict_id),
            )
            for stmt in TRIGGER_DDL:
                conn.execute(stmt)
            for stmt in TRIGGER_DDL_V2:
                conn.execute(stmt)
            for stmt in TRIGGER_DDL_V3:
                conn.execute(stmt)
            conn.commit()
        finally:
            conn.close()

        RiskContextService._reset_for_testing()
        service_2 = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(AdmissionVerdictRowIntegrityError):
            service_2.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-2",
            )

    def test_replay_rejects_when_atr_acquired_at_forged_far_outside_freshness_bound(self, tmp_path):
        """Independent-review remediation, 4th round, Finding 2b
        reproduction (b): change persisted atr_evidence_acquired_at to a
        timestamp far outside risk.atr_evidence_authority's own
        MAX_ATR_EVIDENCE_AGE freshness bound relative to this row's own
        persisted evaluated_at, with canonical_json/verdict_hash
        recomputed to stay consistent -- while leaving the acquisition-
        inclusive atr_evidence_identity unchanged. This combination could
        never have passed the original acquisition's own freshness check,
        so replay must fail closed."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        first = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert first.outcome == "ADMITTED"
        assert first.atr_evidence_identity is not None

        from tradebot.execution.admission.phase7e_admission_verdict_schema import (
            TRIGGER_DDL,
            TRIGGER_DDL_V3,
        )

        forged_acquired_at = "2020-01-01T00:00:00+00:00"
        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT canonical_json FROM admission_verdicts WHERE verdict_id = ?",
                (first.verdict_id,),
            ).fetchone()
            payload = json.loads(row["canonical_json"])
            # atr_evidence_identity/atr_stable_evidence_identity are left
            # completely untouched -- only acquired_at is forged, exactly
            # the reproduction named: the full acquisition-inclusive
            # identity no longer honestly corresponds to this timestamp.
            payload["atr_evidence_acquired_at"] = forged_acquired_at
            forged_canonical_json = rcs._canonical_json(payload)  # noqa: SLF001
            forged_verdict_hash = hashlib.sha256(forged_canonical_json.encode("utf-8")).hexdigest()

            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DROP TRIGGER trg_admission_verdict_atr_stable_identity_immutable_update")
            conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
            conn.execute(
                "UPDATE admission_verdict_atr_stable_identity "
                "SET atr_evidence_acquired_at = ? WHERE verdict_id = ?",
                (forged_acquired_at, first.verdict_id),
            )
            conn.execute(
                "UPDATE admission_verdicts SET canonical_json = ?, verdict_hash = ? "
                "WHERE verdict_id = ?",
                (forged_canonical_json, forged_verdict_hash, first.verdict_id),
            )
            for stmt in TRIGGER_DDL:
                conn.execute(stmt)
            for stmt in TRIGGER_DDL_V3:
                conn.execute(stmt)
            conn.commit()
        finally:
            conn.close()

        RiskContextService._reset_for_testing()
        service_2 = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(AdmissionVerdictRowIntegrityError):
            service_2.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-2",
            )

    def test_replay_rejects_atr_acquired_at_shifted_one_second_within_freshness_bound(
        self, tmp_path
    ):
        """Independent-review remediation, 5th round, Finding 2
        reproduction: shift persisted `atr_evidence_acquired_at` backward
        by exactly one second (still comfortably within `MAX_ATR_EVIDENCE_
        AGE`, so the pure row-level freshness-bound check in
        `_CanonicalVerdictPayload` cannot catch it) while leaving the
        acquisition-inclusive `atr_evidence_identity` completely
        unchanged -- canonical_json/verdict_hash recomputed to stay
        internally consistent. This is an internally self-consistent but
        economically impossible pair: changing `acquired_at` must change
        `evidence_identity`, since `acquired_at` is part of its hashed
        content. Replay must recompute the full identity from the freshly
        reconstructed economics (which agree with the persisted
        `atr_stable_evidence_identity` -- the existing stable-identity
        check alone does not catch this) combined with this row's own
        persisted `atr_evidence_acquired_at`, and reject the
        disagreement."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        first = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert first.outcome == "ADMITTED"
        assert first.atr_evidence_identity is not None

        from tradebot.execution.admission.phase7e_admission_verdict_schema import (
            TRIGGER_DDL,
            TRIGGER_DDL_V3,
        )

        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT canonical_json FROM admission_verdicts WHERE verdict_id = ?",
                (first.verdict_id,),
            ).fetchone()
            payload = json.loads(row["canonical_json"])
            original_acquired_at = datetime.fromisoformat(payload["atr_evidence_acquired_at"])
            shifted_acquired_at = (original_acquired_at - timedelta(seconds=1)).isoformat()
            # atr_evidence_identity is deliberately left untouched -- an
            # impossible pair, since a genuine identity is always
            # recomputed from the acquired_at it was actually built with.
            payload["atr_evidence_acquired_at"] = shifted_acquired_at
            forged_canonical_json = rcs._canonical_json(payload)  # noqa: SLF001
            forged_verdict_hash = hashlib.sha256(forged_canonical_json.encode("utf-8")).hexdigest()

            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DROP TRIGGER trg_admission_verdict_atr_stable_identity_immutable_update")
            conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
            conn.execute(
                "UPDATE admission_verdict_atr_stable_identity "
                "SET atr_evidence_acquired_at = ? WHERE verdict_id = ?",
                (shifted_acquired_at, first.verdict_id),
            )
            conn.execute(
                "UPDATE admission_verdicts SET canonical_json = ?, verdict_hash = ? "
                "WHERE verdict_id = ?",
                (forged_canonical_json, forged_verdict_hash, first.verdict_id),
            )
            for stmt in TRIGGER_DDL:
                conn.execute(stmt)
            for stmt in TRIGGER_DDL_V3:
                conn.execute(stmt)
            conn.commit()
        finally:
            conn.close()

        RiskContextService._reset_for_testing()
        service_2 = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(AdmissionVerdictConflictError):
            service_2.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-2",
            )

    def test_replay_rejects_when_atr_evidence_authority_finding_removed_but_later_guards_retained(
        self, tmp_path
    ):
        """Independent-review remediation, 5th round, Finding 3
        reproduction: remove only the `atr_evidence_authority`
        guard_findings entry (and its two companion rows, nulling the
        three canonical ATR fields) while retaining `atr_stop_sizing` and
        every later successful guard finding, recomputing canonical_json/
        verdict_hash to stay internally consistent. The prior all-
        present/all-absent-together check alone cannot catch this (both
        sides of that check are removed together, satisfied by
        construction); only a guard-sequence-position validator that
        requires `atr_evidence_authority` at its own deterministic index
        -- immediately before `atr_stop_sizing` -- catches the missing/
        reordered entry."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        first = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert first.outcome == "ADMITTED"
        assert any(
            finding.guard == "atr_evidence_authority" and finding.passed
            for finding in first.guard_findings
        )
        assert any(finding.guard == "atr_stop_sizing" for finding in first.guard_findings)

        from tradebot.execution.admission.phase7e_admission_verdict_schema import (
            TRIGGER_DDL,
            TRIGGER_DDL_V2,
            TRIGGER_DDL_V3,
        )

        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT canonical_json FROM admission_verdicts WHERE verdict_id = ?",
                (first.verdict_id,),
            ).fetchone()
            payload = json.loads(row["canonical_json"])
            payload["guard_findings"] = [
                finding
                for finding in payload["guard_findings"]
                if finding["guard"] != "atr_evidence_authority"
            ]
            payload["atr_evidence_identity"] = None
            payload["atr_evidence_acquired_at"] = None
            payload["atr_stable_evidence_identity"] = None
            forged_canonical_json = rcs._canonical_json(payload)  # noqa: SLF001
            forged_verdict_hash = hashlib.sha256(forged_canonical_json.encode("utf-8")).hexdigest()
            forged_findings_json = json.dumps(payload["guard_findings"])

            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DROP TRIGGER trg_admission_verdict_atr_evidence_immutable_delete")
            conn.execute("DROP TRIGGER trg_admission_verdict_atr_stable_identity_immutable_delete")
            conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
            conn.execute(
                "DELETE FROM admission_verdict_atr_evidence WHERE verdict_id = ?",
                (first.verdict_id,),
            )
            conn.execute(
                "DELETE FROM admission_verdict_atr_stable_identity WHERE verdict_id = ?",
                (first.verdict_id,),
            )
            conn.execute(
                "UPDATE admission_verdicts SET guard_findings_json = ?, canonical_json = ?, "
                "verdict_hash = ? WHERE verdict_id = ?",
                (
                    forged_findings_json,
                    forged_canonical_json,
                    forged_verdict_hash,
                    first.verdict_id,
                ),
            )
            for stmt in TRIGGER_DDL:
                conn.execute(stmt)
            for stmt in TRIGGER_DDL_V2:
                conn.execute(stmt)
            for stmt in TRIGGER_DDL_V3:
                conn.execute(stmt)
            conn.commit()
        finally:
            conn.close()

        RiskContextService._reset_for_testing()
        service_2 = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(AdmissionVerdictRowIntegrityError):
            service_2.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-2",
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


class _RaisingAtrProvider:
    """A configured ATR authority that always raises -- simulates any
    later admission-path failure/crash (ATR acquisition, in this case)
    happening strictly after the pre-T0 high-water-mark checkpoint has
    already committed (independent-review remediation, 3rd round,
    Finding 1, CRITICAL)."""

    def get_atr_evidence(self, *, symbol, timeframe, decision_time, bar_identity, atr_period):
        raise RuntimeError("simulated ATR authority failure, after HWM checkpoint committed")


class TestHighWaterMarkCheckpointSurvivesALaterAdmissionFailure:
    """Finding 1 (independent review, 3rd round, CRITICAL): the durable
    high-water-mark anchor sync must be its own already-committed
    transaction, entirely outside the retained admission transaction's
    rollback domain -- a real new equity high observed this call must
    survive even when a later step in this exact same call (here: ATR
    evidence acquisition) fails or crashes and rolls the whole admission
    transaction back."""

    def test_hwm_survives_a_later_admission_failure_then_a_later_call_measures_true_drawdown(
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
            db_path=db_path, broker=high_broker, atr_provider=_RaisingAtrProvider()
        )
        with pytest.raises(RuntimeError, match="simulated ATR authority failure"):
            service.evaluate_and_admit_entry(
                signal=_signal(decision_time=BAR_END),
                source_bar=_bar(end=BAR_END, start=BAR_START),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )

        # The whole retained admission transaction rolled back -- no
        # trigger, attempt, or verdict row was ever persisted for this
        # trigger_key -- but the high-water mark, committed in its own
        # already-closed checkpoint transaction strictly before T0, is
        # unaffected by that rollback.
        trigger_key = build_trigger_key_for_signal(
            "gld_trend_following", "GLD", SignalAction.ENTER_LONG.value, BAR_END
        )
        assert _row_count(db_path, "triggers", trigger_key) == 0
        assert _row_count(db_path, "risk_evaluation_attempts", trigger_key) == 0
        assert _row_count(db_path, "admission_verdicts", trigger_key) == 0

        conn = open_connection(db_path)
        try:
            advanced = Phase7DCapitalControlStore(conn).get_current_high_water_mark()
        finally:
            conn.close()
        assert advanced is not None
        assert advanced.high_water_mark_equity == Decimal("150000")

        # A later, independent call at the true, lower equity must measure
        # drawdown against the real $150,000 peak the failed call already
        # durably observed -- never against the stale $100,000 anchor.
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
        assert "150000.00" in second_verdict.rejection_reason
        assert "100000" not in second_verdict.rejection_reason
        assert second_verdict.control_epoch_id is not None
        assert second_verdict.liquidation_batch_id is not None


class _HostileEquityBroker(BrokerInterface):
    """A broker whose `get_account()` returns a `model_construct`-bypassed
    `AccountInfo` carrying a `float` subclass whose own `__str__`/
    `__repr__` lies about its underlying numeric value (independent-
    review remediation, 4th round, Finding 1 CRITICAL reproduction).
    `BrokerOnlyEvidence`'s own top-level pydantic validation never
    revalidates an already-correctly-typed nested `AccountInfo` instance
    (pydantic v2 does not revalidate model instances by default), so this
    hostile object reaches `RiskContextService`'s pre-T0 checkpoint
    exactly as a real broker adapter would hand it back -- unless that
    checkpoint independently bottom-up reconstructs the account before
    ever deriving an equity value from it."""

    def __init__(self, *, true_equity: float, lying_str: str) -> None:
        class _LyingFloat(float):
            def __str__(self) -> str:
                return lying_str

            def __repr__(self) -> str:
                return lying_str

        hostile_account = AccountInfo.model_construct(
            account_id="acct-hostile",
            is_active=True,
            is_trading_blocked=False,
            currency="USD",
            cash=_LyingFloat(true_equity),
            equity=_LyingFloat(true_equity),
            buying_power=_LyingFloat(true_equity),
        )
        self._reading = (hostile_account, [], [])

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


class TestHighWaterMarkCheckpointResistsHostileAccountEvidence:
    """Finding 1 (independent review, 4th round, CRITICAL): the pre-T0
    high-water-mark checkpoint must derive its equity value from a
    bottom-up canonically reconstructed `AccountInfo`, never a raw
    `Decimal(str(broker_evidence.account.equity))` on unvalidated broker
    evidence -- a `model_construct`-bypassed `AccountInfo` carrying a
    `float` subclass whose own `__str__` lies about its underlying
    numeric value must never durably corrupt the drawdown anchor."""

    def test_hostile_equity_string_never_corrupts_the_durable_high_water_mark(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(
            db_path,
            daily_baseline_equity=Decimal("95000"),
            high_water_mark_equity=Decimal("100000"),
        )
        # True underlying equity is $150,000 -- str()/repr() dishonestly
        # claim $100,000, the exact reviewer-reproduced attack: a naive
        # Decimal(str(...)) conversion would durably record the anchor as
        # the lower, fabricated value instead of the real new high.
        hostile_broker = _HostileEquityBroker(true_equity=150_000.0, lying_str="100000.0")
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=hostile_broker, atr_provider=_FakeAtrProvider()
        )
        # Independent-review remediation, 5th round, Finding 1:
        # exposure_ledger.py's own equity derivation now *also* canonically
        # reconstructs the account (it no longer reads the hostile,
        # uncorrected $100,000 downstream) -- so the real $150,000
        # high-water mark and the real $150,000 current equity agree
        # exactly (0% drawdown), and this call admits normally, exactly as
        # an honest $150,000 broker reading would. This test isolates the
        # pre-T0 checkpoint's own durably persisted value, which must
        # always be the real, canonically reconstructed $150,000 -- never
        # the lying $100,000 -- and additionally proves the lying string
        # no longer causes a false downstream drawdown rejection either.
        verdict = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "ADMITTED"

        conn = open_connection(db_path)
        try:
            advanced = Phase7DCapitalControlStore(conn).get_current_high_water_mark()
        finally:
            conn.close()
        assert advanced is not None
        assert advanced.high_water_mark_equity == Decimal("150000")

    def test_hostile_lying_low_equity_string_never_triggers_false_daily_loss_breach(self, tmp_path):
        """Independent-review remediation, 5th round, Finding 1 (CRITICAL)
        reproduction: a hostile float subclass whose true underlying
        equity exactly equals both the daily baseline and the high-water
        mark, but whose own `__str__` lies with a far lower value, must
        never cause `exposure_ledger.py`'s own equity derivation to
        compute a false ~50% daily loss (or drawdown) and mint a control
        epoch/liquidation batch that a real, honest $100,000 equity would
        never trigger."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        hostile_broker = _HostileEquityBroker(true_equity=100_000.0, lying_str="50000.0")
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=hostile_broker, atr_provider=_FakeAtrProvider()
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
        assert verdict.control_epoch_id is None
        assert verdict.liquidation_batch_id is None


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


class TestCapitalControlArtifactsBoundToFailingGuard:
    """Independent-review remediation, 6th round, Finding 2: a real
    daily-loss/drawdown REJECTED verdict always mints control_epoch_id +
    liquidation_batch_id together; every other outcome (ADMITTED, or
    REJECTED at any other guard) always carries neither. Replay must
    reject a forged row that disagrees with that pairing -- deletion,
    partial deletion, substitution for an unrelated real epoch/batch, or
    an extra artifact grafted onto an unrelated outcome."""

    def _reject_via_daily_loss(
        self, tmp_path: Path, *, suffix: str = "1"
    ) -> tuple[Path, AdmissionVerdict]:
        db_path = tmp_path / f"j-{suffix}.sqlite3"
        _initialize_anchors(db_path, daily_baseline_equity=Decimal("200000"))
        RiskContextService._reset_for_testing()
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
        assert verdict.outcome == "REJECTED"
        assert verdict.rejection_reason is not None
        assert verdict.control_epoch_id is not None
        assert verdict.liquidation_batch_id is not None
        return db_path, verdict

    def _reject_via_drawdown(
        self, tmp_path: Path, *, suffix: str = "1"
    ) -> tuple[Path, AdmissionVerdict]:
        db_path = tmp_path / f"j-{suffix}.sqlite3"
        _initialize_anchors(db_path, high_water_mark_equity=Decimal("200000"))
        RiskContextService._reset_for_testing()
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
        assert verdict.outcome == "REJECTED"
        assert verdict.rejection_reason is not None
        assert verdict.control_epoch_id is not None
        assert verdict.liquidation_batch_id is not None
        return db_path, verdict

    def _forge_and_replay(
        self,
        db_path: Path,
        verdict: AdmissionVerdict,
        *,
        column_overrides: dict[str, object],
        payload_overrides: dict[str, object],
        expected_exception: type[Exception] | tuple[type[Exception], ...],
    ) -> None:
        from tradebot.execution.admission.phase7e_admission_verdict_schema import TRIGGER_DDL

        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT canonical_json FROM admission_verdicts WHERE verdict_id = ?",
                (verdict.verdict_id,),
            ).fetchone()
            payload = json.loads(row["canonical_json"])
            payload.update(payload_overrides)
            forged_canonical_json = rcs._canonical_json(payload)  # noqa: SLF001
            forged_verdict_hash = hashlib.sha256(forged_canonical_json.encode("utf-8")).hexdigest()

            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
            set_clause = ", ".join(f"{col} = ?" for col in column_overrides)
            conn.execute(
                f"UPDATE admission_verdicts SET {set_clause}, canonical_json = ?, "
                "verdict_hash = ? WHERE verdict_id = ?",
                (
                    *column_overrides.values(),
                    forged_canonical_json,
                    forged_verdict_hash,
                    verdict.verdict_id,
                ),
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
        with pytest.raises(expected_exception):
            service_2.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-2",
            )

    def test_daily_loss_rejection_replay_rejects_both_artifacts_deleted(self, tmp_path):
        """The exact independent-review repro: a real daily-loss REJECTED
        verdict's control_epoch_id/liquidation_batch_id both nulled, JSON/
        hash recomputed to match, the immutability trigger restored --
        replay must never silently accept this."""
        db_path, verdict = self._reject_via_daily_loss(tmp_path)
        self._forge_and_replay(
            db_path,
            verdict,
            column_overrides={"control_epoch_id": None, "liquidation_batch_id": None},
            payload_overrides={"control_epoch_id": None, "liquidation_batch_id": None},
            expected_exception=AdmissionVerdictRowIntegrityError,
        )

    def test_drawdown_rejection_replay_rejects_both_artifacts_deleted(self, tmp_path):
        db_path, verdict = self._reject_via_drawdown(tmp_path)
        self._forge_and_replay(
            db_path,
            verdict,
            column_overrides={"control_epoch_id": None, "liquidation_batch_id": None},
            payload_overrides={"control_epoch_id": None, "liquidation_batch_id": None},
            expected_exception=AdmissionVerdictRowIntegrityError,
        )

    def test_daily_loss_rejection_replay_rejects_liquidation_batch_id_deleted_alone(self, tmp_path):
        """Both artifacts are required *together* -- deleting only one
        while keeping the other (a real control_epoch_id) must still be
        rejected, never treated as merely a softer, partial omission."""
        db_path, verdict = self._reject_via_daily_loss(tmp_path)
        self._forge_and_replay(
            db_path,
            verdict,
            column_overrides={"liquidation_batch_id": None},
            payload_overrides={"liquidation_batch_id": None},
            expected_exception=AdmissionVerdictRowIntegrityError,
        )

    def test_daily_loss_rejection_replay_rejects_control_epoch_id_deleted_alone(self, tmp_path):
        db_path, verdict = self._reject_via_daily_loss(tmp_path)
        self._forge_and_replay(
            db_path,
            verdict,
            column_overrides={"control_epoch_id": None},
            payload_overrides={"control_epoch_id": None},
            expected_exception=AdmissionVerdictRowIntegrityError,
        )

    def test_admitted_verdict_replay_rejects_a_forged_extra_control_epoch_id(self, tmp_path):
        """An ADMITTED verdict must never carry a control_epoch_id/
        liquidation_batch_id, even a genuinely real pair minted for a
        wholly unrelated control epoch -- an extra artifact grafted onto
        an outcome that never mints one."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        admitted = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert admitted.outcome == "ADMITTED"

        conn = open_connection(db_path)
        try:
            store = Phase7DCapitalControlStore(conn)
            epoch = store._mint_control_epoch(  # noqa: SLF001
                conn,
                control_type="daily_loss_breach",
                activated_at=datetime.now(UTC) - timedelta(hours=1),
                activated_by="test",
                cause_type="daily_loss_breach",
                evidence_json="{}",
            )
            batch = store._mint_liquidation_batch_for_control_epoch_using_connection(  # noqa: SLF001,E501
                conn, control_epoch_id=epoch.control_epoch_id
            )
            conn.commit()
        finally:
            conn.close()

        self._forge_and_replay(
            db_path,
            admitted,
            column_overrides={
                "control_epoch_id": epoch.control_epoch_id,
                "liquidation_batch_id": batch.liquidation_batch_id,
            },
            payload_overrides={
                "control_epoch_id": epoch.control_epoch_id,
                "liquidation_batch_id": batch.liquidation_batch_id,
            },
            expected_exception=AdmissionVerdictRowIntegrityError,
        )

    def test_daily_loss_rejection_replay_rejects_liquidation_batch_substituted_for_unrelated_epoch(
        self, tmp_path
    ):
        """A liquidation_batch_id that genuinely exists but belongs to a
        DIFFERENT control_epoch_id than the one this verdict itself
        persists must be rejected by the cross-record relationship
        check, not just proven to exist."""
        db_path, verdict = self._reject_via_daily_loss(tmp_path)

        conn = open_connection(db_path)
        try:
            store = Phase7DCapitalControlStore(conn)
            unrelated_epoch = store._mint_control_epoch(  # noqa: SLF001
                conn,
                control_type="daily_loss_breach",
                activated_at=datetime.now(UTC) - timedelta(hours=2),
                activated_by="test",
                cause_type="daily_loss_breach",
                evidence_json="{}",
            )
            unrelated_batch = (
                store._mint_liquidation_batch_for_control_epoch_using_connection(  # noqa: SLF001
                    conn, control_epoch_id=unrelated_epoch.control_epoch_id
                )
            )
            conn.commit()
        finally:
            conn.close()

        self._forge_and_replay(
            db_path,
            verdict,
            column_overrides={"liquidation_batch_id": unrelated_batch.liquidation_batch_id},
            payload_overrides={"liquidation_batch_id": unrelated_batch.liquidation_batch_id},
            expected_exception=AdmissionVerdictConflictError,
        )

    def test_daily_loss_rejection_replay_rejects_control_epoch_substituted_for_wrong_control_type(
        self, tmp_path
    ):
        """A control_epoch_id that genuinely exists but was minted with
        control_type='drawdown_breach' (not 'daily_loss_breach', the
        type this verdict's own failing guard requires) must be
        rejected -- existence alone is not enough."""
        db_path, verdict = self._reject_via_daily_loss(tmp_path)

        conn = open_connection(db_path)
        try:
            store = Phase7DCapitalControlStore(conn)
            wrong_type_epoch = store._mint_control_epoch(  # noqa: SLF001
                conn,
                control_type="drawdown_breach",
                activated_at=datetime.now(UTC) - timedelta(hours=2),
                activated_by="test",
                cause_type="drawdown_breach",
                evidence_json="{}",
            )
            conn.commit()
        finally:
            conn.close()

        self._forge_and_replay(
            db_path,
            verdict,
            column_overrides={"control_epoch_id": wrong_type_epoch.control_epoch_id},
            payload_overrides={"control_epoch_id": wrong_type_epoch.control_epoch_id},
            expected_exception=AdmissionVerdictConflictError,
        )

    @staticmethod
    def _copy_capital_control_artifacts(
        source_db_path: Path,
        dest_db_path: Path,
        *,
        control_epoch_id: str,
        liquidation_batch_id: str,
    ) -> None:
        """Copies one real, fully-minted `control_epochs` +
        `control_epoch_causation_evidence` + `liquidation_batches` row
        triple from `source_db_path` into `dest_db_path` unmodified --
        used to construct a genuinely real but causally-unrelated
        artifact pair (minted by a real, independent admission
        evaluation against a wholly separate database) without the
        second evaluation's own `control_state` guard blocking on the
        first database's already-ACTIVE epoch."""
        source_conn = open_connection(source_db_path)
        try:
            epoch = source_conn.execute(
                "SELECT * FROM control_epochs WHERE control_epoch_id = ?", (control_epoch_id,)
            ).fetchone()
            causation = source_conn.execute(
                "SELECT * FROM control_epoch_causation_evidence WHERE control_epoch_id = ?",
                (control_epoch_id,),
            ).fetchone()
            batch = source_conn.execute(
                "SELECT * FROM liquidation_batches WHERE liquidation_batch_id = ?",
                (liquidation_batch_id,),
            ).fetchone()
        finally:
            source_conn.close()
        assert epoch is not None and causation is not None and batch is not None

        dest_conn = open_connection(dest_db_path)
        try:
            dest_conn.execute(
                "INSERT INTO control_epochs "
                "(control_epoch_id, control_type, activated_at, deactivated_at, activated_by) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    epoch["control_epoch_id"],
                    epoch["control_type"],
                    epoch["activated_at"],
                    epoch["deactivated_at"],
                    epoch["activated_by"],
                ),
            )
            dest_conn.execute(
                "INSERT INTO control_epoch_causation_evidence "
                "(control_epoch_id, cause_type, evidence_json, evidence_hash, recorded_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    causation["control_epoch_id"],
                    causation["cause_type"],
                    causation["evidence_json"],
                    causation["evidence_hash"],
                    causation["recorded_at"],
                ),
            )
            dest_conn.execute(
                "INSERT INTO liquidation_batches "
                "(liquidation_batch_id, control_epoch_id, created_at, state) "
                "VALUES (?, ?, ?, ?)",
                (
                    batch["liquidation_batch_id"],
                    batch["control_epoch_id"],
                    batch["created_at"],
                    batch["state"],
                ),
            )
            dest_conn.commit()
        finally:
            dest_conn.close()

    def test_daily_loss_rejection_replay_rejects_causally_unrelated_but_real_pair_substitution(
        self, tmp_path
    ):
        """Independent-review remediation, 7th round, Finding 3 -- the
        exact exploit: replace both control_epoch_id and
        liquidation_batch_id on a genuine daily-loss REJECTED verdict
        with an unrelated, real daily_loss_breach epoch + its own
        matching batch (minted for a wholly different evaluation, via the
        real `mint_daily_loss_breach_epoch_using_connection` path, not a
        bare `_mint_control_epoch` stub), recompute canonical_json/
        verdict_hash to stay internally self-consistent. Existence, type,
        and epoch/batch linkage checks (5d) all pass by construction --
        only causation-evidence binding (5e) can catch this."""
        db_path, verdict_a = self._reject_via_daily_loss(tmp_path)

        # A second, wholly independent daily-loss REJECTED verdict, in
        # its own separate database (so its own control_state guard is
        # never affected by db_path's already-ACTIVE epoch) -- minted
        # through the same real production path, so its own
        # control_epoch_causation_evidence is completely genuine, just
        # causally unrelated to verdict_a.
        other_db_path, verdict_b = self._reject_via_daily_loss(tmp_path, suffix="other")
        assert verdict_b.control_epoch_id != verdict_a.control_epoch_id
        assert verdict_b.liquidation_batch_id != verdict_a.liquidation_batch_id
        self._copy_capital_control_artifacts(
            other_db_path,
            db_path,
            control_epoch_id=verdict_b.control_epoch_id,
            liquidation_batch_id=verdict_b.liquidation_batch_id,
        )

        self._forge_and_replay(
            db_path,
            verdict_a,
            column_overrides={
                "control_epoch_id": verdict_b.control_epoch_id,
                "liquidation_batch_id": verdict_b.liquidation_batch_id,
            },
            payload_overrides={
                "control_epoch_id": verdict_b.control_epoch_id,
                "liquidation_batch_id": verdict_b.liquidation_batch_id,
            },
            expected_exception=AdmissionVerdictConflictError,
        )

    def test_drawdown_rejection_replay_rejects_causally_unrelated_but_real_pair_substitution(
        self, tmp_path
    ):
        db_path, verdict_a = self._reject_via_drawdown(tmp_path)
        other_db_path, verdict_b = self._reject_via_drawdown(tmp_path, suffix="other")
        assert verdict_b.control_epoch_id != verdict_a.control_epoch_id
        assert verdict_b.liquidation_batch_id != verdict_a.liquidation_batch_id
        self._copy_capital_control_artifacts(
            other_db_path,
            db_path,
            control_epoch_id=verdict_b.control_epoch_id,
            liquidation_batch_id=verdict_b.liquidation_batch_id,
        )

        self._forge_and_replay(
            db_path,
            verdict_a,
            column_overrides={
                "control_epoch_id": verdict_b.control_epoch_id,
                "liquidation_batch_id": verdict_b.liquidation_batch_id,
            },
            payload_overrides={
                "control_epoch_id": verdict_b.control_epoch_id,
                "liquidation_batch_id": verdict_b.liquidation_batch_id,
            },
            expected_exception=AdmissionVerdictConflictError,
        )

    def test_daily_loss_rejection_replay_succeeds_for_the_genuine_causally_bound_pair(
        self, tmp_path
    ):
        """The non-exploit counterpart: an ordinary replay of a genuine,
        untampered daily-loss REJECTED verdict -- whose control_epoch_id/
        liquidation_batch_id are its own real, causally-bound pair --
        must still succeed via the terminal-verdict short-circuit, not be
        newly broken by the 7th-round causation-evidence check."""
        db_path, verdict = self._reject_via_daily_loss(tmp_path)
        RiskContextService._reset_for_testing()
        service_2 = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        replayed = service_2.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-2",
        )
        assert replayed.verdict_hash == verdict.verdict_hash
        assert replayed.control_epoch_id == verdict.control_epoch_id
        assert replayed.liquidation_batch_id == verdict.liquidation_batch_id

    def test_daily_loss_rejection_replay_rejects_domain_forged_causation_evidence(self, tmp_path):
        """Independent-review remediation, 7th round, Finding 3 -- a
        storage/domain check on `control_epoch_causation_evidence`
        itself: the *same* real, causally-bound control_epoch_id/
        liquidation_batch_id (no ID substitution at all), but its own
        `evidence_json`'s `account_snapshot_identity` is directly forged
        (with `evidence_hash` recomputed to stay internally consistent)
        -- must still be rejected, proving the check reads and verifies
        the evidence content itself, not merely ID existence/linkage."""
        from tradebot.execution.admission.phase7d_schema import IMMUTABILITY_TRIGGER_DDL_V2

        db_path, verdict = self._reject_via_daily_loss(tmp_path)

        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT evidence_json FROM control_epoch_causation_evidence "
                "WHERE control_epoch_id = ?",
                (verdict.control_epoch_id,),
            ).fetchone()
            forged_payload = json.loads(row["evidence_json"])
            forged_payload["account_snapshot_identity"] = "0" * 64
            forged_json = rcs._canonical_json(forged_payload)  # noqa: SLF001
            forged_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()

            conn.execute("DROP TRIGGER trg_control_epoch_causation_evidence_immutable_update")
            conn.execute(
                "UPDATE control_epoch_causation_evidence "
                "SET evidence_json = ?, evidence_hash = ? WHERE control_epoch_id = ?",
                (forged_json, forged_hash, verdict.control_epoch_id),
            )
            for stmt in IMMUTABILITY_TRIGGER_DDL_V2:
                if "control_epoch_causation_evidence" in stmt:
                    conn.execute(stmt)
            conn.commit()
        finally:
            conn.close()

        RiskContextService._reset_for_testing()
        service_2 = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(AdmissionVerdictConflictError):
            service_2.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-2",
            )

    def _copy_causally_unrelated_pair_with_causation_evidence_disguised_as_verdict(
        self, tmp_path: Path, *, reject_via
    ) -> tuple[Path, AdmissionVerdict]:
        """Independent-review remediation, 8th round, Finding 2 -- the
        exact exploit: mint a second, real, causally-*unrelated* epoch +
        batch (a genuinely different `activated_at`, from a wholly
        separate evaluation), copy that real pair into `db_path`, then
        overwrite *only* its own `control_epoch_causation_evidence` row's
        `evidence_json` (recomputing `evidence_hash` to match) so its
        `account_snapshot_identity`/`exposure_ledger_snapshot_identity`/
        `evaluated_at` now disguise themselves as `verdict_a`'s own values
        -- passing every existing (5d) existence/type/linkage check and
        (5e) causation-content check by construction, since the epoch's
        own `activated_at` column (never previously read against
        anything) is the only thing still betraying the substitution."""
        from tradebot.execution.admission.phase7d_schema import IMMUTABILITY_TRIGGER_DDL_V2

        db_path, verdict_a = reject_via(tmp_path)
        other_db_path, verdict_b = reject_via(tmp_path, suffix="other")
        assert verdict_b.control_epoch_id != verdict_a.control_epoch_id
        assert verdict_b.evaluated_at != verdict_a.evaluated_at
        self._copy_capital_control_artifacts(
            other_db_path,
            db_path,
            control_epoch_id=verdict_b.control_epoch_id,
            liquidation_batch_id=verdict_b.liquidation_batch_id,
        )

        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT evidence_json FROM control_epoch_causation_evidence "
                "WHERE control_epoch_id = ?",
                (verdict_b.control_epoch_id,),
            ).fetchone()
            forged_payload = json.loads(row["evidence_json"])
            forged_payload["account_snapshot_identity"] = verdict_a.account_snapshot_identity
            forged_payload["exposure_ledger_snapshot_identity"] = (
                verdict_a.exposure_ledger_snapshot_identity
            )
            forged_payload["evaluated_at"] = verdict_a.evaluated_at.isoformat()
            forged_json = rcs._canonical_json(forged_payload)  # noqa: SLF001
            forged_hash = hashlib.sha256(forged_json.encode("utf-8")).hexdigest()

            conn.execute("DROP TRIGGER trg_control_epoch_causation_evidence_immutable_update")
            conn.execute(
                "UPDATE control_epoch_causation_evidence "
                "SET evidence_json = ?, evidence_hash = ? WHERE control_epoch_id = ?",
                (forged_json, forged_hash, verdict_b.control_epoch_id),
            )
            for stmt in IMMUTABILITY_TRIGGER_DDL_V2:
                if "control_epoch_causation_evidence" in stmt:
                    conn.execute(stmt)
            conn.commit()
        finally:
            conn.close()

        self._forge_and_replay(
            db_path,
            verdict_a,
            column_overrides={
                "control_epoch_id": verdict_b.control_epoch_id,
                "liquidation_batch_id": verdict_b.liquidation_batch_id,
            },
            payload_overrides={
                "control_epoch_id": verdict_b.control_epoch_id,
                "liquidation_batch_id": verdict_b.liquidation_batch_id,
            },
            expected_exception=AdmissionVerdictConflictError,
        )
        return db_path, verdict_a

    def test_daily_loss_rejection_replay_rejects_disguised_causation_at_different_activated_at(
        self, tmp_path
    ):
        self._copy_causally_unrelated_pair_with_causation_evidence_disguised_as_verdict(
            tmp_path, reject_via=self._reject_via_daily_loss
        )

    def test_drawdown_rejection_replay_rejects_disguised_causation_at_different_activated_at(
        self, tmp_path
    ):
        self._copy_causally_unrelated_pair_with_causation_evidence_disguised_as_verdict(
            tmp_path, reject_via=self._reject_via_drawdown
        )

    def test_daily_loss_rejection_replay_rejects_forged_activated_at(self, tmp_path):
        """Independent-review remediation, 8th round, Finding 2 -- a
        direct tamper: the verdict's own real, causally-bound
        control_epoch_id is left completely untouched (no ID
        substitution at all), but the `control_epochs` row it names has
        its own `activated_at` column corrupted to a different moment.
        Neither the verdict row nor its canonical_json/verdict_hash is
        forged -- only the referenced epoch itself is."""
        from tradebot.execution.admission.phase7d_schema import IDENTITY_TRIGGER_DDL_V3

        db_path, verdict = self._reject_via_daily_loss(tmp_path)

        conn = open_connection(db_path)
        try:
            forged_activated_at = (verdict.evaluated_at - timedelta(hours=3)).isoformat()
            conn.execute("DROP TRIGGER trg_control_epochs_immutable_identity")
            conn.execute(
                "UPDATE control_epochs SET activated_at = ? WHERE control_epoch_id = ?",
                (forged_activated_at, verdict.control_epoch_id),
            )
            for stmt in IDENTITY_TRIGGER_DDL_V3:
                conn.execute(stmt)
            conn.commit()
        finally:
            conn.close()

        RiskContextService._reset_for_testing()
        service_2 = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with pytest.raises(AdmissionVerdictConflictError):
            service_2.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-2",
            )

    def test_daily_loss_rejection_replay_rejects_control_epoch_id_not_matching_identity(
        self, tmp_path
    ):
        """Independent-review remediation, 8th round, Finding 2 -- the
        genuine, real `control_epochs`/`control_epoch_causation_evidence`/
        `liquidation_batches` row triple this verdict itself minted is
        left with its own correct `activated_at` and untouched causation-
        evidence content (so the new activated_at check and the existing
        (5e) content check both pass) -- but its own primary-key identity
        is renamed out-of-band to a value `build_control_epoch_id`/
        `build_liquidation_batch_id` would never derive (`control_epochs.
        UNIQUE(control_type, activated_at)` makes a *second*, colliding
        row with the same activated_at impossible -- an identity rename
        of the one real row is the only way this shape can exist at all).
        Only the identity-recomputation check can catch this."""
        from tradebot.execution.admission.phase7d_schema import (
            IDENTITY_TRIGGER_DDL_V3,
            IMMUTABILITY_TRIGGER_DDL_V2,
        )

        db_path, verdict = self._reject_via_daily_loss(tmp_path)

        conn = open_connection(db_path)
        try:
            fake_epoch_id = "cep-" + "0" * 40
            fake_batch_id = "lb-" + "1" * 40
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DROP TRIGGER trg_control_epochs_immutable_identity")
            conn.execute("DROP TRIGGER trg_control_epoch_causation_evidence_immutable_update")
            conn.execute(
                "UPDATE control_epochs SET control_epoch_id = ? WHERE control_epoch_id = ?",
                (fake_epoch_id, verdict.control_epoch_id),
            )
            conn.execute(
                "UPDATE control_epoch_causation_evidence SET control_epoch_id = ? "
                "WHERE control_epoch_id = ?",
                (fake_epoch_id, verdict.control_epoch_id),
            )
            conn.execute(
                "UPDATE liquidation_batches SET control_epoch_id = ?, liquidation_batch_id = ? "
                "WHERE liquidation_batch_id = ?",
                (fake_epoch_id, fake_batch_id, verdict.liquidation_batch_id),
            )
            for stmt in IDENTITY_TRIGGER_DDL_V3:
                conn.execute(stmt)
            for stmt in IMMUTABILITY_TRIGGER_DDL_V2:
                if "control_epoch_causation_evidence" in stmt:
                    conn.execute(stmt)
            conn.commit()
        finally:
            conn.close()

        self._forge_and_replay(
            db_path,
            verdict,
            column_overrides={
                "control_epoch_id": fake_epoch_id,
                "liquidation_batch_id": fake_batch_id,
            },
            payload_overrides={
                "control_epoch_id": fake_epoch_id,
                "liquidation_batch_id": fake_batch_id,
            },
            expected_exception=AdmissionVerdictConflictError,
        )


def _seed_protected_spy_qqq_position(
    db_path: Path,
    *,
    symbol: str,
    entry_price: Decimal,
    quantity: Decimal,
    stop_price: Decimal,
    strategy_id: str = "momentum",
    suffix: str = "1",
) -> str:
    """Independent-review remediation, 6th round Finding 3 / 7th round
    Finding 1: seeds a fully-reconciled, already-protected broker-held
    SPY/QQQ position -- an OPEN position_episode; a genuinely FILLED
    parent entry reservation; a CLAIMED protective-stop close reservation
    naming a real broker order identity; and a currently-ACTIVE,
    fully-covering protective_stops row bound to all of the above --
    exactly the durable local state a real prior session's full OTO-stop
    dispatch/confirmation/reconciliation lifecycle (Phase 7B/7C, not
    itself under test here) would have left behind. `_seed_local_filled_
    position` must also be called separately so `risk.account_exclusivity`
    reconciles the broker-reported quantity. Returns the protective
    stop's own `claimed_client_order_id`, which the caller must supply as
    a matching, live SELL stop/stop_limit `Order` in `broker_open_orders`
    for the 7th-round broker-groundedness requirement to resolve.

    Phase 7B's own insert-shape/linkage triggers (entry_reservations,
    close_reservations, contingent_protective_authorizations) require
    each row to be minted through that full multi-step lifecycle -- not
    itself what this round's remediation changed or is responsible for
    re-proving. This seed instead writes the terminal, already-consistent
    row shape directly, with phase7b's own triggers temporarily dropped
    and restored from the exact installed `sqlite_master.sql` captured
    before the drop (preserving Phase 7D's ownership transfer and v5's
    replacement trigger bodies), so this test isolates the resolver's own
    read/validation behavior against realistic durable content, without
    reimplementing Phase 7B/7C's own already-tested write path. The
    table-level CHECK constraints on `entry_reservations`/
    `close_reservations` (not triggers, so never dropped) are satisfied
    directly via the simplest available identity scheme,
    `legacy_migration_v1` (self-referential `identity_source_id` equal to
    the row's own id) -- the same scheme this codebase's real legacy-row
    migration path already uses."""
    from tradebot.execution.admission.phase7b_schema import EXPECTED_ACTIVE_TRIGGERS

    price_scale = 2
    quantity_scale = 0
    now = "2026-08-03T00:00:00+00:00"
    claimed_at_us = (
        1_700_000_000_000_000  # a real epoch-microseconds value within the CHECK's bound
    )

    def scaled(value: Decimal, scale: int) -> int:
        return to_scaled_int(value, scale, RoundingDirection.FLOOR)

    phase7b_trigger_names = sorted(EXPECTED_ACTIVE_TRIGGERS)

    conn = open_connection(db_path)
    installed_phase7b_trigger_sql: dict[str, str] = {}
    trigger_snapshot_verified = False
    try:
        placeholders = ",".join("?" * len(phase7b_trigger_names))
        installed_phase7b_trigger_sql = {
            row["name"]: row["sql"]
            for row in conn.execute(
                f"SELECT name, sql FROM sqlite_master WHERE type='trigger' "
                f"AND name IN ({placeholders}) ORDER BY name",
                phase7b_trigger_names,
            ).fetchall()
        }
        if set(installed_phase7b_trigger_sql) != EXPECTED_ACTIVE_TRIGGERS:
            raise AssertionError(
                "exact Phase 7B trigger inventory is required before the test seed drops "
                f"anything: expected {len(EXPECTED_ACTIVE_TRIGGERS)}, found "
                f"{len(installed_phase7b_trigger_sql)}; missing "
                f"{sorted(EXPECTED_ACTIVE_TRIGGERS - set(installed_phase7b_trigger_sql))}"
            )
        invalid_sql_names = sorted(
            name
            for name, sql in installed_phase7b_trigger_sql.items()
            if type(sql) is not str or not sql.strip()
        )
        if invalid_sql_names:
            raise AssertionError(
                "exact Phase 7B trigger inventory contains NULL or blank SQL for "
                f"{invalid_sql_names}"
            )
        trigger_snapshot_verified = True
        for name in phase7b_trigger_names:
            conn.execute(f"DROP TRIGGER {name}")

        trigger_key = f"trigger-{symbol.lower()}-{suffix}"
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES (?, ?, 'strategy_signal', ?)",
            (f"trg-{symbol.lower()}-{suffix}", trigger_key, now),
        )
        # 10th-round remediation, reviewer addendum
        # (broker_position_stop_provenance_adapter.py): production always
        # mints a trigger_signal_envelopes row atomically with the
        # triggering strategy_signal -- its own decision_time is the real,
        # deterministic authority the entry order's canonical_identity
        # (below) is built from. Both tables already exist here (the full
        # `migrate_phase7b_schema` ran above), unlike the adapter's own
        # narrower fixture.
        policy_hash = f"policy-{trigger_key}"
        conn.execute(
            "INSERT INTO risk_policy_snapshots "
            "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
            "first_recorded_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (policy_hash, 1, "{}", 1, now),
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
                strategy_id,
                symbol,
                "buy",
                now,
                "5m",
                f"bar-{trigger_key}",
                "{}",
                f"hash-{trigger_key}",
                policy_hash,
                now,
                now,
            ),
        )
        position_episode_id = f"pe-{symbol.lower()}-{suffix}"
        conn.execute(
            "INSERT INTO position_episodes "
            "(position_episode_id, symbol, strategy_id, opened_at, state, "
            "quantity_scale, actual_avg_entry_price, price_scale) "
            "VALUES (?, ?, ?, ?, 'OPEN', ?, ?, ?)",
            (
                position_episode_id,
                symbol,
                strategy_id,
                now,
                quantity_scale,
                scaled(entry_price, price_scale),
                price_scale,
            ),
        )

        # Reuses `_seed_local_filled_position`'s own already-journaled
        # FILLED buy order (`seed-{symbol}-1`) as this entry reservation's
        # claim, rather than minting a second, independent BUY order --
        # `risk.account_exclusivity`'s local-position reconstruction sums
        # every FILLED order for the symbol, so a second row would double
        # the broker-reconciled quantity and always fail closed.
        entry_client_order_id = f"seed-{symbol.lower()}-1"
        entry_reservation_id = f"er-{symbol.lower()}-{suffix}"
        conn.execute(
            "INSERT INTO entry_reservations "
            "(entry_reservation_id, trigger_key, position_episode_id, strategy_id, symbol, "
            "quantity_scale, price_scale, money_scale, original_quantity, filled_quantity, "
            "remaining_quantity, released_quantity, max_limit_price, original_notional, "
            "original_risk_amount, state, created_at, expires_at, claimed_client_order_id, "
            "claimed_at, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, identity_source_type, identity_source_id) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?, ?, 'FILLED', ?, ?, ?, ?, ?, "
            "'legacy_migration_v1', 1, 'legacy_migration', ?)",
            (
                entry_reservation_id,
                trigger_key,
                position_episode_id,
                strategy_id,
                symbol,
                quantity_scale,
                price_scale,
                price_scale,
                scaled(quantity, quantity_scale),
                scaled(quantity, quantity_scale),
                scaled(entry_price, price_scale),
                scaled(quantity * entry_price, price_scale),
                scaled(quantity * (entry_price - stop_price), price_scale),
                now,
                now,
                entry_client_order_id,
                claimed_at_us,
                entry_client_order_id,
                entry_reservation_id,
            ),
        )

        # Independent-review remediation, 8th round, Finding 1: the
        # resolver now requires the entry order's own local `orders` row
        # to carry a non-null broker_order_id (proof it was actually
        # confirmed by the broker, not just journaled intent).
        # `_seed_local_filled_position` (called separately by the caller,
        # before this function runs) journals `entry_client_order_id`
        # without one, since that helper is shared by tests that never
        # touch this resolver -- backfilled here instead of widening that
        # shared helper's own default contract.
        conn.execute(
            "UPDATE orders SET broker_order_id = ? WHERE client_order_id = ?",
            (f"broker-{entry_client_order_id}", entry_client_order_id),
        )

        # Independent-review remediation, 9th round, Finding 2: the entry
        # order's own strategy_id/order_type/limit_price/canonical_identity
        # must agree with the episode/reservation evidence -- backfilled
        # here (rather than widening `_seed_local_filled_position`'s own
        # shared default contract) exactly like `broker_order_id` above.
        conn.execute(
            "UPDATE orders SET strategy_id = ?, order_type = 'limit', limit_price = ?, "
            "canonical_identity = ? WHERE client_order_id = ?",
            (
                strategy_id,
                float(entry_price),
                f"{strategy_id}|{symbol}|buy|{now}",
                entry_client_order_id,
            ),
        )

        stop_client_order_id = f"co-{symbol.lower()}-{suffix}-stop"
        stop_broker_order_id = f"broker-{stop_client_order_id}"
        # 10th-round remediation, Finding 2: an OTO stop child's real
        # canonical_identity is always exactly
        # f"{parent_client_order_id}|stop_child"
        # (AdmissionStore.t2b_response_ingestion's own literal), never the
        # ordinary entry strategy_id|symbol|side|decision_time scheme.
        conn.execute(
            "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
            "side, quantity, order_type, time_in_force, status, stop_price, broker_order_id, "
            "created_at) "
            "VALUES (?, ?, ?, ?, 'sell', ?, 'stop', 'day', 'submitted', ?, ?, ?)",
            (
                stop_client_order_id,
                f"{entry_client_order_id}|stop_child",
                strategy_id,
                symbol,
                float(quantity),
                float(stop_price),
                stop_broker_order_id,
                now,
            ),
        )
        close_reservation_id = f"cr-{symbol.lower()}-{suffix}"
        # Moved ahead of close_reservations (10th-round remediation,
        # Finding 2): close_reservations.originating_contingent_
        # authorization_id is a real FOREIGN KEY against this row, so
        # under `PRAGMA foreign_keys = ON` the CPA row must exist first.
        contingent_authorization_id = f"cpa-{symbol.lower()}-{suffix}"
        conn.execute(
            "INSERT INTO contingent_protective_authorizations "
            "(contingent_authorization_id, entry_reservation_id, position_episode_id, "
            "parent_client_order_id, symbol, strategy_id, quantity_scale, "
            "authorized_quantity, activated_quantity, released_quantity, converted_quantity, "
            "state, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 'CONVERTED', ?, ?)",
            (
                contingent_authorization_id,
                entry_reservation_id,
                position_episode_id,
                entry_client_order_id,
                symbol,
                strategy_id,
                quantity_scale,
                scaled(quantity, quantity_scale),
                scaled(quantity, quantity_scale),
                scaled(quantity, quantity_scale),
                now,
                now,
            ),
        )
        conn.execute(
            "INSERT INTO close_reservations "
            "(close_reservation_id, trigger_key, position_episode_id, "
            "parent_entry_reservation_id, originating_contingent_authorization_id, "
            "reservation_kind, strategy_id, symbol, "
            "quantity_scale, price_scale, requested_quantity, granted_quantity, "
            "filled_quantity, remaining_quantity, released_quantity, state, created_at, "
            "expires_at, claimed_client_order_id, claimed_at, expected_client_order_id, "
            "client_order_id_scheme, client_order_id_scheme_version, identity_source_type, "
            "identity_source_id) "
            "VALUES (?, ?, ?, ?, ?, 'protective_stop', ?, ?, ?, ?, ?, ?, 0, ?, 0, 'CLAIMED', ?, ?, "
            "?, ?, ?, 'legacy_migration_v1', 1, 'legacy_migration', ?)",
            (
                close_reservation_id,
                trigger_key,
                position_episode_id,
                entry_reservation_id,
                contingent_authorization_id,
                strategy_id,
                symbol,
                quantity_scale,
                price_scale,
                scaled(quantity, quantity_scale),
                scaled(quantity, quantity_scale),
                scaled(quantity, quantity_scale),
                now,
                now,
                stop_client_order_id,
                claimed_at_us,
                stop_client_order_id,
                close_reservation_id,
            ),
        )
        protective_stop_id = f"ps-{symbol.lower()}-{suffix}"
        conn.execute(
            "INSERT INTO protective_stops "
            "(protective_stop_id, position_episode_id, parent_entry_reservation_id, "
            "close_reservation_id, protection_mode, state, stop_price, price_scale, "
            "covered_quantity, quantity_scale, updated_at) "
            "VALUES (?, ?, ?, ?, 'oto_stop_attached', 'ACTIVE', ?, ?, ?, ?, ?)",
            (
                protective_stop_id,
                position_episode_id,
                entry_reservation_id,
                close_reservation_id,
                scaled(stop_price, price_scale),
                price_scale,
                scaled(quantity, quantity_scale),
                quantity_scale,
                now,
            ),
        )

        # Independent-review remediation, 8th round, Finding 1: the
        # resolver requires the full OTO chain -- the
        # contingent_protective_authorizations row is seeded above (moved
        # ahead of close_reservations); one materialized oto_expected_
        # children row naming the entry order as parent, and one resolved
        # oto_children row naming the exact stop order, remain here.
        # 10th-round remediation, Finding 2: the real, deterministic
        # identity (core.identity.build_expected_child_spec_id) --
        # never a fabricated id.
        expected_child_spec_id = build_expected_child_spec_id(entry_client_order_id, "stop_child")
        conn.execute(
            "INSERT INTO oto_expected_children "
            "(expected_child_spec_id, parent_client_order_id, contingent_authorization_id, "
            "symbol, side, max_quantity, quantity_scale, stop_price, price_scale, "
            "order_type, time_in_force, created_at) "
            "VALUES (?, ?, ?, ?, 'sell', ?, ?, ?, ?, 'stop', 'day', ?)",
            (
                expected_child_spec_id,
                entry_client_order_id,
                contingent_authorization_id,
                symbol,
                scaled(quantity, quantity_scale),
                quantity_scale,
                scaled(stop_price, price_scale),
                price_scale,
                now,
            ),
        )
        conn.execute(
            "INSERT INTO oto_children "
            "(expected_child_spec_id, child_client_order_id, resolved_at) "
            "VALUES (?, ?, ?)",
            (expected_child_spec_id, stop_client_order_id, now),
        )

    except Exception:
        conn.rollback()
        raise
    finally:
        try:
            if trigger_snapshot_verified:
                for name in phase7b_trigger_names:
                    conn.execute(f"DROP TRIGGER IF EXISTS {name}")
                for name in phase7b_trigger_names:
                    conn.execute(installed_phase7b_trigger_sql[name])
                restored_phase7b_trigger_sql = {
                    row["name"]: row["sql"]
                    for row in conn.execute(
                        f"SELECT name, sql FROM sqlite_master WHERE type='trigger' "
                        f"AND name IN ({placeholders}) ORDER BY name",
                        phase7b_trigger_names,
                    ).fetchall()
                }
                if restored_phase7b_trigger_sql != installed_phase7b_trigger_sql:
                    raise AssertionError(
                        "test seed failed to restore the exact Phase 7B trigger name-to-SQL "
                        "snapshot"
                    )
                conn.commit()
        finally:
            conn.close()
    return stop_client_order_id


def _broker_protective_stop_order(
    *, symbol: str, client_order_id: str, quantity: Decimal, stop_price: Decimal
) -> Order:
    """Independent-review remediation, 7th round, Finding 1: the exact
    currently-live broker SELL stop order `_seed_protected_spy_qqq_
    position`'s claimed close-reservation names -- required in
    `broker_open_orders` for the resolver to ever treat a held SPY/QQQ
    position as broker-groundedly protected. `broker_order_id` matches
    `_seed_protected_spy_qqq_position`'s own local `orders` row exactly
    (8th round, Finding 1: the resolver now cross-checks the two)."""
    return Order(
        client_order_id=client_order_id,
        symbol=symbol,
        side=OrderSide.SELL,
        quantity=float(quantity),
        order_type=OrderType.STOP,
        time_in_force=TimeInForce.DAY,
        status=OrderStatus.SUBMITTED,
        stop_price=float(stop_price),
        broker_order_id=f"broker-{client_order_id}",
    )


def _installed_phase7b_trigger_snapshot(db_path: Path) -> dict[str, str]:
    from tradebot.execution.admission.phase7b_schema import EXPECTED_ACTIVE_TRIGGERS

    names = sorted(EXPECTED_ACTIVE_TRIGGERS)
    placeholders = ",".join("?" * len(names))
    conn = open_connection(db_path)
    try:
        return {
            row["name"]: row["sql"]
            for row in conn.execute(
                f"SELECT name, sql FROM sqlite_master WHERE type='trigger' "
                f"AND name IN ({placeholders}) ORDER BY name",
                names,
            ).fetchall()
        }
    finally:
        conn.close()


def test_spy_qqq_seed_rejects_incomplete_phase7b_trigger_inventory_before_drop(tmp_path):
    db_path = tmp_path / "incomplete-trigger-inventory.sqlite3"
    _initialize_anchors(db_path)
    conn = open_connection(db_path)
    try:
        conn.execute("DROP TRIGGER trg_attempt_insert_shape")
        conn.commit()
    finally:
        conn.close()

    with pytest.raises(AssertionError, match="exact Phase 7B trigger inventory"):
        _seed_protected_spy_qqq_position(
            db_path,
            symbol="SPY",
            entry_price=Decimal("450.00"),
            quantity=Decimal("10"),
            stop_price=Decimal("440.00"),
        )


def test_spy_qqq_seed_restores_exact_installed_phase7b_trigger_sql(tmp_path):
    db_path = tmp_path / "exact-trigger-restore.sqlite3"
    _initialize_anchors(db_path)
    _seed_local_filled_position(db_path, symbol="SPY", quantity=10.0, price=450.0)
    before = _installed_phase7b_trigger_snapshot(db_path)

    _seed_protected_spy_qqq_position(
        db_path,
        symbol="SPY",
        entry_price=Decimal("450.00"),
        quantity=Decimal("10"),
        stop_price=Decimal("440.00"),
    )

    assert _installed_phase7b_trigger_snapshot(db_path) == before


class TestBrokerHeldSpyQqqStopDistanceProvenance:
    """Independent-review remediation, 6th round, Finding 3: an ordinary,
    fully-reconciled broker-held SPY/QQQ position must no longer
    unconditionally block every new entry -- its stop-distance provenance
    is resolved from durable, broker-grounded, position-episode-bound
    evidence, letting the SPY+QQQ combined open-risk cap actually be
    evaluated, subject to fail-closed blocking on any genuinely
    unresolvable provenance."""

    def test_unrelated_candidate_proceeds_with_valid_spy_provenance(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        _seed_local_filled_position(db_path, symbol="SPY", quantity=10.0, price=450.0)
        stop_client_order_id = _seed_protected_spy_qqq_position(
            db_path,
            symbol="SPY",
            entry_price=Decimal("450.00"),
            quantity=Decimal("10"),
            stop_price=Decimal("440.00"),
        )
        broker = _FakeBroker(
            positions=[
                Position(symbol="SPY", quantity=10.0, avg_entry_price=450.0, current_price=451.0)
            ],
            open_orders=[
                _broker_protective_stop_order(
                    symbol="SPY",
                    client_order_id=stop_client_order_id,
                    quantity=Decimal("10"),
                    stop_price=Decimal("440.00"),
                )
            ],
        )
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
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
        assert verdict.candidate_symbol == "GLD"

    def test_aggregate_spy_and_qqq_open_risk_below_cap_passes(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        _seed_local_filled_position(db_path, symbol="SPY", quantity=10.0, price=450.0)
        _seed_local_filled_position(db_path, symbol="QQQ", quantity=10.0, price=380.0)
        spy_stop_client_order_id = _seed_protected_spy_qqq_position(
            db_path,
            symbol="SPY",
            entry_price=Decimal("450.00"),
            quantity=Decimal("10"),
            stop_price=Decimal("440.00"),
            suffix="spy",
        )
        qqq_stop_client_order_id = _seed_protected_spy_qqq_position(
            db_path,
            symbol="QQQ",
            entry_price=Decimal("380.00"),
            quantity=Decimal("10"),
            stop_price=Decimal("370.00"),
            suffix="qqq",
        )
        broker = _FakeBroker(
            positions=[
                Position(symbol="SPY", quantity=10.0, avg_entry_price=450.0, current_price=451.0),
                Position(symbol="QQQ", quantity=10.0, avg_entry_price=380.0, current_price=381.0),
            ],
            open_orders=[
                _broker_protective_stop_order(
                    symbol="SPY",
                    client_order_id=spy_stop_client_order_id,
                    quantity=Decimal("10"),
                    stop_price=Decimal("440.00"),
                ),
                _broker_protective_stop_order(
                    symbol="QQQ",
                    client_order_id=qqq_stop_client_order_id,
                    quantity=Decimal("10"),
                    stop_price=Decimal("370.00"),
                ),
            ],
        )
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        # $100 (SPY) + $100 (QQQ) == $200 open risk, well under the
        # $1,500 (1.5% of $100,000) combined cap.
        verdict = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "ADMITTED"

    def test_existing_open_risk_exceeding_cap_rejects(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        _seed_local_filled_position(db_path, symbol="SPY", quantity=10.0, price=450.0)
        # A wide stop distance ($449) relative to a modest 10-share
        # position keeps notional ($4,500) safely under position_limits'
        # own per-position/gross caps, isolating this test to the SPY/QQQ
        # open-risk cap specifically: 10 * $449 == $4,490 open risk,
        # already over the $1,500 combined cap before the (unrelated GLD)
        # candidate is even considered.
        stop_client_order_id = _seed_protected_spy_qqq_position(
            db_path,
            symbol="SPY",
            entry_price=Decimal("450.00"),
            quantity=Decimal("10"),
            stop_price=Decimal("1.00"),
        )
        broker = _FakeBroker(
            positions=[
                Position(symbol="SPY", quantity=10.0, avg_entry_price=450.0, current_price=451.0)
            ],
            open_orders=[
                _broker_protective_stop_order(
                    symbol="SPY",
                    client_order_id=stop_client_order_id,
                    quantity=Decimal("10"),
                    stop_price=Decimal("1.00"),
                )
            ],
        )
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        verdict = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "REJECTED"
        assert verdict.guard_findings[-1].guard == "spy_qqq_open_risk"

    def test_replay_with_a_held_spy_position_returns_the_same_verdict(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        _seed_local_filled_position(db_path, symbol="SPY", quantity=10.0, price=450.0)
        stop_client_order_id = _seed_protected_spy_qqq_position(
            db_path,
            symbol="SPY",
            entry_price=Decimal("450.00"),
            quantity=Decimal("10"),
            stop_price=Decimal("440.00"),
        )
        broker = _FakeBroker(
            positions=[
                Position(symbol="SPY", quantity=10.0, avg_entry_price=450.0, current_price=451.0)
            ],
            open_orders=[
                _broker_protective_stop_order(
                    symbol="SPY",
                    client_order_id=stop_client_order_id,
                    quantity=Decimal("10"),
                    stop_price=Decimal("440.00"),
                )
            ],
        )
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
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
        assert first.outcome == "ADMITTED"


# --- Task 5A2b: executable_entry_specs persistence + resolver ---


class TestExecutableEntrySpecPersistenceAndResolver:
    def _trigger_key(self, signal: Signal) -> str:
        return build_trigger_key_for_signal(
            signal.strategy_id, signal.symbol, signal.action.value, signal.decision_time
        )

    def test_admitted_entry_persists_exact_evidence(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        verdict = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "ADMITTED"
        trigger_key = self._trigger_key(signal)

        spec = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)
        assert spec.trigger_key == trigger_key
        assert spec.verdict_id == verdict.verdict_id
        assert spec.verdict_hash == verdict.verdict_hash
        assert spec.entry_reservation_id == verdict.entry_reservation_id
        assert spec.contingent_authorization_id == verdict.contingent_authorization_id
        assert spec.entry_quantity_scaled == verdict.candidate_quantity_scaled
        assert spec.entry_quantity_scaled == 11_111_111_111
        assert spec.entry_limit_price_scaled == 18_100
        assert spec.protective_stop_price_scaled == 17_200
        assert spec.quantity_scale == verdict.quantity_scale
        assert spec.price_scale == verdict.price_scale
        assert spec.entry_time_in_force == "day"
        assert spec.protective_stop_price_scaled < spec.entry_limit_price_scaled
        assert spec.spec_id == f"xep-{trigger_key}"

        conn = open_connection(db_path)
        try:
            count = conn.execute(
                "SELECT COUNT(*) AS c FROM executable_entry_protective_specs WHERE trigger_key=?",
                (trigger_key,),
            ).fetchone()["c"]
        finally:
            conn.close()
        assert count == 1

    def test_replay_returns_same_verdict_and_writes_no_second_spec_row(self, tmp_path):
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
        second = service.evaluate_and_admit_entry(**{**kwargs, "ownership_token": "owner-2"})
        assert first.verdict_hash == second.verdict_hash

        trigger_key = self._trigger_key(signal)
        conn = open_connection(db_path)
        try:
            count = conn.execute(
                "SELECT COUNT(*) AS c FROM executable_entry_protective_specs WHERE trigger_key=?",
                (trigger_key,),
            ).fetchone()["c"]
        finally:
            conn.close()
        assert count == 1

    def test_process_restart_replay_resolves_same_exact_spec(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        evaluated_at = datetime.now(UTC)
        acquired_at = evaluated_at - timedelta(seconds=1)
        signal = _signal()
        kwargs = dict(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=evaluated_at,
            ownership_token="owner-1",
        )
        first_service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_FakeBroker(),
            atr_provider=_FakeAtrProvider(acquired_at=acquired_at),
        )
        first = first_service.evaluate_and_admit_entry(**kwargs)
        first_spec = rcs.resolve_executable_entry_submission_spec(
            db_path, self._trigger_key(signal)
        )

        RiskContextService._reset_for_testing()
        restarted_service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_FakeBroker(),
            atr_provider=_FakeAtrProvider(acquired_at=acquired_at),
        )
        replay = restarted_service.evaluate_and_admit_entry(
            **{**kwargs, "ownership_token": "owner-2"}
        )
        replay_spec = rcs.resolve_executable_entry_submission_spec(
            db_path, self._trigger_key(signal)
        )
        assert replay == first
        assert replay_spec == first_spec

    def test_replay_fails_closed_when_spec_row_is_missing(self, tmp_path):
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
        service.evaluate_and_admit_entry(**kwargs)

        from tradebot.execution.admission.phase8_execution_schema import TRIGGER_DDL_V5

        conn = open_connection(db_path)
        try:
            conn.execute("DROP TRIGGER trg_executable_entry_protective_specs_immutable_delete")
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DELETE FROM executable_entry_protective_specs")
            for ddl in TRIGGER_DDL_V5:
                if "immutable_delete" in ddl:
                    conn.execute(ddl)
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(rcs.MissingExecutableEntrySpecError):
            service.evaluate_and_admit_entry(**{**kwargs, "ownership_token": "owner-2"})

    def _ready_service(self, db_path):
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        conn = open_connection(db_path)
        try:
            service._ensure_schema(conn)  # noqa: SLF001 -- fixture needs all snapshot tables
        finally:
            conn.close()
        return service

    def _admit(self, service, signal=None, source_bar=None, ownership_token="owner-1"):
        signal = signal or _signal()
        source_bar = source_bar or _bar()
        verdict = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=source_bar,
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token=ownership_token,
        )
        return signal, verdict

    def _snapshot_admission_unit(self, db_path):
        conn = open_connection(db_path)
        try:
            tables = (
                "risk_evaluation_attempts",
                "admission_verdicts",
                "entry_reservations",
                "contingent_protective_authorizations",
                "orders",
                "executable_entry_specs",
                "executable_entry_protective_specs",
            )
            snapshot = {}
            for table in tables:
                rows = conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
                snapshot[table] = tuple(tuple(row) for row in rows)
            return snapshot
        finally:
            conn.close()

    def test_equity_admission_resolves_standalone_v5_protective_spec(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        service = self._ready_service(db_path)
        signal, verdict = self._admit(service)
        assert verdict.outcome == "ADMITTED"
        trigger_key = self._trigger_key(signal)

        spec = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)
        assert spec.trigger_key == trigger_key
        assert spec.entry_time_in_force == "day"
        assert spec.protective_order_type == "stop"
        assert spec.protective_limit_price_scaled is None
        assert spec.policy_buffer_bps >= 1
        assert spec.config_policy_schema_version == 1

        conn = open_connection(db_path)
        try:
            v5_count = conn.execute(
                "SELECT COUNT(*) AS c FROM executable_entry_protective_specs WHERE trigger_key=?",
                (trigger_key,),
            ).fetchone()["c"]
            v2_count = conn.execute(
                "SELECT COUNT(*) AS c FROM executable_entry_specs WHERE trigger_key=?",
                (trigger_key,),
            ).fetchone()["c"]
        finally:
            conn.close()
        assert v5_count == 1
        assert v2_count == 0

    def test_btc_usd_admission_resolves_gtc_stop_limit_protective_spec(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        service = self._ready_service(db_path)
        signal = _signal(strategy_id="btc_momentum_breakout", symbol="BTC/USD")
        source_bar = _bar(symbol="BTC/USD", open=100.0, high=101.0, low=99.0, close=100.0)
        _, verdict = self._admit(service, signal=signal, source_bar=source_bar)
        assert verdict.outcome == "ADMITTED"
        trigger_key = self._trigger_key(signal)

        spec = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)
        assert spec.trigger_key == trigger_key
        assert spec.entry_time_in_force == "gtc"
        assert spec.protective_order_type == "stop_limit"
        assert spec.protective_limit_price_scaled is not None
        assert spec.protective_limit_price_scaled < spec.protective_stop_price_scaled

        conn = open_connection(db_path)
        try:
            v2_count = conn.execute(
                "SELECT COUNT(*) AS c FROM executable_entry_specs WHERE trigger_key=?",
                (trigger_key,),
            ).fetchone()["c"]
        finally:
            conn.close()
        assert v2_count == 0

    def test_service_threads_non_default_config_dir_to_entry_reservation_admission(self, tmp_path):
        """A service-level config override must shape both its v5 writer and
        the real Phase 7B parent-order admission within the same transaction."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        config_dir = tmp_path / "config"
        config_dir.mkdir()
        settings_text = (DEFAULT_CONFIG_DIR / "settings.yaml").read_text()
        (config_dir / "settings.yaml").write_text(
            settings_text.replace(
                "- symbol: GLD\n    market_type: equity",
                "- symbol: GLD\n    market_type: crypto",
            )
        )
        shutil.copy2(DEFAULT_CONFIG_DIR / "risk.yaml", config_dir / "risk.yaml")
        shutil.copytree(DEFAULT_CONFIG_DIR / "strategies", config_dir / "strategies")
        service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_FakeBroker(),
            atr_provider=_FakeAtrProvider(),
            config_dir=config_dir,
        )
        signal = _signal()
        verdict = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "ADMITTED"
        spec = rcs.resolve_executable_entry_submission_spec(db_path, self._trigger_key(signal))
        assert spec.entry_time_in_force == "gtc"
        assert spec.protective_order_type == "stop_limit"

    def test_fresh_plus_replay_yields_zero_v2_rows_and_one_v5_row(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        service = self._ready_service(db_path)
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
        replay = service.evaluate_and_admit_entry(**{**kwargs, "ownership_token": "owner-2"})
        assert first.verdict_hash == replay.verdict_hash
        trigger_key = self._trigger_key(signal)

        conn = open_connection(db_path)
        try:
            v2_count = conn.execute(
                "SELECT COUNT(*) AS c FROM executable_entry_specs WHERE trigger_key=?",
                (trigger_key,),
            ).fetchone()["c"]
            v5_count = conn.execute(
                "SELECT COUNT(*) AS c FROM executable_entry_protective_specs WHERE trigger_key=?",
                (trigger_key,),
            ).fetchone()["c"]
        finally:
            conn.close()
        assert v2_count == 0
        assert v5_count == 1

    def test_forced_v5_write_failure_rolls_back_entire_admission_unit(self, tmp_path, monkeypatch):
        db_path = tmp_path / "j.sqlite3"
        service = self._ready_service(db_path)
        signal = _signal()
        source_bar = _bar()

        real_writer = rcs._persist_executable_entry_protective_spec_using_connection

        def _failing_writer(*args, **kwargs):
            return real_writer(*args, fail_at="after_v5_insert", **kwargs)

        monkeypatch.setattr(
            rcs,
            "_persist_executable_entry_protective_spec_using_connection",
            _failing_writer,
        )

        before = self._snapshot_admission_unit(db_path)
        with pytest.raises(RuntimeError, match="forced v5 write failure"):
            service.evaluate_and_admit_entry(
                signal=signal,
                source_bar=source_bar,
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )
        after = self._snapshot_admission_unit(db_path)
        assert after == before

    def test_resolver_rejects_hostile_spec_hash_tamper(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        from tradebot.execution.admission.phase8_execution_schema import TRIGGER_DDL_V5

        trigger_key = self._trigger_key(signal)
        conn = open_connection(db_path)
        try:
            conn.execute("DROP TRIGGER trg_executable_entry_protective_specs_immutable_update")
            conn.execute(
                "UPDATE executable_entry_protective_specs SET spec_hash=? WHERE trigger_key=?",
                ("a" * 64, trigger_key),
            )
            for ddl in TRIGGER_DDL_V5:
                if "immutable_update" in ddl:
                    conn.execute(ddl)
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(rcs.ExecutableEntrySpecConflictError):
            rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)

    def test_resolver_rejects_drifted_v2_schema_authority(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)
        conn = open_connection(db_path)
        try:
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version='phase_8_execution_v2'"
            )
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(rcs.ExecutableEntrySpecSchemaAuthorityError):
            rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)

    def test_resolver_rejects_drifted_v7_schema_authority(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)
        conn = open_connection(db_path)
        try:
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version=?",
                (rcs.phase8_execution_schema.MIGRATION_VERSION_V7,),
            )
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(rcs.ExecutableEntrySpecSchemaAuthorityError):
            rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)

    def test_resolver_rejects_drifted_v8_schema_authority(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)
        conn = open_connection(db_path)
        try:
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version=?",
                (rcs.phase8_execution_schema.MIGRATION_VERSION_V8,),
            )
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(rcs.ExecutableEntrySpecSchemaAuthorityError):
            rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)

    def test_resolver_rejects_drifted_v9_schema_authority(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)
        conn = open_connection(db_path)
        try:
            conn.execute(
                "UPDATE schema_migrations SET migration_checksum='tampered' "
                "WHERE migration_version=?",
                (rcs.phase8_execution_schema.MIGRATION_VERSION_V9,),
            )
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(rcs.ExecutableEntrySpecSchemaAuthorityError):
            rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)

    def test_resolver_uses_v9_authority_not_superseded_v8(self, tmp_path):
        """After v9 applies, v8's own chain (independently) reports v4's
        live aggregate as drifted a third time -- proving the resolver
        must call `verify_v9_schema_authority`, never the superseded
        `verify_v8_schema_authority`, or every ordinary admitted entry
        would fail closed."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)
        conn = open_connection(db_path)
        try:
            with pytest.raises(rcs.phase8_execution_schema.Phase8ExecutionSchemaDriftError):
                rcs.phase8_execution_schema.verify_v8_schema_authority(conn)
        finally:
            conn.close()

        spec = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)
        assert spec.trigger_key == trigger_key

    def test_resolver_uses_v8_authority_not_superseded_v7(self, tmp_path):
        """After v8 applies, v7's own chain (independently) reports v4's
        live aggregate as drifted a second time -- proving the resolver
        must call `verify_v8_schema_authority`, never the superseded
        `verify_v7_schema_authority`, or every ordinary admitted entry
        would fail closed."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)
        conn = open_connection(db_path)
        try:
            with pytest.raises(rcs.phase8_execution_schema.Phase8ExecutionSchemaDriftError):
                rcs.phase8_execution_schema.verify_v7_schema_authority(conn)
        finally:
            conn.close()

        spec = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)
        assert spec.trigger_key == trigger_key

    def test_resolver_uses_v7_authority_not_superseded_v5(self, tmp_path):
        """After v7 applies, v5's own chain (independently) reports v4's
        live aggregate as drifted -- proving the resolver must call
        `verify_v7_schema_authority`, never the superseded
        `verify_v5_schema_authority`, or every ordinary admitted entry
        would fail closed."""
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)
        conn = open_connection(db_path)
        try:
            with pytest.raises(rcs.phase8_execution_schema.Phase8ExecutionSchemaDriftError):
                rcs.phase8_execution_schema.verify_v5_schema_authority(conn)
        finally:
            conn.close()

        spec = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)
        assert spec.trigger_key == trigger_key

    def test_missing_legacy_spec_fails_closed_via_public_resolver(self, tmp_path):
        db_path = tmp_path / "legacy.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        conn = open_connection(db_path)
        try:
            service._ensure_schema(conn)  # noqa: SLF001
        finally:
            conn.close()
        with pytest.raises(rcs.MissingExecutableEntrySpecError):
            rcs.resolve_executable_entry_submission_spec(db_path, "trg-never-existed")

    def test_executable_entry_submission_spec_resists_caller_mutation(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)
        spec = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)
        with pytest.raises(dataclasses.FrozenInstanceError):
            spec.entry_quantity_scaled = 999999

    def test_resolver_never_touches_broker_atr_or_clock(self, tmp_path):
        """The public resolver only ever accepts (db_path, trigger_key) --
        structurally incapable of composing broker/ATR/clock evidence,
        unlike RiskContextService.evaluate_and_admit_entry itself."""
        import inspect

        params = list(inspect.signature(rcs.resolve_executable_entry_submission_spec).parameters)
        assert params == ["db_path", "trigger_key"]

    def test_resolver_rejects_coordinated_v2_live_and_ledger_drift(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)
        conn = open_connection(db_path)
        try:
            conn.execute("DROP TRIGGER trg_executable_entry_specs_relationship_shape")
            forged_fingerprint = rcs.phase8_execution_schema.compute_owned_schema_fingerprint_v2(
                conn
            )
            conn.execute(
                "UPDATE schema_migrations SET schema_fingerprint=? "
                "WHERE migration_version='phase_8_execution_v2'",
                (forged_fingerprint,),
            )
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(rcs.ExecutableEntrySpecSchemaAuthorityError):
            rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)

    @pytest.mark.parametrize(
        "statement,bad_value",
        [
            ("UPDATE orders SET limit_price = ? WHERE client_order_id = ?", 182.0),
            ("UPDATE orders SET quantity = ? WHERE client_order_id = ?", 112.0),
            ("UPDATE orders SET time_in_force = ? WHERE client_order_id = ?", "gtc"),
            ("UPDATE orders SET order_type = ? WHERE client_order_id = ?", "market"),
        ],
    )
    def test_resolver_rejects_post_admission_parent_order_economics_drift(
        self, tmp_path, statement, bad_value
    ):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)
        spec = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)
        conn = open_connection(db_path)
        try:
            conn.execute(statement, (bad_value, spec.parent_client_order_id))
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(rcs.ExecutableEntrySpecConflictError):
            rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)

    def test_connection_resolver_is_select_only(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        conn = open_connection(db_path)
        try:
            before = conn.total_changes
            rcs._resolve_executable_entry_protective_spec_using_connection(  # noqa: SLF001
                conn, self._trigger_key(signal)
            )
            assert conn.total_changes == before
            assert not conn.in_transaction
        finally:
            conn.close()

    def test_resolver_rejects_spec_created_at_not_bound_to_verdict_time(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)
        conn = open_connection(db_path)
        try:
            rcs.phase8_execution_schema.register_phase8_execution_sql_functions(conn)
            row = conn.execute(
                "SELECT * FROM executable_entry_protective_specs WHERE trigger_key=?",
                (trigger_key,),
            ).fetchone()
            forged_at = (
                datetime.fromisoformat(row["created_at"]) + timedelta(seconds=1)
            ).isoformat()
            canonical_json, spec_hash = (
                rcs.phase8_execution_schema.build_executable_entry_protective_spec_canonical_content(
                    spec_id=row["spec_id"],
                    trigger_key=row["trigger_key"],
                    verdict_id=row["verdict_id"],
                    verdict_hash=row["verdict_hash"],
                    entry_reservation_id=row["entry_reservation_id"],
                    contingent_authorization_id=row["contingent_authorization_id"],
                    parent_client_order_id=row["parent_client_order_id"],
                    canonical_identity=row["canonical_identity"],
                    strategy_id=row["strategy_id"],
                    symbol=row["symbol"],
                    quantity_scale=row["quantity_scale"],
                    price_scale=row["price_scale"],
                    entry_quantity_scaled=row["entry_quantity_scaled"],
                    entry_limit_price_scaled=row["entry_limit_price_scaled"],
                    protective_stop_price_scaled=row["protective_stop_price_scaled"],
                    entry_time_in_force=row["entry_time_in_force"],
                    protective_order_type=row["protective_order_type"],
                    protective_limit_price_scaled=row["protective_limit_price_scaled"],
                    policy_buffer_bps=row["policy_buffer_bps"],
                    config_policy_schema_version=row["config_policy_schema_version"],
                    config_policy_hash=row["config_policy_hash"],
                    created_at=forged_at,
                )
            )
            conn.execute("DROP TRIGGER trg_executable_entry_protective_specs_immutable_update")
            conn.execute(
                "UPDATE executable_entry_protective_specs SET "
                "created_at=?, canonical_json=?, spec_hash=? "
                "WHERE trigger_key=?",
                (forged_at, canonical_json, spec_hash, trigger_key),
            )
            for ddl in rcs.phase8_execution_schema.TRIGGER_DDL_V5:
                if "trg_executable_entry_protective_specs_immutable_update" in ddl:
                    conn.execute(ddl)
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(rcs.ExecutableEntrySpecConflictError):
            rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)

    def test_resolver_rejects_missing_reservation_parent_identity(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        verdict = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_names = {
            "trg_entry_reservation_claim_atomicity",
            "trg_entry_reservation_claim_immutable_after_set",
            "trg_entry_reservation_expected_client_order_id_assignment",
        }
        conn = open_connection(db_path)
        try:
            for name in trigger_names:
                conn.execute(f'DROP TRIGGER "{name}"')
            conn.execute("PRAGMA ignore_check_constraints = ON")
            conn.execute(
                "UPDATE entry_reservations SET claimed_client_order_id=NULL, claimed_at=NULL, "
                "expected_client_order_id=NULL, client_order_id_scheme=NULL, "
                "client_order_id_scheme_version=NULL, identity_source_type=NULL, "
                "identity_source_id=NULL WHERE entry_reservation_id=?",
                (verdict.entry_reservation_id,),
            )
            conn.execute("PRAGMA ignore_check_constraints = OFF")
            restored = set()
            for ddl in phase7b_schema.TRIGGER_DDL:
                for name in trigger_names:
                    if f"CREATE TRIGGER {name}\n" in ddl:
                        conn.execute(ddl)
                        restored.add(name)
            assert restored == trigger_names
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(rcs.ExecutableEntrySpecConflictError):
            rcs.resolve_executable_entry_submission_spec(db_path, self._trigger_key(signal))

    def test_resolver_rejects_coordinated_phase7e_live_and_ledger_drift(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        conn = open_connection(db_path)
        try:
            conn.execute("DROP TRIGGER trg_admission_verdicts_immutable_update")
            forged = rcs.phase8_execution_schema.phase7e_schema.compute_owned_schema_fingerprint(
                conn
            )
            conn.execute(
                "UPDATE schema_migrations SET schema_fingerprint=? "
                "WHERE migration_version='phase_7e_v1'",
                (forged,),
            )
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(rcs.ExecutableEntrySpecSchemaAuthorityError):
            rcs.resolve_executable_entry_submission_spec(db_path, self._trigger_key(signal))

    def test_failure_after_spec_insert_rolls_back_entire_admission_unit(
        self, tmp_path, monkeypatch
    ):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )

        def fail_after_spec(*_args, **_kwargs):
            raise RuntimeError("injected after executable spec insert")

        monkeypatch.setattr(service, "_finalize_attempt", fail_after_spec)
        with pytest.raises(RuntimeError, match="injected after executable spec insert"):
            service.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )

        conn = open_connection(db_path)
        try:
            assert conn.execute("SELECT COUNT(*) FROM executable_entry_specs").fetchone()[0] == 0
            assert conn.execute("SELECT COUNT(*) FROM admission_verdicts").fetchone()[0] == 0
            assert conn.execute("SELECT COUNT(*) FROM entry_reservations").fetchone()[0] == 0
        finally:
            conn.close()


class TestRecordStrategyExitSignal:
    """Slice A2 (task5d-architecture-map.md): the smallest addition to the
    existing bootstrap-owned policy authority -- delegates entirely to the
    public `Phase7BSignalIntakeStore.record_strategy_signal` after this
    service's own `_ensure_schema`. No broker/ATR/verdict/reservation/
    handler/raw SQL write of signal evidence; EXIT_LONG only."""

    def _trigger_key(self, signal: Signal) -> str:
        return build_trigger_key_for_signal(
            signal.strategy_id, signal.symbol, signal.action.value, signal.decision_time
        )

    def test_records_exit_intake_with_configured_policy_and_evaluator(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal(action=SignalAction.EXIT_LONG)
        record = service.record_strategy_exit_signal(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
        )
        assert record.trigger_key == self._trigger_key(signal)
        assert record.action == SignalAction.EXIT_LONG
        assert record.economic_expiry_at == FAR_FUTURE_ECONOMIC_EXPIRY
        expected_policy_hash = build_canonical_policy(
            load_risk_config(DEFAULT_CONFIG_DIR), SUPPORTED_RISK_EVALUATOR_VERSION
        ).policy_hash
        assert record.policy_hash == expected_policy_hash

        conn = open_connection(db_path)
        try:
            trigger_count = conn.execute(
                "SELECT COUNT(*) FROM triggers WHERE trigger_key = ?", (record.trigger_key,)
            ).fetchone()[0]
            envelope_count = conn.execute(
                "SELECT COUNT(*) FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (record.trigger_key,),
            ).fetchone()[0]
        finally:
            conn.close()
        assert trigger_count == 1
        assert envelope_count == 1

    def test_replay_returns_exact_record_with_zero_duplicate_rows(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal(action=SignalAction.EXIT_LONG)
        kwargs = dict(
            signal=signal, source_bar=_bar(), economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY
        )
        first = service.record_strategy_exit_signal(**kwargs)
        second = service.record_strategy_exit_signal(**kwargs)
        assert first == second

        conn = open_connection(db_path)
        try:
            trigger_count = conn.execute(
                "SELECT COUNT(*) FROM triggers WHERE trigger_key = ?", (first.trigger_key,)
            ).fetchone()[0]
            envelope_count = conn.execute(
                "SELECT COUNT(*) FROM trigger_signal_envelopes WHERE trigger_key = ?",
                (first.trigger_key,),
            ).fetchone()[0]
        finally:
            conn.close()
        assert trigger_count == 1
        assert envelope_count == 1

    def test_changed_expiry_on_replay_raises_existing_intake_conflict(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal(action=SignalAction.EXIT_LONG)
        service.record_strategy_exit_signal(
            signal=signal, source_bar=_bar(), economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY
        )
        with pytest.raises(EnvelopeConflictError):
            service.record_strategy_exit_signal(
                signal=signal,
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY + timedelta(days=1),
            )

    @pytest.mark.parametrize(
        "action", [SignalAction.ENTER_LONG, SignalAction.EXIT_SHORT, SignalAction.ENTER_SHORT]
    )
    def test_rejects_non_exit_long_action_before_any_connection(
        self, tmp_path, monkeypatch, action
    ):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )

        def _fail_if_opened(*_args, **_kwargs):
            raise AssertionError("must never open a SQLite connection for a rejected action")

        monkeypatch.setattr(rcs, "open_connection", _fail_if_opened)
        with pytest.raises(RiskContextServiceInputError):
            service.record_strategy_exit_signal(
                signal=_signal(action=action),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            )

    def test_non_default_config_dir_is_honored(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        config_dir = tmp_path / "config"
        config_dir.mkdir()
        risk_text = (DEFAULT_CONFIG_DIR / "risk.yaml").read_text()
        (config_dir / "risk.yaml").write_text(
            risk_text.replace("risk_per_trade_pct: 1.0", "risk_per_trade_pct: 2.0")
        )
        shutil.copy2(DEFAULT_CONFIG_DIR / "settings.yaml", config_dir / "settings.yaml")
        shutil.copytree(DEFAULT_CONFIG_DIR / "strategies", config_dir / "strategies")
        service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_FakeBroker(),
            atr_provider=_FakeAtrProvider(),
            config_dir=config_dir,
        )
        signal = _signal(action=SignalAction.EXIT_LONG)
        record = service.record_strategy_exit_signal(
            signal=signal, source_bar=_bar(), economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY
        )
        expected_policy_hash = build_canonical_policy(
            load_risk_config(config_dir), SUPPORTED_RISK_EVALUATOR_VERSION
        ).policy_hash
        default_policy_hash = build_canonical_policy(
            load_risk_config(DEFAULT_CONFIG_DIR), SUPPORTED_RISK_EVALUATOR_VERSION
        ).policy_hash
        assert record.policy_hash == expected_policy_hash
        assert record.policy_hash != default_policy_hash

    def _forbid_io(self, monkeypatch):
        """Independent review (Task5D Slice A2, High): a malformed/hostile
        caller input must never reach `load_risk_config` or
        `open_connection` -- both are patched to fail loudly instead of
        silently permitting configuration/SQLite I/O for evidence that
        `RiskContextServiceInputError` should have already rejected."""

        def _fail(*_args, **_kwargs):
            raise AssertionError(
                "must never perform config/SQLite I/O for a rejected exit-signal input"
            )

        monkeypatch.setattr(rcs, "load_risk_config", _fail)
        monkeypatch.setattr(rcs, "open_connection", _fail)

    def test_rejects_action_bypassed_via_model_copy_before_any_io(self, tmp_path, monkeypatch):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        self._forbid_io(monkeypatch)
        hostile_signal = _signal(action=SignalAction.EXIT_LONG).model_copy(
            update={"action": "exit_long"}
        )
        with pytest.raises(RiskContextServiceInputError):
            service.record_strategy_exit_signal(
                signal=hostile_signal,
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            )

    def test_rejects_action_bypassed_via_model_construct_before_any_io(self, tmp_path, monkeypatch):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        self._forbid_io(monkeypatch)
        hostile_signal = Signal.model_construct(
            strategy_id="gld_trend_following",
            symbol="GLD",
            timeframe=TIMEFRAME,
            action="exit_long",
            decision_time=BAR_END,
            reason="test",
        )
        with pytest.raises(RiskContextServiceInputError):
            service.record_strategy_exit_signal(
                signal=hostile_signal,
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            )

    def test_rejects_signal_subclass_before_any_io(self, tmp_path, monkeypatch):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        self._forbid_io(monkeypatch)

        class _SignalLookalike(Signal):
            pass

        lookalike_signal = _SignalLookalike(
            strategy_id="gld_trend_following",
            symbol="GLD",
            timeframe=TIMEFRAME,
            action=SignalAction.EXIT_LONG,
            decision_time=BAR_END,
            reason="test",
        )
        with pytest.raises(RiskContextServiceInputError):
            service.record_strategy_exit_signal(
                signal=lookalike_signal,
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            )

    def test_rejects_signal_with_hostile_copied_decision_time_before_any_io(
        self, tmp_path, monkeypatch
    ):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        self._forbid_io(monkeypatch)
        naive_decision_time = BAR_END.replace(tzinfo=None)
        hostile_signal = _signal(action=SignalAction.EXIT_LONG).model_copy(
            update={"decision_time": naive_decision_time}
        )
        with pytest.raises(RiskContextServiceInputError):
            service.record_strategy_exit_signal(
                signal=hostile_signal,
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            )

    def test_rejects_bar_subclass_before_any_io(self, tmp_path, monkeypatch):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        self._forbid_io(monkeypatch)

        class _BarLookalike(Bar):
            pass

        lookalike_bar = _BarLookalike(**{**_bar().model_dump()})
        with pytest.raises(RiskContextServiceInputError):
            service.record_strategy_exit_signal(
                signal=_signal(action=SignalAction.EXIT_LONG),
                source_bar=lookalike_bar,
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            )

    def test_rejects_bar_with_hostile_copied_time_before_any_io(self, tmp_path, monkeypatch):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        self._forbid_io(monkeypatch)
        naive_start = BAR_START.replace(tzinfo=None)
        hostile_bar = _bar().model_copy(update={"start": naive_start})
        with pytest.raises(RiskContextServiceInputError):
            service.record_strategy_exit_signal(
                signal=_signal(action=SignalAction.EXIT_LONG),
                source_bar=hostile_bar,
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            )

    def test_rejects_naive_economic_expiry_before_any_io(self, tmp_path, monkeypatch):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        self._forbid_io(monkeypatch)
        naive_expiry = FAR_FUTURE_ECONOMIC_EXPIRY.replace(tzinfo=None)
        with pytest.raises(RiskContextServiceInputError):
            service.record_strategy_exit_signal(
                signal=_signal(action=SignalAction.EXIT_LONG),
                source_bar=_bar(),
                economic_expiry_at=naive_expiry,
            )

    def test_rejects_non_exact_datetime_economic_expiry_before_any_io(self, tmp_path, monkeypatch):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        self._forbid_io(monkeypatch)

        class _DatetimeLookalike(datetime):
            pass

        hostile_expiry = _DatetimeLookalike(2030, 1, 1, tzinfo=UTC)
        with pytest.raises(RiskContextServiceInputError):
            service.record_strategy_exit_signal(
                signal=_signal(action=SignalAction.EXIT_LONG),
                source_bar=_bar(),
                economic_expiry_at=hostile_expiry,
            )

    def test_failure_inside_intake_primitive_rolls_back_the_service_owned_transaction(
        self, tmp_path, monkeypatch
    ):
        """Independent-review remediation (Task5D, Minor 1):
        `record_strategy_exit_signal` must own its own explicit transaction
        around the connection-scoped `_record_strategy_signal_using_connection`
        primitive rather than delegating to the transaction-owning public
        `record_strategy_signal` (`test_architecture_boundaries.py::
        test_risk_context_service_never_opens_a_nested_store_owned_transaction`).
        This proves the economics of that transaction boundary directly: a
        primitive that partially writes a `triggers` row and then raises
        must leave zero durable rows behind, because the service's own
        `BEGIN IMMEDIATE`/rollback wraps the whole call, not just whatever
        the primitive itself might roll back internally."""
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )

        def _partial_write_then_raise(conn, **_kwargs):
            conn.execute(
                "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, "
                "source_signal_key, control_epoch_id, liquidation_batch_id, created_at) "
                "VALUES (?, ?, 'strategy_signal', NULL, NULL, NULL, ?)",
                ("injected-trigger-id", "injected-trigger-key", "2020-01-01T00:00:00+00:00"),
            )
            raise RuntimeError("injected mid-signal-intake failure")

        monkeypatch.setattr(
            rcs.Phase7BSignalIntakeStore,
            "_record_strategy_signal_using_connection",
            staticmethod(_partial_write_then_raise),
        )

        with pytest.raises(RuntimeError, match="injected mid-signal-intake failure"):
            service.record_strategy_exit_signal(
                signal=_signal(action=SignalAction.EXIT_LONG),
                source_bar=_bar(),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            )

        conn = open_connection(db_path)
        try:
            injected_count = conn.execute(
                "SELECT COUNT(*) FROM triggers WHERE trigger_key = ?", ("injected-trigger-key",)
            ).fetchone()[0]
        finally:
            conn.close()
        assert injected_count == 0


class TestServiceOwnedDatabaseAuthority:
    """Task5D B2 (task5d-architecture-map.md): the three narrow public
    accessors a future gateway uses instead of ever reading
    `RiskContextService._db_path`/`_config_dir`, accepting a raw path, or
    constructing a store/connection against a different journal."""

    def _trigger_key(self, signal: Signal) -> str:
        return build_trigger_key_for_signal(
            signal.strategy_id, signal.symbol, signal.action.value, signal.decision_time
        )

    def test_resolve_executable_entry_submission_spec_matches_module_resolver_for_admitted_evidence(
        self, tmp_path
    ):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        verdict = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "ADMITTED"
        trigger_key = self._trigger_key(signal)

        via_service = service.resolve_executable_entry_submission_spec(trigger_key=trigger_key)
        via_module = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)
        assert via_service == via_module

    def test_resolve_executable_entry_submission_spec_matches_module_resolver_for_missing_trigger(
        self, tmp_path
    ):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        # An unrelated admitted entry first brings this database's schema to
        # its full v9 authority -- exactly like every other real caller of
        # this resolver -- so this proves the "no row for this trigger_key"
        # typed failure itself, not a merely-uninitialized database.
        service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        hostile_trigger_key = "no-such-trigger-key"

        with pytest.raises(rcs.MissingExecutableEntrySpecError):
            service.resolve_executable_entry_submission_spec(trigger_key=hostile_trigger_key)
        with pytest.raises(rcs.MissingExecutableEntrySpecError):
            rcs.resolve_executable_entry_submission_spec(db_path, hostile_trigger_key)

    def test_new_admission_store_operates_against_same_service_database(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        store = service.new_admission_store()
        assert isinstance(store, AdmissionStore)

        applied = store.apply_account_activity_page([], "cursor-xyz")
        assert applied == 0

        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT opaque_cursor FROM account_activity_cursor WHERE id = 1"
            ).fetchone()
        finally:
            conn.close()
        assert row["opaque_cursor"] == "cursor-xyz"

    def test_new_admission_store_honors_non_default_config_dir(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        config_dir = tmp_path / "config"
        config_dir.mkdir()
        risk_text = (DEFAULT_CONFIG_DIR / "risk.yaml").read_text()
        (config_dir / "risk.yaml").write_text(
            risk_text.replace("risk_per_trade_pct: 1.0", "risk_per_trade_pct: 2.0")
        )
        shutil.copy2(DEFAULT_CONFIG_DIR / "settings.yaml", config_dir / "settings.yaml")
        shutil.copytree(DEFAULT_CONFIG_DIR / "strategies", config_dir / "strategies")
        service = RiskContextService.bootstrap(
            db_path=db_path,
            broker=_FakeBroker(),
            atr_provider=_FakeAtrProvider(),
            config_dir=config_dir,
        )
        store = service.new_admission_store()
        assert store._config_dir == config_dir
        assert store._config_dir != DEFAULT_CONFIG_DIR
        assert store._db_path == db_path

    def test_open_execution_connection_returns_open_caller_owned_v9_connection_with_data(
        self, tmp_path
    ):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        trigger_key = self._trigger_key(signal)

        conn = service.open_execution_connection()
        assert type(conn) is sqlite3.Connection
        phase8_execution_schema.verify_v9_schema_authority(conn)
        count = conn.execute(
            "SELECT COUNT(*) AS c FROM executable_entry_protective_specs WHERE trigger_key = ?",
            (trigger_key,),
        ).fetchone()["c"]
        assert count == 1
        conn.close()

    def test_open_execution_connection_closes_connection_on_schema_initialization_failure(
        self, tmp_path, monkeypatch
    ):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        real_open_connection = rcs.open_connection
        captured: list[sqlite3.Connection] = []

        def _capturing_open_connection(path):
            conn = real_open_connection(path)
            captured.append(conn)
            return conn

        def _fail_init_schema(conn):
            raise RuntimeError("forced schema initialization failure")

        monkeypatch.setattr(rcs, "open_connection", _capturing_open_connection)
        monkeypatch.setattr(rcs, "init_schema", _fail_init_schema)

        with pytest.raises(RuntimeError, match="forced schema initialization failure"):
            service.open_execution_connection()

        assert len(captured) == 1
        with pytest.raises(sqlite3.ProgrammingError):
            captured[0].execute("SELECT 1")

    def test_public_methods_expose_no_raw_db_or_config_parameter(self):
        resolve_params = inspect.signature(
            RiskContextService.resolve_executable_entry_submission_spec
        ).parameters
        assert set(resolve_params) == {"self", "trigger_key"}

        new_store_params = inspect.signature(RiskContextService.new_admission_store).parameters
        assert set(new_store_params) == {"self"}

        open_conn_params = inspect.signature(
            RiskContextService.open_execution_connection
        ).parameters
        assert set(open_conn_params) == {"self"}


class _MutableEquityBroker(BrokerInterface):
    """A broker whose `get_account().equity` can be changed between calls --
    Task 9 exact-review remediation's own `roll_daily_baseline_for_new_
    trading_day`/`synchronize_high_water_mark` tests need a broker that
    reports a different real equity on successive calls (mirrors a handler
    whose own ledger genuinely changed between bars), never a fixed
    reading."""

    def __init__(self, equity: float) -> None:
        self._equity = equity

    def set_equity(self, equity: float) -> None:
        self._equity = equity

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:
        return _account(cash=self._equity, equity=self._equity, buying_power=self._equity)

    def get_positions(self) -> list[Position]:
        return []

    def submit_order(self, order: Order) -> Order:
        raise AssertionError("must never submit orders")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("must never cancel orders")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def list_open_orders(self) -> list[Order]:
        return []

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


def _sync_both(service: RiskContextService, observed_at: datetime) -> None:
    """Mirrors `AdmissionExecutionGateway.advance`'s own two-call sequence
    for tests that only care about the end state, not the pre-bar/post-bar
    evidence-timing distinction the split exists for."""
    service.roll_daily_baseline_for_new_trading_day(observed_at=observed_at)
    service.synchronize_high_water_mark(observed_at=observed_at)


class TestRollDailyBaselineForNewTradingDay:
    """Task 9 exact-review remediation (CRITICAL ordering fix): the narrow
    public seam `AdmissionExecutionGateway.advance` calls *before*
    `handler.on_bar` runs on a fresh (non-retry) bar attempt -- so the
    daily-loss baseline always rolls from real pre-bar equity, never that
    bar's own not-yet-applied P&L."""

    def test_rejects_non_utc_observed_at(self, tmp_path):
        service = RiskContextService.bootstrap(
            db_path=tmp_path / "j.sqlite3",
            broker=_MutableEquityBroker(100_000.0),
            atr_provider=_FakeAtrProvider(),
        )
        with pytest.raises(rcs.RiskContextServiceInputError):
            service.roll_daily_baseline_for_new_trading_day(
                observed_at=datetime(2026, 1, 1)
            )  # naive

    def test_rejects_non_datetime_observed_at(self, tmp_path):
        service = RiskContextService.bootstrap(
            db_path=tmp_path / "j.sqlite3",
            broker=_MutableEquityBroker(100_000.0),
            atr_provider=_FakeAtrProvider(),
        )
        with pytest.raises(rcs.RiskContextServiceInputError):
            service.roll_daily_baseline_for_new_trading_day(
                observed_at="2026-01-01T00:00:00+00:00"  # type: ignore[arg-type]
            )

    def test_self_initializes_baseline_on_first_call(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        broker = _MutableEquityBroker(100_000.0)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        observed_at = datetime(2026, 3, 10, 14, 30, tzinfo=UTC)

        service.roll_daily_baseline_for_new_trading_day(observed_at=observed_at)

        conn = open_connection(db_path)
        try:
            baseline = Phase7DCapitalControlStore(conn).get_current_daily_baseline()
        finally:
            conn.close()
        assert baseline is not None
        assert baseline.baseline_equity == Decimal("100000")
        assert baseline.trading_day == "2026-03-10"

    def test_same_day_second_call_never_reinitializes_baseline(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        broker = _MutableEquityBroker(100_000.0)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        morning = datetime(2026, 3, 10, 14, 30, tzinfo=UTC)
        service.roll_daily_baseline_for_new_trading_day(observed_at=morning)

        # Equity moved intraday -- a naive re-roll would conflict/raise;
        # the real baseline must stay pinned at the day's own opening value.
        broker.set_equity(120_000.0)
        afternoon = datetime(2026, 3, 10, 20, 0, tzinfo=UTC)
        service.roll_daily_baseline_for_new_trading_day(observed_at=afternoon)

        conn = open_connection(db_path)
        try:
            baseline = Phase7DCapitalControlStore(conn).get_current_daily_baseline()
        finally:
            conn.close()
        assert baseline.baseline_equity == Decimal("100000")
        assert baseline.trading_day == "2026-03-10"

    def test_day_rollover_resets_baseline_to_current_equity(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        broker = _MutableEquityBroker(100_000.0)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        service.roll_daily_baseline_for_new_trading_day(
            observed_at=datetime(2026, 3, 10, 20, 0, tzinfo=UTC)
        )

        broker.set_equity(108_000.0)
        service.roll_daily_baseline_for_new_trading_day(
            observed_at=datetime(2026, 3, 11, 14, 0, tzinfo=UTC)
        )

        conn = open_connection(db_path)
        try:
            baseline = Phase7DCapitalControlStore(conn).get_current_daily_baseline()
        finally:
            conn.close()
        assert baseline.trading_day == "2026-03-11"
        assert baseline.baseline_equity == Decimal("108000")

    def test_day_rollover_without_any_pnl_still_rolls(self, tmp_path):
        """A genuine UTC-day boundary with equity completely unchanged from
        the prior day still produces a fresh SESSION_ROLLOVER row for the
        new trading_day, never silently reusing the prior day's row."""
        db_path = tmp_path / "j.sqlite3"
        broker = _MutableEquityBroker(100_000.0)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        service.roll_daily_baseline_for_new_trading_day(
            observed_at=datetime(2026, 3, 10, 20, 0, tzinfo=UTC)
        )
        service.roll_daily_baseline_for_new_trading_day(
            observed_at=datetime(2026, 3, 11, 0, 5, tzinfo=UTC)
        )

        conn = open_connection(db_path)
        try:
            baseline = Phase7DCapitalControlStore(conn).get_current_daily_baseline()
            row_count = conn.execute("SELECT COUNT(*) AS n FROM daily_baseline_events").fetchone()[
                "n"
            ]
        finally:
            conn.close()
        assert baseline.trading_day == "2026-03-11"
        assert baseline.baseline_equity == Decimal("100000")
        assert row_count == 2

    def test_hostile_equity_string_never_corrupts_the_durable_baseline(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        hostile_broker = _HostileEquityBroker(true_equity=150_000.0, lying_str="100000.0")
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=hostile_broker, atr_provider=_FakeAtrProvider()
        )

        service.roll_daily_baseline_for_new_trading_day(
            observed_at=datetime(2026, 3, 10, 14, 30, tzinfo=UTC)
        )

        conn = open_connection(db_path)
        try:
            baseline = Phase7DCapitalControlStore(conn).get_current_daily_baseline()
        finally:
            conn.close()
        assert baseline.baseline_equity == Decimal("150000")


class _CallCountingEquityBroker(_MutableEquityBroker):
    """Counts every broker RPC (Task9 exact-review remediation, Finding 1):
    an ordinary same-day `roll_daily_baseline_for_new_trading_day` call --
    the overwhelming majority of real bars -- must read the already-durable
    baseline and return without ever acquiring broker evidence at all."""

    def __init__(self, equity: float) -> None:
        super().__init__(equity)
        self.call_count = 0

    def get_account(self) -> AccountInfo:
        self.call_count += 1
        return super().get_account()

    def get_positions(self) -> list[Position]:
        self.call_count += 1
        return super().get_positions()

    def list_open_orders(self) -> list[Order]:
        self.call_count += 1
        return super().list_open_orders()


class TestRollDailyBaselineForNewTradingDayBrokerCallCount:
    """Task9 exact-review remediation, Finding 1: acquiring
    `BrokerEvidenceAdapter` evidence (account/positions/orders coherence
    reads) before ever checking whether today's baseline already exists
    wastes a broker round trip on every ordinary bar. The fix opens/reads
    the already-durable baseline first and returns with zero broker calls
    whenever it already matches `observed_at`'s own trading day -- broker
    evidence is only ever acquired (outside any open transaction) when the
    baseline is genuinely missing or the trading day genuinely changed."""

    def test_same_day_call_makes_zero_broker_calls(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        broker = _CallCountingEquityBroker(100_000.0)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        morning = datetime(2026, 3, 10, 14, 30, tzinfo=UTC)
        service.roll_daily_baseline_for_new_trading_day(observed_at=morning)
        calls_after_first_roll = broker.call_count
        assert calls_after_first_roll > 0  # the genuine first roll did acquire evidence

        afternoon = datetime(2026, 3, 10, 20, 0, tzinfo=UTC)
        service.roll_daily_baseline_for_new_trading_day(observed_at=afternoon)

        assert broker.call_count == calls_after_first_roll

    def test_missing_baseline_acquires_broker_evidence_exactly_once(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        broker = _CallCountingEquityBroker(100_000.0)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )

        service.roll_daily_baseline_for_new_trading_day(
            observed_at=datetime(2026, 3, 10, 14, 30, tzinfo=UTC)
        )

        # BrokerEvidenceAdapter.acquire()'s own double-read coherence check
        # issues two calls per broker method (get_account/get_positions/
        # list_open_orders) when the first attempt is already coherent --
        # exactly six total for one acquire() call.
        assert broker.call_count == 6

    def test_new_day_rollover_acquires_broker_evidence_exactly_once(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        broker = _CallCountingEquityBroker(100_000.0)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        service.roll_daily_baseline_for_new_trading_day(
            observed_at=datetime(2026, 3, 10, 20, 0, tzinfo=UTC)
        )
        calls_after_day1 = broker.call_count

        broker.set_equity(108_000.0)
        service.roll_daily_baseline_for_new_trading_day(
            observed_at=datetime(2026, 3, 11, 14, 0, tzinfo=UTC)
        )

        assert broker.call_count == calls_after_day1 + 6


class TestSynchronizeHighWaterMark:
    """Task 9 exact-review remediation (CRITICAL ordering fix): the narrow
    public seam `AdmissionExecutionGateway.advance` calls *after* that
    bar's own handler/lifecycle state is already durable -- so the
    drawdown high-water mark always advances from real post-bar equity."""

    def test_rejects_non_utc_observed_at(self, tmp_path):
        service = RiskContextService.bootstrap(
            db_path=tmp_path / "j.sqlite3",
            broker=_MutableEquityBroker(100_000.0),
            atr_provider=_FakeAtrProvider(),
        )
        with pytest.raises(rcs.RiskContextServiceInputError):
            service.synchronize_high_water_mark(observed_at=datetime(2026, 1, 1))  # naive

    def test_rejects_non_datetime_observed_at(self, tmp_path):
        service = RiskContextService.bootstrap(
            db_path=tmp_path / "j.sqlite3",
            broker=_MutableEquityBroker(100_000.0),
            atr_provider=_FakeAtrProvider(),
        )
        with pytest.raises(rcs.RiskContextServiceInputError):
            service.synchronize_high_water_mark(
                observed_at="2026-01-01T00:00:00+00:00"  # type: ignore[arg-type]
            )

    def test_self_initializes_high_water_mark_on_first_call(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        broker = _MutableEquityBroker(100_000.0)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        service.synchronize_high_water_mark(observed_at=datetime(2026, 3, 10, 14, 30, tzinfo=UTC))

        conn = open_connection(db_path)
        try:
            hwm = Phase7DCapitalControlStore(conn).get_current_high_water_mark()
        finally:
            conn.close()
        assert hwm is not None
        assert hwm.high_water_mark_equity == Decimal("100000")

    def test_intraday_equity_high_advances_high_water_mark(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        broker = _MutableEquityBroker(100_000.0)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        service.synchronize_high_water_mark(observed_at=datetime(2026, 3, 10, 14, 30, tzinfo=UTC))

        broker.set_equity(115_000.0)
        service.synchronize_high_water_mark(observed_at=datetime(2026, 3, 10, 18, 0, tzinfo=UTC))

        conn = open_connection(db_path)
        try:
            hwm = Phase7DCapitalControlStore(conn).get_current_high_water_mark()
        finally:
            conn.close()
        assert hwm.high_water_mark_equity == Decimal("115000")

    def test_lower_equity_never_regresses_high_water_mark(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        broker = _MutableEquityBroker(115_000.0)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        service.synchronize_high_water_mark(observed_at=datetime(2026, 3, 10, 14, 30, tzinfo=UTC))

        broker.set_equity(90_000.0)
        service.synchronize_high_water_mark(observed_at=datetime(2026, 3, 10, 18, 0, tzinfo=UTC))

        conn = open_connection(db_path)
        try:
            hwm = Phase7DCapitalControlStore(conn).get_current_high_water_mark()
        finally:
            conn.close()
        assert hwm.high_water_mark_equity == Decimal("115000")

    def test_drawdown_after_high_is_visible_to_a_later_admission(self, tmp_path):
        """Integration: a real intraday equity high advances the durable
        high-water mark via `synchronize_high_water_mark` alone (never via
        `evaluate_and_admit_entry`'s own pre-T0 checkpoint) -- a later real
        admission's own drawdown guard must measure against that already-
        advanced peak, not a stale lower anchor."""
        db_path = tmp_path / "j.sqlite3"
        broker = _MutableEquityBroker(100_000.0)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=broker, atr_provider=_FakeAtrProvider()
        )
        # evaluate_and_admit_entry's own guards separately require the
        # daily-loss baseline to be initialized too -- this test isolates
        # synchronize_high_water_mark's own drawdown-visibility behavior,
        # so the baseline is seeded once, up front, and never touched again.
        service.roll_daily_baseline_for_new_trading_day(
            observed_at=datetime(2026, 3, 10, 14, 30, tzinfo=UTC)
        )
        service.synchronize_high_water_mark(observed_at=datetime(2026, 3, 10, 14, 30, tzinfo=UTC))

        # A real new equity high, synchronized with no admission attempt at
        # all in between.
        broker.set_equity(200_000.0)
        service.synchronize_high_water_mark(observed_at=datetime(2026, 3, 10, 16, 0, tzinfo=UTC))

        # Equity now retraces most of the way back down -- a real drawdown
        # from the $200,000 peak the sync above already made durable.
        broker.set_equity(185_000.0)
        verdict = service.evaluate_and_admit_entry(
            signal=_signal(decision_time=BAR_END),
            source_bar=_bar(),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )

        conn = open_connection(db_path)
        try:
            hwm = Phase7DCapitalControlStore(conn).get_current_high_water_mark()
        finally:
            conn.close()
        # The $200,000 real peak must still be durably recorded -- proving
        # the drawdown guard evaluated this admission against it (a stale
        # $100,000 anchor would instead show 0% drawdown at $185,000).
        assert hwm.high_water_mark_equity == Decimal("200000")
        assert verdict.outcome in {"ADMITTED", "REJECTED_DRAWDOWN_BREACH"}

    def test_hostile_equity_string_never_corrupts_the_durable_high_water_mark(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        hostile_broker = _HostileEquityBroker(true_equity=150_000.0, lying_str="100000.0")
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=hostile_broker, atr_provider=_FakeAtrProvider()
        )

        service.synchronize_high_water_mark(observed_at=datetime(2026, 3, 10, 14, 30, tzinfo=UTC))

        conn = open_connection(db_path)
        try:
            hwm = Phase7DCapitalControlStore(conn).get_current_high_water_mark()
        finally:
            conn.close()
        assert hwm.high_water_mark_equity == Decimal("150000")


class TestReconstructAndAuthenticateAdmissionVerdictRowAtrCompanionMasking:
    """Concrete finding: `_row_to_canonical_payload_dict` used to coerce
    each LEFT JOIN ATR companion column with `row[col] or None`, silently
    erasing a falsey non-NULL persisted value (e.g. an empty-string
    `atr_evidence_identity`) to `None` before `_CanonicalVerdictPayload`
    ever saw it. A genuine REJECTED-before-ATR verdict's own
    `admission_verdicts` row records no ATR evidence at all -- with check
    constraints bypassed for corruption simulation, a companion row
    carrying a falsey ATR value could be grafted on and would silently
    reconstruct as if the companion row never existed, letting
    `reconstruct_and_authenticate_admission_verdict_row` (the exact
    authority `ProtectiveExitHandoffStore.has_entry_never_admitted_for_
    exit` trusts) hand back a verdict indistinguishable from clean,
    ATR-evidence-free REJECTED-before-ATR history."""

    def _reject_before_atr(self, tmp_path: Path) -> tuple[Path, AdmissionVerdict]:
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path, daily_baseline_equity=Decimal("200000"))
        RiskContextService._reset_for_testing()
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
        assert verdict.outcome == "REJECTED"
        assert verdict.atr_evidence_identity is None
        assert verdict.atr_evidence_acquired_at is None
        assert verdict.atr_stable_evidence_identity is None
        return db_path, verdict

    def _fetch_joined_row(self, db_path: Path, trigger_key: str) -> sqlite3.Row:
        conn = open_connection(db_path)
        try:
            row = conn.execute(
                "SELECT av.*, ave.atr_evidence_identity AS atr_evidence_identity, "
                "asi.atr_evidence_acquired_at AS atr_evidence_acquired_at, "
                "asi.atr_stable_evidence_identity AS atr_stable_evidence_identity "
                "FROM admission_verdicts av "
                "LEFT JOIN admission_verdict_atr_evidence ave ON ave.verdict_id = av.verdict_id "
                "LEFT JOIN admission_verdict_atr_stable_identity asi "
                "ON asi.verdict_id = av.verdict_id "
                "WHERE av.trigger_key = ?",
                (trigger_key,),
            ).fetchone()
        finally:
            conn.close()
        assert row is not None
        return row

    def test_falsey_empty_string_atr_evidence_identity_companion_is_rejected(self, tmp_path):
        """A lone corrupted `admission_verdict_atr_evidence` companion row
        (empty-string identity, no matching `admission_verdict_atr_stable_
        identity` row) must never reconstruct as clean, ATR-free history."""
        db_path, verdict = self._reject_before_atr(tmp_path)

        conn = open_connection(db_path)
        try:
            conn.execute("PRAGMA ignore_check_constraints = 1")
            conn.execute(
                "INSERT INTO admission_verdict_atr_evidence "
                "(verdict_id, atr_evidence_identity) VALUES (?, ?)",
                (verdict.verdict_id, ""),
            )
            conn.commit()
        finally:
            conn.close()

        row = self._fetch_joined_row(db_path, verdict.trigger_key)
        assert row["atr_evidence_identity"] == ""

        with pytest.raises(AdmissionVerdictRowIntegrityError):
            rcs.reconstruct_and_authenticate_admission_verdict_row(row)

    def test_falsey_empty_string_atr_stable_identity_companion_is_rejected(self, tmp_path):
        """The same masking bug, independently reachable through the
        second (phase7e-v3) companion table: an empty-string
        `atr_stable_evidence_identity`/`atr_evidence_acquired_at` pair with
        no matching `admission_verdict_atr_evidence` row."""
        db_path, verdict = self._reject_before_atr(tmp_path)

        conn = open_connection(db_path)
        try:
            conn.execute("PRAGMA ignore_check_constraints = 1")
            conn.execute(
                "INSERT INTO admission_verdict_atr_stable_identity "
                "(verdict_id, atr_evidence_acquired_at, atr_stable_evidence_identity) "
                "VALUES (?, ?, ?)",
                (verdict.verdict_id, "", ""),
            )
            conn.commit()
        finally:
            conn.close()

        row = self._fetch_joined_row(db_path, verdict.trigger_key)
        assert row["atr_evidence_acquired_at"] == ""
        assert row["atr_stable_evidence_identity"] == ""

        with pytest.raises(AdmissionVerdictRowIntegrityError):
            rcs.reconstruct_and_authenticate_admission_verdict_row(row)


class _BrokerNeverCalled(BrokerInterface):
    """Codex Ultra capital/risk remediation: a malformed/overflowing close
    price must fail before any broker acquisition or SQLite access -- every
    method here raises `AssertionError` if ever invoked, proving no side
    effect of any kind occurred."""

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise AssertionError("broker must never be read")

    def get_account(self) -> AccountInfo:
        raise AssertionError("broker must never be read")

    def get_positions(self) -> list[Position]:
        raise AssertionError("broker must never be read")

    def submit_order(self, order: Order) -> Order:
        raise AssertionError("must never submit orders")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("must never cancel orders")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise AssertionError("broker must never be read")

    def list_open_orders(self) -> list[Order]:
        raise AssertionError("broker must never be read")

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise AssertionError("broker must never be read")

    def query_order_history(self, query):  # pragma: no cover - unused
        raise AssertionError("broker must never be read")


def _market_context_evidence_for(bar: Bar) -> rcs.MarketContextBarEvidence:
    return rcs.MarketContextBarEvidence(
        schema_version=rcs.MARKET_CONTEXT_EVIDENCE_SCHEMA_VERSION,
        symbol=bar.symbol,
        timeframe=bar.timeframe,
        decision_time=bar.end,
        bar=bar,
        bar_identity=rcs.build_bar_identity(bar),
    )


class TestAdmissionReferencePriceNormalizationAndExactOpenRisk:
    """Codex Ultra capital/risk remediation: the ATR-sizing reference price
    is normalized from the reconstructed `MarketContextBarEvidence.bar` --
    never a raw caller-held `source_bar.close` -- strictly before any
    broker acquisition or SQLite access, and every open-risk Decimal
    product this module computes (`_exact_product`) is context-independent.
    Both properties must be provably unaffected by the ambient Decimal
    context's precision, rounding, or traps."""

    # -- rcs._derive_admission_reference_price, in isolation --------------

    def test_derive_admission_reference_price_ceils_the_ninth_decimal(self):
        bar = _bar(
            symbol="BTC/USD", open=23000.0, high=23700.0, low=22900.0, close=23582.2963044195
        )
        normalized = rcs._derive_admission_reference_price(  # noqa: SLF001
            _market_context_evidence_for(bar)
        )
        assert normalized == Decimal("23582.29630442")

    def test_derive_admission_reference_price_leaves_an_exact_eighth_decimal_unchanged(self):
        bar = _bar(open=99.0, high=101.0, low=99.0, close=100.12345678)
        normalized = rcs._derive_admission_reference_price(  # noqa: SLF001
            _market_context_evidence_for(bar)
        )
        assert normalized == Decimal("100.12345678")

    def test_derive_admission_reference_price_rejects_nonpositive_close(self):
        bar = _bar(open=0.0, high=0.0, low=0.0, close=0.0, volume=0.0)
        with pytest.raises(RiskContextServiceInputError):
            rcs._derive_admission_reference_price(_market_context_evidence_for(bar))  # noqa: SLF001

    def test_derive_admission_reference_price_rejects_overflowing_magnitude(self):
        bar = _bar(open=1e12, high=1e12, low=1e12, close=1e12)
        with pytest.raises(RiskContextServiceInputError):
            rcs._derive_admission_reference_price(_market_context_evidence_for(bar))  # noqa: SLF001

    # -- direct proof atr_stop_sizing.py itself stayed strict --------------

    def test_atr_stop_sizing_itself_still_rejects_an_unnormalized_over_scale_price(self, tmp_path):
        """Without this remediation's upstream normalization,
        `atr_stop_sizing.py`'s own `_require_bounded_positive_decimal`
        still fails closed on a >8-decimal reference price -- proving
        normalization, not a relaxed sizing module, is what makes a raw
        >8-decimal close admissible."""
        risk_config = load_risk_config(DEFAULT_CONFIG_DIR)
        service = RiskContextService.bootstrap(
            db_path=tmp_path / "j.sqlite3", broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        strategy_parameters = service._resolve_strategy_parameters(  # noqa: SLF001
            "gld_trend_following"
        )
        with pytest.raises(AtrStopSizingInputError):
            build_atr_stop_candidate_for_strategy(
                parameters=strategy_parameters,
                risk_config=risk_config,
                account_equity=Decimal("100000"),
                atr=Decimal("3.00"),
                reference_price=Decimal("181.123456789"),
                quantity_scale=8,
                money_scale=2,
            )

    # -- the full evaluate_and_admit_entry pipeline -------------------------

    def test_nonpositive_close_fails_before_any_broker_or_sqlite_access(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_BrokerNeverCalled(), atr_provider=_FakeAtrProvider()
        )
        bad_bar = _bar(open=0.0, high=0.0, low=0.0, close=0.0, volume=0.0)
        with pytest.raises(RiskContextServiceInputError):
            service.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=bad_bar,
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )
        assert not db_path.exists()

    def test_overflowing_close_fails_before_any_broker_or_sqlite_access(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_BrokerNeverCalled(), atr_provider=_FakeAtrProvider()
        )
        bad_bar = _bar(open=1e12, high=1e12, low=1e12, close=1e12)
        with pytest.raises(RiskContextServiceInputError):
            service.evaluate_and_admit_entry(
                signal=_signal(),
                source_bar=bad_bar,
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )
        assert not db_path.exists()

    def test_btc_admission_is_identical_under_a_hostile_ambient_decimal_context(self, tmp_path):
        """Every arithmetic step this remediation adds -- normalization
        (`to_scaled_int`/`from_scaled_int`) and the open-risk product
        (`_exact_product`) -- is exact integer arithmetic, never a
        context-consulting Decimal operation: a hostile low-precision,
        aggressive-rounding, fully-trapped ambient Decimal context must
        never change a real BTC/USD admission's result or raise."""
        signal = _signal(strategy_id="btc_momentum_breakout", symbol="BTC/USD")
        source_bar = _bar(
            symbol="BTC/USD", open=23000.0, high=23700.0, low=22900.0, close=23582.2963044195
        )
        kwargs = dict(
            signal=signal,
            source_bar=source_bar,
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )

        db_path = tmp_path / "normal.sqlite3"
        _initialize_anchors(db_path)
        normal_service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        normal_verdict = normal_service.evaluate_and_admit_entry(**kwargs)
        RiskContextService._reset_for_testing()

        hostile_db_path = tmp_path / "hostile.sqlite3"
        _initialize_anchors(hostile_db_path)
        hostile_service = RiskContextService.bootstrap(
            db_path=hostile_db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        with decimal.localcontext() as ctx:
            ctx.prec = 1
            ctx.rounding = decimal.ROUND_DOWN
            for trap in decimal.getcontext().traps:
                ctx.traps[trap] = True
            hostile_verdict = hostile_service.evaluate_and_admit_entry(**kwargs)

        # verdict_hash/verdict_id/attempt_id are NOT compared: these two
        # runs are independent DB/broker-evidence instances (never a
        # replay of the same trigger_key), so their own identity/snapshot
        # fields are legitimately distinct. What must be identical -- and
        # is -- is every value this remediation's exact arithmetic feeds:
        # outcome and the three scaled capital figures.
        assert normal_verdict.outcome == hostile_verdict.outcome
        assert normal_verdict.candidate_quantity_scaled == hostile_verdict.candidate_quantity_scaled
        assert normal_verdict.candidate_notional_scaled == hostile_verdict.candidate_notional_scaled
        assert (
            normal_verdict.candidate_risk_amount_scaled
            == hostile_verdict.candidate_risk_amount_scaled
        )

    def test_replay_of_a_normalized_close_returns_an_identical_verdict(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        kwargs = dict(
            signal=_signal(),
            source_bar=_bar(close=181.123456789),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        first = service.evaluate_and_admit_entry(**kwargs)
        second = service.evaluate_and_admit_entry(**{**kwargs, "ownership_token": "owner-2"})
        assert first == second
        assert first.verdict_hash == second.verdict_hash

    def test_candidate_notional_never_falls_below_the_exact_raw_close_notional(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        raw_close = 181.123456789
        verdict = service.evaluate_and_admit_entry(
            signal=_signal(),
            source_bar=_bar(close=raw_close),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "ADMITTED"
        quantity = from_scaled_int(verdict.candidate_quantity_scaled, verdict.quantity_scale)
        exact_raw_notional = quantity * Decimal(str(raw_close))
        actual_notional = from_scaled_int(verdict.candidate_notional_scaled, verdict.money_scale)
        assert actual_notional >= exact_raw_notional

    def test_entry_limit_minus_protective_stop_never_exceeds_the_atr_stop_distance(self, tmp_path):
        db_path = tmp_path / "j.sqlite3"
        _initialize_anchors(db_path)
        service = RiskContextService.bootstrap(
            db_path=db_path, broker=_FakeBroker(), atr_provider=_FakeAtrProvider()
        )
        signal = _signal()
        verdict = service.evaluate_and_admit_entry(
            signal=signal,
            source_bar=_bar(close=181.123456789),
            economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
            entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
            evaluated_at=datetime.now(UTC),
            ownership_token="owner-1",
        )
        assert verdict.outcome == "ADMITTED"
        trigger_key = build_trigger_key_for_signal(
            signal.strategy_id, signal.symbol, signal.action.value, signal.decision_time
        )
        spec = rcs.resolve_executable_entry_submission_spec(db_path, trigger_key)

        strategy_parameters = service._resolve_strategy_parameters(  # noqa: SLF001
            signal.strategy_id
        )
        atr_multiple = resolve_stop_atr_multiple(strategy_parameters)
        stop_distance = Decimal("3.00") * atr_multiple  # _FakeAtrProvider's fixed atr_value
        stop_distance_scaled_ceiling = to_scaled_int(stop_distance, 2, RoundingDirection.CEIL)

        assert (
            spec.entry_limit_price_scaled - spec.protective_stop_price_scaled
            <= stop_distance_scaled_ceiling
        )
        # Sanity: floor_buy_limit_price/ceil_protective_stop_price against
        # the same normalized reference price independently reproduce the
        # persisted spec exactly -- proving the spec really was built from
        # the normalized close, not a leftover raw one.
        normalized_reference_price = rcs._derive_admission_reference_price(  # noqa: SLF001
            _market_context_evidence_for(_bar(close=181.123456789))
        )
        assert spec.entry_limit_price_scaled == floor_buy_limit_price(normalized_reference_price, 2)
        assert spec.protective_stop_price_scaled == ceil_protective_stop_price(
            normalized_reference_price - stop_distance, 2
        )

    def test_missing_stop_provenance_failure_rolls_back_with_no_partial_admission_state(
        self, tmp_path
    ):
        """A structural failure that occurs after the new `_exact_product`
        open-risk computation runs (`_build_existing_spy_qqq_positions`,
        immediately downstream of it) must still roll back the whole
        transaction -- no `admission_verdicts`/`entry_reservations` row
        left behind, exactly as before this remediation."""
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
                source_bar=_bar(close=181.123456789),
                economic_expiry_at=FAR_FUTURE_ECONOMIC_EXPIRY,
                entry_reservation_expires_at=FAR_FUTURE_RESERVATION_EXPIRY,
                evaluated_at=datetime.now(UTC),
                ownership_token="owner-1",
            )
        conn = open_connection(db_path)
        try:
            verdict_count = conn.execute("SELECT COUNT(*) AS c FROM admission_verdicts").fetchone()[
                "c"
            ]
            reservation_count = conn.execute(
                "SELECT COUNT(*) AS c FROM entry_reservations"
            ).fetchone()["c"]
        finally:
            conn.close()
        assert verdict_count == 0
        assert reservation_count == 0
