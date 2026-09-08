"""Public contract and architecture guards for atomic lifecycle ingestion."""

from __future__ import annotations

import ast
import inspect
import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from phase7b_admission_testkit import phase7b_v5_admission_case
from pydantic import ValidationError

from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.costs import CommissionSchedule, CompositeCostModel
from tradebot.backtest.execution import SimulatedExecutionHandler
from tradebot.backtest.models import AdmittedOrderInstruction
from tradebot.backtest.portfolio import PortfolioLedger
from tradebot.core.config import DEFAULT_CONFIG_DIR
from tradebot.core.models import (
    Bar,
    Fill,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    TimeInForce,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission import phase7d_schema, phase8_execution_schema
from tradebot.execution.admission import phase7e_admission_verdict_schema as phase7e_schema
from tradebot.execution.admission.execution_lifecycle_models import (
    ExecutionLifecycleConflictError,
    ExecutionLifecycleError,
    ExecutionLifecycleEvidenceError,
    ExecutionLifecycleNotFoundError,
    ExecutionLifecycleReceipt,
    ExecutionLifecycleStateError,
)
from tradebot.execution.admission.execution_lifecycle_store import (
    ExecutionLifecycleStore,
    find_unique_application_receipt,
)
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.schema import init_schema


def _receipt() -> ExecutionLifecycleReceipt:
    return ExecutionLifecycleReceipt(
        batch_id="a" * 64,
        accepted_order_ids=("order-1",),
        accepted_fill_ids=("fill-1",),
        newly_applied_fill_ids=("fill-1",),
        materialized_episode_ids=("episode-1",),
        materialized_protective_stop_ids=("stop-1",),
        closed_episode_ids=(),
        is_replay=False,
    )


def test_execution_lifecycle_receipt_is_frozen_and_tuple_backed():
    receipt = _receipt()
    with pytest.raises(ValidationError):
        receipt.accepted_order_ids = ()
    assert type(receipt.accepted_fill_ids) is tuple


@pytest.mark.parametrize(
    "error_type",
    [
        ExecutionLifecycleConflictError,
        ExecutionLifecycleEvidenceError,
        ExecutionLifecycleNotFoundError,
        ExecutionLifecycleStateError,
    ],
)
def test_execution_lifecycle_failures_share_one_base(error_type):
    assert issubclass(error_type, ExecutionLifecycleError)


def test_public_ingestion_signature_is_exact_and_has_no_mode_parameter():
    signature = inspect.signature(ExecutionLifecycleStore.ingest_execution_batch)
    assert tuple(signature.parameters) == (
        "self",
        "fills",
        "orders",
        "event_at",
        "protection_expires_at",
    )
    assert all(
        signature.parameters[name].kind is inspect.Parameter.KEYWORD_ONLY
        for name in tuple(signature.parameters)[1:]
    )
    assert "mode" not in signature.parameters


def test_lifecycle_store_has_no_backtest_risk_or_broker_import():
    source_path = Path(inspect.getsourcefile(ExecutionLifecycleStore) or "")
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    imports = {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    imports.update(node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom))
    assert not any(
        name.startswith(
            (
                "tradebot.backtest",
                "tradebot.risk",
                "tradebot.brokers",
            )
        )
        for name in imports
    )


def _unlinked_order() -> Order:
    """A structurally valid order with no Phase 7 reservation authority --
    ingesting it always reaches `ExecutionLifecycleStore._link`'s fail-closed
    `ExecutionLifecycleNotFoundError`, but only *after* the ingestion
    transaction's own schema-authority verification has already run and
    passed. Proves the verification step executed, without needing the full
    admitted-entry/reservation fixture machinery."""
    return Order(
        client_order_id="unlinked-client-order-1",
        symbol="GLD",
        side=OrderSide.BUY,
        quantity=1.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        status=OrderStatus.PENDING_SUBMIT,
    )


def _build_phase8_v6_conn(tmp_path: Path):
    """Applies the exact v1-v7/Phase 7B/7D/7E predecessor chain
    `RiskContextService._ensure_schema`'s own fresh path applies, stopping
    at v6 -- mirrors that production chain exactly so this fixture proves
    nothing about the connection setup itself, only the store's own v6 -> v7
    upgrade behavior."""
    conn = open_connection(tmp_path / "phase8-v6-lifecycle.sqlite3")
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    phase7d_schema.migrate_phase7d_schema(conn)
    phase7d_schema.migrate_phase7d_schema_v2(conn)
    phase7d_schema.migrate_phase7d_schema_v3(conn)
    phase7d_schema.migrate_phase7d_schema_v4(conn)
    phase7d_schema.migrate_phase7d_schema_v5(conn)
    phase7d_schema.migrate_phase7d_schema_v6(conn)
    phase7d_schema.migrate_phase7d_schema_v7(conn)
    phase7e_schema.migrate_phase7e_schema(conn)
    phase7e_schema.migrate_phase7e_schema_v2(conn)
    phase7e_schema.migrate_phase7e_schema_v3(conn)
    phase8_execution_schema.migrate_phase8_execution_schema(conn)
    phase8_execution_schema.migrate_phase8_execution_schema_v2(conn)
    phase8_execution_schema.migrate_phase8_execution_schema_v3(conn)
    phase8_execution_schema.migrate_phase8_execution_schema_v4(conn)
    phase8_execution_schema.migrate_phase8_execution_schema_v5(conn, config_dir=DEFAULT_CONFIG_DIR)
    phase8_execution_schema.migrate_phase8_execution_schema_v6(conn, config_dir=DEFAULT_CONFIG_DIR)
    conn.commit()
    return conn


def _build_phase8_v7_conn(tmp_path: Path):
    """Applies the exact v1-v7/Phase 7B/7D/7E predecessor chain
    `RiskContextService._ensure_schema`'s own fresh path applies, stopping
    at v7 -- mirrors that production chain exactly so this fixture proves
    nothing about the connection setup itself, only the store's own v7 -> v8
    upgrade behavior."""
    conn = _build_phase8_v6_conn(tmp_path)
    phase8_execution_schema.migrate_phase8_execution_schema_v7(conn, config_dir=DEFAULT_CONFIG_DIR)
    conn.commit()
    return conn


def _build_phase8_v8_conn(tmp_path: Path):
    """Applies the exact v1-v8/Phase 7B/7D/7E predecessor chain
    `RiskContextService._ensure_schema`'s own fresh path applies, stopping
    at v8 -- mirrors that production chain exactly so this fixture proves
    nothing about the connection setup itself, only the store's own v8 -> v9
    upgrade behavior."""
    conn = _build_phase8_v7_conn(tmp_path)
    phase8_execution_schema.migrate_phase8_execution_schema_v8(conn, config_dir=DEFAULT_CONFIG_DIR)
    conn.commit()
    return conn


def _build_phase8_v2_conn(tmp_path: Path):
    """A DB with only the Phase 8 v1/v2 predecessor chain applied -- never
    v3 or later -- so `ExecutionLifecycleStore.__init__`'s legacy branch
    (`_uses_v6_authority` False) is the one exercised."""
    conn = open_connection(tmp_path / "phase8-v2-legacy.sqlite3")
    init_schema(conn)
    conn.commit()
    migrate_phase7b_schema(conn)
    phase7d_schema.migrate_phase7d_schema(conn)
    phase7d_schema.migrate_phase7d_schema_v2(conn)
    phase7d_schema.migrate_phase7d_schema_v3(conn)
    phase7d_schema.migrate_phase7d_schema_v4(conn)
    phase7d_schema.migrate_phase7d_schema_v5(conn)
    phase7d_schema.migrate_phase7d_schema_v6(conn)
    phase7d_schema.migrate_phase7d_schema_v7(conn)
    phase7e_schema.migrate_phase7e_schema(conn)
    phase7e_schema.migrate_phase7e_schema_v2(conn)
    phase7e_schema.migrate_phase7e_schema_v3(conn)
    phase8_execution_schema.migrate_phase8_execution_schema(conn)
    phase8_execution_schema.migrate_phase8_execution_schema_v2(conn)
    conn.commit()
    return conn


def test_initializer_upgrades_exact_v6_db_to_v7(tmp_path):
    conn = _build_phase8_v6_conn(tmp_path)
    try:
        v7_row_before = conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V7,),
        ).fetchone()
        assert v7_row_before is None

        store = ExecutionLifecycleStore(conn)
        assert store._uses_v6_authority is True  # noqa: SLF001

        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V7,),
        ).fetchone()
        assert row is not None
        assert row["migration_checksum"] == phase8_execution_schema.MIGRATION_CHECKSUM_V7
        assert row[
            "schema_fingerprint"
        ] == phase8_execution_schema.compute_owned_schema_fingerprint_v7(conn)

        # Constructing a second store on the same already-v7 connection is
        # an idempotent NOOP, not a re-application.
        ExecutionLifecycleStore(conn)
        count = conn.execute(
            "SELECT COUNT(*) AS n FROM schema_migrations WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V7,),
        ).fetchone()["n"]
        assert count == 1
    finally:
        conn.close()


def test_ingestion_verifies_v7_schema_authority_before_linking(tmp_path):
    conn = _build_phase8_v6_conn(tmp_path)
    try:
        store = ExecutionLifecycleStore(conn)
        event_at = datetime.now(UTC)
        with pytest.raises(ExecutionLifecycleNotFoundError):
            store.ingest_execution_batch(
                fills=(),
                orders=(_unlinked_order(),),
                event_at=event_at,
                protection_expires_at=event_at + timedelta(hours=1),
            )
    finally:
        conn.close()


def test_ingestion_rejects_drifted_v7_schema_authority(tmp_path):
    """Once upgraded, ingestion must check v7's own authority, not stop at
    v6 -- a v7-only drift must surface as a schema-authority failure, never
    silently pass through to the ordinary `ExecutionLifecycleNotFoundError`
    ingestion would otherwise raise for this same unlinked order."""
    conn = _build_phase8_v6_conn(tmp_path)
    try:
        store = ExecutionLifecycleStore(conn)
        conn.execute(
            "UPDATE schema_migrations SET migration_checksum='tampered' "
            "WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V7,),
        )
        conn.commit()

        event_at = datetime.now(UTC)
        with pytest.raises(phase8_execution_schema.Phase8ExecutionSchemaDriftError):
            store.ingest_execution_batch(
                fills=(),
                orders=(_unlinked_order(),),
                event_at=event_at,
                protection_expires_at=event_at + timedelta(hours=1),
            )
    finally:
        conn.close()


def test_initializer_upgrades_exact_v7_db_to_v8(tmp_path):
    conn = _build_phase8_v7_conn(tmp_path)
    try:
        v8_row_before = conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V8,),
        ).fetchone()
        assert v8_row_before is None

        store = ExecutionLifecycleStore(conn)
        assert store._uses_v6_authority is True  # noqa: SLF001

        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V8,),
        ).fetchone()
        assert row is not None
        assert row["migration_checksum"] == phase8_execution_schema.MIGRATION_CHECKSUM_V8
        assert row[
            "schema_fingerprint"
        ] == phase8_execution_schema.compute_owned_schema_fingerprint_v8(conn)

        # Constructing a second store on the same already-v8 connection is
        # an idempotent NOOP, not a re-application.
        ExecutionLifecycleStore(conn)
        count = conn.execute(
            "SELECT COUNT(*) AS n FROM schema_migrations WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V8,),
        ).fetchone()["n"]
        assert count == 1
    finally:
        conn.close()


def test_ingestion_verifies_v8_schema_authority_before_linking(tmp_path):
    conn = _build_phase8_v7_conn(tmp_path)
    try:
        store = ExecutionLifecycleStore(conn)
        event_at = datetime.now(UTC)
        with pytest.raises(ExecutionLifecycleNotFoundError):
            store.ingest_execution_batch(
                fills=(),
                orders=(_unlinked_order(),),
                event_at=event_at,
                protection_expires_at=event_at + timedelta(hours=1),
            )
    finally:
        conn.close()


def test_ingestion_rejects_drifted_v8_schema_authority(tmp_path):
    """Once upgraded, ingestion must check v8's own authority, not stop at
    v7 -- a v8-only drift must surface as a schema-authority failure, never
    silently pass through to the ordinary `ExecutionLifecycleNotFoundError`
    ingestion would otherwise raise for this same unlinked order."""
    conn = _build_phase8_v7_conn(tmp_path)
    try:
        store = ExecutionLifecycleStore(conn)
        conn.execute(
            "UPDATE schema_migrations SET migration_checksum='tampered' "
            "WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V8,),
        )
        conn.commit()

        event_at = datetime.now(UTC)
        with pytest.raises(phase8_execution_schema.Phase8ExecutionSchemaDriftError):
            store.ingest_execution_batch(
                fills=(),
                orders=(_unlinked_order(),),
                event_at=event_at,
                protection_expires_at=event_at + timedelta(hours=1),
            )
    finally:
        conn.close()


def test_initializer_upgrades_exact_v8_db_to_v9(tmp_path):
    conn = _build_phase8_v8_conn(tmp_path)
    try:
        v9_row_before = conn.execute(
            "SELECT 1 FROM schema_migrations WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V9,),
        ).fetchone()
        assert v9_row_before is None

        store = ExecutionLifecycleStore(conn)
        assert store._uses_v6_authority is True  # noqa: SLF001

        row = conn.execute(
            "SELECT migration_checksum, schema_fingerprint FROM schema_migrations "
            "WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V9,),
        ).fetchone()
        assert row is not None
        assert row["migration_checksum"] == phase8_execution_schema.MIGRATION_CHECKSUM_V9
        assert row[
            "schema_fingerprint"
        ] == phase8_execution_schema.compute_owned_schema_fingerprint_v9(conn)

        # Constructing a second store on the same already-v9 connection is
        # an idempotent NOOP, not a re-application.
        ExecutionLifecycleStore(conn)
        count = conn.execute(
            "SELECT COUNT(*) AS n FROM schema_migrations WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V9,),
        ).fetchone()["n"]
        assert count == 1
    finally:
        conn.close()


def test_ingestion_verifies_v9_schema_authority_before_linking(tmp_path):
    conn = _build_phase8_v8_conn(tmp_path)
    try:
        store = ExecutionLifecycleStore(conn)
        event_at = datetime.now(UTC)
        with pytest.raises(ExecutionLifecycleNotFoundError):
            store.ingest_execution_batch(
                fills=(),
                orders=(_unlinked_order(),),
                event_at=event_at,
                protection_expires_at=event_at + timedelta(hours=1),
            )
    finally:
        conn.close()


def test_ingestion_rejects_drifted_v9_schema_authority(tmp_path):
    """Once upgraded, ingestion must check v9's own authority, not stop at
    v8 -- a v9-only drift must surface as a schema-authority failure, never
    silently pass through to the ordinary `ExecutionLifecycleNotFoundError`
    ingestion would otherwise raise for this same unlinked order."""
    conn = _build_phase8_v8_conn(tmp_path)
    try:
        store = ExecutionLifecycleStore(conn)
        conn.execute(
            "UPDATE schema_migrations SET migration_checksum='tampered' "
            "WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V9,),
        )
        conn.commit()

        event_at = datetime.now(UTC)
        with pytest.raises(phase8_execution_schema.Phase8ExecutionSchemaDriftError):
            store.ingest_execution_batch(
                fills=(),
                orders=(_unlinked_order(),),
                event_at=event_at,
                protection_expires_at=event_at + timedelta(hours=1),
            )
    finally:
        conn.close()


def test_ingestion_rejects_drifted_v8_predecessor_under_v9_authority(tmp_path):
    """Once v9 has applied, a tampered v8 predecessor ledger row must still
    surface as schema-authority drift via v9's own authority chain -- never
    masked by the superseded, v9-unaware `verify_v8_schema_authority`."""
    conn = _build_phase8_v8_conn(tmp_path)
    try:
        store = ExecutionLifecycleStore(conn)
        conn.execute(
            "UPDATE schema_migrations SET migration_checksum='tampered' "
            "WHERE migration_version=?",
            (phase8_execution_schema.MIGRATION_VERSION_V8,),
        )
        conn.commit()

        event_at = datetime.now(UTC)
        with pytest.raises(phase8_execution_schema.Phase8ExecutionSchemaDriftError):
            store.ingest_execution_batch(
                fills=(),
                orders=(_unlinked_order(),),
                event_at=event_at,
                protection_expires_at=event_at + timedelta(hours=1),
            )
    finally:
        conn.close()


def test_initializer_retains_legacy_v3_branch_for_pre_v6_db(tmp_path):
    """A DB that only ever reached Phase 8 v2 must still take the legacy
    `migrate_phase8_execution_schema_v3` branch exactly -- never v6/v7."""
    conn = _build_phase8_v2_conn(tmp_path)
    try:
        store = ExecutionLifecycleStore(conn)
        assert store._uses_v6_authority is False  # noqa: SLF001

        versions = {
            r["migration_version"]
            for r in conn.execute(
                "SELECT migration_version FROM schema_migrations "
                "WHERE migration_version LIKE 'phase_8_execution_v%'"
            ).fetchall()
        }
        assert versions == {
            phase8_execution_schema.MIGRATION_VERSION,
            phase8_execution_schema.MIGRATION_VERSION_V2,
            phase8_execution_schema.MIGRATION_VERSION_V3,
        }
    finally:
        conn.close()


def test_legacy_v3_ingestion_still_verifies_v3_authority_before_linking(tmp_path):
    conn = _build_phase8_v2_conn(tmp_path)
    try:
        store = ExecutionLifecycleStore(conn)
        event_at = datetime.now(UTC)
        with pytest.raises(ExecutionLifecycleNotFoundError):
            store.ingest_execution_batch(
                fills=(),
                orders=(_unlinked_order(),),
                event_at=event_at,
                protection_expires_at=event_at + timedelta(hours=1),
            )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Phase 9 v7 remediation: a genuinely admitted order's weighted-average fill
# price need not be exact at the symbol's price scale -- only each
# individual fill price must be. `ExecutionLifecycleStore` wrongly demanded
# `weighted % total == 0` before accepting the broker-reported
# `filled_avg_price`, which the authoritative reference implementation
# (`SimulatedExecutionHandler`'s own weighted-numerator technique in
# `backtest/execution.py`) never requires -- it floor-divides the exact
# weighted numerator by the exact cumulative quantity with no
# divisibility precondition. Two fills of 1 share @ $10.00 and 2 shares @
# $10.01 average to $10.00 + 2/3 cent (a repeating decimal, not exact at
# price_scale=2), which is exactly the shape candidate
# 2fd686c1bcfb24d21932dfacb9a241bbe8f57c136b01653bad388521d2468764 hit.
# ---------------------------------------------------------------------------


def _phase8_v6_admission_case(tmp_path: Path):
    """A real Phase 7B v5 admission case, migrated forward through Phase 8
    execution schema v6 -- mirrors `_build_phase8_v6_conn` above, but on a
    case whose `entry_reservations`/`orders` rows come from the real T1/claim
    admission path rather than being invented, so `ExecutionLifecycleStore`
    sees production-shaped reservation/order evidence."""
    case = phase7b_v5_admission_case(tmp_path)
    conn = open_connection(case.db_path)
    try:
        phase7d_schema.migrate_phase7d_schema(conn)
        phase7d_schema.migrate_phase7d_schema_v2(conn)
        phase7d_schema.migrate_phase7d_schema_v3(conn)
        phase7d_schema.migrate_phase7d_schema_v4(conn)
        phase7d_schema.migrate_phase7d_schema_v5(conn)
        phase7d_schema.migrate_phase7d_schema_v6(conn)
        phase7d_schema.migrate_phase7d_schema_v7(conn)
        phase7e_schema.migrate_phase7e_schema(conn)
        phase7e_schema.migrate_phase7e_schema_v2(conn)
        phase7e_schema.migrate_phase7e_schema_v3(conn)
        phase8_execution_schema.migrate_phase8_execution_schema(conn)
        phase8_execution_schema.migrate_phase8_execution_schema_v2(conn)
        phase8_execution_schema.migrate_phase8_execution_schema_v3(conn)
        phase8_execution_schema.migrate_phase8_execution_schema_v4(conn)
        phase8_execution_schema.migrate_phase8_execution_schema_v5(
            conn, config_dir=DEFAULT_CONFIG_DIR
        )
        phase8_execution_schema.migrate_phase8_execution_schema_v6(
            conn, config_dir=DEFAULT_CONFIG_DIR
        )
        conn.commit()
    finally:
        conn.close()
    return case


def _submitted_order_kwargs(order_row: sqlite3.Row) -> dict:
    return {
        "client_order_id": order_row["client_order_id"],
        "symbol": order_row["symbol"],
        "side": OrderSide(order_row["side"]),
        "quantity": order_row["quantity"],
        "order_type": OrderType(order_row["order_type"]),
        "time_in_force": TimeInForce(order_row["time_in_force"]),
        "limit_price": order_row["limit_price"],
        "stop_price": order_row["stop_price"],
        "broker_order_id": "brk-1",
    }


def _admit_and_submit(tmp_path: Path):
    """Real Phase 7B admission through to a durable `submitted` order,
    ready for multi-price fills. Returns (store, conn, order_row, identity,
    event_at_submitted) with `conn` left open for the caller."""
    case = _phase8_v6_admission_case(tmp_path)
    identity = case.admit(original_quantity=100_000_000, max_limit_price=1000)
    conn = open_connection(case.db_path)
    store = ExecutionLifecycleStore(conn)
    order_row = conn.execute(
        "SELECT * FROM orders WHERE client_order_id=?", (identity.parent_client_order_id,)
    ).fetchone()
    kwargs = _submitted_order_kwargs(order_row)
    event_at_submitted = datetime.now(UTC)
    store.ingest_execution_batch(
        fills=(),
        orders=(
            Order(
                **kwargs,
                status=OrderStatus.SUBMITTED,
                submitted_at=event_at_submitted,
                updated_at=event_at_submitted,
            ),
        ),
        event_at=event_at_submitted,
        protection_expires_at=event_at_submitted + timedelta(hours=1),
    )
    order_row = conn.execute(
        "SELECT * FROM orders WHERE client_order_id=?", (identity.parent_client_order_id,)
    ).fetchone()
    return store, conn, order_row, identity, event_at_submitted


def _inexact_average_fills(client_order_id: str, symbol: str, filled_at: datetime):
    """1 share @ $10.00 + 2 shares @ $10.01: an exact-at-price-scale fill
    price on each leg, but a weighted average of $10.00666... that is not
    itself exact at price_scale=2 -- floors to $10.00."""
    return (
        Fill(
            client_order_id=client_order_id,
            fill_id="fill-1",
            symbol=symbol,
            side=OrderSide.BUY,
            quantity=1.0,
            price=10.00,
            filled_at=filled_at,
        ),
        Fill(
            client_order_id=client_order_id,
            fill_id="fill-2",
            symbol=symbol,
            side=OrderSide.BUY,
            quantity=2.0,
            price=10.01,
            filled_at=filled_at,
        ),
    )


def test_multi_price_partial_fill_with_inexact_weighted_average_is_accepted(tmp_path):
    store, conn, order_row, identity, event_at_submitted = _admit_and_submit(tmp_path)
    try:
        kwargs = _submitted_order_kwargs(order_row)
        event_at = event_at_submitted + timedelta(minutes=1)
        fill1, fill2 = _inexact_average_fills(
            identity.parent_client_order_id, order_row["symbol"], event_at
        )

        receipt = store.ingest_execution_batch(
            fills=(fill1, fill2),
            orders=(
                Order(
                    **kwargs,
                    status=OrderStatus.PARTIALLY_FILLED,
                    filled_quantity=3.0,
                    filled_avg_price=10.00,
                    submitted_at=event_at_submitted,
                    updated_at=event_at,
                ),
            ),
            event_at=event_at,
            protection_expires_at=event_at + timedelta(hours=1),
        )

        assert set(receipt.accepted_fill_ids) == {"fill-1", "fill-2"}
        updated = conn.execute(
            "SELECT filled_quantity, filled_avg_price, status FROM orders WHERE client_order_id=?",
            (identity.parent_client_order_id,),
        ).fetchone()
        assert updated["status"] == "partially_filled"
        assert Decimal(str(updated["filled_avg_price"])) == Decimal("10.00")

        # Idempotent replay of the identical batch must also not resurrect
        # the exactness bug via `_validate_replay_sources`'s own copy of the
        # same weighted-average check.
        replay = store.ingest_execution_batch(
            fills=(fill1, fill2),
            orders=(
                Order(
                    **kwargs,
                    status=OrderStatus.PARTIALLY_FILLED,
                    filled_quantity=3.0,
                    filled_avg_price=10.00,
                    submitted_at=event_at_submitted,
                    updated_at=event_at,
                ),
            ),
            event_at=event_at,
            protection_expires_at=event_at + timedelta(hours=1),
        )
        assert replay.is_replay is True
        assert set(replay.accepted_fill_ids) == {"fill-1", "fill-2"}
    finally:
        conn.close()


def test_multi_price_partial_fill_still_rejects_a_wrong_reported_average(tmp_path):
    """The exactness precondition was the bug -- the equality check against
    the broker-reported `filled_avg_price` (the actual tamper/fail-closed
    guard) must still fire when that reported average disagrees with the
    true floored weighted average."""
    store, conn, order_row, identity, event_at_submitted = _admit_and_submit(tmp_path)
    try:
        kwargs = _submitted_order_kwargs(order_row)
        event_at = event_at_submitted + timedelta(minutes=1)
        fill1, fill2 = _inexact_average_fills(
            identity.parent_client_order_id, order_row["symbol"], event_at
        )

        with pytest.raises(ExecutionLifecycleEvidenceError, match="weighted average disagrees"):
            store.ingest_execution_batch(
                fills=(fill1, fill2),
                orders=(
                    Order(
                        **kwargs,
                        status=OrderStatus.PARTIALLY_FILLED,
                        filled_quantity=3.0,
                        filled_avg_price=10.01,
                        submitted_at=event_at_submitted,
                        updated_at=event_at,
                    ),
                ),
                event_at=event_at,
                protection_expires_at=event_at + timedelta(hours=1),
            )
    finally:
        conn.close()


def test_find_unique_application_receipt_proves_genuine_fill_and_chronology_bound(tmp_path):
    """The one non-mutating, global read/verification entry point
    (independent re-review remediation, requirement 4): a genuinely
    unique, newly-applied fill is found and its canonical content
    reproduces; the identical fill is rejected the instant the caller's
    own chronology bound excludes the real batch `event_at` on either
    side -- never silently re-searched for a more convenient match."""
    store, conn, order_row, identity, event_at_submitted = _admit_and_submit(tmp_path)
    try:
        kwargs = _submitted_order_kwargs(order_row)
        event_at = event_at_submitted + timedelta(minutes=1)
        partial_quantity = order_row["quantity"] / 2
        fill = Fill(
            client_order_id=identity.parent_client_order_id,
            fill_id="fill-unique-1",
            symbol=order_row["symbol"],
            side=OrderSide.BUY,
            quantity=partial_quantity,
            price=10.00,
            filled_at=event_at,
        )
        receipt = store.ingest_execution_batch(
            fills=(fill,),
            orders=(
                Order(
                    **kwargs,
                    status=OrderStatus.PARTIALLY_FILLED,
                    filled_quantity=partial_quantity,
                    filled_avg_price=10.00,
                    submitted_at=event_at_submitted,
                    updated_at=event_at,
                ),
            ),
            event_at=event_at,
            protection_expires_at=event_at + timedelta(hours=1),
        )
        assert "fill-unique-1" in receipt.newly_applied_fill_ids

        found = find_unique_application_receipt(
            conn,
            order_id=identity.parent_client_order_id,
            fill_id="fill-unique-1",
            not_before=event_at,
            not_after=event_at + timedelta(hours=1),
        )
        assert found is not None
        assert found.batch_id == receipt.batch_id
        assert found.is_replay is False

        # Chronology bound violated on either side must fail closed even
        # though the fill is otherwise a genuine, unique, newly-applied
        # receipt -- never merely inferred as "close enough".
        assert (
            find_unique_application_receipt(
                conn,
                order_id=identity.parent_client_order_id,
                fill_id="fill-unique-1",
                not_before=event_at,
                not_after=event_at - timedelta(seconds=1),
            )
            is None
        )
        assert (
            find_unique_application_receipt(
                conn,
                order_id=identity.parent_client_order_id,
                fill_id="fill-unique-1",
                not_before=event_at + timedelta(seconds=1),
                not_after=event_at + timedelta(hours=1),
            )
            is None
        )
        # A wrong fill_id/order_id pairing must never coincidentally match.
        assert (
            find_unique_application_receipt(
                conn,
                order_id=identity.parent_client_order_id,
                fill_id="fill-does-not-exist",
                not_before=event_at,
                not_after=event_at + timedelta(hours=1),
            )
            is None
        )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Producer/consumer boundary: `test_multi_price_partial_fill_with_inexact_
# weighted_average_is_accepted` above proves the *store's* own floor check is
# correct, but it hand-supplies an already-price_scale-floored
# `filled_avg_price` (10.00). The real producer, `SimulatedExecutionHandler`
# (`backtest/execution.py`'s own weighted-numerator technique), floors
# `Order.filled_avg_price` to `MAX_SUPPORTED_SCALE` (8), never to this
# symbol's own (coarser) `price_scale` -- so a genuine multi-price partial
# fill's `filled_avg_price` can carry more than `price_scale` fractional
# digits (e.g. 10.006 for 40 sh @ $10.00 + 60 sh @ $10.01) and `_scaled`
# rejects it outright as "not exact at scale 2", before the floor-equality
# comparison this file already covers is ever reached.
# ---------------------------------------------------------------------------


def _zero_cost_model() -> CompositeCostModel:
    return CompositeCostModel(
        cost_models=(),
        commission_schedule=CommissionSchedule(
            per_order=Decimal("0"), per_unit=Decimal("0"), minimum=Decimal("0")
        ),
    )


def test_real_handlers_multi_price_partial_fill_is_accepted_by_the_store(tmp_path):
    case = _phase8_v6_admission_case(tmp_path)
    # A generous max_limit_price (double the fill prices this test drives)
    # keeps both partial fills' reference prices strictly below the real
    # admitted order's own LIMIT price -- exercising the multi-price average
    # itself, not the separate price-improvement cap `_plan_fill_one` also
    # enforces (`backtest/execution.py` Task 9 remediation).
    identity = case.admit(original_quantity=100_000_000, max_limit_price=2000)
    conn = open_connection(case.db_path)
    try:
        store = ExecutionLifecycleStore(conn)
        order_row = conn.execute(
            "SELECT * FROM orders WHERE client_order_id=?", (identity.parent_client_order_id,)
        ).fetchone()
        symbol = order_row["symbol"]
        quantity = order_row["quantity"]

        ledger = PortfolioLedger(BacktestConfig(starting_cash=Decimal("1000000")))
        handler = SimulatedExecutionHandler(
            ledger,
            _zero_cost_model(),
            lambda client_order_id: identity.strategy_id,
            {symbol: 6},
            {symbol: 2},
        )
        timeframe = Timeframe(amount=1, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR)
        source_bar_end = datetime(2026, 8, 5, 14, 30, tzinfo=UTC)
        submitted_order = handler.submit(
            AdmittedOrderInstruction(
                instruction_id=identity.parent_client_order_id,
                parent_instruction_id=None,
                strategy_id=identity.strategy_id,
                symbol=symbol,
                side=OrderSide.BUY,
                order_type=OrderType(order_row["order_type"]),
                time_in_force=TimeInForce(order_row["time_in_force"]),
                quantity=quantity,
                limit_price=order_row["limit_price"],
                stop_price=None,
                source_bar_end=source_bar_end,
            )
        )

        submit_receipt = store.ingest_execution_batch(
            fills=(),
            orders=(submitted_order,),
            event_at=source_bar_end,
            protection_expires_at=source_bar_end + timedelta(hours=1),
        )
        assert submit_receipt.accepted_order_ids == (identity.parent_client_order_id,)

        bar1_start = source_bar_end
        bar1_end = bar1_start + timedelta(minutes=1)
        handler.on_bar(
            Bar(
                symbol=symbol,
                timeframe=timeframe,
                start=bar1_start,
                end=bar1_end,
                open=10.00,
                high=10.00,
                low=10.00,
                close=10.00,
                volume=40.0,
            )
        )
        bar2_start = bar1_end
        bar2_end = bar2_start + timedelta(minutes=1)
        # 30 (of the remaining 60) shares only -- leaves the order genuinely
        # PARTIALLY_FILLED at 70/100, so this regression exercises only the
        # `filled_avg_price` scale boundary under test, never the separate
        # entry-fully-filled OTO protective-stop materialization path (out
        # of this remediation's scope).
        handler.on_bar(
            Bar(
                symbol=symbol,
                timeframe=timeframe,
                start=bar2_start,
                end=bar2_end,
                open=10.01,
                high=10.01,
                low=10.01,
                close=10.01,
                volume=30.0,
            )
        )

        real_order = handler.get_order(identity.parent_client_order_id)
        assert real_order.status == OrderStatus.PARTIALLY_FILLED
        assert real_order.filled_quantity == pytest.approx(70.0)
        real_fills = tuple(result.fill for result in handler.execution_results)
        assert len(real_fills) == 2

        receipt = store.ingest_execution_batch(
            fills=real_fills,
            orders=(real_order,),
            event_at=bar2_end,
            protection_expires_at=bar2_end + timedelta(hours=1),
        )

        assert set(receipt.accepted_fill_ids) == {fill.fill_id for fill in real_fills}
        updated = conn.execute(
            "SELECT filled_quantity, filled_avg_price, status FROM orders WHERE client_order_id=?",
            (identity.parent_client_order_id,),
        ).fetchone()
        assert updated["status"] == "partially_filled"
        assert Decimal(str(updated["filled_avg_price"])) == Decimal("10.00")
    finally:
        conn.close()
