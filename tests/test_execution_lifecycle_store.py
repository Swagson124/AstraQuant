"""Public contract and architecture guards for atomic lifecycle ingestion."""

from __future__ import annotations

import ast
import inspect
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.core.config import DEFAULT_CONFIG_DIR
from tradebot.core.models import Order, OrderSide, OrderStatus, OrderType, TimeInForce
from tradebot.core.sqlite_util import open_connection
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
from tradebot.execution.admission.execution_lifecycle_store import ExecutionLifecycleStore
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
