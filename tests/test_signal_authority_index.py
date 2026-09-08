"""Isolated, direct tests for `execution.admission.signal_authority_index`.

Each hostile test opens a freshly, fully migrated database, disables FK
enforcement on its own private connection (this module tests whether the
*reader* correctly detects a row's presence by identity -- never whether the
*writer* API can produce that row; Finding 2 explicitly requires detecting
corrupt/orphaned rows a real writer could never leave behind), inserts
exactly one row satisfying that table's own CHECK constraints at a fresh
candidate's deterministic identity, and asserts `build_zero_downstream_
authority_index` marks that candidate as no longer broker-inert. A shared
positive control (`test_clean_candidate_is_broker_inert`) proves an
untouched candidate stays inert, so every hostile test is a real transition,
not a vacuously-true assertion.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config
from tradebot.core.identity import (
    build_admission_verdict_id,
    build_control_liquidation_hold_id,
    build_entry_reservation_id,
    build_expected_child_spec_id,
    build_expected_client_order_id_for_safety_authorization,
    build_oto_close_reservation_id,
    build_oto_position_episode_id,
    build_oto_protective_stop_id,
    build_safety_authorization_id,
    build_trigger_key_for_protective_stop_breach,
    build_trigger_key_for_signal,
)
from tradebot.core.models import OrderSide, SignalAction
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission import phase7b_schema, phase7d_schema, signal_authority_index
from tradebot.execution.admission import phase7e_admission_verdict_schema as p7e
from tradebot.execution.admission import phase8_execution_schema as p8
from tradebot.execution.admission import schema as s
from tradebot.execution.admission.phase8_execution_schema import (
    register_phase8_execution_sql_functions,
)
from tradebot.execution.admission.risk_context_service import (
    GuardFinding,
    _build_canonical_verdict_content,
)
from tradebot.execution.admission.signal_authority_index import (
    QueryCounter,
    SignalIdentity,
    TerminalPolicyRejectedEnterIntegrityError,
    _exact_epoch_microseconds,
    _sql_variable_limit,
    authenticate_terminal_policy_rejected_enter,
    authenticate_terminal_policy_rejected_enter_batch,
    both_legs_share_current_policy_identity,
    build_zero_downstream_authority_index,
    current_authoritative_policy_hash,
    fetch_unique_entry_reservation_for_trigger,
)
from tradebot.execution.idempotency import build_canonical_identity, generate_client_order_id
from tradebot.risk.policy_authority import (
    POLICY_CONTENT_SCHEMA_VERSION_V1,
    POLICY_CONTENT_SCHEMA_VERSION_V2,
    SUPPORTED_RISK_EVALUATOR_VERSION,
    build_canonical_policy,
)

_STRATEGY_ID = "spy_mean_reversion"
_SYMBOL = "SPY"
_BASE_TIME = datetime(2024, 1, 2, 15, 0, tzinfo=UTC)


def _migrated_connection(
    tmp_path: Path, *, config_dir: Path = DEFAULT_CONFIG_DIR
) -> sqlite3.Connection:
    """The full, real Phase 7B/7D/7E/8 migration chain applied to a fresh
    database -- the identical chain `RiskContextService._ensure_schema`
    applies -- then FK enforcement is turned off on this private connection
    (see module docstring: hostile fixtures below intentionally construct
    rows a real writer could never produce, to prove the *reader* still
    attributes them correctly)."""
    conn = open_connection(tmp_path / "authority_index.sqlite3")
    s.init_schema(conn)
    phase7b_schema.migrate_phase7b_schema(conn)
    phase7d_schema.migrate_phase7d_schema(conn)
    phase7d_schema.migrate_phase7d_schema_v2(conn)
    phase7d_schema.migrate_phase7d_schema_v3(conn)
    phase7d_schema.migrate_phase7d_schema_v4(conn)
    phase7d_schema.migrate_phase7d_schema_v5(conn)
    phase7d_schema.migrate_phase7d_schema_v6(conn)
    phase7d_schema.migrate_phase7d_schema_v7(conn)
    p7e.migrate_phase7e_schema(conn)
    p7e.migrate_phase7e_schema_v2(conn)
    p7e.migrate_phase7e_schema_v3(conn)
    p8.migrate_phase8_execution_schema(conn)
    p8.migrate_phase8_execution_schema_v2(conn)
    p8.migrate_phase8_execution_schema_v3(conn)
    p8.migrate_phase8_execution_schema_v4(conn)
    p8.migrate_phase8_execution_schema_v5(conn, config_dir=config_dir)
    p8.migrate_phase8_execution_schema_v6(conn, config_dir=config_dir)
    p8.migrate_phase8_execution_schema_v7(conn, config_dir=config_dir)
    p8.migrate_phase8_execution_schema_v8(conn, config_dir=config_dir)
    p8.migrate_phase8_execution_schema_v9(conn, config_dir=config_dir)
    register_phase8_execution_sql_functions(conn, config_dir=config_dir)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.commit()
    return conn


@contextmanager
def _bypass_triggers(conn: sqlite3.Connection, trigger_names: tuple[str, ...]):
    """Drops exactly the named insert-shape triggers, yields for the caller
    to construct a row the production write API's own relational-shape
    enforcement would otherwise reject, then reinstalls each trigger from
    its own captured `sqlite_master` source. These hostile fixtures deliberately
    construct rows no sanctioned write API can produce (Finding 2: proving
    the *reader* still attributes a corrupt/orphaned row by identity), never
    a weakening of the schema's own write-time authority."""
    originals: dict[str, str] = {}
    for name in trigger_names:
        row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?", (name,)
        ).fetchone()
        assert row is not None, f"expected trigger {name!r} to exist"
        originals[name] = row["sql"]
        conn.execute(f"DROP TRIGGER {name}")
    try:
        yield
    finally:
        for name, sql in originals.items():
            conn.execute(sql)


def _fresh_identity(n: int, *, side: OrderSide = OrderSide.BUY) -> SignalIdentity:
    decision_time = _BASE_TIME + timedelta(minutes=n)
    trigger_key = f"trg-authority-index-fixture-{n:05d}"
    return SignalIdentity(
        trigger_key=trigger_key,
        side=side,
        strategy_id=_STRATEGY_ID,
        symbol=_SYMBOL,
        decision_time=decision_time,
    )


def _insert_trigger(conn: sqlite3.Connection, trigger_key: str) -> None:
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
        "control_epoch_id, liquidation_batch_id, created_at) "
        "VALUES (?, ?, 'strategy_signal', NULL, NULL, NULL, ?)",
        (f"trg-id-{trigger_key}", trigger_key, _BASE_TIME.isoformat()),
    )


def _fake_hash(seed: str) -> str:
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()


def _epoch_us(dt: datetime) -> int:
    return int(dt.timestamp() * 1_000_000)


def _index_for(
    conn: sqlite3.Connection,
    identities: list[SignalIdentity],
    *,
    config_dir: Path = DEFAULT_CONFIG_DIR,
    query_counter: QueryCounter | None = None,
):
    return build_zero_downstream_authority_index(
        conn, identities=identities, config_dir=config_dir, query_counter=query_counter
    )


def _insert_hostile_close_reservation(conn: sqlite3.Connection, trigger_key: str) -> None:
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
            "created_at, expires_at) "
            "VALUES ('cr-hostile', ?, 'pe-hostile-unrelated', 'strategy_exit', ?, ?, 0, 2, 100, "
            "100, 100, 'RESERVED', ?, ?)",
            (trigger_key, _STRATEGY_ID, _SYMBOL, _BASE_TIME.isoformat(), _BASE_TIME.isoformat()),
        )


def _insert_hostile_trigger_integrity_hold(conn: sqlite3.Connection, trigger_key: str) -> None:
    with _bypass_triggers(conn, ("trg_hold_insert_shape",)):
        conn.execute(
            "INSERT INTO trigger_integrity_holds (hold_id, hold_type, trigger_key, "
            "observing_attempt_id, observed_terminal_evaluation_id, reason, detail_json, "
            "created_at, state) "
            "VALUES ('hold-hostile', 'CONTROL_LIQUIDATION_MANDATE', ?, NULL, NULL, "
            "'control_epoch_mandated_liquidation', '{}', ?, 'ACTIVE')",
            (trigger_key, _epoch_us(_BASE_TIME)),
        )


def _insert_hostile_risk_evaluation_attempt(conn: sqlite3.Connection, trigger_key: str) -> None:
    with _bypass_triggers(conn, ("trg_attempt_insert_shape",)):
        conn.execute(
            "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, "
            "ownership_token, state, acquisition_result, claimed_at, lease_expires_at, "
            "finalized_at, outcome, failure_reason, counts_toward_evidence_limit, "
            "observed_terminal_evaluation_id, provenance_verified, finalization_detail_json) "
            "VALUES ('attempt-hostile', ?, 1, 'own-hostile', 'CLAIMED', NULL, ?, ?, NULL, "
            "NULL, NULL, 0, NULL, NULL, NULL)",
            (trigger_key, _epoch_us(_BASE_TIME), _epoch_us(_BASE_TIME + timedelta(minutes=5))),
        )


def _insert_hostile_liquidation_batch_member(conn: sqlite3.Connection, trigger_key: str) -> None:
    conn.execute(
        "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at) "
        "VALUES ('ce-hostile', 'kill_switch', ?)",
        (_BASE_TIME.isoformat(),),
    )
    conn.execute(
        "INSERT INTO liquidation_batches (liquidation_batch_id, control_epoch_id, created_at, "
        "state) VALUES ('lb-hostile', 'ce-hostile', ?, 'OPEN')",
        (_BASE_TIME.isoformat(),),
    )
    conn.execute(
        "INSERT INTO liquidation_batch_members "
        "(liquidation_batch_id, trigger_key, symbol, strategy_id) "
        "VALUES ('lb-hostile', ?, ?, ?)",
        (trigger_key, _SYMBOL, _STRATEGY_ID),
    )


def _insert_hostile_hold_safety_authorization(conn: sqlite3.Connection, trigger_key: str) -> None:
    with _bypass_triggers(
        conn,
        (
            "trg_safety_authorization_insert_shape",
            "trg_safety_authorization_creation_relationships",
        ),
    ):
        conn.execute(
            "INSERT INTO hold_safety_authorizations (safety_authorization_id, hold_id, "
            "trigger_key, position_episode_id, strategy_id, symbol, side, order_type, "
            "purpose, quantity_scale, quantity_increment_scaled, instrument_policy_hash, "
            "initial_unprotected_quantity, max_authorized_quantity, creation_evidence_json, "
            "creation_evidence_hash, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, authorized_at, expires_at, "
            "linked_close_reservation_id, consumed_close_reservation_id, "
            "consumed_client_order_id, consumed_at, expired_at, expiration_reason, state) "
            "VALUES ('sa-hostile', 'hold-sa-hostile', ?, 'pe-hostile-unrelated', ?, ?, 'sell', "
            "'stop', 'emergency_exit', 0, 1, ?, 100, 100, '{}', ?, 'tb-hostile-expected', "
            "'safety_authorization_v1', 1, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, 'AUTHORIZED')",
            (
                trigger_key,
                _STRATEGY_ID,
                _SYMBOL,
                _fake_hash("policy"),
                _fake_hash("evidence"),
                _epoch_us(_BASE_TIME),
                _epoch_us(_BASE_TIME + timedelta(minutes=5)),
            ),
        )


def test_clean_candidate_is_broker_inert(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is True


@pytest.mark.parametrize(
    ("table", "insert_sql_fn"),
    [
        (
            "risk_decisions",
            lambda conn, tk: conn.execute(
                "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, updated_at) "
                "VALUES (?, 'FINAL_POLICY_REJECTED', 'eval-hostile', ?)",
                (tk, _BASE_TIME.isoformat()),
            ),
        ),
        (
            "risk_decision_evaluation_log",
            lambda conn, tk: conn.execute(
                "INSERT INTO risk_decision_evaluation_log "
                "(evaluation_id, trigger_key, outcome, detail_json, evaluated_at) "
                "VALUES ('eval-hostile-log', ?, 'FINAL_POLICY_REJECTED', '{}', ?)",
                (tk, _BASE_TIME.isoformat()),
            ),
        ),
        (
            "execution_plans",
            lambda conn, tk: conn.execute(
                "INSERT INTO execution_plans (plan_id, trigger_key, created_at, state) "
                "VALUES ('plan-hostile', ?, ?, 'ACTIVE')",
                (tk, _BASE_TIME.isoformat()),
            ),
        ),
        (
            "entry_reservations",
            lambda conn, tk: conn.execute(
                "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
                "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
                "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
                "state, created_at, expires_at) "
                "VALUES ('er-hostile', ?, ?, ?, 0, 2, 2, 100, 100, 10000, 1000000, 10000, "
                "'RESERVED', ?, ?)",
                (tk, _STRATEGY_ID, _SYMBOL, _BASE_TIME.isoformat(), _BASE_TIME.isoformat()),
            ),
        ),
        ("close_reservations", lambda conn, tk: _insert_hostile_close_reservation(conn, tk)),
        (
            "trigger_integrity_holds",
            lambda conn, tk: _insert_hostile_trigger_integrity_hold(conn, tk),
        ),
        (
            "risk_evaluation_attempts",
            lambda conn, tk: _insert_hostile_risk_evaluation_attempt(conn, tk),
        ),
        (
            "liquidation_batch_members",
            lambda conn, tk: _insert_hostile_liquidation_batch_member(conn, tk),
        ),
        (
            "hold_safety_authorizations",
            lambda conn, tk: _insert_hostile_hold_safety_authorization(conn, tk),
        ),
    ],
)
def test_trigger_key_table_marks_authority(tmp_path: Path, table: str, insert_sql_fn):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    insert_sql_fn(conn, identity.trigger_key)
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False, table


def test_risk_evaluation_evidence_join_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    with _bypass_triggers(conn, ("trg_attempt_insert_shape",)):
        conn.execute(
            "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, "
            "ownership_token, state, acquisition_result, claimed_at, lease_expires_at, "
            "finalized_at, outcome, failure_reason, counts_toward_evidence_limit, "
            "observed_terminal_evaluation_id, provenance_verified, finalization_detail_json) "
            "VALUES ('attempt-evidence', ?, 1, 'own-evidence', 'EXTERNAL_EVIDENCE_COMPLETE', "
            "'SUCCESS', ?, ?, NULL, NULL, NULL, 1, NULL, NULL, NULL)",
            (
                identity.trigger_key,
                _epoch_us(_BASE_TIME),
                _epoch_us(_BASE_TIME + timedelta(minutes=5)),
            ),
        )
    conn.execute(
        "INSERT INTO risk_evaluation_evidence (attempt_id, evidence_schema_version, "
        "acquisition_result, broker_evidence_json, market_context_json, "
        "nested_order_evidence_json, protection_request_plan_json, "
        "protection_request_plan_hash, error_detail_json, retrieval_started_at, "
        "retrieval_completed_at, external_evidence_hash, policy_hash, evidence_completed_at) "
        "VALUES ('attempt-evidence', 1, 'SUCCESS', '{}', '{}', '{}', '{}', ?, NULL, ?, ?, ?, ?, ?)",
        (
            _fake_hash("plan"),
            _epoch_us(_BASE_TIME),
            _epoch_us(_BASE_TIME + timedelta(minutes=1)),
            _fake_hash("external"),
            _fake_hash("policy"),
            _epoch_us(_BASE_TIME + timedelta(minutes=1)),
        ),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_safety_consumption_evidence_join_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    hold_id = build_control_liquidation_hold_id(identity.trigger_key)
    safety_authorization_id = build_safety_authorization_id(hold_id)
    bypass = _bypass_triggers(
        conn,
        (
            "trg_safety_authorization_insert_shape",
            "trg_safety_authorization_creation_relationships",
        ),
    )
    bypass.__enter__()
    conn.execute(
        "INSERT INTO hold_safety_authorizations (safety_authorization_id, hold_id, "
        "trigger_key, position_episode_id, strategy_id, symbol, side, order_type, "
        "purpose, quantity_scale, quantity_increment_scaled, instrument_policy_hash, "
        "initial_unprotected_quantity, max_authorized_quantity, creation_evidence_json, "
        "creation_evidence_hash, expected_client_order_id, client_order_id_scheme, "
        "client_order_id_scheme_version, authorized_at, expires_at, "
        "linked_close_reservation_id, consumed_close_reservation_id, "
        "consumed_client_order_id, consumed_at, expired_at, expiration_reason, state) "
        "VALUES (?, ?, ?, 'pe-hostile-unrelated', ?, ?, 'sell', 'stop', 'emergency_exit', 0, 1, "
        "?, 100, 100, '{}', ?, 'tb-hostile-expected-2', 'safety_authorization_v1', 1, ?, ?, NULL, "
        "NULL, NULL, NULL, NULL, NULL, 'AUTHORIZED')",
        (
            safety_authorization_id,
            hold_id,
            identity.trigger_key,
            _STRATEGY_ID,
            _SYMBOL,
            _fake_hash("policy2"),
            _fake_hash("evidence2"),
            _epoch_us(_BASE_TIME),
            _epoch_us(_BASE_TIME + timedelta(minutes=5)),
        ),
    )
    bypass.__exit__(None, None, None)
    with _bypass_triggers(
        conn,
        (
            "trg_safety_consumption_evidence_insert_shape",
            "trg_safety_consumption_evidence_relational_compatibility",
            "trg_safety_consumption_evidence_reciprocal_consumption",
        ),
    ):
        conn.execute(
            "INSERT INTO safety_consumption_evidence (consumption_evidence_id, "
            "safety_authorization_id, linked_close_reservation_id, attempt_number, "
            "account_snapshot_identity, exposure_ledger_snapshot_identity, "
            "current_open_long_quantity, competing_obligations_json, protective_coverage_json, "
            "cancellation_ambiguity_json, instrument_policy_hash, authorization_maximum, "
            "computed_safely_closable_quantity, final_quantized_quantity, quantity_scale, "
            "quantity_increment_scaled, computed_at, valid_until_at, canonical_evidence_json, "
            "canonical_evidence_hash, verifier_version, verifier_status, "
            "consumed_by_close_reservation_id, consumed_at) "
            "VALUES ('sce-hostile', ?, 'cr-sce-unrelated', 1, ?, ?, 100, '{}', '{}', '{}', ?, "
            "100, 100, 100, 0, 1, ?, ?, '{}', ?, 1, 'VERIFIED', NULL, NULL)",
            (
                safety_authorization_id,
                _fake_hash("account"),
                _fake_hash("exposure"),
                _fake_hash("policy2"),
                _epoch_us(_BASE_TIME),
                _epoch_us(_BASE_TIME + timedelta(minutes=10)),
                _fake_hash("canonical"),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_orders_canonical_identity_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    canonical_identity = build_canonical_identity(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    _insert_minimal_order(
        conn, client_order_id="co-hostile-canonical", canonical_identity=canonical_identity
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_orders_client_order_id_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    _insert_minimal_order(conn, client_order_id=client_order_id, canonical_identity="ci-unrelated")
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_fills_orphan_marks_authority(tmp_path: Path):
    """P1 remediation (Finding 2): a `fills` row at a candidate's own
    deterministic `client_order_id` marks authority even when the parent
    `orders` row itself does not exist (a genuinely orphaned fill)."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    conn.execute(
        "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
        "VALUES ('fill-orphan', ?, ?, 'buy', 100, 10000, ?)",
        (client_order_id, _SYMBOL, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_protective_stop_orphan_parent_link_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    _insert_minimal_protective_stop(
        conn,
        protective_stop_id="ps-orphan-parent",
        parent_entry_reservation_id=entry_reservation_id,
        position_episode_id="pe-unrelated",
        close_reservation_id="cr-unrelated",
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_protective_stop_self_id_marks_authority(tmp_path: Path):
    """P1 remediation (Finding 2): a `protective_stops` row is also
    attributed by its own deterministic self-identity (`protective_stop_id
    = build_oto_protective_stop_id(expected_child_spec_id)`), never only via
    its `parent_entry_reservation_id` FK column -- a corrupted parent link
    must never hide it."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    expected_child_spec_id = build_expected_child_spec_id(client_order_id, "stop_child")
    protective_stop_id = build_oto_protective_stop_id(expected_child_spec_id)
    _insert_minimal_protective_stop(
        conn,
        protective_stop_id=protective_stop_id,
        parent_entry_reservation_id="er-unrelated",
        position_episode_id="pe-unrelated",
        close_reservation_id="cr-unrelated",
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_close_reservation_self_id_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    expected_child_spec_id = build_expected_child_spec_id(client_order_id, "stop_child")
    close_reservation_id = build_oto_close_reservation_id(expected_child_spec_id)
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
        "control_epoch_id, liquidation_batch_id, created_at) "
        "VALUES ('trg-id-unrelated-close', 'trg-unrelated-close', 'strategy_signal', NULL, "
        "NULL, NULL, ?)",
        (_BASE_TIME.isoformat(),),
    )
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
            "created_at, expires_at) "
            "VALUES (?, 'trg-unrelated-close', 'pe-unrelated', 'protective_stop', ?, ?, 0, 2, "
            "100, 100, 100, 'RESERVED', ?, ?)",
            (
                close_reservation_id,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_position_episode_self_id_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    oto_position_episode_id = build_oto_position_episode_id(client_order_id)
    with _bypass_triggers(
        conn,
        (
            "trg_position_episode_opening_evidence_insert_validation",
            "trg_position_episode_opening_links_entry_reservation",
        ),
    ):
        conn.execute(
            "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, "
            "opened_at, closed_at, state, max_attributed_quantity_reached, quantity_scale, "
            "actual_avg_entry_price, price_scale, opening_entry_reservation_id, "
            "opening_fill_id) "
            "VALUES (?, ?, ?, ?, NULL, 'OPEN', 100, 0, 10000, 2, 'er-unrelated', NULL)",
            (oto_position_episode_id, _SYMBOL, _STRATEGY_ID, _BASE_TIME.isoformat()),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_admission_verdict_self_id_marks_authority(tmp_path: Path):
    """P1 remediation (Finding 2): `admission_verdicts` is also attributed
    by its own deterministic `verdict_id = build_admission_verdict_id(
    trigger_key)`, never only the row's own (corruptible) `trigger_key`
    column."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    verdict_id = build_admission_verdict_id(identity.trigger_key)
    conn.execute(
        "INSERT INTO admission_verdicts (verdict_id, trigger_key, attempt_id, policy_hash, "
        "policy_schema_version, evaluator_version, account_snapshot_identity, "
        "exposure_ledger_snapshot_identity, market_context_bar_identity, candidate_symbol, "
        "candidate_quantity_scaled, candidate_notional_scaled, candidate_risk_amount_scaled, "
        "quantity_scale, price_scale, money_scale, guard_findings_json, outcome, "
        "rejection_reason, entry_reservation_id, contingent_authorization_id, "
        "control_epoch_id, liquidation_batch_id, canonical_json, verdict_hash, evaluated_at) "
        "VALUES (?, 'trg-unrelated-verdict', 'attempt-unrelated', ?, 2, 1, ?, ?, ?, ?, 100, "
        "10000, 1000, 0, 2, 2, '[]', 'REJECTED', 'hostile fixture', NULL, NULL, NULL, NULL, "
        "'{}', ?, ?)",
        (
            verdict_id,
            _fake_hash("policy3"),
            _fake_hash("account3"),
            _fake_hash("exposure3"),
            _fake_hash("bar3"),
            _SYMBOL,
            _fake_hash("verdict3"),
            _BASE_TIME.isoformat(),
        ),
    )
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
        "control_epoch_id, liquidation_batch_id, created_at) "
        "VALUES ('trg-id-unrelated-verdict', 'trg-unrelated-verdict', 'strategy_signal', NULL, "
        "NULL, NULL, ?)",
        (_BASE_TIME.isoformat(),),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_cancellation_intent_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    conn.execute(
        "INSERT INTO cancellation_intents (cancellation_intent_id, target_client_order_id, "
        "step_id, state, requested_at, broker_ack_at, resolved_at, resolution_evidence_json, "
        "resolved_by) "
        "VALUES ('ci-hostile', ?, NULL, 'REQUESTED', ?, NULL, NULL, NULL, NULL)",
        (client_order_id, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_migration_anomaly_archive_marks_authority(tmp_path: Path):
    """P1 remediation (Finding 2): a row that survives only as an archived,
    quarantined record of `entry_reservations`' own primary key (the real
    row itself gone) is still attributed by the schema's own recorded
    `(original_table, original_primary_key)` pair."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    captured_at_us = int(_BASE_TIME.timestamp() * 1_000_000)
    conn.execute(
        "INSERT INTO migration_anomaly_archive (archive_id, original_table, "
        "original_primary_key, original_row_json, migration_version, validator_version, "
        "anomaly_reason, transformation_applied, canonical_evidence_hash, captured_at) "
        "VALUES ('archive-hostile', 'entry_reservations', ?, '{}', 'phase_7b_v1', '1', "
        "'trigger_relationship_unresolvable', 'ARCHIVED_IDENTITY_UNRESOLVABLE', ?, ?)",
        (entry_reservation_id, _fake_hash("archive"), captured_at_us),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_integrity_hold_target_marks_authority(tmp_path: Path):
    """`target_table` is restricted to `entry_reservations`/
    `close_reservations`/`migration_anomaly_archive` (schema CHECK) -- this
    exercises `entry_reservations`, attributed via the candidate's own
    deterministic `entry_reservation_id`."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-hold")
    _insert_hostile_trigger_integrity_hold(conn, "trg-unrelated-hold")
    created_at_us = int(_BASE_TIME.timestamp() * 1_000_000)
    with _bypass_triggers(conn, ("trg_integrity_hold_target_insert_shape",)):
        conn.execute(
            "INSERT INTO integrity_hold_targets (target_id, hold_id, target_table, "
            "target_row_id, reason, detail_json, created_at, state, resolution_outcome, "
            "repair_verification_id, resolved_at, resolved_by, resolution_detail_json) "
            "VALUES ('target-hostile', 'hold-hostile', 'entry_reservations', ?, "
            "'no_corresponding_order', '{}', ?, 'ACTIVE', NULL, NULL, NULL, NULL, NULL)",
            (entry_reservation_id, created_at_us),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_integrity_hold_target_hold_id_marks_authority_with_missing_parent_hold_and_corrupted_target_row(  # noqa: E501
    tmp_path: Path,
):
    """Independent review, Finding 3: `integrity_hold_targets.hold_id` is a
    real, NOT NULL FK column naming this candidate's own deterministic
    `hold_id` (`build_control_liquidation_hold_id`) -- an independent
    alternate-owner column, never merely inferred through the row's own
    `target_table`/`target_row_id` archive attribution (which a corrupted
    `target_row_id` would hide entirely). No `trigger_integrity_holds` row
    exists at all for this `hold_id` (a genuinely missing parent hold --
    the FK is unenforced on this hostile connection) and `target_row_id`
    names no real reservation -- proving the row is still attributed by
    its own `hold_id` column alone, never inferred by joining to a
    possibly-missing parent or a possibly-corrupted target row."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    hold_id = build_control_liquidation_hold_id(identity.trigger_key)
    created_at_us = int(_BASE_TIME.timestamp() * 1_000_000)
    with _bypass_triggers(
        conn,
        (
            "trg_integrity_hold_target_insert_shape",
            "trg_hold_null_trigger_key_requires_archive_only_targets",
        ),
    ):
        conn.execute(
            "INSERT INTO integrity_hold_targets (target_id, hold_id, target_table, "
            "target_row_id, reason, detail_json, created_at, state, resolution_outcome, "
            "repair_verification_id, resolved_at, resolved_by, resolution_detail_json) "
            "VALUES ('target-hold-id-owner', ?, 'entry_reservations', "
            "'er-nonexistent-corrupted-target-row', "
            "'no_corresponding_order', '{}', ?, 'ACTIVE', NULL, NULL, NULL, NULL, NULL)",
            (hold_id, created_at_us),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_integrity_hold_target_retained_after_target_row_corruption(  # noqa: E501
    tmp_path: Path,
):
    """Independent review, Finding 3: `operator_actions` can target
    `integrity_hold_targets` by its own real `target_id` primary key --
    attributable even when the target row's own `target_row_id` is
    corrupted (names no real reservation), so long as its own `hold_id`
    column still names the candidate's real deterministic hold_id. Proves
    the loaded `target_id` ownership map that `operator_actions`
    attribution relies on now also propagates through the `hold_id`-based
    load, not only the pre-existing `target_row_id`-based one."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    hold_id = build_control_liquidation_hold_id(identity.trigger_key)
    created_at_us = int(_BASE_TIME.timestamp() * 1_000_000)
    with _bypass_triggers(
        conn,
        (
            "trg_integrity_hold_target_insert_shape",
            "trg_hold_null_trigger_key_requires_archive_only_targets",
        ),
    ):
        conn.execute(
            "INSERT INTO integrity_hold_targets (target_id, hold_id, target_table, "
            "target_row_id, reason, detail_json, created_at, state, resolution_outcome, "
            "repair_verification_id, resolved_at, resolved_by, resolution_detail_json) "
            "VALUES ('target-retained-after-corruption', ?, 'entry_reservations', "
            "'er-nonexistent-corrupted-target-row-2', "
            "'no_corresponding_order', '{}', ?, 'ACTIVE', NULL, NULL, NULL, NULL, NULL)",
            (hold_id, created_at_us),
        )
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-integrity-hold-target-retained', 'CLEAR_INTEGRITY_BLOCK', "
        "'integrity_hold_targets', 'target-retained-after-corruption', "
        "'hostile fixture', 'hostile-operator', ?)",
        (_BASE_TIME.isoformat(),),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_integrity_target_repair_verification_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    verified_at_us = int(_BASE_TIME.timestamp() * 1_000_000)
    with _bypass_triggers(conn, ("trg_repair_verification_insert_requires_active_target",)):
        conn.execute(
            "INSERT INTO integrity_target_repair_verifications (verification_id, target_id, "
            "target_table, target_row_id, observed_validation_revision, validator_version, "
            "canonical_validation_evidence_json, canonical_validation_evidence_hash, result, "
            "verified_at, verifier_identity) "
            "VALUES ('verify-hostile', 'target-unrelated', 'entry_reservations', ?, 1, '1', "
            "'{}', ?, 'VALID', ?, 'hostile-verifier')",
            (entry_reservation_id, _fake_hash("verify"), verified_at_us),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_entry_reservation_self_id_marks_authority_despite_corrupted_trigger_key(
    tmp_path: Path,
):
    """`entry_reservations` was previously swept only via its own
    `trigger_key` column -- a row whose `entry_reservation_id` equals the
    candidate's own deterministic identity, but whose `trigger_key` column
    is corrupted to point elsewhere, was invisible."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-corrupted-owner")
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    conn.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, created_at, expires_at) "
        "VALUES (?, 'trg-unrelated-corrupted-owner', ?, ?, 0, 2, 2, 100, 100, 10000, "
        "1000000, 10000, 'RESERVED', ?, ?)",
        (
            entry_reservation_id,
            _STRATEGY_ID,
            _SYMBOL,
            _BASE_TIME.isoformat(),
            _BASE_TIME.isoformat(),
        ),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_trigger_integrity_hold_self_id_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-hold-owner")
    hold_id = build_control_liquidation_hold_id(identity.trigger_key)
    with _bypass_triggers(conn, ("trg_hold_insert_shape",)):
        conn.execute(
            "INSERT INTO trigger_integrity_holds (hold_id, hold_type, trigger_key, "
            "observing_attempt_id, observed_terminal_evaluation_id, reason, detail_json, "
            "created_at, state) "
            "VALUES (?, 'CONTROL_LIQUIDATION_MANDATE', 'trg-unrelated-hold-owner', NULL, "
            "NULL, 'control_epoch_mandated_liquidation', '{}', ?, 'ACTIVE')",
            (hold_id, _epoch_us(_BASE_TIME)),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_safety_authorized_deterministic_client_order_id_marks_authority(tmp_path: Path):
    """A real order placed at the deterministic emergency-exit client_
    order_id (`build_expected_client_order_id_for_safety_authorization`)
    is genuine downstream authority even though no other table mentions
    this candidate at all."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    hold_id = build_control_liquidation_hold_id(identity.trigger_key)
    safety_authorization_id = build_safety_authorization_id(hold_id)
    safety_client_order_id = build_expected_client_order_id_for_safety_authorization(
        safety_authorization_id
    )
    _insert_minimal_order(
        conn, client_order_id=safety_client_order_id, canonical_identity="ci-safety-unrelated"
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_hold_safety_authorization_expected_client_order_id_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-hsa-owner")
    hold_id = build_control_liquidation_hold_id(identity.trigger_key)
    safety_authorization_id = build_safety_authorization_id(hold_id)
    safety_client_order_id = build_expected_client_order_id_for_safety_authorization(
        safety_authorization_id
    )
    with _bypass_triggers(
        conn,
        (
            "trg_safety_authorization_insert_shape",
            "trg_safety_authorization_creation_relationships",
        ),
    ):
        conn.execute(
            "INSERT INTO hold_safety_authorizations (safety_authorization_id, hold_id, "
            "trigger_key, position_episode_id, strategy_id, symbol, side, order_type, "
            "purpose, quantity_scale, quantity_increment_scaled, instrument_policy_hash, "
            "initial_unprotected_quantity, max_authorized_quantity, creation_evidence_json, "
            "creation_evidence_hash, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, authorized_at, expires_at, "
            "linked_close_reservation_id, consumed_close_reservation_id, "
            "consumed_client_order_id, consumed_at, expired_at, expiration_reason, state) "
            "VALUES ('sa-hsa-unrelated', 'hold-hsa-unrelated', 'trg-unrelated-hsa-owner', "
            "'pe-hsa-unrelated', ?, ?, 'sell', 'stop', 'emergency_exit', 0, 1, ?, 100, 100, "
            "'{}', ?, ?, 'safety_authorization_v1', 1, ?, ?, NULL, NULL, NULL, NULL, NULL, "
            "NULL, 'AUTHORIZED')",
            (
                _STRATEGY_ID,
                _SYMBOL,
                _fake_hash("hsa-policy"),
                _fake_hash("hsa-evidence"),
                safety_client_order_id,
                _epoch_us(_BASE_TIME),
                _epoch_us(_BASE_TIME + timedelta(minutes=5)),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_executable_entry_spec_self_id_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-spec-owner")
    spec_id = p8.build_executable_entry_spec_id(identity.trigger_key)
    with _bypass_triggers(conn, ("trg_executable_entry_specs_relationship_shape",)):
        conn.execute(
            "INSERT INTO executable_entry_specs (spec_id, trigger_key, verdict_id, "
            "verdict_hash, entry_reservation_id, contingent_authorization_id, "
            "parent_client_order_id, canonical_identity, strategy_id, symbol, "
            "quantity_scale, price_scale, entry_quantity_scaled, entry_limit_price_scaled, "
            "protective_stop_price_scaled, time_in_force, canonical_json, spec_hash, "
            "created_at) "
            "VALUES (?, 'trg-unrelated-spec-owner', 'verdict-spec-unrelated', ?, "
            "'er-spec-unrelated', 'cpa-spec-unrelated', 'co-spec-unrelated', "
            "'ci-spec-unrelated', ?, ?, 0, 2, 100, 10000, 9000, 'DAY', '{}', ?, ?)",
            (
                spec_id,
                _fake_hash("verdict-hash"),
                _STRATEGY_ID,
                _SYMBOL,
                _fake_hash("spec-hash"),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_executable_entry_protective_spec_self_id_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-protective-spec-owner")
    spec_id = p8.build_executable_entry_protective_spec_id(identity.trigger_key)
    with _bypass_triggers(conn, ("trg_executable_entry_protective_specs_relationship_shape",)):
        conn.execute(
            "INSERT INTO executable_entry_protective_specs (spec_id, trigger_key, "
            "verdict_id, verdict_hash, entry_reservation_id, contingent_authorization_id, "
            "parent_client_order_id, canonical_identity, strategy_id, symbol, "
            "quantity_scale, price_scale, entry_quantity_scaled, entry_limit_price_scaled, "
            "protective_stop_price_scaled, entry_time_in_force, protective_order_type, "
            "protective_limit_price_scaled, policy_buffer_bps, "
            "config_policy_schema_version, config_policy_hash, canonical_json, spec_hash, "
            "created_at) "
            "VALUES (?, 'trg-unrelated-protective-spec-owner', 'verdict-pspec-unrelated', "
            "?, 'er-pspec-unrelated', 'cpa-pspec-unrelated', 'co-pspec-unrelated', "
            "'ci-pspec-unrelated', ?, ?, 0, 2, 100, 10000, 9000, 'day', 'stop', NULL, 50, "
            "2, ?, '{}', ?, ?)",
            (
                spec_id,
                _fake_hash("verdict-hash-2"),
                _STRATEGY_ID,
                _SYMBOL,
                _fake_hash("policy-hash-2"),
                _fake_hash("spec-hash-2"),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_oto_expected_child_protective_limits_parent_client_order_id_marks_authority(
    tmp_path: Path,
):
    """Fresh Claude review, Finding 2: `oto_expected_child_protective_
    limits` was previously swept only via `expected_child_spec_id` -- a row
    whose `parent_client_order_id` is a candidate's own real deterministic
    client_order_id, but whose `expected_child_spec_id` is corrupted/
    unrelated, was invisible."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    with _bypass_triggers(conn, ("trg_oto_expected_child_protective_limits_relationship_shape",)):
        conn.execute(
            "INSERT INTO oto_expected_child_protective_limits (expected_child_spec_id, "
            "parent_client_order_id, protective_order_type, limit_price) "
            "VALUES ('xcpl-hostile-unrelated', ?, 'stop', NULL)",
            (client_order_id,),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_close_reservation_parent_entry_reservation_id_marks_authority(tmp_path: Path):
    """`close_reservations.parent_entry_reservation_id` was never checked
    before -- a close reservation genuinely opened against this candidate's
    own deterministic entry identity is real authority, independent of the
    close reservation's own trigger_key or self-identity."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-parent-link-owner")
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, parent_entry_reservation_id, reservation_kind, "
            "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, "
            "granted_quantity, remaining_quantity, state, created_at, expires_at) "
            "VALUES ('cr-parent-link-unrelated', 'trg-unrelated-parent-link-owner', "
            "'pe-parent-link-unrelated', ?, 'strategy_exit', ?, ?, 0, 2, 100, 100, 100, "
            "'RESERVED', ?, ?)",
            (
                entry_reservation_id,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def _insert_entry_envelope(
    conn: sqlite3.Connection,
    *,
    trigger_key: str,
    decision_time: datetime,
    strategy_id: str = _STRATEGY_ID,
    symbol: str = _SYMBOL,
    action: str = "ENTER_LONG",
) -> None:
    """Persists a real `trigger_signal_envelopes` row in the identical
    canonical shape `SignalEnvelopeAdapter.get_for_trigger` authenticates
    (Finding 2's own "canonical ENTER envelope/trigger" provenance leg) --
    never a bare `triggers` row alone. `trigger_key` must already be
    `build_trigger_key_for_signal`'s own deterministic recomputation from
    `(strategy_id, symbol, action, decision_time)` -- the adapter's own
    validator recomputes and requires exact agreement."""
    action_value = SignalAction[action].value
    template = {
        "schema_version": 1,
        "strategy_id": strategy_id,
        "symbol": symbol,
        "timeframe": {"amount": 1, "unit": "hour", "anchor": "session_open"},
        "action": action_value,
        "decision_time": decision_time.isoformat(),
        "reason": "authority-index provenance fixture",
    }
    payload_json = json.dumps(template, sort_keys=True, separators=(",", ":"))
    payload_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
    conn.execute(
        "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
        "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
        "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
        "VALUES (?, 1, ?, ?, ?, ?, '1hour:session_open', ?, ?, ?, ?, ?, ?)",
        (
            trigger_key,
            strategy_id,
            symbol,
            action_value,
            decision_time.isoformat(),
            f"bar-{_fake_hash(trigger_key)}",
            payload_json,
            payload_hash,
            _fake_hash(f"policy-{trigger_key}"),
            (decision_time + timedelta(hours=1)).isoformat(),
            decision_time.isoformat(),
        ),
    )


def _insert_complete_unrelated_episode(
    conn: sqlite3.Connection,
    *,
    position_episode_id: str,
    entry_reservation_id: str,
    closed_at: datetime,
    entry_trigger_key: str | None = None,
    strategy_id: str = _STRATEGY_ID,
    symbol: str = _SYMBOL,
    opened_at: datetime | None = None,
    link_entry_reservation_to_episode: bool = True,
    entry_reservation_state: str = "FILLED",
    entry_reservation_strategy_id: str | None = None,
    entry_reservation_symbol: str | None = None,
    insert_envelope: bool = True,
    envelope_action: str = "ENTER_LONG",
    envelope_strategy_id: str | None = None,
    envelope_symbol: str | None = None,
    insert_opening_fill: bool = True,
    opening_fill_client_order_id: str | None = None,
    opening_fill_symbol: str | None = None,
    insert_closure: bool = True,
    closing_fill_at: datetime | None = None,
    close_trigger_key: str | None = None,
    insert_close_envelope: bool = True,
    close_envelope_action: str = "EXIT_LONG",
    close_envelope_strategy_id: str | None = None,
    close_envelope_symbol: str | None = None,
    close_reservation_strategy_id: str | None = None,
    close_reservation_symbol: str | None = None,
    close_reservation_kind: str = "strategy_exit",
    close_reservation_parent_entry_reservation_id: str | None = None,
    close_reservation_granted_quantity: int = 100,
    close_reservation_filled_quantity: int | None = None,
    close_reservation_remaining_quantity: int = 0,
    close_decision_time_override: datetime | None = None,
    insert_closing_order: bool = True,
    closing_order_side: str = "sell",
    closing_order_status: str = "filled",
    closing_order_strategy_id: str | None = None,
    closing_order_symbol: str | None = None,
    closing_order_filled_quantity: float | None = None,
    closing_order_canonical_identity: str | None = None,
    insert_closing_batch_receipt: bool = True,
    second_closing_fill_quantity: int | None = None,
    second_closing_fill_at: datetime | None = None,
    second_closing_fill_symbol: str | None = None,
    second_closing_fill_side: str = "sell",
    insert_second_closing_fill_receipt: bool = True,
    second_closing_fill_receipt_event_at: datetime | None = None,
) -> None:
    """Builds one complete, genuinely-provable "unrelated historical
    predecessor" episode -- the full canonical provenance chain independent
    review Finding 2 now requires (canonical ENTER envelope/trigger,
    reservation ownership/content, opening fill/episode identity, closure
    authority and chronology) -- with every component individually
    overridable so adversarial tests can corrupt exactly one link at a
    time. Rows are constructed directly in their final shape (this module's
    own established idiom, e.g. `_bypass_triggers`) rather than replayed
    through the real multi-step production claim/fill/close sequence.

    `entry_trigger_key` defaults to `build_trigger_key_for_signal`'s own
    deterministic recomputation from `(envelope_strategy_id or strategy_id,
    envelope_symbol or symbol, envelope_action, entry_decision_time)` --
    `SignalEnvelopeAdapter`'s own validator requires the persisted envelope
    row's `trigger_key` to agree exactly with that recomputation, so a
    caller-chosen arbitrary string would fail closed for reasons unrelated
    to whatever this fixture is actually testing. Only a caller that also
    passes `insert_envelope=False` (no envelope to validate against) may
    supply an arbitrary `entry_trigger_key`.

    The closure leg (independent review, Finding 2, third pass) is built to
    the identical rigor: a real `EXIT_LONG` trigger/envelope, a `strategy_
    exit` close_reservations row fully filled against it, a genuine
    `sell`/`filled` orders row whose canonical_identity is derived from
    that exact envelope, and a real `execution_batches` receipt binding the
    closing fill to this exact episode -- every closure component is
    likewise individually overridable/omittable for adversarial tests.

    `close_reservation_parent_entry_reservation_id` defaults to this exact
    `entry_reservation_id` (the identical genuine binding a real writer
    always leaves) -- pass a different id to build a grafted reservation/
    episode graph for adversarial tests. `second_closing_fill_quantity`,
    when set, splits the closing order's own 100-unit fill into this exact
    `entry_reservation_id`'s primary fill (at `closed_at`, matching the
    outcome's own claimed closure) plus one earlier secondary fill of the
    given quantity (`second_closing_fill_at`, default two minutes earlier)
    -- individually overridable (`symbol`/`side`/its own receipt) so
    per-fill closing-fill authentication can be exercised in isolation."""
    opened_at = opened_at or (closed_at - timedelta(hours=2))
    entry_decision_time = opened_at - timedelta(minutes=30)
    if entry_trigger_key is None:
        assert insert_envelope, "entry_trigger_key is required when insert_envelope=False"
        entry_trigger_key = build_trigger_key_for_signal(
            envelope_strategy_id or strategy_id,
            envelope_symbol or symbol,
            SignalAction[envelope_action].value,
            entry_decision_time,
        )
    _insert_trigger(conn, entry_trigger_key)
    if insert_envelope:
        _insert_entry_envelope(
            conn,
            trigger_key=entry_trigger_key,
            decision_time=entry_decision_time,
            strategy_id=envelope_strategy_id or strategy_id,
            symbol=envelope_symbol or symbol,
            action=envelope_action,
        )
    claimed_client_order_id = f"co-{entry_reservation_id}"
    with _bypass_triggers(conn, ("trg_entry_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, "
            "position_episode_id, strategy_id, symbol, quantity_scale, price_scale, "
            "money_scale, original_quantity, filled_quantity, remaining_quantity, "
            "released_quantity, max_limit_price, original_notional, original_risk_amount, "
            "state, claimed_client_order_id, created_at, expires_at, claimed_at, "
            "expected_client_order_id, client_order_id_scheme, client_order_id_scheme_version, "
            "identity_source_type, identity_source_id) "
            "VALUES (?, ?, ?, ?, ?, 0, 2, 2, 100, 100, 0, 0, 10000, 1000000, 10000, ?, ?, ?, ?, "
            "?, ?, 'legacy_migration_v1', 1, 'legacy_migration', ?)",
            (
                entry_reservation_id,
                entry_trigger_key,
                position_episode_id if link_entry_reservation_to_episode else None,
                entry_reservation_strategy_id or strategy_id,
                entry_reservation_symbol or symbol,
                entry_reservation_state,
                claimed_client_order_id,
                opened_at.isoformat(),
                opened_at.isoformat(),
                _epoch_us(opened_at),
                claimed_client_order_id,
                entry_reservation_id,
            ),
        )
    opening_fill_id = f"fill-open-{entry_reservation_id}"
    if insert_opening_fill:
        conn.execute(
            "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
            "filled_at) VALUES (?, ?, ?, 'buy', 100, 10000, ?)",
            (
                opening_fill_id,
                opening_fill_client_order_id or claimed_client_order_id,
                opening_fill_symbol or symbol,
                opened_at.isoformat(),
            ),
        )
    with _bypass_triggers(
        conn,
        (
            "trg_position_episode_opening_evidence_insert_validation",
            "trg_position_episode_opening_links_entry_reservation",
        ),
    ):
        conn.execute(
            "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, "
            "opened_at, closed_at, state, max_attributed_quantity_reached, quantity_scale, "
            "actual_avg_entry_price, price_scale, opening_entry_reservation_id, "
            "opening_fill_id) "
            "VALUES (?, ?, ?, ?, ?, 'CLOSED', 100, 0, 10000, 2, ?, ?)",
            (
                position_episode_id,
                symbol,
                strategy_id,
                opened_at.isoformat(),
                closed_at.isoformat(),
                entry_reservation_id,
                opening_fill_id,
            ),
        )
    if insert_closure:
        closing_client_order_id = f"co-close-{entry_reservation_id}"
        close_reservation_id = f"cr-close-{entry_reservation_id}"
        closing_fill_id = f"fill-close-{entry_reservation_id}"
        close_decision_time = (
            closed_at - timedelta(minutes=5)
            if close_decision_time_override is None
            else close_decision_time_override
        )
        resolved_close_trigger_key = close_trigger_key
        if close_reservation_kind == "protective_stop":
            if resolved_close_trigger_key is None:
                resolved_close_trigger_key = build_trigger_key_for_protective_stop_breach(
                    close_envelope_symbol or symbol,
                    close_envelope_strategy_id or strategy_id,
                    position_episode_id,
                )
            conn.execute(
                "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, "
                "source_signal_key, control_epoch_id, liquidation_batch_id, created_at) "
                "VALUES (?, ?, 'protective_stop_breach', ?, NULL, NULL, ?)",
                (
                    f"trg-id-{resolved_close_trigger_key}",
                    resolved_close_trigger_key,
                    position_episode_id,
                    close_decision_time.isoformat(),
                ),
            )
        else:
            if resolved_close_trigger_key is None:
                assert (
                    insert_close_envelope
                ), "close_trigger_key is required when insert_close_envelope=False"
                resolved_close_trigger_key = build_trigger_key_for_signal(
                    close_envelope_strategy_id or strategy_id,
                    close_envelope_symbol or symbol,
                    SignalAction[close_envelope_action].value,
                    close_decision_time,
                )
            _insert_trigger(conn, resolved_close_trigger_key)
            if insert_close_envelope:
                _insert_entry_envelope(
                    conn,
                    trigger_key=resolved_close_trigger_key,
                    decision_time=close_decision_time,
                    strategy_id=close_envelope_strategy_id or strategy_id,
                    symbol=close_envelope_symbol or symbol,
                    action=close_envelope_action,
                )
        resolved_close_filled_quantity = (
            close_reservation_granted_quantity
            if close_reservation_filled_quantity is None
            else close_reservation_filled_quantity
        )
        resolved_close_parent_entry_reservation_id = (
            entry_reservation_id
            if close_reservation_parent_entry_reservation_id is None
            else close_reservation_parent_entry_reservation_id
        )
        with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
            conn.execute(
                "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
                "position_episode_id, parent_entry_reservation_id, reservation_kind, "
                "strategy_id, symbol, quantity_scale, "
                "price_scale, requested_quantity, granted_quantity, filled_quantity, "
                "remaining_quantity, released_quantity, state, claimed_client_order_id, "
                "created_at, expires_at, claimed_at, expected_client_order_id, "
                "client_order_id_scheme, client_order_id_scheme_version, identity_source_type, "
                "identity_source_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, 0, 2, 100, ?, ?, ?, 0, 'FILLED', "
                "?, ?, ?, ?, ?, 'legacy_migration_v1', 1, 'legacy_migration', ?)",
                (
                    close_reservation_id,
                    resolved_close_trigger_key,
                    position_episode_id,
                    resolved_close_parent_entry_reservation_id,
                    close_reservation_kind,
                    close_reservation_strategy_id or strategy_id,
                    close_reservation_symbol or symbol,
                    close_reservation_granted_quantity,
                    resolved_close_filled_quantity,
                    close_reservation_remaining_quantity,
                    closing_client_order_id,
                    closed_at.isoformat(),
                    closed_at.isoformat(),
                    _epoch_us(closed_at),
                    closing_client_order_id,
                    close_reservation_id,
                ),
            )
        actual_closing_fill_at = closing_fill_at or closed_at
        if insert_closing_order:
            expected_canonical_identity = closing_order_canonical_identity
            if expected_canonical_identity is None:
                if close_reservation_kind == "protective_stop":
                    expected_canonical_identity = f"{claimed_client_order_id}|stop_child"
                else:
                    expected_canonical_identity = build_canonical_identity(
                        close_envelope_strategy_id or strategy_id,
                        close_envelope_symbol or symbol,
                        OrderSide.SELL,
                        close_decision_time,
                    )
            resolved_closing_order_filled_quantity = (
                100.0 if closing_order_filled_quantity is None else closing_order_filled_quantity
            )
            conn.execute(
                "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
                "side, quantity, order_type, time_in_force, status, limit_price, stop_price, "
                "broker_order_id, filled_quantity, filled_avg_price, submitted_at, updated_at, "
                "created_at) "
                "VALUES (?, ?, ?, ?, ?, 100, 'market', 'day', ?, NULL, NULL, "
                "'broker-unrelated-close', ?, 10000.0, ?, ?, ?)",
                (
                    closing_client_order_id,
                    expected_canonical_identity,
                    closing_order_strategy_id or strategy_id,
                    closing_order_symbol or symbol,
                    closing_order_side,
                    closing_order_status,
                    resolved_closing_order_filled_quantity,
                    closed_at.isoformat(),
                    closed_at.isoformat(),
                    closed_at.isoformat(),
                ),
            )
        resolved_primary_closing_fill_quantity = 100 - (second_closing_fill_quantity or 0)
        conn.execute(
            "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
            "filled_at) VALUES (?, ?, ?, 'sell', ?, 10000, ?)",
            (
                closing_fill_id,
                closing_client_order_id,
                symbol,
                resolved_primary_closing_fill_quantity,
                actual_closing_fill_at.isoformat(),
            ),
        )
        if insert_closing_batch_receipt:
            _insert_execution_batch(
                conn,
                accepted_order_ids=[closing_client_order_id],
                accepted_fill_ids=[closing_fill_id],
                newly_applied_fill_ids=[closing_fill_id],
                closed_episode_ids=[position_episode_id],
                event_at=actual_closing_fill_at,
            )
        if second_closing_fill_quantity is not None:
            second_fill_id = f"fill-close2-{entry_reservation_id}"
            resolved_second_fill_at = second_closing_fill_at or (
                actual_closing_fill_at - timedelta(minutes=2)
            )
            conn.execute(
                "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, "
                "filled_at) VALUES (?, ?, ?, ?, ?, 10000, ?)",
                (
                    second_fill_id,
                    closing_client_order_id,
                    second_closing_fill_symbol or symbol,
                    second_closing_fill_side,
                    second_closing_fill_quantity,
                    resolved_second_fill_at.isoformat(),
                ),
            )
            if insert_second_closing_fill_receipt:
                _insert_execution_batch(
                    conn,
                    accepted_order_ids=[closing_client_order_id],
                    accepted_fill_ids=[second_fill_id],
                    newly_applied_fill_ids=[second_fill_id],
                    closed_episode_ids=[position_episode_id],
                    event_at=second_closing_fill_receipt_event_at or resolved_second_fill_at,
                    input_fingerprint_seed=second_fill_id,
                )


def test_risk_last_trade_outcome_position_episode_id_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    oto_position_episode_id = build_oto_position_episode_id(client_order_id)
    conn.execute(
        "INSERT INTO risk_last_trade_outcome (strategy_id, symbol, position_episode_id, "
        "realized_pnl, risk_amount, money_scale, closed_at) "
        "VALUES (?, ?, ?, 100, 50, 2, ?)",
        (_STRATEGY_ID, _SYMBOL, oto_position_episode_id, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_risk_last_trade_outcome_loaded_non_oto_episode_marks_authority(tmp_path: Path):
    """Finding 5: a surviving outcome row naming a real, non-deterministic,
    genuinely *resolvable* episode (never OTO-parented, but its own
    `opening_entry_reservation_id` link intact and pointing at this exact
    candidate) attributes through the loaded episode-ownership map, not
    the deterministic-only OTO map."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    real_episode_id = "pe-real-non-oto-outcome-episode"
    with _bypass_triggers(
        conn,
        (
            "trg_position_episode_opening_evidence_insert_validation",
            "trg_position_episode_opening_links_entry_reservation",
        ),
    ):
        conn.execute(
            "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, "
            "opened_at, closed_at, state, max_attributed_quantity_reached, quantity_scale, "
            "actual_avg_entry_price, price_scale, opening_entry_reservation_id, "
            "opening_fill_id) "
            "VALUES (?, ?, ?, ?, ?, 'CLOSED', 100, 0, 10000, 2, ?, NULL)",
            (
                real_episode_id,
                _SYMBOL,
                _STRATEGY_ID,
                _BASE_TIME.isoformat(),
                (_BASE_TIME + timedelta(hours=1)).isoformat(),
                entry_reservation_id,
            ),
        )
    conn.execute(
        "INSERT INTO risk_last_trade_outcome (strategy_id, symbol, position_episode_id, "
        "realized_pnl, risk_amount, money_scale, closed_at) "
        "VALUES (?, ?, ?, 100, 50, 2, ?)",
        (_STRATEGY_ID, _SYMBOL, real_episode_id, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_risk_last_trade_outcome_missing_episode_row_fails_closed(tmp_path: Path):
    """Finding 5 (genuine orphan, not the earlier invalid fixture that
    inserted the intact expected reservation): an outcome row naming a
    `position_episode_id` with *no* backing `position_episodes` row at
    all -- truly opaque, unresolvable by any identity scheme -- must fail
    closed for a same-`(strategy_id, symbol)` candidate whose own signal
    postdates the outcome's own `closed_at`, never be silently treated as
    unrelated."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    conn.execute(
        "INSERT INTO risk_last_trade_outcome (strategy_id, symbol, position_episode_id, "
        "realized_pnl, risk_amount, money_scale, closed_at) "
        "VALUES (?, ?, 'pe-genuinely-nonexistent', 100, 50, 2, ?)",
        (_STRATEGY_ID, _SYMBOL, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_risk_last_trade_outcome_corrupt_opening_link_fails_closed(tmp_path: Path):
    """Finding 5: an outcome row naming a real `position_episodes` row
    whose own `opening_entry_reservation_id` points at an entirely
    unrelated reservation (corrupted, never this candidate's own) is still
    unresolvable through `episode_owner` -- and must still fail closed for
    a same-`(strategy_id, symbol)` candidate, exactly like a fully missing
    episode row."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    real_episode_id = "pe-real-corrupt-opening-link"
    with _bypass_triggers(
        conn,
        (
            "trg_position_episode_opening_evidence_insert_validation",
            "trg_position_episode_opening_links_entry_reservation",
        ),
    ):
        conn.execute(
            "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, "
            "opened_at, closed_at, state, max_attributed_quantity_reached, quantity_scale, "
            "actual_avg_entry_price, price_scale, opening_entry_reservation_id, "
            "opening_fill_id) "
            "VALUES (?, ?, ?, ?, ?, 'CLOSED', 100, 0, 10000, 2, 'er-unrelated-corrupt-link', "
            "NULL)",
            (
                real_episode_id,
                _SYMBOL,
                _STRATEGY_ID,
                _BASE_TIME.isoformat(),
                (_BASE_TIME + timedelta(hours=1)).isoformat(),
            ),
        )
    conn.execute(
        "INSERT INTO risk_last_trade_outcome (strategy_id, symbol, position_episode_id, "
        "realized_pnl, risk_amount, money_scale, closed_at) "
        "VALUES (?, ?, ?, 100, 50, 2, ?)",
        (_STRATEGY_ID, _SYMBOL, real_episode_id, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_risk_last_trade_outcome_unresolved_future_outcome_marks_exit_authority(
    tmp_path: Path,
):
    """Reversed-causality fix: an EXIT decision normally *precedes* its own
    resulting fill and outcome row, so an unresolved outcome whose own
    `closed_at` falls strictly *after* an EXIT candidate's own
    `decision_time` is exactly the EXIT's own most likely downstream state,
    not proof of noncausality. The prior BUY/SELL chronology split treated
    a later `closed_at` as ruling out the EXIT; that inverted the real
    ordering and must mark authority instead, exactly like ENTER."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1, side=OrderSide.SELL)
    _insert_trigger(conn, identity.trigger_key)
    future_closed_at = identity.decision_time + timedelta(days=1)
    conn.execute(
        "INSERT INTO risk_last_trade_outcome (strategy_id, symbol, position_episode_id, "
        "realized_pnl, risk_amount, money_scale, closed_at) "
        "VALUES (?, ?, 'pe-genuinely-nonexistent-future', 100, 50, 2, ?)",
        (_STRATEGY_ID, _SYMBOL, future_closed_at.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_risk_last_trade_outcome_unresolved_future_outcome_marks_enter_authority(
    tmp_path: Path,
):
    """Independent review, Finding 1: a real ENTER's own resulting trade
    normally closes strictly *after* its own decision_time -- an
    unresolved, genuinely unexplained outcome that closed after an ENTER
    candidate's own decision_time can never be ruled out as exactly that
    later closure, so it must count as authority/ambiguity for ENTER,
    never be silently swept aside merely because of its own closed_at."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1, side=OrderSide.BUY)
    _insert_trigger(conn, identity.trigger_key)
    future_closed_at = identity.decision_time + timedelta(days=1)
    conn.execute(
        "INSERT INTO risk_last_trade_outcome (strategy_id, symbol, position_episode_id, "
        "realized_pnl, risk_amount, money_scale, closed_at) "
        "VALUES (?, ?, 'pe-genuinely-nonexistent-future', 100, 50, 2, ?)",
        (_STRATEGY_ID, _SYMBOL, future_closed_at.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_risk_last_trade_outcome_unresolved_different_symbol_does_not_mark_authority(
    tmp_path: Path,
):
    """An unresolved outcome for an entirely different `(strategy_id,
    symbol)` pair no candidate in this call owns is never swept in."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    conn.execute(
        "INSERT INTO risk_last_trade_outcome (strategy_id, symbol, position_episode_id, "
        "realized_pnl, risk_amount, money_scale, closed_at) "
        "VALUES (?, 'QQQ', 'pe-genuinely-nonexistent-other-symbol', 100, 50, 2, ?)",
        (_STRATEGY_ID, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is True


def test_cpa_self_id_marks_authority_despite_corrupted_entry_reservation_id(tmp_path: Path):
    """Finding 2: `contingent_protective_authorizations.contingent_
    authorization_id` is minted as `f"cpa-{entry_reservation_id}"`
    (`store.py`) -- deterministic from the candidate's own entry_
    reservation_id alone, detected even when the row's own `entry_
    reservation_id` FK column is corrupted to point elsewhere."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    cpa_id = f"cpa-{entry_reservation_id}"
    conn.execute(
        "INSERT INTO contingent_protective_authorizations (contingent_authorization_id, "
        "entry_reservation_id, position_episode_id, parent_client_order_id, symbol, "
        "strategy_id, quantity_scale, authorized_quantity, activated_quantity, "
        "released_quantity, converted_quantity, state, created_at, updated_at) "
        "VALUES (?, 'er-unrelated-corrupted-fk', NULL, NULL, ?, ?, 0, 100, 0, 0, 0, "
        "'PENDING_ENTRY', ?, ?)",
        (cpa_id, _SYMBOL, _STRATEGY_ID, _BASE_TIME.isoformat(), _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_cpa_position_episode_id_marks_authority(tmp_path: Path):
    """Finding 1: `contingent_protective_authorizations.position_episode_id`
    naming a candidate's own resolvable episode is real authority,
    independent of the CPA row's own trigger/self-identity."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    oto_position_episode_id = build_oto_position_episode_id(client_order_id)
    conn.execute(
        "INSERT INTO contingent_protective_authorizations (contingent_authorization_id, "
        "entry_reservation_id, position_episode_id, parent_client_order_id, symbol, "
        "strategy_id, quantity_scale, authorized_quantity, activated_quantity, "
        "released_quantity, converted_quantity, state, created_at, updated_at) "
        "VALUES ('cpa-unrelated-episode-owner', 'er-unrelated-cpa-episode', ?, NULL, ?, ?, 0, "
        "100, 0, 0, 0, 'PENDING_ENTRY', ?, ?)",
        (
            oto_position_episode_id,
            _SYMBOL,
            _STRATEGY_ID,
            _BASE_TIME.isoformat(),
            _BASE_TIME.isoformat(),
        ),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_cpa_parent_client_order_id_marks_authority(tmp_path: Path):
    """Finding 1: `contingent_protective_authorizations.
    parent_client_order_id` naming a candidate's own deterministic
    client_order_id is real authority."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    conn.execute(
        "INSERT INTO contingent_protective_authorizations (contingent_authorization_id, "
        "entry_reservation_id, position_episode_id, parent_client_order_id, symbol, "
        "strategy_id, quantity_scale, authorized_quantity, activated_quantity, "
        "released_quantity, converted_quantity, state, created_at, updated_at) "
        "VALUES ('cpa-unrelated-parent-client-order', 'er-unrelated-cpa-parent', NULL, ?, ?, "
        "?, 0, 100, 0, 0, 0, 'PENDING_ENTRY', ?, ?)",
        (
            client_order_id,
            _SYMBOL,
            _STRATEGY_ID,
            _BASE_TIME.isoformat(),
            _BASE_TIME.isoformat(),
        ),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_close_reservation_originating_contingent_authorization_id_marks_authority(
    tmp_path: Path,
):
    """Finding 1: `close_reservations.originating_contingent_
    authorization_id` naming a candidate's own deterministic CPA id
    (`cpa-{entry_reservation_id}`) is real authority."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-originating-cpa-owner")
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    cpa_id = f"cpa-{entry_reservation_id}"
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, originating_contingent_authorization_id, reservation_kind, "
            "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, "
            "granted_quantity, remaining_quantity, state, created_at, expires_at) "
            "VALUES ('cr-originating-cpa-unrelated', 'trg-unrelated-originating-cpa-owner', "
            "'pe-originating-cpa-unrelated', ?, 'protective_stop', ?, ?, 0, 2, 100, 100, 100, "
            "'RESERVED', ?, ?)",
            (
                cpa_id,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_close_reservation_supersedes_close_reservation_id_marks_authority(tmp_path: Path):
    """Finding 1: `close_reservations.supersedes_close_reservation_id`
    naming a candidate's own real (loaded) close_reservation_id is real
    authority."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-supersedes-owner")
    _insert_trigger(conn, "trg-unrelated-superseded-owner")
    real_close_reservation_id = "cr-real-superseded-for-candidate"
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
            "created_at, expires_at) "
            "VALUES (?, ?, 'pe-superseded-unrelated', 'strategy_exit', ?, ?, 0, 2, 100, 100, "
            "100, 'RESERVED', ?, ?)",
            (
                real_close_reservation_id,
                identity.trigger_key,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, supersedes_close_reservation_id, reservation_kind, "
            "strategy_id, symbol, quantity_scale, price_scale, requested_quantity, "
            "granted_quantity, remaining_quantity, state, created_at, expires_at) "
            "VALUES ('cr-supersedes-unrelated', 'trg-unrelated-supersedes-owner', "
            "'pe-supersedes-unrelated', ?, 'strategy_exit', ?, ?, 0, 2, 100, 100, 100, "
            "'RESERVED', ?, ?)",
            (
                real_close_reservation_id,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_protective_stop_position_episode_id_marks_authority(tmp_path: Path):
    """Finding 1: `protective_stops.position_episode_id` naming a
    candidate's own resolvable episode is real authority, independent of
    `parent_entry_reservation_id`/self-identity."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    oto_position_episode_id = build_oto_position_episode_id(client_order_id)
    _insert_minimal_protective_stop(
        conn,
        protective_stop_id="ps-episode-owner-unrelated",
        parent_entry_reservation_id="er-unrelated-ps-episode",
        position_episode_id=oto_position_episode_id,
        close_reservation_id="cr-unrelated-ps-episode",
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_protective_stop_close_reservation_id_marks_authority(tmp_path: Path):
    """Finding 1: `protective_stops.close_reservation_id` naming a
    candidate's own real (loaded) close_reservation_id is real authority."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    real_close_reservation_id = "cr-real-for-stop-close-reservation-id"
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
            "created_at, expires_at) "
            "VALUES (?, ?, 'pe-stop-close-reservation-unrelated', 'strategy_exit', ?, ?, 0, "
            "2, 100, 100, 100, 'RESERVED', ?, ?)",
            (
                real_close_reservation_id,
                identity.trigger_key,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    _insert_minimal_protective_stop(
        conn,
        protective_stop_id="ps-close-reservation-owner-unrelated",
        parent_entry_reservation_id="er-unrelated-ps-close-reservation",
        position_episode_id="pe-unrelated-ps-close-reservation",
        close_reservation_id=real_close_reservation_id,
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_admission_verdict_entry_reservation_id_marks_authority(tmp_path: Path):
    """Finding 1: `admission_verdicts.entry_reservation_id` naming a
    candidate's own deterministic entry_reservation_id is real authority,
    independent of the verdict's own trigger_key/self-identity."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-verdict-entry-reservation-owner")
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    conn.execute(
        "INSERT INTO admission_verdicts (verdict_id, trigger_key, attempt_id, policy_hash, "
        "policy_schema_version, evaluator_version, account_snapshot_identity, "
        "exposure_ledger_snapshot_identity, market_context_bar_identity, candidate_symbol, "
        "candidate_quantity_scaled, candidate_notional_scaled, candidate_risk_amount_scaled, "
        "quantity_scale, price_scale, money_scale, guard_findings_json, outcome, "
        "rejection_reason, entry_reservation_id, contingent_authorization_id, "
        "control_epoch_id, liquidation_batch_id, canonical_json, verdict_hash, evaluated_at) "
        "VALUES ('verdict-entry-reservation-unrelated', "
        "'trg-unrelated-verdict-entry-reservation-owner', 'attempt-unrelated-verdict-entry', "
        "?, 2, 1, ?, ?, ?, ?, 100, 10000, 1000, 0, 2, 2, '[]', 'ADMITTED', "
        "NULL, ?, 'cpa-unrelated-for-verdict-entry-reservation', NULL, NULL, '{}', ?, ?)",
        (
            _fake_hash("policy-verdict-entry"),
            _fake_hash("account-verdict-entry"),
            _fake_hash("exposure-verdict-entry"),
            _fake_hash("bar-verdict-entry"),
            _SYMBOL,
            entry_reservation_id,
            _fake_hash("verdict-hash-entry"),
            _BASE_TIME.isoformat(),
        ),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_admission_verdict_attempt_id_marks_authority(tmp_path: Path):
    """Finding 1: `admission_verdicts.attempt_id` naming a candidate's own
    real (loaded) risk_evaluation_attempts row is real authority."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-verdict-attempt-owner")
    with _bypass_triggers(conn, ("trg_attempt_insert_shape",)):
        conn.execute(
            "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, "
            "ownership_token, state, acquisition_result, claimed_at, lease_expires_at, "
            "finalized_at, outcome, failure_reason, counts_toward_evidence_limit, "
            "observed_terminal_evaluation_id, provenance_verified, finalization_detail_json) "
            "VALUES ('attempt-real-for-verdict', ?, 1, 'own-attempt-verdict', 'CLAIMED', "
            "NULL, ?, ?, NULL, NULL, NULL, 0, NULL, NULL, NULL)",
            (
                identity.trigger_key,
                _epoch_us(_BASE_TIME),
                _epoch_us(_BASE_TIME + timedelta(minutes=5)),
            ),
        )
    conn.execute(
        "INSERT INTO admission_verdicts (verdict_id, trigger_key, attempt_id, policy_hash, "
        "policy_schema_version, evaluator_version, account_snapshot_identity, "
        "exposure_ledger_snapshot_identity, market_context_bar_identity, candidate_symbol, "
        "candidate_quantity_scaled, candidate_notional_scaled, candidate_risk_amount_scaled, "
        "quantity_scale, price_scale, money_scale, guard_findings_json, outcome, "
        "rejection_reason, entry_reservation_id, contingent_authorization_id, "
        "control_epoch_id, liquidation_batch_id, canonical_json, verdict_hash, evaluated_at) "
        "VALUES ('verdict-attempt-unrelated', 'trg-unrelated-verdict-attempt-owner', "
        "'attempt-real-for-verdict', ?, 2, 1, ?, ?, ?, ?, 100, 10000, 1000, 0, 2, 2, '[]', "
        "'REJECTED', 'hostile fixture', NULL, NULL, NULL, NULL, '{}', ?, ?)",
        (
            _fake_hash("policy-verdict-attempt"),
            _fake_hash("account-verdict-attempt"),
            _fake_hash("exposure-verdict-attempt"),
            _fake_hash("bar-verdict-attempt"),
            _SYMBOL,
            _fake_hash("verdict-hash-attempt"),
            _BASE_TIME.isoformat(),
        ),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_risk_decision_reservation_id_entry_kind_marks_authority(tmp_path: Path):
    """Finding 1: `risk_decisions.reservation_id` naming a candidate's own
    deterministic entry_reservation_id (entry-kind) is real authority."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-risk-decision-entry-owner")
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    conn.execute(
        "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, "
        "reservation_id, reservation_kind, updated_at) "
        "VALUES ('trg-unrelated-risk-decision-entry-owner', 'ADMITTED', "
        "'eval-risk-decision-entry-unrelated', ?, 'entry', ?)",
        (entry_reservation_id, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_risk_decision_reservation_id_close_kind_marks_authority(tmp_path: Path):
    """Finding 1: `risk_decisions.reservation_id` naming a candidate's own
    real (loaded) close_reservation_id (close-kind) is real authority --
    the polymorphic `reservation_kind` sibling column is never trusted to
    correctly gate which identity space applies."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-risk-decision-close-owner")
    real_close_reservation_id = "cr-real-for-risk-decision-close"
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
            "created_at, expires_at) "
            "VALUES (?, ?, 'pe-risk-decision-close-unrelated', 'strategy_exit', ?, ?, 0, 2, "
            "100, 100, 100, 'RESERVED', ?, ?)",
            (
                real_close_reservation_id,
                identity.trigger_key,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.execute(
        "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, "
        "reservation_id, reservation_kind, updated_at) "
        "VALUES ('trg-unrelated-risk-decision-close-owner', 'ADMITTED', "
        "'eval-risk-decision-close-unrelated', ?, 'close', ?)",
        (real_close_reservation_id, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_risk_decision_plan_id_marks_authority(tmp_path: Path):
    """Finding 1: `risk_decisions.plan_id` naming a candidate's own real
    (loaded) execution_plans row is real authority, independent of the
    decision's own trigger_key column."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-risk-decision-plan-owner")
    conn.execute(
        "INSERT INTO execution_plans (plan_id, trigger_key, created_at, state) "
        "VALUES ('plan-real-for-risk-decision', ?, ?, 'ACTIVE')",
        (identity.trigger_key, _BASE_TIME.isoformat()),
    )
    conn.execute(
        "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, plan_id, "
        "updated_at) "
        "VALUES ('trg-unrelated-risk-decision-plan-owner', 'ADMITTED', "
        "'eval-risk-decision-plan-unrelated', 'plan-real-for-risk-decision', ?)",
        (_BASE_TIME.isoformat(),),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_reservation_identity_source_id_safety_authorization_type_marks_authority(
    tmp_path: Path,
):
    """Fresh Claude review, Finding 1: `entry_reservations.identity_
    source_id` is attributed *semantically* by the sibling `identity_
    source_type` column -- a claimed `'safety_authorization'` type is
    checked only against this run's own `safety_authorization_id` space,
    never a shared catch-all across every domain this module has (which
    would wrongly accept a value belonging to a completely different
    identity space). A candidate's own real, deterministic
    `safety_authorization_id` at this column is genuine evidence despite
    both the row's own `trigger_key` and `entry_reservation_id` (PK)
    columns being corrupted/unrelated."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-identity-source-owner")
    hold_id = build_control_liquidation_hold_id(identity.trigger_key)
    safety_authorization_id = build_safety_authorization_id(hold_id)
    with _bypass_triggers(conn, ("trg_entry_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
            "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
            "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
            "state, created_at, expires_at, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, identity_source_type, identity_source_id) "
            "VALUES ('er-identity-source-unrelated', 'trg-unrelated-identity-source-owner', "
            "?, ?, 0, 2, 2, 100, 100, 10000, 1000000, 10000, 'RESERVED', ?, ?, "
            "'tb-identity-source-unrelated', 'safety_authorization_v1', 1, "
            "'safety_authorization', ?)",
            (
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
                safety_authorization_id,
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_reservation_identity_source_id_wrong_domain_value_never_marks_authority(
    tmp_path: Path,
):
    """Fresh Claude review, Finding 1 (negative control): a claimed
    `'safety_authorization'` type whose `identity_source_id` value actually
    belongs to a *different* identity space (a candidate's own deterministic
    `hold_id`, never a genuine `safety_authorization_id`) must never mark
    authority -- proving the fix routes strictly by the claimed type's own
    real domain, never a shared catch-all that would accept a value from
    the wrong space."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-wrong-domain-owner")
    hold_id = build_control_liquidation_hold_id(identity.trigger_key)
    with _bypass_triggers(conn, ("trg_entry_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
            "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
            "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
            "state, created_at, expires_at, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, identity_source_type, identity_source_id) "
            "VALUES ('er-wrong-domain-unrelated', 'trg-unrelated-wrong-domain-owner', "
            "?, ?, 0, 2, 2, 100, 100, 10000, 1000000, 10000, 'RESERVED', ?, ?, "
            "'tb-wrong-domain-unrelated', 'safety_authorization_v1', 1, "
            "'safety_authorization', ?)",
            (
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
                hold_id,
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is True


def test_reservation_identity_source_id_trigger_signal_envelope_type_marks_authority(
    tmp_path: Path,
):
    """Fresh Claude review, Finding 1: a claimed `'trigger_signal_
    envelope'` type's `identity_source_id` is the row's own *trigger_key*
    space (confirmed at the production write site,
    `phase7b_entry_reservation_store.py`'s own `_claim_reservation`-style
    UPDATE), never the row's own `entry_reservation_id`/`client_order_id`
    space. A candidate's own real `trigger_key` at this column is genuine
    evidence despite both the row's own `trigger_key` column and its own
    `entry_reservation_id` (PK) being corrupted/unrelated -- the exact
    ownership gap the shared catch-all domain list previously missed
    entirely (it never included the `trigger_key` space at all)."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-envelope-owner")
    with _bypass_triggers(conn, ("trg_entry_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
            "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
            "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
            "state, created_at, expires_at, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, identity_source_type, identity_source_id) "
            "VALUES ('er-envelope-unrelated', 'trg-unrelated-envelope-owner', "
            "?, ?, 0, 2, 2, 100, 100, 10000, 1000000, 10000, 'RESERVED', ?, ?, "
            "'tb-envelope-unrelated', 'strategy_signal_v1', 1, "
            "'trigger_signal_envelope', ?)",
            (
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
                identity.trigger_key,
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_close_reservation_legacy_migration_identity_source_marks_authority_despite_corrupted_trigger_key(  # noqa: E501
    tmp_path: Path,
):
    """Fresh Claude review, Finding 1: a claimed `'legacy_migration'` type
    on `close_reservations` requires (schema CHECK) `identity_source_id`
    to self-reference the row's own `close_reservation_id` -- checked here
    against this run's own `close_reservation_id_owner_all` space (loaded-
    or-deterministic), never the wrong table's `entry_reservation_id`
    space the previous shared catch-all domain list used for *both*
    tables indiscriminately. A candidate's own real, deterministic
    `close_reservation_id` is genuine evidence despite the row's own
    `trigger_key` column being corrupted/unrelated."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-legacy-close-owner")
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    expected_child_spec_id = build_expected_child_spec_id(client_order_id, "stop_child")
    close_reservation_id = build_oto_close_reservation_id(expected_child_spec_id)
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, filled_quantity, "
            "remaining_quantity, released_quantity, state, claimed_client_order_id, "
            "created_at, expires_at, claimed_at, expected_client_order_id, "
            "client_order_id_scheme, client_order_id_scheme_version, "
            "identity_source_type, identity_source_id) "
            "VALUES (?, 'trg-unrelated-legacy-close-owner', 'pe-legacy-close-unrelated', "
            "'protective_stop', ?, ?, 0, 2, 100, 100, 0, 100, 0, 'CLAIMED', ?, ?, ?, ?, ?, "
            "'legacy_migration_v1', 1, 'legacy_migration', ?)",
            (
                close_reservation_id,
                _STRATEGY_ID,
                _SYMBOL,
                "co-legacy-close-unrelated",
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
                _epoch_us(_BASE_TIME),
                "co-legacy-close-unrelated",
                close_reservation_id,
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_close_reservation_oto_expected_child_identity_source_marks_authority(
    tmp_path: Path,
):
    """Independent review, Finding 1: a claimed `'oto_expected_child'` type
    on `close_reservations` is the normal, everyday production shape every
    OTO-protected FILLED entry's protective-stop reservation carries
    (`oto_protection_store.py`'s own `_materialize_close_and_stop`: `UPDATE
    close_reservations SET ... identity_source_type = 'oto_expected_child',
    identity_source_id = ?`, bound to `expected['expected_child_spec_id']`)
    -- never corruption. Checked here against this run's own `expected_
    child_spec_id` space, despite the row's own `trigger_key` and `close_
    reservation_id` (PK) columns both being corrupted/unrelated, so only
    the identity_source path attributes it. A wholly unrelated, clean
    bystander candidate is swept in the identical call and must stay
    broker-inert -- proving this row is routed to its own real owner,
    never a global fail-closed poisoning of every candidate in the call
    (the exact defect this finding fixes: before routing `oto_expected_
    child` to its own domain, this everyday production row fell through
    to the unknown-type branch and marked *every* candidate, bystander
    included)."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    bystander = _fresh_identity(2)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, bystander.trigger_key)
    _insert_trigger(conn, "trg-unrelated-oto-child-owner")
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    expected_child_spec_id = build_expected_child_spec_id(client_order_id, "stop_child")
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, filled_quantity, "
            "remaining_quantity, released_quantity, state, claimed_client_order_id, "
            "created_at, expires_at, claimed_at, expected_client_order_id, "
            "client_order_id_scheme, client_order_id_scheme_version, "
            "identity_source_type, identity_source_id) "
            "VALUES ('cr-oto-child-unrelated-pk', 'trg-unrelated-oto-child-owner', "
            "'pe-oto-child-unrelated', 'protective_stop', ?, ?, 0, 2, 100, 100, 0, 100, 0, "
            "'CLAIMED', ?, ?, ?, ?, ?, 'oto_child_v1', 1, 'oto_expected_child', ?)",
            (
                _STRATEGY_ID,
                _SYMBOL,
                "co-oto-child-unrelated",
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
                _epoch_us(_BASE_TIME),
                "co-oto-child-unrelated",
                expected_child_spec_id,
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity, bystander])
    assert index.is_broker_inert(identity.trigger_key) is False
    assert index.is_broker_inert(bystander.trigger_key) is True


def test_close_reservation_oto_expected_child_unrelated_identity_source_never_marks_authority(
    tmp_path: Path,
):
    """Negative control: an `'oto_expected_child'` row whose own `identity_
    source_id` names a genuinely different, unrelated `expected_child_spec_
    id` (never this candidate's own) must never mark authority -- proving
    the new routing checks the claimed type's own real domain, never a
    catch-all that accepts any `oto_expected_child`-typed row regardless of
    whose child it actually names."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-oto-child-other-owner")
    unrelated_expected_child_spec_id = build_expected_child_spec_id(
        "co-genuinely-different-unrelated-parent", "stop_child"
    )
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, filled_quantity, "
            "remaining_quantity, released_quantity, state, claimed_client_order_id, "
            "created_at, expires_at, claimed_at, expected_client_order_id, "
            "client_order_id_scheme, client_order_id_scheme_version, "
            "identity_source_type, identity_source_id) "
            "VALUES ('cr-oto-child-other-unrelated-pk', 'trg-unrelated-oto-child-other-owner', "
            "'pe-oto-child-other-unrelated', 'protective_stop', ?, ?, 0, 2, 100, 100, 0, 100, 0, "
            "'CLAIMED', ?, ?, ?, ?, ?, 'oto_child_v1', 1, 'oto_expected_child', ?)",
            (
                _STRATEGY_ID,
                _SYMBOL,
                "co-oto-child-other-unrelated",
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
                _epoch_us(_BASE_TIME),
                "co-oto-child-other-unrelated",
                unrelated_expected_child_spec_id,
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is True


def test_entry_reservation_oto_expected_child_identity_source_marks_authority(
    tmp_path: Path,
):
    """Defense-in-depth: `entry_reservations`' own schema CHECK never
    permits `identity_source_type = 'oto_expected_child'` in real operation
    (only `close_reservations`' protective-stop rows carry it) -- but this
    module's own per-table identity-source routing must still attribute it
    correctly by its real `expected_child_spec_id`, not treat it as an
    unknown/fail-closed type, should this shape ever appear here (a future
    schema widening, or corruption). Constructed via `PRAGMA ignore_check_
    constraints` -- the schema itself ordinarily forbids this exact
    combination on `entry_reservations`. A wholly unrelated, clean
    bystander candidate is swept in the identical call and must stay
    broker-inert -- proving scoped, not global, attribution."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    bystander = _fresh_identity(2)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, bystander.trigger_key)
    _insert_trigger(conn, "trg-unrelated-entry-oto-child-owner")
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    expected_child_spec_id = build_expected_child_spec_id(client_order_id, "stop_child")
    conn.execute("PRAGMA ignore_check_constraints = ON")
    with _bypass_triggers(conn, ("trg_entry_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
            "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
            "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
            "state, created_at, expires_at, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, identity_source_type, identity_source_id) "
            "VALUES ('er-entry-oto-child-unrelated', 'trg-unrelated-entry-oto-child-owner', "
            "?, ?, 0, 2, 2, 100, 100, 10000, 1000000, 10000, 'RESERVED', ?, ?, "
            "'tb-entry-oto-child-unrelated', 'oto_child_v1', 1, "
            "'oto_expected_child', ?)",
            (
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
                expected_child_spec_id,
            ),
        )
    conn.execute("PRAGMA ignore_check_constraints = OFF")
    conn.commit()
    index = _index_for(conn, [identity, bystander])
    assert index.is_broker_inert(identity.trigger_key) is False
    assert index.is_broker_inert(bystander.trigger_key) is True


def test_reservation_unknown_identity_source_type_fails_closed_for_every_candidate(
    tmp_path: Path,
):
    """Independent review, Finding 1 (regression guard): a row whose own
    `identity_source_type` names none of the *four* schema-permitted values
    (never `oto_expected_child` itself, which is now a known, individually-
    routed type) is still corruption this module cannot positively resolve
    -- every candidate in this call is still marked as carrying authority.
    Constructed via `PRAGMA ignore_check_constraints` (the schema's own
    CHECK ordinarily forbids any fifth literal here) -- proving the reader-
    side fail-closed contract still holds for a row the schema itself could
    never normally produce, even after widening the known-type set."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    unrelated_identity = _fresh_identity(2)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, unrelated_identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-unknown-type-owner")
    conn.execute("PRAGMA ignore_check_constraints = ON")
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, filled_quantity, "
            "remaining_quantity, released_quantity, state, claimed_client_order_id, "
            "created_at, expires_at, claimed_at, expected_client_order_id, "
            "client_order_id_scheme, client_order_id_scheme_version, "
            "identity_source_type, identity_source_id) "
            "VALUES ('cr-unknown-identity-source-type', 'trg-unrelated-unknown-type-owner', "
            "'pe-unknown-identity-source-type-unrelated', 'protective_stop', ?, ?, 0, 2, 100, "
            "100, 0, 100, 0, 'CLAIMED', ?, ?, ?, ?, ?, 'bogus_scheme_v1', 1, "
            "'bogus_identity_source_type', ?)",
            (
                _STRATEGY_ID,
                _SYMBOL,
                "co-unknown-identity-source-type-unrelated",
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
                _epoch_us(_BASE_TIME),
                "co-unknown-identity-source-type-unrelated",
                "opaque-unresolvable-identity-source-id",
            ),
        )
    conn.execute("PRAGMA ignore_check_constraints = OFF")
    conn.commit()
    index = _index_for(conn, [identity, unrelated_identity])
    assert index.is_broker_inert(identity.trigger_key) is False
    assert index.is_broker_inert(unrelated_identity.trigger_key) is False


def test_handoff_strategy_exit_close_reservation_id_marks_authority(tmp_path: Path):
    """Finding 3: a handoff's own governing `strategy_exit_close_
    reservation_id` naming a candidate's own real (loaded, non-OTO-
    deterministic) close_reservation_id is real authority."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    real_close_reservation_id = "cr-real-strategy-exit-for-handoff"
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
            "created_at, expires_at) "
            "VALUES (?, ?, 'pe-handoff-unrelated', 'strategy_exit', ?, ?, 0, 2, 100, 100, "
            "100, 'RESERVED', ?, ?)",
            (
                real_close_reservation_id,
                identity.trigger_key,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    _insert_hostile_protective_exit_handoff(
        conn,
        handoff_id="handoff-strategy-exit-unrelated",
        strategy_exit_close_reservation_id=real_close_reservation_id,
        superseded_close_reservation_id="cr-superseded-unrelated",
        protective_stop_id="ps-handoff-unrelated",
        parent_entry_client_order_id="co-handoff-parent-unrelated",
        target_client_order_id="co-handoff-target-unrelated",
        replacement_client_order_id="co-handoff-replacement-unrelated",
        position_episode_id="pe-handoff-position-unrelated",
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_handoff_protective_stop_id_marks_authority(tmp_path: Path):
    """Finding 3: a handoff's own `protective_stop_id` naming a candidate's
    own real (loaded, non-OTO) protective stop is real authority."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    real_stop_id = "ps-real-for-handoff-protective-stop"
    _insert_minimal_protective_stop(
        conn,
        protective_stop_id=real_stop_id,
        parent_entry_reservation_id=entry_reservation_id,
        position_episode_id="pe-handoff-stop-unrelated",
        close_reservation_id="cr-handoff-stop-unrelated",
    )
    _insert_hostile_protective_exit_handoff(
        conn,
        handoff_id="handoff-protective-stop-unrelated",
        strategy_exit_close_reservation_id="cr-strategy-exit-unrelated-2",
        superseded_close_reservation_id="cr-superseded-unrelated-2",
        protective_stop_id=real_stop_id,
        parent_entry_client_order_id="co-handoff-parent-unrelated-2",
        target_client_order_id="co-handoff-target-unrelated-2",
        replacement_client_order_id="co-handoff-replacement-unrelated-2",
        position_episode_id="pe-handoff-position-unrelated-2",
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_hold_safety_authorization_linked_close_reservation_id_marks_authority(tmp_path: Path):
    """Finding 3: `hold_safety_authorizations.linked_close_reservation_id`
    naming a candidate's own real close_reservation_id is real authority,
    independent of the safety-authorization row's own trigger_key/self-id."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-linked-cr-owner")
    real_close_reservation_id = "cr-real-linked-to-safety"
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
            "created_at, expires_at) "
            "VALUES (?, ?, 'pe-linked-cr-unrelated', 'strategy_exit', ?, ?, 0, 2, 100, 100, "
            "100, 'RESERVED', ?, ?)",
            (
                real_close_reservation_id,
                identity.trigger_key,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    with _bypass_triggers(
        conn,
        (
            "trg_safety_authorization_insert_shape",
            "trg_safety_authorization_creation_relationships",
        ),
    ):
        conn.execute(
            "INSERT INTO hold_safety_authorizations (safety_authorization_id, hold_id, "
            "trigger_key, position_episode_id, strategy_id, symbol, side, order_type, "
            "purpose, quantity_scale, quantity_increment_scaled, instrument_policy_hash, "
            "initial_unprotected_quantity, max_authorized_quantity, creation_evidence_json, "
            "creation_evidence_hash, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, authorized_at, expires_at, "
            "linked_close_reservation_id, consumed_close_reservation_id, "
            "consumed_client_order_id, consumed_at, expired_at, expiration_reason, state) "
            "VALUES ('sa-linked-cr-unrelated', 'hold-linked-cr-unrelated', "
            "'trg-unrelated-linked-cr-owner', 'pe-linked-cr-sa-unrelated', ?, ?, 'sell', "
            "'stop', 'emergency_exit', 0, 1, ?, 100, 100, '{}', ?, "
            "'tb-linked-cr-expected-unrelated', 'safety_authorization_v1', 1, ?, ?, ?, "
            "NULL, NULL, NULL, NULL, NULL, 'AUTHORIZED')",
            (
                _STRATEGY_ID,
                _SYMBOL,
                _fake_hash("linked-cr-policy"),
                _fake_hash("linked-cr-evidence"),
                _epoch_us(_BASE_TIME),
                _epoch_us(_BASE_TIME + timedelta(minutes=5)),
                real_close_reservation_id,
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_cpa_marks_authority_even_when_cpa_row_missing(
    tmp_path: Path,
):
    """Finding 4: an operator action can target `contingent_protective_
    authorizations` by the candidate's own deterministic CPA id even when
    no such row exists at all (a missing/corrupt target row) -- attribution
    here never depends on the target row existing, only on the schema's
    own recorded `(target_table, target_id)` pair."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    cpa_id = f"cpa-{entry_reservation_id}"
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-cpa-missing-row', 'CLEAR_INTEGRITY_BLOCK', "
        "'contingent_protective_authorizations', ?, 'hostile fixture', "
        "'hostile-operator', ?)",
        (cpa_id, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_fills_marks_authority(tmp_path: Path):
    """Finding 4: an operator action can target `fills` by a genuinely
    loaded fill_id belonging to a candidate's own order."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    canonical_identity = build_canonical_identity(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    fill_id = _insert_genuine_fill(
        conn, client_order_id=client_order_id, canonical_identity=canonical_identity
    )
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-fill', 'CLEAR_INTEGRITY_BLOCK', 'fills', ?, "
        "'hostile fixture', 'hostile-operator', ?)",
        (fill_id, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_trigger_by_deterministic_trigger_id_marks_authority(
    tmp_path: Path,
):
    """`operator_actions.target_table`/`target_id` is not schema-restricted
    -- an operator action can target the `triggers` table itself. `triggers`'
    own real primary key is `trigger_id` (`schema.py`: `trigger_id TEXT
    PRIMARY KEY`, `trigger_key TEXT NOT NULL UNIQUE` -- a sibling column,
    never the PK itself), deterministic as `f"trg-id-{trigger_key}"`
    (`_insert_trigger` above uses the identical scheme every real writer
    does). The candidate carries no other authority-conferring row at all
    (the identical clean baseline `test_clean_candidate_is_broker_inert`
    proves is otherwise broker-inert) -- only this `operator_actions` row,
    naming the candidate's own real `trigger_id`, must flip it."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-trigger', 'CLEAR_INTEGRITY_BLOCK', 'triggers', ?, "
        "'hostile fixture', 'hostile-operator', ?)",
        (f"trg-id-{identity.trigger_key}", _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_trigger_by_trigger_key_never_marks_authority(
    tmp_path: Path,
):
    """Negative control (regression guard): `triggers.trigger_key` is only
    UNIQUE, never the table's own primary key -- a real `operator_actions`
    row can only ever genuinely target a `triggers` row by its real
    `trigger_id`. An operator action naming this candidate's own
    `trigger_key` (never its `trigger_id`) as `target_id` for
    `target_table = 'triggers'` must never mark authority by itself --
    proving the mapping is keyed to the table's real primary key, not the
    column that merely happens to be present, and guarding against a
    regression back to the wrong `trigger_key`-keyed mapping."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-trigger-key-negative-control', 'CLEAR_INTEGRITY_BLOCK', "
        "'triggers', ?, 'hostile fixture', 'hostile-operator', ?)",
        (identity.trigger_key, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is True


def test_operator_action_targeting_deterministic_identity_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-entry-reservation', 'CLEAR_INTEGRITY_BLOCK', "
        "'entry_reservations', ?, 'hostile fixture', 'hostile-operator', ?)",
        (entry_reservation_id, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_evaluation_log_by_evaluation_id_marks_authority(
    tmp_path: Path,
):
    """Finding 2 (regression): `risk_decision_evaluation_log`'s own real
    primary key is `evaluation_id`, never `trigger_key` -- an operator
    action can only ever genuinely target this table by a real, loaded
    `evaluation_id`. Proves the earlier wrong-domain attribution (which
    used `trigger_key_owner`) is fixed: a candidate's own trigger_key
    itself must never match here."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    conn.execute(
        "INSERT INTO risk_decision_evaluation_log "
        "(evaluation_id, trigger_key, outcome, detail_json, evaluated_at) "
        "VALUES ('eval-real-for-operator-action', ?, 'FINAL_POLICY_REJECTED', '{}', ?)",
        (identity.trigger_key, _BASE_TIME.isoformat()),
    )
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-evaluation-log', 'CLEAR_INTEGRITY_BLOCK', "
        "'risk_decision_evaluation_log', 'eval-real-for-operator-action', "
        "'hostile fixture', 'hostile-operator', ?)",
        (_BASE_TIME.isoformat(),),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_evaluation_log_by_trigger_key_never_marks_authority(
    tmp_path: Path,
):
    """Finding 2 (regression, negative side): an operator action naming
    this exact candidate's own `trigger_key` as the `target_id` for
    `risk_decision_evaluation_log` must never mark authority -- that
    table's own real primary key is `evaluation_id`, and no real row in
    this table is ever keyed by a bare trigger_key value."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-evaluation-log-wrong-domain', 'CLEAR_INTEGRITY_BLOCK', "
        "'risk_decision_evaluation_log', ?, 'hostile fixture', 'hostile-operator', ?)",
        (identity.trigger_key, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is True


def test_operator_action_targeting_evaluation_evidence_marks_authority(tmp_path: Path):
    """Finding 2: an operator action can target `risk_evaluation_evidence`
    by the candidate's own real (loaded) attempt_id -- that table's own
    real primary key, 1:1 with its owning attempt."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    with _bypass_triggers(conn, ("trg_attempt_insert_shape",)):
        conn.execute(
            "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, "
            "ownership_token, state, acquisition_result, claimed_at, lease_expires_at, "
            "finalized_at, outcome, failure_reason, counts_toward_evidence_limit, "
            "observed_terminal_evaluation_id, provenance_verified, finalization_detail_json) "
            "VALUES ('attempt-real-for-evidence-operator-action', ?, 1, "
            "'own-evidence-operator-action', 'CLAIMED', NULL, ?, ?, NULL, NULL, NULL, 0, "
            "NULL, NULL, NULL)",
            (
                identity.trigger_key,
                _epoch_us(_BASE_TIME),
                _epoch_us(_BASE_TIME + timedelta(minutes=5)),
            ),
        )
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-evaluation-evidence', 'CLEAR_INTEGRITY_BLOCK', "
        "'risk_evaluation_evidence', 'attempt-real-for-evidence-operator-action', "
        "'hostile fixture', 'hostile-operator', ?)",
        (_BASE_TIME.isoformat(),),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_execution_plan_step_marks_authority(tmp_path: Path):
    """Finding 2: an operator action can target `execution_plan_steps` by
    the candidate's own real (loaded) step_id."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    conn.execute(
        "INSERT INTO execution_plans (plan_id, trigger_key, created_at, state) "
        "VALUES ('plan-real-for-step-operator-action', ?, ?, 'ACTIVE')",
        (identity.trigger_key, _BASE_TIME.isoformat()),
    )
    conn.execute(
        "INSERT INTO execution_plan_steps (step_id, plan_id, step_index, step_type, "
        "idempotency_key, required_reservation_id, required_reservation_kind, state, "
        "max_permitted_quantity, price_constraints_json, success_evidence_json, "
        "retry_count, updated_at) "
        "VALUES ('step-real-for-operator-action', 'plan-real-for-step-operator-action', 0, "
        "'SUBMIT_ENTRY', 'idem-step-operator-action', NULL, NULL, 'PENDING', NULL, NULL, "
        "NULL, 0, ?)",
        (_BASE_TIME.isoformat(),),
    )
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-execution-plan-step', 'CLEAR_INTEGRITY_BLOCK', "
        "'execution_plan_steps', 'step-real-for-operator-action', 'hostile fixture', "
        "'hostile-operator', ?)",
        (_BASE_TIME.isoformat(),),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_cancellation_intent_marks_authority(tmp_path: Path):
    """Finding 2: an operator action can target `cancellation_intents` by
    the candidate's own real (loaded) cancellation_intent_id."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    conn.execute(
        "INSERT INTO cancellation_intents (cancellation_intent_id, target_client_order_id, "
        "step_id, state, requested_at, broker_ack_at, resolved_at, resolution_evidence_json, "
        "resolved_by) "
        "VALUES ('ci-real-for-operator-action', ?, NULL, 'REQUESTED', ?, NULL, NULL, NULL, "
        "NULL)",
        (client_order_id, _BASE_TIME.isoformat()),
    )
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-cancellation-intent', 'CLEAR_INTEGRITY_BLOCK', "
        "'cancellation_intents', 'ci-real-for-operator-action', 'hostile fixture', "
        "'hostile-operator', ?)",
        (_BASE_TIME.isoformat(),),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_safety_consumption_evidence_marks_authority(
    tmp_path: Path,
):
    """Finding 2: an operator action can target `safety_consumption_
    evidence` by the candidate's own real (loaded) consumption_evidence_id."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    hold_id = build_control_liquidation_hold_id(identity.trigger_key)
    safety_authorization_id = build_safety_authorization_id(hold_id)
    with _bypass_triggers(
        conn,
        (
            "trg_safety_authorization_insert_shape",
            "trg_safety_authorization_creation_relationships",
        ),
    ):
        conn.execute(
            "INSERT INTO hold_safety_authorizations (safety_authorization_id, hold_id, "
            "trigger_key, position_episode_id, strategy_id, symbol, side, order_type, "
            "purpose, quantity_scale, quantity_increment_scaled, instrument_policy_hash, "
            "initial_unprotected_quantity, max_authorized_quantity, creation_evidence_json, "
            "creation_evidence_hash, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, authorized_at, expires_at, "
            "linked_close_reservation_id, consumed_close_reservation_id, "
            "consumed_client_order_id, consumed_at, expired_at, expiration_reason, state) "
            "VALUES (?, ?, ?, 'pe-sce-operator-action-unrelated', ?, ?, 'sell', 'stop', "
            "'emergency_exit', 0, 1, ?, 100, 100, '{}', ?, 'tb-sce-operator-action-expected', "
            "'safety_authorization_v1', 1, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, "
            "'AUTHORIZED')",
            (
                safety_authorization_id,
                hold_id,
                identity.trigger_key,
                _STRATEGY_ID,
                _SYMBOL,
                _fake_hash("sce-operator-action-policy"),
                _fake_hash("sce-operator-action-evidence"),
                _epoch_us(_BASE_TIME),
                _epoch_us(_BASE_TIME + timedelta(minutes=5)),
            ),
        )
    with _bypass_triggers(
        conn,
        (
            "trg_safety_consumption_evidence_insert_shape",
            "trg_safety_consumption_evidence_relational_compatibility",
            "trg_safety_consumption_evidence_reciprocal_consumption",
        ),
    ):
        conn.execute(
            "INSERT INTO safety_consumption_evidence (consumption_evidence_id, "
            "safety_authorization_id, linked_close_reservation_id, attempt_number, "
            "account_snapshot_identity, exposure_ledger_snapshot_identity, "
            "current_open_long_quantity, competing_obligations_json, "
            "protective_coverage_json, cancellation_ambiguity_json, instrument_policy_hash, "
            "authorization_maximum, computed_safely_closable_quantity, "
            "final_quantized_quantity, quantity_scale, quantity_increment_scaled, "
            "computed_at, valid_until_at, canonical_evidence_json, canonical_evidence_hash, "
            "verifier_version, verifier_status, consumed_by_close_reservation_id, "
            "consumed_at) "
            "VALUES ('sce-real-for-operator-action', ?, 'cr-sce-operator-action-unrelated', "
            "1, ?, ?, 100, '{}', '{}', '{}', ?, 100, 100, 100, 0, 1, ?, ?, '{}', ?, 1, "
            "'VERIFIED', NULL, NULL)",
            (
                safety_authorization_id,
                _fake_hash("sce-operator-action-account"),
                _fake_hash("sce-operator-action-exposure"),
                _fake_hash("sce-operator-action-policy"),
                _epoch_us(_BASE_TIME),
                _epoch_us(_BASE_TIME + timedelta(minutes=10)),
                _fake_hash("sce-operator-action-canonical"),
            ),
        )
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-safety-consumption-evidence', 'CLEAR_INTEGRITY_BLOCK', "
        "'safety_consumption_evidence', 'sce-real-for-operator-action', 'hostile fixture', "
        "'hostile-operator', ?)",
        (_BASE_TIME.isoformat(),),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_migration_anomaly_archive_marks_authority(tmp_path: Path):
    """Finding 2: an operator action can target `migration_anomaly_archive`
    by the candidate's own real (loaded) archive_id."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    captured_at_us = int(_BASE_TIME.timestamp() * 1_000_000)
    conn.execute(
        "INSERT INTO migration_anomaly_archive (archive_id, original_table, "
        "original_primary_key, original_row_json, migration_version, validator_version, "
        "anomaly_reason, transformation_applied, canonical_evidence_hash, captured_at) "
        "VALUES ('archive-real-for-operator-action', 'entry_reservations', ?, '{}', "
        "'phase_7b_v1', '1', 'trigger_relationship_unresolvable', "
        "'ARCHIVED_IDENTITY_UNRESOLVABLE', ?, ?)",
        (entry_reservation_id, _fake_hash("archive-operator-action"), captured_at_us),
    )
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-archive', 'CLEAR_INTEGRITY_BLOCK', "
        "'migration_anomaly_archive', 'archive-real-for-operator-action', "
        "'hostile fixture', 'hostile-operator', ?)",
        (_BASE_TIME.isoformat(),),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


# ---------------------------------------------------------------------------
# execution_batches: every JSON projection, replay-mode regression, malformed
# fail-closed.
# ---------------------------------------------------------------------------


def _canonical_batch_json(**fields: object) -> str:
    return json.dumps(fields, sort_keys=True, separators=(",", ":"))


def _insert_execution_batch(
    conn: sqlite3.Connection,
    *,
    accepted_order_ids: list[str] = [],
    accepted_fill_ids: list[str] = [],
    newly_applied_fill_ids: list[str] = [],
    materialized_episode_ids: list[str] = [],
    materialized_protective_stop_ids: list[str] = [],
    closed_episode_ids: list[str] = [],
    corrupt: bool = False,
    event_at: datetime | None = None,
    input_fingerprint_seed: str = "input",
) -> None:
    created_at = (event_at or _BASE_TIME).isoformat()
    event_at = (event_at or _BASE_TIME).isoformat()
    protection_expires_at = (_BASE_TIME + timedelta(hours=1)).isoformat()
    input_fingerprint = _fake_hash(input_fingerprint_seed)
    payload = {
        "accepted_fill_ids": sorted(set(accepted_fill_ids)),
        "accepted_order_ids": sorted(set(accepted_order_ids)),
        "closed_episode_ids": sorted(set(closed_episode_ids)),
        "created_at": created_at,
        "event_at": event_at,
        "input_fingerprint": input_fingerprint,
        "materialized_episode_ids": sorted(set(materialized_episode_ids)),
        "materialized_protective_stop_ids": sorted(set(materialized_protective_stop_ids)),
        "newly_applied_fill_ids": sorted(set(newly_applied_fill_ids)),
        "protection_expires_at": protection_expires_at,
    }
    canonical_json = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    # batch_id is always the *original* content's own hash -- a corrupted
    # row's own batch_id was itself computed honestly at write time; the
    # corruption below happens to canonical_json alone (e.g. bit rot, a
    # partial rewrite), which is exactly the shape `_receipt_from_row` must
    # catch by disagreement, never by a mismatched batch_id alone.
    batch_id = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
    if corrupt:
        corrupted_payload = dict(payload, input_fingerprint=_fake_hash("corrupted"))
        canonical_json = json.dumps(corrupted_payload, sort_keys=True, separators=(",", ":"))
    insert_sql = (
        "INSERT INTO execution_batches (batch_id, canonical_json, accepted_order_ids_json, "
        "accepted_fill_ids_json, newly_applied_fill_ids_json, materialized_episode_ids_json, "
        "materialized_protective_stop_ids_json, closed_episode_ids_json, created_at, event_at, "
        "input_fingerprint, protection_expires_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    insert_params = (
        batch_id,
        canonical_json,
        json.dumps(payload["accepted_order_ids"]),
        json.dumps(payload["accepted_fill_ids"]),
        json.dumps(payload["newly_applied_fill_ids"]),
        json.dumps(payload["materialized_episode_ids"]),
        json.dumps(payload["materialized_protective_stop_ids"]),
        json.dumps(payload["closed_episode_ids"]),
        created_at,
        event_at,
        input_fingerprint,
        protection_expires_at,
    )
    if corrupt:
        # `trg_execution_batches_content_binding` enforces batch_id ==
        # sha256(canonical_json) at write time -- a genuinely corrupted-at-
        # rest row (bit rot, a partial disk write) could never pass through
        # this trigger to begin with, so constructing one here requires the
        # identical bypass every other hostile fixture in this module uses.
        with _bypass_triggers(conn, ("trg_execution_batches_content_binding",)):
            conn.execute(insert_sql, insert_params)
    else:
        conn.execute(insert_sql, insert_params)


def _insert_genuine_fill(
    conn: sqlite3.Connection, *, client_order_id: str, canonical_identity: str
) -> str:
    """Inserts a real `orders` row and a real `fills` row against it, and
    returns the fill's own broker-opaque `fill_id` -- the only way a
    genuine `accepted_fill_ids`/`newly_applied_fill_ids` domain value can
    ever be produced (fill_id is never deterministic)."""
    _insert_minimal_order(
        conn, client_order_id=client_order_id, canonical_identity=canonical_identity
    )
    fill_id = f"fill-{client_order_id}"
    conn.execute(
        "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
        "VALUES (?, ?, ?, 'buy', 100, 10000, ?)",
        (fill_id, client_order_id, _SYMBOL, _BASE_TIME.isoformat()),
    )
    return fill_id


def _insert_hostile_protective_exit_handoff(
    conn: sqlite3.Connection,
    *,
    handoff_id: str,
    strategy_exit_close_reservation_id: str,
    superseded_close_reservation_id: str,
    protective_stop_id: str,
    parent_entry_client_order_id: str,
    target_client_order_id: str,
    replacement_client_order_id: str,
    position_episode_id: str,
) -> None:
    with _bypass_triggers(conn, ("trg_protective_exit_handoffs_prepared_shape",)):
        conn.execute(
            "INSERT INTO protective_exit_handoffs (handoff_id, "
            "strategy_exit_close_reservation_id, superseded_close_reservation_id, "
            "protective_stop_id, position_episode_id, parent_entry_client_order_id, "
            "strategy_id, symbol, quantity_scale, price_scale, replacement_quantity_scaled, "
            "target_client_order_id, target_broker_order_id, target_order_type, "
            "target_time_in_force, target_stop_price_scaled, target_limit_price_scaled, "
            "replacement_client_order_id, state, prepared_at, resolved_at, "
            "reconciliation_json, ambiguity_reconciled_at, ambiguity_reconciliation_json, "
            "canonical_json, content_hash) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 2, 100, ?, 'broker-handoff-unrelated', "
            "'stop', 'day', 9000, NULL, ?, 'PREPARED', ?, NULL, NULL, NULL, NULL, '{}', ?)",
            (
                handoff_id,
                strategy_exit_close_reservation_id,
                superseded_close_reservation_id,
                protective_stop_id,
                position_episode_id,
                parent_entry_client_order_id,
                _STRATEGY_ID,
                _SYMBOL,
                target_client_order_id,
                replacement_client_order_id,
                _BASE_TIME.isoformat(),
                _fake_hash(handoff_id),
            ),
        )


def test_batch_newly_applied_fill_ids_marks_authority(tmp_path: Path):
    """The prior `replay=True` call zeroed `newly_applied_fill_ids` after
    verifying it, so a candidate identity mentioned only in that one
    projection was invisible. Uses a genuine, loaded `fill_id` -- never a
    `client_order_id` masquerading as one -- since `fill_id` is broker-
    opaque and never deterministic."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    canonical_identity = build_canonical_identity(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    fill_id = _insert_genuine_fill(
        conn, client_order_id=client_order_id, canonical_identity=canonical_identity
    )
    _insert_execution_batch(conn, newly_applied_fill_ids=[fill_id])
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_batch_accepted_order_ids_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    _insert_execution_batch(conn, accepted_order_ids=[client_order_id])
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_batch_accepted_fill_ids_marks_authority_via_genuine_fill(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    canonical_identity = build_canonical_identity(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    fill_id = _insert_genuine_fill(
        conn, client_order_id=client_order_id, canonical_identity=canonical_identity
    )
    _insert_execution_batch(conn, accepted_fill_ids=[fill_id])
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_batch_accepted_fill_id_orphan_oto_child_marks_authority(tmp_path: Path):
    """Orphan child fills must map through the deterministic parent-> child
    identity chain: `expected_child_spec_id` (deterministic from the
    candidate's own trigger_key) -> `oto_children.child_client_order_id`
    (real, broker-assigned) -> `fills.fill_id` (real, broker-opaque) --
    never a directly-deterministic fill_id, which cannot exist."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    expected_child_spec_id = build_expected_child_spec_id(client_order_id, "stop_child")
    child_client_order_id = "co-real-oto-child-unrelated"
    _insert_minimal_order(
        conn, client_order_id=child_client_order_id, canonical_identity="ci-oto-child-unrelated"
    )
    conn.execute(
        "INSERT INTO oto_children (expected_child_spec_id, child_client_order_id, resolved_at, "
        "last_nested_check_at, reconciliation_evidence_json) "
        "VALUES (?, ?, ?, NULL, NULL)",
        (expected_child_spec_id, child_client_order_id, _BASE_TIME.isoformat()),
    )
    fill_id = "fill-oto-child-unrelated"
    conn.execute(
        "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, price, filled_at) "
        "VALUES (?, ?, ?, 'sell', 100, 10000, ?)",
        (fill_id, child_client_order_id, _SYMBOL, _BASE_TIME.isoformat()),
    )
    _insert_execution_batch(conn, accepted_fill_ids=[fill_id])
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_batch_materialized_episode_id_deterministic_oto_marks_authority(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    oto_position_episode_id = build_oto_position_episode_id(client_order_id)
    _insert_execution_batch(conn, materialized_episode_ids=[oto_position_episode_id])
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_batch_closed_episode_id_loaded_non_oto_marks_authority(tmp_path: Path):
    """A non-OTO-parented episode's own `position_episode_id` is real but
    never deterministic -- discoverable only by loading `position_episodes`
    via the candidate's own deterministic `entry_reservation_id` as
    `opening_entry_reservation_id`."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    real_episode_id = "pe-real-non-oto-episode"
    with _bypass_triggers(
        conn,
        (
            "trg_position_episode_opening_evidence_insert_validation",
            "trg_position_episode_opening_links_entry_reservation",
        ),
    ):
        conn.execute(
            "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, "
            "opened_at, closed_at, state, max_attributed_quantity_reached, quantity_scale, "
            "actual_avg_entry_price, price_scale, opening_entry_reservation_id, "
            "opening_fill_id) "
            "VALUES (?, ?, ?, ?, NULL, 'OPEN', 100, 0, 10000, 2, ?, NULL)",
            (
                real_episode_id,
                _SYMBOL,
                _STRATEGY_ID,
                _BASE_TIME.isoformat(),
                entry_reservation_id,
            ),
        )
    _insert_execution_batch(conn, closed_episode_ids=[real_episode_id])
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_batch_materialized_protective_stop_id_deterministic_oto_marks_authority(
    tmp_path: Path,
):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    expected_child_spec_id = build_expected_child_spec_id(client_order_id, "stop_child")
    protective_stop_id = build_oto_protective_stop_id(expected_child_spec_id)
    _insert_execution_batch(conn, materialized_protective_stop_ids=[protective_stop_id])
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_batch_materialized_protective_stop_id_loaded_marks_authority(tmp_path: Path):
    """A protective stop minted outside the OTO-attached scheme (e.g.
    `post_fill_best_effort_broker_stop`) carries a real but non-
    deterministic `protective_stop_id` -- discoverable only by loading
    `protective_stops` via the candidate's own deterministic
    `entry_reservation_id` as `parent_entry_reservation_id`."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    real_stop_id = "ps-real-non-oto-stop"
    _insert_minimal_protective_stop(
        conn,
        protective_stop_id=real_stop_id,
        parent_entry_reservation_id=entry_reservation_id,
        position_episode_id="pe-unrelated-for-loaded-stop",
        close_reservation_id="cr-unrelated-for-loaded-stop",
    )
    _insert_execution_batch(conn, materialized_protective_stop_ids=[real_stop_id])
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_batch_wrong_domain_identity_never_marks_authority(tmp_path: Path):
    """A reservation/entry identity mentioned only in `materialized_
    episode_ids` (a domain it never legitimately occupies) must never mark
    authority -- proof that domain separation is real, not merely
    documented."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    _insert_execution_batch(conn, materialized_episode_ids=[entry_reservation_id])
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is True


def test_batch_malformed_row_fails_closed_for_every_candidate(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    other_identity = _fresh_identity(2)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, other_identity.trigger_key)
    client_order_id = generate_client_order_id(
        other_identity.strategy_id,
        other_identity.symbol,
        other_identity.side,
        other_identity.decision_time,
    )
    _insert_execution_batch(conn, accepted_order_ids=[client_order_id], corrupt=True)
    conn.commit()
    index = _index_for(conn, [identity, other_identity])
    assert index.is_broker_inert(identity.trigger_key) is False
    assert index.is_broker_inert(other_identity.trigger_key) is False


# ---------------------------------------------------------------------------
# Codex review (second pass): previously-missed persisted alternate-owner
# columns, the missing trigger_signal_envelopes operator_actions mapping,
# and the risk_last_trade_outcome false-positive fix.
# ---------------------------------------------------------------------------


def test_entry_reservation_position_episode_id_marks_authority(tmp_path: Path):
    """Codex review: `entry_reservations.position_episode_id` is a real,
    independent alternate-owner column -- a corrupted `trigger_key` and
    corrupted `entry_reservation_id` (PK) must never hide a row still
    naming this candidate's own real (deterministic OTO) episode."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-er-episode-owner")
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    oto_position_episode_id = build_oto_position_episode_id(client_order_id)
    with _bypass_triggers(conn, ("trg_entry_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, "
            "position_episode_id, strategy_id, symbol, quantity_scale, price_scale, "
            "money_scale, original_quantity, remaining_quantity, max_limit_price, "
            "original_notional, original_risk_amount, state, created_at, expires_at) "
            "VALUES ('er-unrelated-episode-owner', 'trg-unrelated-er-episode-owner', ?, "
            "?, ?, 0, 2, 2, 100, 100, 10000, 1000000, 10000, 'RESERVED', ?, ?)",
            (
                oto_position_episode_id,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_close_reservation_position_episode_id_marks_authority(tmp_path: Path):
    """Codex review: `close_reservations.position_episode_id` (NOT NULL)
    is a real, independent alternate-owner column -- a corrupted `trigger_
    key` and corrupted `close_reservation_id` (PK) must never hide a row
    still naming this candidate's own real (deterministic OTO) episode."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-cr-episode-owner")
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    oto_position_episode_id = build_oto_position_episode_id(client_order_id)
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
            "created_at, expires_at) "
            "VALUES ('cr-unrelated-episode-owner', 'trg-unrelated-cr-episode-owner', ?, "
            "'protective_stop', ?, ?, 0, 2, 100, 100, 100, 'RESERVED', ?, ?)",
            (
                oto_position_episode_id,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_close_reservation_safety_authorization_id_marks_authority(tmp_path: Path):
    """Codex review: `close_reservations.safety_authorization_id` (an
    additive Phase 7B column) is a real, independent alternate-owner
    column -- a corrupted `trigger_key` and corrupted `close_reservation_
    id` (PK) must never hide a row still naming this candidate's own real
    deterministic safety authorization."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-cr-safety-owner")
    hold_id = build_control_liquidation_hold_id(identity.trigger_key)
    safety_authorization_id = build_safety_authorization_id(hold_id)
    with _bypass_triggers(
        conn,
        (
            "trg_close_reservation_insert_shape",
            "trg_close_reservation_link_safety_authorization",
        ),
    ):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, safety_authorization_id, reservation_kind, strategy_id, "
            "symbol, quantity_scale, price_scale, requested_quantity, granted_quantity, "
            "remaining_quantity, state, created_at, expires_at) "
            "VALUES ('cr-unrelated-safety-owner', 'trg-unrelated-cr-safety-owner', "
            "'pe-unrelated-safety-owner', ?, 'protective_stop', ?, ?, 0, 2, 100, 100, 100, "
            "'RESERVED', ?, ?)",
            (
                safety_authorization_id,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_oto_expected_children_contingent_authorization_id_marks_authority(tmp_path: Path):
    """Codex review: `oto_expected_children.contingent_authorization_id`
    (NOT NULL) is a real, independent alternate-owner column -- a
    corrupted `expected_child_spec_id` (PK) and corrupted `parent_client_
    order_id` must never hide a row still naming this candidate's own real
    deterministic CPA."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    cpa_id = f"cpa-{entry_reservation_id}"
    conn.execute(
        "INSERT INTO oto_expected_children (expected_child_spec_id, parent_client_order_id, "
        "contingent_authorization_id, symbol, side, max_quantity, quantity_scale, "
        "stop_price, price_scale, order_type, time_in_force, created_at) "
        "VALUES ('xec-unrelated-cpa-owner', 'co-unrelated-cpa-owner', ?, ?, 'sell', 100, 0, "
        "9000, 2, 'stop', 'day', ?)",
        (cpa_id, _SYMBOL, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_executable_entry_spec_canonical_identity_marks_authority(tmp_path: Path):
    """Codex review: `executable_entry_specs.canonical_identity` is a
    real, independent alternate-owner column -- exactly like `orders.
    canonical_identity` -- a corrupted `trigger_key`/`entry_reservation_
    id`/`spec_id` (PK) must never hide a row still naming this candidate's
    own real canonical identity."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-spec-canonical-owner")
    canonical_identity = build_canonical_identity(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    with _bypass_triggers(conn, ("trg_executable_entry_specs_relationship_shape",)):
        conn.execute(
            "INSERT INTO executable_entry_specs (spec_id, trigger_key, verdict_id, "
            "verdict_hash, entry_reservation_id, contingent_authorization_id, "
            "parent_client_order_id, canonical_identity, strategy_id, symbol, "
            "quantity_scale, price_scale, entry_quantity_scaled, entry_limit_price_scaled, "
            "protective_stop_price_scaled, time_in_force, canonical_json, spec_hash, "
            "created_at) "
            "VALUES ('xes-unrelated-canonical-owner', 'trg-unrelated-spec-canonical-owner', "
            "'verdict-spec-canonical-unrelated', ?, 'er-spec-canonical-unrelated', "
            "'cpa-spec-canonical-unrelated', 'co-spec-canonical-unrelated', ?, ?, ?, 0, 2, "
            "100, 10000, 9000, 'DAY', '{}', ?, ?)",
            (
                _fake_hash("verdict-hash-canonical"),
                canonical_identity,
                _STRATEGY_ID,
                _SYMBOL,
                _fake_hash("spec-hash-canonical"),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_executable_entry_protective_spec_canonical_identity_marks_authority(tmp_path: Path):
    """Codex review: `executable_entry_protective_specs.canonical_
    identity` is a real, independent alternate-owner column, exactly like
    its sibling `executable_entry_specs.canonical_identity` above."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-pspec-canonical-owner")
    canonical_identity = build_canonical_identity(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    with _bypass_triggers(conn, ("trg_executable_entry_protective_specs_relationship_shape",)):
        conn.execute(
            "INSERT INTO executable_entry_protective_specs (spec_id, trigger_key, "
            "verdict_id, verdict_hash, entry_reservation_id, contingent_authorization_id, "
            "parent_client_order_id, canonical_identity, strategy_id, symbol, "
            "quantity_scale, price_scale, entry_quantity_scaled, entry_limit_price_scaled, "
            "protective_stop_price_scaled, entry_time_in_force, protective_order_type, "
            "protective_limit_price_scaled, policy_buffer_bps, "
            "config_policy_schema_version, config_policy_hash, canonical_json, spec_hash, "
            "created_at) "
            "VALUES ('xep-unrelated-canonical-owner', "
            "'trg-unrelated-pspec-canonical-owner', 'verdict-pspec-canonical-unrelated', "
            "?, 'er-pspec-canonical-unrelated', 'cpa-pspec-canonical-unrelated', "
            "'co-pspec-canonical-unrelated', ?, ?, ?, 0, 2, 100, 10000, 9000, 'day', "
            "'stop', NULL, 50, 2, ?, '{}', ?, ?)",
            (
                _fake_hash("verdict-hash-pcanonical"),
                canonical_identity,
                _STRATEGY_ID,
                _SYMBOL,
                _fake_hash("policy-hash-pcanonical"),
                _fake_hash("spec-hash-pcanonical"),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_hold_safety_authorization_hold_id_marks_authority(tmp_path: Path):
    """Codex review: `hold_safety_authorizations.hold_id` (NOT NULL) is a
    real, independent alternate-owner column -- a corrupted `trigger_key`
    must never hide a row still naming this candidate's own real
    deterministic hold_id."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-hsa-hold-owner")
    hold_id = build_control_liquidation_hold_id(identity.trigger_key)
    with _bypass_triggers(
        conn,
        (
            "trg_safety_authorization_insert_shape",
            "trg_safety_authorization_creation_relationships",
        ),
    ):
        conn.execute(
            "INSERT INTO hold_safety_authorizations (safety_authorization_id, hold_id, "
            "trigger_key, position_episode_id, strategy_id, symbol, side, order_type, "
            "purpose, quantity_scale, quantity_increment_scaled, instrument_policy_hash, "
            "initial_unprotected_quantity, max_authorized_quantity, creation_evidence_json, "
            "creation_evidence_hash, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, authorized_at, expires_at, "
            "linked_close_reservation_id, consumed_close_reservation_id, "
            "consumed_client_order_id, consumed_at, expired_at, expiration_reason, state) "
            "VALUES ('sa-unrelated-hold-owner', ?, 'trg-unrelated-hsa-hold-owner', "
            "'pe-unrelated-hold-owner', ?, ?, 'sell', 'stop', 'emergency_exit', 0, 1, ?, 100, "
            "100, '{}', ?, 'tb-unrelated-hold-owner', 'safety_authorization_v1', 1, ?, ?, "
            "NULL, NULL, NULL, NULL, NULL, NULL, 'AUTHORIZED')",
            (
                hold_id,
                _STRATEGY_ID,
                _SYMBOL,
                _fake_hash("hold-owner-policy"),
                _fake_hash("hold-owner-evidence"),
                _epoch_us(_BASE_TIME),
                _epoch_us(_BASE_TIME + timedelta(minutes=5)),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_hold_safety_authorization_position_episode_id_marks_authority(tmp_path: Path):
    """Codex review: `hold_safety_authorizations.position_episode_id`
    (NOT NULL) is a real, independent alternate-owner column -- a
    corrupted `trigger_key` must never hide a row still naming this
    candidate's own real (deterministic OTO) episode."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_trigger(conn, "trg-unrelated-hsa-episode-owner")
    client_order_id = generate_client_order_id(
        identity.strategy_id, identity.symbol, identity.side, identity.decision_time
    )
    oto_position_episode_id = build_oto_position_episode_id(client_order_id)
    with _bypass_triggers(
        conn,
        (
            "trg_safety_authorization_insert_shape",
            "trg_safety_authorization_creation_relationships",
        ),
    ):
        conn.execute(
            "INSERT INTO hold_safety_authorizations (safety_authorization_id, hold_id, "
            "trigger_key, position_episode_id, strategy_id, symbol, side, order_type, "
            "purpose, quantity_scale, quantity_increment_scaled, instrument_policy_hash, "
            "initial_unprotected_quantity, max_authorized_quantity, creation_evidence_json, "
            "creation_evidence_hash, expected_client_order_id, client_order_id_scheme, "
            "client_order_id_scheme_version, authorized_at, expires_at, "
            "linked_close_reservation_id, consumed_close_reservation_id, "
            "consumed_client_order_id, consumed_at, expired_at, expiration_reason, state) "
            "VALUES ('sa-unrelated-episode-owner', 'hold-unrelated-episode-owner', "
            "'trg-unrelated-hsa-episode-owner', ?, ?, ?, 'sell', 'stop', 'emergency_exit', "
            "0, 1, ?, 100, 100, '{}', ?, 'tb-unrelated-episode-owner', "
            "'safety_authorization_v1', 1, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, "
            "'AUTHORIZED')",
            (
                oto_position_episode_id,
                _STRATEGY_ID,
                _SYMBOL,
                _fake_hash("episode-owner-policy"),
                _fake_hash("episode-owner-evidence"),
                _epoch_us(_BASE_TIME),
                _epoch_us(_BASE_TIME + timedelta(minutes=5)),
            ),
        )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_handoff_position_episode_id_marks_authority_via_loaded_non_oto_episode(
    tmp_path: Path,
):
    """Codex review: `protective_exit_handoffs.position_episode_id` must
    be checked against the *combined* deterministic-or-loaded `episode_
    owner` -- never the deterministic-only OTO map alone. A real handoff
    naming this candidate's own genuinely loaded (non-OTO-parented, but
    intact) episode was previously invisible here."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    real_episode_id = "pe-real-non-oto-handoff-episode"
    with _bypass_triggers(
        conn,
        (
            "trg_position_episode_opening_evidence_insert_validation",
            "trg_position_episode_opening_links_entry_reservation",
        ),
    ):
        conn.execute(
            "INSERT INTO position_episodes (position_episode_id, symbol, strategy_id, "
            "opened_at, closed_at, state, max_attributed_quantity_reached, quantity_scale, "
            "actual_avg_entry_price, price_scale, opening_entry_reservation_id, "
            "opening_fill_id) "
            "VALUES (?, ?, ?, ?, ?, 'CLOSED', 100, 0, 10000, 2, ?, NULL)",
            (
                real_episode_id,
                _SYMBOL,
                _STRATEGY_ID,
                _BASE_TIME.isoformat(),
                (_BASE_TIME + timedelta(hours=1)).isoformat(),
                entry_reservation_id,
            ),
        )
    _insert_hostile_protective_exit_handoff(
        conn,
        handoff_id="handoff-non-oto-episode-unrelated",
        strategy_exit_close_reservation_id="cr-handoff-non-oto-unrelated",
        superseded_close_reservation_id="cr-superseded-non-oto-unrelated",
        protective_stop_id="ps-handoff-non-oto-unrelated",
        parent_entry_client_order_id="co-handoff-non-oto-parent-unrelated",
        target_client_order_id="co-handoff-non-oto-target-unrelated",
        replacement_client_order_id="co-handoff-non-oto-replacement-unrelated",
        position_episode_id=real_episode_id,
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_operator_action_targeting_trigger_signal_envelope_marks_authority(tmp_path: Path):
    """Codex review: `trigger_signal_envelopes` (PK `trigger_key`) was
    missing entirely from the `operator_actions` table -> owner-domain
    mapping -- an operator action targeting it by the candidate's own real
    trigger_key was previously invisible."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-trigger-signal-envelope', 'CLEAR_INTEGRITY_BLOCK', "
        "'trigger_signal_envelopes', ?, 'hostile fixture', 'hostile-operator', ?)",
        (identity.trigger_key, _BASE_TIME.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_risk_last_trade_outcome_well_formed_unrelated_predecessor_marks_authority(
    tmp_path: Path,
):
    """Capital-safety adjudication: the prior "genuine unrelated historical
    episode" excusal is removed entirely. A `risk_last_trade_outcome` row
    for this exact `(strategy_id, symbol)` that cannot be resolved through
    `episode_owner` remains downstream authority regardless of its claimed
    closed episode/chronology -- even a fully genuine, well-formed,
    completely-authenticated `strategy_exit` closure graph for a wholly
    different trigger/reservation is deliberately never excused. This is
    deliberately conservative: independent architecture review found no
    production writer for `risk_last_trade_outcome`, so this only affects
    legacy/test-inserted rows, never real capital activity."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1, side=OrderSide.SELL)
    _insert_trigger(conn, identity.trigger_key)
    closed_at = identity.decision_time - timedelta(hours=1)
    _insert_complete_unrelated_episode(
        conn,
        position_episode_id="pe-well-formed-unrelated-predecessor",
        entry_reservation_id="er-well-formed-unrelated-predecessor",
        closed_at=closed_at,
    )
    conn.execute(
        "INSERT INTO risk_last_trade_outcome (strategy_id, symbol, position_episode_id, "
        "realized_pnl, risk_amount, money_scale, closed_at) "
        "VALUES (?, ?, 'pe-well-formed-unrelated-predecessor', 100, 50, 2, ?)",
        (_STRATEGY_ID, _SYMBOL, closed_at.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_risk_last_trade_outcome_well_formed_protective_stop_predecessor_marks_authority(
    tmp_path: Path,
):
    """Same adjudication for a genuine `protective_stop` closure graph: a
    fully authenticated protective-stop closure is just as deliberately
    never excused as a `strategy_exit` closure."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1, side=OrderSide.SELL)
    _insert_trigger(conn, identity.trigger_key)
    closed_at = identity.decision_time - timedelta(hours=1)
    _insert_complete_unrelated_episode(
        conn,
        position_episode_id="pe-well-formed-protective-stop-predecessor",
        entry_reservation_id="er-well-formed-protective-stop-predecessor",
        closed_at=closed_at,
        close_reservation_kind="protective_stop",
    )
    conn.execute(
        "INSERT INTO risk_last_trade_outcome (strategy_id, symbol, position_episode_id, "
        "realized_pnl, risk_amount, money_scale, closed_at) "
        "VALUES (?, ?, 'pe-well-formed-protective-stop-predecessor', 100, 50, 2, ?)",
        (_STRATEGY_ID, _SYMBOL, closed_at.isoformat()),
    )
    conn.commit()
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


# ---------------------------------------------------------------------------
# fetch_unique_entry_reservation_for_trigger: cardinality, opposite-side
# collision, routine protective_stop non-collision.
# ---------------------------------------------------------------------------


def _insert_entry_reservation(
    conn, *, entry_reservation_id: str, trigger_key: str, state: str = "RESERVED"
):
    conn.execute(
        "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, strategy_id, "
        "symbol, quantity_scale, price_scale, money_scale, original_quantity, "
        "remaining_quantity, max_limit_price, original_notional, original_risk_amount, "
        "state, created_at, expires_at) "
        "VALUES (?, ?, ?, ?, 0, 2, 2, 100, 100, 10000, 1000000, 10000, ?, ?, ?)",
        (
            entry_reservation_id,
            trigger_key,
            _STRATEGY_ID,
            _SYMBOL,
            state,
            _BASE_TIME.isoformat(),
            _BASE_TIME.isoformat(),
        ),
    )


def test_fetch_unique_entry_reservation_succeeds_on_single_row(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_entry_reservation(
        conn, entry_reservation_id="er-single", trigger_key=identity.trigger_key
    )
    conn.commit()
    row = fetch_unique_entry_reservation_for_trigger(conn, identity.trigger_key)
    assert row is not None
    assert row["entry_reservation_id"] == "er-single"


def test_fetch_unique_entry_reservation_rejects_duplicate_rows(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_entry_reservation(
        conn, entry_reservation_id="er-dup-1", trigger_key=identity.trigger_key
    )
    _insert_entry_reservation(
        conn, entry_reservation_id="er-dup-2", trigger_key=identity.trigger_key
    )
    conn.commit()
    assert fetch_unique_entry_reservation_for_trigger(conn, identity.trigger_key) is None


def test_fetch_unique_entry_reservation_rejects_opposite_side_strategy_exit_collision(
    tmp_path: Path,
):
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_entry_reservation(
        conn, entry_reservation_id="er-collision", trigger_key=identity.trigger_key
    )
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
            "created_at, expires_at) "
            "VALUES ('cr-collision', ?, 'pe-unrelated', 'strategy_exit', ?, ?, 0, 2, 100, 100, "
            "100, 'RESERVED', ?, ?)",
            (
                identity.trigger_key,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    assert fetch_unique_entry_reservation_for_trigger(conn, identity.trigger_key) is None


def test_fetch_unique_entry_reservation_ignores_routine_protective_stop_reservation(
    tmp_path: Path,
):
    """Regression test for the false-positive fixed this round: a
    `protective_stop`-kind `close_reservations` row sharing the ENTER's own
    trigger_key is routine (the OTO-attached stop, not an independent
    strategy signal) and must never be treated as a collision."""
    conn = _migrated_connection(tmp_path)
    identity = _fresh_identity(1)
    _insert_trigger(conn, identity.trigger_key)
    _insert_entry_reservation(
        conn, entry_reservation_id="er-routine", trigger_key=identity.trigger_key
    )
    with _bypass_triggers(conn, ("trg_close_reservation_insert_shape",)):
        conn.execute(
            "INSERT INTO close_reservations (close_reservation_id, trigger_key, "
            "position_episode_id, reservation_kind, strategy_id, symbol, quantity_scale, "
            "price_scale, requested_quantity, granted_quantity, remaining_quantity, state, "
            "created_at, expires_at) "
            "VALUES ('cr-routine-stop', ?, 'pe-unrelated', 'protective_stop', ?, ?, 0, 2, 100, "
            "100, 100, 'RESERVED', ?, ?)",
            (
                identity.trigger_key,
                _STRATEGY_ID,
                _SYMBOL,
                _BASE_TIME.isoformat(),
                _BASE_TIME.isoformat(),
            ),
        )
    conn.commit()
    row = fetch_unique_entry_reservation_for_trigger(conn, identity.trigger_key)
    assert row is not None
    assert row["entry_reservation_id"] == "er-routine"


# ---------------------------------------------------------------------------
# Current-policy identity: V1 vs V2 same-RiskConfig different hash,
# unsupported evaluator, independent per-leg corruption.
# ---------------------------------------------------------------------------


def test_v1_and_v2_canonical_policies_hash_differently_for_equal_risk_config(tmp_path: Path):
    """Finding 4's own root cause: two different policy schema versions can
    both reconstruct an equal `RiskConfig` -- proving `policy_hash`, not
    `RiskConfig ==`, is the correct disambiguator."""
    risk_config = load_risk_config(DEFAULT_CONFIG_DIR)
    v1 = build_canonical_policy(
        risk_config,
        SUPPORTED_RISK_EVALUATOR_VERSION,
        schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1,
    )
    v2 = build_canonical_policy(
        risk_config,
        SUPPORTED_RISK_EVALUATOR_VERSION,
        schema_version=POLICY_CONTENT_SCHEMA_VERSION_V2,
    )
    assert v1.risk_config == v2.risk_config
    assert v1.policy_hash != v2.policy_hash


def _insert_policy_evidence(
    conn: sqlite3.Connection, *, trigger_key: str, canonical, decision_time: datetime
) -> None:
    conn.execute(
        "INSERT INTO risk_policy_snapshots (policy_hash, schema_version, evaluator_version, "
        "canonical_policy_json, first_recorded_at) VALUES (?, ?, ?, ?, ?) "
        "ON CONFLICT(policy_hash) DO NOTHING",
        (
            canonical.policy_hash,
            canonical.schema_version,
            canonical.evaluator_version,
            canonical.canonical_policy_json,
            _BASE_TIME.isoformat(),
        ),
    )
    template = {
        "schema_version": 1,
        "strategy_id": _STRATEGY_ID,
        "symbol": _SYMBOL,
        "timeframe": {"amount": 1, "unit": "day", "anchor": "session_open"},
        "action": "ENTER_LONG",
        "decision_time": decision_time.isoformat(),
        "reason": "authority-index policy fixture",
    }
    payload_json = json.dumps(template, sort_keys=True, separators=(",", ":"))
    payload_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
    conn.execute(
        "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
        "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
        "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
        "VALUES (?, 1, ?, ?, 'ENTER_LONG', ?, '1d:session_open', ?, ?, ?, ?, ?, ?)",
        (
            trigger_key,
            _STRATEGY_ID,
            _SYMBOL,
            decision_time.isoformat(),
            _fake_hash(f"bar-{trigger_key}"),
            payload_json,
            payload_hash,
            canonical.policy_hash,
            (decision_time + timedelta(hours=1)).isoformat(),
            decision_time.isoformat(),
        ),
    )


def _valid_policy_graph(conn: sqlite3.Connection, *, trigger_key: str, decision_time: datetime):
    _insert_trigger(conn, trigger_key)
    current = build_canonical_policy(
        load_risk_config(DEFAULT_CONFIG_DIR),
        SUPPORTED_RISK_EVALUATOR_VERSION,
        schema_version=POLICY_CONTENT_SCHEMA_VERSION_V2,
    )
    _insert_policy_evidence(
        conn, trigger_key=trigger_key, canonical=current, decision_time=decision_time
    )
    return current


def test_both_legs_share_current_policy_identity_true_for_matching_current_hash(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    enter_identity = _fresh_identity(1)
    exit_identity = _fresh_identity(2, side=OrderSide.SELL)
    _valid_policy_graph(
        conn, trigger_key=enter_identity.trigger_key, decision_time=enter_identity.decision_time
    )
    _valid_policy_graph(
        conn, trigger_key=exit_identity.trigger_key, decision_time=exit_identity.decision_time
    )
    conn.commit()
    index = _index_for(conn, [enter_identity, exit_identity])
    assert (
        both_legs_share_current_policy_identity(
            conn,
            enter_trigger_key=enter_identity.trigger_key,
            exit_trigger_key=exit_identity.trigger_key,
            index=index,
        )
        is True
    )


def test_both_legs_share_current_policy_identity_false_for_stale_schema_v1(tmp_path: Path):
    """A leg persisted under the older V1 schema -- even with an identical
    `RiskConfig` reconstruction -- must never match the current V2
    authoritative hash."""
    conn = _migrated_connection(tmp_path)
    enter_identity = _fresh_identity(1)
    exit_identity = _fresh_identity(2, side=OrderSide.SELL)
    _insert_trigger(conn, enter_identity.trigger_key)
    stale_v1 = build_canonical_policy(
        load_risk_config(DEFAULT_CONFIG_DIR),
        SUPPORTED_RISK_EVALUATOR_VERSION,
        schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1,
    )
    _insert_policy_evidence(
        conn,
        trigger_key=enter_identity.trigger_key,
        canonical=stale_v1,
        decision_time=enter_identity.decision_time,
    )
    _valid_policy_graph(
        conn, trigger_key=exit_identity.trigger_key, decision_time=exit_identity.decision_time
    )
    conn.commit()
    index = _index_for(conn, [enter_identity, exit_identity])
    assert (
        both_legs_share_current_policy_identity(
            conn,
            enter_trigger_key=enter_identity.trigger_key,
            exit_trigger_key=exit_identity.trigger_key,
            index=index,
        )
        is False
    )


def test_both_legs_share_current_policy_identity_false_when_exit_leg_missing_evidence(
    tmp_path: Path,
):
    """Independent corruption on each leg: a wholly-missing/corrupt
    persisted policy on either leg alone must fail closed."""
    conn = _migrated_connection(tmp_path)
    enter_identity = _fresh_identity(1)
    exit_identity = _fresh_identity(2, side=OrderSide.SELL)
    _valid_policy_graph(
        conn, trigger_key=enter_identity.trigger_key, decision_time=enter_identity.decision_time
    )
    _insert_trigger(conn, exit_identity.trigger_key)  # no envelope/policy evidence at all
    conn.commit()
    index = _index_for(conn, [enter_identity, exit_identity])
    assert (
        both_legs_share_current_policy_identity(
            conn,
            enter_trigger_key=enter_identity.trigger_key,
            exit_trigger_key=exit_identity.trigger_key,
            index=index,
        )
        is False
    )


# ---------------------------------------------------------------------------
# Bounded preload: chunking below a low SQLITE_LIMIT_VARIABLE_NUMBER, and
# instrumented query-count evidence at real 640-trigger/320-pair scale.
# ---------------------------------------------------------------------------


def test_preload_respects_a_low_sqlite_variable_limit(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 512)
    assert _sql_variable_limit(conn) == 512
    identities = [_fresh_identity(i) for i in range(640)]
    for identity in identities:
        _insert_trigger(conn, identity.trigger_key)
    conn.commit()
    counter = QueryCounter()
    index = _index_for(conn, identities, query_counter=counter)
    for identity in identities:
        assert index.is_broker_inert(identity.trigger_key) is True
    # Every table swept at least once, chunked into ceil(640/512) = 2 chunks
    # rather than one query per candidate (640 queries) or a single
    # over-limit query that would raise OperationalError.
    assert counter.queries > 0
    assert counter.queries < 640


def test_query_count_does_not_scale_linearly_with_candidate_count(tmp_path: Path):
    """Finding 6: "state only the complexity actually proven" -- doubling
    the candidate count at a fixed variable limit must not double the query
    count (each table is still swept in the same small number of chunks),
    proving the O(tables * chunks) bound rather than O(candidates)."""
    conn = _migrated_connection(tmp_path)
    small = [_fresh_identity(i) for i in range(20)]
    large = [_fresh_identity(i) for i in range(320)]
    for identity in large:
        _insert_trigger(conn, identity.trigger_key)
    conn.commit()
    small_counter = QueryCounter()
    _index_for(conn, small, query_counter=small_counter)
    large_counter = QueryCounter()
    _index_for(conn, large, query_counter=large_counter)
    # 16x more candidates (320 vs 20) must not produce anywhere near 16x
    # more queries -- both stay within the same single-chunk regime under
    # this connection's real (default, >=999) variable limit.
    assert large_counter.queries <= small_counter.queries * 2


def test_320_pair_scale_all_inert_candidates_stay_broker_inert(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identities = []
    for i in range(320):
        identities.append(_fresh_identity(2 * i, side=OrderSide.BUY))
        identities.append(_fresh_identity(2 * i + 1, side=OrderSide.SELL))
    for identity in identities:
        _insert_trigger(conn, identity.trigger_key)
    conn.commit()
    counter = QueryCounter()
    index = _index_for(conn, identities, query_counter=counter)
    for identity in identities:
        assert index.is_broker_inert(identity.trigger_key) is True
    assert counter.queries < len(identities)


@pytest.mark.parametrize("limit", [1, 2])
def test_preload_never_exceeds_the_actual_connection_limit(tmp_path: Path, limit: int):
    """Finding (SQL limit floor): `_execute_in_chunks`'s prior `max(1,
    limit - prefix_count)` floor still submitted `prefix_count + 1`
    bindings when `limit - prefix_count <= 0` (e.g. `limit=1` with one
    archive-table prefix parameter binds 2 total, exceeding the real
    limit of 1). At `limit=1`/`limit=2` -- both below or at the single
    fixed prefix parameter the archive/operator-action sweeps always bind
    -- every query this preload issues must never bind more than `limit`
    parameters. `sqlite3` itself is the enforcer: `conn.execute` raises
    `sqlite3.OperationalError: too many SQL variables` the instant a
    single statement is bound beyond the real, live-configured limit, so a
    clean run (no exception) at these degenerate limits is itself the
    proof, not merely an assumption."""
    conn = _migrated_connection(tmp_path)
    identities = [_fresh_identity(i) for i in range(5)]
    for identity in identities:
        _insert_trigger(conn, identity.trigger_key)
    marked = identities[0]
    entry_reservation_id = build_entry_reservation_id(marked.trigger_key)
    captured_at_us = int(_BASE_TIME.timestamp() * 1_000_000)
    conn.execute(
        "INSERT INTO migration_anomaly_archive (archive_id, original_table, "
        "original_primary_key, original_row_json, migration_version, validator_version, "
        "anomaly_reason, transformation_applied, canonical_evidence_hash, captured_at) "
        "VALUES ('archive-limit-floor', 'entry_reservations', ?, '{}', 'phase_7b_v1', '1', "
        "'trigger_relationship_unresolvable', 'ARCHIVED_IDENTITY_UNRESOLVABLE', ?, ?)",
        (entry_reservation_id, _fake_hash("archive-limit-floor"), captured_at_us),
    )
    conn.commit()
    # The limit is only lowered once every fixture row is durably written --
    # this test proves the *preload*, not this fixture's own setup, respects
    # the degenerate limit.
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, limit)
    assert _sql_variable_limit(conn) == limit
    counter = QueryCounter()
    index = _index_for(conn, identities, query_counter=counter)
    assert index.is_broker_inert(marked.trigger_key) is False
    for identity in identities[1:]:
        assert index.is_broker_inert(identity.trigger_key) is True
    assert counter.queries > 0


def test_preload_never_exceeds_the_actual_connection_limit_at_640_scale(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identities = [_fresh_identity(i) for i in range(640)]
    for identity in identities:
        _insert_trigger(conn, identity.trigger_key)
    marked = identities[-1]
    entry_reservation_id = build_entry_reservation_id(marked.trigger_key)
    captured_at_us = int(_BASE_TIME.timestamp() * 1_000_000)
    conn.execute(
        "INSERT INTO migration_anomaly_archive (archive_id, original_table, "
        "original_primary_key, original_row_json, migration_version, validator_version, "
        "anomaly_reason, transformation_applied, canonical_evidence_hash, captured_at) "
        "VALUES ('archive-limit-floor-640', 'entry_reservations', ?, '{}', 'phase_7b_v1', "
        "'1', 'trigger_relationship_unresolvable', 'ARCHIVED_IDENTITY_UNRESOLVABLE', ?, ?)",
        (entry_reservation_id, _fake_hash("archive-limit-floor-640"), captured_at_us),
    )
    conn.commit()
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 1)
    assert _sql_variable_limit(conn) == 1
    counter = QueryCounter()
    index = _index_for(conn, identities, query_counter=counter)
    assert index.is_broker_inert(marked.trigger_key) is False
    assert index.is_broker_inert(identities[0].trigger_key) is True
    assert counter.queries > 0


# ---------------------------------------------------------------------------
# Shared minimal-row helpers.
# ---------------------------------------------------------------------------


def _insert_minimal_order(
    conn: sqlite3.Connection, *, client_order_id: str, canonical_identity: str
) -> None:
    conn.execute(
        "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, side, "
        "quantity, order_type, time_in_force, status, limit_price, stop_price, "
        "broker_order_id, filled_quantity, filled_avg_price, submitted_at, updated_at, "
        "created_at) "
        "VALUES (?, ?, ?, ?, 'buy', 100, 'limit', 'day', 'new', 10000, NULL, "
        "'broker-hostile', 0, NULL, ?, ?, ?)",
        (
            client_order_id,
            canonical_identity,
            _STRATEGY_ID,
            _SYMBOL,
            _BASE_TIME.isoformat(),
            _BASE_TIME.isoformat(),
            _BASE_TIME.isoformat(),
        ),
    )


def _insert_minimal_protective_stop(
    conn: sqlite3.Connection,
    *,
    protective_stop_id: str,
    parent_entry_reservation_id: str,
    position_episode_id: str,
    close_reservation_id: str,
) -> None:
    conn.execute(
        "INSERT INTO protective_stops (protective_stop_id, position_episode_id, "
        "parent_entry_reservation_id, close_reservation_id, protection_mode, state, "
        "stop_price, limit_price, price_scale, covered_quantity, quantity_scale, updated_at) "
        "VALUES (?, ?, ?, ?, 'oto_stop_attached', 'PENDING_ENTRY_FILL', 9000, NULL, 2, 0, 0, ?)",
        (
            protective_stop_id,
            position_episode_id,
            parent_entry_reservation_id,
            close_reservation_id,
            _BASE_TIME.isoformat(),
        ),
    )


# ---------------------------------------------------------------------------
# Terminal policy-rejected ENTER excusal: `authenticate_terminal_policy_
# rejected_enter` -- the pair-local fallback for a genuine duplicate ENTER
# the real risk pipeline evaluated and durably rejected every time (the
# root cause of the ongoing real-BTC-replay capital-safety blocker: a
# strategy re-dispatching ENTER_LONG every bar while already positioned
# elsewhere leaves behind a real, terminal risk_evaluation_attempts/
# admission_verdicts pair -- genuine downstream authority by the module's
# own comprehensive index, but zero capital exposure).
# ---------------------------------------------------------------------------

_REJECTED_GUARD_FINDING = {
    "guard": "broker_snapshot_authority",
    "passed": False,
    "detail": "hostile fixture",
}

# The *other* genuine `FINAL_POLICY_REJECTED` shape (attempt-6 remediation):
# every guard through `atr_evidence_authority`/`atr_stop_sizing` passed
# (real ATR evidence was acquired), and the candidate was rejected only on
# `position_limits`, the next guard in `ADMISSION_GUARD_SEQUENCE`. Neither
# `atr_evidence_authority` nor `atr_stop_sizing` may ever be the failing
# (last) entry -- `_GUARDS_NEVER_PERSISTED_AS_FAILED` -- so this is the
# shortest valid prefix with real ATR evidence present.
_REJECTED_AFTER_ATR_GUARD_FINDINGS: tuple[dict[str, object], ...] = (
    {"guard": "broker_snapshot_authority", "passed": True, "detail": "ok"},
    {"guard": "account_exclusivity", "passed": True, "detail": "ok"},
    {"guard": "control_state", "passed": True, "detail": "ok"},
    {"guard": "daily_loss_guard", "passed": True, "detail": "ok"},
    {"guard": "drawdown_guard", "passed": True, "detail": "ok"},
    {"guard": "atr_evidence_authority", "passed": True, "detail": "ok"},
    {"guard": "atr_stop_sizing", "passed": True, "detail": "ok"},
    {
        "guard": "position_limits",
        "passed": False,
        "detail": "hostile fixture: rejected on position limits after ATR sizing",
    },
)


def _genuine_atr_evidence_kwargs(trigger_key: str, decision_time: datetime) -> dict[str, object]:
    """A coherent, real ATR-evidence bundle for `_insert_terminal_policy_
    rejected_enter`: `atr_evidence_acquired_at` one second before
    `evaluated_at` (`decision_time + 1s`), well inside `MAX_ATR_EVIDENCE_
    AGE`, paired with `_REJECTED_AFTER_ATR_GUARD_FINDINGS` so the guard
    sequence and the ATR fields agree, exactly as production always writes
    them together."""
    return {
        "atr_evidence_identity": _fake_hash(f"atr-evidence-{trigger_key}"),
        "atr_evidence_acquired_at": decision_time,
        "atr_stable_evidence_identity": _fake_hash(f"atr-stable-{trigger_key}"),
        "guard_findings": _REJECTED_AFTER_ATR_GUARD_FINDINGS,
    }


def _insert_terminal_policy_rejected_enter(
    conn: sqlite3.Connection,
    *,
    trigger_key: str,
    decision_time: datetime,
    policy,
    strategy_id: str = _STRATEGY_ID,
    symbol: str = _SYMBOL,
    attempt_id: str | None = None,
    rejection_reason: str = "hostile fixture: duplicate entry while already positioned",
    atr_evidence_identity: str | None = None,
    atr_evidence_acquired_at: datetime | None = None,
    atr_stable_evidence_identity: str | None = None,
    guard_findings: tuple[dict[str, object], ...] | None = None,
) -> dict[str, str]:
    """Inserts a genuine, hash-consistent terminal COMMITTED/SUCCESS/
    FINAL_POLICY_REJECTED `risk_evaluation_attempts` row and its bound
    REJECTED `admission_verdicts`/`risk_evaluation_evidence` rows -- built
    through the identical `_build_canonical_verdict_content` production's
    own `RiskContextService` uses to write this exact shape, never a hand-
    rolled approximation. `policy` is a `build_canonical_policy(...)` result
    (see `_valid_policy_graph`); the caller is responsible for `trigger_key`
    already having a matching `triggers`/`trigger_signal_envelopes` row at
    that same policy_hash. Returns `{"attempt_id", "verdict_id",
    "verdict_hash"}` for hostile variants to corrupt precisely.

    `atr_evidence_identity`/`atr_evidence_acquired_at`/`atr_stable_evidence_
    identity` (all `None` by default, preserving every existing caller's own
    REJECTED-before-ATR shape byte-for-byte) model the *other* genuine
    production shape `_reject_with_candidate`/`_finalize_rejection`
    (`risk_context_service.py`) also writes: a candidate rejected by a guard
    that runs *after* ATR sizing already completed. Supplying all three
    together bakes the real values into `canonical_json`/`verdict_hash` --
    exactly like production -- and inserts the matching `admission_verdict_
    atr_evidence`/`admission_verdict_atr_stable_identity` companion rows, so
    `reconstruct_and_authenticate_admission_verdict_row` reproduces a
    genuinely coherent verdict, never a tampered mismatch.

    `guard_findings` (a tuple of `{"guard", "passed", "detail"}` dicts,
    defaulting to the single-entry `_REJECTED_GUARD_FINDING` -- rejected at
    the very first guard, before ATR ever ran) must be an exact, positional
    prefix of `ADMISSION_GUARD_SEQUENCE` with a real `atr_evidence_
    authority=True` entry at its own fixed sequence position whenever
    `atr_evidence_identity` is supplied -- `_CanonicalVerdictPayload`'s own
    domain validator otherwise refuses the reconstruction outright."""
    attempt_id = attempt_id or f"attempt-{trigger_key}"
    guard_findings_dicts = guard_findings or (_REJECTED_GUARD_FINDING,)
    evaluated_at = decision_time + timedelta(seconds=1)
    finalized_at_us = _exact_epoch_microseconds(evaluated_at)
    finalization_detail_json = json.dumps(
        {"evaluated_at": evaluated_at.isoformat()}, sort_keys=True, separators=(",", ":")
    )
    with _bypass_triggers(conn, ("trg_attempt_insert_shape",)):
        conn.execute(
            "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, "
            "ownership_token, state, acquisition_result, claimed_at, lease_expires_at, "
            "finalized_at, outcome, failure_reason, counts_toward_evidence_limit, "
            "observed_terminal_evaluation_id, provenance_verified, finalization_detail_json) "
            "VALUES (?, ?, 1, ?, 'COMMITTED', 'SUCCESS', ?, ?, ?, 'FINAL_POLICY_REJECTED', "
            "NULL, 1, NULL, NULL, ?)",
            (
                attempt_id,
                trigger_key,
                f"owner-{trigger_key}",
                _exact_epoch_microseconds(decision_time),
                _exact_epoch_microseconds(decision_time + timedelta(minutes=5)),
                finalized_at_us,
                finalization_detail_json,
            ),
        )
    verdict_id = build_admission_verdict_id(trigger_key)
    canonical_json, verdict_hash = _build_canonical_verdict_content(
        trigger_key=trigger_key,
        policy_hash=policy.policy_hash,
        policy_schema_version=policy.schema_version,
        evaluator_version=policy.evaluator_version,
        account_snapshot_identity=_fake_hash(f"account-{trigger_key}"),
        exposure_ledger_snapshot_identity=_fake_hash(f"exposure-{trigger_key}"),
        market_context_bar_identity=_fake_hash(f"bar-{trigger_key}"),
        candidate_symbol=symbol,
        candidate_quantity_scaled=100,
        candidate_notional_scaled=10000,
        candidate_risk_amount_scaled=100,
        quantity_scale=0,
        price_scale=2,
        money_scale=2,
        guard_findings=tuple(
            GuardFinding(guard=f["guard"], passed=f["passed"], detail=f["detail"])
            for f in guard_findings_dicts
        ),
        outcome="REJECTED",
        rejection_reason=rejection_reason,
        entry_reservation_id=None,
        contingent_authorization_id=None,
        control_epoch_id=None,
        liquidation_batch_id=None,
        atr_evidence_identity=atr_evidence_identity,
        atr_evidence_acquired_at=atr_evidence_acquired_at,
        atr_stable_evidence_identity=atr_stable_evidence_identity,
        evaluated_at=evaluated_at,
    )
    conn.execute(
        "INSERT INTO admission_verdicts (verdict_id, trigger_key, attempt_id, policy_hash, "
        "policy_schema_version, evaluator_version, account_snapshot_identity, "
        "exposure_ledger_snapshot_identity, market_context_bar_identity, candidate_symbol, "
        "candidate_quantity_scaled, candidate_notional_scaled, candidate_risk_amount_scaled, "
        "quantity_scale, price_scale, money_scale, guard_findings_json, outcome, "
        "rejection_reason, entry_reservation_id, contingent_authorization_id, "
        "control_epoch_id, liquidation_batch_id, canonical_json, verdict_hash, evaluated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'REJECTED', ?, NULL, NULL, "
        "NULL, NULL, ?, ?, ?)",
        (
            verdict_id,
            trigger_key,
            attempt_id,
            policy.policy_hash,
            policy.schema_version,
            policy.evaluator_version,
            _fake_hash(f"account-{trigger_key}"),
            _fake_hash(f"exposure-{trigger_key}"),
            _fake_hash(f"bar-{trigger_key}"),
            symbol,
            100,
            10000,
            100,
            0,
            2,
            2,
            json.dumps(list(guard_findings_dicts)),
            rejection_reason,
            canonical_json,
            verdict_hash,
            evaluated_at.isoformat(),
        ),
    )
    conn.execute(
        "INSERT INTO risk_evaluation_evidence (attempt_id, evidence_schema_version, "
        "acquisition_result, broker_evidence_json, market_context_json, "
        "nested_order_evidence_json, protection_request_plan_json, "
        "protection_request_plan_hash, error_detail_json, retrieval_started_at, "
        "retrieval_completed_at, external_evidence_hash, policy_hash, evidence_completed_at) "
        "VALUES (?, 1, 'SUCCESS', NULL, NULL, NULL, NULL, NULL, NULL, ?, ?, ?, ?, ?)",
        (
            attempt_id,
            _exact_epoch_microseconds(decision_time),
            finalized_at_us,
            verdict_hash,
            policy.policy_hash,
            finalized_at_us,
        ),
    )
    if atr_evidence_identity is not None:
        conn.execute(
            "INSERT INTO admission_verdict_atr_evidence (verdict_id, atr_evidence_identity) "
            "VALUES (?, ?)",
            (verdict_id, atr_evidence_identity),
        )
    if atr_stable_evidence_identity is not None:
        conn.execute(
            "INSERT INTO admission_verdict_atr_stable_identity (verdict_id, "
            "atr_evidence_acquired_at, atr_stable_evidence_identity) VALUES (?, ?, ?)",
            (
                verdict_id,
                atr_evidence_acquired_at.isoformat(),
                atr_stable_evidence_identity,
            ),
        )
    return {"attempt_id": attempt_id, "verdict_id": verdict_id, "verdict_hash": verdict_hash}


def _rejected_enter_identity(n: int) -> SignalIdentity:
    return _fresh_identity(1000 + n)


def test_clean_terminal_policy_rejected_enter_authenticates(tmp_path: Path):
    """Positive control: a genuine, fully clean terminal policy rejection
    (current policy, coherent attempt/verdict/evidence, zero other
    descendant) is authenticated `True`."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(1)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is True
    )
    # Never folded into the comprehensive index itself -- the same trigger
    # still carries ordinary authority there, unchanged.
    index = _index_for(conn, [identity])
    assert index.is_broker_inert(identity.trigger_key) is False


def test_terminal_policy_rejected_enter_false_when_no_attempt(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(2)
    _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_false_when_attempt_not_committed(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(3)
    _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    with _bypass_triggers(conn, ("trg_attempt_insert_shape",)):
        conn.execute(
            "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, "
            "ownership_token, state, acquisition_result, claimed_at, lease_expires_at, "
            "finalized_at, outcome, failure_reason, counts_toward_evidence_limit, "
            "observed_terminal_evaluation_id, provenance_verified, finalization_detail_json) "
            "VALUES ('attempt-nonterminal', ?, 1, 'owner', 'CLAIMED', NULL, ?, ?, NULL, NULL, "
            "NULL, 0, NULL, NULL, NULL)",
            (
                identity.trigger_key,
                _exact_epoch_microseconds(identity.decision_time),
                _exact_epoch_microseconds(identity.decision_time + timedelta(minutes=5)),
            ),
        )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_false_when_outcome_admitted(tmp_path: Path):
    """An `ADMITTED` outcome must never be treated as safe -- this proves
    the check inspects the real outcome, never merely attempt terminality."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(4)
    _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    with _bypass_triggers(conn, ("trg_attempt_insert_shape",)):
        conn.execute(
            "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, "
            "ownership_token, state, acquisition_result, claimed_at, lease_expires_at, "
            "finalized_at, outcome, failure_reason, counts_toward_evidence_limit, "
            "observed_terminal_evaluation_id, provenance_verified, finalization_detail_json) "
            "VALUES ('attempt-admitted', ?, 1, 'owner', 'COMMITTED', 'SUCCESS', ?, ?, ?, "
            "'ADMITTED', NULL, 1, NULL, NULL, ?)",
            (
                identity.trigger_key,
                _exact_epoch_microseconds(identity.decision_time),
                _exact_epoch_microseconds(identity.decision_time + timedelta(minutes=5)),
                _exact_epoch_microseconds(identity.decision_time + timedelta(seconds=1)),
                json.dumps(
                    {"evaluated_at": (identity.decision_time + timedelta(seconds=1)).isoformat()},
                    sort_keys=True,
                    separators=(",", ":"),
                ),
            ),
        )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_false_when_no_verdict(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(5)
    _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    finalized_at_us = _exact_epoch_microseconds(identity.decision_time + timedelta(seconds=1))
    with _bypass_triggers(conn, ("trg_attempt_insert_shape",)):
        conn.execute(
            "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, "
            "ownership_token, state, acquisition_result, claimed_at, lease_expires_at, "
            "finalized_at, outcome, failure_reason, counts_toward_evidence_limit, "
            "observed_terminal_evaluation_id, provenance_verified, finalization_detail_json) "
            "VALUES ('attempt-no-verdict', ?, 1, 'owner', 'COMMITTED', 'SUCCESS', ?, ?, ?, "
            "'FINAL_POLICY_REJECTED', NULL, 1, NULL, NULL, ?)",
            (
                identity.trigger_key,
                _exact_epoch_microseconds(identity.decision_time),
                _exact_epoch_microseconds(identity.decision_time + timedelta(minutes=5)),
                finalized_at_us,
                json.dumps(
                    {"evaluated_at": (identity.decision_time + timedelta(seconds=1)).isoformat()},
                    sort_keys=True,
                    separators=(",", ":"),
                ),
            ),
        )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_false_when_policy_stale(tmp_path: Path):
    """A V1-schema reconstruction of the identical `RiskConfig` must never
    satisfy this exact excusal -- the identical current-policy-identity
    rigor every other accepted role in this module already requires."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(6)
    _insert_trigger(conn, identity.trigger_key)
    stale_v1 = build_canonical_policy(
        load_risk_config(DEFAULT_CONFIG_DIR),
        SUPPORTED_RISK_EVALUATOR_VERSION,
        schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1,
    )
    _insert_policy_evidence(
        conn,
        trigger_key=identity.trigger_key,
        canonical=stale_v1,
        decision_time=identity.decision_time,
    )
    _insert_terminal_policy_rejected_enter(
        conn,
        trigger_key=identity.trigger_key,
        decision_time=identity.decision_time,
        policy=stale_v1,
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


@pytest.mark.parametrize(
    "insert_stray",
    [
        pytest.param(
            lambda conn, trigger_key, entry_reservation_id, client_order_id, canonical_identity: (
                conn.execute(
                    "INSERT INTO entry_reservations (entry_reservation_id, trigger_key, "
                    "strategy_id, symbol, quantity_scale, price_scale, money_scale, "
                    "original_quantity, remaining_quantity, max_limit_price, original_notional, "
                    "original_risk_amount, state, created_at, expires_at) "
                    "VALUES (?, ?, ?, ?, 0, 2, 2, 100, 100, 10000, 1000000, 10000, 'RESERVED', "
                    "?, ?)",
                    (
                        entry_reservation_id,
                        trigger_key,
                        _STRATEGY_ID,
                        _SYMBOL,
                        _BASE_TIME.isoformat(),
                        _BASE_TIME.isoformat(),
                    ),
                )
            ),
            id="entry_reservations",
        ),
        pytest.param(
            lambda conn, trigger_key, entry_reservation_id, client_order_id, canonical_identity: (
                _insert_minimal_order(
                    conn, client_order_id=client_order_id, canonical_identity=canonical_identity
                )
            ),
            id="orders_client_order_id",
        ),
        pytest.param(
            lambda conn, trigger_key, entry_reservation_id, client_order_id, canonical_identity: (
                _insert_minimal_order(
                    conn,
                    client_order_id="tb-unrelated-order-id",
                    canonical_identity=canonical_identity,
                )
            ),
            id="orders_canonical_identity",
        ),
        pytest.param(
            lambda conn, trigger_key, entry_reservation_id, client_order_id, canonical_identity: (
                conn.execute(
                    "INSERT INTO execution_plans (plan_id, trigger_key, created_at, state) "
                    "VALUES ('plan-hostile-rejected-enter', ?, ?, 'ACTIVE')",
                    (trigger_key, _BASE_TIME.isoformat()),
                )
            ),
            id="execution_plans",
        ),
        pytest.param(
            lambda conn, trigger_key, entry_reservation_id, client_order_id, canonical_identity: (
                conn.execute(
                    "INSERT INTO risk_decisions (trigger_key, state, latest_evaluation_id, "
                    "updated_at) VALUES (?, 'FINAL_POLICY_REJECTED', 'eval-hostile', ?)",
                    (trigger_key, _BASE_TIME.isoformat()),
                )
            ),
            id="risk_decisions",
        ),
        pytest.param(
            lambda conn, trigger_key, entry_reservation_id, client_order_id, canonical_identity: (
                conn.execute(
                    "INSERT INTO fills (fill_id, client_order_id, symbol, side, quantity, "
                    "price, filled_at) VALUES ('fill-hostile-rejected-enter', ?, ?, 'buy', 1, "
                    "100, ?)",
                    (client_order_id, _SYMBOL, _BASE_TIME.isoformat()),
                )
            ),
            id="fills",
        ),
    ],
)
def test_terminal_policy_rejected_enter_false_on_stray_descendant(tmp_path: Path, insert_stray):
    """Redesign (single comprehensive attribution engine): a stray
    descendant is real, additional downstream authority the recheck's
    row-specific exclusion never subtracts -- `is_broker_inert` on the
    post-exclusion index stays `False` for this trigger_key, so this
    excusal is refused, never raised (an ordinary "not proven", exactly
    like every other insufficient-evidence profile)."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(7)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    client_order_id = generate_client_order_id(
        _STRATEGY_ID, _SYMBOL, OrderSide.BUY, identity.decision_time
    )
    canonical_identity = build_canonical_identity(
        _STRATEGY_ID, _SYMBOL, OrderSide.BUY, identity.decision_time
    )
    insert_stray(
        conn, identity.trigger_key, entry_reservation_id, client_order_id, canonical_identity
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_raises_when_verdict_hash_tampered(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(8)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    with _bypass_triggers(conn, ("trg_admission_verdicts_immutable_update",)):
        conn.execute(
            "UPDATE admission_verdicts SET verdict_hash = ? WHERE trigger_key = ?",
            (_fake_hash("tampered-verdict-hash"), identity.trigger_key),
        )
    conn.commit()
    with pytest.raises(TerminalPolicyRejectedEnterIntegrityError):
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )


def test_terminal_policy_rejected_enter_false_when_operator_action_targets_attempt(
    tmp_path: Path,
):
    """An operator manually touching this exact attempt row is real,
    additional signal -- never silently excused alongside a routine
    terminal rejection. Redesign: `operator_actions` attribution is never
    subject to the recheck's row-specific exclusion (only the direct
    `risk_evaluation_attempts`/`admission_verdicts`/`risk_evaluation_
    evidence` rows are subtracted, by their own primary key, never anything
    that merely *targets* them) -- the post-exclusion index still finds
    this operator action as authority, so the excusal is refused."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(9)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    ids = _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-hostile-rejected-enter', 'CLEAR_INTEGRITY_BLOCK', "
        "'risk_evaluation_attempts', ?, 'hostile', 'tester', ?)",
        (ids["attempt_id"], _BASE_TIME.isoformat()),
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


# ---------------------------------------------------------------------------
# Redesign regression coverage: single comprehensive attribution engine.
# Each test proves a domain the OLD ~20-table hand-rolled `_stray` sweep
# either omitted entirely (ATR evidence) or could only ever catch through
# a direct table it happened to enumerate -- now caught because the
# recheck reuses `build_zero_downstream_authority_index` itself, the exact
# same engine every other role in this module already trusts, with only
# the two allowed rows (this attempt/verdict, by their own real primary
# key) ever subtracted.
# ---------------------------------------------------------------------------


def test_terminal_policy_rejected_enter_false_when_cpa_corrupt_fk(tmp_path: Path):
    """A CPA row keyed by this candidate's own deterministic
    `cpa-{entry_reservation_id}` identity, with its own `entry_
    reservation_id` FK corrupted to point elsewhere, is still real
    authority -- the recheck's row-specific exclusion only ever subtracts
    the attempt/verdict/evidence rows, never a CPA row."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(10)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    cpa_id = f"cpa-{entry_reservation_id}"
    conn.execute(
        "INSERT INTO contingent_protective_authorizations (contingent_authorization_id, "
        "entry_reservation_id, position_episode_id, parent_client_order_id, symbol, "
        "strategy_id, quantity_scale, authorized_quantity, activated_quantity, "
        "released_quantity, converted_quantity, state, created_at, updated_at) "
        "VALUES (?, 'er-unrelated-corrupted-fk-rejected-enter', NULL, NULL, ?, ?, 0, 100, 0, 0, "
        "0, 'PENDING_ENTRY', ?, ?)",
        (cpa_id, _SYMBOL, _STRATEGY_ID, _BASE_TIME.isoformat(), _BASE_TIME.isoformat()),
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_raises_when_atr_evidence_is_a_tampered_mismatch(
    tmp_path: Path,
):
    """Attempt-6 remediation: a real, self-consistent ATR-evidence pair
    that was genuinely part of this exact verdict's own evaluation (its
    `canonical_json` was itself built with these same values) is now a
    legitimate, excludable companion projection -- see
    `test_terminal_policy_rejected_enter_true_with_genuine_atr_evidence_
    companions` below. This test proves the *other* shape stays fatal:
    attaching an ATR-evidence pair the verdict's own persisted
    `canonical_json` never recorded (this fixture's own `canonical_json`
    was built with `atr_evidence_identity=None`, then a real companion row
    is inserted after the fact) is a genuine tampering mismatch, caught by
    `reconstruct_and_authenticate_admission_verdict_row` during graph
    authentication itself -- strictly before the exclusion-aware recheck
    (which excludes only a candidate's own *already-authenticated*,
    coherent companion rows) is ever reached. This is now the sole line of
    defense against this exact mismatch shape: the recheck's own ATR-table
    sweep no longer independently re-catches it once a genuinely coherent
    companion pair is excludable."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(11)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    ids = _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    # A complete, internally-coherent ATR-evidence pair (never a partial
    # one -- `reconstruct_and_authenticate_admission_verdict_row` itself
    # already requires all three ATR fields present or absent together,
    # a pre-existing, unrelated invariant this test must not trip).
    conn.execute(
        "INSERT INTO admission_verdict_atr_evidence (verdict_id, atr_evidence_identity) "
        "VALUES (?, ?)",
        (ids["verdict_id"], _fake_hash("hostile-atr-evidence")),
    )
    conn.execute(
        "INSERT INTO admission_verdict_atr_stable_identity (verdict_id, "
        "atr_evidence_acquired_at, atr_stable_evidence_identity) VALUES (?, ?, ?)",
        (
            ids["verdict_id"],
            _BASE_TIME.isoformat(),
            _fake_hash("hostile-atr-stable-identity"),
        ),
    )
    conn.commit()
    with pytest.raises(TerminalPolicyRejectedEnterIntegrityError):
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )


def test_terminal_policy_rejected_enter_true_with_genuine_atr_evidence_companions(
    tmp_path: Path,
):
    """Attempt-6 remediation (root cause): a REJECTED verdict whose own
    guard sequence genuinely ran ATR sizing before being rejected on a
    later guard -- the ordinary production shape `_reject_with_candidate`/
    `_finalize_rejection` writes whenever the failing guard runs after
    `atr_evidence_authority` -- must still be authenticated `True`. Before
    the fix, `admission_verdict_atr_evidence`/`admission_verdict_atr_
    stable_identity` were swept unconditionally (never excludable), so
    every one of the real attempt-6 BTC candidates -- all genuinely
    rejected after ATR ran -- was wrongly refused."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(30)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    _insert_terminal_policy_rejected_enter(
        conn,
        trigger_key=identity.trigger_key,
        decision_time=identity.decision_time,
        policy=policy,
        **_genuine_atr_evidence_kwargs(identity.trigger_key, identity.decision_time),
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is True
    )


def test_atr_evidence_companion_authority_only_excluded_for_the_recorded_candidate(
    tmp_path: Path,
):
    """Exact-row exclusion contract (mirrors the existing shared-attempt_id
    coverage): a genuine, coherent ATR-evidence companion pair is excluded
    from authority only for the exact candidate `TerminalRejectedEnter
    Exclusion` names -- a second, real candidate in the same preloaded
    index with no recorded exclusion still carries authority from its own
    real ATR companions, proving the fix never disables the ATR check
    module-wide."""
    conn = _migrated_connection(tmp_path)
    excused = _rejected_enter_identity(31)
    other = _rejected_enter_identity(32)
    for identity in (excused, other):
        policy = _valid_policy_graph(
            conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
        )
        ids = _insert_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            decision_time=identity.decision_time,
            policy=policy,
            **_genuine_atr_evidence_kwargs(identity.trigger_key, identity.decision_time),
        )
        if identity is excused:
            excused_ids = ids
    conn.commit()
    index = build_zero_downstream_authority_index(
        conn,
        identities=[excused, other],
        config_dir=DEFAULT_CONFIG_DIR,
        exclusions=(
            signal_authority_index.TerminalRejectedEnterExclusion(
                trigger_key=excused.trigger_key,
                attempt_id=excused_ids["attempt_id"],
                verdict_id=excused_ids["verdict_id"],
            ),
        ),
    )
    assert index.is_broker_inert(excused.trigger_key) is True
    assert index.is_broker_inert(other.trigger_key) is False


def test_operator_action_targeting_atr_evidence_companion_remains_authority(tmp_path: Path):
    """`operator_actions` attribution (`_mark_attributed_tables`) is never
    subject to the terminal-rejected-enter row-specific exclusion -- an
    operator action recorded against this candidate's own real
    `admission_verdict_atr_evidence` row (by its own real `verdict_id`
    primary key) must still count as authority even though the companion
    row itself is now excludable."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(33)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    ids = _insert_terminal_policy_rejected_enter(
        conn,
        trigger_key=identity.trigger_key,
        decision_time=identity.decision_time,
        policy=policy,
        **_genuine_atr_evidence_kwargs(identity.trigger_key, identity.decision_time),
    )
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-atr-evidence', 'CLEAR_INTEGRITY_BLOCK', "
        "'admission_verdict_atr_evidence', ?, 'hostile fixture', 'hostile-operator', ?)",
        (ids["verdict_id"], _BASE_TIME.isoformat()),
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_operator_action_targeting_atr_stable_identity_companion_remains_authority(
    tmp_path: Path,
):
    """Same contract as the sibling `admission_verdict_atr_evidence` test,
    for `admission_verdict_atr_stable_identity`'s own independent
    `operator_actions` attribution."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(34)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    ids = _insert_terminal_policy_rejected_enter(
        conn,
        trigger_key=identity.trigger_key,
        decision_time=identity.decision_time,
        policy=policy,
        **_genuine_atr_evidence_kwargs(identity.trigger_key, identity.decision_time),
    )
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES ('op-action-atr-stable-identity', 'CLEAR_INTEGRITY_BLOCK', "
        "'admission_verdict_atr_stable_identity', ?, 'hostile fixture', 'hostile-operator', ?)",
        (ids["verdict_id"], _BASE_TIME.isoformat()),
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_false_when_batch_accepts_fill(tmp_path: Path):
    """A real `fills` row at this candidate's own deterministic
    `client_order_id`, referenced by an `execution_batches` row's own
    `accepted_fill_ids` projection, is genuine capital exposure -- proven
    through the exact same `_mark_execution_batches` logic every ordinary
    `is_broker_inert` caller already relies on, never a second parser."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(12)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    client_order_id = generate_client_order_id(
        _STRATEGY_ID, _SYMBOL, OrderSide.BUY, identity.decision_time
    )
    canonical_identity = build_canonical_identity(
        _STRATEGY_ID, _SYMBOL, OrderSide.BUY, identity.decision_time
    )
    fill_id = _insert_genuine_fill(
        conn, client_order_id=client_order_id, canonical_identity=canonical_identity
    )
    _insert_execution_batch(conn, accepted_fill_ids=[fill_id])
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_false_when_batch_materializes_episode(tmp_path: Path):
    """An `execution_batches` row's own `materialized_episode_ids`
    projection naming this candidate's own deterministic OTO
    `position_episode_id` is genuine capital exposure, requiring no
    backing `position_episodes` row to exist at all (the deterministic
    OTO episode identity is checked directly)."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(13)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    client_order_id = generate_client_order_id(
        _STRATEGY_ID, _SYMBOL, OrderSide.BUY, identity.decision_time
    )
    oto_position_episode_id = build_oto_position_episode_id(client_order_id)
    _insert_execution_batch(conn, materialized_episode_ids=[oto_position_episode_id])
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_false_when_batch_materializes_stop(tmp_path: Path):
    """An `execution_batches` row's own `materialized_protective_stop_ids`
    projection naming this candidate's own deterministic OTO `protective_
    stop_id` is genuine capital exposure, requiring no backing
    `protective_stops` row to exist at all."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(14)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    client_order_id = generate_client_order_id(
        _STRATEGY_ID, _SYMBOL, OrderSide.BUY, identity.decision_time
    )
    expected_child_spec_id = build_expected_child_spec_id(client_order_id, "stop_child")
    protective_stop_id = build_oto_protective_stop_id(expected_child_spec_id)
    _insert_execution_batch(conn, materialized_protective_stop_ids=[protective_stop_id])
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_false_when_batch_malformed(tmp_path: Path):
    """`_mark_execution_batches`' own documented all-or-nothing fail-closed
    contract: any single malformed `execution_batches` row (failing
    canonical `batch_id`/content reconstruction) marks *every* candidate as
    carrying authority -- this exact terminal-rejection excusal is no
    exception."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(15)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    _insert_execution_batch(conn, corrupt=True)
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


# ---------------------------------------------------------------------------
# Batch exact-row exclusion redesign: `admission_verdicts.attempt_id` carries
# no UNIQUE constraint (`phase7e_admission_verdict_schema.py`) -- a second,
# genuinely different verdict row that reuses a candidate's own already-
# authenticated attempt_id is real, additional authority the exclusion must
# never absorb by removing that attempt_id's *value* from the search domain.
# The batched entry point (`authenticate_terminal_policy_rejected_enter_
# batch`) must build the strict/exclusion-aware indexes at most once total
# regardless of candidate count, and reuse a caller-supplied current policy
# hash rather than reloading config/risk.yaml per candidate.
# ---------------------------------------------------------------------------


def _insert_foreign_duplicate_verdict_sharing_attempt_id(
    conn: sqlite3.Connection, *, attempt_id: str, policy, suffix: str
) -> None:
    """Inserts a second, wholly independent `admission_verdicts` row (its
    own trigger_key, its own verdict_id) that reuses `attempt_id` as its own
    FK -- schema-permitted (`attempt_id` is `NOT NULL` but not `UNIQUE`),
    never a shape any production writer takes, but exactly the duplication/
    corruption this module's own comprehensive index must still catch."""
    foreign_trigger_key = f"trg-foreign-duplicate-verdict-{suffix}"
    foreign_verdict_id = f"verdict-foreign-duplicate-{suffix}"
    _insert_trigger(conn, foreign_trigger_key)
    evaluated_at = _BASE_TIME + timedelta(seconds=1)
    canonical_json, verdict_hash = _build_canonical_verdict_content(
        trigger_key=foreign_trigger_key,
        policy_hash=policy.policy_hash,
        policy_schema_version=policy.schema_version,
        evaluator_version=policy.evaluator_version,
        account_snapshot_identity=_fake_hash(f"account-{foreign_trigger_key}"),
        exposure_ledger_snapshot_identity=_fake_hash(f"exposure-{foreign_trigger_key}"),
        market_context_bar_identity=_fake_hash(f"bar-{foreign_trigger_key}"),
        candidate_symbol=_SYMBOL,
        candidate_quantity_scaled=100,
        candidate_notional_scaled=10000,
        candidate_risk_amount_scaled=100,
        quantity_scale=0,
        price_scale=2,
        money_scale=2,
        guard_findings=(
            GuardFinding(
                guard=_REJECTED_GUARD_FINDING["guard"],
                passed=_REJECTED_GUARD_FINDING["passed"],
                detail=_REJECTED_GUARD_FINDING["detail"],
            ),
        ),
        outcome="REJECTED",
        rejection_reason="hostile fixture: foreign duplicate verdict shares attempt_id",
        entry_reservation_id=None,
        contingent_authorization_id=None,
        control_epoch_id=None,
        liquidation_batch_id=None,
        atr_evidence_identity=None,
        atr_evidence_acquired_at=None,
        atr_stable_evidence_identity=None,
        evaluated_at=evaluated_at,
    )
    conn.execute(
        "INSERT INTO admission_verdicts (verdict_id, trigger_key, attempt_id, policy_hash, "
        "policy_schema_version, evaluator_version, account_snapshot_identity, "
        "exposure_ledger_snapshot_identity, market_context_bar_identity, candidate_symbol, "
        "candidate_quantity_scaled, candidate_notional_scaled, candidate_risk_amount_scaled, "
        "quantity_scale, price_scale, money_scale, guard_findings_json, outcome, "
        "rejection_reason, entry_reservation_id, contingent_authorization_id, "
        "control_epoch_id, liquidation_batch_id, canonical_json, verdict_hash, evaluated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'REJECTED', ?, NULL, NULL, "
        "NULL, NULL, ?, ?, ?)",
        (
            foreign_verdict_id,
            foreign_trigger_key,
            attempt_id,
            policy.policy_hash,
            policy.schema_version,
            policy.evaluator_version,
            _fake_hash(f"account-{foreign_trigger_key}"),
            _fake_hash(f"exposure-{foreign_trigger_key}"),
            _fake_hash(f"bar-{foreign_trigger_key}"),
            _SYMBOL,
            100,
            10000,
            100,
            0,
            2,
            2,
            json.dumps([_REJECTED_GUARD_FINDING]),
            "hostile fixture: foreign duplicate verdict shares attempt_id",
            canonical_json,
            verdict_hash,
            evaluated_at.isoformat(),
        ),
    )


def test_terminal_policy_rejected_enter_false_when_second_verdict_shares_attempt_id(
    tmp_path: Path,
):
    """Core redesign fix: a second, genuinely different `admission_
    verdicts` row (different trigger_key, different verdict_id) that
    reuses this exact candidate's own already-authenticated attempt_id is
    real, additional downstream authority -- something else derived a
    second verdict from the same attempt, so it was never a clean,
    isolated terminal rejection. The row-specific exclusion must only ever
    subtract the exact verdict_id this candidate itself authenticated,
    never every row that merely shares its attempt_id (which would happen
    if the exclusion removed the attempt_id *value* from the search domain
    instead of comparing each matched row's own verdict_id)."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(17)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    ids = _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    _insert_foreign_duplicate_verdict_sharing_attempt_id(
        conn, attempt_id=ids["attempt_id"], policy=policy, suffix=identity.trigger_key
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_false_when_hold_observes_attempt_id(tmp_path: Path):
    """`trigger_integrity_holds.observing_attempt_id` is a real alternate-
    owner column naming this exact candidate's own attempt_id -- a hold
    created while observing a provenance conflict elsewhere that happens to
    reference this candidate's own attempt is real, additional signal the
    row-specific exclusion (by verdict_id/attempt_id primary key alone)
    must never subtract."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(18)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    ids = _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    conn.execute(
        "INSERT INTO trigger_integrity_holds (hold_id, hold_type, trigger_key, "
        "observing_attempt_id, observed_terminal_evaluation_id, reason, detail_json, "
        "created_at, state) "
        "VALUES ('hold-hostile-observing-attempt', 'PROVENANCE_CONFLICT', "
        "'trg-hostile-unrelated-hold-subject', ?, 'eval-hostile-unrelated', "
        "'terminal_decision_provenance_conflict', '{}', ?, 'ACTIVE')",
        (ids["attempt_id"], _exact_epoch_microseconds(_BASE_TIME)),
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_terminal_policy_rejected_enter_false_when_hold_observes_terminal_evaluation_id(
    tmp_path: Path,
):
    """`trigger_integrity_holds.observed_terminal_evaluation_id` is a real
    alternate-owner column naming this exact candidate's own (loaded)
    `risk_decision_evaluation_log.evaluation_id` -- real, additional signal
    never subtracted by the row-specific attempt/verdict exclusion."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(19)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    conn.execute(
        "INSERT INTO risk_decision_evaluation_log "
        "(evaluation_id, trigger_key, outcome, detail_json, evaluated_at) "
        "VALUES ('eval-hostile-hold-terminal', ?, 'FINAL_POLICY_REJECTED', '{}', ?)",
        (identity.trigger_key, _BASE_TIME.isoformat()),
    )
    conn.execute(
        "INSERT INTO trigger_integrity_holds (hold_id, hold_type, trigger_key, "
        "observing_attempt_id, observed_terminal_evaluation_id, reason, detail_json, "
        "created_at, state) "
        "VALUES ('hold-hostile-observed-terminal-evaluation', 'PROVENANCE_CONFLICT', "
        "'trg-hostile-unrelated-hold-subject-2', 'attempt-hostile-unrelated', "
        "'eval-hostile-hold-terminal', 'terminal_decision_provenance_conflict', '{}', ?, "
        "'ACTIVE')",
        (_exact_epoch_microseconds(_BASE_TIME),),
    )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )


def test_batch_authenticate_returns_empty_for_no_candidates(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    conn.commit()
    result = authenticate_terminal_policy_rejected_enter_batch(
        conn,
        candidates=[],
        config_dir=DEFAULT_CONFIG_DIR,
        current_policy_hash=current_authoritative_policy_hash(DEFAULT_CONFIG_DIR),
    )
    assert result == frozenset()


def test_batch_authenticate_accepts_every_clean_candidate(tmp_path: Path):
    conn = _migrated_connection(tmp_path)
    identities = [_rejected_enter_identity(20 + i) for i in range(3)]
    policy = None
    for identity in identities:
        policy = _valid_policy_graph(
            conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
        )
        _insert_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            decision_time=identity.decision_time,
            policy=policy,
        )
    conn.commit()
    result = authenticate_terminal_policy_rejected_enter_batch(
        conn,
        candidates=identities,
        config_dir=DEFAULT_CONFIG_DIR,
        current_policy_hash=current_authoritative_policy_hash(DEFAULT_CONFIG_DIR),
    )
    assert result == frozenset(identity.trigger_key for identity in identities)


def test_batch_second_verdict_shares_attempt_id_only_disqualifies_that_candidate(
    tmp_path: Path,
):
    """Batching must never let one candidate's own corruption leak onto a
    different candidate in the same call -- the exclusion is per candidate,
    keyed by that candidate's own trigger_key, never a batch-wide value."""
    conn = _migrated_connection(tmp_path)
    clean_identity = _rejected_enter_identity(30)
    tainted_identity = _rejected_enter_identity(31)
    policy = _valid_policy_graph(
        conn, trigger_key=clean_identity.trigger_key, decision_time=clean_identity.decision_time
    )
    _valid_policy_graph(
        conn,
        trigger_key=tainted_identity.trigger_key,
        decision_time=tainted_identity.decision_time,
    )
    _insert_terminal_policy_rejected_enter(
        conn,
        trigger_key=clean_identity.trigger_key,
        decision_time=clean_identity.decision_time,
        policy=policy,
    )
    tainted_ids = _insert_terminal_policy_rejected_enter(
        conn,
        trigger_key=tainted_identity.trigger_key,
        decision_time=tainted_identity.decision_time,
        policy=policy,
    )
    _insert_foreign_duplicate_verdict_sharing_attempt_id(
        conn,
        attempt_id=tainted_ids["attempt_id"],
        policy=policy,
        suffix=tainted_identity.trigger_key,
    )
    conn.commit()
    result = authenticate_terminal_policy_rejected_enter_batch(
        conn,
        candidates=[clean_identity, tainted_identity],
        config_dir=DEFAULT_CONFIG_DIR,
        current_policy_hash=current_authoritative_policy_hash(DEFAULT_CONFIG_DIR),
    )
    assert result == frozenset({clean_identity.trigger_key})


def _insert_cpa_corrupt_fk_for_batch(conn: sqlite3.Connection, identity, ids) -> None:
    entry_reservation_id = build_entry_reservation_id(identity.trigger_key)
    cpa_id = f"cpa-{entry_reservation_id}"
    conn.execute(
        "INSERT INTO contingent_protective_authorizations (contingent_authorization_id, "
        "entry_reservation_id, position_episode_id, parent_client_order_id, symbol, "
        "strategy_id, quantity_scale, authorized_quantity, activated_quantity, "
        "released_quantity, converted_quantity, state, created_at, updated_at) "
        "VALUES (?, 'er-unrelated-corrupted-fk-batch', NULL, NULL, ?, ?, 0, 100, 0, 0, "
        "0, 'PENDING_ENTRY', ?, ?)",
        (cpa_id, _SYMBOL, _STRATEGY_ID, _BASE_TIME.isoformat(), _BASE_TIME.isoformat()),
    )


def _insert_operator_action_for_batch(conn: sqlite3.Connection, identity, ids) -> None:
    conn.execute(
        "INSERT INTO operator_actions (operator_action_id, action_type, target_table, "
        "target_id, justification, operator, performed_at) "
        "VALUES (?, 'CLEAR_INTEGRITY_BLOCK', 'risk_evaluation_attempts', ?, 'hostile', "
        "'tester', ?)",
        (f"op-hostile-batch-{identity.trigger_key}", ids["attempt_id"], _BASE_TIME.isoformat()),
    )


def _insert_batch_accepts_fill_for_batch(conn: sqlite3.Connection, identity, ids) -> None:
    client_order_id = generate_client_order_id(
        _STRATEGY_ID, _SYMBOL, OrderSide.BUY, identity.decision_time
    )
    canonical_identity = build_canonical_identity(
        _STRATEGY_ID, _SYMBOL, OrderSide.BUY, identity.decision_time
    )
    fill_id = _insert_genuine_fill(
        conn, client_order_id=client_order_id, canonical_identity=canonical_identity
    )
    _insert_execution_batch(conn, accepted_fill_ids=[fill_id])


def _insert_batch_materializes_episode_for_batch(conn: sqlite3.Connection, identity, ids) -> None:
    client_order_id = generate_client_order_id(
        _STRATEGY_ID, _SYMBOL, OrderSide.BUY, identity.decision_time
    )
    _insert_execution_batch(
        conn, materialized_episode_ids=[build_oto_position_episode_id(client_order_id)]
    )


def _insert_batch_materializes_stop_for_batch(conn: sqlite3.Connection, identity, ids) -> None:
    client_order_id = generate_client_order_id(
        _STRATEGY_ID, _SYMBOL, OrderSide.BUY, identity.decision_time
    )
    expected_child_spec_id = build_expected_child_spec_id(client_order_id, "stop_child")
    _insert_execution_batch(
        conn,
        materialized_protective_stop_ids=[build_oto_protective_stop_id(expected_child_spec_id)],
    )


def _insert_malformed_batch_for_batch(conn: sqlite3.Connection, identity, ids) -> None:
    _insert_execution_batch(conn, corrupt=True)


@pytest.mark.parametrize(
    "insert_stray,clean_sibling_stays_accepted",
    [
        pytest.param(_insert_cpa_corrupt_fk_for_batch, True, id="cpa_corrupt_fk"),
        pytest.param(_insert_operator_action_for_batch, True, id="operator_action_targets_attempt"),
        pytest.param(_insert_batch_accepts_fill_for_batch, True, id="batch_accepts_fill"),
        pytest.param(
            _insert_batch_materializes_episode_for_batch, True, id="batch_materializes_episode"
        ),
        pytest.param(_insert_batch_materializes_stop_for_batch, True, id="batch_materializes_stop"),
        # `_mark_execution_batches`' own documented all-or-nothing fail-
        # closed contract marks *every* candidate as carrying authority for
        # one malformed batch row -- module-wide, never scoped to the one
        # tainted candidate -- so the clean sibling is refused too here.
        pytest.param(_insert_malformed_batch_for_batch, False, id="batch_malformed"),
    ],
)
def test_batch_authenticate_still_refuses_every_hostile_domain(
    tmp_path: Path, insert_stray, clean_sibling_stays_accepted: bool
):
    """Every hostile domain the single-candidate excusal already refuses
    (CPA corrupt FK, operator action targeting the attempt, execution-batch
    fill/episode/stop projections, a malformed batch row) must still refuse
    the tainted candidate when reached through the batched, window-scoped
    entry point -- proving the batch path is not a second, weaker
    implementation -- while a clean sibling candidate in the same batch call
    stays accepted, except for the malformed-batch fail-closed case, which
    is documented as module-wide by design."""
    conn = _migrated_connection(tmp_path)
    clean_identity = _rejected_enter_identity(40)
    tainted_identity = _rejected_enter_identity(41)
    policy = _valid_policy_graph(
        conn, trigger_key=clean_identity.trigger_key, decision_time=clean_identity.decision_time
    )
    _valid_policy_graph(
        conn,
        trigger_key=tainted_identity.trigger_key,
        decision_time=tainted_identity.decision_time,
    )
    _insert_terminal_policy_rejected_enter(
        conn,
        trigger_key=clean_identity.trigger_key,
        decision_time=clean_identity.decision_time,
        policy=policy,
    )
    tainted_ids = _insert_terminal_policy_rejected_enter(
        conn,
        trigger_key=tainted_identity.trigger_key,
        decision_time=tainted_identity.decision_time,
        policy=policy,
    )
    insert_stray(conn, tainted_identity, tainted_ids)
    conn.commit()
    result = authenticate_terminal_policy_rejected_enter_batch(
        conn,
        candidates=[clean_identity, tainted_identity],
        config_dir=DEFAULT_CONFIG_DIR,
        current_policy_hash=current_authoritative_policy_hash(DEFAULT_CONFIG_DIR),
    )
    expected = (
        frozenset({clean_identity.trigger_key}) if clean_sibling_stays_accepted else frozenset()
    )
    assert result == expected


def test_batch_authenticate_320_candidates_uses_at_most_one_index_build_and_no_extra_policy_load(
    tmp_path: Path, monkeypatch
):
    """Prove the exact 320-pair real-BTC-replay shape: batching every
    terminal-rejected ENTER graph in one causal-origin window into a single
    call issues at most ONE exclusion-aware `build_zero_downstream_
    authority_index` call (never one per candidate) and reuses the caller-
    supplied current policy hash rather than reloading/reparsing
    config/risk.yaml again."""
    conn = _migrated_connection(tmp_path)
    identities = [_rejected_enter_identity(1000 + i) for i in range(320)]
    policy = None
    for identity in identities:
        policy = _valid_policy_graph(
            conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
        )
        _insert_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            decision_time=identity.decision_time,
            policy=policy,
        )
    conn.commit()
    current_policy_hash = current_authoritative_policy_hash(DEFAULT_CONFIG_DIR)

    build_calls: list[int] = []
    original_build = signal_authority_index.build_zero_downstream_authority_index

    def _counting_build(*args, **kwargs):
        build_calls.append(1)
        return original_build(*args, **kwargs)

    load_calls: list[int] = []
    original_load = signal_authority_index.load_risk_config

    def _counting_load(*args, **kwargs):
        load_calls.append(1)
        return original_load(*args, **kwargs)

    monkeypatch.setattr(
        signal_authority_index, "build_zero_downstream_authority_index", _counting_build
    )
    monkeypatch.setattr(signal_authority_index, "load_risk_config", _counting_load)

    result = signal_authority_index.authenticate_terminal_policy_rejected_enter_batch(
        conn,
        candidates=identities,
        config_dir=DEFAULT_CONFIG_DIR,
        current_policy_hash=current_policy_hash,
    )
    assert result == frozenset(identity.trigger_key for identity in identities)
    assert len(build_calls) <= 1
    assert len(load_calls) == 0


def test_batch_real_shape_321_candidates_returns_exactly_320_and_excludes_partial_entry(
    tmp_path: Path,
):
    """Exact attempt-6 shape (root-cause regression test): 320 genuine
    terminal-rejected ENTER candidates, each rejected only after ATR sizing
    already ran (the ordinary production shape, not the REJECTED-before-
    ATR shape every other fixture in this module uses) plus one genuine
    fresh partial ENTER that never reached a terminal REJECTED verdict at
    all (no `risk_evaluation_attempts` row whatsoever). Before the fix this
    returned zero accepted, exactly matching the attempt-6 wrapper trace
    (`reports/phase9/task8_v10_btc_preflight_attempt6_trace.jsonl`:
    `candidate_count=321`, `accepted_count=0`)."""
    conn = _migrated_connection(tmp_path)
    rejected_identities = [_rejected_enter_identity(3000 + i) for i in range(320)]
    for identity in rejected_identities:
        policy = _valid_policy_graph(
            conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
        )
        _insert_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            decision_time=identity.decision_time,
            policy=policy,
            **_genuine_atr_evidence_kwargs(identity.trigger_key, identity.decision_time),
        )
    partial_entry_identity = _rejected_enter_identity(3320)
    conn.commit()
    candidates = [*rejected_identities, partial_entry_identity]
    result = authenticate_terminal_policy_rejected_enter_batch(
        conn,
        candidates=candidates,
        config_dir=DEFAULT_CONFIG_DIR,
        current_policy_hash=current_authoritative_policy_hash(DEFAULT_CONFIG_DIR),
    )
    assert result == frozenset(identity.trigger_key for identity in rejected_identities)
    assert len(result) == 320
    assert partial_entry_identity.trigger_key not in result


def test_batch_attempt6_live_snapshot_copy_returns_320_accepted_partial_absent(tmp_path: Path):
    """Direct replay against a read-only copy of the real attempt-6 pre-
    batch snapshot (`phase9-attempt6-batch-before-1.sqlite3`, captured by
    `scripts/_phase9_attempt6_diagnostic.py` immediately before the
    real-BTC 321-candidate batch call). Never opens the original file --
    only a fresh `tmp_path` copy -- and skips entirely on any machine
    where this machine-local forensic artifact does not exist. Proves the
    fix on the exact live data that first exposed the defect, not merely a
    synthetic reproduction."""
    snapshot = Path(r"C:\Users\hanna\AppData\Local\Temp\phase9-attempt6-batch-before-1.sqlite3")
    trace_path = (
        Path(__file__).resolve().parents[1]
        / "reports"
        / "phase9"
        / "task8_v10_btc_preflight_attempt6_trace.jsonl"
    )
    if not snapshot.exists() or not trace_path.exists():
        pytest.skip("attempt-6 forensic snapshot/trace not present on this machine")
    copy_path = tmp_path / "attempt6_copy.sqlite3"
    shutil.copyfile(snapshot, copy_path)
    trace_lines = trace_path.read_text(encoding="utf-8").splitlines()
    before = json.loads(trace_lines[1])
    assert before["event"] == "batch_before"
    trigger_keys = before["candidate_keys"]
    current_policy_hash = before["current_policy_hash"]
    symbol = "BTC/USD"
    strategy_id = "btc_momentum_breakout"

    conn = open_connection(copy_path)
    try:
        placeholders = ",".join("?" for _ in trigger_keys)
        env_rows = conn.execute(
            "SELECT trigger_key, decision_time FROM trigger_signal_envelopes "
            f"WHERE trigger_key IN ({placeholders})",
            trigger_keys,
        ).fetchall()
        decision_time_by_key = {row["trigger_key"]: row["decision_time"] for row in env_rows}
        candidates = [
            SignalIdentity(
                trigger_key=trigger_key,
                side=OrderSide.BUY,
                strategy_id=strategy_id,
                symbol=symbol,
                decision_time=datetime.fromisoformat(decision_time_by_key[trigger_key]),
            )
            for trigger_key in trigger_keys
        ]
        result = authenticate_terminal_policy_rejected_enter_batch(
            conn,
            candidates=candidates,
            config_dir=DEFAULT_CONFIG_DIR,
            current_policy_hash=current_policy_hash,
        )
    finally:
        conn.close()
    assert len(result) == 320
    partial_entry_trigger_keys = set(trigger_keys) - result
    assert len(partial_entry_trigger_keys) == 1


def test_terminal_policy_rejected_enter_false_when_duplicate_terminal_attempt(tmp_path: Path):
    """Two genuinely COMMITTED/SUCCESS/FINAL_POLICY_REJECTED `risk_
    evaluation_attempts` rows for the same trigger_key (a real retry
    shape) must never be excused -- this function's own cardinality gate
    (`len(attempt_rows) != 1`) refuses before the recheck is ever reached,
    exactly like any other duplicate/malformed row this exact excusal must
    never absorb."""
    conn = _migrated_connection(tmp_path)
    identity = _rejected_enter_identity(16)
    policy = _valid_policy_graph(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time
    )
    _insert_terminal_policy_rejected_enter(
        conn, trigger_key=identity.trigger_key, decision_time=identity.decision_time, policy=policy
    )
    # A second, independent terminal attempt row (a real retry shape) --
    # never a second admission_verdicts/risk_evaluation_evidence row (the
    # deterministic verdict_id is trigger_key-unique; a genuine retry's own
    # second attempt is what this test proves must remain disqualifying,
    # not a second verdict).
    evaluated_at_2 = identity.decision_time + timedelta(seconds=2)
    with _bypass_triggers(conn, ("trg_attempt_insert_shape",)):
        conn.execute(
            "INSERT INTO risk_evaluation_attempts (attempt_id, trigger_key, attempt_number, "
            "ownership_token, state, acquisition_result, claimed_at, lease_expires_at, "
            "finalized_at, outcome, failure_reason, counts_toward_evidence_limit, "
            "observed_terminal_evaluation_id, provenance_verified, finalization_detail_json) "
            "VALUES (?, ?, 2, ?, 'COMMITTED', 'SUCCESS', ?, ?, ?, 'FINAL_POLICY_REJECTED', "
            "NULL, 1, NULL, NULL, ?)",
            (
                f"attempt-{identity.trigger_key}-retry-2",
                identity.trigger_key,
                f"owner-{identity.trigger_key}-retry-2",
                _exact_epoch_microseconds(identity.decision_time + timedelta(seconds=1)),
                _exact_epoch_microseconds(identity.decision_time + timedelta(minutes=5)),
                _exact_epoch_microseconds(evaluated_at_2),
                json.dumps(
                    {"evaluated_at": evaluated_at_2.isoformat()},
                    sort_keys=True,
                    separators=(",", ":"),
                ),
            ),
        )
    conn.commit()
    assert (
        authenticate_terminal_policy_rejected_enter(
            conn,
            trigger_key=identity.trigger_key,
            strategy_id=_STRATEGY_ID,
            symbol=_SYMBOL,
            decision_time=identity.decision_time,
            config_dir=DEFAULT_CONFIG_DIR,
        )
        is False
    )
