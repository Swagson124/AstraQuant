"""Real-SQLite tests for authoritative persisted risk-policy retrieval."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.core.config import DEFAULT_CONFIG_DIR, RiskConfig, load_risk_config
from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.phase7b_signal_intake_models import RiskPolicySnapshotInput
from tradebot.execution.admission.phase7b_signal_intake_store import Phase7BSignalIntakeStore
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.risk_policy_adapter import (
    PersistedRiskPolicyEvidence,
    RiskPolicyAdapter,
    RiskPolicyAdapterIntegrityError,
)
from tradebot.risk.policy_authority import build_canonical_policy

TIMEFRAME = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
BAR_START = datetime(2026, 7, 20, 14, 15, tzinfo=UTC)
BAR_END = datetime(2026, 7, 20, 14, 30, tzinfo=UTC)


def _seeded(tmp_path: Path) -> tuple[sqlite3.Connection, str]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    conn = open_connection(tmp_path / "journal.sqlite3")
    init_schema(conn)
    migrate_phase7b_schema(conn)
    signal = Signal(
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        timeframe=TIMEFRAME,
        action=SignalAction.ENTER_LONG,
        decision_time=BAR_END,
        reason="test",
    )
    bar = Bar(
        symbol="SPY",
        timeframe=TIMEFRAME,
        start=BAR_START,
        end=BAR_END,
        open=450.0,
        high=451.0,
        low=449.0,
        close=450.5,
        volume=10_000.0,
        is_partial=False,
    )
    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=signal,
        source_bar=bar,
        policy_snapshot=RiskPolicySnapshotInput(
            evaluator_version=1, policy=load_risk_config(DEFAULT_CONFIG_DIR)
        ),
        economic_expiry_at=BAR_END + timedelta(hours=1),
    )
    return conn, record.trigger_key


def test_reads_one_trigger_bound_canonical_policy_without_writes(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    statements = []
    before_changes = conn.total_changes
    before_transaction = conn.in_transaction
    conn.set_trace_callback(statements.append)

    evidence = RiskPolicyAdapter(conn).get_for_trigger(trigger_key)

    conn.set_trace_callback(None)
    assert evidence.trigger_key == trigger_key
    assert (
        evidence.policy_hash == "67ab7d68f1864fb433d7e3e2c6d9a5fef4b995d8c8b3119c4e05766020b8ab90"
    )
    assert evidence.risk_config == load_risk_config(DEFAULT_CONFIG_DIR)
    assert evidence.first_recorded_at.tzinfo is not None
    assert evidence.first_recorded_at.utcoffset() == timedelta(0)
    assert (
        len(
            [
                statement
                for statement in statements
                if statement.lstrip().upper().startswith("SELECT")
            ]
        )
        == 1
    )
    assert conn.total_changes == before_changes
    assert conn.in_transaction is before_transaction
    conn.close()


def test_missing_or_wrong_type_trigger_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    adapter = RiskPolicyAdapter(conn)
    with pytest.raises(RiskPolicyAdapterIntegrityError, match="missing"):
        adapter.get_for_trigger("missing-trigger")

    conn.execute(
        "UPDATE triggers SET trigger_type = 'kill_switch' WHERE trigger_key = ?", (trigger_key,)
    )
    conn.commit()
    with pytest.raises(RiskPolicyAdapterIntegrityError, match="strategy_signal"):
        adapter.get_for_trigger(trigger_key)
    conn.close()


def test_missing_envelope_or_snapshot_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute("DELETE FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,))
    conn.commit()
    with pytest.raises(RiskPolicyAdapterIntegrityError, match="envelope"):
        RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
    conn.close()

    conn, trigger_key = _seeded(tmp_path / "second")
    policy_hash = conn.execute(
        "SELECT policy_hash FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
    ).fetchone()[0]
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("DELETE FROM risk_policy_snapshots WHERE policy_hash = ?", (policy_hash,))
    conn.commit()
    conn.execute("PRAGMA foreign_keys = ON")
    with pytest.raises(RiskPolicyAdapterIntegrityError, match="snapshot"):
        RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def _set_policy_json_noncanonical(conn, policy_hash):
    conn.execute(
        "UPDATE risk_policy_snapshots SET canonical_policy_json = canonical_policy_json || ' ' "
        "WHERE policy_hash = ?",
        (policy_hash,),
    )


def _set_schema_version_real(conn, policy_hash):
    conn.execute(
        "UPDATE risk_policy_snapshots SET schema_version = 1.5 WHERE policy_hash = ?",
        (policy_hash,),
    )


def _set_evaluator_version_two(conn, policy_hash):
    conn.execute(
        "UPDATE risk_policy_snapshots SET evaluator_version = 2 WHERE policy_hash = ?",
        (policy_hash,),
    )


def _set_evaluator_version_real(conn, policy_hash):
    conn.execute(
        "UPDATE risk_policy_snapshots SET evaluator_version = 1.5 WHERE policy_hash = ?",
        (policy_hash,),
    )


def _set_first_recorded_naive(conn, policy_hash):
    conn.execute(
        "UPDATE risk_policy_snapshots SET first_recorded_at = '2026-08-02T01:00:00' "
        "WHERE policy_hash = ?",
        (policy_hash,),
    )


def _set_first_recorded_non_utc(conn, policy_hash):
    conn.execute(
        "UPDATE risk_policy_snapshots SET first_recorded_at = '2026-08-02T01:00:00+01:00' "
        "WHERE policy_hash = ?",
        (policy_hash,),
    )


@pytest.mark.parametrize(
    ("mutator", "match"),
    [
        (_set_policy_json_noncanonical, "canonical"),
        (_set_schema_version_real, "schema"),
        (_set_evaluator_version_two, "evaluator"),
        (_set_evaluator_version_real, "evaluator"),
        (_set_first_recorded_naive, "UTC"),
        (_set_first_recorded_non_utc, "UTC"),
    ],
)
def test_corrupt_snapshot_evidence_fails_closed(tmp_path, mutator, match):
    conn, trigger_key = _seeded(tmp_path)
    policy_hash = conn.execute(
        "SELECT policy_hash FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
    ).fetchone()[0]
    mutator(conn, policy_hash)
    conn.commit()

    with pytest.raises(RiskPolicyAdapterIntegrityError, match=match):
        RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


@pytest.mark.parametrize("corruption", ["wrong_shape", "duplicate", "missing", "extra"])
def test_malformed_or_noncanonical_policy_json_fails_closed(tmp_path, corruption):
    conn, trigger_key = _seeded(tmp_path)
    row = conn.execute(
        "SELECT p.policy_hash, p.canonical_policy_json "
        "FROM trigger_signal_envelopes e JOIN risk_policy_snapshots p "
        "ON p.policy_hash = e.policy_hash WHERE e.trigger_key = ?",
        (trigger_key,),
    ).fetchone()
    canonical_json = row["canonical_policy_json"]
    if corruption == "wrong_shape":
        corrupted = "1"
    elif corruption == "duplicate":
        corrupted = canonical_json.replace(
            '"schema_version":1', '"schema_version":1,"schema_version":1'
        )
    elif corruption == "missing":
        payload = json.loads(canonical_json)
        del payload["risk_config"]["gross_exposure_max_pct"]
        corrupted = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    else:
        payload = json.loads(canonical_json)
        payload["risk_config"]["untrusted_extra"] = 1
        corrupted = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    conn.execute(
        "UPDATE risk_policy_snapshots SET canonical_policy_json = ? WHERE policy_hash = ?",
        (corrupted, row["policy_hash"]),
    )
    conn.commit()

    with pytest.raises(RiskPolicyAdapterIntegrityError, match="risk-policy evidence"):
        RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_rehashed_snapshot_identity_cannot_hide_policy_content_mismatch(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    original_hash = conn.execute(
        "SELECT policy_hash FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
    ).fetchone()[0]
    false_hash = "0" * 64
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "UPDATE risk_policy_snapshots SET policy_hash = ? WHERE policy_hash = ?",
        (false_hash, original_hash),
    )
    conn.execute(
        "UPDATE trigger_signal_envelopes SET policy_hash = ? WHERE trigger_key = ?",
        (false_hash, trigger_key),
    )
    conn.commit()
    conn.execute("PRAGMA foreign_keys = ON")

    with pytest.raises(RiskPolicyAdapterIntegrityError, match="hash"):
        RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_nonfinite_json_constant_fails_closed_even_if_database_check_is_bypassed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    policy_hash = conn.execute(
        "SELECT policy_hash FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
    ).fetchone()[0]
    conn.execute("PRAGMA ignore_check_constraints = ON")
    conn.execute(
        "UPDATE risk_policy_snapshots SET canonical_policy_json = "
        "replace(canonical_policy_json, '\"risk_per_trade_pct\":1.0', "
        "'\"risk_per_trade_pct\":NaN') WHERE policy_hash = ?",
        (policy_hash,),
    )
    conn.commit()
    conn.execute("PRAGMA ignore_check_constraints = OFF")

    with pytest.raises(RiskPolicyAdapterIntegrityError, match="risk-policy evidence"):
        RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_evidence_constructor_rejects_unsafe_nested_risk_config():
    canonical = load_risk_config(DEFAULT_CONFIG_DIR)
    unsafe = RiskConfig.model_construct(
        **(canonical.model_dump() | {"risk_per_trade_pct": float("nan")})
    )
    policy = build_canonical_policy(canonical, 1)
    with pytest.raises(ValidationError):
        PersistedRiskPolicyEvidence(
            trigger_key="trigger",
            policy_hash=policy.policy_hash,
            schema_version=1,
            evaluator_version=1,
            risk_config=unsafe,
            canonical_policy_json=policy.canonical_policy_json,
            first_recorded_at=datetime.now(UTC),
        )


@pytest.mark.parametrize("trigger_key", [1, True, "", "   "])
def test_trigger_key_must_be_exact_nonempty_text_without_query(tmp_path, trigger_key):
    conn, _ = _seeded(tmp_path)
    statements = []
    conn.set_trace_callback(statements.append)
    with pytest.raises(RiskPolicyAdapterIntegrityError, match="trigger_key"):
        RiskPolicyAdapter(conn).get_for_trigger(trigger_key)
    assert statements == []
    conn.close()


def test_unavailable_schema_is_translated_without_writes_or_transaction_ownership():
    conn = sqlite3.connect(":memory:")
    before_changes = conn.total_changes
    before_transaction = conn.in_transaction

    with pytest.raises(RiskPolicyAdapterIntegrityError, match="SQLite read failed") as excinfo:
        RiskPolicyAdapter(conn).get_for_trigger("trigger")

    assert isinstance(excinfo.value.__cause__, sqlite3.OperationalError)
    assert conn.total_changes == before_changes
    assert conn.in_transaction is before_transaction
    conn.execute("SELECT 1")
    conn.close()


def test_closed_caller_connection_error_is_translated_without_reopening_it():
    conn = sqlite3.connect(":memory:")
    conn.close()

    with pytest.raises(RiskPolicyAdapterIntegrityError, match="SQLite read failed") as excinfo:
        RiskPolicyAdapter(conn).get_for_trigger("trigger")

    assert isinstance(excinfo.value.__cause__, sqlite3.ProgrammingError)
    with pytest.raises(sqlite3.ProgrammingError):
        conn.execute("SELECT 1")
