"""Real-SQLite tests for authoritative persisted strategy-signal envelope
retrieval (Phase 7B Slice 12, Task 1)."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config
from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.phase7b_signal_intake_models import RiskPolicySnapshotInput
from tradebot.execution.admission.phase7b_signal_intake_store import Phase7BSignalIntakeStore
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.signal_envelope_adapter import (
    PersistedSignalEnvelopeEvidence,
    SignalEnvelopeAdapter,
    SignalEnvelopeAdapterIntegrityError,
)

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


def test_reads_one_trigger_bound_signal_envelope_without_writes(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    statements = []
    before_changes = conn.total_changes
    before_transaction = conn.in_transaction
    conn.set_trace_callback(statements.append)

    evidence = SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)

    conn.set_trace_callback(None)
    assert evidence.trigger_key == trigger_key
    assert evidence.trigger_id == f"trg-id-{trigger_key}"
    assert evidence.trigger_type == "strategy_signal"
    assert evidence.envelope_schema_version == 1
    assert evidence.strategy_id == "spy_mean_reversion"
    assert evidence.symbol == "SPY"
    assert evidence.action == SignalAction.ENTER_LONG
    assert evidence.decision_time == BAR_END
    assert evidence.timeframe == TIMEFRAME
    assert evidence.source_bar_identity.startswith("bar-")
    assert evidence.payload_json
    assert evidence.payload_hash
    assert evidence.policy_hash
    assert evidence.economic_expiry_at == BAR_END + timedelta(hours=1)
    assert evidence.trigger_created_at.tzinfo is not None
    assert evidence.trigger_created_at.utcoffset() == timedelta(0)
    assert evidence.recorded_at.tzinfo is not None
    assert evidence.recorded_at.utcoffset() == timedelta(0)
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


def test_evidence_is_frozen_and_extra_forbidding(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    evidence = SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()

    with pytest.raises(ValidationError):
        evidence.symbol = "QQQ"
    with pytest.raises(ValidationError):
        PersistedSignalEnvelopeEvidence(
            **(evidence.model_dump() | {"unexpected_extra_field": "nope"})
        )


@pytest.mark.parametrize("trigger_key", [1, True, "", "   "])
def test_trigger_key_must_be_exact_nonempty_text_without_query(tmp_path, trigger_key):
    conn, _ = _seeded(tmp_path)
    statements = []
    conn.set_trace_callback(statements.append)
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="trigger_key"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    assert statements == []
    conn.close()


def test_missing_trigger_fails_closed(tmp_path):
    conn, _ = _seeded(tmp_path)
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="missing"):
        SignalEnvelopeAdapter(conn).get_for_trigger("missing-trigger")
    conn.close()


def test_wrong_trigger_type_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE triggers SET trigger_type = 'kill_switch' WHERE trigger_key = ?", (trigger_key,)
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="strategy_signal"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_missing_envelope_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute("DELETE FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,))
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="envelope"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_schema_version_wrong_type_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET schema_version = 1.5 WHERE trigger_key = ?",
        (trigger_key,),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="integer"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_timeframe_round_trip_mismatch_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET timeframe = '015minute:session_open' "
        "WHERE trigger_key = ?",
        (trigger_key,),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="round-trip"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_unsupported_action_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET action = 'sideways' WHERE trigger_key = ?",
        (trigger_key,),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="SignalAction"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_economic_expiry_not_after_decision_time_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET economic_expiry_at = decision_time "
        "WHERE trigger_key = ?",
        (trigger_key,),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="economic_expiry_at"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_naive_decision_time_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET decision_time = '2026-07-20T14:30:00' "
        "WHERE trigger_key = ?",
        (trigger_key,),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="UTC"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_unavailable_schema_is_translated_without_writes_or_transaction_ownership():
    conn = sqlite3.connect(":memory:")
    before_changes = conn.total_changes
    before_transaction = conn.in_transaction

    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="SQLite read failed") as excinfo:
        SignalEnvelopeAdapter(conn).get_for_trigger("trigger")

    assert isinstance(excinfo.value.__cause__, sqlite3.OperationalError)
    assert conn.total_changes == before_changes
    assert conn.in_transaction is before_transaction
    conn.execute("SELECT 1")
    conn.close()


def test_closed_caller_connection_error_is_translated_without_reopening_it():
    conn = sqlite3.connect(":memory:")
    conn.close()

    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="SQLite read failed") as excinfo:
        SignalEnvelopeAdapter(conn).get_for_trigger("trigger")

    assert isinstance(excinfo.value.__cause__, sqlite3.ProgrammingError)
    with pytest.raises(sqlite3.ProgrammingError):
        conn.execute("SELECT 1")
