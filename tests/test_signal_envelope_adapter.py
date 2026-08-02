"""Real-SQLite tests for authoritative persisted strategy-signal envelope
retrieval (Phase 7B Slice 12, Tasks 1-3)."""

from __future__ import annotations

import ast
import inspect
import json
import re
import sqlite3
import subprocess
import sys
import textwrap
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


def _load_payload(conn: sqlite3.Connection, trigger_key: str) -> dict:
    row = conn.execute(
        "SELECT payload_json FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
    ).fetchone()
    return json.loads(row[0])


def _set_payload(
    conn: sqlite3.Connection, trigger_key: str, payload: dict, *, canonical: bool = True
) -> None:
    text = (
        json.dumps(payload, sort_keys=True, separators=(",", ":"))
        if canonical
        else json.dumps(payload, sort_keys=False, indent=2)
    )
    conn.execute(
        "UPDATE trigger_signal_envelopes SET payload_json = ? WHERE trigger_key = ?",
        (text, trigger_key),
    )
    conn.commit()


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


def test_timeframe_with_trailing_newline_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET timeframe = '15minute:session_open\n' "
        "WHERE trigger_key = ?",
        (trigger_key,),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="not a valid persisted"):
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


# --- Phase 7B Slice 12, Task 2: canonical payload and identity agreement ---


def test_envelope_schema_version_wrong_value_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET schema_version = 2 WHERE trigger_key = ?",
        (trigger_key,),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="envelope_schema_version"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_zero_timeframe_amount_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET timeframe = '0minute:session_open' "
        "WHERE trigger_key = ?",
        (trigger_key,),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="positive"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_overlong_timeframe_amount_digit_string_fails_closed_without_raw_exception(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET timeframe = ? WHERE trigger_key = ?",
        ("9" * 5000 + "minute:session_open", trigger_key),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="digit") as excinfo:
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    assert not isinstance(excinfo.value.__cause__, ValueError)
    conn.close()


def test_timeframe_amount_exceeding_maximum_bound_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET timeframe = '999999minute:session_open' "
        "WHERE trigger_key = ?",
        (trigger_key,),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="maximum"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def _set_source_signal_key(conn, trigger_key):
    conn.execute(
        "UPDATE triggers SET source_signal_key = 'fake-identity' WHERE trigger_key = ?",
        (trigger_key,),
    )


def _set_control_epoch_id(conn, trigger_key):
    conn.execute(
        "UPDATE triggers SET control_epoch_id = 'fake-identity' WHERE trigger_key = ?",
        (trigger_key,),
    )


def _set_liquidation_batch_id(conn, trigger_key):
    conn.execute(
        "UPDATE triggers SET liquidation_batch_id = 'fake-identity' WHERE trigger_key = ?",
        (trigger_key,),
    )


_ALTERNATE_TRIGGER_IDENTITY_MUTATORS = {
    "source_signal_key": _set_source_signal_key,
    "control_epoch_id": _set_control_epoch_id,
    "liquidation_batch_id": _set_liquidation_batch_id,
}


@pytest.mark.parametrize("field", ["source_signal_key", "control_epoch_id", "liquidation_batch_id"])
def test_alternate_trigger_identity_must_be_null(tmp_path, field):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    _ALTERNATE_TRIGGER_IDENTITY_MUTATORS[field](conn, trigger_key)
    conn.commit()
    conn.execute("PRAGMA foreign_keys = ON")
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match=field):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_trigger_id_disagreement_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE triggers SET trigger_id = 'trg-id-not-the-real-key' WHERE trigger_key = ?",
        (trigger_key,),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="trigger_id"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


@pytest.mark.parametrize(
    ("mutation_field", "mutation_value"),
    [
        ("strategy_id", "other_strategy"),
        ("symbol", "QQQ"),
        ("action", "exit_long"),
        ("decision_time", "2026-07-20T15:30:00+00:00"),
    ],
)
def test_payload_field_disagrees_with_persisted_column_fails_closed(
    tmp_path, mutation_field, mutation_value
):
    conn, trigger_key = _seeded(tmp_path)
    payload = _load_payload(conn, trigger_key)
    payload[mutation_field] = mutation_value
    _set_payload(conn, trigger_key, payload)
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match=f"payload {mutation_field}"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_payload_reason_wrong_type_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    payload = _load_payload(conn, trigger_key)
    payload["reason"] = 5
    _set_payload(conn, trigger_key, payload)
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="reason"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_payload_missing_field_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    payload = _load_payload(conn, trigger_key)
    del payload["reason"]
    _set_payload(conn, trigger_key, payload)
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="exactly the persisted"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_payload_extra_field_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    payload = _load_payload(conn, trigger_key)
    payload["unexpected_extra_field"] = "nope"
    _set_payload(conn, trigger_key, payload)
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="exactly the persisted"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


@pytest.mark.parametrize("schema_version", [2, "1", True])
def test_payload_schema_version_wrong_value_or_type_fails_closed(tmp_path, schema_version):
    conn, trigger_key = _seeded(tmp_path)
    payload = _load_payload(conn, trigger_key)
    payload["schema_version"] = schema_version
    _set_payload(conn, trigger_key, payload)
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="schema_version"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


@pytest.mark.parametrize(
    "mutate_timeframe",
    [
        lambda tf: tf | {"amount": tf["amount"] + 1},
        lambda tf: tf | {"unit": "hour"},
        lambda tf: tf | {"anchor": "calendar"},
        lambda tf: tf | {"amount": True},
        lambda tf: {k: v for k, v in tf.items() if k != "anchor"},
        lambda tf: tf | {"unexpected": "nope"},
    ],
)
def test_payload_timeframe_disagrees_with_persisted_timeframe_fails_closed(
    tmp_path, mutate_timeframe
):
    conn, trigger_key = _seeded(tmp_path)
    payload = _load_payload(conn, trigger_key)
    payload["timeframe"] = mutate_timeframe(payload["timeframe"])
    _set_payload(conn, trigger_key, payload)
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="payload timeframe"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_payload_duplicate_key_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    canonical_json = conn.execute(
        "SELECT payload_json FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
    ).fetchone()[0]
    duplicated = canonical_json.replace(
        '"schema_version":1', '"schema_version":1,"schema_version":1'
    )
    conn.execute(
        "UPDATE trigger_signal_envelopes SET payload_json = ? WHERE trigger_key = ?",
        (duplicated, trigger_key),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="duplicate"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_payload_malformed_json_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute("PRAGMA ignore_check_constraints = ON")
    conn.execute(
        "UPDATE trigger_signal_envelopes SET payload_json = ? WHERE trigger_key = ?",
        ("{not valid json", trigger_key),
    )
    conn.commit()
    conn.execute("PRAGMA ignore_check_constraints = OFF")
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="valid JSON"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


@pytest.mark.parametrize("wrong_shape_json", ["1", "[]", '"just a string"', "null"])
def test_payload_wrong_shape_fails_closed(tmp_path, wrong_shape_json):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET payload_json = ? WHERE trigger_key = ?",
        (wrong_shape_json, trigger_key),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="exactly the persisted"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_payload_noncanonical_bytes_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    payload = _load_payload(conn, trigger_key)
    _set_payload(conn, trigger_key, payload, canonical=False)
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="canonical compact sorted JSON"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_payload_nonfinite_constant_fails_closed_even_if_database_check_is_bypassed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    canonical_json = conn.execute(
        "SELECT payload_json FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,)
    ).fetchone()[0]
    corrupted = canonical_json.replace('"schema_version":1', '"schema_version":NaN')
    conn.execute("PRAGMA ignore_check_constraints = ON")
    conn.execute(
        "UPDATE trigger_signal_envelopes SET payload_json = ? WHERE trigger_key = ?",
        (corrupted, trigger_key),
    )
    conn.commit()
    conn.execute("PRAGMA ignore_check_constraints = OFF")
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="non-finite"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_payload_hash_disagreement_fails_closed(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET payload_hash = ? WHERE trigger_key = ?",
        ("0" * 64, trigger_key),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="payload_hash"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


@pytest.mark.parametrize(
    "malformed_identity",
    [
        "bar-" + "A" * 64,
        "bar-" + "0" * 63,
        "bar-" + "0" * 65,
        "0" * 64,
        "bar-not-hex-" + "0" * 52,
        "bar-" + "0" * 64 + "\n",
    ],
)
def test_source_bar_identity_malformed_shape_fails_closed(tmp_path, malformed_identity):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET source_bar_identity = ? WHERE trigger_key = ?",
        (malformed_identity, trigger_key),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="source_bar_identity"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


@pytest.mark.parametrize(
    "malformed_hash",
    [
        "A" * 64,
        "0" * 63,
        "0" * 65,
        "not-a-hash-" + "0" * 53,
        "0" * 64 + "\n",
    ],
)
def test_policy_hash_malformed_shape_fails_closed(tmp_path, malformed_hash):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "UPDATE trigger_signal_envelopes SET policy_hash = ? WHERE trigger_key = ?",
        (malformed_hash, trigger_key),
    )
    conn.commit()
    conn.execute("PRAGMA foreign_keys = ON")
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="policy_hash"):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


@pytest.mark.parametrize(
    ("bad_decision_time", "match"),
    [
        ("not-a-timestamp", "ISO-8601"),
        ("2026-07-20T15:30:00+01:00", "UTC"),
        ("2026-07-20T14:30:00Z", "canonical"),
        ("2026-07-20T14:30:00-00:00", "canonical"),
        ("2026-07-20T14:30:00.000000+00:00", "canonical"),
    ],
)
def test_decision_time_malformed_or_noncanonical_fails_closed(tmp_path, bad_decision_time, match):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET decision_time = ? WHERE trigger_key = ?",
        (bad_decision_time, trigger_key),
    )
    conn.commit()
    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match=match):
        SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()


def test_unsafe_model_construct_bypasses_validation_but_ordinary_reconstruction_rejects_it(
    tmp_path,
):
    conn, trigger_key = _seeded(tmp_path)
    evidence = SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()

    unsafe_dump = evidence.model_dump() | {"trigger_id": "trg-id-not-the-real-key"}
    unsafe_evidence = PersistedSignalEnvelopeEvidence.model_construct(**unsafe_dump)
    assert unsafe_evidence.trigger_id == "trg-id-not-the-real-key"

    with pytest.raises(ValidationError, match="trigger_id"):
        PersistedSignalEnvelopeEvidence(**unsafe_dump)


def test_ordinary_reconstruction_rejects_trigger_key_disagreement(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    evidence = SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()

    mutated = evidence.model_dump() | {"trigger_key": "trg-0000000000000000000000000000"}
    with pytest.raises(ValidationError, match="trigger_key"):
        PersistedSignalEnvelopeEvidence(**mutated)


def test_ordinary_reconstruction_rejects_bool_schema_version(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    evidence = SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()

    mutated = evidence.model_dump() | {"envelope_schema_version": True}
    with pytest.raises(ValidationError):
        PersistedSignalEnvelopeEvidence(**mutated)


@pytest.mark.parametrize(
    "unsafe_timeframe",
    [
        Timeframe.model_construct(amount=15, unit=TimeframeUnit.MINUTE),
        Timeframe.model_construct(amount=15, anchor=AnchorMode.SESSION_OPEN),
        Timeframe.model_construct(amount=15, unit="minute", anchor=AnchorMode.SESSION_OPEN),
        Timeframe.model_construct(amount=15, unit=TimeframeUnit.MINUTE, anchor="session_open"),
        Timeframe.model_construct(
            amount=True, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN
        ),
        Timeframe.model_construct(
            amount=0, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN
        ),
        Timeframe.model_construct(
            amount=999_999, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN
        ),
    ],
    ids=[
        "missing-anchor",
        "missing-unit",
        "raw-string-unit",
        "raw-string-anchor",
        "bool-amount",
        "zero-amount",
        "over-bound-amount",
    ],
)
def test_ordinary_reconstruction_rejects_unsafe_nested_timeframe_model_construct(
    tmp_path, unsafe_timeframe
):
    conn, trigger_key = _seeded(tmp_path)
    evidence = SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()

    mutated = evidence.model_dump() | {"timeframe": unsafe_timeframe}
    with pytest.raises(ValidationError):
        PersistedSignalEnvelopeEvidence(**mutated)


@pytest.mark.parametrize(
    "field",
    [
        "trigger_key",
        "trigger_id",
        "strategy_id",
        "symbol",
        "source_bar_identity",
        "payload_json",
        "payload_hash",
        "policy_hash",
    ],
)
@pytest.mark.parametrize("blank", ["", "   "])
def test_ordinary_reconstruction_rejects_empty_or_whitespace_text_fields(tmp_path, field, blank):
    conn, trigger_key = _seeded(tmp_path)
    evidence = SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()

    mutated = evidence.model_dump() | {field: blank}
    with pytest.raises(ValidationError):
        PersistedSignalEnvelopeEvidence(**mutated)


@pytest.mark.parametrize(
    ("field", "trailing_value"),
    [
        ("source_bar_identity", "bar-" + "0" * 64 + "\n"),
        ("policy_hash", "0" * 64 + "\n"),
    ],
)
def test_ordinary_reconstruction_rejects_trailing_newline_on_hex_shaped_fields(
    tmp_path, field, trailing_value
):
    conn, trigger_key = _seeded(tmp_path)
    evidence = SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
    conn.close()

    mutated = evidence.model_dump() | {field: trailing_value}
    with pytest.raises(ValidationError, match=field):
        PersistedSignalEnvelopeEvidence(**mutated)


# --- Phase 7B Slice 12, Task 3: one-read, zero-write SQLite boundary and
# error containment ---


class _StatementRecordingConnection:
    """Fake caller-owned connection that proxies `execute()` to a real
    connection while recording every SQL statement and refusing any other
    connection-level access, so a passing test proves `get_for_trigger`
    issues exactly one read and never opens, closes, or transacts the
    caller connection."""

    def __init__(self, real_conn: sqlite3.Connection) -> None:
        self._real_conn = real_conn
        self.executed_statements: list[str] = []

    def execute(self, sql: str, parameters: tuple = ()):
        self.executed_statements.append(sql)
        return self._real_conn.execute(sql, parameters)

    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"unexpected caller connection access: {name!r}")


class _FaultInjectingCursor:
    """Wraps a real cursor and can raise `sqlite3.Error` at exactly one of
    description access, `fetchone()`, or `close()`, while always recording
    whether `close()` was actually invoked."""

    def __init__(self, real_cursor: sqlite3.Cursor, fault_at: str | None) -> None:
        self._real_cursor = real_cursor
        self._fault_at = fault_at
        self.close_called = False

    @property
    def description(self):
        if self._fault_at == "description":
            raise sqlite3.OperationalError("injected description fault")
        return self._real_cursor.description

    def fetchone(self):
        if self._fault_at == "fetchone":
            raise sqlite3.OperationalError("injected fetchone fault")
        return self._real_cursor.fetchone()

    def close(self) -> None:
        self.close_called = True
        if self._fault_at == "close":
            raise sqlite3.OperationalError("injected close fault")
        self._real_cursor.close()


class _FaultInjectingConnection:
    """Wraps a real connection and can raise `sqlite3.Error` from
    `execute()` itself, or hand back a `_FaultInjectingCursor` that injects
    a fault at exactly one later stage."""

    def __init__(self, real_conn: sqlite3.Connection, fault_at: str | None) -> None:
        self._real_conn = real_conn
        self._fault_at = fault_at
        self.last_cursor: _FaultInjectingCursor | None = None

    def execute(self, sql: str, parameters: tuple = ()):
        if self._fault_at == "execute":
            raise sqlite3.OperationalError("injected execute fault")
        real_cursor = self._real_conn.execute(sql, parameters)
        self.last_cursor = _FaultInjectingCursor(real_cursor, self._fault_at)
        return self.last_cursor


def test_get_for_trigger_issues_exactly_one_explicit_column_select_and_no_other_access(
    tmp_path,
):
    conn, trigger_key = _seeded(tmp_path)
    before_changes = conn.total_changes
    before_transaction = conn.in_transaction
    fake_conn = _StatementRecordingConnection(conn)

    evidence = SignalEnvelopeAdapter(fake_conn).get_for_trigger(trigger_key)

    assert evidence.trigger_key == trigger_key
    assert len(fake_conn.executed_statements) == 1
    normalized = " ".join(fake_conn.executed_statements[0].split()).upper()
    assert normalized.startswith("SELECT ")
    assert "SELECT *" not in normalized
    assert "FROM TRIGGERS AS T" in normalized
    assert "LEFT JOIN TRIGGER_SIGNAL_ENVELOPES AS E" in normalized
    for forbidden in (
        "INSERT",
        "UPDATE",
        "DELETE",
        "REPLACE",
        "PRAGMA",
        "BEGIN",
        "SAVEPOINT",
        "COMMIT",
        "ROLLBACK",
    ):
        assert forbidden not in normalized
    assert conn.total_changes == before_changes
    assert conn.in_transaction is before_transaction
    conn.close()


def test_cursor_closes_on_success(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    fault_conn = _FaultInjectingConnection(conn, fault_at=None)

    evidence = SignalEnvelopeAdapter(fault_conn).get_for_trigger(trigger_key)

    assert evidence.trigger_key == trigger_key
    assert fault_conn.last_cursor is not None
    assert fault_conn.last_cursor.close_called is True
    conn.close()


def test_cursor_closes_before_a_validation_failure_is_raised(tmp_path):
    conn, trigger_key = _seeded(tmp_path)
    conn.execute(
        "UPDATE triggers SET trigger_type = 'kill_switch' WHERE trigger_key = ?", (trigger_key,)
    )
    conn.commit()
    fault_conn = _FaultInjectingConnection(conn, fault_at=None)

    with pytest.raises(SignalEnvelopeAdapterIntegrityError, match="strategy_signal"):
        SignalEnvelopeAdapter(fault_conn).get_for_trigger(trigger_key)

    assert fault_conn.last_cursor is not None
    assert fault_conn.last_cursor.close_called is True
    conn.close()


@pytest.mark.parametrize("fault_at", ["execute", "description", "fetchone", "close"])
def test_sqlite_error_at_each_read_stage_is_contained_without_leaking_raw_sqlite(
    tmp_path, fault_at
):
    conn, trigger_key = _seeded(tmp_path)
    before_changes = conn.total_changes
    before_transaction = conn.in_transaction
    fault_conn = _FaultInjectingConnection(conn, fault_at)

    with pytest.raises(SignalEnvelopeAdapterIntegrityError) as excinfo:
        SignalEnvelopeAdapter(fault_conn).get_for_trigger(trigger_key)

    assert isinstance(excinfo.value.__cause__, sqlite3.Error)
    if fault_at != "execute":
        assert fault_conn.last_cursor is not None
        assert fault_conn.last_cursor.close_called is True
    assert conn.total_changes == before_changes
    assert conn.in_transaction is before_transaction
    conn.execute("SELECT 1")
    conn.close()


def test_production_query_has_explicit_aliased_columns_and_exactly_one_left_join():
    source = textwrap.dedent(inspect.getsource(SignalEnvelopeAdapter.get_for_trigger))
    tree = ast.parse(source)
    execute_calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "execute"
    ]
    assert len(execute_calls) == 1
    sql_arg = execute_calls[0].args[0]
    assert isinstance(sql_arg, ast.Constant) and isinstance(sql_arg.value, str)
    sql = " ".join(sql_arg.value.split())

    assert sql.upper().count(" JOIN ") == 1
    assert "LEFT JOIN trigger_signal_envelopes AS e ON e.trigger_key = t.trigger_key" in sql
    assert "FROM triggers AS t" in sql
    for forbidden_join in ("INNER JOIN", "RIGHT JOIN", "FULL JOIN", "CROSS JOIN"):
        assert forbidden_join not in sql.upper()

    select_clause = sql[len("SELECT ") : sql.upper().index(" FROM ")]
    assert "*" not in select_clause
    columns = [column.strip() for column in select_clause.split(",")]
    assert len(columns) >= 2
    column_pattern = re.compile(r"^[a-z]\.[a-z_]+ AS [a-z_]+$")
    assert all(column_pattern.fullmatch(column) for column in columns), columns


def test_signal_envelope_adapter_guards_remain_active_under_python_dash_o(tmp_path):
    db_path = tmp_path / "opt_journal.sqlite3"
    script = textwrap.dedent("""
        import sys
        sys.path.insert(0, {src!r})
        import sqlite3
        from datetime import UTC, datetime, timedelta
        from pathlib import Path
        from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config
        from tradebot.core.models import Bar, Signal, SignalAction
        from tradebot.core.sqlite_util import open_connection
        from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.phase7b_signal_intake_models import (
            RiskPolicySnapshotInput,
        )
        from tradebot.execution.admission.phase7b_signal_intake_store import (
            Phase7BSignalIntakeStore,
        )
        from tradebot.execution.admission.schema import init_schema
        from tradebot.execution.signal_envelope_adapter import (
            SignalEnvelopeAdapter,
            SignalEnvelopeAdapterIntegrityError,
        )

        timeframe = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
        end = datetime(2026, 7, 20, 14, 30, 0, tzinfo=UTC)
        start = end - timedelta(minutes=15)
        bar = Bar(symbol="SPY", timeframe=timeframe, start=start, end=end, open=1.0, high=1.0,
                   low=1.0, close=1.0, volume=1.0, is_partial=False)
        signal = Signal(strategy_id="s", symbol="SPY", timeframe=timeframe,
                         action=SignalAction.ENTER_LONG, decision_time=end)

        db_path = Path({db_path!r})
        conn = open_connection(db_path)
        init_schema(conn)
        migrate_phase7b_schema(conn)
        record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
            signal=signal, source_bar=bar,
            policy_snapshot=RiskPolicySnapshotInput(
                evaluator_version=1, policy=load_risk_config(DEFAULT_CONFIG_DIR)
            ),
            economic_expiry_at=end + timedelta(hours=1),
        )
        trigger_key = record.trigger_key

        conn.execute(
            "UPDATE triggers SET trigger_type = 'kill_switch' WHERE trigger_key = ?",
            (trigger_key,),
        )
        conn.commit()
        try:
            SignalEnvelopeAdapter(conn).get_for_trigger(trigger_key)
        except SignalEnvelopeAdapterIntegrityError:
            pass
        else:
            raise SystemExit("expected SignalEnvelopeAdapterIntegrityError for wrong trigger_type")
        conn.close()

        memory_conn = sqlite3.connect(":memory:")
        try:
            SignalEnvelopeAdapter(memory_conn).get_for_trigger("trigger")
        except SignalEnvelopeAdapterIntegrityError as exc:
            if not isinstance(exc.__cause__, sqlite3.OperationalError):
                raise SystemExit("expected chained sqlite3.OperationalError cause")
        else:
            raise SystemExit("expected SignalEnvelopeAdapterIntegrityError for unavailable schema")
        memory_conn.close()

        print("OK")
        """).format(
        src=str(Path(__file__).resolve().parents[1] / "src"),
        db_path=str(db_path),
    )
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout
