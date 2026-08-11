"""Phase 7B Slice 4 — Strategy Signal Intake and Evidence Capture.

Tests for `phase7b_signal_intake_store.Phase7BSignalIntakeStore.
record_strategy_signal()`, the one public operation that durably records a
strategy Signal's evidence — `triggers`, `trigger_signal_envelopes`, and
`risk_policy_snapshots` — inside exactly one Phase7BUnitOfWork transaction
(PROJECT.md §16, PHASE_7B_SLICE_4_FINAL_PLAN.txt).

All prerequisite rows are built through real production functions —
`phase7b_schema.migrate_phase7b_schema` (schema migration), this slice's own
`record_strategy_signal` (trigger/envelope/snapshot creation), `AdmissionStore.
t1_decision_and_initial_reservation`, `Phase7BEntryReservationStore.
admit_entry_reservation`, and `Phase7BAttemptStore.claim_attempt` for the
integration tests — never hand-built rows imitating their output. Where a
replay-conflict test needs a corrupted or schema-unreachable persisted row,
that row is fixture-mutated directly via raw SQL against an already
real-production-created row, with a comment explaining why (mirroring
test_phase7b_entry_reservation_admission.py's own convention).
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import subprocess
import sys
import textwrap
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

import tradebot.execution.admission.phase7b_signal_intake_store as signal_intake_module
import tradebot.execution.admission.store as admission_store_module
from tradebot.core.config import DEFAULT_CONFIG_DIR, RiskConfig, load_risk_config
from tradebot.core.identity import build_bar_identity, build_trigger_key_for_signal
from tradebot.core.models import Bar, Signal, SignalAction
from tradebot.core.sqlite_util import open_connection
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit
from tradebot.execution.admission.phase7b_attempt_store import Phase7BAttemptStore
from tradebot.execution.admission.phase7b_entry_reservation_store import (
    Phase7BEntryReservationStore,
)
from tradebot.execution.admission.phase7b_models import AttemptBlockedByHoldError
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema, now_epoch_us
from tradebot.execution.admission.phase7b_signal_intake_models import (
    EconomicExpiryNotAfterDecisionTimeError,
    EnvelopeConflictError,
    InvalidRiskPolicySnapshotError,
    NonFiniteBarValueError,
    NonFinitePolicyValueError,
    PartialSourceBarRejectedError,
    PolicySnapshotConflictError,
    RiskPolicySnapshotInput,
    SignalBarDecisionTimeMismatchError,
    SignalBarSymbolMismatchError,
    SignalBarTimeframeMismatchError,
    SignalIntakePersistenceInvariantError,
    SignalIntakeRecord,
    TriggerConflictError,
)
from tradebot.execution.admission.phase7b_signal_intake_store import (
    Phase7BSignalIntakeStore,
    _dumps_or_raise,
)
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import (
    AdmissionStore,
    StrategySignalEntryReservationActionMismatchError,
    StrategySignalEnvelopePrerequisiteError,
)
from tradebot.risk.policy_authority import (
    POLICY_CONTENT_SCHEMA_VERSION_V1,
    UnsupportedRiskEvaluatorVersionError,
)

STRATEGY_ID = "spy_mean_reversion"
SYMBOL = "SPY"
TIMEFRAME = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
BAR_START = datetime(2026, 7, 20, 14, 15, 0, tzinfo=UTC)
BAR_END = datetime(2026, 7, 20, 14, 30, 0, tzinfo=UTC)


def _migrated_db(tmp_path: Path) -> Path:
    """A fresh Phase 7A schema, migrated to Phase 7B — no legacy rows."""
    db_path = tmp_path / "journal.sqlite3"
    conn = open_connection(db_path)
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
    finally:
        conn.close()
    return db_path


def _bar(**overrides) -> Bar:
    fields = dict(
        symbol=SYMBOL,
        timeframe=TIMEFRAME,
        start=BAR_START,
        end=BAR_END,
        open=450.0,
        high=451.0,
        low=449.5,
        close=450.5,
        volume=10_000.0,
        is_partial=False,
    )
    fields.update(overrides)
    return Bar(**fields)


def _nonfinite_bar(field: str, value: float) -> Bar:
    """A single-field NaN is always safe against Bar's own ordering
    validators (any comparison against NaN is False). A single-field +inf
    on open/low/close would violate Bar's own high>=max(...)/low<=min(...)
    checks unless every OHLC field is +inf together — so +inf on an OHLC
    field sets all four together; +inf on volume alone is always safe
    (Bar only checks volume >= 0)."""
    base = dict(
        symbol=SYMBOL,
        timeframe=TIMEFRAME,
        start=BAR_START,
        end=BAR_END,
        open=450.0,
        high=451.0,
        low=449.5,
        close=450.5,
        volume=10_000.0,
        is_partial=False,
    )
    if field == "volume" or math.isnan(value):
        base[field] = value
    else:
        base["open"] = base["high"] = base["low"] = base["close"] = value
    # Bar itself now rejects non-finite fields (Phase 7B Slice 6); use
    # pydantic's explicit unsafe construction to bypass that validator so
    # the intake store's own finite sweep remains exercised as a second,
    # independent defensive boundary.
    return Bar.model_construct(**base)


def _signal(**overrides) -> Signal:
    fields = dict(
        strategy_id=STRATEGY_ID,
        symbol=SYMBOL,
        timeframe=TIMEFRAME,
        action=SignalAction.ENTER_LONG,
        decision_time=BAR_END,
        reason="close > mean + 1.5 sigma",
    )
    fields.update(overrides)
    return Signal(**fields)


def _real_risk_config(**overrides) -> RiskConfig:
    base = load_risk_config(DEFAULT_CONFIG_DIR).model_dump()
    base.update(overrides)
    return RiskConfig(**base)


def _policy_snapshot(**overrides) -> RiskPolicySnapshotInput:
    fields = dict(evaluator_version=1, policy=_real_risk_config())
    fields.update(overrides)
    return RiskPolicySnapshotInput(**fields)


def _economic_expiry() -> datetime:
    return BAR_END + timedelta(hours=1)


def _seeded(tmp_path: Path):
    """A real, already-recorded signal intake — connection left open for
    the caller to mutate/replay against and responsible for closing."""
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    signal = _signal()
    bar = _bar()
    policy_snapshot = _policy_snapshot()
    expiry = _economic_expiry()
    record = store.record_strategy_signal(
        signal=signal, source_bar=bar, policy_snapshot=policy_snapshot, economic_expiry_at=expiry
    )
    return conn, store, signal, bar, policy_snapshot, expiry, record


def _row_counts(conn: sqlite3.Connection) -> tuple[int, int, int]:
    triggers = conn.execute("SELECT COUNT(*) AS n FROM triggers").fetchone()["n"]
    envelopes = conn.execute("SELECT COUNT(*) AS n FROM trigger_signal_envelopes").fetchone()["n"]
    snapshots = conn.execute("SELECT COUNT(*) AS n FROM risk_policy_snapshots").fetchone()["n"]
    return triggers, envelopes, snapshots


# --------------------------------------------------------------------------
# 1-2: happy path / exact replay
# --------------------------------------------------------------------------


def test_happy_path_creates_all_three_rows(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    record = store.record_strategy_signal(
        signal=_signal(),
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )

    trigger_row = conn.execute(
        "SELECT * FROM triggers WHERE trigger_key = ?", (record.trigger_key,)
    ).fetchone()
    envelope_row = conn.execute(
        "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?", (record.trigger_key,)
    ).fetchone()
    snapshot_row = conn.execute(
        "SELECT * FROM risk_policy_snapshots WHERE policy_hash = ?", (record.policy_hash,)
    ).fetchone()

    assert trigger_row is not None
    assert envelope_row is not None
    assert snapshot_row is not None
    assert record.trigger_id == trigger_row["trigger_id"] == f"trg-id-{record.trigger_key}"
    assert trigger_row["trigger_type"] == "strategy_signal"
    assert trigger_row["source_signal_key"] is None
    assert trigger_row["control_epoch_id"] is None
    assert trigger_row["liquidation_batch_id"] is None
    assert envelope_row["strategy_id"] == STRATEGY_ID
    assert envelope_row["symbol"] == SYMBOL
    assert envelope_row["action"] == "enter_long"
    # The dedicated envelope timeframe column is the flat f"{amount}{unit}:{anchor}"
    # TEXT value — distinct from the DTO's typed Timeframe and from payload_json's
    # structured {"amount", "unit", "anchor"} representation (see the payload_json
    # pinning test below).
    assert envelope_row["timeframe"] == "15minute:session_open"
    assert record.trigger_type == "strategy_signal"
    assert record.envelope_schema_version == 1
    assert record.action == SignalAction.ENTER_LONG
    assert record.timeframe == TIMEFRAME
    assert envelope_row["policy_hash"] == record.policy_hash == snapshot_row["policy_hash"]
    assert snapshot_row["evaluator_version"] == 1
    conn.close()


def test_record_strategy_signal_stamps_trigger_and_envelope_from_an_injected_now(tmp_path):
    """Task 5D Critical 1 remediation: `triggers.created_at`/
    `trigger_signal_envelopes.recorded_at` must agree with an explicit
    caller-supplied historical `now` (RiskContextService's own trusted
    `evaluated_at`) rather than the real wall clock intake genuinely ran
    at. Omitting `now` preserves the exact pre-existing real-wall-clock
    behavior for every other caller (see the companion default-preserved
    test below)."""
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    injected_now = datetime(2019, 3, 4, 5, 6, 7, tzinfo=UTC)

    record = store.record_strategy_signal(
        signal=_signal(),
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
        now=injected_now,
    )

    trigger_row = conn.execute(
        "SELECT created_at FROM triggers WHERE trigger_key = ?", (record.trigger_key,)
    ).fetchone()
    envelope_row = conn.execute(
        "SELECT recorded_at FROM trigger_signal_envelopes WHERE trigger_key = ?",
        (record.trigger_key,),
    ).fetchone()
    assert trigger_row["created_at"] == injected_now.isoformat()
    assert envelope_row["recorded_at"] == injected_now.isoformat()
    conn.close()


def test_record_strategy_signal_defaults_to_the_real_wall_clock_when_now_is_omitted(tmp_path):
    """No `now` argument at all must reproduce the exact pre-existing
    real-wall-clock behavior -- never silently default to some fixed
    epoch/placeholder value."""
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    before = datetime.now(UTC)

    record = store.record_strategy_signal(
        signal=_signal(),
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    after = datetime.now(UTC)

    trigger_row = conn.execute(
        "SELECT created_at FROM triggers WHERE trigger_key = ?", (record.trigger_key,)
    ).fetchone()
    stamped = datetime.fromisoformat(trigger_row["created_at"])
    assert before <= stamped <= after
    conn.close()


def test_signal_intake_uses_shared_canonical_policy_authority(tmp_path, monkeypatch):
    calls = []
    real_builder = signal_intake_module.build_canonical_policy

    def recording_builder(policy, evaluator_version, *, schema_version):
        calls.append((policy, evaluator_version, schema_version))
        return real_builder(policy, evaluator_version, schema_version=schema_version)

    monkeypatch.setattr(signal_intake_module, "build_canonical_policy", recording_builder)
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    policy_snapshot = _policy_snapshot()
    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=_signal(),
        source_bar=_bar(),
        policy_snapshot=policy_snapshot,
        economic_expiry_at=_economic_expiry(),
    )

    assert calls == [
        (policy_snapshot.policy, 1, signal_intake_module.LATEST_POLICY_CONTENT_SCHEMA_VERSION)
    ]
    assert record.policy_hash == "df6f78e0d5a741b8d84b57af5984cd0b874745183fb0a5d15b7dedff587486b9"
    conn.close()


def test_signal_intake_uses_shared_bar_identity_authority(tmp_path, monkeypatch):
    calls = []
    real_builder = signal_intake_module.build_bar_identity

    def recording_builder(bar):
        calls.append(bar)
        return real_builder(bar)

    monkeypatch.setattr(signal_intake_module, "build_bar_identity", recording_builder)
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    bar = _bar()
    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=_signal(),
        source_bar=bar,
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )

    assert calls == [bar]
    assert record.source_bar_identity == build_bar_identity(bar)
    conn.close()


def test_exact_replay_is_a_zero_write_noop(tmp_path):
    conn, store, signal, bar, policy_snapshot, expiry, first = _seeded(tmp_path)
    before = _row_counts(conn)

    second = store.record_strategy_signal(
        signal=signal, source_bar=bar, policy_snapshot=policy_snapshot, economic_expiry_at=expiry
    )

    assert second == first
    assert _row_counts(conn) == before
    conn.close()


# --------------------------------------------------------------------------
# 3-6: input validation
# --------------------------------------------------------------------------


def test_symbol_mismatch_rejected(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    with pytest.raises(SignalBarSymbolMismatchError):
        store.record_strategy_signal(
            signal=_signal(symbol="QQQ"),
            source_bar=_bar(),
            policy_snapshot=_policy_snapshot(),
            economic_expiry_at=_economic_expiry(),
        )
    assert _row_counts(conn) == (0, 0, 0)
    conn.close()


def test_timeframe_mismatch_rejected(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    other_timeframe = Timeframe(
        amount=30, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN
    )
    with pytest.raises(SignalBarTimeframeMismatchError):
        store.record_strategy_signal(
            signal=_signal(timeframe=other_timeframe),
            source_bar=_bar(),
            policy_snapshot=_policy_snapshot(),
            economic_expiry_at=_economic_expiry(),
        )
    assert _row_counts(conn) == (0, 0, 0)
    conn.close()


def test_decision_time_mismatch_rejected(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    with pytest.raises(SignalBarDecisionTimeMismatchError):
        store.record_strategy_signal(
            signal=_signal(decision_time=BAR_END + timedelta(minutes=1)),
            source_bar=_bar(),
            policy_snapshot=_policy_snapshot(),
            economic_expiry_at=_economic_expiry(),
        )
    assert _row_counts(conn) == (0, 0, 0)
    conn.close()


def test_partial_bar_rejected(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    with pytest.raises(PartialSourceBarRejectedError):
        store.record_strategy_signal(
            signal=_signal(),
            source_bar=_bar(is_partial=True),
            policy_snapshot=_policy_snapshot(),
            economic_expiry_at=_economic_expiry(),
        )
    assert _row_counts(conn) == (0, 0, 0)
    conn.close()


# --------------------------------------------------------------------------
# 7-9: non-finite / expiry validation
# --------------------------------------------------------------------------


@pytest.mark.parametrize("field", ["open", "high", "low", "close", "volume"])
@pytest.mark.parametrize("kind", ["nan", "inf"])
def test_nonfinite_bar_value_rejected(tmp_path, field, kind):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    value = float("nan") if kind == "nan" else float("inf")
    with pytest.raises(NonFiniteBarValueError):
        store.record_strategy_signal(
            signal=_signal(),
            source_bar=_nonfinite_bar(field, value),
            policy_snapshot=_policy_snapshot(),
            economic_expiry_at=_economic_expiry(),
        )
    assert _row_counts(conn) == (0, 0, 0)
    conn.close()


@pytest.mark.parametrize("kind", ["nan", "inf"])
def test_nonfinite_policy_value_rejected(tmp_path, kind):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    value = float("nan") if kind == "nan" else float("inf")
    fields = load_risk_config(DEFAULT_CONFIG_DIR).model_dump()
    fields["risk_per_trade_pct"] = value
    # RiskConfig now rejects non-finite percentages at construction (Slice 8).
    # Bypass that first boundary deliberately so the intake store's independent
    # finite sweep remains covered as defense in depth.
    unsafe_policy = RiskConfig.model_construct(**fields)
    bad_policy = RiskPolicySnapshotInput.model_construct(evaluator_version=1, policy=unsafe_policy)
    with pytest.raises(NonFinitePolicyValueError):
        store.record_strategy_signal(
            signal=_signal(),
            source_bar=_bar(),
            policy_snapshot=bad_policy,
            economic_expiry_at=_economic_expiry(),
        )
    assert _row_counts(conn) == (0, 0, 0)
    conn.close()


@pytest.mark.parametrize("delta", [timedelta(0), -timedelta(minutes=1)])
def test_economic_expiry_not_after_decision_time_rejected(tmp_path, delta):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    with pytest.raises(EconomicExpiryNotAfterDecisionTimeError):
        store.record_strategy_signal(
            signal=_signal(),
            source_bar=_bar(),
            policy_snapshot=_policy_snapshot(),
            economic_expiry_at=BAR_END + delta,
        )
    assert _row_counts(conn) == (0, 0, 0)
    conn.close()


def test_economic_expiry_naive_rejected(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    with pytest.raises(EconomicExpiryNotAfterDecisionTimeError):
        store.record_strategy_signal(
            signal=_signal(),
            source_bar=_bar(),
            policy_snapshot=_policy_snapshot(),
            economic_expiry_at=datetime(2026, 7, 20, 15, 30, 0),  # naive
        )
    conn.close()


# --------------------------------------------------------------------------
# 10-11: existence-matrix invariant states
# --------------------------------------------------------------------------


def test_t1_first_ordering_is_prohibited(tmp_path):
    """Phase 7B Slice 5: T1 itself now fails closed on a strategy_signal
    trigger_key with no prior envelope — it never creates the bare trigger
    that record_strategy_signal would otherwise have to reject after the
    fact. Zero writes of any kind land in triggers/trigger_signal_envelopes/
    risk_policy_snapshots."""
    db_path = _migrated_db(tmp_path)
    signal = _signal()
    trigger_key = build_trigger_key_for_signal(
        signal.strategy_id, signal.symbol, signal.action.value, signal.decision_time
    )
    with pytest.raises(StrategySignalEnvelopePrerequisiteError):
        AdmissionStore(db_path=db_path).t1_decision_and_initial_reservation(
            trigger_key=trigger_key, trigger_type="strategy_signal", decision_state="ADMITTED"
        )

    conn = open_connection(db_path)
    assert _row_counts(conn) == (0, 0, 0)
    conn.close()

    # record_strategy_signal, run afterward against the untouched database,
    # succeeds normally — T1's rejected attempt left nothing to conflict with.
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    record = store.record_strategy_signal(
        signal=signal,
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    assert record.trigger_key == trigger_key
    conn.close()


def test_t1_rejects_deleted_envelope_even_with_prior_risk_decision(tmp_path):
    """Once T1 has admitted a real signal envelope, deleting the envelope
    row and calling T1 again must be rejected — the guard runs before the
    risk_decisions replay lookup, so a pre-existing decision row can never
    let a now-unproven trigger through."""
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=_signal(),
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    conn.close()

    trigger_key = record.trigger_key
    admission_store = AdmissionStore(db_path=db_path)
    first_state = admission_store.t1_decision_and_initial_reservation(
        trigger_key=trigger_key, trigger_type="strategy_signal", decision_state="ADMITTED"
    )
    assert first_state == "ADMITTED"

    conn = open_connection(db_path)
    conn.execute("DELETE FROM trigger_signal_envelopes WHERE trigger_key = ?", (trigger_key,))
    conn.commit()
    conn.close()

    with pytest.raises(StrategySignalEnvelopePrerequisiteError):
        admission_store.t1_decision_and_initial_reservation(
            trigger_key=trigger_key, trigger_type="strategy_signal", decision_state="ADMITTED"
        )

    # The prior risk_decisions row (from before the envelope was deleted)
    # is untouched — never re-decided, never blocked, never duplicated.
    conn = open_connection(db_path)
    decision = conn.execute(
        "SELECT state FROM risk_decisions WHERE trigger_key = ?", (trigger_key,)
    ).fetchone()
    assert decision["state"] == "ADMITTED"
    count = conn.execute(
        "SELECT COUNT(*) AS c FROM risk_decisions WHERE trigger_key = ?", (trigger_key,)
    ).fetchone()["c"]
    assert count == 1
    conn.close()


def test_t1_rejects_persisted_strategy_signal_requested_as_non_strategy(tmp_path):
    """A caller cannot bypass the guard by relabeling a persisted signal."""
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=_signal(),
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    conn.close()

    with pytest.raises(StrategySignalEnvelopePrerequisiteError):
        AdmissionStore(db_path=db_path).t1_decision_and_initial_reservation(
            trigger_key=record.trigger_key,
            trigger_type="kill_switch",
            decision_state="ADMITTED",
        )

    conn = open_connection(db_path)
    assert conn.execute("SELECT COUNT(*) AS n FROM risk_decisions").fetchone()["n"] == 0
    assert _row_counts(conn) == (1, 1, 1)
    conn.close()


def test_envelope_only_state_rejected(tmp_path):
    """Schema-unreachable under normal FK enforcement
    (trigger_signal_envelopes.trigger_key REFERENCES triggers(trigger_key))
    — reached here only via an explicit, labeled FK bypass, exactly as
    Slice 3's own equivalent fixtures do."""
    db_path = _migrated_db(tmp_path)
    signal = _signal()
    trigger_key = build_trigger_key_for_signal(
        signal.strategy_id, signal.symbol, signal.action.value, signal.decision_time
    )
    conn = open_connection(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    now = datetime.now(UTC).isoformat()
    conn.execute(
        "INSERT INTO risk_policy_snapshots (policy_hash, schema_version, canonical_policy_json, "
        "evaluator_version, first_recorded_at) VALUES ('pol-orphan', 1, '{}', 1, ?)",
        (now,),
    )
    conn.execute(
        "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, symbol, "
        "action, decision_time, timeframe, source_bar_identity, payload_json, payload_hash, "
        "policy_hash, economic_expiry_at, recorded_at) "
        "VALUES (?, 1, ?, ?, ?, ?, ?, 'bar-x', '{}', 'hash-x', 'pol-orphan', ?, ?)",
        (
            trigger_key,
            signal.strategy_id,
            signal.symbol,
            signal.action.value,
            signal.decision_time.isoformat(),
            "15minute:session_open",
            _economic_expiry().isoformat(),
            now,
        ),
    )
    conn.commit()
    conn.execute("PRAGMA foreign_keys = ON")

    store = Phase7BSignalIntakeStore(conn)
    before = _row_counts(conn)
    with pytest.raises(SignalIntakePersistenceInvariantError):
        store.record_strategy_signal(
            signal=signal,
            source_bar=_bar(),
            policy_snapshot=_policy_snapshot(),
            economic_expiry_at=_economic_expiry(),
        )
    # Zero Slice 4 writes beyond the fixture-seeded orphan envelope/snapshot:
    # no trigger, no additional envelope, no additional snapshot.
    assert before == (0, 1, 1)
    assert _row_counts(conn) == before
    conn.close()


# --------------------------------------------------------------------------
# 12-14: trigger replay checks
# --------------------------------------------------------------------------


def test_trigger_replay_wrong_trigger_type_conflict(tmp_path):
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    # A wrong-but-schema-valid trigger_type is production-reachable: T1
    # accepts trigger_type from its caller and does not cross-validate it
    # against trigger_key.
    conn.execute(
        "UPDATE triggers SET trigger_type = 'protective_stop_breach' WHERE trigger_key = ?",
        (record.trigger_key,),
    )
    conn.commit()
    with pytest.raises(TriggerConflictError):
        store.record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=policy_snapshot,
            economic_expiry_at=expiry,
        )
    conn.close()


@pytest.mark.parametrize(
    "column", ["source_signal_key", "control_epoch_id", "liquidation_batch_id"]
)
def test_trigger_replay_nonnull_linkage_column_conflict(tmp_path, column):
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    value = "some-value"
    if column == "control_epoch_id":
        conn.execute(
            "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at) "
            "VALUES ('ce-1', 'kill_switch', ?)",
            (datetime.now(UTC).isoformat(),),
        )
        value = "ce-1"
    elif column == "liquidation_batch_id":
        conn.execute(
            "INSERT INTO control_epochs (control_epoch_id, control_type, activated_at) "
            "VALUES ('ce-2', 'kill_switch', ?)",
            (datetime.now(UTC).isoformat(),),
        )
        conn.execute(
            "INSERT INTO liquidation_batches (liquidation_batch_id, control_epoch_id, created_at, "
            "state) VALUES ('lb-1', 'ce-2', ?, 'OPEN')",
            (datetime.now(UTC).isoformat(),),
        )
        value = "lb-1"
    conn.execute(
        f"UPDATE triggers SET {column} = ? " "WHERE trigger_key = ?",
        (value, record.trigger_key),
    )
    conn.commit()
    with pytest.raises(TriggerConflictError):
        store.record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=policy_snapshot,
            economic_expiry_at=expiry,
        )
    conn.close()


def test_trigger_created_at_not_compared_only_parsed(tmp_path):
    """triggers.created_at is not part of the public DTO (it is parse-
    validated internally only — see test_signal_intake_record_field_set_
    and_types), so a differing-but-validly-parseable value must never
    surface as a replay conflict."""
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    assert "created_at" not in SignalIntakeRecord.model_fields
    different_but_valid = (datetime.now(UTC) - timedelta(days=3)).isoformat()
    conn.execute(
        "UPDATE triggers SET created_at = ? WHERE trigger_key = ?",
        (different_but_valid, record.trigger_key),
    )
    conn.commit()
    replayed = store.record_strategy_signal(
        signal=signal, source_bar=bar, policy_snapshot=policy_snapshot, economic_expiry_at=expiry
    )
    assert replayed == record
    conn.close()


@pytest.mark.parametrize("bad_value", ["not-a-timestamp", datetime(2026, 1, 1).isoformat()])
def test_trigger_created_at_invalid_rejected(tmp_path, bad_value):
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    conn.execute(
        "UPDATE triggers SET created_at = ? WHERE trigger_key = ?", (bad_value, record.trigger_key)
    )
    conn.commit()
    with pytest.raises(SignalIntakePersistenceInvariantError):
        store.record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=policy_snapshot,
            economic_expiry_at=expiry,
        )
    conn.close()


# --------------------------------------------------------------------------
# 15-16: envelope replay checks
# --------------------------------------------------------------------------


def _dummy_snapshot(conn: sqlite3.Connection, policy_hash: str) -> None:
    conn.execute(
        "INSERT INTO risk_policy_snapshots (policy_hash, schema_version, canonical_policy_json, "
        "evaluator_version, first_recorded_at) VALUES (?, 1, '{}', 1, ?)",
        (policy_hash, datetime.now(UTC).isoformat()),
    )


_ENVELOPE_COLUMN_CORRUPTIONS = {
    "schema_version": 2,
    "strategy_id": "different_strategy",
    "symbol": "QQQ",
    "action": "exit_long",
    "decision_time": (BAR_END + timedelta(minutes=1)).isoformat(),
    "timeframe": "30minute:session_open",
    "source_bar_identity": "bar-different",
    "payload_json": '{"different":true}',
    "payload_hash": "different-hash",
    "policy_hash": "different-policy-hash",
    "economic_expiry_at": (BAR_END + timedelta(hours=2)).isoformat(),
}


@pytest.mark.parametrize("column", sorted(_ENVELOPE_COLUMN_CORRUPTIONS))
def test_envelope_replay_column_mismatch_conflict(tmp_path, column):
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    new_value = _ENVELOPE_COLUMN_CORRUPTIONS[column]
    if column == "policy_hash":
        _dummy_snapshot(conn, new_value)
    conn.execute(
        f"UPDATE trigger_signal_envelopes SET {column} = ? " "WHERE trigger_key = ?",
        (new_value, record.trigger_key),
    )
    conn.commit()
    with pytest.raises(EnvelopeConflictError):
        store.record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=policy_snapshot,
            economic_expiry_at=expiry,
        )
    conn.close()


@pytest.mark.parametrize("bad_value", ["not-a-timestamp", datetime(2026, 1, 1).isoformat()])
def test_envelope_recorded_at_invalid_rejected(tmp_path, bad_value):
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    conn.execute(
        "UPDATE trigger_signal_envelopes SET recorded_at = ? WHERE trigger_key = ?",
        (bad_value, record.trigger_key),
    )
    conn.commit()
    with pytest.raises(SignalIntakePersistenceInvariantError):
        store.record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=policy_snapshot,
            economic_expiry_at=expiry,
        )
    conn.close()


# --------------------------------------------------------------------------
# 17-21: policy-snapshot content-addressing and re-verification
# --------------------------------------------------------------------------


def test_same_trigger_changed_policy_conflict_zero_new_snapshot(tmp_path):
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    before = _row_counts(conn)
    changed_policy = _policy_snapshot(policy=_real_risk_config(risk_per_trade_pct=0.75))
    with pytest.raises(EnvelopeConflictError):
        store.record_strategy_signal(
            signal=signal, source_bar=bar, policy_snapshot=changed_policy, economic_expiry_at=expiry
        )
    assert _row_counts(conn) == before
    conn.close()


def test_different_trigger_changed_policy_creates_independent_snapshot(tmp_path):
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    other_record = store.record_strategy_signal(
        signal=_signal(strategy_id="qqq_mean_reversion", symbol="QQQ"),
        source_bar=_bar(symbol="QQQ"),
        policy_snapshot=_policy_snapshot(policy=_real_risk_config(risk_per_trade_pct=0.75)),
        economic_expiry_at=expiry,
    )
    assert other_record.policy_hash != record.policy_hash
    policy_hashes = {
        row["policy_hash"] for row in conn.execute("SELECT policy_hash FROM risk_policy_snapshots")
    }
    assert policy_hashes == {record.policy_hash, other_record.policy_hash}
    conn.close()


def test_corrupted_snapshot_row_detected_on_exact_replay(tmp_path):
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    conn.execute(
        "UPDATE risk_policy_snapshots SET canonical_policy_json = '{\"tampered\":true}' "
        "WHERE policy_hash = ?",
        (record.policy_hash,),
    )
    conn.commit()
    with pytest.raises(PolicySnapshotConflictError):
        store.record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=policy_snapshot,
            economic_expiry_at=expiry,
        )
    conn.close()


def test_missing_policy_snapshot_row_rejected(tmp_path):
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("DELETE FROM risk_policy_snapshots WHERE policy_hash = ?", (record.policy_hash,))
    conn.commit()
    conn.execute("PRAGMA foreign_keys = ON")
    with pytest.raises(SignalIntakePersistenceInvariantError):
        store.record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=policy_snapshot,
            economic_expiry_at=expiry,
        )
    conn.close()


@pytest.mark.parametrize("bad_value", ["not-a-timestamp", datetime(2026, 1, 1).isoformat()])
def test_snapshot_first_recorded_at_invalid_rejected(tmp_path, bad_value):
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    conn.execute(
        "UPDATE risk_policy_snapshots SET first_recorded_at = ? WHERE policy_hash = ?",
        (bad_value, record.policy_hash),
    )
    conn.commit()
    with pytest.raises(SignalIntakePersistenceInvariantError):
        store.record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=policy_snapshot,
            economic_expiry_at=expiry,
        )
    conn.close()


# --------------------------------------------------------------------------
# 22-27: transaction/connection mechanics
# --------------------------------------------------------------------------


def test_real_rollback_proof(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    conn.execute(
        "CREATE TRIGGER test_only_abort_envelope_insert BEFORE INSERT ON trigger_signal_envelopes "
        "BEGIN SELECT RAISE(ABORT, 'test-only forced failure'); END"
    )
    conn.commit()
    store = Phase7BSignalIntakeStore(conn)
    with pytest.raises(sqlite3.IntegrityError):
        store.record_strategy_signal(
            signal=_signal(),
            source_bar=_bar(),
            policy_snapshot=_policy_snapshot(),
            economic_expiry_at=_economic_expiry(),
        )
    assert _row_counts(conn) == (0, 0, 0)
    conn.close()


def test_foreign_keys_pragma_restored_after_success_and_failure(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    store = Phase7BSignalIntakeStore(conn)

    store.record_strategy_signal(
        signal=_signal(),
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 0

    conn.execute("PRAGMA foreign_keys = OFF")
    with pytest.raises(EnvelopeConflictError):
        store.record_strategy_signal(
            signal=_signal(),
            source_bar=_bar(),
            policy_snapshot=_policy_snapshot(policy=_real_risk_config(risk_per_trade_pct=0.75)),
            economic_expiry_at=_economic_expiry(),
        )
    assert conn.execute("PRAGMA foreign_keys").fetchone()[0] == 0
    conn.close()


@pytest.mark.parametrize("value", [0, -1, 2, 99, True, False, "1", 1.0])
def test_policy_snapshot_rejects_unauthorized_evaluator_before_store(value):
    with pytest.raises(UnsupportedRiskEvaluatorVersionError):
        RiskPolicySnapshotInput(evaluator_version=value, policy=_real_risk_config())


def test_policy_snapshot_rejects_unknown_fields():
    with pytest.raises(ValidationError):
        RiskPolicySnapshotInput(
            evaluator_version=1,
            policy=_real_risk_config(),
            unexpected="not-authoritative",
        )


def test_policy_snapshot_rejects_deceptive_integer_subclass():
    class DeceptiveInt(int):
        def __ne__(self, other):
            return False

    with pytest.raises(UnsupportedRiskEvaluatorVersionError):
        RiskPolicySnapshotInput(evaluator_version=DeceptiveInt(2), policy=_real_risk_config())


def test_store_revalidates_unsafe_copied_evaluator_before_any_write(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    unsafe_snapshot = _policy_snapshot().model_copy(update={"evaluator_version": 2})
    with pytest.raises(UnsupportedRiskEvaluatorVersionError):
        store.record_strategy_signal(
            signal=_signal(),
            source_bar=_bar(),
            policy_snapshot=unsafe_snapshot,
            economic_expiry_at=_economic_expiry(),
        )
    assert _row_counts(conn) == (0, 0, 0)
    conn.close()


def test_store_revalidates_unsafe_copied_risk_config_before_any_write(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    unsafe_policy = _real_risk_config().model_copy(update={"hard_stop_required": False})
    unsafe_snapshot = _policy_snapshot().model_copy(update={"policy": unsafe_policy})
    with pytest.raises(InvalidRiskPolicySnapshotError):
        store.record_strategy_signal(
            signal=_signal(),
            source_bar=_bar(),
            policy_snapshot=unsafe_snapshot,
            economic_expiry_at=_economic_expiry(),
        )
    assert _row_counts(conn) == (0, 0, 0)
    conn.close()


def test_replay_survives_reconnect(tmp_path):
    db_path = _migrated_db(tmp_path)
    signal, bar, policy_snapshot, expiry = _signal(), _bar(), _policy_snapshot(), _economic_expiry()

    conn_a = open_connection(db_path)
    first = Phase7BSignalIntakeStore(conn_a).record_strategy_signal(
        signal=signal, source_bar=bar, policy_snapshot=policy_snapshot, economic_expiry_at=expiry
    )
    conn_a.close()

    conn_b = open_connection(db_path)
    second = Phase7BSignalIntakeStore(conn_b).record_strategy_signal(
        signal=signal, source_bar=bar, policy_snapshot=policy_snapshot, economic_expiry_at=expiry
    )
    assert second == first
    conn_b.close()


def test_two_connection_sequential_replay_no_duplicate_rows(tmp_path):
    """Sequential only: connection A fully commits and closes before
    connection B opens — no genuine concurrent-writer contention is
    exercised here (PROJECT.md's own deferral of multiprocess concurrency;
    busy_timeout=5000 makes that impractical and not representative of
    this slice's API)."""
    db_path = _migrated_db(tmp_path)
    signal, bar, policy_snapshot, expiry = _signal(), _bar(), _policy_snapshot(), _economic_expiry()

    conn_a = open_connection(db_path)
    Phase7BSignalIntakeStore(conn_a).record_strategy_signal(
        signal=signal, source_bar=bar, policy_snapshot=policy_snapshot, economic_expiry_at=expiry
    )
    conn_a.close()

    conn_b = open_connection(db_path)
    Phase7BSignalIntakeStore(conn_b).record_strategy_signal(
        signal=signal, source_bar=bar, policy_snapshot=policy_snapshot, economic_expiry_at=expiry
    )
    assert _row_counts(conn_b) == (1, 1, 1)
    conn_b.close()


# --------------------------------------------------------------------------
# 25: python -O
# --------------------------------------------------------------------------


def test_domain_exceptions_survive_python_dash_o(tmp_path):
    script = textwrap.dedent("""
        import sys
        from pathlib import Path
        sys.path.insert(0, {src!r})
        from tradebot.execution.admission.phase7b_signal_intake_models import (
            SignalBarSymbolMismatchError,
            SignalIntakeError,
        )
        assert issubclass(SignalBarSymbolMismatchError, SignalIntakeError)

        from datetime import UTC, datetime, timedelta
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

        db_path = Path({db_path!r})
        conn = open_connection(db_path)
        init_schema(conn)
        migrate_phase7b_schema(conn)

        timeframe = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
        end = datetime(2026, 7, 20, 14, 30, 0, tzinfo=UTC)
        start = end - timedelta(minutes=15)
        bar = Bar(symbol="SPY", timeframe=timeframe, start=start, end=end, open=1.0, high=1.0,
                   low=1.0, close=1.0, volume=1.0, is_partial=False)
        signal = Signal(strategy_id="s", symbol="QQQ", timeframe=timeframe,
                         action=SignalAction.ENTER_LONG, decision_time=end)
        policy_snapshot = RiskPolicySnapshotInput(
            evaluator_version=1, policy=load_risk_config(DEFAULT_CONFIG_DIR)
        )
        store = Phase7BSignalIntakeStore(conn)
        try:
            store.record_strategy_signal(
                signal=signal, source_bar=bar, policy_snapshot=policy_snapshot,
                economic_expiry_at=end + timedelta(hours=1),
            )
        except SignalBarSymbolMismatchError:
            pass
        else:
            raise SystemExit("expected SignalBarSymbolMismatchError")
        conn.close()
        print("OK")
        """).format(
        src=str(Path(__file__).resolve().parents[1] / "src"),
        db_path=str(tmp_path / "opt_journal.sqlite3"),
    )
    result = subprocess.run(
        [sys.executable, "-O", "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


# --------------------------------------------------------------------------
# 26: hold interaction
# --------------------------------------------------------------------------


def test_active_hold_does_not_block_signal_intake_but_blocks_claim(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    signal = _signal()
    store = Phase7BSignalIntakeStore(conn)
    record = store.record_strategy_signal(
        signal=signal,
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    trigger_key = record.trigger_key

    # MIGRATION_ANOMALY (rather than PROVENANCE_CONFLICT) needs no
    # pre-existing risk_evaluation_attempts/risk_decision_evaluation_log
    # rows to satisfy its own CHECK — trg_attempt_insert_blocked_by_hold
    # blocks on any ACTIVE hold for the trigger_key regardless of hold_type,
    # and only gates INSERT on risk_evaluation_attempts, never
    # record_strategy_signal's own tables. The hold's own trigger_key FK
    # requires the trigger to already exist, hence created above first.
    conn.execute(
        "INSERT INTO trigger_integrity_holds (hold_id, hold_type, trigger_key, reason, "
        "detail_json, created_at, state) VALUES ('hold-1', 'MIGRATION_ANOMALY', ?, "
        "'trigger_relationship_unresolvable', '{}', ?, 'ACTIVE')",
        (trigger_key, now_epoch_us()),
    )
    conn.commit()

    replayed = store.record_strategy_signal(
        signal=signal,
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    assert replayed == record

    with pytest.raises(AttemptBlockedByHoldError):
        Phase7BAttemptStore(conn).claim_attempt(
            trigger_key=trigger_key, ownership_token="owner-1", lease_duration_us=60_000_000
        )
    conn.close()


# --------------------------------------------------------------------------
# 28-29: integration, zero fixture-seeding of the tables this slice owns
# --------------------------------------------------------------------------


def test_integration_claim_attempt_with_real_trigger(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=_signal(),
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    attempt = Phase7BAttemptStore(conn).claim_attempt(
        trigger_key=record.trigger_key, ownership_token="owner-1", lease_duration_us=60_000_000
    )
    assert attempt.trigger_key == record.trigger_key
    conn.close()


def test_integration_full_admission_pipeline_with_real_envelope(tmp_path):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=_signal(),
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    trigger_count_before = conn.execute(
        "SELECT COUNT(*) AS n FROM triggers WHERE trigger_key = ?", (record.trigger_key,)
    ).fetchone()["n"]
    assert trigger_count_before == 1
    conn.close()

    entry_reservation_id = "er-signal-1"
    entry_reservation = {
        "entry_reservation_id": entry_reservation_id,
        "position_episode_id": None,
        "strategy_id": STRATEGY_ID,
        "symbol": SYMBOL,
        "quantity_scale": 0,
        "price_scale": 2,
        "money_scale": 2,
        "original_quantity": 10,
        "max_limit_price": 45000,
        "original_notional": 450000,
        "original_risk_amount": 4500,
        "expires_at": (datetime.now(UTC) + timedelta(days=1)).isoformat(),
    }
    admission_store = AdmissionStore(db_path=db_path)
    first_state = admission_store.t1_decision_and_initial_reservation(
        trigger_key=record.trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation=entry_reservation,
    )
    assert first_state == "ADMITTED"
    replayed_state = admission_store.t1_decision_and_initial_reservation(
        trigger_key=record.trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation=entry_reservation,
    )
    assert replayed_state == "ADMITTED"

    conn2 = open_connection(db_path)
    trigger_count_after = conn2.execute(
        "SELECT COUNT(*) AS n FROM triggers WHERE trigger_key = ?", (record.trigger_key,)
    ).fetchone()["n"]
    # The Slice 5 guard proved the trigger/envelope prerequisite before T1;
    # the existing trigger was neither recreated nor adopted.
    assert trigger_count_after == 1

    admitted = Phase7BEntryReservationStore(conn2).admit_entry_reservation(entry_reservation_id)
    assert admitted.state == "CLAIMED"
    assert admitted.identity_source_id == record.trigger_key
    counts = conn2.execute(
        "SELECT (SELECT COUNT(*) FROM triggers) AS triggers_n, "
        "(SELECT COUNT(*) FROM trigger_signal_envelopes) AS envelopes_n, "
        "(SELECT COUNT(*) FROM risk_policy_snapshots) AS snapshots_n, "
        "(SELECT COUNT(*) FROM risk_decisions) AS decisions_n, "
        "(SELECT COUNT(*) FROM entry_reservations) AS reservations_n"
    ).fetchone()
    assert tuple(counts) == (1, 1, 1, 1, 1)
    conn2.close()


# --------------------------------------------------------------------------
# Slice 6, Task 3: T1 entry-reservation admission is action-safe
# --------------------------------------------------------------------------


def _t1_row_counts(conn: sqlite3.Connection) -> tuple[int, int, int, int]:
    decisions = conn.execute("SELECT COUNT(*) AS n FROM risk_decisions").fetchone()["n"]
    evaluations = conn.execute("SELECT COUNT(*) AS n FROM risk_decision_evaluation_log").fetchone()[
        "n"
    ]
    reservations = conn.execute("SELECT COUNT(*) AS n FROM entry_reservations").fetchone()["n"]
    contingent = conn.execute(
        "SELECT COUNT(*) AS n FROM contingent_protective_authorizations"
    ).fetchone()["n"]
    return decisions, evaluations, reservations, contingent


def _entry_reservation(entry_reservation_id: str) -> dict:
    return {
        "entry_reservation_id": entry_reservation_id,
        "position_episode_id": None,
        "strategy_id": STRATEGY_ID,
        "symbol": SYMBOL,
        "quantity_scale": 0,
        "price_scale": 2,
        "money_scale": 2,
        "original_quantity": 10,
        "max_limit_price": 45000,
        "original_notional": 450000,
        "original_risk_amount": 4500,
        "expires_at": (datetime.now(UTC) + timedelta(days=1)).isoformat(),
    }


@pytest.mark.parametrize(
    "action", [SignalAction.EXIT_LONG, SignalAction.ENTER_SHORT, SignalAction.EXIT_SHORT]
)
def test_t1_rejects_entry_reservation_for_non_enter_long_envelope(tmp_path, action):
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=_signal(action=action),
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    conn.close()

    admission_store = AdmissionStore(db_path=db_path)
    with pytest.raises(StrategySignalEntryReservationActionMismatchError):
        admission_store.t1_decision_and_initial_reservation(
            trigger_key=record.trigger_key,
            trigger_type="strategy_signal",
            decision_state="ADMITTED",
            entry_reservation=_entry_reservation(f"er-{action.value}"),
        )

    conn2 = open_connection(db_path)
    assert _t1_row_counts(conn2) == (0, 0, 0, 0)
    conn2.close()


@pytest.mark.parametrize(
    "action", [SignalAction.EXIT_LONG, SignalAction.ENTER_SHORT, SignalAction.EXIT_SHORT]
)
def test_t1_rejects_entry_reservation_for_non_enter_long_envelope_before_replay(
    tmp_path, action, monkeypatch
):
    """Even when a risk_decisions row already exists for this trigger_key
    (a prior, valid non-entry T1 call), a later T1 call that now supplies
    an entry_reservation for the same mismatched-action envelope must still
    be rejected before the existing-decision replay return and before any
    T1 DML — the action-mismatch guard runs first, every time."""
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=_signal(action=action),
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    conn.close()

    admission_store = AdmissionStore(db_path=db_path)
    first_state = admission_store.t1_decision_and_initial_reservation(
        trigger_key=record.trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation=None,
    )
    assert first_state == "ADMITTED"

    statements: list[str] = []

    def traced_open_connection(path):
        traced = open_connection(path)
        traced.set_trace_callback(statements.append)
        return traced

    monkeypatch.setattr(admission_store_module, "open_connection", traced_open_connection)
    with pytest.raises(StrategySignalEntryReservationActionMismatchError):
        AdmissionStore(db_path=db_path).t1_decision_and_initial_reservation(
            trigger_key=record.trigger_key,
            trigger_type="strategy_signal",
            decision_state="ADMITTED",
            entry_reservation=_entry_reservation(f"er-replay-{action.value}"),
        )

    dml_prefixes = ("INSERT ", "UPDATE ", "DELETE ", "REPLACE ")
    assert [
        statement for statement in statements if statement.lstrip().upper().startswith(dml_prefixes)
    ] == []

    conn2 = open_connection(db_path)
    # Only the earlier, valid non-entry decision exists — nothing from the
    # rejected reservation attempt was ever written.
    assert _t1_row_counts(conn2) == (1, 1, 0, 0)
    conn2.close()


def test_t1_records_non_entry_strategy_signal_without_reservation(tmp_path):
    """A non-entry strategy signal (e.g. EXIT_LONG) with entry_reservation=
    None remains recordable — the action-mismatch guard only applies when
    an entry_reservation is actually being requested."""
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=_signal(action=SignalAction.EXIT_LONG),
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    conn.close()

    admission_store = AdmissionStore(db_path=db_path)
    state = admission_store.t1_decision_and_initial_reservation(
        trigger_key=record.trigger_key,
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation=None,
    )
    assert state == "ADMITTED"


def test_t1_entry_reservation_action_guard_active_under_python_dash_o(tmp_path):
    """assert-based guards can be stripped by -O — this guard is a plain
    raise, so it must remain active regardless."""
    db_path = tmp_path / "opt_journal.sqlite3"
    script = textwrap.dedent("""
        import sys
        from datetime import UTC, datetime, timedelta
        from pathlib import Path
        sys.path.insert(0, {src!r})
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
        from tradebot.execution.admission.store import (
            AdmissionStore,
            StrategySignalEntryReservationActionMismatchError,
        )

        db_path = Path({db_path!r})
        conn = open_connection(db_path)
        init_schema(conn)
        migrate_phase7b_schema(conn)

        timeframe = Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
        end = datetime(2026, 7, 20, 14, 30, 0, tzinfo=UTC)
        start = end - timedelta(minutes=15)
        bar = Bar(symbol="SPY", timeframe=timeframe, start=start, end=end, open=1.0, high=1.0,
                   low=1.0, close=1.0, volume=1.0, is_partial=False)
        signal = Signal(strategy_id="s", symbol="SPY", timeframe=timeframe,
                         action=SignalAction.EXIT_LONG, decision_time=end)
        policy_snapshot = RiskPolicySnapshotInput(
            evaluator_version=1, policy=load_risk_config(DEFAULT_CONFIG_DIR)
        )
        record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
            signal=signal, source_bar=bar, policy_snapshot=policy_snapshot,
            economic_expiry_at=end + timedelta(hours=1),
        )
        conn.close()

        admission_store = AdmissionStore(db_path=db_path)
        try:
            admission_store.t1_decision_and_initial_reservation(
                trigger_key=record.trigger_key,
                trigger_type="strategy_signal",
                decision_state="ADMITTED",
                entry_reservation={{
                    "entry_reservation_id": "er-opt",
                    "position_episode_id": None,
                    "strategy_id": "s",
                    "symbol": "SPY",
                    "quantity_scale": 0,
                    "price_scale": 2,
                    "money_scale": 2,
                    "original_quantity": 10,
                    "max_limit_price": 45000,
                    "original_notional": 450000,
                    "original_risk_amount": 4500,
                    "expires_at": (end + timedelta(days=1)).isoformat(),
                }},
            )
        except StrategySignalEntryReservationActionMismatchError:
            pass
        else:
            raise SystemExit("expected StrategySignalEntryReservationActionMismatchError")
        print("OK")
        """).format(
        src=str(Path(__file__).resolve().parents[1] / "src"),
        db_path=str(db_path),
    )
    result = subprocess.run(
        [sys.executable, "-O", "-c", script], capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stderr
    assert "OK" in result.stdout


# --------------------------------------------------------------------------
# 30 + file-boundary constraints
# --------------------------------------------------------------------------


def test_signal_intake_modules_do_not_import_brokers():
    src_root = Path(__file__).resolve().parents[1] / "src" / "tradebot" / "execution" / "admission"
    for filename in ("phase7b_signal_intake_models.py", "phase7b_signal_intake_store.py"):
        text = (src_root / filename).read_text(encoding="utf-8")
        assert "tradebot.brokers" not in text
        assert "import alpaca" not in text
        assert "from alpaca" not in text


def test_signal_intake_store_has_no_hidden_configuration_io():
    src_root = Path(__file__).resolve().parents[1] / "src" / "tradebot" / "execution" / "admission"
    text = (src_root / "phase7b_signal_intake_store.py").read_text(encoding="utf-8")
    assert "load_risk_config" not in text
    assert "load_settings" not in text


# Item 31 (plan §8): scaled quantity/price/money — not applicable. Signal
# carries no such field (core/models.py); this is a documented non-test,
# not a gap.


# --------------------------------------------------------------------------
# 32+: Codex remediation regressions (2026-07-26) — commit 9b628d5 rejected.
# See PROJECT.md's Slice 4 rejection/remediation entry for the full findings.
# --------------------------------------------------------------------------


def test_payload_json_pins_exact_structured_timeframe_and_hash(tmp_path):
    """payload_json's timeframe must be the structured
    {"amount", "unit", "anchor"} object, independently recomputed here and
    compared byte-for-byte — not the dedicated envelope timeframe column's
    flat f"{amount}{unit}:{anchor}" TEXT value, which is a separate,
    unrelated representation."""
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)
    signal = _signal()
    record = store.record_strategy_signal(
        signal=signal,
        source_bar=_bar(),
        policy_snapshot=_policy_snapshot(),
        economic_expiry_at=_economic_expiry(),
    )
    envelope_row = conn.execute(
        "SELECT * FROM trigger_signal_envelopes WHERE trigger_key = ?", (record.trigger_key,)
    ).fetchone()

    expected_payload = {
        "schema_version": 1,
        "strategy_id": STRATEGY_ID,
        "symbol": SYMBOL,
        "timeframe": {
            "amount": TIMEFRAME.amount,
            "unit": TIMEFRAME.unit.value,
            "anchor": TIMEFRAME.anchor.value,
        },
        "action": "enter_long",
        "decision_time": BAR_END.isoformat(),
        "reason": signal.reason,
    }
    expected_json = json.dumps(expected_payload, sort_keys=True, separators=(",", ":"))
    expected_hash = hashlib.sha256(expected_json.encode("utf-8")).hexdigest()

    assert envelope_row["payload_json"] == expected_json
    assert envelope_row["payload_hash"] == expected_hash == record.payload_hash
    # The dedicated envelope timeframe column remains the flat TEXT value.
    assert envelope_row["timeframe"] == "15minute:session_open"
    conn.close()


def test_signal_intake_record_field_set_and_types(tmp_path):
    """SignalIntakeRecord's public field set must be exactly the approved
    set — no created_at, typed action/timeframe, plus trigger_type and
    envelope_schema_version."""
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)

    assert set(SignalIntakeRecord.model_fields) == {
        "trigger_key",
        "trigger_id",
        "trigger_type",
        "envelope_schema_version",
        "strategy_id",
        "symbol",
        "action",
        "decision_time",
        "timeframe",
        "source_bar_identity",
        "payload_hash",
        "policy_hash",
        "economic_expiry_at",
        "recorded_at",
    }
    assert record.trigger_type == "strategy_signal"
    assert record.envelope_schema_version == 1
    assert isinstance(record.action, SignalAction)
    assert record.action == SignalAction.ENTER_LONG
    assert isinstance(record.timeframe, Timeframe)
    assert record.timeframe == TIMEFRAME
    assert isinstance(record.decision_time, datetime)
    assert isinstance(record.economic_expiry_at, datetime)
    assert isinstance(record.recorded_at, datetime)
    conn.close()


def test_risk_config_subclass_extra_field_excluded_from_policy_hash(tmp_path):
    """Canonical policy content must be built from only
    RiskConfig.model_fields — a subclass instance's extra field must never
    affect canonical_policy_json or policy_hash."""

    class _RiskConfigWithExtra(RiskConfig):
        extra_marker_field: str = "must-not-affect-hash"

    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    store = Phase7BSignalIntakeStore(conn)

    base_policy = _real_risk_config()
    subclass_policy = _RiskConfigWithExtra(**base_policy.model_dump())
    assert subclass_policy.extra_marker_field == "must-not-affect-hash"

    record_base = store.record_strategy_signal(
        signal=_signal(),
        source_bar=_bar(),
        policy_snapshot=RiskPolicySnapshotInput(evaluator_version=1, policy=base_policy),
        economic_expiry_at=_economic_expiry(),
    )
    record_subclass = store.record_strategy_signal(
        signal=_signal(strategy_id="qqq_mean_reversion", symbol="QQQ"),
        source_bar=_bar(symbol="QQQ"),
        policy_snapshot=RiskPolicySnapshotInput(evaluator_version=1, policy=subclass_policy),
        economic_expiry_at=_economic_expiry(),
    )

    assert record_base.policy_hash == record_subclass.policy_hash
    snapshot_count = conn.execute("SELECT COUNT(*) AS n FROM risk_policy_snapshots").fetchone()["n"]
    assert snapshot_count == 1
    conn.close()


def test_committed_policy_hash_is_stable(tmp_path):
    conn, _, _, _, _, _, record = _seeded(tmp_path)
    assert record.policy_hash == "df6f78e0d5a741b8d84b57af5984cd0b874745183fb0a5d15b7dedff587486b9"
    snapshot = conn.execute(
        "SELECT evaluator_version, canonical_policy_json FROM risk_policy_snapshots "
        "WHERE policy_hash = ?",
        (record.policy_hash,),
    ).fetchone()
    assert snapshot["evaluator_version"] == 1
    assert json.loads(snapshot["canonical_policy_json"])["risk_config"] == json.loads(
        json.dumps(load_risk_config(DEFAULT_CONFIG_DIR).model_dump())
    )
    conn.close()


def test_replay_of_a_genuinely_persisted_schema_version_one_row_succeeds(tmp_path):
    """A trigger/envelope/snapshot recorded before risk_on_symbols existed
    (schema_version=1, the byte-for-byte historical shape -- see
    risk.policy_authority.POLICY_CONTENT_SCHEMA_VERSION_V1) must still
    replay successfully today: this store must never force a replay to
    match the latest schema version's shape, only the version its own
    persisted evidence actually recorded."""
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    signal = _signal()
    bar = _bar()
    policy_snapshot = _policy_snapshot()
    expiry = _economic_expiry()

    identity = signal_intake_module._validate_and_derive_identity(
        signal, bar, policy_snapshot, expiry
    )
    canonical_policy_json, policy_hash = signal_intake_module._derive_policy_content(
        policy_snapshot, schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1
    )
    now = datetime.now(UTC).isoformat()
    conn.execute(
        "INSERT INTO risk_policy_snapshots "
        "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
        "first_recorded_at) VALUES (?, ?, ?, ?, ?)",
        (policy_hash, POLICY_CONTENT_SCHEMA_VERSION_V1, canonical_policy_json, 1, now),
    )
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
        "control_epoch_id, liquidation_batch_id, created_at) "
        "VALUES (?, ?, 'strategy_signal', NULL, NULL, NULL, ?)",
        (identity.trigger_id, identity.trigger_key, now),
    )
    conn.execute(
        "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
        "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
        "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
        "VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            identity.trigger_key,
            signal.strategy_id,
            signal.symbol,
            signal.action.value,
            signal.decision_time.isoformat(),
            identity.timeframe_text,
            identity.source_bar_identity,
            identity.payload_json,
            identity.payload_hash,
            policy_hash,
            expiry.isoformat(),
            now,
        ),
    )
    conn.commit()

    record = Phase7BSignalIntakeStore(conn).record_strategy_signal(
        signal=signal, source_bar=bar, policy_snapshot=policy_snapshot, economic_expiry_at=expiry
    )

    assert (
        record.policy_hash
        == policy_hash
        == "dee111259795b92855b0ca9a92ab571afa5579799e43dc69a20d2b652228ade1"
    )
    snapshot_row = conn.execute(
        "SELECT schema_version, canonical_policy_json FROM risk_policy_snapshots "
        "WHERE policy_hash = ?",
        (policy_hash,),
    ).fetchone()
    assert snapshot_row["schema_version"] == 1
    assert snapshot_row["canonical_policy_json"] == canonical_policy_json
    assert "risk_on_symbols" not in snapshot_row["canonical_policy_json"]
    triggers, envelopes, snapshots = _row_counts(conn)
    assert (triggers, envelopes, snapshots) == (1, 1, 1)
    conn.close()


def test_replay_of_historical_schema_version_one_row_with_changed_policy_conflicts(tmp_path):
    """A replay whose freshly-supplied policy content can no longer be
    expressed at the historically-persisted schema version (e.g. a
    non-default risk_on_symbols, which schema version 1 predates entirely)
    must fail closed, never silently upgrade or downgrade the row."""
    db_path = _migrated_db(tmp_path)
    conn = open_connection(db_path)
    signal = _signal()
    bar = _bar()
    policy_snapshot = _policy_snapshot()
    expiry = _economic_expiry()

    identity = signal_intake_module._validate_and_derive_identity(
        signal, bar, policy_snapshot, expiry
    )
    canonical_policy_json, policy_hash = signal_intake_module._derive_policy_content(
        policy_snapshot, schema_version=POLICY_CONTENT_SCHEMA_VERSION_V1
    )
    now = datetime.now(UTC).isoformat()
    conn.execute(
        "INSERT INTO risk_policy_snapshots "
        "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
        "first_recorded_at) VALUES (?, ?, ?, ?, ?)",
        (policy_hash, POLICY_CONTENT_SCHEMA_VERSION_V1, canonical_policy_json, 1, now),
    )
    conn.execute(
        "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, source_signal_key, "
        "control_epoch_id, liquidation_batch_id, created_at) "
        "VALUES (?, ?, 'strategy_signal', NULL, NULL, NULL, ?)",
        (identity.trigger_id, identity.trigger_key, now),
    )
    conn.execute(
        "INSERT INTO trigger_signal_envelopes (trigger_key, schema_version, strategy_id, "
        "symbol, action, decision_time, timeframe, source_bar_identity, payload_json, "
        "payload_hash, policy_hash, economic_expiry_at, recorded_at) "
        "VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            identity.trigger_key,
            signal.strategy_id,
            signal.symbol,
            signal.action.value,
            signal.decision_time.isoformat(),
            identity.timeframe_text,
            identity.source_bar_identity,
            identity.payload_json,
            identity.payload_hash,
            policy_hash,
            expiry.isoformat(),
            now,
        ),
    )
    conn.commit()

    changed_policy_snapshot = _policy_snapshot(
        policy=_real_risk_config(risk_on_symbols=("BTC/USD", "GLD"))
    )
    with pytest.raises(InvalidRiskPolicySnapshotError):
        Phase7BSignalIntakeStore(conn).record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=changed_policy_snapshot,
            economic_expiry_at=expiry,
        )
    conn.close()


def test_three_fresh_timestamps_identical_and_unchanged_on_replay(tmp_path):
    """triggers.created_at, trigger_signal_envelopes.recorded_at, and
    risk_policy_snapshots.first_recorded_at must all be written from the
    same single "now" capture on creation, and none may change on replay."""
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)

    trigger_row = conn.execute(
        "SELECT created_at FROM triggers WHERE trigger_key = ?", (record.trigger_key,)
    ).fetchone()
    envelope_row = conn.execute(
        "SELECT recorded_at, policy_hash FROM trigger_signal_envelopes WHERE trigger_key = ?",
        (record.trigger_key,),
    ).fetchone()
    snapshot_row = conn.execute(
        "SELECT first_recorded_at FROM risk_policy_snapshots WHERE policy_hash = ?",
        (envelope_row["policy_hash"],),
    ).fetchone()
    assert (
        trigger_row["created_at"]
        == envelope_row["recorded_at"]
        == snapshot_row["first_recorded_at"]
    )
    original = trigger_row["created_at"]

    replayed = store.record_strategy_signal(
        signal=signal, source_bar=bar, policy_snapshot=policy_snapshot, economic_expiry_at=expiry
    )
    assert replayed.recorded_at.isoformat() == original

    trigger_row_after = conn.execute(
        "SELECT created_at FROM triggers WHERE trigger_key = ?", (record.trigger_key,)
    ).fetchone()
    envelope_row_after = conn.execute(
        "SELECT recorded_at FROM trigger_signal_envelopes WHERE trigger_key = ?",
        (record.trigger_key,),
    ).fetchone()
    snapshot_row_after = conn.execute(
        "SELECT first_recorded_at FROM risk_policy_snapshots WHERE policy_hash = ?",
        (envelope_row["policy_hash"],),
    ).fetchone()
    assert trigger_row_after["created_at"] == original
    assert envelope_row_after["recorded_at"] == original
    assert snapshot_row_after["first_recorded_at"] == original
    conn.close()


def test_reason_only_change_on_replay_conflicts(tmp_path):
    """Signal.reason is replay-authoritative audit evidence baked into
    payload_json/payload_hash even though it is never branched on — a
    reason-only change for the same trigger_key must raise
    EnvelopeConflictError, never silently pass through."""
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    changed_reason_signal = _signal(reason="a completely different rationale")
    with pytest.raises(EnvelopeConflictError):
        store.record_strategy_signal(
            signal=changed_reason_signal,
            source_bar=bar,
            policy_snapshot=policy_snapshot,
            economic_expiry_at=expiry,
        )
    conn.close()


def test_dumps_or_raise_wraps_serialization_failure_as_typed_exception():
    """A json.dumps failure (TypeError/ValueError) must never escape as a
    raw exception — _dumps_or_raise must wrap it as the caller-supplied
    typed domain exception."""

    class _Unserializable:
        pass

    with pytest.raises(SignalIntakePersistenceInvariantError):
        _dumps_or_raise({"bad": _Unserializable()}, SignalIntakePersistenceInvariantError)

    with pytest.raises(NonFinitePolicyValueError):
        _dumps_or_raise(float("nan"), NonFinitePolicyValueError)


def test_trigger_id_conflict_independent_of_other_columns(tmp_path):
    """trigger_id disagreement must be independently detected as a
    TriggerConflictError even when trigger_type and the nullable linkage
    columns all still match."""
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)
    conn.execute(
        "UPDATE triggers SET trigger_id = 'trg-id-corrupted' WHERE trigger_key = ?",
        (record.trigger_key,),
    )
    conn.commit()
    with pytest.raises(TriggerConflictError):
        store.record_strategy_signal(
            signal=signal,
            source_bar=bar,
            policy_snapshot=policy_snapshot,
            economic_expiry_at=expiry,
        )
    conn.close()


def test_new_trigger_same_authoritative_policy_reuses_single_snapshot(tmp_path):
    """A second, different trigger_key using the same authoritative policy
    content must reuse the one existing risk_policy_snapshots row (matching
    the freshly-derived content exactly), never create a second row."""
    conn, store, signal, bar, policy_snapshot, expiry, record = _seeded(tmp_path)

    other_record = store.record_strategy_signal(
        signal=_signal(strategy_id="qqq_mean_reversion", symbol="QQQ"),
        source_bar=_bar(symbol="QQQ"),
        policy_snapshot=policy_snapshot,
        economic_expiry_at=expiry,
    )

    assert other_record.policy_hash == record.policy_hash
    snapshot_rows = conn.execute(
        "SELECT * FROM risk_policy_snapshots WHERE policy_hash = ?", (record.policy_hash,)
    ).fetchall()
    assert len(snapshot_rows) == 1
    assert snapshot_rows[0]["evaluator_version"] == policy_snapshot.evaluator_version
    assert snapshot_rows[0]["schema_version"] == 2
    total_snapshots = conn.execute("SELECT COUNT(*) AS n FROM risk_policy_snapshots").fetchone()[
        "n"
    ]
    assert total_snapshots == 1
    conn.close()
