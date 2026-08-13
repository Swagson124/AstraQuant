"""Tests for tradebot.execution.admission.store.AdmissionStore: T1/T2a/T2b/
T5/T7 transaction primitives, contingent-authorization state transitions,
and unit-of-work rollback (Phase 7A, architecture review items 2-4, 6-9)."""

import subprocess
import sys
import textwrap
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path

import pytest
from phase7b_admission_testkit import (
    Phase7BAdmissionIdentity,
    Phase7BV5AdmissionCase,
)
from phase7b_admission_testkit import (
    phase7b_v5_admission_case as _phase7b_v5_admission_case,
)
from pydantic import ValidationError

import tradebot.execution.admission.store as admission_store_module
from tradebot.core.identity import build_expected_child_spec_id
from tradebot.core.models import OrderStatus
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission import phase7d_schema, phase8_execution_schema
from tradebot.execution.admission.models import (
    ExpectedChildSpec,
    ResolvedChildEvidence,
    T2bIngestionOutcome,
)
from tradebot.execution.admission.phase7b_attempt_store import Phase7BAttemptStore
from tradebot.execution.admission.phase7b_entry_reservation_models import (
    ContingentAuthorizationConflictError,
)
from tradebot.execution.admission.phase7b_entry_reservation_store import (
    Phase7BEntryReservationStore,
)
from tradebot.execution.admission.phase7b_schema import (
    migrate_phase7b_schema,
)
from tradebot.execution.admission.phase7e_admission_verdict_schema import (
    migrate_phase7e_schema,
    migrate_phase7e_schema_v2,
    migrate_phase7e_schema_v3,
)
from tradebot.execution.admission.phase8_execution_schema import (
    migrate_phase8_execution_schema,
    migrate_phase8_execution_schema_v2,
    migrate_phase8_execution_schema_v3,
    migrate_phase8_execution_schema_v4,
    migrate_phase8_execution_schema_v5,
    migrate_phase8_execution_schema_v6,
)
from tradebot.execution.admission.risk_context_service import (
    AdmissionVerdict,
    _build_canonical_verdict_content,
    _persist_executable_entry_protective_spec_using_connection,
    _persist_verdict_using_connection,
)
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import (
    CONTINGENT_AUTHORIZATION_TRANSITIONS,
    AdmissionRowMissingError,
    AdmissionStore,
    InvalidContingentAuthorizationQuantityError,
    InvalidStateTransitionError,
    MigratedT2aOrderingError,
    ReservationConflictError,
    StrategySignalEnvelopePrerequisiteError,
    T2aBindingViolationError,
    UnsupportedMarketTypeForEntryExecutionError,
    V6CompanionSchemaAuthorityMissingError,
    resolve_entry_execution_terms,
)
from tradebot.execution.oto_submitter import OtoParentSubmissionResult, OtoSubmitter


def test_resolve_entry_execution_terms_all_five_symbols():
    for symbol, expected in (
        ("SPY", ("limit", "day", "stop")),
        ("QQQ", ("limit", "day", "stop")),
        ("GLD", ("limit", "day", "stop")),
        ("USO", ("limit", "day", "stop")),
        ("BTC/USD", ("limit", "gtc", "stop_limit")),
    ):
        assert resolve_entry_execution_terms(symbol) == expected


def test_expected_child_spec_requires_limit_price_argument():
    with pytest.raises(ValidationError):
        ExpectedChildSpec(
            parent_client_order_id="parent-1",
            symbol="SPY",
            side="sell",
            max_quantity=100,
            quantity_scale=0,
            stop_price=1000,
            price_scale=2,
            order_type="stop",
            time_in_force="day",
        )


def test_expected_child_spec_accepts_explicit_none_limit_price():
    spec = ExpectedChildSpec(
        parent_client_order_id="parent-1",
        symbol="SPY",
        side="sell",
        max_quantity=100,
        quantity_scale=0,
        stop_price=1000,
        price_scale=2,
        order_type="stop",
        limit_price=None,
        time_in_force="day",
    )
    assert spec.limit_price is None


def test_resolve_entry_execution_terms_rejects_unknown_market_type(tmp_path):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "settings.yaml").write_text(
        "environment: paper\ntimezone: UTC\n"
        "symbols:\n  - symbol: FAKE\n    market_type: futures\n"
        "data:\n  provider: alpaca\n  feed_tier: iex\n"
        "logging:\n  level: INFO\n  format: json\n  directory: logs\n  filename: tradebot.log\n"
        "execution:\n  crypto_protective_stop_limit_buffer_bps: 50\n"
    )
    with pytest.raises(UnsupportedMarketTypeForEntryExecutionError):
        resolve_entry_execution_terms("FAKE", config_dir=config_dir)


def test_resolve_entry_execution_terms_rejects_duplicated_symbol(tmp_path):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "settings.yaml").write_text(
        "environment: paper\ntimezone: UTC\n"
        "symbols:\n  - symbol: SPY\n    market_type: equity\n"
        "  - symbol: SPY\n    market_type: equity\n"
        "data:\n  provider: alpaca\n  feed_tier: iex\n"
        "logging:\n  level: INFO\n  format: json\n  directory: logs\n  filename: tradebot.log\n"
        "execution:\n  crypto_protective_stop_limit_buffer_bps: 50\n"
    )
    with pytest.raises(UnsupportedMarketTypeForEntryExecutionError):
        resolve_entry_execution_terms("SPY", config_dir=config_dir)


def test_resolve_entry_execution_terms_rejects_missing_or_malformed_config(tmp_path):
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    with pytest.raises(UnsupportedMarketTypeForEntryExecutionError):
        resolve_entry_execution_terms("SPY", config_dir=empty_dir)

    malformed_dir = tmp_path / "malformed"
    malformed_dir.mkdir()
    (malformed_dir / "settings.yaml").write_text("not: [valid: yaml: at: all")
    with pytest.raises(UnsupportedMarketTypeForEntryExecutionError):
        resolve_entry_execution_terms("SPY", config_dir=malformed_dir)


def test_resolve_entry_execution_terms_symbol_absent_from_config():
    with pytest.raises(UnsupportedMarketTypeForEntryExecutionError):
        resolve_entry_execution_terms("NOTASYMBOL")


class LegacyCompatibilityReason(StrEnum):
    PHASE7A_SCHEMA_WITHOUT_SIGNAL_ENVELOPE_TABLE = "phase7a_schema_without_signal_envelope_table"


def legacy_pre_phase7b_store(tmp_path, *, reason: LegacyCompatibilityReason) -> AdmissionStore:
    """Builds the pre-v5 compatibility store for legacy admission-path tests only."""
    if reason is not LegacyCompatibilityReason.PHASE7A_SCHEMA_WITHOUT_SIGNAL_ENVELOPE_TABLE:
        raise ValueError(f"unsupported legacy compatibility reason: {reason!r}")
    return AdmissionStore(db_path=tmp_path / "journal.sqlite3")


# --- Migrated-schema T2a adoption (Phase 7 audit remediation, Task 1) ---


@dataclass
class MigratedOtoCase:
    """A fully migrated, T1-admitted (still RESERVED — not yet run through
    `Phase7BEntryReservationStore.admit_entry_reservation`) entry
    reservation, plus the exact T2a kwargs that adopt its eventual claim."""

    db_path: Path
    entry_reservation_id: str
    contingent_authorization_id: str
    parent_client_order_id: str
    entry_store: Phase7BEntryReservationStore
    admission_store: AdmissionStore
    t2a_kwargs: dict
    production_case: Phase7BV5AdmissionCase
    identity: Phase7BAdmissionIdentity

    def scalar(self, sql: str, *params):
        conn = open_connection(self.db_path)
        try:
            row = conn.execute(sql, params).fetchone()
            return row[0] if row is not None else None
        finally:
            conn.close()


@pytest.fixture
def migrated_oto_case(tmp_path) -> MigratedOtoCase:
    production_case = phase7b_v5_admission_case(tmp_path)
    identity = production_case.admit("migrated-oto", claim=False)
    entry_conn = open_connection(production_case.db_path)
    entry_store = Phase7BEntryReservationStore(entry_conn)

    t2a_kwargs = dict(
        entry_reservation_id=identity.entry_reservation_id,
        contingent_authorization_id=identity.contingent_authorization_id,
        parent_client_order_id=identity.parent_client_order_id,
        canonical_identity=identity.canonical_identity,
        strategy_id=identity.strategy_id,
        symbol=identity.symbol,
        quantity=100.0,
        limit_price=10.0,
        time_in_force="day",
        expected_child=identity.expected_child,
    )

    return MigratedOtoCase(
        db_path=production_case.db_path,
        entry_reservation_id=identity.entry_reservation_id,
        contingent_authorization_id=identity.contingent_authorization_id,
        parent_client_order_id=identity.parent_client_order_id,
        entry_store=entry_store,
        admission_store=production_case.store,
        t2a_kwargs=t2a_kwargs,
        production_case=production_case,
        identity=identity,
    )


def test_t2a_adopts_phase7b_claim_without_reinserting_parent(migrated_oto_case):
    case = migrated_oto_case
    case.entry_store.admit_entry_reservation(case.entry_reservation_id)
    _seed_phase8_admission_evidence(case.production_case, case.identity)
    expected_id = case.admission_store.t2a_presubmit_admission(**case.t2a_kwargs)
    assert expected_id == build_expected_child_spec_id(case.parent_client_order_id, "stop_child")
    assert (
        case.scalar(
            "SELECT count(*) FROM orders WHERE client_order_id = ?", case.parent_client_order_id
        )
        == 1
    )


def test_t2a_rejects_migrated_reserved_ordering_before_any_child_write(migrated_oto_case):
    with pytest.raises(MigratedT2aOrderingError):
        migrated_oto_case.admission_store.t2a_presubmit_admission(**migrated_oto_case.t2a_kwargs)
    assert migrated_oto_case.scalar("SELECT count(*) FROM oto_expected_children") == 0


def _admit_decision_with_entry_reservation(
    store: Phase7BV5AdmissionCase,
    trigger_key: str = "trg-1",
    *,
    claim: bool = True,
) -> str:
    identity = store.admit(trigger_key, claim=claim)
    return identity.entry_reservation_id


def _t2a_kwargs(
    store: Phase7BV5AdmissionCase,
    *,
    identity: Phase7BAdmissionIdentity | None = None,
    **overrides,
) -> dict:
    exact = identity or store.primary
    kwargs = {
        "entry_reservation_id": exact.entry_reservation_id,
        "contingent_authorization_id": exact.contingent_authorization_id,
        "parent_client_order_id": exact.parent_client_order_id,
        "canonical_identity": exact.canonical_identity,
        "strategy_id": exact.strategy_id,
        "symbol": exact.symbol,
        "quantity": 100.0,
        "limit_price": 10.0,
        "time_in_force": "day",
        "expected_child": exact.expected_child,
    }
    kwargs.update(overrides)
    return kwargs


def _migrate_existing_case_through_phase8_v6(case: Phase7BV5AdmissionCase) -> None:
    """Mirror RiskContextService._ensure_schema for a Phase7B fixture connection."""
    conn = open_connection(case.db_path)
    try:
        phase7d_schema.migrate_phase7d_schema(conn)
        phase7d_schema.migrate_phase7d_schema_v2(conn)
        phase7d_schema.migrate_phase7d_schema_v3(conn)
        phase7d_schema.migrate_phase7d_schema_v4(conn)
        phase7d_schema.migrate_phase7d_schema_v5(conn)
        phase7d_schema.migrate_phase7d_schema_v6(conn)
        phase7d_schema.migrate_phase7d_schema_v7(conn)
        migrate_phase7b_schema(conn)
        migrate_phase7e_schema(conn)
        migrate_phase7e_schema_v2(conn)
        migrate_phase7e_schema_v3(conn)
        migrate_phase8_execution_schema(conn)
        migrate_phase8_execution_schema_v2(conn)
        migrate_phase8_execution_schema_v3(conn)
        migrate_phase8_execution_schema_v4(conn)
        migrate_phase8_execution_schema_v5(conn, config_dir=case.store._config_dir)
        migrate_phase8_execution_schema_v6(conn, config_dir=case.store._config_dir)
    finally:
        conn.close()


def _seed_phase8_admission_evidence(
    case: Phase7BV5AdmissionCase, identity: Phase7BAdmissionIdentity
) -> None:
    """Install the Phase 8 evidence only after the real Phase 7 admission path.

    The Phase 7 testkit remains deliberately Phase-7-only.  This local bridge
    first lets its real ``.admit()`` method write intake, T1, and the claim,
    then uses the production attempt, canonical-content, and persistence seams
    to install the v5 prerequisites required by T2a/T2b's v6 preflight.
    """
    conn = open_connection(case.db_path)
    try:
        phase8_execution_schema.register_phase8_execution_sql_functions(
            conn, config_dir=case.store._config_dir  # noqa: SLF001
        )
        attempt = Phase7BAttemptStore(conn).claim_attempt(
            trigger_key=identity.trigger_key,
            ownership_token=f"phase8-test-{identity.alias}",
            lease_duration_us=60_000_000,
        )
        policy = conn.execute(
            "SELECT policy_hash, schema_version, evaluator_version "
            "FROM risk_policy_snapshots ORDER BY first_recorded_at LIMIT 1",
        ).fetchone()
        if policy is None:
            raise AssertionError("real Phase 7 intake did not persist a policy snapshot")
        reservation = conn.execute(
            "SELECT original_quantity, max_limit_price, price_scale FROM entry_reservations "
            "WHERE entry_reservation_id = ?",
            (identity.entry_reservation_id,),
        ).fetchone()
        if reservation is None:
            raise AssertionError("real Phase 7 admission did not persist its entry reservation")
        evaluated_at = identity.decision_time
        canonical_json, verdict_hash = _build_canonical_verdict_content(
            trigger_key=identity.trigger_key,
            policy_hash=policy["policy_hash"],
            policy_schema_version=policy["schema_version"],
            evaluator_version=policy["evaluator_version"],
            account_snapshot_identity=f"fixture-account-{identity.alias}",
            exposure_ledger_snapshot_identity=f"fixture-ledger-{identity.alias}",
            market_context_bar_identity=f"fixture-bar-{identity.alias}",
            candidate_symbol=identity.symbol,
            candidate_quantity_scaled=reservation["original_quantity"],
            candidate_notional_scaled=(
                reservation["original_quantity"] * reservation["max_limit_price"]
            ),
            candidate_risk_amount_scaled=1,
            quantity_scale=identity.expected_child.quantity_scale,
            price_scale=reservation["price_scale"],
            money_scale=4,
            guard_findings=(),
            outcome="ADMITTED",
            rejection_reason=None,
            entry_reservation_id=identity.entry_reservation_id,
            contingent_authorization_id=identity.contingent_authorization_id,
            control_epoch_id=None,
            liquidation_batch_id=None,
            atr_evidence_identity=None,
            atr_evidence_acquired_at=None,
            atr_stable_evidence_identity=None,
            evaluated_at=evaluated_at,
        )
        from tradebot.core.identity import build_admission_verdict_id

        verdict = AdmissionVerdict(
            verdict_id=build_admission_verdict_id(identity.trigger_key),
            trigger_key=identity.trigger_key,
            attempt_id=attempt.attempt_id,
            policy_hash=policy["policy_hash"],
            policy_schema_version=policy["schema_version"],
            evaluator_version=policy["evaluator_version"],
            account_snapshot_identity=f"fixture-account-{identity.alias}",
            exposure_ledger_snapshot_identity=f"fixture-ledger-{identity.alias}",
            market_context_bar_identity=f"fixture-bar-{identity.alias}",
            candidate_symbol=identity.symbol,
            candidate_quantity_scaled=reservation["original_quantity"],
            candidate_notional_scaled=(
                reservation["original_quantity"] * reservation["max_limit_price"]
            ),
            candidate_risk_amount_scaled=1,
            quantity_scale=identity.expected_child.quantity_scale,
            price_scale=reservation["price_scale"],
            money_scale=4,
            guard_findings=(),
            outcome="ADMITTED",
            rejection_reason=None,
            entry_reservation_id=identity.entry_reservation_id,
            contingent_authorization_id=identity.contingent_authorization_id,
            control_epoch_id=None,
            liquidation_batch_id=None,
            atr_evidence_identity=None,
            atr_evidence_acquired_at=None,
            atr_stable_evidence_identity=None,
            canonical_json=canonical_json,
            verdict_hash=verdict_hash,
            evaluated_at=evaluated_at,
        )
        _persist_verdict_using_connection(conn, verdict)
        _persist_executable_entry_protective_spec_using_connection(
            conn,
            trigger_key=identity.trigger_key,
            verdict=verdict,
            entry_reservation_id=identity.entry_reservation_id,
            contingent_authorization_id=identity.contingent_authorization_id,
            parent_client_order_id=identity.parent_client_order_id,
            canonical_identity=identity.canonical_identity,
            strategy_id=identity.strategy_id,
            symbol=identity.symbol,
            quantity_scale=identity.expected_child.quantity_scale,
            price_scale=reservation["price_scale"],
            entry_quantity_scaled=reservation["original_quantity"],
            entry_limit_price_scaled=reservation["max_limit_price"],
            protective_stop_price_scaled=identity.expected_child.stop_price,
            config_dir=case.store._config_dir,  # noqa: SLF001
        )
        conn.commit()
    finally:
        conn.close()


def phase7b_v5_admission_case(tmp_path: Path) -> Phase7BV5AdmissionCase:
    """Return a Phase-8-ready wrapper around the untouched Phase 7 fixture."""
    case = _phase7b_v5_admission_case(tmp_path)
    _migrate_existing_case_through_phase8_v6(case)
    real_admit = case.admit

    def admit(*args, **kwargs):
        identity = real_admit(*args, **kwargs)
        if kwargs.get("claim", True):
            _seed_phase8_admission_evidence(case, identity)
        return identity

    case.admit = admit
    return case


# --- resolve_strategy_id_for_client_order_id (Phase 8 Task 9) ---


def test_resolve_strategy_id_for_client_order_id_returns_the_durable_claim(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store, claim=True)

    resolved = store.resolve_strategy_id_for_client_order_id(store.parent_client_order_id)

    assert resolved == store.primary.strategy_id


def test_resolve_strategy_id_for_client_order_id_raises_for_an_unclaimed_id(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store, claim=False)

    with pytest.raises(ValueError):
        store.resolve_strategy_id_for_client_order_id(store.parent_client_order_id)


def test_resolve_strategy_id_for_client_order_id_raises_for_an_unknown_id(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store, claim=True)

    with pytest.raises(ValueError):
        store.resolve_strategy_id_for_client_order_id("never-admitted-client-order-id")


def test_resolve_strategy_id_for_client_order_id_resolves_each_parent_independently(
    tmp_path,
):
    """The exact scenario Task 9 removes runner.py's own single-strategy
    limitation for: two independently admitted parents sharing one
    AdmissionStore each resolve from their own durable row, never a single
    caller-built closure that only ever knows about one parent at a time."""
    first = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(first, trigger_key="trg-1", claim=True)
    second_identity = first.admit("trg-2", claim=True)

    assert (
        first.resolve_strategy_id_for_client_order_id(first.primary.parent_client_order_id)
        == first.primary.strategy_id
    )
    assert (
        first.resolve_strategy_id_for_client_order_id(second_identity.parent_client_order_id)
        == second_identity.strategy_id
    )


# --- T1 ---


def test_t1_records_decision_and_reservation_atomically(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store, claim=False)

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        decision = conn.execute(
            "SELECT state, reservation_id FROM risk_decisions WHERE trigger_key = ?",
            (store.trigger_key,),
        ).fetchone()
        assert decision["state"] == "ADMITTED"
        assert decision["reservation_id"] == "er-trg-1"

        reservation = conn.execute(
            "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "RESERVED"

        contingent = conn.execute(
            "SELECT state, authorized_quantity FROM contingent_protective_authorizations "
            "WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert contingent["state"] == "PENDING_ENTRY"
        assert contingent["authorized_quantity"] == 100_000_000
    finally:
        conn.close()


def test_t1_is_idempotent_on_trigger_key(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store, claim=False)
    # A second call with the same trigger_key must not create a second
    # reservation or a second risk_decisions row.
    result = store.t1_decision_and_initial_reservation(
        trigger_key=store.trigger_key,
        # V5 requires this to agree with the persisted signal envelope even
        # on replay; the deliberately different decision below is ignored.
        trigger_type="strategy_signal",
        decision_state="FINAL_POLICY_REJECTED",  # deliberately different — must be ignored
        entry_reservation=None,
    )
    assert result == "ADMITTED"  # the ORIGINAL decision, not the new call's state

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        count = conn.execute(
            "SELECT COUNT(*) AS c FROM entry_reservations WHERE trigger_key = ?",
            (store.trigger_key,),
        ).fetchone()["c"]
        assert count == 1
    finally:
        conn.close()


def test_t1_stamps_decision_and_reservation_rows_from_an_injected_now(tmp_path):
    """Task 5D Critical 1 remediation: T1 is invoked directly by
    `RiskContextService` (`AdmissionStore._t1_decision_and_initial_
    reservation_using_connection`), outside any `AdmissionStore` instance's
    own clock -- the trusted event `evaluated_at` must be threaded through
    explicitly so `risk_decision_evaluation_log.evaluated_at`,
    `entry_reservations.created_at`, `contingent_protective_
    authorizations.created_at`/`updated_at`, and `risk_decisions.
    updated_at` all agree with the same historical instant, never the
    real wall clock T1 genuinely ran at. Omitting `now` preserves the
    exact pre-existing real-wall-clock behavior (see the companion
    default-preserved test below)."""
    store = phase7b_v5_admission_case(tmp_path)
    injected_now = datetime(2021, 3, 4, 5, 6, 7, tzinfo=UTC)
    identity = store.admit("trg-clock", now=injected_now, claim=False)

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        evaluation = conn.execute(
            "SELECT evaluated_at FROM risk_decision_evaluation_log WHERE trigger_key = ?",
            (identity.trigger_key,),
        ).fetchone()
        assert evaluation["evaluated_at"] == injected_now.isoformat()

        reservation = conn.execute(
            "SELECT created_at FROM entry_reservations WHERE entry_reservation_id = ?",
            (identity.entry_reservation_id,),
        ).fetchone()
        assert reservation["created_at"] == injected_now.isoformat()

        cpa = conn.execute(
            "SELECT created_at, updated_at FROM contingent_protective_authorizations "
            "WHERE entry_reservation_id = ?",
            (identity.entry_reservation_id,),
        ).fetchone()
        assert cpa["created_at"] == injected_now.isoformat()
        assert cpa["updated_at"] == injected_now.isoformat()

        decision = conn.execute(
            "SELECT updated_at FROM risk_decisions WHERE trigger_key = ?",
            (identity.trigger_key,),
        ).fetchone()
        assert decision["updated_at"] == injected_now.isoformat()
    finally:
        conn.close()


def test_t1_defaults_to_the_real_wall_clock_when_now_is_omitted(tmp_path):
    """No `now` argument at all must reproduce the exact pre-existing
    real-wall-clock behavior -- never silently default to some fixed
    epoch/placeholder value."""
    store = phase7b_v5_admission_case(tmp_path)
    before = datetime.now(UTC)
    identity = store.admit("trg-default-clock", claim=False)
    after = datetime.now(UTC)

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        reservation = conn.execute(
            "SELECT created_at FROM entry_reservations WHERE entry_reservation_id = ?",
            (identity.entry_reservation_id,),
        ).fetchone()
        stamped = datetime.fromisoformat(reservation["created_at"])
        assert before <= stamped <= after
    finally:
        conn.close()


# --- T2a / T2b happy path ---


def test_t2a_then_t2b_full_resolution(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store)

    expected_id = store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id=store.parent_client_order_id,
        canonical_identity=store.canonical_identity,
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=store.expected_child,
    )
    assert expected_id == build_expected_child_spec_id(store.parent_client_order_id, "stop_child")

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        parent = conn.execute(
            f"SELECT status FROM orders WHERE client_order_id = '{store.parent_client_order_id}'"
        ).fetchone()
        assert parent["status"] == "pending_submit"
        reservation = conn.execute(
            "SELECT state, claimed_client_order_id FROM entry_reservations "
            "WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "CLAIMED"
        assert reservation["claimed_client_order_id"] == store.parent_client_order_id
        contingent = conn.execute(
            "SELECT state FROM contingent_protective_authorizations "
            "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
        ).fetchone()
        assert contingent["state"] == "CLAIMED"
    finally:
        conn.close()

    result = store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[
            ResolvedChildEvidence(
                child_client_order_id="alpaca-child-xyz",
                broker_child_order_id="alpaca-child-broker-id",
                symbol="SPY",
                side="sell",
                quantity=100_000_000,
                quantity_scale=6,
                stop_price=500,
                price_scale=2,
                order_type="stop",
                limit_price=None,
                time_in_force="day",
                status="held",
                evidence="submit_order() synchronous response, legs[0]",
            )
        ],
    )
    assert result.outcome == T2bIngestionOutcome.RESOLVED

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        child_order = conn.execute(
            "SELECT status, broker_order_id FROM orders WHERE client_order_id = 'alpaca-child-xyz'"
        ).fetchone()
        assert child_order["status"] == "held"
        assert child_order["broker_order_id"] == "alpaca-child-broker-id"

        oto_child = conn.execute(
            "SELECT child_client_order_id FROM oto_children WHERE expected_child_spec_id = ?",
            (expected_id,),
        ).fetchone()
        assert oto_child["child_client_order_id"] == "alpaca-child-xyz"

        reservation = conn.execute(
            "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "SUBMITTED"
    finally:
        conn.close()


def test_t2a_and_t2b_stamp_order_timestamps_from_an_injected_clock(tmp_path):
    """`AdmissionStore` defaults to the real wall clock for `orders.
    submitted_at`/`updated_at` (correct for live/paper, where a T2a/T2b
    write genuinely happens at real "now") -- but a caller composing it
    against historical-clock evidence (Phase 8 backtest replay) must be able
    to inject an explicit clock so those durable order-row timestamps agree
    with the same historical instant every other admission-layer evidence
    (broker acquisition, OTO materialization) already uses. Omitting the
    clock preserves the exact pre-existing real-wall-clock behavior."""
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store)

    injected_now = datetime(2019, 3, 4, 5, 6, 7, tzinfo=UTC)
    clocked_store = AdmissionStore(db_path=tmp_path / "journal.sqlite3", clock=lambda: injected_now)
    clocked_store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id=store.parent_client_order_id,
        canonical_identity=store.canonical_identity,
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=store.expected_child,
    )
    clocked_store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-clock",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[
            ResolvedChildEvidence(
                child_client_order_id="alpaca-child-clock",
                broker_child_order_id="alpaca-child-broker-clock",
                symbol="SPY",
                side="sell",
                quantity=100_000_000,
                quantity_scale=6,
                stop_price=500,
                price_scale=2,
                order_type="stop",
                limit_price=None,
                time_in_force="day",
                status="held",
                evidence="submit_order() synchronous response, legs[0]",
            )
        ],
    )

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        # The parent order row is adopted from the pre-existing Phase 7B
        # claim (test_t2a_adopts_phase7b_claim_without_reinserting_parent)
        # -- T2a/T2b never re-insert or stamp its submitted_at. The freshly
        # T2b-inserted child row is the one `_insert_order_row` call this
        # scenario actually exercises.
        child = conn.execute(
            "SELECT submitted_at, updated_at, created_at FROM orders WHERE client_order_id = ?",
            ("alpaca-child-clock",),
        ).fetchone()
        # Task 5D Critical 1 remediation: T2a's own oto_expected_children
        # evidence and T2b's own oto_children resolution evidence must
        # agree with the same injected clock, never the real wall clock.
        expected_child = conn.execute(
            "SELECT created_at FROM oto_expected_children WHERE parent_client_order_id = ?",
            (store.parent_client_order_id,),
        ).fetchone()
        resolved_child = conn.execute(
            "SELECT resolved_at, last_nested_check_at FROM oto_children "
            "WHERE child_client_order_id = ?",
            ("alpaca-child-clock",),
        ).fetchone()
    finally:
        conn.close()

    assert child["submitted_at"] == injected_now.isoformat()
    assert child["updated_at"] == injected_now.isoformat()
    assert child["created_at"] == injected_now.isoformat()
    assert expected_child["created_at"] == injected_now.isoformat()
    assert resolved_child["resolved_at"] == injected_now.isoformat()
    assert resolved_child["last_nested_check_at"] == injected_now.isoformat()


def test_admission_store_defaults_to_the_real_wall_clock_when_none_is_injected(tmp_path):
    """No `clock` argument at all must reproduce the exact pre-existing
    real-wall-clock behavior -- never silently default to some fixed
    epoch/placeholder value."""
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store)

    before = datetime.now(UTC)
    plain_store = AdmissionStore(db_path=tmp_path / "journal.sqlite3")
    plain_store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id=store.parent_client_order_id,
        canonical_identity=store.canonical_identity,
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=store.expected_child,
    )
    plain_store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-default-clock",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[
            ResolvedChildEvidence(
                child_client_order_id="alpaca-child-default-clock",
                broker_child_order_id="alpaca-child-broker-default-clock",
                symbol="SPY",
                side="sell",
                quantity=100_000_000,
                quantity_scale=6,
                stop_price=500,
                price_scale=2,
                order_type="stop",
                limit_price=None,
                time_in_force="day",
                status="held",
                evidence="submit_order() synchronous response, legs[0]",
            )
        ],
    )
    after = datetime.now(UTC)

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        child = conn.execute(
            "SELECT submitted_at FROM orders WHERE client_order_id = ?",
            ("alpaca-child-default-clock",),
        ).fetchone()
    finally:
        conn.close()

    stamped = datetime.fromisoformat(child["submitted_at"])
    assert before <= stamped <= after


# --- T2a idempotency and conflict ---


def test_t2a_retry_with_same_parent_id_is_idempotent(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store)
    first = store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id=store.parent_client_order_id,
        canonical_identity=store.canonical_identity,
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=store.expected_child,
    )
    second = store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id=store.parent_client_order_id,
        canonical_identity=store.canonical_identity,
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=store.expected_child,
    )
    assert first == second

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        count = conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"]
        assert count == 1  # not double-journaled
    finally:
        conn.close()


def test_t2a_rejects_claiming_an_already_claimed_reservation_with_a_different_parent(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store)
    store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id=store.parent_client_order_id,
        canonical_identity=store.canonical_identity,
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=store.expected_child,
    )
    with pytest.raises(ReservationConflictError):
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-DIFFERENT",
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child.model_copy(
                update={"parent_client_order_id": "tb-parent-DIFFERENT"}
            ),
        )


# --- T2b idempotency and conflict (item 3's adversarial requirement) ---


def _resolved_child(**overrides) -> ResolvedChildEvidence:
    defaults = dict(
        child_client_order_id="alpaca-child-xyz",
        broker_child_order_id="alpaca-child-broker-id",
        symbol="SPY",
        side="sell",
        quantity=100_000_000,
        quantity_scale=6,
        stop_price=500,
        price_scale=2,
        order_type="stop",
        limit_price=None,
        time_in_force="day",
        status="held",
        evidence="test evidence",
    )
    defaults.update(overrides)
    return ResolvedChildEvidence(**defaults)


def _admitted_and_t2a(store: AdmissionStore) -> None:
    _admit_decision_with_entry_reservation(store)
    store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id=store.parent_client_order_id,
        canonical_identity=store.canonical_identity,
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=store.expected_child,
    )


def test_t2b_duplicate_ingestion_with_identical_evidence_is_a_noop(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    kwargs = dict(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child()],
    )
    first = store.t2b_response_ingestion(**kwargs)
    second = store.t2b_response_ingestion(**kwargs)
    assert first.outcome == T2bIngestionOutcome.RESOLVED
    assert second.outcome == T2bIngestionOutcome.ALREADY_RESOLVED_MATCHING

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        count = conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"]
        assert count == 1  # never double-inserted
    finally:
        conn.close()


def test_t2b_conflicting_replay_is_never_silently_overwritten(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(child_client_order_id="alpaca-child-FIRST")],
    )
    result = store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(child_client_order_id="alpaca-child-SECOND-CONFLICTING")],
    )
    assert result.outcome == T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_REPLAY

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        recorded = conn.execute("SELECT child_client_order_id FROM oto_children").fetchone()
        assert recorded["child_client_order_id"] == "alpaca-child-FIRST"  # unchanged
        decision = conn.execute(
            f"SELECT state FROM risk_decisions WHERE trigger_key = '{store.trigger_key}'"
        ).fetchone()
        assert decision["state"] == "MANUAL_RESOLUTION_REQUIRED"
    finally:
        conn.close()


def test_t2b_zero_children_blocks_the_trigger(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_ZERO_CHILDREN
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        decision = conn.execute(
            f"SELECT state FROM risk_decisions WHERE trigger_key = '{store.trigger_key}'"
        ).fetchone()
        assert decision["state"] == "INTEGRITY_BLOCKED"
    finally:
        conn.close()


def test_t2b_multiple_children_blocks_the_trigger(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[
            _resolved_child(child_client_order_id="c1"),
            _resolved_child(child_client_order_id="c2"),
        ],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MULTIPLE_CHILDREN


@pytest.mark.parametrize(
    "override",
    [
        {"symbol": "QQQ"},
        {"side": "buy"},
        {"quantity": 50},
        {"stop_price": 1},
        {"order_type": "stop_limit"},
        {"time_in_force": "gtc"},
    ],
)
def test_t2b_spec_mismatch_blocks_the_trigger(tmp_path, override):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(**override)],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH


# --- contingent_protective_authorizations transitions (item 4) ---


def test_contingent_authorization_transitions_table_is_publicly_importable():
    """Phase 7B Slice 3 imports this exact table by reference (PROJECT.md
    §16) rather than duplicating its values — a rename-only exposure, no
    behavior change. This regression proves the public name carries the
    same, unmodified transition rules."""
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["PENDING_ENTRY"] == frozenset({"CLAIMED"})
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["CLAIMED"] == frozenset(
        {"PARTIALLY_ACTIVE", "FULLY_ACTIVE", "RELEASED"}
    )
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["PARTIALLY_ACTIVE"] == frozenset(
        {"FULLY_ACTIVE", "CONVERTED", "RELEASED", "TERMINAL"}
    )
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["FULLY_ACTIVE"] == frozenset(
        {"CONVERTED", "TERMINAL"}
    )
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["CONVERTED"] == frozenset()
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["RELEASED"] == frozenset()
    assert CONTINGENT_AUTHORIZATION_TRANSITIONS["TERMINAL"] == frozenset()


def test_valid_contingent_authorization_transitions(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store)
    store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
    store.transition_contingent_authorization(
        "cpa-er-trg-1", "PARTIALLY_ACTIVE", activated_quantity=40_000_000, released_quantity=0
    )
    store.transition_contingent_authorization(
        "cpa-er-trg-1", "FULLY_ACTIVE", activated_quantity=100_000_000, released_quantity=0
    )
    store.transition_contingent_authorization(
        "cpa-er-trg-1",
        "CONVERTED",
        activated_quantity=100_000_000,
        released_quantity=0,
        converted_quantity=100_000_000,
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        row = conn.execute(
            "SELECT state, authorized_quantity, activated_quantity, released_quantity, "
            "converted_quantity FROM contingent_protective_authorizations "
            "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
        ).fetchone()
        assert row["state"] == "CONVERTED"
        assert row["authorized_quantity"] == 100_000_000
        assert row["activated_quantity"] == 100_000_000
        assert row["released_quantity"] == 0
        assert row["converted_quantity"] == 100_000_000
    finally:
        conn.close()


# Priming kwargs for each transition step exercised by
# test_invalid_contingent_authorization_transitions_are_rejected below —
# 11th-round independent-review remediation, Finding 2: every quantity-
# affecting target state now requires explicit, schema-consistent
# quantities (authorized_quantity is 100_000_000 @ scale 6 for
# cpa-er-trg-1, from _admit_decision_with_entry_reservation).
_STEP_KWARGS: dict[str, dict] = {
    "CLAIMED": {},
    "PARTIALLY_ACTIVE": {"activated_quantity": 40_000_000, "released_quantity": 0},
    "FULLY_ACTIVE": {"activated_quantity": 100_000_000, "released_quantity": 0},
    "CONVERTED": {
        "activated_quantity": 100_000_000,
        "released_quantity": 0,
        "converted_quantity": 100_000_000,
    },
    "RELEASED": {"activated_quantity": 0, "released_quantity": 100_000_000},
    "TERMINAL": {},
}


@pytest.mark.parametrize(
    ("from_state", "to_state"),
    [
        ("PENDING_ENTRY", "FULLY_ACTIVE"),  # must go through CLAIMED first
        ("PENDING_ENTRY", "CONVERTED"),
        ("CLAIMED", "CONVERTED"),  # must pass through PARTIALLY_ACTIVE or FULLY_ACTIVE
        ("CONVERTED", "CLAIMED"),  # terminal-ish, no transitions out
        ("RELEASED", "CLAIMED"),
        ("TERMINAL", "FULLY_ACTIVE"),
    ],
)
def test_invalid_contingent_authorization_transitions_are_rejected(tmp_path, from_state, to_state):
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store, claim=from_state != "PENDING_ENTRY")
    # Drive to from_state via only valid intermediate transitions where needed.
    path = {
        "PENDING_ENTRY": [],
        "CLAIMED": ["CLAIMED"],
        "PARTIALLY_ACTIVE": ["CLAIMED", "PARTIALLY_ACTIVE"],
        "FULLY_ACTIVE": ["CLAIMED", "FULLY_ACTIVE"],
        "CONVERTED": ["CLAIMED", "FULLY_ACTIVE", "CONVERTED"],
        "RELEASED": ["CLAIMED", "RELEASED"],
        "TERMINAL": ["CLAIMED", "FULLY_ACTIVE", "TERMINAL"],
    }[from_state]
    for step in path:
        store.transition_contingent_authorization("cpa-er-trg-1", step, **_STEP_KWARGS[step])

    with pytest.raises(InvalidStateTransitionError):
        store.transition_contingent_authorization(
            "cpa-er-trg-1", to_state, **_STEP_KWARGS[to_state]
        )


# --- 11th-round independent-review remediation, Finding 2: CONVERTED
# quantity-lifecycle binding. The prior state-only transition API let a
# CONVERTED contingent_protective_authorizations row keep its default
# all-zero activated_quantity/released_quantity/converted_quantity
# forever — an impossible shape for a materialized, executed OTO child,
# since nothing in the store atomically maintained these columns. ---


class TestContingentAuthorizationQuantityLifecycleClosesEleventhRoundFinding2:
    def test_converted_requires_explicit_quantities(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1", "FULLY_ACTIVE", activated_quantity=100_000_000, released_quantity=0
        )
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization("cpa-er-trg-1", "CONVERTED")

    def test_converted_rejects_zero_activated_quantity(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1", "FULLY_ACTIVE", activated_quantity=100_000_000, released_quantity=0
        )
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization(
                "cpa-er-trg-1",
                "CONVERTED",
                activated_quantity=0,
                released_quantity=0,
                converted_quantity=0,
            )

    def test_converted_rejects_converted_quantity_below_activated(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1", "FULLY_ACTIVE", activated_quantity=100_000_000, released_quantity=0
        )
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization(
                "cpa-er-trg-1",
                "CONVERTED",
                activated_quantity=100_000_000,
                released_quantity=0,
                converted_quantity=60_000_000,
            )

    def test_converted_rejects_unaccounted_remainder(self, tmp_path):
        """authorized=100_000_000 but activated(60M)+released(0) leaves 40M
        unaccounted -- CONVERTED requires every authorized share to already
        be activated or released."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1",
            "PARTIALLY_ACTIVE",
            activated_quantity=60_000_000,
            released_quantity=0,
        )
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization(
                "cpa-er-trg-1",
                "CONVERTED",
                activated_quantity=60_000_000,
                released_quantity=0,
                converted_quantity=60_000_000,
            )

    def test_converted_from_partially_active_accounting_for_full_remainder(self, tmp_path):
        """CONVERTED is directly reachable from PARTIALLY_ACTIVE (never
        through FULLY_ACTIVE) when the conversion itself releases the
        never-activated remainder in the same transition."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1",
            "PARTIALLY_ACTIVE",
            activated_quantity=60_000_000,
            released_quantity=0,
        )
        store.transition_contingent_authorization(
            "cpa-er-trg-1",
            "CONVERTED",
            activated_quantity=60_000_000,
            released_quantity=40_000_000,
            converted_quantity=60_000_000,
        )
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            row = conn.execute(
                "SELECT activated_quantity, released_quantity, converted_quantity "
                "FROM contingent_protective_authorizations WHERE contingent_authorization_id = "
                "'cpa-er-trg-1'"
            ).fetchone()
            assert row["activated_quantity"] == 60_000_000
            assert row["released_quantity"] == 40_000_000
            assert row["converted_quantity"] == 60_000_000
        finally:
            conn.close()

    def test_quantities_can_never_decrease(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1",
            "PARTIALLY_ACTIVE",
            activated_quantity=60_000_000,
            released_quantity=0,
        )
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization(
                "cpa-er-trg-1",
                "FULLY_ACTIVE",
                activated_quantity=30_000_000,
                released_quantity=0,
            )

    def test_claimed_rejects_quantity_kwargs(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization(
                "cpa-er-trg-1", "CLAIMED", activated_quantity=0, released_quantity=0
            )

    def test_identical_replay_is_idempotent_no_op(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1", "FULLY_ACTIVE", activated_quantity=100_000_000, released_quantity=0
        )
        store.transition_contingent_authorization(
            "cpa-er-trg-1", "FULLY_ACTIVE", activated_quantity=100_000_000, released_quantity=0
        )

    def test_conflicting_replay_rejected(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1", "FULLY_ACTIVE", activated_quantity=100_000_000, released_quantity=0
        )
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization(
                "cpa-er-trg-1",
                "FULLY_ACTIVE",
                activated_quantity=90_000_000,
                released_quantity=10_000_000,
            )

    def test_released_permits_fully_unactivated_release(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1", "RELEASED", activated_quantity=0, released_quantity=100_000_000
        )

    def test_real_t2a_wired_authorization_transitions_and_binds_quantities(self, tmp_path):
        """Uses the real T1/T2a store methods (not a hand-shaped fixture)
        to claim the contingent authorization, then drives it through the
        real transition API to CONVERTED, proving the quantities this
        module persists agree with the real authorized_quantity T1 set."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            claimed = conn.execute(
                "SELECT state, authorized_quantity FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert claimed["state"] == "CLAIMED"
            authorized = claimed["authorized_quantity"]
        finally:
            conn.close()

        store.transition_contingent_authorization(
            "cpa-er-trg-1", "FULLY_ACTIVE", activated_quantity=authorized, released_quantity=0
        )
        store.transition_contingent_authorization(
            "cpa-er-trg-1",
            "CONVERTED",
            activated_quantity=authorized,
            released_quantity=0,
            converted_quantity=authorized,
        )
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            final = conn.execute(
                "SELECT state, converted_quantity FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert final["state"] == "CONVERTED"
            assert final["converted_quantity"] == authorized
        finally:
            conn.close()


# --- Independent-review remediation, 12th round, Finding 3: RELEASED had
# no conservation invariant at all — unlike PARTIALLY_ACTIVE/FULLY_ACTIVE/
# CONVERTED (each explicitly validated against authorized_quantity above),
# a CLAIMED -> RELEASED transition with activated_quantity=0 and
# released_quantity=0 (nothing genuinely released, nothing accounted for)
# passed every generic check and silently succeeded. ---


class TestReleasedConservationClosesTwelfthRoundFinding3:
    def test_released_rejects_all_zero_quantities(self, tmp_path):
        """Exact accepted repro: CLAIMED -> RELEASED with
        activated_quantity=0/released_quantity=0 — authorized_quantity
        stays unaccounted for and nothing was genuinely released."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization(
                "cpa-er-trg-1", "RELEASED", activated_quantity=0, released_quantity=0
            )

    def test_released_rejects_incomplete_release(self, tmp_path):
        """activated_quantity + released_quantity < authorized_quantity —
        some shares are neither activated nor released, an impossible
        shape for a terminal RELEASED authorization."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization(
                "cpa-er-trg-1",
                "RELEASED",
                activated_quantity=0,
                released_quantity=40_000_000,
            )

    def test_released_rejects_fully_activated_zero_released(self, tmp_path):
        """activated_quantity == authorized_quantity with
        released_quantity=0 conserves the total exactly, but nothing was
        genuinely released — that shape belongs to FULLY_ACTIVE/CONVERTED,
        not RELEASED."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization(
                "cpa-er-trg-1",
                "RELEASED",
                activated_quantity=100_000_000,
                released_quantity=0,
            )

    def test_released_rejects_over_release_beyond_authorized(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization(
                "cpa-er-trg-1",
                "RELEASED",
                activated_quantity=0,
                released_quantity=110_000_000,
            )

    def test_released_accepts_full_release_from_claimed(self, tmp_path):
        """Full release, nothing ever activated — the legitimate "never
        submitted, fully released" path."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1", "RELEASED", activated_quantity=0, released_quantity=100_000_000
        )
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            row = conn.execute(
                "SELECT state, activated_quantity, released_quantity, converted_quantity "
                "FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert row["state"] == "RELEASED"
            assert row["activated_quantity"] == 0
            assert row["released_quantity"] == 100_000_000
            assert row["converted_quantity"] == 0
        finally:
            conn.close()

    def test_released_accepts_release_after_partial_activation(self, tmp_path):
        """A legal PARTIALLY_ACTIVE -> RELEASED transition: some shares
        were already activated, and the remainder — never activated — is
        now released, exactly conserving authorized_quantity."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1",
            "PARTIALLY_ACTIVE",
            activated_quantity=30_000_000,
            released_quantity=0,
        )
        store.transition_contingent_authorization(
            "cpa-er-trg-1",
            "RELEASED",
            activated_quantity=30_000_000,
            released_quantity=70_000_000,
        )
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            row = conn.execute(
                "SELECT state, activated_quantity, released_quantity, converted_quantity "
                "FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert row["state"] == "RELEASED"
            assert row["activated_quantity"] == 30_000_000
            assert row["released_quantity"] == 70_000_000
            assert row["converted_quantity"] == 0
        finally:
            conn.close()

    def test_released_replay_with_identical_quantities_is_idempotent(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1", "RELEASED", activated_quantity=0, released_quantity=100_000_000
        )
        store.transition_contingent_authorization(
            "cpa-er-trg-1", "RELEASED", activated_quantity=0, released_quantity=100_000_000
        )

    def test_released_replay_with_mismatched_quantities_rejected(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.transition_contingent_authorization("cpa-er-trg-1", "CLAIMED")
        store.transition_contingent_authorization(
            "cpa-er-trg-1", "RELEASED", activated_quantity=0, released_quantity=100_000_000
        )
        with pytest.raises(InvalidContingentAuthorizationQuantityError):
            store.transition_contingent_authorization(
                "cpa-er-trg-1",
                "RELEASED",
                activated_quantity=10_000_000,
                released_quantity=90_000_000,
            )


# --- T5 / T7 ---


def test_t5_records_cancellation_intent_as_requested(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id=store.parent_client_order_id
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        row = conn.execute(
            "SELECT state FROM cancellation_intents WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
        assert row["state"] == "REQUESTED"
    finally:
        conn.close()


def test_t5_is_idempotent(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id=store.parent_client_order_id
    )
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id=store.parent_client_order_id
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        count = conn.execute(
            "SELECT COUNT(*) AS c FROM cancellation_intents WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()["c"]
        assert count == 1
    finally:
        conn.close()


def test_t7_resolves_cancellation_outcome(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id=store.parent_client_order_id
    )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="CONFIRMED_CANCELED",
        evidence="nested read confirmed both parent and child canceled",
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        row = conn.execute(
            "SELECT state, resolved_at FROM cancellation_intents "
            "WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
        assert row["state"] == "CONFIRMED_CANCELED"
        assert row["resolved_at"] is not None
    finally:
        conn.close()


def test_t7_can_durably_record_still_ambiguous(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id=store.parent_client_order_id
    )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="AMBIGUOUS",
        evidence="repeated nested reads still disagree",
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        row = conn.execute(
            "SELECT state FROM cancellation_intents WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
        assert row["state"] == "AMBIGUOUS"
    finally:
        conn.close()


# --- unit-of-work rollback ---


def test_unit_of_work_rolls_back_entirely_on_failure(tmp_path, monkeypatch):
    store = phase7b_v5_admission_case(tmp_path)
    _admit_decision_with_entry_reservation(store)

    # sqlite3.Connection is a C-extension type — its methods cannot be
    # monkeypatched directly. Patch a plain Python method on AdmissionStore
    # instead: _transition_contingent_authorization runs AFTER the order
    # insert and the entry_reservations claim within T2a's single
    # transaction, so making it raise proves those earlier writes are
    # rolled back too, not just the failing statement itself.
    real_insert = AdmissionStore._insert_oto_expected_children_row

    def _boom(self, conn, **kwargs):
        real_insert(self, conn, **kwargs)
        raise RuntimeError("simulated crash mid-transaction")

    monkeypatch.setattr(
        "tradebot.execution.admission.store.AdmissionStore._insert_oto_expected_children_row",
        _boom,
    )
    with pytest.raises(RuntimeError, match="simulated crash"):
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )
    monkeypatch.undo()

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        # Neither the order row nor the reservation claim nor the contingent
        # authorization transition survived — all-or-nothing.
        order_count = conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"]
        assert order_count == 1
        assert conn.execute("SELECT COUNT(*) FROM oto_expected_children").fetchone()[0] == 0
        reservation = conn.execute(
            "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "CLAIMED"
        contingent = conn.execute(
            "SELECT state FROM contingent_protective_authorizations "
            "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
        ).fetchone()
        assert contingent["state"] == "CLAIMED"
    finally:
        conn.close()


# --- Phase 7A audit amendment (Cowork, 2026-07-19) regression tests ---

# --- item 1: scaled OTO child values must reach the journal converted ---


def test_t2b_journals_resolved_child_quantity_and_stop_price_in_real_units(tmp_path):
    """Reproduces the exact audit-probe example: a child meant to be 5.0
    shares with an $182.00 stop must be journaled as 5.0 / 182.0, never as
    the raw scaled integers 5,000,000 / 18,200. The entry/CPA is sized to
    genuinely authorize those same 5.0 shares (13th-round independent-
    review remediation, Finding 2: t2b_response_ingestion now requires the
    expected child to economically equal the CPA's own protectable
    quantity, so this probe's own entry must actually match its 5-share
    child, not the shared 100-share `_admit_decision_with_entry_reservation`
    fixture). limit_price is set to the reservation's own $250.00 ceiling
    (16th-round independent-review remediation, Finding 2: the $182.00
    stop must sit strictly below the ACTUAL parent limit_price, not merely
    below the reservation's authority ceiling — $10.00 would no longer
    admit this same $182.00 probe value)."""
    store = phase7b_v5_admission_case(tmp_path)
    identity = store.admit(
        original_quantity=5_000_000,
        max_limit_price=25000,
        expected_stop_price=18200,
    )
    store.t2a_presubmit_admission(
        entry_reservation_id=identity.entry_reservation_id,
        contingent_authorization_id=identity.contingent_authorization_id,
        parent_client_order_id=identity.parent_client_order_id,
        canonical_identity=identity.canonical_identity,
        strategy_id=identity.strategy_id,
        symbol=identity.symbol,
        quantity=5.0,
        limit_price=250.00,
        time_in_force="day",
        expected_child=identity.expected_child,
    )
    result = store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="submitted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(quantity=5_000_000, stop_price=18200)],
    )
    assert result.outcome == T2bIngestionOutcome.RESOLVED

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        child_order = conn.execute(
            "SELECT quantity, stop_price, status FROM orders WHERE client_order_id = ?",
            ("alpaca-child-xyz",),
        ).fetchone()
        assert child_order is not None
        assert child_order["quantity"] == 5.0
        assert child_order["stop_price"] == 182.0
        assert child_order["status"] == OrderStatus.HELD
        parent_order = conn.execute(
            "SELECT quantity, limit_price FROM orders WHERE client_order_id = ?",
            (store.parent_client_order_id,),
        ).fetchone()
        assert parent_order is not None
        assert parent_order["quantity"] == 5.0
        assert parent_order["limit_price"] == 250.00
    finally:
        conn.close()


# --- item 2: _block_trigger must never silently no-op ---


def test_block_trigger_raises_when_risk_decision_row_is_missing(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        conn.execute(f"DELETE FROM risk_decisions WHERE trigger_key = '{store.trigger_key}'")
        conn.commit()
    finally:
        conn.close()

    with pytest.raises(AdmissionRowMissingError):
        store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[],
        )

    # The whole T2b transaction rolled back — the parent order row is
    # exactly as T2a left it, no partial evidence leaked through.
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        parent = conn.execute(
            f"SELECT status, broker_order_id FROM orders "
            f"WHERE client_order_id = '{store.parent_client_order_id}'"
        ).fetchone()
        assert parent["status"] == "pending_submit"
        assert parent["broker_order_id"] is None
    finally:
        conn.close()


# --- item 5: _spec_mismatch must compare quantity_scale and price_scale ---


@pytest.mark.parametrize("override", [{"quantity_scale": 8}, {"price_scale": 4}])
def test_t2b_scale_mismatch_blocks_the_trigger(tmp_path, override):
    """Identical scaled-integer values at different scales represent
    different real quantities/prices and must be treated as conflicting
    evidence, not accepted as matching."""
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(**override)],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH


# --- item 6: valid parent broker evidence must survive every blocked path ---


def test_valid_parent_evidence_preserved_when_t2b_blocks_on_zero_children(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_ZERO_CHILDREN

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        parent = conn.execute(
            "SELECT status, broker_order_id, filled_quantity FROM orders "
            f"WHERE client_order_id = '{store.parent_client_order_id}'"
        ).fetchone()
        # 18th-round independent-review remediation, Finding 2: 'accepted'
        # is canonicalized to OrderStatus.SUBMITTED.value ("submitted")
        # before persistence — never the raw external string.
        assert parent["status"] == "submitted"
        assert parent["broker_order_id"] == "alpaca-parent-abc"
        assert parent["filled_quantity"] == 0.0

        child_count = conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"]
        assert child_count == 0

        decision = conn.execute(
            f"SELECT state FROM risk_decisions WHERE trigger_key = '{store.trigger_key}'"
        ).fetchone()
        assert decision["state"] == "INTEGRITY_BLOCKED"
    finally:
        conn.close()


def test_valid_parent_evidence_preserved_when_t2b_blocks_on_spec_mismatch(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    result = store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-broker-mismatch",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(symbol="QQQ")],
    )
    assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        parent = conn.execute(
            f"SELECT broker_order_id FROM orders "
            f"WHERE client_order_id = '{store.parent_client_order_id}'"
        ).fetchone()
        assert parent["broker_order_id"] == "alpaca-parent-broker-mismatch"
        # The mismatched (invalid) child evidence must never be journaled
        # or linked, even though the parent's own evidence was retained.
        rejected = conn.execute("SELECT COUNT(*) AS c FROM orders WHERE symbol = 'QQQ'").fetchone()
        assert rejected["c"] == 0
    finally:
        conn.close()


def test_valid_parent_evidence_preserved_when_t2b_blocks_on_conflicting_replay(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[_resolved_child(child_client_order_id="alpaca-child-FIRST")],
    )
    result = store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="filled",
        parent_filled_quantity=100.0,
        children=[_resolved_child(child_client_order_id="alpaca-child-SECOND-CONFLICTING")],
    )
    assert result.outcome == T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_REPLAY

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        parent = conn.execute(
            f"SELECT status, filled_quantity FROM orders "
            f"WHERE client_order_id = '{store.parent_client_order_id}'"
        ).fetchone()
        assert parent["status"] == "filled"
        assert parent["filled_quantity"] == 100.0

        second_child = conn.execute(
            "SELECT COUNT(*) AS c FROM orders WHERE client_order_id = "
            "'alpaca-child-SECOND-CONFLICTING'"
        ).fetchone()
        assert second_child["c"] == 0  # never journaled or linked

        decision = conn.execute(
            f"SELECT state FROM risk_decisions WHERE trigger_key = '{store.trigger_key}'"
        ).fetchone()
        assert decision["state"] == "MANUAL_RESOLUTION_REQUIRED"
    finally:
        conn.close()


# --- item 4: T7 cancellation transitions must be existence-guarded and
# regression-safe ---


def test_t7_raises_when_cancellation_intent_is_missing(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    with pytest.raises(AdmissionRowMissingError):
        store.t7_cancellation_outcome_resolution(
            cancellation_intent_id="ci-does-not-exist",
            resolved_state="CONFIRMED_CANCELED",
            evidence="no such intent",
        )


def test_t7_valid_forward_transition_through_submitted_to_broker(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id=store.parent_client_order_id
    )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="SUBMITTED_TO_BROKER",
        evidence="broker acked the cancel request",
    )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="CONFIRMED_CANCELED",
        evidence="nested read confirmed both parent and child canceled",
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        row = conn.execute(
            "SELECT state FROM cancellation_intents WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
        assert row["state"] == "CONFIRMED_CANCELED"
    finally:
        conn.close()


def test_t7_same_state_replay_is_idempotent_noop(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id=store.parent_client_order_id
    )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="CONFIRMED_CANCELED",
        evidence="first observation",
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        first = conn.execute(
            "SELECT resolved_at, resolution_evidence_json FROM cancellation_intents "
            "WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
    finally:
        conn.close()

    # A replay of the row's current state must not raise and must not be
    # treated as a transition — the original evidence is left untouched.
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1",
        resolved_state="CONFIRMED_CANCELED",
        evidence="replayed observation, must be ignored",
    )
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        second = conn.execute(
            "SELECT state, resolved_at, resolution_evidence_json FROM cancellation_intents "
            "WHERE cancellation_intent_id = 'ci-1'"
        ).fetchone()
        assert second["state"] == "CONFIRMED_CANCELED"
        assert second["resolved_at"] == first["resolved_at"]
        assert second["resolution_evidence_json"] == first["resolution_evidence_json"]
    finally:
        conn.close()


@pytest.mark.parametrize(
    "terminal_state",
    [
        "CONFIRMED_CANCELED",
        "CONFIRMED_FILLED_INSTEAD",
        "CONFIRMED_PARTIAL_THEN_CANCELED",
        "RESOLVED_MANUALLY",
    ],
)
@pytest.mark.parametrize("regression_target", ["REQUESTED", "SUBMITTED_TO_BROKER", "AMBIGUOUS"])
def test_t7_rejects_regression_from_every_terminal_state(
    tmp_path, terminal_state, regression_target
):
    store = phase7b_v5_admission_case(tmp_path)
    _admitted_and_t2a(store)
    store.t5_record_cancellation_intent(
        cancellation_intent_id="ci-1", target_client_order_id=store.parent_client_order_id
    )
    # RESOLVED_MANUALLY is only reachable via AMBIGUOUS; every other
    # terminal state is reachable directly from REQUESTED.
    if terminal_state == "RESOLVED_MANUALLY":
        store.t7_cancellation_outcome_resolution(
            cancellation_intent_id="ci-1", resolved_state="AMBIGUOUS", evidence="ambiguous first"
        )
    store.t7_cancellation_outcome_resolution(
        cancellation_intent_id="ci-1", resolved_state=terminal_state, evidence="reached terminal"
    )

    with pytest.raises(InvalidStateTransitionError):
        store.t7_cancellation_outcome_resolution(
            cancellation_intent_id="ci-1",
            resolved_state=regression_target,
            evidence="attempted regression",
        )


# --- Phase 7B Slice 5: T1 fail-closed strategy-signal envelope guard ---


def _admission_row_counts(conn) -> tuple[int, int, int, int, int]:
    triggers = conn.execute("SELECT COUNT(*) AS c FROM triggers").fetchone()["c"]
    eval_log = conn.execute("SELECT COUNT(*) AS c FROM risk_decision_evaluation_log").fetchone()[
        "c"
    ]
    decisions = conn.execute("SELECT COUNT(*) AS c FROM risk_decisions").fetchone()["c"]
    reservations = conn.execute("SELECT COUNT(*) AS c FROM entry_reservations").fetchone()["c"]
    authorizations = conn.execute(
        "SELECT COUNT(*) AS c FROM contingent_protective_authorizations"
    ).fetchone()["c"]
    return triggers, eval_log, decisions, reservations, authorizations


def test_t1_rejects_strategy_signal_when_evidence_table_absent(tmp_path):
    """T1-first on a schema that has never been migrated to Phase 7B: the
    Phase 7B evidence table itself is absent — fail closed rather than
    silently creating a bare trigger, and leave every Phase 7A admission
    table exactly as it was."""
    # Genuine pre-v5 compatibility boundary: this test intentionally needs
    # the Phase 7A-only schema so the signal-envelope table is absent.
    store = legacy_pre_phase7b_store(
        tmp_path,
        reason=LegacyCompatibilityReason.PHASE7A_SCHEMA_WITHOUT_SIGNAL_ENVELOPE_TABLE,
    )
    db_path = tmp_path / "journal.sqlite3"
    conn = open_connection(db_path)
    try:
        init_schema(conn)
    finally:
        conn.close()

    with pytest.raises(StrategySignalEnvelopePrerequisiteError):
        store.t1_decision_and_initial_reservation(
            trigger_key="trg-signal-1",
            trigger_type="strategy_signal",
            decision_state="ADMITTED",
        )

    conn = open_connection(db_path)
    try:
        assert _admission_row_counts(conn) == (0, 0, 0, 0, 0)
    finally:
        conn.close()


def test_t1_rejects_strategy_signal_when_trigger_and_envelope_both_absent(tmp_path):
    """Same T1-first failure mode, but on a fully Phase 7B-migrated schema
    where the evidence table exists and is simply empty for this
    trigger_key — proves the guard is about the missing row, not merely
    the missing table."""
    db_path = tmp_path / "journal.sqlite3"
    conn = open_connection(db_path)
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
    finally:
        conn.close()

    store = AdmissionStore(db_path=db_path)
    with pytest.raises(StrategySignalEnvelopePrerequisiteError):
        store.t1_decision_and_initial_reservation(
            trigger_key="trg-signal-1",
            trigger_type="strategy_signal",
            decision_state="ADMITTED",
        )

    conn = open_connection(db_path)
    try:
        assert _admission_row_counts(conn) == (0, 0, 0, 0, 0)
    finally:
        conn.close()


def test_t1_strategy_signal_guard_runs_before_first_dml(tmp_path, monkeypatch):
    """Rollback-only assertions cannot prove ordering: trace real SQLite and
    require the rejected T1 call to issue no INSERT, UPDATE, DELETE, or
    REPLACE statement at all."""
    db_path = tmp_path / "journal.sqlite3"
    conn = open_connection(db_path)
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
    finally:
        conn.close()

    statements: list[str] = []

    def traced_open_connection(path):
        traced = open_connection(path)
        traced.set_trace_callback(statements.append)
        return traced

    monkeypatch.setattr(admission_store_module, "open_connection", traced_open_connection)
    with pytest.raises(StrategySignalEnvelopePrerequisiteError):
        AdmissionStore(db_path=db_path).t1_decision_and_initial_reservation(
            trigger_key="trg-trace",
            trigger_type="strategy_signal",
            decision_state="ADMITTED",
        )

    dml_prefixes = ("INSERT ", "UPDATE ", "DELETE ", "REPLACE ")
    assert [
        statement for statement in statements if statement.lstrip().upper().startswith(dml_prefixes)
    ] == []


def test_t1_rejects_preexisting_bare_strategy_signal_trigger_without_adopting(tmp_path):
    """A bare strategy_signal trigger row that exists with no matching
    envelope (produced here directly, since T1 itself can no longer create
    one) must be rejected — never silently adopted as if it had gone
    through record_strategy_signal."""
    db_path = tmp_path / "journal.sqlite3"
    conn = open_connection(db_path)
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES ('trg-id-trg-bare', 'trg-bare', 'strategy_signal', ?)",
            (datetime.now(UTC).isoformat(),),
        )
        conn.commit()
    finally:
        conn.close()

    store = AdmissionStore(db_path=db_path)
    with pytest.raises(StrategySignalEnvelopePrerequisiteError):
        store.t1_decision_and_initial_reservation(
            trigger_key="trg-bare",
            trigger_type="strategy_signal",
            decision_state="ADMITTED",
        )

    conn = open_connection(db_path)
    try:
        # The pre-existing bare trigger is unchanged — no adoption, and no
        # risk_decisions/evaluation-log row was ever created for it.
        assert _admission_row_counts(conn) == (1, 0, 0, 0, 0)
        envelope = conn.execute(
            "SELECT 1 FROM trigger_signal_envelopes WHERE trigger_key = 'trg-bare'"
        ).fetchone()
        assert envelope is None
    finally:
        conn.close()


def test_t1_rejects_trigger_type_disagreement_persisted_non_strategy_requested_strategy(
    tmp_path,
):
    """A trigger already persisted as a non-strategy type, but requested
    here as strategy_signal, must be rejected rather than silently
    reinterpreted."""
    db_path = tmp_path / "journal.sqlite3"
    conn = open_connection(db_path)
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
    finally:
        conn.close()

    store = AdmissionStore(db_path=db_path)
    store.t1_decision_and_initial_reservation(
        trigger_key="trg-disagree",
        trigger_type="kill_switch",
        decision_state="ADMITTED",
    )

    with pytest.raises(StrategySignalEnvelopePrerequisiteError):
        store.t1_decision_and_initial_reservation(
            trigger_key="trg-disagree",
            trigger_type="strategy_signal",
            decision_state="ADMITTED",
        )

    conn = open_connection(db_path)
    try:
        # The original kill_switch trigger and its decision are untouched.
        trigger_type = conn.execute(
            "SELECT trigger_type FROM triggers WHERE trigger_key = 'trg-disagree'"
        ).fetchone()["trigger_type"]
        assert trigger_type == "kill_switch"
        decision_count = conn.execute(
            "SELECT COUNT(*) AS c FROM risk_decisions WHERE trigger_key = 'trg-disagree'"
        ).fetchone()["c"]
        assert decision_count == 1
    finally:
        conn.close()


def test_t1_strategy_signal_guard_active_under_python_dash_o(tmp_path):
    """assert-based guards can be stripped by -O — this guard is a plain
    raise, so it must remain active regardless."""
    db_path = tmp_path / "opt_journal.sqlite3"
    script = textwrap.dedent("""
        import sys
        from pathlib import Path
        sys.path.insert(0, {src!r})
        from tradebot.core.sqlite_util import open_connection
        from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
        from tradebot.execution.admission.schema import init_schema
        from tradebot.execution.admission.store import (
            AdmissionStore,
            StrategySignalEnvelopePrerequisiteError,
        )

        db_path = Path({db_path!r})
        conn = open_connection(db_path)
        init_schema(conn)
        migrate_phase7b_schema(conn)
        conn.close()

        store = AdmissionStore(db_path=db_path)
        try:
            store.t1_decision_and_initial_reservation(
                trigger_key="trg-opt",
                trigger_type="strategy_signal",
                decision_state="ADMITTED",
            )
        except StrategySignalEnvelopePrerequisiteError:
            pass
        else:
            raise SystemExit("expected StrategySignalEnvelopePrerequisiteError")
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


# --- Independent-review remediation, 12th round, Finding 2: a successful
# real T2a -> T2b never advanced the linked contingent_protective_
# authorizations row past 'CLAIMED' -- t2b_response_ingestion's first-
# successful-ingestion branch journaled the child order/oto_children row
# and advanced entry_reservations to 'SUBMITTED', but never touched the
# CPA at all, so a real OTO chain could never reach 'CONVERTED' through
# the actual production call sequence (only the standalone public
# transition_contingent_authorization API, called directly by a test,
# ever exercised 'CONVERTED'). Every successful T2b now atomically
# activates and converts the CPA, in the same transaction as the child
# journaling/entry_reservations 'SUBMITTED' update, deriving its
# activated/converted quantity strictly from the CPA's own durably-
# recorded authorized_quantity/released_quantity (established at T1,
# long before any T2a/T2b caller runs) -- never from the T2b caller's own
# ResolvedChildEvidence.quantity, which a caller could otherwise fabricate
# freely. ---


def _cpa_row(tmp_path, contingent_authorization_id="cpa-er-trg-1"):
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        return conn.execute(
            "SELECT state, authorized_quantity, activated_quantity, released_quantity, "
            "converted_quantity FROM contingent_protective_authorizations "
            "WHERE contingent_authorization_id = ?",
            (contingent_authorization_id,),
        ).fetchone()
    finally:
        conn.close()


def _run_real_t2a_then_t2b(store: AdmissionStore, *, child_quantity: int = 100_000_000) -> None:
    _admit_decision_with_entry_reservation(store)
    store.t2a_presubmit_admission(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id=store.parent_client_order_id,
        canonical_identity=store.canonical_identity,
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100.0,
        limit_price=10.00,
        time_in_force="day",
        expected_child=store.expected_child,
    )
    store.t2b_response_ingestion(
        parent_client_order_id=store.parent_client_order_id,
        parent_broker_order_id="alpaca-parent-abc",
        parent_status="accepted",
        parent_filled_quantity=0.0,
        children=[
            ResolvedChildEvidence(
                child_client_order_id="alpaca-child-xyz",
                broker_child_order_id="alpaca-child-broker-id",
                symbol="SPY",
                side="sell",
                quantity=child_quantity,
                quantity_scale=6,
                stop_price=500,
                price_scale=2,
                order_type="stop",
                limit_price=None,
                time_in_force="day",
                status="held",
                evidence="submit_order() synchronous response, legs[0]",
            )
        ],
    )


class TestRealT2aThenT2bAdvancesCpaToConvertedClosesTwelfthRoundFinding2:
    def test_real_t2a_then_t2b_advances_cpa_to_converted(self, tmp_path):
        """The exact real production call sequence -- no direct call to
        the standalone public transition_contingent_authorization API --
        must reach CPA state CONVERTED with activated_quantity/
        converted_quantity exactly equal to authorized_quantity and
        released_quantity 0."""
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)

        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CONVERTED"
        assert cpa["authorized_quantity"] == 100_000_000
        assert cpa["activated_quantity"] == 100_000_000
        assert cpa["released_quantity"] == 0
        assert cpa["converted_quantity"] == 100_000_000

    def test_undersized_child_quantity_is_never_silently_converted(self, tmp_path):
        """13th-round independent-review remediation, Finding 2: this test
        formerly asserted the opposite of what is now required -- that a
        broker-confirmed child sized at the pre-fix EXPECTED_CHILD.
        max_quantity's old, undersized raw value (100 @ scale 6 -- 0.0001
        real shares, disagreeing with both the now-corrected EXPECTED_CHILD
        and the real CPA authorized_quantity of 100_000_000 @ scale 6 --
        100.0 real shares) still converted the CPA to CONVERTED at its
        full real quantity. That was the exact accepted repro this
        remediation closes: it must now block instead, converting
        nothing. (child_quantity=100 disagrees with the now-corrected
        store.expected_child.max_quantity itself, so this is rejected at the
        pre-existing `_spec_mismatch` (child vs expected) layer --
        TestCpaExpectedChildQuantityBindingClosesThirteenthRoundFinding2
        separately proves the deeper CPA-vs-expected_child binding with a
        child that *does* match its own, differently-wrong,
        expected_child.)"""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child(quantity=100)],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH

        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CLAIMED"
        assert cpa["converted_quantity"] == 0

    def test_replayed_t2b_verifies_and_returns_the_same_converted_state(self, tmp_path):
        """A second, identical T2b call (the real idempotent-replay path)
        must not re-mutate or double-transition the CPA -- it verifies the
        already-CONVERTED row and returns the same terminal state."""
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)
        first = _cpa_row(tmp_path)

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[
                ResolvedChildEvidence(
                    child_client_order_id="alpaca-child-xyz",
                    broker_child_order_id="alpaca-child-broker-id",
                    symbol="SPY",
                    side="sell",
                    quantity=store.expected_child.max_quantity,
                    quantity_scale=6,
                    stop_price=500,
                    price_scale=2,
                    order_type="stop",
                    limit_price=None,
                    time_in_force="day",
                    status="held",
                    evidence="submit_order() synchronous response, legs[0]",
                )
            ],
        )
        assert result.outcome == T2bIngestionOutcome.ALREADY_RESOLVED_MATCHING

        second = _cpa_row(tmp_path)
        assert second["state"] == "CONVERTED"
        second_quantities = (
            second["activated_quantity"],
            second["released_quantity"],
            second["converted_quantity"],
        )
        assert second_quantities == (
            first["activated_quantity"],
            first["released_quantity"],
            first["converted_quantity"],
        )

    def test_t2b_fails_closed_when_cpa_was_already_fully_released(self, tmp_path):
        """A CPA that reached the terminal RELEASED state before T2b's
        child evidence could ever legitimately convert it is a genuine
        conflict -- T2b must fail closed (raise, rolling back the whole
        transaction) rather than silently reviving/converting a released
        authorization."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )
        store.transition_contingent_authorization(
            "cpa-er-trg-1",
            "RELEASED",
            activated_quantity=0,
            released_quantity=100_000_000,
        )

        # 13th-round independent-review remediation, Finding 2: a fully-
        # released CPA has nothing left to activate (authorized_quantity -
        # released_quantity == 0), which now disagrees with the expected
        # child's own max_quantity (still the full, pre-release
        # 100_000_000, since the release happened after T2a) before
        # `_activate_and_convert_contingent_authorization` is ever reached
        # -- caught by the new CPA-vs-expected_child equality check, which
        # fails closed via the same soft INTEGRITY_BLOCKED_SPEC_MISMATCH
        # path as every other spec mismatch (preserving the parent's own
        # broker evidence), rather than an uncaught
        # InvalidContingentAuthorizationQuantityError propagating out of
        # the deeper state-transition guard.
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[
                ResolvedChildEvidence(
                    child_client_order_id="alpaca-child-xyz",
                    broker_child_order_id="alpaca-child-broker-id",
                    symbol="SPY",
                    side="sell",
                    quantity=store.expected_child.max_quantity,
                    quantity_scale=6,
                    stop_price=500,
                    price_scale=2,
                    order_type="stop",
                    limit_price=None,
                    time_in_force="day",
                    status="held",
                    evidence="submit_order() synchronous response, legs[0]",
                )
            ],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH

        # No child order/oto_children row was left half-journaled, and the
        # CPA is still RELEASED -- but the parent's own broker evidence
        # (unrelated to the withheld child) was preserved.
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            child = conn.execute(
                "SELECT 1 FROM orders WHERE client_order_id = 'alpaca-child-xyz'"
            ).fetchone()
            assert child is None
            parent = conn.execute(
                f"SELECT broker_order_id FROM orders "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            ).fetchone()
            assert parent["broker_order_id"] == "alpaca-parent-abc"
        finally:
            conn.close()
        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "RELEASED"


class TestCpaExpectedChildQuantityBindingClosesThirteenthRoundFinding2:
    """13th-round independent-review remediation, Finding 2: `_spec_mismatch`
    only ever bound the broker-returned child to the caller-persisted
    `oto_expected_children` row -- never to the *authorization's own*
    economically-protectable quantity
    (`contingent_protective_authorizations.authorized_quantity -
    released_quantity`, in the CPA's own `quantity_scale`). The exact
    accepted repro: an entry/CPA authorizing 100.0 real shares
    (100,000,000 @ scale 6) converts to CONVERTED while the persisted
    expected child (and the broker-confirmed, materialized local order)
    covers only 0.0001 shares (100 @ scale 6) -- a massive, silent
    under-protection. Every one of these tests re-fetches the CPA's own
    row fresh at T2b time (never assumed from T2a), so a release that
    races in between T2a and T2b is caught too."""

    def _admit_and_t2a(self, store: AdmissionStore, expected_child: ExpectedChildSpec) -> None:
        _admit_decision_with_entry_reservation(store)
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=expected_child,
        )

    def _admit_t2a_then_corrupt_expected_child(
        self, store: AdmissionStore, tmp_path, *, max_quantity: int, quantity_scale: int
    ) -> None:
        """14th-round independent-review remediation, Finding 1: T2a now
        itself binds `expected_child.max_quantity`/`quantity_scale` to the
        CPA's own protectable quantity before ever persisting
        `oto_expected_children` (`_require_expected_child_binds_to_cpa`),
        so a genuinely mismatched spec can no longer reach T2b through
        `t2a_presubmit_admission` at all. This helper instead admits a
        legitimate, T2a-accepted expected child, then directly corrupts
        the already-persisted `oto_expected_children` row via raw SQL --
        simulating data tampered with (or corrupted) strictly between a
        legitimate T2a and T2b, which is exactly the scenario `_authorization_
        quantity_mismatch`'s own independent, freshly-re-fetched-CPA check
        exists to catch regardless of what T2a already verified."""
        legitimate_expected_child = store.expected_child.model_copy(
            update={"max_quantity": 100_000_000}
        )
        self._admit_and_t2a(store, legitimate_expected_child)
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                "UPDATE oto_expected_children SET max_quantity = ?, quantity_scale = ? "
                f"WHERE parent_client_order_id = '{store.parent_client_order_id}'",
                (max_quantity, quantity_scale),
            )
            conn.commit()
        finally:
            conn.close()

    def test_legitimate_100_share_expected_and_materialized_child_converts(self, tmp_path):
        """The expected child's own max_quantity/quantity_scale genuinely
        equals the CPA's real 100.0-share protectable quantity (100,000,000
        @ scale 6, not the undersized 100 @ scale 6 from the accepted
        repro) -- T2b must resolve normally, convert the CPA, and journal
        a materialized local order for the real 100.0 shares."""
        store = phase7b_v5_admission_case(tmp_path)
        legitimate_expected_child = store.expected_child.model_copy(
            update={"max_quantity": 100_000_000}
        )
        self._admit_and_t2a(store, legitimate_expected_child)

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child(quantity=100_000_000)],
        )
        assert result.outcome == T2bIngestionOutcome.RESOLVED

        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CONVERTED"
        assert cpa["activated_quantity"] == 100_000_000
        assert cpa["converted_quantity"] == 100_000_000

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            child_order = conn.execute(
                "SELECT quantity FROM orders WHERE client_order_id = 'alpaca-child-xyz'"
            ).fetchone()
            assert child_order["quantity"] == 100.0
        finally:
            conn.close()

    def test_undersized_expected_child_blocks_conversion(self, tmp_path):
        """Exact accepted repro: the persisted expected child (and the
        broker-confirmed child that matches it) is sized at 100 @ scale 6
        -- 0.0001 real shares -- while the CPA it is meant to protect
        authorizes the full 100.0 real shares. T2a itself now rejects a
        genuinely undersized expected_child up front
        (`_require_expected_child_binds_to_cpa`); this proves T2b's own
        independent, freshly-re-fetched-CPA check also fails closed if the
        persisted row is undersized for any other reason (tampering,
        corruption) -- never converting the CPA or journaling the
        undersized child."""
        store = phase7b_v5_admission_case(tmp_path)
        self._admit_t2a_then_corrupt_expected_child(
            store, tmp_path, max_quantity=100, quantity_scale=6
        )

        with pytest.raises(T2aBindingViolationError):
            store.t2b_response_ingestion(
                parent_client_order_id=store.parent_client_order_id,
                parent_broker_order_id="alpaca-parent-abc",
                parent_status="accepted",
                parent_filled_quantity=0.0,
                children=[_resolved_child(quantity=100)],
            )

        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CLAIMED"
        assert cpa["activated_quantity"] == 0
        assert cpa["converted_quantity"] == 0

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            child = conn.execute(
                "SELECT 1 FROM orders WHERE client_order_id = 'alpaca-child-xyz'"
            ).fetchone()
            assert child is None
            reservation = conn.execute(
                "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
            ).fetchone()
            assert reservation["state"] == "CLAIMED"
        finally:
            conn.close()

    def test_oversized_expected_child_blocks_conversion(self, tmp_path):
        """The persisted expected child (200.0 real shares) exceeds the
        CPA's own 100.0-real-share authorization -- T2a itself now
        rejects a genuinely oversized expected_child up front, so this
        proves T2b's own independent check also fails closed if the
        persisted row is oversized for any other reason -- never
        converted, whichever direction the mismatch runs."""
        store = phase7b_v5_admission_case(tmp_path)
        self._admit_t2a_then_corrupt_expected_child(
            store, tmp_path, max_quantity=200_000_000, quantity_scale=6
        )

        with pytest.raises(T2aBindingViolationError):
            store.t2b_response_ingestion(
                parent_client_order_id=store.parent_client_order_id,
                parent_broker_order_id="alpaca-parent-abc",
                parent_status="accepted",
                parent_filled_quantity=0.0,
                children=[_resolved_child(quantity=200_000_000)],
            )
        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CLAIMED"

    def test_quantity_scale_spoof_with_coincidentally_equal_economic_value_blocks(self, tmp_path):
        """The persisted expected child's raw max_quantity (100) at
        quantity_scale 0 is economically 100.0 -- numerically equal to the
        CPA's real 100.0-share protectable quantity -- but the CPA's own
        quantity_scale is 6, not 0. T2a itself now rejects this scale
        spoof up front; this proves T2b's own independent check also
        fails closed if the persisted row carries this same spoof for any
        other reason. Scale metadata identity is required wherever the
        contract demands it; a same-economic-value spoof through a
        different scale must never be silently accepted."""
        store = phase7b_v5_admission_case(tmp_path)
        self._admit_t2a_then_corrupt_expected_child(
            store, tmp_path, max_quantity=100, quantity_scale=0
        )

        with pytest.raises(T2aBindingViolationError):
            store.t2b_response_ingestion(
                parent_client_order_id=store.parent_client_order_id,
                parent_broker_order_id="alpaca-parent-abc",
                parent_status="accepted",
                parent_filled_quantity=0.0,
                children=[_resolved_child(quantity=100, quantity_scale=0)],
            )
        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CLAIMED"

    def test_partial_release_between_t2a_and_t2b_blocks_stale_expected_child(self, tmp_path):
        """T2a persists an expected child that genuinely matched the CPA's
        full 100.0-share authorization at the time -- but a legitimate
        partial release then reduces the CPA's protectable quantity to
        50.0 shares *before* T2b ever runs. The now-stale expected child
        must never convert the CPA at its old, larger quantity -- T2b
        re-checks the CPA's own row fresh, not whatever was true at T2a
        time."""
        store = phase7b_v5_admission_case(tmp_path)
        expected_child_at_full_authorization = store.expected_child.model_copy(
            update={"max_quantity": 100_000_000}
        )
        self._admit_and_t2a(store, expected_child_at_full_authorization)
        store.transition_contingent_authorization(
            "cpa-er-trg-1",
            "PARTIALLY_ACTIVE",
            activated_quantity=10_000_000,
            released_quantity=40_000_000,
        )

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child(quantity=100_000_000)],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH

        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "PARTIALLY_ACTIVE"
        assert cpa["released_quantity"] == 40_000_000
        assert cpa["converted_quantity"] == 0


class TestT2aBindingViolationClosesFourteenthRoundFinding1:
    """14th-round independent-review remediation, Finding 1 (CRITICAL):
    t2a_presubmit_admission previously read only the reservation's own
    state/claimed_client_order_id and the caller's claimed contingent_
    authorization_id, then inserted the caller's raw strategy_id/symbol/
    quantity/limit_price/time_in_force/canonical_identity and the
    caller's raw expected_child, with nothing proving any of it belonged
    to the reservation being claimed. The exact accepted repro: two real
    reservations er-trg-1 (er1) and er-trg-2 (er2), each 100 shares with
    their own contingent_protective_authorizations row created atomically
    by T1 (cpa-er-trg-1 / cpa-er-trg-2); a T2a call claims er-trg-1 while
    naming cpa-er-trg-2 (a real, PENDING_ENTRY authorization -- just not
    er-trg-1's own) with an oversized parent quantity (1000 vs the
    reservation's real 100) -- previously this succeeded outright, CLAIMED
    er-trg-1 and cpa-er-trg-2 together, and left cpa-er-trg-1 (er-trg-1's
    own real authorization) stranded at PENDING_ENTRY forever."""

    def _valid_kwargs(self, store: Phase7BV5AdmissionCase) -> dict:
        return dict(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )

    def test_valid_exact_t1_then_t2a_then_t2b_resolves(self, tmp_path):
        """Positive control: the exact real call sequence, with every
        value genuinely bound to the reservation/CPA it claims, must
        still resolve normally -- this remediation must never turn into a
        blanket rejection."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        store.t2a_presubmit_admission(**self._valid_kwargs(store))
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.RESOLVED

    def test_replay_with_identical_valid_values_is_still_idempotent(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        first = store.t2a_presubmit_admission(**self._valid_kwargs(store))
        second = store.t2a_presubmit_admission(**self._valid_kwargs(store))
        assert first == second

    def test_cross_reservation_cpa_blocks_and_rolls_back_with_no_partial_mutation(self, tmp_path):
        """The exact accepted repro: claim er-trg-1 while naming
        cpa-er-trg-2 (er-trg-2's own real, PENDING_ENTRY authorization).
        Must raise before any mutation, and er-trg-2's own CPA must never
        be touched -- the accepted repro's "cpa-er-trg-2 becomes CONVERTED
        for parent1" must be structurally impossible."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        _admit_decision_with_entry_reservation(store, trigger_key="trg-2")
        kwargs = self._valid_kwargs(store)
        kwargs["contingent_authorization_id"] = "cpa-er-trg-2"
        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**kwargs)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"] == 2
            er1 = conn.execute(
                "SELECT state, claimed_client_order_id FROM entry_reservations "
                "WHERE entry_reservation_id = 'er-trg-1'"
            ).fetchone()
            assert er1["state"] == "CLAIMED"
            assert er1["claimed_client_order_id"] == store.parent_client_order_id
            er2 = conn.execute(
                "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-2'"
            ).fetchone()
            assert er2["state"] == "CLAIMED"
            cpa1 = conn.execute(
                "SELECT state, parent_client_order_id FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert cpa1["state"] == "CLAIMED"
            assert cpa1["parent_client_order_id"] == store.parent_client_order_id
            cpa2 = conn.execute(
                "SELECT state, parent_client_order_id FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-2'"
            ).fetchone()
            second = store.identity("trg-2")
            assert cpa2["state"] == "CLAIMED"  # never CONVERTED for parent1
            assert cpa2["parent_client_order_id"] == second.parent_client_order_id
        finally:
            conn.close()

    def test_missing_cpa_row_raises(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute(
                "DELETE FROM contingent_protective_authorizations "
                "WHERE entry_reservation_id = 'er-trg-1'"
            )
            conn.commit()
        finally:
            conn.close()
        with pytest.raises(AdmissionRowMissingError):
            store.t2a_presubmit_admission(**self._valid_kwargs(store))

    @pytest.mark.parametrize(
        "override",
        [
            {"strategy_id": "different_strategy"},
            {"symbol": "QQQ"},
            {"quantity": 1000.0},  # oversized
            {"quantity": 50.0},  # undersized
            {"limit_price": 999.0},  # exceeds the reservation's max_limit_price ceiling
            {"time_in_force": "gtc"},
            {"canonical_identity": "different_strategy|SPY|buy|2026-07-19T13:45:00+00:00"},
            {"canonical_identity": "spy_mean_reversion|QQQ|buy|2026-07-19T13:45:00+00:00"},
            {"canonical_identity": "spy_mean_reversion|SPY|sell|2026-07-19T13:45:00+00:00"},
        ],
        ids=[
            "wrong_strategy_id",
            "wrong_symbol",
            "oversized_quantity",
            "undersized_quantity",
            "limit_price_exceeds_ceiling",
            "wrong_time_in_force",
            "canonical_identity_wrong_strategy",
            "canonical_identity_wrong_symbol",
            "canonical_identity_wrong_side",
        ],
    )
    def test_parent_order_term_mismatch_blocks(self, tmp_path, override):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        kwargs = self._valid_kwargs(store)
        kwargs.update(override)
        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**kwargs)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"] == 1
            reservation = conn.execute(
                "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
            ).fetchone()
            assert reservation["state"] == "CLAIMED"
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "child_override",
        [
            {"symbol": "QQQ"},
            {"quantity_scale": 0},
            {"max_quantity": 1},
            {"order_type": "stop_limit"},
            {"time_in_force": "gtc"},
        ],
        ids=[
            "wrong_symbol",
            "wrong_quantity_scale",
            "wrong_max_quantity",
            "wrong_order_type",
            "wrong_time_in_force",
        ],
    )
    def test_expected_child_binding_mismatch_blocks_before_broker_submission(
        self, tmp_path, child_override
    ):
        """`expected_child`'s own economics are bound to the CPA before
        T2a ever persists `oto_expected_children` -- catching a mismatch
        here, before the parent is even journaled, rather than only at
        T2b (after a broker RPC would already have been attempted in the
        real OtoSubmitter orchestration)."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        kwargs = self._valid_kwargs(store)
        kwargs["expected_child"] = store.expected_child.model_copy(update=child_override)
        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**kwargs)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"] == 1
            assert (
                conn.execute("SELECT COUNT(*) AS c FROM oto_expected_children").fetchone()["c"] == 0
            )
        finally:
            conn.close()


class TestT2aReplayRevalidationClosesFifteenthRoundFinding1:
    """15th-round independent-review remediation, Finding 1 (CRITICAL):
    t2a_presubmit_admission's replay branch previously returned the
    already-persisted expected_child_spec_id immediately, before any of
    the reservation/CPA/parent-order-terms/expected-child validators ever
    ran. The exact accepted repro: a durable T2a anchor for a genuine
    100-share entry (crash before the broker RPC), retried with a
    caller-asserted quantity of 1000 for the same parent_client_order_id
    -- T2a silently returned the OLD (100-share) expected_child_spec_id
    while OtoSubmitter.submit went on to call the broker port with the
    NEW (1000-share) quantity it computes independently from its own raw
    caller arguments. Every retry argument -- the persisted parent
    orders row's own fields and the persisted oto_expected_children
    row's own fields -- is now checked against the exact persisted truth
    from the first successful T2a before this method ever returns."""

    def _valid_kwargs(self, store: Phase7BV5AdmissionCase) -> dict:
        return dict(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )

    def test_exact_retry_after_durable_anchor_returns_deterministic_result(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        first = store.t2a_presubmit_admission(**self._valid_kwargs(store))
        second = store.t2a_presubmit_admission(**self._valid_kwargs(store))
        assert first == second

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"] == 1
            assert (
                conn.execute("SELECT COUNT(*) AS c FROM oto_expected_children").fetchone()["c"] == 1
            )
        finally:
            conn.close()

    def test_conflicting_quantity_retry_raises_before_any_mutation(self, tmp_path):
        """The exact accepted repro: a durable T2a anchor for 100 shares,
        retried with a caller-asserted quantity of 1000 for the same
        parent_client_order_id."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        store.t2a_presubmit_admission(**self._valid_kwargs(store))

        kwargs = self._valid_kwargs(store)
        kwargs["quantity"] = 1000.0
        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**kwargs)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"] == 1
            order = conn.execute(
                f"SELECT quantity FROM orders "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            ).fetchone()
            assert order["quantity"] == 100.0  # never overwritten by the conflicting retry
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "override",
        [
            {"strategy_id": "different_strategy"},
            {"symbol": "QQQ"},
            {"quantity": 1000.0},
            {"limit_price": 9.00},
            {"time_in_force": "gtc"},
            {"canonical_identity": "spy_mean_reversion|SPY|sell|2026-07-19T13:45:00+00:00"},
        ],
        ids=[
            "wrong_strategy_id",
            "wrong_symbol",
            "conflicting_quantity",
            "conflicting_limit_price",
            "wrong_time_in_force",
            "wrong_canonical_identity",
        ],
    )
    def test_conflicting_parent_order_term_retry_blocks(self, tmp_path, override):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        store.t2a_presubmit_admission(**self._valid_kwargs(store))
        kwargs = self._valid_kwargs(store)
        kwargs.update(override)
        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**kwargs)

    @pytest.mark.parametrize(
        "child_override",
        [
            {"symbol": "QQQ"},
            {"max_quantity": 1},
            {"quantity_scale": 0},
            {"stop_price": 1},
            {"price_scale": 4},
            {"time_in_force": "gtc"},
            {"parent_client_order_id": "tb-parent-DIFFERENT"},
        ],
        ids=[
            "wrong_symbol",
            "wrong_max_quantity",
            "wrong_quantity_scale",
            "wrong_stop_price",
            "wrong_price_scale",
            "wrong_time_in_force",
            "wrong_parent_client_order_id",
        ],
    )
    def test_conflicting_expected_child_retry_blocks(self, tmp_path, child_override):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        store.t2a_presubmit_admission(**self._valid_kwargs(store))
        kwargs = self._valid_kwargs(store)
        kwargs["expected_child"] = store.expected_child.model_copy(update=child_override)
        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**kwargs)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert (
                conn.execute("SELECT COUNT(*) AS c FROM oto_expected_children").fetchone()["c"] == 1
            )
        finally:
            conn.close()

    def test_conflicting_reservation_swap_on_replay_blocks(self, tmp_path):
        """A replay that swaps in a DIFFERENT (but itself real and validly
        owned) entry_reservation/CPA pair for the SAME already-admitted
        parent_client_order_id must still be caught -- proving the
        replay path's own check on the persisted oto_expected_children
        row's contingent_authorization_id, not merely the earlier
        reservation-ownership check (which this repro's own new
        entry_reservation_id/contingent_authorization_id pair passes on
        its own terms, since er-trg-2/cpa-er-trg-2 are themselves a
        real, mutually-consistent pair)."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        _admit_decision_with_entry_reservation(store, trigger_key="trg-2")
        store.t2a_presubmit_admission(**self._valid_kwargs(store))

        kwargs = self._valid_kwargs(store)
        kwargs["entry_reservation_id"] = "er-trg-2"
        kwargs["contingent_authorization_id"] = "cpa-er-trg-2"
        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**kwargs)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            cpa2 = conn.execute(
                "SELECT state, parent_client_order_id FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-2'"
            ).fetchone()
            second = store.identity("trg-2")
            assert cpa2["state"] == "CLAIMED"
            assert cpa2["parent_client_order_id"] == second.parent_client_order_id
        finally:
            conn.close()


class TestT2aEconomicValidationClosesFifteenthRoundFinding3:
    """15th-round independent-review remediation, Finding 3:
    `_require_parent_order_terms_agree` only ever checked limit_price
    against the reservation's own ceiling with a bare `>` comparison --
    `nan > x` and `inf > x` are both False in Python, so a NaN or +inf
    limit_price silently passed, and a negative/zero limit_price was
    never rejected at all. `_require_expected_child_binds_to_cpa` never
    checked expected_child.parent_client_order_id/side/stop_price/
    price_scale at all."""

    def _valid_kwargs(self, store: Phase7BV5AdmissionCase) -> dict:
        return dict(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )

    @pytest.mark.parametrize(
        "limit_price",
        [float("nan"), float("inf"), float("-inf"), -10.0, 0.0],
        ids=["nan", "inf", "neg_inf", "negative", "zero"],
    )
    def test_hostile_limit_price_rejected(self, tmp_path, limit_price):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        kwargs = self._valid_kwargs(store)
        kwargs["limit_price"] = limit_price
        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**kwargs)
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"] == 1
        finally:
            conn.close()

    def test_bool_limit_price_rejected(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        kwargs = self._valid_kwargs(store)
        kwargs["limit_price"] = True
        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**kwargs)

    def test_legitimate_limit_price_at_ceiling_still_admits(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        kwargs = self._valid_kwargs(store)
        kwargs["limit_price"] = 10.00  # exactly the production claim's persisted ceiling
        store.t2a_presubmit_admission(**kwargs)  # must not raise

    @pytest.mark.parametrize(
        "child_override",
        [
            {"parent_client_order_id": "tb-parent-WRONG"},
            {"side": "buy"},
            # 16th-round independent-review remediation, Finding 2: the
            # stop/limit relationship is bound to the ACTUAL parent
            # entry limit_price (10.00 @ scale 2 -- this class's own
            # _valid_kwargs default). 1000 (equal) and 1001 (exceeds)
            # are both invalid relative to the real $10.00 entry.
            {"stop_price": 1000},  # equals the actual parent limit_price, not strictly below
            {"stop_price": 1001},  # exceeds the actual parent limit_price
            {"price_scale": 4},
            {"stop_price": 0},  # nonpositive
        ],
        ids=[
            "wrong_parent_client_order_id",
            "wrong_side",
            "stop_at_parent_limit_price",
            "stop_exceeds_parent_limit_price",
            "wrong_price_scale",
            "nonpositive_stop_price",
        ],
    )
    def test_hostile_expected_child_economics_rejected(self, tmp_path, child_override):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        kwargs = self._valid_kwargs(store)
        kwargs["expected_child"] = store.expected_child.model_copy(update=child_override)
        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**kwargs)
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"] == 1
            assert (
                conn.execute("SELECT COUNT(*) AS c FROM oto_expected_children").fetchone()["c"] == 0
            )
        finally:
            conn.close()


class TestT2bFullChainDefenseInDepthClosesFifteenthRoundFinding2:
    """15th-round independent-review remediation, Finding 2: T2b's own
    pre-existing checks (`_spec_mismatch`/`_authorization_quantity_
    mismatch`) only ever bind the broker-confirmed child to the
    persisted `oto_expected_children` row and that row to the CPA's own
    protectable quantity -- neither re-proves the persisted parent
    `orders` row, `entry_reservations` row, or CPA row are still
    internally consistent with each other. Exact accepted repro: a
    legitimate 100-share T2a, then the persisted parent `orders.quantity`
    mutated directly to 1000 (tampering or corruption) strictly between
    T2a and T2b -- T2b previously still RESOLVED and converted the CPA at
    100 while the parent order it nominally protects reads 1000."""

    def _admit_and_t2a(self, store: AdmissionStore) -> None:
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )

    def test_parent_quantity_tampered_between_t2a_and_t2b_blocks(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        self._admit_and_t2a(store)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                f"UPDATE orders SET quantity = 1000.0 "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            )
            conn.commit()
        finally:
            conn.close()

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH

        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CLAIMED"
        assert cpa["converted_quantity"] == 0
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            child = conn.execute(
                "SELECT 1 FROM orders WHERE client_order_id = 'alpaca-child-xyz'"
            ).fetchone()
            assert child is None
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "column,value",
        [
            ("strategy_id", "different_strategy"),
            ("symbol", "QQQ"),
            ("limit_price", 999.0),
            ("time_in_force", "gtc"),
            ("canonical_identity", "spy_mean_reversion|SPY|sell|2026-07-19T13:45:00+00:00"),
        ],
        ids=[
            "strategy_id",
            "symbol",
            "limit_price_exceeds_ceiling",
            "time_in_force",
            "canonical_identity",
        ],
    )
    def test_parent_order_field_tampered_between_t2a_and_t2b_blocks(self, tmp_path, column, value):
        store = phase7b_v5_admission_case(tmp_path)
        self._admit_and_t2a(store)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            # Deliberately bypass the database's earlier immutability guard
            # to exercise T2b's independent defense against stored corruption.
            conn.execute("DROP TRIGGER trg_order_identity_fields_immutable")
            conn.execute(
                f"UPDATE orders SET {column} = ? "
                f"WHERE client_order_id = '{store.parent_client_order_id}'",
                (value,),
            )
            conn.commit()
        finally:
            conn.close()

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH
        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CLAIMED"

    def test_cpa_ownership_of_parent_tampered_between_t2a_and_t2b_blocks(self, tmp_path):
        """The CPA's own parent_client_order_id link is corrupted to
        point elsewhere -- the chain check must catch this even though
        `_spec_mismatch`/`_authorization_quantity_mismatch` never look at
        this column at all."""
        store = phase7b_v5_admission_case(tmp_path)
        self._admit_and_t2a(store)
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            # contingent_protective_authorizations.parent_client_order_id
            # is FOREIGN KEY-constrained against orders(client_order_id)
            # -- an unrelated real order row is inserted first so the
            # tamper itself is schema-legal, isolating this test to the
            # ownership-link corruption alone.
            conn.execute(
                "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
                "side, quantity, order_type, time_in_force, status, created_at) VALUES "
                "('tb-parent-OTHER', 'other|SPY|buy|2026-07-19T13:45:00+00:00', "
                "'spy_mean_reversion', 'SPY', 'buy', 10.0, 'limit', 'day', 'pending_submit', "
                "'2026-07-19T13:45:00+00:00')"
            )
            conn.execute(
                "UPDATE contingent_protective_authorizations SET parent_client_order_id = "
                "'tb-parent-OTHER' WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            )
            conn.commit()
        finally:
            conn.close()

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH

    def test_legitimate_untampered_chain_still_resolves(self, tmp_path):
        """Positive control: an unmutated, genuinely consistent chain
        must still resolve normally -- this remediation must never turn
        into a blanket rejection."""
        store = phase7b_v5_admission_case(tmp_path)
        self._admit_and_t2a(store)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.RESOLVED


class TestT2aCpaParentBindingRevalidatedClosesSixteenthRoundFinding1:
    """16th-round independent-review remediation, Finding 1 (CRITICAL):
    t2a_presubmit_admission's replay branch (and the unconditional
    `_require_cpa_matches_reservation` call it shares with the fresh-
    admission branch, 14th/15th round) never checked contingent_
    protective_authorizations.parent_client_order_id against the
    actual parent_client_order_id being (re)claimed. The exact
    accepted repro: a durable T2a anchor for a genuine entry, then the
    persisted CPA row's own parent_client_order_id corrupted to NULL
    (or to some other real order), then an exact retry of the original
    request -- every other replay field still matched, so T2a
    previously returned the deterministic stored expected_child_
    spec_id, letting OtoSubmitter.submit proceed to its one broker RPC
    before only T2b's own `_full_chain_mismatch` caught the
    corruption, after the broker had already been called. Fixed with a
    new shared `_require_cpa_bound_to_parent`, run unconditionally in
    t2a_presubmit_admission (expecting None on the fresh path, the
    exact parent_client_order_id on the replay path) and reused by
    `_full_chain_mismatch` in place of its own previously-inline
    equivalent check."""

    def _valid_kwargs(self, store: Phase7BV5AdmissionCase) -> dict:
        return dict(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )

    def _set_cpa_parent_client_order_id(self, tmp_path, value) -> None:
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                "UPDATE contingent_protective_authorizations SET parent_client_order_id = ? "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'",
                (value,),
            )
            conn.commit()
        finally:
            conn.close()

    def test_replay_with_cpa_parent_binding_nulled_blocks_before_any_mutation(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        store.t2a_presubmit_admission(**self._valid_kwargs(store))
        self._set_cpa_parent_client_order_id(tmp_path, None)

        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**self._valid_kwargs(store))

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"] == 1
            order = conn.execute(
                f"SELECT quantity FROM orders "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            ).fetchone()
            assert order["quantity"] == 100.0  # never re-mutated by the blocked retry
            cpa = conn.execute(
                "SELECT parent_client_order_id FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert cpa["parent_client_order_id"] is None  # the corruption is never silently healed
        finally:
            conn.close()

    def test_replay_with_cpa_bound_to_a_different_parent_blocks(self, tmp_path):
        """A CPA corrupted to point at some other real order (rather
        than NULL) is caught the same way."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        store.t2a_presubmit_admission(**self._valid_kwargs(store))

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            # contingent_protective_authorizations.parent_client_order_id
            # is FOREIGN KEY-constrained against orders(client_order_id)
            # -- an unrelated real order row is inserted first so the
            # tamper itself is schema-legal.
            conn.execute(
                "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
                "side, quantity, order_type, time_in_force, status, created_at) VALUES "
                "('tb-parent-OTHER', 'other|SPY|buy|2026-07-19T13:45:00+00:00', "
                "'spy_mean_reversion', 'SPY', 'buy', 10.0, 'limit', 'day', 'pending_submit', "
                "'2026-07-19T13:45:00+00:00')"
            )
            conn.commit()
        finally:
            conn.close()
        self._set_cpa_parent_client_order_id(tmp_path, "tb-parent-OTHER")

        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**self._valid_kwargs(store))

    def test_legitimate_replay_with_unmutated_binding_still_succeeds(self, tmp_path):
        """Positive control: an unmutated, genuinely consistent chain
        must still replay normally -- this remediation must never turn
        into a blanket rejection."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        first = store.t2a_presubmit_admission(**self._valid_kwargs(store))
        second = store.t2a_presubmit_admission(**self._valid_kwargs(store))
        assert first == second


class TestT2aStopPriceBoundToActualParentLimitClosesSixteenthRoundFinding2:
    """16th-round independent-review remediation, Finding 2 (IMPORTANT):
    `_require_expected_child_binds_to_cpa`'s stop-price economic-
    sanity check (15th round, Finding 3) compared the protective stop
    against the entry_reservation's own max_limit_price ceiling -- an
    upper AUTHORITY over what the parent's own limit_price is ever
    allowed to be, never a proxy for what it actually IS. The exact
    accepted repro: a BUY parent admitted with a real limit_price of
    $10.00 (a reservation authorizing up to $250.00) together with a
    protective SELL stop of $200.00 -- below the $250.00 ceiling, but
    far above the $10.00 the parent could actually pay to enter,
    making the "protective" stop economically backwards; RESOLVED and
    CONVERTED regardless. Fixed by comparing the stop against the
    ACTUAL parent entry limit_price (the caller's own validated
    argument at T2a, the persisted `orders` row's own value at T2b's
    `_full_chain_mismatch`), with the reservation ceiling remaining
    authority only over the parent's own limit_price, never over this
    stop/limit relationship."""

    def _valid_kwargs(self, store: Phase7BV5AdmissionCase, **overrides) -> dict:
        kwargs = dict(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )
        kwargs.update(overrides)
        return kwargs

    def test_exact_repro_stop_below_reservation_ceiling_but_above_actual_limit_blocks(
        self, tmp_path
    ):
        store = phase7b_v5_admission_case(tmp_path)
        store.admit("trg-1", max_limit_price=25000)
        kwargs = self._valid_kwargs(
            store,
            expected_child=store.expected_child.model_copy(update={"stop_price": 20000}),  # $200.00
        )

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            # Test-only seam: the current Phase 7B claimer initially persists
            # the authority ceiling as the parent limit. Preserve the original
            # AdmissionStore regression by decoupling only this disposable
            # claimed parent's actual price after the real intake/T1/claim.
            # No schema guard is disabled: the reservation remains authorized
            # to $250 while the persisted and caller-asserted actual is $10.
            conn.execute(
                "UPDATE orders SET limit_price = ? WHERE client_order_id = ?",
                (10.00, store.parent_client_order_id),
            )
            conn.commit()
            assert (
                conn.execute(
                    "SELECT max_limit_price FROM entry_reservations "
                    "WHERE entry_reservation_id = ?",
                    (store.entry_reservation_id,),
                ).fetchone()["max_limit_price"]
                == 25000
            )
            assert (
                conn.execute(
                    "SELECT limit_price FROM orders WHERE client_order_id = ?",
                    (store.parent_client_order_id,),
                ).fetchone()["limit_price"]
                == 10.00
            )
        finally:
            conn.close()

        with pytest.raises(T2aBindingViolationError, match="actual parent entry limit_price 10.0"):
            store.t2a_presubmit_admission(**kwargs)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"] == 1
            assert (
                conn.execute("SELECT COUNT(*) AS c FROM oto_expected_children").fetchone()["c"] == 0
            )
        finally:
            conn.close()

    def test_stop_strictly_below_actual_limit_price_admits(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        # EXPECTED_CHILD: $5.00 stop, $10.00 limit
        store.t2a_presubmit_admission(**self._valid_kwargs(store))

    def test_stop_exactly_at_actual_limit_price_blocks(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        kwargs = self._valid_kwargs(
            store,
            expected_child=store.expected_child.model_copy(
                update={"stop_price": 1000}
            ),  # $10.00, equal
        )
        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**kwargs)

    def test_parent_limit_price_mutated_between_t2a_and_t2b_defends_stop_relationship(
        self, tmp_path
    ):
        """T2b's own `_full_chain_mismatch` reuses the same validator,
        fed the PERSISTED parent `orders` row's own limit_price, not
        the CPA's authority -- a legitimate $10.00-limit/$5.00-stop
        T2a, then the persisted parent limit_price tampered down to
        $3.00 (below the stop), must block at T2b."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        store.t2a_presubmit_admission(**self._valid_kwargs(store))

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                f"UPDATE orders SET limit_price = 3.00 "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            )
            conn.commit()
        finally:
            conn.close()

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH

        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CLAIMED"
        assert cpa["converted_quantity"] == 0

    def test_legitimate_untampered_chain_still_resolves_at_t2b(self, tmp_path):
        """Positive control: T2b's new stop/actual-limit re-derivation
        must not turn a genuinely legitimate chain into a rejection."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, trigger_key="trg-1")
        store.t2a_presubmit_admission(**self._valid_kwargs(store))
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.RESOLVED


class TestT2bAlreadyResolvedReplayRevalidatesParentEvidenceClosesSixteenthRoundFinding3:
    """16th-round independent-review remediation, Finding 3: t2b_
    response_ingestion's already-resolved fast path (the replayed
    child's identity exactly matches the persisted `oto_children` row)
    returned ALREADY_RESOLVED_MATCHING without ever re-checking the
    replay's own parent_broker_order_id/parent_status/parent_
    filled_quantity against what the ORIGINAL resolution actually
    persisted on the parent `orders` row. The exact accepted repro:
    after a valid T2b resolution, an exact child replay but
    parent_broker_order_id='DIFFERENT'/parent_status='filled'/
    parent_filled_quantity=99.0 previously still returned
    already_resolved_matching, silently discarding disagreeing parent
    broker evidence. Fixed by reloading the persisted parent `orders`
    row's own broker_order_id/status/filled_quantity and requiring an
    exact match before returning the deterministic replay result --
    any disagreement returns the new MANUAL_RESOLUTION_REQUIRED_
    CONFLICTING_PARENT_EVIDENCE outcome with zero writes, preserving
    the already-resolved state exactly as it was."""

    def test_exact_replay_with_unchanged_parent_evidence_is_a_safe_no_op(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[
                ResolvedChildEvidence(
                    child_client_order_id="alpaca-child-xyz",
                    broker_child_order_id="alpaca-child-broker-id",
                    symbol="SPY",
                    side="sell",
                    quantity=store.expected_child.max_quantity,
                    quantity_scale=6,
                    stop_price=500,
                    price_scale=2,
                    order_type="stop",
                    limit_price=None,
                    time_in_force="day",
                    status="held",
                    evidence="submit_order() synchronous response, legs[0]",
                )
            ],
        )
        assert result.outcome == T2bIngestionOutcome.ALREADY_RESOLVED_MATCHING

    @pytest.mark.parametrize(
        ("override", "expected_outcome"),
        [
            (
                {"parent_broker_order_id": "DIFFERENT"},
                T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_PARENT_EVIDENCE,
            ),
            (
                {"parent_status": "filled"},
                T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_PARENT_EVIDENCE,
            ),
            (
                {"parent_filled_quantity": 99.0},
                T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_PARENT_EVIDENCE,
            ),
        ],
        ids=["broker_order_id", "status", "filled_quantity"],
    )
    def test_replay_with_changed_parent_evidence_blocks_with_zero_writes(
        self, tmp_path, override, expected_outcome
    ):
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)
        cpa_before = _cpa_row(tmp_path)
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            order_before = tuple(
                conn.execute(
                    "SELECT status, broker_order_id, filled_quantity FROM orders "
                    f"WHERE client_order_id = '{store.parent_client_order_id}'"
                ).fetchone()
            )
        finally:
            conn.close()

        kwargs = dict(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[
                ResolvedChildEvidence(
                    child_client_order_id="alpaca-child-xyz",
                    broker_child_order_id="alpaca-child-broker-id",
                    symbol="SPY",
                    side="sell",
                    quantity=store.expected_child.max_quantity,
                    quantity_scale=6,
                    stop_price=500,
                    price_scale=2,
                    order_type="stop",
                    limit_price=None,
                    time_in_force="day",
                    status="held",
                    evidence="submit_order() synchronous response, legs[0]",
                )
            ],
        )
        kwargs.update(override)

        result = store.t2b_response_ingestion(**kwargs)
        assert result.outcome == expected_outcome

        cpa_after = _cpa_row(tmp_path)
        assert cpa_after["state"] == cpa_before["state"] == "CONVERTED"
        assert cpa_after["converted_quantity"] == cpa_before["converted_quantity"]

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            order_after = tuple(
                conn.execute(
                    "SELECT status, broker_order_id, filled_quantity FROM orders "
                    f"WHERE client_order_id = '{store.parent_client_order_id}'"
                ).fetchone()
            )
        finally:
            conn.close()
        assert order_after == order_before  # zero writes on the blocked replay


# --- 17th-round independent-review remediation ---


def _mutate_cpa(tmp_path, contingent_authorization_id="cpa-er-trg-1", **columns) -> None:
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        set_clause = ", ".join(f"{col} = ?" for col in columns)
        conn.execute(
            f"UPDATE contingent_protective_authorizations SET {set_clause} "
            "WHERE contingent_authorization_id = ?",
            (*columns.values(), contingent_authorization_id),
        )
        conn.commit()
    finally:
        conn.close()


def _mutate_child_order(tmp_path, client_order_id="alpaca-child-xyz", **columns) -> None:
    """18th-round independent-review remediation, Finding 5: directly
    tampers with the persisted child `orders` row's own columns —
    simulating storage corruption or an out-of-band write, never going
    through this module's own AdmissionStore API."""
    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        # Deliberately bypass the database's earlier immutability guard so
        # replay validation sees schema-unreachable stored corruption.
        conn.execute("DROP TRIGGER trg_order_identity_fields_immutable")
        set_clause = ", ".join(f"{col} = ?" for col in columns)
        conn.execute(
            f"UPDATE orders SET {set_clause} WHERE client_order_id = ?",
            (*columns.values(), client_order_id),
        )
        conn.commit()
    finally:
        conn.close()


class TestT2aCpaLifecycleRevalidatedClosesSeventeenthRoundFinding1:
    """17th-round independent-review remediation, Finding 1 (CRITICAL): a
    CPA's own persisted state/activated_quantity/released_quantity/
    converted_quantity were never proven by T2a (fresh or replay) before
    letting admission proceed to OtoSubmitter.submit's one broker RPC —
    _require_cpa_matches_reservation proves the CPA's protective *basis*
    (strategy_id/symbol/quantity_scale/authorized_quantity/
    position_episode_id), never its own lifecycle shape. The exact
    accepted repro: a valid durable T2a anchor (CPA CLAIMED, all
    quantities 0), then only contingent_protective_authorizations.state
    mutated directly to TERMINAL (schema-valid, no other column
    touched) — an exact retry previously passed T2a's replay path
    entirely unchecked, reached the broker, and only failed afterward
    inside T2b's own _activate_and_convert_contingent_authorization call."""

    def _durable_anchor(self, store: AdmissionStore) -> None:
        _admit_decision_with_entry_reservation(store)
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )

    def _replay_kwargs(self, store: Phase7BV5AdmissionCase) -> dict:
        return dict(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )

    @pytest.mark.parametrize(
        "state",
        ["PENDING_ENTRY", "PARTIALLY_ACTIVE", "FULLY_ACTIVE", "CONVERTED", "RELEASED", "TERMINAL"],
    )
    def test_replay_with_cpa_state_corrupted_away_from_claimed_blocks(self, tmp_path, state):
        store = phase7b_v5_admission_case(tmp_path)
        self._durable_anchor(store)
        _mutate_cpa(tmp_path, state=state)

        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**self._replay_kwargs(store))

        order = None
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            order = conn.execute(
                f"SELECT quantity FROM orders "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            ).fetchone()
        finally:
            conn.close()
        assert order["quantity"] == 100.0  # never re-mutated by the blocked retry
        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == state  # the corruption is never silently healed

    @pytest.mark.parametrize(
        "quantities",
        [
            {"activated_quantity": 50_000_000},
            {"released_quantity": 50_000_000},
            {"activated_quantity": 50_000_000, "converted_quantity": 50_000_000},
        ],
        ids=["activated", "released", "converted"],
    )
    def test_replay_with_claimed_cpa_but_nonzero_quantities_blocks(self, tmp_path, quantities):
        """CLAIMED means freshly claimed, nothing yet activated — a CPA
        whose state column still reads CLAIMED but whose quantity columns
        have been corrupted to nonzero (schema-valid; CLAIMED never took
        a quantity-lifecycle argument through this module's own state-
        machine API, so this can only be direct row tampering) is exactly
        as impossible a pre-submit shape as a wrong state, and must be
        rejected the same way."""
        store = phase7b_v5_admission_case(tmp_path)
        self._durable_anchor(store)
        _mutate_cpa(tmp_path, **quantities)

        with pytest.raises(T2aBindingViolationError):
            store.t2a_presubmit_admission(**self._replay_kwargs(store))

    def test_fresh_claim_with_cpa_state_corrupted_to_claimed_blocks(self, tmp_path):
        """A brand-new reservation (never claimed) must have its own CPA
        still at PENDING_ENTRY — a CPA whose state was corrupted to
        CLAIMED before T2a ever ran (simulating storage corruption) is
        never a legitimate "someone already claimed it" shape, since the
        reservation itself is still RESERVED, not CLAIMED."""
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store, claim=False)
        _mutate_cpa(tmp_path, state="CLAIMED")

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            with pytest.raises(ContingentAuthorizationConflictError):
                Phase7BEntryReservationStore(conn).admit_entry_reservation(
                    store.entry_reservation_id
                )
        finally:
            conn.close()

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            order_count = conn.execute(
                f"SELECT COUNT(*) AS c FROM orders "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            ).fetchone()["c"]
        finally:
            conn.close()
        assert order_count == 0  # the parent order was never journaled

    def test_positive_control_untampered_replay_still_succeeds(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        self._durable_anchor(store)
        expected_id = store.t2a_presubmit_admission(**self._replay_kwargs(store))
        assert expected_id == build_expected_child_spec_id(
            store.parent_client_order_id, "stop_child"
        )

    def test_positive_control_untampered_fresh_claim_still_succeeds(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admit_decision_with_entry_reservation(store)
        expected_id = store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id=store.parent_client_order_id,
            canonical_identity=store.canonical_identity,
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=store.expected_child,
        )
        assert expected_id == build_expected_child_spec_id(
            store.parent_client_order_id, "stop_child"
        )
        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CLAIMED"

    def test_t2b_full_chain_defense_in_depth_still_blocks_terminal_cpa(self, tmp_path):
        """T2b's own _full_chain_mismatch reuses the same shared
        validator — a CPA corrupted to TERMINAL strictly between T2a and
        T2b (never observed by a T2a replay in this scenario) must still
        be caught before any child insert or CPA transition."""
        store = phase7b_v5_admission_case(tmp_path)
        self._durable_anchor(store)
        _mutate_cpa(tmp_path, state="TERMINAL")

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_SPEC_MISMATCH

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            child_count = conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"]
        finally:
            conn.close()
        assert child_count == 0
        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "TERMINAL"  # never silently healed


class TestT2bParentBrokerEvidenceValidatedClosesSeventeenthRoundFinding2:
    """17th-round independent-review remediation, Finding 2 (CRITICAL):
    t2b_response_ingestion accepted malformed parent broker evidence and
    made it durable. The exact accepted repro: first T2b call with
    parent_broker_order_id='', parent_status='NOT_A_STATUS',
    parent_filled_quantity=-1.0 (alongside an otherwise-valid, matching
    child) previously returned RESOLVED, persisted exactly those values,
    and CONVERTED the CPA. Fixed by validating parent_broker_order_id/
    parent_status/parent_filled_quantity before any parent UPDATE, child
    insert, or CPA transition — on every call path, including the
    already-resolved replay's own asserted evidence."""

    def test_exact_repro_blocks_before_any_write(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="",
            parent_status="NOT_A_STATUS",
            parent_filled_quantity=-1.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_PARENT_EVIDENCE

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            parent = conn.execute(
                "SELECT status, broker_order_id, filled_quantity FROM orders "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            ).fetchone()
            child_count = conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"]
        finally:
            conn.close()
        assert parent["status"] == "pending_submit"  # unchanged from T2a — never overwritten
        assert parent["broker_order_id"] is None
        assert parent["filled_quantity"] == 0.0
        assert child_count == 0
        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CLAIMED"
        assert cpa["converted_quantity"] == 0

    @pytest.mark.parametrize(
        "override",
        [
            {"parent_broker_order_id": ""},
            {"parent_broker_order_id": "   "},
            {"parent_broker_order_id": "  broker-parent  "},
            {"parent_broker_order_id": "broker parent"},
            {"parent_broker_order_id": "broker\nparent"},
            {"parent_broker_order_id": "x" * 129},
            {"parent_broker_order_id": None},
            {"parent_broker_order_id": True},
            {"parent_status": "NOT_A_STATUS"},
            {"parent_status": ""},
            {"parent_status": None},
            {"parent_status": 12345},
            {"parent_filled_quantity": True},
            {"parent_filled_quantity": float("nan")},
            {"parent_filled_quantity": float("inf")},
            {"parent_filled_quantity": float("-inf")},
            {"parent_filled_quantity": -1.0},
            {"parent_filled_quantity": -0.0},
            {"parent_filled_quantity": 100.0000001},  # overfill beyond the parent's own 100.0
            {"parent_filled_quantity": "0.0"},
            {"parent_filled_quantity": 1.0000001},  # finer than the quantity_scale=6 domain
            {"parent_status": "accepted", "parent_filled_quantity": 1.0},
            {"parent_status": "submitted", "parent_filled_quantity": 1.0},
            {"parent_status": "filled", "parent_filled_quantity": 0.0},
            {"parent_status": "partially_filled", "parent_filled_quantity": 0.0},
            {"parent_status": "partially_filled", "parent_filled_quantity": 100.0},
        ],
        ids=[
            "blank_broker_id",
            "whitespace_broker_id",
            "padded_broker_id",
            "embedded_space_broker_id",
            "control_broker_id",
            "overlong_broker_id",
            "none_broker_id",
            "bool_broker_id",
            "unsupported_status",
            "blank_status",
            "none_status",
            "numeric_status",
            "bool_filled_quantity",
            "nan_filled_quantity",
            "inf_filled_quantity",
            "neg_inf_filled_quantity",
            "negative_filled_quantity",
            "signed_zero_filled_quantity",
            "overfill_filled_quantity",
            "str_filled_quantity",
            "wrong_scale_filled_quantity",
            "accepted_nonzero_incoherent",
            "submitted_nonzero_incoherent",
            "filled_zero_incoherent",
            "partial_zero_incoherent",
            "partial_full_incoherent",
        ],
    )
    def test_hostile_parent_evidence_values_block_with_zero_writes(self, tmp_path, override):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        kwargs = dict(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        kwargs.update(override)
        result = store.t2b_response_ingestion(**kwargs)
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_PARENT_EVIDENCE

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            parent = conn.execute(
                f"SELECT broker_order_id FROM orders "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            ).fetchone()
        finally:
            conn.close()
        assert parent["broker_order_id"] is None

    def test_already_resolved_replay_with_malformed_parent_evidence_blocks_before_comparison(
        self, tmp_path
    ):
        """Finding 2's second half: the already-resolved fast path must
        validate the replay's own evidence before ever comparing it to
        the persisted original — a malformed replay is never treated as
        trustworthy just because the child identity matches."""
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="NOT_A_STATUS",
            parent_filled_quantity=0.0,
            children=[
                ResolvedChildEvidence(
                    child_client_order_id="alpaca-child-xyz",
                    broker_child_order_id="alpaca-child-broker-id",
                    symbol="SPY",
                    side="sell",
                    quantity=store.expected_child.max_quantity,
                    quantity_scale=6,
                    stop_price=500,
                    price_scale=2,
                    order_type="stop",
                    limit_price=None,
                    time_in_force="day",
                    status="held",
                    evidence="submit_order() synchronous response, legs[0]",
                )
            ],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_PARENT_EVIDENCE

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            parent = conn.execute(
                f"SELECT status FROM orders "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            ).fetchone()
        finally:
            conn.close()
        # 18th-round independent-review remediation, Finding 2: the original
        # resolution's raw 'accepted' evidence was canonicalized to
        # "submitted" at persistence time — untouched by the blocked replay.
        assert parent["status"] == "submitted"  # the original resolution, untouched

    def test_positive_control_legitimate_accepted_evidence_still_resolves(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.RESOLVED
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            parent = conn.execute(
                "SELECT status FROM orders WHERE client_order_id = ?",
                (store.parent_client_order_id,),
            ).fetchone()
        finally:
            conn.close()
        assert parent is not None
        assert parent["status"] == OrderStatus.SUBMITTED

    def test_positive_control_legitimate_filled_evidence_still_resolves(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="filled",
            parent_filled_quantity=100.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.RESOLVED


class TestT2bChildBrokerEvidenceRevalidatedClosesSeventeenthRoundFinding3:
    """17th-round independent-review remediation, Finding 3 (IMPORTANT):
    t2b_response_ingestion's already-resolved fast path never loaded or
    compared the persisted child's own broker_child_order_id/status/
    evidence — only child_client_order_id. The exact accepted repro: an
    ordinary resolved T2b with child_client_order_id='alpaca-child-xyz',
    broker_child_order_id='alpaca-child-broker-id', status='held',
    normal evidence; replay with the same child_client_order_id and
    economics, unchanged parent evidence, but
    broker_child_order_id='DIFFERENT-BROKER-CHILD', status='canceled',
    evidence='contradictory replay' previously still returned
    ALREADY_RESOLVED_MATCHING. Fixed by validating the replay's own
    child evidence domain and comparing every returned child field
    against the durable original."""

    def test_exact_repro_blocks_with_zero_writes(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[
                ResolvedChildEvidence(
                    child_client_order_id="alpaca-child-xyz",
                    broker_child_order_id="DIFFERENT-BROKER-CHILD",
                    symbol="SPY",
                    side="sell",
                    quantity=store.expected_child.max_quantity,
                    quantity_scale=6,
                    stop_price=500,
                    price_scale=2,
                    order_type="stop",
                    limit_price=None,
                    time_in_force="day",
                    status="canceled",
                    evidence="contradictory replay",
                )
            ],
        )
        assert result.outcome in (
            T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_CHILD_EVIDENCE,
            T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE,
        )

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            child = conn.execute(
                "SELECT broker_order_id, status FROM orders WHERE client_order_id = "
                "'alpaca-child-xyz'"
            ).fetchone()
            child_count = conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"]
        finally:
            conn.close()
        assert child["broker_order_id"] == "alpaca-child-broker-id"  # original, untouched
        assert child["status"] == "held"
        assert child_count == 1  # no second child row

    @pytest.mark.parametrize(
        "override",
        [
            {"broker_child_order_id": "DIFFERENT-BROKER-CHILD"},
            {"evidence": "a different, contradictory evidence string"},
        ],
        ids=["broker_child_order_id", "evidence"],
    )
    def test_independent_field_mutation_blocks_as_conflicting(self, tmp_path, override):
        """broker_child_order_id and evidence are both domain-valid
        (non-blank string) regardless of value, so an independent
        mutation of either must be caught by the persisted-comparison
        check specifically, not merely by domain validation."""
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)
        kwargs = dict(
            child_client_order_id="alpaca-child-xyz",
            broker_child_order_id="alpaca-child-broker-id",
            symbol="SPY",
            side="sell",
            quantity=store.expected_child.max_quantity,
            quantity_scale=6,
            stop_price=500,
            price_scale=2,
            order_type="stop",
            limit_price=None,
            time_in_force="day",
            status="held",
            evidence="submit_order() synchronous response, legs[0]",
        )
        kwargs.update(override)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[ResolvedChildEvidence(**kwargs)],
        )
        assert (
            result.outcome
            == T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_CHILD_EVIDENCE
        )

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            child = conn.execute(
                "SELECT broker_order_id FROM orders WHERE client_order_id = 'alpaca-child-xyz'"
            ).fetchone()
        finally:
            conn.close()
        assert child["broker_order_id"] == "alpaca-child-broker-id"  # never overwritten

    def test_status_mutation_on_replay_blocks(self, tmp_path):
        """A status changed to a value outside the one legitimate
        freshly-submitted-child shape is rejected — whether as a domain
        violation or a persisted-mismatch, either is an acceptable
        integrity/manual-conflict outcome (never silently accepted)."""
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[
                ResolvedChildEvidence(
                    child_client_order_id="alpaca-child-xyz",
                    broker_child_order_id="alpaca-child-broker-id",
                    symbol="SPY",
                    side="sell",
                    quantity=store.expected_child.max_quantity,
                    quantity_scale=6,
                    stop_price=500,
                    price_scale=2,
                    order_type="stop",
                    limit_price=None,
                    time_in_force="day",
                    status="canceled",
                    evidence="submit_order() synchronous response, legs[0]",
                )
            ],
        )
        assert result.outcome in (
            T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_CHILD_EVIDENCE,
            T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE,
        )
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            child = conn.execute(
                "SELECT status FROM orders WHERE client_order_id = 'alpaca-child-xyz'"
            ).fetchone()
        finally:
            conn.close()
        assert child["status"] == "held"  # original, untouched

    def test_first_ingestion_with_blank_broker_child_order_id_blocks(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child(broker_child_order_id="")],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            child_count = conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"]
        finally:
            conn.close()
        assert child_count == 0

    @pytest.mark.parametrize(
        "child_client_order_id",
        ["", "   ", " child-id ", "child id", "child\nid", "x" * 129, "<parent-id>"],
        ids=["blank", "whitespace", "padded", "embedded-space", "control", "overlong", "parent"],
    )
    def test_first_ingestion_with_noncanonical_child_client_id_blocks_zero_writes(
        self, tmp_path, child_client_order_id
    ):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        if child_client_order_id == "<parent-id>":
            child_client_order_id = store.parent_client_order_id
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child(child_client_order_id=child_client_order_id)],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"] == 0
        finally:
            conn.close()
        assert _cpa_row(tmp_path)["state"] == "CLAIMED"

    def test_first_ingestion_child_id_collision_with_unrelated_order_blocks(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            parent = conn.execute(
                "SELECT canonical_identity, strategy_id, symbol, side, quantity, order_type, "
                "time_in_force, status, limit_price, stop_price, broker_order_id, filled_quantity, "
                "filled_avg_price, submitted_at, updated_at, created_at FROM orders "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            ).fetchone()
            conn.execute(
                "INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ("existing-child", *tuple(parent)),
            )
            conn.commit()
        finally:
            conn.close()
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child(child_client_order_id="existing-child")],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE
        assert _cpa_row(tmp_path)["state"] == "CLAIMED"

    def test_first_ingestion_with_hostile_status_blocks(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child(status="canceled")],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE
        cpa = _cpa_row(tmp_path)
        assert cpa["state"] == "CLAIMED"
        assert cpa["converted_quantity"] == 0

    def test_first_ingestion_with_blank_evidence_blocks(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child(evidence="   ")],
        )
        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE

    def test_positive_control_exact_replay_still_matches(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[
                ResolvedChildEvidence(
                    child_client_order_id="alpaca-child-xyz",
                    broker_child_order_id="alpaca-child-broker-id",
                    symbol="SPY",
                    side="sell",
                    quantity=store.expected_child.max_quantity,
                    quantity_scale=6,
                    stop_price=500,
                    price_scale=2,
                    order_type="stop",
                    limit_price=None,
                    time_in_force="day",
                    status="held",
                    evidence="submit_order() synchronous response, legs[0]",
                )
            ],
        )
        assert result.outcome == T2bIngestionOutcome.ALREADY_RESOLVED_MATCHING

    @pytest.mark.parametrize(
        "mutation",
        [
            {"canonical_identity": "wrong|identity"},
            {"strategy_id": "other_strategy"},
            {"symbol": "QQQ"},
            {"side": "buy"},
            {"quantity": 999.0},
            {"order_type": "market"},
            {"time_in_force": "gtc"},
            {"status": "canceled"},
            {"limit_price": 1.0},
            {"stop_price": 999.0},
            {"broker_order_id": "different-broker-child"},
            {"filled_quantity": 1.0},
        ],
        ids=[
            "canonical_identity",
            "strategy_id",
            "symbol",
            "side",
            "quantity",
            "order_type",
            "time_in_force",
            "status",
            "limit_price",
            "stop_price",
            "broker_order_id",
            "filled_quantity",
        ],
    )
    def test_resolved_replay_revalidates_every_materialized_child_order_field(
        self, tmp_path, mutation
    ):
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)
        _mutate_child_order(tmp_path, **mutation)
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert (
            result.outcome
            == T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_CHILD_EVIDENCE
        )
        for field, value in mutation.items():
            conn = open_connection(tmp_path / "journal.sqlite3")
            try:
                persisted = conn.execute(
                    f"SELECT {field} FROM orders WHERE client_order_id = 'alpaca-child-xyz'"
                ).fetchone()[field]
            finally:
                conn.close()
            assert persisted == value

    def test_resolved_replay_revalidates_persisted_child_provenance(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                "UPDATE oto_children SET reconciliation_evidence_json = 'tampered provenance' "
                "WHERE child_client_order_id = 'alpaca-child-xyz'"
            )
            conn.commit()
        finally:
            conn.close()
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert (
            result.outcome
            == T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_CHILD_EVIDENCE
        )

    def test_resolved_replay_detects_tampered_oto_child_link_with_zero_writes(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _run_real_t2a_then_t2b(store, child_quantity=store.expected_child.max_quantity)
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            child_row = conn.execute(
                "SELECT canonical_identity, strategy_id, symbol, side, quantity, order_type, "
                "time_in_force, status, limit_price, stop_price, broker_order_id, filled_quantity, "
                "filled_avg_price, submitted_at, updated_at, created_at FROM orders "
                "WHERE client_order_id = 'alpaca-child-xyz'"
            ).fetchone()
            conn.execute(
                "INSERT INTO orders VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ("other-existing-child", *tuple(child_row)),
            )
            conn.execute(
                "UPDATE oto_children SET child_client_order_id = 'other-existing-child' "
                "WHERE expected_child_spec_id = ?",
                (build_expected_child_spec_id(store.parent_client_order_id, "stop_child"),),
            )
            before = tuple(
                conn.execute(
                    f"SELECT state FROM risk_decisions WHERE trigger_key = '{store.trigger_key}'"
                ).fetchone()
            )
            conn.commit()
        finally:
            conn.close()

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_REPLAY
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            after = tuple(
                conn.execute(
                    f"SELECT state FROM risk_decisions WHERE trigger_key = '{store.trigger_key}'"
                ).fetchone()
            )
            linked = conn.execute(
                "SELECT child_client_order_id FROM oto_children WHERE expected_child_spec_id = ?",
                (build_expected_child_spec_id(store.parent_client_order_id, "stop_child"),),
            ).fetchone()["child_client_order_id"]
        finally:
            conn.close()
        assert after == before
        assert linked == "other-existing-child"


class TestT2bBrokerOrderIdentityOwnershipClosesNineteenthRoundFinding:
    @staticmethod
    def _resolve(store: AdmissionStore) -> None:
        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )
        assert result.outcome == T2bIngestionOutcome.RESOLVED

    @staticmethod
    def _insert_unrelated_order(
        store: Phase7BV5AdmissionCase,
        tmp_path,
        *,
        client_order_id: str,
        broker_order_id: str,
    ) -> None:
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            parent = conn.execute(
                "SELECT canonical_identity, strategy_id, symbol, side, quantity, order_type, "
                "time_in_force, status, limit_price, stop_price, filled_quantity, "
                "filled_avg_price, submitted_at, updated_at, created_at FROM orders "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            ).fetchone()
            conn.execute(
                "INSERT INTO orders (client_order_id, canonical_identity, strategy_id, symbol, "
                "side, quantity, order_type, time_in_force, status, limit_price, stop_price, "
                "broker_order_id, filled_quantity, filled_avg_price, submitted_at, updated_at, "
                "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    client_order_id,
                    parent["canonical_identity"] + "|unrelated",
                    parent["strategy_id"],
                    parent["symbol"],
                    parent["side"],
                    parent["quantity"],
                    parent["order_type"],
                    parent["time_in_force"],
                    parent["status"],
                    parent["limit_price"],
                    parent["stop_price"],
                    broker_order_id,
                    parent["filled_quantity"],
                    parent["filled_avg_price"],
                    parent["submitted_at"],
                    parent["updated_at"],
                    parent["created_at"],
                ),
            )
            conn.commit()
        finally:
            conn.close()

    @staticmethod
    def _assert_unresolved_zero_write_state(store: Phase7BV5AdmissionCase, tmp_path) -> None:
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            parent = conn.execute(
                "SELECT status, broker_order_id FROM orders "
                f"WHERE client_order_id = '{store.parent_client_order_id}'"
            ).fetchone()
            assert tuple(parent) == ("pending_submit", None)
            assert conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"] == 0
        finally:
            conn.close()
        assert _cpa_row(tmp_path)["state"] == "CLAIMED"

    def test_first_ingestion_rejects_child_reusing_parent_broker_order_id(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="same-broker-id",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child(broker_child_order_id="same-broker-id")],
        )

        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE
        self._assert_unresolved_zero_write_state(store, tmp_path)

    def test_first_ingestion_rejects_child_broker_id_owned_by_unrelated_order(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        self._insert_unrelated_order(
            store,
            tmp_path,
            client_order_id="unrelated-order",
            broker_order_id="duplicate-broker-id",
        )

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child(broker_child_order_id="duplicate-broker-id")],
        )

        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_CHILD_EVIDENCE
        self._assert_unresolved_zero_write_state(store, tmp_path)

    def test_first_ingestion_rejects_parent_broker_id_owned_by_unrelated_order(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        self._insert_unrelated_order(
            store,
            tmp_path,
            client_order_id="unrelated-order",
            broker_order_id="duplicate-parent-id",
        )

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="duplicate-parent-id",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )

        assert result.outcome == T2bIngestionOutcome.INTEGRITY_BLOCKED_MALFORMED_PARENT_EVIDENCE
        self._assert_unresolved_zero_write_state(store, tmp_path)

    @pytest.mark.parametrize(
        ("broker_order_id", "expected_outcome"),
        [
            (
                "alpaca-parent-abc",
                T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_PARENT_EVIDENCE,
            ),
            (
                "alpaca-child-broker-id",
                T2bIngestionOutcome.MANUAL_RESOLUTION_REQUIRED_CONFLICTING_CHILD_EVIDENCE,
            ),
        ],
        ids=["parent-broker-id", "child-broker-id"],
    )
    def test_resolved_replay_rejects_duplicate_broker_id_ownership(
        self, tmp_path, broker_order_id, expected_outcome
    ):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        self._resolve(store)
        self._insert_unrelated_order(
            store,
            tmp_path,
            client_order_id="unrelated-order",
            broker_order_id=broker_order_id,
        )

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )

        assert result.outcome == expected_outcome
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            assert conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"] == 1
            assert (
                conn.execute(
                    "SELECT COUNT(*) AS c FROM orders WHERE broker_order_id = ?",
                    (broker_order_id,),
                ).fetchone()["c"]
                == 2
            )
        finally:
            conn.close()

    def test_resolved_exact_replay_with_unique_broker_ids_still_matches(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        _admitted_and_t2a(store)
        self._resolve(store)

        result = store.t2b_response_ingestion(
            parent_client_order_id=store.parent_client_order_id,
            parent_broker_order_id="alpaca-parent-abc",
            parent_status="accepted",
            parent_filled_quantity=0.0,
            children=[_resolved_child()],
        )

        assert result.outcome == T2bIngestionOutcome.ALREADY_RESOLVED_MATCHING


def test_t2a_rejects_typed_when_v6_authority_is_absent_before_writes(tmp_path):
    """The v6 preflight runs before any fresh-T2a mutation."""
    case = _phase7b_v5_admission_case(tmp_path)
    case.admit("trg-1")

    with pytest.raises(V6CompanionSchemaAuthorityMissingError):
        case.store.t2a_presubmit_admission(**_t2a_kwargs(case))

    conn = open_connection(case.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM oto_expected_children").fetchone()[0] == 0
    finally:
        conn.close()


def test_local_phase8_migration_fixture_reaches_v6_exactly(tmp_path):
    """The Task 3B fixture reproduces the runtime predecessor chain."""
    case = _phase7b_v5_admission_case(tmp_path)
    _migrate_existing_case_through_phase8_v6(case)

    conn = open_connection(case.db_path)
    try:
        row = conn.execute(
            "SELECT migration_version FROM schema_migrations WHERE migration_version = ?",
            ("phase_8_execution_v6",),
        ).fetchone()
        assert row is not None
    finally:
        conn.close()


class _SecondConnectionWritingOtoPort:
    """Port double that writes through a separate SQLite connection at RPC time."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self.observed_t2a_commit = False

    def submit_oto(self, **kwargs) -> OtoParentSubmissionResult:
        conn = open_connection(self._db_path)
        try:
            reservation = conn.execute(
                "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
            ).fetchone()
            expected = conn.execute(
                "SELECT 1 FROM oto_expected_children WHERE parent_client_order_id = ?",
                (kwargs["client_order_id"],),
            ).fetchone()
            self.observed_t2a_commit = reservation["state"] == "CLAIMED" and expected is not None
            # This independent write can only complete if OtoSubmitter did
            # not leave T2a's unit of work open across the broker RPC.
            conn.execute("CREATE TABLE rpc_transaction_boundary_probe (marker TEXT NOT NULL)")
            conn.execute(
                "INSERT INTO rpc_transaction_boundary_probe VALUES ('rpc-write-completed')"
            )
            conn.commit()
        finally:
            conn.close()

        return OtoParentSubmissionResult(
            broker_order_id=f"broker-{kwargs['client_order_id']}",
            status="accepted",
            filled_quantity=0.0,
            child=ResolvedChildEvidence(
                child_client_order_id=f"child-{kwargs['client_order_id']}",
                broker_child_order_id=f"broker-child-{kwargs['client_order_id']}",
                symbol=kwargs["symbol"],
                side="sell",
                quantity=round(kwargs["quantity"] * 1_000_000),
                quantity_scale=6,
                stop_price=round(kwargs["stop_price"] * 100),
                price_scale=2,
                order_type=kwargs["child_order_type"],
                limit_price=(
                    round(kwargs["child_limit_price"] * 100)
                    if kwargs["child_limit_price"] is not None
                    else None
                ),
                time_in_force=kwargs["time_in_force"],
                status="held",
                evidence="second connection transaction-boundary probe",
            ),
        )

    def recover_oto(self, *, client_order_id: str) -> OtoParentSubmissionResult | None:
        return None


def test_oto_rpc_observes_committed_t2a_and_allows_second_connection_write(tmp_path):
    """T2a commits before the RPC; no SQLite transaction spans the port call."""
    case = phase7b_v5_admission_case(tmp_path)
    identity = case.admit()
    port = _SecondConnectionWritingOtoPort(case.db_path)

    result = OtoSubmitter(port=port, store=case.store).submit(
        entry_reservation_id=identity.entry_reservation_id,
        contingent_authorization_id=identity.contingent_authorization_id,
        parent_client_order_id=identity.parent_client_order_id,
        canonical_identity=identity.canonical_identity,
        strategy_id=identity.strategy_id,
        symbol=identity.symbol,
        quantity=100_000_000,
        limit_price=1000,
        stop_price=500,
        protective_order_type="stop",
        protective_limit_price=None,
        time_in_force="day",
        quantity_scale=6,
        price_scale=2,
    )

    assert port.observed_t2a_commit
    assert result.outcome == T2bIngestionOutcome.RESOLVED
    conn = open_connection(case.db_path)
    try:
        assert conn.execute("SELECT marker FROM rpc_transaction_boundary_probe").fetchone()[0] == (
            "rpc-write-completed"
        )
    finally:
        conn.close()
