"""Tests for tradebot.execution.oto_submitter.OtoSubmitter: the T2a ->
broker RPC -> T2b orchestration (Phase 7A, architecture review item 1).

Uses a fake OtoOrderPort — never brokers/alpaca — so these tests also
prove the orchestration stays broker-agnostic by construction, matching
this project's existing convention for OrderManager/Reconciler tests.
"""

from dataclasses import dataclass, field
from pathlib import Path

import pytest
from phase7b_admission_testkit import (
    Phase7BAdmissionIdentity,
    Phase7BV5AdmissionCase,
)
from test_admission_store import phase7b_v5_admission_case

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.models import (
    ResolvedChildEvidence,
    T2bIngestionOutcome,
)
from tradebot.execution.admission.store import T2aBindingViolationError
from tradebot.execution.oto_submitter import OtoParentSubmissionResult, OtoSubmitter


class _FakeOtoPort:
    def __init__(self):
        self.submit_calls: list[dict] = []
        self.raise_on_submit: Exception | None = None
        self._broker_state: dict[str, OtoParentSubmissionResult] = {}

    def submit_oto(self, **kwargs) -> OtoParentSubmissionResult:
        self.submit_calls.append(kwargs)
        # The port receives real (unscaled) values, as a real broker
        # adapter would — scale back to match what T2a recorded in
        # oto_expected_children (quantity_scale=6, price_scale=2 in these
        # tests) for the expected/actual spec comparison to line up.
        result = OtoParentSubmissionResult(
            broker_order_id=f"broker-{kwargs['client_order_id']}",
            status="accepted",
            filled_quantity=0.0,
            child=ResolvedChildEvidence(
                child_client_order_id=f"alpaca-child-{kwargs['client_order_id']}",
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
                evidence="fake port submit_oto response",
            ),
        )
        # The broker accepts the order regardless of whether our own call
        # then successfully returns — store the broker-side state first so
        # a simulated "we lost the response" failure below still leaves
        # something for recover_oto() to find, exactly like a real network
        # timeout after the broker has already processed the request.
        self._broker_state[kwargs["client_order_id"]] = result
        if self.raise_on_submit is not None:
            raise self.raise_on_submit
        return result

    def recover_oto(self, *, client_order_id: str) -> OtoParentSubmissionResult | None:
        return self._broker_state.get(client_order_id)


class _RecordingStore:
    """Minimal admission seam for port-shape tests.

    The production-backed tests below cover T2a/T2b persistence.  This narrow
    double isolates OtoSubmitter's scaled boundary conversion so the crypto
    STOP_LIMIT shape can be asserted without manufacturing unrelated Phase 7
    BTC admission evidence.
    """

    def __init__(self) -> None:
        self.expected_child = None
        self.t2b_calls: list[dict] = []

    def t2a_presubmit_admission(self, *, expected_child, **_kwargs) -> str:
        self.expected_child = expected_child
        return "expected-child-1"

    def t2b_response_ingestion(self, **kwargs):
        self.t2b_calls.append(kwargs)
        return kwargs


def _admit(store: Phase7BV5AdmissionCase, trigger_key: str = "trg-1") -> Phase7BAdmissionIdentity:
    return store.admit(trigger_key)


def _submit_kwargs(store: Phase7BV5AdmissionCase, **overrides) -> dict:
    identity = store.primary
    kwargs = {
        "entry_reservation_id": identity.entry_reservation_id,
        "contingent_authorization_id": identity.contingent_authorization_id,
        "parent_client_order_id": identity.parent_client_order_id,
        "canonical_identity": identity.canonical_identity,
        "strategy_id": identity.strategy_id,
        "symbol": identity.symbol,
        "quantity": 100_000_000,
        "limit_price": 1000,
        "stop_price": 500,
        "protective_order_type": "stop",
        "protective_limit_price": None,
        "time_in_force": "day",
        "quantity_scale": 6,
        "price_scale": 2,
    }
    kwargs.update(overrides)
    return kwargs


def _t2a_kwargs(store: Phase7BV5AdmissionCase) -> dict:
    identity = store.primary
    return {
        "entry_reservation_id": identity.entry_reservation_id,
        "contingent_authorization_id": identity.contingent_authorization_id,
        "parent_client_order_id": identity.parent_client_order_id,
        "canonical_identity": identity.canonical_identity,
        "strategy_id": identity.strategy_id,
        "symbol": identity.symbol,
        "quantity": 100.0,
        "limit_price": 10.0,
        "time_in_force": "day",
        "expected_child": identity.expected_child,
    }


# --- Migrated-schema T2a adoption mismatch/broker-port barrier coverage
# (Phase 7 audit remediation, Task 1) ---


@dataclass
class MigratedSubmitterCase:
    """A fully migrated, T1-admitted, `admit_entry_reservation`-claimed
    entry reservation wired into a real `OtoSubmitter` against a fake
    port — plus a `mutate()` helper that corrupts exactly one persisted
    row or caller-asserted argument at a time, for the parameterized
    mismatch matrix below."""

    db_path: Path
    entry_reservation_id: str
    contingent_authorization_id: str
    parent_client_order_id: str
    submitter: OtoSubmitter
    port: "_FakeOtoPort"
    submit_kwargs: dict = field(default_factory=dict)

    def _execute(
        self,
        sql: str,
        *params,
        drop_triggers: tuple[str, ...] = (),
        ignore_check_constraints: bool = False,
    ) -> None:
        conn = open_connection(self.db_path)
        try:
            if ignore_check_constraints:
                conn.execute("PRAGMA ignore_check_constraints = ON")
            for trigger_name in drop_triggers:
                conn.execute(f"DROP TRIGGER {trigger_name}")
            conn.execute(sql, params)
            conn.commit()
        finally:
            conn.close()

    def mutate(self, mutation: str) -> None:
        if mutation == "reservation_expected_id":
            self._execute(
                "UPDATE entry_reservations SET expected_client_order_id = ? "
                "WHERE entry_reservation_id = ?",
                "tb-wrong-parent-id",
                self.entry_reservation_id,
                drop_triggers=("trg_entry_reservation_expected_client_order_id_assignment",),
                ignore_check_constraints=True,
            )
        elif mutation == "reservation_scheme":
            self._execute(
                "UPDATE entry_reservations SET client_order_id_scheme = 'legacy_migration_v1' "
                "WHERE entry_reservation_id = ?",
                self.entry_reservation_id,
                drop_triggers=("trg_entry_reservation_expected_client_order_id_assignment",),
                ignore_check_constraints=True,
            )
        elif mutation == "reservation_source":
            self._execute(
                "UPDATE entry_reservations SET identity_source_type = "
                "'startup_protection_sweep' WHERE entry_reservation_id = ?",
                self.entry_reservation_id,
                drop_triggers=("trg_entry_reservation_expected_client_order_id_assignment",),
                ignore_check_constraints=True,
            )
        elif mutation == "parent_canonical_identity":
            self._execute(
                "UPDATE orders SET canonical_identity = ? WHERE client_order_id = ?",
                "wrong_strategy|WRONG|buy|2020-01-01T00:00:00+00:00",
                self.parent_client_order_id,
            )
        elif mutation == "parent_strategy":
            self._execute(
                "UPDATE orders SET strategy_id = 'wrong_strategy' WHERE client_order_id = ?",
                self.parent_client_order_id,
                drop_triggers=("trg_order_identity_fields_immutable",),
            )
        elif mutation == "parent_symbol":
            self._execute(
                "UPDATE orders SET symbol = 'QQQ' WHERE client_order_id = ?",
                self.parent_client_order_id,
                drop_triggers=("trg_order_identity_fields_immutable",),
            )
        elif mutation == "parent_quantity":
            self._execute(
                "UPDATE orders SET quantity = 999.0 WHERE client_order_id = ?",
                self.parent_client_order_id,
            )
        elif mutation == "parent_limit":
            self._execute(
                "UPDATE orders SET limit_price = 999.0 WHERE client_order_id = ?",
                self.parent_client_order_id,
            )
        elif mutation == "parent_tif":
            self._execute(
                "UPDATE orders SET time_in_force = 'gtc' WHERE client_order_id = ?",
                self.parent_client_order_id,
            )
        elif mutation == "cpa_parent":
            self._execute(
                "UPDATE contingent_protective_authorizations SET parent_client_order_id = NULL "
                "WHERE contingent_authorization_id = ?",
                self.contingent_authorization_id,
            )
        elif mutation == "expected_child_quantity":
            self.submit_kwargs["quantity"] = 999
        elif mutation == "expected_child_stop":
            self.submit_kwargs["stop_price"] = 46000
        else:
            raise ValueError(f"unknown mutation {mutation!r}")


@pytest.fixture
def migrated_submitter_case(tmp_path) -> MigratedSubmitterCase:
    production_case = phase7b_v5_admission_case(tmp_path)
    identity = production_case.admit("migrated-submitter")

    port = _FakeOtoPort()
    submitter = OtoSubmitter(port=port, store=production_case.store)
    submit_kwargs = dict(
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

    return MigratedSubmitterCase(
        db_path=production_case.db_path,
        entry_reservation_id=identity.entry_reservation_id,
        contingent_authorization_id=identity.contingent_authorization_id,
        parent_client_order_id=identity.parent_client_order_id,
        submitter=submitter,
        port=port,
        submit_kwargs=submit_kwargs,
    )


@pytest.mark.parametrize(
    "mutation",
    [
        "reservation_expected_id",
        "reservation_scheme",
        "reservation_source",
        "parent_canonical_identity",
        "parent_strategy",
        "parent_symbol",
        "parent_quantity",
        "parent_limit",
        "parent_tif",
        "cpa_parent",
        "expected_child_quantity",
        "expected_child_stop",
    ],
)
def test_migrated_t2a_adoption_rejects_mismatch_before_port(migrated_submitter_case, mutation):
    migrated_submitter_case.mutate(mutation)
    with pytest.raises(T2aBindingViolationError):
        migrated_submitter_case.submitter.submit(**migrated_submitter_case.submit_kwargs)
    assert migrated_submitter_case.port.submit_calls == []


def test_submit_happy_path_completes_t2a_and_t2b(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    identity = store.admit()
    port = _FakeOtoPort()
    submitter = OtoSubmitter(port=port, store=store)

    result = submitter.submit(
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
    assert result.outcome == T2bIngestionOutcome.RESOLVED
    assert len(port.submit_calls) == 1
    # STOP submission explicitly threads child_order_type='stop' and
    # child_limit_price=None through to the port — never a leftover
    # hardcoded default the caller's own protective_order_type disagrees
    # with.
    assert port.submit_calls[0]["child_order_type"] == "stop"
    assert port.submit_calls[0]["child_limit_price"] is None

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        reservation = conn.execute(
            "SELECT state FROM entry_reservations WHERE entry_reservation_id = ?",
            (identity.entry_reservation_id,),
        ).fetchone()
        assert reservation["state"] == "SUBMITTED"
    finally:
        conn.close()


def test_submit_threads_stop_limit_shape_and_scaled_limit_through_port_and_recovery():
    """The crypto STOP_LIMIT child remains exact across submit and recovery."""
    store = _RecordingStore()
    port = _FakeOtoPort()
    submitter = OtoSubmitter(port=port, store=store)

    result = submitter.submit(
        entry_reservation_id="entry-1",
        contingent_authorization_id="cpa-1",
        parent_client_order_id="parent-1",
        canonical_identity="identity-1",
        strategy_id="crypto_strategy",
        symbol="BTC/USD",
        quantity=125_000_000,
        limit_price=9_876_543,
        stop_price=9_800_000,
        protective_order_type="stop_limit",
        protective_limit_price=9_751_000,
        time_in_force="gtc",
        quantity_scale=6,
        price_scale=2,
    )

    assert store.expected_child.order_type == "stop_limit"
    assert store.expected_child.limit_price == 9_751_000
    assert port.submit_calls == [
        {
            "client_order_id": "parent-1",
            "symbol": "BTC/USD",
            "quantity": 125.0,
            "limit_price": 98_765.43,
            "time_in_force": "gtc",
            "stop_price": 98_000.0,
            "child_order_type": "stop_limit",
            "child_limit_price": 97_510.0,
        }
    ]
    assert result["children"][0].order_type == "stop_limit"
    assert result["children"][0].limit_price == 9_751_000

    recovered = submitter.recover(parent_client_order_id="parent-1")
    assert recovered is not None
    assert recovered["children"][0].order_type == "stop_limit"
    assert recovered["children"][0].limit_price == 9_751_000


def test_submit_holds_no_state_beyond_t2a_when_rpc_raises(tmp_path):
    """If the broker RPC itself raises, T2a's commit already happened
    (durable), but T2b never runs — the reservation stays CLAIMED, not
    SUBMITTED, and no oto_children row is written."""
    store = phase7b_v5_admission_case(tmp_path)
    _admit(store)
    port = _FakeOtoPort()
    port.raise_on_submit = ConnectionError("simulated network failure")
    submitter = OtoSubmitter(port=port, store=store)

    with pytest.raises(ConnectionError):
        submitter.submit(**_submit_kwargs(store))

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        reservation = conn.execute(
            "SELECT state, claimed_client_order_id FROM entry_reservations "
            "WHERE entry_reservation_id = ?",
            (store.entry_reservation_id,),
        ).fetchone()
        assert reservation["state"] == "CLAIMED"  # T2a's durable anchor survives
        assert reservation["claimed_client_order_id"] == store.parent_client_order_id
        oto_child_count = conn.execute("SELECT COUNT(*) AS c FROM oto_children").fetchone()["c"]
        assert oto_child_count == 0  # T2b never ran
        expected_count = conn.execute("SELECT COUNT(*) AS c FROM oto_expected_children").fetchone()[
            "c"
        ]
        assert expected_count == 1  # T2a's own write did persist
    finally:
        conn.close()


def test_recover_completes_t2b_after_a_lost_response(tmp_path):
    """The broker actually accepted the OTO (raise_on_submit simulated a
    network failure on OUR side reading the response, not a broker
    rejection) — recover() finds it via the port's explicit-nested lookup
    and finishes T2b without a second submission."""
    store = phase7b_v5_admission_case(tmp_path)
    _admit(store)
    port = _FakeOtoPort()
    port.raise_on_submit = ConnectionError("response lost after broker accepted it")
    submitter = OtoSubmitter(port=port, store=store)

    with pytest.raises(ConnectionError):
        submitter.submit(**_submit_kwargs(store))

    result = submitter.recover(parent_client_order_id=store.parent_client_order_id)
    assert result is not None
    assert result.outcome == T2bIngestionOutcome.RESOLVED
    assert len(port.submit_calls) == 1  # never resubmitted


def test_recover_returns_none_when_broker_has_no_record(tmp_path):
    store = phase7b_v5_admission_case(tmp_path)
    _admit(store)
    port = _FakeOtoPort()  # never called submit_oto — nothing to recover
    submitter = OtoSubmitter(port=port, store=store)

    result = submitter.recover(parent_client_order_id=store.parent_client_order_id)
    assert result is None


def test_submit_retry_after_full_success_fails_before_a_second_port_call(tmp_path):
    """A completed CPA is not a pre-submit authorization. A blind retry
    therefore fails closed in T2a instead of calling the broker port again."""
    store = phase7b_v5_admission_case(tmp_path)
    _admit(store)
    port = _FakeOtoPort()
    submitter = OtoSubmitter(port=port, store=store)

    first = submitter.submit(**_submit_kwargs(store))
    with pytest.raises(T2aBindingViolationError):
        submitter.submit(**_submit_kwargs(store))
    assert first.outcome == T2bIngestionOutcome.RESOLVED
    assert len(port.submit_calls) == 1


class TestLostAfterT2aBeforeRpcReplayClosesFifteenthRoundFinding1:
    """15th-round independent-review remediation, Finding 1 (CRITICAL):
    the exact accepted repro. A durable T2a anchor exists (simulating a
    crash after T2a's own commit but before the broker RPC was ever
    made -- the real AdmissionStore.t2a_presubmit_admission call is used
    directly, exactly as OtoSubmitter.submit's own first step would have
    left it). An exact retry through the real OtoSubmitter.submit must
    complete normally, calling the port exactly once with the correct,
    original values -- the one intended port behavior. A conflicting
    retry (a different quantity for the same parent_client_order_id)
    must be rejected by T2a's own replay revalidation before
    OtoSubmitter.submit's one broker RPC is ever attempted -- zero port
    calls, no state mutation."""

    def _durable_t2a_anchor(self, store: Phase7BV5AdmissionCase) -> None:
        _admit(store)
        store.t2a_presubmit_admission(**_t2a_kwargs(store))

    def test_exact_retry_after_lost_response_completes_via_one_port_call(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        self._durable_t2a_anchor(store)
        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)

        result = submitter.submit(**_submit_kwargs(store))
        assert result.outcome == T2bIngestionOutcome.RESOLVED
        assert len(port.submit_calls) == 1

    def test_conflicting_quantity_retry_blocks_before_any_port_call(self, tmp_path):
        store = phase7b_v5_admission_case(tmp_path)
        self._durable_t2a_anchor(store)
        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)

        with pytest.raises(T2aBindingViolationError):
            submitter.submit(
                **_submit_kwargs(
                    store,
                    # 1000 shares -- conflicts with the durable 100-share anchor.
                    quantity=1_000_000_000,
                )
            )

        assert port.submit_calls == []  # the broker RPC was never attempted

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            order = conn.execute(
                "SELECT quantity FROM orders WHERE client_order_id = ?",
                (store.parent_client_order_id,),
            ).fetchone()
            assert order["quantity"] == 100.0  # never overwritten by the conflicting retry
            reservation = conn.execute(
                "SELECT state FROM entry_reservations WHERE entry_reservation_id = ?",
                (store.entry_reservation_id,),
            ).fetchone()
            assert reservation["state"] == "CLAIMED"  # unchanged from the durable T2a anchor
        finally:
            conn.close()


class TestCpaParentBindingRevalidatedClosesSixteenthRoundFinding1:
    """16th-round independent-review remediation, Finding 1 (CRITICAL):
    the exact accepted repro. A durable T2a anchor exists (the real
    AdmissionStore.t2a_presubmit_admission call, exactly as
    OtoSubmitter.submit's own first step would have left it after a
    crash before the broker RPC). The persisted contingent_protective_
    authorizations row's own parent_client_order_id is then corrupted
    (to NULL, simulating storage corruption or a partial out-of-band
    write) and the exact original request is retried through the real
    OtoSubmitter.submit with a fake OtoOrderPort. T2a must catch this
    before the port is ever called: zero broker calls, no state
    mutation -- previously this succeeded with an
    integrity_blocked_spec_mismatch outcome only reached by T2b, after
    the fake port had already recorded one broker call."""

    def _durable_t2a_anchor(self, store: Phase7BV5AdmissionCase) -> None:
        _admit(store)
        store.t2a_presubmit_admission(**_t2a_kwargs(store))

    def test_retry_after_cpa_parent_binding_corrupted_to_null_blocks_before_any_port_call(
        self, tmp_path
    ):
        store = phase7b_v5_admission_case(tmp_path)
        self._durable_t2a_anchor(store)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                "UPDATE contingent_protective_authorizations SET parent_client_order_id = NULL "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            )
            conn.commit()
        finally:
            conn.close()

        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)

        with pytest.raises(T2aBindingViolationError):
            submitter.submit(**_submit_kwargs(store))

        assert port.submit_calls == []  # zero broker RPCs

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            order = conn.execute(
                "SELECT quantity FROM orders WHERE client_order_id = ?",
                (store.parent_client_order_id,),
            ).fetchone()
            assert order["quantity"] == 100.0  # never re-mutated by the blocked retry
            cpa = conn.execute(
                "SELECT parent_client_order_id FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert cpa["parent_client_order_id"] is None  # the corruption is never silently healed
        finally:
            conn.close()


class TestT2aCpaLifecycleRevalidatedClosesSeventeenthRoundFinding1:
    """17th-round independent-review remediation, Finding 1 (CRITICAL): the
    real OtoSubmitter/fake-port form of the exact accepted repro. A
    durable T2a anchor exists (the real AdmissionStore.
    t2a_presubmit_admission call). The persisted contingent_protective_
    authorizations row's own state is then corrupted directly (to
    TERMINAL — schema-valid, no other column touched) and the exact
    original request is retried through the real OtoSubmitter.submit.
    T2a must catch this before the port is ever called: zero broker
    calls, no state mutation — previously this succeeded, reached the
    port once, and only failed afterward inside T2b."""

    def _durable_t2a_anchor(self, store: Phase7BV5AdmissionCase) -> None:
        _admit(store)
        store.t2a_presubmit_admission(**_t2a_kwargs(store))

    def test_retry_after_cpa_state_corrupted_to_terminal_blocks_before_any_port_call(
        self, tmp_path
    ):
        store = phase7b_v5_admission_case(tmp_path)
        self._durable_t2a_anchor(store)

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                "UPDATE contingent_protective_authorizations SET state = 'TERMINAL' "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            )
            conn.commit()
        finally:
            conn.close()

        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)
        with pytest.raises(T2aBindingViolationError):
            submitter.submit(**_submit_kwargs(store))
        assert port.submit_calls == []
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            cpa = conn.execute(
                "SELECT state FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert cpa["state"] == "TERMINAL"
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "lifecycle",
        [
            {
                "state": "PARTIALLY_ACTIVE",
                "activated_quantity": 1,
                "released_quantity": 0,
                "converted_quantity": 1,
            },
            {
                "state": "PARTIALLY_ACTIVE",
                "activated_quantity": 80_000_000,
                "released_quantity": 10_000_000,
                "converted_quantity": 0,
            },
        ],
        ids=["converted-outside-converted-state", "stale-partial-release"],
    )
    def test_retry_after_any_post_claim_lifecycle_shape_blocks_before_port(
        self, tmp_path, lifecycle
    ):
        store = phase7b_v5_admission_case(tmp_path)
        self._durable_t2a_anchor(store)
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                "UPDATE contingent_protective_authorizations SET state = ?, "
                "activated_quantity = ?, released_quantity = ?, converted_quantity = ? "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'",
                (
                    lifecycle["state"],
                    lifecycle["activated_quantity"],
                    lifecycle["released_quantity"],
                    lifecycle["converted_quantity"],
                ),
            )
            conn.commit()
        finally:
            conn.close()

        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)
        with pytest.raises(T2aBindingViolationError):
            submitter.submit(**_submit_kwargs(store))
        assert port.submit_calls == []
        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            cpa = conn.execute(
                "SELECT state FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert cpa["state"] == lifecycle["state"]
        finally:
            conn.close()


class TestT2aFreshMigratedAdoptionValidatesCpaLifecycle:
    """Independent-review remediation, Finding 1 (IMPORTANT): unlike the
    replay branch just above it in `t2a_presubmit_admission` and the legacy
    fresh-admission branch below it, the migrated-schema T2a *adoption*
    branch (a fully migrated `entry_reservation` already CLAIMED by
    `Phase7BEntryReservationStore.admit_entry_reservation` -- T2a's own
    first call for it, never a replay) never called
    `_require_cpa_lifecycle_valid` before returning. The exact accepted
    repro: `admit_entry_reservation` claims the reservation (CPA CLAIMED,
    zero quantities), the CPA is then corrupted directly to TERMINAL --
    strictly before OtoSubmitter.submit is ever called for this parent at
    all -- and the first-ever submit() call must still fail closed before
    the broker port is reached, not merely after T2b's own defense-in-
    depth check."""

    def test_first_submit_after_cpa_corrupted_to_terminal_blocks_before_any_port_call(
        self, tmp_path
    ):
        store = phase7b_v5_admission_case(tmp_path)
        _admit(store)  # claims the reservation via the migrated authority; CPA is CLAIMED

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            conn.execute(
                "UPDATE contingent_protective_authorizations SET state = 'TERMINAL' "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            )
            conn.commit()
        finally:
            conn.close()

        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)
        with pytest.raises(T2aBindingViolationError):
            submitter.submit(**_submit_kwargs(store))
        assert port.submit_calls == []  # zero broker RPCs

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            expected_child_count = conn.execute(
                "SELECT COUNT(*) AS c FROM oto_expected_children"
            ).fetchone()["c"]
            assert expected_child_count == 0  # T2a never wrote its own child spec
            order_count = conn.execute("SELECT COUNT(*) AS c FROM orders").fetchone()["c"]
            assert order_count == 1  # the claimed parent remains the only order
            cpa = conn.execute(
                "SELECT state FROM contingent_protective_authorizations "
                "WHERE contingent_authorization_id = 'cpa-er-trg-1'"
            ).fetchone()
            assert cpa["state"] == "TERMINAL"  # the corruption is never silently healed
        finally:
            conn.close()
