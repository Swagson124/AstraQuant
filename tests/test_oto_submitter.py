"""Tests for tradebot.execution.oto_submitter.OtoSubmitter: the T2a ->
broker RPC -> T2b orchestration (Phase 7A, architecture review item 1).

Uses a fake OtoOrderPort — never brokers/alpaca — so these tests also
prove the orchestration stays broker-agnostic by construction, matching
this project's existing convention for OrderManager/Reconciler tests.
"""

import pytest

from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.models import (
    ExpectedChildSpec,
    ResolvedChildEvidence,
    T2bIngestionOutcome,
)
from tradebot.execution.admission.store import AdmissionStore, T2aBindingViolationError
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
                order_type="stop",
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


def _store(tmp_path) -> AdmissionStore:
    return AdmissionStore(db_path=tmp_path / "journal.sqlite3")


def _admit(store: AdmissionStore, trigger_key="trg-1") -> None:
    store.t1_decision_and_initial_reservation(
        trigger_key=trigger_key,
        trigger_type="startup_protection_sweep",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": f"er-{trigger_key}",
            "strategy_id": "spy_mean_reversion",
            "symbol": "SPY",
            "quantity_scale": 6,
            "price_scale": 2,
            "money_scale": 4,
            "original_quantity": 100_000_000,
            "max_limit_price": 25000,
            "original_notional": 250_000_0000,
            "original_risk_amount": 20_000_0000,
            "expires_at": "2026-07-20T20:00:00+00:00",
        },
    )


def test_submit_happy_path_completes_t2a_and_t2b(tmp_path):
    store = _store(tmp_path)
    _admit(store)
    port = _FakeOtoPort()
    submitter = OtoSubmitter(port=port, store=store)

    result = submitter.submit(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id="tb-parent-1",
        canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100_000_000,
        limit_price=1000,
        stop_price=500,
        time_in_force="day",
        quantity_scale=6,
        price_scale=2,
    )
    assert result.outcome == T2bIngestionOutcome.RESOLVED
    assert len(port.submit_calls) == 1

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        reservation = conn.execute(
            "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "SUBMITTED"
    finally:
        conn.close()


def test_submit_holds_no_state_beyond_t2a_when_rpc_raises(tmp_path):
    """If the broker RPC itself raises, T2a's commit already happened
    (durable), but T2b never runs — the reservation stays CLAIMED, not
    SUBMITTED, and no oto_children row is written."""
    store = _store(tmp_path)
    _admit(store)
    port = _FakeOtoPort()
    port.raise_on_submit = ConnectionError("simulated network failure")
    submitter = OtoSubmitter(port=port, store=store)

    with pytest.raises(ConnectionError):
        submitter.submit(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100_000_000,
            limit_price=1000,
            stop_price=500,
            time_in_force="day",
            quantity_scale=6,
            price_scale=2,
        )

    conn = open_connection(tmp_path / "journal.sqlite3")
    try:
        reservation = conn.execute(
            "SELECT state, claimed_client_order_id FROM entry_reservations "
            "WHERE entry_reservation_id = 'er-trg-1'"
        ).fetchone()
        assert reservation["state"] == "CLAIMED"  # T2a's durable anchor survives
        assert reservation["claimed_client_order_id"] == "tb-parent-1"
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
    store = _store(tmp_path)
    _admit(store)
    port = _FakeOtoPort()
    port.raise_on_submit = ConnectionError("response lost after broker accepted it")
    submitter = OtoSubmitter(port=port, store=store)

    with pytest.raises(ConnectionError):
        submitter.submit(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100_000_000,
            limit_price=1000,
            stop_price=500,
            time_in_force="day",
            quantity_scale=6,
            price_scale=2,
        )

    result = submitter.recover(parent_client_order_id="tb-parent-1")
    assert result is not None
    assert result.outcome == T2bIngestionOutcome.RESOLVED
    assert len(port.submit_calls) == 1  # never resubmitted


def test_recover_returns_none_when_broker_has_no_record(tmp_path):
    store = _store(tmp_path)
    _admit(store)
    port = _FakeOtoPort()  # never called submit_oto — nothing to recover
    submitter = OtoSubmitter(port=port, store=store)

    result = submitter.recover(parent_client_order_id="tb-parent-1")
    assert result is None


def test_submit_retry_after_full_success_fails_before_a_second_port_call(tmp_path):
    """A completed CPA is not a pre-submit authorization. A blind retry
    therefore fails closed in T2a instead of calling the broker port again."""
    store = _store(tmp_path)
    _admit(store)
    port = _FakeOtoPort()
    submitter = OtoSubmitter(port=port, store=store)

    first = submitter.submit(
        entry_reservation_id="er-trg-1",
        contingent_authorization_id="cpa-er-trg-1",
        parent_client_order_id="tb-parent-1",
        canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
        strategy_id="spy_mean_reversion",
        symbol="SPY",
        quantity=100_000_000,
        limit_price=1000,
        stop_price=500,
        time_in_force="day",
        quantity_scale=6,
        price_scale=2,
    )
    with pytest.raises(T2aBindingViolationError):
        submitter.submit(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100_000_000,
            limit_price=1000,
            stop_price=500,
            time_in_force="day",
            quantity_scale=6,
            price_scale=2,
        )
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

    def _durable_t2a_anchor(self, store: AdmissionStore) -> None:
        _admit(store)
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=ExpectedChildSpec(
                parent_client_order_id="tb-parent-1",
                symbol="SPY",
                max_quantity=100_000_000,
                quantity_scale=6,
                stop_price=500,
                price_scale=2,
                order_type="stop",
                time_in_force="day",
            ),
        )

    def test_exact_retry_after_lost_response_completes_via_one_port_call(self, tmp_path):
        store = _store(tmp_path)
        self._durable_t2a_anchor(store)
        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)

        result = submitter.submit(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100_000_000,
            limit_price=1000,
            stop_price=500,
            time_in_force="day",
            quantity_scale=6,
            price_scale=2,
        )
        assert result.outcome == T2bIngestionOutcome.RESOLVED
        assert len(port.submit_calls) == 1

    def test_conflicting_quantity_retry_blocks_before_any_port_call(self, tmp_path):
        store = _store(tmp_path)
        self._durable_t2a_anchor(store)
        port = _FakeOtoPort()
        submitter = OtoSubmitter(port=port, store=store)

        with pytest.raises(T2aBindingViolationError):
            submitter.submit(
                entry_reservation_id="er-trg-1",
                contingent_authorization_id="cpa-er-trg-1",
                parent_client_order_id="tb-parent-1",
                canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                # 1000 shares -- conflicts with the durable 100-share anchor.
                quantity=1_000_000_000,
                limit_price=1000,
                stop_price=500,
                time_in_force="day",
                quantity_scale=6,
                price_scale=2,
            )

        assert port.submit_calls == []  # the broker RPC was never attempted

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            order = conn.execute(
                "SELECT quantity FROM orders WHERE client_order_id = 'tb-parent-1'"
            ).fetchone()
            assert order["quantity"] == 100.0  # never overwritten by the conflicting retry
            reservation = conn.execute(
                "SELECT state FROM entry_reservations WHERE entry_reservation_id = 'er-trg-1'"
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

    def _durable_t2a_anchor(self, store: AdmissionStore) -> None:
        _admit(store)
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=ExpectedChildSpec(
                parent_client_order_id="tb-parent-1",
                symbol="SPY",
                max_quantity=100_000_000,
                quantity_scale=6,
                stop_price=500,
                price_scale=2,
                order_type="stop",
                time_in_force="day",
            ),
        )

    def test_retry_after_cpa_parent_binding_corrupted_to_null_blocks_before_any_port_call(
        self, tmp_path
    ):
        store = _store(tmp_path)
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
            submitter.submit(
                entry_reservation_id="er-trg-1",
                contingent_authorization_id="cpa-er-trg-1",
                parent_client_order_id="tb-parent-1",
                canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                quantity=100_000_000,
                limit_price=1000,
                stop_price=500,
                time_in_force="day",
                quantity_scale=6,
                price_scale=2,
            )

        assert port.submit_calls == []  # zero broker RPCs

        conn = open_connection(tmp_path / "journal.sqlite3")
        try:
            order = conn.execute(
                "SELECT quantity FROM orders WHERE client_order_id = 'tb-parent-1'"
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

    def _durable_t2a_anchor(self, store: AdmissionStore) -> None:
        _admit(store)
        store.t2a_presubmit_admission(
            entry_reservation_id="er-trg-1",
            contingent_authorization_id="cpa-er-trg-1",
            parent_client_order_id="tb-parent-1",
            canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
            strategy_id="spy_mean_reversion",
            symbol="SPY",
            quantity=100.0,
            limit_price=10.00,
            time_in_force="day",
            expected_child=ExpectedChildSpec(
                parent_client_order_id="tb-parent-1",
                symbol="SPY",
                max_quantity=100_000_000,
                quantity_scale=6,
                stop_price=500,
                price_scale=2,
                order_type="stop",
                time_in_force="day",
            ),
        )

    def test_retry_after_cpa_state_corrupted_to_terminal_blocks_before_any_port_call(
        self, tmp_path
    ):
        store = _store(tmp_path)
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
            submitter.submit(
                entry_reservation_id="er-trg-1",
                contingent_authorization_id="cpa-er-trg-1",
                parent_client_order_id="tb-parent-1",
                canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                quantity=100_000_000,
                limit_price=1000,
                stop_price=500,
                time_in_force="day",
                quantity_scale=6,
                price_scale=2,
            )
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
        store = _store(tmp_path)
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
            submitter.submit(
                entry_reservation_id="er-trg-1",
                contingent_authorization_id="cpa-er-trg-1",
                parent_client_order_id="tb-parent-1",
                canonical_identity="spy_mean_reversion|SPY|buy|2026-07-19T13:45:00+00:00",
                strategy_id="spy_mean_reversion",
                symbol="SPY",
                quantity=100_000_000,
                limit_price=1000,
                stop_price=500,
                time_in_force="day",
                quantity_scale=6,
                price_scale=2,
            )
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
