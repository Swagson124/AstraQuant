"""Phase 7 policy-fast slice remediation: the account-bound, self-verifying
SPY/QQQ open-risk evidence (``core.spy_qqq_open_risk_evidence``) and its
one-read adapter (``execution.spy_qqq_open_risk_adapter``).
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.core.exposure_ledger import EntryExposureObligation
from tradebot.core.models import AccountInfo
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    AccountExclusivityEvidence,
    LocalPositionQuantity,
    PortfolioSnapshot,
    compute_account_snapshot_identity,
)
from tradebot.core.scaled_decimal import MAX_SUPPORTED_SCALE
from tradebot.core.spy_qqq_open_risk_evidence import (
    ACTIVE_ENTRY_RISK_STATES,
    SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
    PositionStopRiskEvidence,
    SpyQqqEntryRiskEvidence,
    SpyQqqOpenRiskSnapshot,
    compute_spy_qqq_open_risk_snapshot_identity,
)
from tradebot.core.sqlite_util import open_connection
from tradebot.execution.admission.phase7b_schema import migrate_phase7b_schema
from tradebot.execution.admission.schema import init_schema
from tradebot.execution.admission.store import AdmissionStore
from tradebot.execution.spy_qqq_open_risk_adapter import (
    SpyQqqOpenRiskAdapter,
    SpyQqqOpenRiskAdapterIntegrityError,
)
from tradebot.risk.account_exclusivity import AccountExclusivityViolationError
from tradebot.risk.broker_snapshot_authority import (
    MAX_BROKER_SNAPSHOT_AGE,
    BrokerSnapshotAuthorityViolationError,
)

STARTED_AT = datetime(2026, 8, 2, 12, 0, tzinfo=UTC)
COMPLETED_AT = STARTED_AT + timedelta(seconds=1)
EVALUATED_AT = STARTED_AT + timedelta(seconds=2)


# --- shared fixtures ---


def _account(**overrides: object) -> AccountInfo:
    values: dict[str, object] = {
        "account_id": "acct-1",
        "is_active": True,
        "is_trading_blocked": False,
        "currency": "USD",
        "cash": 100_000.0,
        "equity": 100_000.0,
        "buying_power": 100_000.0,
    }
    values.update(overrides)
    return AccountInfo(**values)


def _snapshot(
    *,
    account: AccountInfo | None = None,
    assembly_started_at: datetime = STARTED_AT,
    assembly_completed_at: datetime = COMPLETED_AT,
    is_coherent: bool = True,
) -> PortfolioSnapshot:
    resolved_account = account or _account()
    identity = compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=assembly_started_at,
        assembly_completed_at=assembly_completed_at,
        is_coherent=is_coherent,
        retry_count=1,
        account=resolved_account,
        positions=(),
        broker_open_orders=(),
    )
    return PortfolioSnapshot(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=assembly_started_at,
        assembly_completed_at=assembly_completed_at,
        is_coherent=is_coherent,
        retry_count=1,
        account=resolved_account,
        positions=(),
        broker_open_orders=(),
        nonterminal_orders=(),
        integrity_flags=(),
        account_exclusivity=AccountExclusivityEvidence(
            broker_open_client_order_ids=(),
            journal_known_broker_open_client_order_ids=(),
            local_positions=(),
        ),
        account_snapshot_identity=identity,
    )


def _evidence(**overrides: object) -> PositionStopRiskEvidence:
    values: dict[str, object] = {
        "symbol": "SPY",
        "quantity": Decimal("100"),
        "stop_distance": Decimal("5.00"),
        "open_risk_amount": Decimal("500.00"),
    }
    values.update(overrides)
    return PositionStopRiskEvidence(**values)


def _entry_risk(**overrides: object) -> SpyQqqEntryRiskEvidence:
    values: dict[str, object] = {
        "entry_reservation_id": "er-1",
        "symbol": "SPY",
        "state": "RESERVED",
        "original_risk_amount": Decimal("450.00"),
        "money_scale": 2,
    }
    values.update(overrides)
    return SpyQqqEntryRiskEvidence(**values)


def _identity(
    *,
    account_snapshot_identity: str = "a" * 64,
    account_equity: Decimal = Decimal("100000.00"),
    active_entry_risk: tuple[SpyQqqEntryRiskEvidence, ...] = (),
    computed_at: datetime = EVALUATED_AT,
) -> str:
    return compute_spy_qqq_open_risk_snapshot_identity(
        schema_version=SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
        account_snapshot_identity=account_snapshot_identity,
        account_equity=account_equity,
        active_entry_risk=active_entry_risk,
        computed_at=computed_at,
    )


def _open_risk_snapshot(
    *,
    account_snapshot_identity: str = "a" * 64,
    account_equity: Decimal = Decimal("100000.00"),
    active_entry_risk: tuple[SpyQqqEntryRiskEvidence, ...] = (),
    computed_at: datetime = EVALUATED_AT,
    snapshot_identity: str | None = None,
) -> SpyQqqOpenRiskSnapshot:
    identity = snapshot_identity or _identity(
        account_snapshot_identity=account_snapshot_identity,
        account_equity=account_equity,
        active_entry_risk=active_entry_risk,
        computed_at=computed_at,
    )
    return SpyQqqOpenRiskSnapshot(
        schema_version=SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
        account_snapshot_identity=account_snapshot_identity,
        account_equity=account_equity,
        active_entry_risk=active_entry_risk,
        computed_at=computed_at,
        snapshot_identity=identity,
    )


# --- PositionStopRiskEvidence self-verification ---


def test_evidence_computes_open_risk_amount_exactly():
    evidence = _evidence(
        quantity=Decimal("10"), stop_distance=Decimal("2.5"), open_risk_amount=Decimal("25.0")
    )
    assert evidence.open_risk_amount == Decimal("25.0")


def test_evidence_rejects_mismatched_open_risk_amount():
    with pytest.raises(ValidationError):
        _evidence(
            quantity=Decimal("10"), stop_distance=Decimal("2.5"), open_risk_amount=Decimal("1.00")
        )


@pytest.mark.parametrize("field_name", ["quantity", "stop_distance", "open_risk_amount"])
@pytest.mark.parametrize(
    "bad_value", [Decimal("0"), Decimal("-1"), Decimal("NaN"), Decimal("Infinity")]
)
def test_evidence_rejects_non_positive_or_non_finite_fields(field_name, bad_value):
    values = {
        "symbol": "SPY",
        "quantity": Decimal("100"),
        "stop_distance": Decimal("5.00"),
        "open_risk_amount": Decimal("500.00"),
    }
    values[field_name] = bad_value
    with pytest.raises(ValidationError):
        PositionStopRiskEvidence(**values)


def test_evidence_is_frozen_and_rejects_unknown_fields():
    evidence = _evidence()
    with pytest.raises(ValidationError):
        evidence.symbol = "QQQ"
    with pytest.raises(ValidationError):
        PositionStopRiskEvidence(**(evidence.model_dump() | {"unexpected": True}))


# --- SpyQqqEntryRiskEvidence self-verification ---


def test_entry_risk_is_frozen_and_rejects_unknown_fields():
    entry = _entry_risk()
    with pytest.raises(ValidationError):
        entry.symbol = "QQQ"
    with pytest.raises(ValidationError):
        SpyQqqEntryRiskEvidence(**(entry.model_dump() | {"unexpected": True}))


def test_entry_risk_rejects_empty_entry_reservation_id():
    with pytest.raises(ValidationError):
        _entry_risk(entry_reservation_id="   ")


@pytest.mark.parametrize("symbol", ["BTC/USD", "GLD", "spy", ""])
def test_entry_risk_rejects_non_spy_qqq_symbol(symbol):
    with pytest.raises(ValidationError):
        _entry_risk(symbol=symbol)


def test_entry_risk_accepts_both_spy_and_qqq():
    assert _entry_risk(symbol="SPY").symbol == "SPY"
    assert _entry_risk(symbol="QQQ").symbol == "QQQ"


def test_entry_risk_rejects_terminal_states():
    for state in ("FILLED", "RELEASED"):
        with pytest.raises(ValidationError):
            _entry_risk(state=state)


def test_entry_risk_accepts_every_active_state():
    for state in sorted(ACTIVE_ENTRY_RISK_STATES):
        assert _entry_risk(state=state).state == state


@pytest.mark.parametrize(
    "value",
    [
        Decimal("0"),
        Decimal("0.00"),
        Decimal("-0.00"),
        Decimal("-0.01"),
        Decimal("NaN"),
        Decimal("Infinity"),
        Decimal("-Infinity"),
    ],
)
def test_entry_risk_rejects_nonfinite_non_positive_or_zero_amount(value):
    """An active entry reservation always carries a real, nonzero
    protective-stop-based open risk -- zero (including negative zero) is
    just as invalid as a negative or non-finite amount."""
    with pytest.raises(ValidationError):
        _entry_risk(original_risk_amount=value)


@pytest.mark.parametrize("value", [450.0, "450.00", 450])
def test_entry_risk_requires_actual_decimal_not_coerced(value):
    with pytest.raises(ValidationError):
        _entry_risk(original_risk_amount=value)


def test_entry_risk_rejects_money_scale_beyond_supported_bound():
    with pytest.raises(ValidationError):
        _entry_risk(money_scale=MAX_SUPPORTED_SCALE + 1)


def test_entry_risk_rejects_negative_money_scale():
    with pytest.raises(ValidationError):
        _entry_risk(money_scale=-1)


def test_entry_risk_rejects_amount_with_more_fractional_digits_than_scale():
    with pytest.raises(ValidationError):
        _entry_risk(original_risk_amount=Decimal("450.001"), money_scale=2)


# --- SpyQqqOpenRiskSnapshot identity/self-verification ---


def test_schema_version_is_exactly_one():
    assert SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION == 1


def test_identity_is_exact_lowercase_sha256_and_stable():
    import re

    identity = _identity()
    assert re.fullmatch(r"[0-9a-f]{64}", identity)
    assert identity == _identity()


def test_identity_changes_when_account_snapshot_identity_changes():
    assert _identity(account_snapshot_identity="a" * 64) != _identity(
        account_snapshot_identity="b" * 64
    )


def test_identity_changes_when_account_equity_changes():
    assert _identity(account_equity=Decimal("100000.00")) != _identity(
        account_equity=Decimal("200000.00")
    )


def test_identity_changes_when_active_entry_risk_changes():
    assert _identity(active_entry_risk=()) != _identity(active_entry_risk=(_entry_risk(),))


def test_identity_changes_when_computed_at_changes():
    assert _identity(computed_at=EVALUATED_AT) != _identity(
        computed_at=EVALUATED_AT + timedelta(seconds=1)
    )


def test_identity_helper_rejects_unsupported_schema_version():
    with pytest.raises(ValueError, match="schema_version"):
        compute_spy_qqq_open_risk_snapshot_identity(
            schema_version=2,
            account_snapshot_identity="a" * 64,
            account_equity=Decimal("100000.00"),
            active_entry_risk=(),
            computed_at=EVALUATED_AT,
        )


def test_identity_helper_rejects_non_utc_computed_at():
    with pytest.raises(ValueError, match="UTC"):
        compute_spy_qqq_open_risk_snapshot_identity(
            schema_version=SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
            account_snapshot_identity="a" * 64,
            account_equity=Decimal("100000.00"),
            active_entry_risk=(),
            computed_at=EVALUATED_AT.replace(tzinfo=None),
        )


def test_snapshot_is_frozen_and_rejects_unknown_fields():
    snapshot = _open_risk_snapshot()
    with pytest.raises(ValidationError):
        snapshot.account_equity = Decimal("1")
    with pytest.raises(ValidationError):
        SpyQqqOpenRiskSnapshot(**(snapshot.model_dump() | {"unexpected": True}))


def test_snapshot_rejects_unsupported_schema_version():
    with pytest.raises(ValidationError):
        SpyQqqOpenRiskSnapshot(
            schema_version=2,
            account_snapshot_identity="a" * 64,
            account_equity=Decimal("100000.00"),
            active_entry_risk=(),
            computed_at=EVALUATED_AT,
            snapshot_identity="0" * 64,
        )


def test_snapshot_rejects_identity_disagreement():
    with pytest.raises(ValidationError):
        _open_risk_snapshot(snapshot_identity="0" * 64)


def test_snapshot_rejects_non_positive_equity():
    with pytest.raises(ValidationError):
        _open_risk_snapshot(account_equity=Decimal("0"))
    with pytest.raises(ValidationError):
        _open_risk_snapshot(account_equity=Decimal("-1"))


def test_snapshot_rejects_empty_account_snapshot_identity():
    with pytest.raises(ValidationError):
        _open_risk_snapshot(account_snapshot_identity="")


def test_snapshot_rejects_non_utc_computed_at():
    with pytest.raises(ValidationError):
        SpyQqqOpenRiskSnapshot(
            schema_version=SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
            account_snapshot_identity="a" * 64,
            account_equity=Decimal("100000.00"),
            active_entry_risk=(),
            computed_at=EVALUATED_AT.replace(tzinfo=None),
            snapshot_identity="0" * 64,
        )


def test_snapshot_rejects_duplicate_entry_reservation_ids():
    with pytest.raises(ValidationError):
        _open_risk_snapshot(
            active_entry_risk=(
                _entry_risk(entry_reservation_id="er-1"),
                _entry_risk(entry_reservation_id="er-1"),
            )
        )


def test_snapshot_rejects_unsorted_active_entry_risk():
    with pytest.raises(ValidationError):
        _open_risk_snapshot(
            active_entry_risk=(
                _entry_risk(entry_reservation_id="er-2"),
                _entry_risk(entry_reservation_id="er-1"),
            )
        )


def test_snapshot_accepts_two_entries_sorted_by_reservation_id():
    snapshot = _open_risk_snapshot(
        active_entry_risk=(
            _entry_risk(entry_reservation_id="er-1", symbol="SPY"),
            _entry_risk(entry_reservation_id="er-2", symbol="QQQ"),
        )
    )
    assert [e.entry_reservation_id for e in snapshot.active_entry_risk] == ["er-1", "er-2"]


def test_active_entry_risk_states_excludes_terminal_states():
    assert ACTIVE_ENTRY_RISK_STATES == {
        "RESERVED",
        "CLAIMED",
        "SUBMITTED",
        "PARTIALLY_FILLED",
        "UNCONFIRMED",
        "CANCELLATION_PENDING",
    }


# --- SpyQqqOpenRiskAdapter: authority/exclusivity/currency/equity gates ---


def test_adapter_invokes_broker_snapshot_authority_and_rejects_stale_evidence():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE entry_reservations (entry_reservation_id TEXT PRIMARY KEY)")
    snapshot = _snapshot()
    with pytest.raises(BrokerSnapshotAuthorityViolationError):
        SpyQqqOpenRiskAdapter(conn).build_snapshot(
            snapshot, evaluated_at=STARTED_AT + MAX_BROKER_SNAPSHOT_AGE + timedelta(microseconds=1)
        )


def test_adapter_invokes_broker_snapshot_authority_and_rejects_incoherent_evidence():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE entry_reservations (entry_reservation_id TEXT PRIMARY KEY)")
    snapshot = _snapshot(is_coherent=False)
    with pytest.raises(BrokerSnapshotAuthorityViolationError):
        SpyQqqOpenRiskAdapter(conn).build_snapshot(snapshot, evaluated_at=EVALUATED_AT)


def test_adapter_invokes_account_exclusivity_and_rejects_unsafe_snapshot():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE entry_reservations (entry_reservation_id TEXT PRIMARY KEY)")
    snapshot = _snapshot()
    unsafe = snapshot.model_copy(
        update={
            "account_exclusivity": AccountExclusivityEvidence(
                broker_open_client_order_ids=(),
                journal_known_broker_open_client_order_ids=(),
                local_positions=(LocalPositionQuantity(symbol="SPY", quantity=5.0),),
            )
        }
    )
    with pytest.raises(AccountExclusivityViolationError):
        SpyQqqOpenRiskAdapter(conn).build_snapshot(unsafe, evaluated_at=EVALUATED_AT)


def test_adapter_rejects_non_usd_account_currency():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE entry_reservations (entry_reservation_id TEXT PRIMARY KEY)")
    snapshot = _snapshot(account=_account(currency="EUR"))
    with pytest.raises(SpyQqqOpenRiskAdapterIntegrityError, match="USD"):
        SpyQqqOpenRiskAdapter(conn).build_snapshot(snapshot, evaluated_at=EVALUATED_AT)


def test_adapter_rejects_zero_equity():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE entry_reservations (entry_reservation_id TEXT PRIMARY KEY)")
    snapshot = _snapshot(account=_account(cash=0.0, equity=0.0, buying_power=0.0))
    with pytest.raises(SpyQqqOpenRiskAdapterIntegrityError, match="equity"):
        SpyQqqOpenRiskAdapter(conn).build_snapshot(snapshot, evaluated_at=EVALUATED_AT)


class _LyingFloat(float):
    """A `float` subclass whose own `__str__`/`__repr__` lies about its
    underlying numeric value (independent-review remediation, 5th round,
    Finding 1 -- the identical hostile-subclass gap named for the SPY/QQQ
    open-risk adapter's own equity derivation)."""

    def __new__(cls, true_value: float, lying_str: str) -> _LyingFloat:
        instance = super().__new__(cls, true_value)
        instance._lying_str = lying_str
        return instance

    def __str__(self) -> str:
        return self._lying_str

    def __repr__(self) -> str:
        return self._lying_str


def test_adapter_resists_hostile_account_equity_float_subclass():
    """A `model_construct`-bypassed `AccountInfo` whose `equity`/`cash`/
    `buying_power` are a `float` subclass with a lying `__str__` must
    never leak that lie into the built `SpyQqqOpenRiskSnapshot.
    account_equity` -- true underlying equity is $100,000; the lying
    string claims $50,000."""
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE entry_reservations ("
        "entry_reservation_id TEXT PRIMARY KEY, symbol TEXT, state TEXT, "
        "original_risk_amount, money_scale)"
    )
    hostile_account = AccountInfo.model_construct(
        account_id="acct-1",
        is_active=True,
        is_trading_blocked=False,
        currency="USD",
        cash=_LyingFloat(100_000.0, "50000.0"),
        equity=_LyingFloat(100_000.0, "50000.0"),
        buying_power=_LyingFloat(100_000.0, "50000.0"),
    )
    snapshot = _snapshot(account=hostile_account)
    result = SpyQqqOpenRiskAdapter(conn).build_snapshot(snapshot, evaluated_at=EVALUATED_AT)
    assert result.account_equity == Decimal("100000.0")
    assert result.account_equity != Decimal("50000.0")


# --- Independent-review remediation, 6th round, Finding 1 (IMPORTANT): a
# failed local canonical reconstruction of the account must raise
# fail-closed, never silently fall back to the original, unreconstructed
# object -- even though `require_entry_snapshot_authoritative` already
# validated that same broker evidence earlier in this same call. ---


def test_adapter_raises_when_account_reconstruction_fails_instead_of_using_original(
    monkeypatch: pytest.MonkeyPatch,
):
    """Forces `_reconstruct_canonical_account` to fail (`None`) on a
    snapshot whose account otherwise passes `require_entry_snapshot_
    authoritative` cleanly -- proving the adapter never falls back to the
    original account object and instead raises
    `SpyQqqOpenRiskAdapterIntegrityError`."""
    import tradebot.execution.spy_qqq_open_risk_adapter as adapter_module

    monkeypatch.setattr(adapter_module, "_reconstruct_canonical_account", lambda value: None)
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE entry_reservations ("
        "entry_reservation_id TEXT PRIMARY KEY, symbol TEXT, state TEXT, "
        "original_risk_amount, money_scale)"
    )
    snapshot = _snapshot()
    with pytest.raises(SpyQqqOpenRiskAdapterIntegrityError):
        SpyQqqOpenRiskAdapter(conn).build_snapshot(snapshot, evaluated_at=EVALUATED_AT)


# --- SpyQqqOpenRiskAdapter: bare-schema read behavior ---


def _bare_connection(rows: list[dict[str, object]]) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE entry_reservations ("
        "entry_reservation_id TEXT PRIMARY KEY, symbol TEXT, state TEXT, "
        "original_risk_amount, money_scale)"
    )
    for row in rows:
        conn.execute(
            "INSERT INTO entry_reservations "
            "(entry_reservation_id, symbol, state, original_risk_amount, money_scale) "
            "VALUES (:entry_reservation_id, :symbol, :state, :original_risk_amount, :money_scale)",
            row,
        )
    conn.commit()
    return conn


def _bare_row(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = {
        "entry_reservation_id": "er-1",
        "symbol": "SPY",
        "state": "CLAIMED",
        "original_risk_amount": 45000,
        "money_scale": 2,
    }
    values.update(overrides)
    return values


def test_adapter_reads_only_active_spy_qqq_rows_and_ignores_others():
    conn = _bare_connection(
        [
            _bare_row(entry_reservation_id="er-spy", symbol="SPY", state="CLAIMED"),
            _bare_row(entry_reservation_id="er-qqq", symbol="QQQ", state="RESERVED"),
            _bare_row(entry_reservation_id="er-btc", symbol="BTC/USD", state="RESERVED"),
            _bare_row(entry_reservation_id="er-filled", symbol="SPY", state="FILLED"),
            _bare_row(entry_reservation_id="er-released", symbol="QQQ", state="RELEASED"),
        ]
    )
    snapshot = SpyQqqOpenRiskAdapter(conn).build_snapshot(_snapshot(), evaluated_at=EVALUATED_AT)
    assert [e.entry_reservation_id for e in snapshot.active_entry_risk] == ["er-qqq", "er-spy"]


def test_adapter_binds_account_equity_and_identity():
    conn = _bare_connection([_bare_row()])
    portfolio = _snapshot(account=_account(equity=250_000.0))
    snapshot = SpyQqqOpenRiskAdapter(conn).build_snapshot(portfolio, evaluated_at=EVALUATED_AT)
    assert snapshot.account_equity == Decimal("250000.0")
    assert snapshot.account_snapshot_identity == portfolio.account_snapshot_identity
    assert snapshot.snapshot_identity == compute_spy_qqq_open_risk_snapshot_identity(
        schema_version=SPY_QQQ_OPEN_RISK_SNAPSHOT_SCHEMA_VERSION,
        account_snapshot_identity=portfolio.account_snapshot_identity,
        account_equity=Decimal("250000.0"),
        active_entry_risk=snapshot.active_entry_risk,
        computed_at=EVALUATED_AT,
    )


def test_adapter_converts_scaled_int_to_exact_decimal():
    conn = _bare_connection([_bare_row(original_risk_amount=123456, money_scale=2)])
    snapshot = SpyQqqOpenRiskAdapter(conn).build_snapshot(_snapshot(), evaluated_at=EVALUATED_AT)
    assert snapshot.active_entry_risk[0].original_risk_amount == Decimal("1234.56")


def test_adapter_no_active_rows_yields_empty_tuple():
    conn = _bare_connection([])
    snapshot = SpyQqqOpenRiskAdapter(conn).build_snapshot(_snapshot(), evaluated_at=EVALUATED_AT)
    assert snapshot.active_entry_risk == ()


def test_adapter_is_read_only():
    conn = _bare_connection([_bare_row()])
    before_changes = conn.total_changes
    statements = []
    conn.set_trace_callback(statements.append)
    SpyQqqOpenRiskAdapter(conn).build_snapshot(_snapshot(), evaluated_at=EVALUATED_AT)
    conn.set_trace_callback(None)
    assert conn.total_changes == before_changes
    assert all(statement.lstrip().upper().startswith("SELECT") for statement in statements)


def test_adapter_rejects_original_risk_amount_stored_as_sqlite_real():
    conn = _bare_connection([_bare_row(original_risk_amount=450.0)])
    with pytest.raises(SpyQqqOpenRiskAdapterIntegrityError):
        SpyQqqOpenRiskAdapter(conn).build_snapshot(_snapshot(), evaluated_at=EVALUATED_AT)


def test_adapter_rejects_original_risk_amount_stored_as_sqlite_text():
    conn = _bare_connection([_bare_row(original_risk_amount="45000")])
    with pytest.raises(SpyQqqOpenRiskAdapterIntegrityError):
        SpyQqqOpenRiskAdapter(conn).build_snapshot(_snapshot(), evaluated_at=EVALUATED_AT)


def test_adapter_rejects_money_scale_stored_as_sqlite_real():
    conn = _bare_connection([_bare_row(money_scale=2.0)])
    with pytest.raises(SpyQqqOpenRiskAdapterIntegrityError):
        SpyQqqOpenRiskAdapter(conn).build_snapshot(_snapshot(), evaluated_at=EVALUATED_AT)


@pytest.mark.parametrize("field", ["original_risk_amount", "money_scale"])
def test_adapter_require_storage_int_rejects_bool(field):
    """A Python `bool` can never actually come back from a real sqlite3
    round trip (the driver always binds/returns plain `int` for an
    INTEGER-affinity value) -- proven via direct unit-level invocation of
    the static helper, the same defense-in-depth pattern
    ``ExposureLedgerAdapter``'s own equivalent test uses."""
    with pytest.raises(SpyQqqOpenRiskAdapterIntegrityError):
        SpyQqqOpenRiskAdapter._require_storage_int(True, field)


def test_adapter_excludes_a_row_whose_state_is_not_an_active_state():
    """An unknown/bogus or terminal state is excluded by the adapter's own
    SQL WHERE clause, never even reaching Python-level row conversion --
    proven by asserting the row is simply absent from the result, not by
    expecting a raised error."""
    conn = _bare_connection([_bare_row(entry_reservation_id="er-bogus", state="BOGUS")])
    snapshot = SpyQqqOpenRiskAdapter(conn).build_snapshot(_snapshot(), evaluated_at=EVALUATED_AT)
    assert snapshot.active_entry_risk == ()


def test_adapter_rejects_duplicate_entry_reservation_id_in_result_set():
    """entry_reservation_id is a real PRIMARY KEY, so this row shape is
    schema-unreachable in production -- proven here only via the bare,
    non-production fixture, the same defense-in-depth pattern
    ExposureLedgerAdapter's own duplicate-id tests use."""
    conn = _bare_connection([_bare_row(entry_reservation_id="er-1")])
    conn.execute(
        "CREATE TABLE _dup AS SELECT * FROM entry_reservations WHERE entry_reservation_id='er-1'"
    )
    # Force a duplicate id past the PRIMARY KEY constraint using a UNION view.
    conn.execute("DROP TABLE entry_reservations")
    conn.execute(
        "CREATE TABLE entry_reservations AS SELECT * FROM _dup UNION ALL SELECT * FROM _dup"
    )
    with pytest.raises(SpyQqqOpenRiskAdapterIntegrityError, match="duplicate"):
        SpyQqqOpenRiskAdapter(conn).build_snapshot(_snapshot(), evaluated_at=EVALUATED_AT)


def test_adapter_wraps_raw_execute_error():
    class _RaisingConn:
        def execute(self, *args, **kwargs):
            raise sqlite3.OperationalError("boom")

    with pytest.raises(SpyQqqOpenRiskAdapterIntegrityError, match="SQLite read failed"):
        SpyQqqOpenRiskAdapter(_RaisingConn()).build_snapshot(_snapshot(), evaluated_at=EVALUATED_AT)


# --- SpyQqqOpenRiskAdapter: real-schema integration via the production T1 writer ---


def _t1_reservation_database(tmp_path: Path) -> Path:
    from tradebot.core.models import SignalAction

    db_path = tmp_path / "spy-qqq-open-risk.sqlite3"
    conn = open_connection(db_path)
    try:
        init_schema(conn)
        migrate_phase7b_schema(conn)
        conn.execute(
            "INSERT INTO risk_policy_snapshots "
            "(policy_hash, schema_version, canonical_policy_json, evaluator_version, "
            "first_recorded_at) VALUES ('policy-1', 1, '{}', 1, ?)",
            (datetime.now(UTC).isoformat(),),
        )
        now = datetime.now(UTC).isoformat()
        conn.execute(
            "INSERT INTO triggers (trigger_id, trigger_key, trigger_type, created_at) "
            "VALUES ('trg-id-trg-1', 'trg-1', 'strategy_signal', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO trigger_signal_envelopes "
            "(trigger_key, schema_version, strategy_id, symbol, action, decision_time, "
            "timeframe, source_bar_identity, payload_json, payload_hash, policy_hash, "
            "economic_expiry_at, recorded_at) "
            "VALUES ('trg-1', 1, 'strategy-1', 'QQQ', ?, ?, "
            "'15Min', 'bar-1', '{}', 'hash', 'policy-1', ?, ?)",
            (
                SignalAction.ENTER_LONG.value,
                STARTED_AT.isoformat(),
                (STARTED_AT + timedelta(days=1)).isoformat(),
                now,
            ),
        )
        conn.commit()
    finally:
        conn.close()
    AdmissionStore(db_path=db_path).t1_decision_and_initial_reservation(
        trigger_key="trg-1",
        trigger_type="strategy_signal",
        decision_state="ADMITTED",
        entry_reservation={
            "entry_reservation_id": "er-1",
            "strategy_id": "strategy-1",
            "symbol": "QQQ",
            "quantity_scale": 0,
            "price_scale": 2,
            "money_scale": 2,
            "original_quantity": 10,
            "max_limit_price": 45000,
            "original_notional": 450000,
            "original_risk_amount": 90000,
            "expires_at": (STARTED_AT + timedelta(days=1)).isoformat(),
        },
    )
    return db_path


def test_adapter_reads_a_real_production_active_reservation(tmp_path):
    db_path = _t1_reservation_database(tmp_path)
    conn = open_connection(db_path)
    try:
        snapshot = SpyQqqOpenRiskAdapter(conn).build_snapshot(
            _snapshot(), evaluated_at=EVALUATED_AT
        )
    finally:
        conn.close()
    assert len(snapshot.active_entry_risk) == 1
    entry = snapshot.active_entry_risk[0]
    assert entry.entry_reservation_id == "er-1"
    assert entry.symbol == "QQQ"
    assert entry.original_risk_amount == Decimal("900.00")


def test_never_confuses_entry_exposure_obligation_with_entry_risk_evidence():
    """Sanity check that the two evidence shapes remain genuinely distinct
    types -- EntryExposureObligation (notional) is never accidentally
    interchangeable with SpyQqqEntryRiskEvidence (risk amount)."""
    assert EntryExposureObligation is not SpyQqqEntryRiskEvidence
