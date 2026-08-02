"""Phase 7B Slice 7 account-exclusivity evidence and new-entry gate."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.brokers.base import BrokerInterface, HealthCheckResult
from tradebot.core.models import (
    AccountInfo,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    TimeInForce,
)
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    AccountExclusivityEvidence,
    LocalPositionQuantity,
    PortfolioSnapshot,
    compute_account_snapshot_identity,
)
from tradebot.core.position_reconstruction import POSITION_QUANTITY_EPSILON
from tradebot.execution.journal import OrderJournal
from tradebot.execution.portfolio_adapter import PortfolioAdapter
from tradebot.risk.account_exclusivity import (
    AccountExclusivityFindingKind,
    AccountExclusivityViolationError,
    evaluate_account_exclusivity,
    require_entry_safe,
)

NOW = datetime(2026, 8, 1, 20, 0, tzinfo=UTC)


def _account() -> AccountInfo:
    return AccountInfo(
        account_id="acct-1",
        is_active=True,
        is_trading_blocked=False,
        currency="USD",
        cash=100_000.0,
        equity=100_000.0,
        buying_power=100_000.0,
    )


def _position(symbol: str = "SPY", quantity: float = 10.0) -> Position:
    return Position(
        symbol=symbol,
        quantity=quantity,
        avg_entry_price=450.0,
        current_price=455.0,
    )


def _local(symbol: str = "SPY", quantity: float = 10.0) -> LocalPositionQuantity:
    return LocalPositionQuantity(symbol=symbol, quantity=quantity)


def _broker_open_order(client_order_id: str) -> Order:
    return Order(
        client_order_id=client_order_id,
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=1.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        status=OrderStatus.SUBMITTED,
        broker_order_id=f"broker-{client_order_id}",
    )


def _snapshot(
    *,
    coherent: bool = True,
    positions: tuple[Position, ...] = (_position(),),
    broker_ids: tuple[str, ...] = (),
    known_ids: tuple[str, ...] = (),
    local_positions: tuple[LocalPositionQuantity, ...] = (_local(),),
    evidence: AccountExclusivityEvidence | None = None,
) -> PortfolioSnapshot:
    account = _account()
    broker_open_orders = tuple(_broker_open_order(identifier) for identifier in broker_ids)
    account_snapshot_identity = compute_account_snapshot_identity(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=NOW,
        assembly_completed_at=NOW,
        is_coherent=coherent,
        retry_count=1,
        account=account,
        positions=positions,
        broker_open_orders=broker_open_orders,
    )
    return PortfolioSnapshot(
        schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
        assembly_started_at=NOW,
        assembly_completed_at=NOW,
        is_coherent=coherent,
        retry_count=1,
        account=account,
        positions=positions,
        broker_open_orders=broker_open_orders,
        nonterminal_orders=broker_open_orders,
        integrity_flags=(),
        account_exclusivity=evidence
        or AccountExclusivityEvidence(
            broker_open_client_order_ids=broker_ids,
            journal_known_broker_open_client_order_ids=known_ids,
            local_positions=local_positions,
        ),
        account_snapshot_identity=account_snapshot_identity,
    )


def _kinds(snapshot: PortfolioSnapshot) -> tuple[AccountExclusivityFindingKind, ...]:
    return tuple(finding.kind for finding in evaluate_account_exclusivity(snapshot).findings)


def test_clean_coherent_snapshot_is_entry_safe():
    result = evaluate_account_exclusivity(_snapshot())
    assert result.is_entry_safe is True
    assert result.findings == ()
    assert require_entry_safe(_snapshot()) == result


def test_incoherent_snapshot_blocks_new_entry():
    assert _kinds(_snapshot(coherent=False)) == (AccountExclusivityFindingKind.INCOHERENT_SNAPSHOT,)


def test_foreign_broker_open_order_blocks_new_entry():
    assert _kinds(_snapshot(broker_ids=("foreign-order",), known_ids=())) == (
        AccountExclusivityFindingKind.FOREIGN_BROKER_OPEN_ORDER,
    )


def test_broker_only_position_blocks_using_union_semantics():
    assert _kinds(_snapshot(local_positions=())) == (
        AccountExclusivityFindingKind.BROKER_ONLY_POSITION,
    )


def test_local_only_position_blocks_using_union_semantics():
    assert _kinds(_snapshot(positions=())) == (AccountExclusivityFindingKind.LOCAL_ONLY_POSITION,)


def test_position_difference_within_epsilon_is_safe():
    snapshot = _snapshot(positions=(_position(quantity=10.0 + POSITION_QUANTITY_EPSILON / 2),))
    assert evaluate_account_exclusivity(snapshot).is_entry_safe is True


def test_position_difference_beyond_epsilon_blocks():
    snapshot = _snapshot(positions=(_position(quantity=10.0 + POSITION_QUANTITY_EPSILON * 2),))
    assert _kinds(snapshot) == (AccountExclusivityFindingKind.POSITION_QUANTITY_MISMATCH,)


def test_duplicate_broker_position_evidence_fails_closed():
    snapshot = _snapshot(positions=(_position(), _position(quantity=11.0)))
    assert AccountExclusivityFindingKind.DUPLICATE_BROKER_POSITION in _kinds(snapshot)


@pytest.mark.parametrize("quantity", [float("nan"), float("inf"), float("-inf")])
def test_nonfinite_broker_position_evidence_fails_closed(quantity):
    unsafe_position = Position.model_construct(
        symbol="SPY", quantity=quantity, avg_entry_price=450.0, current_price=455.0
    )
    valid = _snapshot()
    snapshot = PortfolioSnapshot.model_construct(
        **{**valid.__dict__, "positions": (unsafe_position,)}
    )
    assert _kinds(snapshot) == (AccountExclusivityFindingKind.NONFINITE_BROKER_POSITION,)


def test_duplicate_local_position_evidence_fails_closed():
    unsafe_evidence = AccountExclusivityEvidence.model_construct(
        broker_open_client_order_ids=(),
        journal_known_broker_open_client_order_ids=(),
        local_positions=(_local(), _local(quantity=11.0)),
    )
    valid = _snapshot()
    snapshot = PortfolioSnapshot.model_construct(
        **{**valid.__dict__, "account_exclusivity": unsafe_evidence}
    )
    assert AccountExclusivityFindingKind.DUPLICATE_LOCAL_POSITION in _kinds(snapshot)


def test_nonfinite_local_position_evidence_fails_closed():
    unsafe_local = LocalPositionQuantity.model_construct(symbol="SPY", quantity=float("nan"))
    unsafe_evidence = AccountExclusivityEvidence.model_construct(
        broker_open_client_order_ids=(),
        journal_known_broker_open_client_order_ids=(),
        local_positions=(unsafe_local,),
    )
    snapshot = _snapshot(evidence=unsafe_evidence)
    assert _kinds(snapshot) == (AccountExclusivityFindingKind.NONFINITE_LOCAL_POSITION,)


def test_multiple_findings_accumulate_in_stable_kind_and_identifier_order():
    snapshot = _snapshot(
        coherent=False,
        positions=(_position("QQQ", 3.0),),
        broker_ids=("a-order", "z-order"),
        known_ids=(),
        local_positions=(_local("SPY", 2.0),),
    )
    result = evaluate_account_exclusivity(snapshot)
    assert tuple((finding.kind, finding.identifier) for finding in result.findings) == (
        (AccountExclusivityFindingKind.BROKER_ONLY_POSITION, "QQQ"),
        (AccountExclusivityFindingKind.FOREIGN_BROKER_OPEN_ORDER, "a-order"),
        (AccountExclusivityFindingKind.FOREIGN_BROKER_OPEN_ORDER, "z-order"),
        (AccountExclusivityFindingKind.INCOHERENT_SNAPSHOT, "snapshot"),
        (AccountExclusivityFindingKind.LOCAL_ONLY_POSITION, "SPY"),
    )


def test_require_entry_safe_raises_typed_error_with_complete_result():
    snapshot = _snapshot(positions=())
    expected = evaluate_account_exclusivity(snapshot)
    with pytest.raises(AccountExclusivityViolationError) as raised:
        require_entry_safe(snapshot)
    assert raised.value.result == expected


def test_result_and_findings_are_immutable_and_schema_exact():
    result = evaluate_account_exclusivity(_snapshot(positions=()))
    with pytest.raises(ValidationError):
        result.findings = ()
    with pytest.raises(ValidationError):
        type(result)(findings=(), unexpected=True)
    with pytest.raises(ValidationError):
        type(result.findings[0])(
            kind=AccountExclusivityFindingKind.LOCAL_ONLY_POSITION,
            identifier="SPY",
            detail="blocked",
            unexpected=True,
        )


def test_entry_guard_remains_active_under_python_optimized_mode():
    script = textwrap.dedent("""
        import sys
        from datetime import UTC, datetime
        sys.path.insert(0, {src!r})
        from tradebot.core.models import AccountInfo
        from tradebot.core.portfolio_snapshot import (
            BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
            AccountExclusivityEvidence,
            PortfolioSnapshot,
            compute_account_snapshot_identity,
        )
        from tradebot.risk.account_exclusivity import (
            AccountExclusivityViolationError, require_entry_safe,
        )
        now = datetime(2026, 8, 1, tzinfo=UTC)
        account = AccountInfo(account_id="a", is_active=True, is_trading_blocked=False,
                              currency="USD", cash=1, equity=1, buying_power=1)
        identity = compute_account_snapshot_identity(
            schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
            assembly_started_at=now, assembly_completed_at=now,
            is_coherent=False, retry_count=1, account=account,
            positions=(), broker_open_orders=(),
        )
        snapshot = PortfolioSnapshot(
            schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
            assembly_started_at=now, assembly_completed_at=now, is_coherent=False,
            retry_count=1,
            account=account, positions=(), broker_open_orders=(),
            nonterminal_orders=(), integrity_flags=(),
            account_exclusivity=AccountExclusivityEvidence(
                broker_open_client_order_ids=(),
                journal_known_broker_open_client_order_ids=(), local_positions=(),
            ),
            account_snapshot_identity=identity,
        )
        try:
            require_entry_safe(snapshot)
        except AccountExclusivityViolationError:
            print("OK")
        else:
            raise SystemExit("guard was bypassed")
        """).format(src=str(Path(__file__).resolve().parents[1] / "src"))
    result = subprocess.run(
        [sys.executable, "-O", "-c", script], capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stderr
    assert "OK" in result.stdout


def _order(**overrides) -> Order:
    values = dict(
        client_order_id="tb-1",
        symbol="SPY",
        side=OrderSide.BUY,
        quantity=10.0,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.DAY,
        status=OrderStatus.FILLED,
        filled_quantity=10.0,
        broker_order_id="broker-1",
    )
    values.update(overrides)
    return Order(**values)


class _NoMutationBroker(BrokerInterface):
    def __init__(self, *, positions=(), open_orders=()) -> None:
        self.positions = tuple(positions)
        self.open_orders = tuple(open_orders)

    def health_check(self) -> HealthCheckResult:  # pragma: no cover - unused
        raise NotImplementedError

    def get_account(self) -> AccountInfo:
        return _account()

    def get_positions(self) -> list[Position]:
        return list(self.positions)

    def list_open_orders(self) -> list[Order]:
        return list(self.open_orders)

    def submit_order(self, order: Order) -> Order:
        raise AssertionError("account-exclusivity flow must not submit")

    def cancel_order(self, client_order_id: str) -> Order:
        raise AssertionError("account-exclusivity flow must not cancel")

    def get_order(self, client_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def get_nested_order(self, broker_order_id: str):  # pragma: no cover - unused
        raise NotImplementedError

    def query_order_history(self, query):  # pragma: no cover - unused
        raise NotImplementedError


@pytest.mark.parametrize(
    ("case", "broker_positions", "broker_orders", "journal_orders", "safe"),
    [
        ("clean", (_position(),), (), (_order(),), True),
        ("foreign_order", (), (_order(status=OrderStatus.SUBMITTED),), (), False),
        ("broker_only", (_position(),), (), (), False),
        ("local_only", (), (), (_order(),), False),
        ("mismatch", (_position(quantity=9.0),), (), (_order(),), False),
    ],
)
def test_real_adapter_and_journal_feed_pure_gate(
    tmp_path, case, broker_positions, broker_orders, journal_orders, safe
):
    journal = OrderJournal(db_path=tmp_path / f"{case}.sqlite3")
    for order in journal_orders:
        journal.record_order(order, canonical_identity=order.client_order_id, strategy_id="s")
    snapshot = PortfolioAdapter(
        _NoMutationBroker(positions=broker_positions, open_orders=broker_orders), journal
    ).build_snapshot()
    assert evaluate_account_exclusivity(snapshot).is_entry_safe is safe
