"""BrokerEvidenceAdapter: broker-only double-read/retry/coherence
acquisition (Phase 7B Slice 14, Task 2).

Owns exactly the double-read/retry/coherence algorithm
`execution.portfolio_adapter.PortfolioAdapter.build_snapshot()` used to own
inline, extracted verbatim so it can be acquired independently of any
journal/SQLite access. This module has zero SQLite import surface — no
`sqlite3`, no `tradebot.core.sqlite_util`, no `tradebot.execution.journal`
— proven by `tests/test_architecture_boundaries.py`'s import-allowlist
test. It is structurally impossible for this component to open, read, or
hold a SQLite connection: broker RPC and SQLite access are structurally
separated, not merely separated by call-order convention.

`PortfolioAdapter.build_snapshot()` delegates to this class plus
`core.portfolio_snapshot.merge_broker_and_journal_evidence()` — its own
public two-argument constructor and `build_snapshot()` signature/behavior
are unchanged.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Protocol

from tradebot.core.models import AccountInfo, Order, Position
from tradebot.core.portfolio_snapshot import (
    BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
    BrokerOnlyEvidence,
    compute_account_snapshot_identity,
)

DEFAULT_MAX_SNAPSHOT_RETRIES = 3


def _require_clock_datetime(value: object, *, label: str) -> datetime:
    """Require an exact, timezone-aware UTC ``datetime`` from an injected
    clock -- never a subclass (e.g. a hostile ``datetime`` whose own
    comparison/``__str__`` lies), never naive, never a non-UTC offset."""
    if type(value) is not datetime:
        raise ValueError(
            f"{label} must be an exact datetime, got {value!r} ({type(value).__name__})"
        )
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{label} must be timezone-aware UTC, got {value!r}")
    return value


class BrokerEvidenceSource(Protocol):
    """Minimal read-only broker port required for coherent evidence acquisition."""

    def get_account(self) -> AccountInfo: ...

    def get_positions(self) -> list[Position]: ...

    def list_open_orders(self) -> list[Order]: ...


class BrokerEvidenceAdapter:
    """Acquires broker-only evidence through a bounded double-read/retry
    coherence algorithm against a configured `BrokerInterface` dependency.
    Never touches SQLite — see module docstring."""

    def __init__(
        self,
        broker: BrokerEvidenceSource,
        max_retries: int = DEFAULT_MAX_SNAPSHOT_RETRIES,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._broker = broker
        self._max_retries = max_retries
        self._clock = clock if clock is not None else (lambda: datetime.now(UTC))

    def acquire(self) -> BrokerOnlyEvidence:
        started_at = _require_clock_datetime(self._clock(), label="clock() assembly_started_at")
        is_coherent = False
        attempt = 0
        account = positions = open_orders = None

        for attempt in range(1, self._max_retries + 1):
            account_a, positions_a, orders_a = self._read_once()
            account_b, positions_b, orders_b = self._read_once()
            if (
                account_a == account_b
                and _as_keyed_set(positions_a, key=lambda p: p.symbol)
                == _as_keyed_set(positions_b, key=lambda p: p.symbol)
                and _as_keyed_set(orders_a, key=lambda o: o.client_order_id)
                == _as_keyed_set(orders_b, key=lambda o: o.client_order_id)
            ):
                account, positions, open_orders = account_b, positions_b, orders_b
                is_coherent = True
                break
            # Unstable — retry the whole broker-side sequence from scratch.
            account, positions, open_orders = account_b, positions_b, orders_b

        assembly_completed_at = _require_clock_datetime(
            self._clock(), label="clock() assembly_completed_at"
        )
        if assembly_completed_at < started_at:
            raise ValueError(
                f"clock() assembly_completed_at {assembly_completed_at!r} must not precede "
                f"assembly_started_at {started_at!r}"
            )
        broker_open_orders = tuple(open_orders)
        account_snapshot_identity = compute_account_snapshot_identity(
            schema_version=BROKER_SNAPSHOT_EVIDENCE_SCHEMA_VERSION,
            assembly_started_at=started_at,
            assembly_completed_at=assembly_completed_at,
            is_coherent=is_coherent,
            retry_count=attempt,
            account=account,
            positions=positions,
            broker_open_orders=broker_open_orders,
        )

        return BrokerOnlyEvidence(
            assembly_started_at=started_at,
            assembly_completed_at=assembly_completed_at,
            is_coherent=is_coherent,
            retry_count=attempt,
            account=account,
            positions=tuple(positions),
            broker_open_orders=broker_open_orders,
            account_snapshot_identity=account_snapshot_identity,
        )

    def _read_once(self):
        account = self._broker.get_account()
        positions = self._broker.get_positions()
        open_orders = self._broker.list_open_orders()
        return account, positions, open_orders


def _as_keyed_set(items, key) -> frozenset:
    """Structural comparison independent of the broker's own return order
    — a Position/Order list is not guaranteed to come back in a stable
    order between two calls even when nothing actually changed."""
    return frozenset((key(item), item) for item in items)
