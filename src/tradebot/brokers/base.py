"""BrokerInterface: the only way anything outside brokers/ talks to a broker.

Execution, risk, strategies, and portfolio code depend only on this
interface, never on a concrete broker (D4) — nothing outside brokers/
imports or references Alpaca (or any other broker SDK) directly. AlpacaBroker
is the first implementation, not the only one this engine can ever support.

health_check() is the required first step before any trading session
(CLAUDE.md rule #8; this repo has no live-trading capability at all yet —
that's Phase 13/Gate B). A failed health check means "refuse to trade,"
logged clearly — never a silent partial pass. Designed here now even though
the only concrete broker (AlpacaBroker) that exercises it doesn't exist
until a later step.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict

from tradebot.core.logging_config import get_logger
from tradebot.core.models import AccountInfo, Order, Position

logger = get_logger("brokers.base")

REQUIRED_HEALTH_CHECK_NAMES = frozenset(
    {
        "credentials_valid",
        "broker_reachable",
        "account_active",
        "account_info_retrievable",
        "environment_is_paper",
    }
)
"""Every BrokerInterface.health_check() implementation must report at least
these five checks by name (PROJECT.md Phase 4 requirement)."""


class HealthCheckItem(BaseModel):
    """The outcome of one individual health check."""

    model_config = ConfigDict(frozen=True)

    name: str
    passed: bool
    detail: str


class HealthCheckResult(BaseModel):
    """The outcome of BrokerInterface.health_check().

    passed is True only if every individual check passed — there is no
    partial-pass state. Callers must treat passed=False as "do not trade."
    """

    model_config = ConfigDict(frozen=True)

    passed: bool
    checks: list[HealthCheckItem]
    checked_at: datetime

    @property
    def failure_reasons(self) -> list[str]:
        """Human-readable reasons for every failed check, for logging/alerts."""
        return [f"{c.name}: {c.detail}" for c in self.checks if not c.passed]


class BrokerCapabilities(BaseModel):
    """What a broker supports for a given asset class.

    Queried once, up front, so a strategy/risk layer can validate its
    intended order types before submission — not discover a rejection
    after the fact. Deliberately minimal: one flat set of booleans, not a
    general capability-negotiation framework. Not (yet) part of
    BrokerInterface's abstract method list — AlpacaBroker exposes a
    concrete get_capabilities(market_type) for now; promote it to the ABC
    when a second broker or actual strategy validation code needs to call
    it polymorphically.
    """

    model_config = ConfigDict(frozen=True)

    supports_shorting: bool
    supports_crypto: bool
    supports_trailing_stop: bool
    supports_stop_limit: bool


class BrokerInterface(ABC):
    """Abstract broker contract.

    Every method here operates on broker-agnostic models (Order, Position,
    AccountInfo, HealthCheckResult) from core.models / this module — a
    concrete implementation is responsible for translating its own API's
    shapes and error conditions onto these, never the reverse.
    """

    @abstractmethod
    def health_check(self) -> HealthCheckResult:
        """Verify the broker is safe to trade against right now.

        Must check, at minimum (see REQUIRED_HEALTH_CHECK_NAMES):
        - credentials_valid: API credentials are accepted.
        - broker_reachable: the broker's API is reachable at all.
        - account_active: the account is active and not restricted.
        - account_info_retrievable: account/buying-power info can actually
          be fetched (not just that the account "exists").
        - environment_is_paper: the configured environment is paper
          trading — never live, during this phase of the project.

        A failed check must never be silently downgraded to a warning —
        the caller is expected to refuse to trade when passed=False.
        """
        raise NotImplementedError

    @abstractmethod
    def get_account(self) -> AccountInfo:
        """Return the current account snapshot. The broker is always the
        source of truth (CLAUDE.md rule #5) — never locally derived."""
        raise NotImplementedError

    @abstractmethod
    def get_positions(self) -> list[Position]:
        """Return every currently held position, as reported by the broker."""
        raise NotImplementedError

    @abstractmethod
    def submit_order(self, order: Order) -> Order:
        """Submit `order` (with a pre-assigned, deterministic
        client_order_id — see execution/) and return the updated Order
        (broker_order_id and status populated)."""
        raise NotImplementedError

    @abstractmethod
    def cancel_order(self, client_order_id: str) -> Order:
        """Request cancellation of the order identified by
        client_order_id and return its updated state."""
        raise NotImplementedError

    @abstractmethod
    def get_order(self, client_order_id: str) -> Order | None:
        """Return the current state of the order, or None if the broker
        has no record of it."""
        raise NotImplementedError

    @abstractmethod
    def list_open_orders(self) -> list[Order]:
        """Return every order the broker considers still open (non-terminal)."""
        raise NotImplementedError

    @staticmethod
    def build_health_check_result(checks: list[HealthCheckItem]) -> HealthCheckResult:
        """Assemble a HealthCheckResult from individual check outcomes and
        log a clear warning for every failure.

        Concrete brokers should use this to aggregate their checks rather
        than reimplementing pass/fail aggregation and logging themselves.
        """
        result = HealthCheckResult(
            passed=all(c.passed for c in checks),
            checks=checks,
            checked_at=datetime.now(UTC),
        )
        if not result.passed:
            logger.warning(
                "Broker health check failed — refusing to trade",
                extra={"failure_reasons": result.failure_reasons},
            )
        return result
