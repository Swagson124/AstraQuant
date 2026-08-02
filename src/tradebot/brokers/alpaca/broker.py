"""AlpacaBroker: the only file in this project that imports Alpaca's
trading (order/account/position) SDK — enforced by
tests/test_architecture_boundaries.py.

Implements BrokerInterface entirely in terms of broker-agnostic models
(core.models.Order/Position/AccountInfo, brokers.base.HealthCheckResult).
Every Alpaca-specific mapping (status strings, enum values, field shapes)
lives here and only here.

Paper trading only: the underlying TradingClient is always constructed
with paper=True. There is no parameter to override it — live trading isn't
a config flag this phase can flip; that capability doesn't exist in code
until Phase 13/Gate B (CLAUDE.md rule #8).
"""

from __future__ import annotations

import os
from datetime import UTC
from typing import Literal

from tradebot.brokers.base import (
    BrokerCapabilities,
    BrokerInterface,
    HealthCheckItem,
    HealthCheckResult,
)
from tradebot.core.logging_config import get_logger
from tradebot.core.models import (
    AccountInfo,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    TimeInForce,
)
from tradebot.core.order_history import NestedOrderView, OrderHistoryQuery, OrderHistoryResult

logger = get_logger("brokers.alpaca")


class UnknownOrderStatusError(Exception):
    """Raised when Alpaca reports an order status this broker has no
    mapping for. Never silently defaulted to a guessed OrderStatus — an
    unrecognized broker state must be surfaced loudly and handled
    explicitly, not assumed to still be active (or assumed done)."""


# Every alpaca.trading.enums.OrderStatus member, mapped explicitly.
# stopped/pending_review/suspended are rare/ambiguous states without a
# precise terminal/non-terminal definition in Alpaca's own docs; each is
# mapped conservatively to a non-terminal status so this system keeps
# watching the order rather than writing it off as done. "held" is mapped
# to its own OrderStatus.HELD (not SUBMITTED) — empirically verified
# 2026-07-19 (Phase 7A Step 0 spike, PROJECT.md) against a real paper OTO
# stop-loss child: a held contingent child is not a working order, and
# conflating the two would make it indistinguishable from a live resting
# stop in the journal/reconciliation.
_ORDER_STATUS_MAP: dict[str, OrderStatus] = {
    "new": OrderStatus.SUBMITTED,
    "pending_new": OrderStatus.SUBMITTED,
    "accepted": OrderStatus.SUBMITTED,
    "accepted_for_bidding": OrderStatus.SUBMITTED,
    "pending_review": OrderStatus.SUBMITTED,
    "held": OrderStatus.HELD,
    "stopped": OrderStatus.SUBMITTED,  # a fill is guaranteed but hasn't happened yet
    "replaced": OrderStatus.SUBMITTED,
    "pending_replace": OrderStatus.SUBMITTED,
    "suspended": OrderStatus.SUBMITTED,  # "not eligible for trading" — not documented as terminal
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "pending_cancel": OrderStatus.PENDING_CANCEL,
    "filled": OrderStatus.FILLED,
    "calculated": OrderStatus.FILLED,  # completed for the day, fee calculated
    "canceled": OrderStatus.CANCELED,
    "expired": OrderStatus.EXPIRED,
    "done_for_day": OrderStatus.EXPIRED,  # no further fills today; not meaningful across days here
    "rejected": OrderStatus.REJECTED,
}

_EQUITY_CAPABILITIES = BrokerCapabilities(
    supports_shorting=True,
    supports_crypto=False,
    supports_trailing_stop=True,
    supports_stop_limit=True,
)
_CRYPTO_CAPABILITIES = BrokerCapabilities(
    supports_shorting=False,  # Alpaca crypto is long-only (PROJECT.md §3)
    supports_crypto=True,
    supports_trailing_stop=False,  # verified live — PROJECT.md §11
    supports_stop_limit=True,  # verified live — PROJECT.md §11
)


def _map_order_status(alpaca_status) -> OrderStatus:
    key = alpaca_status.value if hasattr(alpaca_status, "value") else str(alpaca_status)
    try:
        return _ORDER_STATUS_MAP[key]
    except KeyError:
        logger.error("Unknown Alpaca order status encountered", extra={"alpaca_status": key})
        raise UnknownOrderStatusError(
            f"No mapping defined for Alpaca order status {key!r}. Refusing to "
            "assume it's still active (or done) — add an explicit mapping in "
            "brokers/alpaca/broker.py before this can be handled."
        ) from None


def _to_float_or_none(value) -> float | None:
    return float(value) if value is not None else None


def _normalize_alpaca_symbol(raw_symbol: str) -> str:
    """Alpaca's positions endpoint reports crypto holdings without the
    trading-pair slash (e.g. "BTCUSD"), while orders and every other part
    of this system use the slash form ("BTC/USD") — confirmed against
    Alpaca's own support documentation 2026-07-18 (PROJECT.md §11):
    "The Position list shows BTCUSD instead of BTC/USD ... you submit an
    order to buy BTC/USD". Symbol-format normalization for this mismatch
    belongs here and only here (D4) — nothing outside brokers/alpaca/ may
    ever see a broker-specific symbol shape.

    A no-op for every equity symbol this project trades (SPY, QQQ, GLD,
    USO) — none end in "USD". Written to correct any USD-quoted no-slash
    crypto pair generically (matching Alpaca's only currently supported
    crypto quote currency), not by hardcoding "BTCUSD" specifically, so
    a future USD-quoted crypto symbol needs no change here.
    """
    if "/" not in raw_symbol and raw_symbol.endswith("USD") and len(raw_symbol) > len("USD"):
        return f"{raw_symbol[: -len('USD')]}/USD"
    return raw_symbol


class AlpacaBroker(BrokerInterface):
    """BrokerInterface implementation over alpaca-py's TradingClient."""

    def __init__(self, trading_client: object | None = None) -> None:
        self._paper = True
        self._client = trading_client if trading_client is not None else self._build_client()

    def _build_client(self):
        from alpaca.trading.client import TradingClient

        return TradingClient(
            api_key=os.environ["ALPACA_API_KEY"],
            secret_key=os.environ["ALPACA_SECRET_KEY"],
            paper=True,
        )

    # --- Capabilities ---

    def get_capabilities(self, market_type: Literal["equity", "crypto"]) -> BrokerCapabilities:
        """What Alpaca supports for `market_type` — query this before
        constructing an Order, not after a failed submission."""
        return _EQUITY_CAPABILITIES if market_type == "equity" else _CRYPTO_CAPABILITIES

    # --- Health check ---

    def health_check(self) -> HealthCheckResult:
        checks: list[HealthCheckItem] = []
        try:
            account = self._client.get_account()
        except Exception as exc:  # noqa: BLE001 - health_check must never itself raise
            detail = f"{type(exc).__name__}: {exc}"
            checks.extend(
                [
                    HealthCheckItem(name="credentials_valid", passed=False, detail=detail),
                    HealthCheckItem(name="broker_reachable", passed=False, detail=detail),
                    HealthCheckItem(name="account_info_retrievable", passed=False, detail=detail),
                    HealthCheckItem(
                        name="account_active",
                        passed=False,
                        detail="account info unavailable",
                    ),
                ]
            )
            checks.append(self._environment_is_paper_check())
            return self.build_health_check_result(checks)

        checks.append(
            HealthCheckItem(name="credentials_valid", passed=True, detail="get_account succeeded")
        )
        checks.append(
            HealthCheckItem(name="broker_reachable", passed=True, detail="get_account succeeded")
        )
        checks.append(
            HealthCheckItem(
                name="account_info_retrievable", passed=True, detail="account info retrieved"
            )
        )

        from alpaca.trading.enums import AccountStatus

        is_active = account.status == AccountStatus.ACTIVE and not bool(account.trading_blocked)
        checks.append(
            HealthCheckItem(
                name="account_active",
                passed=is_active,
                detail=f"status={account.status}, trading_blocked={account.trading_blocked}",
            )
        )
        checks.append(self._environment_is_paper_check())
        return self.build_health_check_result(checks)

    def _environment_is_paper_check(self) -> HealthCheckItem:
        return HealthCheckItem(
            name="environment_is_paper",
            passed=self._paper,
            detail=(
                "paper=True (hardcoded; no live-trading capability exists in this phase)"
                if self._paper
                else "NOT PAPER — refusing to report healthy"
            ),
        )

    # --- Account / positions ---

    def get_account(self) -> AccountInfo:
        from alpaca.trading.enums import AccountStatus

        account = self._client.get_account()
        return AccountInfo(
            account_id=str(account.id),
            is_active=account.status == AccountStatus.ACTIVE,
            is_trading_blocked=bool(account.trading_blocked),
            currency=account.currency or "USD",
            cash=float(account.cash),
            equity=float(account.equity),
            buying_power=float(account.buying_power),
        )

    def get_positions(self) -> list[Position]:
        from alpaca.trading.enums import PositionSide

        positions = self._client.get_all_positions()
        result = []
        for p in positions:
            qty = float(p.qty)
            if p.side == PositionSide.SHORT:
                qty = -qty
            result.append(
                Position(
                    symbol=_normalize_alpaca_symbol(p.symbol),
                    quantity=qty,
                    avg_entry_price=float(p.avg_entry_price),
                    current_price=float(p.current_price),
                )
            )
        return result

    # --- Orders ---

    def submit_order(self, order: Order) -> Order:
        from alpaca.common.exceptions import APIError

        request = self._build_request(order)
        try:
            alpaca_order = self._client.submit_order(request)
        except APIError as exc:
            logger.error(
                "Order submission failed",
                extra={"client_order_id": order.client_order_id, "error": str(exc)},
            )
            raise
        return self._to_order(alpaca_order)

    def _build_request(self, order: Order):
        from alpaca.trading.enums import OrderSide as AlpacaOrderSide
        from alpaca.trading.enums import TimeInForce as AlpacaTimeInForce
        from alpaca.trading.requests import (
            LimitOrderRequest,
            MarketOrderRequest,
            StopLimitOrderRequest,
            StopOrderRequest,
        )

        common = dict(
            symbol=order.symbol,
            qty=order.quantity,
            side=AlpacaOrderSide(order.side.value),
            time_in_force=AlpacaTimeInForce(order.time_in_force.value),
            client_order_id=order.client_order_id,
        )
        if order.order_type == OrderType.MARKET:
            return MarketOrderRequest(**common)
        if order.order_type == OrderType.LIMIT:
            return LimitOrderRequest(**common, limit_price=order.limit_price)
        if order.order_type == OrderType.STOP:
            return StopOrderRequest(**common, stop_price=order.stop_price)
        if order.order_type == OrderType.STOP_LIMIT:
            return StopLimitOrderRequest(
                **common, limit_price=order.limit_price, stop_price=order.stop_price
            )
        if order.order_type == OrderType.TRAILING_STOP:
            raise NotImplementedError(
                "TRAILING_STOP submission isn't supported yet — core.models.Order "
                "doesn't model trail_percent/trail_price. Add those fields and this "
                "branch together when a strategy actually needs a trailing stop."
            )
        raise AssertionError(f"Unhandled OrderType: {order.order_type}")

    def cancel_order(self, client_order_id: str) -> Order:
        order = self.get_order(client_order_id)
        if order is None:
            raise ValueError(f"Cannot cancel unknown order {client_order_id!r}")
        self._client.cancel_order_by_id(order.broker_order_id)
        updated = self.get_order(client_order_id)
        return updated if updated is not None else order

    def get_order(self, client_order_id: str) -> Order | None:
        from alpaca.common.exceptions import APIError

        try:
            alpaca_order = self._client.get_order_by_client_id(client_order_id)
        except APIError as exc:
            if exc.status_code == 404:
                return None
            raise
        return self._to_order(alpaca_order)

    def list_open_orders(self) -> list[Order]:
        from alpaca.trading.enums import QueryOrderStatus
        from alpaca.trading.requests import GetOrdersRequest

        alpaca_orders = self._client.get_orders(GetOrdersRequest(status=QueryOrderStatus.OPEN))
        return [self._to_order(o) for o in alpaca_orders]

    def get_nested_order(self, broker_order_id: str) -> NestedOrderView:
        """Explicit-nested fetch by broker id — the canonical OTO lookup's
        second, authoritative step (Phase 7A Step 0 spike: some Alpaca
        calls include `legs` by default, but only `GetOrderByIdRequest
        (nested=True)` is a guaranteed contract; this is the one place in
        the codebase that sets it)."""
        from alpaca.trading.requests import GetOrderByIdRequest

        alpaca_order = self._client.get_order_by_id(
            broker_order_id, filter=GetOrderByIdRequest(nested=True)
        )
        parent = self._to_order(alpaca_order)
        children = tuple(self._to_order(leg) for leg in (alpaca_order.legs or []))
        return NestedOrderView(parent=parent, children=children)

    def query_order_history(self, query: OrderHistoryQuery) -> OrderHistoryResult:
        from alpaca.trading.enums import QueryOrderStatus
        from alpaca.trading.requests import GetOrdersRequest

        alpaca_orders = self._client.get_orders(
            GetOrdersRequest(
                status=QueryOrderStatus(query.status),
                after=query.after,
                until=query.until,
                limit=query.limit,
                direction=query.direction,
                nested=query.include_nested_legs,
            )
        )
        views = tuple(
            NestedOrderView(
                parent=self._to_order(o),
                children=tuple(self._to_order(leg) for leg in (o.legs or [])),
            )
            for o in alpaca_orders
        )
        return OrderHistoryResult(
            orders=views,
            retrieval_evidence=(
                f"GET /v2/orders status={query.status} after={query.after} "
                f"until={query.until} limit={query.limit} direction={query.direction} "
                f"nested={query.include_nested_legs}"
            ),
        )

    def _to_order(self, alpaca_order) -> Order:
        submitted_at = alpaca_order.submitted_at
        updated_at = alpaca_order.updated_at
        return Order(
            client_order_id=alpaca_order.client_order_id,
            symbol=alpaca_order.symbol,
            side=OrderSide(alpaca_order.side.value),
            quantity=float(alpaca_order.qty) if alpaca_order.qty is not None else 0.0,
            order_type=OrderType(alpaca_order.type.value),
            time_in_force=TimeInForce(alpaca_order.time_in_force.value),
            status=_map_order_status(alpaca_order.status),
            limit_price=_to_float_or_none(alpaca_order.limit_price),
            stop_price=_to_float_or_none(alpaca_order.stop_price),
            broker_order_id=str(alpaca_order.id),
            filled_quantity=(
                float(alpaca_order.filled_qty) if alpaca_order.filled_qty is not None else 0.0
            ),
            filled_avg_price=_to_float_or_none(alpaca_order.filled_avg_price),
            submitted_at=submitted_at.astimezone(UTC) if submitted_at is not None else None,
            updated_at=updated_at.astimezone(UTC) if updated_at is not None else None,
        )
