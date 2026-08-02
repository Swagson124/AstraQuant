"""Pure fail-closed high-water-mark drawdown circuit-breaker evaluator
(Phase 7D).

Consumes one already-canonical, broker-grounded :class:`ExposureLedgerSnapshot`
(Slice 10) plus one already-canonical :class:`RiskConfig` and one exact
``high_water_mark_equity`` and decides only whether the account's current
equity has breached ``RiskConfig.max_drawdown_circuit_breaker_pct``
measured against that high-water mark (PROJECT.md §6: "Max drawdown
circuit breaker | ~10% from high-water mark -> full shutdown; manual
review required to restart").

A breach means both: no new entry may be admitted, and every open
position must be liquidated -- exposed as separate, independently
readable :class:`DrawdownResult` fields, matching
``risk.daily_loss_guard.DailyLossResult``'s own split, so a caller can
never conflate "stop opening new risk" with "close everything now."

Performs no I/O, imports no execution or broker module, and does not
itself decide *how* ``high_water_mark_equity`` is established, tracked
across each new equity high, or persisted -- see
``execution.account_activity_adapter``'s own docstring and the Phase 7D
carry-forward recorded in PROJECT.md: existing schema persists only
baseline/high-water-mark *adjustments* (``equity_adjustments``,
``account_activity_applications``), never an absolute anchor value, so no
adapter here can truthfully assemble a live ``high_water_mark_equity``
from a caller-owned connection today.

All arithmetic is exact: it reuses
``core.exposure_ledger._exact_product`` and compares via cross-
multiplication (``high_water_mark * (100 - limit) >= 100 * equity``)
rather than ever dividing, so it can never consult the ambient Decimal
context's precision, rounding, or traps. Every unsafe nested DTO or
config bypass (``model_construct``/``model_copy(update=...)``) is
reconstructed through ordinary validated construction before any capital
math runs, reusing ``risk.position_limits``'s own canonicalization
helpers rather than duplicating that hostile-Decimal defense a second
time.
"""

from __future__ import annotations

from decimal import Decimal

from pydantic import BaseModel, ConfigDict

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import ExposureLedgerSnapshot, _exact_product
from tradebot.risk.position_limits import (
    _reconstruct_canonical,
    _reconstruct_canonical_snapshot,
    _require_bounded_exact_money,
)


class DrawdownGuardInputError(ValueError):
    """Raised when the supplied snapshot, risk config, or high-water-mark
    equity cannot become canonical evaluator input, before any capital
    math runs."""


class DrawdownResult(BaseModel):
    """Complete immutable drawdown decision for one evaluation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    is_breached: bool
    blocks_new_entries: bool
    requires_liquidation: bool
    detail: str


class DrawdownBreachError(Exception):
    """Raised when ``require_no_drawdown_breach`` rejects a breached
    account fail-closed."""

    def __init__(self, result: DrawdownResult) -> None:
        self.result = result
        super().__init__(result.detail)


def _require_valid_high_water_mark_equity(value: object) -> Decimal:
    if type(value) is not Decimal or not value.is_finite():
        raise DrawdownGuardInputError(
            f"high_water_mark_equity must be a finite Decimal, got {value!r}"
        )
    if value <= 0:
        raise DrawdownGuardInputError(
            f"high_water_mark_equity must be strictly positive, got {value!r}"
        )
    _require_bounded_exact_money("high_water_mark_equity", value)
    return value


def evaluate_drawdown(
    *,
    snapshot: ExposureLedgerSnapshot,
    risk_config: RiskConfig,
    high_water_mark_equity: Decimal,
) -> DrawdownResult:
    """Return the complete, deterministic drawdown decision for one
    already-canonical exposure snapshot. Never raises for a breach --
    only :class:`DrawdownGuardInputError` for malformed input."""
    canonical_config = _reconstruct_canonical(risk_config, RiskConfig)
    if canonical_config is None:
        raise DrawdownGuardInputError("risk_config must satisfy canonical RiskConfig semantics")
    canonical_snapshot = _reconstruct_canonical_snapshot(snapshot)
    if canonical_snapshot is None:
        raise DrawdownGuardInputError(
            "snapshot must satisfy canonical ExposureLedgerSnapshot semantics"
        )
    if canonical_snapshot.account_currency != "USD":
        raise DrawdownGuardInputError(
            f"snapshot.account_currency must be exactly 'USD', got "
            f"{canonical_snapshot.account_currency!r}"
        )
    if canonical_snapshot.account_equity <= 0:
        raise DrawdownGuardInputError(
            f"snapshot.account_equity must be strictly positive, got "
            f"{canonical_snapshot.account_equity!r}"
        )
    _require_bounded_exact_money("snapshot.account_equity", canonical_snapshot.account_equity)
    canonical_high_water_mark = _require_valid_high_water_mark_equity(high_water_mark_equity)

    threshold_factor = Decimal(100) - Decimal(
        str(canonical_config.max_drawdown_circuit_breaker_pct)
    )
    lhs = _exact_product(canonical_high_water_mark, threshold_factor)
    rhs = _exact_product(Decimal(100), canonical_snapshot.account_equity)
    is_breached = lhs >= rhs

    if is_breached:
        detail = (
            f"account equity {canonical_snapshot.account_equity} against high-water mark "
            f"{canonical_high_water_mark} breaches the "
            f"{canonical_config.max_drawdown_circuit_breaker_pct}% drawdown circuit breaker"
        )
    else:
        detail = (
            f"account equity {canonical_snapshot.account_equity} is within the "
            f"{canonical_config.max_drawdown_circuit_breaker_pct}% drawdown circuit breaker of "
            f"high-water mark {canonical_high_water_mark}"
        )

    return DrawdownResult(
        is_breached=is_breached,
        blocks_new_entries=is_breached,
        requires_liquidation=is_breached,
        detail=detail,
    )


def require_no_drawdown_breach(
    *,
    snapshot: ExposureLedgerSnapshot,
    risk_config: RiskConfig,
    high_water_mark_equity: Decimal,
) -> DrawdownResult:
    """Return the admissible :class:`DrawdownResult`, or raise
    :class:`DrawdownBreachError` fail-closed."""
    result = evaluate_drawdown(
        snapshot=snapshot,
        risk_config=risk_config,
        high_water_mark_equity=high_water_mark_equity,
    )
    if result.is_breached:
        raise DrawdownBreachError(result)
    return result
