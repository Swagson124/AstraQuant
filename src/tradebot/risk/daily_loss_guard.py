"""Pure fail-closed daily-loss circuit-breaker evaluator (Phase 7D).

Consumes one already-canonical, broker-grounded :class:`ExposureLedgerSnapshot`
(Slice 10) plus one already-canonical :class:`RiskConfig` and one exact
``daily_baseline_equity`` and decides only whether the account's current
equity has breached ``RiskConfig.daily_loss_limit_pct`` measured against
that baseline (PROJECT.md §6: "Daily loss limit | -3% -> flatten
everything, halt until next session").

A breach means both: no new entry may be admitted for the remainder of
the session, and every open position must be liquidated -- this module
exposes both as separate, independently readable
:class:`DailyLossResult` fields rather than a single collapsed boolean,
so a caller can never conflate "stop opening new risk" with "close
everything now."

Performs no I/O, imports no execution or broker module, and does not
itself decide *how* ``daily_baseline_equity`` is established or
persisted -- see ``execution.account_activity_adapter``'s own docstring
and the Phase 7D carry-forward recorded in PROJECT.md: existing schema
persists only baseline/high-water-mark *adjustments*
(``equity_adjustments``, ``account_activity_applications``), never an
absolute anchor value, so no adapter here can truthfully assemble a live
``daily_baseline_equity`` from a caller-owned connection today.

All arithmetic is exact: it reuses ``core.exposure_ledger._exact_product``/
``_exact_sum`` and compares via the algebraically equivalent, subtraction-
free form ``100 * baseline >= 100 * equity + baseline * limit`` (rather
than ``baseline * (100 - limit) >= 100 * equity``, whose ``100 - limit``
step is an ordinary Decimal subtraction that *does* consult the ambient
context's precision/rounding/traps) so a breach determination can never be
influenced by, or raise from, the caller's ambient Decimal context. Every
unsafe nested DTO or config bypass
(``model_construct``/``model_copy(update=...)``) is reconstructed through
ordinary validated construction before any capital math runs, reusing
``risk.position_limits``'s own canonicalization helpers rather than
duplicating that hostile-Decimal defense a second time.
"""

from __future__ import annotations

from decimal import Decimal

from pydantic import BaseModel, ConfigDict

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import ExposureLedgerSnapshot, _exact_product, _exact_sum
from tradebot.risk.position_limits import (
    PositionLimitInputError,
    _canonical_unsigned_percent,
    _reconstruct_canonical,
    _reconstruct_canonical_snapshot,
    _require_bounded_exact_money,
)


class DailyLossGuardInputError(ValueError):
    """Raised when the supplied snapshot, risk config, or daily baseline
    equity cannot become canonical evaluator input, before any capital
    math runs."""


class DailyLossResult(BaseModel):
    """Complete immutable daily-loss decision for one evaluation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    is_breached: bool
    blocks_new_entries: bool
    requires_liquidation: bool
    detail: str


class DailyLossBreachError(Exception):
    """Raised when ``require_no_daily_loss_breach`` rejects a breached
    account fail-closed."""

    def __init__(self, result: DailyLossResult) -> None:
        self.result = result
        super().__init__(result.detail)


def _require_bounded_exact_money_translated(name: str, value: Decimal) -> None:
    """Delegate to ``risk.position_limits._require_bounded_exact_money``,
    translating its ``PositionLimitInputError`` into
    :class:`DailyLossGuardInputError` -- a hostile-exponent anchor or
    snapshot field must never leak the wrong evaluator's exception type
    across this module's boundary."""
    try:
        _require_bounded_exact_money(name, value)
    except PositionLimitInputError as exc:
        raise DailyLossGuardInputError(str(exc)) from exc


def _require_valid_baseline_equity(value: object) -> Decimal:
    if type(value) is not Decimal or not value.is_finite():
        raise DailyLossGuardInputError(
            f"daily_baseline_equity must be a finite Decimal, got {value!r}"
        )
    if value <= 0:
        raise DailyLossGuardInputError(
            f"daily_baseline_equity must be strictly positive, got {value!r}"
        )
    _require_bounded_exact_money_translated("daily_baseline_equity", value)
    return value


def evaluate_daily_loss(
    *,
    snapshot: ExposureLedgerSnapshot,
    risk_config: RiskConfig,
    daily_baseline_equity: Decimal,
) -> DailyLossResult:
    """Return the complete, deterministic daily-loss decision for one
    already-canonical exposure snapshot. Never raises for a breach --
    only :class:`DailyLossGuardInputError` for malformed input."""
    canonical_config = _reconstruct_canonical(risk_config, RiskConfig)
    if canonical_config is None:
        raise DailyLossGuardInputError("risk_config must satisfy canonical RiskConfig semantics")
    canonical_snapshot = _reconstruct_canonical_snapshot(snapshot)
    if canonical_snapshot is None:
        raise DailyLossGuardInputError(
            "snapshot must satisfy canonical ExposureLedgerSnapshot semantics"
        )
    if canonical_snapshot.account_currency != "USD":
        raise DailyLossGuardInputError(
            f"snapshot.account_currency must be exactly 'USD', got "
            f"{canonical_snapshot.account_currency!r}"
        )
    if canonical_snapshot.account_equity <= 0:
        raise DailyLossGuardInputError(
            f"snapshot.account_equity must be strictly positive, got "
            f"{canonical_snapshot.account_equity!r}"
        )
    _require_bounded_exact_money_translated(
        "snapshot.account_equity", canonical_snapshot.account_equity
    )
    canonical_baseline = _require_valid_baseline_equity(daily_baseline_equity)

    limit_pct = _canonical_unsigned_percent(Decimal(str(canonical_config.daily_loss_limit_pct)))
    # Breach iff baseline * (100 - limit) >= 100 * equity, rearranged to
    # 100 * baseline >= 100 * equity + baseline * limit so no step ever
    # subtracts a Decimal (which would consult the ambient context).
    lhs = _exact_product(Decimal(100), canonical_baseline)
    rhs = _exact_sum(
        (
            _exact_product(Decimal(100), canonical_snapshot.account_equity),
            _exact_product(canonical_baseline, limit_pct),
        )
    )
    is_breached = lhs >= rhs

    if is_breached:
        detail = (
            f"account equity {canonical_snapshot.account_equity} against daily baseline "
            f"{canonical_baseline} breaches the {canonical_config.daily_loss_limit_pct}% "
            "daily loss limit"
        )
    else:
        detail = (
            f"account equity {canonical_snapshot.account_equity} is within the "
            f"{canonical_config.daily_loss_limit_pct}% daily loss limit of baseline "
            f"{canonical_baseline}"
        )

    return DailyLossResult(
        is_breached=is_breached,
        blocks_new_entries=is_breached,
        requires_liquidation=is_breached,
        detail=detail,
    )


def require_no_daily_loss_breach(
    *,
    snapshot: ExposureLedgerSnapshot,
    risk_config: RiskConfig,
    daily_baseline_equity: Decimal,
) -> DailyLossResult:
    """Return the admissible :class:`DailyLossResult`, or raise
    :class:`DailyLossBreachError` fail-closed."""
    result = evaluate_daily_loss(
        snapshot=snapshot,
        risk_config=risk_config,
        daily_baseline_equity=daily_baseline_equity,
    )
    if result.is_breached:
        raise DailyLossBreachError(result)
    return result
