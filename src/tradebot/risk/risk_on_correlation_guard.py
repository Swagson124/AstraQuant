"""Pure risk-on correlation-rule evaluator (Phase 7 policy-fast slice).

PROJECT.md §6 / SPEC.md: "if SPY and QQQ are both long, do not add further
risk-on exposure (e.g. no new BTC longs)" -- SPEC.md's own original
concrete target. ``RiskConfig.risk_on_symbols`` (default ``("BTC/USD",)``)
makes the "risk-on instrument set" PROJECT.md §6 flagged as an open design
question an explicit, config-hashed value instead of vibes; whether GLD
and/or USO belong in that set is documented on the field itself as an open
Phase 9 hypothesis, never assumed here.

This evaluator composes directly with two already-existing evidence
authorities rather than inventing new ones:

- ``core.models.Position`` -- the broker-reported position DTO ("a flat
  position is the absence of a Position, not a zero-quantity one",
  ``quantity`` negative for a short) -- supplies SPY/QQQ's current long/
  short/flat stance.
- ``core.models.SignalAction`` -- the same enter/exit-long/short
  vocabulary a Strategy already emits -- supplies the candidate's own
  action, so a short entry, a long/short exit, or a candidate for a
  symbol outside ``risk_on_symbols`` is a documented no-op (this rule
  never blocks reducing risk, only *adding* new risk-on long exposure),
  not a case this module has to invent its own vocabulary for.

Performs no I/O, imports no execution or broker module, and makes no
sizing, notional-cap, open-risk, daily-loss, drawdown, or kill-switch
decision. Every unsafe nested DTO or config bypass
(``model_construct``/``model_copy(update=...)``) is reconstructed through
ordinary validated construction before any decision is made, the same
defense-in-depth pattern ``risk.position_limits`` uses.
"""

from __future__ import annotations

from enum import StrEnum
from typing import TypeVar

from pydantic import BaseModel, ConfigDict, ValidationError

from tradebot.core.config import RiskConfig
from tradebot.core.models import Position, SignalAction

_CanonicalModelT = TypeVar("_CanonicalModelT", bound=BaseModel)

_SPY_QQQ_SYMBOLS = frozenset({"SPY", "QQQ"})


class RiskOnCorrelationInputError(ValueError):
    """Raised for any malformed, non-canonical, or otherwise invalid input
    to this module, before any decision is made."""


class RiskOnCorrelationFindingKind(StrEnum):
    """Stable categories emitted by the risk-on correlation evaluator."""

    RISK_ON_CORRELATION_BLOCKED = "RISK_ON_CORRELATION_BLOCKED"


class RiskOnCorrelationFinding(BaseModel):
    """One deterministic reason the candidate cannot be admitted."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: RiskOnCorrelationFindingKind
    candidate_symbol: str
    candidate_action: SignalAction
    detail: str


class RiskOnCorrelationResult(BaseModel):
    """Complete immutable evaluation result for one candidate."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    findings: tuple[RiskOnCorrelationFinding, ...]


class RiskOnCorrelationViolationError(Exception):
    """Raised when ``require_risk_on_correlation`` rejects a candidate
    blocked by the risk-on correlation rule."""

    def __init__(self, result: RiskOnCorrelationResult) -> None:
        self.result = result
        super().__init__(
            f"risk-on correlation rule rejected candidate with {len(result.findings)} finding(s)"
        )


def _has_exact_declared_field_shape(value: object, expected_type: type[BaseModel]) -> bool:
    """True only when ``value``'s own instance ``__dict__`` contains
    exactly ``expected_type``'s declared fields -- no more, no fewer,
    catching a ``model_copy(update={...})`` bypass on an
    ``extra='forbid'`` model that writes straight into ``__dict__``
    without validation (same pattern ``risk.position_limits`` uses).
    ``Position`` is not itself ``extra='forbid'``, but this guard still
    catches a smuggled undeclared field on it the same way."""
    try:
        return set(vars(value)) == set(expected_type.model_fields)
    except TypeError:
        return False


def _reconstruct_canonical(
    value: object, expected_type: type[_CanonicalModelT]
) -> _CanonicalModelT | None:
    """Strictly re-derive ``value`` as a genuine ``expected_type``
    instance, defeating a ``model_construct``/``model_copy(update=...)``
    bypass (same pattern ``risk.position_limits``/``risk.atr_stop_sizing``
    use)."""
    if type(value) is not expected_type:
        return None
    if not _has_exact_declared_field_shape(value, expected_type):
        return None
    try:
        field_values = {name: getattr(value, name) for name in expected_type.model_fields}
    except AttributeError:
        return None
    try:
        return expected_type.model_validate(field_values, strict=True)
    except (TypeError, ValidationError, ValueError):
        return None


def _require_canonical_symbol(name: str, symbol: object) -> str:
    if type(symbol) is not str or not symbol.strip() or symbol != symbol.strip():
        raise RiskOnCorrelationInputError(
            f"{name} must be a non-empty, whitespace-trimmed str, got {symbol!r}"
        )
    return symbol


def _require_canonical_signal_action(value: object) -> SignalAction:
    if type(value) is not SignalAction or value not in SignalAction:
        raise RiskOnCorrelationInputError(
            f"candidate_action must be a genuine SignalAction member, got {value!r}"
        )
    return value


def _require_canonical_positions(value: object) -> tuple[Position, ...]:
    if type(value) is not tuple:
        raise RiskOnCorrelationInputError("current_positions must be supplied as an exact tuple")
    canonical: list[Position] = []
    seen_symbols: set[str] = set()
    for index, item in enumerate(value):
        canonical_item = _reconstruct_canonical(item, Position)
        if canonical_item is None:
            raise RiskOnCorrelationInputError(
                f"current_positions[{index}] must satisfy canonical Position semantics"
            )
        if canonical_item.symbol in seen_symbols:
            raise RiskOnCorrelationInputError(
                f"current_positions must not contain more than one Position for symbol "
                f"{canonical_item.symbol!r}"
            )
        seen_symbols.add(canonical_item.symbol)
        canonical.append(canonical_item)
    return tuple(canonical)


def _is_long(current_positions: tuple[Position, ...], symbol: str) -> bool:
    return any(
        position.symbol == symbol and position.quantity > 0 for position in current_positions
    )


def evaluate_risk_on_correlation(
    *,
    risk_config: RiskConfig,
    current_positions: tuple[Position, ...],
    candidate_symbol: str,
    candidate_action: SignalAction,
) -> RiskOnCorrelationResult:
    """Return the complete, deterministic risk-on correlation finding for
    one candidate. Never raises for a genuine block -- only
    :class:`RiskOnCorrelationInputError` for malformed input.

    Only an ``ENTER_LONG`` candidate whose symbol is a member of
    ``risk_config.risk_on_symbols``, while both SPY and QQQ are currently
    long (a real ``Position`` with strictly positive ``quantity`` present
    for each), is blocked. ``ENTER_SHORT``, ``EXIT_LONG``, ``EXIT_SHORT``,
    a candidate symbol outside ``risk_on_symbols``, or either of SPY/QQQ
    not currently long are all documented no-ops.
    """
    canonical_config = _reconstruct_canonical(risk_config, RiskConfig)
    if canonical_config is None:
        raise RiskOnCorrelationInputError("risk_config must satisfy canonical RiskConfig semantics")
    canonical_positions = _require_canonical_positions(current_positions)
    canonical_symbol = _require_canonical_symbol("candidate_symbol", candidate_symbol)
    canonical_action = _require_canonical_signal_action(candidate_action)

    spy_is_long = _is_long(canonical_positions, "SPY")
    qqq_is_long = _is_long(canonical_positions, "QQQ")

    blocked = (
        canonical_config.risk_on_correlation_rule is True
        and spy_is_long
        and qqq_is_long
        and canonical_action == SignalAction.ENTER_LONG
        and canonical_symbol in canonical_config.risk_on_symbols
    )

    findings: list[RiskOnCorrelationFinding] = []
    if blocked:
        findings.append(
            RiskOnCorrelationFinding(
                kind=RiskOnCorrelationFindingKind.RISK_ON_CORRELATION_BLOCKED,
                candidate_symbol=canonical_symbol,
                candidate_action=canonical_action,
                detail=(
                    f"SPY and QQQ are both long; {canonical_symbol} is a member of "
                    f"risk_on_symbols {canonical_config.risk_on_symbols!r} and cannot open "
                    "additional long exposure"
                ),
            )
        )

    return RiskOnCorrelationResult(findings=tuple(findings))


def require_risk_on_correlation(
    *,
    risk_config: RiskConfig,
    current_positions: tuple[Position, ...],
    candidate_symbol: str,
    candidate_action: SignalAction,
) -> RiskOnCorrelationResult:
    """Return the admissible :class:`RiskOnCorrelationResult`, or raise
    :class:`RiskOnCorrelationViolationError` fail-closed."""
    result = evaluate_risk_on_correlation(
        risk_config=risk_config,
        current_positions=current_positions,
        candidate_symbol=candidate_symbol,
        candidate_action=candidate_action,
    )
    if result.findings:
        raise RiskOnCorrelationViolationError(result)
    return result
