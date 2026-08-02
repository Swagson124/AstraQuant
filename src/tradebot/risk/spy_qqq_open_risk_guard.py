"""Pure SPY+QQQ combined open-risk cap evaluator (Phase 7 policy-fast slice).

PROJECT.md §6: "SPY + QQQ combined open risk <= 1.5%" (``RiskConfig.
spy_qqq_combined_open_risk_max_pct``). This is a genuinely distinct cap
from ``risk.position_limits``'s per-position/gross *notional* caps: open
risk is the exact dollar amount that would be lost if a position or
active entry reservation were stopped out at its own protective stop
distance -- ``quantity * stop_distance`` -- never notional (``quantity *
current_price``) alone. A large, tightly-stopped position can carry far
less open risk than a small, loosely-stopped one at the same notional;
conflating the two would silently mis-price the real 1.5% budget this
cap exists to enforce.

:class:`PositionStopRiskEvidence` is the narrow, self-verifying evidence
unit this module consumes: one existing SPY/QQQ position's or active
entry reservation's exact ``quantity``/``stop_distance``/(self-checked)
``open_risk_amount``. Provenance of that evidence -- which broker
position or reservation it came from, how fresh its stop distance is --
is a future execution-adapter's job (the same "caller-supplied evidence"
boundary ``risk.atr_stop_sizing``/``risk.position_limits`` already draw
for ATR/candidate-notional evidence); nothing here builds it from a
broker or SQLite read.

:func:`evaluate_spy_qqq_open_risk` sums every supplied existing SPY/QQQ
open-risk contribution, adds the proposed candidate's own contribution
only when the candidate itself is for SPY or QQQ (a candidate for any
other symbol, e.g. BTC/USD, cannot affect this cap and is a documented
no-op), and compares the exact result against
``account_equity * spy_qqq_combined_open_risk_max_pct / 100`` -- equality
at the cap is admissible, only a strict excess is a finding.

Performs no I/O, imports no execution or broker module, and makes no
per-position/gross-notional, correlation, daily-loss, drawdown, or
kill-switch decision. All arithmetic is exact: it reuses
``core.exposure_ledger``'s own exact-Decimal-tuple primitives, so it can
never consult the ambient Decimal context's precision, rounding, or
traps. Every unsafe nested DTO or config bypass
(``model_construct``/``model_copy(update=...)``) is reconstructed through
ordinary validated construction before any capital math runs, the same
defense-in-depth pattern ``risk.position_limits`` uses.
"""

from __future__ import annotations

from decimal import Decimal
from enum import StrEnum
from typing import TypeVar

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import _exact_product, _exact_sum

_CanonicalModelT = TypeVar("_CanonicalModelT", bound=BaseModel)

_SPY_QQQ_SYMBOLS = frozenset({"SPY", "QQQ"})

_MAX_EXACT_MONEY_INTEGER_DIGITS = 19
"""Matches ``core.scaled_decimal.MAX_SCALED_INT``'s digit count
(``2**63 - 1``) and ``risk.position_limits``'s own bound: the
repository's persisted-money magnitude boundary for a signed 64-bit
SQLite ``INTEGER`` column."""

_MAX_EXACT_MONEY_FRACTIONAL_SCALE = 8
"""Matches ``core.scaled_decimal.MAX_SUPPORTED_SCALE``."""


class SpyQqqOpenRiskInputError(ValueError):
    """Raised for any malformed, non-canonical, hostile-exponent, or
    otherwise invalid input to this module, before any capital math
    runs."""


class PositionStopRiskEvidence(BaseModel):
    """One existing SPY/QQQ position's or active entry reservation's
    authoritative open-risk contribution, or a proposed candidate's own
    contribution: the exact dollar amount that would be lost if exactly
    ``quantity`` units were stopped out at exactly ``stop_distance`` per
    unit -- never notional alone. Self-verifying: construction recomputes
    and compares ``open_risk_amount`` against the exact product of
    ``quantity`` and ``stop_distance``, so ordinary construction can never
    produce evidence whose stored amount disagrees with its own content
    (the same self-check pattern ``core.exposure_ledger.SymbolExposure``
    uses for ``total_notional``).

    A flat/fully-exited position is the *absence* of evidence, not a
    zero-quantity entry -- matching ``core.models.Position``'s own "a flat
    position is the absence of a Position" convention -- so ``quantity``
    and ``stop_distance`` must both be strictly positive.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    symbol: str
    quantity: Decimal
    stop_distance: Decimal
    open_risk_amount: Decimal

    @model_validator(mode="after")
    def _validate(self) -> PositionStopRiskEvidence:
        if not self.symbol.strip() or self.symbol != self.symbol.strip():
            raise ValueError(
                f"PositionStopRiskEvidence.symbol must be a non-empty, whitespace-trimmed "
                f"str, got {self.symbol!r}"
            )
        for name, value in (
            ("quantity", self.quantity),
            ("stop_distance", self.stop_distance),
            ("open_risk_amount", self.open_risk_amount),
        ):
            if type(value) is not Decimal or not value.is_finite():
                raise ValueError(
                    f"PositionStopRiskEvidence.{name} must be a finite Decimal, got {value!r}"
                )
            if value <= 0:
                raise ValueError(
                    f"PositionStopRiskEvidence.{name} must be strictly positive, got {value!r}"
                )
        expected = _exact_product(self.quantity, self.stop_distance)
        if self.open_risk_amount != expected:
            raise ValueError(
                "PositionStopRiskEvidence.open_risk_amount must equal quantity * "
                f"stop_distance exactly, got {self.open_risk_amount!r} != {expected!r} "
                f"({self.quantity!r} * {self.stop_distance!r})"
            )
        return self


class SpyQqqOpenRiskFindingKind(StrEnum):
    """Stable categories emitted by the SPY/QQQ open-risk evaluator."""

    SPY_QQQ_COMBINED_OPEN_RISK_CAP_EXCEEDED = "SPY_QQQ_COMBINED_OPEN_RISK_CAP_EXCEEDED"


class SpyQqqOpenRiskFinding(BaseModel):
    """One deterministic reason the combined SPY+QQQ open risk cannot be
    admitted."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: SpyQqqOpenRiskFindingKind
    existing_open_risk_amount: Decimal
    candidate_open_risk_amount: Decimal
    resulting_open_risk_amount: Decimal
    cap_open_risk_amount: Decimal
    detail: str


class SpyQqqOpenRiskResult(BaseModel):
    """Complete immutable evaluation result for one candidate."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    findings: tuple[SpyQqqOpenRiskFinding, ...]


class SpyQqqOpenRiskViolationError(Exception):
    """Raised when ``require_spy_qqq_open_risk`` rejects a candidate whose
    resulting combined SPY+QQQ open risk strictly exceeds the configured
    cap."""

    def __init__(self, result: SpyQqqOpenRiskResult) -> None:
        self.result = result
        super().__init__(
            f"SPY/QQQ combined open risk rejected candidate with {len(result.findings)} finding(s)"
        )


def _has_exact_declared_field_shape(value: object, expected_type: type[BaseModel]) -> bool:
    """True only when ``value``'s own instance ``__dict__`` contains
    exactly ``expected_type``'s declared fields -- no more, no fewer,
    catching a ``model_copy(update={...})`` bypass on an
    ``extra='forbid'`` model that writes straight into ``__dict__``
    without validation (same pattern ``risk.position_limits`` uses)."""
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


def _require_bounded_exact_money(name: str, value: Decimal) -> None:
    """Cheaply reject a Decimal whose exponent or coefficient falls
    outside the repository's persisted-money domain, using only integer
    length/exponent comparisons -- never ``10 ** exponent`` -- before any
    of this module's own exact arithmetic runs (same defense
    ``risk.position_limits._require_bounded_exact_money`` performs)."""
    if type(value) is not Decimal or not value.is_finite():
        raise SpyQqqOpenRiskInputError(f"{name} must be a finite Decimal, got {value!r}")
    _sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise SpyQqqOpenRiskInputError(f"{name} must have a finite integer exponent, got {value!r}")
    if -exponent > _MAX_EXACT_MONEY_FRACTIONAL_SCALE:
        raise SpyQqqOpenRiskInputError(
            f"{name} has more fractional precision than the persisted-money domain "
            f"supports, got {value!r}"
        )
    if len(digits) + exponent + _MAX_EXACT_MONEY_FRACTIONAL_SCALE > _MAX_EXACT_MONEY_INTEGER_DIGITS:
        raise SpyQqqOpenRiskInputError(
            f"{name} exceeds the persisted-money magnitude domain, got {value!r}"
        )


def _preflight_evidence_money_fields(name: str, value: object) -> bool:
    """Cheaply reject a hostile Decimal exponent/coefficient in one of
    ``value``'s declared money-shaped fields before ``model_validate``
    ever runs against a reconstructed ``PositionStopRiskEvidence`` --
    whose own ``model_validator`` recomputes ``quantity * stop_distance``
    with ``_exact_product`` and has no such guard for adversarially large
    operands."""
    for field_name in ("quantity", "stop_distance", "open_risk_amount"):
        field_value = getattr(value, field_name, None)
        if type(field_value) is not Decimal:
            return False
        try:
            _require_bounded_exact_money(f"{name}.{field_name}", field_value)
        except SpyQqqOpenRiskInputError:
            return False
    return True


def _reconstruct_canonical_evidence(value: object, name: str) -> PositionStopRiskEvidence:
    if type(value) is not PositionStopRiskEvidence:
        raise SpyQqqOpenRiskInputError(
            f"{name} must be a PositionStopRiskEvidence instance, got {value!r}"
        )
    if not _has_exact_declared_field_shape(value, PositionStopRiskEvidence):
        raise SpyQqqOpenRiskInputError(
            f"{name} does not satisfy canonical PositionStopRiskEvidence field shape"
        )
    if not _preflight_evidence_money_fields(name, value):
        raise SpyQqqOpenRiskInputError(f"{name} has a hostile or non-Decimal money field")
    canonical = _reconstruct_canonical(value, PositionStopRiskEvidence)
    if canonical is None:
        raise SpyQqqOpenRiskInputError(
            f"{name} must satisfy canonical PositionStopRiskEvidence semantics"
        )
    return canonical


def _require_bounded_positive_decimal(name: str, value: object) -> Decimal:
    if type(value) is not Decimal or not value.is_finite():
        raise SpyQqqOpenRiskInputError(f"{name} must be a finite Decimal, got {value!r}")
    if value <= 0:
        raise SpyQqqOpenRiskInputError(f"{name} must be strictly positive, got {value!r}")
    _require_bounded_exact_money(name, value)
    return value


def _cap_open_risk_amount(account_equity: Decimal, max_pct: float) -> Decimal:
    """Exact ``account_equity * max_pct / 100`` without ever performing a
    context-consulting Decimal division (same trick
    ``risk.position_limits._cap_notional`` uses)."""
    product = _exact_product(account_equity, Decimal(str(max_pct)))
    sign, digits, exponent = product.as_tuple()
    return Decimal((sign, digits, exponent - 2))


def evaluate_spy_qqq_open_risk(
    *,
    risk_config: RiskConfig,
    account_equity: Decimal,
    existing_open_risk: tuple[PositionStopRiskEvidence, ...],
    candidate: PositionStopRiskEvidence | None,
) -> SpyQqqOpenRiskResult:
    """Return the complete, deterministic set of SPY+QQQ combined
    open-risk cap findings for one candidate. Never raises for a breach --
    only :class:`SpyQqqOpenRiskInputError` for malformed input.

    ``existing_open_risk`` must contain one :class:`PositionStopRiskEvidence`
    per contributing SPY or QQQ position/active entry reservation -- every
    entry's ``symbol`` must be exactly ``"SPY"`` or ``"QQQ"``, fail-closed
    otherwise, since this evaluator's entire contract is SPY/QQQ-specific.
    ``candidate`` is optional and, when supplied for any other symbol
    (e.g. a BTC/USD entry), contributes nothing to this cap -- a documented
    no-op, not an error, since a non-SPY/QQQ candidate genuinely cannot
    affect this cap.
    """
    canonical_config = _reconstruct_canonical(risk_config, RiskConfig)
    if canonical_config is None:
        raise SpyQqqOpenRiskInputError("risk_config must satisfy canonical RiskConfig semantics")
    canonical_equity = _require_bounded_positive_decimal("account_equity", account_equity)

    if type(existing_open_risk) is not tuple:
        raise SpyQqqOpenRiskInputError("existing_open_risk must be supplied as an exact tuple")

    canonical_existing: list[PositionStopRiskEvidence] = []
    for index, item in enumerate(existing_open_risk):
        canonical_item = _reconstruct_canonical_evidence(item, f"existing_open_risk[{index}]")
        if canonical_item.symbol not in _SPY_QQQ_SYMBOLS:
            raise SpyQqqOpenRiskInputError(
                f"existing_open_risk[{index}].symbol must be 'SPY' or 'QQQ', "
                f"got {canonical_item.symbol!r}"
            )
        canonical_existing.append(canonical_item)

    if candidate is None:
        candidate_amount = Decimal(0)
    else:
        canonical_candidate = _reconstruct_canonical_evidence(candidate, "candidate")
        if canonical_candidate.symbol in _SPY_QQQ_SYMBOLS:
            candidate_amount = canonical_candidate.open_risk_amount
        else:
            candidate_amount = Decimal(0)

    existing_sum = _exact_sum(item.open_risk_amount for item in canonical_existing)
    resulting = _exact_sum((existing_sum, candidate_amount))
    cap = _cap_open_risk_amount(
        canonical_equity, canonical_config.spy_qqq_combined_open_risk_max_pct
    )

    findings: list[SpyQqqOpenRiskFinding] = []
    if resulting > cap:
        findings.append(
            SpyQqqOpenRiskFinding(
                kind=SpyQqqOpenRiskFindingKind.SPY_QQQ_COMBINED_OPEN_RISK_CAP_EXCEEDED,
                existing_open_risk_amount=existing_sum,
                candidate_open_risk_amount=candidate_amount,
                resulting_open_risk_amount=resulting,
                cap_open_risk_amount=cap,
                detail=(
                    f"resulting SPY+QQQ combined open risk {resulting} exceeds the cap {cap} "
                    f"({canonical_config.spy_qqq_combined_open_risk_max_pct}% of account equity "
                    f"{canonical_equity})"
                ),
            )
        )

    return SpyQqqOpenRiskResult(findings=tuple(findings))


def require_spy_qqq_open_risk(
    *,
    risk_config: RiskConfig,
    account_equity: Decimal,
    existing_open_risk: tuple[PositionStopRiskEvidence, ...],
    candidate: PositionStopRiskEvidence | None,
) -> SpyQqqOpenRiskResult:
    """Return the admissible :class:`SpyQqqOpenRiskResult`, or raise
    :class:`SpyQqqOpenRiskViolationError` fail-closed."""
    result = evaluate_spy_qqq_open_risk(
        risk_config=risk_config,
        account_equity=account_equity,
        existing_open_risk=existing_open_risk,
        candidate=candidate,
    )
    if result.findings:
        raise SpyQqqOpenRiskViolationError(result)
    return result
