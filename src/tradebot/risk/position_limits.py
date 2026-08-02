"""Pure per-position and gross committed-notional cap evaluator (Phase 7B
Slice 15).

Consumes one already-canonical, broker-grounded :class:`ExposureLedgerSnapshot`
(Slice 10) and one already-canonical :class:`RiskConfig` and decides only
whether a candidate order's resulting committed notional for one symbol, and
for the account's gross committed notional, would exceed the
``per_position_max_pct``/``gross_exposure_max_pct`` caps expressed as a
percent of the snapshot's account equity.

Performs no I/O, imports no execution or broker module, and makes no
sizing, ATR, SPY/QQQ open-risk, correlation, daily-loss, drawdown, or kill-
switch decision — see the plan's explicit exclusions. Every unsafe nested
DTO or config bypass (``model_construct``/``model_copy(update=...)``) is
reconstructed through ordinary validated construction before any capital
math runs, the same defense-in-depth pattern
``risk.exposure_ledger._reconstruct_canonical_obligation`` and
``risk.broker_snapshot_authority._reconstruct_canonical_model`` use. All
arithmetic is exact: it reuses ``core.exposure_ledger._exact_sum``/
``_exact_product`` and reads/builds Decimal tuples directly, so it can never
consult the ambient Decimal context's precision, rounding, or traps.
"""

from __future__ import annotations

from decimal import Decimal
from enum import StrEnum
from typing import TypeVar

from pydantic import BaseModel, ConfigDict, ValidationError

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import (
    EntryExposureObligation,
    ExposureLedgerSnapshot,
    SymbolExposure,
    _exact_product,
    _exact_sum,
)

_CanonicalModelT = TypeVar("_CanonicalModelT", bound=BaseModel)

_MAX_EXACT_MONEY_INTEGER_DIGITS = 19
"""Matches ``core.scaled_decimal.MAX_SCALED_INT``'s digit count
(``2**63 - 1``): the repository's persisted-money magnitude boundary for a
signed 64-bit SQLite ``INTEGER`` column. Not imported directly, to keep
this module's exact import allowlist unchanged (see
``test_position_limits_import_surface_is_pure``)."""

_MAX_EXACT_MONEY_FRACTIONAL_SCALE = 8
"""Matches ``core.scaled_decimal.MAX_SUPPORTED_SCALE``: the repository's
persisted-money precision boundary."""


class PositionLimitFindingKind(StrEnum):
    """Stable categories emitted by the position-limits evaluator."""

    PER_POSITION_CAP_EXCEEDED = "PER_POSITION_CAP_EXCEEDED"
    GROSS_EXPOSURE_CAP_EXCEEDED = "GROSS_EXPOSURE_CAP_EXCEEDED"


class PositionLimitFinding(BaseModel):
    """One deterministic reason a candidate notional cannot be admitted."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: PositionLimitFindingKind
    symbol: str
    candidate_notional: Decimal
    resulting_notional: Decimal
    cap_notional: Decimal
    detail: str


class PositionLimitResult(BaseModel):
    """Complete immutable evaluation result for one candidate notional."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    findings: tuple[PositionLimitFinding, ...]


class PositionLimitInputError(ValueError):
    """Raised when the supplied snapshot, risk config, symbol, or candidate
    notional cannot become canonical evaluator input, before any capital
    math runs."""


class PositionLimitViolationError(Exception):
    """Raised when ``require_position_limits`` rejects a candidate notional
    that strictly exceeds a per-position or gross exposure cap."""

    def __init__(self, result: PositionLimitResult) -> None:
        self.result = result
        super().__init__(
            f"position limits rejected candidate notional with {len(result.findings)} finding(s)"
        )


def _has_exact_declared_field_shape(value: object, expected_type: type[BaseModel]) -> bool:
    """True only when ``value``'s own instance ``__dict__`` contains
    exactly ``expected_type``'s declared fields — no more, no fewer. A
    ``model_copy(update={...})`` bypass on an ``extra='forbid'`` model
    writes straight into ``__dict__`` without validation, so an
    undeclared key can survive there even though ``model_fields`` never
    grows; only reading ``vars(value)`` directly, rather than iterating
    ``expected_type.model_fields``, can catch it."""
    try:
        return set(vars(value)) == set(expected_type.model_fields)
    except TypeError:
        return False


_CANONICAL_MONEY_FIELD_NAMES: dict[type[BaseModel], tuple[str, ...]] = {
    SymbolExposure: ("position_notional", "reserved_notional", "total_notional"),
    EntryExposureObligation: ("original_notional",),
}
"""Declared Decimal money fields that ``core.exposure_ledger``'s own
``model_validator``s leave exponent/coefficient-unbounded before summing
them (``SymbolExposure``/``EntryExposureObligation``): these must be
preflighted here, cheaply and without arithmetic, before ``model_validate``
ever runs."""

_SNAPSHOT_MONEY_FIELD_NAMES = (
    "account_equity",
    "gross_position_notional",
    "reserved_entry_notional",
    "gross_committed_notional",
)
"""``ExposureLedgerSnapshot``'s own top-level declared Decimal money
fields, similarly unbounded by ``core.exposure_ledger`` before its
``model_validator`` sums them against the (by then already-canonical)
nested positions/obligations."""


def _preflight_declared_money_fields(
    field_values: dict[str, object], names: tuple[str, ...]
) -> bool:
    """Cheaply reject a hostile Decimal exponent/coefficient in one of
    ``names`` before any canonical ``model_validate`` call, since
    ``core.exposure_ledger``'s own validators sum these fields with
    ``_exact_sum``/``_exact_product`` and have no such guard for them. A
    value whose exact runtime type is not ``Decimal`` -- including a
    ``Decimal`` subclass -- is rejected outright here rather than left to
    ``model_validate``'s own strict-type rejection: strict Pydantic's
    ``isinstance``-based Decimal check accepts a ``Decimal`` subclass and
    preserves its exponent/coefficient, so a hostile-exponent subclass
    smuggled in through an unsafe ``model_copy`` bypass could otherwise
    reach ``model_validate`` and, from there, unguarded exact arithmetic."""
    for name in names:
        value = field_values.get(name)
        if type(value) is not Decimal:
            return False
        try:
            _require_bounded_exact_money(name, value)
        except PositionLimitInputError:
            return False
    return True


def _reconstruct_canonical(
    value: object, expected_type: type[_CanonicalModelT]
) -> _CanonicalModelT | None:
    """Strictly re-derive ``value`` as a genuine ``expected_type`` instance:
    an unsafe ``model_construct``/``model_copy(update=...)`` bypass that
    smuggled in an invalid, inconsistent, or wholly undeclared field can
    never silently flow into cap math. Rejects a hostile declared money
    field's exponent/coefficient before ``model_validate`` ever runs, since
    ``expected_type``'s own core validator may sum such fields without a
    bound guard."""
    if type(value) is not expected_type:
        return None
    if not _has_exact_declared_field_shape(value, expected_type):
        return None
    try:
        field_values = {name: getattr(value, name) for name in expected_type.model_fields}
    except AttributeError:
        return None
    if not _preflight_declared_money_fields(
        field_values, _CANONICAL_MONEY_FIELD_NAMES.get(expected_type, ())
    ):
        return None
    try:
        return expected_type.model_validate(field_values, strict=True)
    except (TypeError, ValidationError, ValueError):
        return None


def _reconstruct_canonical_snapshot(value: object) -> ExposureLedgerSnapshot | None:
    if type(value) is not ExposureLedgerSnapshot:
        return None
    if not _has_exact_declared_field_shape(value, ExposureLedgerSnapshot):
        return None
    try:
        top_level_money_field_values = {
            name: getattr(value, name) for name in _SNAPSHOT_MONEY_FIELD_NAMES
        }
    except AttributeError:
        return None
    # Preflight the top-level money fields before touching any nested
    # position/obligation: reconstructing even an untampered, legitimate
    # nested SymbolExposure/EntryExposureObligation below runs its own real
    # core-validator arithmetic, so a hostile top-level field must be
    # rejected first, before that unrelated legitimate arithmetic ever runs.
    if not _preflight_declared_money_fields(
        top_level_money_field_values, _SNAPSHOT_MONEY_FIELD_NAMES
    ):
        return None
    try:
        if type(value.positions) is not tuple or type(value.entry_obligations) is not tuple:
            return None
        canonical_positions = tuple(
            _reconstruct_canonical(position, SymbolExposure) for position in value.positions
        )
        if any(position is None for position in canonical_positions):
            return None
        canonical_obligations = tuple(
            _reconstruct_canonical(obligation, EntryExposureObligation)
            for obligation in value.entry_obligations
        )
        if any(obligation is None for obligation in canonical_obligations):
            return None
        field_values = {name: getattr(value, name) for name in ExposureLedgerSnapshot.model_fields}
        field_values["positions"] = canonical_positions
        field_values["entry_obligations"] = canonical_obligations
    except AttributeError:
        return None
    try:
        return ExposureLedgerSnapshot.model_validate(field_values, strict=True)
    except (TypeError, ValidationError, ValueError):
        return None


def _require_canonical_symbol(symbol: object) -> str:
    if type(symbol) is not str or not symbol.strip() or symbol != symbol.strip():
        raise PositionLimitInputError(
            f"symbol must be a non-empty, whitespace-trimmed str, got {symbol!r}"
        )
    return symbol


def _require_bounded_exact_money(name: str, value: Decimal) -> None:
    """Cheaply reject a Decimal whose exponent or coefficient falls outside
    the repository's persisted-money domain (``core.scaled_decimal``'s
    signed 64-bit scaled-integer bound), using only integer
    length/exponent comparisons -- never ``10 ** exponent`` -- before any
    of this module's own exact arithmetic runs. Without this, an
    adversarial exponent such as ``1E+1000000000`` or ``1E-1000000000``
    could force ``_exact_sum``/``_exact_product``'s exponent alignment to
    materialize an unboundedly large integer."""
    _sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise PositionLimitInputError(f"{name} must have a finite integer exponent, got {value!r}")
    if -exponent > _MAX_EXACT_MONEY_FRACTIONAL_SCALE:
        raise PositionLimitInputError(
            f"{name} has more fractional precision than the persisted-money domain "
            f"supports, got {value!r}"
        )
    if len(digits) + exponent + _MAX_EXACT_MONEY_FRACTIONAL_SCALE > _MAX_EXACT_MONEY_INTEGER_DIGITS:
        raise PositionLimitInputError(
            f"{name} exceeds the persisted-money magnitude domain, got {value!r}"
        )


def _require_valid_candidate_notional(value: object) -> Decimal:
    if type(value) is not Decimal or not value.is_finite():
        raise PositionLimitInputError(f"candidate_notional must be a finite Decimal, got {value!r}")
    if value <= 0:
        raise PositionLimitInputError(
            f"candidate_notional must be strictly positive, got {value!r}"
        )
    _require_bounded_exact_money("candidate_notional", value)
    return value


def _require_usd_account_currency(account_currency: str) -> None:
    if account_currency != "USD":
        raise PositionLimitInputError(
            f"snapshot.account_currency must be exactly 'USD', got {account_currency!r}"
        )


def _require_positive_account_equity(account_equity: Decimal) -> None:
    if account_equity <= 0:
        raise PositionLimitInputError(
            f"snapshot.account_equity must be strictly positive, got {account_equity!r}"
        )
    _require_bounded_exact_money("snapshot.account_equity", account_equity)


def _canonical_unsigned_percent(value: Decimal) -> Decimal:
    """Collapse a signed-zero percent Decimal (``Decimal(str(-0.0))``, the
    exact value a ``RiskConfig`` percent field's legitimate 0% limit can
    produce when the underlying float is negative zero) to unsigned
    ``Decimal(0)``. A 0% limit is mathematically valid -- ``_exact_product``
    rejects any negative *sign* bit regardless of numeric value, so a
    caller multiplying by this Decimal must never let ``-0.0``'s sign bit
    leak into that rejection and raise for an otherwise-valid zero limit."""
    if value == 0:
        return Decimal(0)
    return value


def _cap_notional(account_equity: Decimal, max_pct: float) -> Decimal:
    """Exact ``account_equity * max_pct / 100`` without ever performing a
    context-consulting Decimal division: the exact product's own
    ``(sign, digits, exponent)`` tuple is rebuilt with its exponent shifted
    by two, which is exactly what dividing by the exact power of ten 100
    means for an already-exact Decimal."""
    product = _exact_product(account_equity, Decimal(str(max_pct)))
    sign, digits, exponent = product.as_tuple()
    return Decimal((sign, digits, exponent - 2))


def evaluate_position_limits(
    *,
    snapshot: ExposureLedgerSnapshot,
    risk_config: RiskConfig,
    symbol: str,
    candidate_notional: Decimal,
) -> PositionLimitResult:
    """Return the complete, deterministic set of per-position/gross
    exposure cap findings for one candidate notional. Never raises for a
    breach — only :class:`PositionLimitInputError` for malformed input."""
    canonical_config = _reconstruct_canonical(risk_config, RiskConfig)
    if canonical_config is None:
        raise PositionLimitInputError("risk_config must satisfy canonical RiskConfig semantics")
    canonical_snapshot = _reconstruct_canonical_snapshot(snapshot)
    if canonical_snapshot is None:
        raise PositionLimitInputError(
            "snapshot must satisfy canonical ExposureLedgerSnapshot semantics"
        )
    canonical_symbol = _require_canonical_symbol(symbol)
    canonical_candidate_notional = _require_valid_candidate_notional(candidate_notional)
    _require_usd_account_currency(canonical_snapshot.account_currency)
    _require_positive_account_equity(canonical_snapshot.account_equity)

    existing_position_notional = next(
        (
            position.total_notional
            for position in canonical_snapshot.positions
            if position.symbol == canonical_symbol
        ),
        Decimal(0),
    )
    _require_bounded_exact_money(
        f"snapshot position {canonical_symbol!r} total_notional", existing_position_notional
    )
    _require_bounded_exact_money(
        "snapshot.gross_committed_notional", canonical_snapshot.gross_committed_notional
    )

    per_position_resulting = _exact_sum((existing_position_notional, canonical_candidate_notional))
    per_position_cap = _cap_notional(
        canonical_snapshot.account_equity, canonical_config.per_position_max_pct
    )

    gross_resulting = _exact_sum(
        (canonical_snapshot.gross_committed_notional, canonical_candidate_notional)
    )
    gross_cap = _cap_notional(
        canonical_snapshot.account_equity, canonical_config.gross_exposure_max_pct
    )

    findings: list[PositionLimitFinding] = []
    if per_position_resulting > per_position_cap:
        findings.append(
            PositionLimitFinding(
                kind=PositionLimitFindingKind.PER_POSITION_CAP_EXCEEDED,
                symbol=canonical_symbol,
                candidate_notional=canonical_candidate_notional,
                resulting_notional=per_position_resulting,
                cap_notional=per_position_cap,
                detail=(
                    f"resulting per-position notional {per_position_resulting} for "
                    f"{canonical_symbol} exceeds the per-position cap {per_position_cap} "
                    f"({canonical_config.per_position_max_pct}% of account equity "
                    f"{canonical_snapshot.account_equity})"
                ),
            )
        )
    if gross_resulting > gross_cap:
        findings.append(
            PositionLimitFinding(
                kind=PositionLimitFindingKind.GROSS_EXPOSURE_CAP_EXCEEDED,
                symbol=canonical_symbol,
                candidate_notional=canonical_candidate_notional,
                resulting_notional=gross_resulting,
                cap_notional=gross_cap,
                detail=(
                    f"resulting gross committed notional {gross_resulting} exceeds the gross "
                    f"exposure cap {gross_cap} ({canonical_config.gross_exposure_max_pct}% of "
                    f"account equity {canonical_snapshot.account_equity})"
                ),
            )
        )
    findings.sort(key=lambda finding: finding.kind.value)

    return PositionLimitResult(findings=tuple(findings))


def require_position_limits(
    *,
    snapshot: ExposureLedgerSnapshot,
    risk_config: RiskConfig,
    symbol: str,
    candidate_notional: Decimal,
) -> PositionLimitResult:
    """Return the admissible :class:`PositionLimitResult`, or raise
    :class:`PositionLimitViolationError` fail-closed."""
    result = evaluate_position_limits(
        snapshot=snapshot,
        risk_config=risk_config,
        symbol=symbol,
        candidate_notional=candidate_notional,
    )
    if result.findings:
        raise PositionLimitViolationError(result)
    return result
