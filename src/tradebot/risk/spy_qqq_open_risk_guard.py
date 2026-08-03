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

Three evidence inputs:

- ``portfolio_snapshot: PortfolioSnapshot`` (``core.portfolio_snapshot``) --
  the same broker-grounded snapshot every other risk evaluator in this
  composition consumes. This evaluator reads only ``.positions`` (to know
  which SPY/QQQ symbols genuinely have an open position) and
  ``.account_snapshot_identity`` (to cross-check against ``snapshot``
  below) -- it does not itself prove the snapshot came from a real broker
  read; that provenance is the composer/runtime boundary's job (see
  ``core.spy_qqq_open_risk_evidence`` module docstring).
- ``existing_positions: tuple[PositionStopRiskEvidence, ...]``
  (``core.spy_qqq_open_risk_evidence``) -- every currently-open SPY/QQQ
  *position*'s own stop-distance-based open risk. Must contain exactly one
  entry per real SPY/QQQ symbol present in ``portfolio_snapshot.positions``,
  and no entry for any other symbol -- a caller can no longer silently omit
  a real position's evidence (or fabricate evidence for a symbol with no
  real position) without this evaluator detecting the mismatch and
  rejecting fail-closed. Each matching entry's ``quantity`` must also equal
  ``abs(portfolio_snapshot.positions[symbol].quantity)`` exactly -- symbol
  presence alone does not prove the evidence covers the *real* position
  size; a caller could otherwise supply real symbols with a fabricated,
  understated quantity (understating this cap's true open risk) alongside a
  correspondingly fabricated ``open_risk_amount``. Each position's own
  stop-distance accuracy/freshness remains caller-supplied (the same
  "caller-supplied evidence" boundary ``risk.atr_stop_sizing``/
  ``risk.position_limits`` already draw) -- this only closes the
  *completeness*/*quantity* gap, not the per-position stop-distance
  provenance gap.
- ``snapshot: SpyQqqOpenRiskSnapshot`` (``core.spy_qqq_open_risk_evidence``)
  -- one self-verifying evidence unit built by
  ``execution.spy_qqq_open_risk_adapter.SpyQqqOpenRiskAdapter`` binding the
  account's own equity together with the active SPY/QQQ entry-reservation
  risk set (``entry_reservations.original_risk_amount``). Its
  ``account_snapshot_identity`` must agree with ``portfolio_snapshot``'s own
  -- proving both were built from the same underlying evidence, not
  independently assembled by the caller. Its ``account_equity`` must also
  equal ``portfolio_snapshot.account.equity`` exactly -- ``SpyQqqOpenRiskSnapshot``'s
  own construction-time self-check only proves internal consistency (its
  stored ``snapshot_identity`` hash matches a recomputation from its own
  fields), never that its ``account_equity`` actually came from the real
  account; a caller could otherwise pair a real ``account_snapshot_identity``
  string with an arbitrary, independently-fabricated ``account_equity`` that
  still satisfies that self-check. This is a self-consistency proof, not a
  provenance guarantee (see ``core.spy_qqq_open_risk_evidence`` module
  docstring for exactly what it does and does not prove).

``candidate: PositionStopRiskEvidence`` is mandatory (never ``None``): an
entry-admission verdict must always be evaluated against an explicit
candidate, never silently skipped. A candidate for any symbol other than
SPY/QQQ (e.g. BTC/USD) contributes zero to this cap -- a documented no-op,
not an error, since it genuinely cannot affect this cap.

:func:`evaluate_spy_qqq_open_risk` sums every existing SPY/QQQ position's
open risk, every active SPY/QQQ entry-reservation's risk from ``snapshot``,
and the candidate's own contribution, then compares the exact result
against ``snapshot.account_equity * spy_qqq_combined_open_risk_max_pct /
100`` -- equality at the cap is admissible, only a strict excess is a
finding.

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

from decimal import Decimal, DecimalException
from enum import StrEnum
from typing import TypeVar

from pydantic import BaseModel, ConfigDict, ValidationError

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import _exact_product, _exact_sum
from tradebot.core.models import AccountInfo, Position
from tradebot.core.portfolio_snapshot import PortfolioSnapshot
from tradebot.core.spy_qqq_open_risk_evidence import (
    PositionStopRiskEvidence,
    SpyQqqEntryRiskEvidence,
    SpyQqqOpenRiskSnapshot,
)
from tradebot.risk.position_limits import _canonical_unsigned_percent

__all__ = [
    "PositionStopRiskEvidence",
    "SpyQqqEntryRiskEvidence",
    "SpyQqqOpenRiskSnapshot",
    "SpyQqqOpenRiskFinding",
    "SpyQqqOpenRiskFindingKind",
    "SpyQqqOpenRiskInputError",
    "SpyQqqOpenRiskResult",
    "SpyQqqOpenRiskViolationError",
    "evaluate_spy_qqq_open_risk",
    "require_spy_qqq_open_risk",
]

_CanonicalModelT = TypeVar("_CanonicalModelT", bound=BaseModel)

_SPY_QQQ_SYMBOLS = frozenset({"SPY", "QQQ"})

_INTEGER_DIGIT_BOUND = 11
"""Shared bound on the number of digits to the left of the decimal point
every money-shaped Decimal this module accepts may have -- matches
``risk.position_limits``'s own persisted-money magnitude bound (a signed
64-bit SQLite INTEGER at money_scale=8 caps an integer part at 19-8=11
digits), generalized here to fields whose legitimate fractional precision
differs (see per-field scale constants below). Not itself a fractional
scale -- combined with each field's own max fractional scale to derive
that field's total digit budget."""

_QUANTITY_MAX_FRACTIONAL_SCALE = 8
"""Matches ``core.scaled_decimal.MAX_SUPPORTED_SCALE``: a real position's
or candidate's quantity is never scaled finer than this in this codebase."""

_STOP_DISTANCE_MAX_FRACTIONAL_SCALE = 16
"""A stop distance may itself be the exact product of two independently
<=8-fractional-scale Decimals (``risk.atr_stop_sizing.
compute_atr_stop_distance``: ``atr * atr_multiple``, each bounded to
``atr_stop_sizing._MAX_EXACT_DECIMAL_FRACTIONAL_SCALE`` == 8) -- so a
genuine, non-hostile stop_distance can carry up to 16 fractional digits.
Bounding this field to the same scale-8 domain ``quantity``/persisted
money use would wrongly reject that real, approved sizing output."""

_OPEN_RISK_AMOUNT_MAX_FRACTIONAL_SCALE = 24
"""``open_risk_amount = quantity * stop_distance`` exactly: its fractional
scale is the *sum* of the two operands' own max fractional scales (8 + 16),
never independently re-bounded to a coarser, persisted-money-only domain --
that would reject a real, exact, approved derived value (e.g. quantity
405.00000368 * stop_distance 2.469135780 == 999.99999998641967040, scale
17, well within this bound but outside a naively-reused scale-8 bound)."""


class SpyQqqOpenRiskInputError(ValueError):
    """Raised for any malformed, non-canonical, hostile-exponent, or
    otherwise invalid input to this module, before any capital math
    runs."""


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


def _require_bounded_exact_decimal(name: str, value: Decimal, max_fractional_scale: int) -> None:
    """Cheaply reject a Decimal whose exponent or coefficient falls
    outside this field's own bounded domain, using only integer
    length/exponent comparisons -- never ``10 ** exponent`` -- before any
    of this module's own exact arithmetic runs (same defense
    ``risk.position_limits._require_bounded_exact_money`` performs, here
    generalized to a per-field fractional-scale budget rather than one
    shared scale-8 bound -- see the module-level scale constants)."""
    if type(value) is not Decimal or not value.is_finite():
        raise SpyQqqOpenRiskInputError(f"{name} must be a finite Decimal, got {value!r}")
    _sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise SpyQqqOpenRiskInputError(f"{name} must have a finite integer exponent, got {value!r}")
    if -exponent > max_fractional_scale:
        raise SpyQqqOpenRiskInputError(
            f"{name} has more fractional precision than its supported domain allows "
            f"(max {max_fractional_scale} fractional digits), got {value!r}"
        )
    # The +max_fractional_scale term cancels out of both sides of the
    # original "scaled integer digit count" comparison
    # (len(digits) + exponent + scale > INTEGER_DIGIT_BOUND + scale), left
    # here as the simplified len(digits) + exponent > _INTEGER_DIGIT_BOUND.
    if len(digits) + exponent > _INTEGER_DIGIT_BOUND:
        raise SpyQqqOpenRiskInputError(
            f"{name} exceeds the supported magnitude domain, got {value!r}"
        )


_FIELD_MAX_FRACTIONAL_SCALE = {
    "quantity": _QUANTITY_MAX_FRACTIONAL_SCALE,
    "stop_distance": _STOP_DISTANCE_MAX_FRACTIONAL_SCALE,
    "open_risk_amount": _OPEN_RISK_AMOUNT_MAX_FRACTIONAL_SCALE,
}


def _preflight_evidence_money_fields(name: str, value: object) -> bool:
    """Cheaply reject a hostile Decimal exponent/coefficient in one of
    ``value``'s declared money-shaped fields before ``model_validate``
    ever runs against a reconstructed ``PositionStopRiskEvidence`` --
    whose own ``model_validator`` recomputes ``quantity * stop_distance``
    with ``_exact_product`` and has no such guard for adversarially large
    operands."""
    for field_name, max_fractional_scale in _FIELD_MAX_FRACTIONAL_SCALE.items():
        field_value = getattr(value, field_name, None)
        if type(field_value) is not Decimal:
            return False
        try:
            _require_bounded_exact_decimal(
                f"{name}.{field_name}", field_value, max_fractional_scale
            )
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
    _require_bounded_exact_decimal(name, value, _QUANTITY_MAX_FRACTIONAL_SCALE)
    return value


def _cap_open_risk_amount(account_equity: Decimal, max_pct: float) -> Decimal:
    """Exact ``account_equity * max_pct / 100`` without ever performing a
    context-consulting Decimal division (same trick
    ``risk.position_limits._cap_notional`` uses).

    ``max_pct`` is canonicalized through ``risk.position_limits.
    _canonical_unsigned_percent`` first: a legitimate 0% cap
    (``spy_qqq_combined_open_risk_max_pct == -0.0``, a real value
    ``PercentagePolicyField`` admits) converts via ``Decimal(str(-0.0))``
    into the *signed* ``Decimal('-0.0')``, whose sign bit
    ``_exact_product``'s hostile-Decimal defense rejects unconditionally
    even though the value is not actually negative -- the same
    negative-zero-percent leak Phase 7D's daily-loss/drawdown guards fixed
    (reusing their exact remedy here rather than reimplementing it)."""
    canonical_pct = _canonical_unsigned_percent(Decimal(str(max_pct)))
    product = _exact_product(account_equity, canonical_pct)
    sign, digits, exponent = product.as_tuple()
    return Decimal((sign, digits, exponent - 2))


def _reconstruct_canonical_portfolio_snapshot(value: object) -> PortfolioSnapshot:
    """Strictly re-derive ``portfolio_snapshot`` as a genuine
    ``PortfolioSnapshot``, reconstructing each nested ``Position`` and the
    nested ``account: AccountInfo`` bottom-up (the only nested evidence
    this module actually reads) and re-running ``PortfolioSnapshot``'s own
    identity self-check -- defeating a ``model_construct``/
    ``model_copy(update=...)`` bypass on the snapshot itself or on any
    position/account nested inside it. Reconstructing ``account`` matters
    even though pydantic's default ``revalidate_instances="never"`` would
    otherwise let an already-``AccountInfo``-typed field pass through
    unexamined: its ``equity`` is declared ``float`` but nothing stops a
    ``model_construct`` bypass from storing a ``float``/``int`` *subclass*
    instance there whose overridden ``__str__``/``__repr__`` would smuggle
    an arbitrary string into ``_require_portfolio_account_equity_as_decimal``'s
    later ``Decimal(str(...))`` call -- while ``PortfolioSnapshot``'s own
    identity hash (via ``json.dumps``) is computed from the real underlying
    numeric value regardless of that override, so the identity self-check
    alone cannot catch it. Reconstructing ``account`` through ordinary
    strict validation normalizes ``equity`` back to a genuine primitive
    ``float`` first."""
    if type(value) is not PortfolioSnapshot:
        raise SpyQqqOpenRiskInputError(
            f"portfolio_snapshot must be a PortfolioSnapshot instance, got {value!r}"
        )
    if not _has_exact_declared_field_shape(value, PortfolioSnapshot):
        raise SpyQqqOpenRiskInputError("portfolio_snapshot does not satisfy canonical field shape")
    if type(value.positions) is not tuple:
        raise SpyQqqOpenRiskInputError("portfolio_snapshot.positions must be an exact tuple")

    canonical_account = _reconstruct_canonical(value.account, AccountInfo)
    if canonical_account is None:
        raise SpyQqqOpenRiskInputError(
            "portfolio_snapshot.account must satisfy canonical AccountInfo semantics"
        )

    canonical_positions: list[Position] = []
    for index, item in enumerate(value.positions):
        canonical_position = _reconstruct_canonical(item, Position)
        if canonical_position is None:
            raise SpyQqqOpenRiskInputError(
                f"portfolio_snapshot.positions[{index}] must satisfy canonical Position "
                "semantics"
            )
        canonical_positions.append(canonical_position)

    try:
        field_values = {name: getattr(value, name) for name in PortfolioSnapshot.model_fields}
    except AttributeError as exc:
        raise SpyQqqOpenRiskInputError("portfolio_snapshot is missing a declared field") from exc
    field_values["account"] = canonical_account
    field_values["positions"] = tuple(canonical_positions)
    try:
        return PortfolioSnapshot.model_validate(field_values, strict=True)
    except (TypeError, ValidationError, ValueError) as exc:
        raise SpyQqqOpenRiskInputError(
            "portfolio_snapshot must satisfy canonical PortfolioSnapshot semantics"
        ) from exc


def _require_portfolio_account_equity_as_decimal(portfolio_snapshot: PortfolioSnapshot) -> Decimal:
    """Same storage/type defense ``SpyQqqOpenRiskAdapter._require_storage_
    equity`` performs, duplicated here (this module has no dependency on
    ``execution/``): ``AccountInfo.equity`` is declared ``float``, so it
    must be converted through the exact same ``Decimal(str(...))`` path
    before it can ever be compared against ``snapshot.account_equity``.
    Requires the exact primitive ``int``/``float`` type (``type(equity) in
    (int, float)``, never merely ``isinstance``) as defense-in-depth on top
    of ``_reconstruct_canonical_portfolio_snapshot``'s own bottom-up
    ``AccountInfo`` reconstruction -- a ``float``/``int`` *subclass* can
    override ``__str__``/``__repr__`` to smuggle an arbitrary string past
    ``Decimal(str(...))`` while its real numeric value (and therefore any
    identity hash computed over it, e.g. via ``json.dumps``) stays
    unchanged, so this call site never trusts a subclass instance even if
    one somehow reached this point."""
    equity = portfolio_snapshot.account.equity
    if isinstance(equity, bool) or type(equity) not in (int, float):
        raise SpyQqqOpenRiskInputError(
            f"portfolio_snapshot.account.equity must be a real numeric value, got {equity!r}"
        )
    try:
        return Decimal(str(equity))
    except DecimalException as exc:
        raise SpyQqqOpenRiskInputError(
            f"portfolio_snapshot.account.equity {equity!r} could not be converted to an exact "
            "Decimal"
        ) from exc


def _require_position_quantity_magnitude_as_decimal(position: Position) -> Decimal:
    """Same ``float`` storage/type defense as ``_require_portfolio_account_
    equity_as_decimal``, applied to ``Position.quantity`` (also declared
    ``float``) and then made unsigned: ``Position.quantity`` may be negative
    for a short, but open risk is a magnitude, never a signed value (see
    ``PositionStopRiskEvidence``'s own docstring)."""
    quantity = position.quantity
    if isinstance(quantity, bool) or not isinstance(quantity, (int, float)):
        raise SpyQqqOpenRiskInputError(
            f"portfolio_snapshot position {position.symbol!r}.quantity must be a real numeric "
            f"value, got {quantity!r}"
        )
    try:
        # `.copy_abs()`, not the `abs()` builtin: `abs()` on a Decimal is a
        # context-consulting operation (rounds to the ambient context's
        # precision, which can raise Rounded/Inexact under a hostile
        # low-precision trapping context even though no real rounding is
        # semantically needed) -- `.copy_abs()` is documented as "unaffected
        # by context and is quiet".
        return Decimal(str(quantity)).copy_abs()
    except DecimalException as exc:
        raise SpyQqqOpenRiskInputError(
            f"portfolio_snapshot position {position.symbol!r}.quantity {quantity!r} could not "
            "be converted to an exact Decimal"
        ) from exc


def _reconstruct_canonical_snapshot(value: object) -> SpyQqqOpenRiskSnapshot:
    """Strictly re-derive ``snapshot`` as a genuine
    ``SpyQqqOpenRiskSnapshot``, including every nested
    ``SpyQqqEntryRiskEvidence`` -- defeating a ``model_construct``/
    ``model_copy(update=...)`` bypass on the snapshot itself or on any
    entry nested inside it, and re-running the snapshot's own identity
    self-check (``SpyQqqOpenRiskSnapshot`` recomputes and compares
    ``snapshot_identity`` at validation time, so a tampered nested entry
    or a smuggled equity value that disagrees with the recorded identity
    is rejected here, not silently trusted)."""
    if type(value) is not SpyQqqOpenRiskSnapshot:
        raise SpyQqqOpenRiskInputError(
            f"snapshot must be a SpyQqqOpenRiskSnapshot instance, got {value!r}"
        )
    if not _has_exact_declared_field_shape(value, SpyQqqOpenRiskSnapshot):
        raise SpyQqqOpenRiskInputError("snapshot does not satisfy canonical field shape")
    if type(value.active_entry_risk) is not tuple:
        raise SpyQqqOpenRiskInputError("snapshot.active_entry_risk must be an exact tuple")
    canonical_entries: list[SpyQqqEntryRiskEvidence] = []
    for index, item in enumerate(value.active_entry_risk):
        if type(item) is not SpyQqqEntryRiskEvidence:
            raise SpyQqqOpenRiskInputError(
                f"snapshot.active_entry_risk[{index}] must be a SpyQqqEntryRiskEvidence "
                f"instance, got {item!r}"
            )
        if not _has_exact_declared_field_shape(item, SpyQqqEntryRiskEvidence):
            raise SpyQqqOpenRiskInputError(
                f"snapshot.active_entry_risk[{index}] does not satisfy canonical field shape"
            )
        canonical_item = _reconstruct_canonical(item, SpyQqqEntryRiskEvidence)
        if canonical_item is None:
            raise SpyQqqOpenRiskInputError(
                f"snapshot.active_entry_risk[{index}] must satisfy canonical "
                "SpyQqqEntryRiskEvidence semantics"
            )
        _require_bounded_exact_decimal(
            f"snapshot.active_entry_risk[{index}].original_risk_amount",
            canonical_item.original_risk_amount,
            _OPEN_RISK_AMOUNT_MAX_FRACTIONAL_SCALE,
        )
        canonical_entries.append(canonical_item)

    try:
        equity = value.account_equity
    except AttributeError as exc:
        raise SpyQqqOpenRiskInputError("snapshot.account_equity is missing") from exc
    _require_bounded_positive_decimal("snapshot.account_equity", equity)

    canonical_snapshot = _reconstruct_canonical(value, SpyQqqOpenRiskSnapshot)
    if canonical_snapshot is None:
        raise SpyQqqOpenRiskInputError(
            "snapshot must satisfy canonical SpyQqqOpenRiskSnapshot semantics"
        )
    return canonical_snapshot


def evaluate_spy_qqq_open_risk(
    *,
    risk_config: RiskConfig,
    portfolio_snapshot: PortfolioSnapshot,
    snapshot: SpyQqqOpenRiskSnapshot,
    existing_positions: tuple[PositionStopRiskEvidence, ...],
    candidate: PositionStopRiskEvidence,
) -> SpyQqqOpenRiskResult:
    """Return the complete, deterministic set of SPY+QQQ combined
    open-risk cap findings for one candidate. Never raises for a breach --
    only :class:`SpyQqqOpenRiskInputError` for malformed input.

    ``snapshot`` and ``portfolio_snapshot`` must agree on
    ``account_snapshot_identity`` -- proving both were built from the same
    underlying broker-grounded evidence, not independently assembled by the
    caller -- and ``snapshot.account_equity`` must equal
    ``portfolio_snapshot.account.equity`` exactly, closing the gap the
    identity check alone leaves open (a fabricated ``account_equity`` paired
    with a genuine ``account_snapshot_identity`` string). ``existing_positions``
    must contain exactly one
    :class:`PositionStopRiskEvidence` per real SPY/QQQ symbol present in
    ``portfolio_snapshot.positions``, and no entry for any other symbol --
    a caller can no longer silently omit a real SPY/QQQ position's open-risk
    evidence (or fabricate one for a position that does not exist) without
    this evaluator detecting the mismatch and rejecting fail-closed. Each
    matching entry's ``quantity`` must also equal
    ``abs(portfolio_snapshot.positions[symbol].quantity)`` exactly -- a
    caller can no longer understate a real position's quantity (and
    therefore its true open risk) while still passing the symbol-presence
    check alone. Each position's own stop-distance accuracy/freshness
    remains caller-supplied (see module docstring); this only closes the
    *completeness*/*quantity* gap, not the per-position stop-distance
    provenance gap. ``candidate`` is mandatory (never ``None``)
    and, when supplied for any other symbol (e.g. a BTC/USD entry),
    contributes nothing to this cap -- a documented no-op, not an error,
    since a non-SPY/QQQ candidate genuinely cannot affect this cap.
    """
    canonical_config = _reconstruct_canonical(risk_config, RiskConfig)
    if canonical_config is None:
        raise SpyQqqOpenRiskInputError("risk_config must satisfy canonical RiskConfig semantics")
    canonical_portfolio_snapshot = _reconstruct_canonical_portfolio_snapshot(portfolio_snapshot)
    canonical_snapshot = _reconstruct_canonical_snapshot(snapshot)

    if (
        canonical_snapshot.account_snapshot_identity
        != canonical_portfolio_snapshot.account_snapshot_identity
    ):
        raise SpyQqqOpenRiskInputError(
            "snapshot.account_snapshot_identity disagrees with "
            "portfolio_snapshot.account_snapshot_identity"
        )

    portfolio_account_equity = _require_portfolio_account_equity_as_decimal(
        canonical_portfolio_snapshot
    )
    if canonical_snapshot.account_equity != portfolio_account_equity:
        raise SpyQqqOpenRiskInputError(
            "snapshot.account_equity disagrees with portfolio_snapshot.account.equity -- "
            f"{canonical_snapshot.account_equity!r} != {portfolio_account_equity!r}"
        )

    if type(existing_positions) is not tuple:
        raise SpyQqqOpenRiskInputError("existing_positions must be supplied as an exact tuple")

    canonical_existing: list[PositionStopRiskEvidence] = []
    seen_existing_symbols: set[str] = set()
    for index, item in enumerate(existing_positions):
        canonical_item = _reconstruct_canonical_evidence(item, f"existing_positions[{index}]")
        if canonical_item.symbol not in _SPY_QQQ_SYMBOLS:
            raise SpyQqqOpenRiskInputError(
                f"existing_positions[{index}].symbol must be 'SPY' or 'QQQ', "
                f"got {canonical_item.symbol!r}"
            )
        if canonical_item.symbol in seen_existing_symbols:
            raise SpyQqqOpenRiskInputError(
                "existing_positions must not contain more than one entry for symbol "
                f"{canonical_item.symbol!r}"
            )
        seen_existing_symbols.add(canonical_item.symbol)
        canonical_existing.append(canonical_item)

    portfolio_spy_qqq_positions: dict[str, Position] = {
        position.symbol: position
        for position in canonical_portfolio_snapshot.positions
        if position.symbol in _SPY_QQQ_SYMBOLS
    }
    if set(portfolio_spy_qqq_positions) != seen_existing_symbols:
        raise SpyQqqOpenRiskInputError(
            "existing_positions must contain exactly one PositionStopRiskEvidence for every "
            "real SPY/QQQ position in portfolio_snapshot, and no other symbol -- portfolio "
            f"SPY/QQQ symbols {sorted(portfolio_spy_qqq_positions)!r} != existing_positions "
            f"symbols {sorted(seen_existing_symbols)!r}"
        )

    for canonical_item in canonical_existing:
        real_position = portfolio_spy_qqq_positions[canonical_item.symbol]
        expected_quantity = _require_position_quantity_magnitude_as_decimal(real_position)
        if canonical_item.quantity != expected_quantity:
            raise SpyQqqOpenRiskInputError(
                f"existing_positions[{canonical_item.symbol!r}].quantity disagrees with "
                "portfolio_snapshot's real Position.quantity magnitude for that symbol -- "
                f"{canonical_item.quantity!r} != {expected_quantity!r} (abs of real quantity "
                f"{real_position.quantity!r})"
            )

    canonical_candidate = _reconstruct_canonical_evidence(candidate, "candidate")
    if canonical_candidate.symbol in _SPY_QQQ_SYMBOLS:
        candidate_amount = canonical_candidate.open_risk_amount
    else:
        candidate_amount = Decimal(0)

    existing_position_sum = _exact_sum(item.open_risk_amount for item in canonical_existing)
    existing_entry_sum = _exact_sum(
        entry.original_risk_amount for entry in canonical_snapshot.active_entry_risk
    )
    existing_sum = _exact_sum((existing_position_sum, existing_entry_sum))
    resulting = _exact_sum((existing_sum, candidate_amount))
    cap = _cap_open_risk_amount(
        canonical_snapshot.account_equity, canonical_config.spy_qqq_combined_open_risk_max_pct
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
                    f"{canonical_snapshot.account_equity})"
                ),
            )
        )

    return SpyQqqOpenRiskResult(findings=tuple(findings))


def require_spy_qqq_open_risk(
    *,
    risk_config: RiskConfig,
    portfolio_snapshot: PortfolioSnapshot,
    snapshot: SpyQqqOpenRiskSnapshot,
    existing_positions: tuple[PositionStopRiskEvidence, ...],
    candidate: PositionStopRiskEvidence,
) -> SpyQqqOpenRiskResult:
    """Return the admissible :class:`SpyQqqOpenRiskResult`, or raise
    :class:`SpyQqqOpenRiskViolationError` fail-closed."""
    result = evaluate_spy_qqq_open_risk(
        risk_config=risk_config,
        portfolio_snapshot=portfolio_snapshot,
        snapshot=snapshot,
        existing_positions=existing_positions,
        candidate=candidate,
    )
    if result.findings:
        raise SpyQqqOpenRiskViolationError(result)
    return result
