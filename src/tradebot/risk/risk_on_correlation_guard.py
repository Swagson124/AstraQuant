"""Pure risk-on correlation-rule evaluator (Phase 7 policy-fast slice).

PROJECT.md §6 / SPEC.md: "if SPY and QQQ are both long, do not add further
risk-on exposure (e.g. no new BTC longs)" -- SPEC.md's own original
concrete target. ``RiskConfig.risk_on_symbols`` (default ``("BTC/USD",)``)
makes the "risk-on instrument set" PROJECT.md §6 flagged as an open design
question an explicit, config-hashed value instead of vibes; whether GLD
and/or USO belong in that set is documented on the field itself as an open
Phase 9 hypothesis, never assumed here.

This evaluator composes directly with existing evidence authorities rather
than inventing new ones:

- ``core.portfolio_snapshot.PortfolioSnapshot`` -- the same broker-grounded
  snapshot every other risk evaluator in this composition consumes. Only
  ``.positions`` is read here ("a flat position is the absence of a
  Position, not a zero-quantity one", ``quantity`` negative for a short) to
  supply SPY/QQQ's current broker-confirmed long/short/flat stance. A
  pending, nonterminal SELL/exit order never changes ``Position.quantity``
  until it actually fills (that is what "broker-confirmed" means here), so
  a pending exit can never, by construction, reduce this rule's stance
  before it is genuinely filled.
- ``core.exposure_ledger.ExposureLedgerSnapshot`` -- the same complete,
  same-transaction active-entry-obligation evidence ``risk.exposure_ledger``/
  ``execution.exposure_ledger_adapter`` already produce (one obligation per
  still-active ``entry_reservations`` row, each already reconciled 1:1
  against its own backing nonterminal BUY order by
  ``ExposureLedgerAdapter._validate_order_backing`` before it ever reaches
  a caller) -- supplies SPY/QQQ's *pending* long stance: a broker position
  alone is insufficient evidence, since a real, already-admitted entry
  reservation or in-flight BUY for SPY or QQQ commits this account to a
  long the instant it fills, and this rule must treat that commitment as
  already made, not wait for the fill. Every entry this codebase currently
  admits is a long entry (``core.models.SignalAction.ENTER_SHORT``/
  ``EXIT_SHORT`` are unused by any strategy today, see ``core.models``),
  so an active obligation for SPY or QQQ is unambiguous long-stance
  evidence with no separate "side" field to consult. ``portfolio_snapshot``
  and ``exposure_ledger_snapshot`` must agree on
  ``account_snapshot_identity`` -- proving both were built from the same
  underlying evidence in the same composition, not independently
  assembled (and potentially desynchronized, e.g. a real active
  reservation quietly omitted) by the caller. This is a self-consistency
  proof, not a provenance guarantee -- the configured runtime/composer
  boundary (``execution.risk_evidence_composer.RiskEvidenceComposer``)
  owns provenance, exactly like ``risk.spy_qqq_open_risk_guard`` and
  ``core.spy_qqq_open_risk_evidence`` document for their own evidence.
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

**Not the production boundary (independent-review remediation).**
``evaluate_risk_on_correlation``/``require_risk_on_correlation`` are a pure,
non-production evidence-only fold: the ``account_snapshot_identity``
agreement they check between ``portfolio_snapshot`` and
``exposure_ledger_snapshot`` is a self-consistency proof only, not a
completeness one -- a caller can construct a matching-identity
``ExposureLedgerSnapshot`` that silently omits a real pending entry
obligation (e.g. a real in-flight QQQ reservation), and neither function
can detect that. Calling either directly is appropriate for unit tests and
research, never for a real admission decision. The trusted production
boundary is ``execution.risk_evidence_composer.RiskEvidenceComposer.
evaluate_risk_on_correlation_for_trigger()`` (independent-review
remediation, Finding 2) — it composes its own evidence, on the caller's
own already-retained transaction, and evaluates this module's function
against that freshly composed evidence in the same call; no API there
accepts a caller-supplied bundle, portfolio snapshot, or ledger snapshot,
closing the omission gap these two free functions leave open.
``execution.coherent_risk_evidence_bundle.CoherentRiskEvidenceBundle`` is a
publicly constructible coherence DTO and therefore exposes no evaluation
method of its own (see that module's own docstring) -- it is never a
second production boundary. This module does not import
``RiskEvidenceComposer`` or ``CoherentRiskEvidenceBundle`` itself (nor
anything from ``execution/``) — the dependency runs the other way,
execution/ depending on risk/, never risk/ depending on execution/ — so
this module's own purity (enforced by ``tests/test_architecture_boundaries.py::
test_risk_on_correlation_guard_import_surface_is_pure``) is unaffected.
"""

from __future__ import annotations

from enum import StrEnum
from typing import TypeVar

from pydantic import BaseModel, ConfigDict, ValidationError

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import EntryExposureObligation, ExposureLedgerSnapshot
from tradebot.core.models import Position, SignalAction
from tradebot.core.portfolio_snapshot import PortfolioSnapshot
from tradebot.risk.position_limits import (
    _reconstruct_canonical_snapshot as _reconstruct_canonical_exposure_ledger_snapshot,
)

_CanonicalModelT = TypeVar("_CanonicalModelT", bound=BaseModel)

_SPY_QQQ_SYMBOLS = frozenset({"SPY", "QQQ"})

_ACTIVE_ENTRY_OBLIGATION_STATES = frozenset(
    {
        "RESERVED",
        "CLAIMED",
        "SUBMITTED",
        "PARTIALLY_FILLED",
        "UNCONFIRMED",
        "CANCELLATION_PENDING",
    }
)
"""Deliberately duplicated from ``risk.exposure_ledger.
ACTIVE_ENTRY_OBLIGATION_STATES`` rather than imported, keeping this
module's import surface to ``tradebot.core.config``/
``tradebot.core.exposure_ledger``/``tradebot.core.models``/
``tradebot.core.portfolio_snapshot``/``tradebot.risk.position_limits`` plus
stdlib/pydantic only -- the same narrowly-scoped-copy pattern
``risk.spy_qqq_open_risk_guard`` already uses for its own
defense-in-depth constants. ``ExposureLedgerSnapshot`` itself does not
restrict ``entry_obligations`` to active states alone (only
``risk.exposure_ledger``'s own builder does, at construction time) -- a
hand-assembled snapshot could still carry a terminal-state obligation, so
this module still filters by state itself rather than trusting the
snapshot's mere presence in ``entry_obligations``. FILLED and RELEASED are
terminal: FILLED means a real Position now exists and is counted there
instead, RELEASED means the reservation is cancelled and commits nothing."""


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


def _reconstruct_canonical_portfolio_snapshot(value: object) -> PortfolioSnapshot:
    """Strictly re-derive ``portfolio_snapshot`` as a genuine
    ``PortfolioSnapshot``, reconstructing each nested ``Position``
    bottom-up (the only nested evidence this module actually reads) and
    re-running ``PortfolioSnapshot``'s own identity self-check -- defeating
    a ``model_construct``/``model_copy(update=...)`` bypass on the
    snapshot itself or on any position nested inside it. Also rejects a
    duplicate position symbol, which ``PortfolioSnapshot`` itself does not
    guard against."""
    if type(value) is not PortfolioSnapshot:
        raise RiskOnCorrelationInputError(
            f"portfolio_snapshot must be a PortfolioSnapshot instance, got {value!r}"
        )
    if not _has_exact_declared_field_shape(value, PortfolioSnapshot):
        raise RiskOnCorrelationInputError(
            "portfolio_snapshot does not satisfy canonical field shape"
        )
    if type(value.positions) is not tuple:
        raise RiskOnCorrelationInputError("portfolio_snapshot.positions must be an exact tuple")

    canonical_positions: list[Position] = []
    seen_symbols: set[str] = set()
    for index, item in enumerate(value.positions):
        canonical_position = _reconstruct_canonical(item, Position)
        if canonical_position is None:
            raise RiskOnCorrelationInputError(
                f"portfolio_snapshot.positions[{index}] must satisfy canonical Position "
                "semantics"
            )
        if canonical_position.symbol in seen_symbols:
            raise RiskOnCorrelationInputError(
                "portfolio_snapshot.positions must not contain more than one Position for "
                f"symbol {canonical_position.symbol!r}"
            )
        seen_symbols.add(canonical_position.symbol)
        canonical_positions.append(canonical_position)

    try:
        field_values = {name: getattr(value, name) for name in PortfolioSnapshot.model_fields}
    except AttributeError as exc:
        raise RiskOnCorrelationInputError("portfolio_snapshot is missing a declared field") from exc
    field_values["positions"] = tuple(canonical_positions)
    try:
        return PortfolioSnapshot.model_validate(field_values, strict=True)
    except (TypeError, ValidationError, ValueError) as exc:
        raise RiskOnCorrelationInputError(
            "portfolio_snapshot must satisfy canonical PortfolioSnapshot semantics"
        ) from exc


def _reconstruct_canonical_exposure_ledger(value: object) -> ExposureLedgerSnapshot:
    """Reuses ``risk.position_limits``'s own bottom-up
    ``ExposureLedgerSnapshot`` reconstruction (including every nested
    ``SymbolExposure``/``EntryExposureObligation``) rather than
    duplicating that defense a second time, then adds two checks this
    module's own contract still requires that ``ExposureLedgerSnapshot``
    itself does not enforce: every obligation's state must be an active
    (never terminal) entry-reservation state -- the real production
    ``risk.exposure_ledger`` builder already only ever produces active-state
    obligations, so this only rejects a hand-assembled snapshot that
    smuggled in a terminal one -- and no two obligations may share a
    ``claimed_client_order_id`` (``ExposureLedgerSnapshot`` only guarantees
    unique/sorted ``entry_reservation_id`` values, not unique claims)."""
    canonical = _reconstruct_canonical_exposure_ledger_snapshot(value)
    if canonical is None:
        raise RiskOnCorrelationInputError(
            "exposure_ledger_snapshot must satisfy canonical ExposureLedgerSnapshot semantics"
        )
    seen_claimed_client_order_ids: set[str] = set()
    for obligation in canonical.entry_obligations:
        if obligation.state not in _ACTIVE_ENTRY_OBLIGATION_STATES:
            raise RiskOnCorrelationInputError(
                f"exposure_ledger_snapshot.entry_obligations state {obligation.state!r} for "
                f"entry_reservation_id {obligation.entry_reservation_id!r} is not an active "
                "entry obligation state"
            )
        if obligation.claimed_client_order_id is None:
            continue
        if obligation.claimed_client_order_id in seen_claimed_client_order_ids:
            raise RiskOnCorrelationInputError(
                "exposure_ledger_snapshot.entry_obligations must not contain more than one "
                f"obligation claimed by client_order_id {obligation.claimed_client_order_id!r}"
            )
        seen_claimed_client_order_ids.add(obligation.claimed_client_order_id)
    return canonical


def _is_long_or_committed_long(
    current_positions: tuple[Position, ...],
    active_entry_obligations: tuple[EntryExposureObligation, ...],
    symbol: str,
) -> bool:
    """True when ``symbol`` is either a genuine broker-confirmed long
    Position, or has at least one active entry-reservation obligation still
    pending (every currently-admitted entry in this codebase is a long
    entry) -- the "committed" long stance this rule must evaluate, not just
    the already-filled one. Every obligation reaching here is already
    guaranteed to be in an active state (see
    ``_reconstruct_canonical_exposure_ledger``)."""
    if any(position.symbol == symbol and position.quantity > 0 for position in current_positions):
        return True
    return any(obligation.symbol == symbol for obligation in active_entry_obligations)


def evaluate_risk_on_correlation(
    *,
    risk_config: RiskConfig,
    portfolio_snapshot: PortfolioSnapshot,
    exposure_ledger_snapshot: ExposureLedgerSnapshot,
    candidate_symbol: str,
    candidate_action: SignalAction,
) -> RiskOnCorrelationResult:
    """Return the complete, deterministic risk-on correlation finding for
    one candidate. Never raises for a genuine block -- only
    :class:`RiskOnCorrelationInputError` for malformed input.

    Only an ``ENTER_LONG`` candidate whose symbol is a member of
    ``risk_config.risk_on_symbols``, while both SPY and QQQ are currently
    *committed* long -- a real ``Position`` with strictly positive
    ``quantity``, or at least one active entry-reservation obligation still
    pending fill -- is blocked. ``ENTER_SHORT``, ``EXIT_LONG``,
    ``EXIT_SHORT``, a candidate symbol outside ``risk_on_symbols``, or
    either of SPY/QQQ not currently committed long are all documented
    no-ops.

    ``portfolio_snapshot`` and ``exposure_ledger_snapshot`` must agree on
    ``account_snapshot_identity`` -- proving both were built from the same
    underlying evidence, not independently assembled (and potentially
    desynchronized) by the caller; see module docstring for exactly what
    this cross-check does and does not prove. Entries in
    ``exposure_ledger_snapshot.entry_obligations`` for symbols outside
    SPY/QQQ, or in a terminal state, are accepted but ignored (a documented
    no-op), never rejected, so a caller may pass its full active-obligation
    evidence unfiltered.
    """
    canonical_config = _reconstruct_canonical(risk_config, RiskConfig)
    if canonical_config is None:
        raise RiskOnCorrelationInputError("risk_config must satisfy canonical RiskConfig semantics")
    canonical_portfolio_snapshot = _reconstruct_canonical_portfolio_snapshot(portfolio_snapshot)
    canonical_exposure_ledger_snapshot = _reconstruct_canonical_exposure_ledger(
        exposure_ledger_snapshot
    )
    if (
        canonical_exposure_ledger_snapshot.account_snapshot_identity
        != canonical_portfolio_snapshot.account_snapshot_identity
    ):
        raise RiskOnCorrelationInputError(
            "exposure_ledger_snapshot.account_snapshot_identity disagrees with "
            "portfolio_snapshot.account_snapshot_identity"
        )
    canonical_symbol = _require_canonical_symbol("candidate_symbol", candidate_symbol)
    canonical_action = _require_canonical_signal_action(candidate_action)

    canonical_positions = canonical_portfolio_snapshot.positions
    canonical_obligations = canonical_exposure_ledger_snapshot.entry_obligations

    spy_is_long = _is_long_or_committed_long(canonical_positions, canonical_obligations, "SPY")
    qqq_is_long = _is_long_or_committed_long(canonical_positions, canonical_obligations, "QQQ")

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
    portfolio_snapshot: PortfolioSnapshot,
    exposure_ledger_snapshot: ExposureLedgerSnapshot,
    candidate_symbol: str,
    candidate_action: SignalAction,
) -> RiskOnCorrelationResult:
    """Return the admissible :class:`RiskOnCorrelationResult`, or raise
    :class:`RiskOnCorrelationViolationError` fail-closed."""
    result = evaluate_risk_on_correlation(
        risk_config=risk_config,
        portfolio_snapshot=portfolio_snapshot,
        exposure_ledger_snapshot=exposure_ledger_snapshot,
        candidate_symbol=candidate_symbol,
        candidate_action=candidate_action,
    )
    if result.findings:
        raise RiskOnCorrelationViolationError(result)
    return result
