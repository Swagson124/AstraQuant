"""CoherentRiskEvidenceBundle: pure cross-adapter coherence DTO (Phase 7B
Slice 14, Task 4; Phase 7 policy-fast remediation, Task 5).

Proves only that five already-supplied evidence pieces — a
`PortfolioSnapshot`, a `PersistedRiskPolicyEvidence`, a
`PersistedSignalEnvelopeEvidence`, an `ExposureLedgerSnapshot`, and a
`SpyQqqOpenRiskSnapshot` — structurally agree with each other (same
`trigger_key`, same `policy_hash`, same `account_snapshot_identity`) and are
free of a nested-field construction bypass. It does **not**, and cannot, prove any
of them came from a real broker or a real persisted trigger, or that they
were acquired in the correct staged order — that invocation-order concern
belongs to `execution.broker_evidence_adapter.BrokerEvidenceAdapter` and
`execution.risk_evidence_composer.RiskEvidenceComposer`'s own structural
design, never to this module, and even those two together cannot prove a
caller invoked them correctly in the documented order (see the Slice 14
plan's "What this slice cannot structurally prove"). The name
`CoherentRiskEvidenceBundle` (not `Trusted...`) is chosen specifically to
avoid overclaiming provenance this DTO's constructor cannot verify.

Placed in `execution/`, not `core/`, because two of its nested types
(`PersistedRiskPolicyEvidence`, `PersistedSignalEnvelopeEvidence`) are
themselves defined in `execution/`, and `core/` must not depend on
`execution/` (see `core/portfolio_snapshot.py`'s own docstring). This
module performs zero I/O — no `sqlite3`, no broker call — even though it
lives in the `execution/` package, exactly like `execution/journal.py`'s
pure `_row_to_order` helper coexists with that module's I/O methods.

Every nested evidence DTO two levels deep is independently re-derived
through its own authoritative model, bottom-up, before this bundle's own
coherence checks run — because `ExpectedModel.model_validate(existing_instance,
strict=True)` alone does not revalidate an already-instance-typed nested
field (pydantic's default `revalidate_instances="never"`), which would
otherwise let a `model_construct`/`model_copy(update=...)` bypass on a
nested field (e.g. `Order.side` stored as a raw `str`) survive a
single-level reconstruction of the parent alone.

**`evaluate_risk_on_correlation()` (independent-review remediation.)**
`risk.risk_on_correlation_guard.evaluate_risk_on_correlation` is a pure,
non-production evidence-only fold: it accepts any independently supplied
`PortfolioSnapshot`/`ExposureLedgerSnapshot` pair whose
`account_snapshot_identity` strings merely agree with each other, which is
a self-consistency proof only — a caller could construct a matching-identity
`ExposureLedgerSnapshot` that silently omits a real pending entry
obligation (e.g. a real in-flight QQQ reservation), and that pure evaluator
has no way to detect the omission. Calling it directly is therefore never
the trusted production path. This bundle's own `evaluate_risk_on_correlation`
method is that production path instead: it evaluates strictly against
*this* bundle's own already-coherence-checked evidence, which — because
this bundle can only be produced in production by
`execution.risk_evidence_composer.RiskEvidenceComposer.compose_for_trigger()`'s
one retained transaction — always has an `exposure_ledger_snapshot` built
from one complete, real `ExposureLedgerAdapter` SQL read. This keeps
`risk/` free of any dependency on `execution/` (the method lives here, in
`execution/`, which already depends on `risk/` elsewhere, e.g.
`execution.spy_qqq_open_risk_adapter`); no risk-module purity boundary is
weakened to make this possible.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, model_validator

from tradebot.core.config import RiskConfig
from tradebot.core.exposure_ledger import (
    EntryExposureObligation,
    ExposureLedgerSnapshot,
    SymbolExposure,
)
from tradebot.core.models import AccountInfo, Order, Position, SignalAction
from tradebot.core.portfolio_snapshot import (
    AccountExclusivityEvidence,
    LocalPositionQuantity,
    PortfolioSnapshot,
)
from tradebot.core.spy_qqq_open_risk_evidence import SpyQqqEntryRiskEvidence, SpyQqqOpenRiskSnapshot
from tradebot.core.timeframe import Timeframe
from tradebot.execution.risk_policy_adapter import PersistedRiskPolicyEvidence
from tradebot.execution.signal_envelope_adapter import PersistedSignalEnvelopeEvidence
from tradebot.risk.risk_on_correlation_guard import (
    RiskOnCorrelationResult,
    evaluate_risk_on_correlation,
)


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC, got {value!r}")


def _reconstruct_exact(value: object, model_type: type[BaseModel]) -> BaseModel:
    """Strictly re-derive `value` as a genuine `model_type` instance: reject
    unless it is exactly that type with exactly that type's declared field
    set, then re-run ordinary strict validation over its own raw fields.
    This is what turns a `model_construct`/`model_copy(update=...)`-bypassed
    instance into either a correctly recognized value or a raised error —
    never a silently accepted one."""
    if type(value) is not model_type:
        raise ValueError(f"expected an exact {model_type.__name__} instance, got {value!r}")
    if set(value.__dict__) != set(model_type.model_fields):
        raise ValueError(
            f"{model_type.__name__} evidence does not contain the exact declared fields"
        )
    field_values = {name: getattr(value, name) for name in model_type.model_fields}
    return model_type.model_validate(field_values, strict=True)


def _reconstruct_order(value: object) -> Order:
    return _reconstruct_exact(value, Order)


def _reconstruct_position(value: object) -> Position:
    return _reconstruct_exact(value, Position)


def _reconstruct_account_info(value: object) -> AccountInfo:
    return _reconstruct_exact(value, AccountInfo)


def _reconstruct_local_position_quantity(value: object) -> LocalPositionQuantity:
    return _reconstruct_exact(value, LocalPositionQuantity)


def _reconstruct_risk_config(value: object) -> RiskConfig:
    return _reconstruct_exact(value, RiskConfig)


def _reconstruct_timeframe(value: object) -> Timeframe:
    return _reconstruct_exact(value, Timeframe)


def _reconstruct_symbol_exposure(value: object) -> SymbolExposure:
    return _reconstruct_exact(value, SymbolExposure)


def _reconstruct_entry_exposure_obligation(value: object) -> EntryExposureObligation:
    return _reconstruct_exact(value, EntryExposureObligation)


def _reconstruct_account_exclusivity_evidence(value: object) -> AccountExclusivityEvidence:
    if type(value) is not AccountExclusivityEvidence:
        raise ValueError(f"expected an exact AccountExclusivityEvidence instance, got {value!r}")
    if set(value.__dict__) != set(AccountExclusivityEvidence.model_fields):
        raise ValueError(
            "AccountExclusivityEvidence evidence does not contain the exact declared fields"
        )
    field_values = {name: getattr(value, name) for name in AccountExclusivityEvidence.model_fields}
    field_values["local_positions"] = tuple(
        _reconstruct_local_position_quantity(item) for item in field_values["local_positions"]
    )
    return AccountExclusivityEvidence.model_validate(field_values, strict=True)


def _reconstruct_portfolio_snapshot(value: object) -> PortfolioSnapshot:
    if type(value) is not PortfolioSnapshot:
        raise ValueError(f"expected an exact PortfolioSnapshot instance, got {value!r}")
    if set(value.__dict__) != set(PortfolioSnapshot.model_fields):
        raise ValueError("PortfolioSnapshot evidence does not contain the exact declared fields")
    field_values = {name: getattr(value, name) for name in PortfolioSnapshot.model_fields}
    field_values["account"] = _reconstruct_account_info(field_values["account"])
    field_values["positions"] = tuple(
        _reconstruct_position(item) for item in field_values["positions"]
    )
    field_values["broker_open_orders"] = tuple(
        _reconstruct_order(item) for item in field_values["broker_open_orders"]
    )
    field_values["nonterminal_orders"] = tuple(
        _reconstruct_order(item) for item in field_values["nonterminal_orders"]
    )
    field_values["account_exclusivity"] = _reconstruct_account_exclusivity_evidence(
        field_values["account_exclusivity"]
    )
    return PortfolioSnapshot.model_validate(field_values, strict=True)


def _reconstruct_policy_evidence(value: object) -> PersistedRiskPolicyEvidence:
    if type(value) is not PersistedRiskPolicyEvidence:
        raise ValueError(f"expected an exact PersistedRiskPolicyEvidence instance, got {value!r}")
    if set(value.__dict__) != set(PersistedRiskPolicyEvidence.model_fields):
        raise ValueError(
            "PersistedRiskPolicyEvidence evidence does not contain the exact declared fields"
        )
    field_values = {name: getattr(value, name) for name in PersistedRiskPolicyEvidence.model_fields}
    field_values["risk_config"] = _reconstruct_risk_config(field_values["risk_config"])
    return PersistedRiskPolicyEvidence.model_validate(field_values, strict=True)


def _reconstruct_envelope_evidence(value: object) -> PersistedSignalEnvelopeEvidence:
    if type(value) is not PersistedSignalEnvelopeEvidence:
        raise ValueError(
            f"expected an exact PersistedSignalEnvelopeEvidence instance, got {value!r}"
        )
    if set(value.__dict__) != set(PersistedSignalEnvelopeEvidence.model_fields):
        raise ValueError(
            "PersistedSignalEnvelopeEvidence evidence does not contain the exact declared fields"
        )
    field_values = {
        name: getattr(value, name) for name in PersistedSignalEnvelopeEvidence.model_fields
    }
    field_values["timeframe"] = _reconstruct_timeframe(field_values["timeframe"])
    return PersistedSignalEnvelopeEvidence.model_validate(field_values, strict=True)


def _reconstruct_spy_qqq_entry_risk(value: object) -> SpyQqqEntryRiskEvidence:
    return _reconstruct_exact(value, SpyQqqEntryRiskEvidence)


def _reconstruct_spy_qqq_open_risk_snapshot(value: object) -> SpyQqqOpenRiskSnapshot:
    if type(value) is not SpyQqqOpenRiskSnapshot:
        raise ValueError(f"expected an exact SpyQqqOpenRiskSnapshot instance, got {value!r}")
    if set(value.__dict__) != set(SpyQqqOpenRiskSnapshot.model_fields):
        raise ValueError(
            "SpyQqqOpenRiskSnapshot evidence does not contain the exact declared fields"
        )
    field_values = {name: getattr(value, name) for name in SpyQqqOpenRiskSnapshot.model_fields}
    field_values["active_entry_risk"] = tuple(
        _reconstruct_spy_qqq_entry_risk(item) for item in field_values["active_entry_risk"]
    )
    return SpyQqqOpenRiskSnapshot.model_validate(field_values, strict=True)


def _reconstruct_exposure_ledger_snapshot(value: object) -> ExposureLedgerSnapshot:
    if type(value) is not ExposureLedgerSnapshot:
        raise ValueError(f"expected an exact ExposureLedgerSnapshot instance, got {value!r}")
    if set(value.__dict__) != set(ExposureLedgerSnapshot.model_fields):
        raise ValueError(
            "ExposureLedgerSnapshot evidence does not contain the exact declared fields"
        )
    field_values = {name: getattr(value, name) for name in ExposureLedgerSnapshot.model_fields}
    field_values["positions"] = tuple(
        _reconstruct_symbol_exposure(item) for item in field_values["positions"]
    )
    field_values["entry_obligations"] = tuple(
        _reconstruct_entry_exposure_obligation(item) for item in field_values["entry_obligations"]
    )
    return ExposureLedgerSnapshot.model_validate(field_values, strict=True)


class CoherentRiskEvidenceBundle(BaseModel):
    """Immutable, self-verifying coherence proof over five independently
    acquired evidence pieces for one `trigger_key`. See module docstring
    for exactly what this does and does not prove."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    trigger_key: str
    evaluated_at: datetime
    portfolio_snapshot: PortfolioSnapshot
    policy_evidence: PersistedRiskPolicyEvidence
    envelope_evidence: PersistedSignalEnvelopeEvidence
    exposure_ledger_snapshot: ExposureLedgerSnapshot
    spy_qqq_open_risk_snapshot: SpyQqqOpenRiskSnapshot

    @model_validator(mode="after")
    def _validate(self) -> CoherentRiskEvidenceBundle:
        if not self.trigger_key.strip():
            raise ValueError("CoherentRiskEvidenceBundle.trigger_key must not be empty")
        _require_utc("CoherentRiskEvidenceBundle.evaluated_at", self.evaluated_at)

        canonical_portfolio_snapshot = _reconstruct_portfolio_snapshot(self.portfolio_snapshot)
        canonical_policy_evidence = _reconstruct_policy_evidence(self.policy_evidence)
        canonical_envelope_evidence = _reconstruct_envelope_evidence(self.envelope_evidence)
        canonical_exposure_ledger_snapshot = _reconstruct_exposure_ledger_snapshot(
            self.exposure_ledger_snapshot
        )
        canonical_spy_qqq_open_risk_snapshot = _reconstruct_spy_qqq_open_risk_snapshot(
            self.spy_qqq_open_risk_snapshot
        )

        object.__setattr__(self, "portfolio_snapshot", canonical_portfolio_snapshot)
        object.__setattr__(self, "policy_evidence", canonical_policy_evidence)
        object.__setattr__(self, "envelope_evidence", canonical_envelope_evidence)
        object.__setattr__(self, "exposure_ledger_snapshot", canonical_exposure_ledger_snapshot)
        object.__setattr__(self, "spy_qqq_open_risk_snapshot", canonical_spy_qqq_open_risk_snapshot)

        if canonical_policy_evidence.trigger_key != self.trigger_key:
            raise ValueError(
                "CoherentRiskEvidenceBundle.policy_evidence.trigger_key disagrees with "
                "trigger_key"
            )
        if canonical_envelope_evidence.trigger_key != self.trigger_key:
            raise ValueError(
                "CoherentRiskEvidenceBundle.envelope_evidence.trigger_key disagrees with "
                "trigger_key"
            )
        if canonical_envelope_evidence.policy_hash != canonical_policy_evidence.policy_hash:
            raise ValueError(
                "CoherentRiskEvidenceBundle.envelope_evidence.policy_hash disagrees with "
                "policy_evidence.policy_hash"
            )
        if (
            canonical_exposure_ledger_snapshot.account_snapshot_identity
            != canonical_portfolio_snapshot.account_snapshot_identity
        ):
            raise ValueError(
                "CoherentRiskEvidenceBundle.exposure_ledger_snapshot.account_snapshot_identity "
                "disagrees with portfolio_snapshot.account_snapshot_identity"
            )
        if canonical_exposure_ledger_snapshot.computed_at != self.evaluated_at:
            raise ValueError(
                "CoherentRiskEvidenceBundle.exposure_ledger_snapshot.computed_at disagrees "
                "with evaluated_at"
            )
        if (
            canonical_spy_qqq_open_risk_snapshot.account_snapshot_identity
            != canonical_portfolio_snapshot.account_snapshot_identity
        ):
            raise ValueError(
                "CoherentRiskEvidenceBundle.spy_qqq_open_risk_snapshot.account_snapshot_identity "
                "disagrees with portfolio_snapshot.account_snapshot_identity"
            )
        if canonical_spy_qqq_open_risk_snapshot.computed_at != self.evaluated_at:
            raise ValueError(
                "CoherentRiskEvidenceBundle.spy_qqq_open_risk_snapshot.computed_at disagrees "
                "with evaluated_at"
            )
        return self

    def evaluate_risk_on_correlation(
        self, *, candidate_symbol: str, candidate_action: SignalAction
    ) -> RiskOnCorrelationResult:
        """The sanctioned production entry point for the risk-on
        correlation verdict (independent-review remediation: closes the gap
        left by calling ``risk.risk_on_correlation_guard.
        evaluate_risk_on_correlation`` directly with independently supplied
        evidence, see that module's own docstring). Evaluates strictly
        against *this* bundle's own ``portfolio_snapshot``/
        ``exposure_ledger_snapshot`` -- in production, this bundle can only
        have been produced by ``execution.risk_evidence_composer.
        RiskEvidenceComposer.compose_for_trigger()``'s one retained
        transaction, whose ``exposure_ledger_snapshot`` came from one
        complete ``ExposureLedgerAdapter`` SQL read over every active entry
        obligation for the account -- there is no parameter here through
        which a caller could substitute a different, potentially
        incomplete, independently hand-assembled ``ExposureLedgerSnapshot``
        (e.g. one silently omitting a real pending QQQ entry reservation)
        for this evaluation. This method takes no ``risk_config`` parameter
        for the same reason: it always uses ``self.policy_evidence.
        risk_config``, this bundle's own already-coherence-checked policy
        evidence.
        """
        return evaluate_risk_on_correlation(
            risk_config=self.policy_evidence.risk_config,
            portfolio_snapshot=self.portfolio_snapshot,
            exposure_ledger_snapshot=self.exposure_ledger_snapshot,
            candidate_symbol=candidate_symbol,
            candidate_action=candidate_action,
        )
