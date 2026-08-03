"""RiskEvidenceComposer: caller-owned-connection, same-transaction
coherent risk-evidence composition (Phase 7B Slice 14, Task 5; Phase 7
policy-fast remediation, Task 5: adds `SpyQqqOpenRiskAdapter`).

The first component that actually calls `RiskPolicyAdapter`,
`SignalEnvelopeAdapter`, `ExposureLedgerAdapter`, and `SpyQqqOpenRiskAdapter`
together for one `trigger_key`, on one caller-owned connection, inside one
caller-owned, already-active read transaction, given an already-acquired,
adapter-produced `BrokerOnlyEvidence` — never accepting a caller-supplied
`PortfolioSnapshot`/`ExposureLedgerSnapshot`/`SpyQqqOpenRiskSnapshot` in
place of constructing them itself, and never owning the connection's
lifecycle. `SpyQqqOpenRiskAdapter` has no `conn.in_transaction` guarantee of
its own (same as every other adapter here) — this composer's own single
`in_transaction` check, performed once before any of them is called, is
what binds its read into the same retained transaction as everything else;
constructing it directly, outside this composition, is not the trusted
production path (see `execution.spy_qqq_open_risk_adapter` module
docstring).

`RiskEvidenceComposer` never calls `tradebot.core.sqlite_util.open_connection`,
`conn.execute("BEGIN"...)`, `conn.commit()`, or `conn.rollback()`, and
closes no connection it did not open (it opens none) — this is what lets
a future orchestrator keep the same transaction open through evaluation
and admission, the actual property this component exists to make
possible. It requires the caller's connection to already be inside an
active transaction (`conn.in_transaction`) before touching it at all;
entry on a connection that is not yet in a transaction is rejected before
any read, mirroring (in reverse) `Phase7BUnitOfWork.transaction()`'s own
`UnitOfWorkAlreadyActiveError` guard.

`compose_for_trigger()`'s only error-translation responsibility is its own
`list_orders_using_connection()` call: any raw `sqlite3.Error` it raises
(whichever of that function's own execute/body/close cases produced it) is
chained as `RiskEvidenceComposerJournalReadError`. Every other exception —
`RiskPolicyAdapterIntegrityError`, `SignalEnvelopeAdapterIntegrityError`,
`ExposureLedgerAdapterIntegrityError`, `SpyQqqOpenRiskAdapterIntegrityError`,
`pydantic.ValidationError` from `CoherentRiskEvidenceBundle` construction —
propagates unmodified, exactly as each adapter/DTO already raises it.

See the Slice 14 plan's "What this slice cannot structurally prove":
neither this class nor `BrokerEvidenceAdapter` can prove a caller actually
invoked them in the documented staged order, or that a supplied
`BrokerOnlyEvidence` was produced by `BrokerEvidenceAdapter.acquire()`
rather than hand-built.

**`evaluate_risk_on_correlation_for_trigger()` (independent-review
remediation, Finding 2).** The sanctioned production entry point for a
risk-on correlation verdict. `risk.risk_on_correlation_guard.
evaluate_risk_on_correlation` is a pure, non-production evidence-only fold
(a caller can feed it a hand-assembled `ExposureLedgerSnapshot` that
silently omits a real pending entry obligation while still matching
`portfolio_snapshot`'s `account_snapshot_identity` — self-consistency, not
completeness — see that module's own docstring), and
`execution.coherent_risk_evidence_bundle.CoherentRiskEvidenceBundle` is a
publicly constructible coherence DTO that cannot itself prove where its
evidence came from and therefore exposes no evaluation method (see that
module's own docstring). This method closes both gaps structurally: it
composes a fresh `CoherentRiskEvidenceBundle` for the trigger (via
`compose_for_trigger()`, on the caller's own already-retained transaction)
and evaluates the correlation guard against that bundle's own evidence in
the same call — no parameter here accepts a caller-supplied
`PortfolioSnapshot`, `ExposureLedgerSnapshot`, or bundle, so there is no
way to substitute independently hand-assembled evidence for this verdict.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta

from tradebot.core.models import SignalAction
from tradebot.core.portfolio_snapshot import BrokerOnlyEvidence, merge_broker_and_journal_evidence
from tradebot.execution.coherent_risk_evidence_bundle import CoherentRiskEvidenceBundle
from tradebot.execution.exposure_ledger_adapter import ExposureLedgerAdapter
from tradebot.execution.journal import list_orders_using_connection
from tradebot.execution.risk_policy_adapter import RiskPolicyAdapter
from tradebot.execution.signal_envelope_adapter import SignalEnvelopeAdapter
from tradebot.execution.spy_qqq_open_risk_adapter import SpyQqqOpenRiskAdapter
from tradebot.risk.risk_on_correlation_guard import (
    RiskOnCorrelationResult,
    evaluate_risk_on_correlation,
)


class RiskEvidenceComposerError(RuntimeError):
    """Base class for RiskEvidenceComposer failures; also raised directly
    for trigger_key/evaluated_at shape failures."""


class RiskEvidenceComposerNotInTransactionError(RiskEvidenceComposerError):
    """Raised when compose_for_trigger() is entered on a connection that is
    not yet inside an active caller-owned transaction."""


class RiskEvidenceComposerConnectionClosedError(RiskEvidenceComposerError):
    """Wraps a raw sqlite3.ProgrammingError raised by reading
    `conn.in_transaction` on an already-closed caller-owned connection."""


class RiskEvidenceComposerJournalReadError(RiskEvidenceComposerError):
    """Wraps a raw sqlite3.Error raised by the composer's own
    list_orders_using_connection() call — its only error-translation
    responsibility."""


def _require_utc(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise RiskEvidenceComposerError(f"{name} must be timezone-aware UTC, got {value!r}")


@dataclass(frozen=True)
class ComposedRiskEvidence:
    """The result of one single-read-pass composition (independent-review
    remediation, Finding 6): a `CoherentRiskEvidenceBundle` plus the risk-on
    correlation verdict evaluated against that exact same bundle's own
    evidence -- never a second, independent adapter-read pass."""

    bundle: CoherentRiskEvidenceBundle
    risk_on_correlation: RiskOnCorrelationResult


class RiskEvidenceComposer:
    """Composes one `CoherentRiskEvidenceBundle` for one trigger, reading
    through a caller-owned connection with an already-active transaction.
    Constructs no adapter until `compose_for_trigger()` is called, and
    constructs a fresh one on every call — not a singleton, not shared."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def compose_for_trigger(
        self,
        trigger_key: str,
        *,
        evaluated_at: datetime,
        broker_evidence: BrokerOnlyEvidence,
    ) -> CoherentRiskEvidenceBundle:
        if type(trigger_key) is not str or not trigger_key.strip():
            raise RiskEvidenceComposerError("trigger_key must be exact nonempty text")
        _require_utc("evaluated_at", evaluated_at)

        try:
            in_transaction = self._conn.in_transaction
        except sqlite3.ProgrammingError as exc:
            raise RiskEvidenceComposerConnectionClosedError(
                "could not read in_transaction on the caller-owned connection"
            ) from exc

        if not in_transaction:
            raise RiskEvidenceComposerNotInTransactionError(
                "RiskEvidenceComposer requires a connection with an already-active, "
                "caller-owned transaction — it never begins one itself"
            )

        try:
            journal_orders = list_orders_using_connection(self._conn)
        except sqlite3.Error as exc:
            raise RiskEvidenceComposerJournalReadError(
                "journal read failed while composing risk evidence"
            ) from exc

        portfolio_snapshot = merge_broker_and_journal_evidence(broker_evidence, journal_orders)
        policy_evidence = RiskPolicyAdapter(self._conn).get_for_trigger(trigger_key)
        envelope_evidence = SignalEnvelopeAdapter(self._conn).get_for_trigger(trigger_key)
        exposure_ledger_snapshot = ExposureLedgerAdapter(self._conn).build_snapshot(
            portfolio_snapshot, evaluated_at=evaluated_at
        )
        spy_qqq_open_risk_snapshot = SpyQqqOpenRiskAdapter(self._conn).build_snapshot(
            portfolio_snapshot, evaluated_at=evaluated_at
        )

        return CoherentRiskEvidenceBundle(
            trigger_key=trigger_key,
            evaluated_at=evaluated_at,
            portfolio_snapshot=portfolio_snapshot,
            policy_evidence=policy_evidence,
            envelope_evidence=envelope_evidence,
            exposure_ledger_snapshot=exposure_ledger_snapshot,
            spy_qqq_open_risk_snapshot=spy_qqq_open_risk_snapshot,
        )

    def evaluate_risk_on_correlation_for_trigger(
        self,
        trigger_key: str,
        *,
        evaluated_at: datetime,
        broker_evidence: BrokerOnlyEvidence,
        candidate_symbol: str,
        candidate_action: SignalAction,
    ) -> RiskOnCorrelationResult:
        """The sanctioned production entry point for a risk-on correlation
        verdict (independent-review remediation, Finding 2 — see module
        docstring). Composes a fresh `CoherentRiskEvidenceBundle` for
        `trigger_key` exactly like `compose_for_trigger()` (same caller-owned,
        already-active transaction), then evaluates
        `risk.risk_on_correlation_guard.evaluate_risk_on_correlation`
        strictly against that freshly composed bundle's own
        `policy_evidence.risk_config`/`portfolio_snapshot`/
        `exposure_ledger_snapshot` in the same call. Accepts no
        caller-supplied bundle, portfolio snapshot, or ledger snapshot —
        the only evidence this method ever evaluates against is the one
        complete `ExposureLedgerAdapter` SQL read this call itself just
        performed."""
        bundle = self.compose_for_trigger(
            trigger_key, evaluated_at=evaluated_at, broker_evidence=broker_evidence
        )
        return evaluate_risk_on_correlation(
            risk_config=bundle.policy_evidence.risk_config,
            portfolio_snapshot=bundle.portfolio_snapshot,
            exposure_ledger_snapshot=bundle.exposure_ledger_snapshot,
            candidate_symbol=candidate_symbol,
            candidate_action=candidate_action,
        )

    def compose_for_trigger_with_risk_on_correlation(
        self,
        trigger_key: str,
        *,
        evaluated_at: datetime,
        broker_evidence: BrokerOnlyEvidence,
        candidate_symbol: str,
        candidate_action: SignalAction,
    ) -> ComposedRiskEvidence:
        """Independent-review remediation, Finding 6: the single sanctioned
        way to obtain both a `CoherentRiskEvidenceBundle` and its risk-on
        correlation verdict from *one* adapter-read pass. Before this
        method existed, a caller needing both (the only real caller,
        `RiskContextService`) had to call `compose_for_trigger()` once for
        its own bundle and separately call
        `evaluate_risk_on_correlation_for_trigger()` (which internally
        calls `compose_for_trigger()` *again*) for the correlation verdict
        -- two full, independent adapter-read passes for one admission
        evaluation. This method composes exactly once and evaluates the
        correlation guard against that same bundle's own evidence, so a
        caller composing through here has one bundle identity for every
        guard and the verdict alike."""
        bundle = self.compose_for_trigger(
            trigger_key, evaluated_at=evaluated_at, broker_evidence=broker_evidence
        )
        risk_on_correlation = evaluate_risk_on_correlation(
            risk_config=bundle.policy_evidence.risk_config,
            portfolio_snapshot=bundle.portfolio_snapshot,
            exposure_ledger_snapshot=bundle.exposure_ledger_snapshot,
            candidate_symbol=candidate_symbol,
            candidate_action=candidate_action,
        )
        return ComposedRiskEvidence(bundle=bundle, risk_on_correlation=risk_on_correlation)
