"""Public exports for the Codex-coordinated autonomous slice loop.

This package supports the automation loop described in
docs/superpowers/specs/2026-07-26-autonomous-slice-loop-design.md. It must
never import from the TradingBot runtime (strategies, risk, execution,
brokers) -- the loop coordinates and audits Claude's work on that runtime, it
does not participate in it.
"""

from __future__ import annotations

from tradebot.automation.git_guard import (
    AdoptedChangeMismatchError,
    CommitEligibilityError,
    GitGuard,
    GitGuardError,
    GitOperationError,
    PreservedChangeMismatchError,
    UnexpectedWorktreeChangeError,
    WorktreeSnapshot,
)
from tradebot.automation.models import (
    AdoptedChange,
    ClaudeOutcome,
    ClaudeResult,
    CommandEvidence,
    CoworkAuditBundle,
    CoworkDecision,
    CoworkVerdict,
    FinalResult,
    Finding,
    GateReport,
    GateSpec,
    ModelRouting,
    ReportedCommand,
    ReviewDecision,
    ReviewVerdict,
    RunPhase,
    RunRecord,
    SliceManifest,
    TransitionEvent,
    canonical_json_bytes,
    sha256_hex,
)
from tradebot.automation.state_store import (
    ALLOWED_TRANSITIONS,
    CorruptRunStateError,
    DuplicateEventError,
    InvalidRunTransitionError,
    RunStateStore,
    StateStoreError,
)
from tradebot.automation.verification import (
    ALPACA_ENV_KEYS,
    FORBIDDEN_GATE_SCRIPTS,
    ForbiddenGateCommandError,
    GateRunner,
    scrub_broker_environment,
)

__all__ = [
    "ALLOWED_TRANSITIONS",
    "ALPACA_ENV_KEYS",
    "AdoptedChange",
    "AdoptedChangeMismatchError",
    "ClaudeOutcome",
    "ClaudeResult",
    "CommandEvidence",
    "CommitEligibilityError",
    "CorruptRunStateError",
    "CoworkAuditBundle",
    "CoworkDecision",
    "CoworkVerdict",
    "DuplicateEventError",
    "FORBIDDEN_GATE_SCRIPTS",
    "Finding",
    "FinalResult",
    "ForbiddenGateCommandError",
    "GateReport",
    "GateRunner",
    "GateSpec",
    "GitGuard",
    "GitGuardError",
    "GitOperationError",
    "InvalidRunTransitionError",
    "ModelRouting",
    "PreservedChangeMismatchError",
    "ReportedCommand",
    "ReviewDecision",
    "ReviewVerdict",
    "RunPhase",
    "RunRecord",
    "RunStateStore",
    "SliceManifest",
    "StateStoreError",
    "TransitionEvent",
    "UnexpectedWorktreeChangeError",
    "WorktreeSnapshot",
    "canonical_json_bytes",
    "scrub_broker_environment",
    "sha256_hex",
]
