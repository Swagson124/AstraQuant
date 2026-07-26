"""Public exports for the Codex-coordinated autonomous slice loop.

This package supports the automation loop described in
docs/superpowers/specs/2026-07-26-autonomous-slice-loop-design.md. It must
never import from the TradingBot runtime (strategies, risk, execution,
brokers) -- the loop coordinates and audits Claude's work on that runtime, it
does not participate in it.
"""

from __future__ import annotations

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

__all__ = [
    "AdoptedChange",
    "ClaudeOutcome",
    "ClaudeResult",
    "CommandEvidence",
    "CoworkAuditBundle",
    "CoworkDecision",
    "CoworkVerdict",
    "Finding",
    "FinalResult",
    "GateReport",
    "GateSpec",
    "ModelRouting",
    "ReportedCommand",
    "ReviewDecision",
    "ReviewVerdict",
    "RunPhase",
    "RunRecord",
    "SliceManifest",
    "TransitionEvent",
    "canonical_json_bytes",
    "sha256_hex",
]
