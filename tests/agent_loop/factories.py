from __future__ import annotations

from typing import Any


def valid_manifest_dict() -> dict[str, Any]:
    return {
        "schema_version": 1,
        "slice_id": "phase-7b-slice-4",
        "objective": "Verify and independently audit the Slice 4 remediation.",
        "baseline_commit": "9b628d5",
        "candidate_commit": "fbee3da",
        "requirement_sources": [
            "PROJECT.md",
            "docs/architecture/phase7b/PHASE_7B_ARCHITECTURE.md",
        ],
        "allowed_paths": [
            "PROJECT.md",
            "src/tradebot/execution/admission/phase7b_signal_intake_models.py",
            "src/tradebot/execution/admission/phase7b_signal_intake_store.py",
            "tests/test_phase7b_signal_intake.py",
        ],
        "forbidden_paths": [
            ".env",
            "config/",
            "src/tradebot/risk/",
            "src/tradebot/brokers/",
        ],
        "artifact_paths": [
            "reports/agent-loop/phase-7b-slice-4/cowork-audit.json",
            "reports/agent-loop/phase-7b-slice-4/final-result.json",
        ],
        "gates": [
            {
                "name": "focused",
                "argv": [
                    ".venv/Scripts/python.exe",
                    "-m",
                    "pytest",
                    "-q",
                    "tests/test_phase7b_signal_intake.py",
                ],
                "timeout_seconds": 300,
            }
        ],
        "invariants": [
            "No broker or trading-API operation occurs.",
            "The candidate remains within Phase 7B Slice 4.",
        ],
        "adopted_changes": [],
        "reviewer_criteria": ["Every rejection finding is closed with evidence."],
        "cowork_required": True,
        "human_only_actions": [
            "Start another slice or phase.",
            "Change risk policy or schema.",
            "Perform a live-trading or broker action.",
        ],
        "model_routing": {
            "codex_coordinator": "gpt-5.6-sol",
            "codex_effort": "xhigh",
            "claude_implementer": "sonnet",
            "claude_effort": "high",
            "cowork_auditor": "opus",
            "cowork_effort": "max",
        },
        "context_sources": [
            {
                "path": "PROJECT.md",
                "headings": ["## 8. Roadmap (13 phases)"],
                "max_bytes": 16384,
            }
        ],
        "implementation_budget": {
            "max_turns": 20,
            "max_budget_usd": "2.00",
            "max_context_bytes": 65536,
        },
        "remediation_budget": {
            "max_turns": 10,
            "max_budget_usd": "1.00",
            "max_context_bytes": 65536,
        },
        "max_remediation_passes": 2,
        "same_finding_limit": 2,
    }
