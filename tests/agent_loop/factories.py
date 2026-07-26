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
        "max_claude_passes": 6,
        "repeated_finding_limit": 3,
        "cowork_required": True,
        "human_only_actions": [
            "Start another slice or phase.",
            "Change risk policy or schema.",
            "Perform a live-trading or broker action.",
        ],
        "model_routing": {
            "codex_coordinator": "gpt-5.6-sol",
            "codex_effort": "max",
            "claude_implementer": "sonnet",
            "claude_effort": "high",
            "cowork_auditor": "opus",
            "cowork_effort": "max",
        },
    }
