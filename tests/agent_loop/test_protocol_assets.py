from pathlib import Path

import pytest

PROMPT_CLAUSES = (
    "Use only the attached context packet.",
    "Do not read PROJECT.md unless the packet explicitly names an excerpt.",
    "Do not commit or push.",
    "Run focused tests only.",
    "Do not access Alpaca, .env, paper trading, or live trading.",
    "Return only schema-valid structured output.",
)


@pytest.mark.parametrize(
    "path",
    [
        "automation/prompts/claude-implement.md",
        "automation/prompts/claude-remediate.md",
    ],
)
def test_claude_prompts_pin_worker_boundaries(path: str) -> None:
    prompt = Path(path).read_text(encoding="utf-8")

    for clause in PROMPT_CLAUSES:
        assert clause in prompt


def test_codex_review_prompt_pins_independence_and_verdicts() -> None:
    prompt = Path("automation/prompts/codex-review.md").read_text(encoding="utf-8")

    assert "Do not rely on the implementer's reasoning." in prompt
    assert "Review the exact candidate bytes bound by the packet hash." in prompt
    assert "Return APPROVE, REVISE, or NEEDS_HUMAN." in prompt


def test_protocol_documents_state_machine_bounded_routing_and_human_boundary() -> None:
    protocol = Path("automation/AUTONOMOUS_PROJECT_LOOP.md").read_text(encoding="utf-8")

    for clause in (
        "WAITING_FOR_QUOTA",
        "NEEDS_HUMAN",
        "16 turns",
        "8 turns",
        "2 remediation",
        "Codex Medium",
        "Codex High",
        "Extra High",
        "Codex Ultra is reserved",
        "automatic phase transition",
        "Cowork",
        "7B, 7C, and",
        "full commit range",
        "Gate A",
        "Gate B",
        "explicit live-trading authorization",
        "blocker, recommendation, alternative",
    ):
        assert clause in protocol


@pytest.mark.parametrize("path", ["CLAUDE.md", "AGENTS.md"])
def test_agent_instructions_support_context_packet_mode_and_delegation(path: str) -> None:
    instructions = Path(path).read_text(encoding="utf-8")

    assert "CONTEXT_PACKET_MODE=1" in instructions
    assert "standing delegation" in instructions
    assert "Gate A" in instructions
    assert "Gate B" in instructions
    assert "live trading" in instructions


def test_ignore_policy_tracks_structured_reports_only() -> None:
    ignore = Path(".gitignore").read_text(encoding="utf-8")

    for line in (
        "/.agent-loop/",
        "!/reports/agent-loop/",
        "!/reports/agent-loop/**/*.json",
        "!/reports/agent-loop/.gitkeep",
    ):
        assert line in ignore
