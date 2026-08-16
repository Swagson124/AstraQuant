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


def test_protocol_documents_state_machine_provider_quota_routing_and_human_boundary() -> None:
    protocol = Path("automation/AUTONOMOUS_PROJECT_LOOP.md").read_text(encoding="utf-8")

    for clause in (
        "WAITING_FOR_QUOTA",
        "NEEDS_HUMAN",
        "provider quota is the sole Claude usage stop",
        "same finding may recur only twice",
        "Codex High handles routine coordination",
        "Codex Extra High handles independent candidate review and genuinely "
        "difficult adjudication",
        "Codex Ultra handles architecture, capital/risk policy, unresolved safety disputes",
        "automatic phase transition",
        "Cowork",
        "ready_for_cowork_audit",
        "Gate A",
        "Gate B",
        "explicit live-trading authorization",
        "Phase 9 work does not authorize Gate A, paper trading, or live trading.",
        "blocker, recommendation, alternative",
    ):
        assert clause in protocol


@pytest.mark.parametrize(
    "path",
    [
        "automation/AUTONOMOUS_PROJECT_LOOP.md",
        "AGENTS.md",
        "CLAUDE.md",
    ],
)
def test_active_governing_docs_omit_obsolete_phase_7_routing(
    path: str,
) -> None:
    text = Path(path).read_text(encoding="utf-8")

    for clause in (
        "8 turns",
        "maximum turns:",
        "end of each subphase",
        "each Phase 7 subphase",
        "completed head of 7B, once at the completed head of 7C",
        "completed head of 7B, 7C, and 7D",
        "end-of-7B audit",
    ):
        assert clause not in text


@pytest.mark.parametrize(
    "path",
    [
        "docs/superpowers/specs/2026-07-26-autonomous-slice-loop-design.md",
        "docs/superpowers/plans/2026-08-01-phase7b-slice10-exposure-ledger-evidence.md",
    ],
)
def test_historical_phase_7_docs_record_uncapped_continuation(path: str) -> None:
    text = Path(path).read_text(encoding="utf-8")
    normalized = " ".join(text.split())
    assert (
        "No per-call turn ceiling applies during the remaining Phase 7 continuation." in normalized
    )


def test_protocol_labels_completed_phase_7_policy_as_historical() -> None:
    protocol = Path("automation/AUTONOMOUS_PROJECT_LOOP.md").read_text(encoding="utf-8")
    normalized = " ".join(protocol.split())

    assert "Phase 7's consolidated milestone audit is complete historical policy." in normalized
    assert "Phase 9 implementation packets use `cowork_required=false`" in normalized


@pytest.mark.parametrize(
    "path",
    [
        "automation/AUTONOMOUS_PROJECT_LOOP.md",
        "AGENTS.md",
        "CLAUDE.md",
    ],
)
def test_active_governing_docs_pin_provider_quota_only_and_audit_boundary(path: str) -> None:
    text = Path(path).read_text(encoding="utf-8")

    assert "provider quota" in text.lower()
    for obsolete_limit in (
        "32 turns / USD 4.00",
        "16 turns / USD 2.00",
        "At most 2 remediation calls",
        "implementation ceiling",
        "Claude ceiling",
    ):
        assert obsolete_limit not in text
    assert "ready_for_cowork_audit" in text
    assert "Gate A" in text
    assert "Gate B" in text
    assert "live trading" in text or "live-trading" in text


@pytest.mark.parametrize("path", ["CLAUDE.md", "AGENTS.md"])
def test_agent_instructions_support_context_packet_mode_and_delegation(path: str) -> None:
    instructions = Path(path).read_text(encoding="utf-8")

    assert "CONTEXT_PACKET_MODE=1" in instructions
    assert "standing delegation" in instructions
    assert "Gate A" in instructions
    assert "Gate B" in instructions
    assert "live trading" in instructions


@pytest.mark.parametrize(
    "path",
    [
        "automation/AUTONOMOUS_PROJECT_LOOP.md",
        "AGENTS.md",
        "CLAUDE.md",
    ],
)
def test_active_governing_docs_pin_claude_primary_programmer_role_boundary(
    path: str,
) -> None:
    text = Path(path).read_text(encoding="utf-8")

    for clause in (
        "Claude Sonnet High is the primary programmer for the remaining approved roadmap",
        "Codex must not retain routine implementation merely to conserve Claude usage",
        "the coordinator/workflow dispatches parallel Claude sessions/packets for "
        "independent, disjoint tasks where safe",
        "each remains separately hash-bound and reviewed",
    ):
        assert clause in text


@pytest.mark.parametrize("path", ["CLAUDE.md", "AGENTS.md"])
def test_agent_instructions_pin_claude_default_ownership_scope(path: str) -> None:
    text = Path(path).read_text(encoding="utf-8")

    assert (
        "owns implementation, remediation, test authoring, routine debugging, and "
        "documentation synchronization, plus first-pass self-review"
    ) in text
    assert (
        "Codex owns orchestration, independent capital/safety review, deterministic "
        "gates, Git integration, and the Cowork/Gate/human boundaries"
    ) in text


@pytest.mark.parametrize(
    "path",
    [
        "automation/AUTONOMOUS_PROJECT_LOOP.md",
        "AGENTS.md",
        "CLAUDE.md",
    ],
)
def test_active_governing_docs_omit_superseded_single_packet_claude_scoping(
    path: str,
) -> None:
    text = Path(path).read_text(encoding="utf-8")

    for clause in (
        "Use Sonnet High for the exact Phase 9 packet supplied by the supervisor",
        "use Claude Sonnet High as the implementation/remediation worker",
        "Codex builds: code, tests, architecture, deployment.",
        "The supervisor runs parallel Claude work",
        "The supervisor may run parallel Claude work",
        "supervisor runs/may run parallel",
    ):
        assert clause not in text


@pytest.mark.parametrize(
    "path",
    [
        "automation/AUTONOMOUS_PROJECT_LOOP.md",
        "AGENTS.md",
        "CLAUDE.md",
        "PROJECT.md",
    ],
)
def test_active_governing_docs_pin_precise_quota_resume_wording(path: str) -> None:
    text = Path(path).read_text(encoding="utf-8")

    assert (
        "continues until a provider-reported quota stop and resumes at the reset "
        "time reported by the provider"
    ) in text


@pytest.mark.parametrize(
    "path",
    [
        "automation/AUTONOMOUS_PROJECT_LOOP.md",
        "AGENTS.md",
        "CLAUDE.md",
        "PROJECT.md",
    ],
)
def test_active_governing_docs_reject_universal_weekly_reset_claim(path: str) -> None:
    text = Path(path).read_text(encoding="utf-8")

    for clause in (
        "weekly cycle",
        "resetting on Anthropic's weekly cycle",
        "Anthropic's weekly cycle",
        "weekly-reset",
    ):
        assert clause not in text


def test_ignore_policy_tracks_structured_reports_only() -> None:
    ignore = Path(".gitignore").read_text(encoding="utf-8")

    for line in (
        "/.agent-loop/",
        "!/reports/agent-loop/",
        "!/reports/agent-loop/**/*.json",
        "!/reports/agent-loop/.gitkeep",
    ):
        assert line in ignore


@pytest.mark.parametrize(
    "path",
    [
        "automation/AUTONOMOUS_PROJECT_LOOP.md",
        "AGENTS.md",
        "automation/prompts/codex-plan.md",
    ],
)
def test_applicable_docs_pin_codex_effort_ladder_and_reject_stale_routine_extra_high(
    path: str,
) -> None:
    text = Path(path).read_text(encoding="utf-8")

    for clause in (
        "Codex High handles routine coordination",
        "Codex Extra High handles independent candidate review and genuinely "
        "difficult adjudication",
        "Codex Ultra handles architecture, capital/risk policy, unresolved "
        "safety disputes, Gate A, and Gate B",
    ):
        assert clause in text

    for stale_clause in (
        "Extra High handles routine coordination and independent review",
        "Extra High for routine coordination and independent review",
        "architecture, risk policy, unresolved safety disputes",
        "routine planning and review to Codex Extra High",
        "risk-policy, unresolved safety disputes, Gate A, and Gate B to Codex Ultra",
    ):
        assert stale_clause not in text
