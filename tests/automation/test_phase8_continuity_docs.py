"""Content assertions for the Phase 8 Claude-continuity documentation set.

Guards against regressions in AGENTS.md's Codex-quota sentence semantics and
in the phase8-state.json/phase8-handoff.md human-decision and remaining-
roadmap fields, independent of the automation scripts themselves.
"""

from __future__ import annotations

import json
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
AGENTS_MD = REPO_ROOT / "AGENTS.md"
STATE_JSON = REPO_ROOT / "automation" / "claude" / "phase8-state.json"
HANDOFF_MD = REPO_ROOT / "automation" / "claude" / "phase8-handoff.md"


class TestAgentsMdQuotaSentence:
    def test_no_speculative_equivalent_work_claim(self):
        text = AGENTS_MD.read_text(encoding="utf-8")
        assert "equivalent Claude work" not in text

    def test_states_codex_performs_no_routine_work_when_more_than_10pts_below(self):
        text = " ".join(AGENTS_MD.read_text(encoding="utf-8").split())
        assert "more than 10 points below Claude's" in text
        assert "Codex performs no routine repository work" in text

    def test_claude_owns_routine_work_list(self):
        text = " ".join(AGENTS_MD.read_text(encoding="utf-8").split())
        assert (
            "Claude owns routine architecture, strict TDD, implementation, "
            "remediation, tests, commits, pushes, and PROJECT.md updates" in text
        )

    def test_codex_reserved_scope_unchanged(self):
        text = " ".join(AGENTS_MD.read_text(encoding="utf-8").split())
        assert (
            "reserved only for genuine capital-sensitive disputes, one "
            "combined integration review, and final audit orchestration" in text
        )


class TestPhase8StateHumanDecision:
    def _state(self) -> dict:
        return json.loads(STATE_JSON.read_text(encoding="utf-8"))

    def test_human_decision_is_not_null(self):
        state = self._state()
        assert state["human_decision"] is not None
        assert isinstance(state["human_decision"], str)
        assert state["human_decision"].strip() != ""

    def test_human_decision_covers_all_five_clauses(self):
        decision = self._state()["human_decision"]
        assert "episode-bound until flat" in decision
        assert "one bar" in decision.lower()
        assert "materialization" in decision.lower()
        assert "cannot invalidate a later handoff" in decision
        assert "broker-confirmed equity" in decision.lower()
        assert "DAY renewal" in decision
        assert "Gate A" in decision
        assert "no paper/live authorization" in decision.lower()

    def test_remaining_roadmap_is_not_just_task_5d(self):
        state = self._state()
        assert "remaining_roadmap" in state
        roadmap = state["remaining_roadmap"]
        assert isinstance(roadmap, list)
        assert len(roadmap) > 1
        joined = " ".join(roadmap).lower()
        assert "5d" in joined
        assert "task-6" in joined or "task_6" in joined
        assert "metrics" in joined
        assert "e2e" in joined or "all-five" in joined
        assert "closure" in joined or "verification" in joined

    def test_head_hash_is_factual_full_length_sha(self):
        state = self._state()
        assert len(state["last_completed_head"]) == 40


class TestPhase8HandoffRoadmapAndDecision:
    def test_records_human_decision_section(self):
        text = HANDOFF_MD.read_text(encoding="utf-8")
        assert "episode-bound until flat" in text
        assert "no paper/live authorization" in text.lower()

    def test_remaining_sequence_beyond_task_5d(self):
        text = " ".join(HANDOFF_MD.read_text(encoding="utf-8").split())
        assert "Task 6" in text
        assert "Task 7" in text
        assert "Task 9" in text
        assert "Task 10" in text
        assert "Never Phase 9" in text or "never Phase 9" in text.lower()
