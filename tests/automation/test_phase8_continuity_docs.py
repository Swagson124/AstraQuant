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

    def test_remaining_roadmap_never_lists_an_already_completed_gate(self):
        """A durable regression guard, not a snapshot of one moment's task
        list: as each Phase 8 task closes, it moves from `remaining_roadmap`
        into `completed_gates` (see phase8-runner's own workflow) -- an
        earlier version of this test hardcoded specific task keywords
        ("5d", "task-6", "metrics", ...) that were true only while those
        tasks were still pending, and went stale (silently asserting
        content a *correct*, fully up-to-date roadmap could never contain)
        the moment they were completed. This version instead checks the
        one invariant that must hold at every point in the roadmap: nothing
        already completed is still listed as remaining, and `next_task` is
        always the remaining roadmap's own head."""
        state = self._state()
        assert "remaining_roadmap" in state
        roadmap = state["remaining_roadmap"]
        assert isinstance(roadmap, list)
        assert len(roadmap) >= 1
        completed_gates = state["completed_gates"]
        assert isinstance(completed_gates, list)
        assert len(completed_gates) > 1
        for gate in completed_gates:
            assert gate not in roadmap, f"{gate!r} is completed but still listed as remaining"
        assert state["next_task"] == roadmap[0]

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
