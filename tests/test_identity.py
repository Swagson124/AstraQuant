"""Tests for tradebot.core.identity: deterministic admission-layer
identities (Phase 7 architecture review item 5, item 2)."""

from datetime import UTC, datetime

import pytest

from tradebot.core.identity import (
    build_expected_child_spec_id,
    build_trigger_key_for_protective_stop_breach,
    build_trigger_key_for_signal,
)

DECISION_TIME = datetime(2026, 7, 19, 13, 45, tzinfo=UTC)


def test_signal_trigger_key_is_deterministic():
    a = build_trigger_key_for_signal("spy_mean_reversion", "SPY", "enter_long", DECISION_TIME)
    b = build_trigger_key_for_signal("spy_mean_reversion", "SPY", "enter_long", DECISION_TIME)
    assert a == b


def test_signal_trigger_key_differs_on_any_input_change():
    base = build_trigger_key_for_signal("spy_mean_reversion", "SPY", "enter_long", DECISION_TIME)
    assert base != build_trigger_key_for_signal(
        "qqq_mean_reversion", "SPY", "enter_long", DECISION_TIME
    )
    assert base != build_trigger_key_for_signal(
        "spy_mean_reversion", "QQQ", "enter_long", DECISION_TIME
    )
    assert base != build_trigger_key_for_signal(
        "spy_mean_reversion", "SPY", "exit_long", DECISION_TIME
    )
    other_time = datetime(2026, 7, 19, 14, 0, tzinfo=UTC)
    assert base != build_trigger_key_for_signal(
        "spy_mean_reversion", "SPY", "enter_long", other_time
    )


def test_signal_trigger_key_requires_utc_decision_time():
    naive = datetime(2026, 7, 19, 13, 45)
    with pytest.raises(ValueError, match="timezone-aware UTC"):
        build_trigger_key_for_signal("spy_mean_reversion", "SPY", "enter_long", naive)


def test_signal_trigger_key_rejects_empty_or_delimiter_containing_fields():
    with pytest.raises(ValueError):
        build_trigger_key_for_signal("", "SPY", "enter_long", DECISION_TIME)
    with pytest.raises(ValueError):
        build_trigger_key_for_signal("spy|strategy", "SPY", "enter_long", DECISION_TIME)


def test_protective_stop_breach_trigger_key_is_keyed_by_episode_not_time():
    a = build_trigger_key_for_protective_stop_breach("SPY", "spy_mean_reversion", "episode-1")
    b = build_trigger_key_for_protective_stop_breach("SPY", "spy_mean_reversion", "episode-1")
    assert a == b  # repeated breach detection against the same episode -> same trigger


def test_protective_stop_breach_trigger_key_differs_across_episodes():
    a = build_trigger_key_for_protective_stop_breach("SPY", "spy_mean_reversion", "episode-1")
    b = build_trigger_key_for_protective_stop_breach("SPY", "spy_mean_reversion", "episode-2")
    assert a != b


def test_expected_child_spec_id_is_deterministic():
    a = build_expected_child_spec_id("tb-parent-abc", "stop_child")
    b = build_expected_child_spec_id("tb-parent-abc", "stop_child")
    assert a == b


def test_expected_child_spec_id_differs_per_parent():
    a = build_expected_child_spec_id("tb-parent-abc", "stop_child")
    b = build_expected_child_spec_id("tb-parent-xyz", "stop_child")
    assert a != b


def test_signal_and_protective_stop_breach_key_spaces_never_collide():
    """Different Trigger types must never coincidentally collide even given
    superficially similar inputs — the namespace prefix inside the hashed
    canonical string (not just the hash) is what prevents this."""
    signal_key = build_trigger_key_for_signal("SPY", "spy_mean_reversion", "x", DECISION_TIME)
    breach_key = build_trigger_key_for_protective_stop_breach(
        "spy_mean_reversion", "SPY", DECISION_TIME.isoformat()
    )
    assert signal_key != breach_key
