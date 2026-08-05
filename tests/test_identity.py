"""Tests for tradebot.core.identity: deterministic admission-layer
identities (Phase 7 architecture review item 5, item 2) and the shared
bar-identity authority (Phase 7B Slice 13, Task 1)."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from tradebot.core.identity import (
    build_admission_verdict_id,
    build_atr_evidence_identity,
    build_atr_evidence_stable_identity,
    build_bar_identity,
    build_control_epoch_id,
    build_control_liquidation_hold_id,
    build_daily_baseline_activity_event_id,
    build_daily_baseline_rollover_event_id,
    build_entry_reservation_id,
    build_expected_child_spec_id,
    build_expected_client_order_id_for_safety_authorization,
    build_high_water_mark_activity_event_id,
    build_liquidation_batch_id,
    build_oto_close_reservation_id,
    build_oto_position_episode_id,
    build_oto_protective_stop_id,
    build_safety_authorization_id,
    build_trigger_key_for_control_liquidation,
    build_trigger_key_for_protective_stop_breach,
    build_trigger_key_for_signal,
)
from tradebot.core.models import Bar
from tradebot.core.timeframe import AnchorMode, Timeframe, TimeframeUnit

DECISION_TIME = datetime(2026, 7, 19, 13, 45, tzinfo=UTC)


def _make_bar(**overrides: object) -> Bar:
    fields: dict[str, object] = {
        "symbol": "SPY",
        "timeframe": Timeframe(
            amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN
        ),
        "start": datetime(2026, 7, 19, 13, 30, tzinfo=UTC),
        "end": datetime(2026, 7, 19, 13, 45, tzinfo=UTC),
        "open": 100.0,
        "high": 101.5,
        "low": 99.5,
        "close": 101.0,
        "volume": 12345.0,
        "is_partial": False,
    }
    fields.update(overrides)
    return Bar(**fields)


def test_build_bar_identity_is_deterministic():
    bar = _make_bar()
    assert build_bar_identity(bar) == build_bar_identity(bar)


def test_build_bar_identity_pinned_fixture_hash():
    bar = _make_bar()
    assert build_bar_identity(bar) == (
        "bar-d9ae61529dfb346e37b5fd85626cf8539f3f6cee3a0532aa8ecf6d632288a4bb"
    )


def test_build_bar_identity_sensitive_to_symbol():
    base = build_bar_identity(_make_bar())
    assert base != build_bar_identity(_make_bar(symbol="QQQ"))


def test_build_bar_identity_sensitive_to_timeframe_amount():
    base = build_bar_identity(_make_bar())
    changed = _make_bar(
        timeframe=Timeframe(amount=30, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN)
    )
    assert base != build_bar_identity(changed)


def test_build_bar_identity_sensitive_to_timeframe_unit():
    base = build_bar_identity(_make_bar())
    changed = _make_bar(
        timeframe=Timeframe(amount=15, unit=TimeframeUnit.HOUR, anchor=AnchorMode.SESSION_OPEN)
    )
    assert base != build_bar_identity(changed)


def test_build_bar_identity_sensitive_to_timeframe_anchor():
    base_bar = _make_bar(
        symbol="BTC/USD",
        timeframe=Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.CALENDAR),
    )
    session_bar = _make_bar(
        symbol="BTC/USD",
        timeframe=Timeframe(amount=15, unit=TimeframeUnit.MINUTE, anchor=AnchorMode.SESSION_OPEN),
    )
    assert build_bar_identity(base_bar) != build_bar_identity(session_bar)


def test_build_bar_identity_sensitive_to_start():
    base = build_bar_identity(_make_bar())
    changed = _make_bar(start=datetime(2026, 7, 19, 13, 31, tzinfo=UTC))
    assert base != build_bar_identity(changed)


def test_build_bar_identity_sensitive_to_end():
    base = build_bar_identity(_make_bar())
    changed = _make_bar(end=datetime(2026, 7, 19, 13, 46, tzinfo=UTC))
    assert base != build_bar_identity(changed)


def test_build_bar_identity_sensitive_to_open():
    base = build_bar_identity(_make_bar())
    changed = _make_bar(open=100.01)
    assert base != build_bar_identity(changed)


def test_build_bar_identity_sensitive_to_high():
    base = build_bar_identity(_make_bar())
    changed = _make_bar(high=101.51)
    assert base != build_bar_identity(changed)


def test_build_bar_identity_sensitive_to_low():
    base = build_bar_identity(_make_bar())
    changed = _make_bar(low=99.49)
    assert base != build_bar_identity(changed)


def test_build_bar_identity_sensitive_to_close():
    base = build_bar_identity(_make_bar())
    changed = _make_bar(close=101.01)
    assert base != build_bar_identity(changed)


def test_build_bar_identity_sensitive_to_volume():
    base = build_bar_identity(_make_bar())
    changed = _make_bar(volume=12345.01)
    assert base != build_bar_identity(changed)


def test_build_bar_identity_sensitive_to_is_partial():
    base = build_bar_identity(_make_bar())
    changed = _make_bar(is_partial=True)
    assert base != build_bar_identity(changed)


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


def test_oto_lifecycle_ids_are_deterministic_and_domain_separated():
    parent = "tb-parent-1"
    spec = build_expected_child_spec_id(parent, "stop_child")

    assert build_oto_position_episode_id(parent) == build_oto_position_episode_id(parent)
    assert build_oto_close_reservation_id(spec) == build_oto_close_reservation_id(spec)
    assert build_oto_protective_stop_id(spec) == build_oto_protective_stop_id(spec)
    assert (
        len(
            {
                build_oto_position_episode_id(parent),
                build_oto_close_reservation_id(spec),
                build_oto_protective_stop_id(spec),
            }
        )
        == 3
    )


@pytest.mark.parametrize(
    "builder,source_id",
    [
        (build_oto_position_episode_id, "tb-parent|1"),
        (build_oto_close_reservation_id, "ecs|1"),
        (build_oto_protective_stop_id, "ecs|1"),
    ],
)
def test_oto_lifecycle_ids_reject_noncanonical_source_ids(builder, source_id):
    with pytest.raises(ValueError, match="must not contain"):
        builder(source_id)


def test_control_epoch_id_is_deterministic():
    a = build_control_epoch_id("daily_loss_breach", DECISION_TIME)
    b = build_control_epoch_id("daily_loss_breach", DECISION_TIME)
    assert a == b


def test_control_epoch_id_differs_by_control_type_and_time():
    base = build_control_epoch_id("daily_loss_breach", DECISION_TIME)
    assert base != build_control_epoch_id("drawdown_breach", DECISION_TIME)
    assert base != build_control_epoch_id("kill_switch", DECISION_TIME)
    other_time = datetime(2026, 7, 19, 14, 0, tzinfo=UTC)
    assert base != build_control_epoch_id("daily_loss_breach", other_time)


def test_control_epoch_id_requires_utc_activated_at():
    naive = datetime(2026, 7, 19, 13, 45)
    with pytest.raises(ValueError, match="timezone-aware UTC"):
        build_control_epoch_id("kill_switch", naive)


def test_liquidation_batch_id_is_deterministic_and_keyed_by_epoch():
    a = build_liquidation_batch_id("cep-1")
    b = build_liquidation_batch_id("cep-1")
    assert a == b
    assert a != build_liquidation_batch_id("cep-2")


def test_trigger_key_for_control_liquidation_is_deterministic_and_keyed_by_both():
    a = build_trigger_key_for_control_liquidation("cep-1", "ep-1")
    b = build_trigger_key_for_control_liquidation("cep-1", "ep-1")
    assert a == b
    assert a != build_trigger_key_for_control_liquidation("cep-1", "ep-2")
    assert a != build_trigger_key_for_control_liquidation("cep-2", "ep-1")


def test_control_liquidation_hold_id_is_deterministic_and_keyed_by_trigger():
    a = build_control_liquidation_hold_id("trg-1")
    b = build_control_liquidation_hold_id("trg-1")
    assert a == b
    assert a != build_control_liquidation_hold_id("trg-2")


def test_safety_authorization_id_is_deterministic_and_keyed_by_hold():
    a = build_safety_authorization_id("hold-1")
    b = build_safety_authorization_id("hold-1")
    assert a == b
    assert a != build_safety_authorization_id("hold-2")


def test_expected_client_order_id_for_safety_authorization_is_deterministic():
    a = build_expected_client_order_id_for_safety_authorization("sa-1")
    b = build_expected_client_order_id_for_safety_authorization("sa-1")
    assert a == b
    assert a != build_expected_client_order_id_for_safety_authorization("sa-2")


def test_daily_baseline_rollover_event_id_is_deterministic_and_keyed_by_day():
    a = build_daily_baseline_rollover_event_id("2026-08-02")
    b = build_daily_baseline_rollover_event_id("2026-08-02")
    assert a == b
    assert a != build_daily_baseline_rollover_event_id("2026-08-03")


def test_daily_baseline_activity_event_id_is_deterministic_and_keyed_by_activity():
    a = build_daily_baseline_activity_event_id("act-1")
    b = build_daily_baseline_activity_event_id("act-1")
    assert a == b
    assert a != build_daily_baseline_activity_event_id("act-2")


def test_high_water_mark_activity_event_id_is_deterministic_and_keyed_by_activity():
    a = build_high_water_mark_activity_event_id("act-1")
    b = build_high_water_mark_activity_event_id("act-1")
    assert a == b
    assert a != build_high_water_mark_activity_event_id("act-2")


def test_daily_baseline_and_high_water_mark_activity_event_ids_never_collide():
    assert build_daily_baseline_activity_event_id("act-1") != (
        build_high_water_mark_activity_event_id("act-1")
    )


def test_signal_and_protective_stop_breach_key_spaces_never_collide():
    """Different Trigger types must never coincidentally collide even given
    superficially similar inputs — the namespace prefix inside the hashed
    canonical string (not just the hash) is what prevents this."""
    signal_key = build_trigger_key_for_signal("SPY", "spy_mean_reversion", "x", DECISION_TIME)
    breach_key = build_trigger_key_for_protective_stop_breach(
        "spy_mean_reversion", "SPY", DECISION_TIME.isoformat()
    )
    assert signal_key != breach_key


def test_entry_reservation_id_is_deterministic_and_keyed_by_trigger():
    a = build_entry_reservation_id("trg-1")
    b = build_entry_reservation_id("trg-1")
    assert a == b
    assert a != build_entry_reservation_id("trg-2")
    assert a.startswith("er-")


def test_entry_reservation_id_rejects_empty_trigger_key():
    with pytest.raises(ValueError):
        build_entry_reservation_id("")


def test_admission_verdict_id_is_deterministic_and_keyed_by_trigger():
    a = build_admission_verdict_id("trg-1")
    b = build_admission_verdict_id("trg-1")
    assert a == b
    assert a != build_admission_verdict_id("trg-2")
    assert a.startswith("vrd-")


def test_admission_verdict_id_never_collides_with_entry_reservation_id():
    assert build_admission_verdict_id("trg-1") != build_entry_reservation_id("trg-1")


# --- build_atr_evidence_identity (independent-review remediation, Finding 4) ---


def _atr_identity_kwargs(**overrides: object) -> dict[str, object]:
    fields: dict[str, object] = {
        "symbol": "GLD",
        "timeframe": Timeframe(amount=4, unit=TimeframeUnit.HOUR, anchor=AnchorMode.SESSION_OPEN),
        "decision_time": DECISION_TIME,
        "bar_identity": build_bar_identity(_make_bar(symbol="GLD")),
        "atr_period": 14,
        "atr_value": Decimal("3.00"),
        "atr_scale": 2,
        "source_identity": "fake-atr-authority",
        "source_version": "v1",
        "acquired_at": DECISION_TIME,
    }
    fields.update(overrides)
    return fields


def test_build_atr_evidence_identity_is_deterministic():
    kwargs = _atr_identity_kwargs()
    assert build_atr_evidence_identity(**kwargs) == build_atr_evidence_identity(**kwargs)


def test_build_atr_evidence_identity_is_a_bare_64_hex_digest():
    identity = build_atr_evidence_identity(**_atr_identity_kwargs())
    assert len(identity) == 64
    assert all(c in "0123456789abcdef" for c in identity)


@pytest.mark.parametrize(
    "override",
    [
        {"symbol": "SPY"},
        {"decision_time": DECISION_TIME.replace(hour=14)},
        {"bar_identity": build_bar_identity(_make_bar(symbol="SPY"))},
        {"atr_period": 20},
        {"atr_value": Decimal("3.01")},
        {"atr_scale": 4},
        {"source_identity": "other-authority"},
        {"source_version": "v2"},
        {"acquired_at": DECISION_TIME.replace(hour=14)},
    ],
)
def test_build_atr_evidence_identity_sensitive_to_every_field(override):
    base = build_atr_evidence_identity(**_atr_identity_kwargs())
    assert base != build_atr_evidence_identity(**_atr_identity_kwargs(**override))


def test_build_atr_evidence_identity_rejects_naive_decision_time():
    with pytest.raises(ValueError):
        build_atr_evidence_identity(**_atr_identity_kwargs(decision_time=datetime(2026, 7, 19)))


def test_build_atr_evidence_identity_rejects_naive_acquired_at():
    with pytest.raises(ValueError):
        build_atr_evidence_identity(**_atr_identity_kwargs(acquired_at=datetime(2026, 7, 19)))


# --- build_atr_evidence_stable_identity (independent-review remediation,
# 3rd round, Finding 3) ---


def _atr_stable_identity_kwargs(**overrides: object) -> dict[str, object]:
    fields = _atr_identity_kwargs(**overrides)
    fields.pop("acquired_at", None)
    return fields


def test_build_atr_evidence_stable_identity_is_deterministic():
    kwargs = _atr_stable_identity_kwargs()
    assert build_atr_evidence_stable_identity(**kwargs) == build_atr_evidence_stable_identity(
        **kwargs
    )


def test_build_atr_evidence_stable_identity_is_a_bare_64_hex_digest():
    identity = build_atr_evidence_stable_identity(**_atr_stable_identity_kwargs())
    assert len(identity) == 64
    assert all(c in "0123456789abcdef" for c in identity)


def test_build_atr_evidence_stable_identity_never_collides_with_full_identity():
    full_kwargs = _atr_identity_kwargs()
    stable_kwargs = _atr_stable_identity_kwargs()
    assert build_atr_evidence_identity(**full_kwargs) != build_atr_evidence_stable_identity(
        **stable_kwargs
    )


def test_build_atr_evidence_stable_identity_is_insensitive_to_acquired_at():
    """The entire point of this identity scheme: a real reacquisition of
    economically identical evidence has a new, real `acquired_at` -- the
    stable identity must not change because of it."""
    full_at_t1 = build_atr_evidence_identity(**_atr_identity_kwargs(acquired_at=DECISION_TIME))
    full_at_t2 = build_atr_evidence_identity(
        **_atr_identity_kwargs(acquired_at=DECISION_TIME.replace(hour=14))
    )
    assert full_at_t1 != full_at_t2  # sanity: the full identity *does* change

    stable_kwargs = _atr_stable_identity_kwargs()
    assert build_atr_evidence_stable_identity(
        **stable_kwargs
    ) == build_atr_evidence_stable_identity(**stable_kwargs)


@pytest.mark.parametrize(
    "override",
    [
        {"symbol": "SPY"},
        {"decision_time": DECISION_TIME.replace(hour=14)},
        {"bar_identity": build_bar_identity(_make_bar(symbol="SPY"))},
        {"atr_period": 20},
        {"atr_value": Decimal("3.01")},
        {"atr_scale": 4},
        {"source_identity": "other-authority"},
        {"source_version": "v2"},
    ],
)
def test_build_atr_evidence_stable_identity_sensitive_to_every_economic_field(override):
    base = build_atr_evidence_stable_identity(**_atr_stable_identity_kwargs())
    assert base != build_atr_evidence_stable_identity(**_atr_stable_identity_kwargs(**override))


def test_build_atr_evidence_stable_identity_rejects_naive_decision_time():
    with pytest.raises(ValueError):
        build_atr_evidence_stable_identity(
            **_atr_stable_identity_kwargs(decision_time=datetime(2026, 7, 19))
        )
