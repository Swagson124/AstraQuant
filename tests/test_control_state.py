"""Phase 7D: pure kill-switch/control-state boundary.

evaluate_control_state/require_entries_unblocked decide only the trading
posture implied by whatever control epochs are currently active. Minting
a new control epoch and computing daily-loss/drawdown breach evidence
itself are out of scope -- see risk.daily_loss_guard/risk.drawdown_guard.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from tradebot.risk.control_state import (
    ActiveControlEpoch,
    ControlStateDecision,
    ControlStateEvidence,
    ControlStateInputError,
    TradingHaltedError,
    evaluate_control_state,
    require_entries_unblocked,
)

EVALUATED_AT = datetime(2026, 8, 2, 12, 0, tzinfo=UTC)


def _epoch(
    *,
    control_epoch_id: str = "ce-1",
    control_type: str = "kill_switch",
    activated_at: datetime = EVALUATED_AT - timedelta(minutes=5),
    activated_by: str | None = "operator",
) -> ActiveControlEpoch:
    return ActiveControlEpoch(
        control_epoch_id=control_epoch_id,
        control_type=control_type,
        activated_at=activated_at,
        activated_by=activated_by,
    )


# --- no active epochs ---


def test_no_active_epochs_is_fully_unrestricted():
    evidence = ControlStateEvidence(evaluated_at=EVALUATED_AT, active_epochs=())
    decision = evaluate_control_state(evidence)
    assert isinstance(decision, ControlStateDecision)
    assert decision.blocks_new_entries is False
    assert decision.requires_liquidation is False
    assert decision.active_control_types == ()


# --- kill switch: blocks entries, does not mandate liquidation ---


def test_kill_switch_blocks_entries_but_not_liquidation():
    evidence = ControlStateEvidence(
        evaluated_at=EVALUATED_AT, active_epochs=(_epoch(control_type="kill_switch"),)
    )
    decision = evaluate_control_state(evidence)
    assert decision.blocks_new_entries is True
    assert decision.requires_liquidation is False
    assert decision.active_control_types == ("kill_switch",)


# --- daily loss / drawdown: blocks entries and mandates liquidation ---


@pytest.mark.parametrize("control_type", ["daily_loss_breach", "drawdown_breach"])
def test_breach_epoch_blocks_entries_and_requires_liquidation(control_type):
    evidence = ControlStateEvidence(
        evaluated_at=EVALUATED_AT,
        active_epochs=(_epoch(control_epoch_id="ce-2", control_type=control_type),),
    )
    decision = evaluate_control_state(evidence)
    assert decision.blocks_new_entries is True
    assert decision.requires_liquidation is True
    assert decision.active_control_types == (control_type,)


def test_multiple_active_epochs_are_all_reported_sorted_and_deduplicated():
    evidence = ControlStateEvidence(
        evaluated_at=EVALUATED_AT,
        active_epochs=(
            _epoch(control_epoch_id="ce-1", control_type="kill_switch"),
            _epoch(control_epoch_id="ce-2", control_type="daily_loss_breach"),
        ),
    )
    decision = evaluate_control_state(evidence)
    assert decision.blocks_new_entries is True
    assert decision.requires_liquidation is True
    assert decision.active_control_types == ("daily_loss_breach", "kill_switch")


# --- require_entries_unblocked ---


def test_require_entries_unblocked_raises_when_blocked():
    evidence = ControlStateEvidence(
        evaluated_at=EVALUATED_AT, active_epochs=(_epoch(control_type="kill_switch"),)
    )
    with pytest.raises(TradingHaltedError) as excinfo:
        require_entries_unblocked(evidence)
    assert excinfo.value.decision.blocks_new_entries is True


def test_require_entries_unblocked_returns_decision_when_clear():
    evidence = ControlStateEvidence(evaluated_at=EVALUATED_AT, active_epochs=())
    decision = require_entries_unblocked(evidence)
    assert decision.blocks_new_entries is False


# --- evidence construction rejection ---


def test_evidence_requires_utc_evaluated_at():
    with pytest.raises(ValueError):
        ControlStateEvidence(evaluated_at=datetime(2026, 8, 2, 12, 0), active_epochs=())


def test_evidence_rejects_duplicate_epoch_ids():
    with pytest.raises(ValueError):
        ControlStateEvidence(
            evaluated_at=EVALUATED_AT,
            active_epochs=(
                _epoch(control_epoch_id="dup"),
                _epoch(control_epoch_id="dup", control_type="daily_loss_breach"),
            ),
        )


def test_epoch_rejects_unsupported_control_type():
    with pytest.raises(ValueError):
        ActiveControlEpoch(
            control_epoch_id="ce-1",
            control_type="not_a_real_type",
            activated_at=EVALUATED_AT,
            activated_by=None,
        )


def test_epoch_rejects_non_utc_activated_at():
    with pytest.raises(ValueError):
        ActiveControlEpoch(
            control_epoch_id="ce-1",
            control_type="kill_switch",
            activated_at=datetime(2026, 8, 2, 12, 0),
            activated_by=None,
        )


def test_epoch_rejects_blank_activated_by():
    with pytest.raises(ValueError):
        ActiveControlEpoch(
            control_epoch_id="ce-1",
            control_type="kill_switch",
            activated_at=EVALUATED_AT,
            activated_by="   ",
        )


# --- hostile bypass rejection ---


def test_hostile_bypassed_evidence_is_rejected():
    evidence = ControlStateEvidence(evaluated_at=EVALUATED_AT, active_epochs=())
    bypassed = evidence.model_copy(update={"evaluated_at": EVALUATED_AT})
    object.__setattr__(bypassed, "extra_field", "smuggled")
    with pytest.raises(ControlStateInputError):
        evaluate_control_state(bypassed)


def test_hostile_bypassed_epoch_is_rejected():
    evidence = ControlStateEvidence(evaluated_at=EVALUATED_AT, active_epochs=(_epoch(),))
    bypassed_epoch = evidence.active_epochs[0].model_copy(update={"control_type": "kill_switch"})
    object.__setattr__(bypassed_epoch, "extra_field", "smuggled")
    bypassed_evidence = evidence.model_copy(update={"active_epochs": (bypassed_epoch,)})
    with pytest.raises(ControlStateInputError):
        evaluate_control_state(bypassed_evidence)


def test_decision_is_frozen():
    decision = evaluate_control_state(
        ControlStateEvidence(evaluated_at=EVALUATED_AT, active_epochs=())
    )
    with pytest.raises(Exception):
        decision.blocks_new_entries = True
