"""Task 3 contracts for OTO protection lifecycle types."""

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from tradebot.execution.admission.oto_protection_models import (
    OtoProtectionConflictError,
    OtoProtectionEvidenceError,
    OtoProtectionExpiryError,
    OtoProtectionLifecycleError,
    OtoProtectionNotFoundError,
    OtoProtectionRecord,
    OtoProtectionStateError,
)


@pytest.fixture
def valid_record_kwargs() -> dict[str, object]:
    return {
        "position_episode_id": "pe-1",
        "entry_reservation_id": "er-1",
        "contingent_authorization_id": "cpa-1",
        "expected_child_spec_id": "ecs-1",
        "parent_client_order_id": "tb-parent-1",
        "opening_fill_id": "fill-1",
        "child_client_order_id": "tb-child-1",
        "close_reservation_id": "cr-1",
        "protective_stop_id": "ps-1",
        "strategy_id": "spy_mean_reversion",
        "symbol": "SPY",
        "covered_quantity": 100,
        "quantity_scale": 0,
        "stop_price": 50000,
        "price_scale": 2,
        "expires_at": datetime(2026, 8, 4, 12, tzinfo=UTC),
    }


def test_oto_protection_record_is_frozen(valid_record_kwargs):
    record = OtoProtectionRecord(**valid_record_kwargs)

    with pytest.raises(ValidationError):
        record.covered_quantity = 0


@pytest.mark.parametrize(
    "error_type",
    [
        OtoProtectionNotFoundError,
        OtoProtectionEvidenceError,
        OtoProtectionStateError,
        OtoProtectionConflictError,
        OtoProtectionExpiryError,
    ],
)
def test_oto_protection_errors_share_the_lifecycle_base(error_type):
    assert issubclass(error_type, OtoProtectionLifecycleError)
