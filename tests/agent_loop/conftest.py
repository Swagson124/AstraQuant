from datetime import UTC, datetime

import pytest

from tradebot.automation.models import SliceManifest

from .factories import valid_manifest_dict


@pytest.fixture
def utc_now() -> datetime:
    return datetime(2026, 7, 26, 16, 0, tzinfo=UTC)


@pytest.fixture
def manifest() -> SliceManifest:
    return SliceManifest.model_validate(valid_manifest_dict())
