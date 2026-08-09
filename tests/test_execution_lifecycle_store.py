"""Public contract and architecture guards for atomic lifecycle ingestion."""

from __future__ import annotations

import ast
import inspect
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.execution.admission.execution_lifecycle_models import (
    ExecutionLifecycleConflictError,
    ExecutionLifecycleError,
    ExecutionLifecycleEvidenceError,
    ExecutionLifecycleNotFoundError,
    ExecutionLifecycleReceipt,
    ExecutionLifecycleStateError,
)
from tradebot.execution.admission.execution_lifecycle_store import ExecutionLifecycleStore


def _receipt() -> ExecutionLifecycleReceipt:
    return ExecutionLifecycleReceipt(
        batch_id="a" * 64,
        accepted_order_ids=("order-1",),
        accepted_fill_ids=("fill-1",),
        newly_applied_fill_ids=("fill-1",),
        materialized_episode_ids=("episode-1",),
        materialized_protective_stop_ids=("stop-1",),
        closed_episode_ids=(),
        is_replay=False,
    )


def test_execution_lifecycle_receipt_is_frozen_and_tuple_backed():
    receipt = _receipt()
    with pytest.raises(ValidationError):
        receipt.accepted_order_ids = ()
    assert type(receipt.accepted_fill_ids) is tuple


@pytest.mark.parametrize(
    "error_type",
    [
        ExecutionLifecycleConflictError,
        ExecutionLifecycleEvidenceError,
        ExecutionLifecycleNotFoundError,
        ExecutionLifecycleStateError,
    ],
)
def test_execution_lifecycle_failures_share_one_base(error_type):
    assert issubclass(error_type, ExecutionLifecycleError)


def test_public_ingestion_signature_is_exact_and_has_no_mode_parameter():
    signature = inspect.signature(ExecutionLifecycleStore.ingest_execution_batch)
    assert tuple(signature.parameters) == (
        "self",
        "fills",
        "orders",
        "event_at",
        "protection_expires_at",
    )
    assert all(
        signature.parameters[name].kind is inspect.Parameter.KEYWORD_ONLY
        for name in tuple(signature.parameters)[1:]
    )
    assert "mode" not in signature.parameters


def test_lifecycle_store_has_no_backtest_risk_or_broker_import():
    source_path = Path(inspect.getsourcefile(ExecutionLifecycleStore) or "")
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    imports = {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    imports.update(node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom))
    assert not any(
        name.startswith(
            (
                "tradebot.backtest",
                "tradebot.risk",
                "tradebot.brokers",
            )
        )
        for name in imports
    )
