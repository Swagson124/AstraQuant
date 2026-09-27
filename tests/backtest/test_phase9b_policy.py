from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from tradebot.backtest.phase9b_models import Phase9BInterval, Phase9BPolicy
from tradebot.backtest.phase9b_policy import (
    DuplicateKeyError,
    build_candidate_registry,
    load_phase9b_policy,
    load_phase9b_policy_bytes,
)
from tradebot.core.config import load_strategy_configs

APPROVED_SEQUENCE_DIMENSIONS = {
    "h1.lifetime_bars": (8, 16, 32),
    "h1.neutral_rearm_bars": (1, 2, 3),
    "h2.windows": (20, 40, 80),
    "h2.entry_thresholds": ("1.0", "1.5", "2.0"),
    "hypothesis_ids": ("H1", "H2"),
}
UNAPPROVED_VALUE = {
    "h1.lifetime_bars": 64,
    "h1.neutral_rearm_bars": 4,
    "h2.windows": 160,
    "h2.entry_thresholds": "2.5",
    "hypothesis_ids": "H3",
}
APPROVED_DISPOSITIONS = (
    ("SPY", "redesign"),
    ("QQQ", "frozen"),
    ("GLD", "parked"),
    ("BTC/USD", "parked"),
    ("USO", "unchanged_disabled_control"),
)


def utc(value: str) -> datetime:
    return datetime.fromisoformat(f"{value}T00:00:00+00:00")


def committed_policy_payload() -> dict[str, object]:
    return {
        "namespace": "phase9b-spy-redesign-v1",
        "schema_version": 1,
        "instrument": "SPY",
        "timeframe": "15min",
        "development": {
            "start": "2021-01-04T00:00:00Z",
            "end": "2025-08-01T00:00:00Z",
        },
        "permanently_forbidden": {
            "start": "2025-08-01T00:00:00Z",
            "end": "2026-08-01T00:00:00Z",
        },
        "reserved_from": "2026-08-01T00:00:00Z",
        "h1": {"lifetime_bars": [8, 16, 32], "neutral_rearm_bars": [1, 2, 3]},
        "h2": {"windows": [20, 40, 80], "entry_thresholds": ["1.0", "1.5", "2.0"]},
        "baseline_candidate_id": "B0",
        "hypothesis_ids": ["H1", "H2"],
        "required_cost_multipliers": [1, 2],
        "diagnostic_cost_multipliers": [3],
        "minimum_total_episodes": 100,
        "minimum_fold_episodes": 20,
        "minimum_profit_factor": "1.2",
        "maximum_drawdown_pct": "10",
        "seed": 0,
        "instrument_dispositions": dict(APPROVED_DISPOSITIONS),
    }


def committed_policy() -> Phase9BPolicy:
    return Phase9BPolicy.model_validate(committed_policy_payload())


def set_nested(payload: dict[str, object], dotted: str, replacement: object) -> None:
    parts = dotted.split(".")
    target = payload
    for part in parts[:-1]:
        nested = target[part]
        assert isinstance(nested, dict)
        target = nested
    target[parts[-1]] = replacement


def write_phase9b_policy(tmp_path: Path, **updates: object) -> Path:
    payload = committed_policy_payload() | updates
    path = tmp_path / "phase9b.yaml"
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    return path


def policy_yaml_with_literal_instrument_entries(entries: tuple[tuple[str, str], ...]) -> bytes:
    payload = committed_policy_payload()
    payload.pop("instrument_dispositions")
    prefix = yaml.safe_dump(payload, sort_keys=False)
    dispositions = "\n".join(f"  {key}: {value}" for key, value in entries)
    return f"{prefix}instrument_dispositions:\n{dispositions}\n".encode()


def test_committed_policy_is_exact_and_production_strategies_remain_disabled() -> None:
    policy = load_phase9b_policy(Path("config/phase9b_spy_redesign.yaml"))
    assert policy.namespace == "phase9b-spy-redesign-v1"
    assert policy.schema_version == 1
    assert policy.instrument == "SPY"
    assert policy.timeframe == "15min"
    assert policy.development == Phase9BInterval(start=utc("2021-01-04"), end=utc("2025-08-01"))
    assert policy.permanently_forbidden == Phase9BInterval(
        start=utc("2025-08-01"), end=utc("2026-08-01")
    )
    assert policy.reserved_from == utc("2026-08-01")
    assert policy.required_cost_multipliers == (1, 2)
    assert policy.diagnostic_cost_multipliers == (3,)
    assert policy.minimum_total_episodes == 100
    assert policy.minimum_fold_episodes == 20
    assert policy.minimum_profit_factor == Decimal("1.2")
    assert policy.maximum_drawdown_pct == Decimal("10")
    assert tuple(policy.instrument_dispositions.items()) == APPROVED_DISPOSITIONS
    assert all(not item.enabled for item in load_strategy_configs(Path("config")))


@pytest.mark.parametrize("bad", ((1, 1), (2, 2), (2, 1), (1,), (1, 2, 3)))
def test_required_cost_multipliers_must_equal_exact_tuple(
    tmp_path: Path,
    bad: tuple[int, ...],
) -> None:
    path = write_phase9b_policy(tmp_path, required_cost_multipliers=list(bad))
    with pytest.raises(
        ValidationError,
        match=r"required_cost_multipliers must equal exactly \(1, 2\)",
    ):
        load_phase9b_policy(path)


@pytest.mark.parametrize(("dimension", "approved"), APPROVED_SEQUENCE_DIMENSIONS.items())
@pytest.mark.parametrize("mutation", ("missing", "extra", "duplicate", "reordered", "changed"))
def test_policy_rejects_every_candidate_grid_sequence_drift(
    dimension: str,
    approved: tuple[object, ...],
    mutation: str,
) -> None:
    replacement = {
        "missing": approved[:-1],
        "extra": (*approved, UNAPPROVED_VALUE[dimension]),
        "duplicate": (*approved, approved[-1]),
        "reordered": tuple(reversed(approved)),
        "changed": (*approved[:-1], UNAPPROVED_VALUE[dimension]),
    }[mutation]
    payload = committed_policy_payload()
    set_nested(payload, dimension, replacement)
    with pytest.raises(ValueError, match="approved exact ordered"):
        Phase9BPolicy.model_validate(payload)


@pytest.mark.parametrize("mutation", ("missing", "extra", "duplicate", "reordered", "changed"))
def test_policy_rejects_every_ordered_instrument_disposition_drift(mutation: str) -> None:
    entries = {
        "missing": APPROVED_DISPOSITIONS[:-1],
        "extra": (*APPROVED_DISPOSITIONS, ("IWM", "parked")),
        "duplicate": (*APPROVED_DISPOSITIONS, ("SPY", "redesign")),
        "reordered": tuple(reversed(APPROVED_DISPOSITIONS)),
        "changed": (*APPROVED_DISPOSITIONS[:-1], ("USO", "parked")),
    }[mutation]
    raw_yaml = policy_yaml_with_literal_instrument_entries(entries)
    with pytest.raises((DuplicateKeyError, ValueError), match="duplicate|approved exact ordered"):
        load_phase9b_policy_bytes(raw_yaml)


@pytest.mark.parametrize(
    "field,bad",
    (
        ("namespace", "phase9b-spy-redesign-v2"),
        ("schema_version", 2),
        ("instrument", "QQQ"),
        ("timeframe", "1h"),
        ("baseline_candidate_id", "B1"),
        ("diagnostic_cost_multipliers", (2,)),
        ("minimum_total_episodes", 99),
        ("minimum_fold_episodes", 19),
        ("minimum_profit_factor", "1.19"),
        ("maximum_drawdown_pct", "9.9"),
        ("seed", 1),
    ),
)
def test_policy_rejects_every_changed_fixed_scalar(field: str, bad: object) -> None:
    payload = committed_policy_payload()
    payload[field] = bad
    with pytest.raises(ValidationError):
        Phase9BPolicy.model_validate(payload)


@pytest.mark.parametrize(
    "field,bad",
    (
        (
            "development",
            {"start": "2021-01-05T00:00:00Z", "end": "2025-08-01T00:00:00Z"},
        ),
        (
            "development",
            {"start": "2021-01-04T00:00:00Z", "end": "2025-07-31T00:00:00Z"},
        ),
        (
            "permanently_forbidden",
            {"start": "2025-08-02T00:00:00Z", "end": "2026-08-01T00:00:00Z"},
        ),
        (
            "permanently_forbidden",
            {"start": "2025-08-01T00:00:00Z", "end": "2026-08-02T00:00:00Z"},
        ),
        ("reserved_from", "2026-08-02T00:00:00Z"),
    ),
)
def test_policy_rejects_every_changed_fixed_date(field: str, bad: object) -> None:
    payload = committed_policy_payload()
    payload[field] = bad
    with pytest.raises(ValueError, match="exact approved"):
        Phase9BPolicy.model_validate(payload)


@pytest.mark.parametrize("field", ("minimum_profit_factor", "maximum_drawdown_pct"))
@pytest.mark.parametrize("bad", ("NaN", "Infinity", "-Infinity"))
def test_policy_rejects_nonfinite_thresholds(field: str, bad: str) -> None:
    payload = committed_policy_payload()
    payload[field] = bad
    with pytest.raises(ValidationError):
        Phase9BPolicy.model_validate(payload)


@pytest.mark.parametrize(
    "spellings",
    (
        ("1.00", "1.50", "2.00"),
        ("1", "1.5", "2.0"),
        ("1.0", "1.50", "2.0"),
    ),
)
def test_policy_rejects_noncanonical_h2_threshold_spellings(
    spellings: tuple[str, str, str],
) -> None:
    payload = committed_policy_payload()
    set_nested(payload, "h2.entry_thresholds", spellings)
    with pytest.raises(ValidationError, match="approved exact ordered"):
        Phase9BPolicy.model_validate(payload)


def test_every_accepted_policy_builds_the_exact_registry() -> None:
    policy = Phase9BPolicy.model_validate(committed_policy_payload())
    assert policy.h2.entry_thresholds == ("1.0", "1.5", "2.0")
    assert tuple(item.candidate_id for item in build_candidate_registry(policy)) == (
        "B0",
        *(f"H1-L{lifetime:03d}-R{rearm}" for lifetime in (8, 16, 32) for rearm in (1, 2, 3)),
        *(f"H2-N{window:03d}-K{code}" for window in (20, 40, 80) for code in (100, 150, 200)),
    )


@pytest.mark.parametrize(
    "field,bad",
    (
        ("required_cost_multipliers", [True, 2]),
        ("minimum_total_episodes", "100"),
        ("minimum_fold_episodes", 20.0),
        ("seed", False),
    ),
)
def test_policy_rejects_coercible_noncanonical_integer_types(field: str, bad: object) -> None:
    payload = committed_policy_payload()
    payload[field] = bad
    with pytest.raises(ValidationError):
        Phase9BPolicy.model_validate(payload)


def test_policy_rejects_coercible_noncanonical_grid_integer_types() -> None:
    payload = committed_policy_payload()
    set_nested(payload, "h1.lifetime_bars", (8.0, 16, 32))
    with pytest.raises(ValidationError):
        Phase9BPolicy.model_validate(payload)


def test_policy_rejects_changed_baseline_and_registry_is_exact_order() -> None:
    payload = committed_policy_payload()
    payload["baseline_candidate_id"] = "B1"
    with pytest.raises(ValueError, match="baseline_candidate_id"):
        Phase9BPolicy.model_validate(payload)
    registry = build_candidate_registry(committed_policy())
    assert tuple(item.candidate_id for item in registry) == (
        "B0",
        *(f"H1-L{lifetime:03d}-R{rearm}" for lifetime in (8, 16, 32) for rearm in (1, 2, 3)),
        *(f"H2-N{window:03d}-K{code}" for window in (20, 40, 80) for code in (100, 150, 200)),
    )


def test_policy_rejects_unknown_keys() -> None:
    with pytest.raises(ValidationError):
        Phase9BPolicy.model_validate(committed_policy_payload() | {"unreviewed": True})


@pytest.mark.parametrize(
    "raw",
    (
        b"namespace: one\nnamespace: two\n",
        b"outer:\n  key: one\n  key: two\n",
    ),
)
def test_yaml_loader_rejects_duplicate_keys_recursively(raw: bytes) -> None:
    with pytest.raises(DuplicateKeyError, match="duplicate YAML key"):
        load_phase9b_policy_bytes(raw)


def test_policy_loader_rejects_non_mapping_yaml() -> None:
    with pytest.raises(ValidationError):
        load_phase9b_policy_bytes(b"- not\n- a\n- mapping\n")
