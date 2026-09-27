"""Committed Phase 9B policy loading and candidate registry construction."""

from __future__ import annotations

from pathlib import Path

import yaml

from tradebot.backtest.phase9b_models import (
    Phase9BCandidate,
    Phase9BFamily,
    Phase9BPolicy,
    phase9b_h2_threshold_code,
)


class DuplicateKeyError(ValueError):
    """Raised before model validation when YAML repeats any mapping key."""


class UniqueKeySafeLoader(yaml.SafeLoader):
    """Safe YAML loader that rejects duplicate mapping keys recursively."""


def _construct_unique_mapping(
    loader: UniqueKeySafeLoader,
    node: yaml.MappingNode,
    deep: bool = False,
) -> dict[object, object]:
    result: dict[object, object] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in result:
            raise DuplicateKeyError(f"duplicate YAML key: {key!r}")
        result[key] = loader.construct_object(value_node, deep=deep)
    return result


UniqueKeySafeLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_unique_mapping,
)


def load_phase9b_policy_bytes(raw: bytes) -> Phase9BPolicy:
    """Strictly decode and validate Phase 9B policy YAML bytes."""
    decoded = yaml.load(raw.decode("utf-8"), Loader=UniqueKeySafeLoader)
    return Phase9BPolicy.model_validate(decoded)


def load_phase9b_policy(path: Path) -> Phase9BPolicy:
    """Load the Phase 9B policy at ``path`` without applying defaults."""
    return load_phase9b_policy_bytes(path.read_bytes())


def build_candidate_registry(policy: Phase9BPolicy) -> tuple[Phase9BCandidate, ...]:
    """Build the exact preregistered B0, H1, and H2 candidate sequence."""
    canonical = Phase9BPolicy.model_validate(policy.model_dump(mode="python"))
    candidates = [Phase9BCandidate(candidate_id="B0", family=Phase9BFamily.B0, parameters=())]
    candidates.extend(
        Phase9BCandidate(
            candidate_id=f"H1-L{lifetime:03d}-R{rearm}",
            family=Phase9BFamily.H1,
            parameters=(
                ("lifetime_bars", str(lifetime)),
                ("neutral_rearm_bars", str(rearm)),
            ),
        )
        for lifetime in canonical.h1.lifetime_bars
        for rearm in canonical.h1.neutral_rearm_bars
    )
    candidates.extend(
        Phase9BCandidate(
            candidate_id=f"H2-N{window:03d}-K{phase9b_h2_threshold_code(threshold):03d}",
            family=Phase9BFamily.H2,
            parameters=(
                ("entry_threshold", threshold),
                ("window", str(window)),
            ),
        )
        for window in canonical.h2.windows
        for threshold in canonical.h2.entry_thresholds
    )
    result = tuple(candidates)
    if len(result) != 19 or len({item.candidate_id for item in result}) != 19:
        raise ValueError("Phase 9B registry must contain exactly 19 unique definitions")
    return result


def _exact_registry() -> tuple[Phase9BCandidate, ...]:
    candidates = [Phase9BCandidate(candidate_id="B0", family=Phase9BFamily.B0, parameters=())]
    candidates.extend(
        Phase9BCandidate(
            candidate_id=f"H1-L{lifetime:03d}-R{rearm}",
            family=Phase9BFamily.H1,
            parameters=(
                ("lifetime_bars", str(lifetime)),
                ("neutral_rearm_bars", str(rearm)),
            ),
        )
        for lifetime in (8, 16, 32)
        for rearm in (1, 2, 3)
    )
    candidates.extend(
        Phase9BCandidate(
            candidate_id=f"H2-N{window:03d}-K{phase9b_h2_threshold_code(threshold):03d}",
            family=Phase9BFamily.H2,
            parameters=(
                ("entry_threshold", threshold),
                ("window", str(window)),
            ),
        )
        for window in (20, 40, 80)
        for threshold in ("1.0", "1.5", "2.0")
    )
    return tuple(candidates)


def immediate_neighbor_ids(
    candidate: Phase9BCandidate,
    registry: tuple[Phase9BCandidate, ...],
) -> tuple[str, ...]:
    """Return exact Manhattan-adjacent candidates in registry order."""
    expected = _exact_registry()
    if registry != expected:
        raise ValueError("neighbors require the exact ordered registry")
    if candidate not in registry:
        raise ValueError("candidate is not present in the exact ordered registry")
    if candidate.family is Phase9BFamily.B0:
        return ()

    values = dict(candidate.parameters)
    if candidate.family is Phase9BFamily.H1:
        coordinates = (int(values["lifetime_bars"]), int(values["neutral_rearm_bars"]))

        def coordinates_for(item: Phase9BCandidate) -> tuple[int, int]:
            item_values = dict(item.parameters)
            return (int(item_values["lifetime_bars"]), int(item_values["neutral_rearm_bars"]))

        first_axis = (8, 16, 32)
        second_axis = (1, 2, 3)
    else:
        coordinates = (
            int(values["window"]),
            phase9b_h2_threshold_code(values["entry_threshold"]),
        )

        def coordinates_for(item: Phase9BCandidate) -> tuple[int, int]:
            item_values = dict(item.parameters)
            return (
                int(item_values["window"]),
                phase9b_h2_threshold_code(item_values["entry_threshold"]),
            )

        first_axis = (20, 40, 80)
        second_axis = (100, 150, 200)

    first_index = first_axis.index(coordinates[0])
    second_index = second_axis.index(coordinates[1])
    neighbor_coordinates: set[tuple[int, int]] = set()
    for delta in (-1, 1):
        adjacent_first = first_index + delta
        if 0 <= adjacent_first < len(first_axis):
            neighbor_coordinates.add((first_axis[adjacent_first], coordinates[1]))
        adjacent_second = second_index + delta
        if 0 <= adjacent_second < len(second_axis):
            neighbor_coordinates.add((coordinates[0], second_axis[adjacent_second]))
    return tuple(
        item.candidate_id
        for item in registry
        if item.family is candidate.family and coordinates_for(item) in neighbor_coordinates
    )
