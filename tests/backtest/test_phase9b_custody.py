"""Physical isolation and binding checks, using temporary synthetic files."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from tests.backtest.test_phase9b_authority import Fixture
from tradebot.backtest.phase9b_authority import Phase9BDataError
from tradebot.backtest.phase9b_custody import (
    PathOperations,
    preflight_phase9b_dataset,
    validate_manifest_metadata_and_paths,
)
from tradebot.backtest.phase9b_dataset import open_and_validate_phase9b_bars


@pytest.mark.parametrize(
    "path",
    (
        "relative/file",
        "https://example.invalid/data",
        "//server/share/a",
        "\\\\server\\share\\a",
        "C:/safe/../data/file",
        "C:/safe/data./file",
        "C:/safe/data /file",
        "C:/safe/x:stream",
        "C:/safe/.env",
        "C:/safe/holdout/a",
        "C:/safe/reserved/a",
        "C:/safe/CON/a",
        "C:/safe/aux.txt",
        "C:/safe/trailing./file",
        "C:/safe/credentials/a",
    ),
)
def test_unsafe_paths_rejected_before_stat(path):
    def denied(*args, **kwargs):
        pytest.fail("unsafe lexical path reached filesystem")

    with patch.object(Path, "lstat", denied):
        with pytest.raises(Phase9BDataError, match="BLOCKED_DATA_ISOLATION"):
            PathOperations.system().require_local_plain_file(path)


@pytest.mark.parametrize("field", ("input_root", "output_root", "manifest_path"))
def test_actual_requested_path_must_match_authority_before_stat(tmp_path, field):
    fixture = Fixture(tmp_path)
    cap, ctx, _ = fixture.prepare()
    args = dict(
        authority=cap,
        authority_context=ctx,
        manifest_path=fixture.manifest_path,
        input_root=fixture.input,
        output_root=fixture.output,
        policy=fixture.policy,
        read_manifest_bytes=lambda p: pytest.fail("opened mismatched path"),
    )
    args[field] = tmp_path / "other"
    with patch.object(Path, "lstat", side_effect=AssertionError("stat before binding")):
        with pytest.raises(Phase9BDataError, match="BLOCKED_DATA_ISOLATION"):
            preflight_phase9b_dataset(**args)


def test_preflight_opens_only_named_manifest(tmp_path):
    fixture = Fixture(tmp_path)
    manifest = fixture.seal()
    fixture.prepare_manifest(manifest)
    assert fixture.reads == []


def test_output_must_be_absent_and_disjoint(tmp_path):
    ops = PathOperations.system()
    with pytest.raises(Phase9BDataError, match="BLOCKED_DATA_ISOLATION"):
        ops.require_absent_local_output(tmp_path / "out", disjoint_from=tmp_path)
    other = tmp_path / "existing"
    other.mkdir()
    with pytest.raises(Phase9BDataError, match="BLOCKED_DATA_ISOLATION"):
        ops.require_absent_local_output(other, disjoint_from=tmp_path / "input")


@pytest.mark.parametrize("kind", ("symlink", "reparse"))
def test_each_existing_component_rejects_link_or_reparse_without_following(tmp_path, kind):
    target = tmp_path / "parent" / "file"
    original = Path.lstat
    calls = []

    def lstat(path, *args, **kwargs):
        calls.append(path)
        if path == tmp_path / "parent":
            return SimpleNamespace(
                st_mode=0o120777 if kind == "symlink" else 0o40755,
                st_file_attributes=1024 if kind == "reparse" else 0,
            )
        if path == target:
            pytest.fail("followed unsafe parent")
        return original(path, *args, **kwargs)

    with patch.object(Path, "lstat", lstat):
        with pytest.raises(Phase9BDataError, match="BLOCKED_DATA_ISOLATION"):
            PathOperations.system().require_local_plain_file(target)
    assert target not in calls


@pytest.mark.parametrize(
    "child",
    (
        "../spy.jsonl",
        "/spy.jsonl",
        "C:/spy.jsonl",
        "x./spy.jsonl",
        "x /spy.jsonl",
        "x\\spy.jsonl",
        ".env",
        "holdout/spy.jsonl",
    ),
)
def test_children_are_canonical_and_allowlisted(tmp_path, child):
    with patch.object(Path, "lstat", side_effect=AssertionError("stat before child check")):
        with pytest.raises(Phase9BDataError, match="BLOCKED_DATA_ISOLATION"):
            PathOperations.system().require_allowlisted_child(
                tmp_path, child, allowed_relative_paths=("spy.jsonl",)
            )


@pytest.mark.parametrize("mutation", ("path", "nested_path", "policy", "manifest", "extra"))
def test_loader_revalidates_unsafe_dataset_and_policy_before_open(tmp_path, mutation):
    fixture = Fixture(tmp_path)
    cap, ctx, dataset = fixture.prepare()
    policy = fixture.policy
    if mutation == "path":
        dataset = dataset.model_copy(update={"input_root": tmp_path / "elsewhere"})
    elif mutation == "nested_path":
        file = dataset.files[0].model_copy(update={"path": tmp_path / "elsewhere.jsonl"})
        dataset = dataset.model_copy(update={"files": (file,)})
    elif mutation == "policy":
        dev = policy.development.model_copy(update={"end": policy.reserved_from})
        policy = policy.model_copy(update={"development": dev})
    elif mutation == "manifest":
        item = dataset.manifest.files[0].model_copy(update={"relative_path": "../elsewhere"})
        manifest = dataset.manifest.model_copy(update={"files": (item,)})
        dataset = dataset.model_copy(update={"manifest": manifest})
    else:
        dataset = dataset.model_copy(update={"unvalidated_extra": "bad"})
    with pytest.raises(Phase9BDataError):
        open_and_validate_phase9b_bars(
            authority=cap,
            authority_context=ctx,
            dataset=dataset,
            policy=policy,
            calendar=fixture.calendar,
            read_data_bytes=lambda p: pytest.fail("opened unsafe instance"),
        )


@pytest.mark.parametrize("mutation", ("count_bool", "coverage_bool", "nested_extra", "nested_type"))
def test_nested_unsafe_instances_cannot_be_laundered_by_serializers(tmp_path, mutation):
    fixture = Fixture(tmp_path)
    cap, ctx, dataset = fixture.prepare()
    manifest = dataset.manifest
    if mutation == "count_bool":
        file = manifest.files[0].model_copy(update={"partial_row_count": False})
        manifest = manifest.model_copy(update={"files": (file,)})
    elif mutation == "coverage_bool":
        coverage = dict(manifest.coverage) | {"unexpected_missing_count": False}
        manifest = manifest.model_copy(update={"coverage": coverage})
    elif mutation == "nested_extra":
        file = manifest.files[0].model_copy(update={"undeclared": "hidden"})
        manifest = manifest.model_copy(update={"files": (file,)})
    else:
        file = manifest.files[0].model_copy(
            update={"byte_length": str(manifest.files[0].byte_length)}
        )
        manifest = manifest.model_copy(update={"files": (file,)})
    dataset = dataset.model_copy(update={"manifest": manifest})
    with pytest.raises(Phase9BDataError):
        open_and_validate_phase9b_bars(
            authority=cap,
            authority_context=ctx,
            dataset=dataset,
            policy=fixture.policy,
            calendar=fixture.calendar,
            read_data_bytes=lambda p: pytest.fail("unsafe instance opened bytes"),
        )


@pytest.mark.parametrize("change", ("digest", "paths", "bounds", "custody", "lineage"))
def test_manifest_metadata_direct_boundary_checks_bindings_before_stat(tmp_path, change):
    fixture = Fixture(tmp_path)
    cap, ctx, dataset = fixture.prepare()
    manifest = dataset.manifest
    if change == "digest":
        item = manifest.files[0].model_copy(update={"content_sha256": "f" * 64})
        manifest = manifest.model_copy(update={"files": (item,)})
    elif change == "paths":
        item = manifest.files[0].model_copy(update={"relative_path": "../elsewhere.jsonl"})
        manifest = manifest.model_copy(
            update={"files": (item,), "allowed_relative_paths": ("../elsewhere.jsonl",)}
        )
    elif change == "bounds":
        manifest = manifest.model_copy(update={"end": fixture.policy.reserved_from})
    elif change == "custody":
        manifest = manifest.model_copy(update={"custody_authority_sha256": "f" * 64})
    else:
        manifest = manifest.model_copy(
            update={"adjustment_lineage": dict(manifest.adjustment_lineage) | {"status": "unknown"}}
        )
    with patch.object(Path, "lstat", side_effect=AssertionError("stat before metadata binding")):
        with pytest.raises(Phase9BDataError):
            validate_manifest_metadata_and_paths(
                authority=cap,
                authority_context=ctx,
                manifest=manifest,
                input_root=fixture.input,
                policy=fixture.policy,
                path_ops=PathOperations.system(),
            )


def test_reparse_introduced_after_preflight_rejected_before_raw_read(tmp_path):
    fixture = Fixture(tmp_path)
    cap, ctx, dataset = fixture.prepare()
    original = Path.lstat

    def changed(path, *args, **kwargs):
        if path == fixture.input:
            return SimpleNamespace(st_mode=0o40755, st_file_attributes=1024)
        return original(path, *args, **kwargs)

    with patch.object(Path, "lstat", changed):
        with pytest.raises(Phase9BDataError, match="BLOCKED_DATA_ISOLATION"):
            open_and_validate_phase9b_bars(
                authority=cap,
                authority_context=ctx,
                dataset=dataset,
                policy=fixture.policy,
                calendar=fixture.calendar,
                read_data_bytes=lambda p: pytest.fail("followed swapped input"),
            )


@pytest.mark.parametrize("mutation", ("reordered", "substituted", "duplicate"))
def test_manifest_allowlist_mismatch_fails_before_policy_or_manifest_hash_and_path_io(
    tmp_path, mutation
):
    fixture = Fixture(tmp_path)
    manifest = fixture.seal()
    original = manifest.files[0]
    second = original.model_copy(update={"relative_path": "second.jsonl"})
    valid = manifest.model_copy(
        update={
            "files": (original, second),
            "allowed_relative_paths": (original.relative_path, "second.jsonl"),
        }
    )
    capability, context = fixture.authority(valid)
    if mutation == "reordered":
        malformed = valid.model_copy(
            update={"allowed_relative_paths": tuple(reversed(valid.allowed_relative_paths))}
        )
    elif mutation == "substituted":
        malformed = valid.model_copy(
            update={"allowed_relative_paths": ("other.jsonl", "second.jsonl")}
        )
    else:
        malformed = valid.model_copy(
            update={
                "files": (original, original),
                "allowed_relative_paths": (original.relative_path, original.relative_path),
            }
        )
    calls = []

    def forbidden(name):
        def record(*args, **kwargs):
            calls.append(name)
            pytest.fail(f"{name} occurred before exact allowlist validation")

        return record

    with (
        patch.object(Path, "lstat", forbidden("stat")),
        patch("tradebot.backtest.phase9b_custody._checked_policy", forbidden("policy hash/parse")),
        patch(
            "tradebot.backtest.phase9b_custody._checked_manifest",
            forbidden("manifest hash/parse"),
        ),
    ):
        with pytest.raises(Phase9BDataError):
            validate_manifest_metadata_and_paths(
                authority=capability,
                authority_context=context,
                manifest=malformed,
                input_root=fixture.input,
                policy=fixture.policy,
                path_ops=PathOperations.system(),
            )
    assert calls == []
