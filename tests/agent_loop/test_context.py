from __future__ import annotations

import json
import os
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.agent_loop.factories import valid_manifest_dict
from tradebot.automation.context import (
    ContextLimitError,
    ContextPacket,
    ContextPacketError,
    StaleContextSourceError,
    build_context_packet,
    validate_context_packet,
)
from tradebot.automation.models import SliceManifest, canonical_json_bytes, sha256_hex


def _manifest(
    *,
    source: str = "PROJECT.md",
    headings: tuple[str, ...] = ("## Current phase",),
    source_limit: int = 16_384,
    packet_limit: int = 65_536,
) -> SliceManifest:
    payload = valid_manifest_dict()
    payload["context_sources"] = [
        {
            "path": source,
            "headings": list(headings),
            "max_bytes": source_limit,
        }
    ]
    payload["implementation_budget"]["max_context_bytes"] = packet_limit
    return SliceManifest.model_validate(payload)


def _output_root(repo: Path, manifest: SliceManifest) -> Path:
    return repo / ".agent-loop" / manifest.slice_id


def _require(condition: bool, message: str) -> None:
    if not condition:
        pytest.fail(message)


def _manifest_context_dir(repo: Path, manifest: SliceManifest) -> Path:
    manifest_sha256 = sha256_hex(canonical_json_bytes(manifest))
    return _output_root(repo, manifest) / "context" / manifest_sha256


def test_packet_markdown_contains_complete_canonical_worker_contract(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text(
        "## Current phase\ncontract test\n",
        encoding="utf-8",
    )
    manifest = _manifest()

    packet = build_context_packet(
        tmp_path,
        manifest,
        output_root=_output_root(tmp_path, manifest),
    )

    _require(packet.worker_contract == manifest, "packet omitted the exact worker contract")
    contract_json = canonical_json_bytes(manifest).decode("utf-8").rstrip()
    _require(contract_json in packet.markdown, "packet Markdown omitted canonical manifest JSON")
    for required in (
        manifest.objective,
        '"allowed_paths"',
        '"forbidden_paths"',
        '"gates"',
        '"implementation_budget"',
        '"remediation_budget"',
        '"human_only_actions"',
    ):
        _require(required in packet.markdown, f"worker contract omitted {required!r}")


def test_validation_rejects_coherently_hashed_contract_substitution(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text(
        "## Current phase\ncontract hash test\n",
        encoding="utf-8",
    )
    manifest = _manifest()
    packet = build_context_packet(
        tmp_path,
        manifest,
        output_root=_output_root(tmp_path, manifest),
    )
    changed_payload = manifest.model_dump(mode="python")
    changed_payload["objective"] = "Substituted worker authority."
    changed_contract = SliceManifest.model_validate(changed_payload)
    tampered = packet.model_copy(
        update={"worker_contract": changed_contract, "packet_sha256": "0" * 64}
    )
    tampered = tampered.model_copy(
        update={"packet_sha256": sha256_hex(canonical_json_bytes(tampered))}
    )

    with pytest.raises(ContextPacketError, match="contract hash"):
        validate_context_packet(tmp_path, tampered)


def test_changed_manifest_for_same_slice_gets_distinct_sealed_namespace(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text(
        "## Current phase\nrebind test\n",
        encoding="utf-8",
    )
    first_manifest = _manifest()
    changed_payload = first_manifest.model_dump(mode="python")
    changed_payload["baseline_commit"] = "a" * 40
    second_manifest = SliceManifest.model_validate(changed_payload)

    first = build_context_packet(
        tmp_path,
        first_manifest,
        output_root=_output_root(tmp_path, first_manifest),
    )
    second = build_context_packet(
        tmp_path,
        second_manifest,
        output_root=_output_root(tmp_path, second_manifest),
    )

    first_dir = _manifest_context_dir(tmp_path, first_manifest)
    second_dir = _manifest_context_dir(tmp_path, second_manifest)
    _require(first_dir != second_dir, "manifest rebind reused the old namespace")
    _require((first_dir / "context.json").is_file(), "first sealed packet disappeared")
    _require((second_dir / "context.json").is_file(), "rebound packet was not sealed")
    _require(first.packet_sha256 != second.packet_sha256, "rebind did not change packet digest")


@pytest.mark.skipif(os.name != "nt", reason="Windows reparse-point metadata is platform-specific")
@pytest.mark.parametrize("component_index", range(4))
def test_output_namespace_rejects_windows_reparse_component(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    component_index: int,
) -> None:
    (tmp_path / "PROJECT.md").write_text(
        "## Current phase\nreparse test\n",
        encoding="utf-8",
    )
    manifest = _manifest()
    manifest_hash = sha256_hex(canonical_json_bytes(manifest))
    components = (
        tmp_path / ".agent-loop",
        tmp_path / ".agent-loop" / manifest.slice_id,
        tmp_path / ".agent-loop" / manifest.slice_id / "context",
        tmp_path / ".agent-loop" / manifest.slice_id / "context" / manifest_hash,
    )
    components[-1].mkdir(parents=True)
    reparse_component = components[component_index]
    original_lstat = os.lstat

    def reparse_lstat(path, *args, **kwargs):
        result = original_lstat(path, *args, **kwargs)
        if Path(path) != reparse_component:
            return result
        return SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x400)

    monkeypatch.setattr(os, "lstat", reparse_lstat)

    with pytest.raises(ContextPacketError, match="reparse"):
        build_context_packet(
            tmp_path,
            manifest,
            output_root=_output_root(tmp_path, manifest),
        )


def test_exact_heading_extraction_stops_at_peer_heading(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_bytes(
        b"# Project\r\n"
        b"old history\r\n"
        b"## Current phase\r\n"
        b"keep this\r\n"
        b"### Nested detail\r\n"
        b"keep nested\r\n"
        b"## Historical log\r\n"
        b"exclude this\r\n",
    )

    manifest = _manifest()
    packet = build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))

    assert packet.excerpts[0].content == (
        "## Current phase\nkeep this\n### Nested detail\nkeep nested\n"
    )
    assert "old history" not in packet.markdown
    assert "exclude this" not in packet.markdown


def test_multiple_headings_preserve_declared_order(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text(
        "## Alpha\nfirst\n## Beta\nsecond\n## Gamma\nthird\n",
        encoding="utf-8",
    )

    manifest = _manifest(headings=("## Beta", "## Alpha"))
    packet = build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))

    assert [excerpt.heading for excerpt in packet.excerpts] == ["## Beta", "## Alpha"]
    assert packet.markdown.index("## Beta") < packet.markdown.index("## Alpha")


def test_missing_exact_heading_fails_closed(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text("## Current Phase\ntext\n", encoding="utf-8")

    with pytest.raises(ContextPacketError, match="heading"):
        manifest = _manifest()
        build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))


def test_source_drift_invalidates_existing_packet(tmp_path: Path) -> None:
    source = tmp_path / "PROJECT.md"
    source.write_text("## Current phase\nversion one\n", encoding="utf-8")
    manifest = _manifest()
    packet = build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))
    source.write_text("## Current phase\nversion two\n", encoding="utf-8")

    with pytest.raises(StaleContextSourceError, match="PROJECT.md"):
        validate_context_packet(tmp_path, packet)


def test_outputs_are_canonical_and_replay_identical(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text(
        "## Current phase\nsame every time\n",
        encoding="utf-8",
    )
    manifest = _manifest()
    output_root = _output_root(tmp_path, manifest)
    context_dir = _manifest_context_dir(tmp_path, manifest)

    first = build_context_packet(tmp_path, manifest, output_root=output_root)
    json_before = (context_dir / "context.json").read_bytes()
    markdown_before = (context_dir / "context.md").read_bytes()
    second = build_context_packet(tmp_path, manifest, output_root=output_root)

    assert first == second
    assert (context_dir / "context.json").read_bytes() == json_before
    assert (context_dir / "context.md").read_bytes() == markdown_before
    assert json_before.endswith(b"\n")
    assert json.loads(json_before)["packet_sha256"] == first.packet_sha256
    assert first.byte_count == len(markdown_before)
    assert first.estimated_tokens == (first.byte_count + 3) // 4


def test_refuses_to_overwrite_different_output(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text("## Current phase\ntext\n", encoding="utf-8")
    manifest = _manifest()
    output_root = _output_root(tmp_path, manifest)
    build_context_packet(tmp_path, manifest, output_root=output_root)
    (_manifest_context_dir(tmp_path, manifest) / "context.md").write_text(
        "tampered\n", encoding="utf-8"
    )

    with pytest.raises(ContextPacketError, match="overwrite"):
        build_context_packet(tmp_path, manifest, output_root=output_root)


@pytest.mark.parametrize(
    ("source_limit", "packet_limit"),
    [(8, 65_536), (100_000, 65_536), (100_000, 32)],
)
def test_source_and_packet_size_limits_fail_closed(
    tmp_path: Path,
    source_limit: int,
    packet_limit: int,
) -> None:
    (tmp_path / "PROJECT.md").write_text(
        "## Current phase\n" + ("x" * 70_000) + "\n",
        encoding="utf-8",
    )

    with pytest.raises(ContextLimitError):
        manifest = _manifest(source_limit=source_limit, packet_limit=packet_limit)
        build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))


def test_symlink_source_is_rejected(tmp_path: Path) -> None:
    target = tmp_path / "actual.md"
    target.write_text("## Current phase\ntext\n", encoding="utf-8")
    link = tmp_path / "PROJECT.md"
    try:
        link.symlink_to(target)
    except OSError:
        pytest.skip("symlink creation is unavailable")

    with pytest.raises(ContextPacketError, match="symlink"):
        manifest = _manifest()
        build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))


@pytest.mark.skipif(os.name != "nt", reason="Windows reparse-point metadata is platform-specific")
def test_declared_source_rejects_internal_windows_reparse_component(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_dir = tmp_path / "declared"
    source_dir.mkdir()
    (source_dir / "PROJECT.md").write_text(
        "## Current phase\nredirected in-repo bytes\n",
        encoding="utf-8",
    )
    manifest = _manifest(source="declared/PROJECT.md")
    original_lstat = os.lstat

    def reparse_lstat(path, *args, **kwargs):
        result = original_lstat(path, *args, **kwargs)
        if Path(path) != source_dir:
            return result
        return SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x400)

    monkeypatch.setattr(os, "lstat", reparse_lstat)

    with pytest.raises(ContextPacketError, match="source.*reparse"):
        build_context_packet(
            tmp_path,
            manifest,
            output_root=_output_root(tmp_path, manifest),
        )


def test_duplicate_exact_heading_fails_closed(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text(
        "## Current phase\nnew\n## Current phase\nhistorical\n",
        encoding="utf-8",
    )
    manifest = _manifest()

    with pytest.raises(ContextPacketError, match="exactly once"):
        build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))


def test_fenced_headings_are_ignored_as_targets_and_boundaries(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text(
        "```markdown\n"
        "## Current phase\n"
        "fake target\n"
        "```\n"
        "## Current phase\n"
        "keep\n"
        "~~~markdown\n"
        "## Fake boundary\n"
        "~~~\n"
        "keep after fence\n"
        "## History\n"
        "exclude\n",
        encoding="utf-8",
    )
    manifest = _manifest()

    packet = build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))

    assert "keep after fence" in packet.excerpts[0].content
    assert "exclude" not in packet.excerpts[0].content


def test_output_root_must_be_canonical_run_directory(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text("## Current phase\ntext\n", encoding="utf-8")

    with pytest.raises(ContextPacketError, match="output root"):
        build_context_packet(tmp_path, _manifest(), output_root=tmp_path / "elsewhere")


def test_output_parent_symlink_is_rejected(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text("## Current phase\ntext\n", encoding="utf-8")
    redirect = tmp_path / "redirect"
    redirect.mkdir()
    try:
        (tmp_path / ".agent-loop").symlink_to(redirect, target_is_directory=True)
    except OSError:
        pytest.skip("symlink creation is unavailable")
    manifest = _manifest()

    with pytest.raises(ContextPacketError, match="symlink"):
        build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))


def test_existing_output_file_symlink_is_rejected(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text("## Current phase\ntext\n", encoding="utf-8")
    manifest = _manifest()
    output_root = _output_root(tmp_path, manifest)
    packet = build_context_packet(tmp_path, manifest, output_root=output_root)
    context_json = _manifest_context_dir(tmp_path, manifest) / "context.json"
    backup = tmp_path / "matching.json"
    backup.write_bytes(canonical_json_bytes(packet))
    context_json.unlink()
    try:
        context_json.symlink_to(backup)
    except OSError:
        pytest.skip("symlink creation is unavailable")

    with pytest.raises(ContextPacketError, match="symlink"):
        build_context_packet(tmp_path, manifest, output_root=output_root)


def test_conflicting_json_does_not_partially_create_markdown(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text("## Current phase\ntext\n", encoding="utf-8")
    manifest = _manifest()
    context_dir = _manifest_context_dir(tmp_path, manifest)
    context_dir.mkdir(parents=True)
    (context_dir / "context.json").write_text("{}\n", encoding="utf-8")

    with pytest.raises(ContextPacketError, match="overwrite"):
        build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))

    assert not (context_dir / "context.md").exists()


def test_validate_rejects_coherently_hashed_oversized_packet(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text("## Current phase\ntext\n", encoding="utf-8")
    manifest = _manifest()
    packet = build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))
    oversized_markdown = "x" * 65_537
    oversized = packet.model_copy(
        update={
            "markdown": oversized_markdown,
            "byte_count": len(oversized_markdown.encode("utf-8")),
            "estimated_tokens": (len(oversized_markdown.encode("utf-8")) + 3) // 4,
            "packet_sha256": "0" * 64,
        }
    )
    digest_payload: ContextPacket = oversized.model_copy(update={"packet_sha256": "0" * 64})
    oversized = oversized.model_copy(
        update={"packet_sha256": sha256_hex(canonical_json_bytes(digest_payload))}
    )

    with pytest.raises(ContextLimitError):
        validate_context_packet(tmp_path, oversized)


def test_atomic_write_retries_transient_windows_file_lock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / "PROJECT.md").write_text("## Current phase\ntext\n", encoding="utf-8")
    manifest = _manifest()
    real_replace = os.replace
    attempts = 0

    def flaky_replace(source: Path, destination: Path) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise PermissionError(32, "injected transient lock")
        real_replace(source, destination)

    monkeypatch.setattr("tradebot.automation.context.os.replace", flaky_replace)

    build_context_packet(tmp_path, manifest, output_root=_output_root(tmp_path, manifest))

    assert attempts >= 2
