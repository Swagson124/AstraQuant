from __future__ import annotations

import json
import os
from pathlib import Path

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

    first = build_context_packet(tmp_path, manifest, output_root=output_root)
    json_before = (output_root / "context" / "context.json").read_bytes()
    markdown_before = (output_root / "context" / "context.md").read_bytes()
    second = build_context_packet(tmp_path, manifest, output_root=output_root)

    assert first == second
    assert (output_root / "context" / "context.json").read_bytes() == json_before
    assert (output_root / "context" / "context.md").read_bytes() == markdown_before
    assert json_before.endswith(b"\n")
    assert json.loads(json_before)["packet_sha256"] == first.packet_sha256
    assert first.byte_count == len(markdown_before)
    assert first.estimated_tokens == (first.byte_count + 3) // 4


def test_refuses_to_overwrite_different_output(tmp_path: Path) -> None:
    (tmp_path / "PROJECT.md").write_text("## Current phase\ntext\n", encoding="utf-8")
    manifest = _manifest()
    output_root = _output_root(tmp_path, manifest)
    build_context_packet(tmp_path, manifest, output_root=output_root)
    (output_root / "context" / "context.md").write_text("tampered\n", encoding="utf-8")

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
    context_json = output_root / "context" / "context.json"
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
    context_dir = _output_root(tmp_path, manifest) / "context"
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
