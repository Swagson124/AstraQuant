"""Deterministic, hash-bound context packets for bounded model calls."""

from __future__ import annotations

import os
import re
import tempfile
import time
from pathlib import Path

from pydantic import Field, ValidationError

from tradebot.automation.models import (
    SliceManifest,
    StrictModel,
    canonical_json_bytes,
    sha256_hex,
)

ABSOLUTE_PACKET_LIMIT_BYTES = 65_536
_HEADING = re.compile(r"^(#{1,6})\s+\S.*$")
_FENCE_OPEN = re.compile(r"^[ \t]{0,3}(`{3,}|~{3,}).*$")


class ContextPacketError(Exception):
    """Base error for context extraction, validation, or persistence."""


class StaleContextSourceError(ContextPacketError):
    """Raised when a packet's authoritative source content has changed."""


class ContextLimitError(ContextPacketError):
    """Raised when an excerpt or complete packet exceeds its byte ceiling."""


class ContextExcerpt(StrictModel):
    """One exact Markdown section and the hash of its complete source file."""

    source_path: str
    heading: str
    source_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    byte_count: int = Field(ge=1)
    content: str = Field(min_length=1)


class ContextPacket(StrictModel):
    """Canonical compact context supplied to a bounded model call."""

    schema_version: int = Field(default=2, ge=2, le=2)
    slice_id: str
    manifest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    worker_contract: SliceManifest
    excerpts: tuple[ContextExcerpt, ...] = Field(min_length=1)
    markdown: str = Field(min_length=1)
    byte_count: int = Field(ge=1)
    estimated_tokens: int = Field(ge=1)
    packet_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


def _safe_source(repo: Path, relative_path: str) -> Path:
    repo_root = repo.resolve(strict=True)
    candidate = repo_root
    for part in Path(relative_path).parts:
        candidate = candidate / part
        if candidate.is_symlink():
            raise ContextPacketError(f"context source is a symlink: {relative_path}")
        if _is_reparse_point(candidate):
            raise ContextPacketError(
                f"context source path contains a reparse point: {relative_path}"
            )
    try:
        resolved = candidate.resolve(strict=True)
    except OSError as exc:
        raise ContextPacketError(f"context source is unavailable: {relative_path}") from exc
    if not resolved.is_relative_to(repo_root):
        raise ContextPacketError(f"context source escapes repository: {relative_path}")
    if not resolved.is_file():
        raise ContextPacketError(f"context source is not a file: {relative_path}")
    return resolved


def _read_source(repo: Path, relative_path: str) -> tuple[str, str]:
    source = _safe_source(repo, relative_path)
    try:
        raw = source.read_bytes()
        text = raw.decode("utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ContextPacketError(f"context source must be readable UTF-8: {relative_path}") from exc
    return text.replace("\r\n", "\n").replace("\r", "\n"), sha256_hex(raw)


def _markdown_headings(lines: list[str]) -> list[tuple[int, str, int]]:
    headings: list[tuple[int, str, int]] = []
    fence: tuple[str, int] | None = None
    for index, line in enumerate(lines):
        raw = line.removesuffix("\n")
        if fence is not None:
            marker, minimum_length = fence
            if re.fullmatch(
                rf"[ \t]{{0,3}}{re.escape(marker)}{{{minimum_length},}}[ \t]*",
                raw,
            ):
                fence = None
            continue
        fence_match = _FENCE_OPEN.match(raw)
        if fence_match is not None:
            token = fence_match.group(1)
            fence = (token[0], len(token))
            continue
        heading_match = _HEADING.match(raw)
        if heading_match is not None:
            headings.append((index, raw, len(heading_match.group(1))))
    return headings


def _extract_heading(text: str, heading: str, source_path: str) -> str:
    heading_match = _HEADING.match(heading)
    if heading_match is None:
        raise ContextPacketError(f"invalid exact Markdown heading {heading!r}")
    target_level = len(heading_match.group(1))
    lines = text.splitlines(keepends=True)
    parsed_headings = _markdown_headings(lines)
    matches = [index for index, value, _ in parsed_headings if value == heading]
    if len(matches) != 1:
        raise ContextPacketError(
            f"heading {heading!r} must occur exactly once outside fences in {source_path}"
        )
    start = matches[0]

    end = len(lines)
    for index, _, level in parsed_headings:
        if index > start and level <= target_level:
            end = index
            break
    excerpt = "".join(lines[start:end])
    if not excerpt.endswith("\n"):
        excerpt += "\n"
    return excerpt


def _render_markdown(
    *,
    slice_id: str,
    manifest_sha256: str,
    worker_contract: SliceManifest,
    excerpts: tuple[ContextExcerpt, ...],
) -> str:
    contract_json = canonical_json_bytes(worker_contract).decode("utf-8").rstrip("\n")
    parts = [
        "# Autonomous slice context\n",
        f"Slice: {slice_id}\n",
        f"Manifest SHA-256: {manifest_sha256}\n",
        "\n## Authoritative worker contract\n\n",
        "The following canonical manifest is the complete worker authority boundary.\n\n",
        "```json\n",
        contract_json,
        "\n```\n",
    ]
    for excerpt in excerpts:
        parts.extend(
            [
                "\n---\n\n",
                f"Source: {excerpt.source_path}\n",
                f"Heading: {excerpt.heading}\n",
                f"Source SHA-256: {excerpt.source_sha256}\n\n",
                excerpt.content,
            ]
        )
    return "".join(parts)


def _packet_digest(packet: ContextPacket) -> str:
    payload = packet.model_copy(update={"packet_sha256": "0" * 64})
    return sha256_hex(canonical_json_bytes(payload))


def _is_reparse_point(path: Path) -> bool:
    try:
        attributes = path.lstat().st_file_attributes
    except (AttributeError, OSError):
        return False
    return bool(attributes & 0x400)


def _reject_unsafe_output_component(path: Path) -> None:
    if path.is_symlink():
        raise ContextPacketError(f"context output path contains a symlink: {path}")
    if _is_reparse_point(path):
        raise ContextPacketError(f"context output path contains a reparse point: {path}")


def _validate_output_root(
    repo: Path,
    *,
    slice_id: str,
    manifest_sha256: str,
    output_root: Path,
) -> Path:
    repo_root = repo.resolve(strict=True)
    expected = repo_root / ".agent-loop" / slice_id
    supplied = Path(os.path.abspath(output_root))
    if os.path.normcase(str(supplied)) != os.path.normcase(str(expected)):
        raise ContextPacketError(
            f"context output root must be .agent-loop/{slice_id} inside the repository"
        )
    current = repo_root
    for part in (".agent-loop", slice_id, "context", manifest_sha256):
        current /= part
        _reject_unsafe_output_component(current)
    if expected.exists() and expected.resolve(strict=True) != expected:
        raise ContextPacketError("context output root resolves outside its canonical path")
    return expected / "context" / manifest_sha256


def _preflight_output(path: Path, content: bytes) -> None:
    _reject_unsafe_output_component(path)
    if path.exists():
        if not path.is_file() or path.read_bytes() != content:
            raise ContextPacketError(f"refusing to overwrite different context output: {path}")


def _write_once(path: Path, content: bytes) -> None:
    _preflight_output(path, content)
    if path.exists():
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        for attempt in range(5):
            try:
                os.replace(temporary, path)
                break
            except PermissionError:
                if path.exists():
                    _preflight_output(path, content)
                    return
                if attempt == 4:
                    raise
                time.sleep(0.01 * (attempt + 1))
    finally:
        temporary.unlink(missing_ok=True)


def build_context_packet(
    repo: Path,
    manifest: SliceManifest,
    *,
    output_root: Path,
) -> ContextPacket:
    """Extract, validate, and persist one immutable compact context packet."""
    manifest_sha256 = sha256_hex(canonical_json_bytes(manifest))
    context_dir = _validate_output_root(
        repo,
        slice_id=manifest.slice_id,
        manifest_sha256=manifest_sha256,
        output_root=output_root,
    )
    excerpts: list[ContextExcerpt] = []
    for source in manifest.context_sources:
        text, source_sha256 = _read_source(repo, source.path)
        source_bytes = 0
        for heading in source.headings:
            content = _extract_heading(text, heading, source.path)
            byte_count = len(content.encode("utf-8"))
            source_bytes += byte_count
            if source_bytes > source.max_bytes:
                raise ContextLimitError(
                    f"context excerpts from {source.path} exceed {source.max_bytes} bytes"
                )
            excerpts.append(
                ContextExcerpt(
                    source_path=source.path,
                    heading=heading,
                    source_sha256=source_sha256,
                    byte_count=byte_count,
                    content=content,
                )
            )
    if not excerpts:
        raise ContextPacketError("context manifest produced no excerpts")

    frozen_excerpts = tuple(excerpts)
    markdown = _render_markdown(
        slice_id=manifest.slice_id,
        manifest_sha256=manifest_sha256,
        worker_contract=manifest,
        excerpts=frozen_excerpts,
    )
    byte_count = len(markdown.encode("utf-8"))
    limit = min(
        ABSOLUTE_PACKET_LIMIT_BYTES,
        manifest.implementation_budget.max_context_bytes,
    )
    if byte_count > limit:
        raise ContextLimitError(f"context packet is {byte_count} bytes; limit is {limit}")

    packet = ContextPacket(
        slice_id=manifest.slice_id,
        manifest_sha256=manifest_sha256,
        worker_contract=manifest,
        excerpts=frozen_excerpts,
        markdown=markdown,
        byte_count=byte_count,
        estimated_tokens=(byte_count + 3) // 4,
        packet_sha256="0" * 64,
    )
    packet = packet.model_copy(update={"packet_sha256": _packet_digest(packet)})
    validate_context_packet(repo, packet)

    markdown_path = context_dir / "context.md"
    json_path = context_dir / "context.json"
    markdown_bytes = markdown.encode("utf-8")
    json_bytes = canonical_json_bytes(packet)
    _preflight_output(markdown_path, markdown_bytes)
    _preflight_output(json_path, json_bytes)
    _write_once(markdown_path, markdown_bytes)
    _write_once(json_path, json_bytes)
    return packet


def validate_context_packet(repo: Path, packet: ContextPacket) -> None:
    """Fail closed unless packet structure and every authoritative source are current."""
    if _packet_digest(packet) != packet.packet_sha256:
        raise ContextPacketError("context packet hash is invalid")
    try:
        worker_contract = SliceManifest.model_validate(
            packet.worker_contract.model_dump(mode="python")
        )
    except (ValidationError, ValueError) as exc:
        raise ContextPacketError("context worker contract is invalid") from exc
    if worker_contract != packet.worker_contract:
        raise ContextPacketError("context worker contract is not canonical")
    manifest_sha256 = sha256_hex(canonical_json_bytes(worker_contract))
    if manifest_sha256 != packet.manifest_sha256:
        raise ContextPacketError("context worker contract hash is invalid")
    if worker_contract.slice_id != packet.slice_id:
        raise ContextPacketError("context worker contract targets a different slice")
    markdown_bytes = packet.markdown.encode("utf-8")
    packet_limit = min(
        ABSOLUTE_PACKET_LIMIT_BYTES,
        worker_contract.implementation_budget.max_context_bytes,
    )
    if len(markdown_bytes) > packet_limit:
        raise ContextLimitError(
            f"context packet is {len(markdown_bytes)} bytes; limit is {packet_limit}"
        )
    if len(markdown_bytes) != packet.byte_count:
        raise ContextPacketError("context packet byte count is invalid")
    if (packet.byte_count + 3) // 4 != packet.estimated_tokens:
        raise ContextPacketError("context packet token estimate is invalid")

    current_hashes: dict[str, str] = {}
    for excerpt in packet.excerpts:
        if excerpt.byte_count != len(excerpt.content.encode("utf-8")):
            raise ContextPacketError("context excerpt byte count is invalid")
        if excerpt.source_path not in current_hashes:
            _, current_hashes[excerpt.source_path] = _read_source(repo, excerpt.source_path)
        if current_hashes[excerpt.source_path] != excerpt.source_sha256:
            raise StaleContextSourceError(
                f"context source changed after packet creation: {excerpt.source_path}"
            )
    rendered = _render_markdown(
        slice_id=packet.slice_id,
        manifest_sha256=packet.manifest_sha256,
        worker_contract=worker_contract,
        excerpts=packet.excerpts,
    )
    if rendered != packet.markdown:
        raise ContextPacketError("context packet Markdown does not match its excerpts")
