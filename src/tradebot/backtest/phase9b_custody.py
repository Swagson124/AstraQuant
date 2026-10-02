"""Authority-first, literal-path custody without raw market-data reads."""

from __future__ import annotations

import hashlib
import re
import stat
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from tradebot.automation.models import canonical_json_bytes
from tradebot.backtest.phase9b_authority import (
    Phase9BAuthorityContext,
    Phase9BCustodyPreparationPayload,
    Phase9BDataError,
    Phase9BDevelopmentDataAuthority,
    Phase9BDevelopmentDataCapability,
    Phase9BDevelopmentExecutionPayload,
    _absolute_path,
    _FrozenModel,
    _overlap,
    _rebuild,
    _relative_path,
    _strict_json,
    require_development_data_authority,
)
from tradebot.backtest.phase9b_models import (
    Phase9BDatasetFile,
    Phase9BDatasetManifest,
    Phase9BOperation,
    Phase9BPolicy,
)


class PathOperations:
    """Inspect only named local path components with non-following lstat calls.

    No resolution, broad discovery, or normalization of unsafe aliases occurs.
    Filesystem/reader dependencies remain caller-controlled for synthetic tests.
    """

    @classmethod
    def system(cls) -> PathOperations:
        """Return the local non-discovering implementation without performing I/O."""
        return cls()

    def _path(self, value: Path | str) -> Path:
        try:
            _absolute_path(str(value))
            path = Path(value)
            if not path.is_absolute():
                raise ValueError("path is not absolute on this host")
            return path
        except (ValueError, TypeError) as exc:
            raise Phase9BDataError("BLOCKED_DATA_ISOLATION", str(exc)) from exc

    def _inspect(self, path: Path, *, kind: str) -> Path:
        components = (*reversed(path.parents), path)
        for component in components:
            try:
                info = component.lstat()
            except FileNotFoundError as exc:
                if kind == "absent":
                    return path
                raise Phase9BDataError(
                    "BLOCKED_DATA_ISOLATION", "declared path is missing"
                ) from exc
            except OSError as exc:
                raise Phase9BDataError(
                    "BLOCKED_DATA_ISOLATION", "cannot inspect declared path"
                ) from exc
            if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
                raise Phase9BDataError("BLOCKED_DATA_ISOLATION", "symlink or reparse point")
            if component != path:
                if not stat.S_ISDIR(info.st_mode):
                    raise Phase9BDataError("BLOCKED_DATA_ISOLATION", "parent is not a directory")
                continue
            if kind == "absent":
                raise Phase9BDataError("BLOCKED_DATA_ISOLATION", "output must be absent")
            if (
                kind == "file"
                and not stat.S_ISREG(info.st_mode)
                or kind == "directory"
                and not stat.S_ISDIR(info.st_mode)
            ):
                raise Phase9BDataError("BLOCKED_DATA_ISOLATION", "wrong declared path type")
            if kind == "file" and getattr(info, "st_nlink", 1) != 1:
                raise Phase9BDataError("BLOCKED_DATA_ISOLATION", "multiply-linked input file")
        return path

    def require_local_plain_file(self, path: Path | str) -> Path:
        """Require one canonical local regular file with no linked component."""
        return self._inspect(self._path(path), kind="file")

    def require_local_plain_directory(self, path: Path | str) -> Path:
        """Require one canonical local directory with no linked component."""
        return self._inspect(self._path(path), kind="directory")

    def require_absent_local_output(self, path: Path | str, *, disjoint_from: Path | str) -> Path:
        """Require a wholly disjoint output path absent beneath plain parents."""
        output, inputs = self._path(path), self._path(disjoint_from)
        if _overlap(output, inputs):
            raise Phase9BDataError("BLOCKED_DATA_ISOLATION", "input/output roots overlap")
        return self._inspect(output, kind="absent")

    def require_allowlisted_child(
        self, input_root: Path, relative_path: str, *, allowed_relative_paths: tuple[str, ...]
    ) -> Path:
        """Require an exact declared safe child, never a wildcard or inferred file."""
        try:
            _relative_path(relative_path)
            if relative_path not in allowed_relative_paths:
                raise ValueError("undeclared child")
            for child in allowed_relative_paths:
                _relative_path(child)
        except (ValueError, TypeError) as exc:
            raise Phase9BDataError("BLOCKED_DATA_ISOLATION", str(exc)) from exc
        root = self._path(input_root)
        return self.require_local_plain_file(root / relative_path)


class Phase9BPlannedDatasetFile(Phase9BDatasetFile):
    """One declared manifest file bound to its physical and repository paths."""

    path: Path
    source_repo_relative_path: str


class Phase9BValidatedDataset(_FrozenModel):
    """Metadata result; every consumer must authenticate and revalidate it again."""

    manifest: Phase9BDatasetManifest
    manifest_path: Path
    input_root: Path
    output_root: Path
    files: tuple[Phase9BPlannedDatasetFile, ...]
    authority_verified: Literal[True] = True


def _checked_policy(policy: Phase9BPolicy, context: Phase9BAuthorityContext) -> Phase9BPolicy:
    try:
        checked = _rebuild(policy, Phase9BPolicy)
        if hashlib.sha256(canonical_json_bytes(checked)).hexdigest() != context.policy_sha256:
            raise ValueError("policy does not match authority")
        return checked
    except (ValueError, TypeError, AttributeError) as exc:
        raise Phase9BDataError("INVALID_PROVENANCE", str(exc)) from exc


def _requested_paths(
    context: Phase9BAuthorityContext,
    *,
    input_root: Path,
    output_root: Path | None = None,
    manifest_path: Path | None = None,
) -> None:
    try:
        requested = ((input_root, context.input_root),)
        if output_root is not None:
            requested += ((output_root, context.output_root),)
        if manifest_path is not None:
            requested += (
                (
                    manifest_path,
                    str(Path(context.repository_root) / context.manifest_relative_path),
                ),
            )
        for actual, expected in requested:
            _absolute_path(str(actual))
            if str(actual) != expected:
                raise ValueError("actual requested path differs from authority")
    except (ValueError, TypeError) as exc:
        raise Phase9BDataError("BLOCKED_DATA_ISOLATION", str(exc)) from exc


def _utc_text(value: str) -> datetime:
    if type(value) is not str or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", value):
        raise ValueError("canonical UTC timestamp required")
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _metadata(
    lineage: Mapping[str, str],
    calendar: Mapping[str, str],
    provenance: Mapping[str, str],
    policy: Phase9BPolicy,
    last_timestamp: datetime,
) -> None:
    """Enforce complete, single-export, development-only attestations in memory."""
    lineage_keys = {
        "status",
        "provider",
        "export_identity",
        "convention",
        "as_of_utc",
        "source_max_timestamp",
        "future_dependent",
        "digest",
    }
    provenance_keys = {
        "provider",
        "export_identity",
        "acquisition",
        "timestamp_convention",
        "custody_attestation",
        "adjustment_digest",
        "transform_policy",
        "calendar_name",
        "calendar_version",
    }
    try:
        for mapping, fields in (
            (lineage, lineage_keys),
            (calendar, {"name", "version", "schedule_sha256"}),
            (provenance, provenance_keys),
        ):
            if set(mapping) != fields or any(
                type(value) is not str or not value.strip() or value != value.strip()
                for value in mapping.values()
            ):
                raise ValueError("complete canonical provenance is required")
        if lineage["status"] != "known_nonconflicting" or lineage["future_dependent"] != "false":
            raise ValueError("unknown, conflicting, or future-dependent adjustment lineage")
        if lineage["convention"].casefold() in {"unknown", "conflicting", "unspecified"}:
            raise ValueError("adjustment convention is unknown")
        as_of = _utc_text(lineage["as_of_utc"])
        source_max = _utc_text(lineage["source_max_timestamp"])
        if not (policy.development.start <= source_max <= as_of < policy.development.end):
            raise ValueError("adjustment lineage depends on ineligible observations")
        if last_timestamp > source_max:
            raise ValueError("source cutoff precedes declared export observations")
        for digest in (lineage["digest"], calendar["schedule_sha256"]):
            if not re.fullmatch(r"[0-9a-f]{64}", digest):
                raise ValueError("provenance digest is not SHA-256")
        if (
            provenance["provider"] != lineage["provider"]
            or provenance["export_identity"] != lineage["export_identity"]
            or provenance["adjustment_digest"] != lineage["digest"]
            or provenance["calendar_name"] != calendar["name"]
            or provenance["calendar_version"] != calendar["version"]
        ):
            raise ValueError("conflicting provider, export, adjustment, or calendar identity")
        if (
            provenance["timestamp_convention"] != "UTC_interval_start"
            or provenance["custody_attestation"] != "development_only"
            or provenance["transform_policy"] != "identity-no-fill-no-resample"
        ):
            raise ValueError("ineligible timestamp, custody, or transform convention")
    except (ValueError, TypeError, KeyError) as exc:
        raise Phase9BDataError("INVALID_PROVENANCE", str(exc)) from exc


def _bounds(first: datetime, last: datetime, policy: Phase9BPolicy) -> None:
    if (
        first.utcoffset() != UTC.utcoffset(None)
        or last.utcoffset() != UTC.utcoffset(None)
        or not policy.development.start <= first <= last < policy.development.end
    ):
        raise Phase9BDataError("INVALID_PROVENANCE", "source is not development-only")


def _parse_manifest(raw: bytes) -> Phase9BDatasetManifest:
    try:
        manifest = Phase9BDatasetManifest.model_validate(_strict_json(raw))
        if canonical_json_bytes(manifest) != raw:
            raise ValueError("manifest bytes are not canonical")
        return manifest
    except (ValueError, TypeError) as exc:
        raise Phase9BDataError("INVALID_PROVENANCE", str(exc)) from exc


def _require_exact_manifest_allowlist(manifest: Phase9BDatasetManifest) -> None:
    """Check ordered file bindings and uniqueness before hashes or path operations."""
    try:
        if type(manifest) is not Phase9BDatasetManifest:
            raise ValueError("exact Phase9BDatasetManifest instance required")
        if type(manifest.files) is not tuple or type(manifest.allowed_relative_paths) is not tuple:
            raise ValueError("manifest files and allowlist must be immutable tuples")
        if any(type(item) is not Phase9BDatasetFile for item in manifest.files):
            raise ValueError("manifest files must be exact typed dataset files")
        paths = tuple(item.relative_path for item in manifest.files)
        if paths != manifest.allowed_relative_paths:
            raise ValueError("ordered manifest files must exactly equal the allowlist")
        if len(paths) != len(set(path.casefold() for path in paths)):
            raise ValueError("manifest file paths must be unique and unaliased")
    except (AttributeError, TypeError, ValueError) as exc:
        raise Phase9BDataError("INVALID_PROVENANCE", str(exc)) from exc


def _checked_manifest(
    manifest: Phase9BDatasetManifest,
    verified: Phase9BDevelopmentDataAuthority,
    context: Phase9BAuthorityContext,
    policy: Phase9BPolicy,
) -> Phase9BDatasetManifest:
    try:
        _require_exact_manifest_allowlist(manifest)
        result = _rebuild(manifest, Phase9BDatasetManifest)
        _require_exact_manifest_allowlist(result)
        if not result.files or (result.start, result.end) != (
            policy.development.start,
            policy.development.end,
        ):
            raise ValueError("empty manifest or nonexact development bounds")
        if len(set(path.casefold() for path in result.allowed_relative_paths)) != len(result.files):
            raise ValueError("aliased manifest paths")
        if context.dataset_manifest_sha256 is not None:
            if (
                hashlib.sha256(canonical_json_bytes(result)).hexdigest()
                != context.dataset_manifest_sha256
            ):
                raise ValueError("manifest differs from authority binding")
        payload = verified.payload
        custody_hash = (
            payload.custody_authority_sha256
            if isinstance(payload, Phase9BDevelopmentExecutionPayload)
            else context.authority_sha256
        )
        if result.custody_authority_sha256 != custody_hash:
            raise ValueError("manifest custody-authority binding mismatch")
        if isinstance(payload, Phase9BCustodyPreparationPayload):
            if (
                tuple(item.relative_path for item in payload.declared_inputs)
                != result.allowed_relative_paths
                or result.adjustment_lineage != payload.adjustment_lineage
                or result.calendar_identity != payload.calendar_identity
            ):
                raise ValueError("manifest differs from custody declarations")
        for index, item in enumerate(result.files):
            for field in ("byte_length", "row_count", "complete_row_count", "partial_row_count"):
                if type(getattr(manifest.files[index], field)) is not int:
                    raise ValueError("exact integer manifest counts required")
            _bounds(item.first_timestamp, item.last_timestamp, policy)
            _metadata(
                result.adjustment_lineage,
                result.calendar_identity,
                item.provenance,
                policy,
                item.last_timestamp,
            )
            if isinstance(payload, Phase9BCustodyPreparationPayload):
                declared = payload.declared_inputs[index]
                if (
                    declared.provenance != item.provenance
                    or declared.first_timestamp != item.first_timestamp
                    or declared.last_timestamp != item.last_timestamp
                ):
                    raise ValueError("file differs from custody attestation")
        return result
    except (ValueError, TypeError, AttributeError, IndexError) as exc:
        if isinstance(exc, Phase9BDataError):
            raise
        raise Phase9BDataError("INVALID_PROVENANCE", str(exc)) from exc


def validate_manifest_metadata_and_paths(
    *,
    authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    manifest: Phase9BDatasetManifest,
    input_root: Path,
    policy: Phase9BPolicy,
    path_ops: PathOperations,
) -> tuple[Phase9BPlannedDatasetFile, ...]:
    """Authenticate before revalidating any manifest, policy, or physical path."""
    verified = require_development_data_authority(
        authority, authority_context, Phase9BOperation.CUSTODY_MANIFEST_VALIDATE
    )
    _require_exact_manifest_allowlist(manifest)
    _requested_paths(authority_context, input_root=input_root)
    checked_policy = _checked_policy(policy, authority_context)
    canonical = _checked_manifest(manifest, verified, authority_context, checked_policy)
    try:
        for child in canonical.allowed_relative_paths:
            _relative_path(child)
    except (ValueError, TypeError) as exc:
        raise Phase9BDataError("BLOCKED_DATA_ISOLATION", str(exc)) from exc
    checked_input = path_ops.require_local_plain_directory(input_root)
    result = []
    for item in canonical.files:
        path = path_ops.require_allowlisted_child(
            checked_input,
            item.relative_path,
            allowed_relative_paths=canonical.allowed_relative_paths,
        )
        result.append(
            Phase9BPlannedDatasetFile(
                **item.model_dump(mode="python"),
                path=path,
                source_repo_relative_path=path.relative_to(
                    Path(authority_context.repository_root)
                ).as_posix(),
            )
        )
    return tuple(result)


def validate_phase9b_custody(
    *,
    authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    manifest_path: Path,
    input_root: Path,
    output_root: Path,
    policy: Phase9BPolicy,
    read_manifest_bytes: Callable[[Path], bytes],
    path_ops: PathOperations,
) -> Phase9BValidatedDataset:
    """Authenticate, bind actual roots, then open exactly the declared manifest."""
    require_development_data_authority(
        authority, authority_context, Phase9BOperation.CUSTODY_PREFLIGHT
    )
    require_development_data_authority(
        authority, authority_context, Phase9BOperation.CUSTODY_MANIFEST_VALIDATE
    )
    _requested_paths(
        authority_context,
        input_root=input_root,
        output_root=output_root,
        manifest_path=manifest_path,
    )
    _checked_policy(policy, authority_context)
    checked_manifest = path_ops.require_local_plain_file(manifest_path)
    checked_input = path_ops.require_local_plain_directory(input_root)
    checked_output = path_ops.require_absent_local_output(output_root, disjoint_from=checked_input)
    try:
        raw = read_manifest_bytes(checked_manifest)
    except OSError as exc:
        raise Phase9BDataError("INVALID_PROVENANCE", "cannot read declared manifest") from exc
    manifest = _parse_manifest(raw)
    planned = validate_manifest_metadata_and_paths(
        authority=authority,
        authority_context=authority_context,
        manifest=manifest,
        input_root=checked_input,
        policy=policy,
        path_ops=path_ops,
    )
    return Phase9BValidatedDataset(
        manifest=manifest,
        manifest_path=checked_manifest,
        input_root=checked_input,
        output_root=checked_output,
        files=planned,
    )


def preflight_phase9b_dataset(
    *,
    authority: Phase9BDevelopmentDataCapability,
    authority_context: Phase9BAuthorityContext,
    manifest_path: Path,
    input_root: Path,
    output_root: Path,
    policy: Phase9BPolicy,
    read_manifest_bytes: Callable[[Path], bytes],
) -> Phase9BValidatedDataset:
    """Independently authenticate preflight before constructing path operations."""
    require_development_data_authority(authority, authority_context, Phase9BOperation.PREFLIGHT)
    require_development_data_authority(
        authority, authority_context, Phase9BOperation.CUSTODY_PREFLIGHT
    )
    require_development_data_authority(
        authority, authority_context, Phase9BOperation.CUSTODY_MANIFEST_VALIDATE
    )
    return validate_phase9b_custody(
        authority=authority,
        authority_context=authority_context,
        manifest_path=manifest_path,
        input_root=input_root,
        output_root=output_root,
        policy=policy,
        read_manifest_bytes=read_manifest_bytes,
        path_ops=PathOperations.system(),
    )
