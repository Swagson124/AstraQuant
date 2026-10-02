"""In-memory authentication for Phase 9B development-data boundaries.

The coordinator supplies the trusted context and artifact digest independently.
Neither a capability's claimed digest nor an artifact's own context is a trust
anchor. This module never loads approvals, discovers paths, or grants authority.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import PurePosixPath, PureWindowsPath
from typing import Annotated, Any, Literal, TypeVar

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictBytes,
    StrictInt,
    field_serializer,
    field_validator,
)

from tradebot.automation.models import canonical_json_bytes
from tradebot.backtest.phase9b_models import FrozenMapping, Phase9BOperation, Sha256


class Phase9BDataError(ValueError):
    """Fail-closed authority, physical-isolation, or provenance decision."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(f"{code}: {message}")


class _FrozenModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", revalidate_instances="always")


_MODEL = TypeVar("_MODEL", bound=BaseModel)
_FORBIDDEN_COMPONENTS = frozenset(
    {
        ".env",
        ".git",
        "credentials",
        "secrets",
        "holdout",
        "reserved",
        "phase9",
    }
)
_DEVICE = re.compile(r"^(CON|PRN|AUX|NUL|COM[0-9]|LPT[0-9])(?:\..*)?$", re.IGNORECASE)


def _component(value: str) -> None:
    if (
        value in {"", ".", ".."}
        or value.endswith((".", " "))
        or any(ord(char) < 32 or char in '<>:"|?*' for char in value)
        or value.casefold() in _FORBIDDEN_COMPONENTS
        or value.casefold().startswith(".env.")
        or _DEVICE.fullmatch(value)
        or "~" in value
    ):
        raise ValueError("unsafe or noncanonical path component")


def _absolute_path(value: str) -> PureWindowsPath | PurePosixPath:
    """Check spelling only; never resolve, stat, normalize aliases, or follow links."""
    if type(value) is not str or not value or value.startswith(("//", "\\\\")):
        raise ValueError("canonical local absolute path required")
    path: PureWindowsPath | PurePosixPath
    if re.match(r"^[A-Za-z]:", value):
        path = PureWindowsPath(value)
        spelling = value[3:].replace("\\", "/")
    else:
        path = PurePosixPath(value)
        spelling = value[1:]
        if "\\" in value:
            raise ValueError("noncanonical local path")
    if not path.is_absolute() or not spelling or str(path) != value:
        raise ValueError("canonical local absolute path required")
    for part in spelling.split("/"):
        _component(part)
    return path


def _relative_path(value: str) -> str:
    if type(value) is not str or not value or "\\" in value:
        raise ValueError("canonical forward-slash relative path required")
    path = PurePosixPath(value)
    if path.is_absolute() or path.as_posix() != value:
        raise ValueError("canonical relative path required")
    for part in value.split("/"):
        _component(part)
    return value


def _overlap(
    first: PurePosixPath | PureWindowsPath, second: PurePosixPath | PureWindowsPath
) -> bool:
    return first == second or first in second.parents or second in first.parents


def _plain(value: Any) -> Any:
    """Rebuild nested models before their serializers can conceal unsafe fields."""
    if isinstance(value, BaseModel):
        fields = type(value).model_fields
        if set(value.__dict__) - fields.keys() or value.model_extra:
            raise ValueError("unsafe extra model fields")
        data = {key: _plain(item) for key, item in value.__dict__.items()}
        checked = type(value).model_validate(data)
        for key in fields:
            if not _same_runtime_types(getattr(value, key), getattr(checked, key)):
                raise ValueError("unsafe model value would require type coercion")
        return checked.model_dump(mode="python")
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return tuple(_plain(item) for item in value)
    return value


def _same_runtime_types(original: Any, checked: Any) -> bool:
    if isinstance(original, Mapping) and isinstance(checked, Mapping):
        return original.keys() == checked.keys() and all(
            _same_runtime_types(original[key], checked[key]) for key in original
        )
    if type(original) is not type(checked):
        return False
    if isinstance(original, (tuple, list)):
        return len(original) == len(checked) and all(
            _same_runtime_types(left, right) for left, right in zip(original, checked, strict=True)
        )
    return True


def _rebuild(value: _MODEL, model_type: type[_MODEL]) -> _MODEL:
    if type(value) is not model_type:
        raise ValueError(f"exact {model_type.__name__} instance required")
    return model_type.model_validate(_plain(value))


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _nonfinite(value: str) -> None:
    raise ValueError("nonfinite JSON constant")


def _strict_json(raw: bytes, *, parse_float: Callable[[str], Any] = float) -> Any:
    if type(raw) is not bytes or raw.startswith(b"\xef\xbb\xbf"):
        raise ValueError("UTF-8 bytes without BOM required")
    return json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=_unique_object,
        parse_constant=_nonfinite,
        parse_float=parse_float,
    )


class Phase9BAuthorityBindings(_FrozenModel):
    """Context asserted in an artifact and independently checked by its caller."""

    implementation_candidate_commit: Annotated[str, Field(pattern=r"^[0-9a-f]{40}$")]
    implementation_tree_sha256: Sha256
    plan_sha256: Sha256
    plan_approval_sha256: Sha256
    governance_bootstrap_commit: Annotated[str, Field(pattern=r"^[0-9a-f]{40}$")]
    policy_sha256: Sha256
    dataset_manifest_sha256: Sha256 | None
    repository_root: str
    input_root: str
    output_root: str
    manifest_relative_path: str
    allowed_operations: tuple[Phase9BOperation, ...]


class Phase9BAuthorityContext(Phase9BAuthorityBindings):
    """Trusted external bindings, including the independently approved artifact digest.

    The digest is deliberately absent from the serialized artifact's context to
    avoid self-reference. The caller obtains it at the human/governance boundary,
    never by accepting the artifact's self-asserted digest.
    """

    authority_sha256: Sha256


class Phase9BDeclaredInput(_FrozenModel):
    """Literal development-only export attestation supplied before any data I/O."""

    relative_path: str
    source_repo_relative_path: str
    symbol: Literal["SPY"]
    timeframe: Literal["15min"]
    start: datetime
    end: datetime
    first_timestamp: datetime
    last_timestamp: datetime
    provenance: Mapping[str, str]

    @field_validator("provenance")
    @classmethod
    def _freeze(cls, value: Mapping[str, str]) -> Mapping[str, str]:
        return FrozenMapping(value)

    @field_serializer("provenance")
    def _serialize(self, value: Mapping[str, str]) -> dict[str, str]:
        return dict(value)


class Phase9BCustodyPreparationPayload(_FrozenModel):
    """Raw custody and manifest sealing only; no execution payload fields exist."""

    authority_kind: Literal["CUSTODY_PREPARATION"]
    declared_inputs: tuple[Phase9BDeclaredInput, ...]
    adjustment_lineage: Mapping[str, str]
    calendar_identity: Mapping[str, str]

    @field_validator("adjustment_lineage", "calendar_identity")
    @classmethod
    def _freeze(cls, value: Mapping[str, str]) -> Mapping[str, str]:
        return FrozenMapping(value)

    @field_serializer("adjustment_lineage", "calendar_identity")
    def _serialize(self, value: Mapping[str, str]) -> dict[str, str]:
        return dict(value)


class Phase9BDevelopmentExecutionPayload(_FrozenModel):
    """Bindings consumed only by Task 2's sealed-data preflight and loader."""

    authority_kind: Literal["DEVELOPMENT_EXECUTION"]
    dataset_manifest_sha256: Sha256
    custody_authority_sha256: Sha256


class Phase9BDevelopmentDataAuthority(_FrozenModel):
    """Authenticated, freshly reconstructed operation-specific authority artifact."""

    schema_version: Annotated[StrictInt, Field(ge=1, le=1)]
    namespace: Literal["phase9b-spy-redesign-v1"]
    context: Phase9BAuthorityBindings
    payload: Annotated[
        Phase9BCustodyPreparationPayload | Phase9BDevelopmentExecutionPayload,
        Field(discriminator="authority_kind"),
    ]
    status: Literal["AUTHORIZED"]
    user_reply_verbatim: Literal["yes"]
    expires_at_utc: datetime
    gate_a: StrictBool
    gate_b: StrictBool
    paper: StrictBool
    live: StrictBool

    @property
    def authority_kind(self) -> str:
        return self.payload.authority_kind


class Phase9BDevelopmentDataCapability(_FrozenModel):
    """Untrusted in-memory transport; construction grants no authority."""

    raw_authority_bytes: StrictBytes
    expected_artifact_sha256: Sha256


_CUSTODY_OPERATIONS = frozenset(
    {
        Phase9BOperation.CUSTODY_PREFLIGHT,
        Phase9BOperation.CUSTODY_MANIFEST_VALIDATE,
        Phase9BOperation.CUSTODY_OPEN_RAW,
        Phase9BOperation.CUSTODY_SEAL_MANIFEST,
        Phase9BOperation.REVIEW_IMPLEMENTATION,
    }
)
_EXECUTION_DATA_OPERATIONS = frozenset(
    {
        Phase9BOperation.PREFLIGHT,
        Phase9BOperation.CUSTODY_PREFLIGHT,
        Phase9BOperation.CUSTODY_MANIFEST_VALIDATE,
        Phase9BOperation.SEAL,
        Phase9BOperation.LEDGER_APPEND,
        Phase9BOperation.RECEIPT_READ,
        Phase9BOperation.RECEIPT_BOUND_FILES,
        Phase9BOperation.CACHE_READ,
    }
)


def require_development_data_authority(
    capability: Phase9BDevelopmentDataCapability,
    expected: Phase9BAuthorityContext,
    operation: Phase9BOperation,
) -> Phase9BDevelopmentDataAuthority:
    """Authenticate only supplied authority bytes, with zero filesystem access.

    An exact externally pinned digest is mandatory. Recomputing a capability's
    internal digest cannot change that trust anchor. Execution beyond Task 2's
    data operations is intentionally not implemented by this module.
    """
    try:
        cap = _rebuild(capability, Phase9BDevelopmentDataCapability)
        context = _rebuild(expected, Phase9BAuthorityContext)
        if type(operation) is not Phase9BOperation:
            raise ValueError("typed operation required")
        if type(capability.raw_authority_bytes) is not bytes:
            raise ValueError("exact authority bytes required")
        raw = cap.raw_authority_bytes
        if not (
            hashlib.sha256(raw).hexdigest()
            == cap.expected_artifact_sha256
            == context.authority_sha256
        ):
            raise ValueError("authority does not match independent approved digest")
        authority = Phase9BDevelopmentDataAuthority.model_validate(_strict_json(raw))
        if canonical_json_bytes(authority) != raw:
            raise ValueError("authority bytes are not canonical")
        bindings = Phase9BAuthorityBindings.model_validate(
            context.model_dump(exclude={"authority_sha256"})
        )
        if authority.context != bindings:
            raise ValueError("authority context mismatch")
        operations = authority.context.allowed_operations
        if not operations or len(set(operations)) != len(operations) or operation not in operations:
            raise ValueError("operation not authorized")
        if authority.expires_at_utc.utcoffset() != UTC.utcoffset(
            None
        ) or authority.expires_at_utc <= datetime.now(UTC):
            raise ValueError("authority expired or not UTC")
        if any((authority.gate_a, authority.gate_b, authority.paper, authority.live)):
            raise ValueError("protected action is not authorized")
        repository = _absolute_path(context.repository_root)
        inputs = _absolute_path(context.input_root)
        outputs = _absolute_path(context.output_root)
        manifest = repository / _relative_path(context.manifest_relative_path)
        if (
            repository not in inputs.parents
            or repository not in outputs.parents
            or _overlap(inputs, outputs)
            or _overlap(manifest, inputs)
            or _overlap(manifest, outputs)
        ):
            raise ValueError("invalid authority root bindings")
        if isinstance(authority.payload, Phase9BCustodyPreparationPayload):
            if (
                not set(operations) <= _CUSTODY_OPERATIONS
                or context.dataset_manifest_sha256 is not None
            ):
                raise ValueError("custody cannot grant execution or a not-yet-sealed manifest")
            declared = authority.payload.declared_inputs
            if not declared:
                raise ValueError("custody requires literal inputs")
            paths = tuple(item.relative_path for item in declared)
            if len(set(path.casefold() for path in paths)) != len(paths):
                raise ValueError("duplicate or aliased declared input")
            for item in declared:
                child = inputs / _relative_path(item.relative_path)
                source = repository / _relative_path(item.source_repo_relative_path)
                if child != source:
                    raise ValueError("input and repository child bindings disagree")
        else:
            if not set(operations) <= _EXECUTION_DATA_OPERATIONS:
                raise ValueError("execution operation outside Task 2 data boundary")
            if authority.payload.dataset_manifest_sha256 != context.dataset_manifest_sha256:
                raise ValueError("execution requires the exact sealed manifest digest")
        return authority
    except (ValueError, TypeError, AttributeError, KeyError, OverflowError, RecursionError) as exc:
        raise Phase9BDataError("BLOCKED_AUTHORITY", str(exc)) from exc
