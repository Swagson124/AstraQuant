"""Canonical Phase 8 backtest artifacts (Task 8): deterministic run IDs and
atomic, byte-reproducible JSON/JSONL output for one completed backtest run.

Every artifact this module writes is a pure function of its logical inputs
(``run_id``, the validated ``BacktestResult``/``MetricsResult``/
``StrategyComparison``) -- never of the caller's own output directory path,
and never of wall-clock write time. Two fresh, differently-located output
directories written from identical logical inputs are therefore always
byte-identical (see ``BacktestArtifactWriter.write``'s own docstring).

Canonical JSON/JSONL follows this codebase's own established convention
(``core.portfolio_snapshot._canonical_json``, ``core.exposure_ledger.
_canonical_json``): ``json.dumps(payload, sort_keys=True,
separators=(",", ":"), allow_nan=False)``. ``allow_nan=False`` is not a
redundant belt-and-suspenders check -- some existing core models (e.g.
``Fill.quantity``/``Fill.price``, whose own validators only reject
``<= 0``, a comparison NaN always fails) can carry a NaN/Infinity float
through *ordinary* construction untouched, so this module's own encoding
step is the last, necessary line of defense before anything reaches disk.

Every Decimal/datetime field is rendered through Pydantic's own
``model_dump(mode="json")`` boundary, exactly as the rest of this codebase
already does at its public reporting boundaries: a ``Decimal`` becomes its
own exact digit string (never a lossy binary-float round-trip), and a UTC
``datetime`` becomes an ISO-8601 string. Nothing in this module re-derives
either conversion by hand.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
import uuid
from dataclasses import dataclass
from pathlib import Path, PosixPath, WindowsPath

from tradebot.backtest.metrics import MetricsResult, StrategyComparison
from tradebot.backtest.models import BacktestResult, ExecutionResult, RoundTripTrade

ARTIFACT_SCHEMA_VERSION = 1
"""The one canonical Phase 8 artifact-set schema version this module
produces. A future incompatible change to the artifact set/shape bumps
this constant; nothing here ever writes an artifact without recording it
in ``manifest.json``."""

_CONCRETE_PATH_TYPES = (PosixPath, WindowsPath)
"""The only two concrete classes `pathlib.Path.__new__` ever actually
returns -- `Path` itself is a dispatcher, never directly instantiated, so
`type(value) is Path` is *always* False for every genuine `Path(...)`
call on every platform (a real bug this module's own construction guards
had; see test_artifacts.py). Checking membership in this tuple instead
still rejects a hostile third-party `Path` subclass (e.g. one lying about
its own `read_bytes()`/`exists()`), the original intent, while actually
accepting ordinary `Path` instances."""

_ARTIFACT_NAMES = (
    "config.json",
    "equity_curve.jsonl",
    "execution_results.jsonl",
    "metrics.json",
    "round_trip_trades.jsonl",
    "strategy_comparison.json",
)
"""The exact, closed artifact set (excluding ``manifest.json`` itself,
which is always written last and describes every file in this tuple) --
pinned so an accidental future addition/removal is caught by
``test_artifacts.py``'s own exact-set test."""

__all__ = [
    "ARTIFACT_SCHEMA_VERSION",
    "ArtifactWriteError",
    "BacktestArtifactManifest",
    "BacktestArtifactWriter",
    "ManifestFileEntry",
    "build_run_id",
]


class ArtifactWriteError(Exception):
    """Raised for malformed writer/run-id-builder input, or for a payload
    that cannot be canonically encoded (e.g. a NaN/Infinity float) --
    fail-closed, never a silent coercion or a torn write."""


def _canonical_json_text(payload: object) -> str:
    try:
        return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ArtifactWriteError(
            "artifact payload contains a non-finite (NaN/Infinity) number or a "
            "non-JSON-serializable value"
        ) from exc


def _canonical_json_bytes(payload: object) -> bytes:
    return (_canonical_json_text(payload) + "\n").encode("utf-8")


def _canonical_jsonl_bytes(records: list[object]) -> bytes:
    lines = [_canonical_json_text(record) for record in records]
    body = "\n".join(lines)
    if body:
        body += "\n"
    return body.encode("utf-8")


_REPLACE_MAX_ATTEMPTS = 5
_REPLACE_RETRY_DELAY_SECONDS = 0.05


def _replace_with_retry(tmp_path: Path, final_path: Path) -> None:
    """``os.replace`` onto ``final_path``, retried a small bounded number of
    times on a transient ``PermissionError`` -- independently reproduced on
    this repository's Windows development environment, where a
    freshly-created sibling temp file is occasionally still briefly held
    open by real-time antivirus/indexer scanning at the exact instant this
    rename is attempted (WinError 32, "used by another process"), never
    observed to persist beyond a handful of milliseconds. Only
    ``PermissionError`` is retried -- a genuine ACL/permission failure would
    also raise it, but always deterministically on every attempt, so this
    loop costs such a caller nothing but a few short sleeps before the same
    error still propagates; any other exception type (including a plain
    ``OSError`` that is not a ``PermissionError``) is never retried."""
    last_error: PermissionError | None = None
    for attempt in range(_REPLACE_MAX_ATTEMPTS):
        try:
            os.replace(tmp_path, final_path)
            return
        except PermissionError as exc:
            last_error = exc
            if attempt + 1 < _REPLACE_MAX_ATTEMPTS:
                time.sleep(_REPLACE_RETRY_DELAY_SECONDS)
    assert last_error is not None  # pragma: no cover - loop always sets it before exhausting
    raise last_error


def _atomic_write(final_path: Path, data: bytes) -> None:
    """Writes ``data`` to a sibling temp file in ``final_path``'s own
    directory, then atomically renames it into place (``os.replace`` is
    atomic on both POSIX and Windows for a same-volume rename) -- the
    final path never observably holds a partial/torn write. On any
    failure before the rename completes, the orphaned temp file (if it
    was created at all) is removed and the original exception
    propagates; the final path is left exactly as it was before this call
    (absent on a fresh write, or still holding its prior complete content
    on an overwrite)."""
    tmp_path = final_path.with_name(f".{final_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with open(tmp_path, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        _replace_with_retry(tmp_path, final_path)
    except BaseException:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def build_run_id(*, config: object, data_paths: tuple[Path, ...]) -> str:
    """Derives a deterministic run ID from the exact *content* a run
    depends on -- ``config``'s own canonical field values plus a SHA-256
    digest of each data file's bytes -- never from the literal filesystem
    paths supplied. Two directory layouts holding byte-identical
    config/data content, at any paths and in any ``data_paths`` order,
    always produce the identical run ID (the per-file digests are sorted
    before hashing, so caller-supplied order never matters either); a
    single-byte change to any data file, or any config field, always
    changes it."""
    from tradebot.backtest.config import BacktestConfig

    if type(config) is not BacktestConfig:
        raise ArtifactWriteError(
            f"build_run_id: config must be an exact BacktestConfig, got {type(config)!r}"
        )
    if type(data_paths) is not tuple or not all(
        type(p) in _CONCRETE_PATH_TYPES for p in data_paths
    ):
        raise ArtifactWriteError("build_run_id: data_paths must be a tuple of Path")
    if not data_paths:
        raise ArtifactWriteError("build_run_id: data_paths must not be empty")

    digests = []
    for path in data_paths:
        if not path.is_file():
            raise ArtifactWriteError(f"build_run_id: data path {path!r} is not a file")
        digests.append(hashlib.sha256(path.read_bytes()).hexdigest())

    payload = {
        "config": config.model_dump(mode="json"),
        "data_file_digests": sorted(digests),
    }
    return hashlib.sha256(_canonical_json_bytes(payload)).hexdigest()


@dataclass(frozen=True)
class ManifestFileEntry:
    """One artifact file's name and exact content digest."""

    name: str
    sha256: str


@dataclass(frozen=True)
class BacktestArtifactManifest:
    """The complete manifest ``BacktestArtifactWriter.write`` returns and
    durably writes as ``manifest.json`` -- deliberately carries no output
    directory path and no wall-clock write timestamp (see module
    docstring's byte-identity guarantee)."""

    schema_version: int
    run_id: str
    files: tuple[ManifestFileEntry, ...]

    def as_json_payload(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "run_id": self.run_id,
            "files": [{"name": entry.name, "sha256": entry.sha256} for entry in self.files],
        }


def _sorted_execution_results(results: tuple[ExecutionResult, ...]) -> list[ExecutionResult]:
    return sorted(
        results,
        key=lambda r: (r.fill.filled_at, r.fill.client_order_id, r.fill.fill_id, r.instruction_id),
    )


def _sorted_round_trip_trades(trades: tuple[RoundTripTrade, ...]) -> list[RoundTripTrade]:
    return sorted(trades, key=lambda t: (t.exit_time, t.entry_time, t.strategy_id, t.symbol))


class BacktestArtifactWriter:
    """Writes the canonical, closed Phase 8 artifact set for one completed
    backtest run into ``output_dir / run_id``, atomically and
    deterministically. See module docstring for the byte-identity and
    NaN/Infinity guarantees."""

    def __init__(self, output_dir: Path) -> None:
        if type(output_dir) not in _CONCRETE_PATH_TYPES:
            raise ArtifactWriteError(
                f"BacktestArtifactWriter: output_dir must be a Path, got {type(output_dir)!r}"
            )
        self._output_dir = output_dir

    def write(
        self,
        *,
        run_id: str,
        result: BacktestResult,
        metrics: MetricsResult,
        comparison: StrategyComparison,
    ) -> BacktestArtifactManifest:
        """Writes every artifact in ``_ARTIFACT_NAMES`` plus
        ``manifest.json`` into ``output_dir / run_id``, each via its own
        sibling-temp atomic rename (see ``_atomic_write``), and returns
        the manifest describing them. Idempotent: writing the identical
        logical inputs again (even into a directory that already holds a
        prior identical write) produces byte-identical files."""
        if not isinstance(run_id, str) or not run_id.strip():
            raise ArtifactWriteError("write: run_id must be a non-empty str")
        if type(result) is not BacktestResult:
            raise ArtifactWriteError(
                f"write: result must be an exact BacktestResult, got {type(result)!r}"
            )
        if type(metrics) is not MetricsResult:
            raise ArtifactWriteError(
                f"write: metrics must be an exact MetricsResult, got {type(metrics)!r}"
            )
        if type(comparison) is not StrategyComparison:
            raise ArtifactWriteError(
                f"write: comparison must be an exact StrategyComparison, got {type(comparison)!r}"
            )

        run_dir = self._output_dir / run_id
        run_dir.mkdir(parents=True, exist_ok=True)

        contents: dict[str, bytes] = {
            "config.json": _canonical_json_bytes(result.config.model_dump(mode="json")),
            "equity_curve.jsonl": _canonical_jsonl_bytes(
                [point.model_dump(mode="json") for point in result.equity_curve]
            ),
            "execution_results.jsonl": _canonical_jsonl_bytes(
                [
                    item.model_dump(mode="json")
                    for item in _sorted_execution_results(result.execution_results)
                ]
            ),
            "round_trip_trades.jsonl": _canonical_jsonl_bytes(
                [
                    item.model_dump(mode="json")
                    for item in _sorted_round_trip_trades(result.round_trip_trades)
                ]
            ),
            "metrics.json": _canonical_json_bytes(metrics.model_dump(mode="json")),
            "strategy_comparison.json": _canonical_json_bytes(comparison.model_dump(mode="json")),
        }
        if set(contents) != set(_ARTIFACT_NAMES):
            raise ArtifactWriteError(  # pragma: no cover - defensive, never true in practice
                "write: internal artifact-name mismatch"
            )

        file_entries = []
        for name in _ARTIFACT_NAMES:
            data = contents[name]
            digest = hashlib.sha256(data).hexdigest()
            _atomic_write(run_dir / name, data)
            file_entries.append(ManifestFileEntry(name=name, sha256=digest))

        manifest = BacktestArtifactManifest(
            schema_version=ARTIFACT_SCHEMA_VERSION, run_id=run_id, files=tuple(file_entries)
        )
        _atomic_write(run_dir / "manifest.json", _canonical_json_bytes(manifest.as_json_payload()))
        return manifest
