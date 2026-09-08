"""Phase 8 Task 8 local backtest CLI: `python scripts/run_backtest.py --config
... --data ... [--data ...] --output ...`.

A thin argparse wrapper over `tradebot.backtest.runner.run_backtest` --
every input is an explicit local flag; there is no environment-variable
fallback and no implicit config/data discovery. Never imports Alpaca or any
broker module, and never reads `.env` (grep this file: neither `os.environ`
nor `os.getenv` appears). On success, prints the exact output artifact
directory path and exits 0. On an ordinary refusal (missing file, URL
input, malformed config/data, unsupported composition), prints a clean
one-line error to stderr and exits 1 -- never a raw traceback. Any other,
genuinely unexpected exception is allowed to propagate as a traceback and a
nonzero exit, since that is not an "ordinary refusal".

**Capital-safety-ineligible transport.** `run_backtest` itself performs no
I/O when it raises `RunBacktestCapitalSafetyIneligibleError` (see that
class's own docstring) -- this CLI is the one place that turns the
structured, hash-bound `CapitalSafetyIneligibilityEvidence` it carries into
a durable artifact: a fixed-name, schema-versioned JSON sidecar
(`CAPITAL_SAFETY_SIDECAR_FILENAME`) written to a same-directory exclusive
temp file, flushed and fsynced, then published to its final path with
`os.link` (never `os.replace`): `os.link` fails atomically with
`FileExistsError` if the destination already exists, so a pre-existing
sidecar *or* one concurrently created by another process between our own
check and act can never be silently overwritten -- there is no
exists()-then-replace race window. This gives file-content durability
(the sidecar's own bytes are fsynced before publish) and no-clobber
publication, but -- honestly -- not full directory-entry crash durability:
the directory entry created by `os.link` is not itself fsynced, so this
CLI never claims that the publish survives an OS/power crash occurring
between the link and the next directory fsync (which never happens here).
It carries a dedicated process exit code
(`CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE`) distinct from both success (0) and
an ordinary refusal (1), so a caller (e.g. the validation runner's own
subprocess launcher) can distinguish "this candidate is capital-safety
ineligible" from every other outcome without parsing stderr text. The
sidecar's `evidence` field is `exc.evidence.model_dump(mode="json")` --
every field the `CapitalSafetyIneligibilityEvidence` model declares,
transported automatically so a newly added causal field is never silently
omitted. `validation_run_key_digest`/`validation_candidate_hash` (Phase 9
sidecar substitution remediation) are this sidecar's own identity binding to
the exact `ValidationRunKey` this run was launched for -- `--validation-run-
key-digest`/`--validation-candidate-hash` are internal, both-or-neither
flags `tradebot.backtest.validation_runner` always supplies for a real
validation-run subprocess; a bare standalone invocation of this CLI (neither
flag given) instead emits both fields as an explicit JSON `null`, which the
validation-runner parent always refuses to trust. The sidecar's own
`content_hash` is a local-integrity binding over its remaining canonical
content (mirrors `runner.
_capital_safety_evidence_digest`'s own convention). The dedicated exit code
is only ever returned after the just-published file is independently
re-read from disk, its bytes compared against exactly what was written,
reparsed as JSON, and its `content_hash` recomputed and checked -- never
trusted on the strength of the file merely existing. A pre-existing
sidecar at that fixed path, a losing race against a concurrent writer, any
failure to write or publish it, a missing file after publish, or a
byte/hash verification mismatch are all always an ordinary fatal refusal
(exit 1) -- this CLI never overwrites or silently ignores prior or
concurrently written sidecar content."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from datetime import datetime
from pathlib import Path

from tradebot.backtest.capital_safety_protocol import (
    CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE,
    CAPITAL_SAFETY_SIDECAR_FILENAME,
    CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION,
    require_sha256_or_none,
)
from tradebot.backtest.runner import (
    RunBacktestCapitalSafetyIneligibleError,
    RunBacktestError,
    run_backtest,
)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="run_backtest.py",
        description="Run one local, deterministic Phase 8 backtest and write its canonical "
        "artifact set.",
    )
    parser.add_argument(
        "--config", required=True, help="Path to a local backtest config YAML file."
    )
    parser.add_argument(
        "--data",
        required=True,
        nargs="+",
        help="One or more paths to local JSONL bar data files.",
    )
    parser.add_argument(
        "--output", required=True, help="Directory to write the run's artifact set into."
    )
    parser.add_argument(
        "--runtime-config-dir",
        required=False,
        default=None,
        help="Local directory holding settings.yaml/risk.yaml/strategies/ to compose this run "
        "from (Task 9). Defaults to the committed config/ directory if omitted.",
    )
    parser.add_argument(
        "--score-start",
        required=False,
        default=None,
        help="Phase 9 Packet B: an ISO-8601 UTC timestamp -- together with --score-end, scopes "
        "which evidence (equity curve, completed round trips, control activations) counts "
        "toward this run's metrics/artifacts to the half-open [score-start, score-end) "
        "interval, while every supplied bar is still fully replayed. Must be supplied together "
        "with --score-end. Omit both to score the entire replay (the pre-existing default).",
    )
    parser.add_argument(
        "--score-end",
        required=False,
        default=None,
        help="Phase 9 Packet B: see --score-start.",
    )
    parser.add_argument(
        "--validation-run-key-digest",
        required=False,
        default=None,
        help="Internal (ValidationRunner-only): the exact ValidationRunKey.digest this run is "
        "bound to, transported into the capital-safety-ineligible sidecar. Must be supplied "
        "together with --validation-candidate-hash. Never set for a standalone invocation of "
        "this CLI.",
    )
    parser.add_argument(
        "--validation-candidate-hash",
        required=False,
        default=None,
        help="Internal (ValidationRunner-only): the exact ValidationRunKey.candidate_hash this "
        "run is bound to. Must be supplied together with --validation-run-key-digest.",
    )
    return parser


def _parse_score_boundary(raw: str, label: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise RunBacktestError(
            f"{label} is not a valid ISO-8601 timestamp: {raw!r}: {exc}"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset().total_seconds() != 0:
        raise RunBacktestError(f"{label} must be timezone-aware UTC, got {raw!r}")
    return parsed


def _capital_safety_sidecar_payload(
    exc: RunBacktestCapitalSafetyIneligibleError,
    *,
    validation_run_key_digest: str | None,
    validation_candidate_hash: str | None,
) -> dict:
    """Builds the sidecar's canonical content -- `run_backtest` never
    performs this serialization itself (see module docstring); `content_hash`
    is computed over every other field's own canonical JSON encoding (sorted
    keys, compact separators), mirroring `runner._capital_safety_evidence_
    digest`'s own convention, and is never itself included in the hashed
    payload. `validation_run_key_digest`/`validation_candidate_hash` are
    transported exactly as given -- both `None` (a standalone invocation) or
    both a caller-validated SHA-256 digest (`main`'s own both-or-neither,
    format-checked contract) -- and are always part of the hashed content, so
    a substitution of either after the fact is caught by `content_hash`
    alone."""
    fields = {
        "schema_version": CAPITAL_SAFETY_SIDECAR_SCHEMA_VERSION,
        "run_id": exc.run_id,
        "validation_run_key_digest": validation_run_key_digest,
        "validation_candidate_hash": validation_candidate_hash,
        "evidence": exc.evidence.model_dump(mode="json"),
    }
    content_hash = hashlib.sha256(
        json.dumps(fields, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return {**fields, "content_hash": content_hash}


def _publish_sidecar_no_clobber(tmp_path: Path, dest_path: Path) -> None:
    """Publishes the already-written, fsynced `tmp_path` to `dest_path`
    without ever overwriting a pre-existing or concurrently created
    destination. `os.link` creates a second directory entry pointing at
    `tmp_path`'s own (already-durable) file content and fails atomically
    with `FileExistsError` the instant `dest_path` already exists -- there
    is no separate check-then-act step for a concurrent writer to win --
    so the exists()-then-`os.replace` race is structurally impossible here.
    The now-redundant `tmp_path` entry is removed only after the link at
    `dest_path` has actually landed; on any failure the temp file is left
    for the caller to clean up so a losing race never touches the winner's
    content."""
    os.link(tmp_path, dest_path)
    tmp_path.unlink()


def _write_capital_safety_sidecar(path: Path, payload: dict) -> bytes:
    """Writes `payload` to a same-directory exclusive temp file, flushes
    and fsyncs its content, then publishes it to `path` via
    `_publish_sidecar_no_clobber`. Returns the exact bytes written so the
    caller can verify the published file byte-for-byte afterward. The temp
    file is always removed on any failure path -- including a lost
    no-clobber race -- and a pre-existing or concurrently created `path` is
    never touched or trusted."""
    data = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    fd = os.open(tmp_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        _publish_sidecar_no_clobber(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return data


def _verify_published_sidecar(path: Path, expected_bytes: bytes) -> None:
    """Re-reads the just-published sidecar back from disk and checks it
    byte-for-byte against `expected_bytes` (the exact bytes this process
    itself wrote), then independently reparses it as JSON and recomputes
    `content_hash` over its remaining canonical content. Raises
    `ValueError` on any mismatch -- a missing/short/extra byte, or content
    that reparses but no longer hashes to its own declared `content_hash`
    -- so a post-write tamper or a malformed/incomplete publish is never
    mistaken for a trustworthy sidecar."""
    actual_bytes = path.read_bytes()
    if actual_bytes != expected_bytes:
        raise ValueError(f"sidecar content at {path} does not match what this process just wrote")
    fields = json.loads(actual_bytes.decode("utf-8"))
    content_hash = fields.pop("content_hash")
    recomputed = hashlib.sha256(
        json.dumps(fields, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    if content_hash != recomputed:
        raise ValueError(f"sidecar content_hash mismatch at {path}")


def _handle_capital_safety_ineligible(
    exc: RunBacktestCapitalSafetyIneligibleError,
    output_dir: Path,
    *,
    validation_run_key_digest: str | None,
    validation_candidate_hash: str | None,
) -> int:
    """Converts `exc` into the durable sidecar + dedicated exit code
    transport (module docstring). A pre-existing sidecar, a lost
    no-clobber race against a concurrent writer, any `OSError` while
    writing or publishing it, the published file failing to actually
    appear afterward, or a byte/hash verification mismatch are all treated
    as an ordinary fatal refusal (exit 1) -- never the dedicated
    capital-safety exit code, and this CLI never overwrites or trusts
    content it did not just write and independently verify itself."""
    sidecar_path = output_dir / CAPITAL_SAFETY_SIDECAR_FILENAME
    payload = _capital_safety_sidecar_payload(
        exc,
        validation_run_key_digest=validation_run_key_digest,
        validation_candidate_hash=validation_candidate_hash,
    )
    try:
        written_bytes = _write_capital_safety_sidecar(sidecar_path, payload)
        if not sidecar_path.is_file():
            raise OSError(
                f"capital-safety-ineligible sidecar missing after publish at {sidecar_path}"
            )
        _verify_published_sidecar(sidecar_path, written_bytes)
    except (OSError, ValueError) as write_exc:
        print(
            f"run_backtest refused: could not publish capital-safety-ineligible sidecar to "
            f"{sidecar_path}: {write_exc}",
            file=sys.stderr,
        )
        return 1
    print(
        f"run_backtest: capital-safety ineligible ({exc.evidence.reason_code}); "
        f"run_id={exc.run_id} sidecar={sidecar_path}",
        file=sys.stderr,
    )
    return CAPITAL_SAFETY_INELIGIBLE_EXIT_CODE


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    kwargs = {}
    if args.runtime_config_dir is not None:
        kwargs["runtime_config_dir"] = args.runtime_config_dir
    try:
        if (args.score_start is None) != (args.score_end is None):
            raise RunBacktestError("--score-start and --score-end must be supplied together")
        if args.score_start is not None:
            kwargs["score_start"] = _parse_score_boundary(args.score_start, "--score-start")
            kwargs["score_end"] = _parse_score_boundary(args.score_end, "--score-end")
        if (args.validation_run_key_digest is None) != (args.validation_candidate_hash is None):
            raise RunBacktestError(
                "--validation-run-key-digest and --validation-candidate-hash must be supplied "
                "together"
            )
        try:
            require_sha256_or_none("--validation-run-key-digest", args.validation_run_key_digest)
            require_sha256_or_none("--validation-candidate-hash", args.validation_candidate_hash)
        except ValueError as exc:
            raise RunBacktestError(str(exc)) from exc
        result_dir = run_backtest(args.config, args.data, args.output, **kwargs)
    except RunBacktestCapitalSafetyIneligibleError as exc:
        return _handle_capital_safety_ineligible(
            exc,
            Path(args.output),
            validation_run_key_digest=args.validation_run_key_digest,
            validation_candidate_hash=args.validation_candidate_hash,
        )
    except RunBacktestError as exc:
        print(f"run_backtest refused: {exc}", file=sys.stderr)
        return 1
    print(result_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
