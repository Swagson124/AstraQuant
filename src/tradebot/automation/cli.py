"""One-transition CLI for the autonomous slice supervisor."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from tradebot.automation.context import ContextPacketError
from tradebot.automation.git_guard import GitGuardError
from tradebot.automation.model_runner import ClaudeRunner, ModelQuotaError, ModelRunnerError
from tradebot.automation.models import ProjectRecord, SliceManifest
from tradebot.automation.rehearsal import run_token_free_rehearsal
from tradebot.automation.state_store import StateStoreError
from tradebot.automation.supervisor import (
    ActionKind,
    EvidenceIngestError,
    ProjectSupervisor,
    SupervisorError,
    advance_project_record,
    ingest_project_plan,
)

EXIT_BY_ACTION = {
    ActionKind.CODEX_PLAN_REQUIRED: 10,
    ActionKind.CODEX_REVIEW_REQUIRED: 10,
    ActionKind.COWORK_REQUIRED: 11,
    ActionKind.HUMAN_REQUIRED: 12,
    ActionKind.WAIT_UNTIL: 13,
    ActionKind.BLOCKED: 14,
}


def _print(payload: Any) -> None:
    if hasattr(payload, "model_dump"):
        payload = payload.model_dump(mode="json")
    print(json.dumps(payload, sort_keys=True, separators=(",", ":")))


def _manifest(path: Path) -> SliceManifest:
    return SliceManifest.model_validate_json(path.read_text(encoding="utf-8"))


def _is_reparse_point(path: Path) -> bool:
    """Return whether ``path`` is a Windows reparse point, including junctions.

    ``Path.is_junction`` is unavailable on Python 3.11, which this project
    supports. ``st_file_attributes`` is exposed by Windows ``lstat`` on all
    supported Python versions; 0x400 is ``FILE_ATTRIBUTE_REPARSE_POINT``.
    """
    try:
        attributes = path.lstat().st_file_attributes
    except (AttributeError, OSError):
        return False
    return bool(attributes & 0x400)


def _supervisor(args: argparse.Namespace) -> ProjectSupervisor:
    raw_repo = Path(args.repo)
    if raw_repo.is_symlink() or _is_reparse_point(raw_repo) or not raw_repo.is_dir():
        raise ValueError(f"repository path must be a real directory: {raw_repo}")
    return ProjectSupervisor(raw_repo.resolve(strict=True), _manifest(Path(args.manifest)))


def _add_manifest(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--manifest", required=True)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="tradebot-agent-loop")
    parser.add_argument("--repo", default=".")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("init", "step", "run-gates", "status", "prepare-context"):
        command = commands.add_parser(name)
        _add_manifest(command)
    for name, option in (
        ("ingest-claude", "--result"),
        ("ingest-review", "--verdict"),
        ("ingest-cowork", "--verdict"),
    ):
        command = commands.add_parser(name)
        _add_manifest(command)
        command.add_argument(option, required=True)
    dry_run = commands.add_parser("dry-run")
    dry_run.add_argument("--fixtures", required=True)
    commands.add_parser("project-step")
    ingest_plan = commands.add_parser("ingest-project-plan")
    ingest_plan.add_argument("--plan", required=True)
    run_claude = commands.add_parser("run-claude")
    _add_manifest(run_claude)
    return parser


def _dry_run(path: Path) -> dict[str, Any]:
    fixture = json.loads(path.read_text(encoding="utf-8"))
    with tempfile.TemporaryDirectory(prefix="tradebot-agent-loop-rehearsal-") as directory:
        return run_token_free_rehearsal(Path(directory), fixture)


def _run(args: argparse.Namespace) -> tuple[Any, int]:
    if args.command == "dry-run":
        return _dry_run(Path(args.fixtures)), 0
    if args.command == "project-step":
        project_path = Path(args.repo) / ".agent-loop/project-state.json"
        project = ProjectRecord.model_validate_json(project_path.read_text(encoding="utf-8"))
        advanced, action = advance_project_record(Path(args.repo), project)
        return {
            "action": action.value,
            "project": advanced.model_dump(mode="json"),
        }, EXIT_BY_ACTION.get(action, 0)
    if args.command == "ingest-project-plan":
        project_path = Path(args.repo) / ".agent-loop/project-state.json"
        project = ProjectRecord.model_validate_json(project_path.read_text(encoding="utf-8"))
        updated = ingest_project_plan(Path(args.repo), project, Path(args.plan))
        return updated, 0
    supervisor = _supervisor(args)
    if args.command == "prepare-context":
        return supervisor.prepare_context(), 0
    if args.command == "init":
        return supervisor.initialize(), 0
    if args.command == "status":
        return supervisor.status(), 0
    if args.command == "step":
        action = supervisor.advance_once()
        return action, EXIT_BY_ACTION.get(action.kind, 0)
    if args.command == "run-gates":
        action = supervisor.run_gates()
        if supervisor.status().current_state.value == "REMEDIATING":
            return action, 6
        return action, EXIT_BY_ACTION.get(action.kind, 0)
    if args.command == "ingest-claude":
        return supervisor.ingest_claude(Path(args.result)), 0
    if args.command == "ingest-review":
        return supervisor.ingest_codex(Path(args.verdict)), 0
    if args.command == "ingest-cowork":
        return supervisor.ingest_cowork(Path(args.verdict)), 0
    if args.command == "run-claude":
        spec = supervisor.prepare_claude_call()
        try:
            _, usage = ClaudeRunner().run(
                cwd=supervisor.repo,
                prompt_path=spec.prompt_path,
                schema_path=spec.schema_path,
                output_path=spec.output_path,
                model=spec.model,
                effort=spec.effort,
                budget=spec.budget,
            )
        except ModelQuotaError as exc:
            if exc.retry_at is None:
                raise
            return supervisor.pause_for_quota(exc.retry_at), 13
        return supervisor.ingest_claude(spec.output_path, usage=usage), 0
    raise AssertionError(f"unhandled command: {args.command}")


def main(argv: list[str] | None = None) -> int:
    """Print one compact JSON response and return a stable exit code."""
    try:
        args = _parser().parse_args(argv)
        payload, code = _run(args)
        _print(payload)
        return code
    except (OSError, ValueError, ValidationError, json.JSONDecodeError) as exc:
        _print({"error": "schema_or_manifest", "message": str(exc)})
        return 3
    except StateStoreError as exc:
        _print({"error": "forbidden_transition", "message": str(exc)})
        return 4
    except GitGuardError as exc:
        _print({"error": "git_safety", "message": str(exc)})
        return 5
    except (EvidenceIngestError, ModelRunnerError) as exc:
        _print({"error": "invalid_evidence", "message": str(exc)})
        return 3
    except (ContextPacketError, SupervisorError) as exc:
        _print({"error": "automation_failure", "message": str(exc)})
        return 14


if __name__ == "__main__":
    sys.exit(main())
