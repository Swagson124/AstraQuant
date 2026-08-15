from __future__ import annotations

import io
import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from tradebot.automation.model_runner import (
    ClaudeRunner,
    ModelEvidenceError,
    ModelQuotaError,
    ModelResultError,
    ModelTurnLimitError,
    validate_model_evidence,
)
from tradebot.automation.models import ModelBudget


def _require(condition: bool, message: str) -> None:
    if not condition:
        pytest.fail(message)


def _valid_result() -> dict[str, Any]:
    return {
        "outcome": "IMPLEMENTED",
        "changed_files": ["src/example.py"],
        "commands": [{"argv": ["pytest", "-q"], "exit_code": 0, "summary": "green"}],
        "assumptions": [],
        "unresolved_issues": [],
        "requested_next_state": "VERIFYING",
    }


def _assistant(message_id: str) -> str:
    return json.dumps(
        {
            "type": "assistant",
            "message": {
                "id": message_id,
                "usage": {"input_tokens": 2, "output_tokens": 3},
            },
        }
    )


def _success(
    *,
    structured: bool = True,
    usage: dict[str, Any] | None = None,
    is_error: bool = False,
    subtype: str = "success",
) -> str:
    payload: dict[str, Any] = {
        "type": "result",
        "subtype": subtype,
        "is_error": is_error,
        "total_cost_usd": 0.42,
        "usage": usage
        or {
            "input_tokens": 12,
            "output_tokens": 7,
            "cache_read_input_tokens": 4,
            "cache_creation_input_tokens": 5,
        },
    }
    if structured:
        payload["structured_output"] = _valid_result()
    return json.dumps(payload)


class _CapturingStdin:
    def __init__(self, *, fail_write: bool = False) -> None:
        self.value = ""
        self.closed = False
        self.fail_write = fail_write

    def write(self, value: str) -> int:
        if self.fail_write:
            raise BrokenPipeError("injected stdin failure")
        self.value += value
        return len(value)

    def close(self) -> None:
        self.closed = True


class _ExplodingStdout:
    def __iter__(self) -> _ExplodingStdout:
        return self

    def __next__(self) -> str:
        raise OSError("injected stdout failure")


class _FakeProcess:
    def __init__(
        self,
        lines: list[str],
        *,
        return_code: int = 0,
        timeout_after_terminate: bool = False,
        fail_stdin: bool = False,
        fail_stdout: bool = False,
    ) -> None:
        self.stdin = _CapturingStdin(fail_write=fail_stdin)
        self.stdout = (
            _ExplodingStdout()
            if fail_stdout
            else io.StringIO("".join(f"{line}\n" for line in lines))
        )
        self._return_code = return_code
        self.returncode: int | None = None
        self.terminated = False
        self.killed = False
        self.timeout_after_terminate = timeout_after_terminate

    def wait(self, timeout: float | None = None) -> int:
        if self.terminated and not self.killed and self.timeout_after_terminate:
            raise subprocess.TimeoutExpired("fake-claude", timeout or 5)
        del timeout
        self.returncode = self._return_code
        return self._return_code

    def terminate(self) -> None:
        self.terminated = True

    def kill(self) -> None:
        self.killed = True


class _PopenFactory:
    def __init__(
        self,
        lines: list[str],
        *,
        return_code: int = 0,
        stderr_text: str = "",
        on_launch: Any = None,
        timeout_after_terminate: bool = False,
        fail_stdin: bool = False,
        fail_stdout: bool = False,
    ) -> None:
        self.process = _FakeProcess(
            lines,
            return_code=return_code,
            timeout_after_terminate=timeout_after_terminate,
            fail_stdin=fail_stdin,
            fail_stdout=fail_stdout,
        )
        self.stderr_text = stderr_text
        self.on_launch = on_launch
        self.argv: list[str] | None = None
        self.kwargs: dict[str, Any] | None = None
        self.mcp_config: dict[str, Any] | None = None

    def __call__(self, argv: list[str], **kwargs: Any) -> _FakeProcess:
        self.argv = argv
        self.kwargs = kwargs
        mcp_path = Path(argv[argv.index("--mcp-config") + 1])
        self.mcp_config = json.loads(mcp_path.read_text(encoding="utf-8"))
        kwargs["stderr"].write(self.stderr_text)
        kwargs["stderr"].flush()
        if self.on_launch is not None:
            self.on_launch()
        return self.process


def _paths(tmp_path: Path) -> tuple[Path, Path, Path]:
    prompt = tmp_path / "prompt.md"
    prompt.write_text("Implement only the authorized slice.\n", encoding="utf-8")
    schema = tmp_path / "schema.json"
    schema.write_text(json.dumps({"type": "object"}), encoding="utf-8")
    return prompt, schema, tmp_path / "result.json"


def _budget(
    turns: int | None = 20,
    max_budget_usd: str | None = "2.00",
) -> ModelBudget:
    return ModelBudget(
        max_turns=turns,
        max_budget_usd=max_budget_usd,
        max_context_bytes=65_536,
    )


def test_success_uses_locked_down_cli_and_returns_usage(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    factory = _PopenFactory([_assistant("msg-1"), _success()])
    runner = ClaudeRunner(executable="fake-claude", popen_factory=factory)

    result, usage = runner.run(
        cwd=tmp_path,
        prompt_path=prompt,
        schema_path=schema,
        output_path=output,
        model="sonnet",
        effort="medium",
        budget=_budget(),
    )

    assert result.changed_files == ("src/example.py",)
    assert usage.turns == 1
    assert usage.input_tokens == 12
    assert usage.output_tokens == 7
    assert usage.cache_read_tokens == 4
    assert usage.cache_creation_tokens == 5
    assert str(usage.cost_usd) == "0.42"
    assert usage.started_at.tzinfo is UTC
    assert output.exists()
    evidence = validate_model_evidence(output)
    assert len(evidence.stdout_sha256) == 64
    assert len(evidence.stderr_sha256) == 64
    assert factory.argv is not None
    assert factory.argv[:2] == ["fake-claude", "-p"]
    for required in (
        "--verbose",
        "--safe-mode",
        "--strict-mcp-config",
        "--disable-slash-commands",
        "--no-chrome",
        "--no-session-persistence",
        "--max-budget-usd",
    ):
        assert required in factory.argv
    assert factory.argv[factory.argv.index("--tools") + 1] == "Read,Edit,Write,Bash,Glob,Grep"
    assert factory.argv[factory.argv.index("--permission-mode") + 1] == "auto"
    assert factory.mcp_config == {"mcpServers": {}}
    assert factory.kwargs is not None
    assert factory.kwargs["shell"] is False
    assert factory.kwargs["cwd"] == tmp_path
    environment = factory.kwargs["env"]
    assert not any(key.startswith("ALPACA_") for key in environment)
    _require(
        environment.get("CONTEXT_PACKET_MODE") == "1",
        "Claude child did not receive forced context packet mode",
    )
    submitted_prompt = factory.process.stdin.value
    assert "Do not run Git commands" in submitted_prompt
    assert "Do not access brokers or trading APIs" in submitted_prompt


def test_default_worker_cwd_is_prompt_directory(tmp_path: Path) -> None:
    prompt_dir = tmp_path / "prompt-root"
    prompt_dir.mkdir()
    prompt, schema, output = _paths(prompt_dir)
    factory = _PopenFactory([_assistant("msg-default-cwd"), _success()])

    ClaudeRunner(popen_factory=factory).run(
        prompt_path=prompt,
        schema_path=schema,
        output_path=output,
        model="sonnet",
        effort="medium",
        budget=_budget(),
    )

    assert factory.kwargs is not None
    assert factory.kwargs["cwd"] == prompt_dir


@pytest.mark.parametrize("invalid_kind", ["file", "missing"])
def test_invalid_worker_cwd_is_rejected_before_popen(tmp_path: Path, invalid_kind: str) -> None:
    prompt, schema, output = _paths(tmp_path)
    invalid = tmp_path / invalid_kind
    if invalid_kind == "file":
        invalid.write_text("not a directory\n", encoding="utf-8")
    factory = _PopenFactory([_success()])

    with pytest.raises(ModelResultError, match="worker cwd must be a real directory"):
        ClaudeRunner(popen_factory=factory).run(
            cwd=invalid,
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    assert factory.argv is None


def test_symlink_worker_cwd_is_rejected_before_popen(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    target = tmp_path / "target"
    target.mkdir()
    link = tmp_path / "link"
    try:
        link.symlink_to(target, target_is_directory=True)
    except OSError:
        pytest.skip("directory symlinks are unavailable")
    factory = _PopenFactory([_success()])

    with pytest.raises(ModelResultError, match="worker cwd must be a real directory"):
        ClaudeRunner(popen_factory=factory).run(
            cwd=link,
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    assert factory.argv is None


def test_twenty_distinct_assistant_messages_are_accepted(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    lines = [_assistant(f"msg-{index}") for index in range(20)] + [_success()]
    runner = ClaudeRunner(popen_factory=_PopenFactory(lines))

    _, usage = runner.run(
        prompt_path=prompt,
        schema_path=schema,
        output_path=output,
        model="sonnet",
        effort="high",
        budget=_budget(20),
    )

    assert usage.turns == 20


def test_uncapped_budget_accepts_more_turns_than_any_historical_numeric_cap(
    tmp_path: Path,
) -> None:
    prompt, schema, output = _paths(tmp_path)
    lines = [_assistant(f"msg-{index}") for index in range(25)] + [_success()]
    runner = ClaudeRunner(popen_factory=_PopenFactory(lines))

    _, usage = runner.run(
        prompt_path=prompt,
        schema_path=schema,
        output_path=output,
        model="sonnet",
        effort="high",
        budget=_budget(None),
    )

    assert usage.turns == 25


def test_provider_quota_only_budget_omits_cli_cost_flag_and_accepts_reported_cost(
    tmp_path: Path,
) -> None:
    prompt, schema, output = _paths(tmp_path)
    lines = [_assistant(f"msg-{index}") for index in range(25)] + [_success()]
    factory = _PopenFactory(lines)
    runner = ClaudeRunner(popen_factory=factory)

    _, usage = runner.run(
        prompt_path=prompt,
        schema_path=schema,
        output_path=output,
        model="sonnet",
        effort="high",
        budget=_budget(None, None),
    )

    assert usage.turns == 25
    assert str(usage.cost_usd) == "0.42"
    assert factory.argv is not None
    assert "--max-budget-usd" not in factory.argv


def test_provider_quota_only_budget_still_maps_provider_quota(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    retry_at = "2026-07-27T03:00:00Z"
    event = json.dumps(
        {
            "type": "result",
            "subtype": "error",
            "is_error": True,
            "result": "rate limit reached",
            "retry_at": retry_at,
        }
    )
    runner = ClaudeRunner(popen_factory=_PopenFactory([event], return_code=1))

    with pytest.raises(ModelQuotaError) as raised:
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="high",
            budget=_budget(None, None),
        )

    assert raised.value.retry_at == datetime(2026, 7, 27, 3, tzinfo=UTC)


def test_repeated_stream_events_for_one_message_count_once(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    lines = [_assistant("same"), _assistant("same"), _success()]
    runner = ClaudeRunner(popen_factory=_PopenFactory(lines))

    _, usage = runner.run(
        prompt_path=prompt,
        schema_path=schema,
        output_path=output,
        model="sonnet",
        effort="medium",
        budget=_budget(1),
    )

    assert usage.turns == 1


def test_twenty_first_assistant_message_terminates_child(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    lines = [_assistant(f"msg-{index}") for index in range(21)] + [_success()]
    factory = _PopenFactory(lines)
    runner = ClaudeRunner(popen_factory=factory)

    with pytest.raises(ModelTurnLimitError, match="20"):
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(20),
        )

    assert factory.process.terminated
    assert not output.exists()


def test_provider_quota_response_has_retry_time(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    retry_at = "2026-07-27T03:00:00Z"
    event = json.dumps(
        {
            "type": "result",
            "subtype": "error",
            "is_error": True,
            "result": "rate limit reached",
            "retry_at": retry_at,
        }
    )
    runner = ClaudeRunner(popen_factory=_PopenFactory([event], return_code=1))

    with pytest.raises(ModelQuotaError) as raised:
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    assert raised.value.retry_at == datetime(2026, 7, 27, 3, tzinfo=UTC)


def test_structured_nested_quota_error_is_recognized(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    event = json.dumps(
        {
            "type": "result",
            "subtype": "error",
            "is_error": True,
            "error": {
                "code": "rate_limit_error",
                "message": "capacity unavailable",
                "retry_at": "2026-07-27T04:00:00Z",
            },
        }
    )
    runner = ClaudeRunner(popen_factory=_PopenFactory([event], return_code=1))

    with pytest.raises(ModelQuotaError) as raised:
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    assert raised.value.retry_at == datetime(2026, 7, 27, 4, tzinfo=UTC)


def test_quota_evidence_is_archived_before_same_pass_retry(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    quota = ClaudeRunner(
        popen_factory=_PopenFactory(
            [
                json.dumps(
                    {
                        "type": "result",
                        "is_error": True,
                        "subtype": "rate_limit_error",
                    }
                )
            ]
        )
    )
    with pytest.raises(ModelQuotaError):
        quota.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    success = ClaudeRunner(popen_factory=_PopenFactory([_assistant("retry"), _success()]))
    result, _ = success.run(
        prompt_path=prompt,
        schema_path=schema,
        output_path=output,
        model="sonnet",
        effort="medium",
        budget=_budget(),
    )

    assert result.outcome.value == "IMPLEMENTED"
    archived = tmp_path / "attempts/result-attempt-1"
    assert (archived / "result.json.evidence.json").is_file()
    validate_model_evidence(archived / "result.json")


def test_non_quota_error_result_is_never_accepted(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    runner = ClaudeRunner(popen_factory=_PopenFactory([_success(is_error=True, subtype="error")]))

    with pytest.raises(ModelResultError, match="error result"):
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    assert not output.exists()


@pytest.mark.parametrize(
    ("lines", "return_code", "stderr_text", "match"),
    [
        (["not-json"], 0, "", "malformed"),
        ([_success(structured=False)], 0, "", "structured"),
        ([_assistant("msg-1")], 1, "worker crashed", "exit"),
    ],
)
def test_invalid_process_results_fail_closed(
    tmp_path: Path,
    lines: list[str],
    return_code: int,
    stderr_text: str,
    match: str,
) -> None:
    prompt, schema, output = _paths(tmp_path)
    runner = ClaudeRunner(
        popen_factory=_PopenFactory(
            lines,
            return_code=return_code,
            stderr_text=stderr_text,
        )
    )

    with pytest.raises(ModelResultError, match=match):
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    assert not output.exists()


def test_existing_output_prevents_process_launch(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    output.write_text("{}\n", encoding="utf-8")
    factory = _PopenFactory([_success()])
    runner = ClaudeRunner(popen_factory=factory)

    with pytest.raises(ModelResultError, match="existing"):
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    assert factory.argv is None


def test_output_created_during_call_is_not_overwritten(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)

    def create_racing_output() -> None:
        output.write_text("racer\n", encoding="utf-8")

    runner = ClaudeRunner(popen_factory=_PopenFactory([_success()], on_launch=create_racing_output))

    with pytest.raises(ModelResultError, match="persist"):
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    assert output.read_text(encoding="utf-8") == "racer\n"


def test_invalid_usage_leaves_no_structured_output(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    runner = ClaudeRunner(
        popen_factory=_PopenFactory([_success(usage={"input_tokens": "not-an-integer"})])
    )

    with pytest.raises(ModelResultError, match="usage"):
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    assert not output.exists()


def test_reported_cost_above_budget_leaves_no_structured_output(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    over_budget = json.loads(_success())
    over_budget["total_cost_usd"] = 2.01
    runner = ClaudeRunner(popen_factory=_PopenFactory([json.dumps(over_budget)]))

    with pytest.raises(ModelResultError, match="cost"):
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    assert not output.exists()


def test_tampered_raw_stream_fails_evidence_validation(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    runner = ClaudeRunner(popen_factory=_PopenFactory([_success()]))
    runner.run(
        prompt_path=prompt,
        schema_path=schema,
        output_path=output,
        model="sonnet",
        effort="medium",
        budget=_budget(),
    )
    raw_stdout = output.with_name(f"{output.name}.stdout.jsonl")
    raw_stdout.write_text("tampered\n", encoding="utf-8")

    with pytest.raises(ModelEvidenceError, match="stdout"):
        validate_model_evidence(output)


def test_turn_limit_kills_child_after_terminate_grace_expires(tmp_path: Path) -> None:
    prompt, schema, output = _paths(tmp_path)
    factory = _PopenFactory(
        [_assistant("one"), _assistant("two")],
        timeout_after_terminate=True,
    )
    runner = ClaudeRunner(popen_factory=factory)

    with pytest.raises(ModelTurnLimitError):
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(1),
        )

    assert factory.process.terminated
    assert factory.process.killed


@pytest.mark.parametrize("failure", ["stdin", "stdout"])
def test_stream_io_failure_reaps_child_and_records_evidence(
    tmp_path: Path,
    failure: str,
) -> None:
    prompt, schema, output = _paths(tmp_path)
    factory = _PopenFactory(
        [_success()],
        fail_stdin=failure == "stdin",
        fail_stdout=failure == "stdout",
    )
    runner = ClaudeRunner(popen_factory=factory)

    with pytest.raises(ModelResultError, match="I/O"):
        runner.run(
            prompt_path=prompt,
            schema_path=schema,
            output_path=output,
            model="sonnet",
            effort="medium",
            budget=_budget(),
        )

    assert factory.process.terminated
    validate_model_evidence(output)
