from __future__ import annotations

import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from tradebot.automation.artifacts import (
    ArtifactConflictError,
    ArtifactContentError,
    ArtifactError,
    append_usage_record,
    build_human_request,
    write_cowork_audit_bundle,
    write_final_result,
    write_human_request,
)
from tradebot.automation.models import (
    CoworkAuditBundle,
    CoworkVerdict,
    FinalResult,
    GateReport,
    ReviewVerdict,
    UsageRecord,
)

UTC_NOW = datetime(2026, 7, 27, 2, 0, tzinfo=UTC)
HASH_A = "a" * 64
HASH_B = "b" * 64


def _bundle(*, manifest_sha256: str = HASH_A) -> CoworkAuditBundle:
    return CoworkAuditBundle(
        schema_version=1,
        slice_id="phase-7b-slice-4",
        manifest_sha256=manifest_sha256,
        baseline_commit="9b628d5",
        candidate_commit="fbee3da",
        requirements=("Signal evidence is canonical.",),
        invariants=("No broker operation occurs.",),
        changed_files=("src/example.py",),
        gate_report=GateReport(
            manifest_sha256=manifest_sha256,
            passed=True,
            commands=(),
        ),
        codex_reviews=(
            ReviewVerdict(
                decision="APPROVE",
                candidate_digest=HASH_B,
                findings=(),
            ),
        ),
        prior_rejections=(),
        carry_forwards=(),
        requested_verdicts=("APPROVE", "REVISE", "HUMAN_REQUIRED"),
        cowork_verdict_schema=CoworkVerdict.model_json_schema(mode="validation"),
        generated_at=UTC_NOW,
    )


def _usage() -> UsageRecord:
    return UsageRecord(
        participant="claude",
        model="sonnet",
        effort="medium",
        turns=4,
        input_tokens=100,
        output_tokens=50,
        cost_usd="0.10",
        started_at=UTC_NOW,
        completed_at=UTC_NOW,
        packet_sha256=HASH_A,
        result_sha256=HASH_B,
    )


def test_cowork_bundle_is_canonical_and_replay_identical(tmp_path: Path) -> None:
    bundle = _bundle()

    first = write_cowork_audit_bundle(tmp_path, bundle)
    before = first.read_bytes()
    second = write_cowork_audit_bundle(tmp_path, bundle)

    assert first == second
    assert second.read_bytes() == before
    assert before.endswith(b"\n")
    assert json.loads(before)["manifest_sha256"] == HASH_A


def test_different_manifest_cannot_overwrite_cowork_bundle(tmp_path: Path) -> None:
    write_cowork_audit_bundle(tmp_path, _bundle())

    with pytest.raises(ArtifactConflictError, match="overwrite"):
        write_cowork_audit_bundle(tmp_path, _bundle(manifest_sha256=HASH_B))


def test_cowork_bundle_rejects_nested_manifest_hash_disagreement(
    tmp_path: Path,
) -> None:
    bundle = _bundle()
    mismatched = bundle.model_copy(
        update={"gate_report": bundle.gate_report.model_copy(update={"manifest_sha256": HASH_B})}
    )

    with pytest.raises(ArtifactContentError, match="manifest"):
        write_cowork_audit_bundle(tmp_path, mismatched)

    assert not (tmp_path / "reports/agent-loop/phase-7b-slice-4/cowork-audit.json").exists()


def test_final_result_uses_exact_tracked_path(tmp_path: Path) -> None:
    result = FinalResult(
        schema_version=1,
        slice_id="phase-7b-slice-4",
        manifest_sha256=HASH_A,
        terminal_state="APPROVED",
        candidate_commit="fbee3da",
        cowork_verdict=None,
        completed_at=UTC_NOW,
    )

    path = write_final_result(tmp_path, result)

    assert path == (tmp_path / "reports/agent-loop/phase-7b-slice-4/final-result.json")


def test_final_result_atomic_publish_failure_leaves_no_destination(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result = FinalResult(
        schema_version=1,
        slice_id="phase-7b-slice-4",
        manifest_sha256=HASH_A,
        terminal_state="APPROVED",
        candidate_commit="fbee3da",
        cowork_verdict=None,
        completed_at=UTC_NOW,
    )
    path = tmp_path / "reports/agent-loop/phase-7b-slice-4/final-result.json"

    with monkeypatch.context() as patch:
        patch.setattr(
            "tradebot.automation.artifacts.os.link",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("publish interrupted")),
        )
        with pytest.raises(ArtifactError, match="atomically publish"):
            write_final_result(tmp_path, result)

    assert not path.exists()
    assert write_final_result(tmp_path, result) == path


def test_final_result_rejects_cowork_candidate_mismatch() -> None:
    verdict = CoworkVerdict(
        decision="APPROVE",
        candidate_commit="abcdef0",
        findings=(),
    )

    with pytest.raises(ValidationError, match="candidate"):
        FinalResult(
            schema_version=1,
            slice_id="phase-7b-slice-4",
            manifest_sha256=HASH_A,
            terminal_state="APPROVED",
            candidate_commit="fbee3da",
            cowork_verdict=verdict,
            completed_at=UTC_NOW,
        )


def test_usage_jsonl_append_is_idempotent(tmp_path: Path) -> None:
    usage = _usage()

    path = append_usage_record(tmp_path, "phase-7b-slice-4", usage)
    append_usage_record(tmp_path, "phase-7b-slice-4", usage)

    assert len(path.read_text(encoding="utf-8").splitlines()) == 1


def test_concurrent_usage_replays_append_exactly_once(tmp_path: Path) -> None:
    usage = _usage()

    with ThreadPoolExecutor(max_workers=8) as pool:
        paths = list(
            pool.map(
                lambda _: append_usage_record(
                    tmp_path,
                    "phase-7b-slice-4",
                    usage,
                ),
                range(16),
            )
        )

    assert len(paths[0].read_text(encoding="utf-8").splitlines()) == 1


def test_usage_lock_recovers_after_owner_process_crashes(tmp_path: Path) -> None:
    lock = tmp_path / ".agent-loop/phase-7b-slice-4/.usage.lock"
    marker = tmp_path / "lock-acquired"
    lock.parent.mkdir(parents=True)
    script = (
        "import os\n"
        "from pathlib import Path\n"
        "from tradebot.automation.artifacts import _exclusive_lock\n"
        f"with _exclusive_lock(Path({str(lock)!r})):\n"
        f"    Path({str(marker)!r}).write_text('yes', encoding='utf-8')\n"
        "    os._exit(0)\n"
    )
    subprocess.run([sys.executable, "-c", script], check=True)
    assert marker.exists()

    path = append_usage_record(tmp_path, "phase-7b-slice-4", _usage())

    assert len(path.read_text(encoding="utf-8").splitlines()) == 1


def test_usage_symlink_introduced_after_initial_check_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import tradebot.automation.artifacts as artifacts

    usage_path = tmp_path / ".agent-loop/phase-7b-slice-4/usage.jsonl"
    target = tmp_path / "outside.jsonl"
    target.write_text("unchanged\n", encoding="utf-8")
    real_lock = artifacts._exclusive_lock

    @contextmanager
    def racing_lock(path: Path):
        with real_lock(path):
            try:
                usage_path.symlink_to(target)
            except OSError:
                pytest.skip("symlink creation is unavailable")
            yield

    monkeypatch.setattr(artifacts, "_exclusive_lock", racing_lock)

    with pytest.raises(artifacts.ArtifactError, match="symlink"):
        append_usage_record(tmp_path, "phase-7b-slice-4", _usage())

    assert target.read_text(encoding="utf-8") == "unchanged\n"


def test_human_request_is_complete_phone_friendly_and_canonical(tmp_path: Path) -> None:
    request = build_human_request(
        blocker="Cowork audit submission requires Mark.",
        recommendation="Submit the generated bundle to Cowork.",
        alternative="Pause the pipeline.",
        recommendation_risk="Uses a small amount of Cowork quota.",
        alternative_risk="Delays independent approval.",
        target="phase-7b-slice-4",
        approve_response="approve phase-7b-slice-4 audit",
        disapprove_response="disapprove phase-7b-slice-4 audit",
    )

    path = write_human_request(tmp_path, "phase-7b-slice-4", request)
    payload = json.loads(path.read_bytes())

    assert payload["accepted_responses"] == [
        "approve phase-7b-slice-4 audit",
        "disapprove phase-7b-slice-4 audit",
    ]
    assert all(payload[field] for field in payload)
    assert path == tmp_path / ".agent-loop/phase-7b-slice-4/human-request.json"


def test_generated_artifacts_have_no_secret_fields(tmp_path: Path) -> None:
    paths = [
        write_cowork_audit_bundle(tmp_path, _bundle()),
        append_usage_record(tmp_path, "phase-7b-slice-4", _usage()),
    ]
    forbidden = {"secret", "password", "token", "api_key", "alpaca_key"}

    for path in paths:
        text = path.read_text(encoding="utf-8").casefold()
        assert not any(f'"{name}"' in text for name in forbidden)


@pytest.mark.parametrize(
    "model",
    ["ALPACA_SECRET_KEY=real-secret", "x" * 4_097],
)
def test_unsafe_usage_content_is_rejected(tmp_path: Path, model: str) -> None:
    usage = _usage().model_copy(update={"model": model})

    with pytest.raises(ArtifactContentError):
        append_usage_record(tmp_path, "phase-7b-slice-4", usage)


@pytest.mark.parametrize(
    "unsafe_text",
    [
        "ALPACA_SECRET_KEY=real-secret-value",
        "Bearer abcdefghijklmnopqrstuvwxyz",
        "internal chain of thought: hidden reasoning",
        "raw stdout: thousands of unbounded lines",
        "x" * 4_097,
    ],
)
def test_unsafe_or_unbounded_bundle_content_is_rejected(
    tmp_path: Path,
    unsafe_text: str,
) -> None:
    bundle = _bundle().model_copy(update={"requirements": (unsafe_text,)})

    with pytest.raises(ArtifactContentError):
        write_cowork_audit_bundle(tmp_path, bundle)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("blocker", "   "),
        ("recommendation", "x" * 481),
        ("approve_response", "yes"),
        ("disapprove_response", "approve same target"),
    ],
)
def test_human_request_rejects_unusable_phone_fields(
    field: str,
    value: str,
) -> None:
    kwargs = {
        "blocker": "Cowork audit requires Mark.",
        "recommendation": "Submit the audit bundle.",
        "alternative": "Pause.",
        "recommendation_risk": "Consumes Cowork quota.",
        "alternative_risk": "Delays approval.",
        "target": "phase-7b-slice-4",
        "approve_response": "approve phase-7b-slice-4 audit",
        "disapprove_response": "disapprove phase-7b-slice-4 audit",
    }
    kwargs[field] = value

    with pytest.raises(ArtifactContentError):
        build_human_request(**kwargs)


def test_direct_human_request_with_noncanonical_whitespace_is_rejected(
    tmp_path: Path,
) -> None:
    request = build_human_request(
        blocker="Cowork audit requires Mark.",
        recommendation="Submit the audit bundle.",
        alternative="Pause.",
        recommendation_risk="Consumes Cowork quota.",
        alternative_risk="Delays approval.",
        target="phase-7b-slice-4",
        approve_response="approve phase-7b-slice-4 audit",
        disapprove_response="disapprove phase-7b-slice-4 audit",
    ).model_copy(update={"blocker": " Cowork audit requires Mark. "})

    with pytest.raises(ArtifactContentError, match="whitespace"):
        write_human_request(tmp_path, "phase-7b-slice-4", request)
