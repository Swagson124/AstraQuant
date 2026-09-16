"""Tests for tradebot.backtest.artifact_reader (Phase 9 Task 5)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tradebot.backtest.artifact_reader import (
    ArtifactIntegrityError,
    VerifiedBacktestArtifacts,
    read_verified_backtest_artifacts,
)
from tradebot.backtest.artifacts import BacktestArtifactWriter, BacktestRunProvenance
from tradebot.backtest.config import BacktestConfig
from tradebot.backtest.metrics import ControlActivationRecord, compare_strategies, compute_metrics
from tradebot.backtest.models import BacktestResult
from tradebot.core.config import DEFAULT_CONFIG_DIR, load_risk_config, load_settings

_VALID_RUN_ID = "a" * 64


def test_a5_legacy_output_is_unavailable_never_zero(tmp_path):
    run_dir = _write_run(tmp_path)
    assert (run_dir / "activity.json").is_file()
    payload = json.loads((run_dir / "activity.json").read_bytes())
    assert payload == {
        "schema_version": 1,
        "availability": "unavailable",
        "reason": "legacy_result_without_activity",
    }
    assert read_verified_backtest_artifacts(run_dir).result.activity is None


def _default_provenance() -> BacktestRunProvenance:
    return BacktestRunProvenance(
        settings=load_settings(DEFAULT_CONFIG_DIR),
        risk_config=load_risk_config(DEFAULT_CONFIG_DIR),
        strategy_configs=(),
    )


def _write_run(
    tmp_path: Path,
    output_dir_name: str = "out",
    *,
    control_activations: tuple[ControlActivationRecord, ...] = (),
) -> Path:
    output_dir = tmp_path / output_dir_name
    config = BacktestConfig()
    result = BacktestResult(
        config=config,
        equity_curve=(),
        execution_results=(),
        round_trip_trades=(),
        control_activations=control_activations,
    )
    metrics = compute_metrics(result)
    comparison = compare_strategies(metrics)
    writer = BacktestArtifactWriter(output_dir)
    writer.write(
        run_id=_VALID_RUN_ID,
        result=result,
        metrics=metrics,
        comparison=comparison,
        provenance=_default_provenance(),
    )
    return output_dir / _VALID_RUN_ID


class TestHappyPath:
    def test_reads_and_verifies_a_genuine_run(self, tmp_path: Path) -> None:
        run_dir = _write_run(tmp_path)

        verified = read_verified_backtest_artifacts(run_dir)

        assert isinstance(verified, VerifiedBacktestArtifacts)
        assert verified.run_id == _VALID_RUN_ID
        assert verified.result.round_trip_trades == ()
        assert verified.provenance == _default_provenance()

    def test_accepts_a_run_dir_relocated_to_a_different_path(self, tmp_path: Path) -> None:
        run_dir = _write_run(tmp_path, "out_a")
        other_run_dir = _write_run(tmp_path, "out_b")

        first = read_verified_backtest_artifacts(run_dir)
        second = read_verified_backtest_artifacts(other_run_dir)

        assert first.run_id == second.run_id
        assert first.result == second.result


class TestControlActivations:
    """Phase 9 Packet B focused Critical remediation: genuine
    RiskContextService-observed control activations round-trip through
    verification, and tampering with them is caught by the same
    checksum/structural-validation net every other artifact byte gets."""

    def _activation(self, **overrides) -> ControlActivationRecord:
        from datetime import UTC, datetime

        defaults = dict(
            control_epoch_id="epoch-1",
            control_type="daily_loss_breach",
            activated_at=datetime(2026, 6, 15, 14, 30, tzinfo=UTC),
            deactivated_at=None,
        )
        defaults.update(overrides)
        return ControlActivationRecord(**defaults)

    def test_genuine_activations_round_trip(self, tmp_path: Path) -> None:
        activation = self._activation()
        run_dir = _write_run(tmp_path, control_activations=(activation,))

        verified = read_verified_backtest_artifacts(run_dir)

        assert verified.metrics.control_activations == (activation,)

    def test_relocated_run_dir_still_verifies_activations_identically(self, tmp_path: Path) -> None:
        activation = self._activation()
        run_dir_a = _write_run(tmp_path, "out_a", control_activations=(activation,))
        run_dir_b = _write_run(tmp_path, "out_b", control_activations=(activation,))

        first = read_verified_backtest_artifacts(run_dir_a)
        second = read_verified_backtest_artifacts(run_dir_b)

        assert first.metrics.control_activations == second.metrics.control_activations

    def test_tampered_control_epoch_id_without_hash_update_fails_closed(
        self, tmp_path: Path
    ) -> None:
        """The exact same checksum tamper-detection net every other
        artifact byte already gets: mutating metrics.json's own
        control_activations content without recomputing manifest.json's
        recorded hash is caught."""
        run_dir = _write_run(tmp_path, control_activations=(self._activation(),))
        metrics_path = run_dir / "metrics.json"
        payload = json.loads(metrics_path.read_text(encoding="utf-8"))
        payload["control_activations"][0]["control_epoch_id"] = "forged-epoch"
        metrics_path.write_text(json.dumps(payload, sort_keys=True, separators=(",", ":")))

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)

    def test_forged_unsorted_activations_with_matching_hash_fails_structural_validation(
        self, tmp_path: Path
    ) -> None:
        """Even with manifest.json's recorded hash recomputed to match (so
        the checksum check alone would not catch it), a forged
        `control_activations` payload that violates `MetricsResult`'s own
        canonical-order invariant fails strict structural parsing."""
        import hashlib
        from datetime import timedelta

        activation_a = self._activation(control_epoch_id="epoch-a")
        activation_b = self._activation(
            control_epoch_id="epoch-b", activated_at=activation_a.activated_at + timedelta(hours=1)
        )
        run_dir = _write_run(tmp_path, control_activations=(activation_a, activation_b))
        metrics_path = run_dir / "metrics.json"
        payload = json.loads(metrics_path.read_text(encoding="utf-8"))
        payload["control_activations"] = list(reversed(payload["control_activations"]))
        forged_bytes = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        metrics_path.write_bytes(forged_bytes)

        manifest_path = run_dir / "manifest.json"
        manifest_payload = json.loads(manifest_path.read_text(encoding="utf-8"))
        for entry in manifest_payload["files"]:
            if entry["name"] == "metrics.json":
                entry["sha256"] = hashlib.sha256(forged_bytes).hexdigest()
        manifest_path.write_text(json.dumps(manifest_payload))

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)

    def test_tampering_the_independent_jsonl_artifact_without_hash_update_fails_closed(
        self, tmp_path: Path
    ) -> None:
        """Phase 9 Packet B v6a remediation, invariant (C):
        `control_activations.jsonl` is itself an independent, hash-bound
        artifact -- tampering it (not `metrics.json`) without recomputing
        `manifest.json`'s own recorded hash is caught exactly like every
        other artifact file."""
        run_dir = _write_run(tmp_path, control_activations=(self._activation(),))
        jsonl_path = run_dir / "control_activations.jsonl"
        payload = json.loads(jsonl_path.read_text(encoding="utf-8"))
        payload["control_epoch_id"] = "forged-epoch"
        jsonl_path.write_text(json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n")

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)

    def test_metrics_json_control_activations_disagreeing_with_the_jsonl_artifact_fails_closed(
        self, tmp_path: Path
    ) -> None:
        """Phase 9 Packet B v6a remediation, invariant (C): even with both
        files' own manifest hashes recomputed to match (so the checksum
        check alone would not catch it), `metrics.json`'s own
        `control_activations` can never disagree with the independent
        `control_activations.jsonl` artifact -- it is always recomputed
        from that source, never trusted as self-authenticating."""
        import hashlib

        activation = self._activation()
        run_dir = _write_run(tmp_path, control_activations=(activation,))

        metrics_path = run_dir / "metrics.json"
        metrics_payload = json.loads(metrics_path.read_text(encoding="utf-8"))
        metrics_payload["control_activations"] = []
        forged_metrics_bytes = json.dumps(
            metrics_payload, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        metrics_path.write_bytes(forged_metrics_bytes)

        manifest_path = run_dir / "manifest.json"
        manifest_payload = json.loads(manifest_path.read_text(encoding="utf-8"))
        for entry in manifest_payload["files"]:
            if entry["name"] == "metrics.json":
                entry["sha256"] = hashlib.sha256(forged_metrics_bytes).hexdigest()
        manifest_path.write_text(json.dumps(manifest_payload))

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)


class TestCorruptionFailsClosed:
    def test_corrupted_cached_payload_is_never_reused(self, tmp_path: Path) -> None:
        run_dir = _write_run(tmp_path)
        metrics_path = run_dir / "metrics.json"
        original = metrics_path.read_bytes()
        mutated = original[:-2] + b"9\n" if original.endswith(b"}\n") else original + b" "
        metrics_path.write_bytes(mutated if mutated != original else original + b" ")

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)

    def test_missing_manifest_fails_closed(self, tmp_path: Path) -> None:
        run_dir = _write_run(tmp_path)
        (run_dir / "manifest.json").unlink()

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)

    def test_missing_artifact_file_fails_closed(self, tmp_path: Path) -> None:
        run_dir = _write_run(tmp_path)
        (run_dir / "config.json").unlink()

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)

    def test_manifest_wrong_schema_version_fails_closed(self, tmp_path: Path) -> None:
        run_dir = _write_run(tmp_path)
        manifest_path = run_dir / "manifest.json"
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
        payload["schema_version"] = 999
        manifest_path.write_text(json.dumps(payload), encoding="utf-8")

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)

    def test_manifest_missing_file_entry_fails_closed(self, tmp_path: Path) -> None:
        run_dir = _write_run(tmp_path)
        manifest_path = run_dir / "manifest.json"
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
        payload["files"] = [f for f in payload["files"] if f["name"] != "provenance.json"]
        manifest_path.write_text(json.dumps(payload), encoding="utf-8")

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)

    def test_manifest_malformed_json_fails_closed(self, tmp_path: Path) -> None:
        run_dir = _write_run(tmp_path)
        (run_dir / "manifest.json").write_text("not json", encoding="utf-8")

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)

    def test_metrics_json_edited_to_a_still_valid_but_wrong_value_fails_closed(
        self, tmp_path: Path
    ) -> None:
        """A byte-for-byte-valid-JSON edit that changes a recorded figure
        (not merely corrupts JSON syntax) must also fail closed -- proving
        this module recomputes metrics rather than trusting the recorded
        checksum-consistent-but-substantively-wrong payload."""
        run_dir = _write_run(tmp_path)
        metrics_path = run_dir / "metrics.json"
        payload = json.loads(metrics_path.read_text(encoding="utf-8"))
        payload["trades"]["trade_count"] = 5
        metrics_path.write_text(json.dumps(payload, sort_keys=True, separators=(",", ":")))
        manifest_path = run_dir / "manifest.json"
        manifest_payload = json.loads(manifest_path.read_text(encoding="utf-8"))
        # Recompute the manifest's own recorded hash so this test isolates
        # the metrics-recomputation check, not the checksum check above.
        import hashlib

        for entry in manifest_payload["files"]:
            if entry["name"] == "metrics.json":
                entry["sha256"] = hashlib.sha256(metrics_path.read_bytes()).hexdigest()
        manifest_path.write_text(json.dumps(manifest_payload))

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)


class TestPathContainment:
    def test_rejects_run_dir_symlink(self, tmp_path: Path) -> None:
        real_run_dir = _write_run(tmp_path, "real")
        link = tmp_path / "link"
        try:
            link.symlink_to(real_run_dir, target_is_directory=True)
        except OSError:
            pytest.skip("symlink creation unavailable on this Windows host")

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(link)

    def test_rejects_nonexistent_run_dir(self, tmp_path: Path) -> None:
        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(tmp_path / "does-not-exist")

    def test_rejects_run_dir_that_is_a_file_not_a_directory(self, tmp_path: Path) -> None:
        not_a_dir = tmp_path / "file.txt"
        not_a_dir.write_text("x", encoding="utf-8")

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(not_a_dir)

    def test_rejects_artifact_file_that_is_itself_a_symlink_escaping_run_dir(
        self, tmp_path: Path
    ) -> None:
        run_dir = _write_run(tmp_path)
        outside_target = tmp_path / "outside-config.json"
        outside_target.write_text((run_dir / "config.json").read_text(encoding="utf-8"))
        config_path = run_dir / "config.json"
        config_path.unlink()
        try:
            config_path.symlink_to(outside_target)
        except OSError:
            pytest.skip("symlink creation unavailable on this Windows host")

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)

    def test_rejects_run_dir_with_a_mocked_reparse_point_ancestor(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Non-skipping, deterministic proof of reparse-point/junction-
        ancestor containment: reuses the exact monkeypatch pattern
        tests/backtest/test_dataset.py already established (mocking
        dataset._is_reparse_point) -- never a real symlink()/junction call
        gated behind host privilege that can silently skip."""
        import tradebot.backtest.dataset as dataset_module

        run_dir = _write_run(tmp_path)
        original = dataset_module._is_reparse_point

        def parent_is_reparse(path: Path) -> bool:
            return path == tmp_path or original(path)

        monkeypatch.setattr(dataset_module, "_is_reparse_point", parent_is_reparse)

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)

    def test_rejects_artifact_file_with_a_mocked_reparse_point_ancestor(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import tradebot.backtest.artifact_reader as artifact_reader_module
        import tradebot.backtest.dataset as dataset_module

        run_dir = _write_run(tmp_path)
        nested = run_dir / "nested"
        nested.mkdir()
        path = nested / "config.json"
        path.write_text((run_dir / "config.json").read_text(encoding="utf-8"), encoding="utf-8")
        original = dataset_module._is_reparse_point

        def nested_is_reparse(candidate: Path) -> bool:
            return candidate == nested or original(candidate)

        monkeypatch.setattr(dataset_module, "_is_reparse_point", nested_is_reparse)

        with pytest.raises(ArtifactIntegrityError):
            artifact_reader_module._checked_file(run_dir, path)

    def test_rejects_run_dir_that_resolves_to_a_unc_path(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Non-skipping, deterministic proof of UNC-escape containment:
        reuses test_dataset.py's own `Path.resolve` monkeypatch pattern."""
        run_dir = _write_run(tmp_path)
        unc = Path(r"\\server\share\runs")

        original_resolve = Path.resolve

        def _resolve_to_unc(self: Path, strict: bool = True) -> Path:
            if self == run_dir:
                return unc
            return original_resolve(self, strict=strict)

        monkeypatch.setattr(Path, "resolve", _resolve_to_unc)
        monkeypatch.setattr(Path, "is_dir", lambda self: True)

        with pytest.raises(ArtifactIntegrityError):
            read_verified_backtest_artifacts(run_dir)
