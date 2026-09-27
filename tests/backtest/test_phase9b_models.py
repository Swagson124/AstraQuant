from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal, localcontext
from pathlib import Path

import pytest
from pydantic import TypeAdapter, ValidationError

from tradebot.backtest.phase9b_models import (
    Phase9BCandidate,
    Phase9BDatasetFile,
    Phase9BDatasetManifest,
    Phase9BDisposition,
    Phase9BEpisode,
    Phase9BFamily,
    Phase9BFoldMetrics,
    Phase9BInnerFold,
    Phase9BInterval,
    Phase9BOperation,
    Phase9BOuterFold,
    Phase9BPolicy,
    Phase9BPrimaryClassification,
    Phase9BProfitFactor,
    Phase9BRunKey,
    Phase9BRunReceipt,
    Phase9BRunRole,
    Phase9BSelection,
    Phase9BTrialRecord,
)
from tradebot.backtest.phase9b_policy import (
    build_candidate_registry,
    immediate_neighbor_ids,
    load_phase9b_policy,
)

MODEL_TYPES = (
    Phase9BPolicy,
    Phase9BCandidate,
    Phase9BInterval,
    Phase9BOuterFold,
    Phase9BInnerFold,
    Phase9BDatasetFile,
    Phase9BDatasetManifest,
    Phase9BRunKey,
    Phase9BTrialRecord,
    Phase9BRunReceipt,
    Phase9BProfitFactor,
    Phase9BEpisode,
    Phase9BFoldMetrics,
    Phase9BSelection,
    Phase9BDisposition,
)


def utc(value: str) -> datetime:
    return datetime.fromisoformat(f"{value}T00:00:00+00:00")


def committed_policy() -> Phase9BPolicy:
    return load_phase9b_policy(Path("config/phase9b_spy_redesign.yaml"))


def registry() -> tuple[Phase9BCandidate, ...]:
    return build_candidate_registry(committed_policy())


def candidate(candidate_id: str) -> Phase9BCandidate:
    return next(item for item in registry() if item.candidate_id == candidate_id)


def test_enum_values_are_exact() -> None:
    assert tuple(item.value for item in Phase9BOperation) == (
        "CUSTODY_PREFLIGHT",
        "CUSTODY_MANIFEST_VALIDATE",
        "CUSTODY_OPEN_RAW",
        "CUSTODY_SEAL_MANIFEST",
        "REVIEW_IMPLEMENTATION",
        "PREFLIGHT",
        "SEAL",
        "RUN_INNER",
        "SEAL_SELECTIONS",
        "RUN_OUTER",
        "REPORT",
        "LEDGER_APPEND",
        "RECEIPT_READ",
        "RECEIPT_BOUND_FILES",
        "CACHE_READ",
        "RUN",
        "REVIEW_EVIDENCE",
    )
    assert tuple(item.value for item in Phase9BFamily) == ("B0", "H1", "H2")
    assert tuple(item.value for item in Phase9BRunRole) == (
        "inner",
        "outer",
        "neighbor",
        "baseline",
        "diagnostic",
    )
    assert tuple(item.value for item in Phase9BPrimaryClassification) == (
        "BLOCKED_AUTHORITY",
        "INVALID_CONTAMINATION",
        "BLOCKED_DATA_ISOLATION",
        "INVALID_PROVENANCE",
        "INVALID_ENGINE_OR_EVIDENCE",
        "INCOMPLETE_EXECUTION",
        "REJECT_WARMUP",
        "REJECT_INNER_SELECTION",
        "REJECT_SAMPLE_SIZE",
        "REJECT_ECONOMICS",
        "REJECT_DRAWDOWN",
        "REJECT_NEIGHBOR_STABILITY",
        "REJECT_RISK_VISIBILITY",
        "DEVELOPMENT_SUPPORTED_PENDING_REVIEW",
    )
    with pytest.raises(ValidationError):
        TypeAdapter(Phase9BOperation).validate_python("UNKNOWN")


@pytest.mark.parametrize("model_type", MODEL_TYPES)
def test_every_phase9b_model_has_the_strict_frozen_contract(model_type: type[object]) -> None:
    assert model_type.model_config["frozen"] is True
    assert model_type.model_config["extra"] == "forbid"
    assert model_type.model_config["revalidate_instances"] == "always"


def test_models_are_frozen_and_reject_unknown_fields() -> None:
    interval = Phase9BInterval(start=utc("2021-01-04"), end=utc("2021-01-05"))
    with pytest.raises(ValidationError):
        interval.start = utc("2021-01-03")
    with pytest.raises(ValidationError):
        Phase9BInterval.model_validate(
            {
                "start": utc("2021-01-04"),
                "end": utc("2021-01-05"),
                "unreviewed": True,
            }
        )


def test_nested_mapping_fields_are_immutable_after_validation() -> None:
    policy = committed_policy()
    dataset_file = Phase9BDatasetFile(
        relative_path="data/spy.jsonl",
        byte_length=1,
        content_sha256="a" * 64,
        row_count=1,
        complete_row_count=1,
        partial_row_count=0,
        first_timestamp=utc("2021-01-04"),
        last_timestamp=utc("2021-01-04"),
        symbol="SPY",
        timeframe="15min",
        provenance={"provider": "sealed-local"},
    )
    manifest = Phase9BDatasetManifest(
        schema_version=1,
        symbol="SPY",
        timeframe="15min",
        start=utc("2021-01-04"),
        end=utc("2025-08-01"),
        files=(dataset_file,),
        allowed_relative_paths=("data/spy.jsonl",),
        adjustment_lineage={"status": "known_nonconflicting"},
        calendar_identity={"name": "XNYS"},
        coverage={"expected_count": 1},
        excluded_partial_bars=({"identity": {"symbol": "SPY"}},),
        custody_authority_sha256="b" * 64,
    )
    mutations = (
        (policy.instrument_dispositions, "SPY", "frozen"),
        (dataset_file.provenance, "provider", "changed"),
        (manifest.adjustment_lineage, "status", "changed"),
        (manifest.calendar_identity, "name", "changed"),
        (manifest.coverage, "expected_count", 2),
        (manifest.excluded_partial_bars[0], "identity", {"symbol": "QQQ"}),
        (manifest.excluded_partial_bars[0]["identity"], "symbol", "QQQ"),
    )
    for mapping, key, value in mutations:
        with pytest.raises(TypeError):
            mapping[key] = value


def complete_schema_payload(model_type: type[object]) -> dict[str, object]:
    if model_type is Phase9BPolicy:
        return committed_policy().model_dump(mode="python")

    dataset_file = Phase9BDatasetFile(
        relative_path="data/spy.jsonl",
        byte_length=1,
        content_sha256="a" * 64,
        row_count=1,
        complete_row_count=1,
        partial_row_count=0,
        first_timestamp=utc("2021-01-04"),
        last_timestamp=utc("2021-01-04"),
        symbol="SPY",
        timeframe="15min",
        provenance={"provider": "sealed-local"},
    )
    manifest = Phase9BDatasetManifest(
        schema_version=1,
        symbol="SPY",
        timeframe="15min",
        start=utc("2021-01-04"),
        end=utc("2025-08-01"),
        files=(dataset_file,),
        allowed_relative_paths=("data/spy.jsonl",),
        adjustment_lineage={"status": "known_nonconflicting"},
        calendar_identity={"name": "XNYS"},
        coverage={"expected_count": 1},
        excluded_partial_bars=(),
        custody_authority_sha256="b" * 64,
    )
    if model_type is Phase9BDatasetManifest:
        return manifest.model_dump(mode="python")

    fold = Phase9BOuterFold(
        fold_id="O1",
        training=Phase9BInterval(start=utc("2021-01-04"), end=utc("2022-08-01")),
        score=Phase9BInterval(start=utc("2022-08-01"), end=utc("2023-02-01")),
    )
    run_key = Phase9BRunKey(
        schema_version=1,
        namespace="phase9b-spy-redesign-v1",
        policy_sha256="c" * 64,
        plan_sha256="d" * 64,
        candidate=candidate("H1-L008-R1"),
        code_closure_sha256="e" * 64,
        engine_sha256="f" * 64,
        risk_sha256="1" * 64,
        config_sha256="2" * 64,
        cost_sha256="3" * 64,
        dataset_sha256="4" * 64,
        transform_sha256="5" * 64,
        calendar_sha256="6" * 64,
        fold=fold,
        role="outer",
        cost_multiplier=1,
        environment_sha256="7" * 64,
        seed=0,
        digest="8" * 64,
    )
    if model_type is Phase9BRunKey:
        return run_key.model_dump(mode="python")

    if model_type is Phase9BTrialRecord:
        return Phase9BTrialRecord(
            schema_version=1,
            run_key=run_key,
            attempt_id="attempt-0001",
            parent_retry_id=None,
            creation_reason="preregistered",
            selection_visible=False,
            result="not_run",
            primary_classification="INCOMPLETE_EXECUTION",
            failure_reasons=(),
            artifact_sha256s=(),
            disposition="preserve",
        ).model_dump(mode="python")

    if model_type is Phase9BRunReceipt:
        return Phase9BRunReceipt(
            schema_version=1,
            run_key=run_key,
            attempt_id="attempt-0001",
            output_files=(),
            status="complete",
        ).model_dump(mode="python")

    pytest.fail(f"unhandled schema-bearing model: {model_type!r}")


@pytest.mark.parametrize(
    "model_type",
    (
        Phase9BPolicy,
        Phase9BDatasetManifest,
        Phase9BRunKey,
        Phase9BTrialRecord,
        Phase9BRunReceipt,
    ),
)
@pytest.mark.parametrize("bad", (True, 1.0))
def test_every_schema_version_rejects_bool_and_float(model_type: type[object], bad: object) -> None:
    payload = complete_schema_payload(model_type)
    model_type.model_validate(payload)
    with pytest.raises(ValidationError, match="schema_version"):
        model_type.model_validate(payload | {"schema_version": bad})


@pytest.mark.parametrize(
    "start,end",
    (
        (datetime(2021, 1, 4), utc("2021-01-05")),
        (utc("2021-01-04"), datetime(2021, 1, 5)),
        (
            datetime(2021, 1, 4, tzinfo=timezone(timedelta(hours=1))),
            utc("2021-01-05"),
        ),
        (utc("2021-01-05"), utc("2021-01-05")),
        (utc("2021-01-06"), utc("2021-01-05")),
    ),
)
def test_intervals_require_ordered_utc_boundaries(start: datetime, end: datetime) -> None:
    with pytest.raises(ValidationError):
        Phase9BInterval(start=start, end=end)


def test_profit_factor_is_tagged_and_finite() -> None:
    assert Phase9BProfitFactor(kind="finite", value=Decimal("1.2")).value == Decimal("1.2")
    assert Phase9BProfitFactor(kind="positive_infinity", value=None).value is None
    assert Phase9BProfitFactor(kind="undefined", value=None).value is None
    for payload in (
        {"kind": "finite", "value": None},
        {"kind": "finite", "value": "NaN"},
        {"kind": "finite", "value": "Infinity"},
        {"kind": "positive_infinity", "value": "1"},
        {"kind": "undefined", "value": "0"},
    ):
        with pytest.raises(ValidationError):
            Phase9BProfitFactor.model_validate(payload)


def test_candidate_parameter_vocabulary_is_canonical_and_aliases_fail() -> None:
    items = registry()
    assert all(
        tuple(dict(item.parameters)) == ("lifetime_bars", "neutral_rearm_bars")
        for item in items
        if item.family is Phase9BFamily.H1
    )
    assert all(
        tuple(dict(item.parameters)) == ("entry_threshold", "window")
        for item in items
        if item.family is Phase9BFamily.H2
    )
    invalid = (
        ("H1-L008-R1", "H1", (("lifetime", "8"), ("neutral_rearm_bars", "1"))),
        ("H2-N020-K100", "H2", (("threshold", "1.0"), ("window", "20"))),
        ("H1-L008-R1", "H1", (("neutral_rearm_bars", "1"), ("lifetime_bars", "8"))),
        ("H2-N020-K100", "H2", (("entry_threshold", "1"), ("window", "20"))),
    )
    for candidate_id, family, parameters in invalid:
        with pytest.raises(ValidationError):
            Phase9BCandidate(
                candidate_id=candidate_id,
                family=family,
                parameters=parameters,
            )


def test_candidate_registry_is_exact_and_ordered() -> None:
    items = registry()
    assert len(items) == len({item.candidate_id for item in items}) == 19
    assert tuple(item.candidate_id for item in items) == (
        "B0",
        *(f"H1-L{lifetime:03d}-R{rearm}" for lifetime in (8, 16, 32) for rearm in (1, 2, 3)),
        *(f"H2-N{window:03d}-K{code}" for window in (20, 40, 80) for code in (100, 150, 200)),
    )
    assert items[0].parameters == ()


@pytest.mark.parametrize("precision", (1, 2))
def test_candidate_ids_and_neighbors_ignore_ambient_decimal_precision(precision: int) -> None:
    expected_ids = tuple(item.candidate_id for item in registry())
    expected_neighbors = immediate_neighbor_ids(candidate("H2-N040-K150"), registry())
    with localcontext() as context:
        context.prec = precision
        hostile_registry = registry()
        hostile_candidate = next(
            item for item in hostile_registry if item.candidate_id == "H2-N040-K150"
        )
        assert tuple(item.candidate_id for item in hostile_registry) == expected_ids
        assert immediate_neighbor_ids(hostile_candidate, hostile_registry) == expected_neighbors


@pytest.mark.parametrize(
    "candidate_id,expected",
    (
        ("B0", ()),
        ("H1-L008-R1", ("H1-L008-R2", "H1-L016-R1")),
        ("H1-L008-R2", ("H1-L008-R1", "H1-L008-R3", "H1-L016-R2")),
        (
            "H1-L016-R2",
            ("H1-L008-R2", "H1-L016-R1", "H1-L016-R3", "H1-L032-R2"),
        ),
        ("H2-N020-K100", ("H2-N020-K150", "H2-N040-K100")),
        ("H2-N020-K150", ("H2-N020-K100", "H2-N020-K200", "H2-N040-K150")),
        (
            "H2-N040-K150",
            ("H2-N020-K150", "H2-N040-K100", "H2-N040-K200", "H2-N080-K150"),
        ),
    ),
)
def test_immediate_neighbors_are_exact_for_baseline_corners_edges_and_interiors(
    candidate_id: str,
    expected: tuple[str, ...],
) -> None:
    items = registry()
    assert immediate_neighbor_ids(candidate(candidate_id), items) == expected


@pytest.mark.parametrize("mutation", ("missing", "duplicate", "reordered"))
def test_neighbor_lookup_rejects_registry_drift(mutation: str) -> None:
    items = registry()
    changed = {
        "missing": items[:-1],
        "duplicate": (*items[:-1], items[-2]),
        "reordered": (items[0], items[2], items[1], *items[3:]),
    }[mutation]
    with pytest.raises(ValueError, match="exact ordered registry"):
        immediate_neighbor_ids(items[1], changed)


def test_disposition_cannot_widen_gate_or_execution_authority() -> None:
    base = {
        "family": "H1",
        "primary_classification": "DEVELOPMENT_SUPPORTED_PENDING_REVIEW",
        "reason_codes": (),
        "engineering_valid": True,
        "development_eligible": True,
        "gate_a_eligible": False,
        "execution_authorized": False,
    }
    assert Phase9BDisposition.model_validate(base).development_eligible is True
    for field in ("gate_a_eligible", "execution_authorized"):
        with pytest.raises(ValidationError):
            Phase9BDisposition.model_validate(base | {field: True})
