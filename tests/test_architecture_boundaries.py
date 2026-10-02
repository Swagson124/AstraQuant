"""Architectural invariant: the execution engine is broker-agnostic.

Nothing outside src/tradebot/brokers/ may import or reference Alpaca (or
any other concrete broker SDK) directly — every dependency on a broker
must go through BrokerInterface. This is a regression guard for that rule,
not just a design intention: it fails loudly the moment any future
execution/, risk/, strategies/, or portfolio/ code takes a shortcut and
imports a broker SDK directly.

Note: src/tradebot/data/ and core/calendar.py are explicitly exempt — they
depend on Alpaca as a *market data* provider (Phase 3), a separate concern
from broker/order execution (D4). Only the broker abstraction boundary is
enforced here.
"""

import ast
import symtable
from pathlib import Path

import pytest

SRC_ROOT = Path(__file__).resolve().parents[1] / "src" / "tradebot"

BROKER_AGNOSTIC_PACKAGES = ["execution", "risk", "strategies", "portfolio"]


def test_phase9b_data_modules_have_no_network_broker_credential_or_environment_surface():
    """Custody can validate local bytes but cannot acquire data or execute a run."""
    forbidden = (
        "alpaca",
        "httpx",
        "requests",
        "socket",
        "urllib",
        "dotenv",
        "subprocess",
        "tradebot.brokers",
        "tradebot.backtest.phase9b_identity",
        "tradebot.backtest.runner",
    )
    for name in ("phase9b_authority.py", "phase9b_custody.py", "phase9b_dataset.py"):
        tree = ast.parse((SRC_ROOT / "backtest" / name).read_text(encoding="utf-8"))
        imports = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imports.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imports.append(node.module)
            if isinstance(node, ast.Attribute):
                assert node.attr not in {"environ", "getenv"}
        assert not {item for item in imports if item.startswith(forbidden)}


def _files_importing_alpaca(paths: list[Path]) -> list[Path]:
    offenders = []
    for path in paths:
        text = path.read_text(encoding="utf-8")
        if "import alpaca" in text or "from alpaca" in text:
            offenders.append(path)
    return offenders


def test_broker_agnostic_packages_never_import_alpaca():
    py_files = [
        path for package in BROKER_AGNOSTIC_PACKAGES for path in (SRC_ROOT / package).rglob("*.py")
    ]
    offenders = _files_importing_alpaca(py_files)
    assert offenders == [], f"Alpaca imported outside brokers/: {offenders}"


def test_oto_protection_store_has_no_broker_adapter_or_implementation_imports():
    path = SRC_ROOT / "execution" / "admission" / "oto_protection_store.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    imported_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
    offenders = [
        module
        for module in imported_modules
        if module.startswith("tradebot.brokers") or module.startswith("tradebot.execution.broker_")
    ]
    assert offenders == []


def test_oto_protection_store_has_no_optimized_away_runtime_guards():
    path = SRC_ROOT / "execution" / "admission" / "oto_protection_store.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    assert_nodes = [node.lineno for node in ast.walk(tree) if isinstance(node, ast.Assert)]
    assert assert_nodes == [], f"capital-sensitive asserts found at lines {assert_nodes}"


def test_backtest_modules_have_no_optimized_away_runtime_guards():
    """Backtest artifact and replay behavior must survive ``python -O``."""
    offenders: dict[str, list[int]] = {}
    for path in sorted((SRC_ROOT / "backtest").rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        lines = [node.lineno for node in ast.walk(tree) if isinstance(node, ast.Assert)]
        if lines:
            offenders[str(path.relative_to(SRC_ROOT.parent))] = lines
    assert offenders == {}, f"backtest runtime asserts found: {offenders}"


def test_brokers_base_is_itself_broker_agnostic():
    """brokers/base.py defines the abstraction — it must not depend on any
    concrete broker itself; only brokers/alpaca/ (and future brokers/<x>/)
    may import a broker SDK."""
    offenders = _files_importing_alpaca([SRC_ROOT / "brokers" / "base.py"])
    assert offenders == [], f"brokers/base.py must not import Alpaca: {offenders}"


# --- Strategy isolation (D2/D3, Phase 5 step 2) ---
#
# Strategies emit Signals only — never a sized Order, never a broker call,
# never portfolio state. This is enforced structurally: strategies/ must
# never import brokers/, execution/, portfolio/, or risk/ at all, not just
# "not Alpaca specifically" (test_broker_agnostic_packages_never_import_alpaca
# above only scans for the Alpaca SDK; this is the general cross-package
# check strategies/ additionally needs).

STRATEGY_FORBIDDEN_PACKAGES = ["brokers", "execution", "portfolio", "risk"]


def _files_importing_package(paths: list[Path], package: str) -> list[Path]:
    offenders = []
    for path in paths:
        text = path.read_text(encoding="utf-8")
        if f"import tradebot.{package}" in text or f"from tradebot.{package}" in text:
            offenders.append(path)
    return offenders


def test_strategies_never_import_brokers_execution_portfolio_or_risk():
    py_files = list((SRC_ROOT / "strategies").rglob("*.py"))
    offenders = {
        package: files
        for package in STRATEGY_FORBIDDEN_PACKAGES
        if (files := _files_importing_package(py_files, package))
    }
    assert offenders == {}, f"strategies/ importing forbidden packages: {offenders}"


def test_files_importing_package_detects_a_forbidden_import(tmp_path):
    """Proves the detector above actually has teeth: strategies/ currently
    contains nothing that violates the boundary, so the real test above
    would pass vacuously even if this helper were broken. This exercises
    it directly against a synthetic offending file."""
    bad_file = tmp_path / "bad_strategy.py"
    bad_file.write_text(
        "from tradebot.brokers.alpaca.broker import AlpacaBroker\n", encoding="utf-8"
    )
    assert _files_importing_package([bad_file], "brokers") == [bad_file]


def test_files_importing_package_does_not_flag_unrelated_imports(tmp_path):
    clean_file = tmp_path / "clean_strategy.py"
    clean_file.write_text("from tradebot.core.models import Bar\n", encoding="utf-8")
    assert _files_importing_package([clean_file], "brokers") == []


# --- risk/ purity (Phase 7 architecture review, v5 §11 / this implementation
# round item 8) ---
#
# risk/ must remain pure evaluation: no SQLite, no broker I/O. It consumes
# an already-assembled PortfolioSnapshot DTO (core/) rather than building
# one itself. Enforced now even though risk/ is still empty in Phase 7A —
# this is exactly the boundary Phase 7B's pipelines must respect from
# their first commit, not a retrofit.

RISK_FORBIDDEN_PACKAGES = ["execution", "brokers"]


def test_risk_never_imports_execution_or_brokers():
    py_files = list((SRC_ROOT / "risk").rglob("*.py"))
    offenders = {
        package: files
        for package in RISK_FORBIDDEN_PACKAGES
        if (files := _files_importing_package(py_files, package))
    }
    assert offenders == {}, f"risk/ importing forbidden packages: {offenders}"


def test_risk_policy_authority_is_pure_and_has_no_io_surface():
    path = SRC_ROOT / "risk" / "policy_authority.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules = []
    open_calls = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported_modules.append(node.module)
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "open"
        ):
            open_calls.append(node.lineno)

    assert set(imported_modules) == {
        "__future__",
        "hashlib",
        "hmac",
        "json",
        "re",
        "typing",
        "pydantic",
        "tradebot.core.config",
    }, f"risk policy authority has an unexpected import surface: {imported_modules}"
    assert open_calls == [], f"risk policy authority calls open() on lines {open_calls}"


def test_risk_policy_adapter_has_no_broker_config_or_environment_io_surface():
    path = SRC_ROOT / "execution" / "risk_policy_adapter.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules = []
    forbidden_calls = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported_modules.append(node.module)
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id in {"open", "getenv"}:
                forbidden_calls.append((node.func.id, node.lineno))

    forbidden_roots = {"os", "pathlib", "socket", "subprocess", "tradebot.brokers"}
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert offenders == []
    assert forbidden_calls == []


def test_broker_snapshot_authority_is_ast_pure_and_requires_explicit_time():
    path = SRC_ROOT / "risk" / "broker_snapshot_authority.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    forbidden_import_roots = {
        "httpx",
        "os",
        "pathlib",
        "requests",
        "socket",
        "sqlite3",
        "subprocess",
        "time",
        "tradebot.brokers",
        "tradebot.execution",
        "urllib",
    }
    imported_modules: list[tuple[str, int]] = []
    forbidden_calls: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend((alias.name, node.lineno) for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append((node.module, node.lineno))
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id == "open":
                forbidden_calls.append(("open", node.lineno))
            elif isinstance(node.func, ast.Attribute) and node.func.attr in {
                "now",
                "utcnow",
            }:
                forbidden_calls.append((node.func.attr, node.lineno))

    forbidden_imports = [
        (module, line)
        for module, line in imported_modules
        if any(module == root or module.startswith(f"{root}.") for root in forbidden_import_roots)
    ]
    assert forbidden_imports == []
    assert forbidden_calls == []


# --- admission/ purity (this implementation round item 8) ---
#
# execution/admission/ owns durable trigger/reservation state but must
# never import a concrete broker implementation — every broker-shaped
# dependency it needs (none, today) would have to be injected, matching
# the same pattern execution/oto_submitter.py and
# execution/account_activity_adapter.py already use for their own
# broker-shaped ports.


def test_admission_never_imports_brokers():
    py_files = list((SRC_ROOT / "execution" / "admission").rglob("*.py"))
    offenders = _files_importing_package(py_files, "brokers")
    assert offenders == [], f"execution/admission/ importing brokers/: {offenders}"


# --- execution workflow code writes admission state only through
# AdmissionStore, never with its own raw SQL (this implementation round
# item 8: "execution must not contain raw SQL for admission tables") ---


def test_oto_submitter_contains_no_raw_sqlite_access():
    text = (SRC_ROOT / "execution" / "oto_submitter.py").read_text(encoding="utf-8")
    assert "import sqlite3" not in text, (
        "execution/oto_submitter.py must mutate admission-owned tables only "
        "through AdmissionStore methods, never with its own SQL connection"
    )


def test_account_activity_adapter_contains_no_raw_sqlite_access():
    text = (SRC_ROOT / "execution" / "account_activity_adapter.py").read_text(encoding="utf-8")
    assert "import sqlite3" not in text


# --- signal_envelope_adapter purity (Phase 7B Slice 12, Task 3) ---
#
# execution/signal_envelope_adapter.py retrieves one persisted
# strategy-signal envelope through exactly one caller-owned SQLite read.
# It must never gain a config/YAML loader, strategy implementation, risk
# evaluator, broker, filesystem, environment, clock-read, network, or
# connection-factory dependency — any of those would let it silently
# depend on mutable current state instead of independently persisted
# evidence. Enforced as an exact import allowlist (deny-by-default), not a
# denylist, matching test_risk_policy_authority_is_pure_and_has_no_io_surface
# above.


def test_signal_envelope_adapter_has_no_config_strategy_risk_broker_or_clock_surface():
    path = SRC_ROOT / "execution" / "signal_envelope_adapter.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    forbidden_calls: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id in {"open", "getenv"}:
                forbidden_calls.append((node.func.id, node.lineno))
            elif isinstance(node.func, ast.Attribute) and node.func.attr in {
                "now",
                "utcnow",
                "connect",
                "time",
            }:
                forbidden_calls.append((node.func.attr, node.lineno))

    assert set(imported_modules) == {
        "__future__",
        "hashlib",
        "json",
        "re",
        "sqlite3",
        "datetime",
        "typing",
        "pydantic",
        "tradebot.core.identity",
        "tradebot.core.models",
        "tradebot.core.timeframe",
    }, f"signal_envelope_adapter.py has an unexpected import surface: {imported_modules}"
    assert (
        forbidden_calls == []
    ), f"signal_envelope_adapter.py makes forbidden calls: {forbidden_calls}"


# --- core/identity.py purity (Phase 7B Slice 13, Task 1) ---
#
# core/identity.py must remain a pure admission/bar-identity authority: no
# SQLite, execution, broker, strategy, config-file, environment, clock, or
# network I/O; no import of anything outside its own narrow stdlib +
# core-model surface. Enforced as an exact import allowlist, matching
# test_risk_policy_authority_is_pure_and_has_no_io_surface above.


def test_identity_import_surface_is_pure():
    path = SRC_ROOT / "core" / "identity.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    open_calls: list[int] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "open"
        ):
            open_calls.append(node.lineno)

    assert set(imported_modules) == {
        "__future__",
        "hashlib",
        "datetime",
        "decimal",
        "tradebot.core.models",
        "tradebot.core.timeframe",
    }, f"core/identity.py has an unexpected import surface: {imported_modules}"
    assert open_calls == [], f"core/identity.py calls open() on lines {open_calls}"


# --- core/market_context.py purity (Phase 7B Slice 13, Task 3) ---
#
# core/market_context.py must remain a pure evidence producer/verifier: no
# SQLite, execution, broker, strategy, config-file, environment, clock, or
# network I/O; no import of anything outside its own narrow stdlib +
# pydantic + core-model surface. Enforced as an exact import allowlist,
# matching test_identity_import_surface_is_pure above.


def test_market_context_import_surface_is_pure():
    path = SRC_ROOT / "core" / "market_context.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    open_calls: list[int] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "open"
        ):
            open_calls.append(node.lineno)

    assert set(imported_modules) == {
        "__future__",
        "datetime",
        "pydantic",
        "tradebot.core.identity",
        "tradebot.core.models",
        "tradebot.core.timeframe",
    }, f"core/market_context.py has an unexpected import surface: {imported_modules}"
    assert open_calls == [], f"core/market_context.py calls open() on lines {open_calls}"


# --- execution/broker_evidence_adapter.py purity (Phase 7B Slice 14, Task 2) ---
#
# BrokerEvidenceAdapter must have zero SQLite import surface at all — no
# sqlite3, no tradebot.core.sqlite_util, no tradebot.execution.journal —
# the structural proof that broker RPC and SQLite access are separated,
# stronger than any call-order regression could be on its own. Enforced as
# an exact import allowlist, matching test_identity_import_surface_is_pure
# above.


def test_broker_evidence_adapter_has_no_sqlite_import_surface():
    path = SRC_ROOT / "execution" / "broker_evidence_adapter.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)

    assert set(imported_modules) == {
        "__future__",
        "collections.abc",
        "datetime",
        "typing",
        "tradebot.core.models",
        "tradebot.core.portfolio_snapshot",
    }, f"execution/broker_evidence_adapter.py has an unexpected import surface: {imported_modules}"
    forbidden_roots = {"sqlite3", "tradebot.core.sqlite_util", "tradebot.execution.journal"}
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert (
        offenders == []
    ), f"execution/broker_evidence_adapter.py imports forbidden SQLite surface: {offenders}"


# --- execution/coherent_risk_evidence_bundle.py purity (Phase 7B Slice 14,
# Task 4; Phase 7 policy-fast final remediation, Finding 4; Phase 7
# policy-fast independent-review remediation, Finding 2) ---
#
# CoherentRiskEvidenceBundle proves internal coherence between five
# already-supplied evidence pieces with zero I/O: no sqlite3, no broker,
# no open() call. It is a coherence DTO only -- it no longer exposes an
# evaluate_risk_on_correlation() method (Finding 2: a publicly
# constructible DTO cannot itself prove production provenance), so it no
# longer imports risk.risk_on_correlation_guard at all. Enforced as an
# exact import allowlist, matching test_identity_import_surface_is_pure
# above.


def test_coherent_risk_evidence_bundle_has_no_io_surface():
    path = SRC_ROOT / "execution" / "coherent_risk_evidence_bundle.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    open_calls: list[int] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "open"
        ):
            open_calls.append(node.lineno)

    assert set(imported_modules) == {
        "__future__",
        "datetime",
        "pydantic",
        "tradebot.core.config",
        "tradebot.core.exposure_ledger",
        "tradebot.core.models",
        "tradebot.core.portfolio_snapshot",
        "tradebot.core.spy_qqq_open_risk_evidence",
        "tradebot.core.timeframe",
        "tradebot.execution.risk_policy_adapter",
        "tradebot.execution.signal_envelope_adapter",
    }, (
        "execution/coherent_risk_evidence_bundle.py has an unexpected import surface: "
        f"{imported_modules}"
    )
    forbidden_roots = {"sqlite3", "tradebot.brokers"}
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert (
        offenders == []
    ), f"execution/coherent_risk_evidence_bundle.py imports forbidden I/O surface: {offenders}"
    assert (
        open_calls == []
    ), f"execution/coherent_risk_evidence_bundle.py calls open() on lines {open_calls}"


def test_coherent_risk_evidence_bundle_exposes_no_correlation_evaluation_method():
    """Call-site regression for Finding 2: CoherentRiskEvidenceBundle must
    never regain an evaluate_risk_on_correlation() (or similarly named)
    method -- reintroducing one would recreate the exact bypass a publicly
    constructible DTO cannot structurally prevent (see module docstring).
    A bundle built from real, coherent evidence is used here only to prove
    the *absence* of any such attribute, not to exercise a decision."""
    from tradebot.execution.coherent_risk_evidence_bundle import CoherentRiskEvidenceBundle

    public_method_names = {
        name
        for name in vars(CoherentRiskEvidenceBundle)
        if not name.startswith("_") and callable(getattr(CoherentRiskEvidenceBundle, name, None))
    }
    forbidden = {name for name in public_method_names if "correlation" in name.lower()}
    assert forbidden == set(), (
        "CoherentRiskEvidenceBundle must not expose a correlation-evaluation method -- found: "
        f"{forbidden}"
    )


# --- Finding 4 (independent review, Phase 7 policy-fast final remediation);
# re-scoped by Finding 2 (independent review, Phase 7 policy-fast
# remediation): risk.risk_on_correlation_guard's pure evaluator must never
# be reachable from execution/ except through RiskEvidenceComposer.
# evaluate_risk_on_correlation_for_trigger -- otherwise a second,
# uncontrolled production call site could reintroduce the same
# caller-omittable-evidence gap this remediation closes. Enforced
# codebase-wide, not just documented.


def test_only_risk_evidence_composer_imports_the_correlation_guard_in_execution():
    execution_root = SRC_ROOT / "execution"
    offenders: list[str] = []
    for path in sorted(execution_root.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        imported_modules: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported_modules.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                imported_modules.append(node.module)
        if any(
            module == "tradebot.risk.risk_on_correlation_guard"
            or module.startswith("tradebot.risk.risk_on_correlation_guard.")
            for module in imported_modules
        ):
            offenders.append(str(path.relative_to(SRC_ROOT.parent)))

    assert offenders == [
        str((execution_root / "risk_evidence_composer.py").relative_to(SRC_ROOT.parent))
    ], (
        "only execution/risk_evidence_composer.py may import "
        f"risk.risk_on_correlation_guard; found it also imported in: {offenders}"
    )


# --- execution/risk_evidence_composer.py purity (Phase 7B Slice 14, Task 5;
# Phase 7 policy-fast independent-review remediation, Finding 2) ---
#
# RiskEvidenceComposer must never call a broker or open/manage a SQLite
# connection under any caller misuse — it includes sqlite3 only for the
# type hint and sqlite3.Error catch, but never tradebot.core.sqlite_util
# (which is how every other caller opens a connection) and never
# tradebot.brokers (any submodule). Complements
# test_broker_evidence_adapter_has_no_sqlite_import_surface's opposite
# structural proof. Finding 2 moved the sanctioned production correlation
# verdict onto this class (evaluate_risk_on_correlation_for_trigger), which
# is why tradebot.core.models (SignalAction) and
# tradebot.risk.risk_on_correlation_guard now appear in its import surface.
# Finding 6 added compose_for_trigger_with_risk_on_correlation's own
# ComposedRiskEvidence frozen dataclass, hence "dataclasses" below.


def test_risk_evidence_composer_cannot_call_a_broker_or_open_a_connection():
    path = SRC_ROOT / "execution" / "risk_evidence_composer.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)

    assert set(imported_modules) == {
        "__future__",
        "sqlite3",
        "dataclasses",
        "datetime",
        "tradebot.core.models",
        "tradebot.core.portfolio_snapshot",
        "tradebot.execution.coherent_risk_evidence_bundle",
        "tradebot.execution.exposure_ledger_adapter",
        "tradebot.execution.journal",
        "tradebot.execution.risk_policy_adapter",
        "tradebot.execution.signal_envelope_adapter",
        "tradebot.execution.spy_qqq_open_risk_adapter",
        "tradebot.risk.risk_on_correlation_guard",
    }, f"execution/risk_evidence_composer.py has an unexpected import surface: {imported_modules}"
    forbidden_roots = {"tradebot.brokers", "tradebot.core.sqlite_util"}
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert offenders == [], (
        f"execution/risk_evidence_composer.py imports forbidden broker/connection surface: "
        f"{offenders}"
    )


def test_risk_evidence_composer_correlation_method_accepts_no_caller_supplied_evidence():
    """Structural regression for Finding 2: evaluate_risk_on_correlation_for_trigger
    must never grow a parameter through which a caller could substitute a
    hand-assembled PortfolioSnapshot/ExposureLedgerSnapshot/bundle for the
    evidence this method composes itself -- that is exactly the second
    bypass entrypoint this remediation closes. Enforced via the method's
    own signature, not merely documented."""
    import inspect

    from tradebot.execution.risk_evidence_composer import RiskEvidenceComposer

    signature = inspect.signature(RiskEvidenceComposer.evaluate_risk_on_correlation_for_trigger)
    assert set(signature.parameters) == {
        "self",
        "trigger_key",
        "evaluated_at",
        "broker_evidence",
        "candidate_symbol",
        "candidate_action",
    }, (
        "RiskEvidenceComposer.evaluate_risk_on_correlation_for_trigger must accept only "
        f"trigger/evidence-acquisition/candidate parameters, got: {set(signature.parameters)}"
    )


def test_compose_for_trigger_with_risk_on_correlation_accepts_no_caller_supplied_evidence():
    """Finding 6's own single-read-pass composition method must not
    reintroduce a public caller-supplied bundle/portfolio/ledger decision
    API -- the exact bypass class Finding 2 already closed once."""
    import inspect

    from tradebot.execution.risk_evidence_composer import RiskEvidenceComposer

    signature = inspect.signature(RiskEvidenceComposer.compose_for_trigger_with_risk_on_correlation)
    assert set(signature.parameters) == {
        "self",
        "trigger_key",
        "evaluated_at",
        "broker_evidence",
        "candidate_symbol",
        "candidate_action",
    }, (
        "RiskEvidenceComposer.compose_for_trigger_with_risk_on_correlation must accept only "
        f"trigger/evidence-acquisition/candidate parameters, got: {set(signature.parameters)}"
    )


# --- risk/position_limits.py purity (Phase 7B Slice 15, Task 2) ---
#
# The pure per-position/gross exposure cap evaluator must never gain a
# SQLite, execution, broker, filesystem, environment, or network dependency
# — only stdlib/Pydantic plus the two core evidence modules it canonicalizes
# against. Enforced as an exact import allowlist, matching
# test_identity_import_surface_is_pure above.


def test_position_limits_import_surface_is_pure():
    path = SRC_ROOT / "risk" / "position_limits.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    forbidden_calls: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id in {"open", "getenv"}:
                forbidden_calls.append((node.func.id, node.lineno))
            elif isinstance(node.func, ast.Attribute) and node.func.attr in {
                "now",
                "utcnow",
                "connect",
                "time",
            }:
                forbidden_calls.append((node.func.attr, node.lineno))

    assert set(imported_modules) == {
        "__future__",
        "decimal",
        "enum",
        "typing",
        "pydantic",
        "tradebot.core.config",
        "tradebot.core.exposure_ledger",
    }, f"risk/position_limits.py has an unexpected import surface: {imported_modules}"
    forbidden_roots = {"sqlite3", "tradebot.brokers", "tradebot.execution", "os", "socket"}
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert offenders == [], f"risk/position_limits.py imports forbidden I/O surface: {offenders}"
    assert (
        forbidden_calls == []
    ), f"risk/position_limits.py makes forbidden calls: {forbidden_calls}"


# --- Phase 7B/7D pure evaluator/boundary import purity ---
#
# ATR sizing, daily-loss, drawdown, and control-state evaluators must never
# gain a SQLite, execution, broker, filesystem, environment, or network
# dependency, matching test_position_limits_import_surface_is_pure above.


def _pure_module_import_surface(path: Path) -> tuple[list[str], list[tuple[str, int]]]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    forbidden_calls: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id in {"open", "getenv"}:
                forbidden_calls.append((node.func.id, node.lineno))
            elif isinstance(node.func, ast.Attribute) and node.func.attr in {
                "now",
                "utcnow",
                "connect",
                "time",
            }:
                forbidden_calls.append((node.func.attr, node.lineno))
    return imported_modules, forbidden_calls


def _assert_pure_import_surface(relative_path: str, expected_modules: set[str]) -> None:
    path = SRC_ROOT / relative_path
    imported_modules, forbidden_calls = _pure_module_import_surface(path)
    assert (
        set(imported_modules) == expected_modules
    ), f"{relative_path} has an unexpected import surface: {imported_modules}"
    forbidden_roots = {"sqlite3", "tradebot.brokers", "tradebot.execution", "os", "socket"}
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert offenders == [], f"{relative_path} imports forbidden I/O surface: {offenders}"
    assert forbidden_calls == [], f"{relative_path} makes forbidden calls: {forbidden_calls}"


def test_atr_stop_sizing_import_surface_is_pure():
    _assert_pure_import_surface(
        "risk/atr_stop_sizing.py",
        {
            "__future__",
            "decimal",
            "typing",
            "pydantic",
            "tradebot.core.config",
            "tradebot.core.exposure_ledger",
            "tradebot.core.scaled_decimal",
        },
    )


def test_atr_evidence_import_surface_is_pure():
    """core.atr_evidence.AtrEvidence (independent-review remediation,
    Finding 4) must remain a pure evidence DTO -- no SQLite/execution/
    broker/filesystem/environment/network dependency, exactly like
    core.market_context.MarketContextBarEvidence."""
    _assert_pure_import_surface(
        "core/atr_evidence.py",
        {
            "__future__",
            "datetime",
            "decimal",
            "pydantic",
            "tradebot.core.identity",
            "tradebot.core.timeframe",
        },
    )


def test_atr_evidence_authority_import_surface_is_pure():
    """risk.atr_evidence_authority (independent-review remediation,
    Finding 4) must remain a pure binding/freshness evaluator -- no I/O of
    its own, matching risk.broker_snapshot_authority's own purity."""
    _assert_pure_import_surface(
        "risk/atr_evidence_authority.py",
        {
            "__future__",
            "datetime",
            "pydantic",
            "tradebot.core.atr_evidence",
            "tradebot.core.timeframe",
        },
    )


# --- execution/atr_evidence_adapter.py purity (independent-review
# remediation, Finding 4) -- must have zero SQLite import surface at all,
# matching test_broker_evidence_adapter_has_no_sqlite_import_surface above:
# this is the same "acquisition and SQLite access are structurally
# separated" property, just for the ATR/market evidence authority port. ---


def test_atr_evidence_adapter_has_no_sqlite_import_surface():
    path = SRC_ROOT / "execution" / "atr_evidence_adapter.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)

    assert set(imported_modules) == {
        "__future__",
        "datetime",
        "typing",
        "tradebot.core.atr_evidence",
        "tradebot.core.timeframe",
    }, f"execution/atr_evidence_adapter.py has an unexpected import surface: {imported_modules}"
    forbidden_roots = {"sqlite3", "tradebot.core.sqlite_util", "tradebot.execution.journal"}
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert (
        offenders == []
    ), f"execution/atr_evidence_adapter.py imports forbidden SQLite surface: {offenders}"


def test_daily_loss_guard_import_surface_is_pure():
    _assert_pure_import_surface(
        "risk/daily_loss_guard.py",
        {
            "__future__",
            "decimal",
            "pydantic",
            "tradebot.core.config",
            "tradebot.core.exposure_ledger",
            "tradebot.risk.position_limits",
        },
    )


def test_drawdown_guard_import_surface_is_pure():
    _assert_pure_import_surface(
        "risk/drawdown_guard.py",
        {
            "__future__",
            "decimal",
            "pydantic",
            "tradebot.core.config",
            "tradebot.core.exposure_ledger",
            "tradebot.risk.position_limits",
        },
    )


def test_spy_qqq_open_risk_guard_import_surface_is_pure():
    _assert_pure_import_surface(
        "risk/spy_qqq_open_risk_guard.py",
        {
            "__future__",
            "decimal",
            "enum",
            "typing",
            "pydantic",
            "tradebot.core.config",
            "tradebot.core.exposure_ledger",
            "tradebot.core.models",
            "tradebot.core.portfolio_snapshot",
            "tradebot.core.spy_qqq_open_risk_evidence",
            "tradebot.risk.position_limits",
        },
    )


def test_risk_on_correlation_guard_import_surface_is_pure():
    _assert_pure_import_surface(
        "risk/risk_on_correlation_guard.py",
        {
            "__future__",
            "enum",
            "typing",
            "pydantic",
            "tradebot.core.config",
            "tradebot.core.exposure_ledger",
            "tradebot.core.models",
            "tradebot.core.portfolio_snapshot",
            "tradebot.risk.position_limits",
        },
    )


def test_control_state_import_surface_is_pure():
    _assert_pure_import_surface(
        "risk/control_state.py",
        {
            "__future__",
            "datetime",
            "typing",
            "pydantic",
        },
    )


# --- execution/control_state_adapter.py purity (Phase 7D) ---
#
# ControlStateAdapter reads control_epochs over one caller-owned
# connection; it must never call a broker or open its own connection.
# Mirrors test_risk_evidence_composer_cannot_call_a_broker_or_open_a_connection.


def test_control_state_adapter_cannot_call_a_broker_or_open_a_connection():
    """``sqlite3`` is imported only for its ``Connection`` type hint and
    ``sqlite3.Error``/``sqlite3.IntegrityError`` catches -- the adapter must
    never itself mint a connection via ``sqlite3.connect(...)``, which
    would silently violate the caller-owned-connection contract even
    though the ``sqlite3`` import itself is legitimate and allowed."""
    path = SRC_ROOT / "execution" / "control_state_adapter.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    forbidden_calls: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr in {"connect", "now", "utcnow", "time"}:
                forbidden_calls.append((node.func.attr, node.lineno))

    assert set(imported_modules) == {
        "__future__",
        "sqlite3",
        "datetime",
        "pydantic",
        "tradebot.risk.control_state",
    }, f"execution/control_state_adapter.py has an unexpected import surface: {imported_modules}"
    forbidden_roots = {"tradebot.brokers", "tradebot.core.sqlite_util"}
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert offenders == [], (
        f"execution/control_state_adapter.py imports forbidden broker/connection surface: "
        f"{offenders}"
    )
    assert forbidden_calls == [], (
        f"execution/control_state_adapter.py must never itself open a connection or read the "
        f"clock: {forbidden_calls}"
    )


# --- Phase 7D capital-control store/boundary purity ---
#
# Phase7DCapitalControlStore is a caller-owned-connection write-side store
# (sqlite3 itself is a legitimate, expected import there, unlike the
# read-only adapters above) but must never import a broker or mint its
# own connection. kill_switch_file_boundary.py must never touch SQLite,
# brokers, the network, or the clock directly -- every timestamp it uses
# comes from the kill-switch file's own content.


def _module_import_surface_and_calls(
    path: Path, forbidden_call_names: set[str]
) -> tuple[list[str], list[tuple[str, int]]]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    forbidden_calls: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr in forbidden_call_names:
                forbidden_calls.append((node.func.attr, node.lineno))
    return imported_modules, forbidden_calls


def test_capital_control_store_never_imports_brokers_or_opens_its_own_connection():
    path = SRC_ROOT / "execution" / "admission" / "phase7d_capital_control_store.py"
    imported_modules, forbidden_calls = _module_import_surface_and_calls(
        path, {"connect", "open_connection"}
    )
    forbidden_roots = {"tradebot.brokers", "tradebot.core.sqlite_util"}
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert offenders == [], (
        "execution/admission/phase7d_capital_control_store.py imports forbidden "
        f"broker/connection surface: {offenders}"
    )
    assert forbidden_calls == [], (
        "execution/admission/phase7d_capital_control_store.py must never itself open a "
        f"connection: {forbidden_calls}"
    )


def test_kill_switch_file_boundary_has_no_broker_sqlite_or_clock_surface():
    path = SRC_ROOT / "execution" / "kill_switch_file_boundary.py"
    imported_modules, forbidden_calls = _module_import_surface_and_calls(
        path, {"now", "utcnow", "connect"}
    )
    forbidden_roots = {"tradebot.brokers", "sqlite3", "os", "socket"}
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert (
        offenders == []
    ), f"execution/kill_switch_file_boundary.py imports forbidden surface: {offenders}"
    assert forbidden_calls == [], (
        "execution/kill_switch_file_boundary.py must never itself read the clock or open a "
        f"connection: {forbidden_calls}"
    )


def test_phase7d_schema_never_imports_brokers():
    path = SRC_ROOT / "execution" / "admission" / "phase7d_schema.py"
    imported_modules, _ = _module_import_surface_and_calls(path, set())
    offenders = [m for m in imported_modules if m and m.startswith("tradebot.brokers")]
    assert offenders == [], f"execution/admission/phase7d_schema.py imports brokers: {offenders}"


# --- RiskContextService: the final trusted admission/runtime composition
# (Phase 7 final runtime). It is the one sanctioned production path from a
# strategy Signal to an admitted/rejected entry -- these tests prove that
# structurally, not just by current-code inspection: no other execution/
# module duplicates its broker-evidence-plus-risk-evidence composition,
# broker evidence is always acquired before any SQLite connection opens,
# exactly one retained transaction spans the whole admission unit (never a
# nested store-owned unit-of-work), and it never mutates broker state or
# reaches into any not-yet-built Phase 8 event-loop/backtest/paper/live
# module.

RISK_CONTEXT_SERVICE_PATH = SRC_ROOT / "execution" / "admission" / "risk_context_service.py"


def _imported_module_roots(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            modules.add(node.module)
    return modules


def test_only_risk_context_service_composes_broker_evidence_with_risk_evidence():
    """Sole production path: no other file under execution/ imports both
    `broker_evidence_adapter` (broker-only evidence acquisition) and
    `risk_evidence_composer` (the retained-transaction risk-evidence
    composition) -- if one did, it would be a second, uncontrolled
    admission orchestrator this codebase never intended."""
    execution_root = SRC_ROOT / "execution"
    offenders = []
    for path in sorted(execution_root.rglob("*.py")):
        modules = _imported_module_roots(path)
        if (
            "tradebot.execution.broker_evidence_adapter" in modules
            and "tradebot.execution.risk_evidence_composer" in modules
        ):
            offenders.append(str(path.relative_to(SRC_ROOT.parent)))

    assert offenders == [str(RISK_CONTEXT_SERVICE_PATH.relative_to(SRC_ROOT.parent))], (
        "only execution/admission/risk_context_service.py may compose broker_evidence_adapter "
        f"with risk_evidence_composer; found: {offenders}"
    )


def _find_method(path: Path, class_name: str, method_name: str) -> ast.FunctionDef:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            for item in node.body:
                if isinstance(item, ast.FunctionDef) and item.name == method_name:
                    return item
    raise AssertionError(f"{class_name}.{method_name} not found in {path}")


def test_risk_context_service_acquires_broker_evidence_before_opening_any_connection():
    """`BrokerEvidenceAdapter(...).acquire()` must run strictly before
    `open_connection(...)` in source order within the one sanctioned entry
    point -- a structural proof of the module docstring's own contract,
    not just a comment someone could silently invalidate."""
    method = _find_method(
        RISK_CONTEXT_SERVICE_PATH, "RiskContextService", "evaluate_and_admit_entry"
    )

    acquire_lines = []
    open_connection_lines = []
    for node in ast.walk(method):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr == "acquire":
                acquire_lines.append(node.lineno)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id == "open_connection":
                open_connection_lines.append(node.lineno)

    assert len(acquire_lines) == 1, f"expected exactly one .acquire() call, found {acquire_lines}"
    assert (
        len(open_connection_lines) == 1
    ), f"expected exactly one open_connection() call, found {open_connection_lines}"
    assert acquire_lines[0] < open_connection_lines[0], (
        "BrokerEvidenceAdapter.acquire() must run before open_connection() -- found acquire() at "
        f"line {acquire_lines[0]}, open_connection() at line {open_connection_lines[0]}"
    )


def test_risk_context_service_retains_exactly_one_transaction_per_admission_call():
    """Exactly one retained `BEGIN IMMEDIATE`, one `commit()`, one
    `rollback()`, directly inside `evaluate_and_admit_entry` itself, spans
    the complete admission unit -- T0 (the attempt claim, or a terminal-
    attempt replay short-circuit) through T3 (attempt finalization) --
    never a second, nested transaction boundary inside the one sanctioned
    entry point.

    Independent-review remediation (3rd round), Finding 1: this is
    deliberately scoped to `evaluate_and_admit_entry`'s own AST subtree
    only, which does *not* include the separate, already-committed,
    pre-T0 high-water-mark checkpoint transaction -- that transaction's
    own BEGIN/commit/rollback live entirely inside `_synchronize_high_
    water_mark_checkpoint`, a distinct method with its own single-
    transaction proof below
    (`test_high_water_mark_checkpoint_is_its_own_single_self_contained_
    transaction`). The two transactions are structurally separate, run
    strictly in sequence on the same connection, and are never nested --
    proven together by this test plus
    `test_risk_context_service_synchronizes_high_water_mark_before_the_
    admission_transaction` below."""
    method = _find_method(
        RISK_CONTEXT_SERVICE_PATH, "RiskContextService", "evaluate_and_admit_entry"
    )

    begin_calls = []
    commit_calls = []
    rollback_calls = []
    for node in ast.walk(method):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr == "execute" and node.args and isinstance(node.args[0], ast.Constant):
                if isinstance(node.args[0].value, str) and node.args[0].value.startswith("BEGIN"):
                    begin_calls.append(node.lineno)
            elif node.func.attr == "commit":
                commit_calls.append(node.lineno)
            elif node.func.attr == "rollback":
                rollback_calls.append(node.lineno)

    assert len(begin_calls) == 1, f"expected exactly one BEGIN, found at lines {begin_calls}"
    assert len(commit_calls) == 1, f"expected exactly one commit(), found at lines {commit_calls}"
    assert (
        len(rollback_calls) == 1
    ), f"expected exactly one rollback(), found at lines {rollback_calls}"


def test_high_water_mark_checkpoint_is_its_own_single_self_contained_transaction():
    """Independent-review remediation (3rd round), Finding 1: the pre-T0
    durable high-water-mark checkpoint (`_synchronize_high_water_mark_
    checkpoint`) is its own narrowly scoped transaction -- exactly one
    `BEGIN IMMEDIATE`, one `commit()`, one `rollback()` -- entirely
    separate from, and always already closed before, the retained
    admission transaction (T0 through T3) proven above."""
    method = _find_method(
        RISK_CONTEXT_SERVICE_PATH,
        "RiskContextService",
        "_synchronize_high_water_mark_checkpoint",
    )

    begin_calls = []
    commit_calls = []
    rollback_calls = []
    for node in ast.walk(method):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr == "execute" and node.args and isinstance(node.args[0], ast.Constant):
                if isinstance(node.args[0].value, str) and node.args[0].value.startswith("BEGIN"):
                    begin_calls.append(node.lineno)
            elif node.func.attr == "commit":
                commit_calls.append(node.lineno)
            elif node.func.attr == "rollback":
                rollback_calls.append(node.lineno)

    assert len(begin_calls) == 1, f"expected exactly one BEGIN, found at lines {begin_calls}"
    assert len(commit_calls) == 1, f"expected exactly one commit(), found at lines {commit_calls}"
    assert (
        len(rollback_calls) == 1
    ), f"expected exactly one rollback(), found at lines {rollback_calls}"


def test_risk_context_service_synchronizes_high_water_mark_before_the_admission_transaction():
    """Independent-review remediation (3rd round), Finding 1: `_synchronize_
    high_water_mark_checkpoint(...)` must be called strictly before the
    retained admission transaction's own `BEGIN IMMEDIATE`, in source
    order within `evaluate_and_admit_entry` -- a structural proof that no
    window exists where T0 (the attempt claim) could ever be written
    before the durable capital-anchor sync has already committed."""
    method = _find_method(
        RISK_CONTEXT_SERVICE_PATH, "RiskContextService", "evaluate_and_admit_entry"
    )

    checkpoint_call_lines = []
    begin_lines = []
    for node in ast.walk(method):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
            continue
        if node.func.attr == "_synchronize_high_water_mark_checkpoint":
            checkpoint_call_lines.append(node.lineno)
        elif (
            node.func.attr == "execute"
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
            and node.args[0].value.startswith("BEGIN")
        ):
            begin_lines.append(node.lineno)

    assert len(checkpoint_call_lines) == 1, (
        "expected exactly one _synchronize_high_water_mark_checkpoint() call, found "
        f"{checkpoint_call_lines}"
    )
    assert len(begin_lines) == 1, (
        "expected exactly one BEGIN directly inside evaluate_and_admit_entry (the retained "
        f"admission transaction's own), found {begin_lines}"
    )
    assert checkpoint_call_lines[0] < begin_lines[0], (
        "_synchronize_high_water_mark_checkpoint() must run strictly before the retained "
        f"admission transaction's own BEGIN IMMEDIATE -- found checkpoint call at line "
        f"{checkpoint_call_lines[0]}, BEGIN at line {begin_lines[0]}"
    )


# Every composed Phase 7A/7B/7C/7D store public method that must never be
# called from RiskContextService's retained admission transaction. The two
# Task 9 capital-anchor checkpoints are intentionally absent: they open fresh
# connections before/after bar execution and delegate one standalone
# transaction to `initialize_or_roll_daily_baseline`/`advance_high_water_mark`;
# neither runs inside the retained admission transaction. Their exact ordering
# and transaction isolation are covered by the gateway/risk-context tests.
_FORBIDDEN_NESTED_TRANSACTION_METHOD_NAMES = {
    "claim_attempt",
    "record_acquisition_evidence",
    "commit_attempt",
    "fail_attempt",
    "abandon_attempt",
    "record_strategy_signal",
    "admit_entry_reservation",
    "apply_account_activity_adjustment",
    "mint_daily_loss_breach_epoch",
    "mint_drawdown_breach_epoch",
    "activate_kill_switch",
    "deactivate_control_epoch",
    "deactivate_active_kill_switch",
    "mint_liquidation_batch_for_control_epoch",
    "t1_decision_and_initial_reservation",
    "t2a_presubmit_admission",
    "t2b_response_ingestion",
    "transition_contingent_authorization",
    "t5_record_cancellation_intent",
    "t7_cancellation_outcome_resolution",
    "apply_account_activity_page",
}


def test_risk_context_service_never_opens_a_nested_store_owned_transaction():
    tree = ast.parse(RISK_CONTEXT_SERVICE_PATH.read_text(encoding="utf-8"))
    offenders = [
        (node.func.attr, node.lineno)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in _FORBIDDEN_NESTED_TRANSACTION_METHOD_NAMES
    ]
    assert offenders == [], (
        "execution/admission/risk_context_service.py calls a composed store's own "
        f"transaction-opening public method (would nest a second transaction): {offenders}"
    )


def test_capital_anchor_store_transactions_are_only_called_from_outer_checkpoints():
    tree = ast.parse(RISK_CONTEXT_SERVICE_PATH.read_text(encoding="utf-8"))
    allowed_outer_calls = {
        ("roll_daily_baseline_for_new_trading_day", "initialize_or_roll_daily_baseline"),
        ("synchronize_high_water_mark", "advance_high_water_mark"),
    }
    observed: set[tuple[str, str]] = set()
    for function in (node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)):
        for node in ast.walk(function):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr
                in {"initialize_or_roll_daily_baseline", "advance_high_water_mark"}
            ):
                observed.add((function.name, node.func.attr))
    assert observed == allowed_outer_calls, (
        "capital-anchor store-owned transactions must remain confined to the two outer, "
        f"standalone checkpoints; found {sorted(observed)}"
    )


# --- core/engine.py purity (Phase 8 Task 6) ---
#
# EventDrivenEngine is the one shared synchronous event loop for backtest,
# paper, and live composition alike -- it must never import anything
# backtest-specific (tradebot.backtest.*) or any concrete broker SDK/mode
# flag of its own; only core/, the admission gateway, and the strategy base
# class it dispatches bars to. This is the structural proof for the plan's
# own "no backtest/paper/live branch" requirement -- a future contributor
# adding a BacktestResult-shaped import here, or importing MergedDataFeed
# directly, would be silently reintroducing exactly the mode-coupling this
# module is designed never to have.


def test_engine_never_imports_backtest_specific_modules():
    path = SRC_ROOT / "core" / "engine.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)

    offenders = [
        module
        for module in imported_modules
        if module == "tradebot.backtest" or module.startswith("tradebot.backtest.")
    ]
    assert offenders == [], f"core/engine.py imports backtest-specific modules: {offenders}"


def test_engine_has_no_mode_flag_or_broker_sdk_surface():
    """No `mode`/`is_backtest`/`is_live`/`is_paper`-shaped branch anywhere
    in the engine, and no direct broker SDK import -- the same "one path"
    guarantee `test_broker_agnostic_packages_never_import_alpaca` already
    proves for execution/risk/strategies/portfolio, checked here for
    core/engine.py specifically since core/ is not itself in
    BROKER_AGNOSTIC_PACKAGES above."""
    path = SRC_ROOT / "core" / "engine.py"
    text = path.read_text(encoding="utf-8")
    assert "import alpaca" not in text and "from alpaca" not in text
    tree = ast.parse(text, filename=str(path))
    forbidden_names = {"mode", "is_backtest", "is_live", "is_paper", "backtest_mode"}
    offenders = [
        node.arg
        for node in ast.walk(tree)
        if isinstance(node, ast.arg) and node.arg in forbidden_names
    ]
    assert offenders == [], f"core/engine.py has a mode-flag-shaped parameter: {offenders}"


def test_risk_context_service_never_mutates_broker_state_or_touches_phase8():
    text = RISK_CONTEXT_SERVICE_PATH.read_text(encoding="utf-8")
    forbidden_substrings = [
        ".submit_order(",
        ".cancel_order(",
        "backtest",
        "event_loop",
        "paper_broker",
        "live_broker",
    ]
    offenders = [s for s in forbidden_substrings if s in text]
    assert offenders == [], (
        "execution/admission/risk_context_service.py must never submit/cancel broker orders or "
        f"reference Phase 8/backtest/paper/live wiring; found: {offenders}"
    )


# --- ATR/market evidence authority boundary (independent-review
# remediation, Finding 4): evaluate_and_admit_entry must never accept a
# caller-supplied atr parameter again, and AtrEvidenceAdapter must be the
# sole production seam that acquires it. ---


def test_evaluate_and_admit_entry_has_no_caller_supplied_atr_parameter():
    method = _find_method(
        RISK_CONTEXT_SERVICE_PATH, "RiskContextService", "evaluate_and_admit_entry"
    )
    arg_names = {arg.arg for arg in method.args.kwonlyargs} | {arg.arg for arg in method.args.args}
    assert "atr" not in arg_names, (
        "evaluate_and_admit_entry must never accept a caller-supplied atr parameter -- ATR/"
        f"market evidence is obtained internally; found parameters: {sorted(arg_names)}"
    )


def test_only_risk_context_service_composes_atr_evidence_adapter_with_risk_evidence():
    """Mirrors test_only_risk_context_service_composes_broker_evidence_with_
    risk_evidence: no other file under execution/ imports both
    atr_evidence_adapter and risk_evidence_composer -- if one did, it
    would be a second, uncontrolled path to ATR-bound admission evidence
    this codebase never intended."""
    execution_root = SRC_ROOT / "execution"
    offenders = []
    for path in sorted(execution_root.rglob("*.py")):
        modules = _imported_module_roots(path)
        if (
            "tradebot.execution.atr_evidence_adapter" in modules
            and "tradebot.execution.risk_evidence_composer" in modules
        ):
            offenders.append(str(path.relative_to(SRC_ROOT.parent)))

    assert offenders == [str(RISK_CONTEXT_SERVICE_PATH.relative_to(SRC_ROOT.parent))], (
        "only execution/admission/risk_context_service.py may compose atr_evidence_adapter "
        f"with risk_evidence_composer; found: {offenders}"
    )


# --- bootstrap-capability boundary (independent-review remediation,
# Finding 5): RiskContextService.bootstrap(...) must be the sole path to a
# usable instance, and the test-reset seam must be clearly private and
# restricted to tests/. ---

REPO_ROOT = SRC_ROOT.parents[1]


def test_bootstrap_capability_is_never_referenced_outside_risk_context_service():
    """The module-private `_RiskContextServiceBootstrapCapability`/
    `_THE_BOOTSTRAP_CAPABILITY` singleton must never be imported or
    otherwise named anywhere else -- if any other file could reference it,
    it could forge the one token `RiskContextService.__init__` accepts as
    proof of a legitimate `bootstrap()` call."""
    this_test_file = Path(__file__).resolve()
    offenders = []
    for path in sorted(REPO_ROOT.rglob("*.py")):
        if path in (RISK_CONTEXT_SERVICE_PATH, this_test_file) or "__pycache__" in path.parts:
            continue
        text = path.read_text(encoding="utf-8")
        if "_RiskContextServiceBootstrapCapability" in text or "_THE_BOOTSTRAP_CAPABILITY" in text:
            offenders.append(str(path.relative_to(REPO_ROOT)))
    assert offenders == [], (
        "only execution/admission/risk_context_service.py may reference the bootstrap "
        f"capability token; found it referenced in: {offenders}"
    )


def test_reset_for_testing_is_private_and_only_called_from_tests():
    """`_reset_for_testing` (leading underscore) must never be called from
    src/ -- the deterministic test-isolation seam is real, but restricted
    to tests/ alone, never production code. The old public
    `reset_for_testing` name must be gone entirely, not merely
    deprecated -- proven at the AST level (no method by that name defined
    on the class), not by importing and instantiating anything."""
    method = None
    tree = ast.parse(RISK_CONTEXT_SERVICE_PATH.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == "RiskContextService":
            for item in node.body:
                if isinstance(item, ast.FunctionDef) and item.name == "reset_for_testing":
                    method = item
    assert method is None, "RiskContextService must not define a public reset_for_testing method"

    offenders = []
    for path in sorted(SRC_ROOT.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        text = path.read_text(encoding="utf-8")
        if "_reset_for_testing(" in text and path != RISK_CONTEXT_SERVICE_PATH:
            offenders.append(str(path.relative_to(REPO_ROOT)))
    assert offenders == [], f"only tests/ may call _reset_for_testing(): found in {offenders}"


# --- Broker-held SPY/QQQ stop-distance provenance boundary
# (independent-review remediation, 6th round, Finding 3): the new
# resolver must be a one-read, caller-owned-connection adapter -- no own
# transaction, no second execution path into composed risk evidence. ---

BROKER_POSITION_STOP_PROVENANCE_ADAPTER_PATH = (
    SRC_ROOT / "execution" / "broker_position_stop_provenance_adapter.py"
)


def test_broker_position_stop_provenance_adapter_opens_no_transaction():
    """Mirrors every other one-read adapter in this codebase
    (`SpyQqqOpenRiskAdapter`, `ExposureLedgerAdapter`, ...): no own
    `BEGIN`/`commit`/`rollback` call anywhere -- the composing caller
    already holds the one retained transaction."""
    text = BROKER_POSITION_STOP_PROVENANCE_ADAPTER_PATH.read_text(encoding="utf-8")
    forbidden_substrings = ["BEGIN", ".commit(", ".rollback("]
    offenders = [s for s in forbidden_substrings if s in text]
    assert offenders == [], (
        "execution/broker_position_stop_provenance_adapter.py must never open its own "
        f"transaction; found: {offenders}"
    )


def test_broker_position_stop_provenance_adapter_used_only_by_risk_context_service():
    """No other file under execution/ imports this adapter -- if one did,
    it would be a second, uncontrolled path to broker-held SPY/QQQ
    stop-distance provenance this codebase never intended."""
    execution_root = SRC_ROOT / "execution"
    offenders = []
    for path in sorted(execution_root.rglob("*.py")):
        if path == BROKER_POSITION_STOP_PROVENANCE_ADAPTER_PATH:
            continue
        modules = _imported_module_roots(path)
        if (
            "broker_position_stop_provenance_adapter" in modules
            and path != RISK_CONTEXT_SERVICE_PATH
        ):
            offenders.append(str(path.relative_to(REPO_ROOT)))
    assert offenders == [], (
        "only execution/admission/risk_context_service.py may import "
        f"broker_position_stop_provenance_adapter; found it imported in: {offenders}"
    )


def test_build_existing_spy_qqq_positions_passes_canonical_broker_open_orders_to_resolver():
    """Independent-review remediation, 7th round, Finding 1: the resolver
    must be handed the exact canonical `PortfolioSnapshot.broker_open_
    orders` evidence already composed from the single `BrokerEvidenceAdapter`
    acquisition -- never an empty tuple, a re-derived value, or anything
    else -- and `_build_existing_spy_qqq_positions` must never itself open
    a second broker call or database transaction/read pass to obtain it."""
    tree = ast.parse(
        RISK_CONTEXT_SERVICE_PATH.read_text(encoding="utf-8"), filename="risk_context_service.py"
    )
    method = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == "_build_existing_spy_qqq_positions"
    )
    resolve_calls = [
        node
        for node in ast.walk(method)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "resolve"
    ]
    assert len(resolve_calls) == 1, (
        "_build_existing_spy_qqq_positions must call adapter.resolve(...) exactly once per "
        "loop iteration"
    )
    call = resolve_calls[0]
    assert len(call.args) == 2, "adapter.resolve(...) must be called with exactly two arguments"
    broker_open_orders_arg = call.args[1]
    assert (
        isinstance(broker_open_orders_arg, ast.Attribute)
        and broker_open_orders_arg.attr == "broker_open_orders"
        and isinstance(broker_open_orders_arg.value, ast.Name)
        and broker_open_orders_arg.value.id == "portfolio_snapshot"
    ), (
        "adapter.resolve(...)'s second argument must be exactly "
        "portfolio_snapshot.broker_open_orders -- the caller-composed canonical broker-open-"
        "order evidence, never a re-derived or empty value"
    )
    method_source = ast.get_source_segment(
        RISK_CONTEXT_SERVICE_PATH.read_text(encoding="utf-8"), method
    )
    for forbidden in ("BEGIN", ".commit(", ".rollback(", ".acquire("):
        assert forbidden not in method_source, (
            f"_build_existing_spy_qqq_positions must never open a second broker call or "
            f"transaction; found {forbidden!r}"
        )


# --- Phase 8 Task 4: ExecutionHandler / SimulatedExecutionHandler purity ---
#
# The shared ExecutionHandler protocol carries no mode flag or branch of any
# kind (a caller swaps which concrete implementation it constructs instead),
# and SimulatedExecutionHandler -- Task 4's own implementation -- never
# imports a broker SDK, the network, SQLite, the filesystem, the
# environment, or credentials. execution/admission/ and risk/ must never
# import tradebot.backtest (the reverse dependency direction), and
# strategies/ must never import tradebot.backtest either, matching its
# existing broker/execution/portfolio/risk isolation.

EXECUTION_HANDLER_PATH = SRC_ROOT / "execution" / "handler.py"
SIMULATED_EXECUTION_HANDLER_PATH = SRC_ROOT / "backtest" / "execution.py"


def test_execution_handler_protocol_has_no_mode_flag():
    text = EXECUTION_HANDLER_PATH.read_text(encoding="utf-8")
    tree = ast.parse(text, filename=str(EXECUTION_HANDLER_PATH))
    class_node = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.ClassDef) and node.name == "ExecutionHandler"
    )
    method_names = {item.name for item in class_node.body if isinstance(item, ast.FunctionDef)}
    assert method_names == {
        "on_bar",
        "submit",
        "cancel",
        "get_account",
        "get_positions",
        "list_open_orders",
        "get_order",
        "replace_protection",
    }, f"ExecutionHandler must expose exactly this method set, got: {method_names}"
    arg_names = {
        arg.arg
        for node in ast.walk(class_node)
        if isinstance(node, ast.FunctionDef)
        for arg in (*node.args.args, *node.args.kwonlyargs)
    }
    assert "mode" not in arg_names, "ExecutionHandler must never carry a mode parameter"
    assert (
        "\nmode" not in text and "mode:" not in text and "mode=" not in text
    ), "execution/handler.py must never carry a mode flag/attribute"


def test_simulated_execution_handler_replace_protection_never_composes_cancel_then_submit():
    """Phase 8 Task 5C: `replace_protection` must be one atomic operation,
    never `self.cancel(...)` followed by `self.submit(...)` -- that
    composition can observably leave the target canceled with no
    replacement yet live."""
    path = SIMULATED_EXECUTION_HANDLER_PATH
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    class_node = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.ClassDef) and node.name == "SimulatedExecutionHandler"
    )
    method_node = next(
        item
        for item in class_node.body
        if isinstance(item, ast.FunctionDef) and item.name == "replace_protection"
    )
    source = ast.get_source_segment(path.read_text(encoding="utf-8"), method_node)
    assert "self.cancel(" not in source
    assert "self.submit(" not in source


def test_simulated_execution_handler_has_no_broker_sdk_network_or_io_import():
    path = SIMULATED_EXECUTION_HANDLER_PATH
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    imported_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)

    forbidden_roots = {
        "alpaca",
        "tradebot.brokers",
        "requests",
        "httpx",
        "socket",
        "urllib",
        "sqlite3",
        "tradebot.core.sqlite_util",
        "os",
        "pathlib",
    }
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert offenders == [], f"backtest/execution.py imports forbidden surface: {offenders}"


def test_simulated_execution_handler_has_no_mode_flag():
    path = SIMULATED_EXECUTION_HANDLER_PATH
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    class_node = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.ClassDef) and node.name == "SimulatedExecutionHandler"
    )
    class_source = ast.get_source_segment(path.read_text(encoding="utf-8"), class_node)
    assert "self._mode" not in class_source
    assert "mode=" not in class_source
    assert "mode:" not in class_source


def test_simulated_execution_handler_satisfies_execution_handler_and_broker_oto_ports():
    from tradebot.backtest.execution import SimulatedExecutionHandler
    from tradebot.execution.handler import ExecutionHandler

    assert issubclass(SimulatedExecutionHandler, ExecutionHandler)
    for method_name in ("get_account", "get_positions", "list_open_orders"):
        assert callable(getattr(SimulatedExecutionHandler, method_name, None))
    for method_name in ("submit_oto", "recover_oto"):
        assert callable(getattr(SimulatedExecutionHandler, method_name, None))


def test_execution_admission_and_risk_never_import_backtest():
    admission_files = list((SRC_ROOT / "execution" / "admission").rglob("*.py"))
    risk_files = list((SRC_ROOT / "risk").rglob("*.py"))
    offenders = {}
    for label, files in (("execution/admission", admission_files), ("risk", risk_files)):
        found = _files_importing_package(files, "backtest")
        if found:
            offenders[label] = found
    assert offenders == {}, f"execution/admission or risk importing tradebot.backtest: {offenders}"


def test_strategies_never_import_backtest():
    py_files = list((SRC_ROOT / "strategies").rglob("*.py"))
    offenders = _files_importing_package(py_files, "backtest")
    assert offenders == [], f"strategies/ importing tradebot.backtest: {offenders}"


# --- Phase 8 Task 4 remediation (Finding 10): narrow, AST-based (never
# brittle text-substring) proofs for each of the four required boundaries.
# These are deliberately independent of, and stricter than, the text-
# substring checks above -- an AST walk can never be fooled by a
# coincidental word match inside a comment or docstring. ---


def test_execution_handler_and_simulated_handler_never_assign_a_mode_attribute_ast():
    """AST-only proof (no text-substring check): neither module ever
    assigns to an attribute or parameter literally named `mode`/`_mode`,
    anywhere in its syntax tree."""
    offenders: list[tuple[str, int]] = []
    for path in (EXECUTION_HANDLER_PATH, SIMULATED_EXECUTION_HANDLER_PATH):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and node.attr in {"mode", "_mode"}:
                offenders.append((str(path), node.lineno))
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                arg_names = {arg.arg for arg in (*node.args.args, *node.args.kwonlyargs)}
                if "mode" in arg_names or "_mode" in arg_names:
                    offenders.append((str(path), node.lineno))
    assert offenders == [], f"mode attribute/parameter found: {offenders}"


def test_simulated_execution_handler_ast_forbids_network_sqlite_filesystem_and_environment_calls():
    """Complements test_simulated_execution_handler_has_no_broker_sdk_
    network_or_io_import's import-root check with an AST call-level proof:
    SimulatedExecutionHandler must never call getenv/environ/socket/open/
    connect, whether or not a forbidden module happens to be imported."""
    tree = ast.parse(
        SIMULATED_EXECUTION_HANDLER_PATH.read_text(encoding="utf-8"),
        filename=str(SIMULATED_EXECUTION_HANDLER_PATH),
    )
    forbidden_names = {"getenv", "environ", "open", "connect", "socket"}
    offenders = [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and (
            (isinstance(node.func, ast.Name) and node.func.id in forbidden_names)
            or (isinstance(node.func, ast.Attribute) and node.func.attr in forbidden_names)
        )
    ]
    assert offenders == [], f"backtest/execution.py makes forbidden calls at lines: {offenders}"


def test_execution_admission_and_risk_source_trees_import_no_backtest_ast():
    """AST-only version of test_execution_admission_and_risk_never_import_
    backtest above: walks each module's actual import nodes rather than
    scanning its raw text for a substring."""
    admission_files = list((SRC_ROOT / "execution" / "admission").rglob("*.py"))
    risk_files = list((SRC_ROOT / "risk").rglob("*.py"))
    offenders: dict[str, list[str]] = {}
    for label, files in (("execution/admission", admission_files), ("risk", risk_files)):
        found = []
        for path in files:
            modules = _imported_module_roots(path)
            if any(
                module == "tradebot.backtest" or module.startswith("tradebot.backtest.")
                for module in modules
            ):
                found.append(str(path.relative_to(SRC_ROOT.parent)))
        if found:
            offenders[label] = found
    assert offenders == {}, f"execution/admission or risk importing tradebot.backtest: {offenders}"


def test_strategy_source_imports_no_handler_or_raw_submission_surface_ast():
    """AST-only proof that strategies/ never imports the shared execution
    handler surface (`tradebot.execution.handler`) or the raw-submission
    DTO surface (`tradebot.backtest.models`, which defines
    `AdmittedOrderInstruction`) -- strategies emit Signals only (D2/D3),
    never a raw order instruction or a handle on the execution layer."""
    forbidden_modules = {"tradebot.execution.handler", "tradebot.backtest.models"}
    offenders: list[str] = []
    for path in sorted((SRC_ROOT / "strategies").rglob("*.py")):
        modules = _imported_module_roots(path)
        if modules & forbidden_modules:
            offenders.append(str(path.relative_to(SRC_ROOT.parent)))
    assert offenders == [], f"strategies/ importing handler/raw submission surface: {offenders}"


# --- Task 5C2 rebuild: the Phase 7C protective-exit supersession seam must
# be a narrow, underscore-private, module-internal composition primitive --
# never a public general-purpose exclusion/bypass/callback capability
# (task-5c2-rebuild-brief.md; task-5c2-review-report.md Important 3, which
# found the exact-candidate's `prepare_strategy_exit_supersession_on_
# connection` non-underscored and directly importable). ---

PHASE7B_CLOSE_RESERVATION_STORE_PATH = (
    SRC_ROOT / "execution" / "admission" / "phase7b_close_reservation_store.py"
)


def _module_level_function_defs(path: Path) -> list[ast.FunctionDef]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return [node for node in tree.body if isinstance(node, ast.FunctionDef)]


def test_phase7b_close_reservation_store_has_no_public_exclusion_or_bypass_function():
    """No module-level function in phase7b_close_reservation_store.py may be
    public (non-underscore) while accepting an exclusion list, a bypass
    boolean, or a callback parameter. The only permitted symbol-wide-
    closability composition seam for the protective-exit handoff (Task
    5C2) must be underscore-private, never a general capability any caller
    could import and invoke."""
    offenders: list[tuple[str, str]] = []
    for node in _module_level_function_defs(PHASE7B_CLOSE_RESERVATION_STORE_PATH):
        if node.name.startswith("_"):
            continue
        param_names = [
            arg.arg for arg in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs)
        ]
        for param_name in param_names:
            lowered = param_name.lower()
            if "exclude" in lowered or "bypass" in lowered or "callback" in lowered:
                offenders.append((node.name, param_name))
    assert offenders == [], (
        "public module-level function(s) in phase7b_close_reservation_store.py accept an "
        f"exclusion/bypass/callback parameter: {offenders}"
    )


def test_phase7b_close_reservation_store_supersession_seam_is_underscore_private():
    """The narrow Task 5C2 protective-exit supersession composition seam
    (`_prepare_protective_exit_supersession_on_connection`) must exist and
    be underscore-private, and the exact-candidate's non-underscored,
    directly-importable `prepare_strategy_exit_supersession_on_connection`
    name must never reappear."""
    top_level_function_names = {
        node.name for node in _module_level_function_defs(PHASE7B_CLOSE_RESERVATION_STORE_PATH)
    }
    assert "_prepare_protective_exit_supersession_on_connection" in top_level_function_names, (
        "phase7b_close_reservation_store.py must define the underscore-private "
        "_prepare_protective_exit_supersession_on_connection composition seam"
    )
    assert (
        "prepare_strategy_exit_supersession_on_connection" not in top_level_function_names
    ), "the exact-candidate's non-underscored supersession seam name must not reappear"


# --- Phase 9 Task 2/4 purity: validation_models.py/dataset.py/folds.py/
# validation_costs.py must never gain a broker, credential, environment, or
# network dependency -- config/validation.yaml, explicit in-memory inputs,
# and dataset.py's explicitly named contained local files are their entire
# input surface. ---

_PHASE9_FORBIDDEN_IMPORT_ROOTS = {
    "alpaca",
    "httpx",
    "os",
    "requests",
    "socket",
    "sqlite3",
    "subprocess",
    "urllib",
    "tradebot.brokers",
    "tradebot.execution",
    "tradebot.risk",
}


def _assert_phase9_module_has_no_forbidden_import_surface(relative_path: str) -> None:
    path = SRC_ROOT / relative_path
    imported_modules, forbidden_calls = _pure_module_import_surface(path)
    offenders = [
        module
        for module in imported_modules
        if module
        and any(
            module == root or module.startswith(f"{root}.")
            for root in _PHASE9_FORBIDDEN_IMPORT_ROOTS
        )
    ]
    assert offenders == [], f"{relative_path} imports forbidden surface: {offenders}"
    assert forbidden_calls == [], f"{relative_path} makes forbidden calls: {forbidden_calls}"


def test_validation_models_has_no_forbidden_import_surface():
    _assert_phase9_module_has_no_forbidden_import_surface("backtest/validation_models.py")


def test_dataset_has_no_forbidden_import_surface():
    _assert_phase9_module_has_no_forbidden_import_surface("backtest/dataset.py")


def test_folds_has_no_forbidden_import_surface():
    _assert_phase9_module_has_no_forbidden_import_surface("backtest/folds.py")


def test_validation_costs_has_no_forbidden_import_surface():
    _assert_phase9_module_has_no_forbidden_import_surface("backtest/validation_costs.py")


# --- Phase 9 Packet B (Task 5-7) purity: artifact_reader.py/optimizer.py/
# validation_report.py must remain equally free of a broker, credential,
# environment, or network dependency. validation_runner.py is the one
# deliberate exception -- it is the module that launches
# scripts/run_backtest.py as a real subprocess with an explicitly scrubbed
# environment (design doc, "Deterministic scheduling and cache"), so it
# legitimately needs `os`/`subprocess`; it is checked separately below,
# still forbidding every broker/network/credential-adjacent import and any
# wholesale `os.environ` pass-through. scripts/run_validation.py -- the
# thin Task 7 CLI -- gets its own dedicated check further below. ---


def test_artifact_reader_has_no_forbidden_import_surface():
    _assert_phase9_module_has_no_forbidden_import_surface("backtest/artifact_reader.py")


def test_optimizer_has_no_forbidden_import_surface():
    _assert_phase9_module_has_no_forbidden_import_surface("backtest/optimizer.py")


def test_validation_report_has_no_forbidden_import_surface():
    # validation_report.py's crash-safe stage-publish reconciliation
    # legitimately needs `os` for exactly two atomic filesystem primitives:
    # os.path.lexists (symlink-aware existence check) and os.replace (atomic
    # rename). Unlike validation_models.py/dataset.py/folds.py/
    # validation_costs.py/artifact_reader.py/optimizer.py, `os` is narrowly
    # permitted here -- but only for that exact surface, verified below --
    # while every other forbidden root (broker/network/credential-adjacent,
    # subprocess, sqlite3, tradebot.execution/risk) stays fully forbidden.
    path = SRC_ROOT / "backtest" / "validation_report.py"
    imported_modules, forbidden_calls = _pure_module_import_surface(path)
    forbidden_roots = _PHASE9_FORBIDDEN_IMPORT_ROOTS - {"os"}
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert offenders == [], f"validation_report.py imports forbidden surface: {offenders}"
    assert forbidden_calls == [], f"validation_report.py makes forbidden calls: {forbidden_calls}"

    # No other os attribute access is permitted -- in particular no
    # os.environ, os.getenv, os.system, os.popen, os.fork, os.exec*, or
    # os.remove/os.unlink/os.makedirs -- so this module can never read
    # secrets/credentials, touch the environment, or spawn a process.
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    allowed_os_attrs = {"replace", "path"}
    allowed_os_path_attrs = {"lexists"}
    os_surface_offenders = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and node.value.id == "os"
            and node.attr not in allowed_os_attrs
        ):
            os_surface_offenders.append((node.attr, node.lineno))
        elif (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Attribute)
            and isinstance(node.value.value, ast.Name)
            and node.value.value.id == "os"
            and node.value.attr == "path"
            and node.attr not in allowed_os_path_attrs
        ):
            os_surface_offenders.append((f"path.{node.attr}", node.lineno))
    assert (
        os_surface_offenders == []
    ), f"validation_report.py uses forbidden os surface: {os_surface_offenders}"


def test_validation_runner_has_no_broker_credential_or_network_import_surface():
    path = SRC_ROOT / "backtest" / "validation_runner.py"
    imported_modules, _forbidden_calls = _pure_module_import_surface(path)
    forbidden_roots = {
        "alpaca",
        "httpx",
        "requests",
        "socket",
        "sqlite3",
        "urllib",
        "tradebot.brokers",
        "tradebot.execution",
        "tradebot.risk",
    }
    offenders = [
        module
        for module in imported_modules
        if module
        and any(module == root or module.startswith(f"{root}.") for root in forbidden_roots)
    ]
    assert offenders == [], f"validation_runner.py imports forbidden surface: {offenders}"

    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    string_constants = [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]
    assert ".env" not in string_constants, "validation_runner.py must never reference a .env file"

    # os.environ is only ever accessed for a single explicitly-allowlisted
    # key via `.get(...)` -- never copied, iterated, or splatted wholesale
    # into a candidate subprocess's own environment.
    non_get_environ_accesses = [
        node.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Attribute)
        and isinstance(node.value.value, ast.Name)
        and node.value.value.id == "os"
        and node.value.attr == "environ"
        and node.attr != "get"
    ]
    assert non_get_environ_accesses == [], (
        "validation_runner.py must access os.environ only through .get(), never "
        f"{non_get_environ_accesses}"
    )
    splat_offenders = [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.keyword)
        and node.arg is None
        and isinstance(node.value, ast.Attribute)
        and isinstance(node.value.value, ast.Name)
        and node.value.value.id == "os"
        and node.value.attr == "environ"
    ]
    assert splat_offenders == [], "validation_runner.py must never splat os.environ into a call"


# --- Phase 9 Task 7 CLI purity: scripts/run_validation.py must remain
# local-only -- no broker SDK, no credential read, no paper/live flag,
# mirroring scripts/run_backtest.py's own already-documented Phase 8
# guarantees.
#
# The environment rule is deliberately *narrow* rather than blanket. The CLI
# launches read-only git plumbing subprocesses to authenticate its own
# provenance, and a subprocess needs enough of an environment to find and
# start an executable at all. So the module may read a short, explicitly
# enumerated list of non-secret launch names -- PATH and friends -- and
# nothing else: no credential name, no dotenv, no name chosen at runtime, no
# `os.environ.copy()`, no iteration or wholesale pass-through, and no
# ambient git control (which is filtered out and then overwritten with
# constructed hermetic values). Those are the properties asserted below, on
# the parsed syntax, so the exemption cannot quietly widen back into the
# blanket environment read it replaced. ---

RUN_VALIDATION_CLI_PATH = Path(__file__).resolve().parents[1] / "scripts" / "run_validation.py"


def test_run_validation_cli_never_imports_a_broker_sdk():
    text = RUN_VALIDATION_CLI_PATH.read_text(encoding="utf-8")
    assert "import alpaca" not in text and "from alpaca" not in text
    assert "tradebot.brokers" not in text


RUN_VALIDATION_GIT_ENV_FUNCTION = "_supersession_git_env"
"""The *one* function in scripts/run_validation.py permitted to touch
`os.environ` at all -- the constructor of the environment its read-only git
provenance subprocesses are launched under."""

RUN_VALIDATION_GIT_ENV_ALLOWLIST = (
    "COMSPEC",
    "LD_LIBRARY_PATH",
    "PATH",
    "PATHEXT",
    "SYSTEMDRIVE",
    "SYSTEMROOT",
    "TEMP",
    "TMP",
    "TMPDIR",
    "WINDIR",
)
"""Every ambient environment name the CLI may read, enumerated here as well
as in the module so that widening the module's own list fails this test
rather than silently passing it. Purely what is needed to locate and launch
an executable and give it a scratch directory: no credential, no git name,
and no `HOME`/`USERPROFILE`/`XDG_CONFIG_HOME` (each of which would
reintroduce user-controlled git configuration by the back door)."""

CREDENTIAL_NAME_FRAGMENTS = (
    "alpaca",
    "apca",
    "api_key",
    "apikey",
    "credential",
    "passwd",
    "password",
    "secret",
    "token",
)


RUN_VALIDATION_GIT_ENV_ALLOWLIST_CONSTANT = "_SUPERSESSION_GIT_ENV_ALLOWLIST"
"""The one module constant whose elements may name the environment."""

ENVIRONMENT_ACCESS_NAMES = frozenset(
    {
        "environ",
        "environb",
        "getenv",
        "getenvb",
        "putenv",
        "putenv_b",
        "unsetenv",
        "unsetenv_b",
    }
)
"""Every spelling by which Python reaches the process environment. The guard
below matches on the *name alone*, never on `os.<name>`, so an alias
(`import os as _o`, `from os import environ as _e`, `import posix`) cannot
launder an access past it."""

ENVIRONMENT_MODULE_ROOTS = frozenset({"os", "posix", "nt", "dotenv", "environ", "python_dotenv"})
"""Module roots that either *are* the environment surface or exist to load a
dotenv file. `os` is importable, but only as the plain unaliased `import os`;
every other root here, and every `from <root> import ...`, is refused."""


def _run_validation_cli_source() -> str:
    return RUN_VALIDATION_CLI_PATH.read_text(encoding="utf-8")


def _run_validation_cli_tree(source: str | None = None) -> ast.Module:
    return ast.parse(
        _run_validation_cli_source() if source is None else source,
        filename=str(RUN_VALIDATION_CLI_PATH),
    )


def _is_os_environ(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Attribute)
        and node.attr == "environ"
        and isinstance(node.value, ast.Name)
        and node.value.id == "os"
    )


def _assert_run_validation_never_reads_credentials_or_dotenv(source: str) -> None:
    """The original, unweakened half of the rule, applied to `source`:
    whatever the CLI is allowed to read, it is never a secret and never a
    dotenv file. Factored out of its test so the negative mutation suite can
    prove each bypass is actually caught."""
    tree = _run_validation_cli_tree(source)
    imported_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
    assert "dotenv" not in imported_modules
    assert not any(module.split(".")[0] == "dotenv" for module in imported_modules)
    string_constants = [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]
    assert ".env" not in string_constants
    # Only name-shaped constants can *be* a credential name; prose (every
    # docstring in the module) is matched on words, not identifiers.
    credential_shaped = sorted(
        {
            value
            for value in string_constants
            if value.strip()
            and not any(character.isspace() for character in value)
            and any(fragment in value.lower() for fragment in CREDENTIAL_NAME_FRAGMENTS)
        }
    )
    assert (
        credential_shaped == []
    ), f"scripts/run_validation.py must never name a credential: {credential_shaped}"


def _locally_bound_names(function_node: ast.FunctionDef) -> set[str]:
    """Every identifier `function_node` binds to a new value anywhere in its
    own body, by any Python binding form -- not just plain assignment.

    Used to prove that the allowlist comprehension's `Name`
    `_SUPERSESSION_GIT_ENV_ALLOWLIST` resolves to the real module-level
    constant, never a same-named local. A surface check of the `Name.id`
    string alone cannot tell the two apart: a parameter (optionally
    defaulted to the real constant, so it still *looks* right at the call
    site), a plain or annotated assignment, an augmented assignment, a
    walrus, a `for`/comprehension target, a `with ... as` or
    `except ... as` binding, an import alias, a `type` statement (PEP 695
    type alias), or a function/class/type-alias's own PEP 695 type
    parameter list could all shadow the name while every other predicate in
    `_permitted_environment_access_nodes` keeps passing."""
    bound: set[str] = set()

    def _add_target(target: ast.expr | None) -> None:
        if target is None:
            return
        if isinstance(target, ast.Name):
            bound.add(target.id)
        elif isinstance(target, ast.Starred):
            _add_target(target.value)
        elif isinstance(target, (ast.Tuple, ast.List)):
            for element in target.elts:
                _add_target(element)

    def _add_arguments(arguments: ast.arguments) -> None:
        for arg in list(arguments.posonlyargs) + list(arguments.args) + list(arguments.kwonlyargs):
            bound.add(arg.arg)
        if arguments.vararg is not None:
            bound.add(arguments.vararg.arg)
        if arguments.kwarg is not None:
            bound.add(arguments.kwarg.arg)

    def _add_type_params(node: ast.AST) -> None:
        # PEP 695 (Python 3.12+, in active use under this project's Python
        # 3.14 interpreter): `def f[T](...)`, `class C[T]`, and
        # `type Alias[T] = ...` each bind every type-parameter name (TypeVar,
        # ParamSpec, TypeVarTuple) directly in the defining scope -- a
        # generic `_supersession_git_env[_SUPERSESSION_GIT_ENV_ALLOWLIST]`
        # would shadow the allowlist constant exactly like a same-named
        # ordinary parameter does.
        for type_param in getattr(node, "type_params", None) or ():
            bound.add(type_param.name)

    for node in ast.walk(function_node):
        _add_type_params(node)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            bound.add(node.name)
            _add_arguments(node.args)
        elif isinstance(node, ast.Lambda):
            _add_arguments(node.args)
        elif isinstance(node, ast.ClassDef):
            bound.add(node.name)
        elif isinstance(node, ast.TypeAlias):
            # `type _SUPERSESSION_GIT_ENV_ALLOWLIST = ...` -- PEP 695's
            # `TypeAlias.name` is itself a `Name` node in Store context.
            bound.add(node.name.id)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                _add_target(target)
        elif isinstance(node, (ast.AnnAssign, ast.AugAssign)):
            _add_target(node.target)
        elif isinstance(node, ast.NamedExpr):
            _add_target(node.target)
        elif isinstance(node, (ast.For, ast.AsyncFor)):
            _add_target(node.target)
        elif isinstance(node, ast.comprehension):
            _add_target(node.target)
        elif isinstance(node, ast.withitem):
            _add_target(node.optional_vars)
        elif isinstance(node, ast.ExceptHandler):
            if node.name is not None:
                bound.add(node.name)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                bound.add(alias.asname or alias.name.split(".")[0])
        elif isinstance(node, (ast.Global, ast.Nonlocal)):
            bound.update(node.names)
        elif isinstance(node, ast.MatchAs):
            if node.name is not None:
                bound.add(node.name)
        elif isinstance(node, ast.MatchStar):
            if node.name is not None:
                bound.add(node.name)
        elif isinstance(node, ast.MatchMapping):
            if node.rest is not None:
                bound.add(node.rest)

    return bound


def _permitted_environment_access_nodes(git_env_function: ast.FunctionDef) -> set[int]:
    """The exact -- not heuristic -- set of AST nodes in
    `_supersession_git_env` that are allowed to touch the environment.

    Exactly one dict comprehension may do so, and only if it is *the*
    allowlist comprehension: a single non-async generator whose iterator is
    literally the `Name` `_SUPERSESSION_GIT_ENV_ALLOWLIST` and whose target
    is a plain `Name`. That `Name` is additionally proven to reach the real
    module-level constant, not a same-named local: `_locally_bound_names`
    is checked first, so a shadowing parameter/assignment/loop-or-
    comprehension-target/walrus/exception-or-with-binding/import cannot
    preserve this predicate while redirecting the comprehension's iterator
    to a caller-controlled value. Within that one comprehension, exactly
    two environment expressions are permitted, and both must be keyed by
    that same comprehension target:

      * the value `os.environ[<target>]`, and
      * the single guard `isinstance(os.environ.get(<target>), str)`, where
        the second argument must be exactly the builtin `Name` `str` -- not
        merely an `isinstance(..., <anything>)` call shape.

    The returned node ids are then required by
    `_assert_run_validation_environment_access_is_exact` to be *the whole*
    set of environment accesses in the module, so `os.getenv(<target>)`
    smuggled into the same function, a subscript keyed by an unrelated
    comprehension's target, a literal key, `.copy()`, `.items()`, iteration,
    or a splat are all rejected by set inequality rather than by a
    per-shape heuristic that has to anticipate them."""
    locally_bound = _locally_bound_names(git_env_function)
    assert RUN_VALIDATION_GIT_ENV_ALLOWLIST_CONSTANT not in locally_bound, (
        f"{RUN_VALIDATION_GIT_ENV_FUNCTION} must never locally bind "
        f"{RUN_VALIDATION_GIT_ENV_ALLOWLIST_CONSTANT} -- a parameter, assignment, loop/"
        "comprehension target, walrus, exception/with binding, or import using this name "
        "would let the allowlist comprehension's Name node resolve to a caller-controlled "
        "value while its identifier alone kept matching this guard"
    )

    allowlist_comprehensions = [
        node
        for node in ast.walk(git_env_function)
        if isinstance(node, ast.DictComp)
        and len(node.generators) == 1
        and isinstance(node.generators[0].iter, ast.Name)
        and node.generators[0].iter.id == RUN_VALIDATION_GIT_ENV_ALLOWLIST_CONSTANT
        and isinstance(node.generators[0].target, ast.Name)
    ]
    assert len(allowlist_comprehensions) == 1, (
        f"{RUN_VALIDATION_GIT_ENV_FUNCTION} must contain exactly one dict comprehension over "
        f"{RUN_VALIDATION_GIT_ENV_ALLOWLIST_CONSTANT}, found {len(allowlist_comprehensions)}"
    )
    comprehension = allowlist_comprehensions[0]
    generator = comprehension.generators[0]
    assert not generator.is_async, "the allowlist comprehension must not be async"
    bound_name = generator.target.id
    assert (
        isinstance(comprehension.key, ast.Name) and comprehension.key.id == bound_name
    ), "the allowlist comprehension must key its result by the allowlisted name itself"

    permitted: set[int] = set()

    value = comprehension.value
    assert isinstance(value, ast.Subscript) and _is_os_environ(value.value), (
        f"{RUN_VALIDATION_GIT_ENV_FUNCTION}'s allowlist comprehension must read "
        "os.environ[<allowlisted name>]"
    )
    assert (
        isinstance(value.slice, ast.Name) and value.slice.id == bound_name
    ), "os.environ is subscripted by something other than this comprehension's own target"
    permitted.add(id(value.value))

    assert (
        len(generator.ifs) == 1
    ), "the allowlist comprehension must carry exactly one guard expression"
    guard = generator.ifs[0]
    assert (
        isinstance(guard, ast.Call)
        and isinstance(guard.func, ast.Name)
        and guard.func.id == "isinstance"
        and len(guard.args) == 2
        and not guard.keywords
        and isinstance(guard.args[1], ast.Name)
        and guard.args[1].id == "str"
    ), "the allowlist comprehension's guard must be isinstance(os.environ.get(name), str) exactly"
    get_call = guard.args[0]
    assert (
        isinstance(get_call, ast.Call)
        and isinstance(get_call.func, ast.Attribute)
        and get_call.func.attr == "get"
        and _is_os_environ(get_call.func.value)
    ), "the allowlist comprehension's guard must read os.environ.get(...)"
    assert (
        len(get_call.args) == 1
        and not get_call.keywords
        and isinstance(get_call.args[0], ast.Name)
        and get_call.args[0].id == bound_name
    ), "os.environ.get() is called with something other than this comprehension's own target"
    permitted.add(id(get_call.func.value))

    return permitted


def _module_level_function_symbol_table(
    module_table: symtable.SymbolTable, function_name: str
) -> symtable.SymbolTable:
    """The `function_name` scope, found only among `module_table`'s direct
    children -- i.e. functions defined lexically at module level, never one
    nested inside another function/class (which would instead be a child of
    *that* scope's own symbol table). This is what makes "module-level, not
    nested" a real scope-graph fact rather than a name-string match: a
    factory that wraps a same-named inner function never produces a match
    here, regardless of what the inner function's own body contains."""
    matches = [
        child
        for child in module_table.get_children()
        if child.get_type() == "function" and child.get_name() == function_name
    ]
    assert len(matches) == 1, (
        f"expected exactly one module-level function scope named {function_name!r}, found "
        f"{len(matches)}"
    )
    return matches[0]


def _is_bound_at_module_scope(module_table: symtable.SymbolTable, name: str) -> bool:
    """`is_assigned()` alone misses one binding form: `symtable` only sets its
    underlying `DEF_LOCAL` flag for assignment-shaped bindings (plain/loop/
    with/comprehension targets, `def`/`class`, walrus, `type` statements) --
    an import statement instead sets only `DEF_IMPORT`, so `str = int` is
    caught while `from evil import str` at module scope was not. Checking
    `is_imported()` too closes that gap without weakening the assignment
    check it already had."""
    if name not in module_table.get_identifiers():
        return False
    symbol = module_table.lookup(name)
    return symbol.is_assigned() or symbol.is_imported()


def _assert_allowlist_constant_resolves_to_the_one_module_binding(
    function_table: symtable.SymbolTable, module_table: symtable.SymbolTable
) -> None:
    """Codex Astra M-2 rereview, defects 1-2: proves, via real Python scope
    resolution rather than enumerating AST binding shapes, that
    `_SUPERSESSION_GIT_ENV_ALLOWLIST` as referenced inside
    `_supersession_git_env` resolves to the one module-level global binding.
    `symtable` classifies every name used in a scope as exactly one of
    local, free (an enclosing/closure binding), or global; requiring global
    and refusing local/free catches every shadowing form at once -- a
    parameter, plain/annotated/augmented assignment, walrus, loop or
    comprehension target, `with`/`except` binding, import alias, `type`
    statement, or PEP 695 type parameter if it is bound *inside* the
    function, and an enclosing factory parameter or any other closure
    binding of the same name if it is bound in a *wrapping* scope instead --
    without needing a separate rule for each."""
    symbol = function_table.lookup(RUN_VALIDATION_GIT_ENV_ALLOWLIST_CONSTANT)
    assert symbol.is_global() and not symbol.is_local() and not symbol.is_free(), (
        f"{RUN_VALIDATION_GIT_ENV_ALLOWLIST_CONSTANT} inside {RUN_VALIDATION_GIT_ENV_FUNCTION} "
        f"must resolve to the module global, never a local or enclosing binding -- is_local="
        f"{symbol.is_local()} is_free={symbol.is_free()} is_global={symbol.is_global()}"
    )
    assert _is_bound_at_module_scope(
        module_table, RUN_VALIDATION_GIT_ENV_ALLOWLIST_CONSTANT
    ), f"{RUN_VALIDATION_GIT_ENV_ALLOWLIST_CONSTANT} must itself be bound at module scope"


def _assert_str_resolves_to_the_builtin(
    function_table: symtable.SymbolTable, module_table: symtable.SymbolTable
) -> None:
    """Codex Astra M-2 rereview, defect 3: the allowlist comprehension's
    guard checks that its second `isinstance()` argument is exactly the
    `Name` `str`, but a name-string match alone cannot tell the builtin
    apart from a same-named local or module rebind (`str = int` shadows the
    type just as effectively while leaving the `Name.id` string unchanged).
    Proven here via the same local/free/global scope classification as the
    allowlist constant above, plus an explicit check that `str` is never
    itself assigned at module scope either -- together, the only remaining
    resolution for an unassigned, non-local, non-free name is the builtin."""
    symbol = function_table.lookup("str")
    assert not symbol.is_local() and not symbol.is_free(), (
        f"str inside {RUN_VALIDATION_GIT_ENV_FUNCTION} must never be a local or enclosing "
        f"binding -- is_local={symbol.is_local()} is_free={symbol.is_free()}"
    )
    assert not _is_bound_at_module_scope(module_table, "str"), (
        "str must never be rebound at module scope in scripts/run_validation.py -- the "
        "allowlist comprehension's isinstance() guard must resolve str to the builtin"
    )


def _assert_run_validation_environment_access_is_exact(source: str) -> None:
    """`os.environ` may be touched by exactly two expressions, in exactly
    one comprehension, in exactly one function -- asserted by set equality
    against `_permitted_environment_access_nodes`, never by enumerating the
    bypasses. Factored out of its test so the negative mutation suite can
    feed it deliberately weakened source."""
    tree = _run_validation_cli_tree(source)

    # 1. The environment surface can only be reached through the unaliased
    #    `os` module: no `import os as _o`, no `from os import environ`, no
    #    `posix`/`nt`/`dotenv` back door.
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0]
                if root == "os":
                    assert alias.name == "os" and alias.asname is None, (
                        "scripts/run_validation.py must import os plainly and unaliased, not "
                        f"{alias.name!r} as {alias.asname!r}"
                    )
                else:
                    assert (
                        root not in ENVIRONMENT_MODULE_ROOTS
                    ), f"scripts/run_validation.py must never import {alias.name!r}"
        elif isinstance(node, ast.ImportFrom):
            root = (node.module or "").split(".")[0]
            assert root not in ENVIRONMENT_MODULE_ROOTS, (
                "scripts/run_validation.py must never use a from-import against " f"{node.module!r}"
            )

    # 2. Exactly one function may touch the environment at all, and it must
    #    be a direct module-level definition -- never nested inside another
    #    function, class, or block. Nesting it (e.g. inside a factory) would
    #    create an enclosing scope a name-only scan cannot see into: the
    #    scan below still finds exactly one function named
    #    `_supersession_git_env` by identifier, so it is not enough on its
    #    own -- it must also be the *same* node found by looking only at
    #    `tree.body` (Codex Astra M-2 rereview, defect 2).
    all_git_env_functions = [
        node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == RUN_VALIDATION_GIT_ENV_FUNCTION
    ]
    assert len(all_git_env_functions) == 1, (
        f"expected exactly one function named {RUN_VALIDATION_GIT_ENV_FUNCTION} anywhere in the "
        f"module, found {len(all_git_env_functions)}"
    )
    module_level_git_env_functions = [
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == RUN_VALIDATION_GIT_ENV_FUNCTION
    ]
    assert module_level_git_env_functions == all_git_env_functions, (
        f"{RUN_VALIDATION_GIT_ENV_FUNCTION} must be defined directly at module level -- found it "
        "nested inside another function, class, or block instead"
    )
    git_env_function = module_level_git_env_functions[0]
    assert isinstance(git_env_function, ast.FunctionDef)
    permitted = _permitted_environment_access_nodes(git_env_function)

    # 2b. Scope-resolution proof via `symtable`, independent of and stronger
    #     than the AST-shape checks above: the allowlist constant referenced
    #     inside the function must resolve to the one module global, and the
    #     builtin `str` used by its isinstance() guard must resolve to the
    #     builtin -- never a local, enclosing, or module-level rebind
    #     (Codex Astra M-2 rereview, defects 1-3).
    module_symbol_table = symtable.symtable(source, str(RUN_VALIDATION_CLI_PATH), "exec")
    function_symbol_table = _module_level_function_symbol_table(
        module_symbol_table, RUN_VALIDATION_GIT_ENV_FUNCTION
    )
    _assert_allowlist_constant_resolves_to_the_one_module_binding(
        function_symbol_table, module_symbol_table
    )
    _assert_str_resolves_to_the_builtin(function_symbol_table, module_symbol_table)

    # 3. Set equality: the two permitted expressions are the *only*
    #    environment accesses in the whole module, by any spelling. This is
    #    what makes the guard exact -- os.getenv(name) inside the allowed
    #    function, os.environ[<unrelated comprehension target>], a literal
    #    key, .copy()/.items(), iteration, and a `**os.environ` splat all
    #    fail here without needing a rule of their own.
    observed = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute) and node.attr in ENVIRONMENT_ACCESS_NAMES
    ]
    unexpected = sorted((node.attr, node.lineno) for node in observed if id(node) not in permitted)
    assert unexpected == [], (
        "scripts/run_validation.py may touch the environment only through the two exact "
        f"os.environ expressions in {RUN_VALIDATION_GIT_ENV_FUNCTION}'s "
        f"{RUN_VALIDATION_GIT_ENV_ALLOWLIST_CONSTANT} comprehension: {unexpected}"
    )
    assert {id(node) for node in observed} == permitted, (
        "the permitted os.environ expressions were not found in the parsed module -- the "
        "guard is no longer anchored to real syntax"
    )

    # 4. And no bare-name spelling survives either (a `from os import getenv`
    #    the import rule somehow missed, or a locally rebound `environ`).
    bare = sorted(
        (node.id, node.lineno)
        for node in ast.walk(tree)
        if isinstance(node, ast.Name) and node.id in ENVIRONMENT_ACCESS_NAMES
    )
    assert bare == [], f"scripts/run_validation.py must never bind an environment name: {bare}"


def test_run_validation_cli_never_reads_credentials_or_dotenv():
    _assert_run_validation_never_reads_credentials_or_dotenv(_run_validation_cli_source())


def test_run_validation_cli_reads_only_its_enumerated_git_launch_environment_names():
    """`os.environ` may be touched in exactly one function, for exactly the
    enumerated non-secret launch names, through exactly two exact
    expressions -- asserted by node-set equality, so anything broader (a
    second reader, `os.getenv`, an aliased module, a runtime-chosen or
    literal key, a key bound by an unrelated comprehension, `.copy()`,
    `.items()`, iteration, a `**os.environ` splat) fails without the guard
    having to anticipate that particular shape."""
    import scripts.run_validation as run_validation

    _assert_run_validation_environment_access_is_exact(_run_validation_cli_source())

    # The allowlist itself cannot widen without this test failing.
    assert run_validation._SUPERSESSION_GIT_ENV_ALLOWLIST == RUN_VALIDATION_GIT_ENV_ALLOWLIST
    assert not any(
        any(fragment in name.lower() for fragment in CREDENTIAL_NAME_FRAGMENTS)
        for name in RUN_VALIDATION_GIT_ENV_ALLOWLIST
    )
    assert not any(name.upper().startswith("GIT") for name in RUN_VALIDATION_GIT_ENV_ALLOWLIST)
    assert not ({"HOME", "USERPROFILE", "XDG_CONFIG_HOME"} & set(RUN_VALIDATION_GIT_ENV_ALLOWLIST))


# --- Codex Astra M-2: the environment guard above must be exact, not
# heuristic. The previous version scoped its stray search to nodes outside
# `_supersession_git_env`, so an `os.getenv(dynamic_name)` *inside* that one
# allowed function was invisible to it; and it accepted any `os.environ[key]`
# whose key happened to be bound by *some* comprehension in the function,
# including an unrelated one. Both are closed above by deriving the exact
# permitted node set from the one allowlist comprehension and requiring set
# equality against every environment access in the module.
#
# A guard is only as good as the bypasses it actually rejects, so each
# bypass below is applied to the real CLI source in memory (never written to
# disk, never executed) and required to fail. These are negative tests: if
# one of them stops raising, the guard has silently widened. ---

ENV_GUARD_VALUE_ANCHOR = "        name: os.environ[name]\n"
ENV_GUARD_ITERATOR_ANCHOR = "        for name in _SUPERSESSION_GIT_ENV_ALLOWLIST\n"
ENV_GUARD_GUARD_ANCHOR = "        if isinstance(os.environ.get(name), str)\n    }\n"
ENV_GUARD_FUNCTION_TAIL_ANCHOR = (
    "    hermetic.update(_SUPERSESSION_GIT_HERMETIC_ENV)\n    return hermetic\n"
)
ENV_GUARD_IMPORT_ANCHOR = "import os\n"
ENV_GUARD_SIGNATURE_ANCHOR = "def _supersession_git_env() -> dict[str, str]:\n"
ENV_GUARD_ENV_ASSIGNMENT_ANCHOR = "    env = {\n"

_ENV_GUARD_BYPASSES = (
    # os.getenv with a runtime-chosen name, inside the one allowed function
    # -- the exact bypass the previous scoped-stray search could not see.
    (
        "getenv_dynamic_name_inside_the_allowed_function",
        ENV_GUARD_FUNCTION_TAIL_ANCHOR,
        '    hermetic["EXTRA"] = os.getenv(_SUPERSESSION_GIT_ENV_ALLOWLIST[0])\n'
        + ENV_GUARD_FUNCTION_TAIL_ANCHOR,
    ),
    (
        "getenv_literal_name_inside_the_allowed_function",
        ENV_GUARD_FUNCTION_TAIL_ANCHOR,
        '    hermetic["EXTRA"] = os.getenv("PATH")\n' + ENV_GUARD_FUNCTION_TAIL_ANCHOR,
    ),
    (
        "getenv_elsewhere_in_the_module",
        ENV_GUARD_IMPORT_ANCHOR,
        'import os\n\n\ndef _sneaky_reader() -> str | None:\n    return os.getenv("PATH")\n',
    ),
    (
        "putenv_inside_the_allowed_function",
        ENV_GUARD_FUNCTION_TAIL_ANCHOR,
        '    os.putenv("PATH", "")\n' + ENV_GUARD_FUNCTION_TAIL_ANCHOR,
    ),
    (
        "aliased_os_module",
        ENV_GUARD_IMPORT_ANCHOR,
        'import os\nimport os as _o\n\n_LEAK = _o.environ.get("PATH")\n',
    ),
    (
        "from_os_import_getenv",
        ENV_GUARD_IMPORT_ANCHOR,
        'import os\nfrom os import getenv\n\n_LEAK = getenv("PATH")\n',
    ),
    (
        "from_os_import_environ_alias",
        ENV_GUARD_IMPORT_ANCHOR,
        'import os\nfrom os import environ as _e\n\n_LEAK = _e.get("PATH")\n',
    ),
    (
        "posix_module_back_door",
        ENV_GUARD_IMPORT_ANCHOR,
        'import os\nimport posix\n\n_LEAK = posix.environ.get(b"PATH")\n',
    ),
    # A key bound by an unrelated comprehension -- accepted by the previous
    # `loop_targets` heuristic because the name merely had to appear as
    # *some* comprehension target in the function.
    (
        "unrelated_comprehension_binds_the_read_key",
        ENV_GUARD_FUNCTION_TAIL_ANCHOR,
        '    hermetic.update({n: os.environ[n] for n in ("PATH", "HOME")})\n'
        + ENV_GUARD_FUNCTION_TAIL_ANCHOR,
    ),
    (
        "unrelated_for_loop_binds_the_read_key",
        ENV_GUARD_FUNCTION_TAIL_ANCHOR,
        '    for n in ("HOME",):\n        hermetic[n] = os.environ[n]\n'
        + ENV_GUARD_FUNCTION_TAIL_ANCHOR,
    ),
    (
        "literal_key_read",
        ENV_GUARD_FUNCTION_TAIL_ANCHOR,
        '    hermetic["HOME"] = os.environ["HOME"]\n' + ENV_GUARD_FUNCTION_TAIL_ANCHOR,
    ),
    (
        "wholesale_copy",
        ENV_GUARD_FUNCTION_TAIL_ANCHOR,
        "    hermetic.update(os.environ.copy())\n" + ENV_GUARD_FUNCTION_TAIL_ANCHOR,
    ),
    (
        "wholesale_items",
        ENV_GUARD_FUNCTION_TAIL_ANCHOR,
        "    hermetic.update(dict(os.environ.items()))\n" + ENV_GUARD_FUNCTION_TAIL_ANCHOR,
    ),
    (
        "wholesale_iteration",
        ENV_GUARD_FUNCTION_TAIL_ANCHOR,
        '    for n in os.environ:\n        hermetic.setdefault(n, "")\n'
        + ENV_GUARD_FUNCTION_TAIL_ANCHOR,
    ),
    (
        "wholesale_splat",
        ENV_GUARD_FUNCTION_TAIL_ANCHOR,
        "    hermetic = {**os.environ, **hermetic}\n" + ENV_GUARD_FUNCTION_TAIL_ANCHOR,
    ),
    (
        "wholesale_pass_through_into_a_call",
        ENV_GUARD_FUNCTION_TAIL_ANCHOR,
        "    hermetic.update(dict(os.environ))\n" + ENV_GUARD_FUNCTION_TAIL_ANCHOR,
    ),
    (
        "second_reader_function",
        ENV_GUARD_IMPORT_ANCHOR,
        'import os\n\n\ndef _second_reader() -> str:\n    return os.environ["PATH"]\n',
    ),
    # The comprehension itself must remain the allowlist comprehension.
    (
        "iterator_is_no_longer_the_allowlist_constant",
        ENV_GUARD_ITERATOR_ANCHOR,
        '        for name in ("PATH", "COMSPEC")\n',
    ),
    (
        "value_key_is_not_the_comprehension_target",
        ENV_GUARD_VALUE_ANCHOR,
        "        name: os.environ[_SUPERSESSION_GIT_FORBIDDEN_ENV_PREFIX]\n",
    ),
    (
        "guard_no_longer_checks_the_allowlisted_name",
        ENV_GUARD_GUARD_ANCHOR,
        '        if isinstance(os.environ.get("PATH"), str)\n    }\n',
    ),
    (
        "guard_dropped_entirely",
        ENV_GUARD_GUARD_ANCHOR,
        "    }\n",
    ),
    # Codex Astra M-2, defect 1: a same-named parameter shadows the module
    # constant -- defaulted to the real constant so the comprehension's
    # `Name.id` string still reads `_SUPERSESSION_GIT_ENV_ALLOWLIST` and
    # every other predicate keeps passing, while a caller could substitute
    # any tuple it likes for the actual iteration source.
    (
        "parameter_shadows_the_allowlist_constant",
        ENV_GUARD_SIGNATURE_ANCHOR,
        "def _supersession_git_env(\n"
        "    _SUPERSESSION_GIT_ENV_ALLOWLIST=_SUPERSESSION_GIT_ENV_ALLOWLIST,\n"
        ") -> dict[str, str]:\n",
    ),
    # A local reassignment ahead of the comprehension is the same shadow via
    # a different binding form: a plain `Assign`, not a parameter.
    (
        "local_reassignment_shadows_the_allowlist_constant",
        ENV_GUARD_ENV_ASSIGNMENT_ANCHOR,
        "    _SUPERSESSION_GIT_ENV_ALLOWLIST = ()\n    env = {\n",
    ),
    # And again via a `for` loop target -- the docstring's third named
    # binding form, distinct from both the parameter and the assignment.
    (
        "for_loop_target_shadows_the_allowlist_constant",
        ENV_GUARD_ENV_ASSIGNMENT_ANCHOR,
        "    for _SUPERSESSION_GIT_ENV_ALLOWLIST in ():\n        pass\n    env = {\n",
    ),
    # Codex Astra M-2, defect 2: the guard's isinstance() call shape was
    # checked, but never that its second argument is exactly the builtin
    # `str` -- so swapping in a different type (still a syntactically valid
    # two-argument isinstance() call) previously passed unnoticed.
    (
        "guard_second_argument_is_not_str",
        ENV_GUARD_GUARD_ANCHOR,
        "        if isinstance(os.environ.get(name), int)\n    }\n",
    ),
    # Nor was it checked that the second argument is a bare `Name` at all --
    # an attribute access that still spells "str" at runtime must not pass.
    (
        "guard_second_argument_is_not_a_bare_name",
        ENV_GUARD_GUARD_ANCHOR,
        "        if isinstance(os.environ.get(name), builtins.str)\n    }\n",
    ),
    # Codex Astra M-2 rereview, defect 1: `_locally_bound_names` previously
    # had no notion of PEP 695 bindings at all, so a `type` statement
    # rebinding the allowlist name inside the function would locally bind
    # it while every prior predicate kept passing.
    (
        "local_type_alias_shadows_the_allowlist_constant",
        ENV_GUARD_ENV_ASSIGNMENT_ANCHOR,
        "    type _SUPERSESSION_GIT_ENV_ALLOWLIST = ()\n    env = {\n",
    ),
    # And the same gap via the function's own PEP 695 type-parameter list --
    # a fourth named binding form, distinct from parameter/assignment/loop
    # target, and syntactically legal even though the resulting TypeVar is
    # never a real iterable at runtime; the guard must refuse it as static
    # syntax, never attempt to execute it.
    (
        "type_parameter_shadows_the_allowlist_constant",
        ENV_GUARD_SIGNATURE_ANCHOR,
        "def _supersession_git_env[_SUPERSESSION_GIT_ENV_ALLOWLIST]() -> dict[str, str]:\n",
    ),
    # Codex Astra M-2 rereview, defect 3: the guard's isinstance() checked
    # the exact `Name` "str", but never proved that name actually resolves
    # to the builtin -- a local rebind ahead of the comprehension keeps the
    # `Name.id` string "str" while redirecting what it means at runtime.
    (
        "local_str_assignment_shadows_the_builtin",
        ENV_GUARD_ENV_ASSIGNMENT_ANCHOR,
        "    str = int\n    env = {\n",
    ),
    # The same shadow via a module-level rebind instead of a local one --
    # `str` still resolves through the function's own (implicit) global
    # lookup, but that lookup would now find the rebind, not the builtin.
    (
        "module_level_str_rebind",
        ENV_GUARD_IMPORT_ANCHOR,
        "import os\n\nstr = int\n",
    ),
    # One remaining rereview finding: `symtable` only sets `DEF_LOCAL` (what
    # `is_assigned()` checks) for assignment-shaped bindings -- an import
    # statement instead sets `DEF_IMPORT`, so this module-level rebind of
    # `str` via `from ... import ... as str` shadows the builtin exactly as
    # `str = int` does, but was previously invisible to a check that only
    # asked `is_assigned()`.
    (
        "module_level_str_rebind_via_import",
        ENV_GUARD_IMPORT_ANCHOR,
        "import os\nfrom builtins import int as str\n",
    ),
)


def _mutated_run_validation_source(anchor: str, replacement: str) -> str:
    source = _run_validation_cli_source()
    assert (
        source.count(anchor) == 1
    ), f"environment-guard mutation anchor is no longer unique: {anchor!r}"
    return source.replace(anchor, replacement)


@pytest.mark.parametrize(
    ("label", "anchor", "replacement"),
    _ENV_GUARD_BYPASSES,
    ids=[bypass[0] for bypass in _ENV_GUARD_BYPASSES],
)
def test_environment_guard_rejects_each_known_bypass(label: str, anchor: str, replacement: str):
    """Every one of these mutations is a way the CLI could reach the
    environment outside its two exact allowlisted expressions. Each is
    applied to the real source in memory only -- nothing is written to disk
    and nothing is executed -- and each must be caught.

    A couple of these mutations use PEP 695 syntax (`type` statements,
    function type-parameter lists); this project's Python is 3.14, where
    both parse, but the mutation is skipped rather than failed if some
    future interpreter change ever made the syntax itself unavailable --
    the guard's own semantics are what this test proves, not the host
    interpreter's grammar support."""
    mutated = _mutated_run_validation_source(anchor, replacement)
    assert mutated != _run_validation_cli_source(), f"mutation {label} changed nothing"
    try:
        ast.parse(mutated)
    except SyntaxError:
        pytest.skip(f"{label} uses syntax unavailable in this interpreter")
    with pytest.raises(AssertionError):
        _assert_run_validation_environment_access_is_exact(mutated)


def _nested_factory_shadow_mutated_source() -> str:
    """Codex Astra M-2 rereview, defect 2, reproduced exactly: wrap the real
    `_supersession_git_env` function body one level deeper inside a factory
    function whose own parameter shadows `_SUPERSESSION_GIT_ENV_ALLOWLIST`.
    The previous helper-only scan (`ast.walk(tree)` matched by name alone)
    still found exactly one function named `_supersession_git_env` here --
    just nested one level deeper -- and had no way to see that its body's
    reference to the allowlist name would, at runtime, resolve to the
    factory's own parameter: an enclosing (free/closure) binding, never the
    module global. Nothing here is written to disk or executed."""
    source = _run_validation_cli_source()
    start = source.index(ENV_GUARD_SIGNATURE_ANCHOR)
    end = source.index(ENV_GUARD_FUNCTION_TAIL_ANCHOR) + len(ENV_GUARD_FUNCTION_TAIL_ANCHOR)
    original_function = source[start:end]
    indented = (
        "\n".join(("    " + line if line else line) for line in original_function.splitlines())
        + "\n"
    )
    wrapped = (
        "def _supersession_git_env_factory(\n"
        "    _SUPERSESSION_GIT_ENV_ALLOWLIST=_SUPERSESSION_GIT_ENV_ALLOWLIST,\n"
        "):\n" + indented + "    return _supersession_git_env\n\n\n"
        "_supersession_git_env = _supersession_git_env_factory()\n"
    )
    return source[:start] + wrapped + source[end:]


def test_environment_guard_rejects_nested_factory_enclosing_shadow():
    mutated = _nested_factory_shadow_mutated_source()
    assert mutated != _run_validation_cli_source(), "nested-factory mutation changed nothing"
    with pytest.raises(AssertionError):
        _assert_run_validation_environment_access_is_exact(mutated)


_CREDENTIAL_GUARD_BYPASSES = (
    (
        "dotenv_import",
        ENV_GUARD_IMPORT_ANCHOR,
        "import os\nimport dotenv\n",
    ),
    (
        "dotenv_from_import",
        ENV_GUARD_IMPORT_ANCHOR,
        "import os\nfrom dotenv import load_dotenv\n",
    ),
    (
        "dotenv_path_literal",
        ENV_GUARD_IMPORT_ANCHOR,
        'import os\n\n_DOTENV_PATH = ".env"\n',
    ),
    (
        "credential_shaped_name_constant",
        ENV_GUARD_IMPORT_ANCHOR,
        'import os\n\n_LEAK_NAME = "APCA_API_KEY_ID"\n',
    ),
)


@pytest.mark.parametrize(
    ("label", "anchor", "replacement"),
    _CREDENTIAL_GUARD_BYPASSES,
    ids=[bypass[0] for bypass in _CREDENTIAL_GUARD_BYPASSES],
)
def test_credential_and_dotenv_guard_rejects_each_known_bypass(
    label: str, anchor: str, replacement: str
):
    """The credential/dotenv half of the rule gets the same treatment: each
    way of naming a secret or loading a dotenv file must be caught."""
    mutated = _mutated_run_validation_source(anchor, replacement)
    assert mutated != _run_validation_cli_source(), f"mutation {label} changed nothing"
    with pytest.raises(AssertionError):
        _assert_run_validation_never_reads_credentials_or_dotenv(mutated)


def test_environment_guard_accepts_the_unmutated_source():
    """The mutation suite is only meaningful if the real source passes --
    otherwise every negative test would trivially "catch" its bypass."""
    _assert_run_validation_environment_access_is_exact(_run_validation_cli_source())
    _assert_run_validation_never_reads_credentials_or_dotenv(_run_validation_cli_source())


def test_run_validation_cli_git_environment_excludes_and_overwrites_ambient_git_controls():
    """Ambient git controls are not merely absent from the allowlist: they
    are re-filtered out by prefix, and then the hermetic names are written
    over the top from *constructed* constants, so a future edit to the
    allowlist still cannot let one through."""
    import scripts.run_validation as run_validation

    env = run_validation._supersession_git_env()
    constructed = run_validation._SUPERSESSION_GIT_HERMETIC_ENV
    ambient_git = {name for name in env if name.upper().startswith("GIT")}
    assert ambient_git == set(constructed)
    for name, value in constructed.items():
        assert env[name] == value
    assert set(env) - set(constructed) <= set(RUN_VALIDATION_GIT_ENV_ALLOWLIST)

    tree = _run_validation_cli_tree()
    hermetic_assignments = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AnnAssign)
        and isinstance(node.target, ast.Name)
        and node.target.id == "_SUPERSESSION_GIT_HERMETIC_ENV"
    ]
    assert len(hermetic_assignments) == 1
    assert not any(
        _is_os_environ(node) for node in ast.walk(hermetic_assignments[0])
    ), "the hermetic git environment must be constructed, never read from os.environ"


def test_run_validation_cli_never_accepts_a_paper_or_live_flag():
    tree = ast.parse(
        RUN_VALIDATION_CLI_PATH.read_text(encoding="utf-8"), filename=str(RUN_VALIDATION_CLI_PATH)
    )
    flag_names: list[str] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "add_argument"
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        ):
            flag_names.append(node.args[0].value)
    forbidden_substrings = ("paper", "live", "gate-a", "gate_a")
    offenders = [
        flag
        for flag in flag_names
        if any(substring in flag.lower() for substring in forbidden_substrings)
    ]
    assert (
        offenders == []
    ), f"scripts/run_validation.py must never accept a paper/live/Gate A flag: {offenders}"
    assert flag_names, "scripts/run_validation.py must declare its documented CLI flags"
