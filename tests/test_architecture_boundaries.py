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
from pathlib import Path

SRC_ROOT = Path(__file__).resolve().parents[1] / "src" / "tradebot"

BROKER_AGNOSTIC_PACKAGES = ["execution", "risk", "strategies", "portfolio"]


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
# local-only -- no broker SDK, no credential/environment read of its own, no
# paper/live flag, mirroring scripts/run_backtest.py's own already-
# documented Phase 8 guarantees. ---

RUN_VALIDATION_CLI_PATH = Path(__file__).resolve().parents[1] / "scripts" / "run_validation.py"


def test_run_validation_cli_never_imports_a_broker_sdk():
    text = RUN_VALIDATION_CLI_PATH.read_text(encoding="utf-8")
    assert "import alpaca" not in text and "from alpaca" not in text
    assert "tradebot.brokers" not in text


def test_run_validation_cli_never_reads_environment_variables_or_dotenv():
    tree = ast.parse(
        RUN_VALIDATION_CLI_PATH.read_text(encoding="utf-8"), filename=str(RUN_VALIDATION_CLI_PATH)
    )
    forbidden_calls = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in {"getenv", "environ"}:
            forbidden_calls.append((node.attr, node.lineno))
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "getenv"
        ):
            forbidden_calls.append(("getenv", node.lineno))
    assert forbidden_calls == [], (
        f"scripts/run_validation.py must never read an environment variable itself: "
        f"{forbidden_calls}"
    )
    imported_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported_modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imported_modules.append(node.module)
    assert "dotenv" not in imported_modules
    string_constants = [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]
    assert ".env" not in string_constants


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
