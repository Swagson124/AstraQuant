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


def test_brokers_base_is_itself_broker_agnostic():
    """brokers/base.py defines the abstraction — it must not depend on any
    concrete broker itself; only brokers/alpaca/ (and future brokers/<x>/)
    may import a broker SDK."""
    offenders = _files_importing_alpaca([SRC_ROOT / "brokers" / "base.py"])
    assert offenders == [], f"brokers/base.py must not import Alpaca: {offenders}"
