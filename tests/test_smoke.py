"""Smoke test: every tradebot subpackage must import cleanly."""

import importlib

SUBPACKAGES = [
    "tradebot",
    "tradebot.core",
    "tradebot.data",
    "tradebot.brokers",
    "tradebot.brokers.alpaca",
    "tradebot.strategies",
    "tradebot.risk",
    "tradebot.execution",
    "tradebot.portfolio",
    "tradebot.backtest",
    "tradebot.analytics",
    "tradebot.monitoring",
    "tradebot.reporting",
]


def test_all_subpackages_import():
    for name in SUBPACKAGES:
        importlib.import_module(name)
