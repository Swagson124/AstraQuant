"""Tests for tradebot.core.logging_config: JSON structure, handlers, idempotency."""

import json
import logging

from tradebot.core.config import LoggingConfig
from tradebot.core.logging_config import LOGGER_NAME, configure_logging, get_logger


def _read_json_lines(path):
    with path.open("r", encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def test_configure_logging_writes_json_to_file(tmp_path):
    logger = configure_logging(LoggingConfig(level="INFO"), log_dir=tmp_path)
    logger.info("hello world")
    for handler in logger.handlers:
        handler.flush()

    lines = _read_json_lines(tmp_path / "tradebot.log")
    assert len(lines) == 1
    record = lines[0]
    assert record["message"] == "hello world"
    assert record["level"] == "INFO"
    assert record["logger"] == LOGGER_NAME
    assert "timestamp" in record
    assert "module" in record
    assert "function" in record
    assert "line" in record


def test_extra_fields_are_included_in_json(tmp_path):
    logger = configure_logging(LoggingConfig(level="INFO"), log_dir=tmp_path)
    logger.info("signal generated", extra={"symbol": "SPY", "strategy": "mean_reversion"})
    for handler in logger.handlers:
        handler.flush()

    record = _read_json_lines(tmp_path / "tradebot.log")[0]
    assert record["symbol"] == "SPY"
    assert record["strategy"] == "mean_reversion"


def test_configure_logging_is_idempotent(tmp_path):
    configure_logging(LoggingConfig(level="INFO"), log_dir=tmp_path)
    configure_logging(LoggingConfig(level="INFO"), log_dir=tmp_path)
    logger = logging.getLogger(LOGGER_NAME)

    assert len(logger.handlers) == 2  # console + file, not duplicated


def test_get_logger_returns_child_of_tradebot_namespace():
    child = get_logger("risk")
    assert child.name == "tradebot.risk"


def test_respects_configured_level(tmp_path):
    logger = configure_logging(LoggingConfig(level="WARNING"), log_dir=tmp_path)
    logger.info("should not appear")
    logger.warning("should appear")
    for handler in logger.handlers:
        handler.flush()

    lines = _read_json_lines(tmp_path / "tradebot.log")
    assert len(lines) == 1
    assert lines[0]["message"] == "should appear"
