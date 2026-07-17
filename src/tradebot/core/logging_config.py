"""Centralized structured logging.

Configures the shared "tradebot" logger with JSON-formatted console and
rotating-file handlers, driven by config/settings.yaml (CLAUDE.md rule #7:
config in YAML, nothing hardcoded). Every module logs through this one
pipeline so monitoring/reporting can parse log lines as JSON without
knowing anything about how they were produced.
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path

from tradebot.core.config import LoggingConfig, load_settings

LOGGER_NAME = "tradebot"

_MAX_BYTES = 10_000_000
_BACKUP_COUNT = 5

_RESERVED_RECORD_ATTRS = {
    "name",
    "msg",
    "args",
    "levelname",
    "levelno",
    "pathname",
    "filename",
    "module",
    "exc_info",
    "exc_text",
    "stack_info",
    "lineno",
    "funcName",
    "created",
    "msecs",
    "relativeCreated",
    "thread",
    "threadName",
    "processName",
    "process",
    "taskName",
}


class JsonFormatter(logging.Formatter):
    """Formats each log record as a single-line JSON object.

    Any extra fields attached via `logger.info(msg, extra={...})` are merged
    into the output — this is how callers (risk, execution, strategies) add
    structured context like symbol or order_id for downstream consumers.
    """

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "function": record.funcName,
            "line": record.lineno,
        }
        extras = {
            key: value
            for key, value in record.__dict__.items()
            if key not in _RESERVED_RECORD_ATTRS and key not in payload
        }
        payload.update(extras)
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(
    logging_config: LoggingConfig | None = None,
    log_dir: Path | None = None,
) -> logging.Logger:
    """Configure and return the shared "tradebot" logger.

    Idempotent: safe to call more than once (e.g. from multiple entry
    points or in tests) — existing handlers are closed and replaced rather
    than duplicated.
    """
    if logging_config is None:
        logging_config = load_settings().logging

    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(logging_config.level)
    logger.propagate = False

    for handler in logger.handlers[:]:
        handler.close()
        logger.removeHandler(handler)

    formatter = JsonFormatter()

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    resolved_log_dir = log_dir if log_dir is not None else Path(logging_config.directory)
    resolved_log_dir.mkdir(parents=True, exist_ok=True)
    file_handler = RotatingFileHandler(
        resolved_log_dir / logging_config.filename,
        maxBytes=_MAX_BYTES,
        backupCount=_BACKUP_COUNT,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    return logger


def get_logger(name: str) -> logging.Logger:
    """Return a child logger under the "tradebot" namespace."""
    return logging.getLogger(f"{LOGGER_NAME}.{name}")
