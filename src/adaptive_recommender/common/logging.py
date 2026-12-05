"""Structured JSON logging configuration for the adaptive recommender system (F-04)."""

from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Any, TextIO

STANDARD_RECORD_ATTRS: frozenset[str] = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "module",
        "msecs",
        "message",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "thread",
        "threadName",
        "taskName",
    }
)


class JSONFormatter(logging.Formatter):
    """Formatter that serializes Python LogRecord objects into single-line JSON."""

    def __init__(
        self,
        fmt: str | None = None,
        datefmt: str | None = None,
        style: str = "%",
        validate: bool = True,
        *,
        include_extras: bool = True,
    ) -> None:
        super().__init__(fmt=fmt, datefmt=datefmt, style=style, validate=validate)
        self.include_extras = include_extras

    def format(self, record: logging.LogRecord) -> str:
        # Generate ISO-8601 UTC timestamp
        timestamp = datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat()

        log_data: dict[str, Any] = {
            "timestamp": timestamp,
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        # Extract extra metadata passed via logger calls
        if self.include_extras:
            extras: dict[str, Any] = {}
            for key, val in record.__dict__.items():
                if key not in STANDARD_RECORD_ATTRS and not key.startswith("_"):
                    extras[key] = val

            if extras:
                log_data["extra"] = extras
                # Expose metadata keys at top-level if they do not collide
                for k, v in extras.items():
                    if k not in log_data:
                        log_data[k] = v

        # Format exception information if present
        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)

        if record.stack_info:
            log_data["stack_info"] = self.formatStack(record.stack_info)

        return json.dumps(log_data, default=str)


def setup_logging(
    level: str | int | None = None,
    stream: TextIO | None = None,
    json_format: bool = True,
    logger_name: str | None = None,
) -> logging.Logger:
    """Configure structured logging with JSONFormatter.

    Args:
        level: Logging level (e.g. logging.INFO, "INFO", "DEBUG").
        stream: Output stream (default: sys.stdout).
        json_format: When True, formats output as JSON; otherwise standard text.
        logger_name: Name of logger to configure (None = root logger).

    Returns:
        The configured logger instance.
    """
    if level is None:
        env_level = os.environ.get("LOG_LEVEL", "INFO").upper()
        resolved_level = getattr(logging, env_level, logging.INFO)
    elif isinstance(level, str):
        resolved_level = getattr(logging, level.upper(), logging.INFO)
    else:
        resolved_level = level

    target_logger = logging.getLogger(logger_name)
    target_logger.setLevel(resolved_level)

    handler = logging.StreamHandler(stream or sys.stdout)
    handler.setLevel(resolved_level)

    if json_format:
        handler.setFormatter(JSONFormatter())
    else:
        handler.setFormatter(
            logging.Formatter("[%(asctime)s] %(levelname)s in %(name)s: %(message)s")
        )

    # Avoid adding duplicate handlers if setup_logging is called multiple times
    target_logger.handlers = [handler]
    target_logger.propagate = False if logger_name else True

    return target_logger


def get_logger(name: str | None = None) -> logging.Logger:
    """Retrieve a logger instance by name."""
    return logging.getLogger(name)
