"""Structured JSON logging. Every record carries whichever of org/execution/task/agent id
is in scope, so one grep links a browser click to a line of script output."""
from __future__ import annotations

import json
import logging
import logging.handlers
import sys
from pathlib import Path
from typing import Any

_CONTEXT_FIELDS = ("org_id", "execution_id", "task_id", "agent_id", "replica_id")

# uvicorn installs its own handlers with propagate=False, which would keep its startup
# and error lines out of our file. Reset them so everything lands in one place.
_UVICORN_LOGGERS = ("uvicorn", "uvicorn.error", "uvicorn.access")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key in _CONTEXT_FIELDS:
            value = getattr(record, key, None)
            if value is not None:
                payload[key] = value
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(level: str = "INFO", json_output: bool = True, *,
                      file_path: str = "", max_mb: int = 50,
                      file_count: int = 5) -> None:
    """Send the root logger to stdout, and to a rotating file when `file_path` is set.

    `file_count` is the total number of files kept, the live one included, so the log
    occupies at most `max_mb * file_count` on disk.
    """
    formatter: logging.Formatter = (
        JsonFormatter() if json_output
        else logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s"))

    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    file_error: Exception | None = None
    if file_path:
        try:
            path = Path(file_path)
            path.parent.mkdir(parents=True, exist_ok=True)
            handlers.append(logging.handlers.RotatingFileHandler(
                path, maxBytes=max(1, max_mb) * 1024 * 1024,
                backupCount=max(0, file_count - 1), encoding="utf-8"))
        except OSError as exc:
            # An unwritable log directory must not stop the service from booting; the
            # stdout handler still works, and the warning below says why.
            file_error = exc

    for handler in handlers:
        handler.setFormatter(formatter)
    root = logging.getLogger()
    root.handlers[:] = handlers
    root.setLevel(level.upper())

    for name in _UVICORN_LOGGERS:
        uvicorn_logger = logging.getLogger(name)
        uvicorn_logger.handlers.clear()
        uvicorn_logger.propagate = True
    # uvicorn's access log duplicates our request logging and is noisy in JSON mode.
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)

    if file_error is not None:
        logging.getLogger("zidane.logging").warning(
            "file logging disabled, cannot write %s: %s", file_path, file_error)
