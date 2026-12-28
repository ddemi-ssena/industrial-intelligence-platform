"""Log output of the services: text for people, or one JSON object per line (docs/observability.md).

`IIP_LOG_FORMAT` chooses; the containers set `json`. Each command passes `log_handler(...)` to
`logging.basicConfig`. Fields come from the `extra` argument of the log call.
"""

import json
import logging
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Final

FORMAT_VARIABLE: Final = "IIP_LOG_FORMAT"
TEXT_FORMAT: Final = "%(asctime)s %(levelname)s %(name)s %(message)s"

# What every record carries by itself; anything else in it came from `extra`.
_STANDARD: Final = frozenset(vars(logging.makeLogRecord({}))) | {"message", "asctime", "taskName"}


class JsonFormatter(logging.Formatter):
    """One JSON object per record. The output is ASCII (other characters are escaped), so it is
    valid UTF-8 whatever the console's encoding is."""

    def __init__(self, service: str) -> None:
        super().__init__()
        self._service = service

    def format(self, record: logging.LogRecord) -> str:
        time = datetime.fromtimestamp(record.created, UTC)
        base: dict[str, Any] = {
            "ts": time.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "service": self._service,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            base["exception"] = self.formatException(record.exc_info)
        extra = {k: v for k, v in vars(record).items() if k not in _STANDARD and k not in base}
        try:
            return json.dumps(base | extra, default=str, allow_nan=False)
        except (TypeError, ValueError):  # NaN, a non-string key, a cycle: keep the line anyway
            return json.dumps(base | {k: str(v) for k, v in extra.items()})


def log_handler(env: Mapping[str, str], service: str) -> logging.Handler:
    """A stderr handler in the format `IIP_LOG_FORMAT` asks for; raises `ValueError` if unknown."""
    choice = env.get(FORMAT_VARIABLE) or "text"
    if choice not in ("text", "json"):
        raise ValueError(f"{FORMAT_VARIABLE} must be text or json, got {choice!r}")
    handler = logging.StreamHandler()
    handler.setFormatter(
        JsonFormatter(service) if choice == "json" else logging.Formatter(TEXT_FORMAT)
    )
    return handler
