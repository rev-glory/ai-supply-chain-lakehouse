# File: config/logging_setup.py
# Purpose: Sends all log output to stdout as one JSON object per line.
# Contents: _RESERVED (standard LogRecord attribute names), JsonFormatter, configure().
# Depends on: Python standard library only (json, logging, datetime).
# Used by: Entry-point scripts and modules that call configure() at startup.

import json
import logging
from datetime import UTC, datetime

# Attribute names that every LogRecord has. Anything else on a record was passed in
# through the `extra=` argument and should be copied into the JSON output.
_RESERVED = set(logging.LogRecord("", 0, "", 0, "", (), None).__dict__)


class JsonFormatter(logging.Formatter):
    """Formats a log record as a single JSON line."""

    def format(self, record: logging.LogRecord) -> str:
        """Return the record as a JSON string with timestamp, level, logger, message, and extra fields.

        Args:
            record: The log record to format.

        Returns:
            One line of JSON. Values that are not JSON-serializable are converted to strings.
        """
        payload = {
            "ts": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        # Copy extra fields passed via logger.info(..., extra={...}).
        # Skip private attributes that start with an underscore.
        for key, value in record.__dict__.items():
            if key not in _RESERVED and not key.startswith("_"):
                payload[key] = value
        return json.dumps(payload, default=str)


def configure(level=logging.INFO):
    """Route the root logger to stdout using JsonFormatter.

    Replaces any existing root handlers, so calling it twice does not duplicate output.

    Args:
        level: Minimum log level for the root logger. Defaults to logging.INFO.
    """
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)