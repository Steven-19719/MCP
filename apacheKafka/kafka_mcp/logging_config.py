"""
Logging setup: DEBUG / INFO / WARN / ERROR / FATAL with rolling log files.

Python's ``logging`` module ships DEBUG(10), INFO(20), WARNING(30), ERROR(40) and
CRITICAL(50). To match the Kafka/log4j vocabulary used by operators we rename
WARNING -> ``WARN`` and CRITICAL -> ``FATAL`` so they appear that way in log lines.
``logger.warning()`` / ``logger.fatal()`` (an alias of ``critical()``) keep working.

Rolling policy (defaults, configurable in .env):
    * ``RotatingFileHandler`` with ``maxBytes = 10 MB``
    * ``backupCount = 9``  ->  kafka_mcp.log + kafka_mcp.log.1 ... .9 = 10 files max
      (100 MB worst case). When the active file hits 10 MB it is renamed to ``.1``,
      the old ``.1`` becomes ``.2`` ... and the oldest (``.9``) is deleted.

IMPORTANT: with the stdio transport, stdout carries the MCP JSON-RPC stream. Any
stray print/log on stdout corrupts the protocol, so console logs go to **stderr**.
"""

from __future__ import annotations

import logging
import re
import sys
from logging.handlers import RotatingFileHandler
from typing import Any

from .settings import KafkaMCPSettings

# Config/property names whose values must never reach the log file or the agent
# (sasl.jaas.config, ssl.keystore.password, *.secret ...).
SENSITIVE_KEY_RE = re.compile(r"password|secret|jaas|credential|token", re.IGNORECASE)
REDACTED = "<redacted>"
# "...password=xyz" / "...Password: xyz" inside free text such as JVM options
# (-Djavax.net.ssl.keyStorePassword=xyz) or JAAS strings (password="xyz").
_INLINE_SECRET_RE = re.compile(
    r"((?:password|secret|token)[\w.-]*\s*[=:]\s*)(\"[^\"]*\"|'[^']*'|[^\s;,]+)", re.IGNORECASE
)


def redact(value: Any) -> Any:
    """Recursively mask secrets in dicts, lists and strings.

    * dict values whose key matches ``SENSITIVE_KEY_RE`` are replaced entirely
    * ``password=...``-style fragments inside strings are masked

    Use it on anything that is logged and may contain config values, e.g. tool
    arguments: ``log.info("args=%s", redact(kwargs))``.
    """
    if isinstance(value, dict):
        return {
            k: (REDACTED if isinstance(k, str) and SENSITIVE_KEY_RE.search(k) and v is not None else redact(v))
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact(v) for v in value]
    if isinstance(value, str):
        return _INLINE_SECRET_RE.sub(rf"\1{REDACTED}", value)
    return value

# Level aliases ---------------------------------------------------------------
WARN = logging.WARNING
FATAL = logging.CRITICAL
logging.addLevelName(WARN, "WARN")
logging.addLevelName(FATAL, "FATAL")

# Map textual levels from the .env file (both spellings accepted) to numbers.
_LEVELS = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARN": WARN,
    "WARNING": WARN,
    "ERROR": logging.ERROR,
    "FATAL": FATAL,
    "CRITICAL": FATAL,
}

LOG_FORMAT = "%(asctime)s.%(msecs)03d %(levelname)-5s [%(threadName)s] %(name)s:%(lineno)d - %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

# Root logger name for the whole package; modules use logging.getLogger(__name__),
# which yields children such as "kafka_mcp.kafka_admin".
PACKAGE_LOGGER = "kafka_mcp"


def setup_logging(settings: KafkaMCPSettings) -> logging.Logger:
    """Configure the package logger once and return it.

    Calling it more than once is harmless: existing handlers are replaced, so
    reloading the server never duplicates log lines.
    """
    level = _LEVELS[settings.log_level]
    formatter = logging.Formatter(LOG_FORMAT, DATE_FORMAT)

    logger = logging.getLogger(PACKAGE_LOGGER)
    logger.setLevel(level)
    logger.propagate = False  # don't double-log through the root logger
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()

    # Rolling file handler ------------------------------------------------------
    log_path = settings.log_path
    log_path.parent.mkdir(parents=True, exist_ok=True)
    file_handler = RotatingFileHandler(
        filename=log_path,
        maxBytes=settings.log_max_bytes,
        backupCount=settings.log_backup_count,
        encoding="utf-8",
        delay=True,  # create the file on first write
    )
    file_handler.setLevel(level)
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    # Console handler on STDERR (never stdout, see module docstring) ------------
    if settings.log_to_stderr:
        console = logging.StreamHandler(stream=sys.stderr)
        console.setLevel(level)
        console.setFormatter(formatter)
        logger.addHandler(console)

    # Third-party libraries are chatty at DEBUG; keep them at WARN unless we are
    # debugging ourselves. paramiko in particular logs every SSH packet.
    for noisy in ("paramiko", "mcp", "fastmcp", "httpx", "uvicorn"):
        lib_logger = logging.getLogger(noisy)
        lib_logger.setLevel(WARN if level > logging.DEBUG else logging.INFO)
        lib_logger.handlers = [h for h in logger.handlers]
        lib_logger.propagate = False

    logger.info(
        "Logging initialised: level=%s file=%s rolling=%d x %.1f MB",
        settings.log_level,
        log_path,
        settings.log_backup_count + 1,
        settings.log_max_bytes / (1024 * 1024),
    )
    return logger
