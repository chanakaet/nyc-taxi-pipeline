"""Structured (JSON) logging — the pipeline's durable audit trail.

This is deliberately separate from Prefect's own get_run_logger(), which the
task/flow functions already use for human-readable console output during a
run. get_run_logger() output disappears with the terminal (or lives only in
Prefect's ephemeral local server); it doesn't give you a persisted, greppable
record of what a specific past run actually did. This module writes one JSON
object per line to logs/etl_<run timestamp>.jsonl — start/end times, row
counts per stage, and errors, all as structured fields rather than prose —
so "did last night's load actually work, and how many rows did it drop" is
a `jq` one-liner against a file, not a search through scrollback.
"""
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import structlog

from etl.config import PROJECT_ROOT

LOG_DIR = PROJECT_ROOT / "logs"
LOG_DIR.mkdir(exist_ok=True)

_configured = False
_log_file_path: Optional[Path] = None


def _run_timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def configure_logging() -> Path:
    """Idempotent: the first call in a process picks the run's log file and
    wires structlog to it; later calls just return that same path.
    """
    global _configured, _log_file_path
    if _configured:
        return _log_file_path

    _log_file_path = LOG_DIR / f"etl_{_run_timestamp()}.jsonl"

    file_handler = logging.FileHandler(_log_file_path)
    file_handler.setFormatter(logging.Formatter("%(message)s"))

    stdlib_logger = logging.getLogger("etl.structured")
    stdlib_logger.setLevel(logging.INFO)
    stdlib_logger.addHandler(file_handler)
    stdlib_logger.propagate = False  # don't also dump JSON into Prefect's console stream

    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.add_log_level,
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    _configured = True
    return _log_file_path


def get_logger(**bind):
    """Returns a structlog logger bound to logs/etl_<run>.jsonl, pre-bound
    with any given key=value context (e.g. flow=..., month=...).
    """
    configure_logging()
    return structlog.get_logger("etl.structured").bind(**bind)


def current_log_file() -> Optional[Path]:
    return _log_file_path
