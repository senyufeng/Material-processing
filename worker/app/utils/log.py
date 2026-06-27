"""Logging with rotation — writes to output_root/pipeline.log."""
import logging
import os
from datetime import datetime
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path

_logger: logging.Logger | None = None
_output_root: str = ""


def setup(output_root: str, retention_days: int = 30):
    global _logger, _output_root
    _output_root = output_root
    os.makedirs(output_root, exist_ok=True)

    log_path = os.path.join(output_root, "pipeline.log")
    _logger = logging.getLogger("pipeline")
    _logger.setLevel(logging.DEBUG)

    # Rotate at midnight, keep N days
    handler = TimedRotatingFileHandler(
        log_path, when="midnight", interval=1,
        backupCount=retention_days, encoding="utf-8"
    )
    handler.setFormatter(logging.Formatter(
        "%(asctime)s [%(levelname)-5s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    ))
    _logger.handlers.clear()
    _logger.addHandler(handler)

    # Also print to stdout so docker logs catches it
    if not any(isinstance(h, logging.StreamHandler) for h in _logger.handlers):
        sh = logging.StreamHandler()
        sh.setFormatter(logging.Formatter("[%(levelname)-5s] %(message)s"))
        _logger.addHandler(sh)


def info(msg: str):
    if _logger:
        _logger.info(msg)


def warn(msg: str):
    if _logger:
        _logger.warning(msg)


def error(msg: str):
    if _logger:
        _logger.error(msg)