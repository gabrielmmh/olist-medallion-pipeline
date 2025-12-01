"""Structured logging for the Olist pipeline."""

import logging
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional

import structlog


def setup_logging(
    log_level: str = "INFO",
    log_file: Optional[str] = None,
    json_format: bool = True,
) -> structlog.BoundLogger:
    """Configure structured logging for the pipeline."""
    processors = [
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
    ]

    if json_format:
        processors.append(structlog.processors.JSONRenderer())
    else:
        processors.append(structlog.dev.ConsoleRenderer())

    structlog.configure(
        processors=processors,
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=getattr(logging, log_level.upper()),
    )

    if log_file:
        log_path = Path(log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)

        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(getattr(logging, log_level.upper()))
        logging.root.addHandler(file_handler)

    return structlog.get_logger()


def get_logger(name: str = __name__) -> structlog.BoundLogger:
    return structlog.get_logger(name)


class PipelineLogger:
    """Context-aware logger that adds pipeline metadata to all log messages."""

    def __init__(
        self,
        pipeline_name: str,
        task_name: Optional[str] = None,
        execution_id: Optional[str] = None,
    ):
        self.pipeline_name = pipeline_name
        self.task_name = task_name
        self.execution_id = execution_id or datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self._logger = get_logger()

    def _add_context(self, event: str, **kwargs) -> Dict[str, Any]:
        context = {
            "pipeline": self.pipeline_name,
            "execution_id": self.execution_id,
            **kwargs,
        }
        if self.task_name:
            context["task"] = self.task_name
        return context

    def debug(self, event: str, **kwargs):
        self._logger.debug(event, **self._add_context(event, **kwargs))

    def info(self, event: str, **kwargs):
        self._logger.info(event, **self._add_context(event, **kwargs))

    def warning(self, event: str, **kwargs):
        self._logger.warning(event, **self._add_context(event, **kwargs))

    def error(self, event: str, **kwargs):
        self._logger.error(event, **self._add_context(event, **kwargs))

    def critical(self, event: str, **kwargs):
        self._logger.critical(event, **self._add_context(event, **kwargs))

    def log_execution_start(self, **kwargs):
        self.info("execution_started", **kwargs)

    def log_execution_end(self, success: bool = True, **kwargs):
        status = "success" if success else "failed"
        self.info("execution_completed", status=status, **kwargs)

    def log_metrics(self, **metrics):
        self.info("metrics", **metrics)


setup_logging()
