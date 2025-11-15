"""
Structured logging module for the Olist E-Commerce pipeline.

Provides JSON-formatted logging with context and metadata.
"""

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
    """
    Configure structured logging for the pipeline.

    Args:
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        log_file: Path to log file (optional, logs to console if None)
        json_format: Use JSON format (default: True)

    Returns:
        Configured structlog logger

    Example:
        >>> logger = setup_logging(log_level="INFO", json_format=True)
        >>> logger.info("pipeline_started", pipeline="olist", version="1.0")
    """
    # Configure structlog processors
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

    # Configure standard logging
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=getattr(logging, log_level.upper()),
    )

    # Add file handler if log_file is specified
    if log_file:
        log_path = Path(log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)

        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(getattr(logging, log_level.upper()))
        logging.root.addHandler(file_handler)

    return structlog.get_logger()


def get_logger(name: str = __name__) -> structlog.BoundLogger:
    """
    Get a logger instance with the given name.

    Args:
        name: Logger name (typically __name__)

    Returns:
        structlog logger instance

    Example:
        >>> logger = get_logger(__name__)
        >>> logger.info("processing_started", table="customers", rows=1000)
    """
    return structlog.get_logger(name)


class PipelineLogger:
    """
    Context-aware logger for pipeline operations.

    Automatically adds pipeline metadata to all log messages.
    """

    def __init__(
        self,
        pipeline_name: str,
        task_name: Optional[str] = None,
        execution_id: Optional[str] = None,
    ):
        """
        Initialize pipeline logger with context.

        Args:
            pipeline_name: Name of the pipeline
            task_name: Name of the current task (optional)
            execution_id: Unique execution ID (optional)

        Example:
            >>> logger = PipelineLogger("olist_pipeline", task_name="bronze_ingestion")
            >>> logger.info("started", source="customers.csv")
        """
        self.pipeline_name = pipeline_name
        self.task_name = task_name
        self.execution_id = execution_id or datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self._logger = get_logger()

    def _add_context(self, event: str, **kwargs) -> Dict[str, Any]:
        """Add pipeline context to log event."""
        context = {
            "pipeline": self.pipeline_name,
            "execution_id": self.execution_id,
            **kwargs,
        }
        if self.task_name:
            context["task"] = self.task_name
        return context

    def debug(self, event: str, **kwargs):
        """Log debug message with pipeline context."""
        self._logger.debug(event, **self._add_context(event, **kwargs))

    def info(self, event: str, **kwargs):
        """Log info message with pipeline context."""
        self._logger.info(event, **self._add_context(event, **kwargs))

    def warning(self, event: str, **kwargs):
        """Log warning message with pipeline context."""
        self._logger.warning(event, **self._add_context(event, **kwargs))

    def error(self, event: str, **kwargs):
        """Log error message with pipeline context."""
        self._logger.error(event, **self._add_context(event, **kwargs))

    def critical(self, event: str, **kwargs):
        """Log critical message with pipeline context."""
        self._logger.critical(event, **self._add_context(event, **kwargs))

    def log_execution_start(self, **kwargs):
        """Log the start of a pipeline execution."""
        self.info("execution_started", **kwargs)

    def log_execution_end(self, success: bool = True, **kwargs):
        """Log the end of a pipeline execution."""
        status = "success" if success else "failed"
        self.info("execution_completed", status=status, **kwargs)

    def log_metrics(self, **metrics):
        """Log pipeline metrics."""
        self.info("metrics", **metrics)


# Initialize default logger
setup_logging()
