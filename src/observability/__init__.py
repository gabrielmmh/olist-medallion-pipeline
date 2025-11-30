"""
Observability module for metrics and monitoring.

This module provides Prometheus metrics integration for the Olist pipeline,
enabling detailed monitoring of pipeline execution, data processing, and errors.
"""

from .metrics import MetricsServer

__all__ = ["MetricsServer"]
