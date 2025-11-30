"""
Prometheus metrics management for Olist pipeline.

This module provides a singleton MetricsServer that manages all Prometheus metrics
for the data pipeline, including counters, histograms, and gauges for monitoring
Bronze, Silver, and Gold layer operations.

Usage:
    from src.observability.metrics import MetricsServer

    # Start the metrics HTTP server
    MetricsServer.start_server(port=8000)

    # Get instance and record metrics
    metrics = MetricsServer.get_instance()
    metrics.bronze_records_ingested.labels(dataset='customers', table='raw_customers').inc(1000)
"""

import os
import socket
import threading
import logging
from typing import Optional

from prometheus_client import Counter, Histogram, Gauge, start_http_server, push_to_gateway, REGISTRY

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class MetricsServer:
    """
    Singleton class managing Prometheus metrics and HTTP server.

    This class provides a centralized location for all pipeline metrics and ensures
    only one metrics server instance runs per process.

    Attributes:
        _instance: Singleton instance
        _lock: Thread lock for safe initialization
        _started: Flag indicating if server has been started
        _enabled: Flag indicating if metrics collection is enabled
    """

    _instance: Optional['MetricsServer'] = None
    _lock = threading.Lock()
    _started = False
    _enabled = True

    # ============================================================================
    # BRONZE LAYER METRICS
    # ============================================================================

    bronze_records_ingested = Counter(
        'olist_bronze_records_ingested_total',
        'Total records ingested into Bronze layer',
        ['dataset', 'table']
    )

    bronze_ingestion_duration = Histogram(
        'olist_bronze_ingestion_duration_seconds',
        'Time to ingest a dataset into Bronze layer',
        ['dataset', 'table'],
        buckets=[1, 5, 10, 30, 60, 120, 300]
    )

    bronze_ingestion_errors = Counter(
        'olist_bronze_ingestion_errors_total',
        'Total ingestion errors in Bronze layer',
        ['dataset', 'table', 'error_type']
    )

    bronze_validation_errors = Counter(
        'olist_bronze_validation_errors_total',
        'Total CSV validation errors in Bronze layer',
        ['dataset', 'error_type']
    )

    bronze_records_rejected = Counter(
        'olist_bronze_records_rejected_total',
        'Total records rejected in Bronze layer (duplicates, validation)',
        ['dataset', 'reason']
    )

    bronze_files_processed = Counter(
        'olist_bronze_files_processed_total',
        'Total files processed in Bronze layer',
        ['dataset', 'status']
    )

    # ============================================================================
    # SILVER LAYER METRICS
    # ============================================================================

    silver_records_transformed = Counter(
        'olist_silver_records_transformed_total',
        'Total records transformed in Silver layer',
        ['source_table', 'target_table', 'transformer']
    )

    silver_transformation_duration = Histogram(
        'olist_silver_transformation_duration_seconds',
        'Time to transform data in Silver layer',
        ['source_table', 'target_table', 'transformer'],
        buckets=[5, 10, 30, 60, 120, 300, 600]
    )

    silver_transformation_errors = Counter(
        'olist_silver_transformation_errors_total',
        'Total transformation errors in Silver layer',
        ['transformer', 'error_type']
    )

    silver_records_rejected = Counter(
        'olist_silver_records_rejected_total',
        'Total records rejected in Silver layer',
        ['transformer', 'reason']
    )

    silver_transformations_total = Counter(
        'olist_silver_transformations_total',
        'Total transformations executed in Silver layer',
        ['transformer', 'status']
    )

    # ============================================================================
    # GOLD LAYER METRICS
    # ============================================================================

    gold_records_loaded = Counter(
        'olist_gold_records_loaded_total',
        'Total records loaded to Gold layer',
        ['table_name', 'table_type']
    )

    gold_build_duration = Histogram(
        'olist_gold_build_duration_seconds',
        'Time to build dimension or fact table in Gold layer',
        ['table_name', 'table_type'],
        buckets=[10, 30, 60, 120, 300, 600, 1200]
    )

    gold_build_errors = Counter(
        'olist_gold_build_errors_total',
        'Total build errors in Gold layer',
        ['table_name', 'error_type']
    )

    gold_records_rejected = Counter(
        'olist_gold_records_rejected_total',
        'Total records rejected in Gold layer',
        ['table_name', 'reason']
    )

    gold_builds_total = Counter(
        'olist_gold_builds_total',
        'Total builds executed in Gold layer',
        ['table_name', 'table_type', 'status']
    )

    # ============================================================================
    # PIPELINE-LEVEL METRICS
    # ============================================================================

    pipeline_executions_total = Counter(
        'olist_pipeline_executions_total',
        'Total pipeline executions by layer',
        ['layer', 'status']
    )

    pipeline_duration = Histogram(
        'olist_pipeline_duration_seconds',
        'Pipeline execution time by layer',
        ['layer'],
        buckets=[60, 300, 600, 1200, 1800, 3600]
    )

    pipeline_records_processed = Counter(
        'olist_pipeline_records_processed_total',
        'Total records processed by pipeline layer',
        ['layer']
    )

    pipeline_current_status = Gauge(
        'olist_pipeline_current_status',
        'Current pipeline status (0=idle, 1=running, 2=success, 3=failed)',
        ['layer']
    )

    pipeline_last_success_timestamp = Gauge(
        'olist_pipeline_last_success_timestamp',
        'Unix timestamp of last successful execution',
        ['layer']
    )

    # ============================================================================
    # SYSTEM METRICS
    # ============================================================================

    metrics_server_info = Gauge(
        'olist_metrics_server_info',
        'Metrics server information (always 1)',
        ['version', 'hostname']
    )

    def __init__(self):
        """Initialize MetricsServer instance."""
        self._hostname = socket.gethostname()
        self._version = "1.0.0"

        # Set server info metric
        if self._enabled:
            try:
                self.metrics_server_info.labels(
                    version=self._version,
                    hostname=self._hostname
                ).set(1)
            except Exception as e:
                logger.warning(f"Failed to set server info metric: {e}")

    @classmethod
    def get_instance(cls) -> 'MetricsServer':
        """
        Get singleton instance of MetricsServer.

        Thread-safe singleton pattern implementation.

        Returns:
            MetricsServer: The singleton instance
        """
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = cls()
        return cls._instance

    @classmethod
    def start_server(cls, port: int = 8000) -> bool:
        """
        Start Prometheus metrics HTTP server.

        Starts an HTTP server on the specified port to expose metrics for Prometheus
        scraping. This method is idempotent - calling it multiple times will not
        start multiple servers.

        The server runs in a background thread and does not block execution.
        If the port is already in use or metrics are disabled, the server will
        not start, but no exception will be raised.

        Args:
            port: Port number for metrics HTTP server (default: 8000)

        Returns:
            bool: True if server started successfully, False otherwise

        Example:
            >>> MetricsServer.start_server(port=8000)
            True
        """
        # Check if metrics are enabled via environment variable
        enable_metrics = os.getenv('ENABLE_METRICS', 'true').lower()
        if enable_metrics not in ('true', '1', 'yes'):
            cls._enabled = False
            logger.info("Metrics collection is disabled (ENABLE_METRICS=false)")
            return False

        with cls._lock:
            if cls._started:
                logger.debug(f"Metrics server already started on port {port}")
                return True

            # Check if port is in use
            if cls._is_port_in_use(port):
                logger.warning(
                    f"Port {port} is already in use. Metrics server will not start. "
                    f"Pipeline will continue without metrics."
                )
                cls._enabled = False
                return False

            try:
                # Start HTTP server in background thread
                start_http_server(port)
                cls._started = True
                logger.info(f"✓ Metrics server started successfully on port {port}")
                logger.info(f"  Access metrics at: http://localhost:{port}/metrics")
                return True

            except OSError as e:
                logger.warning(
                    f"Failed to start metrics server on port {port}: {e}. "
                    f"Pipeline will continue without metrics."
                )
                cls._enabled = False
                return False

            except Exception as e:
                logger.error(
                    f"Unexpected error starting metrics server: {e}. "
                    f"Pipeline will continue without metrics."
                )
                cls._enabled = False
                return False

    @staticmethod
    def _is_port_in_use(port: int) -> bool:
        """
        Check if a port is already in use.

        Args:
            port: Port number to check

        Returns:
            bool: True if port is in use, False otherwise
        """
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(('', port))
                return False
            except OSError:
                return True

    @classmethod
    def is_enabled(cls) -> bool:
        """
        Check if metrics collection is enabled.

        Returns:
            bool: True if metrics are enabled, False otherwise
        """
        return cls._enabled

    # ============================================================================
    # HELPER METHODS FOR METRIC RECORDING
    # ============================================================================

    def record_bronze_ingestion_success(
        self,
        dataset: str,
        table: str,
        records_count: int,
        duration_seconds: float
    ) -> None:
        """
        Record successful Bronze layer ingestion.

        Args:
            dataset: Dataset name (e.g., 'customers')
            table: Table name (e.g., 'raw_customers')
            records_count: Number of records ingested
            duration_seconds: Execution time in seconds
        """
        if not self._enabled:
            return

        try:
            self.bronze_records_ingested.labels(dataset=dataset, table=table).inc(records_count)
            self.bronze_ingestion_duration.labels(dataset=dataset, table=table).observe(duration_seconds)
            self.bronze_files_processed.labels(dataset=dataset, status='success').inc()
        except Exception as e:
            logger.debug(f"Failed to record bronze ingestion success metrics: {e}")

    def record_bronze_ingestion_failure(
        self,
        dataset: str,
        table: str,
        error_type: str
    ) -> None:
        """
        Record failed Bronze layer ingestion.

        Args:
            dataset: Dataset name
            table: Table name
            error_type: Type of error (exception class name)
        """
        if not self._enabled:
            return

        try:
            self.bronze_ingestion_errors.labels(
                dataset=dataset,
                table=table,
                error_type=error_type
            ).inc()
            self.bronze_files_processed.labels(dataset=dataset, status='failed').inc()
        except Exception as e:
            logger.debug(f"Failed to record bronze ingestion failure metrics: {e}")

    def record_silver_transformation_success(
        self,
        source_table: str,
        target_table: str,
        transformer: str,
        records_count: int,
        duration_seconds: float,
        records_rejected: int = 0
    ) -> None:
        """
        Record successful Silver layer transformation.

        Args:
            source_table: Source table name
            target_table: Target table name
            transformer: Transformer name
            records_count: Number of records transformed
            duration_seconds: Execution time in seconds
            records_rejected: Number of records rejected (optional)
        """
        if not self._enabled:
            return

        try:
            self.silver_records_transformed.labels(
                source_table=source_table,
                target_table=target_table,
                transformer=transformer
            ).inc(records_count)

            self.silver_transformation_duration.labels(
                source_table=source_table,
                target_table=target_table,
                transformer=transformer
            ).observe(duration_seconds)

            self.silver_transformations_total.labels(
                transformer=transformer,
                status='success'
            ).inc()

            if records_rejected > 0:
                self.silver_records_rejected.labels(
                    transformer=transformer,
                    reason='duplicate'
                ).inc(records_rejected)

        except Exception as e:
            logger.debug(f"Failed to record silver transformation success metrics: {e}")

    def record_silver_transformation_failure(
        self,
        transformer: str,
        error_type: str
    ) -> None:
        """
        Record failed Silver layer transformation.

        Args:
            transformer: Transformer name
            error_type: Type of error (exception class name)
        """
        if not self._enabled:
            return

        try:
            self.silver_transformation_errors.labels(
                transformer=transformer,
                error_type=error_type
            ).inc()

            self.silver_transformations_total.labels(
                transformer=transformer,
                status='failed'
            ).inc()
        except Exception as e:
            logger.debug(f"Failed to record silver transformation failure metrics: {e}")

    def record_gold_build_success(
        self,
        table_name: str,
        table_type: str,
        records_count: int,
        duration_seconds: float
    ) -> None:
        """
        Record successful Gold layer build.

        Args:
            table_name: Table name (e.g., 'dim_customer')
            table_type: Type of table ('dimension' or 'fact')
            records_count: Number of records loaded
            duration_seconds: Execution time in seconds
        """
        if not self._enabled:
            return

        try:
            self.gold_records_loaded.labels(
                table_name=table_name,
                table_type=table_type
            ).inc(records_count)

            self.gold_build_duration.labels(
                table_name=table_name,
                table_type=table_type
            ).observe(duration_seconds)

            self.gold_builds_total.labels(
                table_name=table_name,
                table_type=table_type,
                status='success'
            ).inc()
        except Exception as e:
            logger.debug(f"Failed to record gold build success metrics: {e}")

    def record_gold_build_failure(
        self,
        table_name: str,
        table_type: str,
        error_type: str
    ) -> None:
        """
        Record failed Gold layer build.

        Args:
            table_name: Table name
            table_type: Type of table ('dimension' or 'fact')
            error_type: Type of error (exception class name)
        """
        if not self._enabled:
            return

        try:
            self.gold_build_errors.labels(
                table_name=table_name,
                error_type=error_type
            ).inc()

            self.gold_builds_total.labels(
                table_name=table_name,
                table_type=table_type,
                status='failed'
            ).inc()
        except Exception as e:
            logger.debug(f"Failed to record gold build failure metrics: {e}")

    def record_pipeline_execution(
        self,
        layer: str,
        status: str,
        duration_seconds: float,
        records_processed: int = 0
    ) -> None:
        """
        Record pipeline execution metrics.

        Args:
            layer: Pipeline layer ('bronze', 'silver', 'gold', or 'complete')
            status: Execution status ('success' or 'failed')
            duration_seconds: Execution time in seconds
            records_processed: Total records processed (optional)
        """
        if not self._enabled:
            return

        try:
            self.pipeline_executions_total.labels(layer=layer, status=status).inc()
            self.pipeline_duration.labels(layer=layer).observe(duration_seconds)

            if records_processed > 0:
                self.pipeline_records_processed.labels(layer=layer).inc(records_processed)

            if status == 'success':
                import time
                self.pipeline_current_status.labels(layer=layer).set(2)  # 2=success
                self.pipeline_last_success_timestamp.labels(layer=layer).set(time.time())
            else:
                self.pipeline_current_status.labels(layer=layer).set(3)  # 3=failed

        except Exception as e:
            logger.debug(f"Failed to record pipeline execution metrics: {e}")

    def set_pipeline_status(self, layer: str, status: int) -> None:
        """
        Set current pipeline status.

        Args:
            layer: Pipeline layer
            status: Status code (0=idle, 1=running, 2=success, 3=failed)
        """
        if not self._enabled:
            return

        try:
            self.pipeline_current_status.labels(layer=layer).set(status)
        except Exception as e:
            logger.debug(f"Failed to set pipeline status: {e}")

    @classmethod
    def push_metrics(cls, job_name: str = 'olist_pipeline') -> bool:
        """
        Push all metrics to Prometheus Pushgateway.

        This method should be called at the end of batch jobs (like the data pipeline)
        to persist metrics before the container terminates. The Pushgateway acts as
        an intermediary that stores metrics and allows Prometheus to scrape them.

        Args:
            job_name: Job identifier for grouping metrics in Pushgateway (default: 'olist_pipeline')

        Returns:
            bool: True if metrics were pushed successfully, False otherwise

        Example:
            >>> MetricsServer.push_metrics('olist_pipeline')
            True
        """
        if not cls._enabled:
            logger.debug("Metrics disabled, skipping push to Pushgateway")
            return False

        pushgateway_url = os.getenv('PUSHGATEWAY_URL', 'pushgateway:9091')

        try:
            push_to_gateway(pushgateway_url, job=job_name, registry=REGISTRY)
            logger.info(f"✓ Metrics pushed to Pushgateway at {pushgateway_url}")
            return True
        except Exception as e:
            logger.warning(f"Failed to push metrics to Pushgateway: {e}")
            return False
