"""
Dimension Builder - Gold Layer

Builds and populates dimension tables from Silver layer data.

Author: Colaborador A
Date: 2025-11-14
"""

import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict

import pandas as pd
from sqlalchemy import text

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.database import get_db
from src.common.logger import PipelineLogger
from src.observability.metrics import MetricsServer


class DimensionBuilder:
    """Base class for dimension building."""

    def __init__(self):
        """Initialize dimension builder."""
        self.db = get_db()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline", task_name="gold_dimension_build"
        )

        # Initialize metrics (fail-safe)
        try:
            self.metrics = MetricsServer.get_instance()
        except Exception as e:
            self.logger.warning(f"Failed to initialize metrics: {e}")
            self.metrics = None

    def log_load(
        self,
        table_name: str,
        records_loaded: int,
        records_updated: int,
        records_rejected: int,
        execution_time: float,
        status: str,
        error_message: str = None,
    ):
        """Log dimension load to database."""
        query = """
            INSERT INTO gold.load_log (
                table_name, records_loaded, records_updated, records_rejected,
                execution_time_seconds, status, error_message, started_at
            ) VALUES (
                :table_name, :records_loaded, :records_updated, :records_rejected,
                :execution_time, :status, :error_message, :started_at
            );
        """

        with self.db.get_connection() as conn:
            conn.execute(
                text(query),
                {
                    "table_name": table_name,
                    "records_loaded": int(records_loaded),
                    "records_updated": int(records_updated),
                    "records_rejected": int(records_rejected),
                    "execution_time": float(execution_time),
                    "status": status,
                    "error_message": error_message,
                    "started_at": datetime.now() - pd.Timedelta(seconds=execution_time),
                },
            )
            conn.commit()


class CustomerDimensionBuilder(DimensionBuilder):
    """Build dim_customer from Silver layer."""

    def build(self) -> Dict:
        """Build customer dimension."""
        start_time = datetime.now()
        self.logger.info("Building dim_customer")

        try:
            # Read from Silver
            df = self.db.read_sql("SELECT * FROM silver.customers;")
            records_read = len(df)

            self.logger.info(f"Read {records_read} customers from Silver")

            # Select and rename columns for dimension
            df_dim = df[
                [
                    "customer_id",
                    "customer_unique_id",
                    "customer_zip_code",
                    "customer_city",
                    "customer_state",
                    "customer_region",
                ]
            ].copy()

            # Truncate and insert
            with self.db.get_connection() as conn:
                conn.execute(
                    text("TRUNCATE TABLE gold.dim_customer RESTART IDENTITY CASCADE;")
                )
                conn.commit()

            records_loaded = self.db.insert_dataframe(
                df=df_dim,
                table_name="dim_customer",
                schema="gold",
                if_exists="append",
                chunksize=1000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_load(
                table_name="dim_customer",
                records_loaded=records_loaded,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(f"dim_customer built: {records_loaded} records")

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_success(
                        table_name="dim_customer",
                        table_type="dimension",
                        records_count=records_loaded,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_loaded": records_loaded,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"dim_customer build failed: {e}", exc_info=True)

            self.log_load(
                table_name="dim_customer",
                records_loaded=0,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_failure(
                        table_name="dim_customer",
                        table_type="dimension",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e)}


class ProductDimensionBuilder(DimensionBuilder):
    """Build dim_product from Silver layer."""

    def build(self) -> Dict:
        """Build product dimension."""
        start_time = datetime.now()
        self.logger.info("Building dim_product")

        try:
            df = self.db.read_sql("SELECT * FROM silver.products;")
            records_read = len(df)

            # Select columns for dimension
            df_dim = df[
                [
                    "product_id",
                    "product_category_name",
                    "product_category_name_english",
                    "product_weight_g",
                    "product_length_cm",
                    "product_height_cm",
                    "product_width_cm",
                    "product_volume_cm3",
                    "product_weight_kg",
                ]
            ].copy()

            # Truncate and insert
            with self.db.get_connection() as conn:
                conn.execute(
                    text("TRUNCATE TABLE gold.dim_product RESTART IDENTITY CASCADE;")
                )
                conn.commit()

            records_loaded = self.db.insert_dataframe(
                df=df_dim,
                table_name="dim_product",
                schema="gold",
                if_exists="append",
                chunksize=1000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_load(
                table_name="dim_product",
                records_loaded=records_loaded,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(f"dim_product built: {records_loaded} records")

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_success(
                        table_name="dim_product",
                        table_type="dimension",
                        records_count=records_loaded,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_loaded": records_loaded,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"dim_product build failed: {e}", exc_info=True)

            self.log_load(
                table_name="dim_product",
                records_loaded=0,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_failure(
                        table_name="dim_product",
                        table_type="dimension",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e)}


class SellerDimensionBuilder(DimensionBuilder):
    """Build dim_seller from Silver layer."""

    def build(self) -> Dict:
        """Build seller dimension."""
        start_time = datetime.now()
        self.logger.info("Building dim_seller")

        try:
            df = self.db.read_sql("SELECT * FROM silver.sellers;")
            records_read = len(df)

            # Select columns for dimension
            df_dim = df[
                [
                    "seller_id",
                    "seller_zip_code",
                    "seller_city",
                    "seller_state",
                    "seller_region",
                ]
            ].copy()

            # Truncate and insert
            with self.db.get_connection() as conn:
                conn.execute(
                    text("TRUNCATE TABLE gold.dim_seller RESTART IDENTITY CASCADE;")
                )
                conn.commit()

            records_loaded = self.db.insert_dataframe(
                df=df_dim,
                table_name="dim_seller",
                schema="gold",
                if_exists="append",
                chunksize=1000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_load(
                table_name="dim_seller",
                records_loaded=records_loaded,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(f"dim_seller built: {records_loaded} records")

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_success(
                        table_name="dim_seller",
                        table_type="dimension",
                        records_count=records_loaded,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_loaded": records_loaded,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"dim_seller build failed: {e}", exc_info=True)

            self.log_load(
                table_name="dim_seller",
                records_loaded=0,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_failure(
                        table_name="dim_seller",
                        table_type="dimension",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e)}


class DateDimensionBuilder(DimensionBuilder):
    """Build dim_date (pre-populated time dimension)."""

    def build(self, start_year: int = 2016, end_year: int = 2020) -> Dict:
        """
        Build date dimension with all dates in range.

        Args:
            start_year: First year to include
            end_year: Last year to include
        """
        start_time = datetime.now()
        self.logger.info(f"Building dim_date ({start_year}-{end_year})")

        try:
            # Generate date range
            start_date = datetime(start_year, 1, 1)
            end_date = datetime(end_year, 12, 31)
            date_range = pd.date_range(start=start_date, end=end_date, freq="D")

            # Create dimension dataframe
            df_dates = pd.DataFrame(
                {
                    "full_date": date_range,
                    "date_key": date_range.strftime("%Y%m%d").astype(int),
                    "year": date_range.year,
                    "quarter": date_range.quarter,
                    "month": date_range.month,
                    "month_name": date_range.strftime("%B"),
                    "week": date_range.isocalendar().week,
                    "day_of_month": date_range.day,
                    "day_of_week": date_range.dayofweek,  # 0=Monday
                    "day_name": date_range.strftime("%A"),
                    "is_weekend": date_range.dayofweek.isin([5, 6]),  # Saturday, Sunday
                }
            )

            records_count = len(df_dates)

            # Truncate and insert
            with self.db.get_connection() as conn:
                conn.execute(
                    text("TRUNCATE TABLE gold.dim_date RESTART IDENTITY CASCADE;")
                )
                conn.commit()

            records_loaded = self.db.insert_dataframe(
                df=df_dates,
                table_name="dim_date",
                schema="gold",
                if_exists="append",
                chunksize=1000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_load(
                table_name="dim_date",
                records_loaded=records_loaded,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(
                f"dim_date built: {records_loaded} dates ({start_year}-{end_year})"
            )

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_success(
                        table_name="dim_date",
                        table_type="dimension",
                        records_count=records_loaded,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_loaded": records_loaded,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"dim_date build failed: {e}", exc_info=True)

            self.log_load(
                table_name="dim_date",
                records_loaded=0,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_failure(
                        table_name="dim_date",
                        table_type="dimension",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e)}


class LocationDimensionBuilder(DimensionBuilder):
    """Build dim_location from Silver layer."""

    def build(self) -> Dict:
        """Build location dimension from customers."""
        start_time = datetime.now()
        self.logger.info("Building dim_location")

        try:
            # Get unique locations from customers (one entry per city/state)
            df = self.db.read_sql(
                """
                SELECT DISTINCT
                    customer_city as city,
                    customer_state as state,
                    customer_region as region
                FROM silver.customers
                WHERE customer_city IS NOT NULL
                  AND customer_state IS NOT NULL
                  AND customer_region IS NOT NULL
                ORDER BY customer_state, customer_city;
            """
            )

            # Add zip_code_prefix as NULL (not critical for OLAP analysis)
            df["zip_code_prefix"] = None

            records_read = len(df)

            # Truncate and insert
            with self.db.get_connection() as conn:
                conn.execute(
                    text("TRUNCATE TABLE gold.dim_location RESTART IDENTITY CASCADE;")
                )
                conn.commit()

            records_loaded = self.db.insert_dataframe(
                df=df,
                table_name="dim_location",
                schema="gold",
                if_exists="append",
                chunksize=1000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_load(
                table_name="dim_location",
                records_loaded=records_loaded,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(f"dim_location built: {records_loaded} locations")

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_success(
                        table_name="dim_location",
                        table_type="dimension",
                        records_count=records_loaded,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_loaded": records_loaded,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"dim_location build failed: {e}", exc_info=True)

            self.log_load(
                table_name="dim_location",
                records_loaded=0,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_failure(
                        table_name="dim_location",
                        table_type="dimension",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e)}


class PaymentTypeDimensionBuilder(DimensionBuilder):
    """Build dim_payment_type from Silver layer."""

    def build(self) -> Dict:
        """Build payment type dimension."""
        start_time = datetime.now()
        self.logger.info("Building dim_payment_type")

        try:
            # Get unique payment types and installments
            df = self.db.read_sql(
                """
                SELECT DISTINCT
                    payment_type,
                    payment_installments
                FROM silver.order_payments
                ORDER BY payment_type, payment_installments;
            """
            )

            records_read = len(df)

            # Add descriptive attributes
            payment_descriptions = {
                "credit_card": "Credit Card Payment",
                "boleto": "Boleto Bancário (Bank Slip)",
                "voucher": "Voucher/Gift Card",
                "debit_card": "Debit Card Payment",
                "not_defined": "Not Defined",
            }

            df["payment_type_description"] = df["payment_type"].map(
                payment_descriptions
            )
            df["is_credit"] = df["payment_type"].isin(["credit_card", "voucher"])
            df["allows_installments"] = df["payment_type"] == "credit_card"

            # Truncate and insert
            with self.db.get_connection() as conn:
                conn.execute(
                    text(
                        "TRUNCATE TABLE gold.dim_payment_type RESTART IDENTITY CASCADE;"
                    )
                )
                conn.commit()

            records_loaded = self.db.insert_dataframe(
                df=df,
                table_name="dim_payment_type",
                schema="gold",
                if_exists="append",
                chunksize=1000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_load(
                table_name="dim_payment_type",
                records_loaded=records_loaded,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(f"dim_payment_type built: {records_loaded} payment types")

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_success(
                        table_name="dim_payment_type",
                        table_type="dimension",
                        records_count=records_loaded,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_loaded": records_loaded,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"dim_payment_type build failed: {e}", exc_info=True)

            self.log_load(
                table_name="dim_payment_type",
                records_loaded=0,
                records_updated=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_failure(
                        table_name="dim_payment_type",
                        table_type="dimension",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e)}
