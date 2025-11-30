"""
Silver Layer Transformation - Olist E-Commerce

Transforms Bronze layer raw data into clean, normalized Silver layer data.

Usage:
    python -m src.transformation.transform_silver

Author: Colaborador A
Date: 2025-11-14
"""

import sys
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd
import numpy as np
from sqlalchemy import text

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.database import get_db
from src.common.logger import PipelineLogger
from src.observability.metrics import MetricsServer


class SilverTransformer:
    """Base class for Silver layer transformations."""

    def __init__(self):
        """Initialize transformer."""
        self.db = get_db()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline", task_name="silver_transformation"
        )

        # Initialize metrics (fail-safe)
        try:
            self.metrics = MetricsServer.get_instance()
        except Exception as e:
            self.logger.warning(f"Failed to initialize metrics: {e}")
            self.metrics = None

    def log_transformation(
        self,
        transformation_name: str,
        source_table: str,
        target_table: str,
        records_read: int,
        records_written: int,
        records_rejected: int,
        execution_time: float,
        status: str,
        error_message: Optional[str] = None,
    ):
        """Log transformation metrics to database."""
        query = """
            INSERT INTO silver.transformation_log (
                transformation_name, source_table, target_table,
                records_read, records_written, records_rejected,
                execution_time_seconds, status, error_message, started_at
            ) VALUES (
                :transformation_name, :source_table, :target_table,
                :records_read, :records_written, :records_rejected,
                :execution_time, :status, :error_message, :started_at
            );
        """

        with self.db.get_connection() as conn:
            conn.execute(
                text(query),
                {
                    "transformation_name": transformation_name,
                    "source_table": source_table,
                    "target_table": target_table,
                    "records_read": int(records_read),
                    "records_written": int(records_written),
                    "records_rejected": int(records_rejected),
                    "execution_time": float(execution_time),
                    "status": status,
                    "error_message": error_message,
                    "started_at": datetime.now() - pd.Timedelta(seconds=execution_time),
                },
            )
            conn.commit()


class CustomersTransformer(SilverTransformer):
    """Transform customers from Bronze to Silver."""

    def transform(self) -> Dict:
        """Transform customers data."""
        start_time = datetime.now()

        self.logger.info("Starting customers transformation")

        try:
            # Read from Bronze
            df = self.db.read_sql("SELECT * FROM bronze.raw_customers;")
            records_read = len(df)

            self.logger.info(f"Read {records_read} customers from Bronze")

            # Remove duplicates (keep first)
            initial_count = len(df)
            df = df.drop_duplicates(subset=["customer_id"], keep="first")
            duplicates_removed = initial_count - len(df)

            if duplicates_removed > 0:
                self.logger.warning(f"Removed {duplicates_removed} duplicate customers")

            # Normalize zip code (format: XXXXX-XXX)
            df["customer_zip_code"] = (
                df["customer_zip_code_prefix"].astype(str).str.zfill(5)
            )

            # Standardize city names (lowercase, strip)
            df["customer_city"] = df["customer_city"].str.strip().str.lower()

            # Standardize state codes (uppercase)
            df["customer_state"] = df["customer_state"].str.strip().str.upper()

            # Add region mapping
            region_map = {
                "AC": "Norte",
                "AM": "Norte",
                "AP": "Norte",
                "PA": "Norte",
                "RO": "Norte",
                "RR": "Norte",
                "TO": "Norte",
                "AL": "Nordeste",
                "BA": "Nordeste",
                "CE": "Nordeste",
                "MA": "Nordeste",
                "PB": "Nordeste",
                "PE": "Nordeste",
                "PI": "Nordeste",
                "RN": "Nordeste",
                "SE": "Nordeste",
                "DF": "Centro-Oeste",
                "GO": "Centro-Oeste",
                "MT": "Centro-Oeste",
                "MS": "Centro-Oeste",
                "ES": "Sudeste",
                "MG": "Sudeste",
                "RJ": "Sudeste",
                "SP": "Sudeste",
                "PR": "Sul",
                "RS": "Sul",
                "SC": "Sul",
            }
            df["customer_region"] = df["customer_state"].map(region_map)

            # Select and rename columns for Silver
            df_silver = df[
                [
                    "customer_id",
                    "customer_unique_id",
                    "customer_zip_code",
                    "customer_city",
                    "customer_state",
                    "customer_region",
                ]
            ].copy()

            # Insert into Silver (truncate first for idempotency)
            with self.db.get_connection() as conn:
                conn.execute(text("TRUNCATE TABLE silver.customers CASCADE;"))
                conn.commit()

            records_written = self.db.insert_dataframe(
                df=df_silver,
                table_name="customers",
                schema="silver",
                if_exists="append",
                chunksize=5000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.logger.info(
                f"Customers transformation completed: {records_written} records written",
                execution_time_seconds=execution_time,
            )

            # Log transformation
            self.log_transformation(
                transformation_name="customers_bronze_to_silver",
                source_table="bronze.raw_customers",
                target_table="silver.customers",
                records_read=records_read,
                records_written=records_written,
                records_rejected=duplicates_removed,
                execution_time=execution_time,
                status="success",
            )

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_success(
                        source_table="bronze.raw_customers",
                        target_table="silver.customers",
                        transformer="customers",
                        records_count=records_written,
                        duration_seconds=execution_time,
                        records_rejected=duplicates_removed
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_read": records_read,
                "records_written": records_written,
                "records_rejected": duplicates_removed,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"Customers transformation failed: {e}", exc_info=True)

            self.log_transformation(
                transformation_name="customers_bronze_to_silver",
                source_table="bronze.raw_customers",
                target_table="silver.customers",
                records_read=records_read if "records_read" in locals() else 0,
                records_written=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_failure(
                        transformer="customers",
                        error_type=type(e).__name__
                    )
                except Exception as metric_error:
                    self.logger.debug(f"Failed to record failure metrics: {metric_error}")

            return {"success": False, "error": str(e), "execution_time": execution_time}


class SellersTransformer(SilverTransformer):
    """Transform sellers from Bronze to Silver."""

    def transform(self) -> Dict:
        """Transform sellers data."""
        start_time = datetime.now()

        self.logger.info("Starting sellers transformation")

        try:
            # Read from Bronze
            df = self.db.read_sql("SELECT * FROM bronze.raw_sellers;")
            records_read = len(df)

            # Normalize data
            df["seller_zip_code"] = (
                df["seller_zip_code_prefix"].astype(str).str.zfill(5)
            )
            df["seller_city"] = df["seller_city"].str.strip().str.lower()
            df["seller_state"] = df["seller_state"].str.strip().str.upper()

            # Add region
            region_map = {
                "AC": "Norte",
                "AM": "Norte",
                "AP": "Norte",
                "PA": "Norte",
                "RO": "Norte",
                "RR": "Norte",
                "TO": "Norte",
                "AL": "Nordeste",
                "BA": "Nordeste",
                "CE": "Nordeste",
                "MA": "Nordeste",
                "PB": "Nordeste",
                "PE": "Nordeste",
                "PI": "Nordeste",
                "RN": "Nordeste",
                "SE": "Nordeste",
                "DF": "Centro-Oeste",
                "GO": "Centro-Oeste",
                "MT": "Centro-Oeste",
                "MS": "Centro-Oeste",
                "ES": "Sudeste",
                "MG": "Sudeste",
                "RJ": "Sudeste",
                "SP": "Sudeste",
                "PR": "Sul",
                "RS": "Sul",
                "SC": "Sul",
            }
            df["seller_region"] = df["seller_state"].map(region_map)

            df_silver = df[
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
                conn.execute(text("TRUNCATE TABLE silver.sellers CASCADE;"))
                conn.commit()

            records_written = self.db.insert_dataframe(
                df=df_silver,
                table_name="sellers",
                schema="silver",
                if_exists="append",
                chunksize=1000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_transformation(
                transformation_name="sellers_bronze_to_silver",
                source_table="bronze.raw_sellers",
                target_table="silver.sellers",
                records_read=records_read,
                records_written=records_written,
                records_rejected=0,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(
                f"Sellers transformation completed: {records_written} records"
            )

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_success(
                        source_table="bronze.raw_sellers",
                        target_table="silver.sellers",
                        transformer="sellers",
                        records_count=records_written,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_read": records_read,
                "records_written": records_written,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"Sellers transformation failed: {e}", exc_info=True)

            self.log_transformation(
                transformation_name="sellers_bronze_to_silver",
                source_table="bronze.raw_sellers",
                target_table="silver.sellers",
                records_read=records_read if "records_read" in locals() else 0,
                records_written=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_failure(
                        transformer="sellers",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e), "execution_time": execution_time}


class ProductsTransformer(SilverTransformer):
    """Transform products from Bronze to Silver."""

    def transform(self) -> Dict:
        """Transform products data."""
        start_time = datetime.now()

        self.logger.info("Starting products transformation")

        try:
            # Read products
            df_products = self.db.read_sql("SELECT * FROM bronze.raw_products;")
            records_read = len(df_products)

            # Read category translation
            df_translation = self.db.read_sql(
                "SELECT * FROM bronze.raw_category_translation;"
            )

            # Merge with translation
            df = df_products.merge(
                df_translation, on="product_category_name", how="left"
            )

            # Calculate volume (cm³)
            df["product_volume_cm3"] = (
                df["product_length_cm"].fillna(0)
                * df["product_height_cm"].fillna(0)
                * df["product_width_cm"].fillna(0)
            ).astype(int)

            # Calculate weight in kg
            df["product_weight_kg"] = df["product_weight_g"].fillna(0) / 1000

            # Fill missing values
            df["product_category_name"] = df["product_category_name"].fillna(
                "uncategorized"
            )
            df["product_category_name_english"] = df[
                "product_category_name_english"
            ].fillna("uncategorized")

            # Rename columns (typo in original CSV)
            df = df.rename(
                columns={
                    "product_name_lenght": "product_name_length",
                    "product_description_lenght": "product_description_length",
                }
            )

            # Select columns for Silver
            df_silver = df[
                [
                    "product_id",
                    "product_category_name",
                    "product_category_name_english",
                    "product_name_length",
                    "product_description_length",
                    "product_photos_qty",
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
                conn.execute(text("TRUNCATE TABLE silver.products CASCADE;"))
                conn.commit()

            records_written = self.db.insert_dataframe(
                df=df_silver,
                table_name="products",
                schema="silver",
                if_exists="append",
                chunksize=5000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_transformation(
                transformation_name="products_bronze_to_silver",
                source_table="bronze.raw_products",
                target_table="silver.products",
                records_read=records_read,
                records_written=records_written,
                records_rejected=0,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(
                f"Products transformation completed: {records_written} records"
            )

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_success(
                        source_table="bronze.raw_products",
                        target_table="silver.products",
                        transformer="products",
                        records_count=records_written,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_read": records_read,
                "records_written": records_written,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"Products transformation failed: {e}", exc_info=True)

            self.log_transformation(
                transformation_name="products_bronze_to_silver",
                source_table="bronze.raw_products",
                target_table="silver.products",
                records_read=records_read if "records_read" in locals() else 0,
                records_written=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_failure(
                        transformer="products",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e), "execution_time": execution_time}


class OrdersTransformer(SilverTransformer):
    """Transform orders from Bronze to Silver."""

    def transform(self) -> Dict:
        """Transform orders data with calculated fields."""
        start_time = datetime.now()
        self.logger.info("Starting orders transformation")

        try:
            df = self.db.read_sql("SELECT * FROM bronze.raw_orders;")
            records_read = len(df)

            # Convert timestamps
            timestamp_cols = [
                "order_purchase_timestamp",
                "order_approved_at",
                "order_delivered_carrier_date",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
            ]
            for col in timestamp_cols:
                df[col] = pd.to_datetime(df[col], errors="coerce")

            # Calculate delivery metrics
            df["days_to_carrier"] = (
                df["order_delivered_carrier_date"] - df["order_purchase_timestamp"]
            ).dt.days

            df["days_to_delivery"] = (
                df["order_delivered_customer_date"] - df["order_purchase_timestamp"]
            ).dt.days

            df["delivery_vs_estimate"] = (
                df["order_delivered_customer_date"]
                - df["order_estimated_delivery_date"]
            ).dt.days

            df["is_late_delivery"] = df["delivery_vs_estimate"] > 0

            # Extract temporal features
            df["order_year"] = df["order_purchase_timestamp"].dt.year
            df["order_month"] = df["order_purchase_timestamp"].dt.month
            df["order_quarter"] = df["order_purchase_timestamp"].dt.quarter
            df["order_day_of_week"] = df["order_purchase_timestamp"].dt.dayofweek

            # Select columns
            df_silver = df[
                [
                    "order_id",
                    "customer_id",
                    "order_status",
                    "order_purchase_timestamp",
                    "order_approved_at",
                    "order_delivered_carrier_date",
                    "order_delivered_customer_date",
                    "order_estimated_delivery_date",
                    "days_to_carrier",
                    "days_to_delivery",
                    "delivery_vs_estimate",
                    "is_late_delivery",
                    "order_year",
                    "order_month",
                    "order_quarter",
                    "order_day_of_week",
                ]
            ].copy()

            # Truncate and insert
            with self.db.get_connection() as conn:
                conn.execute(text("TRUNCATE TABLE silver.orders CASCADE;"))
                conn.commit()

            records_written = self.db.insert_dataframe(
                df=df_silver,
                table_name="orders",
                schema="silver",
                if_exists="append",
                chunksize=5000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_transformation(
                transformation_name="orders_bronze_to_silver",
                source_table="bronze.raw_orders",
                target_table="silver.orders",
                records_read=records_read,
                records_written=records_written,
                records_rejected=0,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(
                f"Orders transformation completed: {records_written} records"
            )

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_success(
                        source_table="bronze.raw_orders",
                        target_table="silver.orders",
                        transformer="orders",
                        records_count=records_written,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_read": records_read,
                "records_written": records_written,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"Orders transformation failed: {e}", exc_info=True)

            self.log_transformation(
                transformation_name="orders_bronze_to_silver",
                source_table="bronze.raw_orders",
                target_table="silver.orders",
                records_read=records_read if "records_read" in locals() else 0,
                records_written=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_failure(
                        transformer="orders",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e), "execution_time": execution_time}


class OrderItemsTransformer(SilverTransformer):
    """Transform order items from Bronze to Silver."""

    def transform(self) -> Dict:
        """Transform order items data."""
        start_time = datetime.now()
        self.logger.info("Starting order items transformation")

        try:
            df = self.db.read_sql("SELECT * FROM bronze.raw_order_items;")
            records_read = len(df)

            # Convert timestamp
            df["shipping_limit_date"] = pd.to_datetime(
                df["shipping_limit_date"], errors="coerce"
            )

            # Calculate total value
            df["total_value"] = df["price"] + df["freight_value"]

            # Select columns
            df_silver = df[
                [
                    "order_id",
                    "order_item_id",
                    "product_id",
                    "seller_id",
                    "shipping_limit_date",
                    "price",
                    "freight_value",
                    "total_value",
                ]
            ].copy()

            # Truncate and insert
            with self.db.get_connection() as conn:
                conn.execute(text("TRUNCATE TABLE silver.order_items CASCADE;"))
                conn.commit()

            records_written = self.db.insert_dataframe(
                df=df_silver,
                table_name="order_items",
                schema="silver",
                if_exists="append",
                chunksize=5000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_transformation(
                transformation_name="order_items_bronze_to_silver",
                source_table="bronze.raw_order_items",
                target_table="silver.order_items",
                records_read=records_read,
                records_written=records_written,
                records_rejected=0,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(
                f"Order items transformation completed: {records_written} records"
            )

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_success(
                        source_table="bronze.raw_order_items",
                        target_table="silver.order_items",
                        transformer="order_items",
                        records_count=records_written,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_read": records_read,
                "records_written": records_written,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"Order items transformation failed: {e}", exc_info=True)

            self.log_transformation(
                transformation_name="order_items_bronze_to_silver",
                source_table="bronze.raw_order_items",
                target_table="silver.order_items",
                records_read=records_read if "records_read" in locals() else 0,
                records_written=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_failure(
                        transformer="order_items",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e), "execution_time": execution_time}


class PaymentsTransformer(SilverTransformer):
    """Transform payments from Bronze to Silver."""

    def transform(self) -> Dict:
        """Transform payments data."""
        start_time = datetime.now()
        self.logger.info("Starting payments transformation")

        try:
            # Filter directly in SQL to avoid constraint violations
            df = self.db.read_sql(
                """
                SELECT * FROM bronze.raw_order_payments
                WHERE payment_value > 0
                AND payment_installments > 0;
            """
            )
            records_read_total = self.db.read_sql(
                "SELECT COUNT(*) as count FROM bronze.raw_order_payments;"
            )["count"][0]

            records_read = len(df)
            rejected_count = records_read_total - records_read

            if rejected_count > 0:
                self.logger.warning(
                    f"Filtered {rejected_count} payments with value <= 0"
                )

            # Select columns
            df_silver = df[
                [
                    "order_id",
                    "payment_sequential",
                    "payment_type",
                    "payment_installments",
                    "payment_value",
                ]
            ].copy()

            # Truncate and insert
            with self.db.get_connection() as conn:
                conn.execute(text("TRUNCATE TABLE silver.order_payments CASCADE;"))
                conn.commit()

            records_written = self.db.insert_dataframe(
                df=df_silver,
                table_name="order_payments",
                schema="silver",
                if_exists="append",
                chunksize=5000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_transformation(
                transformation_name="payments_bronze_to_silver",
                source_table="bronze.raw_order_payments",
                target_table="silver.order_payments",
                records_read=(
                    records_read_total
                    if "records_read_total" in locals()
                    else records_read
                ),
                records_written=records_written,
                records_rejected=rejected_count,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(
                f"Payments transformation completed: {records_written} records"
            )

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_success(
                        source_table="bronze.raw_order_payments",
                        target_table="silver.order_payments",
                        transformer="payments",
                        records_count=records_written,
                        duration_seconds=execution_time,
                        records_rejected=rejected_count
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_read": records_read,
                "records_written": records_written,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"Payments transformation failed: {e}", exc_info=True)

            self.log_transformation(
                transformation_name="payments_bronze_to_silver",
                source_table="bronze.raw_order_payments",
                target_table="silver.order_payments",
                records_read=records_read if "records_read" in locals() else 0,
                records_written=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_failure(
                        transformer="payments",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e), "execution_time": execution_time}


class ReviewsTransformer(SilverTransformer):
    """Transform reviews from Bronze to Silver."""

    def transform(self) -> Dict:
        """Transform reviews data."""
        start_time = datetime.now()
        self.logger.info("Starting reviews transformation")

        try:
            df = self.db.read_sql("SELECT * FROM bronze.raw_order_reviews;")
            records_read = len(df)

            # Convert timestamps
            df["review_creation_date"] = pd.to_datetime(
                df["review_creation_date"], errors="coerce"
            )
            df["review_answer_timestamp"] = pd.to_datetime(
                df["review_answer_timestamp"], errors="coerce"
            )

            # Calculate fields
            df["has_comment"] = (
                df["review_comment_title"].notna()
                | df["review_comment_message"].notna()
            )

            df["comment_length"] = df["review_comment_message"].fillna("").str.len()

            # Calculate days to review (needs order delivery date - will be NULL for now)
            df["days_to_review"] = None

            # Select columns
            df_silver = df[
                [
                    "review_id",
                    "order_id",
                    "review_score",
                    "review_comment_title",
                    "review_comment_message",
                    "review_creation_date",
                    "review_answer_timestamp",
                    "has_comment",
                    "comment_length",
                    "days_to_review",
                ]
            ].copy()

            # Truncate and insert
            with self.db.get_connection() as conn:
                conn.execute(text("TRUNCATE TABLE silver.order_reviews CASCADE;"))
                conn.commit()

            records_written = self.db.insert_dataframe(
                df=df_silver,
                table_name="order_reviews",
                schema="silver",
                if_exists="append",
                chunksize=1000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_transformation(
                transformation_name="reviews_bronze_to_silver",
                source_table="bronze.raw_order_reviews",
                target_table="silver.order_reviews",
                records_read=records_read,
                records_written=records_written,
                records_rejected=0,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(
                f"Reviews transformation completed: {records_written} records"
            )

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_success(
                        source_table="bronze.raw_order_reviews",
                        target_table="silver.order_reviews",
                        transformer="reviews",
                        records_count=records_written,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_read": records_read,
                "records_written": records_written,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"Reviews transformation failed: {e}", exc_info=True)

            self.log_transformation(
                transformation_name="reviews_bronze_to_silver",
                source_table="bronze.raw_order_reviews",
                target_table="silver.order_reviews",
                records_read=records_read if "records_read" in locals() else 0,
                records_written=0,
                records_rejected=0,
                execution_time=execution_time,
                status="failed",
                error_message=str(e),
            )

            # Record failure metrics
            if self.metrics:
                try:
                    self.metrics.record_silver_transformation_failure(
                        transformer="reviews",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e), "execution_time": execution_time}


def main():
    """Main entry point for Silver layer transformation."""
    print("\n🔄 Starting Silver Layer Transformation...\n")

    transformers = [
        ("Customers", CustomersTransformer()),
        ("Sellers", SellersTransformer()),
        ("Products", ProductsTransformer()),
        ("Orders", OrdersTransformer()),
        ("Order Items", OrderItemsTransformer()),
        ("Payments", PaymentsTransformer()),
        ("Reviews", ReviewsTransformer()),
    ]

    results = []
    total_start = datetime.now()

    for name, transformer in transformers:
        print(f"\n{'='*80}")
        print(f"  Transforming {name}")
        print(f"{'='*80}\n")

        result = transformer.transform()
        results.append((name, result))

        if result["success"]:
            print(
                f"✅ {name}: {result['records_written']:,} records written "
                f"in {result['execution_time']:.2f}s"
            )
        else:
            print(f"❌ {name}: FAILED - {result.get('error', 'Unknown error')}")

    total_time = (datetime.now() - total_start).total_seconds()

    # Summary
    print("\n" + "=" * 80)
    print("  TRANSFORMATION SUMMARY")
    print("=" * 80 + "\n")

    successful = sum(1 for _, r in results if r["success"])
    failed = len(results) - successful

    print(f"Total transformations: {len(results)}")
    print(f"✅ Successful: {successful}")
    print(f"❌ Failed: {failed}")
    print(f"⏱️  Total time: {total_time:.2f}s\n")

    if failed > 0:
        print("❌ Some transformations failed!")
        sys.exit(1)
    else:
        print("✅ All transformations completed successfully!")
        sys.exit(0)


if __name__ == "__main__":
    main()
