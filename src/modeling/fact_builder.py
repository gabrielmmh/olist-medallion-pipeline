"""
Fact Table Builder - Gold Layer

Builds fact_sales table by joining Silver layer data with Gold dimensions.

Author: Colaborador A
Date: 2025-11-14
"""

import sys
from datetime import datetime
from pathlib import Path
from typing import Dict

import pandas as pd
from sqlalchemy import text

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.database import get_db
from src.common.logger import PipelineLogger
from src.observability.metrics import MetricsServer


class FactSalesBuilder:
    """Build fact_sales table from Silver layer and Gold dimensions."""

    def __init__(self):
        """Initialize fact builder."""
        self.db = get_db()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline", task_name="gold_fact_build"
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
        """Log fact load to database."""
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

    def build(self) -> Dict:
        """
        Build fact_sales table.

        Joins Silver layer tables with Gold dimensions to populate fact table
        with surrogate keys and metrics.
        """
        start_time = datetime.now()
        self.logger.info("Building fact_sales")

        try:
            # Read fact data from Silver with all necessary joins
            self.logger.info("Reading data from Silver layer...")

            query = """
                WITH payments_agg AS (
                    -- Aggregate payments per order (handle multiple payments)
                    SELECT
                        order_id,
                        SUM(payment_value) as total_payment_value,
                        -- Get payment type with highest value (or first one)
                        (ARRAY_AGG(payment_type ORDER BY payment_value DESC))[1] as payment_type,
                        (ARRAY_AGG(payment_installments ORDER BY payment_value DESC))[1] as payment_installments
                    FROM silver.order_payments
                    GROUP BY order_id
                ),
                reviews_agg AS (
                    -- Aggregate reviews per order (handle multiple reviews)
                    SELECT
                        order_id,
                        -- Get most recent review score
                        (ARRAY_AGG(review_score ORDER BY review_creation_date DESC NULLS LAST))[1] as review_score
                    FROM silver.order_reviews
                    GROUP BY order_id
                )
                SELECT
                    -- Natural keys (for joining with dimensions)
                    oi.order_id,
                    oi.order_item_id,
                    o.customer_id,
                    oi.product_id,
                    oi.seller_id,

                    -- Order info
                    o.order_status,
                    o.order_purchase_timestamp,
                    o.order_delivered_customer_date as order_delivered_timestamp,

                    -- Date keys (will be converted)
                    DATE(o.order_purchase_timestamp) as order_date,
                    DATE(o.order_delivered_customer_date) as delivery_date,

                    -- Location info (for joining dim_location)
                    c.customer_city,
                    c.customer_state,

                    -- Payment info (for joining dim_payment_type)
                    p.payment_type,
                    p.payment_installments,

                    -- Metrics
                    1 as item_quantity,  -- Olist always has quantity 1
                    oi.price as item_price,
                    oi.freight_value,
                    oi.total_value as total_item_value,
                    p.total_payment_value as payment_value,

                    -- Review score
                    r.review_score,

                    -- Delivery metrics
                    o.days_to_delivery as delivery_days,
                    o.delivery_vs_estimate as delivery_vs_estimate_days,
                    o.is_late_delivery

                FROM silver.order_items oi
                INNER JOIN silver.orders o ON oi.order_id = o.order_id
                INNER JOIN silver.customers c ON o.customer_id = c.customer_id
                LEFT JOIN payments_agg p ON oi.order_id = p.order_id
                LEFT JOIN reviews_agg r ON oi.order_id = r.order_id
                WHERE o.order_status IN ('delivered', 'shipped', 'invoiced')  -- Valid sales only
                  AND oi.price > 0;  -- Valid price
            """

            df_fact = self.db.read_sql(query)
            records_read = len(df_fact)

            self.logger.info(f"Read {records_read} sales records from Silver")

            if records_read == 0:
                raise ValueError("No sales data found in Silver layer")

            # Convert dates to date_key format (YYYYMMDD)
            df_fact["order_date_key"] = (
                pd.to_datetime(df_fact["order_date"]).dt.strftime("%Y%m%d").astype(int)
            )
            df_fact["delivery_date_key"] = pd.to_datetime(
                df_fact["delivery_date"], errors="coerce"
            ).dt.strftime("%Y%m%d")
            df_fact["delivery_date_key"] = pd.to_numeric(
                df_fact["delivery_date_key"], errors="coerce"
            )

            # Load dimension lookups
            self.logger.info("Loading dimension lookups...")

            dim_customer = self.db.read_sql(
                "SELECT customer_key, customer_id FROM gold.dim_customer;"
            )
            dim_product = self.db.read_sql(
                "SELECT product_key, product_id FROM gold.dim_product;"
            )
            dim_seller = self.db.read_sql(
                "SELECT seller_key, seller_id FROM gold.dim_seller;"
            )
            dim_location = self.db.read_sql(
                """
                SELECT location_key, city, state
                FROM gold.dim_location;
            """
            )
            dim_payment = self.db.read_sql(
                """
                SELECT payment_type_key, payment_type, payment_installments
                FROM gold.dim_payment_type;
            """
            )

            # Join with dimensions to get surrogate keys
            self.logger.info("Joining with dimensions...")

            # Customer
            df_fact = df_fact.merge(
                dim_customer, left_on="customer_id", right_on="customer_id", how="left"
            )

            # Product
            df_fact = df_fact.merge(
                dim_product, left_on="product_id", right_on="product_id", how="left"
            )

            # Seller
            df_fact = df_fact.merge(
                dim_seller, left_on="seller_id", right_on="seller_id", how="left"
            )

            # Location
            df_fact = df_fact.merge(
                dim_location,
                left_on=["customer_city", "customer_state"],
                right_on=["city", "state"],
                how="left",
            )

            # Payment Type
            df_fact = df_fact.merge(
                dim_payment,
                left_on=["payment_type", "payment_installments"],
                right_on=["payment_type", "payment_installments"],
                how="left",
            )

            # Check for missing keys
            missing_customer = df_fact["customer_key"].isna().sum()
            missing_product = df_fact["product_key"].isna().sum()
            missing_seller = df_fact["seller_key"].isna().sum()
            missing_location = df_fact["location_key"].isna().sum()
            missing_payment = df_fact["payment_type_key"].isna().sum()

            if missing_customer > 0:
                self.logger.warning(
                    f"{missing_customer} sales with missing customer_key"
                )
            if missing_product > 0:
                self.logger.warning(f"{missing_product} sales with missing product_key")
            if missing_seller > 0:
                self.logger.warning(f"{missing_seller} sales with missing seller_key")
            if missing_location > 0:
                self.logger.warning(
                    f"{missing_location} sales with missing location_key"
                )
            if missing_payment > 0:
                self.logger.warning(
                    f"{missing_payment} sales with missing payment_type_key"
                )

            # Remove records with missing dimension keys
            initial_count = len(df_fact)
            df_fact = df_fact.dropna(
                subset=[
                    "customer_key",
                    "product_key",
                    "seller_key",
                    "location_key",
                    "payment_type_key",
                ]
            )
            records_rejected = initial_count - len(df_fact)

            if records_rejected > 0:
                self.logger.warning(
                    f"Rejected {records_rejected} records with missing dimension keys"
                )

            # Select final columns for fact table
            df_fact_final = df_fact[
                [
                    "customer_key",
                    "product_key",
                    "seller_key",
                    "order_date_key",
                    "delivery_date_key",
                    "location_key",
                    "payment_type_key",
                    "order_id",
                    "order_item_id",
                    "order_status",
                    "item_quantity",
                    "item_price",
                    "freight_value",
                    "total_item_value",
                    "payment_value",
                    "review_score",
                    "delivery_days",
                    "delivery_vs_estimate_days",
                    "is_late_delivery",
                    "order_purchase_timestamp",
                    "order_delivered_timestamp",
                ]
            ].copy()

            # Convert keys to int
            for col in [
                "customer_key",
                "product_key",
                "seller_key",
                "location_key",
                "payment_type_key",
                "order_date_key",
            ]:
                df_fact_final[col] = df_fact_final[col].astype(int)

            # Handle delivery_date_key NULLs (for orders not yet delivered)
            df_fact_final["delivery_date_key"] = (
                df_fact_final["delivery_date_key"].fillna(0).astype(int)
            )
            df_fact_final.loc[
                df_fact_final["delivery_date_key"] == 0, "delivery_date_key"
            ] = None

            # Truncate and insert
            self.logger.info("Inserting into fact_sales...")

            with self.db.get_connection() as conn:
                conn.execute(text("TRUNCATE TABLE gold.fact_sales RESTART IDENTITY;"))
                conn.commit()

            records_loaded = self.db.insert_dataframe(
                df=df_fact_final,
                table_name="fact_sales",
                schema="gold",
                if_exists="append",
                chunksize=5000,
            )

            execution_time = (datetime.now() - start_time).total_seconds()

            self.log_load(
                table_name="fact_sales",
                records_loaded=records_loaded,
                records_updated=0,
                records_rejected=records_rejected,
                execution_time=execution_time,
                status="success",
            )

            self.logger.info(
                f"fact_sales built: {records_loaded} records, {records_rejected} rejected"
            )

            # Record success metrics
            if self.metrics:
                try:
                    self.metrics.record_gold_build_success(
                        table_name="fact_sales",
                        table_type="fact",
                        records_count=records_loaded,
                        duration_seconds=execution_time
                    )
                    if records_rejected > 0:
                        self.metrics.gold_records_rejected.labels(
                            table_name="fact_sales",
                            reason="missing_dimension_keys"
                        ).inc(records_rejected)
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            return {
                "success": True,
                "records_loaded": records_loaded,
                "records_rejected": records_rejected,
                "execution_time": execution_time,
            }

        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            self.logger.error(f"fact_sales build failed: {e}", exc_info=True)

            self.log_load(
                table_name="fact_sales",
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
                        table_name="fact_sales",
                        table_type="fact",
                        error_type=type(e).__name__
                    )
                except Exception:
                    pass

            return {"success": False, "error": str(e)}
