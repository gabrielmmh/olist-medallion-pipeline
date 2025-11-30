"""
Simple Pipeline Orchestration - Olist E-Commerce

Complete orchestration of the data pipeline without framework dependencies:
- Bronze Layer: Raw data ingestion
- Silver Layer: Data transformation and cleaning
- Gold Layer: Dimensional modeling (Star Schema)

This is a simplified version that works without Prefect dependencies.

Usage:
    # Run individual layers
    python -m src.orchestration.pipeline --layer bronze
    python -m src.orchestration.pipeline --layer silver
    python -m src.orchestration.pipeline --layer gold

    # Run complete pipeline
    python -m src.orchestration.pipeline --layer all

Author: Colaborador A
Date: 2025-11-14
"""

import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, List

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.ingestion.ingest_olist import BronzeIngestion
from src.transformation.transform_silver import (
    CustomersTransformer,
    SellersTransformer,
    ProductsTransformer,
    OrdersTransformer,
    OrderItemsTransformer,
    PaymentsTransformer,
    ReviewsTransformer,
)
from src.modeling.dimension_builder import (
    CustomerDimensionBuilder,
    ProductDimensionBuilder,
    SellerDimensionBuilder,
    DateDimensionBuilder,
    LocationDimensionBuilder,
    PaymentTypeDimensionBuilder,
)
from src.modeling.fact_builder import FactSalesBuilder
from src.observability.metrics import MetricsServer


class PipelineOrchestrator:
    """Simple pipeline orchestrator without external dependencies."""

    def __init__(self):
        self.results = {}

        # Initialize metrics (fail-safe)
        try:
            self.metrics = MetricsServer.get_instance()
        except Exception as e:
            print(f"Warning: Failed to initialize metrics: {e}")
            self.metrics = None

    def run_bronze_layer(self) -> Dict:
        """Execute Bronze layer ingestion."""
        print("\n" + "=" * 80)
        print("  🔵 BRONZE LAYER - RAW DATA INGESTION")
        print("=" * 80 + "\n")

        start_time = time.time()
        # Use full CSV filenames as expected by BronzeIngestion
        datasets = [
            ("olist_customers_dataset.csv", "customers"),
            ("olist_sellers_dataset.csv", "sellers"),
            ("product_category_name_translation.csv", "category_translation"),
            ("olist_products_dataset.csv", "products"),
            ("olist_orders_dataset.csv", "orders"),
            ("olist_order_items_dataset.csv", "order_items"),
            ("olist_order_payments_dataset.csv", "order_payments"),
            ("olist_order_reviews_dataset.csv", "order_reviews"),
        ]

        ingestion = BronzeIngestion()
        results = {}
        total_records = 0

        for csv_file, dataset_name in datasets:
            print(f"\n{'─' * 80}")
            print(f"  Ingesting {dataset_name}...")
            print(f"{'─' * 80}")

            result = ingestion.ingest_dataset(csv_file)

            if result.success:
                records = result.records_inserted
                total_records += records
                print(f"✅ {dataset_name}: {records:,} records ingested")
                results[dataset_name] = {"success": True, "records": records}
            else:
                print(f"❌ {dataset_name}: FAILED - {result.error_message}")
                results[dataset_name] = {
                    "success": False,
                    "error": result.error_message,
                }

        execution_time = time.time() - start_time

        print(f"\n{'=' * 80}")
        print(f"Bronze Layer Summary:")
        print(f"  Total records ingested: {total_records:,}")
        print(f"  Execution time: {execution_time:.2f}s")
        print(f"{'=' * 80}\n")

        # Record pipeline-level metrics
        if self.metrics:
            try:
                success = all(r["success"] for r in results.values())
                self.metrics.record_pipeline_execution(
                    layer='bronze',
                    status='success' if success else 'failed',
                    duration_seconds=execution_time,
                    records_processed=total_records
                )
                # Push metrics to Pushgateway for persistence
                MetricsServer.push_metrics('olist_pipeline_bronze')
            except Exception as e:
                print(f"Warning: Failed to record metrics: {e}")

        return {
            "success": all(r["success"] for r in results.values()),
            "results": results,
            "total_records": total_records,
            "execution_time": execution_time,
        }

    def run_silver_layer(self) -> Dict:
        """Execute Silver layer transformation."""
        print("\n" + "=" * 80)
        print("  🥈 SILVER LAYER - DATA TRANSFORMATION")
        print("=" * 80 + "\n")

        start_time = time.time()
        transformers = [
            ("Customers", CustomersTransformer()),
            ("Sellers", SellersTransformer()),
            ("Products", ProductsTransformer()),
            ("Orders", OrdersTransformer()),
            ("Order Items", OrderItemsTransformer()),
            ("Payments", PaymentsTransformer()),
            ("Reviews", ReviewsTransformer()),
        ]

        results = {}
        total_records = 0

        for name, transformer in transformers:
            print(f"\n{'─' * 80}")
            print(f"  Transforming {name}...")
            print(f"{'─' * 80}")

            result = transformer.transform()

            if result["success"]:
                records = result["records_written"]
                total_records += records
                exec_time = result["execution_time"]
                print(f"✅ {name}: {records:,} records transformed in {exec_time:.2f}s")
                results[name] = {"success": True, "records": records}
            else:
                print(f"❌ {name}: FAILED - {result.get('error')}")
                results[name] = {"success": False, "error": result.get("error")}

        execution_time = time.time() - start_time

        print(f"\n{'=' * 80}")
        print(f"Silver Layer Summary:")
        print(f"  Total records transformed: {total_records:,}")
        print(f"  Execution time: {execution_time:.2f}s")
        print(f"{'=' * 80}\n")

        # Record pipeline-level metrics
        if self.metrics:
            try:
                success = all(r["success"] for r in results.values())
                self.metrics.record_pipeline_execution(
                    layer='silver',
                    status='success' if success else 'failed',
                    duration_seconds=execution_time,
                    records_processed=total_records
                )
                # Push metrics to Pushgateway for persistence
                MetricsServer.push_metrics('olist_pipeline_silver')
            except Exception as e:
                print(f"Warning: Failed to record metrics: {e}")

        return {
            "success": all(r["success"] for r in results.values()),
            "results": results,
            "total_records": total_records,
            "execution_time": execution_time,
        }

    def run_gold_layer(self) -> Dict:
        """Execute Gold layer dimensional modeling."""
        print("\n" + "=" * 80)
        print("  🌟 GOLD LAYER - DIMENSIONAL MODELING (STAR SCHEMA)")
        print("=" * 80 + "\n")

        start_time = time.time()

        # Build dimensions
        print("📊 Building Dimensions...\n")
        dimensions = [
            ("dim_customer", CustomerDimensionBuilder()),
            ("dim_product", ProductDimensionBuilder()),
            ("dim_seller", SellerDimensionBuilder()),
            ("dim_date", DateDimensionBuilder()),
            ("dim_location", LocationDimensionBuilder()),
            ("dim_payment_type", PaymentTypeDimensionBuilder()),
        ]

        results = {}
        total_records = 0

        for name, builder in dimensions:
            print(f"  Building {name}...", end=" ")

            if name == "dim_date":
                result = builder.build(start_year=2016, end_year=2020)
            else:
                result = builder.build()

            if result["success"]:
                records = result["records_loaded"]
                total_records += records
                print(f"✅ {records:,} records")
                results[name] = {"success": True, "records": records}
            else:
                print(f"❌ FAILED - {result.get('error')}")
                results[name] = {"success": False, "error": result.get("error")}

        # Build fact table
        print(f"\n{'─' * 80}")
        print("📈 Building Fact Table...")
        print(f"{'─' * 80}\n")

        fact_builder = FactSalesBuilder()
        fact_result = fact_builder.build()

        if fact_result["success"]:
            records = fact_result["records_loaded"]
            rejected = fact_result.get("records_rejected", 0)
            total_records += records
            print(f"✅ fact_sales: {records:,} records loaded, {rejected} rejected")
            results["fact_sales"] = {"success": True, "records": records}
        else:
            print(f"❌ fact_sales: FAILED - {fact_result.get('error')}")
            results["fact_sales"] = {
                "success": False,
                "error": fact_result.get("error"),
            }

        execution_time = time.time() - start_time

        print(f"\n{'=' * 80}")
        print(f"Gold Layer Summary:")
        print(f"  Total records loaded: {total_records:,}")
        print(f"  Execution time: {execution_time:.2f}s")
        print(f"{'=' * 80}\n")

        # Record pipeline-level metrics
        if self.metrics:
            try:
                success = all(r["success"] for r in results.values())
                self.metrics.record_pipeline_execution(
                    layer='gold',
                    status='success' if success else 'failed',
                    duration_seconds=execution_time,
                    records_processed=total_records
                )
                # Push metrics to Pushgateway for persistence
                MetricsServer.push_metrics('olist_pipeline_gold')
            except Exception as e:
                print(f"Warning: Failed to record metrics: {e}")

        return {
            "success": all(r["success"] for r in results.values()),
            "results": results,
            "total_records": total_records,
            "execution_time": execution_time,
        }

    def run_full_pipeline(self) -> Dict:
        """Execute complete pipeline: Bronze → Silver → Gold."""
        print("\n" + "=" * 90)
        print("  🚀 OLIST E-COMMERCE DATA PIPELINE - FULL EXECUTION")
        print("=" * 90)

        pipeline_start = time.time()

        # Bronze Layer
        bronze_result = self.run_bronze_layer()
        if not bronze_result["success"]:
            print("\n❌ Pipeline stopped: Bronze layer failed")
            return {"success": False, "failed_at": "bronze", "bronze": bronze_result}

        # Silver Layer
        silver_result = self.run_silver_layer()
        if not silver_result["success"]:
            print("\n❌ Pipeline stopped: Silver layer failed")
            return {
                "success": False,
                "failed_at": "silver",
                "bronze": bronze_result,
                "silver": silver_result,
            }

        # Gold Layer
        gold_result = self.run_gold_layer()
        if not gold_result["success"]:
            print("\n❌ Pipeline stopped: Gold layer failed")
            return {
                "success": False,
                "failed_at": "gold",
                "bronze": bronze_result,
                "silver": silver_result,
                "gold": gold_result,
            }

        # Success Summary
        total_time = time.time() - pipeline_start

        print("\n" + "=" * 90)
        print("  ✅ PIPELINE COMPLETED SUCCESSFULLY!")
        print("=" * 90)
        print(f"\n  Layer         | Records      | Time")
        print(f"  {'-' * 14}|{'-' * 14}|{'-' * 10}")
        print(
            f"  Bronze        | {bronze_result['total_records']:>11,} | {bronze_result['execution_time']:>7.2f}s"
        )
        print(
            f"  Silver        | {silver_result['total_records']:>11,} | {silver_result['execution_time']:>7.2f}s"
        )
        print(
            f"  Gold          | {gold_result['total_records']:>11,} | {gold_result['execution_time']:>7.2f}s"
        )
        print(f"  {'-' * 14}|{'-' * 14}|{'-' * 10}")
        print(
            f"  Total         | {bronze_result['total_records'] + silver_result['total_records'] + gold_result['total_records']:>11,} | {total_time:>7.2f}s"
        )
        print(f"\n{'=' * 90}\n")

        # Record complete pipeline metrics
        if self.metrics:
            try:
                total_records = (
                    bronze_result['total_records'] +
                    silver_result['total_records'] +
                    gold_result['total_records']
                )
                self.metrics.record_pipeline_execution(
                    layer='complete',
                    status='success',
                    duration_seconds=total_time,
                    records_processed=total_records
                )
                # Push final metrics to Pushgateway for persistence
                MetricsServer.push_metrics('olist_pipeline')
            except Exception as e:
                print(f"Warning: Failed to record metrics: {e}")

        return {
            "success": True,
            "total_execution_time": total_time,
            "bronze": bronze_result,
            "silver": silver_result,
            "gold": gold_result,
        }


def main():
    """Main entry point."""
    import argparse

    parser = argparse.ArgumentParser(
        description="Olist E-Commerce Data Pipeline Orchestrator"
    )
    parser.add_argument(
        "--layer",
        type=str,
        choices=["bronze", "silver", "gold", "all"],
        default="all",
        help="Which layer to run (default: all)",
    )

    args = parser.parse_args()

    # Start metrics server
    import os
    metrics_port = int(os.getenv('METRICS_PORT', '8000'))
    MetricsServer.start_server(port=metrics_port)

    orchestrator = PipelineOrchestrator()

    if args.layer == "bronze":
        result = orchestrator.run_bronze_layer()
    elif args.layer == "silver":
        result = orchestrator.run_silver_layer()
    elif args.layer == "gold":
        result = orchestrator.run_gold_layer()
    else:  # all
        result = orchestrator.run_full_pipeline()

    # Exit with appropriate code
    sys.exit(0 if result["success"] else 1)


if __name__ == "__main__":
    main()
