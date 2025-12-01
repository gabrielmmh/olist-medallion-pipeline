"""Bronze Layer Ingestion - Ingests raw CSV files into PostgreSQL bronze schema."""

import sys
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd
from pydantic import BaseModel
from sqlalchemy import text

from src.common.database import get_db
from src.common.logger import PipelineLogger
from src.ingestion.validators import validate_csv_file, ValidationResult
from src.observability.metrics import MetricsServer


class IngestionResult(BaseModel):
    dataset_name: str
    success: bool
    records_read: int = 0
    records_inserted: int = 0
    validation_errors: List[str] = []
    validation_warnings: List[str] = []
    error_message: Optional[str] = None
    execution_time_seconds: float = 0.0


class BronzeIngestion:
    """Handles ingestion of raw data into Bronze layer."""

    DATASET_MAPPINGS = {
        "olist_customers_dataset.csv": {
            "table": "raw_customers",
            "dataset": "customers",
        },
        "olist_geolocation_dataset.csv": {
            "table": "raw_geolocation",
            "dataset": "geolocation",
        },
        "olist_order_items_dataset.csv": {
            "table": "raw_order_items",
            "dataset": "order_items",
        },
        "olist_order_payments_dataset.csv": {
            "table": "raw_order_payments",
            "dataset": "order_payments",
        },
        "olist_order_reviews_dataset.csv": {
            "table": "raw_order_reviews",
            "dataset": "order_reviews",
        },
        "olist_orders_dataset.csv": {
            "table": "raw_orders",
            "dataset": "orders",
        },
        "olist_products_dataset.csv": {
            "table": "raw_products",
            "dataset": "products",
        },
        "olist_sellers_dataset.csv": {
            "table": "raw_sellers",
            "dataset": "sellers",
        },
        "product_category_name_translation.csv": {
            "table": "raw_category_translation",
            "dataset": "category_translation",
        },
    }

    def __init__(self, data_dir: Path = Path("data/raw")):
        self.data_dir = data_dir
        self.db = get_db()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name="bronze_ingestion",
        )

        try:
            self.metrics = MetricsServer.get_instance()
        except Exception as e:
            self.logger.warning(f"Failed to initialize metrics: {e}")
            self.metrics = None

    def validate_csv(self, file_path: Path, dataset_name: str) -> ValidationResult:
        self.logger.info(
            "validating_csv",
            file=str(file_path),
            dataset=dataset_name,
        )

        result = validate_csv_file(file_path, dataset_name)

        if result.errors:
            self.logger.error(
                "validation_failed",
                dataset=dataset_name,
                errors=result.errors,
            )
        elif result.warnings:
            self.logger.warning(
                "validation_warnings",
                dataset=dataset_name,
                warnings=result.warnings,
            )
        else:
            self.logger.info(
                "validation_passed",
                dataset=dataset_name,
                records=result.records_validated,
            )

        return result

    def read_csv(self, file_path: Path, dataset_name: str = None) -> pd.DataFrame:
        self.logger.info("reading_csv", file=str(file_path))

        df = pd.read_csv(
            file_path,
            encoding="utf-8",
            low_memory=False,
        )

        initial_rows = len(df)

        if dataset_name == "order_reviews":
            duplicates_count = df.duplicated(subset=["review_id"], keep="first").sum()
            if duplicates_count > 0:
                self.logger.warning(
                    "duplicates_found",
                    dataset=dataset_name,
                    duplicates=duplicates_count,
                    action="removing_duplicates",
                )

                # Record rejected records metric
                if self.metrics:
                    try:
                        self.metrics.bronze_records_rejected.labels(
                            dataset=dataset_name,
                            reason='duplicate'
                        ).inc(duplicates_count)
                    except Exception:
                        pass
                df = df.drop_duplicates(subset=["review_id"], keep="first")

        self.logger.info(
            "csv_read_success",
            file=str(file_path),
            rows=len(df),
            columns=len(df.columns),
            rows_removed=initial_rows - len(df) if initial_rows != len(df) else 0,
        )

        return df

    def insert_to_database(
        self,
        df: pd.DataFrame,
        table_name: str,
        dataset_name: str,
    ) -> int:
        self.logger.info(
            "inserting_to_database",
            table=f"bronze.{table_name}",
            rows=len(df),
        )

        try:
            # Use smaller chunks for tables with large text fields to avoid PostgreSQL parameter limit
            chunksize = 100 if table_name == "raw_order_reviews" else 1000

            with self.db.get_connection() as conn:
                conn.execute(text(f"TRUNCATE TABLE bronze.{table_name} CASCADE;"))
                conn.commit()

            rows_inserted = self.db.insert_dataframe(
                df=df,
                table_name=table_name,
                schema="bronze",
                if_exists="append",
                chunksize=chunksize,
            )

            self.logger.info(
                "insert_success",
                table=f"bronze.{table_name}",
                rows_inserted=rows_inserted,
            )

            if self.metrics:
                try:
                    self.metrics.bronze_records_ingested.labels(
                        dataset=dataset_name,
                        table=table_name
                    ).inc(rows_inserted)
                except Exception as e:
                    self.logger.debug(f"Failed to record ingestion metrics: {e}")

            return rows_inserted

        except Exception as e:
            self.logger.error(
                "insert_failed",
                table=f"bronze.{table_name}",
                error=str(e),
            )
            raise

    def ingest_dataset(
        self,
        csv_file: str,
        validate: bool = True,
    ) -> IngestionResult:
        start_time = datetime.now()

        mapping = self.DATASET_MAPPINGS.get(csv_file)
        if not mapping:
            return IngestionResult(
                dataset_name=csv_file,
                success=False,
                error_message=f"Unknown CSV file: {csv_file}",
            )

        table_name = mapping["table"]
        dataset_name = mapping["dataset"]

        self.logger.log_execution_start(
            dataset=dataset_name,
            csv_file=csv_file,
            table=f"bronze.{table_name}",
        )

        result = IngestionResult(dataset_name=dataset_name, success=False)

        try:
            file_path = self.data_dir / csv_file
            if not file_path.exists():
                result.error_message = f"File not found: {file_path}"
                self.logger.error("file_not_found", file=str(file_path))
                return result

            if validate:
                validation_result = self.validate_csv(file_path, dataset_name)
                result.validation_errors = validation_result.errors
                result.validation_warnings = validation_result.warnings

                if not validation_result.is_valid:
                    result.error_message = "Validation failed"
                    return result

            df = self.read_csv(file_path, dataset_name=dataset_name)
            result.records_read = len(df)

            rows_inserted = self.insert_to_database(df, table_name, dataset_name)
            result.records_inserted = rows_inserted

            result.success = True

            execution_time = (datetime.now() - start_time).total_seconds()
            result.execution_time_seconds = execution_time

            if self.metrics:
                try:
                    self.metrics.record_bronze_ingestion_success(
                        dataset=dataset_name,
                        table=table_name,
                        records_count=result.records_inserted,
                        duration_seconds=execution_time
                    )
                except Exception as e:
                    self.logger.debug(f"Failed to record success metrics: {e}")

            self.logger.log_execution_end(
                success=True,
                dataset=dataset_name,
                records_read=result.records_read,
                records_inserted=result.records_inserted,
                execution_time_seconds=execution_time,
            )

        except Exception as e:
            result.error_message = str(e)
            result.success = False

            if self.metrics:
                try:
                    self.metrics.record_bronze_ingestion_failure(
                        dataset=dataset_name,
                        table=table_name,
                        error_type=type(e).__name__
                    )
                except Exception as metric_error:
                    self.logger.debug(f"Failed to record failure metrics: {metric_error}")

            self.logger.log_execution_end(
                success=False,
                dataset=dataset_name,
                error=str(e),
            )

        return result

    def ingest_all(
        self,
        validate: bool = True,
        stop_on_error: bool = False,
    ) -> Tuple[List[IngestionResult], Dict[str, int]]:
        self.logger.log_execution_start(
            total_datasets=len(self.DATASET_MAPPINGS),
            validate=validate,
        )

        results = []
        start_time = datetime.now()

        for csv_file in self.DATASET_MAPPINGS.keys():
            result = self.ingest_dataset(csv_file, validate=validate)
            results.append(result)

            if not result.success and stop_on_error:
                self.logger.error(
                    "stopping_on_error",
                    dataset=result.dataset_name,
                    error=result.error_message,
                )
                break

        summary = {
            "total": len(results),
            "successful": sum(1 for r in results if r.success),
            "failed": sum(1 for r in results if not r.success),
            "total_records_read": sum(r.records_read for r in results),
            "total_records_inserted": sum(r.records_inserted for r in results),
            "total_execution_time_seconds": (
                datetime.now() - start_time
            ).total_seconds(),
        }

        self.logger.log_execution_end(
            success=summary["failed"] == 0,
            **summary,
        )

        self.logger.log_metrics(**summary)

        return results, summary

    def print_summary(self, results: List[IngestionResult], summary: Dict):
        print("\n" + "=" * 80)
        print("BRONZE LAYER INGESTION SUMMARY")
        print("=" * 80)

        print(f"\nTotal Datasets: {summary['total']}")
        print(f"✅ Successful: {summary['successful']}")
        print(f"❌ Failed: {summary['failed']}")
        print(f"\n📊 Records Read: {summary['total_records_read']:,}")
        print(f"📥 Records Inserted: {summary['total_records_inserted']:,}")
        print(f"⏱️  Total Time: {summary['total_execution_time_seconds']:.2f}s")

        print("\n" + "-" * 80)
        print("DATASET DETAILS")
        print("-" * 80)

        for result in results:
            status = "✅" if result.success else "❌"
            print(f"\n{status} {result.dataset_name}")
            print(f"   Records: {result.records_inserted:,} inserted")
            print(f"   Time: {result.execution_time_seconds:.2f}s")

            if result.validation_warnings:
                print(f"   ⚠️  Warnings: {len(result.validation_warnings)}")

            if not result.success:
                print(f"   ❌ Error: {result.error_message}")
                if result.validation_errors:
                    for error in result.validation_errors:
                        print(f"      - {error}")

        print("\n" + "=" * 80 + "\n")


def main():
    print("\n🚀 Starting Bronze Layer Ingestion...\n")

    try:
        ingestion = BronzeIngestion(data_dir=Path("data/raw"))

        results, summary = ingestion.ingest_all(
            validate=True,
            stop_on_error=False,
        )

        ingestion.print_summary(results, summary)

        if summary["failed"] > 0:
            print("❌ Ingestion completed with errors!")
            sys.exit(1)
        else:
            print("✅ Ingestion completed successfully!")
            sys.exit(0)

    except Exception as e:
        print(f"\n❌ Fatal error during ingestion: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
