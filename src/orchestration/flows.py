"""
Prefect Flows - Olist E-Commerce Pipeline

Complete orchestration of the data pipeline using Prefect 2.x:
- Bronze Layer: Raw data ingestion
- Silver Layer: Data transformation and cleaning
- Gold Layer: Dimensional modeling (Star Schema)

Usage:
    # Run individual flows
    python -m src.orchestration.flows --flow bronze
    python -m src.orchestration.flows --flow silver
    python -m src.orchestration.flows --flow gold

    # Run complete pipeline
    python -m src.orchestration.flows --flow full
"""

import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict

from prefect import flow, task
from prefect.logging import get_run_logger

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


# ============================================================================
# BRONZE LAYER TASKS
# ============================================================================


@task(
    name="ingest-customers",
    description="Ingest raw customers data to Bronze layer",
    retries=3,
    retry_delay_seconds=60,
    tags=["bronze", "ingestion"],
)
def ingest_customers_task() -> Dict:
    """Ingest customers CSV to Bronze."""
    logger = get_run_logger()
    logger.info("Starting customers ingestion")

    ingestion = BronzeIngestion()
    result = ingestion.ingest_dataset("olist_customers_dataset.csv")

    if result.success:
        logger.info(f"✅ Customers ingested: {result.records_inserted} records")
    else:
        logger.error(f"❌ Customers ingestion failed: {result.error_message}")
        raise Exception(f"Customers ingestion failed: {result.error_message}")

    return result.__dict__


@task(
    name="ingest-sellers",
    description="Ingest raw sellers data to Bronze layer",
    retries=3,
    retry_delay_seconds=60,
    tags=["bronze", "ingestion"],
)
def ingest_sellers_task() -> Dict:
    """Ingest sellers CSV to Bronze."""
    logger = get_run_logger()
    logger.info("Starting sellers ingestion")

    ingestion = BronzeIngestion()
    result = ingestion.ingest_dataset("olist_sellers_dataset.csv")

    if result.success:
        logger.info(f"✅ Sellers ingested: {result.records_inserted} records")
    else:
        logger.error(f"❌ Sellers ingestion failed: {result.error_message}")
        raise Exception(f"Sellers ingestion failed: {result.error_message}")

    return result.__dict__


@task(
    name="ingest-products",
    description="Ingest raw products data to Bronze layer",
    retries=3,
    retry_delay_seconds=60,
    tags=["bronze", "ingestion"],
)
def ingest_products_task() -> Dict:
    """Ingest products CSV to Bronze."""
    logger = get_run_logger()
    logger.info("Starting products ingestion")

    ingestion = BronzeIngestion()
    result = ingestion.ingest_dataset("olist_products_dataset.csv")

    if result.success:
        logger.info(f"✅ Products ingested: {result.records_inserted} records")
    else:
        logger.error(f"❌ Products ingestion failed: {result.error_message}")
        raise Exception(f"Products ingestion failed: {result.error_message}")

    return result.__dict__


@task(
    name="ingest-orders",
    description="Ingest raw orders data to Bronze layer",
    retries=3,
    retry_delay_seconds=60,
    tags=["bronze", "ingestion"],
)
def ingest_orders_task() -> Dict:
    """Ingest orders CSV to Bronze."""
    logger = get_run_logger()
    logger.info("Starting orders ingestion")

    ingestion = BronzeIngestion()
    result = ingestion.ingest_dataset("olist_orders_dataset.csv")

    if result.success:
        logger.info(f"✅ Orders ingested: {result.records_inserted} records")
    else:
        logger.error(f"❌ Orders ingestion failed: {result.error_message}")
        raise Exception(f"Orders ingestion failed: {result.error_message}")

    return result.__dict__


@task(
    name="ingest-order-items",
    description="Ingest raw order items data to Bronze layer",
    retries=3,
    retry_delay_seconds=60,
    tags=["bronze", "ingestion"],
)
def ingest_order_items_task() -> Dict:
    """Ingest order items CSV to Bronze."""
    logger = get_run_logger()
    logger.info("Starting order items ingestion")

    ingestion = BronzeIngestion()
    result = ingestion.ingest_dataset("olist_order_items_dataset.csv")

    if result.success:
        logger.info(f"✅ Order items ingested: {result.records_inserted} records")
    else:
        logger.error(f"❌ Order items ingestion failed: {result.error_message}")
        raise Exception(f"Order items ingestion failed: {result.error_message}")

    return result.__dict__


@task(
    name="ingest-payments",
    description="Ingest raw payments data to Bronze layer",
    retries=3,
    retry_delay_seconds=60,
    tags=["bronze", "ingestion"],
)
def ingest_payments_task() -> Dict:
    """Ingest payments CSV to Bronze."""
    logger = get_run_logger()
    logger.info("Starting payments ingestion")

    ingestion = BronzeIngestion()
    result = ingestion.ingest_dataset("olist_order_payments_dataset.csv")

    if result.success:
        logger.info(f"✅ Payments ingested: {result.records_inserted} records")
    else:
        logger.error(f"❌ Payments ingestion failed: {result.error_message}")
        raise Exception(f"Payments ingestion failed: {result.error_message}")

    return result.__dict__


@task(
    name="ingest-reviews",
    description="Ingest raw reviews data to Bronze layer",
    retries=3,
    retry_delay_seconds=60,
    tags=["bronze", "ingestion"],
)
def ingest_reviews_task() -> Dict:
    """Ingest reviews CSV to Bronze."""
    logger = get_run_logger()
    logger.info("Starting reviews ingestion")

    ingestion = BronzeIngestion()
    result = ingestion.ingest_dataset("olist_order_reviews_dataset.csv")

    if result.success:
        logger.info(f"✅ Reviews ingested: {result.records_inserted} records")
    else:
        logger.error(f"❌ Reviews ingestion failed: {result.error_message}")
        raise Exception(f"Reviews ingestion failed: {result.error_message}")

    return result.__dict__


# ============================================================================
# SILVER LAYER TASKS
# ============================================================================


@task(
    name="transform-customers",
    description="Transform customers to Silver layer",
    retries=2,
    retry_delay_seconds=30,
    tags=["silver", "transformation"],
)
def transform_customers_task() -> Dict:
    """Transform customers data."""
    logger = get_run_logger()
    logger.info("Starting customers transformation")

    transformer = CustomersTransformer()
    result = transformer.transform()

    if result["success"]:
        logger.info(f"✅ Customers transformed: {result['records_written']} records")
    else:
        logger.error(f"❌ Customers transformation failed: {result.get('error')}")
        raise Exception(f"Customers transformation failed: {result.get('error')}")

    return result


@task(
    name="transform-sellers",
    description="Transform sellers to Silver layer",
    retries=2,
    retry_delay_seconds=30,
    tags=["silver", "transformation"],
)
def transform_sellers_task() -> Dict:
    """Transform sellers data."""
    logger = get_run_logger()
    logger.info("Starting sellers transformation")

    transformer = SellersTransformer()
    result = transformer.transform()

    if result["success"]:
        logger.info(f"✅ Sellers transformed: {result['records_written']} records")
    else:
        logger.error(f"❌ Sellers transformation failed: {result.get('error')}")
        raise Exception(f"Sellers transformation failed: {result.get('error')}")

    return result


@task(
    name="transform-products",
    description="Transform products to Silver layer",
    retries=2,
    retry_delay_seconds=30,
    tags=["silver", "transformation"],
)
def transform_products_task() -> Dict:
    """Transform products data."""
    logger = get_run_logger()
    logger.info("Starting products transformation")

    transformer = ProductsTransformer()
    result = transformer.transform()

    if result["success"]:
        logger.info(f"✅ Products transformed: {result['records_written']} records")
    else:
        logger.error(f"❌ Products transformation failed: {result.get('error')}")
        raise Exception(f"Products transformation failed: {result.get('error')}")

    return result


@task(
    name="transform-orders",
    description="Transform orders to Silver layer",
    retries=2,
    retry_delay_seconds=30,
    tags=["silver", "transformation"],
)
def transform_orders_task() -> Dict:
    """Transform orders data."""
    logger = get_run_logger()
    logger.info("Starting orders transformation")

    transformer = OrdersTransformer()
    result = transformer.transform()

    if result["success"]:
        logger.info(f"✅ Orders transformed: {result['records_written']} records")
    else:
        logger.error(f"❌ Orders transformation failed: {result.get('error')}")
        raise Exception(f"Orders transformation failed: {result.get('error')}")

    return result


@task(
    name="transform-order-items",
    description="Transform order items to Silver layer",
    retries=2,
    retry_delay_seconds=30,
    tags=["silver", "transformation"],
)
def transform_order_items_task() -> Dict:
    """Transform order items data."""
    logger = get_run_logger()
    logger.info("Starting order items transformation")

    transformer = OrderItemsTransformer()
    result = transformer.transform()

    if result["success"]:
        logger.info(f"✅ Order items transformed: {result['records_written']} records")
    else:
        logger.error(f"❌ Order items transformation failed: {result.get('error')}")
        raise Exception(f"Order items transformation failed: {result.get('error')}")

    return result


@task(
    name="transform-payments",
    description="Transform payments to Silver layer",
    retries=2,
    retry_delay_seconds=30,
    tags=["silver", "transformation"],
)
def transform_payments_task() -> Dict:
    """Transform payments data."""
    logger = get_run_logger()
    logger.info("Starting payments transformation")

    transformer = PaymentsTransformer()
    result = transformer.transform()

    if result["success"]:
        logger.info(f"✅ Payments transformed: {result['records_written']} records")
    else:
        logger.error(f"❌ Payments transformation failed: {result.get('error')}")
        raise Exception(f"Payments transformation failed: {result.get('error')}")

    return result


@task(
    name="transform-reviews",
    description="Transform reviews to Silver layer",
    retries=2,
    retry_delay_seconds=30,
    tags=["silver", "transformation"],
)
def transform_reviews_task() -> Dict:
    """Transform reviews data."""
    logger = get_run_logger()
    logger.info("Starting reviews transformation")

    transformer = ReviewsTransformer()
    result = transformer.transform()

    if result["success"]:
        logger.info(f"✅ Reviews transformed: {result['records_written']} records")
    else:
        logger.error(f"❌ Reviews transformation failed: {result.get('error')}")
        raise Exception(f"Reviews transformation failed: {result.get('error')}")

    return result


# ============================================================================
# GOLD LAYER TASKS
# ============================================================================


@task(
    name="build-dim-customer",
    description="Build customer dimension",
    retries=2,
    retry_delay_seconds=30,
    tags=["gold", "dimension"],
)
def build_dim_customer_task() -> Dict:
    """Build customer dimension."""
    logger = get_run_logger()
    logger.info("Building dim_customer")

    builder = CustomerDimensionBuilder()
    result = builder.build()

    if result["success"]:
        logger.info(f"✅ dim_customer built: {result['records_loaded']} records")
    else:
        logger.error(f"❌ dim_customer build failed: {result.get('error')}")
        raise Exception(f"dim_customer build failed: {result.get('error')}")

    return result


@task(
    name="build-dim-product",
    description="Build product dimension",
    retries=2,
    retry_delay_seconds=30,
    tags=["gold", "dimension"],
)
def build_dim_product_task() -> Dict:
    """Build product dimension."""
    logger = get_run_logger()
    logger.info("Building dim_product")

    builder = ProductDimensionBuilder()
    result = builder.build()

    if result["success"]:
        logger.info(f"✅ dim_product built: {result['records_loaded']} records")
    else:
        logger.error(f"❌ dim_product build failed: {result.get('error')}")
        raise Exception(f"dim_product build failed: {result.get('error')}")

    return result


@task(
    name="build-dim-seller",
    description="Build seller dimension",
    retries=2,
    retry_delay_seconds=30,
    tags=["gold", "dimension"],
)
def build_dim_seller_task() -> Dict:
    """Build seller dimension."""
    logger = get_run_logger()
    logger.info("Building dim_seller")

    builder = SellerDimensionBuilder()
    result = builder.build()

    if result["success"]:
        logger.info(f"✅ dim_seller built: {result['records_loaded']} records")
    else:
        logger.error(f"❌ dim_seller build failed: {result.get('error')}")
        raise Exception(f"dim_seller build failed: {result.get('error')}")

    return result


@task(
    name="build-dim-date",
    description="Build date dimension",
    retries=2,
    retry_delay_seconds=30,
    tags=["gold", "dimension"],
)
def build_dim_date_task() -> Dict:
    """Build date dimension."""
    logger = get_run_logger()
    logger.info("Building dim_date")

    builder = DateDimensionBuilder()
    result = builder.build(start_year=2016, end_year=2020)

    if result["success"]:
        logger.info(f"✅ dim_date built: {result['records_loaded']} records")
    else:
        logger.error(f"❌ dim_date build failed: {result.get('error')}")
        raise Exception(f"dim_date build failed: {result.get('error')}")

    return result


@task(
    name="build-dim-location",
    description="Build location dimension",
    retries=2,
    retry_delay_seconds=30,
    tags=["gold", "dimension"],
)
def build_dim_location_task() -> Dict:
    """Build location dimension."""
    logger = get_run_logger()
    logger.info("Building dim_location")

    builder = LocationDimensionBuilder()
    result = builder.build()

    if result["success"]:
        logger.info(f"✅ dim_location built: {result['records_loaded']} records")
    else:
        logger.error(f"❌ dim_location build failed: {result.get('error')}")
        raise Exception(f"dim_location build failed: {result.get('error')}")

    return result


@task(
    name="build-dim-payment-type",
    description="Build payment type dimension",
    retries=2,
    retry_delay_seconds=30,
    tags=["gold", "dimension"],
)
def build_dim_payment_type_task() -> Dict:
    """Build payment type dimension."""
    logger = get_run_logger()
    logger.info("Building dim_payment_type")

    builder = PaymentTypeDimensionBuilder()
    result = builder.build()

    if result["success"]:
        logger.info(f"✅ dim_payment_type built: {result['records_loaded']} records")
    else:
        logger.error(f"❌ dim_payment_type build failed: {result.get('error')}")
        raise Exception(f"dim_payment_type build failed: {result.get('error')}")

    return result


@task(
    name="build-fact-sales",
    description="Build fact sales table",
    retries=2,
    retry_delay_seconds=60,
    tags=["gold", "fact"],
)
def build_fact_sales_task() -> Dict:
    """Build fact sales table."""
    logger = get_run_logger()
    logger.info("Building fact_sales")

    builder = FactSalesBuilder()
    result = builder.build()

    if result["success"]:
        logger.info(f"✅ fact_sales built: {result['records_loaded']} records")
    else:
        logger.error(f"❌ fact_sales build failed: {result.get('error')}")
        raise Exception(f"fact_sales build failed: {result.get('error')}")

    return result


# ============================================================================
# FLOWS
# ============================================================================


@flow(
    name="bronze-ingestion",
    description="Ingest all raw CSV files to Bronze layer",
    retries=1,
    retry_delay_seconds=120,
    log_prints=True,
)
def bronze_ingestion_flow():
    """
    Bronze Layer Flow: Ingest all CSV files in parallel.

    Returns:
        Dict with ingestion results
    """
    logger = get_run_logger()
    logger.info("🔵 Starting Bronze Layer Ingestion Flow")

    start_time = datetime.now()

    # Run ingestion tasks in parallel
    customers_result = ingest_customers_task()
    sellers_result = ingest_sellers_task()
    products_result = ingest_products_task()
    orders_result = ingest_orders_task()
    order_items_result = ingest_order_items_task()
    payments_result = ingest_payments_task()
    reviews_result = ingest_reviews_task()

    execution_time = (datetime.now() - start_time).total_seconds()

    logger.info(f"✅ Bronze ingestion completed in {execution_time:.2f}s")

    # Record flow metrics
    try:
        metrics = MetricsServer.get_instance()
        total_records = sum(r.get('records_inserted', 0) for r in [
            customers_result, sellers_result, products_result,
            orders_result, order_items_result, payments_result, reviews_result
        ])
        metrics.record_pipeline_execution(
            layer='bronze',
            status='success',
            duration_seconds=execution_time,
            records_processed=total_records
        )
    except Exception as e:
        logger.debug(f"Failed to record flow metrics: {e}")

    return {
        "success": True,
        "execution_time": execution_time,
        "results": {
            "customers": customers_result,
            "sellers": sellers_result,
            "products": products_result,
            "orders": orders_result,
            "order_items": order_items_result,
            "payments": payments_result,
            "reviews": reviews_result,
        },
    }


@flow(
    name="silver-transformation",
    description="Transform all Bronze tables to Silver layer",
    retries=1,
    retry_delay_seconds=120,
    log_prints=True,
)
def silver_transformation_flow():
    """
    Silver Layer Flow: Transform Bronze data to Silver.

    Transformations run sequentially due to dependencies.

    Returns:
        Dict with transformation results
    """
    logger = get_run_logger()
    logger.info("🥈 Starting Silver Layer Transformation Flow")

    start_time = datetime.now()

    # Run transformations sequentially (due to FK dependencies)
    customers_result = transform_customers_task()
    sellers_result = transform_sellers_task()
    products_result = transform_products_task()
    orders_result = transform_orders_task()
    order_items_result = transform_order_items_task()
    payments_result = transform_payments_task()
    reviews_result = transform_reviews_task()

    execution_time = (datetime.now() - start_time).total_seconds()

    logger.info(f"✅ Silver transformation completed in {execution_time:.2f}s")

    # Record flow metrics
    try:
        metrics = MetricsServer.get_instance()
        total_records = sum(r.get('records_written', 0) for r in [
            customers_result, sellers_result, products_result,
            orders_result, order_items_result, payments_result, reviews_result
        ])
        metrics.record_pipeline_execution(
            layer='silver',
            status='success',
            duration_seconds=execution_time,
            records_processed=total_records
        )
    except Exception as e:
        logger.debug(f"Failed to record flow metrics: {e}")

    return {
        "success": True,
        "execution_time": execution_time,
        "results": {
            "customers": customers_result,
            "sellers": sellers_result,
            "products": products_result,
            "orders": orders_result,
            "order_items": order_items_result,
            "payments": payments_result,
            "reviews": reviews_result,
        },
    }


@flow(
    name="gold-modeling",
    description="Build dimensional model (Star Schema) in Gold layer",
    retries=1,
    retry_delay_seconds=120,
    log_prints=True,
)
def gold_modeling_flow():
    """
    Gold Layer Flow: Build Star Schema.

    Steps:
    1. Build all dimensions (in parallel)
    2. Build fact table (after dimensions)

    Returns:
        Dict with modeling results
    """
    logger = get_run_logger()
    logger.info("🌟 Starting Gold Layer Modeling Flow")

    start_time = datetime.now()

    # Build dimensions in parallel
    logger.info("Building dimensions...")
    customer_result = build_dim_customer_task()
    product_result = build_dim_product_task()
    seller_result = build_dim_seller_task()
    date_result = build_dim_date_task()
    location_result = build_dim_location_task()
    payment_type_result = build_dim_payment_type_task()

    # Build fact table after dimensions
    logger.info("Building fact table...")
    fact_result = build_fact_sales_task()

    execution_time = (datetime.now() - start_time).total_seconds()

    logger.info(f"✅ Gold modeling completed in {execution_time:.2f}s")

    # Record flow metrics
    try:
        metrics = MetricsServer.get_instance()
        total_records = sum(r.get('records_loaded', 0) for r in [
            customer_result, product_result, seller_result,
            date_result, location_result, payment_type_result, fact_result
        ])
        metrics.record_pipeline_execution(
            layer='gold',
            status='success',
            duration_seconds=execution_time,
            records_processed=total_records
        )
    except Exception as e:
        logger.debug(f"Failed to record flow metrics: {e}")

    return {
        "success": True,
        "execution_time": execution_time,
        "results": {
            "dim_customer": customer_result,
            "dim_product": product_result,
            "dim_seller": seller_result,
            "dim_date": date_result,
            "dim_location": location_result,
            "dim_payment_type": payment_type_result,
            "fact_sales": fact_result,
        },
    }


@flow(
    name="olist-pipeline",
    description="Complete Olist E-Commerce Data Pipeline (Bronze → Silver → Gold)",
    retries=0,  # Don't retry the entire pipeline
    log_prints=True,
)
def olist_pipeline_flow():
    """
    Complete Pipeline Flow: Bronze → Silver → Gold.

    Executes the entire data pipeline in sequence:
    1. Bronze: Ingest raw CSV files
    2. Silver: Transform and clean data
    3. Gold: Build Star Schema for analytics

    Returns:
        Dict with complete pipeline results
    """
    logger = get_run_logger()
    logger.info("=" * 80)
    logger.info("🚀 STARTING OLIST E-COMMERCE DATA PIPELINE")
    logger.info("=" * 80)

    pipeline_start = datetime.now()

    # Step 1: Bronze Layer
    logger.info("\n📥 STEP 1: Bronze Layer Ingestion")
    bronze_result = bronze_ingestion_flow()

    if not bronze_result.get("success"):
        logger.error("❌ Bronze layer failed. Stopping pipeline.")
        return {"success": False, "failed_at": "bronze"}

    # Step 2: Silver Layer
    logger.info("\n🔄 STEP 2: Silver Layer Transformation")
    silver_result = silver_transformation_flow()

    if not silver_result.get("success"):
        logger.error("❌ Silver layer failed. Stopping pipeline.")
        return {"success": False, "failed_at": "silver"}

    # Step 3: Gold Layer
    logger.info("\n⭐ STEP 3: Gold Layer Modeling")
    gold_result = gold_modeling_flow()

    if not gold_result.get("success"):
        logger.error("❌ Gold layer failed. Stopping pipeline.")
        return {"success": False, "failed_at": "gold"}

    # Summary
    total_time = (datetime.now() - pipeline_start).total_seconds()

    logger.info("\n" + "=" * 80)
    logger.info("✅ PIPELINE COMPLETED SUCCESSFULLY!")
    logger.info("=" * 80)
    logger.info(f"Bronze Layer: {bronze_result['execution_time']:.2f}s")
    logger.info(f"Silver Layer: {silver_result['execution_time']:.2f}s")
    logger.info(f"Gold Layer: {gold_result['execution_time']:.2f}s")
    logger.info(f"Total Time: {total_time:.2f}s")
    logger.info("=" * 80)

    # Record complete pipeline metrics
    try:
        metrics = MetricsServer.get_instance()
        # Calculate total records from all layers
        bronze_records = sum(r.get('records_inserted', 0) for r in bronze_result.get('results', {}).values())
        silver_records = sum(r.get('records_written', 0) for r in silver_result.get('results', {}).values())
        gold_records = sum(r.get('records_loaded', 0) for r in gold_result.get('results', {}).values())
        total_records = bronze_records + silver_records + gold_records

        metrics.record_pipeline_execution(
            layer='complete',
            status='success',
            duration_seconds=total_time,
            records_processed=total_records
        )
    except Exception as e:
        logger.debug(f"Failed to record complete pipeline metrics: {e}")

    return {
        "success": True,
        "total_execution_time": total_time,
        "bronze": bronze_result,
        "silver": silver_result,
        "gold": gold_result,
    }


# ============================================================================
# CLI INTERFACE
# ============================================================================

if __name__ == "__main__":
    import argparse
    import os

    parser = argparse.ArgumentParser(description="Olist Data Pipeline - Prefect Flows")
    parser.add_argument(
        "--flow",
        type=str,
        choices=["bronze", "silver", "gold", "full"],
        default="full",
        help="Which flow to run (default: full)",
    )

    args = parser.parse_args()

    # Start metrics server
    metrics_port = int(os.getenv('METRICS_PORT', '8001'))  # Use 8001 for Prefect flows
    MetricsServer.start_server(port=metrics_port)

    print(f"\n🚀 Running {args.flow} flow...\n")

    if args.flow == "bronze":
        result = bronze_ingestion_flow()
    elif args.flow == "silver":
        result = silver_transformation_flow()
    elif args.flow == "gold":
        result = gold_modeling_flow()
    else:  # full
        result = olist_pipeline_flow()

    print(f"\n{'✅' if result.get('success') else '❌'} Flow completed!\n")

    sys.exit(0 if result.get("success") else 1)
