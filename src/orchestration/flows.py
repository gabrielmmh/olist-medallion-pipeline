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
from src.common.rabbitmq import RabbitMQPublisher, wait_for_completion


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
# HYBRID TASKS (Prefect + RabbitMQ)
# ============================================================================


@task(
    name="dispatch-bronze-rabbitmq",
    description="Dispatch Bronze ingestion tasks to RabbitMQ workers",
    retries=2,
    retry_delay_seconds=30,
    tags=["bronze", "rabbitmq", "hybrid"],
)
def dispatch_bronze_to_rabbitmq() -> Dict:
    """
    Dispatch Bronze layer ingestion to RabbitMQ workers.

    Publishes 7 messages (one per dataset) to bronze.ingestion.tasks queue
    and waits for completion events from workers.

    Returns:
        Dict with dispatch results and completion status
    """
    logger = get_run_logger()
    logger.info("📤 Dispatching Bronze ingestion tasks to RabbitMQ")

    start_time = datetime.now()

    # Dataset configurations - names must match RabbitMQ routing keys
    datasets = [
        {"dataset": "customers", "csv_file": "olist_customers_dataset.csv"},
        {"dataset": "sellers", "csv_file": "olist_sellers_dataset.csv"},
        {"dataset": "products", "csv_file": "olist_products_dataset.csv"},
        {"dataset": "orders", "csv_file": "olist_orders_dataset.csv"},
        {"dataset": "order_items", "csv_file": "olist_order_items_dataset.csv"},
        {"dataset": "order_payments", "csv_file": "olist_order_payments_dataset.csv"},
        {"dataset": "order_reviews", "csv_file": "olist_order_reviews_dataset.csv"},
    ]

    try:
        publisher = RabbitMQPublisher()

        # Publish ingestion tasks
        for ds in datasets:
            message = {
                "action": "ingest",
                "dataset": ds["dataset"],
                "csv_file": ds["csv_file"],
                "timestamp": datetime.now().isoformat(),
            }
            publisher.publish(
                exchange="bronze.exchange",
                routing_key=ds["dataset"],
                message=message
            )
            logger.info(f"📨 Dispatched: {ds['dataset']}")

        publisher.close()

        # Wait for completion events from workers
        logger.info("⏳ Waiting for Bronze workers to complete...")
        result = wait_for_completion(
            queue="bronze.completed.events",
            expected=len(datasets),
            timeout=300  # 5 minutes
        )

        execution_time = (datetime.now() - start_time).total_seconds()

        if result["success"]:
            logger.info(f"✅ Bronze dispatch completed: {result['received']}/{result['expected']} in {execution_time:.2f}s")
        else:
            logger.error(f"❌ Bronze dispatch timeout: {result['received']}/{result['expected']}")
            raise Exception(f"Bronze layer timeout: only {result['received']}/{result['expected']} completed")

        return {
            "success": result["success"],
            "execution_time": execution_time,
            "datasets_dispatched": len(datasets),
            "datasets_completed": result["received"],
            "messages": result["messages"],
        }

    except Exception as e:
        logger.error(f"❌ Bronze dispatch failed: {e}")
        raise


@task(
    name="dispatch-silver-rabbitmq",
    description="Dispatch Silver transformation tasks to RabbitMQ workers",
    retries=2,
    retry_delay_seconds=30,
    tags=["silver", "rabbitmq", "hybrid"],
)
def dispatch_silver_to_rabbitmq() -> Dict:
    """
    Dispatch Silver layer transformation to RabbitMQ workers.

    Publishes 7 messages (one per transformer) to silver.transformation.tasks queue
    and waits for completion events from workers.

    Returns:
        Dict with dispatch results and completion status
    """
    logger = get_run_logger()
    logger.info("📤 Dispatching Silver transformation tasks to RabbitMQ")

    start_time = datetime.now()

    # Transformer configurations
    transformers = [
        {"dataset": "customers", "transformer": "CustomersTransformer"},
        {"dataset": "sellers", "transformer": "SellersTransformer"},
        {"dataset": "products", "transformer": "ProductsTransformer"},
        {"dataset": "orders", "transformer": "OrdersTransformer"},
        {"dataset": "order_items", "transformer": "OrderItemsTransformer"},
        {"dataset": "payments", "transformer": "PaymentsTransformer"},
        {"dataset": "reviews", "transformer": "ReviewsTransformer"},
    ]

    try:
        publisher = RabbitMQPublisher()

        # Publish transformation tasks
        for tr in transformers:
            message = {
                "action": "transform",
                "dataset": tr["dataset"],
                "transformer": tr["transformer"],
                "timestamp": datetime.now().isoformat(),
            }
            publisher.publish(
                exchange="silver.exchange",
                routing_key=f"silver.{tr['dataset']}.task",
                message=message
            )
            logger.info(f"📨 Dispatched: {tr['dataset']}")

        publisher.close()

        # Wait for completion events from workers
        logger.info("⏳ Waiting for Silver workers to complete...")
        result = wait_for_completion(
            queue="silver.completed.events",
            expected=len(transformers),
            timeout=600  # 10 minutes (Silver is slower)
        )

        execution_time = (datetime.now() - start_time).total_seconds()

        if result["success"]:
            logger.info(f"✅ Silver dispatch completed: {result['received']}/{result['expected']} in {execution_time:.2f}s")
        else:
            logger.error(f"❌ Silver dispatch timeout: {result['received']}/{result['expected']}")
            raise Exception(f"Silver layer timeout: only {result['received']}/{result['expected']} completed")

        return {
            "success": result["success"],
            "execution_time": execution_time,
            "transformers_dispatched": len(transformers),
            "transformers_completed": result["received"],
            "messages": result["messages"],
        }

    except Exception as e:
        logger.error(f"❌ Silver dispatch failed: {e}")
        raise


@task(
    name="dispatch-gold-rabbitmq",
    description="Dispatch Gold modeling tasks to RabbitMQ workers",
    retries=2,
    retry_delay_seconds=30,
    tags=["gold", "rabbitmq", "hybrid"],
)
def dispatch_gold_to_rabbitmq() -> Dict:
    """
    Dispatch Gold layer modeling to RabbitMQ workers.

    Publishes dimension and fact table build tasks to gold queues
    and waits for completion events from workers.

    Returns:
        Dict with dispatch results and completion status
    """
    logger = get_run_logger()
    logger.info("📤 Dispatching Gold modeling tasks to RabbitMQ")

    start_time = datetime.now()

    # Dimension configurations (build first)
    dimensions = [
        {"table": "dim_customer", "table_type": "dimension"},
        {"table": "dim_product", "table_type": "dimension"},
        {"table": "dim_seller", "table_type": "dimension"},
        {"table": "dim_date", "table_type": "dimension"},
        {"table": "dim_location", "table_type": "dimension"},
        {"table": "dim_payment_type", "table_type": "dimension"},
    ]

    # Fact table (build after dimensions)
    facts = [
        {"table": "fact_sales", "table_type": "fact"},
    ]

    try:
        publisher = RabbitMQPublisher()

        # Step 1: Dispatch dimension builds
        logger.info("📨 Dispatching dimension builds...")
        for dim in dimensions:
            message = {
                "action": "build",
                "table": dim["table"],
                "table_type": dim["table_type"],
                "timestamp": datetime.now().isoformat(),
            }
            publisher.publish(
                exchange="gold.exchange",
                routing_key=f"gold.dimension.{dim['table']}",
                message=message
            )
            logger.info(f"📨 Dispatched: {dim['table']}")

        # Wait for dimensions to complete
        logger.info("⏳ Waiting for dimension builds to complete...")
        dim_result = wait_for_completion(
            queue="gold.completed.events",
            expected=len(dimensions),
            timeout=300  # 5 minutes
        )

        if not dim_result["success"]:
            raise Exception(f"Dimension builds timeout: only {dim_result['received']}/{len(dimensions)} completed")

        logger.info(f"✅ Dimensions completed: {dim_result['received']}/{len(dimensions)}")

        # Step 2: Dispatch fact table build
        logger.info("📨 Dispatching fact table build...")
        for fact in facts:
            message = {
                "action": "build",
                "table": fact["table"],
                "table_type": fact["table_type"],
                "timestamp": datetime.now().isoformat(),
            }
            publisher.publish(
                exchange="gold.exchange",
                routing_key=f"gold.fact.{fact['table']}",
                message=message
            )
            logger.info(f"📨 Dispatched: {fact['table']}")

        publisher.close()

        # Wait for fact table to complete
        logger.info("⏳ Waiting for fact table build to complete...")
        fact_result = wait_for_completion(
            queue="gold.completed.events",
            expected=len(facts),
            timeout=300  # 5 minutes
        )

        execution_time = (datetime.now() - start_time).total_seconds()

        if fact_result["success"]:
            logger.info(f"✅ Gold dispatch completed in {execution_time:.2f}s")
        else:
            logger.error(f"❌ Fact table timeout")
            raise Exception(f"Fact table timeout")

        return {
            "success": fact_result["success"],
            "execution_time": execution_time,
            "dimensions_completed": dim_result["received"],
            "facts_completed": fact_result["received"],
            "dim_messages": dim_result["messages"],
            "fact_messages": fact_result["messages"],
        }

    except Exception as e:
        logger.error(f"❌ Gold dispatch failed: {e}")
        raise


# ============================================================================
# HYBRID FLOW (Prefect + RabbitMQ)
# ============================================================================


@flow(
    name="olist-pipeline-rabbitmq",
    description="Olist Pipeline with Prefect orchestration + RabbitMQ workers for Bronze",
    retries=0,
    log_prints=True,
)
def olist_pipeline_rabbitmq_flow():
    """
    Hybrid Pipeline Flow: Prefect orchestration + RabbitMQ workers.

    This flow combines:
    - Prefect: Task orchestration, retries, dependencies, UI monitoring
    - RabbitMQ: Parallel processing for Bronze layer (independent CSV ingestion)

    Flow:
    1. Bronze: Dispatched to RabbitMQ workers (parallel CSV ingestion)
    2. Silver: Direct Prefect tasks (sequential due to FK dependencies)
    3. Gold: Direct Prefect tasks (dimensional modeling)

    Note: Silver and Gold use direct execution (not workers) because they have
    foreign key dependencies that require ordered processing.

    Prerequisites:
    - RabbitMQ topology initialized (make init-rabbitmq)
    - Bronze workers running (make workers-up)

    Returns:
        Dict with complete pipeline results
    """
    logger = get_run_logger()
    logger.info("=" * 80)
    logger.info("🚀 STARTING OLIST PIPELINE (Prefect + RabbitMQ)")
    logger.info("=" * 80)

    pipeline_start = datetime.now()

    # Step 1: Bronze Layer via RabbitMQ workers (parallel CSV ingestion)
    logger.info("\n📥 STEP 1: Bronze Layer (via RabbitMQ workers - parallel)")
    bronze_result = dispatch_bronze_to_rabbitmq()

    if not bronze_result.get("success"):
        logger.error("❌ Bronze layer failed. Stopping pipeline.")
        return {"success": False, "failed_at": "bronze"}

    # Step 2: Silver Layer via direct Prefect (ordered for FK constraints)
    logger.info("\n🔄 STEP 2: Silver Layer (direct Prefect - ordered for FK)")
    silver_start = datetime.now()
    silver_result = silver_transformation_flow()
    silver_time = (datetime.now() - silver_start).total_seconds()

    if not silver_result.get("success"):
        logger.error("❌ Silver layer failed. Stopping pipeline.")
        return {"success": False, "failed_at": "silver"}

    # Step 3: Gold Layer via direct Prefect (dimensional modeling)
    logger.info("\n⭐ STEP 3: Gold Layer (direct Prefect - dimensional)")
    gold_start = datetime.now()
    gold_result = gold_modeling_flow()
    gold_time = (datetime.now() - gold_start).total_seconds()

    if not gold_result.get("success"):
        logger.error("❌ Gold layer failed. Stopping pipeline.")
        return {"success": False, "failed_at": "gold"}

    # Summary
    total_time = (datetime.now() - pipeline_start).total_seconds()

    logger.info("\n" + "=" * 80)
    logger.info("✅ HYBRID PIPELINE COMPLETED SUCCESSFULLY!")
    logger.info("=" * 80)
    logger.info(f"Bronze Layer (RabbitMQ): {bronze_result['execution_time']:.2f}s")
    logger.info(f"Silver Layer (Prefect):  {silver_time:.2f}s")
    logger.info(f"Gold Layer (Prefect):    {gold_time:.2f}s")
    logger.info(f"Total Time: {total_time:.2f}s")
    logger.info("=" * 80)

    return {
        "success": True,
        "mode": "hybrid",
        "total_execution_time": total_time,
        "bronze": bronze_result,
        "silver": {"execution_time": silver_time, **silver_result},
        "gold": {"execution_time": gold_time, **gold_result},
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
        choices=["bronze", "silver", "gold", "full", "rabbitmq"],
        default="full",
        help="Which flow to run: bronze, silver, gold, full (sync), rabbitmq (hybrid)",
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
    elif args.flow == "rabbitmq":
        result = olist_pipeline_rabbitmq_flow()
    else:  # full
        result = olist_pipeline_flow()

    # Push metrics to Pushgateway before exiting
    try:
        MetricsServer.push_metrics('olist_pipeline')
    except Exception as e:
        print(f"Warning: Failed to push metrics: {e}")

    print(f"\n{'✅' if result.get('success') else '❌'} Flow completed!\n")

    sys.exit(0 if result.get("success") else 1)
