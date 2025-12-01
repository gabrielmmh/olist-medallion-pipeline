"""Pipeline Dispatcher - Coordinates pipeline execution via RabbitMQ completion events."""

import sys
import uuid
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Dict, Set

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.rabbitmq import RabbitMQConsumer, RabbitMQPublisher
from src.common.logger import PipelineLogger


class PipelineDispatcher:
    """Dispatches pipeline tasks and coordinates layer transitions."""

    def __init__(self):
        self.publisher = RabbitMQPublisher()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name="pipeline_dispatcher"
        )

        self.bronze_datasets = {
            'customers', 'sellers', 'products', 'orders',
            'order_items', 'order_payments', 'order_reviews'
        }
        self.silver_datasets = {
            'customers', 'sellers', 'products', 'orders',
            'order_items', 'payments', 'reviews'
        }
        self.gold_dimensions = {
            'dim_customer', 'dim_product', 'dim_seller',
            'dim_date', 'dim_location', 'dim_payment_type'
        }

        self.bronze_completed: Set[str] = set()
        self.silver_completed: Set[str] = set()
        self.gold_completed: Set[str] = set()

        self.bronze_consumer = None
        self.silver_consumer = None
        self.gold_consumer = None

        self.logger.info("pipeline_dispatcher_initialized")

    def start_pipeline(self):
        """Publishes one message per dataset to bronze.ingestion.tasks queue."""
        self.logger.info("starting_pipeline")

        self.bronze_completed.clear()
        self.silver_completed.clear()
        self.gold_completed.clear()

        for dataset in self.bronze_datasets:
            message = {
                "message_id": str(uuid.uuid4()),
                "timestamp": datetime.now().isoformat(),
                "layer": "bronze",
                "dataset": dataset,
                "action": "ingest"
            }

            self.publisher.publish(
                exchange="bronze.exchange",
                routing_key=dataset,
                message=message
            )

            self.logger.info(
                "bronze_task_published",
                dataset=dataset,
                message_id=message['message_id']
            )

        self.logger.info(
            "pipeline_started",
            bronze_tasks=len(self.bronze_datasets)
        )

    def on_bronze_completed(self, message: Dict) -> bool:
        """When all Bronze datasets are complete, trigger Silver layer."""
        dataset = message.get('dataset')
        if not dataset:
            return True

        self.bronze_completed.add(dataset)

        self.logger.info(
            "bronze_dataset_completed",
            dataset=dataset,
            completed=len(self.bronze_completed),
            total=len(self.bronze_datasets)
        )

        # Check if all Bronze datasets are complete
        if self.bronze_completed >= self.bronze_datasets:
            self.logger.info("bronze_layer_complete_triggering_silver")
            self.trigger_silver_layer()

        return True

    def trigger_silver_layer(self):
        self.logger.info("triggering_silver_layer")

        for dataset in self.silver_datasets:
            message = {
                "message_id": str(uuid.uuid4()),
                "timestamp": datetime.now().isoformat(),
                "layer": "silver",
                "dataset": dataset,
                "transformer": dataset,
                "action": "transform"
            }

            self.publisher.publish(
                exchange="silver.exchange",
                routing_key=f"silver.{dataset}.task",
                message=message
            )

            self.logger.info(
                "silver_task_published",
                dataset=dataset,
                message_id=message['message_id']
            )

        self.logger.info(
            "silver_layer_triggered",
            silver_tasks=len(self.silver_datasets)
        )

    def on_silver_completed(self, message: Dict) -> bool:
        """When all Silver transformations are complete, trigger Gold layer."""
        dataset = message.get('dataset')
        if not dataset:
            return True

        self.silver_completed.add(dataset)

        self.logger.info(
            "silver_dataset_completed",
            dataset=dataset,
            completed=len(self.silver_completed),
            total=len(self.silver_datasets)
        )

        # Check if all Silver transformations are complete
        if self.silver_completed >= self.silver_datasets:
            self.logger.info("silver_layer_complete_triggering_gold")
            self.trigger_gold_layer()

        return True

    def trigger_gold_layer(self):
        self.logger.info("triggering_gold_layer")

        for dimension in self.gold_dimensions:
            message = {
                "message_id": str(uuid.uuid4()),
                "timestamp": datetime.now().isoformat(),
                "layer": "gold",
                "table": dimension,
                "table_type": "dimension",
                "action": "build"
            }

            self.publisher.publish(
                exchange="gold.exchange",
                routing_key=f"gold.dimension.{dimension.replace('dim_', '')}",
                message=message
            )

            self.logger.info(
                "gold_dimension_task_published",
                dimension=dimension,
                message_id=message['message_id']
            )

        self.logger.info(
            "gold_dimensions_triggered",
            dimension_tasks=len(self.gold_dimensions)
        )

    def on_gold_completed(self, message: Dict) -> bool:
        """When all dimensions are complete, trigger fact table build."""
        table = message.get('table')
        table_type = message.get('table_type')

        if not table:
            return True

        self.gold_completed.add(table)

        self.logger.info(
            "gold_table_completed",
            table=table,
            table_type=table_type,
            completed=len(self.gold_completed),
            total=len(self.gold_dimensions) + 1
        )

        if self.gold_completed >= self.gold_dimensions:
            if 'fact_sales' not in self.gold_completed:
                self.logger.info("dimensions_complete_triggering_fact")
                self.trigger_fact_table()

        if self.gold_completed >= (self.gold_dimensions | {'fact_sales'}):
            self.logger.info("🎉 PIPELINE COMPLETED SUCCESSFULLY!")

        return True

    def trigger_fact_table(self):
        message = {
            "message_id": str(uuid.uuid4()),
            "timestamp": datetime.now().isoformat(),
            "layer": "gold",
            "table": "fact_sales",
            "table_type": "fact",
            "action": "build"
        }

        self.publisher.publish(
            exchange="gold.exchange",
            routing_key="gold.fact.sales",
            message=message
        )

        self.logger.info(
            "gold_fact_task_published",
            table="fact_sales",
            message_id=message['message_id']
        )

    def start_listeners(self):
        self.logger.info("starting_completion_listeners")

        print("⚠️  Note: Full dispatcher requires running multiple consumers")
        print("    Run these in separate terminals:")
        print("    1. python -m src.orchestration.bronze_consumer")
        print("    2. python -m src.orchestration.silver_consumer")
        print("    3. python -m src.orchestration.gold_consumer")
        print("\n    Then use this dispatcher to start the pipeline:")


def main():
    import argparse

    parser = argparse.ArgumentParser(description="Pipeline Dispatcher")
    parser.add_argument(
        "--action",
        choices=["start", "listen"],
        default="start",
        help="Action to perform (default: start)"
    )
    args = parser.parse_args()

    dispatcher = PipelineDispatcher()

    if args.action == "start":
        print("🚀 Starting Pipeline...")
        dispatcher.start_pipeline()
        print("✓ Bronze tasks published to queue")
        print("\nWorkers will process tasks automatically.")
        print("Monitor queue status at: http://localhost:15672")

    elif args.action == "listen":
        print("👂 Listening for completion events...")
        print("  (This would start consumers in separate threads)")
        dispatcher.start_listeners()


if __name__ == "__main__":
    main()
