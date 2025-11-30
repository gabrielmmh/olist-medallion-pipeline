"""
Pipeline Dispatcher

Coordinates pipeline execution by listening to completion events and triggering
next layer tasks when all datasets/transformations are complete.

Usage:
    python -m src.orchestration.pipeline_dispatcher

Author: Colaborador A
Date: 2025-11-20
"""

import sys
import uuid
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Dict, Set

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.rabbitmq import RabbitMQConsumer, RabbitMQPublisher
from src.common.logger import PipelineLogger


class PipelineDispatcher:
    """
    Dispatches pipeline tasks and coordinates layer transitions.

    Listens to completion events and triggers next layer when all tasks complete.
    """

    def __init__(self):
        """Initialize dispatcher."""
        self.publisher = RabbitMQPublisher()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name="pipeline_dispatcher"
        )

        # Track completion state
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

        # Track what's completed in current run
        self.bronze_completed: Set[str] = set()
        self.silver_completed: Set[str] = set()
        self.gold_completed: Set[str] = set()

        # Consumers for different completion events
        self.bronze_consumer = None
        self.silver_consumer = None
        self.gold_consumer = None

        self.logger.info("pipeline_dispatcher_initialized")

    def start_pipeline(self):
        """
        Start pipeline by publishing Bronze ingestion tasks.

        Publishes one message per dataset to bronze.ingestion.tasks queue.
        """
        self.logger.info("starting_pipeline")

        # Reset completion tracking
        self.bronze_completed.clear()
        self.silver_completed.clear()
        self.gold_completed.clear()

        # Publish Bronze ingestion tasks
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
        """
        Handle Bronze completion event.

        When all Bronze datasets are complete, trigger Silver layer.

        Args:
            message: Bronze completion message

        Returns:
            bool: True (always acknowledge)
        """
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
        """Trigger Silver layer transformations."""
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
        """
        Handle Silver completion event.

        When all Silver transformations are complete, trigger Gold layer.

        Args:
            message: Silver completion message

        Returns:
            bool: True (always acknowledge)
        """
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
        """Trigger Gold layer dimension builds."""
        self.logger.info("triggering_gold_layer")

        # First, trigger dimension builds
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
        """
        Handle Gold completion event.

        When all dimensions are complete, trigger fact table build.

        Args:
            message: Gold completion message

        Returns:
            bool: True (always acknowledge)
        """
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
            total=len(self.gold_dimensions) + 1  # +1 for fact
        )

        # If all dimensions are complete, trigger fact table
        if self.gold_completed >= self.gold_dimensions:
            # Check if fact is already built
            if 'fact_sales' not in self.gold_completed:
                self.logger.info("dimensions_complete_triggering_fact")
                self.trigger_fact_table()

        # Check if everything is complete
        if self.gold_completed >= (self.gold_dimensions | {'fact_sales'}):
            self.logger.info("🎉 PIPELINE COMPLETED SUCCESSFULLY!")

        return True

    def trigger_fact_table(self):
        """Trigger fact table build."""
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
        """Start listening to completion events (blocking)."""
        self.logger.info("starting_completion_listeners")

        # In a real implementation, we'd run these in separate threads
        # For now, we'll document the approach

        # This is a simplified version - in production you'd use threading
        # or run separate processes for each consumer

        print("⚠️  Note: Full dispatcher requires running multiple consumers")
        print("    Run these in separate terminals:")
        print("    1. python -m src.orchestration.bronze_consumer")
        print("    2. python -m src.orchestration.silver_consumer")
        print("    3. python -m src.orchestration.gold_consumer")
        print("\n    Then use this dispatcher to start the pipeline:")

        # For now, just provide the start_pipeline functionality
        # The consumers handle their own completion publishing


def main():
    """Main entry point."""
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
