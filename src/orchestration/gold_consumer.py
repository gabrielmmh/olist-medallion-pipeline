"""
Gold Layer Consumer

Consumes dimension/fact build tasks from RabbitMQ and builds Gold layer tables.

Usage:
    python -m src.orchestration.gold_consumer

Author: Colaborador A
Date: 2025-11-20
"""

import sys
import uuid
from datetime import datetime
from pathlib import Path
from typing import Dict

# Add src to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.rabbitmq import RabbitMQConsumer, RabbitMQPublisher
from src.modeling.dimension_builder import (
    CustomerDimensionBuilder,
    ProductDimensionBuilder,
    SellerDimensionBuilder,
    DateDimensionBuilder,
    LocationDimensionBuilder,
    PaymentTypeDimensionBuilder,
)
from src.modeling.fact_builder import FactSalesBuilder
from src.common.logger import PipelineLogger


class GoldConsumer(RabbitMQConsumer):
    """Consumer for Gold layer dimension/fact build tasks."""

    def __init__(self):
        """Initialize Gold consumer."""
        # Listen to both dimension and fact queues
        # In practice, we'll start two consumers or use a single one with multiple bindings
        super().__init__(queue_name="gold.dimension.tasks")

        self.publisher = RabbitMQPublisher()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name="gold_consumer"
        )

        # Map table names to builders
        self.builders = {
            'dim_customer': CustomerDimensionBuilder(),
            'dim_product': ProductDimensionBuilder(),
            'dim_seller': SellerDimensionBuilder(),
            'dim_date': DateDimensionBuilder(),
            'dim_location': LocationDimensionBuilder(),
            'dim_payment_type': PaymentTypeDimensionBuilder(),
            'fact_sales': FactSalesBuilder(),
        }

        self.logger.info("gold_consumer_initialized")

    def process_message(self, message: Dict) -> bool:
        """
        Process Gold build message.

        Message format:
        {
            "message_id": "uuid",
            "timestamp": "ISO datetime",
            "layer": "gold",
            "table": "dim_customer",
            "table_type": "dimension",  # or "fact"
            "action": "build"
        }

        Args:
            message: Message payload

        Returns:
            bool: True if processed successfully
        """
        table = message.get('table')
        table_type = message.get('table_type', 'dimension')

        if not table:
            self.logger.error("missing_table_in_message", message=message)
            return False

        # Get builder
        builder = self.builders.get(table)
        if not builder:
            self.logger.error(
                "unknown_builder",
                table=table,
                available=list(self.builders.keys())
            )
            return False

        self.logger.info(
            "processing_gold_build",
            table=table,
            table_type=table_type,
            message_id=message.get('message_id')
        )

        try:
            # Execute build
            start_time = datetime.now()

            # Special handling for dim_date (requires year parameters)
            if table == 'dim_date':
                result = builder.build(start_year=2016, end_year=2020)
            else:
                result = builder.build()

            execution_time = (datetime.now() - start_time).total_seconds()

            if result.get('success'):
                # Publish completion event
                self.publish_completion_event(
                    original_message=message,
                    table=table,
                    table_type=table_type,
                    records_processed=result.get('records_loaded', 0),
                    execution_time=execution_time
                )

                self.logger.info(
                    "gold_build_completed",
                    table=table,
                    records=result.get('records_loaded', 0),
                    execution_time=execution_time
                )
                return True

            else:
                # Build failed
                self.logger.error(
                    "gold_build_failed",
                    table=table,
                    error=result.get('error')
                )
                return False

        except Exception as e:
            self.logger.error(
                "gold_consumer_error",
                table=table,
                error=str(e),
                exc_info=True
            )
            return False

    def publish_completion_event(
        self,
        original_message: Dict,
        table: str,
        table_type: str,
        records_processed: int,
        execution_time: float
    ):
        """
        Publish Gold completion event.

        Args:
            original_message: Original build message
            table: Table name
            table_type: Type (dimension or fact)
            records_processed: Number of records loaded
            execution_time: Execution time in seconds
        """
        completion_message = {
            "message_id": str(uuid.uuid4()),
            "timestamp": datetime.now().isoformat(),
            "layer": "gold",
            "table": table,
            "table_type": table_type,
            "status": "completed",
            "metadata": {
                "records_processed": records_processed,
                "execution_time": execution_time,
                "original_message_id": original_message.get('message_id')
            }
        }

        try:
            # Publish to gold.completed.events
            self.publisher.publish(
                exchange="gold.exchange",
                routing_key=f"gold.{table_type}.completed",
                message=completion_message
            )

            # Also publish to notifications exchange (fanout)
            self.publisher.publish(
                exchange="pipeline.notifications",
                routing_key="",  # Fanout doesn't use routing keys
                message=completion_message
            )

            self.logger.info(
                "gold_completion_event_published",
                table=table,
                message_id=completion_message['message_id']
            )

        except Exception as e:
            self.logger.error(
                "failed_to_publish_completion_event",
                table=table,
                error=str(e)
            )
            # Don't fail the message processing because of this


class GoldDimensionConsumer(GoldConsumer):
    """Specialized consumer for dimension tasks."""

    def __init__(self):
        """Initialize dimension consumer."""
        RabbitMQConsumer.__init__(self, queue_name="gold.dimension.tasks")
        self.publisher = RabbitMQPublisher()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name="gold_dimension_consumer"
        )
        self.builders = {
            'dim_customer': CustomerDimensionBuilder(),
            'dim_product': ProductDimensionBuilder(),
            'dim_seller': SellerDimensionBuilder(),
            'dim_date': DateDimensionBuilder(),
            'dim_location': LocationDimensionBuilder(),
            'dim_payment_type': PaymentTypeDimensionBuilder(),
        }


class GoldFactConsumer(GoldConsumer):
    """Specialized consumer for fact tasks."""

    def __init__(self):
        """Initialize fact consumer."""
        RabbitMQConsumer.__init__(self, queue_name="gold.fact.tasks")
        self.publisher = RabbitMQPublisher()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name="gold_fact_consumer"
        )
        self.builders = {
            'fact_sales': FactSalesBuilder(),
        }


def main():
    """Main entry point for Gold consumer."""
    import argparse

    parser = argparse.ArgumentParser(description="Gold Layer Consumer")
    parser.add_argument(
        "--type",
        choices=["dimension", "fact", "both"],
        default="both",
        help="Consumer type (default: both)"
    )
    args = parser.parse_args()

    print("🌟 Starting Gold Layer Consumer...")
    print(f"  Type: {args.type}")
    print("  Press CTRL+C to stop\n")

    try:
        if args.type == "dimension":
            consumer = GoldDimensionConsumer()
            print("  Queue: gold.dimension.tasks")
            consumer.start()

        elif args.type == "fact":
            consumer = GoldFactConsumer()
            print("  Queue: gold.fact.tasks")
            consumer.start()

        else:  # both
            # Start dimension consumer (for now, we'll use just dimensions)
            # In production, you'd run both in separate threads or processes
            consumer = GoldDimensionConsumer()
            print("  Queue: gold.dimension.tasks")
            print("  Note: Start separate process with --type=fact for fact tables")
            consumer.start()

    except KeyboardInterrupt:
        print("\n✓ Gold consumer stopped by user")
        sys.exit(0)

    except Exception as e:
        print(f"\n❌ Gold consumer error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
