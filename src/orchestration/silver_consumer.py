"""
Silver Layer Consumer

Consumes transformation tasks from RabbitMQ and transforms Bronze data to Silver layer.

Usage:
    python -m src.orchestration.silver_consumer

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
from src.transformation.transform_silver import (
    CustomersTransformer,
    SellersTransformer,
    ProductsTransformer,
    OrdersTransformer,
    OrderItemsTransformer,
    PaymentsTransformer,
    ReviewsTransformer,
)
from src.common.logger import PipelineLogger


class SilverConsumer(RabbitMQConsumer):
    """Consumer for Silver layer transformation tasks."""

    def __init__(self):
        """Initialize Silver consumer."""
        super().__init__(queue_name="silver.transformation.tasks")

        self.publisher = RabbitMQPublisher()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name="silver_consumer"
        )

        # Map dataset names to transformers
        self.transformers = {
            'customers': CustomersTransformer(),
            'sellers': SellersTransformer(),
            'products': ProductsTransformer(),
            'orders': OrdersTransformer(),
            'order_items': OrderItemsTransformer(),
            'order_payments': PaymentsTransformer(),
            'payments': PaymentsTransformer(),  # Alias
            'order_reviews': ReviewsTransformer(),
            'reviews': ReviewsTransformer(),  # Alias
        }

        self.logger.info("silver_consumer_initialized")

    def process_message(self, message: Dict) -> bool:
        """
        Process Silver transformation message.

        Message format:
        {
            "message_id": "uuid",
            "timestamp": "ISO datetime",
            "layer": "silver",
            "dataset": "customers",
            "transformer": "customers",
            "action": "transform"
        }

        Args:
            message: Message payload

        Returns:
            bool: True if processed successfully
        """
        dataset = message.get('dataset') or message.get('transformer')

        if not dataset:
            self.logger.error("missing_dataset_in_message", message=message)
            return False

        # Get transformer
        transformer = self.transformers.get(dataset)
        if not transformer:
            self.logger.error(
                "unknown_transformer",
                dataset=dataset,
                available=list(self.transformers.keys())
            )
            return False

        self.logger.info(
            "processing_silver_transformation",
            dataset=dataset,
            message_id=message.get('message_id')
        )

        try:
            # Execute transformation
            start_time = datetime.now()
            result = transformer.transform()
            execution_time = (datetime.now() - start_time).total_seconds()

            if result.get('success'):
                # Publish completion event
                self.publish_completion_event(
                    original_message=message,
                    dataset=dataset,
                    records_processed=result.get('records_written', 0),
                    execution_time=execution_time
                )

                self.logger.info(
                    "silver_transformation_completed",
                    dataset=dataset,
                    records=result.get('records_written', 0),
                    execution_time=execution_time
                )
                return True

            else:
                # Transformation failed
                self.logger.error(
                    "silver_transformation_failed",
                    dataset=dataset,
                    error=result.get('error')
                )
                return False

        except Exception as e:
            self.logger.error(
                "silver_consumer_error",
                dataset=dataset,
                error=str(e),
                exc_info=True
            )
            return False

    def publish_completion_event(
        self,
        original_message: Dict,
        dataset: str,
        records_processed: int,
        execution_time: float
    ):
        """
        Publish Silver completion event to trigger Gold layer.

        Args:
            original_message: Original transformation message
            dataset: Dataset name
            records_processed: Number of records transformed
            execution_time: Execution time in seconds
        """
        # Map dataset to dimension/fact table
        dataset_to_gold_table = {
            'customers': 'dim_customer',
            'sellers': 'dim_seller',
            'products': 'dim_product',
            'orders': 'fact_sales',  # Orders contribute to fact
            'order_items': 'fact_sales',  # Order items contribute to fact
            'order_payments': 'dim_payment_type',
            'payments': 'dim_payment_type',
            'order_reviews': 'fact_sales',  # Reviews contribute to fact
            'reviews': 'fact_sales',
        }

        gold_table = dataset_to_gold_table.get(dataset, 'unknown')

        completion_message = {
            "message_id": str(uuid.uuid4()),
            "timestamp": datetime.now().isoformat(),
            "layer": "silver",
            "dataset": dataset,
            "status": "completed",
            "metadata": {
                "records_processed": records_processed,
                "execution_time": execution_time,
                "original_message_id": original_message.get('message_id')
            },
            "next_action": {
                "layer": "gold",
                "table": gold_table
            }
        }

        try:
            self.publisher.publish(
                exchange="silver.exchange",
                routing_key=f"silver.{dataset}.completed",
                message=completion_message
            )

            self.logger.info(
                "silver_completion_event_published",
                dataset=dataset,
                message_id=completion_message['message_id']
            )

        except Exception as e:
            self.logger.error(
                "failed_to_publish_completion_event",
                dataset=dataset,
                error=str(e)
            )
            # Don't fail the message processing because of this


def main():
    """Main entry point for Silver consumer."""
    print("🥈 Starting Silver Layer Consumer...")
    print("  Queue: silver.transformation.tasks")
    print("  Press CTRL+C to stop\n")

    try:
        consumer = SilverConsumer()
        consumer.start()  # Blocking call

    except KeyboardInterrupt:
        print("\n✓ Silver consumer stopped by user")
        sys.exit(0)

    except Exception as e:
        print(f"\n❌ Silver consumer error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
