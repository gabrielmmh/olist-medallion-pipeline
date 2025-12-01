"""Bronze Layer Consumer - Processes CSV files into Bronze layer via RabbitMQ."""

import sys
import uuid
from datetime import datetime
from pathlib import Path
from typing import Dict

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.common.rabbitmq import RabbitMQConsumer, RabbitMQPublisher
from src.ingestion.ingest_olist import BronzeIngestion
from src.common.logger import PipelineLogger


class BronzeConsumer(RabbitMQConsumer):
    """Consumer for Bronze layer ingestion tasks."""

    def __init__(self):
        super().__init__(queue_name="bronze.ingestion.tasks")

        self.ingestion = BronzeIngestion()
        self.publisher = RabbitMQPublisher()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name="bronze_consumer"
        )

        self.logger.info("bronze_consumer_initialized")

    def process_message(self, message: Dict) -> bool:
        dataset = message.get('dataset')
        csv_file = message.get('csv_file')

        if not dataset:
            self.logger.error("missing_dataset_in_message", message=message)
            return False

        self.logger.info(
            "processing_bronze_ingestion",
            dataset=dataset,
            csv_file=csv_file,
            message_id=message.get('message_id')
        )

        try:
            if not csv_file:
                csv_file_mapping = {
                    'customers': 'olist_customers_dataset.csv',
                    'sellers': 'olist_sellers_dataset.csv',
                    'products': 'olist_products_dataset.csv',
                    'orders': 'olist_orders_dataset.csv',
                    'order_items': 'olist_order_items_dataset.csv',
                    'order_payments': 'olist_order_payments_dataset.csv',
                    'order_reviews': 'olist_order_reviews_dataset.csv',
                }
                csv_file = csv_file_mapping.get(dataset)

            if not csv_file:
                self.logger.error("unknown_dataset", dataset=dataset)
                return False

            start_time = datetime.now()
            result = self.ingestion.ingest_dataset(csv_file, validate=True)
            execution_time = (datetime.now() - start_time).total_seconds()

            if result.success:
                self.publish_completion_event(
                    original_message=message,
                    dataset=dataset,
                    csv_file=csv_file,
                    records_processed=result.records_inserted,
                    execution_time=execution_time
                )

                self.logger.info(
                    "bronze_ingestion_completed",
                    dataset=dataset,
                    records=result.records_inserted,
                    execution_time=execution_time
                )
                return True

            else:
                self.logger.error(
                    "bronze_ingestion_failed",
                    dataset=dataset,
                    error=result.error_message
                )
                return False

        except Exception as e:
            self.logger.error(
                "bronze_consumer_error",
                dataset=dataset,
                error=str(e),
                exc_info=True
            )
            return False

    def publish_completion_event(
        self,
        original_message: Dict,
        dataset: str,
        csv_file: str,
        records_processed: int,
        execution_time: float
    ):
        completion_message = {
            "message_id": str(uuid.uuid4()),
            "timestamp": datetime.now().isoformat(),
            "layer": "bronze",
            "dataset": dataset,
            "csv_file": csv_file,
            "status": "completed",
            "metadata": {
                "records_processed": records_processed,
                "execution_time": execution_time,
                "original_message_id": original_message.get('message_id')
            },
            "next_action": {
                "layer": "silver",
                "transformer": dataset
            }
        }

        try:
            self.publisher.publish(
                exchange="bronze.exchange",
                routing_key="bronze.completed",
                message=completion_message
            )

            self.logger.info(
                "bronze_completion_event_published",
                dataset=dataset,
                message_id=completion_message['message_id']
            )

        except Exception as e:
            self.logger.error(
                "failed_to_publish_completion_event",
                dataset=dataset,
                error=str(e)
            )


def main():
    print("🔵 Starting Bronze Layer Consumer...")
    print("  Queue: bronze.ingestion.tasks")
    print("  Press CTRL+C to stop\n")

    try:
        consumer = BronzeConsumer()
        consumer.start()  # Blocking call

    except KeyboardInterrupt:
        print("\n✓ Bronze consumer stopped by user")
        sys.exit(0)

    except Exception as e:
        print(f"\n❌ Bronze consumer error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
