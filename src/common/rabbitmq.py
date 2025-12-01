"""RabbitMQ connection and messaging for the Olist pipeline."""

import json
import os
import threading
import time
from datetime import datetime
from typing import Any, Callable, Dict, Optional

import pika
import yaml
from pika.adapters.blocking_connection import BlockingChannel
from pika.exceptions import AMQPConnectionError, ChannelClosedByBroker
from tenacity import retry, stop_after_attempt, wait_exponential

from src.common.logger import PipelineLogger


class RabbitMQConnection:
    """Singleton RabbitMQ connection manager."""

    _instance = None
    _lock = threading.Lock()
    _connection = None
    _channel = None

    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        if hasattr(self, '_initialized'):
            return

        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name="rabbitmq_connection"
        )

        self.host = os.getenv('RABBITMQ_HOST', 'rabbitmq')
        self.port = int(os.getenv('RABBITMQ_PORT', '5672'))
        self.user = os.getenv('RABBITMQ_USER', 'olist')
        self.password = os.getenv('RABBITMQ_PASSWORD', 'olist123')
        self.vhost = os.getenv('RABBITMQ_VHOST', 'olist_pipeline')
        self.connection_timeout = int(os.getenv('RABBITMQ_CONNECTION_TIMEOUT', '30'))
        self.heartbeat = int(os.getenv('RABBITMQ_HEARTBEAT', '60'))

        self._initialized = True

    @retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        reraise=True
    )
    def connect(self) -> pika.BlockingConnection:
        """Establish connection to RabbitMQ with retry logic."""
        if self._connection and self._connection.is_open:
            return self._connection

        self.logger.info(
            "connecting_to_rabbitmq",
            host=self.host,
            port=self.port,
            vhost=self.vhost
        )

        try:
            credentials = pika.PlainCredentials(self.user, self.password)
            parameters = pika.ConnectionParameters(
                host=self.host,
                port=self.port,
                virtual_host=self.vhost,
                credentials=credentials,
                connection_attempts=3,
                retry_delay=2,
                socket_timeout=self.connection_timeout,
                heartbeat=self.heartbeat,
                blocked_connection_timeout=300
            )

            self._connection = pika.BlockingConnection(parameters)
            self.logger.info(
                "rabbitmq_connection_established",
                host=self.host,
                vhost=self.vhost
            )
            return self._connection

        except AMQPConnectionError as e:
            self.logger.error(
                "rabbitmq_connection_failed",
                error=str(e),
                host=self.host
            )
            raise

    def get_channel(self) -> BlockingChannel:
        """Get a channel from the connection."""
        if not self._connection or not self._connection.is_open:
            self.connect()

        if not self._channel or not self._channel.is_open:
            self._channel = self._connection.channel()
            prefetch = int(os.getenv('RABBITMQ_PREFETCH_COUNT', '1'))
            self._channel.basic_qos(prefetch_count=prefetch)

        return self._channel

    def close(self):
        if self._channel and self._channel.is_open:
            self._channel.close()
            self._channel = None

        if self._connection and self._connection.is_open:
            self._connection.close()
            self._connection = None

        self.logger.info("rabbitmq_connection_closed")

    @staticmethod
    def load_queue_config(config_path: str = "config/queues.yaml") -> Dict:
        """Load queue configuration from YAML file."""
        try:
            with open(config_path, 'r') as f:
                return yaml.safe_load(f)
        except FileNotFoundError:
            return {}


class RabbitMQPublisher:
    """Publisher for sending messages to RabbitMQ."""

    def __init__(self):
        self.connection = RabbitMQConnection()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name="rabbitmq_publisher"
        )

    def declare_exchange(
        self,
        exchange_name: str,
        exchange_type: str = 'direct',
        durable: bool = True
    ):
        channel = self.connection.get_channel()
        channel.exchange_declare(
            exchange=exchange_name,
            exchange_type=exchange_type,
            durable=durable
        )

    def declare_queue(
        self,
        queue_name: str,
        durable: bool = True,
        arguments: Optional[Dict] = None
    ):
        channel = self.connection.get_channel()
        channel.queue_declare(
            queue=queue_name,
            durable=durable,
            arguments=arguments or {}
        )

    def bind_queue(
        self,
        queue_name: str,
        exchange_name: str,
        routing_key: str
    ):
        channel = self.connection.get_channel()
        channel.queue_bind(
            queue=queue_name,
            exchange=exchange_name,
            routing_key=routing_key
        )

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=5)
    )
    def publish(
        self,
        exchange: str,
        routing_key: str,
        message: Dict[str, Any],
        delivery_mode: int = 2  # 2 = persistent
    ) -> bool:
        """Publish message to RabbitMQ."""
        try:
            channel = self.connection.get_channel()
            body = json.dumps(message, default=str)

            channel.basic_publish(
                exchange=exchange,
                routing_key=routing_key,
                body=body,
                properties=pika.BasicProperties(
                    delivery_mode=delivery_mode,
                    content_type='application/json',
                    content_encoding='utf-8',
                    timestamp=int(time.time())
                )
            )

            self.logger.info(
                "message_published",
                exchange=exchange,
                routing_key=routing_key,
                message_id=message.get('message_id', 'unknown')
            )
            return True

        except Exception as e:
            self.logger.error(
                "message_publish_failed",
                exchange=exchange,
                routing_key=routing_key,
                error=str(e)
            )
            raise

    def close(self):
        self.connection.close()


class RabbitMQConsumer:
    """Base consumer class for receiving messages from RabbitMQ."""

    def __init__(
        self,
        queue_name: str,
        callback: Optional[Callable] = None
    ):
        self.queue_name = queue_name
        self.callback = callback or self.process_message
        self.connection = RabbitMQConnection()
        self.publisher = RabbitMQPublisher()
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name=f"rabbitmq_consumer_{queue_name}"
        )
        self._should_stop = False

    def process_message(self, message: Dict[str, Any]) -> bool:
        """Override in subclass to process messages."""
        self.logger.warning(
            "process_message_not_implemented",
            queue=self.queue_name
        )
        return True

    def on_message(
        self,
        channel: BlockingChannel,
        method: pika.spec.Basic.Deliver,
        properties: pika.spec.BasicProperties,
        body: bytes
    ):
        """Callback when message is received."""
        try:
            message = json.loads(body.decode('utf-8'))

            self.logger.info(
                "message_received",
                queue=self.queue_name,
                message_id=message.get('message_id', 'unknown'),
                routing_key=method.routing_key
            )

            success = self.callback(message)

            if success:
                channel.basic_ack(delivery_tag=method.delivery_tag)
                self.logger.info(
                    "message_acknowledged",
                    queue=self.queue_name,
                    message_id=message.get('message_id', 'unknown')
                )
            else:
                channel.basic_nack(
                    delivery_tag=method.delivery_tag,
                    requeue=False
                )
                self.logger.warning(
                    "message_rejected",
                    queue=self.queue_name,
                    message_id=message.get('message_id', 'unknown')
                )

        except json.JSONDecodeError as e:
            self.logger.error(
                "message_parse_failed",
                error=str(e),
                body=body[:200]
            )
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        except Exception as e:
            self.logger.error(
                "message_processing_failed",
                error=str(e),
                queue=self.queue_name,
                exc_info=True
            )
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    def start(self):
        """Start consuming messages (blocking, runs until interrupted)."""
        self.logger.info(
            "consumer_starting",
            queue=self.queue_name
        )

        try:
            channel = self.connection.get_channel()

            channel.basic_consume(
                queue=self.queue_name,
                on_message_callback=self.on_message,
                auto_ack=False
            )

            self.logger.info(
                "consumer_waiting_for_messages",
                queue=self.queue_name
            )

            channel.start_consuming()

        except KeyboardInterrupt:
            self.logger.info("consumer_interrupted")
            self.stop()

        except Exception as e:
            self.logger.error(
                "consumer_error",
                error=str(e),
                exc_info=True
            )
            raise

    def stop(self):
        self.logger.info("consumer_stopping", queue=self.queue_name)
        self._should_stop = True
        self.connection.close()


def wait_for_completion(
    queue: str,
    expected: int,
    timeout: int = 300,
    host: str = None,
    port: int = None,
    user: str = None,
    password: str = None,
    vhost: str = None
) -> Dict[str, Any]:
    """Wait for N completion messages from a queue with timeout."""
    logger = PipelineLogger(
        pipeline_name="olist_pipeline",
        task_name="wait_for_completion"
    )

    _host = host or os.getenv('RABBITMQ_HOST', 'rabbitmq')
    _port = port or int(os.getenv('RABBITMQ_PORT', '5672'))
    _user = user or os.getenv('RABBITMQ_USER', 'olist')
    _password = password or os.getenv('RABBITMQ_PASSWORD', 'olist123')
    _vhost = vhost or os.getenv('RABBITMQ_VHOST', 'olist_pipeline')

    received_messages = []
    start_time = time.time()

    logger.info(
        "waiting_for_completion",
        queue=queue,
        expected=expected,
        timeout=timeout
    )

    try:
        credentials = pika.PlainCredentials(_user, _password)
        parameters = pika.ConnectionParameters(
            host=_host,
            port=_port,
            virtual_host=_vhost,
            credentials=credentials,
            heartbeat=60,
            blocked_connection_timeout=timeout
        )
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()

        def on_message(ch, method, properties, body):
            nonlocal received_messages
            try:
                message = json.loads(body.decode('utf-8'))
                received_messages.append(message)
                ch.basic_ack(delivery_tag=method.delivery_tag)

                logger.info(
                    "completion_message_received",
                    queue=queue,
                    received=len(received_messages),
                    expected=expected,
                    dataset=message.get('dataset', 'unknown')
                )

                if len(received_messages) >= expected:
                    ch.stop_consuming()

            except json.JSONDecodeError as e:
                logger.error("completion_message_parse_error", error=str(e))
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        channel.basic_consume(
            queue=queue,
            on_message_callback=on_message,
            auto_ack=False
        )

        while len(received_messages) < expected:
            elapsed = time.time() - start_time
            if elapsed >= timeout:
                channel.stop_consuming()
                break

            connection.process_data_events(time_limit=1)

        connection.close()

        success = len(received_messages) >= expected
        elapsed = time.time() - start_time

        if success:
            logger.info(
                "completion_wait_success",
                queue=queue,
                received=len(received_messages),
                elapsed=f"{elapsed:.2f}s"
            )
        else:
            logger.warning(
                "completion_wait_timeout",
                queue=queue,
                received=len(received_messages),
                expected=expected,
                elapsed=f"{elapsed:.2f}s"
            )

        return {
            'success': success,
            'received': len(received_messages),
            'expected': expected,
            'messages': received_messages,
            'elapsed_seconds': elapsed
        }

    except Exception as e:
        logger.error(
            "completion_wait_error",
            queue=queue,
            error=str(e),
            exc_info=True
        )
        raise


def initialize_queues(config_path: str = "config/queues.yaml"):
    """Initialize all queues, exchanges, and bindings from configuration."""
    logger = PipelineLogger(
        pipeline_name="olist_pipeline",
        task_name="rabbitmq_init"
    )

    logger.info("initializing_rabbitmq_infrastructure")

    try:
        config = RabbitMQConnection.load_queue_config(config_path)
        publisher = RabbitMQPublisher()
        channel = publisher.connection.get_channel()

        for exchange_name, exchange_config in config.get('exchanges', {}).items():
            logger.info(f"declaring_exchange: {exchange_config['name']}")
            channel.exchange_declare(
                exchange=exchange_config['name'],
                exchange_type=exchange_config['type'],
                durable=exchange_config.get('durable', True),
                auto_delete=exchange_config.get('auto_delete', False)
            )

        for queue_name, queue_config in config.get('queues', {}).items():
            logger.info(f"declaring_queue: {queue_config['name']}")
            channel.queue_declare(
                queue=queue_config['name'],
                durable=queue_config.get('durable', True),
                auto_delete=queue_config.get('auto_delete', False),
                exclusive=queue_config.get('exclusive', False),
                arguments=queue_config.get('arguments', {})
            )

        for binding in config.get('bindings', []):
            queue = binding['queue']
            exchange = binding['exchange']
            routing_keys = binding.get('routing_keys', [])

            for routing_key in routing_keys:
                logger.info(
                    f"binding_queue: {queue} -> {exchange} ({routing_key})"
                )
                channel.queue_bind(
                    queue=queue,
                    exchange=exchange,
                    routing_key=routing_key
                )

        logger.info("rabbitmq_infrastructure_initialized")
        publisher.close()

    except Exception as e:
        logger.error(
            "rabbitmq_initialization_failed",
            error=str(e),
            exc_info=True
        )
        raise
