"""
RabbitMQ Connection and Messaging Module

Provides connection management, publishing, and consuming capabilities
for the Olist pipeline using RabbitMQ message broker.
"""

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
        """Initialize connection parameters from environment."""
        if hasattr(self, '_initialized'):
            return

        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name="rabbitmq_connection"
        )

        # Connection parameters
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
        """
        Establish connection to RabbitMQ with retry logic.

        Returns:
            pika.BlockingConnection: Active RabbitMQ connection

        Raises:
            AMQPConnectionError: If connection fails after retries
        """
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
        """
        Get a channel from the connection.

        Returns:
            BlockingChannel: RabbitMQ channel

        Raises:
            AMQPConnectionError: If connection is not established
        """
        if not self._connection or not self._connection.is_open:
            self.connect()

        if not self._channel or not self._channel.is_open:
            self._channel = self._connection.channel()
            # Set QoS (prefetch count)
            prefetch = int(os.getenv('RABBITMQ_PREFETCH_COUNT', '1'))
            self._channel.basic_qos(prefetch_count=prefetch)

        return self._channel

    def close(self):
        """Close RabbitMQ connection gracefully."""
        if self._channel and self._channel.is_open:
            self._channel.close()
            self._channel = None

        if self._connection and self._connection.is_open:
            self._connection.close()
            self._connection = None

        self.logger.info("rabbitmq_connection_closed")

    @staticmethod
    def load_queue_config(config_path: str = "config/queues.yaml") -> Dict:
        """
        Load queue configuration from YAML file.

        Args:
            config_path: Path to queues.yaml configuration file

        Returns:
            Dict containing queue configuration
        """
        try:
            with open(config_path, 'r') as f:
                return yaml.safe_load(f)
        except FileNotFoundError:
            return {}


class RabbitMQPublisher:
    """Publisher for sending messages to RabbitMQ."""

    def __init__(self):
        """Initialize publisher."""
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
        """
        Declare an exchange.

        Args:
            exchange_name: Name of the exchange
            exchange_type: Type (direct, topic, fanout, headers)
            durable: Whether exchange survives broker restart
        """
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
        """
        Declare a queue.

        Args:
            queue_name: Name of the queue
            durable: Whether queue survives broker restart
            arguments: Optional queue arguments (DLQ, TTL, etc.)
        """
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
        """
        Bind queue to exchange with routing key.

        Args:
            queue_name: Queue to bind
            exchange_name: Exchange to bind to
            routing_key: Routing key for binding
        """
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
        """
        Publish message to RabbitMQ.

        Args:
            exchange: Exchange name
            routing_key: Routing key
            message: Message payload (dict)
            delivery_mode: 1=non-persistent, 2=persistent

        Returns:
            bool: True if published successfully

        Example:
            >>> publisher = RabbitMQPublisher()
            >>> publisher.publish(
            ...     exchange='bronze.exchange',
            ...     routing_key='customers',
            ...     message={'dataset': 'customers', 'action': 'ingest'}
            ... )
        """
        try:
            channel = self.connection.get_channel()

            # Serialize message to JSON
            body = json.dumps(message, default=str)

            # Publish with properties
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
        """Close publisher connection."""
        self.connection.close()


class RabbitMQConsumer:
    """Base consumer class for receiving messages from RabbitMQ."""

    def __init__(
        self,
        queue_name: str,
        callback: Optional[Callable] = None
    ):
        """
        Initialize consumer.

        Args:
            queue_name: Queue to consume from
            callback: Optional callback function for processing messages
        """
        self.queue_name = queue_name
        self.callback = callback or self.process_message
        self.connection = RabbitMQConnection()
        self.publisher = RabbitMQPublisher()  # For publishing completion events
        self.logger = PipelineLogger(
            pipeline_name="olist_pipeline",
            task_name=f"rabbitmq_consumer_{queue_name}"
        )
        self._should_stop = False

    def process_message(self, message: Dict[str, Any]) -> bool:
        """
        Process message (override in subclass).

        Args:
            message: Parsed message payload

        Returns:
            bool: True if processed successfully, False to reject/requeue
        """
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
        """
        Callback when message is received.

        Args:
            channel: Channel object
            method: Delivery method
            properties: Message properties
            body: Message body
        """
        try:
            # Parse JSON message
            message = json.loads(body.decode('utf-8'))

            self.logger.info(
                "message_received",
                queue=self.queue_name,
                message_id=message.get('message_id', 'unknown'),
                routing_key=method.routing_key
            )

            # Process message
            success = self.callback(message)

            if success:
                # Acknowledge message
                channel.basic_ack(delivery_tag=method.delivery_tag)
                self.logger.info(
                    "message_acknowledged",
                    queue=self.queue_name,
                    message_id=message.get('message_id', 'unknown')
                )
            else:
                # Reject and requeue (will go to DLQ if configured)
                channel.basic_nack(
                    delivery_tag=method.delivery_tag,
                    requeue=False  # Send to DLQ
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
                body=body[:200]  # Log first 200 chars
            )
            # Reject malformed message
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        except Exception as e:
            self.logger.error(
                "message_processing_failed",
                error=str(e),
                queue=self.queue_name,
                exc_info=True
            )
            # Reject and send to DLQ
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    def start(self):
        """
        Start consuming messages (blocking).

        This will run indefinitely until interrupted.
        """
        self.logger.info(
            "consumer_starting",
            queue=self.queue_name
        )

        try:
            channel = self.connection.get_channel()

            # Start consuming
            channel.basic_consume(
                queue=self.queue_name,
                on_message_callback=self.on_message,
                auto_ack=False
            )

            self.logger.info(
                "consumer_waiting_for_messages",
                queue=self.queue_name
            )

            # Start consuming (blocking)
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
        """Stop consuming messages."""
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
    """
    Wait for N completion messages from a queue with timeout.

    This function creates a dedicated connection to consume completion events
    without interfering with other consumers. Used by Prefect tasks to wait
    for RabbitMQ workers to finish processing.

    Args:
        queue: Queue name to consume from (e.g., 'bronze.completed.events')
        expected: Number of messages to wait for
        timeout: Maximum time to wait in seconds (default: 300)
        host: RabbitMQ host (default: from environment)
        port: RabbitMQ port (default: from environment)
        user: RabbitMQ user (default: from environment)
        password: RabbitMQ password (default: from environment)
        vhost: RabbitMQ vhost (default: from environment)

    Returns:
        Dict with 'success' (bool), 'received' (int), 'messages' (list)

    Raises:
        TimeoutError: If timeout is reached before receiving all messages

    Example:
        >>> result = wait_for_completion(
        ...     queue='bronze.completed.events',
        ...     expected=7,
        ...     timeout=300
        ... )
        >>> if result['success']:
        ...     print(f"Received {result['received']} completion messages")
    """
    logger = PipelineLogger(
        pipeline_name="olist_pipeline",
        task_name="wait_for_completion"
    )

    # Connection parameters from environment or args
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
        # Create dedicated connection for waiting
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

        # Callback to collect messages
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

                # Stop consuming if we have all expected messages
                if len(received_messages) >= expected:
                    ch.stop_consuming()

            except json.JSONDecodeError as e:
                logger.error("completion_message_parse_error", error=str(e))
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        # Start consuming with timeout check
        channel.basic_consume(
            queue=queue,
            on_message_callback=on_message,
            auto_ack=False
        )

        # Process messages with timeout
        while len(received_messages) < expected:
            elapsed = time.time() - start_time
            if elapsed >= timeout:
                channel.stop_consuming()
                break

            # Process events with timeout
            connection.process_data_events(time_limit=1)

        # Close connection
        connection.close()

        # Check result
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
    """
    Initialize all queues, exchanges, and bindings from configuration.

    Args:
        config_path: Path to queues.yaml configuration file

    Example:
        >>> initialize_queues()
    """
    logger = PipelineLogger(
        pipeline_name="olist_pipeline",
        task_name="rabbitmq_init"
    )

    logger.info("initializing_rabbitmq_infrastructure")

    try:
        # Load configuration
        config = RabbitMQConnection.load_queue_config(config_path)
        publisher = RabbitMQPublisher()
        channel = publisher.connection.get_channel()

        # Declare exchanges
        for exchange_name, exchange_config in config.get('exchanges', {}).items():
            logger.info(f"declaring_exchange: {exchange_config['name']}")
            channel.exchange_declare(
                exchange=exchange_config['name'],
                exchange_type=exchange_config['type'],
                durable=exchange_config.get('durable', True),
                auto_delete=exchange_config.get('auto_delete', False)
            )

        # Declare queues
        for queue_name, queue_config in config.get('queues', {}).items():
            logger.info(f"declaring_queue: {queue_config['name']}")
            channel.queue_declare(
                queue=queue_config['name'],
                durable=queue_config.get('durable', True),
                auto_delete=queue_config.get('auto_delete', False),
                exclusive=queue_config.get('exclusive', False),
                arguments=queue_config.get('arguments', {})
            )

        # Create bindings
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
