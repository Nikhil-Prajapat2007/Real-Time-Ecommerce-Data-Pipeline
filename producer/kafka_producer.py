"""
Apache Kafka Producer for Real-Time E-Commerce Transactions.

Connects to a local Kafka broker, ensures the target topic exists, and
continuously publishes JSON-formatted transactions from `transaction_generator.py`.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time

# Allow running directly as `python producer/kafka_producer.py`
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
import kafka.errors as kafka_errors
from kafka.errors import KafkaError, TopicAlreadyExistsError

NoBrokersAvailable = getattr(
    kafka_errors, "NoBrokersAvailable", kafka_errors.KafkaConnectionError
)

from config.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_NUM_PARTITIONS,
    KAFKA_REPLICATION_FACTOR,
    KAFKA_TOPIC,
    LOG_DIR,
    PRODUCER_DELAY_SECONDS,
    PRODUCER_LOG_FILE,
)
from producer.transaction_generator import TransactionGenerator


def setup_logging() -> logging.Logger:
    """Configure logging to both console and `logs/kafka_producer.log`."""
    log_dir = LOG_DIR if os.path.isabs(LOG_DIR) else os.path.join(PROJECT_ROOT, LOG_DIR)
    log_file = (
        PRODUCER_LOG_FILE
        if os.path.isabs(PRODUCER_LOG_FILE)
        else os.path.join(PROJECT_ROOT, PRODUCER_LOG_FILE)
    )
    os.makedirs(log_dir, exist_ok=True)

    logger = logging.getLogger("kafka_producer")
    logger.setLevel(logging.INFO)

    if not logger.handlers:
        formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")

        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)

        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    return logger


def ensure_topic_exists(logger: logging.Logger) -> None:
    """Create the Kafka topic if it does not already exist."""
    admin_client = None
    try:
        admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
        topic = NewTopic(
            name=KAFKA_TOPIC,
            num_partitions=KAFKA_NUM_PARTITIONS,
            replication_factor=KAFKA_REPLICATION_FACTOR,
        )
        admin_client.create_topics(new_topics=[topic], validate_only=False)
        logger.info("Created Kafka topic '%s'.", KAFKA_TOPIC)
    except TopicAlreadyExistsError:
        logger.info("Using existing Kafka topic '%s'.", KAFKA_TOPIC)
    except NoBrokersAvailable:
        logger.error(
            "Could not reach Kafka broker at '%s'. Ensure Apache Kafka is running locally.",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        raise
    except KafkaError as exc:
        logger.warning(
            "Could not verify/create topic '%s' via AdminClient (%s). "
            "Kafka auto-topic creation will be used if enabled.",
            KAFKA_TOPIC,
            exc,
        )
    finally:
        if admin_client is not None:
            admin_client.close()


def create_kafka_producer(logger: logging.Logger) -> KafkaProducer:
    """Initialize and return a connected KafkaProducer instance."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            acks="all",
            retries=3,
        )
        logger.info(
            "Connected to Kafka broker at '%s'.", KAFKA_BOOTSTRAP_SERVERS
        )
        return producer
    except NoBrokersAvailable:
        logger.error(
            "Kafka broker unavailable at '%s'. Start Kafka before running the producer.",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        raise
    except KafkaError as exc:
        logger.error("Failed to create Kafka producer: %s", exc)
        raise


def run_producer(
    delay_seconds: float = PRODUCER_DELAY_SECONDS,
    max_messages: int | None = None,
) -> None:
    """Continuously generate and send e-commerce transactions to Kafka."""
    logger = setup_logging()

    try:
        ensure_topic_exists(logger)
        producer = create_kafka_producer(logger)
    except KafkaError:
        return

    generator = TransactionGenerator()
    sent_count = 0

    logger.info(
        "Streaming transactions to topic '%s' every %.2fs (Press Ctrl+C to stop)...",
        KAFKA_TOPIC,
        delay_seconds,
    )

    try:
        while max_messages is None or sent_count < max_messages:
            transaction, status = generator.generate_with_status()

            try:
                future = producer.send(KAFKA_TOPIC, value=transaction)
                metadata = future.get(timeout=10)
                sent_count += 1

                logger.info(
                    "[%d] [%s] topic=%s partition=%d offset=%d | %s",
                    sent_count,
                    status.upper(),
                    metadata.topic,
                    metadata.partition,
                    metadata.offset,
                    json.dumps(transaction),
                )
            except KafkaError as exc:
                logger.error("Failed to send transaction: %s", exc)

            if max_messages is not None and sent_count >= max_messages:
                break

            time.sleep(delay_seconds)

    except KeyboardInterrupt:
        logger.info("Producer stopped by user.")
    finally:
        logger.info("Flushing and closing Kafka producer (total sent: %d)...", sent_count)
        producer.flush()
        producer.close()


def parse_args() -> argparse.Namespace:
    """Parse optional command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Stream simulated e-commerce transactions to Apache Kafka."
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=PRODUCER_DELAY_SECONDS,
        help="Delay in seconds between sent transactions.",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=None,
        help="Optional number of transactions to send before stopping.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_producer(delay_seconds=args.delay, max_messages=args.count)
