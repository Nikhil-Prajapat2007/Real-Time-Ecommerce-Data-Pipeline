"""
Active local configuration for the Real-Time E-Commerce Data Streaming and Analytics Platform.

Defaults are safe for local development without Docker.
See `config/config.example.py` for documentation of each setting.
"""

import os

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

# -------------------------------------------------------------------
# Apache Kafka Configuration (Local Installation - No Docker)
# -------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce_transactions")
KAFKA_NUM_PARTITIONS = 1
KAFKA_REPLICATION_FACTOR = 1

# -------------------------------------------------------------------
# Transaction Generator Configuration
# -------------------------------------------------------------------
PRODUCER_DELAY_SECONDS = float(os.getenv("PRODUCER_DELAY_SECONDS", "1.0"))
INVALID_TRANSACTION_PROBABILITY = 0.15
DUPLICATE_TRANSACTION_PROBABILITY = 0.10

PRODUCT_CATALOG = {
    "Electronics": (25.00, 800.00),
    "Clothing": (15.00, 150.00),
    "Home & Kitchen": (20.00, 300.00),
    "Books": (8.00, 60.00),
    "Beauty": (10.00, 120.00),
    "Sports": (18.00, 250.00),
}

CITIES = [
    "Mumbai",
    "Delhi",
    "Bengaluru",
    "Hyderabad",
    "Chennai",
    "Pune",
    "Kolkata",
    "Ahmedabad",
]

PAYMENT_METHODS = [
    "Credit Card",
    "Debit Card",
    "UPI",
    "PayPal",
    "Net Banking",
]

# -------------------------------------------------------------------
# Spark Structured Streaming Configuration (Part 2)
# -------------------------------------------------------------------
SPARK_APP_NAME = "RealTimeEcommerceStreaming"
SPARK_KAFKA_PACKAGE = os.getenv(
    "SPARK_KAFKA_PACKAGE",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
)
SPARK_CHECKPOINT_DIR = os.path.join("checkpoints", "ecommerce_stream")
SPARK_WATERMARK_DELAY = "10 minutes"
SPARK_TRIGGER_INTERVAL = "10 seconds"

# -------------------------------------------------------------------
# Logging Configuration
# -------------------------------------------------------------------
LOG_DIR = "logs"
PRODUCER_LOG_FILE = os.path.join(LOG_DIR, "kafka_producer.log")
CONSUMER_LOG_FILE = os.path.join(LOG_DIR, "spark_consumer.log")

# -------------------------------------------------------------------
# PostgreSQL Configuration (Local Installation - No Docker)
# -------------------------------------------------------------------
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "ecommerce_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "your_password_here")
