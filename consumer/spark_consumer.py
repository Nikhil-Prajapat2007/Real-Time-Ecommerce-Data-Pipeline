"""
PySpark Structured Streaming Consumer for E-Commerce Transactions.

Reads JSON transactions from Apache Kafka, cleans and validates the records,
removes duplicates, loads valid and rejected records into PostgreSQL, updates
`sales_summary`, and records micro-batch execution metrics in `pipeline_logs`.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import logging
import os
import sys

# Allow running directly as `python consumer/spark_consumer.py`
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

# Ensure Spark workers use the active Python interpreter (avoids Windows Store alias issues)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# On Windows, configure HADOOP_HOME automatically if C:\hadoop\bin\winutils.exe exists
if os.name == "nt" and not os.environ.get("HADOOP_HOME") and os.path.exists(r"C:\hadoop\bin\winutils.exe"):
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

import psycopg2
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryException
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from config.config import (
    CONSUMER_LOG_FILE,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    LOG_DIR,
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
    SPARK_APP_NAME,
    SPARK_CHECKPOINT_DIR,
    SPARK_KAFKA_PACKAGE,
    SPARK_TRIGGER_INTERVAL,
)
from processing.data_cleaning import clean_transactions
from processing.data_validation import split_valid_and_invalid
from processing.duplicate_detection import deduplicate_batch

# Schema matching the JSON payload produced by `producer/transaction_generator.py`
TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("product_category", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("amount", DoubleType(), True),
        StructField("city", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("transaction_timestamp", StringType(), True),
    ]
)


def setup_logging() -> logging.Logger:
    """Configure logging to both console and `logs/spark_consumer.log`."""
    log_dir = LOG_DIR if os.path.isabs(LOG_DIR) else os.path.join(PROJECT_ROOT, LOG_DIR)
    log_file = (
        CONSUMER_LOG_FILE
        if os.path.isabs(CONSUMER_LOG_FILE)
        else os.path.join(PROJECT_ROOT, CONSUMER_LOG_FILE)
    )
    os.makedirs(log_dir, exist_ok=True)

    logger = logging.getLogger("spark_consumer")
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


def create_spark_session() -> SparkSession:
    """Create and configure a local SparkSession with Kafka support."""
    spark = (
        SparkSession.builder.appName(SPARK_APP_NAME)
        .master("local[*]")
        .config("spark.jars.packages", SPARK_KAFKA_PACKAGE)
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def get_db_connection():
    """Open and return a PostgreSQL connection using settings from `config/config.py`."""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def ensure_tables_exist(logger: logging.Logger) -> None:
    """Create PostgreSQL tables from `database/create_tables.sql` if they do not exist."""
    sql_path = os.path.join(PROJECT_ROOT, "database", "create_tables.sql")
    with open(sql_path, "r", encoding="utf-8") as sql_file:
        ddl = sql_file.read()

    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cursor:
            cursor.execute(ddl)
        conn.commit()
        logger.info("Verified PostgreSQL tables in database '%s'.", POSTGRES_DB)
    finally:
        if conn is not None:
            conn.close()


def read_kafka_stream(spark: SparkSession) -> DataFrame:
    """Read raw Kafka messages and parse JSON payloads into structured columns."""
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        kafka_df.selectExpr("CAST(value AS STRING) AS raw_payload")
        .withColumn("data", F.from_json(F.col("raw_payload"), TRANSACTION_SCHEMA))
        .select("raw_payload", "data.*")
    )
    return parsed_df


def _insert_valid_transactions(cursor, valid_rows: list) -> list[tuple]:
    """
    Insert valid rows into `transactions`, ignoring cross-batch duplicates.

    Returns the rows actually inserted so `sales_summary` stays accurate.
    """
    insert_sql = """
        INSERT INTO transactions (
            transaction_id, customer_id, product_id, product_category,
            quantity, amount, city, payment_method, transaction_timestamp
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (transaction_id) DO NOTHING
        RETURNING product_category, city, quantity, amount, transaction_timestamp::date;
    """
    inserted_rows = []
    for row in valid_rows:
        cursor.execute(
            insert_sql,
            (
                row["transaction_id"],
                row["customer_id"],
                row["product_id"],
                row["product_category"],
                row["quantity"],
                row["amount"],
                row["city"],
                row["payment_method"],
                row["transaction_timestamp"],
            ),
        )
        inserted = cursor.fetchone()
        if inserted is not None:
            inserted_rows.append(inserted)
    return inserted_rows


def _update_sales_summary(cursor, inserted_rows: list[tuple]) -> None:
    """Aggregate newly inserted transactions and upsert into `sales_summary`."""
    if not inserted_rows:
        return

    grouped: dict[tuple, list[float]] = defaultdict(lambda: [0, 0, 0.0])
    for category, city, quantity, amount, summary_date in inserted_rows:
        key = (summary_date, category, city)
        grouped[key][0] += 1
        grouped[key][1] += int(quantity)
        grouped[key][2] += float(amount)

    upsert_sql = """
        INSERT INTO sales_summary (
            summary_date, product_category, city,
            total_transactions, total_quantity, total_revenue, last_updated
        )
        VALUES (%s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (summary_date, product_category, city)
        DO UPDATE SET
            total_transactions = sales_summary.total_transactions + EXCLUDED.total_transactions,
            total_quantity = sales_summary.total_quantity + EXCLUDED.total_quantity,
            total_revenue = sales_summary.total_revenue + EXCLUDED.total_revenue,
            last_updated = CURRENT_TIMESTAMP;
    """
    for (summary_date, category, city), (tx_count, qty_sum, rev_sum) in grouped.items():
        cursor.execute(
            upsert_sql,
            (summary_date, category, city, tx_count, qty_sum, round(rev_sum, 2)),
        )


def _insert_rejected_transactions(cursor, invalid_rows: list) -> None:
    """Store invalid transactions and their rejection reasons in `rejected_transactions`."""
    if not invalid_rows:
        return

    insert_sql = """
        INSERT INTO rejected_transactions (
            transaction_id, customer_id, product_id, product_category,
            quantity, amount, city, payment_method, transaction_timestamp,
            rejection_reason, raw_payload
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
    """
    for row in invalid_rows:
        cursor.execute(
            insert_sql,
            (
                row["transaction_id"],
                row["customer_id"],
                row["product_id"],
                row["product_category"],
                row["quantity"],
                row["amount"],
                row["city"],
                row["payment_method"],
                row["raw_timestamp"],
                row["rejection_reason"],
                row["raw_payload"],
            ),
        )


def _insert_pipeline_log(
    cursor,
    batch_id: int,
    records_received: int,
    valid_records: int,
    invalid_records: int,
    duplicate_records: int,
    status: str,
    error_message: str | None = None,
) -> None:
    """Record micro-batch execution metrics in `pipeline_logs`."""
    log_sql = """
        INSERT INTO pipeline_logs (
            execution_timestamp, batch_id, records_received,
            valid_records, invalid_records, duplicate_records,
            processing_status, error_message
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
    """
    cursor.execute(
        log_sql,
        (
            datetime.now(timezone.utc),
            batch_id,
            records_received,
            valid_records,
            invalid_records,
            duplicate_records,
            status,
            error_message,
        ),
    )


def _record_failed_batch_log(
    logger: logging.Logger, batch_id: int, records_received: int, error_message: str
) -> None:
    """Best-effort logging of a failed batch into `pipeline_logs`."""
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cursor:
            _insert_pipeline_log(
                cursor,
                batch_id=batch_id,
                records_received=records_received,
                valid_records=0,
                invalid_records=0,
                duplicate_records=0,
                status="FAILED",
                error_message=error_message,
            )
        conn.commit()
    except Exception as db_exc:
        logger.error("Could not write FAILED status to pipeline_logs: %s", db_exc)
    finally:
        if conn is not None:
            conn.close()


def process_batch(batch_df: DataFrame, batch_id: int, logger: logging.Logger) -> None:
    """Clean, validate, deduplicate, and persist a single micro-batch to PostgreSQL."""
    records_received = batch_df.count()
    if records_received == 0:
        return

    conn = None
    try:
        cleaned_df = clean_transactions(batch_df)
        valid_df, invalid_df = split_valid_and_invalid(cleaned_df)
        deduped_df, intra_batch_dupes = deduplicate_batch(valid_df)

        valid_rows = deduped_df.collect()
        invalid_rows = invalid_df.collect()

        conn = get_db_connection()
        with conn.cursor() as cursor:
            inserted_rows = _insert_valid_transactions(cursor, valid_rows)
            _update_sales_summary(cursor, inserted_rows)
            _insert_rejected_transactions(cursor, invalid_rows)

            inserted_count = len(inserted_rows)
            cross_batch_dupes = len(valid_rows) - inserted_count
            total_duplicates = intra_batch_dupes + cross_batch_dupes
            invalid_count = len(invalid_rows)

            _insert_pipeline_log(
                cursor,
                batch_id=batch_id,
                records_received=records_received,
                valid_records=inserted_count,
                invalid_records=invalid_count,
                duplicate_records=total_duplicates,
                status="SUCCESS",
            )
        conn.commit()

        logger.info(
            "Batch %d processed | received=%d valid_inserted=%d invalid=%d duplicates=%d",
            batch_id,
            records_received,
            inserted_count,
            invalid_count,
            total_duplicates,
        )
    except Exception as exc:
        if conn is not None:
            conn.rollback()
        logger.error("Error processing batch %d: %s", batch_id, exc)
        _record_failed_batch_log(logger, batch_id, records_received, str(exc))
    finally:
        if conn is not None:
            conn.close()


def main() -> None:
    """Start the PySpark Structured Streaming consumer."""
    logger = setup_logging()

    try:
        ensure_tables_exist(logger)
    except psycopg2.Error as exc:
        logger.error(
            "PostgreSQL connection/setup failed: %s. "
            "Make sure PostgreSQL is running, database '%s' exists, and config/config.py is updated.",
            exc,
            POSTGRES_DB,
        )
        return

    checkpoint_dir = (
        SPARK_CHECKPOINT_DIR
        if os.path.isabs(SPARK_CHECKPOINT_DIR)
        else os.path.join(PROJECT_ROOT, SPARK_CHECKPOINT_DIR)
    )
    os.makedirs(checkpoint_dir, exist_ok=True)

    spark = create_spark_session()
    logger.info(
        "Starting Spark Structured Streaming consumer from Kafka topic '%s' (%s)...",
        KAFKA_TOPIC,
        KAFKA_BOOTSTRAP_SERVERS,
    )

    try:
        stream_df = read_kafka_stream(spark)
        query = (
            stream_df.writeStream.foreachBatch(
                lambda df, batch_id: process_batch(df, batch_id, logger)
            )
            .outputMode("append")
            .trigger(processingTime=SPARK_TRIGGER_INTERVAL)
            .option("checkpointLocation", checkpoint_dir)
            .start()
        )
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Spark consumer stopped by user.")
    except StreamingQueryException as exc:
        logger.error("Streaming query failed: %s", exc)
    finally:
        logger.info("Stopping SparkSession...")
        spark.stop()


if __name__ == "__main__":
    main()
