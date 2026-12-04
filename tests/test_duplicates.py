"""
Unit tests for duplicate transaction detection.
"""

from __future__ import annotations

from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from processing.data_cleaning import clean_transactions
from processing.duplicate_detection import deduplicate_batch, deduplicate_streaming

TEST_SCHEMA = StructType(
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


def test_duplicate_transaction_detection_in_batch(spark):
    rows = [
        (
            "tx-dup-1",
            "CUST-101",
            "PROD-10",
            "Electronics",
            1,
            120.0,
            "Mumbai",
            "UPI",
            "2026-12-03T18:00:00+00:00",
        ),
        (
            "tx-dup-1",
            "CUST-101",
            "PROD-10",
            "Electronics",
            1,
            120.0,
            "Mumbai",
            "UPI",
            "2026-12-03T18:00:00+00:00",
        ),
        (
            "tx-unique-2",
            "CUST-102",
            "PROD-11",
            "Books",
            2,
            40.0,
            "Delhi",
            "PayPal",
            "2026-12-03T18:01:00+00:00",
        ),
    ]
    cleaned_df = clean_transactions(spark.createDataFrame(rows, schema=TEST_SCHEMA))

    deduped_df, duplicate_count = deduplicate_batch(cleaned_df)

    assert duplicate_count == 1
    assert deduped_df.count() == 2
    remaining_ids = sorted(row["transaction_id"] for row in deduped_df.collect())
    assert remaining_ids == ["tx-dup-1", "tx-unique-2"]


def test_duplicate_transaction_detection_with_watermark(spark):
    rows = [
        (
            "tx-stream-1",
            "CUST-201",
            "PROD-20",
            "Beauty",
            1,
            55.0,
            "Pune",
            "Credit Card",
            "2026-12-03T18:05:00+00:00",
        ),
        (
            "tx-stream-1",
            "CUST-201",
            "PROD-20",
            "Beauty",
            1,
            55.0,
            "Pune",
            "Credit Card",
            "2026-12-03T18:05:00+00:00",
        ),
    ]
    cleaned_df = clean_transactions(spark.createDataFrame(rows, schema=TEST_SCHEMA))

    deduped_df = deduplicate_streaming(cleaned_df, watermark_delay="10 minutes")

    assert deduped_df.count() == 1
