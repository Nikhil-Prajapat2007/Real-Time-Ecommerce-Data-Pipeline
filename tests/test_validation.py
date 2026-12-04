"""
Unit tests for data cleaning and validation logic.

Covers:
- Valid transaction acceptance (with cleaning/normalization)
- Null / empty required ID detection
- Negative and zero amount detection
- Invalid quantity detection
- Invalid timestamp detection
"""

from __future__ import annotations

from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from processing.data_cleaning import clean_transactions
from processing.data_validation import split_valid_and_invalid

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


def _create_df(spark, rows):
    return clean_transactions(spark.createDataFrame(rows, schema=TEST_SCHEMA))


def test_valid_transaction_acceptance(spark):
    rows = [
        (
            "  tx-100  ",
            " CUST-101 ",
            "PROD-10",
            "  electronics ",
            2,
            199.99,
            "  mumbai ",
            " upi ",
            "2026-12-03T18:00:00+00:00",
        )
    ]
    cleaned_df = _create_df(spark, rows)
    valid_df, invalid_df = split_valid_and_invalid(cleaned_df)

    valid_rows = valid_df.collect()
    assert len(valid_rows) == 1
    assert invalid_df.count() == 0

    record = valid_rows[0]
    assert record["transaction_id"] == "tx-100"
    assert record["customer_id"] == "CUST-101"
    assert record["product_category"] == "Electronics"
    assert record["city"] == "Mumbai"
    assert record["payment_method"] == "UPI"


def test_null_value_detection(spark):
    rows = [
        (
            None,
            "CUST-101",
            "PROD-10",
            "Electronics",
            1,
            50.0,
            "Delhi",
            "UPI",
            "2026-12-03T18:00:00+00:00",
        ),
        (
            "tx-102",
            "",
            "PROD-10",
            "Electronics",
            1,
            50.0,
            "Delhi",
            "UPI",
            "2026-12-03T18:00:00+00:00",
        ),
        (
            "tx-103",
            "CUST-103",
            None,
            "Books",
            1,
            25.0,
            "Pune",
            "PayPal",
            "2026-12-03T18:00:00+00:00",
        ),
        (
            "tx-104",
            "CUST-104",
            "PROD-14",
            "Books",
            1,
            25.0,
            "Pune",
            "PayPal",
            "not-a-valid-timestamp",
        ),
    ]
    cleaned_df = _create_df(spark, rows)
    valid_df, invalid_df = split_valid_and_invalid(cleaned_df)

    assert valid_df.count() == 0
    reasons = [row["rejection_reason"] for row in invalid_df.collect()]
    assert reasons == [
        "missing_transaction_id",
        "missing_customer_id",
        "missing_product_id",
        "invalid_timestamp",
    ]


def test_negative_amount_detection(spark):
    rows = [
        (
            "tx-201",
            "CUST-201",
            "PROD-20",
            "Clothing",
            2,
            -45.50,
            "Chennai",
            "Credit Card",
            "2026-12-03T18:00:00+00:00",
        ),
        (
            "tx-202",
            "CUST-202",
            "PROD-21",
            "Clothing",
            1,
            0.0,
            "Chennai",
            "Credit Card",
            "2026-12-03T18:00:00+00:00",
        ),
    ]
    cleaned_df = _create_df(spark, rows)
    valid_df, invalid_df = split_valid_and_invalid(cleaned_df)

    assert valid_df.count() == 0
    reasons = [row["rejection_reason"] for row in invalid_df.collect()]
    assert reasons == ["invalid_amount", "invalid_amount"]


def test_invalid_quantity_detection(spark):
    rows = [
        (
            "tx-301",
            "CUST-301",
            "PROD-30",
            "Sports",
            0,
            75.0,
            "Bengaluru",
            "Debit Card",
            "2026-12-03T18:00:00+00:00",
        ),
        (
            "tx-302",
            "CUST-302",
            "PROD-31",
            "Sports",
            -3,
            75.0,
            "Bengaluru",
            "Debit Card",
            "2026-12-03T18:00:00+00:00",
        ),
    ]
    cleaned_df = _create_df(spark, rows)
    valid_df, invalid_df = split_valid_and_invalid(cleaned_df)

    assert valid_df.count() == 0
    reasons = [row["rejection_reason"] for row in invalid_df.collect()]
    assert reasons == ["invalid_quantity", "invalid_quantity"]
