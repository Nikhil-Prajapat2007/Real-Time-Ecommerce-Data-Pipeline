"""
Data Cleaning Module.

Applies beginner-friendly PySpark transformations to normalize incoming
e-commerce transactions before validation and storage.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def _clean_required_id(col_name: str) -> Column:
    """Trim spaces and convert empty strings to NULL so validation catches missing IDs."""
    trimmed = F.trim(F.col(col_name).cast("string"))
    return F.when(trimmed == "", F.lit(None)).otherwise(trimmed)


def _clean_text_with_default(col_name: str, default: str = "Unknown") -> Column:
    """Trim spaces, replace null/empty values with a default, and apply Title Case."""
    trimmed = F.trim(F.col(col_name).cast("string"))
    non_empty = F.when(trimmed.isNull() | (trimmed == ""), F.lit(default)).otherwise(
        trimmed
    )
    return F.initcap(non_empty)


def clean_transactions(df: DataFrame) -> DataFrame:
    """
    Clean and standardize transaction fields.

    Transformations applied:
    - Remove unwanted leading/trailing spaces on all string fields.
    - Convert empty ID strings into NULL for consistent validation.
    - Standardize `product_category` and clean `city` names (Title Case, default 'Unknown').
    - Standardize `payment_method` (preserving 'UPI' uppercase, default 'Unknown').
    - Preserve original timestamp text in `raw_timestamp` before parsing
      `transaction_timestamp` into a Spark TimestampType.
    - Cast `quantity` to integer and `amount` to double (rounded to 2 decimals).
    """
    payment_trimmed = F.trim(F.col("payment_method").cast("string"))
    cleaned_payment = (
        F.when(payment_trimmed.isNull() | (payment_trimmed == ""), F.lit("Unknown"))
        .when(F.lower(payment_trimmed) == "upi", F.lit("UPI"))
        .otherwise(F.initcap(payment_trimmed))
    )

    raw_ts_str = F.trim(F.col("transaction_timestamp").cast("string"))

    return (
        df.withColumn("transaction_id", _clean_required_id("transaction_id"))
        .withColumn("customer_id", _clean_required_id("customer_id"))
        .withColumn("product_id", _clean_required_id("product_id"))
        .withColumn("product_category", _clean_text_with_default("product_category"))
        .withColumn("city", _clean_text_with_default("city"))
        .withColumn("payment_method", cleaned_payment)
        .withColumn("raw_timestamp", raw_ts_str)
        .withColumn("transaction_timestamp", F.to_timestamp(raw_ts_str))
        .withColumn("quantity", F.col("quantity").cast("integer"))
        .withColumn("amount", F.round(F.col("amount").cast("double"), 2))
    )
