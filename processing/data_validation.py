"""
Data Quality Validation Module.

Separates cleaned transactions into:
1. Valid records ready for deduplication and PostgreSQL insertion.
2. Invalid records tagged with a clear `rejection_reason`.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def get_validation_condition() -> Column:
    """
    Return the Spark boolean expression defining a valid transaction.

    Rules:
    - transaction_id must not be null or empty
    - customer_id must not be null or empty
    - product_id must not be null or empty
    - amount must be strictly greater than 0
    - quantity must be strictly greater than 0
    - transaction_timestamp must be a valid non-null timestamp
    """
    return (
        F.col("transaction_id").isNotNull()
        & (F.trim(F.col("transaction_id")) != "")
        & F.col("customer_id").isNotNull()
        & (F.trim(F.col("customer_id")) != "")
        & F.col("product_id").isNotNull()
        & (F.trim(F.col("product_id")) != "")
        & F.col("amount").isNotNull()
        & (F.col("amount") > 0)
        & F.col("quantity").isNotNull()
        & (F.col("quantity") > 0)
        & F.col("transaction_timestamp").isNotNull()
    )


def get_rejection_reason_column() -> Column:
    """Return a Spark column describing why an invalid record was rejected."""
    return (
        F.when(
            F.col("transaction_id").isNull() | (F.trim(F.col("transaction_id")) == ""),
            F.lit("missing_transaction_id"),
        )
        .when(
            F.col("customer_id").isNull() | (F.trim(F.col("customer_id")) == ""),
            F.lit("missing_customer_id"),
        )
        .when(
            F.col("product_id").isNull() | (F.trim(F.col("product_id")) == ""),
            F.lit("missing_product_id"),
        )
        .when(
            F.col("quantity").isNull() | (F.col("quantity") <= 0),
            F.lit("invalid_quantity"),
        )
        .when(
            F.col("amount").isNull() | (F.col("amount") <= 0),
            F.lit("invalid_amount"),
        )
        .when(
            F.col("transaction_timestamp").isNull(),
            F.lit("invalid_timestamp"),
        )
        .otherwise(F.lit("unknown_validation_error"))
    )


def split_valid_and_invalid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Split a DataFrame into `(valid_df, invalid_df)`.

    `invalid_df` includes an added `rejection_reason` column explaining why
    each row failed validation.
    """
    condition = get_validation_condition()
    valid_df = df.filter(condition)
    invalid_df = df.filter(~condition).withColumn(
        "rejection_reason", get_rejection_reason_column()
    )
    return valid_df, invalid_df
