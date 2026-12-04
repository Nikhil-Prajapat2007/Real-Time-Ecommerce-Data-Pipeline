"""
Duplicate Detection Module.

Provides Spark-level deduplication for both micro-batches and streaming
DataFrames. Combined with PostgreSQL's `PRIMARY KEY (transaction_id)` and
`ON CONFLICT (transaction_id) DO NOTHING`, this ensures each transaction is
stored at most once.

How Checkpointing Helps Maintain Streaming Progress:
----------------------------------------------------
When Spark Structured Streaming writes with `.option("checkpointLocation", ...)`,
it saves two critical pieces of information to disk after every micro-batch:
1. Kafka offsets (which topic partitions and message offsets have been processed).
2. Streaming state (such as seen `transaction_id` keys within a watermark window).

If the consumer crashes or is restarted, Spark reads the checkpoint directory,
resumes from the exact last committed Kafka offset instead of re-reading from
scratch or losing records, and restores deduplication state automatically.
"""

from __future__ import annotations

from pyspark.sql import DataFrame

from config.config import SPARK_WATERMARK_DELAY


def deduplicate_batch(df: DataFrame) -> tuple[DataFrame, int]:
    """
    Remove duplicate `transaction_id` rows within a single DataFrame/micro-batch.

    Returns:
        tuple[DataFrame, int]: `(deduplicated_df, duplicate_count)`
    """
    total_count = df.count()
    deduped_df = df.dropDuplicates(["transaction_id"])
    unique_count = deduped_df.count()
    duplicate_count = total_count - unique_count
    return deduped_df, duplicate_count


def deduplicate_streaming(
    df: DataFrame, watermark_delay: str = SPARK_WATERMARK_DELAY
) -> DataFrame:
    """
    Apply watermarked streaming deduplication on `transaction_id`.

    Spark uses the event-time watermark on `transaction_timestamp` to bound
    how long seen `transaction_id` values are retained in checkpointed state.
    """
    return df.withWatermark("transaction_timestamp", watermark_delay).dropDuplicates(
        ["transaction_id"]
    )
