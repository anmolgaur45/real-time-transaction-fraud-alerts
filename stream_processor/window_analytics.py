from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, count, sum as _sum, avg, collect_list, window
)


def tumbling_window_aggregation(df: DataFrame) -> DataFrame:
    """
    5-minute tumbling (fixed, non-overlapping) window.
    Groups transactions per user per 5-minute bucket.
    """
    return (
        df.withWatermark("timestamp", "10 seconds")
        .groupBy(
            window(col("timestamp"), "5 minutes"),
            col("user_id"),
        )
        .agg(
            count("*").alias("txn_count"),
            _sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("user_id"),
            col("txn_count"),
            col("total_amount"),
            col("avg_amount"),
        )
    )


def sliding_window_aggregation(df: DataFrame) -> DataFrame:
    """
    10-minute sliding window, sliding every 2 minutes.
    Used to detect burst patterns and location hopping.
    """
    return (
        df.withWatermark("timestamp", "10 seconds")
        .groupBy(
            window(col("timestamp"), "10 minutes", "2 minutes"),
            col("user_id"),
        )
        .agg(
            count("*").alias("txn_count"),
            _sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount"),
            collect_list("location").alias("locations"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("user_id"),
            col("txn_count"),
            col("total_amount"),
            col("avg_amount"),
            col("locations"),
        )
    )
