"""
Daily PySpark Interview Practice — 2026-12-30
Topic: Event-time windows, watermark-bounded deduplication, and late data.

Problem
-------
Count unique device events in 5-minute event-time windows. The source is
at-least-once: event IDs may be replayed, and events can arrive late.
Explain how a watermark bounds streaming state and what it does NOT guarantee.

Run batch assertions:
    spark-submit daily/2026-12-30-watermarked-streaming-deduplication.py

Run the optional live rate-source demo (keeps running until Ctrl+C):
    spark-submit daily/2026-12-30-watermarked-streaming-deduplication.py --stream

Compatible baseline: PySpark 3.5+.
"""

import sys
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType
)


def build_sample(spark):
    schema = StructType([
        StructField("device_id", StringType(), False),
        StructField("event_id", StringType(), False),
        StructField("event_time", TimestampType(), False),
        StructField("event_type", StringType(), False),
    ])
    rows = [
        ("D1", "e-001", datetime(2026, 12, 30, 10, 1), "temperature"),
        ("D1", "e-002", datetime(2026, 12, 30, 10, 2), "temperature"),
        # At-least-once replay: same logical event, same event time.
        ("D1", "e-002", datetime(2026, 12, 30, 10, 2), "temperature"),
        ("D1", "e-003", datetime(2026, 12, 30, 10, 7), "humidity"),
        ("D2", "e-004", datetime(2026, 12, 30, 10, 3), "temperature"),
        ("D2", "e-005", datetime(2026, 12, 30, 10, 8), "humidity"),
    ]
    return spark.createDataFrame(rows, schema)


def baseline(events):
    # Readable batch analogue: remove exact event replays, then aggregate.
    unique_events = events.dropDuplicates(["device_id", "event_id"])
    return (
        unique_events
        .groupBy("device_id", F.window("event_time", "5 minutes").alias("event_window"))
        .agg(F.count("*").alias("event_count"))
        .select(
            "device_id",
            F.date_format("event_window.start", "yyyy-MM-dd HH:mm:ss").alias("window_start"),
            F.date_format("event_window.end", "yyyy-MM-dd HH:mm:ss").alias("window_end"),
            "event_count",
        )
    )


def optimized_batch(events):
    # Project only required columns before the shuffle-heavy aggregation.
    # Filter malformed keys/timestamps early; then deduplicate on the true key.
    narrow = (
        events
        .select("device_id", "event_id", "event_time")
        .filter(
            F.col("device_id").isNotNull()
            & F.col("event_id").isNotNull()
            & F.col("event_time").isNotNull()
        )
        .dropDuplicates(["device_id", "event_id"])
    )
    return (
        narrow
        .groupBy("device_id", F.window("event_time", "5 minutes").alias("event_window"))
        .agg(F.count("*").alias("event_count"))
        .select(
            "device_id",
            F.date_format("event_window.start", "yyyy-MM-dd HH:mm:ss").alias("window_start"),
            F.date_format("event_window.end", "yyyy-MM-dd HH:mm:ss").alias("window_end"),
            "event_count",
        )
    )


def run_batch(spark):
    events = build_sample(spark)
    expected = {
        ("D1", "2026-12-30 10:00:00", "2026-12-30 10:05:00"): 2,
        ("D1", "2026-12-30 10:05:00", "2026-12-30 10:10:00"): 1,
        ("D2", "2026-12-30 10:00:00", "2026-12-30 10:05:00"): 1,
        ("D2", "2026-12-30 10:05:00", "2026-12-30 10:10:00"): 1,
    }

    base_rows = baseline(events).collect()
    opt_rows = optimized_batch(events).collect()

    def as_map(rows):
        return {
            (r.device_id, r.window_start, r.window_end): r.event_count
            for r in rows
        }

    assert as_map(base_rows) == expected, as_map(base_rows)
    assert as_map(opt_rows) == expected, as_map(opt_rows)
    assert as_map(base_rows) == as_map(opt_rows)

    print("Expected event-window counts:")
    for key, count in sorted(expected.items()):
        print(key, count)

    print("\nOptimized physical plan:")
    optimized_batch(events).explain("formatted")
    print("\nAll batch assertions passed.")


def run_stream(spark):
    # Deterministic demo source. The rate source emits monotonically increasing
    # values; each value is used as a unique event ID for this demonstration.
    rate = (
        spark.readStream.format("rate")
        .option("rowsPerSecond", 5)
        .load()
    )
    events = rate.select(
        F.lit("demo-device").alias("device_id"),
        F.concat(F.lit("rate-"), F.col("value").cast("string")).alias("event_id"),
        F.col("timestamp").alias("event_time"),
    )

    # Watermark bounds state for event-time deduplication and window aggregation.
    # dropDuplicatesWithinWatermark is available in Spark 3.5+.
    result = (
        events
        .withWatermark("event_time", "10 minutes")
        .dropDuplicatesWithinWatermark(["device_id", "event_id"])
        .groupBy("device_id", F.window("event_time", "5 minutes"))
        .agg(F.count("*").alias("event_count"))
    )

    query = (
        result.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("checkpointLocation", "/tmp/pyspark-watermark-dedup-checkpoint")
        .start()
    )
    query.awaitTermination()


def main():
    spark = (
        SparkSession.builder
        .appName("WatermarkedStreamingDeduplicationInterview")
        .master("local[*]")
        .getOrCreate()
    )
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    try:
        if "--stream" in sys.argv:
            run_stream(spark)
        else:
            run_batch(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()


# Interview follow-ups
# --------------------
# 1. Why must the deduplication key represent a stable business event identity?
# 2. What is the trade-off between a 10-minute and a 2-hour watermark delay?
# 3. Does a watermark mean every event older than the threshold is always dropped?
#    No: Spark guarantees state cleanup and late-data handling only within its
#    documented watermark semantics; rows older than the watermark may be dropped.
# 4. Why can append-mode window results be delayed until the watermark passes?
# 5. How do checkpoint location, sink idempotency, and replay semantics interact?
# 6. When can a hot device key cause state-store or shuffle pressure?
# 7. How would you monitor state rows, watermark progression, and input lateness?
#
# Optimization notes
# ------------------
# - Project and filter before stateful operators to reduce row width and state.
# - Keep the deduplication key minimal but semantically complete.
# - Watermarks bound retained state; longer delays improve late-event tolerance
#   but increase state-store and checkpoint footprint.
# - Avoid assuming repartitioning or caching improves a stateful stream; inspect
#   the physical plan and streaming progress metrics before tuning.
# - A watermark is not a substitute for durable checkpoints or idempotent sinks.
