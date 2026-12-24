"""
Daily PySpark Interview Practice — 2026-12-24
Topic: Detect missing sequence numbers in device telemetry.

Problem
-------
For each device, identify gaps in an observed integer event sequence and
enumerate the missing sequence numbers. Duplicate deliveries must not create
false gaps. Compare a self-join baseline with a window-based implementation.

Run:
    spark-submit daily/2026-12-24-sequence-gap-detection.py
Compatible with PySpark 3.x.
"""

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, TimestampType
)


def main():
    spark = (
        SparkSession.builder
        .appName("sequence-gap-detection")
        .master("local[*]")
        .getOrCreate()
    )

    schema = StructType([
        StructField("device_id", StringType(), False),
        StructField("sequence_no", IntegerType(), False),
        StructField("event_ts", TimestampType(), False),
    ])
    rows = [
        ("D1", 1, "2026-12-24 08:00:00"),
        ("D1", 2, "2026-12-24 08:00:05"),
        ("D1", 2, "2026-12-24 08:00:06"),  # replay
        ("D1", 5, "2026-12-24 08:00:20"),
        ("D1", 8, "2026-12-24 08:00:35"),
        ("D2", 10, "2026-12-24 08:01:00"),
        ("D2", 11, "2026-12-24 08:01:05"),
        ("D2", 13, "2026-12-24 08:01:15"),
        ("D3", 4, "2026-12-24 08:02:00"),
    ]
    raw = spark.createDataFrame(rows, schema=["device_id", "sequence_no", "event_ts"]) \
        .withColumn("event_ts", F.to_timestamp("event_ts"))

    # Canonicalize repeated deliveries before sequence analysis.
    events = raw.dropDuplicates(["device_id", "sequence_no"])

    # Baseline: self-join each observed number to its next observed number.
    left = events.alias("l")
    right = events.alias("r")
    baseline_gaps = (
        left.join(
            right,
            (F.col("l.device_id") == F.col("r.device_id"))
            & (F.col("r.sequence_no") > F.col("l.sequence_no")),
            "inner",
        )
        .select(
            F.col("l.device_id").alias("device_id"),
            F.col("l.sequence_no").alias("previous_no"),
            F.col("r.sequence_no").alias("next_no"),
        )
        .where(
            ~F.exists(
                F.sequence(
                    F.col("previous_no") + F.lit(1),
                    F.col("next_no") - F.lit(1),
                ),
                lambda x: F.lit(False),
            )
        )
    )
    # Keep only adjacent observed values: no observed sequence lies between.
    baseline_gaps = (
        baseline_gaps.alias("g")
        .join(
            events.alias("mid"),
            (F.col("g.device_id") == F.col("mid.device_id"))
            & (F.col("mid.sequence_no") > F.col("g.previous_no"))
            & (F.col("mid.sequence_no") < F.col("g.next_no")),
            "left_anti",
        )
        .where(F.col("g.next_no") - F.col("g.previous_no") > 1)
        .select(
            F.col("g.device_id"),
            F.col("g.previous_no"),
            F.col("g.next_no"),
        )
    )

    # Optimized: one ordered window pass after duplicate removal.
    w = Window.partitionBy("device_id").orderBy("sequence_no")
    optimized_gaps = (
        events
        .withColumn("previous_no", F.lag("sequence_no").over(w))
        .where(
            F.col("previous_no").isNotNull()
            & (F.col("sequence_no") - F.col("previous_no") > 1)
        )
        .select(
            "device_id",
            "previous_no",
            F.col("sequence_no").alias("next_no"),
        )
    )

    # Expand each gap into the exact missing sequence numbers.
    missing = (
        optimized_gaps
        .withColumn(
            "missing_sequence",
            F.explode(
                F.sequence(
                    F.col("previous_no") + F.lit(1),
                    F.col("next_no") - F.lit(1),
                )
            ),
        )
        .select("device_id", "previous_no", "next_no", "missing_sequence")
        .orderBy("device_id", "missing_sequence")
    )

    expected_gaps = [
        ("D1", 2, 5),
        ("D1", 5, 8),
        ("D2", 11, 13),
    ]
    actual_gaps = sorted(
        (r.device_id, r.previous_no, r.next_no)
        for r in optimized_gaps.collect()
    )
    assert actual_gaps == expected_gaps, (actual_gaps, expected_gaps)

    expected_missing = [
        ("D1", 3), ("D1", 4), ("D1", 6), ("D1", 7), ("D2", 12)
    ]
    actual_missing = sorted(
        (r.device_id, r.missing_sequence) for r in missing.collect()
    )
    assert actual_missing == expected_missing, (actual_missing, expected_missing)

    baseline_pairs = sorted(
        (r.device_id, r.previous_no, r.next_no)
        for r in baseline_gaps.collect()
    )
    assert baseline_pairs == expected_gaps, (baseline_pairs, expected_gaps)

    print("Observed events (deduplicated):")
    events.orderBy("device_id", "sequence_no").show(truncate=False)
    print("Detected sequence gaps:")
    optimized_gaps.orderBy("device_id", "previous_no").show(truncate=False)
    print("Enumerated missing sequence numbers:")
    missing.show(truncate=False)

    print("Optimized physical plan:")
    optimized_gaps.explain("formatted")

    # Interview notes:
    # - dropDuplicates on the business key is safe only if duplicate payloads
    #   are interchangeable; otherwise choose a deterministic winner by ingest time.
    # - The window requires repartitioning by device and sorting within device.
    # - The self-join baseline can create many candidate pairs; the window is
    #   typically preferable for ordered predecessor analysis.
    # - sequence()/explode() expands output proportional to the number of missing
    #   IDs. For enormous gaps, keep interval boundaries instead of enumerating.
    # - A missing sequence number is not necessarily a lost event: sequence
    #   allocation, device resets, and partitioned counters need domain rules.

    spark.stop()


if __name__ == "__main__":
    main()
