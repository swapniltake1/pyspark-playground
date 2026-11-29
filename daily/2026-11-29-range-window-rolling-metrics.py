"""
PySpark Interview Practice: Time-Based Rolling Metrics with RANGE Windows

Problem
-------
An e-commerce platform receives irregularly spaced sales events for multiple
stores. For every event, calculate the total sales in the preceding 7 * 24
hours, including the current event. Compare a straightforward self-join with
a window-based implementation, and explain why ROWS and RANGE frames answer
different questions.

Run
---
spark-submit daily/2026-11-29-range-window-rolling-metrics.py

Compatible with Spark 3.x. The sample is fully in-memory.
"""

from decimal import Decimal

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)

WINDOW_SECONDS = 7 * 24 * 60 * 60


def build_events(spark):
    schema = StructType(
        [
            StructField("event_id", StringType(), nullable=False),
            StructField("store_id", StringType(), nullable=False),
            StructField("event_time_text", StringType(), nullable=False),
            StructField("amount", DecimalType(12, 2), nullable=False),
        ]
    )

    rows = [
        ("A-001", "STORE-A", "2026-11-01 10:00:00", Decimal("100.00")),
        ("A-002", "STORE-A", "2026-11-02 10:00:00", Decimal("50.00")),
        # Same timestamp as A-002: RANGE includes both peers in each frame.
        ("A-003", "STORE-A", "2026-11-02 10:00:00", Decimal("25.00")),
        ("A-004", "STORE-A", "2026-11-05 09:00:00", Decimal("80.00")),
        ("A-005", "STORE-A", "2026-11-09 10:00:00", Decimal("40.00")),
        ("B-001", "STORE-B", "2026-11-01 12:00:00", Decimal("200.00")),
        ("B-002", "STORE-B", "2026-11-07 12:00:00", Decimal("20.00")),
        ("B-003", "STORE-B", "2026-11-08 12:00:00", Decimal("30.00")),
        ("B-004", "STORE-B", "2026-11-09 12:00:00", Decimal("10.00")),
    ]

    return (
        spark.createDataFrame(rows, schema)
        .withColumn("event_ts", F.to_timestamp("event_time_text"))
        .drop("event_time_text")
    )


def baseline_with_self_join(events):
    """
    Readable baseline: match every event to same-store events in its
    inclusive trailing 7 * 24-hour interval, then aggregate the matches.

    This can create a large intermediate relation when stores have many
    events because each event is paired with every event in its time range.
    """
    current = events.alias("current")
    history = events.alias("history")

    current_seconds = F.col("current.event_ts").cast("long")
    history_seconds = F.col("history.event_ts").cast("long")

    condition = (
        (F.col("current.store_id") == F.col("history.store_id"))
        & (history_seconds <= current_seconds)
        & (history_seconds >= current_seconds - F.lit(WINDOW_SECONDS))
    )

    matched = (
        current.join(history, condition, "left")
        .select(
            F.col("current.event_id").alias("event_id"),
            F.col("current.store_id").alias("store_id"),
            F.col("current.event_ts").alias("event_ts"),
            F.col("current.amount").alias("amount"),
            F.col("history.amount").alias("matched_amount"),
        )
    )

    return (
        matched.groupBy("event_id", "store_id", "event_ts", "amount")
        .agg(F.sum("matched_amount").alias("rolling_7d_amount"))
    )


def optimized_with_range_window(events):
    """
    Optimized approach: one ordered window per store, using epoch seconds
    as the numeric RANGE ordering expression.

    RANGE is value-based: all rows with the same timestamp are peers and
    receive the same time-range aggregate.
    """
    trailing_window = (
        Window.partitionBy("store_id")
        .orderBy(F.col("event_ts").cast("long"))
        .rangeBetween(-WINDOW_SECONDS, 0)
    )

    return events.withColumn(
        "rolling_7d_amount",
        F.sum("amount").over(trailing_window),
    )


def as_result_map(df):
    return {
        row["event_id"]: row["rolling_7d_amount"]
        for row in df.select("event_id", "rolling_7d_amount").collect()
    }


def main():
    spark = (
        SparkSession.builder
        .appName("RangeWindowRollingMetricsInterview")
        .master("local[*]")
        .getOrCreate()
    )
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    try:
        events = build_events(spark)

        baseline = baseline_with_self_join(events)
        optimized = optimized_with_range_window(events)

        expected = {
            "A-001": Decimal("100.00"),
            "A-002": Decimal("175.00"),
            "A-003": Decimal("175.00"),
            "A-004": Decimal("255.00"),
            "A-005": Decimal("195.00"),
            "B-001": Decimal("200.00"),
            "B-002": Decimal("220.00"),
            "B-003": Decimal("250.00"),
            "B-004": Decimal("60.00"),
        }

        actual = as_result_map(optimized)
        baseline_actual = as_result_map(baseline)

        assert actual == expected, (actual, expected)
        assert baseline_actual == actual, (
            "Self-join and RANGE-window outputs differ",
            baseline_actual,
            actual,
        )
        assert len(actual) == events.count(), "Every input event must remain"
        assert actual["A-002"] == actual["A-003"], (
            "Rows sharing a timestamp are RANGE peers"
        )

        print("Optimized trailing 7-day results:")
        (
            optimized.select(
                "event_id",
                "store_id",
                "event_ts",
                "amount",
                "rolling_7d_amount",
            )
            .orderBy("store_id", "event_ts", "event_id")
            .show(truncate=False)
        )

        print("PASS: expected values, row preservation, peer semantics, "
              "and baseline equivalence.")

        print("\nOptimized physical plan:")
        optimized.explain(mode="formatted")

        print(
            """
Optimization notes
------------------
1. The window avoids materializing the many-to-many event pairs produced by
   the self-join. For dense event histories, this can substantially reduce
   intermediate rows and shuffle volume.
2. Partitioning by store_id keeps each store's ordered timeline together.
   Spark still needs to repartition/sort when the incoming layout does not
   satisfy the window's distribution and ordering requirements.
3. Project only the columns needed by the window before processing large
   production inputs; avoid carrying wide payloads through the sort.
4. RANGE uses the ordering value, not row position. Events at the same
   timestamp are peers and share the same frame result. Use ROWS with a
   deterministic tie-breaker when the requirement is the last N records.
5. A very large or hot store can create a skewed, oversized window partition.
   AQE does not automatically make an ordered window arbitrarily splittable.
   Consider upstream aggregation to the required time grain if the business
   definition permits it.
6. This example uses epoch seconds. If sub-second precision is required,
   use a consistently scaled numeric timestamp (for example, microseconds)
   and scale the range boundary accordingly.
7. The lower and upper boundaries are inclusive: exactly seven days earlier
   is included. Change the lower bound or frame if the SLA defines a
   different interval convention.
"""
        )

        print(
            """
Interview follow-up questions
-----------------------------
1. What is the difference between ROWS BETWEEN and RANGE BETWEEN?
2. Why do equal ORDER BY values become peers in a RANGE frame?
3. How would you implement the last 10 events rather than the last 7 days?
4. How would late-arriving events change previously calculated rolling totals?
5. What happens if one store has 40% of all events?
6. How would you calculate a trailing 7-calendar-day metric in a business
   timezone when daylight-saving transitions are involved?
7. When would pre-aggregating to hourly or daily buckets be valid?
8. How would you test interval boundary behavior and duplicate timestamps?
"""
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
