"""
Interview Practice: Range Partitioning and Sorted Partition Writes
==================================================================

Problem
-------
A clickstream platform receives timestamped events from many customers.
Downstream jobs repeatedly process time ranges and benefit from time-local,
sorted partitions. Compare hash repartitioning with range repartitioning,
then sort rows within each partition.

Run:
    spark-submit daily/2026-12-02-range-partitioning-and-sorted-partition-writes.py

Compatible with PySpark 3.x. Uses only deterministic in-memory sample data.
"""

from datetime import datetime
from decimal import Decimal

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


def is_sorted_partition(rows):
    """Return one boolean per partition without introducing a Spark shuffle."""
    previous = None
    for row in rows:
        current = (row["event_ts"], row["event_id"])
        if previous is not None and current < previous:
            yield False
            return
        previous = current
    yield True


def main():
    spark = (
        SparkSession.builder
        .appName("RangePartitioningAndSortedPartitionWrites")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Keep timestamp interpretation deterministic across developer machines.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    spark.conf.set("spark.sql.adaptive.enabled", "true")

    schema = StructType([
        StructField("event_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("event_ts", TimestampType(), False),
        StructField("amount", DecimalType(12, 2), False),
    ])

    rows = [
        ("E001", "C01", datetime(2026, 11, 1, 9, 0), Decimal("120.00")),
        ("E002", "C02", datetime(2026, 11, 1, 9, 0), Decimal("75.00")),
        ("E003", "C03", datetime(2026, 11, 1, 13, 0), Decimal("35.00")),
        ("E004", "C01", datetime(2026, 11, 1, 18, 0), Decimal("90.00")),
        ("E005", "C04", datetime(2026, 11, 2, 8, 0), Decimal("210.00")),
        ("E006", "C02", datetime(2026, 11, 2, 12, 0), Decimal("45.00")),
        ("E007", "C05", datetime(2026, 11, 2, 12, 0), Decimal("60.00")),
        ("E008", "C03", datetime(2026, 11, 2, 20, 0), Decimal("110.00")),
        ("E009", "C01", datetime(2026, 11, 3, 7, 0), Decimal("80.00")),
        ("E010", "C06", datetime(2026, 11, 3, 11, 0), Decimal("130.00")),
        ("E011", "C02", datetime(2026, 11, 3, 16, 0), Decimal("55.00")),
        ("E012", "C04", datetime(2026, 11, 3, 21, 0), Decimal("95.00")),
        ("E013", "C05", datetime(2026, 11, 4, 6, 0), Decimal("150.00")),
        ("E014", "C03", datetime(2026, 11, 4, 10, 0), Decimal("65.00")),
        ("E015", "C06", datetime(2026, 11, 4, 15, 0), Decimal("85.00")),
        ("E016", "C01", datetime(2026, 11, 4, 19, 0), Decimal("105.00")),
        ("E017", "C02", datetime(2026, 11, 5, 9, 0), Decimal("70.00")),
        ("E018", "C04", datetime(2026, 11, 5, 14, 0), Decimal("40.00")),
        ("E019", "C05", datetime(2026, 11, 5, 18, 0), Decimal("115.00")),
        ("E020", "C06", datetime(2026, 11, 5, 22, 0), Decimal("50.00")),
    ]

    events = spark.createDataFrame(rows, schema)
    target_partitions = 4

    # Baseline: hash partitioning distributes keys, but adjacent timestamps
    # can land in unrelated partitions.
    hash_layout = (
        events
        .repartition(target_partitions, F.col("event_ts"))
        .sortWithinPartitions("event_ts", "event_id")
    )

    # Optimized for downstream time-local work: range partition by timestamp,
    # then sort locally. This is still a shuffle, so reuse the layout when
    # multiple downstream operations need the same partitioning/order.
    range_layout = (
        events
        .repartitionByRange(target_partitions, F.col("event_ts"))
        .sortWithinPartitions("event_ts", "event_id")
    )

    columns = ["event_id", "customer_id", "event_ts", "amount"]

    # Correctness: repartitioning must not change, add, or drop input records.
    assert hash_layout.select(*columns).exceptAll(
        range_layout.select(*columns)
    ).count() == 0
    assert range_layout.select(*columns).exceptAll(
        hash_layout.select(*columns)
    ).count() == 0

    totals = range_layout.agg(
        F.count("*").alias("row_count"),
        F.sum("amount").alias("total_amount"),
    ).first()

    assert totals["row_count"] == 20
    assert totals["total_amount"] == Decimal("1785.00")

    # Validate the actual iterator order in each physical partition.
    # This is a small-data test; do not collect production-scale partitions.
    sort_checks = (
        range_layout.select("event_ts", "event_id")
        .rdd.mapPartitions(is_sorted_partition)
        .collect()
    )
    assert all(sort_checks), "At least one range partition is not locally sorted"

    # Range partitions should occupy non-overlapping, ordered timestamp ranges.
    # Empty partitions are naturally absent from this summary.
    range_summary = (
        range_layout
        .withColumn("_partition_id", F.spark_partition_id())
        .groupBy("_partition_id")
        .agg(
            F.min("event_ts").alias("min_event_ts"),
            F.max("event_ts").alias("max_event_ts"),
            F.count("*").alias("rows"),
        )
        .orderBy("_partition_id")
        .collect()
    )

    for previous, current in zip(range_summary, range_summary[1:]):
        assert previous["max_event_ts"] <= current["min_event_ts"], (
            "Range partition boundaries overlap or are out of order"
        )

    print("\nInput events:")
    events.orderBy("event_ts", "event_id").show(truncate=False)

    print("\nRange partition summary:")
    for partition in range_summary:
        print(
            f"partition={partition['_partition_id']}, "
            f"rows={partition['rows']}, "
            f"min={partition['min_event_ts']}, "
            f"max={partition['max_event_ts']}"
        )

    print(
        "\nExpected controls: rows=20, total_amount=1785.00, "
        f"non-empty range partitions={len(range_summary)}"
    )
    print("All row-equivalence, total, local-sort, and range-boundary assertions passed.")

    print("\nBaseline physical plan (hash repartition):")
    hash_layout.explain(mode="formatted")

    print("\nOptimized physical plan (range repartition):")
    range_layout.explain(mode="formatted")

    spark.stop()


if __name__ == "__main__":
    main()


"""
Transformation and optimization notes
-------------------------------------

1. repartition(n, key) uses hash partitioning. It distributes equal keys
   together, but it does not make neighboring timestamps land together.

2. repartitionByRange(n, event_ts) samples the ordering key and shuffles rows
   into contiguous timestamp ranges. The sampling is approximate; partition
   sizes can be uneven, especially when the key distribution is skewed.

3. sortWithinPartitions(event_ts, event_id) sorts only inside each partition.
   The event_id tie-breaker makes ordering deterministic for equal timestamps.
   It avoids requesting a global ORDER BY when downstream work only needs
   partition-local ordering.

4. The range shuffle is not free. It is worthwhile when later stages reuse
   the same range layout for time-local processing or ordered writes. Avoid
   immediately repartitioning again, which would discard the benefit.

5. AQE can coalesce shuffle partitions at runtime. Do not make production
   correctness depend on exact partition IDs or exact partition counts.
   Inspect the final adaptive plan and Spark UI for actual task sizes.

6. Range partitioning is not a substitute for storage partition pruning.
   It does not create Hive-style date directories or guarantee that a future
   reader can skip files. File layout, Parquet statistics, and table metadata
   determine read-time pruning. A single hot timestamp/key can also remain
   concentrated in one range; range partitioning alone does not cure skew.

Interview follow-ups
--------------------
1. How does hash partitioning differ from range partitioning?
2. What sampling trade-offs does repartitionByRange make?
3. Why is sortWithinPartitions cheaper than a global orderBy when global
   ordering is not required?
4. Can AQE change the number of output partitions? How would you verify it?
5. When would range partitioning be a poor choice?
6. Does range partitioning automatically enable partition pruning on Parquet?
7. How would you handle a single extremely hot timestamp or range key?
8. When should you use repartition, repartitionByRange, coalesce, or bucketing?
"""
