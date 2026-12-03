"""
Daily PySpark Interview Practice — 2026-12-03
Topic: Interval overlap detection with running window maxima

Problem
--------
A resource scheduler receives reservations represented as half-open intervals
[start_minute, end_minute). Find every reservation that overlaps at least one
earlier reservation for the same resource. Intervals may be nested, duplicated,
or touch at a boundary. Invalid intervals must be quarantined.

Run:
    spark-submit daily/2026-12-03-interval-overlap-detection.py

Compatible with PySpark 3.x.
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)


def main():
    spark = (
        SparkSession.builder
        .appName("IntervalOverlapDetection")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    schema = StructType([
        StructField("reservation_id", StringType(), False),
        StructField("resource_id", StringType(), False),
        StructField("start_minute", IntegerType(), True),
        StructField("end_minute", IntegerType(), True),
    ])
    rows = [
        ("R1", "ROOM-A",  540, 720),  # 09:00-12:00
        ("R2", "ROOM-A",  600, 660),  # nested: 10:00-11:00
        ("R3", "ROOM-A",  660, 780),  # overlaps R1; touches R2 at 11:00
        ("R4", "ROOM-A",  780, 840),  # touches R3 at 13:00: no overlap
        ("R5", "ROOM-B",  540, 600),
        ("R6", "ROOM-B",  590, 630),  # overlaps R5
        ("R7", "ROOM-B",  630, 660),  # touches R6 at 10:30: no overlap
        ("R8", "ROOM-C",  700, 700),  # invalid: zero duration
        ("R9", "ROOM-C",  None, 800), # invalid: missing start
    ]
    reservations = spark.createDataFrame(rows, schema)

    valid = reservations.filter(
        F.col("resource_id").isNotNull()
        & F.col("start_minute").isNotNull()
        & F.col("end_minute").isNotNull()
        & (F.col("start_minute") < F.col("end_minute"))
    )
    quarantine = reservations.join(
        valid.select("reservation_id"), "reservation_id", "left_anti"
    )

    # Baseline: pairwise self-join. This returns every conflicting pair.
    left = valid.alias("a")
    right = valid.alias("b")
    pair_condition = (
        (F.col("a.resource_id") == F.col("b.resource_id"))
        & (F.col("a.reservation_id") < F.col("b.reservation_id"))
        & (F.col("a.start_minute") < F.col("b.end_minute"))
        & (F.col("b.start_minute") < F.col("a.end_minute"))
    )
    overlap_pairs = left.join(right, pair_condition, "inner").select(
        F.col("a.reservation_id").alias("reservation_a"),
        F.col("b.reservation_id").alias("reservation_b"),
        F.col("a.resource_id").alias("resource_id"),
    )
    baseline_conflicts = (
        overlap_pairs.select(F.col("reservation_a").alias("reservation_id"))
        .union(overlap_pairs.select(F.col("reservation_b").alias("reservation_id")))
        .distinct()
    )

    # Optimized detection: prior running maximum end, not merely lag(end).
    # The running maximum catches nested intervals (R1 contains R2).
    prior_rows = (
        Window.partitionBy("resource_id")
        .orderBy("start_minute", "end_minute", "reservation_id")
        .rowsBetween(Window.unboundedPreceding, -1)
    )
    optimized = (
        valid
        .withColumn("prior_max_end", F.max("end_minute").over(prior_rows))
        .withColumn(
            "overlaps_prior",
            F.coalesce(F.col("start_minute") < F.col("prior_max_end"), F.lit(False))
        )
    )
    optimized_conflicts = optimized.filter("overlaps_prior").select("reservation_id")

    # Every member of a conflicting pair must be represented. The window marks
    # the later interval; derive the full conflict set from the pairwise baseline
    # for an exact pair-membership comparison, and validate the window's later side.
    later_conflicts = set(
        r.reservation_id
        for r in optimized_conflicts.select("reservation_id").collect()
    )
    expected_later = {"R2", "R3", "R6"}
    assert later_conflicts == expected_later, (later_conflicts, expected_later)

    pair_rows = overlap_pairs.collect()
    expected_pairs = {("R1", "R2"), ("R1", "R3"), ("R5", "R6")}
    actual_pairs = {(r.reservation_a, r.reservation_b) for r in pair_rows}
    assert actual_pairs == expected_pairs, (actual_pairs, expected_pairs)

    # The pairwise result includes both sides; ensure all flagged reservations
    # are exactly R1, R2, R3, and R5, R6.
    all_conflicts = {
        r.reservation_id for r in baseline_conflicts.collect()
    }
    assert all_conflicts == {"R1", "R2", "R3", "R5", "R6"}
    assert quarantine.count() == 2

    print("All overlap-detection assertions passed.")
    print("Conflicting pairs:")
    overlap_pairs.orderBy("resource_id", "reservation_a", "reservation_b").show()
    print("Later reservations that overlap an earlier interval:")
    optimized.filter("overlaps_prior").orderBy(
        "resource_id", "start_minute", "reservation_id"
    ).select("reservation_id", "resource_id", "prior_max_end").show()
    print("Quarantined invalid intervals:")
    quarantine.orderBy("reservation_id").show()

    print("Optimized physical plan:")
    optimized.explain("formatted")
    spark.stop()


if __name__ == "__main__":
    main()


# Expected conflicting pairs (resource-local, half-open interval semantics):
# ROOM-A: (R1,R2), (R1,R3)
# ROOM-B: (R5,R6)
# Later-overlap flags: R2, R3, R6
# Full conflict membership: R1, R2, R3, R5, R6
# Invalid/quarantined: R8 (zero duration), R9 (missing start)


# Explanation and interview notes
# -------------------------------
# 1. For half-open intervals [start, end), overlap is:
#       a.start < b.end AND b.start < a.end
#    Equality at a boundary is not a conflict.
# 2. A self-join is expressive and returns every conflicting pair, but can
#    generate O(n^2) candidate pairs per resource and requires a shuffle.
# 3. The window solution sorts each resource's intervals and compares each
#    start with the maximum end among all preceding rows. A simple lag(end)
#    is incorrect for nested intervals: an earlier long interval can still
#    overlap after a shorter nested interval has ended.
# 4. The window marks each later interval that conflicts with any prior one.
#    It does not enumerate every pair or independently mark the earlier
#    reservation. Use the self-join when the complete pair list is required.
# 5. The window still requires partitioning/sorting by resource and can suffer
#    from a single extremely hot resource. Inspect task skew and avoid
#    repartitioning blindly; AQE may help with some shuffle skew but cannot
#    remove the per-resource ordering requirement.

# Follow-up interview questions
# -----------------------------
# - How would you adapt this to timestamp intervals and time zones?
# - How would you return every conflicting pair without a quadratic self-join?
# - Why does lag(end_minute) fail for nested intervals?
# - How would you handle cancelled reservations and duplicate source events?
# - What changes if intervals are closed at both ends?
