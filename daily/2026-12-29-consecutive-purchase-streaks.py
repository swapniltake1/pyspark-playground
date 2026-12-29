"""
Daily PySpark Interview Practice — 2026-12-29
Topic: Consecutive Purchase Streaks (Gap-and-Island Analysis)

Problem
-------
For each customer, find consecutive calendar-day purchase streaks and the
longest streak. Source events can contain replayed order lines, so reduce them
to one customer/day before streak analysis.

Run:
    spark-submit daily/2026-12-29-consecutive-purchase-streaks.py

Requires PySpark 3.x. All data is generated in memory.
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DateType, DecimalType
)

spark = (SparkSession.builder
         .appName("ConsecutivePurchaseStreaks")
         .master("local[*]")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("purchase_date", DateType(), False),
    StructField("amount", DecimalType(10, 2), False),
])
rows = [
    ("O1", "C1", "2026-12-01", "40.00"),
    ("O2", "C1", "2026-12-02", "25.00"),
    ("O2", "C1", "2026-12-02", "25.00"),  # replayed line
    ("O3", "C1", "2026-12-04", "18.00"),
    ("O4", "C1", "2026-12-05", "32.00"),
    ("O5", "C1", "2026-12-06", "11.00"),
    ("O6", "C2", "2026-12-02", "15.00"),
    ("O7", "C2", "2026-12-03", "19.00"),
    ("O8", "C2", "2026-12-04", "21.00"),
    ("O9", "C3", "2026-12-01", "9.00"),
    ("O10", "C3", "2026-12-03", "12.00"),
]
raw = spark.createDataFrame(
    [(o, c, __import__("datetime").date.fromisoformat(d), a)
     for o, c, d, a in rows], schema
)

# Canonical grain: one row per customer and calendar date.
# order_id is intentionally not used as the streak key.
days = raw.select("customer_id", "purchase_date").dropDuplicates()

# Baseline: compare each date with the previous date, flag a new island,
# then cumulatively number islands within each customer.
w_order = Window.partitionBy("customer_id").orderBy("purchase_date")
w_running = w_order.rowsBetween(Window.unboundedPreceding, Window.currentRow)

baseline_labeled = (
    days
    .withColumn("previous_date", F.lag("purchase_date").over(w_order))
    .withColumn(
        "starts_island",
        F.when(
            F.col("previous_date").isNull()
            | (F.datediff("purchase_date", "previous_date") > 1),
            F.lit(1),
        ).otherwise(F.lit(0)),
    )
    .withColumn("island_id", F.sum("starts_island").over(w_running))
)

def summarize_islands(labeled):
    return (
        labeled.groupBy("customer_id", "island_id")
        .agg(
            F.min("purchase_date").alias("streak_start"),
            F.max("purchase_date").alias("streak_end"),
            F.count("*").alias("streak_days"),
        )
    )

baseline_islands = summarize_islands(baseline_labeled)

# Optimized alternative: after reducing to customer/day grain, subtract the
# per-customer row number from the epoch-day ordinal. Consecutive dates share
# the same key. This avoids the lag + cumulative-sum pair of window operators.
w_row = Window.partitionBy("customer_id").orderBy("purchase_date")
optimized_labeled = (
    days
    .withColumn("day_number", F.datediff("purchase_date", F.lit("1970-01-01")))
    .withColumn("rn", F.row_number().over(w_row))
    .withColumn("island_key", F.col("day_number") - F.col("rn"))
)
optimized_islands = (
    optimized_labeled.groupBy("customer_id", "island_key")
    .agg(
        F.min("purchase_date").alias("streak_start"),
        F.max("purchase_date").alias("streak_end"),
        F.count("*").alias("streak_days"),
    )
)

def longest_streak(islands):
    rank_window = Window.partitionBy("customer_id").orderBy(
        F.col("streak_days").desc(),
        F.col("streak_end").desc(),
        F.col("streak_start").desc(),
    )
    return (
        islands.withColumn("choice", F.row_number().over(rank_window))
        .filter(F.col("choice") == 1)
        .select("customer_id", "streak_start", "streak_end", "streak_days")
        .orderBy("customer_id")
    )

baseline_result = longest_streak(baseline_islands)
optimized_result = longest_streak(optimized_islands)

def as_tuples(df):
    return [
        (r.customer_id, str(r.streak_start), str(r.streak_end), r.streak_days)
        for r in df.collect()
    ]

expected = [
    ("C1", "2026-12-04", "2026-12-06", 3),
    ("C2", "2026-12-02", "2026-12-04", 3),
    ("C3", "2026-12-03", "2026-12-03", 1),
]
assert as_tuples(baseline_result) == expected, as_tuples(baseline_result)
assert as_tuples(optimized_result) == expected, as_tuples(optimized_result)

# Also verify every island, not only each customer's winner.
all_islands = sorted(
    (r.customer_id, str(r.streak_start), str(r.streak_end), r.streak_days)
    for r in optimized_islands.collect()
)
expected_islands = sorted([
    ("C1", "2026-12-01", "2026-12-02", 2),
    ("C1", "2026-12-04", "2026-12-06", 3),
    ("C2", "2026-12-02", "2026-12-04", 3),
    ("C3", "2026-12-01", "2026-12-01", 1),
    ("C3", "2026-12-03", "2026-12-03", 1),
])
assert all_islands == expected_islands, all_islands

print("Longest purchase streak per customer:")
baseline_result.show(truncate=False)
print("All consecutive-day islands:")
optimized_islands.orderBy("customer_id", "streak_start").show(truncate=False)
print("Baseline and optimized assertions passed.")

print("Optimized physical plan:")
optimized_result.explain("formatted")

# Optimization notes:
# 1) Deduplicate to the required customer/day grain before windowing; this
#    reduces rows and prevents multiple orders on one day breaking a streak.
# 2) Project only customer_id and purchase_date into the window pipeline.
# 3) Both approaches require customer-key repartitioning and ordering. The
#    row_number-minus-day-ordinal approach uses one labeling window rather
#    than lag plus a cumulative-sum window, but benchmark on representative data.
# 4) Do not cache this one-use intermediate by default. Persist only if reused
#    by multiple downstream actions and the saved recomputation outweighs cost.
# 5) This defines calendar-day streaks. For business-day streaks, join to a
#    governed business calendar and use its sequential business-day ordinal.
#
# Interview follow-ups:
# - How would you change the rule to allow one missing day in a streak?
# - How do you define streaks across time zones and daylight-saving changes?
# - What changes if the requirement is consecutive business days?
# - How would you handle late-arriving purchases that merge two existing islands?
# - When can the row_number/ordinal technique be less efficient than lag?
#
spark.stop()
