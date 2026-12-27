"""
Daily PySpark Interview Practice — 2026-12-27
Topic: Cohort Retention & Calendar-Complete Metrics

Problem
-------
For each customer's first purchase month, calculate monthly active customers
and retention by cohort age. Months with zero activity must still appear.
Cancelled/refunded orders are excluded; duplicate source deliveries are removed.

Run:
    spark-submit daily/2026-12-27-cohort-retention-calendar-completion.py

Compatible with PySpark 3.x. Uses only in-memory DataFrames.
"""

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, DateType, DecimalType
)
from datetime import date
from decimal import Decimal

spark = SparkSession.builder.appName("cohort-retention").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")

orders_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("order_date", DateType(), False),
    StructField("status", StringType(), False),
    StructField("amount", DecimalType(12, 2), False),
])
orders = spark.createDataFrame([
    ("O1", "C1", date(2026, 1, 5), "COMPLETED",  Decimal("100.00")),
    ("O1", "C1", date(2026, 1, 5), "COMPLETED",  "100.00"),  # replay
    ("O2", "C1", date(2026, 2, 8), "COMPLETED",   Decimal("40.00")),
    ("O3", "C1", date(2026, 3, 2), "REFUNDED",    Decimal("25.00")),
    ("O4", "C2", date(2026, 1, 9), "COMPLETED",   Decimal("60.00")),
    ("O5", "C2", date(2026, 3, 9), "COMPLETED",   Decimal("30.00")),
    ("O6", "C3", date(2026, 2, 3), "COMPLETED",   Decimal("80.00")),
    ("O7", "C4", date(2026, 3, 4), "CANCELLED",   Decimal("15.00")),
], schema=orders_schema)

# Canonicalize at the business-event grain before cohort assignment.
# In production, use a source version/ingestion timestamp for deterministic
# winner selection when duplicate order IDs can contain conflicting payloads.
canonical = orders.dropDuplicates(["order_id"])
eligible = canonical.filter(F.col("status") == "COMPLETED").select(
    "order_id", "customer_id", "order_date"
)

customer_first = eligible.groupBy("customer_id").agg(
    F.min("order_date").alias("first_order_date")
).withColumn(
    "cohort_month", F.trunc("first_order_date", "month")
)

activity = eligible.join(
    customer_first.select("customer_id", "cohort_month"), "customer_id"
).select(
    "customer_id", "cohort_month",
    F.trunc("order_date", "month").alias("activity_month")
).dropDuplicates(["customer_id", "cohort_month", "activity_month"])

# Baseline: build all cohort-month combinations, then left join activity.
cohort_sizes = customer_first.groupBy("cohort_month").agg(
    F.countDistinct("customer_id").alias("cohort_size")
)
bounds = activity.agg(
    F.min("activity_month").alias("min_month"),
    F.max("activity_month").alias("max_month")
).first()
months = spark.createDataFrame(
    [(bounds["min_month"], bounds["max_month"])],
    ["min_month", "max_month"]
).select(
    F.explode(F.sequence(
        F.trunc("min_month", "month"),
        F.trunc("max_month", "month"),
        F.expr("interval 1 month")
    )).alias("activity_month")
)

grid = cohort_sizes.crossJoin(months).filter(
    F.col("activity_month") >= F.col("cohort_month")
)
active_counts = activity.groupBy("cohort_month", "activity_month").agg(
    F.countDistinct("customer_id").alias("active_customers")
)
baseline = grid.join(
    active_counts, ["cohort_month", "activity_month"], "left"
).fillna({"active_customers": 0}).withColumn(
    "cohort_age",
    F.months_between("activity_month", "cohort_month").cast("int")
).withColumn(
    "retention_pct",
    F.round(F.col("active_customers") * 100.0 / F.col("cohort_size"), 2)
)

# Optimized: count distinct customer-month activity once, then broadcast the
# small cohort-size dimension into the completed grid. Keep only needed columns.
# For large cohort counts, replace crossJoin with a bounded calendar/cohort
# range join and validate the resulting grid cardinality.
optimized_counts = activity.groupBy("cohort_month", "activity_month").agg(
    F.count("*").alias("active_customers")
)
optimized = grid.select("cohort_month", "activity_month").join(
    F.broadcast(cohort_sizes), "cohort_month"
).join(
    optimized_counts, ["cohort_month", "activity_month"], "left"
).fillna({"active_customers": 0}).withColumn(
    "cohort_age",
    F.months_between("activity_month", "cohort_month").cast("int")
).withColumn(
    "retention_pct",
    F.round(F.col("active_customers") * 100.0 / F.col("cohort_size"), 2)
)

# Expected active customer counts:
# Jan cohort: Jan=2, Feb=1, Mar=1; Feb cohort: Feb=1, Mar=1.
expected = {
    ("2026-01-01", "2026-01-01"): (2, 2, 100.0),
    ("2026-01-01", "2026-02-01"): (2, 1, 50.0),
    ("2026-01-01", "2026-03-01"): (2, 1, 50.0),
    ("2026-02-01", "2026-02-01"): (1, 1, 100.0),
    ("2026-02-01", "2026-03-01"): (1, 1, 100.0),
}
actual = {
    (r.cohort_month.strftime("%Y-%m-%d"),
     r.activity_month.strftime("%Y-%m-%d")):
    (r.cohort_size, r.active_customers, r.retention_pct)
    for r in baseline.collect()
}
assert actual == expected, (actual, expected)

optimized_actual = {
    (r.cohort_month, r.activity_month, r.cohort_size,
     r.active_customers, r.retention_pct)
    for r in optimized.collect()
}
baseline_actual = {
    (r.cohort_month, r.activity_month, r.cohort_size,
     r.active_customers, r.retention_pct)
    for r in baseline.collect()
}
assert optimized_actual == baseline_actual

print("Cohort retention results:")
baseline.orderBy("cohort_month", "activity_month").show(truncate=False)
print("All cohort-retention assertions passed.")

# Optimization notes:
# - Deduplicate before counting to avoid replay inflation.
# - Reduce activity to one row per customer/month before aggregation.
# - Broadcast only genuinely small dimensions; verify with explain("formatted").
# - The grid cross join is intentional but grows as cohort_count * month_count.
# - Cache customer_first/activity only if reused by multiple downstream actions;
#   materialize once and unpersist when finished.
baseline.explain("formatted")
optimized.explain("formatted")

# Interview follow-ups:
# 1. How would you handle late-arriving orders that change a customer's cohort?
# 2. Why count distinct customers at the customer-month grain?
# 3. How would you scale calendar completion for thousands of cohorts?
# 4. How do refunds, cancellations, and partial refunds alter cohort definitions?
# 5. When is a broadcast hint unsafe, and how would AQE affect the join plan?
# 6. How would you incrementally recompute only impacted cohorts?

spark.stop()
