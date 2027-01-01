"""
Daily PySpark interview practice — 2027-01-01
Topic: Bounded monthly pivot vs conditional aggregation.

Problem
--------
Produce one row per region with Jan/Feb revenue columns for each product
category. Keep the output schema stable, reject unsupported months and null
amounts, and avoid Spark's eager distinct-value discovery during pivot.

Run:
    spark-submit daily/2027-01-01-monthly-sales-pivot-with-conditional-aggregation.py
"""

from decimal import Decimal

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType
)

spark = (
    SparkSession.builder
    .appName("MonthlySalesPivotInterview")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("sale_id", StringType(), False),
    StructField("region", StringType(), True),
    StructField("category", StringType(), True),
    StructField("month", StringType(), True),
    StructField("revenue", DecimalType(12, 2), True),
])

rows = [
    ("S01", "East", "Books", "Jan",  Decimal("100.00")),
    ("S02", "East", "Games", "Jan",   Decimal("50.00")),
    ("S03", "East", "Books", "Feb",   Decimal("80.00")),
    ("S04", "West", "Books", "Jan",   Decimal("40.00")),
    ("S05", "West", "Games", "Feb",   Decimal("70.00")),
    ("S06", "West", "Games", "Jan",   Decimal("30.00")),
    ("S07", "East", "Books", "Jan",   Decimal("25.00")),
    ("S08", "East", "Games", "Mar",   Decimal("99.00")),  # unsupported month
    ("S09", "West", "Books", "Feb",    None),    # invalid amount
]
raw = spark.createDataFrame(rows, schema)

# Keep bad rows observable rather than silently folding them into the report.
valid = raw.filter(
    F.col("region").isNotNull()
    & F.col("category").isNotNull()
    & F.col("month").isin("Jan", "Feb")
    & F.col("revenue").isNotNull()
)
quarantine = raw.filter(
    F.col("region").isNull()
    | F.col("category").isNull()
    | ~F.coalesce(F.col("month").isin("Jan", "Feb"), F.lit(False))
    | F.col("revenue").isNull()
)

# Baseline: explicit pivot values prevent Spark from first discovering
# distinct month values and guarantee a stable Jan/Feb output schema.
baseline = (
    valid.groupBy("region", "category")
    .pivot("month", ["Jan", "Feb"])
    .agg(F.sum("revenue"))
    .fillna(0, subset=["Jan", "Feb"])
    .orderBy("region", "category")
)

# Optimized alternative: conditional aggregation avoids the pivot operator.
# It is useful when the output columns are known and few. It still requires
# a grouped aggregation shuffle; it is not automatically faster in every plan.
optimized = (
    valid.groupBy("region", "category")
    .agg(
        F.coalesce(
            F.sum(F.when(F.col("month") == "Jan", F.col("revenue"))),
            F.lit(0).cast("decimal(22,2)")
        ).alias("Jan"),
        F.coalesce(
            F.sum(F.when(F.col("month") == "Feb", F.col("revenue"))),
            F.lit(0).cast("decimal(22,2)")
        ).alias("Feb"),
    )
    .orderBy("region", "category")
)

def canonical(df):
    return [
        (r["region"], r["category"], str(r["Jan"]), str(r["Feb"]))
        for r in df.collect()
    ]

expected = [
    ("East", "Books", "125.00", Decimal("80.00")),
    ("East", "Games", Decimal("50.00"), "0.00"),
    ("West", "Books", Decimal("40.00"), "0.00"),
    ("West", "Games", Decimal("30.00"), Decimal("70.00")),
]

assert canonical(baseline) == expected, canonical(baseline)
assert canonical(optimized) == expected, canonical(optimized)
assert canonical(baseline) == canonical(optimized)
assert quarantine.count() == 2

print("Baseline pivot:")
baseline.show(truncate=False)
print("Conditional aggregation:")
optimized.show(truncate=False)
print("Quarantined rows:")
quarantine.orderBy("sale_id").show(truncate=False)

print("Baseline physical plan:")
baseline.explain("formatted")
print("Optimized physical plan:")
optimized.explain("formatted")

spark.stop()

"""
Transformation and optimization notes
-------------------------------------
1. Filter into valid and quarantine streams so invalid business records remain
   measurable and can be written to a separate sink in production.
2. Supplying pivot values explicitly prevents a distinct-month discovery job
   and fixes the output contract even when a month is absent in a batch.
3. Conditional aggregation is a practical alternative for a small, fixed set
   of output columns. Both approaches aggregate by (region, category), so
   both can shuffle. Inspect the physical plan and benchmark representative
   data instead of assuming conditional aggregation always wins.
4. Avoid pivoting on high-cardinality or unbounded values: it can create a
   very wide schema and excessive driver/planner metadata.
5. For large input, project only grouping, pivot, and measure columns before
   aggregation. Tune shuffle partitions and use AQE based on cluster metrics;
   do not cache this one-use input without evidence of reuse.

Interview follow-ups
--------------------
- Why can pivot without an explicit value list trigger an extra job?
- How do you handle a new month without breaking downstream consumers?
- When would you use cube/rollup rather than pivot?
- Why does conditional aggregation still involve a shuffle?
- How would you write the result as partitioned Parquet while avoiding
  small files and high-cardinality partition keys?
- How would you preserve DecimalType precision in downstream BI tables?
"""
