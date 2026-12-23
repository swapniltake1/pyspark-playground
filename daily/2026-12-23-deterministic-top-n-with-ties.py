"""
Daily PySpark Interview Practice — 2026-12-23
Topic: Deterministic Top-N per Group, Including Ties

PROBLEM
For each branch, report the top two products by net settled sales. Include every
product tied at the cutoff. Source files can replay transaction lines, so keep
the latest ingested version of each line before aggregating. Exclude cancelled
lines and quarantine rows with missing product IDs.

Run:
    spark-submit daily/2026-12-23-deterministic-top-n-with-ties.py

Compatible with PySpark 3.3+.
"""

from decimal import Decimal

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType
)


def build_inputs(spark):
    schema = StructType([
        StructField("branch_id", StringType(), False),
        StructField("line_id", StringType(), False),
        StructField("product_id", StringType(), True),
        StructField("net_amount", DecimalType(12, 2), True),
        StructField("line_status", StringType(), False),
        StructField("ingested_at", StringType(), False),
    ])

    rows = [
        ("A", "L1", "P1", Decimal("300.00"), "SETTLED", "2026-12-22 10:01:00"),
        ("A", "L2", "P1", Decimal("180.00"), "SETTLED", "2026-12-22 10:02:00"),
        # Replay/update of L2: latest ingested version must win.
        ("A", "L2", "P1", Decimal("200.00"), "SETTLED", "2026-12-22 10:05:00"),
        ("A", "L3", "P2", Decimal("400.00"), "SETTLED", "2026-12-22 10:03:00"),
        ("A", "L4", "P3", Decimal("400.00"), "SETTLED", "2026-12-22 10:04:00"),
        ("A", "L5", "P4", Decimal("100.00"), "SETTLED", "2026-12-22 10:06:00"),
        ("A", "L6", "P9", Decimal("999.00"), "CANCELLED", "2026-12-22 10:07:00"),
        ("A", "L7", None, Decimal("750.00"), "SETTLED", "2026-12-22 10:08:00"),
        ("B", "L8", "P1", Decimal("300.00"), "SETTLED", "2026-12-22 11:01:00"),
        ("B", "L9", "P2", Decimal("300.00"), "SETTLED", "2026-12-22 11:02:00"),
        ("B", "L10", "P2", Decimal("-50.00"), "SETTLED", "2026-12-22 11:03:00"),
        ("B", "L11", "P3", Decimal("200.00"), "SETTLED", "2026-12-22 11:04:00"),
    ]
    return spark.createDataFrame(rows, schema)


def prepare_lines(lines):
    """Canonicalize replays, then keep only valid settled product lines."""
    latest_line = (
        Window.partitionBy("line_id")
        .orderBy(F.col("ingested_at").desc())
    )

    return (
        lines
        .withColumn("_rn", F.row_number().over(latest_line))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def baseline_solution(lines, top_n=2):
    # Straightforward implementation: canonicalize, filter, aggregate, rank.
    canonical = prepare_lines(lines)
    product_sales = (
        canonical
        .filter(
            (F.col("line_status") == "SETTLED")
            & F.col("product_id").isNotNull()
            & F.col("net_amount").isNotNull()
        )
        .groupBy("branch_id", "product_id")
        .agg(F.sum("net_amount").alias("net_sales"))
    )

    by_sales = Window.partitionBy("branch_id").orderBy(F.col("net_sales").desc())
    return (
        product_sales
        .withColumn("sales_rank", F.dense_rank().over(by_sales))
        .filter(F.col("sales_rank") <= top_n)
        .orderBy("branch_id", "sales_rank", "product_id")
    )


def optimized_solution(lines, top_n=2):
    # Narrow the row before the replay window and subsequent aggregation.
    # The window still needs line_id + ingested_at for deterministic replay choice.
    narrow = lines.select(
        "branch_id", "line_id", "product_id",
        "net_amount", "line_status", "ingested_at"
    )

    latest_line = (
        Window.partitionBy("line_id")
        .orderBy(F.col("ingested_at").desc())
    )

    canonical_valid = (
        narrow
        .withColumn("_rn", F.row_number().over(latest_line))
        .filter(F.col("_rn") == 1)
        .filter(
            (F.col("line_status") == "SETTLED")
            & F.col("product_id").isNotNull()
            & F.col("net_amount").isNotNull()
        )
        .select("branch_id", "product_id", "net_amount")
    )

    # Aggregate first: the ranking window processes one row per branch/product,
    # not every transaction line.
    product_sales = (
        canonical_valid
        .groupBy("branch_id", "product_id")
        .agg(F.sum("net_amount").alias("net_sales"))
    )

    by_sales = Window.partitionBy("branch_id").orderBy(F.col("net_sales").desc())
    return (
        product_sales
        .withColumn("sales_rank", F.dense_rank().over(by_sales))
        .filter(F.col("sales_rank") <= top_n)
        .orderBy("branch_id", "sales_rank", "product_id")
    )


def as_tuples(df):
    return [
        (r["branch_id"], r["product_id"], str(r["net_sales"]), r["sales_rank"])
        for r in df.collect()
    ]


def main():
    spark = (
        SparkSession.builder
        .appName("DeterministicTopNWithTies")
        .master("local[*]")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    lines = build_inputs(spark)
    baseline = baseline_solution(lines)
    optimized = optimized_solution(lines)

    expected = [
        ("A", "P1", "500.00", 1),
        ("A", "P2", Decimal("400.00"), 2),
        ("A", "P3", Decimal("400.00"), 2),
        ("B", "P1", Decimal("300.00"), 1),
        ("B", "P2", "250.00", 2),
    ]

    actual_baseline = as_tuples(baseline)
    actual_optimized = as_tuples(optimized)

    assert actual_baseline == expected, actual_baseline
    assert actual_optimized == expected, actual_optimized
    assert actual_baseline == actual_optimized

    print("Top-N products per branch (ties included):")
    optimized.show(truncate=False)
    print("All assertions passed.")

    print("\nPhysical plan:")
    optimized.explain("formatted")

    spark.stop()


if __name__ == "__main__":
    main()


"""
EXPECTED OUTPUT
+---------+----------+---------+----------+
|branch_id|product_id|net_sales|sales_rank|
+---------+----------+---------+----------+
|A        |P1        |500.00   |1         |
|A        |P2        |400.00   |2         |
|A        |P3        |400.00   |2         |
|B        |P1        |300.00   |1         |
|B        |P2        |250.00   |2         |
+---------+----------+---------+----------+

TRANSFORMATION NOTES
1. Replay handling: row_number over line_id chooses the most recently ingested
   copy. A stable source sequence/LSN should be a final tie-breaker if timestamps
   can collide; ingestion time alone is not a universal ordering guarantee.
2. Filtering: cancelled, null-product, and null-amount rows do not contribute.
   In production, write invalid rows to a quarantine output rather than silently
   dropping them.
3. Aggregation: sum net_amount by branch/product. DecimalType preserves currency
   arithmetic; avoid converting financial amounts to double.
4. Ranking: dense_rank keeps all products tied at the Nth sales value. Use
   row_number with a deterministic secondary sort when the requirement is
   exactly N products, even if that splits ties.

OPTIMIZATION DISCUSSION
- Project only required columns before expensive exchanges/windows.
- Filter rows as early as business semantics allow. Here, filtering status and
  null business keys before replay selection is safe only if every version of a
  line shares the same business key/status semantics. If updates can change
  status or product_id, canonicalize first as the baseline does.
- Aggregate to branch/product grain before ranking; this reduces rows entering
  the second window.
- Do not blindly repartition or broadcast. Inspect the formatted physical plan
  and Spark UI. AQE can coalesce shuffle partitions and adapt eligible joins.
- The optimized example deliberately preserves replay semantics by applying
  replay selection before filtering. For a production source with a reliable
  version/LSN, consider upstream compaction or source-side deduplication.

INTERVIEW FOLLOW-UPS
1. Why is dense_rank different from rank and row_number at a tie boundary?
2. How would you make replay ordering deterministic when ingested_at ties?
3. What changes if product_id or line_status can change between CDC versions?
4. How would you scale this when one branch dominates the data distribution?
5. When would you persist the canonicalized line set, and how would you unpersist?
6. How can you validate that the optimized plan actually reduces shuffle volume?
"""
