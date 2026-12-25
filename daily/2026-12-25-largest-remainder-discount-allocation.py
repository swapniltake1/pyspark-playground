"""
Daily PySpark Interview Practice — 2026-12-25
Topic: Exact proportional allocation of order-level discounts (largest remainder).

Problem
-------
Allocate an order-level discount to its lines in proportion to gross line value.
Every allocated amount must be an integer number of cents, allocations must sum
exactly to the order discount, and ties must be deterministic. Orders with a
positive discount but no positive gross basis are quarantined.

Run:
    spark-submit daily/2026-12-25-largest-remainder-discount-allocation.py

Compatible with PySpark 3.x.
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType
)


def build_inputs(spark):
    line_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("line_id", StringType(), False),
        StructField("gross_cents", LongType(), False),
    ])
    discount_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("discount_cents", LongType(), False),
    ])

    lines = spark.createDataFrame([
        ("O1", "L1", 1000), ("O1", "L2", 2000), ("O1", "L3", 3000),
        ("O2", "L1", 1000), ("O2", "L2", 1000),
        ("O3", "L1", 0), ("O3", "L2", 0),
    ], line_schema)
    discounts = spark.createDataFrame([
        ("O1", 1001), ("O2", 1), ("O3", 100),
    ], discount_schema)
    return lines, discounts


def baseline(lines, discounts):
    """Readable baseline: aggregate order totals, join, then rank remainders."""
    totals = lines.groupBy("order_id").agg(
        F.sum("gross_cents").alias("order_gross_cents")
    )
    joined = (lines.join(discounts, "order_id", "inner")
              .join(totals, "order_id", "inner"))

    valid = joined.filter(
        (F.col("order_gross_cents") > 0) &
        (F.col("discount_cents") >= 0) &
        (F.col("gross_cents") >= 0)
    )
    invalid = joined.filter(
        (F.col("order_gross_cents") <= 0) |
        (F.col("discount_cents") < 0) |
        (F.col("gross_cents") < 0)
    )

    # Integer division and modulo keep the allocation arithmetic exact.
    numerator = F.col("discount_cents") * F.col("gross_cents")
    prepared = (valid
        .withColumn("base_cents", F.floor(
            numerator / F.col("order_gross_cents")
        ).cast("long"))
        .withColumn("remainder_numerator",
                    F.pmod(numerator, F.col("order_gross_cents"))))

    allocation_window = Window.partitionBy("order_id").orderBy(
        F.col("remainder_numerator").desc(), F.col("line_id").asc()
    )
    order_window = Window.partitionBy("order_id")
    ranked = (prepared
        .withColumn("remainder_rank", F.row_number().over(allocation_window))
        .withColumn("leftover_cents",
                    F.col("discount_cents") -
                    F.sum("base_cents").over(order_window)))
    allocated = ranked.withColumn(
        "allocated_discount_cents",
        F.col("base_cents") +
        F.when(F.col("remainder_rank") <= F.col("leftover_cents"), 1)
         .otherwise(0)
    )
    return allocated, invalid


def optimized(lines, discounts):
    """
    Narrow projection and one windowed total avoid a separate groupBy result
    and totals join. The remaining ranking window is required to distribute
    leftover cents deterministically.
    """
    narrow = lines.select("order_id", "line_id", "gross_cents").join(
        discounts.select("order_id", "discount_cents"), "order_id", "inner"
    )
    total_window = Window.partitionBy("order_id")
    with_total = narrow.withColumn(
        "order_gross_cents", F.sum("gross_cents").over(total_window)
    )

    invalid = with_total.filter(
        (F.col("order_gross_cents") <= 0) |
        (F.col("discount_cents") < 0) |
        (F.col("gross_cents") < 0)
    )
    valid = with_total.filter(
        (F.col("order_gross_cents") > 0) &
        (F.col("discount_cents") >= 0) &
        (F.col("gross_cents") >= 0)
    )

    numerator = F.col("discount_cents") * F.col("gross_cents")
    prepared = (valid
        .withColumn("base_cents", F.floor(
            numerator / F.col("order_gross_cents")
        ).cast("long"))
        .withColumn("remainder_numerator",
                    F.pmod(numerator, F.col("order_gross_cents"))))

    order_window = Window.partitionBy("order_id")
    rank_window = Window.partitionBy("order_id").orderBy(
        F.col("remainder_numerator").desc(), F.col("line_id").asc()
    )
    allocated = (prepared
        .withColumn("remainder_rank", F.row_number().over(rank_window))
        .withColumn("leftover_cents",
                    F.col("discount_cents") -
                    F.sum("base_cents").over(order_window))
        .withColumn("allocated_discount_cents",
                    F.col("base_cents") +
                    F.when(F.col("remainder_rank") <= F.col("leftover_cents"), 1)
                     .otherwise(0)))
    return allocated, invalid


def allocation_map(df):
    return {
        (r.order_id, r.line_id): r.allocated_discount_cents
        for r in df.select(
            "order_id", "line_id", "allocated_discount_cents"
        ).collect()
    }


def main():
    spark = (SparkSession.builder
             .appName("LargestRemainderDiscountAllocation")
             .master("local[*]")
             .getOrCreate())
    spark.conf.set("spark.sql.adaptive.enabled", "true")

    lines, discounts = build_inputs(spark)
    baseline_df, baseline_invalid = baseline(lines, discounts)
    optimized_df, optimized_invalid = optimized(lines, discounts)

    expected = {
        ("O1", "L1"): 167,
        ("O1", "L2"): 334,
        ("O1", "L3"): 500,
        ("O2", "L1"): 1,
        ("O2", "L2"): 0,
    }
    assert allocation_map(baseline_df) == expected
    assert allocation_map(optimized_df) == expected
    assert baseline_invalid.select("order_id").distinct().collect()[0][0] == "O3"
    assert optimized_invalid.select("order_id").distinct().collect()[0][0] == "O3"

    # Reconciliation: allocated cents equal the source discount for every valid order.
    reconciliation = (optimized_df.groupBy("order_id").agg(
        F.sum("allocated_discount_cents").alias("allocated")
    ).join(discounts, "order_id"))
    assert all(
        r.allocated == r.discount_cents
        for r in reconciliation.collect()
    )

    print("Allocated discounts (cents):")
    optimized_df.select(
        "order_id", "line_id", "gross_cents", "allocated_discount_cents"
    ).orderBy("order_id", "line_id").show()
    print("Quarantined orders:")
    optimized_invalid.select("order_id").distinct().show()

    print("Optimized physical plan:")
    optimized_df.explain("formatted")

    # Interview prompts:
    # 1. Why can independently rounding each line violate order-level totals?
    # 2. Why use integer cents and modulo instead of floating-point fractions?
    # 3. How would returns/negative lines and discounts greater than gross be handled?
    # 4. What changes if line_id is not unique within an order?
    # 5. When could the extra window sort cost outweigh eliminating the totals join?
    # 6. How would you persist the allocation for idempotent downstream accounting?

    spark.stop()


if __name__ == "__main__":
    main()
