"""
Daily PySpark Interview Practice — 2026-12-31
Topic: Customer basket similarity (Jaccard) without an item-level self-join.

Problem
-------
For each pair of customers, compare the distinct products in their completed
orders and calculate Jaccard similarity:
    |products_A intersect products_B| / |products_A union products_B|
Ignore cancelled orders and repeated product lines. Return pairs sharing at
least one product, ordered by similarity descending and customer IDs ascending.

Run:
    spark-submit daily/2026-12-31-customer-basket-jaccard-similarity.py

The example uses only in-memory DataFrames and is compatible with PySpark 3.x.
"""

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)


def build_inputs(spark):
    orders_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("status", StringType(), False),
    ])
    lines_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("quantity", IntegerType(), False),
    ])

    orders = spark.createDataFrame([
        ("O1", "C1", "COMPLETED"),
        ("O2", "C1", "COMPLETED"),
        ("O3", "C2", "COMPLETED"),
        ("O4", "C3", "COMPLETED"),
        ("O5", "C4", "CANCELLED"),
    ], orders_schema)

    lines = spark.createDataFrame([
        ("O1", "P1", 1), ("O1", "P2", 2), ("O1", "P2", 1),
        ("O2", "P3", 1),
        ("O3", "P1", 1), ("O3", "P2", 1), ("O3", "P4", 1),
        ("O4", "P2", 1), ("O4", "P3", 1), ("O4", "P5", 1),
        ("O5", "P1", 1),  # cancelled order must not affect C4
    ], lines_schema)
    return orders, lines


def customer_baskets(orders, lines):
    completed = orders.filter(F.col("status") == "COMPLETED").select(
        "order_id", "customer_id"
    )
    return (
        lines.select("order_id", "product_id")
        .join(completed, "order_id", "inner")
        .select("customer_id", "product_id")
        .dropDuplicates(["customer_id", "product_id"])
        .groupBy("customer_id")
        .agg(F.sort_array(F.collect_set("product_id")).alias("products"))
    )


def baseline_item_pair_join(orders, lines):
    """Readable baseline: expand each customer's basket to item-level pairs."""
    baskets = customer_baskets(orders, lines)
    a = baskets.select(
        F.col("customer_id").alias("customer_a"),
        F.explode("products").alias("product_id"),
    )
    b = baskets.select(
        F.col("customer_id").alias("customer_b"),
        F.explode("products").alias("product_id"),
    )
    shared = (
        a.join(b, "product_id")
        .filter(F.col("customer_a") < F.col("customer_b"))
        .groupBy("customer_a", "customer_b")
        .agg(F.countDistinct("product_id").alias("intersection_size"))
    )
    sizes = baskets.select(
        F.col("customer_id").alias("customer_a"),
        F.size("products").alias("size_a"),
    ).join(
        baskets.select(
            F.col("customer_id").alias("customer_b"),
            F.size("products").alias("size_b"),
        ),
        F.col("customer_a") < F.col("customer_b"),
        "inner",
    )
    return (
        shared.join(sizes, ["customer_a", "customer_b"])
        .withColumn(
            "union_size",
            F.col("size_a") + F.col("size_b") - F.col("intersection_size"),
        )
        .withColumn(
            "jaccard",
            F.col("intersection_size") / F.col("union_size"),
        )
        .select("customer_a", "customer_b", "intersection_size",
                "union_size", "jaccard")
    )


def optimized_array_solution(orders, lines):
    """
    Build one compact, sorted product array per customer, then compare each
    unordered customer pair once with native array_intersect/array_union.
    This avoids exploding both baskets into a many-to-many item join.
    """
    baskets = customer_baskets(orders, lines).select(
        "customer_id", "products", F.size("products").alias("basket_size")
    )
    a = baskets.alias("a")
    b = baskets.alias("b")
    pairs = a.join(
        b, F.col("a.customer_id") < F.col("b.customer_id"), "inner"
    )
    compared = pairs.select(
        F.col("a.customer_id").alias("customer_a"),
        F.col("b.customer_id").alias("customer_b"),
        F.size(F.array_intersect("a.products", "b.products")).alias(
            "intersection_size"
        ),
        F.size(F.array_union("a.products", "b.products")).alias("union_size"),
    )
    return (
        compared.filter(F.col("intersection_size") > 0)
        .withColumn(
            "jaccard",
            F.col("intersection_size") / F.col("union_size"),
        )
    )


def canonical_rows(df):
    return {
        (r.customer_a, r.customer_b): (
            r.intersection_size, r.union_size, round(r.jaccard, 6)
        )
        for r in df.collect()
    }


def main():
    spark = (
        SparkSession.builder
        .appName("CustomerBasketJaccardSimilarity")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    try:
        orders, lines = build_inputs(spark)
        baseline = baseline_item_pair_join(orders, lines)
        optimized = optimized_array_solution(orders, lines)

        expected = {
            ("C1", "C2"): (2, 4, 0.5),
            ("C1", "C3"): (2, 4, 0.5),
            ("C2", "C3"): (1, 5, 0.2),
        }
        assert canonical_rows(baseline) == expected
        assert canonical_rows(optimized) == expected
        assert canonical_rows(baseline) == canonical_rows(optimized)

        print("Optimized customer-pair Jaccard scores:")
        optimized.orderBy(
            F.desc("jaccard"), "customer_a", "customer_b"
        ).show(truncate=False)

        print("Optimized physical plan:")
        optimized.explain("formatted")
        print("All expected-result and equivalence assertions passed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()


# Interview discussion
# --------------------
# 1. Why deduplicate (customer_id, product_id) before computing basket sizes?
#    Jaccard is set-based; repeated order lines must not inflate either set.
# 2. What is the trade-off of collect_set? A very large basket creates a large
#    per-customer array; this approach is best when baskets fit comfortably in
#    executor memory and pair counts are manageable.
# 3. Why use customer_a < customer_b? It excludes self-comparisons and emits
#    each unordered pair exactly once.
# 4. How would you scale all-pairs comparisons? Apply candidate generation
#    (e.g. category/block keys or MinHash LSH) before exact verification.
# 5. Why is this not automatically faster? The customer-pair join remains
#    quadratic in customer count. Inspect the plan and benchmark representative
#    basket distributions rather than assuming array functions always win.
# 6. What if empty baskets are retained? Their union size is zero, so define
#    an explicit business policy instead of dividing by zero.
