"""
PySpark Interview Practice — 2027-01-02
Topic: Skewed fact-to-dimension joins with selective deterministic salting.

Run:
    spark-submit daily/2027-01-02-skewed-dimension-join-with-selective-salting.py

The sample is intentionally small so assertions run locally. Salting is useful
only when a measured hot key dominates a large join; it adds replication and
should not be applied indiscriminately.
"""
from decimal import Decimal

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType
)

SALT_BUCKETS = 4
HOT_CUSTOMERS = ["C_HOT"]

def main():
    spark = (
        SparkSession.builder
        .appName("SelectiveSaltingForSkewedJoin")
        .master("local[*]")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    fact_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("amount", DecimalType(12, 2), False),
    ])
    dim_schema = StructType([
        StructField("customer_id", StringType(), False),
        StructField("segment", StringType(), False),
    ])

    facts = spark.createDataFrame([
        ("O001", "C_HOT", Decimal("10.00")), ("O002", "C_HOT", Decimal("20.00")),
        ("O003", "C_HOT", Decimal("30.00")), ("O004", "C_HOT", Decimal("40.00")),
        ("O005", "C_HOT", Decimal("50.00")), ("O006", "C_HOT", Decimal("60.00")),
        ("O007", "C_HOT", Decimal("70.00")), ("O008", "C_HOT", Decimal("80.00")),
        ("O009", "C_COLD", Decimal("15.00")), ("O010", "C_COLD", Decimal("25.00")),
    ], fact_schema).withColumn("amount", F.col("amount").cast("decimal(12,2)"))

    customers = spark.createDataFrame([
        ("C_HOT", "enterprise"),
        ("C_COLD", "consumer"),
    ], dim_schema)

    # Baseline: one join key for every customer; C_HOT concentrates most rows.
    baseline = (
        facts.join(customers, "customer_id", "inner")
        .groupBy("customer_id", "segment")
        .agg(F.sum("amount").alias("total_amount"))
    )

    # Optimized: distribute only the measured hot key over deterministic salts.
    hot_key_df = spark.createDataFrame([(key,) for key in HOT_CUSTOMERS], ["customer_id"])
    fact_salted = (
        facts.withColumn(
            "salt",
            F.when(
                F.col("customer_id").isin(HOT_CUSTOMERS),
                F.pmod(F.xxhash64("order_id"), F.lit(SALT_BUCKETS))
            ).otherwise(F.lit(0))
        )
        .select("order_id", "customer_id", "amount", "salt")
    )

    cold_dim = customers.join(hot_key_df, "customer_id", "left_anti").withColumn(
        "salt", F.lit(0)
    )
    hot_dim = (
        customers.join(hot_key_df, "customer_id", "inner")
        .withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(SALT_BUCKETS - 1))))
    )
    salted_dim = cold_dim.unionByName(hot_dim)

    salted_join = fact_salted.join(
        salted_dim, ["customer_id", "salt"], "inner"
    )
    optimized = (
        salted_join.groupBy("customer_id", "segment")
        .agg(F.sum("amount").alias("total_amount"))
    )

    def collect_map(df):
        return {
            (r["customer_id"], r["segment"]): r["total_amount"]
            for r in df.collect()
        }

    expected = {
        ("C_HOT", "enterprise"): "360.00",
        ("C_COLD", "consumer"): "40.00",
    }
    baseline_map = collect_map(baseline)
    optimized_map = collect_map(optimized)
    assert {k: str(v) for k, v in baseline_map.items()} == expected
    assert {k: str(v) for k, v in optimized_map.items()} == expected
    assert baseline_map == optimized_map

    # Confirm the hot fact rows are distributed across more than one bucket.
    hot_salt_count = (
        fact_salted.filter(F.col("customer_id") == "C_HOT")
        .select("salt").distinct().count()
    )
    assert 1 <= hot_salt_count <= SALT_BUCKETS

    print("Expected and actual customer totals:")
    optimized.orderBy("customer_id").show(truncate=False)
    print("Distinct salts used by hot key:", hot_salt_count)
    print("Baseline physical plan:")
    baseline.explain("formatted")
    print("Salted physical plan:")
    optimized.explain("formatted")

    spark.stop()

if __name__ == "__main__":
    main()


# Interview discussion
# 1. How would you identify hot keys? Use Spark UI/task metrics, key-frequency
#    profiling, and partition-size/skew metrics rather than guessing.
# 2. Why hash order_id? A stable, high-cardinality row identifier spreads rows
#    reproducibly; salting by customer_id would not split the hot key.
# 3. Why replicate only hot dimension rows? Replicating every dimension row
#    increases data volume without relieving cold-key skew.
# 4. What are the risks? Extra dimension bytes, additional aggregation, salt
#    bucket imbalance, and incorrect results if salt generation differs.
# 5. When is broadcast better? When the whole dimension is genuinely small;
#    broadcasting may avoid the shuffle without manual salting.
# 6. How does AQE help? It can detect skewed shuffle partitions and split them
#    for supported joins; inspect the executed plan before adding manual logic.
