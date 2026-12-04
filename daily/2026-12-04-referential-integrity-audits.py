"""
PySpark Interview Practice — Referential Integrity Audits
Date: 2026-12-04

Problem
-------
Validate a sales fact table against a customer dimension:
1. Identify fact rows with missing or unknown customer keys.
2. Detect duplicate keys in the dimension before enrichment.
3. Produce a safe enriched fact without multiplying rows.
4. Compare a straightforward join-based audit with a projected,
   broadcast-assisted implementation for a genuinely small dimension.

Run:
    spark-submit daily/2026-12-04-referential-integrity-audits.py

The script uses deterministic in-memory DataFrames and only PySpark APIs.
"""

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)


def build_inputs(spark):
    facts_schema = StructType([
        StructField("sale_id", StringType(), False),
        StructField("customer_id", StringType(), True),
        StructField("amount", DoubleType(), False),
    ])
    customers_schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("customer_name", StringType(), True),
        StructField("segment", StringType(), True),
    ])

    facts = spark.createDataFrame([
        ("S100", "C01", 120.0),
        ("S101", "C02", 80.0),
        ("S102", "C99", 45.0),   # unknown customer
        ("S103", None, 30.0),    # missing key
        ("S104", "C03", 210.0),
        ("S105", "C02", 55.0),
    ], facts_schema)

    customers = spark.createDataFrame([
        ("C01", "Asha", "Gold"),
        ("C02", "Ravi", "Silver"),
        ("C03", "Meera", "Gold"),
        ("C03", "Meera Duplicate", "Gold"),  # duplicate business key
        (None, "Invalid Row", "Bronze"),
    ], customers_schema)
    return facts, customers


def baseline_audit(facts, customers):
    """Readable baseline: classify key problems and audit dimension keys."""
    valid_dimension = customers.filter(F.col("customer_id").isNotNull())
    duplicate_keys = (
        valid_dimension.groupBy("customer_id")
        .count()
        .filter(F.col("count") > 1)
        .select("customer_id")
    )

    # Exclude ambiguous dimension keys from enrichment; otherwise a join
    # would fan out fact rows and produce incorrect revenue totals.
    safe_dimension = valid_dimension.join(
        duplicate_keys, "customer_id", "left_anti"
    )

    classified = (
        facts.join(
            safe_dimension.select("customer_id").distinct(),
            "customer_id", "left"
        )
        .withColumn(
            "key_status",
            F.when(F.col("customer_id").isNull(), "MISSING_KEY")
             .when(F.col("customer_id").isNotNull() &
                   F.col("customer_id").isNull(), "UNKNOWN_KEY")
             .otherwise("MATCHED")
        )
    )

    # A left join with a renamed marker distinguishes unknown keys from
    # null keys without relying on a nullable dimension attribute.
    key_lookup = safe_dimension.select(
        "customer_id", F.lit(1).alias("_dimension_match")
    )
    classified = (
        facts.join(key_lookup, "customer_id", "left")
        .withColumn(
            "key_status",
            F.when(F.col("customer_id").isNull(), "MISSING_KEY")
             .when(F.col("_dimension_match").isNull(), "UNKNOWN_OR_AMBIGUOUS")
             .otherwise("MATCHED")
        )
        .drop("_dimension_match")
    )
    enriched = (
        classified.filter(F.col("key_status") == "MATCHED")
        .join(safe_dimension, "customer_id", "inner")
    )
    return duplicate_keys, classified, enriched


def optimized_audit(facts, customers):
    """
    Optimized path:
    - project only columns needed for validation/enrichment;
    - aggregate duplicate keys once;
    - broadcast the small duplicate-key set and safe dimension;
    - use left_anti for ambiguous dimension keys.
    """
    dim = customers.select("customer_id", "customer_name", "segment")
    non_null_dim = dim.filter(F.col("customer_id").isNotNull())

    duplicate_keys = (
        non_null_dim.groupBy("customer_id")
        .agg(F.count(F.lit(1)).alias("key_count"))
        .filter(F.col("key_count") > 1)
        .select("customer_id")
    )
    safe_dim = non_null_dim.join(
        F.broadcast(duplicate_keys), "customer_id", "left_anti"
    )

    marker = F.broadcast(
        safe_dim.select("customer_id").distinct()
        .withColumn("_matched", F.lit(True))
    )
    classified = (
        facts.select("sale_id", "customer_id", "amount")
        .join(marker, "customer_id", "left")
        .withColumn(
            "key_status",
            F.when(F.col("customer_id").isNull(), "MISSING_KEY")
             .when(F.col("_matched").isNull(), "UNKNOWN_OR_AMBIGUOUS")
             .otherwise("MATCHED")
        )
        .drop("_matched")
    )
    enriched = (
        classified.filter(F.col("key_status") == "MATCHED")
        .join(F.broadcast(safe_dim), "customer_id", "inner")
    )
    return duplicate_keys, classified, enriched


def collect_status(df):
    return {
        row["key_status"]: row["count"]
        for row in df.groupBy("key_status").count().collect()
    }


def main():
    spark = (
        SparkSession.builder
        .appName("ReferentialIntegrityAudits")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    facts, customers = build_inputs(spark)
    dup_b, audit_b, enriched_b = baseline_audit(facts, customers)
    dup_o, audit_o, enriched_o = optimized_audit(facts, customers)

    expected_status = {
        "MATCHED": 3,
        "UNKNOWN_OR_AMBIGUOUS": 2,
        "MISSING_KEY": 1,
    }
    assert collect_status(audit_b) == expected_status
    assert collect_status(audit_o) == expected_status

    assert {r.customer_id for r in dup_b.collect()} == {"C03"}
    assert {r.customer_id for r in dup_o.collect()} == {"C03"}

    # Safe enrichment must preserve only unambiguous matches and never fan out.
    assert enriched_b.count() == 3
    assert enriched_o.count() == 3
    assert enriched_b.select("sale_id").distinct().count() == 3
    assert enriched_o.select("sale_id").distinct().count() == 3

    baseline_rows = {
        (r.sale_id, r.customer_id, r.customer_name, r.segment)
        for r in enriched_b.collect()
    }
    optimized_rows = {
        (r.sale_id, r.customer_id, r.customer_name, r.segment)
        for r in enriched_o.collect()
    }
    assert baseline_rows == optimized_rows

    print("Dimension duplicate keys:")
    dup_o.show(truncate=False)
    print("Fact key audit:")
    audit_o.orderBy("sale_id").show(truncate=False)
    print("Safe enriched facts:")
    enriched_o.orderBy("sale_id").show(truncate=False)
    print("Status counts:", expected_status)
    print("All referential-integrity assertions passed.")

    # Inspect plans when discussing broadcast and shuffle behavior.
    enriched_o.explain("formatted")
    spark.stop()


if __name__ == "__main__":
    main()


# Interview notes
# ---------------
# Transformations:
# - groupBy/count detects dimension keys that violate uniqueness.
# - left_anti removes ambiguous keys from the dimension.
# - left join plus a non-null marker classifies missing/unknown references.
# - inner join enriches only rows with a valid, unique dimension match.
#
# Optimization:
# - Narrow projection reduces data shuffled and broadcast.
# - Broadcast is appropriate only when the projected lookup safely fits
#   executor memory; otherwise let AQE/optimizer choose a join strategy.
# - Avoid distinct() as a way to hide duplicate dimension keys: it can mask
#   conflicting attribute values and does not define a survivorship rule.
# - For large dimensions, persist only if reused across multiple actions and
#   unpersist after the pipeline; inspect explain("formatted") and Spark UI.
#
# Follow-up questions:
# 1. How would you quarantine duplicate dimension records with all source IDs?
# 2. How would null-safe equality (<=>) change matching semantics?
# 3. When can a broadcast hint hurt performance or cause executor OOM?
# 4. How would you enforce uniqueness transactionally in a Delta dimension?
# 5. How would you monitor orphan-key rate by source system and load date?
