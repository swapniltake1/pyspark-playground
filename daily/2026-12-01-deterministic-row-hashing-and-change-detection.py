"""
Daily PySpark Interview Practice — 2026-12-01
Topic: Deterministic Row Hashing & Snapshot Change Detection

Problem
-------
Compare an incoming customer snapshot with the current snapshot and classify
each business key as INSERT, UPDATE, UNCHANGED, or DELETE.

Real pipelines often compare wide records. This exercise demonstrates:
1. A readable baseline using null-safe, column-by-column comparisons.
2. A narrow optimized path that hashes a canonical representation of each row.
3. The importance of normalization, explicit null serialization, unique keys,
   deterministic field ordering, and hash-collision trade-offs.

Run
---
    spark-submit daily/2026-12-01-deterministic-row-hashing-and-change-detection.py

Compatible with PySpark 3.x. No external data or libraries are required.
"""

from decimal import Decimal

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DecimalType,
)


STRING_FIELDS = ["full_name_n", "email_n", "city_n", "status_n"]
COMPARE_FIELDS = STRING_FIELDS + ["credit_limit_n"]


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("DeterministicRowHashingChangeDetection")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def make_snapshots(spark: SparkSession):
    schema = StructType([
        StructField("customer_id", StringType(), False),
        StructField("full_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("city", StringType(), True),
        StructField("credit_limit", DecimalType(12, 2), True),
        StructField("status", StringType(), True),
    ])

    current_rows = [
        ("C001", " Alice  Smith ", "ALICE@example.com", "Pune",
         Decimal("5000.00"), "active"),
        ("C002", "Bob Jones", "bob@example.com", "Mumbai",
         Decimal("3000.00"), "ACTIVE"),
        ("C003", "Carol Ray", "carol@example.com", "Delhi",
         Decimal("4500.00"), "ACTIVE"),
        ("C004", "Dan Shah", "dan@example.com", "Pune",
         Decimal("2500.00"), "INACTIVE"),
        ("C006", "Eve Das", None, "Pune", None, "ACTIVE"),
    ]

    incoming_rows = [
        # Same logical name/email after normalization, but city changed.
        ("C001", "Alice Smith", "alice@example.com", "Bengaluru",
         Decimal("5000.00"), "ACTIVE"),
        ("C002", "Bob Jones", "bob@example.com", "Mumbai",
         Decimal("3000.00"), "active"),
        # Credit limit changed.
        ("C003", "Carol Ray", "carol@example.com", "Delhi",
         Decimal("4700.00"), "ACTIVE"),
        # New customer.
        ("C005", "Frank Roy", "frank@example.com", "Hyderabad",
         Decimal("2000.00"), "ACTIVE"),
        # Null email and credit limit are unchanged, not automatically changed.
        ("C006", "Eve Das", None, "Pune", None, "active"),
    ]

    return (
        spark.createDataFrame(current_rows, schema),
        spark.createDataFrame(incoming_rows, schema),
    )


def normalize(df: DataFrame) -> DataFrame:
    """
    Apply the same canonicalization rules to both snapshots.

    Do not silently apply business-specific transformations (for example,
    removing accents or changing address formats) unless the data contract
    explicitly defines those rules.
    """
    return (
        df
        .withColumn("full_name_n", F.trim(F.col("full_name")))
        .withColumn("email_n", F.lower(F.trim(F.col("email"))))
        .withColumn("city_n", F.upper(F.trim(F.col("city"))))
        .withColumn("credit_limit_n", F.col("credit_limit").cast(DecimalType(12, 2)))
        .withColumn("status_n", F.upper(F.trim(F.col("status"))))
    )


def assert_valid_keys(df: DataFrame, label: str) -> None:
    null_key_count = df.filter(F.col("customer_id").isNull()).count()
    duplicate_key_count = (
        df.groupBy("customer_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    assert null_key_count == 0, f"{label}: null customer_id values found"
    assert duplicate_key_count == 0, f"{label}: duplicate customer_id values found"


def classify_baseline(current: DataFrame, incoming: DataFrame) -> DataFrame:
    """
    Baseline: full outer join and explicit null-safe comparisons.

    eqNullSafe (<=>) is important: two NULL values represent the same
    normalized attribute value for this change-detection contract.
    """
    c = current.alias("c")
    s = incoming.alias("s")

    joined = c.join(
        s,
        F.col("c.customer_id") == F.col("s.customer_id"),
        "full_outer",
    )

    same_attributes = F.lit(True)
    for field in COMPARE_FIELDS:
        same_attributes = same_attributes & (
            F.col(f"c.{field}").eqNullSafe(F.col(f"s.{field}"))
        )

    return joined.select(
        F.coalesce(
            F.col("c.customer_id"), F.col("s.customer_id")
        ).alias("customer_id"),
        F.when(F.col("c.customer_id").isNull(), F.lit("INSERT"))
         .when(F.col("s.customer_id").isNull(), F.lit("DELETE"))
         .when(same_attributes, F.lit("UNCHANGED"))
         .otherwise(F.lit("UPDATE"))
         .alias("change_type"),
    )


def canonical_row_hash(df: DataFrame) -> DataFrame:
    """
    Produce a stable SHA-256 fingerprint from a fixed-order struct.

    to_json(..., ignoreNullFields=false) makes null attributes explicit.
    A struct is safer than concat_ws because concat_ws skips NULL values and
    can make different rows serialize to the same delimited string.
    """
    canonical_payload = F.to_json(
        F.struct(
            F.col("full_name_n").alias("full_name"),
            F.col("email_n").alias("email"),
            F.col("city_n").alias("city"),
            F.col("credit_limit_n").alias("credit_limit"),
            F.col("status_n").alias("status"),
        ),
        {"ignoreNullFields": "false"},
    )

    return df.select(
        "customer_id",
        F.sha2(canonical_payload, 256).alias("row_hash"),
    )


def classify_optimized(current: DataFrame, incoming: DataFrame) -> DataFrame:
    """
    Optimized comparison: shuffle only the business key and a 64-character
    SHA-256 digest instead of all normalized business columns.

    The full outer join preserves inserts and deletes. A full outer join is
    not generally a broadcast-hash-join use case in Spark; the primary
    optimization here is reducing the row width before the shuffle.
    """
    c = canonical_row_hash(current).alias("c")
    s = canonical_row_hash(incoming).alias("s")

    joined = c.join(
        s,
        F.col("c.customer_id") == F.col("s.customer_id"),
        "full_outer",
    )

    return joined.select(
        F.coalesce(
            F.col("c.customer_id"), F.col("s.customer_id")
        ).alias("customer_id"),
        F.when(F.col("c.customer_id").isNull(), F.lit("INSERT"))
         .when(F.col("s.customer_id").isNull(), F.lit("DELETE"))
         .when(F.col("c.row_hash") == F.col("s.row_hash"), F.lit("UNCHANGED"))
         .otherwise(F.lit("UPDATE"))
         .alias("change_type"),
    )


def collect_classification(df: DataFrame):
    return sorted(
        (row["customer_id"], row["change_type"])
        for row in df.collect()
    )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        current_raw, incoming_raw = make_snapshots(spark)

        print("\n=== CURRENT SNAPSHOT ===")
        current_raw.orderBy("customer_id").show(truncate=False)

        print("\n=== INCOMING SNAPSHOT ===")
        incoming_raw.orderBy("customer_id").show(truncate=False)

        current = normalize(current_raw)
        incoming = normalize(incoming_raw)

        # A full outer comparison assumes one row per business key on each side.
        assert_valid_keys(current, "current snapshot")
        assert_valid_keys(incoming, "incoming snapshot")

        baseline = classify_baseline(current, incoming)
        optimized = classify_optimized(current, incoming)

        print("\n=== BASELINE: NULL-SAFE COLUMN COMPARISON ===")
        baseline.orderBy("customer_id").show(truncate=False)

        print("\n=== OPTIMIZED: NARROW HASH COMPARISON ===")
        optimized.orderBy("customer_id").show(truncate=False)

        baseline_rows = collect_classification(baseline)
        optimized_rows = collect_classification(optimized)

        expected = sorted([
            ("C001", "UPDATE"),
            ("C002", "UNCHANGED"),
            ("C003", "UPDATE"),
            ("C004", "DELETE"),
            ("C005", "INSERT"),
            ("C006", "UNCHANGED"),
        ])

        assert baseline_rows == expected, (
            f"Unexpected baseline result: {baseline_rows}"
        )
        assert optimized_rows == expected, (
            f"Unexpected optimized result: {optimized_rows}"
        )
        assert baseline_rows == optimized_rows, (
            "Baseline and optimized classifications differ"
        )

        expected_counts = {
            "INSERT": 1,
            "UPDATE": 2,
            "UNCHANGED": 2,
            "DELETE": 1,
        }
        actual_counts = {
            row["change_type"]: row["count"]
            for row in optimized.groupBy("change_type").count().collect()
        }
        assert actual_counts == expected_counts, (
            f"Unexpected change counts: {actual_counts}"
        )

        # Demonstrate that normalization avoids false-positive updates.
        c002 = optimized.filter(F.col("customer_id") == "C002").first()
        c006 = optimized.filter(F.col("customer_id") == "C006").first()
        assert c002["change_type"] == "UNCHANGED"
        assert c006["change_type"] == "UNCHANGED"

        print("\n=== OPTIMIZED PHYSICAL PLAN ===")
        optimized.explain("formatted")

        print("\n=== EXPECTED CHANGE COUNTS ===")
        for change_type in ["INSERT", "UPDATE", "UNCHANGED", "DELETE"]:
            print(f"{change_type}: {actual_counts[change_type]}")

        print("\nAll assertions passed.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()


"""
Transformation and optimization notes
-------------------------------------

1. Normalize before comparison
   Trimming names, lowercasing emails, uppercasing city/status, and enforcing
   DecimalType prevents formatting-only differences from becoming updates.
   Canonicalization must follow an agreed data contract.

2. Use null-safe equality in the baseline
   Ordinary equality involving NULL returns UNKNOWN. eqNullSafe treats
   NULL <=> NULL as true, which is appropriate for this example's attributes.

3. Serialize a fixed-order struct for hashing
   A fixed field order and explicit null serialization make the payload
   deterministic. Avoid concat_ws for row fingerprints because it skips NULLs
   and can create ambiguous delimited representations.

4. Why SHA-256?
   SHA-256 is suitable for durable fingerprints and has a very low collision
   probability. xxhash64 is faster for transient comparisons but has a
   materially smaller hash space. For strict correctness, retain canonical
   columns and verify rows whose hashes differ (or compare payloads after a
   hash match when collision risk is unacceptable).

5. Why the optimized path can help
   Wide snapshots can incur substantial shuffle I/O. Projecting to the
   business key and hash before a full outer join reduces the shuffled row
   width. Hash calculation itself has a cost, so benchmark it; for a handful
   of columns, direct null-safe comparison may be faster and clearer.

6. Join and key assumptions
   Validate non-null, unique business keys before joining. Duplicate keys on
   both sides can multiply rows and invalidate the classification. A full
   outer join is required to retain both inserts and deletes.

7. Production extensions
   Persist a hash-version/schema-version with each snapshot. If canonical
   fields or normalization rules change, recompute fingerprints consistently.
   For nested maps, sort map entries before serialization; array order should
   only be normalized if the business contract says order is irrelevant.

Interview follow-up questions
-----------------------------
1. Why can concat_ws produce ambiguous row fingerprints when NULLs exist?
2. What is the difference between SHA-256 and xxhash64 in this use case?
3. Why must the business key be unique on both sides before a full outer join?
4. When can hashing be slower than comparing a few columns directly?
5. How would you handle schema evolution and hash-version migration?
6. How would you make map/array serialization deterministic?
7. Why is a full outer join not a typical broadcast-hash-join scenario?
8. How would this classification feed an SCD Type 2 or Delta MERGE pipeline?
"""
