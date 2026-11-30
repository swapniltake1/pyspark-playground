"""
Interview Practice: Cardinality-Safe Dimension Enrichment
=========================================================

Problem
-------
Enrich order facts with a customer dimension that is expected to contain one
current row per customer. The dimension feed contains both harmless replay
duplicates and conflicting records. A naive join multiplies fact rows and
inflates financial totals.

Build a safe pipeline that:
1. Profiles dimension-key cardinality and business-payload conflicts.
2. Collapses identical replay rows deterministically.
3. Quarantines keys with conflicting dimension payloads.
4. Enriches every order exactly once, preserving missing/conflicting keys.
5. Compares the guarded result with an intentionally unsafe baseline.

Run:
    spark-submit daily/2026-11-30-cardinality-safe-dimension-enrichment.py

Compatible with PySpark 3.x. All sample data is created in memory.
"""

from datetime import datetime
from decimal import Decimal

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T


def build_sample_data(spark):
    order_schema = T.StructType(
        [
            T.StructField("order_id", T.StringType(), False),
            T.StructField("customer_id", T.StringType(), False),
            T.StructField("order_amount", T.DecimalType(12, 2), False),
            T.StructField("order_ts", T.TimestampType(), False),
        ]
    )

    dimension_schema = T.StructType(
        [
            T.StructField("record_id", T.StringType(), False),
            T.StructField("customer_id", T.StringType(), False),
            T.StructField("tier", T.StringType(), True),
            T.StructField("region", T.StringType(), True),
            T.StructField("updated_at", T.TimestampType(), False),
            T.StructField("source_priority", T.IntegerType(), False),
        ]
    )

    orders = spark.createDataFrame(
        [
            ("O100", "C001", Decimal("100.00"), datetime(2026, 11, 29, 10, 0, 0)),
            ("O101", "C001", Decimal("50.00"), datetime(2026, 11, 29, 11, 0, 0)),
            ("O102", "C002", Decimal("80.00"), datetime(2026, 11, 29, 12, 0, 0)),
            ("O103", "C003", Decimal("40.00"), datetime(2026, 11, 29, 13, 0, 0)),
            ("O104", "C004", Decimal("25.00"), datetime(2026, 11, 29, 14, 0, 0)),
        ],
        order_schema,
    )

    # C001 has a replayed, identical business payload. Keep the latest record.
    # C003 has two different current business payloads and must be quarantined.
    dimension = spark.createDataFrame(
        [
            ("D001", "C001", "GOLD", "NORTH", datetime(2026, 11, 28, 10, 0, 0), 1),
            ("D002", "C001", "GOLD", "NORTH", datetime(2026, 11, 29, 9, 0, 0), 2),
            ("D003", "C002", "BRONZE", "WEST", datetime(2026, 11, 29, 8, 0, 0), 1),
            ("D004", "C003", "SILVER", "SOUTH", datetime(2026, 11, 29, 7, 0, 0), 1),
            ("D005", "C003", "GOLD", "SOUTH", datetime(2026, 11, 29, 8, 0, 0), 2),
        ],
        dimension_schema,
    )

    return orders, dimension


def unsafe_baseline(orders, dimension):
    """Demonstrate why joining an unvalidated dimension is unsafe."""
    return orders.join(dimension, on="customer_id", how="left")


def cardinality_safe_enrichment(orders, dimension):
    """
    Profile the dimension, quarantine conflicting keys, select one deterministic
    row for replay-only duplicates, and preserve every fact row in the join.
    """
    # Keep only fields needed by the profile and enrichment. The payload fields
    # define business equivalence; audit metadata does not create a conflict.
    dimension_narrow = dimension.select(
        "record_id",
        "customer_id",
        "tier",
        "region",
        "updated_at",
        "source_priority",
    )

    dimension_profile = (
        dimension_narrow.groupBy("customer_id")
        .agg(
            F.count(F.lit(1)).alias("source_row_count"),
            F.countDistinct(F.struct("tier", "region")).alias(
                "distinct_business_payloads"
            ),
        )
    )

    # Same key + one distinct payload means replay duplicates can be collapsed.
    safe_keys = (
        dimension_profile.filter(F.col("distinct_business_payloads") == 1)
        .select("customer_id")
    )

    # More than one payload for a key is a data conflict. Do not pick a winner
    # silently: retain the key in a separate conflict set for row-level status.
    conflict_keys = (
        dimension_profile.filter(F.col("distinct_business_payloads") > 1)
        .select("customer_id")
        .withColumn("dimension_conflict", F.lit(True))
    )

    safe_candidates = dimension_narrow.join(
        safe_keys, on="customer_id", how="inner"
    )

    # Stable tie-breakers make the chosen replay row deterministic.
    winner_window = Window.partitionBy("customer_id").orderBy(
        F.col("updated_at").desc(),
        F.col("source_priority").desc(),
        F.col("record_id").asc(),
    )

    canonical_dimension = (
        safe_candidates.withColumn(
            "_rn", F.row_number().over(winner_window)
        )
        .filter(F.col("_rn") == 1)
        .select(
            "customer_id",
            "tier",
            "region",
            F.col("record_id").alias("dimension_record_id"),
        )
    )

    # Broadcast only when the canonical dimension and conflict-key set are
    # demonstrably small enough for executor memory. For large dimensions,
    # remove the hints and let AQE/CBO choose the join strategy.
    enriched = (
        orders.join(
            F.broadcast(canonical_dimension),
            on="customer_id",
            how="left",
        )
        .join(
            F.broadcast(conflict_keys),
            on="customer_id",
            how="left",
        )
        .withColumn(
            "enrichment_status",
            F.when(
                F.col("dimension_conflict") == True,
                F.lit("DIMENSION_CONFLICT"),
            )
            .when(
                F.col("dimension_record_id").isNull(),
                F.lit("MISSING_DIMENSION"),
            )
            .otherwise(F.lit("ENRICHED")),
        )
        .drop("dimension_conflict")
    )

    return enriched, dimension_profile, canonical_dimension, conflict_keys


def main():
    spark = (
        SparkSession.builder.appName(
            "CardinalitySafeDimensionEnrichmentInterview"
        )
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        orders, dimension = build_sample_data(spark)

        print("\n=== INPUT ORDERS ===")
        orders.orderBy("order_id").show(truncate=False)

        print("\n=== RAW CUSTOMER DIMENSION ===")
        dimension.orderBy("customer_id", "record_id").show(truncate=False)

        # Baseline: a left join preserves unmatched facts, but duplicate
        # dimension keys multiply matching fact rows and monetary amounts.
        baseline = unsafe_baseline(orders, dimension)
        baseline_rows = baseline.count()
        baseline_amount = baseline.agg(
            F.sum("order_amount").alias("amount")
        ).first()["amount"]

        print("\n=== UNSAFE BASELINE JOIN ===")
        baseline.orderBy("order_id", "record_id").show(truncate=False)
        print("Baseline rows:", baseline_rows)
        print("Baseline summed order amount:", baseline_amount)

        # Optimized/production-oriented path: validate cardinality first,
        # canonicalize harmless duplicates, and keep conflicting keys visible.
        (
            enriched,
            dimension_profile,
            canonical_dimension,
            conflict_keys,
        ) = cardinality_safe_enrichment(orders, dimension)

        print("\n=== DIMENSION CARDINALITY PROFILE ===")
        dimension_profile.orderBy("customer_id").show(truncate=False)

        print("\n=== CANONICAL DIMENSION ===")
        canonical_dimension.orderBy("customer_id").show(truncate=False)

        print("\n=== CONFLICTING DIMENSION KEYS (QUARANTINE) ===")
        conflict_keys.orderBy("customer_id").show(truncate=False)

        print("\n=== CARDINALITY-SAFE ENRICHMENT ===")
        enriched.orderBy("order_id").show(truncate=False)

        safe_rows = enriched.count()
        safe_amount = enriched.agg(
            F.sum("order_amount").alias("amount")
        ).first()["amount"]

        status_counts = {
            row["enrichment_status"]: row["count"]
            for row in enriched.groupBy("enrichment_status")
            .count()
            .collect()
        }

        chosen_c001_record = (
            enriched.filter(F.col("customer_id") == "C001")
            .select("dimension_record_id")
            .first()["dimension_record_id"]
        )

        # Expected business results:
        # - C001: two facts, one canonical GOLD/NORTH row (D002)
        # - C002: one enriched BRONZE/WEST fact
        # - C003: one fact marked as a conflicting dimension key
        # - C004: one fact retained as a missing-dimension record
        assert orders.count() == 5
        assert baseline_rows == 8
        assert baseline_amount == Decimal("485.00")

        assert safe_rows == 5, "The enrichment must preserve fact cardinality."
        assert safe_amount == Decimal("295.00"), "No order amount may multiply."
        assert status_counts == {
            "ENRICHED": 3,
            "DIMENSION_CONFLICT": 1,
            "MISSING_DIMENSION": 1,
        }
        assert chosen_c001_record == "D002"

        conflict_row = (
            enriched.filter(F.col("customer_id") == "C003")
            .select("tier", "region", "enrichment_status")
            .first()
        )
        assert conflict_row["tier"] is None
        assert conflict_row["region"] is None
        assert conflict_row["enrichment_status"] == "DIMENSION_CONFLICT"

        missing_row = (
            enriched.filter(F.col("customer_id") == "C004")
            .select("enrichment_status")
            .first()
        )
        assert missing_row["enrichment_status"] == "MISSING_DIMENSION"

        tier_totals = {
            row["tier"]: row["amount"]
            for row in enriched.filter(
                F.col("enrichment_status") == "ENRICHED"
            )
            .groupBy("tier")
            .agg(F.sum("order_amount").alias("amount"))
            .collect()
        }
        assert tier_totals == {
            "GOLD": Decimal("150.00"),
            "BRONZE": Decimal("80.00"),
        }

        print("\n=== ASSERTIONS PASSED ===")
        print("Input fact rows:", orders.count())
        print("Unsafe join rows:", baseline_rows)
        print("Unsafe joined amount:", baseline_amount)
        print("Safe enriched rows:", safe_rows)
        print("Safe amount:", safe_amount)
        print("Status counts:", status_counts)
        print("Enriched tier totals:", tier_totals)

        print("\n=== OPTIMIZED PHYSICAL PLAN ===")
        enriched.explain(mode="formatted")

        print(
            """
OPTIMIZATION NOTES
------------------
1. Profile dimension-key cardinality before joining. A one-to-many dimension
   join can silently multiply fact rows and inflate SUM/COUNT metrics.
2. Compare business payload fields, not ingestion/audit metadata, when deciding
   whether repeated dimension rows are harmless replays.
3. Collapse only identical-payload duplicates, with a deterministic ordering.
   Conflicting payloads are quarantined instead of being arbitrarily selected.
4. Project the dimension to required columns before joins to reduce data volume.
5. Broadcast the canonical dimension only when its measured size is safely
   below the executor broadcast-memory budget. Otherwise rely on AQE/CBO.
6. Preserve missing and conflicting keys with explicit statuses so that a
   left join does not silently discard facts.
7. Avoid unconditional cache/persist: this example consumes the canonical
   dimension once. Persist only when profiling proves it is reused enough to
   offset storage and materialization costs.

EXPECTED RESULTS
----------------
Unsafe baseline:
  rows = 8
  summed order_amount = 485.00

Cardinality-safe enrichment:
  rows = 5
  summed order_amount = 295.00
  ENRICHED = 3
  DIMENSION_CONFLICT = 1
  MISSING_DIMENSION = 1
  C001 canonical dimension record = D002

INTERVIEW FOLLOW-UPS
--------------------
1. How can you detect a many-to-many join before it causes metric inflation?
2. Why is dropDuplicates(customer_id) insufficient for conflicting dimension
   records, and why must its winner be deterministic?
3. Which business fields should define duplicate equivalence?
4. When would you choose a left_semi or left_anti join instead of enrichment?
5. How do AQE, broadcast thresholds, and table statistics affect join strategy?
6. How would you handle a dimension too large to broadcast?
7. How would you monitor join amplification in a production pipeline?
8. How would you enforce one-current-row-per-key in Delta Lake or another
   transactional table format?
"""
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
