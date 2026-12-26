"""
Daily PySpark Interview Practice — 2026-12-26
Topic: CDC to SCD Type 2 dimension history.

Problem
-------
Turn an at-least-once, potentially out-of-order customer CDC feed into
non-overlapping Type 2 versions. Ignore exact event replays and unchanged
UPSERTs, close a version at the next effective change (including DELETE),
and retain only UPSERT states as dimension rows.

Run:
    spark-submit daily/2026-12-26-cdc-scd-type-2-history.py

No Delta Lake dependency is required: this exercise builds the SCD2 history
as a DataFrame. A production Delta MERGE variant is discussed below.
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, IntegerType
)


def build_events(spark):
    schema = StructType([
        StructField("event_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("sequence_no", LongType(), False),
        StructField("op", StringType(), False),
        StructField("city", StringType(), True),
        StructField("tier", StringType(), True),
        StructField("source_priority", IntegerType(), False),
    ])
    rows = [
        ("e1", "C1", 1, "UPSERT", "Pune",   "Silver", 1),
        ("e3", "C1", 4, "DELETE", None,     None,     1),  # arrives before seq 2
        ("e2", "C1", 2, "UPSERT", "Mumbai", "Gold",   1),
        ("e2", "C1", 2, "UPSERT", "Mumbai", "Gold",   1),  # replay
        ("e4", "C2", 1, "UPSERT", "Nanded", "Gold",   1),
        ("e6", "C2", 3, "UPSERT", "Pune",   "Platinum", 1),  # arrives before seq 2
        ("e5", "C2", 2, "UPSERT", "Nanded", "Gold",   1),  # no-op
        ("e7", "C3", 1, "UPSERT", "Delhi",  "Silver", 1),
    ]
    return spark.createDataFrame(rows, schema)


def build_history(events, optimized=False):
    # A stable event ID makes transport replays idempotent. If a producer can
    # emit conflicting payloads for one event_id, quarantine that conflict
    # instead of choosing an arbitrary winner.
    deduped = events.dropDuplicates(["event_id"])

    # Keep only columns needed by the history calculation before the shuffle.
    if optimized:
        deduped = deduped.select(
            "event_id", "customer_id", "sequence_no", "op", "city", "tier"
        )

    # The source contract requires one logical event per key/sequence.
    # Deterministic ordering is essential; sequence_no alone must be unique
    # per customer after event replay removal.
    conflicts = (deduped.groupBy("customer_id", "sequence_no")
                 .count().where(F.col("count") > 1))
    if conflicts.limit(1).count():
        raise ValueError("Conflicting CDC events share customer_id/sequence_no")

    order_w = Window.partitionBy("customer_id").orderBy("sequence_no")
    ordered = deduped.withColumn("_prev_op", F.lag("op").over(order_w)) \
        .withColumn("_prev_city", F.lag("city").over(order_w)) \
        .withColumn("_prev_tier", F.lag("tier").over(order_w))

    # Null-safe comparisons: first event is a change; DELETE always changes
    # state; an identical UPSERT is a no-op and does not create a new version.
    changed = ordered.where(
        F.col("_prev_op").isNull()
        | (F.col("op") != F.col("_prev_op"))
        | (~F.col("city").eqNullSafe(F.col("_prev_city")))
        | (~F.col("tier").eqNullSafe(F.col("_prev_tier")))
    ).drop("_prev_op", "_prev_city", "_prev_tier")

    change_w = Window.partitionBy("customer_id").orderBy("sequence_no")
    with_end = changed.withColumn(
        "valid_to_seq", F.lead("sequence_no").over(change_w)
    )

    # DELETE closes the previous version but is not itself a dimension row.
    return (with_end.where(F.col("op") == "UPSERT")
            .select(
                "customer_id", "city", "tier",
                F.col("sequence_no").alias("valid_from_seq"),
                "valid_to_seq",
                (F.col("valid_to_seq").isNull()).alias("is_current")
            ))


def main():
    spark = (SparkSession.builder
             .appName("CDC-SCD2-History")
             .master("local[*]")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    events = build_events(spark)
    baseline = build_history(events, optimized=False)
    optimized = build_history(events, optimized=True)

    expected = {
        ("C1", "Pune", "Silver", 1, 2, False),
        ("C1", "Mumbai", "Gold", 2, 4, False),
        ("C2", "Nanded", "Gold", 1, 3, False),
        ("C2", "Pune", "Platinum", 3, None, True),
        ("C3", "Delhi", "Silver", 1, None, True),
    }

    def as_set(df):
        return {
            (r.customer_id, r.city, r.tier, r.valid_from_seq,
             r.valid_to_seq, r.is_current)
            for r in df.collect()
        }

    actual = as_set(optimized)
    assert actual == expected, f"Unexpected SCD2 rows: {actual}"
    assert as_set(baseline) == actual, "Baseline and optimized results differ"

    # Exactly one current row for each non-deleted customer.
    current_counts = (optimized.where("is_current")
                      .groupBy("customer_id").count())
    assert {r.customer_id: r["count"] for r in current_counts.collect()} == {
        "C2": 1, "C3": 1
    }

    # No overlapping or empty half-open sequence intervals.
    invalid_intervals = optimized.where(
        F.col("valid_to_seq").isNotNull()
        & (F.col("valid_to_seq") <= F.col("valid_from_seq"))
    )
    assert invalid_intervals.count() == 0

    print("SCD TYPE 2 HISTORY")
    optimized.orderBy("customer_id", "valid_from_seq").show(truncate=False)
    print("All CDC/SCD2 assertions passed.")
    print("\nOptimized physical plan:")
    optimized.explain("formatted")

    spark.stop()


if __name__ == "__main__":
    main()


"""
Expected history (validity is [valid_from_seq, valid_to_seq)):

customer_id city    tier     valid_from_seq valid_to_seq is_current
C1          Pune    Silver   1               2            false
C1          Mumbai  Gold     2               4            false
C2          Nanded  Gold     1               3            false
C2          Pune    Platinum 3               NULL         true
C3          Delhi   Silver   1               NULL         true

Why this works
--------------
* dropDuplicates(event_id) handles exact at-least-once replays. It is not a
  substitute for conflict detection when duplicate IDs carry different data.
* lag() identifies state transitions; eqNullSafe() prevents NULL comparisons
  from silently becoming UNKNOWN.
* lead() gives the next effective change. DELETE events are retained through
  this step so they close the previous version, then excluded from output.
* The optimized path projects early, reducing row width carried through the
  partition sort/window. It does not remove the per-customer shuffle/sort.
* Avoid caching a one-use intermediate. For repeated downstream consumers,
  benchmark persist() and unpersist() rather than assuming it helps.

Production considerations
-------------------------
1. Enforce a source contract: unique (customer_id, sequence_no), stable event
   IDs, and a total ordering field when timestamps can tie.
2. Quarantine malformed operations, null keys, conflicting event IDs, and
   conflicting key/sequence pairs before building history.
3. For incremental processing, retain the last applied sequence per key and
   make each micro-batch idempotent. Late events older than already-committed
   history require a repair/replay strategy; simply appending versions is wrong.
4. Delta Lake MERGE can atomically close current rows and insert new versions.
   Preprocess source events so one source row can match a target row; multiple
   source matches can make MERGE ambiguous. See:
   https://docs.delta.io/delta-update/

Interview follow-ups
--------------------
1. Why must DELETE be included when calculating lead(valid_from)?
2. Why is event_id deduplication different from key/sequence conflict handling?
3. How would you process a late event that arrives behind the current watermark?
4. How would you make foreachBatch + MERGE idempotent across retries?
5. When would salting a customer key be unsafe for ordered state history?
6. How would you backfill one customer's history without rewriting the table?
"""
