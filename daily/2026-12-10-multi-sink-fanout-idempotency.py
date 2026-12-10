"""
Daily PySpark Interview Practice — 2026-12-10
Topic: Shared Transformations, Multi-Sink Fan-Out & Idempotent Batch Outputs

Run:
    spark-submit daily/2026-12-10-multi-sink-fanout-idempotency.py

Compatible with PySpark 3.x. Uses in-memory DataFrames and temporary output paths.
"""
from datetime import date
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.storagelevel import StorageLevel
import tempfile
import shutil
import os

spark = SparkSession.builder.appName("MultiSinkFanoutIdempotency").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = T.StructType([
    T.StructField("event_id", T.StringType(), False),
    T.StructField("customer_id", T.StringType(), True),
    T.StructField("event_ts", T.TimestampType(), False),
    T.StructField("event_type", T.StringType(), False),
    T.StructField("amount", T.DecimalType(12, 2), True),
    T.StructField("ingest_batch", T.StringType(), False),
])
rows = [
    ("e1","c1","2026-12-10 09:00:00","purchase","120.50","batch-20261210"),
    ("e2","c1","2026-12-10 09:05:00","refund","20.00","batch-20261210"),
    ("e3","c2","2026-12-10 09:07:00","purchase","80.00","batch-20261210"),
    ("e4","c2","2026-12-10 09:09:00","view",None,"batch-20261210"),
    ("e5","c3","2026-12-10 09:12:00","purchase","250.00","batch-20261210"),
    ("e5","c3","2026-12-10 09:12:00","purchase","250.00","batch-20261210"), # replay
    ("e6",None,"2026-12-10 09:15:00","purchase","15.00","batch-20261210"),
]
input_schema = T.StructType(schema.fields[:4] + schema.fields[4:])
source = spark.createDataFrame(
    [(r[0],r[1],r[2],r[3],r[4]) for r in rows],
    schema=T.StructType([
        T.StructField("event_id",T.StringType(),False),
        T.StructField("customer_id",T.StringType(),True),
        T.StructField("event_ts",T.StringType(),False),
        T.StructField("event_type",T.StringType(),False),
        T.StructField("amount",T.StringType(),True),
    ])
).withColumn("event_ts", F.to_timestamp("event_ts")) \
 .withColumn("amount", F.col("amount").cast("decimal(12,2)")) \
 .withColumn("ingest_batch", F.lit("batch-20261210"))

# Q1. Normalize the input and deduplicate by event_id deterministically.
# Explain why dropDuplicates is not deterministic when duplicate payloads differ.
deduped = source.dropDuplicates(["event_id"])

# Q2. Create a shared curated DataFrame with valid customer IDs and supported event types.
curated = (deduped
    .filter(F.col("customer_id").isNotNull())
    .filter(F.col("event_type").isin("purchase", "refund", "view"))
    .withColumn("event_date", F.to_date("event_ts"))
    .withColumn("signed_amount",
        F.when(F.col("event_type") == "refund", -F.col("amount"))
         .when(F.col("event_type") == "purchase", F.col("amount"))
         .otherwise(F.lit(0).cast("decimal(12,2)")))
    .select("event_id","customer_id","event_ts","event_type","amount",
            "event_date","signed_amount","ingest_batch")
)

# Q3. Compare multi-sink fan-out with and without persistence.
# Baseline: two downstream actions may recompute the same upstream lineage.
# Optimized: persist only when the shared result is reused and expensive enough.
curated = curated.persist(StorageLevel.MEMORY_AND_DISK)
curated.count()  # materialize once; benchmark this against the unpersisted baseline.

# Silver sink: event-grain curated records.
silver = curated

# Gold sink: customer/day metrics, with explicit decimal aggregation.
gold = (curated.groupBy("event_date","customer_id")
    .agg(
        F.count("*").alias("event_count"),
        F.sum(F.when(F.col("event_type")=="purchase",1).otherwise(0)).alias("purchase_count"),
        F.sum("signed_amount").alias("net_amount"),
    )
)

# Q4. Produce a quarantine sink for missing customer identifiers from the deduped input.
quarantine = deduped.filter(F.col("customer_id").isNull()).withColumn(
    "quarantine_reason", F.lit("MISSING_CUSTOMER_ID")
)

# Q5. Validate grain, uniqueness, and reconciliation before publishing.
assert curated.count() == 5, "Expected 5 valid unique customer events"
assert curated.select("event_id").distinct().count() == curated.count()
assert quarantine.count() == 1
assert gold.count() == 3
net_input = curated.agg(F.sum("signed_amount").alias("v")).first()["v"]
net_gold = gold.agg(F.sum("net_amount").alias("v")).first()["v"]
assert net_input == net_gold, (net_input, net_gold)

# Q6. Write three sinks to isolated paths. In production, publish via a transactional
# table format or a manifest/commit protocol rather than assuming three path writes
# are one atomic transaction.
root = tempfile.mkdtemp(prefix="pyspark_fanout_")
silver_path = os.path.join(root, "silver")
gold_path = os.path.join(root, "gold")
quarantine_path = os.path.join(root, "quarantine")
try:
    silver.write.mode("overwrite").parquet(silver_path)
    gold.write.mode("overwrite").parquet(gold_path)
    quarantine.write.mode("overwrite").parquet(quarantine_path)

    silver_back = spark.read.parquet(silver_path)
    gold_back = spark.read.parquet(gold_path)
    quarantine_back = spark.read.parquet(quarantine_path)
    assert silver_back.count() == 5
    assert gold_back.count() == 3
    assert quarantine_back.count() == 1

    # Q7. Demonstrate a replay-safe sink key. A production MERGE should match on
    # event_id and update only when the incoming source version is newer.
    sink_keys = silver_back.groupBy("event_id").count().filter(F.col("count") > 1)
    assert sink_keys.count() == 0

    # Q8. Inspect plans and explain the trade-offs of persistence, narrow projection,
    # partitioning, and small-file control.
    curated.explain("formatted")
    gold.explain("formatted")
finally:
    curated.unpersist()
    shutil.rmtree(root, ignore_errors=True)
    spark.stop()

"""
Interview follow-ups:
1. Why does cache/persist not make a multi-table write atomic?
2. How would you implement idempotent Delta MERGE for each sink?
3. When can persistence increase cost or cause executor memory pressure?
4. Why is a deterministic window-based dedup preferable to dropDuplicates for conflicting replays?
5. How would you coordinate a batch manifest so downstream readers do not observe partial publication?
6. What changes for Structured Streaming foreachBatch and checkpoint recovery?
"""
