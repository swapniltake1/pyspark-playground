"""
Daily PySpark Interview Practice — 2026-12-11
Topic: Inventory ledger reconstruction and stockout/overdraw detection.

Problem
Given opening stock and an ordered stream of inventory movements, reconstruct
on-hand quantity after every movement. Flag the first movement that makes stock
negative, while retaining the full ledger for audit. Movement ordering is
deterministic by event_ts then movement_id.

Run: spark-submit daily/2026-12-11-inventory-ledger-reconstruction.py
Compatible with PySpark 3.x.
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, IntegerType
)

spark = (SparkSession.builder
         .appName("inventory-ledger-reconstruction")
         .master("local[*]")
         .getOrCreate())
spark.conf.set("spark.sql.session.timeZone", "UTC")

opening_schema = StructType([
    StructField("warehouse", StringType(), False),
    StructField("sku", StringType(), False),
    StructField("opening_qty", IntegerType(), False),
])
movement_schema = StructType([
    StructField("movement_id", StringType(), False),
    StructField("warehouse", StringType(), False),
    StructField("sku", StringType(), False),
    StructField("event_ts", TimestampType(), False),
    StructField("movement_type", StringType(), False),
    StructField("quantity", IntegerType(), False),
])

opening = spark.createDataFrame([
    ("WH1", "A", 10), ("WH1", "B", 3), ("WH2", "A", 5)
], opening_schema)

movements = spark.createDataFrame([
    ("M01", "WH1", "A", "2026-12-11 08:00:00", "SHIP", 4),
    ("M02", "WH1", "A", "2026-12-11 09:00:00", "RECEIPT", 6),
    ("M03", "WH1", "A", "2026-12-11 10:00:00", "SHIP", 15),
    ("M04", "WH1", "A", "2026-12-11 11:00:00", "RECEIPT", 8),
    ("M05", "WH1", "B", "2026-12-11 08:30:00", "SHIP", 5),
    ("M06", "WH1", "B", "2026-12-11 09:30:00", "RECEIPT", 2),
    ("M07", "WH2", "A", "2026-12-11 08:15:00", "SHIP", 2),
], movement_schema).withColumn("event_ts", F.to_timestamp("event_ts"))

# Validate movement contract before applying signs.
valid = movements.filter(
    F.col("quantity").isNotNull() & (F.col("quantity") > 0) &
    F.col("movement_type").isin("SHIP", "RECEIPT")
)
invalid = movements.join(valid.select("movement_id"), "movement_id", "left_anti")
signed = valid.withColumn(
    "delta",
    F.when(F.col("movement_type") == "RECEIPT", F.col("quantity"))
     .otherwise(-F.col("quantity"))
)

# Baseline: join opening balances, then cumulative sum in deterministic order.
joined = signed.join(opening, ["warehouse", "sku"], "inner")
w = (Window.partitionBy("warehouse", "sku")
     .orderBy("event_ts", "movement_id")
     .rowsBetween(Window.unboundedPreceding, Window.currentRow))
baseline = (joined
    .withColumn("on_hand", F.col("opening_qty") + F.sum("delta").over(w))
    .withColumn("is_overdrawn", F.col("on_hand") < 0)
    .withColumn("first_overdraw_movement",
                F.min(F.when(F.col("on_hand") < 0, F.col("movement_id"))).over(
                    Window.partitionBy("warehouse", "sku")))
)

# Optimized shape: project only required columns before the join/window and
# broadcast the small opening-balance table when it is genuinely small.
narrow_moves = signed.select(
    "movement_id", "warehouse", "sku", "event_ts", "delta"
)
narrow_opening = opening.select("warehouse", "sku", "opening_qty")
optimized_join = narrow_moves.join(
    F.broadcast(narrow_opening), ["warehouse", "sku"], "inner"
)
optimized = (optimized_join
    .withColumn("on_hand", F.col("opening_qty") + F.sum("delta").over(w))
    .withColumn("is_overdrawn", F.col("on_hand") < 0)
    .withColumn("first_overdraw_movement",
                F.min(F.when(F.col("on_hand") < 0, F.col("movement_id"))).over(
                    Window.partitionBy("warehouse", "sku")))
)

# Assertions: expected ending balances and first negative point.
actual = {
    (r.warehouse, r.sku): (r.on_hand, r.first_overdraw_movement)
    for r in optimized.orderBy("warehouse", "sku", "event_ts", "movement_id")
        .groupBy("warehouse", "sku")
        .agg(F.max_by(F.struct("on_hand", "first_overdraw_movement"),
                      F.struct("event_ts", "movement_id")).alias("last"))
        .select("warehouse", "sku", "last.on_hand", "last.first_overdraw_movement")
        .collect()
}
assert actual[("WH1", "A")] == (5, "M03")
assert actual[("WH1", "B")] == (0, "M05")
assert actual[("WH2", "A")] == (3, None)
assert invalid.count() == 0

# Baseline and optimized paths must produce identical ledger states.
cols = ["movement_id", "warehouse", "sku", "on_hand", "is_overdrawn",
        "first_overdraw_movement"]
left = baseline.select(*cols).orderBy("movement_id")
right = optimized.select(*cols).orderBy("movement_id")
assert left.collect() == right.collect()

print("Reconstructed inventory ledger:")
optimized.select(*cols).orderBy("warehouse", "sku", "event_ts", "movement_id").show(truncate=False)
print("Expected ending balances:", actual)
print("Invalid movements:", invalid.count())
print("Optimized physical plan:")
optimized.explain("formatted")

"""
Expected ledger (on_hand after each movement):
WH1/A: M01=6, M02=12, M03=-3, M04=5 (first overdraw M03)
WH1/B: M05=-2, M06=0 (first overdraw M05)
WH2/A: M07=3 (no overdraw)

Why this works
- Convert receipts to positive deltas and shipments to negative deltas.
- A ROWS frame gives a running ledger in deterministic event order. The
  movement_id tie-breaker prevents nondeterministic results for equal times.
- Projecting narrow columns reduces shuffle payload. Broadcasting opening
  balances can remove a shuffle on that join, but only when the balance table
  fits safely in executor memory.
- The window still requires repartitioning/sorting by warehouse and SKU.
  Inspect the physical plan and benchmark; a broadcast join does not remove
  the window's shuffle/sort cost. For very large ledgers, persist periodic
  snapshots and replay only movements after each snapshot.

Interview follow-ups
1. How would you handle late-arriving movements that change historical balances?
2. Why is ROWS preferable to a timestamp RANGE frame for a transaction ledger?
3. How would you make snapshot-plus-delta reconstruction idempotent?
4. What changes if a warehouse/SKU has millions of movements (skew)?
5. How would you reconcile reconstructed balances with a physical stock count?
"""
spark.stop()
