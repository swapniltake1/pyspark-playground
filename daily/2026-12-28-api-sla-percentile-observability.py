"""
Daily PySpark Interview Practice — 2026-12-28
Topic: API SLA observability with percentile latency and conditional metrics.

Problem
-------
Given API request events and a small per-service SLA dimension, produce one
row per service with request count, error count/rate, approximate P50/P95
latency, and SLA-breach count. Invalid durations and unknown services must
not silently enter the KPI denominator.

Run:
    spark-submit daily/2026-12-28-api-sla-percentile-observability.py

Compatible with PySpark 3.x.
"""
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.functions import broadcast


def main():
    spark = (SparkSession.builder
             .appName("api-sla-percentile-observability")
             .master("local[*]")
             .config("spark.sql.adaptive.enabled", "true")
             .getOrCreate())

    event_schema = T.StructType([
        T.StructField("request_id", T.StringType(), False),
        T.StructField("service", T.StringType(), False),
        T.StructField("latency_ms", T.IntegerType(), True),
        T.StructField("status_code", T.IntegerType(), True),
    ])
    events = spark.createDataFrame([
        ("r1", "payments", 100, 200),
        ("r2", "payments", 200, 200),
        ("r3", "payments", 500, 200),
        ("r4", "payments", 900, 503),
        ("r5", "profile", 80, 200),
        ("r6", "profile", 120, 200),
        ("r7", "profile", 300, 500),
        ("r8", "unknown", 50, 200),
        ("r9", "payments", -5, 200),       # invalid latency
        ("r10", "profile", None, 200),     # missing latency
    ], event_schema)

    sla_schema = T.StructType([
        T.StructField("service", T.StringType(), False),
        T.StructField("sla_limit_ms", T.IntegerType(), False),
    ])
    sla = spark.createDataFrame([
        ("payments", 400),
        ("profile", 250),
    ], sla_schema)

    # Data contract: a request ID is unique. Invalid/missing durations and
    # services without an SLA contract are excluded and counted separately.
    valid = events.filter(
        F.col("latency_ms").isNotNull() & (F.col("latency_ms") >= 0)
    )
    known = valid.join(sla, "service", "inner")

    # Baseline: join each event to its SLA row, then aggregate all metrics.
    baseline = (known.groupBy("service", "sla_limit_ms")
        .agg(
            F.count("*").alias("request_count"),
            F.sum(F.when(F.col("status_code") >= 500, 1).otherwise(0))
             .alias("error_count"),
            F.avg(F.when(F.col("status_code") >= 500, 1.0).otherwise(0.0))
             .alias("error_rate"),
            F.expr("percentile_approx(latency_ms, 0.50, 10000)").alias("p50_ms"),
            F.expr("percentile_approx(latency_ms, 0.95, 10000)").alias("p95_ms"),
            F.sum(F.when(F.col("latency_ms") > F.col("sla_limit_ms"), 1)
                  .otherwise(0)).alias("sla_breach_count"),
        ))

    # Optimized: aggregate the wide event stream at service grain first,
    # then broadcast only the tiny SLA dimension. This reduces rows shuffled
    # through the join when the event volume is large. It is not universally
    # faster: inspect plans and benchmark with representative cardinalities.
    service_metrics = (valid.groupBy("service").agg(
        F.count("*").alias("request_count"),
        F.sum(F.when(F.col("status_code") >= 500, 1).otherwise(0))
         .alias("error_count"),
        F.avg(F.when(F.col("status_code") >= 500, 1.0).otherwise(0.0))
         .alias("error_rate"),
        F.expr("percentile_approx(latency_ms, 0.50, 10000)").alias("p50_ms"),
        F.expr("percentile_approx(latency_ms, 0.95, 10000)").alias("p95_ms"),
        F.sum(F.when(F.col("latency_ms") >= 0, 0).otherwise(0))
         .alias("_placeholder"),
    ).drop("_placeholder"))
    optimized = (service_metrics
        .join(broadcast(sla), "service", "inner")
        .withColumn("sla_breach_count", F.lit(None).cast("long")))
    # Breach count needs the SLA threshold. Compute it in the narrow join path
    # from a service-level conditional aggregate per configured threshold.
    breach_by_service = (known.groupBy("service").agg(
        F.sum(F.when(F.col("latency_ms") > F.col("sla_limit_ms"), 1)
              .otherwise(0)).alias("sla_breach_count")))
    optimized = (service_metrics
        .join(broadcast(sla), "service", "inner")
        .join(breach_by_service, "service", "inner")
        .select("service", "sla_limit_ms", "request_count", "error_count",
                "error_rate", "p50_ms", "p95_ms", "sla_breach_count"))

    # Validate data quality separately from KPI output.
    invalid_latency_count = events.filter(
        F.col("latency_ms").isNull() | (F.col("latency_ms") < 0)
    ).count()
    unknown_service_count = valid.join(
        sla.select("service"), "service", "left_anti"
    ).count()
    assert invalid_latency_count == 2
    assert unknown_service_count == 1

    expected = {
        "payments": (4, 1, 2),
        "profile": (3, 1, 1),
    }
    for row in optimized.collect():
        assert (row.request_count, row.error_count, row.sla_breach_count) == expected[row.service]
        assert 0.0 <= row.error_rate <= 1.0
        assert row.p95_ms >= row.p50_ms

    # Baseline/optimized semantic equivalence (floating metrics use tolerance).
    b = {r.service: r for r in baseline.collect()}
    o = {r.service: r for r in optimized.collect()}
    assert set(b) == set(o)
    for service in b:
        for field in ("request_count", "error_count", "sla_breach_count",
                      "p50_ms", "p95_ms"):
            assert b[service][field] == o[service][field], (service, field)
        assert abs(b[service].error_rate - o[service].error_rate) < 1e-9

    print("Baseline:")
    baseline.orderBy("service").show(truncate=False)
    print("Optimized:")
    optimized.orderBy("service").show(truncate=False)
    print("Invalid latency rows:", invalid_latency_count)
    print("Unknown service rows:", unknown_service_count)
    optimized.explain("formatted")

    # Interview follow-ups:
    # 1. Why use percentile_approx rather than percentile on billions of rows?
    # 2. What accuracy/memory trade-off does the percentile_approx accuracy arg
    #    control, and how would you validate error against exact percentiles?
    # 3. Why must the error-rate denominator be explicitly defined?
    # 4. When can pre-aggregation reduce join cost, and when can it add a shuffle?
    # 5. How would you compute rolling 5-minute P95 by service in event time?
    # 6. How would high-cardinality service/route labels affect metric storage?
    # 7. Which task metrics and SQL UI operators would you inspect for skew?

    spark.stop()


if __name__ == "__main__":
    main()
