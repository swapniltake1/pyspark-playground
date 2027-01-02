### Daily PySpark Interview Practice — 2027-01-02

- [Skewed Dimension Joins with Selective Deterministic Salting](daily/2027-01-02-skewed-dimension-join-with-selective-salting.py) — demonstrates a hot-key fact-to-dimension join, compares the unsalted baseline with selective salting of only the hot customer key, replicates only matching dimension rows across a fixed salt range, and re-aggregates to the original business grain. Includes explicit DataFrame schemas, deterministic sample facts, exact baseline/optimized total assertions, salt-distribution checks, formatted physical-plan inspection, AQE/broadcast trade-offs, and interview follow-ups.

Run with `spark-submit daily/2027-01-02-skewed-dimension-join-with-selective-salting.py` on PySpark 3.x.

### Daily PySpark Interview Practice — 2027-01-01

- [Monthly Sales Pivot vs Conditional Aggregation](daily/2027-01-01-monthly-sales-pivot-with-conditional-aggregation.py) — builds a stable region/category monthly revenue report from typed DataFrames, routes unsupported months and null amounts to quarantine, and compares an explicit-value pivot with conditional aggregation. Includes expected-output and equivalence assertions, physical-plan inspection, shuffle/schema-width trade-offs, and interview follow-ups.

Run with `spark-submit daily/2027-01-01-monthly-sales-pivot-with-conditional-aggregation.py` on PySpark 3.x.

### Daily PySpark Interview Practice — 2026-12-31

- [Customer Basket Jaccard Similarity without Item-Level Self-Joins](daily/2026-12-31-customer-basket-jaccard-similarity.py) — builds distinct completed-order product sets per customer and calculates pairwise Jaccard similarity. Compares an exploded item-pair join baseline with a compact-array implementation using native `array_intersect` and `array_union`; includes explicit schemas, replayed product lines, cancelled-order exclusion, exact expected-score/equivalence assertions, physical-plan inspection, scale trade-offs, and interview follow-ups.

Run with `spark-submit daily/2026-12-31-customer-basket-jaccard-similarity.py` on PySpark 3.x.

### Daily PySpark Interview Practice — 2026-12-30

- [Watermark-Bounded Streaming Deduplication & Event-Time Windows](daily/2026-12-30-watermarked-streaming-deduplication.py) — counts unique device events in five-minute event-time windows from an at-least-once source. Includes a runnable batch baseline and narrow-projection implementation with exact expected-count/equivalence assertions, plus an optional Structured Streaming rate-source demo using a 10-minute watermark and `dropDuplicatesWithinWatermark`. Explains state retention, late-event semantics, checkpointing, sink idempotency, and interview follow-ups.

Run batch assertions with `spark-submit daily/2026-12-30-watermarked-streaming-deduplication.py`; append `--stream` for the live rate-source demo (PySpark 3.5+).

### Daily PySpark Interview Practice — 2026-12-29

- [Consecutive Purchase Streaks & Gap-and-Island Analysis](daily/2026-12-29-consecutive-purchase-streaks.py) — deduplicates customer purchase dates, identifies consecutive calendar-day islands, and returns each customer's longest streak. Compares a lag-plus-running-sum baseline with a row-number/date-ordinal technique; includes deterministic DataFrame inputs, expected island and longest-streak assertions, physical-plan inspection, optimization trade-offs, and interview follow-ups.

Run with `spark-submit daily/2026-12-29-consecutive-purchase-streaks.py` on PySpark 3.x.

### Daily PySpark Interview Practice — 2026-12-28

- [API SLA Percentile Observability](daily/2026-12-28-api-sla-percentile-observability.py) — builds service-level request/error metrics, approximate P50/P95 latency, and SLA-breach counts from realistic API events. Compares a join-then-aggregate baseline with a narrow-projection, broadcast-SLA implementation; validates invalid-latency and unknown-service quarantine counts, KPI denominators, expected metrics, and baseline/optimized equivalence. Includes formatted physical-plan inspection, percentile accuracy trade-offs, and interview follow-ups.

Run with `spark-submit daily/2026-12-28-api-sla-percentile-observability.py` on PySpark 3.x.

### Daily PySpark Interview Practice — 2026-12-27

- [Cohort Retention & Calendar-Complete Metrics](daily/2026-12-27-cohort-retention-calendar-completion.py) — assigns customers to their first completed-purchase month, deduplicates replayed orders, calculates monthly active-customer retention, and completes missing cohort-month combinations with zero-activity rows. Compares a readable aggregate/join baseline with a narrow customer-month grain and broadcast-assisted cohort-size lookup; includes expected cohort assertions, DecimalType sample data, physical-plan inspection, scale considerations, and interview follow-ups.

Run with `spark-submit daily/2026-12-27-cohort-retention-calendar-completion.py` on PySpark 3.x.

### Daily PySpark Interview Practice — 2026-12-26

- [CDC to SCD Type 2 Dimension History](daily/2026-12-26-cdc-scd-type-2-history.py) — converts replayed and out-of-order customer change events into non-overlapping historical versions. Uses event replay deduplication, key/sequence conflict checks, null-safe change detection with `lag()`, and `lead()` to close versions on updates or deletes. Includes a projected optimized path, expected-history and current-row assertions, physical-plan inspection, late-arrival/idempotency trade-offs, and interview follow-ups.

Run with `spark-submit daily/2026-12-26-cdc-scd-type-2-history.py` on PySpark 3.x.

### Daily PySpark Interview Practice — 2026-12-25

- [Exact Proportional Discount Allocation with the Largest Remainder Method](daily/2026-12-25-largest-remainder-discount-allocation.py) — allocates order-level discounts to line items in integer cents, using quotient/remainder arithmetic and deterministic tie-breaking so every order reconciles exactly. Compares a groupBy-plus-join baseline with a narrow window-based implementation, quarantines orders with no valid gross basis, and includes expected allocation and reconciliation assertions, physical-plan inspection, optimization trade-offs, and interview follow-ups.

Run with `spark-submit daily/2026-12-25-largest-remainder-discount-allocation.py` on PySpark 3.x.

### Daily PySpark Interview Practice — 2026-12-24

- [Telemetry Sequence Gap Detection with Window Functions](daily/2026-12-24-sequence-gap-detection.py) — removes replayed device events, detects missing sequence ranges with `lag()`, and expands bounded gaps into missing sequence IDs. Compares a self-join/anti-join baseline with a partitioned ordered-window solution; includes deterministic sample DataFrames, expected gap and missing-ID assertions, physical-plan inspection, scalability caveats for very large gaps, and interview follow-ups.

Run with `spark-submit daily/2026-12-24-sequence-gap-detection.py` on PySpark 3.x.

### Daily PySpark Interview Practice — 2026-12-11

- [Inventory Ledger Reconstruction & Overdraw Detection](daily/2026-12-11-inventory-ledger-reconstruction.py) — reconstructs warehouse/SKU on-hand quantities from ordered receipts and shipments using a deterministic cumulative window, flags the first overdraw movement, quarantines invalid movement contracts, and compares a readable baseline with a narrow-projection/broadcast-opening-balance path. Includes expected ending-balance assertions, output-equivalence checks, physical-plan inspection, snapshot/late-arrival trade-offs, and interview follow-ups.

Run with `spark-submit daily/2026-12-11-inventory-ledger-reconstruction.py` on PySpark 3.3+.

### Daily PySpark Interview Practice — 2026-12-04

- [Referential Integrity Audits & Safe Dimension Enrichment](daily/2026-12-04-referential-integrity-audits.py) — validates nullable and unknown fact keys, detects duplicate dimension business keys, prevents join fan-out by excluding ambiguous keys, and compares a readable baseline with projected broadcast-assisted joins. Includes deterministic sample DataFrames, expected status counts, baseline/optimized equivalence assertions, physical-plan inspection, optimization trade-offs, and interview follow-ups.

Run with `spark-submit daily/2026-12-04-referential-integrity-audits.py` on PySpark 3.x.

# Pyspark-PlayGround

## Overview
This repository contains a **comprehensive, interview-focused PySpark project** built on the BigMart Sales dataset. The project is designed to demonstrate **real-world Spark data engineering skills**, covering both **core transformations** and **advanced performance optimization techniques** commonly discussed in data engineering interviews.

All examples are written in **pure PySpark (Spark 3.x)** and are **fully compatible with Databricks Runtime**, requiring only minor environment-specific adjustments.

---

## Objectives

- Demonstrate hands-on PySpark expertise using a realistic retail dataset
- Cover commonly asked **interview scenarios and edge cases**
- Showcase **performance tuning, scalability, and fault tolerance** concepts
- Provide production-style, readable, and reusable code

---

## Dataset

**BigMart Sales Dataset (CSV)**

**Key Columns:**
- Item_Identifier
- Item_Weight
- Item_Fat_Content
- Item_Visibility
- Item_Type
- Item_MRP
- Outlet_Identifier
- Outlet_Establishment_Year
- Outlet_Size
- Outlet_Location_Type
- Outlet_Type
- Item_Outlet_Sales

---

## Project Structure

```
bigmart-pyspark-interview/
│
├── Data/
│   ├── BigMart Sales.csv          # Main retail dataset used in PySpark scenarios
│   └── drivers.json               # Additional JSON sample data
│
├── common/
│   └── spark_session.py        # Centralized SparkSession (local use)
│
├── scenarios/                  # Independent, interview-focused scenarios
│   ├── 01_read_with_schema.py
│   ├── 02_schema_validation.py
│   ├── 03_null_analysis.py
│   ├── 04_fill_missing_values.py
│   ├── 05_case_when_column.py
│   ├── 06_data_standardization.py
│   ├── 07_basic_aggregations.py
│   ├── 08_window_ranking.py
│   ├── 09_deduplication.py
│   ├── 10_top_n_per_group.py
│   ├── 11_percentage_contribution.py
│   ├── 12_complex_filtering.py
│   ├── 13_feature_engineering_outlet_age.py
│   ├── 14_pivot_sales.py
│   ├── 15_broadcast_join.py
│   ├── 16_cache_and_persist.py
│   ├── 17_explain_plan.py
│   ├── 18_repartition_vs_coalesce.py
│   ├── 19_skew_handling_salt.py
│   ├── 20_checkpoint_example.py
│   └── advanced_pyspark_interview_scenarios.py  # Consolidated end-to-end pipeline
│
└── interview/                  # Question bank for interview preparation
    ├── data_engineer_2yr_scenarios.md         # Scenario-based DE Q&A (2 years experience)
    ├── data_engineering_questions.md           # Core DE interview Q&A
    ├── cloud_data_engineering_questions.md     # Cloud DE interview Q&A
    ├── pyspark_questions.md                    # PySpark interview Q&A
    ├── spark_sql_questions.md                  # Spark SQL interview Q&A
    ├── Data creation.dbquery.ipynb
    └── Find 2nd highest salary.dbquery.ipynb
```

---

## Key Concepts Covered

### Core PySpark
- Explicit schema definition
- Null handling strategies
- Column transformations (CASE WHEN, string functions)
- Aggregations and groupBy operations
- Window functions (ranking, Top-N problems)

### Performance Optimization
- Broadcast joins
- Repartition vs coalesce
- Cache vs persist
- Explain plans (logical & physical)
- Small files problem mitigation

### Advanced & Real-World Scenarios
- Adaptive Query Execution (AQE)
- Data skew handling (manual salting + AQE)
- Checkpointing and DAG truncation
- Partition pruning
- Schema evolution with Parquet
- Idempotent and partitioned writes
- Data quality checks
- Accumulators and broadcast variables

---

## Databricks Compatibility

This project is **Databricks-ready**.

### Required Adjustments on Databricks

1. **File paths**
   ```python
   # Local
   "/Volumes/raw-data/git/allfiles/BigMart Sales.csv"

   # Databricks
   "dbfs:/FileStore/bigmart/BigMart_Sales.csv"
   ```

2. **SparkSession**
   - Databricks provides `spark` automatically
   - Remove manual `SparkSession.builder` calls

3. **Checkpoint directory**
   ```python
   spark.sparkContext.setCheckpointDir("dbfs:/tmp/spark_checkpoints")
   ```

---

## How to Run

### Local
```bash
spark-submit scenarios/01_read_with_schema.py
```

### Databricks
- Upload files to Workspace or Repo
- Attach to a cluster
- Run as notebooks or Python scripts

---

## Interview Positioning

This project supports interview discussions around:

- Spark performance tuning and scalability
- Handling large datasets with skew and joins
- Fault tolerance and pipeline reliability
- Writing production-quality PySpark code

**Suggested interview summary:**
> "I built an end-to-end PySpark project covering AQE, broadcast joins, skew handling, checkpointing, and performance optimization on Databricks-compatible Spark 3.x."

---

## Interview Preparation Content

The `interview/` folder now includes both **scenario-based** and **topic-based** question sets tailored for data engineers.

### 1) Scenario-Based Questions (2 Years Experience)

Use `interview/data_engineer_2yr_scenarios.md` to practice practical, real-world debugging and design discussions commonly asked for data engineers with around 2 years of experience.

Covered themes include:
- Pipeline bottlenecks and OOM debugging
- Late-arriving data handling in streaming systems
- Schema evolution and backward compatibility
- Cloud cost optimization without breaking SLA
- Failure recovery and idempotency design

### 2) Topic-Based Interview Question Banks

- `interview/data_engineering_questions.md`: ETL, partitioning, schema evolution, Kafka, monitoring, optimization
- `interview/cloud_data_engineering_questions.md`: Cloud storage, IAM, serverless ETL, Iceberg, cloud monitoring
- `interview/pyspark_questions.md`: Core PySpark APIs, partitioning, cache vs persist, joins and transformations
- `interview/spark_sql_questions.md`: Spark SQL fundamentals, temp views, joins, Hive support, UDFs

### Recommended Practice Plan

1. Start with one scenario question and explain your solution out loud.
2. Map your explanation to a matching script under `scenarios/`.
3. Add trade-offs (performance, cost, reliability) as if speaking in a live interview.
4. Finish with a concise production-ready approach.

---

## Daily PySpark Interview Practice

### Latest Practice — 2026-12-03

- [Interval Overlap Detection with Running Window Maxima](daily/2026-12-03-interval-overlap-detection.py) — detects conflicting resource reservations using half-open interval semantics, quarantines invalid intervals, and compares a pairwise self-join with a sorted window that tracks the maximum prior end time. Includes nested-interval edge cases, exact conflict-pair and row assertions, formatted physical-plan inspection, and performance trade-offs.

Run with `spark-submit daily/2026-12-03-interval-overlap-detection.py` on PySpark 3.x.



### Latest Practice — 2026-12-02

- [Range Partitioning & Sorted Partition Writes](daily/2026-12-02-range-partitioning-and-sorted-partition-writes.py) — compares hash repartitioning with sampled range repartitioning for timestamped clickstream events, then applies deterministic partition-local sorting. Includes realistic in-memory DataFrames, row-equivalence and financial-control assertions, local-sort and non-overlapping range-boundary checks, formatted physical-plan inspection, AQE/sampling/skew trade-offs, storage-pruning caveats, and interview follow-ups.

Run with `spark-submit daily/2026-12-02-range-partitioning-and-sorted-partition-writes.py` on PySpark 3.x.


### Latest Practice — 2026-12-01

- [Deterministic Row Hashing & Snapshot Change Detection](daily/2026-12-01-deterministic-row-hashing-and-change-detection.py) — compares current and incoming customer snapshots, normalizes business attributes, and classifies inserts, updates, unchanged rows, and deletes. Compares null-safe column-by-column matching with a narrow SHA-256 fingerprint join; explains explicit null serialization, unique-key requirements, collision trade-offs, shuffle-width reduction, and when hashing may not outperform direct comparisons. Includes realistic in-memory DataFrames, expected classification/count assertions, formatted physical-plan inspection, and interview follow-ups.

Run with `spark-submit daily/2026-12-01-deterministic-row-hashing-and-change-detection.py` on PySpark 3.x.


### Latest Practice — 2026-11-30

- [Cardinality-Safe Dimension Enrichment & Join Amplification Detection](daily/2026-11-30-cardinality-safe-dimension-enrichment.py) — profiles customer-dimension key cardinality before fact enrichment, collapses deterministic replay duplicates, quarantines conflicting business payloads, and preserves missing/conflicting fact keys with explicit statuses. Compares an unsafe left-join baseline with a guarded narrow-projection/broadcast path, and asserts row-count preservation, non-inflated financial totals, status counts, and deterministic winner selection.

Run with `spark-submit daily/2026-11-30-cardinality-safe-dimension-enrichment.py` on PySpark 3.x.


### Latest Practice — 2026-11-29

- [Time-Based Rolling Metrics with RANGE Windows](daily/2026-11-29-range-window-rolling-metrics.py) — calculates an inclusive trailing 7 × 24-hour sales total for irregular store events. Compares a self-join baseline with a value-based RANGE window, explains duplicate-timestamp peer semantics versus ROWS frames, and includes exact expected-value assertions, output-equivalence checks, physical-plan inspection, skew/precision trade-offs, and interview follow-ups.

Run with `spark-submit daily/2026-11-29-range-window-rolling-metrics.py` on PySpark 3.x.


### Latest Practice — 2026-11-25

- [Time-Zone-Safe Event Timestamp Normalization & DST Handling](daily/2026-11-25-timezone-safe-event-timestamps.py) — parses offset-bearing ISO-8601 events into canonical UTC instants, derives region-local business dates from an IANA time-zone lookup, and quarantines malformed timestamps or unknown regions. Includes New York's repeated fall-back hour, UTC-versus-local-date assertions, baseline and broadcast-lookup implementations, output-equivalence checks, formatted physical-plan inspection, production caveats, and interview follow-ups.

Run with `spark-submit daily/2026-11-25-timezone-safe-event-timestamps.py` on PySpark 3.x.


### Latest Practice — 2026-11-15

- [Nested JSON Parsing, Schema Evolution & Malformed-Record Quarantine](daily/2026-11-15-nested-json-schema-evolution-and-quarantine.py) — parses two producer contract versions with explicit schemas, unions additive fields by name, retains malformed payloads through a corrupt-record column, and routes semantic failures to quarantine with multiple reason codes. Compares item-level explode/groupBy metrics with an in-array higher-order aggregation that avoids row expansion and a shuffle; includes realistic nested event DataFrames, V1/V2 compatibility assertions, expected order totals, physical-plan inspection, optimization guidance, and interview follow-ups.

Run with `spark-submit daily/2026-11-15-nested-json-schema-evolution-and-quarantine.py` on PySpark 3.1+.



### Latest Practice — 2026-11-14

- [Partition Pruning, Column Pruning & Small-File-Aware Parquet Layout](daily/2026-11-14-partition-pruning-and-small-files.py) — compares unpartitioned and month-partitioned Parquet sales layouts, applies a direct partition-key predicate and narrow projection, verifies identical October results and totals, and inspects formatted physical plans. Includes realistic in-memory retail data, assertions, partition-directory checks, and guidance on file sizing, repartition versus coalesce, and avoiding high-cardinality partition keys.

- [Leakage-Safe, Deterministic Stratified Train/Validation/Test Splits](daily/2026-11-14-leakage-safe-stratified-splits.py) — demonstrates why event-level random splits can leak customer entities across model datasets, then assigns one stable split per customer using hash ordering within churn-label strata. Compares a randomSplit baseline with exact 60/20/20 class allocation, applies a narrow broadcast assignment map to event facts, and asserts class counts, entity isolation, row preservation, and stability after repartitioning.

Run the stratified-split exercise with `spark-submit daily/2026-11-14-leakage-safe-stratified-splits.py` on PySpark 3.x. The partition-pruning exercise is also available in the same folder.


### Latest Practice — 2026-11-13

- [Priority-Based Inventory Allocation with Cumulative Windows](daily/2026-11-13-priority-inventory-allocation.py) — allocates warehouse/SKU stock to order lines in deterministic priority, timestamp, and line-ID order. Compares a baseline left join with a projected broadcast-inventory join, uses a preceding-row cumulative window to calculate partial fulfillment and unfilled quantities, and validates result equivalence, expected allocations, and stock-capacity limits.

- [Spark Accumulators vs DataFrame-Native Data-Quality Metrics](daily/2026-11-13-accumulators-vs-dataframe-quality-metrics.py) — contrasts diagnostic accumulator counters with authoritative DataFrame-native rule metrics for a payments ingestion pipeline. Compares repeated per-rule count actions with a single aggregation, classifies overlapping quality failures, separates valid and quarantined events, and explains caching and accumulator retry/recomputation caveats.

Run with `spark-submit daily/2026-11-13-accumulators-vs-dataframe-quality-metrics.py` on PySpark 3.x. The priority-allocation exercise is also available in the same folder.

### Latest Practice — 2026-11-12

- [Skew-Aware Two-Phase Aggregations with Deterministic Salting](daily/2026-11-12-skew-aware-aggregations.py) — builds a deliberately skewed clickstream DataFrame, profiles tenant concentration, and compares a baseline groupBy with a two-stage salted aggregation. Includes stable hash-based salt assignment, additive count/sum merging, exact equivalence and expected-result assertions, salt-distribution checks, formatted physical plans, optimization trade-offs, and interview follow-ups.

- [NULL Semantics, NOT IN & Left Anti Joins](daily/2026-11-12-null-semantics-and-anti-joins.py) — explains SQL three-valued logic when exclusion lists contain NULL, contrasts NOT IN with equality-based and NULL-safe left anti joins, and implements an explicit quarantine policy for missing customer keys. Includes duplicate suppression keys, an optimized broadcast anti-join path for a small reference set, deterministic assertions, physical-plan inspection, and interview follow-ups.

Run the skew-aware aggregation exercise with `spark-submit daily/2026-11-12-skew-aware-aggregations.py` on PySpark 3.x. The NULL-semantics exercise is also available in the same folder.

### Previous Practice — 2026-11-11

### Latest Practice — 2026-11-11

- [Effective-Dated Temporal Joins & Point-in-Time Lookups](daily/2026-11-11-effective-dated-temporal-joins.py) — enriches order events with the product price valid at each event timestamp using half-open effective-date intervals. Compares a readable range join with a projected broadcast-dimension path, preserves unmatched/null-timestamp events, validates interval basics and one-row-per-event results, and asserts boundary-date correctness.

- [Native Geospatial Expressions vs Python UDF](daily/2026-11-11-native-geospatial-expressions-vs-udf.py) — calculates delivery-to-hub great-circle distance, validates missing/invalid coordinates, and classifies serviceability. Compares a regular Python UDF with native Spark SQL expressions, verifies numerical equivalence, and uses a broadcast hub dimension with a narrow projection for the optimized path.

- [Rolling Demand Features & Leakage-Safe Forecasting](daily/2026-11-11-rolling-demand-forecast-features.py) — builds store/SKU lag features, prior-only rolling statistics, price-change and calendar features, next-day labels, demand-spike flags, baseline MAE, and feature-completeness checks. Includes deterministic in-memory DataFrames, assertions against target leakage, formatted plan inspection, and forecasting interview follow-ups.

Run the geospatial exercise with `spark-submit daily/2026-11-11-native-geospatial-expressions-vs-udf.py` on Spark 3.x. The rolling-demand exercise is also available in the same folder.


New date-based practice scripts are added under `daily/`. Each script includes a practical interview problem, sample DataFrames, a runnable PySpark solution, optimization guidance, expected results/assertions, and follow-up interview questions.

### Latest Practice

- [2026-11-06 — Approximate Aggregations for API Observability](daily/2026-11-06-approximate-aggregations-api-observability.py): compare exact and HyperLogLog++ approximate unique-user counts, calculate grouped P50/P95/P99 latency and error indicators, inspect frequent endpoint candidates, and validate approximation accuracy on deterministic API events.
- [2026-10-30 23:00 — Skew-Aware Joins with Deterministic Salting](daily/2026-10-30-2300-skew-aware-joins.py): detect hot keys, distribute fact rows across deterministic salt buckets, selectively replicate hot dimension rows, and assert that salted and baseline aggregates match.
- [2026-10-30 — Event-Time Sessionization and Late-Arriving Events](daily/2026-10-30-event-time-sessionization.py): build deterministic inactivity-gap sessions with `lag` and cumulative windows; handle out-of-order arrivals, exact-threshold gaps, invalid records, and session boundary changes caused by late data.
- [2026-10-28 — Nested Arrays, Explode, and Order Analytics](daily/2026-10-28-nested-arrays-order-analytics.py): compare item-level SKU aggregation using `explode` with an in-array higher-order `aggregate` for order totals, including empty/null arrays and result assertions.
- [2026-10-27 — Incremental Loads, Late-Arriving Records, and Deduplication](daily/2026-10-27-incremental-load-late-arrivals.py): compare a straightforward snapshot merge approach with an incremental candidate approach using an ingestion-time lookback, deterministic latest-record selection, and assertions for idempotent final-state results.

Run the latest example locally with:

```bash
spark-submit daily/2026-11-06-approximate-aggregations-api-observability.py
```

Previous practice: [2026-10-30 23:00 — Skew-Aware Joins with Deterministic Salting](daily/2026-10-30-2300-skew-aware-joins.py).

The daily scripts use small in-memory sample datasets unless a practice explicitly requires an external source or service.

---

## Future Enhancements

- Delta Lake implementation (MERGE, time travel)
- Unity Catalog integration
- Databricks SQL dashboards
- Streaming version of the pipeline

---

## Author

Swapnil  
Application Developer | Data Engineering & PySpark

---

## Tags

**Technologies:**  
PySpark, Apache Spark, Spark SQL, Databricks, Azure Databricks

**Concepts:**  
Big Data, Data Engineering, ETL Pipelines, Performance Optimization, Distributed Computing

**Spark Features:**  
Adaptive Query Execution (AQE), Broadcast Join, Window Functions, Checkpointing, Partition Pruning, Schema Evolution, Data Skew Handling

**Use Cases:**  
Interview Preparation, Production-Ready Pipelines, Retail Analytics, Batch Processing

---

## License

This project is intended for **learning, interview preparation, and demonstration purposes**. Thanks for visiting

### Hourly Data Engineering Practice — 2026-10-31 00:03

- [Schema Drift Normalization and Row-Level Quarantine](daily/2026-10-31-0003-schema-drift-normalization.py) — a runnable PySpark scenario that normalizes three customer source schema versions into a stable contract, safely casts changing identifiers, routes invalid rows to quarantine with reason codes, and selects the latest valid customer state deterministically.
- Includes explicit source schemas, in-memory sample DataFrames, expected row-count/customer assertions, optimization guidance, and production/Delta Lake interview follow-ups.

Run with `spark-submit daily/2026-10-31-0003-schema-drift-normalization.py` on Spark 3.2+.


### Hourly Data Engineering Practice — 2026-10-31 01:04

- [Partition-Aware Writes & Small-File Mitigation](daily/2026-10-31-0104-partitioned-writes-small-files.py) — a runnable PySpark scenario comparing an unkeyed repartition with a repartition aligned to the Parquet output partition key, then validating read-back row counts, unique transaction IDs, and output file counts.
- Includes 1,200 deterministic sample transactions, physical-plan inspection, a cautious small-extract coalesce example, file-layout trade-offs, optimization guidance, and interview follow-ups.

Run with `spark-submit daily/2026-10-31-0104-partitioned-writes-small-files.py` on PySpark 3.3+.


### Hourly Data Engineering Practice — 2026-10-31 02:00

- [Order Lifecycle State-Machine Validation](daily/2026-10-31-0200-order-state-machine-validation.py) — a runnable PySpark scenario that deduplicates replayed event IDs, orders each order's event timeline deterministically, validates allowed state transitions, identifies invalid jumps, and calculates delivery lifecycle durations and current observed states.
- Includes explicit in-memory event schemas, a replay with a later ingestion timestamp, successful/cancelled/in-progress orders, expected-result assertions, formatted physical-plan inspection, optimization guidance, and interview follow-ups.

Run with spark-submit daily/2026-10-31-0200-order-state-machine-validation.py on PySpark 3.3+.


### Hourly Data Engineering Practice — 2026-10-31 03:01

- [Reusable Data-Quality Rule Engine & Row-Level Quarantine](daily/2026-10-31-0301-data-quality-rule-engine.py) — a runnable PySpark scenario that applies declarative customer checks for required fields, email format, country-domain membership, credit-limit range, timestamp chronology, and duplicate business keys; every invalid row is retained with all matching rule codes.
- Includes explicit schemas, deterministic in-memory sample data, a broadcast reference lookup, rule-level failure metrics, expected row-count/customer-ID assertions, persistence guidance for repeated actions, and production interview follow-ups.

Run with `spark-submit daily/2026-10-31-0301-data-quality-rule-engine.py` on PySpark 3.3+.

### Daily PySpark Practice — 2026-10-31 (03:58)

- [Structured Streaming Watermarks & Event-Time Windows](daily/2026-10-31-0358-structured-streaming-watermarks.py) — deterministic batch assertions plus an optional file-source streaming pipeline.
- Topics: replay deduplication, event-time tumbling windows, watermark-based state retention, append-mode output, checkpointing, and streaming operations.

### Hourly Data Engineering Practice — 2026-10-31 04:58

- [Conservative Customer Entity Resolution & Survivorship](daily/2026-10-31-0458-customer-entity-resolution.py) — a runnable PySpark scenario that normalizes CRM, billing, and support records, creates conservative exact-match blocking keys, assigns deterministic exercise entity IDs, applies field-level non-null survivorship by source priority, and flags conflicting/shared phone numbers for stewardship.
- Includes explicit schemas, seven realistic source records, expected entity/survivorship assertions, formatted physical-plan inspection, optimization and privacy guidance, and interview follow-ups. Run with `spark-submit daily/2026-10-31-0458-customer-entity-resolution.py` on PySpark 3.3+.


### Hourly Data Engineering Practice — 2026-10-31 06:00

- [Pipeline Lineage Graph Traversal & Downstream Impact Analysis](daily/2026-10-31-0600-pipeline-lineage-impact-analysis.py) — a runnable PySpark scenario that builds a medallion-style dependency graph, performs breadth-first downstream impact traversal with shortest dependency depth, validates edge references, and derives topological execution layers using Kahn's algorithm.
- Includes deterministic sample nodes/edges, assertions for expected impacted jobs and DAG levels, deliberate orphan-edge and cycle tests, formatted physical-plan inspection, optimization guidance, and interview follow-ups. Run with `spark-submit daily/2026-10-31-0600-pipeline-lineage-impact-analysis.py` on PySpark 3.3+.


### Hourly Data Engineering Practice — 2026-10-31 07:02

- [Telemetry Wide-to-Long Normalization & Quality Validation](daily/2026-10-31-0702-telemetry-wide-to-long-quality.py) — a runnable PySpark scenario that unpivots wide device metrics into a metric-grain fact, validates values against a broadcast threshold dimension, preserves missing measurements, computes event completeness and device-hour quality rollups, and pivots the data back to its source contract.
- Includes explicit schemas, deterministic in-memory telemetry, expected status-count and reconstruction assertions, formatted physical-plan inspection, optimization guidance, and interview follow-ups. Run with `spark-submit daily/2026-10-31-0702-telemetry-wide-to-long-quality.py` on PySpark 3.3+.


### Hourly Data Engineering Practice — 2026-10-31 07:55

- [Idempotent File Ingestion, Durable Manifest & Quarantine](daily/2026-10-31-0755-idempotent-file-ingestion-manifest.py) — a runnable PySpark scenario that validates landing-file metadata, removes repeated discoveries, quarantines conflicting checksums and mutated processed files, anti-joins against a durable processed manifest, deduplicates rows within new files, and separates accepted records from row-level quarantine.
- Includes explicit in-memory schemas and sample manifests, expected file/row assertions, per-file accounting, physical-plan inspection, Delta-style transactional write guidance, small-file and broadcast considerations, and interview follow-ups. Run with spark-submit daily/2026-10-31-0755-idempotent-file-ingestion-manifest.py on PySpark 3.3+.


### Daily PySpark Interview Practice — 2026-10-31

- [Multi-Dimensional Aggregations with rollup(), cube(), and grouping_id()](daily/2026-10-31-multidimensional-rollups.py) — a runnable retail analytics exercise that builds hierarchical regional subtotals with `rollup()` and all dimensional combinations with `cube()`, using `grouping_id()` to distinguish genuine NULL dimension values from subtotal rows.
- Includes explicit DataFrame schemas, realistic completed/cancelled orders, expected revenue and order-count assertions, formatted physical-plan inspection, aggregation/shuffle optimization guidance, and interview follow-up questions.

Run with `spark-submit daily/2026-10-31-multidimensional-rollups.py` on PySpark 3.x.


### Daily PySpark Interview Practice — 2026-11-02

- [SCD Type 2 Customer Dimension with Change Detection](daily/2026-11-02-scd-type-2-customer-dimension.py) — a runnable PySpark exercise that compares a partial customer change feed with current dimension rows, expires changed versions, inserts new/current versions, preserves history, and validates half-open effective-date intervals.
- Includes explicit schemas, realistic customer data, null-safe attribute comparisons, baseline and broadcast-assisted change detection, expected-state assertions, join/cache optimization guidance, late-arriving-change caveats, and interview follow-ups.

Run with `spark-submit daily/2026-11-02-scd-type-2-customer-dimension.py` on PySpark 3.3+.


### Daily PySpark Interview Practice — 2026-11-06

- [CDC Upserts, Deletes & Idempotent Snapshots](daily/2026-11-06-cdc-upsert-delete-idempotency.py) — a runnable PySpark exercise that canonicalizes replayed CDC events, selects the latest source version deterministically, applies inserts/updates/deletes with tombstones, rejects stale late-arriving versions, and verifies repeat-batch idempotency.
- Includes explicit schemas, in-memory customer event/current-state DataFrames, expected final-state assertions, version-ordering trade-offs, and interview follow-ups on source LSNs, Delta MERGE, tombstone retention, and atomic watermark advancement.

Run with `spark-submit daily/2026-11-06-cdc-upsert-delete-idempotency.py` on PySpark 3.3+.


### Latest Practice — 2026-11-23: Customer Touch Attribution

- [Deterministic Customer-Level Multi-Touch Attribution](daily/2026-11-23-customer-touch-attribution.py) — deduplicates replayed events, applies a 30-day last-non-direct attribution rule, preserves direct conversions without overwriting prior marketing touches, enriches with a broadcast campaign dimension, and builds channel-level conversion/revenue metrics.
- Includes deterministic tie-breaking, expected assertions, physical-plan inspection, range-join optimization guidance, and interview follow-ups. Run with `spark-submit daily/2026-11-23-customer-touch-attribution.py` on PySpark 3.x.
- [Decimal Precision, FX Conversion & Financial Rounding](daily/2026-11-23-decimal-precision-and-fx-conversion.py) — converts settled multi-currency payments with DecimalType, deterministically selects preferred provider rates, quarantines missing amounts/rates, and compares per-line versus post-aggregation rounding. Includes baseline and broadcast-join paths, daily/overall INR control totals, equivalence assertions, physical-plan inspection, and interview follow-ups. Run with `spark-submit daily/2026-11-23-decimal-precision-and-fx-conversion.py` on PySpark 3.x.


### Latest Practice — 2026-11-28

- [Multi-Level Bill of Materials Explosion & Cycle Detection](daily/2026-11-28-bill-of-materials-explosion-and-cycle-detection.py) — validates BOM parent/child references and positive quantities, iteratively expands root assemblies with path-local cycle detection, multiplies quantities along each path, and aggregates terminal-component requirements across converging paths. Compares baseline joins with a cached/broadcast edge lookup for a small reusable BOM, quarantines malformed edges, and asserts expected leaf quantities, the detected cycle path, and baseline/optimized output equivalence.

Run with `spark-submit daily/2026-11-28-bill-of-materials-explosion-and-cycle-detection.py` on PySpark 3.x.

### Latest Practice — 2026-11-27

- [Multi-Source Settlement Reconciliation with Union-Based Aggregation](daily/2026-11-27-multi-source-settlement-reconciliation.py) — reconciles transaction-level ledger and processor feeds by a composite settlement/currency key, quarantines incomplete records, and classifies matches, amount mismatches, and one-sided settlements. Compares aggregate-then-full-outer-join with a union plus conditional aggregation that can reduce shuffle stages; includes DecimalType amounts, tolerance-based assertions, output equivalence checks, a formatted physical-plan inspection, optimization trade-offs, and interview follow-ups.

Run with `spark-submit daily/2026-11-27-multi-source-settlement-reconciliation.py` on PySpark 3.x.

### Latest Practice — 2026-11-26

- [Structured Streaming Deduplication & Idempotent foreachBatch Writes](daily/2026-11-26-structured-streaming-idempotent-foreachbatch.py) — demonstrates event-time watermarks, bounded duplicate state, invalid-event filtering, micro-batch aggregation, and deterministic per-batch output. Explains why foreachBatch is at-least-once by default, why batch IDs alone do not deduplicate business events across batches, and how a production MERGE/UPSERT keyed by event_id strengthens sink idempotency.

Run with `spark-submit daily/2026-11-26-structured-streaming-idempotent-foreachbatch.py` on Spark 3.5+. The sample uses a local JSON file stream and includes aggregate assertions.

### Daily Practice — 2026-12-10

- [Shared Transformations, Multi-Sink Fan-Out & Idempotent Batch Outputs](daily/2026-12-10-multi-sink-fanout-idempotency.py) — A runnable PySpark scenario that deduplicates replayed events, builds a shared curated DataFrame, compares recomputation with persistence, fans out to silver/gold/quarantine outputs, validates reconciliation, and verifies Parquet read-back.

### Daily PySpark Interview Practice — 2026-12-23

- [Deterministic Top-N per Group with Tie Handling](daily/2026-12-23-deterministic-top-n-with-ties.py) — a runnable retail analytics exercise that canonicalizes replayed transaction lines, computes net product sales by branch, and returns the top two products while preserving ties at the cutoff. Compares a straightforward and narrow-projection implementation, uses DecimalType for currency, validates deterministic expected results, and discusses dense_rank versus rank/row_number, replay ordering, AQE, and shuffle inspection.

Run with `spark-submit daily/2026-12-23-deterministic-top-n-with-ties.py` on PySpark 3.3+.
