# Data Engineer Interview Guide (14–16 LPA Prep)

High-signal talking points tied directly to this repository so you can defend every architectural choice during technical rounds.

---

## 1. 60-Second Project Pitch
> "I built an end-to-end **Customer Churn Lakehouse Platform** using Medallion architecture. It ingests messy multi-source data—CDC customer updates, billing ledgers, support tickets, and semi-structured JSONL usage telemetry—into partitioned Bronze Parquet with metadata lineage and a Dead Letter Queue for malformed events. The Silver layer runs on **PySpark** (with a DuckDB parity engine for fast CI) to deduplicate replays, standardize messy strings, and build **SCD Type 2** history using SHA-256 hash diffs and window functions. Declarative YAML data quality contracts act as hard gates between layers and log audit metrics to DuckDB. The Gold layer is modeled as a **Star Schema** in **dbt** with MRR/NRR KPIs and an ML-ready churn feature mart, orchestrated by an idempotent **Airflow DAG** and verified on every push with **GitHub Actions CI**."

---

## 2. Core Technical Questions You Will Be Asked

### Q1. How do you guarantee idempotency and handle backfills?
- **Answer:** Bronze ingestion writes to `ingest_date=<batch_date>` and replaces only that partition directory before writing snappy Parquet. Rerunning `batch_date=2026-12-25` twice produces identical row counts and no duplicates. In Airflow, every task templates `{{ ds }}`, so backfilling any historical date only overwrites that date's slice.
- **File to cite:** `src/ingestion/bronze_ingest.py`, `orchestration/dags/churn_lakehouse_dag.py`

### Q2. Walk me through how you implemented SCD Type 2 in PySpark.
- **Answer:** First deduplicate exact CDC replays with `ROW_NUMBER() OVER (PARTITION BY customer_id, updated_at)`. Then compute a `SHA-256` hash over tracked business attributes (`segment`, `region`, `plan_id`, `status`, `monthly_charge`). Use `LAG(row_hash)` to drop unchanged consecutive snapshots so we don't bloat history. Finally, assign `valid_from = updated_at`, `valid_to = COALESCE(LEAD(updated_at) - 1µs, '9999-12-31 23:59:59')`, and `is_current = next_valid_from IS NULL`. Surrogate key `customer_sk` hashes `(customer_id, valid_from)`.
- **File to cite:** `src/transform/silver_spark.py`

### Q3. How do you handle bad/malformed records in streaming or JSONL ingestion?
- **Answer:** Never silently drop or blindly crash the entire batch for isolated corrupt events. In `bronze_ingest.py` and `event_consumer.py`, JSON parse errors and records missing required keys (`event_id`, `customer_id`, `event_ts`, `event_type`) are routed to `data/dlq/` with the line number, error reason, raw payload, and `_batch_id` for replay after upstream fixes. Combine with a DLQ ratio SLA alert (`max_dlq_ratio: 0.05`).

### Q4. How would you optimize this PySpark job at 100GB+ scale?
- Tune `spark.sql.shuffle.partitions` based on target partition file size (~128MB–256MB per Parquet file) to avoid the small-files problem.
- Enable **Adaptive Query Execution (AQE)** (`spark.sql.adaptive.enabled=true`) for skew join optimization and dynamic coalescing.
- Use **Broadcast Hash Joins** when joining large event/fact tables with small dimension tables (`dim_plan`).
- Partition large event tables by `event_date` and periodically `OPTIMIZE` / `Z-ORDER` by `customer_id` on Delta Lake or Iceberg.
- Avoid `.collect()` and Python UDFs—stick to Catalyst-optimizable native `pyspark.sql.functions`.

### Q5. How does your data quality framework differ from just checking row counts?
- **Answer:** Declarative YAML contracts (`configs/quality_contracts.yaml`) enforce 6 check dimensions across layers: existence/min rows, required schema columns, uniqueness, null-ratio thresholds, accepted enum values, numeric bounds, and **foreign-key referential integrity** (orphan detection). Plus dbt runs generic + custom singular tests (`assert_valid_scd2_windows.sql`, `assert_mrr_non_negative.sql`, `assert_churn_rate_bounds.sql`). All outcomes are stored in `ops.quality_check_results`.

### Q6. Data Analyst → Data Engineer bridge: How do you talk about business impact?
- Always tie engineering work to business outcomes:
  - *"Instead of rebuilding ad-hoc SQL churn spreadsheets every week, the `mart_churn_features` table delivers automated 7d/30d rolling usage drops, payment failure flags, ticket escalation counts, and risk tiers—so Customer Success teams can target `MRR at Risk` accounts proactively."*
  - *"By modeling `dim_customer` as SCD2 and tracking MRR movements (`new`, `expansion`, `contraction`, `retained`), Finance gets auditable Net Revenue Retention (NRR) without conflicting spreadsheet numbers."*

---

## 3. High-ROI SQL Topics to Revise Before Interviews (14–16 LPA)
1. **Window functions:** `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG/LEAD`, running totals, rolling 7d/30d frames (`RANGE BETWEEN INTERVAL`).
2. **Gaps & Islands** (active login streaks, sessionization).
3. **Deduplication** and **SCD Type 2 merges** (`MERGE INTO`).
4. **Query tuning:** Partition pruning, predicate pushdown, avoiding `SELECT *`, join skew, CTE vs temp table materialization.
5. **Python/PySpark coding:** Reading/transforming nested JSON, handling nulls safely, `groupBy`/`agg`, broadcast joins, salting skewed keys, writing unit tests with `pytest`.
