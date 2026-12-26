# Customer Churn Lakehouse & Analytics Engineering Platform

[![CI](https://github.com/sadiqsm13/customer-churn-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/sadiqsm13/customer-churn-data-platform/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/Python-3.12-blue)
![PySpark 4.3](https://img.shields.io/badge/PySpark-4.3-orange)
![dbt Core](https://img.shields.io/badge/dbt--duckdb-1.12-ff694b)
![DuckDB](https://img.shields.io/badge/DuckDB-2.0-yellow)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10-017cee)
![Docker](https://img.shields.io/badge/Docker-ready-2496ed)

An end-to-end **production-style Data Engineering portfolio project** implementing a **Medallion Lakehouse (Bronze → Silver → Gold)** for SaaS/telecom customer churn analytics and ML feature generation. Built to run 100% locally with zero cloud bills while mirroring enterprise AWS / Azure / Databricks architectures.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["Raw Multi-Source Feeds"]
        C["customers.csv (CDC / dirty)"]
        S["subscriptions.csv (billing)"]
        U["usage_events.jsonl (telemetry)"]
        T["support_tickets.csv (SLA/CSAT)"]
        ST["Streaming Spool (Kafka/Redpanda)"]
    end

    subgraph Bronze["Bronze Layer (Raw Parquet)"]
        BP["ingest_date=YYYY-MM-DD Snappy Parquet + Lineage Metadata"]
        DLQ["Dead Letter Queue (data/dlq/)"]
    end

    subgraph Silver["Silver Layer (PySpark / DuckDB)"]
        SC["Dedup + Normalize + Type Cast"]
        SCD["SCD Type 2 (SHA-256 Hash Diff + Window Functions)"]
    end

    subgraph Gold["Gold Layer (dbt + DuckDB Warehouse)"]
        CORE["Star Schema: dim_customer, dim_plan, dim_date, fct_*"]
        MART["Marts: mart_churn_kpis, mart_churn_features, mart_executive_summary"]
        SNAP["dbt Snapshot: snap_customer_plan"]
    end

    subgraph Ops["Quality, Orchestration & Serving"]
        DQ["YAML Quality Contracts (79/79 Checks)"]
        AF["Airflow DAG (Retries, SLA, Backfills)"]
        RPT["HTML Executive & Pipeline Report"]
    end

    C & S & U & T --> BP
    ST --> BP
    U & ST -. "malformed / missing keys" .-> DLQ
    BP --> DQ --> SC --> SCD --> DQ
    SCD --> CORE --> MART
    CORE --> SNAP
    MART --> RPT
    AF -. orchestrates .-> BP & SC & CORE
```

---

## Key Data Engineering Capabilities

- **Medallion Lakehouse Architecture:** Immutable raw **Bronze**, cleaned/conformed **Silver**, and analytics/ML **Gold** layers backed by Snappy Parquet and DuckDB.
- **Idempotency & Backfills:** Partition-level replacement (`ingest_date=YYYY-MM-DD`) and Airflow `{{ ds }}` templating make reruns and historical backfills safe with zero duplicate records.
- **Dead Letter Queue (DLQ):** Malformed JSON lines and schema-violating telemetry events are isolated to `data/dlq/` with line number, error reason, raw payload, and `_batch_id`—never silently dropped or crashing daily SLAs.
- **Dual-Engine Silver Layer:** Full **PySpark** implementation (`src/transform/silver_spark.py`) plus a zero-JVM **DuckDB** parity engine (`src/transform/silver_duckdb.py`) for lightning-fast local iteration and CI.
- **SCD Type 2 Customer History:** Deterministic deduplication, SHA-256 change hashing, `LAG()` unchanged-state suppression, and `LEAD()` window closing (`valid_from`, `valid_to`, `is_current`, `customer_sk`).
- **Declarative Data Quality Contracts:** YAML-driven gates (`configs/quality_contracts.yaml`) validating schema, row counts, null ratios, uniqueness, accepted values, numeric ranges, and foreign-key integrity—persisted to `ops.quality_check_results`.
- **dbt Star Schema & ML Feature Mart:** Complete dimensional model with macros, incremental-ready staging/intermediate views, SCD2 snapshot, custom singular SQL tests, SaaS KPIs (MRR, ARPU, NRR), and a churn risk feature mart (`7d`/`30d` rolling usage drop, payment failures, ticket escalations, CSAT, risk tiering).
- **Streaming Micro-Batch Demo:** Kafka/Redpanda-compatible producer & consumer (`src/streaming/`) with optional Redpanda Docker Compose profile.
- **Observability & CI/CD:** Structured JSON logging, DuckDB run-telemetry audit table (`ops.pipeline_runs`), generated HTML executive dashboard, `pytest` suite, `ruff` linting, Dockerfile, and GitHub Actions CI.

---

## Verified End-to-End Run Metrics

Observed from running `make run` (`--batch-date 2026-12-25 --engine pyspark --customers 1200 --days 90`):

| Stage | Dataset | Engine | Rows In | Rows Out | DLQ Isolated | Duration (s) |
|---|---|---|---:|---:|---:|---:|
| Bronze Ingest | `plans` | pyarrow | 4 | 4 | 0 | 0.38 |
| Bronze Ingest | `customers` | pyarrow | 1,951 | 1,951 | 0 | 0.10 |
| Bronze Ingest | `subscriptions` | pyarrow | 4,020 | 4,020 | 0 | 0.13 |
| Bronze Ingest | `support_tickets` | pyarrow | 1,457 | 1,457 | 0 | 0.04 |
| Bronze Ingest | `usage_events` | pyarrow | 206,994 | 206,477 | **517** | 8.30 |
| Silver Transform | `plans` | pyspark | 4 | 4 | 0 | 9.54 |
| Silver Transform | `customers_scd2` | pyspark | 1,951 | **1,904** | 0 | 9.73 |
| Silver Transform | `subscriptions` | pyspark | 4,020 | **3,953** | 0 | 1.41 |
| Silver Transform | `usage_events` | pyspark | 206,477 | **204,452** | 0 | 5.13 |
| Silver Transform | `support_tickets` | pyspark | 1,457 | 1,457 | 0 | 1.05 |

**Validation & Analytics Output:**
- Declarative Quality Gates (Bronze + Silver): **79 / 79 passed**
- `dbt build` (9 tables, 8 views, 1 SCD2 snapshot, 37 data tests): **55 / 55 passed (0 warnings, 0 errors, 3.74s)**
- `pytest` unit & integration suite: **6 / 6 passed**
- Streaming micro-batch demo (`250` events): **245 valid → Bronze Parquet, 5 malformed → DLQ**
- Executive summary: **1,200 customers** · **16.5% logo churn** · **\$117,620 MRR** · **\$13,675 MRR at risk (active High/Critical)** · **740 Low / 128 Medium / 131 High / 201 Critical**

---

## Star Schema (Gold Layer)

```mermaid
erDiagram
    dim_customer ||--o{ fct_subscriptions : "customer_sk"
    dim_customer ||--o{ fct_daily_usage : "customer_sk"
    dim_customer ||--o{ fct_support_tickets : "customer_sk"
    dim_plan ||--o{ fct_subscriptions : "plan_id"
    dim_date ||--o{ fct_daily_usage : "event_date"
```

---

## Quickstart

### 1. Local Setup (PySpark + dbt + DuckDB)
```bash
git clone https://github.com/sadiqsm13/customer-churn-data-platform.git
cd customer-churn-data-platform
make setup
make run           # Full PySpark + Quality Gates + dbt build + HTML Report
```

### 2. Fast Zero-JVM Mode (DuckDB Parity Engine)
```bash
make run-duckdb
```

### 3. Streaming Micro-Batch Demo & Quality Checks
```bash
make stream-demo   # Emits 250 JSONL events (with injected bad JSON) -> Bronze + DLQ
make lint          # Runs ruff
make test          # Runs pytest suite
make dbt-docs      # Generates dbt lineage docs
```

### 4. Docker / Airflow / Redpanda
```bash
docker compose up --build                    # Run lakehouse pipeline in container
docker compose --profile airflow up          # Start Airflow UI on :8080
docker compose --profile streaming up        # Start Redpanda (Kafka-compatible) on :9092
```

---

## Sample Analytical SQL (Gold Warehouse)

```sql
-- Top 5 revenue-at-risk segments for Customer Success intervention
SELECT region, segment, plan_name, total_customers, logo_churn_rate_pct, mrr_at_risk
FROM gold_marts.mart_executive_summary
ORDER BY mrr_at_risk DESC
LIMIT 5;

-- Audit every pipeline stage and DLQ count
SELECT stage, dataset, engine, rows_in, rows_out, dlq_count, duration_sec, status
FROM ops.pipeline_runs
ORDER BY recorded_at DESC;
```

---

## Project Documentation
- [Architecture Decision Records (`docs/ARCHITECTURE_DECISIONS.md`)](docs/ARCHITECTURE_DECISIONS.md) — trade-offs + AWS/Azure/Databricks production mapping
- [Interview Guide (`docs/INTERVIEW_GUIDE.md`)](docs/INTERVIEW_GUIDE.md) — technical talking points for Data Engineering interviews
