# Architecture Decision Records (ADRs)

Concise engineering records explaining key design trade-offs in the Customer Churn Lakehouse Platform.

## ADR-001: Medallion Architecture (Bronze → Silver → Gold)
- **Decision:** Separate storage and transformations into three strict layers: immutable raw **Bronze**, cleaned/conformed **Silver**, and star-schema/feature **Gold** marts.
- **Why:** Replays and backfills never require re-pulling source systems; Silver enforces schema and SCD2 correctness once so every downstream mart stays consistent; Gold serves BI analysts and ML feature consumers with zero redundant logic.
- **Alternative Rejected:** Single monolithic ETL script directly writing dashboard tables (fragile, hard to debug, non-idempotent).

## ADR-002: Dual-Engine Silver Layer (PySpark Primary + DuckDB Parity)
- **Decision:** Implement identical Silver contracts in both **PySpark** (`src/transform/silver_spark.py`) and **DuckDB** (`src/transform/silver_duckdb.py`).
- **Why:** PySpark mirrors production distributed compute (Databricks / EMR / Glue) for terabyte-scale workloads. DuckDB provides a zero-JVM, ultra-fast engine for local development and GitHub Actions CI smoke tests while keeping contract parity.
- **Alternative Rejected:** Spark-only in CI (slow startup, heavy RAM footprint for small PR checks).

## ADR-003: Dead Letter Queue (DLQ) vs Fail-Fast on Malformed Events
- **Decision:** Route malformed JSONL telemetry lines and records missing required keys to `data/dlq/` with line number, error reason, raw payload, and batch metadata—while allowing valid events to land in Bronze.
- **Why:** High-volume clickstream feeds occasionally carry corrupted lines. Dropping them silently loses auditability; crashing the whole pipeline over 0.2% corrupt rows blocks SLA delivery for downstream churn reporting. Hard SLA thresholds (`max_dlq_ratio`) catch systemic upstream breakages.

## ADR-004: SCD Type 2 Customer History via Window Functions + Hash Diff
- **Decision:** Compute `row_hash = SHA256(segment || region || plan_id || status || monthly_charge)`, deduplicate exact replays on `(customer_id, updated_at)`, filter unchanged consecutive hashes with `LAG()`, and close windows with `LEAD() - 1 microsecond`.
- **Why:** Purely declarative, deterministic, idempotent on re-runs, and directly mirrors how Delta Lake / Iceberg / Snowflake CDC history tables handle plan upgrades, downgrades, and churn transitions.

## ADR-005: Declarative Data Quality Contracts as Pipeline Gates
- **Decision:** Store expectations in `configs/quality_contracts.yaml` (schema, min rows, uniqueness, null thresholds, accepted values, numeric ranges, FK integrity) and record every check outcome in `ops.quality_check_results`.
- **Why:** Separates business rules from pipeline code, creates an audit trail for SLA reviews, and stops bad data from polluting Gold BI dashboards or ML churn scores.

## ADR-006: Cloud Production Mapping (Local → Enterprise)
| Local Component | AWS Equivalent | Azure / Databricks Equivalent |
|---|---|---|
| `data/raw`, `bronze`, `silver` Parquet | Amazon S3 + Iceberg / Delta Lake | ADLS Gen2 + Delta Lake (Unity Catalog) |
| `silver_spark.py` (PySpark) | AWS Glue / EMR Serverless | Databricks Workflows / Synapse Spark |
| `dbt_project/` (DuckDB) | dbt Core / Cloud → Redshift / Snowflake | dbt → Databricks SQL / Synapse |
| `churn_lakehouse_dag.py` (Airflow) | MWAA (Managed Airflow) | Azure Data Factory / Airflow / Databricks Jobs |
| `src/streaming/` spool | Amazon Kinesis / MSK (Kafka) | Azure Event Hubs / Confluent Kafka |
| `ops.pipeline_runs` | CloudWatch + DynamoDB / RDS | Azure Monitor + Log Analytics |
