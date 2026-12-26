"""Apache Airflow DAG for the Customer Churn Lakehouse Platform.

Designed for idempotent daily runs & backfills via Airflow's logical date `{{ ds }}`.
Includes retries with exponential backoff, SLA threshold, and failure alerting hook.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


def _on_failure_callback(context: dict) -> None:
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown"
    task_id = ti.task_id if ti else "unknown"
    # Replace with Slack/PagerDuty/SNS webhook in production
    print(f"[ALERT] Airflow task failed: dag={dag_id} task={task_id} ds={context.get('ds')}")


def _on_sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis) -> None:
    print(f"[SLA MISS] dag={dag.dag_id} tasks={task_list}")


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "sla": timedelta(minutes=20),
    "on_failure_callback": _on_failure_callback,
}

with DAG(
    dag_id="customer_churn_lakehouse_daily",
    default_args=default_args,
    description="Daily Medallion Lakehouse: Raw -> Bronze -> Quality -> Silver (PySpark) -> Quality -> dbt Gold -> Report",
    start_date=datetime(2026, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    sla_miss_callback=_on_sla_miss_callback,
    tags=["lakehouse", "churn", "pyspark", "dbt", "data-quality"],
) as dag:
    generate_raw = BashOperator(
        task_id="generate_raw_batch",
        bash_command=(
            "python -c \"from src.generator.synthetic_data import generate_raw_batch; "
            "generate_raw_batch('data/raw', batch_date='{{ ds }}', n_customers=1200, lookback_days=90)\""
        ),
    )

    ingest_bronze = BashOperator(
        task_id="ingest_raw_to_bronze",
        bash_command=(
            "python -c \"from src.ingestion.bronze_ingest import ingest_raw_to_bronze; "
            "ingest_raw_to_bronze(raw_dir='data/raw', bronze_dir='data/bronze', dlq_dir='data/dlq', "
            "batch_date='{{ ds }}', run_id='{{ run_id }}', warehouse_path='data/warehouse/churn_lakehouse.duckdb')\""
        ),
    )

    validate_bronze = BashOperator(
        task_id="quality_gate_bronze",
        bash_command=(
            "python -c \"from src.quality.validator import run_quality_gate; "
            "run_quality_gate(layer='bronze', bronze_dir='data/bronze', silver_dir='data/silver', "
            "run_id='{{ run_id }}', batch_date='{{ ds }}', warehouse_path='data/warehouse/churn_lakehouse.duckdb')\""
        ),
    )

    transform_silver = BashOperator(
        task_id="silver_transform_pyspark",
        bash_command=(
            "python -c \"from src.transform.silver_spark import transform_bronze_to_silver_spark; "
            "transform_bronze_to_silver_spark(bronze_dir='data/bronze', silver_dir='data/silver', "
            "batch_date='{{ ds }}', run_id='{{ run_id }}', warehouse_path='data/warehouse/churn_lakehouse.duckdb')\""
        ),
    )

    validate_silver = BashOperator(
        task_id="quality_gate_silver",
        bash_command=(
            "python -c \"from src.quality.validator import run_quality_gate; "
            "run_quality_gate(layer='silver', bronze_dir='data/bronze', silver_dir='data/silver', "
            "run_id='{{ run_id }}', batch_date='{{ ds }}', warehouse_path='data/warehouse/churn_lakehouse.duckdb')\""
        ),
    )

    dbt_build_gold = BashOperator(
        task_id="dbt_build_gold_marts",
        bash_command=(
            "cd dbt_project && WAREHOUSE_PATH=$(pwd)/../data/warehouse/churn_lakehouse.duckdb "
            "SILVER_DIR=$(pwd)/../data/silver dbt build --profiles-dir . --project-dir ."
        ),
    )

    publish_report = BashOperator(
        task_id="generate_executive_report",
        bash_command=(
            "python -c \"from src.reporting.generate_report import generate_executive_report; "
            "generate_executive_report(warehouse_path='data/warehouse/churn_lakehouse.duckdb', "
            "output_path='reports/churn_executive_report.html', run_id='{{ run_id }}', "
            "batch_date='{{ ds }}', engine='pyspark')\""
        ),
    )

    (
        generate_raw
        >> ingest_bronze
        >> validate_bronze
        >> transform_silver
        >> validate_silver
        >> dbt_build_gold
        >> publish_report
    )
