from __future__ import annotations

import argparse
import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

from src.common.config import REPO_ROOT, load_pipeline_config
from src.common.logging_utils import get_logger, log_event
from src.generator.synthetic_data import generate_raw_batch
from src.ingestion.bronze_ingest import ingest_raw_to_bronze
from src.quality.validator import run_quality_gate
from src.reporting.generate_report import generate_executive_report
from src.transform.silver_duckdb import transform_bronze_to_silver_duckdb
from src.transform.silver_spark import transform_bronze_to_silver_spark

logger = get_logger(__name__)


def _run_dbt_stage(warehouse_path: str, silver_dir: str) -> None:
    dbt_dir = REPO_ROOT / "dbt_project"
    dbt_bin = str(Path(sys.executable).parent / "dbt")
    if not Path(dbt_bin).exists():
        dbt_bin = "dbt"
    env = os.environ.copy()
    env["WAREHOUSE_PATH"] = warehouse_path
    env["SILVER_DIR"] = silver_dir

    for cmd in (
        [dbt_bin, "build", "--profiles-dir", str(dbt_dir), "--project-dir", str(dbt_dir)],
    ):
        log_event(logger, "Executing dbt command", cmd=" ".join(cmd))
        proc = subprocess.run(cmd, env=env, cwd=str(dbt_dir), check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"dbt command failed with exit code {proc.returncode}")


def run_pipeline(
    *,
    batch_date: str,
    engine: str = "pyspark",
    customers: int = 1200,
    days: int = 90,
    seed: int = 42,
    skip_generate: bool = False,
    skip_dbt: bool = False,
    skip_report: bool = False,
) -> str:
    cfg = load_pipeline_config()
    paths = cfg["resolved_paths"]
    run_id = uuid.uuid4().hex

    log_event(
        logger,
        "Starting Customer Churn Lakehouse pipeline",
        run_id=run_id,
        batch_date=batch_date,
        engine=engine,
        customers=customers,
        days=days,
    )

    if not skip_generate:
        generate_raw_batch(
            paths["raw_dir"],
            batch_date=batch_date,
            n_customers=customers,
            lookback_days=days,
            seed=seed,
        )

    ingest_raw_to_bronze(
        raw_dir=paths["raw_dir"],
        bronze_dir=paths["bronze_dir"],
        dlq_dir=paths["dlq_dir"],
        batch_date=batch_date,
        run_id=run_id,
        warehouse_path=paths["warehouse_path"],
    )

    run_quality_gate(
        layer="bronze",
        bronze_dir=paths["bronze_dir"],
        silver_dir=paths["silver_dir"],
        run_id=run_id,
        batch_date=batch_date,
        warehouse_path=paths["warehouse_path"],
    )

    if engine == "pyspark":
        transform_bronze_to_silver_spark(
            bronze_dir=paths["bronze_dir"],
            silver_dir=paths["silver_dir"],
            batch_date=batch_date,
            run_id=run_id,
            spark_cfg=cfg.get("spark"),
            warehouse_path=paths["warehouse_path"],
        )
    elif engine == "duckdb":
        transform_bronze_to_silver_duckdb(
            bronze_dir=paths["bronze_dir"],
            silver_dir=paths["silver_dir"],
            batch_date=batch_date,
            run_id=run_id,
            warehouse_path=paths["warehouse_path"],
        )
    else:
        raise ValueError(f"Unsupported engine '{engine}'. Choose 'pyspark' or 'duckdb'.")

    run_quality_gate(
        layer="silver",
        bronze_dir=paths["bronze_dir"],
        silver_dir=paths["silver_dir"],
        run_id=run_id,
        batch_date=batch_date,
        warehouse_path=paths["warehouse_path"],
    )

    if not skip_dbt:
        _run_dbt_stage(paths["warehouse_path"], paths["silver_dir"])

    if not skip_dbt and not skip_report:
        report_path = Path(paths["reports_dir"]) / "churn_executive_report.html"
        generate_executive_report(
            warehouse_path=paths["warehouse_path"],
            output_path=report_path,
            run_id=run_id,
            batch_date=batch_date,
            engine=engine,
        )

    log_event(logger, "Pipeline completed successfully", run_id=run_id, batch_date=batch_date)
    return run_id


def main() -> None:
    cfg = load_pipeline_config()
    parser = argparse.ArgumentParser(description="Run Customer Churn Lakehouse end-to-end pipeline.")
    parser.add_argument("--batch-date", default=datetime.now(UTC).date().isoformat())
    parser.add_argument("--engine", choices=["pyspark", "duckdb"], default=cfg["pipeline"]["default_engine"])
    parser.add_argument("--customers", type=int, default=cfg["pipeline"]["default_customers"])
    parser.add_argument("--days", type=int, default=cfg["pipeline"]["default_days"])
    parser.add_argument("--seed", type=int, default=cfg["pipeline"]["seed"])
    parser.add_argument("--skip-generate", action="store_true")
    parser.add_argument("--skip-dbt", action="store_true")
    parser.add_argument("--skip-report", action="store_true")
    args = parser.parse_args()
    run_pipeline(
        batch_date=args.batch_date,
        engine=args.engine,
        customers=args.customers,
        days=args.days,
        seed=args.seed,
        skip_generate=args.skip_generate,
        skip_dbt=args.skip_dbt,
        skip_report=args.skip_report,
    )


if __name__ == "__main__":
    main()
