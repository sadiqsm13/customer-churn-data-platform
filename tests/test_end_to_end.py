from __future__ import annotations

from pathlib import Path

import duckdb
from src.generator.synthetic_data import generate_raw_batch
from src.ingestion.bronze_ingest import ingest_raw_to_bronze
from src.quality.validator import run_quality_gate
from src.transform.silver_duckdb import transform_bronze_to_silver_duckdb


def test_end_to_end_bronze_silver_quality_and_audit(tmp_lakehouse: dict[str, Path]) -> None:
    batch_date = "2026-12-25"
    run_id = "e2e-test-001"
    wp = tmp_lakehouse["warehouse_path"]

    generate_raw_batch(
        tmp_lakehouse["raw_dir"], batch_date=batch_date, n_customers=120, lookback_days=45, seed=99
    )
    ingest_raw_to_bronze(
        raw_dir=tmp_lakehouse["raw_dir"],
        bronze_dir=tmp_lakehouse["bronze_dir"],
        dlq_dir=tmp_lakehouse["dlq_dir"],
        batch_date=batch_date,
        run_id=run_id,
        warehouse_path=wp,
    )
    bronze_checks = run_quality_gate(
        layer="bronze",
        bronze_dir=tmp_lakehouse["bronze_dir"],
        silver_dir=tmp_lakehouse["silver_dir"],
        run_id=run_id,
        batch_date=batch_date,
        warehouse_path=wp,
    )
    assert all(c["passed"] for c in bronze_checks)

    transform_bronze_to_silver_duckdb(
        bronze_dir=tmp_lakehouse["bronze_dir"],
        silver_dir=tmp_lakehouse["silver_dir"],
        batch_date=batch_date,
        run_id=run_id,
        warehouse_path=wp,
    )
    silver_checks = run_quality_gate(
        layer="silver",
        bronze_dir=tmp_lakehouse["bronze_dir"],
        silver_dir=tmp_lakehouse["silver_dir"],
        run_id=run_id,
        batch_date=batch_date,
        warehouse_path=wp,
    )
    assert all(c["passed"] for c in silver_checks)

    con = duckdb.connect(str(wp), read_only=True)
    run_cnt = int(con.execute("SELECT COUNT(*) FROM ops.pipeline_runs WHERE run_id = ?", [run_id]).fetchone()[0])
    dq_cnt = int(con.execute("SELECT COUNT(*) FROM ops.quality_check_results WHERE run_id = ?", [run_id]).fetchone()[0])
    con.close()

    assert run_cnt == 10  # 5 bronze + 5 silver stages
    assert dq_cnt == len(bronze_checks) + len(silver_checks)
