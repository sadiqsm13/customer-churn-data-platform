from __future__ import annotations

from pathlib import Path

import duckdb
from src.generator.synthetic_data import generate_raw_batch
from src.ingestion.bronze_ingest import ingest_raw_to_bronze
from src.transform.silver_duckdb import transform_bronze_to_silver_duckdb


def test_silver_duckdb_dedup_and_scd2_integrity(tmp_lakehouse: dict[str, Path]) -> None:
    batch_date = "2026-12-20"
    generate_raw_batch(
        tmp_lakehouse["raw_dir"], batch_date=batch_date, n_customers=100, lookback_days=45, seed=11
    )
    ingest_raw_to_bronze(
        raw_dir=tmp_lakehouse["raw_dir"],
        bronze_dir=tmp_lakehouse["bronze_dir"],
        dlq_dir=tmp_lakehouse["dlq_dir"],
        batch_date=batch_date,
        run_id="run-silver-1",
    )
    transform_bronze_to_silver_duckdb(
        bronze_dir=tmp_lakehouse["bronze_dir"],
        silver_dir=tmp_lakehouse["silver_dir"],
        batch_date=batch_date,
        run_id="run-silver-1",
    )

    con = duckdb.connect()
    scd2_path = str(tmp_lakehouse["silver_dir"] / "customers_scd2" / "*.parquet")
    total_rows = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{scd2_path}')").fetchone()[0])
    distinct_cust = int(con.execute(f"SELECT COUNT(DISTINCT customer_id) FROM read_parquet('{scd2_path}')").fetchone()[0])
    current_rows = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{scd2_path}') WHERE is_current = true").fetchone()[0])
    bad_windows = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{scd2_path}') WHERE valid_to < valid_from").fetchone()[0])
    dirty_segments = int(
        con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{scd2_path}') WHERE segment NOT IN ('SMB', 'Mid-Market', 'Enterprise')"
        ).fetchone()[0]
    )
    con.close()

    assert distinct_cust == 100
    assert total_rows > distinct_cust  # Captures SCD Type 2 history!
    assert current_rows == distinct_cust
    assert bad_windows == 0
    assert dirty_segments == 0
