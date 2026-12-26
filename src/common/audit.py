from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb


def init_audit_tables(warehouse_path: str | Path) -> None:
    wp = Path(warehouse_path)
    wp.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(wp))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS ops;")
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
                run_id VARCHAR,
                batch_date VARCHAR,
                stage VARCHAR,
                dataset VARCHAR,
                status VARCHAR,
                rows_in BIGINT,
                rows_out BIGINT,
                dlq_count BIGINT,
                duration_sec DOUBLE,
                engine VARCHAR,
                details_json VARCHAR,
                recorded_at TIMESTAMP
            );
            """
        )
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS ops.quality_check_results (
                run_id VARCHAR,
                batch_date VARCHAR,
                dataset VARCHAR,
                check_name VARCHAR,
                passed BOOLEAN,
                observed_value VARCHAR,
                threshold_value VARCHAR,
                recorded_at TIMESTAMP
            );
            """
        )
    finally:
        con.close()


def record_stage_run(
    warehouse_path: str | Path,
    *,
    run_id: str,
    batch_date: str,
    stage: str,
    dataset: str,
    status: str,
    rows_in: int = 0,
    rows_out: int = 0,
    dlq_count: int = 0,
    duration_sec: float = 0.0,
    engine: str = "python",
    details: dict[str, Any] | None = None,
) -> None:
    import json

    init_audit_tables(warehouse_path)
    con = duckdb.connect(str(warehouse_path))
    try:
        con.execute(
            """
            INSERT INTO ops.pipeline_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                run_id,
                batch_date,
                stage,
                dataset,
                status,
                int(rows_in),
                int(rows_out),
                int(dlq_count),
                round(float(duration_sec), 4),
                engine,
                json.dumps(details or {}, default=str),
                datetime.now(UTC).replace(tzinfo=None),
            ],
        )
    finally:
        con.close()


def record_quality_checks(
    warehouse_path: str | Path,
    *,
    run_id: str,
    batch_date: str,
    results: list[dict[str, Any]],
) -> None:
    if not results:
        return
    init_audit_tables(warehouse_path)
    now = datetime.now(UTC).replace(tzinfo=None)
    con = duckdb.connect(str(warehouse_path))
    try:
        rows = [
            (
                run_id,
                batch_date,
                r["dataset"],
                r["check_name"],
                bool(r["passed"]),
                str(r.get("observed_value", "")),
                str(r.get("threshold_value", "")),
                now,
            )
            for r in results
        ]
        con.executemany(
            "INSERT INTO ops.quality_check_results VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            rows,
        )
    finally:
        con.close()
