from __future__ import annotations

import shutil
import time
from pathlib import Path
from typing import Any

import duckdb

from src.common.audit import record_stage_run
from src.common.logging_utils import get_logger, log_event

logger = get_logger(__name__)


def _reset_dir(path: Path) -> Path:
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)
    return path


def _copy_query_to_parquet(con: duckdb.DuckDBPyConnection, query: str, out_dir: Path) -> int:
    _reset_dir(out_dir)
    out_file = out_dir / "part-000.parquet"
    con.execute(f"COPY ({query}) TO '{out_file}' (FORMAT PARQUET, COMPRESSION SNAPPY);")
    return int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{out_file}')").fetchone()[0])


def transform_bronze_to_silver_duckdb(
    *,
    bronze_dir: str | Path,
    silver_dir: str | Path,
    batch_date: str,
    run_id: str,
    warehouse_path: str | Path | None = None,
) -> dict[str, Any]:
    """Zero-JVM DuckDB parity engine implementing the exact same Silver contract & SCD Type 2."""
    bronze_root = Path(bronze_dir)
    silver_root = Path(silver_dir)
    stats: dict[str, Any] = {}
    con = duckdb.connect()

    try:
        # 1. Plans
        t0 = time.perf_counter()
        p_glob = str(bronze_root / "plans" / "**" / "*.parquet")
        plans_in = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{p_glob}', union_by_name=true)").fetchone()[0])
        plans_sql = f"""
            WITH ranked AS (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY plan_id ORDER BY _ingested_at DESC) AS rn
                FROM read_parquet('{p_glob}', union_by_name=true)
            )
            SELECT
                TRIM(plan_id) AS plan_id,
                TRIM(plan_name) AS plan_name,
                CAST(monthly_charge AS DOUBLE) AS monthly_charge,
                CAST(tier_rank AS INTEGER) AS tier_rank,
                CAST(seat_limit AS INTEGER) AS seat_limit
            FROM ranked
            WHERE rn = 1
        """
        plans_out = _copy_query_to_parquet(con, plans_sql, silver_root / "plans")
        dur = time.perf_counter() - t0
        stats["plans"] = {"rows_in": plans_in, "rows_out": plans_out, "duration_sec": round(dur, 4)}
        if warehouse_path:
            record_stage_run(
                warehouse_path, run_id=run_id, batch_date=batch_date, stage="silver_transform",
                dataset="plans", status="SUCCESS", rows_in=plans_in, rows_out=plans_out,
                duration_sec=dur, engine="duckdb",
            )

        # 2. Customers SCD Type 2
        t0 = time.perf_counter()
        c_glob = str(bronze_root / "customers" / "**" / "*.parquet")
        cust_in = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{c_glob}', union_by_name=true)").fetchone()[0])
        cust_scd2_sql = f"""
            WITH cleaned AS (
                SELECT
                    TRIM(customer_id) AS customer_id,
                    TRIM(customer_name) AS customer_name,
                    NULLIF(LOWER(TRIM(email)), '') AS email,
                    CASE LOWER(TRIM(segment))
                        WHEN 'smb' THEN 'SMB'
                        WHEN 'mid-market' THEN 'Mid-Market'
                        WHEN 'mid_market' THEN 'Mid-Market'
                        WHEN 'midmarket' THEN 'Mid-Market'
                        WHEN 'enterprise' THEN 'Enterprise'
                        ELSE TRIM(segment)
                    END AS segment,
                    TRIM(region) AS region,
                    LOWER(TRIM(acquisition_channel)) AS acquisition_channel,
                    UPPER(TRIM(plan_id)) AS plan_id,
                    LOWER(TRIM(status)) AS status,
                    CAST(monthly_charge AS DOUBLE) AS monthly_charge,
                    CAST(signup_date AS DATE) AS signup_date,
                    CAST(updated_at AS TIMESTAMP) AS updated_at
                FROM read_parquet('{c_glob}', union_by_name=true)
            ),
            hashed AS (
                SELECT
                    *,
                    SUBSTRING(sha256(CONCAT_WS('||',
                        COALESCE(segment, ''),
                        COALESCE(region, ''),
                        COALESCE(plan_id, ''),
                        COALESCE(status, ''),
                        COALESCE(CAST(monthly_charge AS VARCHAR), '')
                    )), 1, 64) AS row_hash
                FROM cleaned
            ),
            dedup AS (
                SELECT * EXCLUDE (rn)
                FROM (
                    SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id, updated_at ORDER BY row_hash ASC) AS rn
                    FROM hashed
                ) WHERE rn = 1
            ),
            changed AS (
                SELECT * EXCLUDE (prev_hash)
                FROM (
                    SELECT *, LAG(row_hash) OVER (PARTITION BY customer_id ORDER BY updated_at ASC) AS prev_hash
                    FROM dedup
                ) WHERE prev_hash IS NULL OR prev_hash != row_hash
            ),
            windowed AS (
                SELECT
                    *,
                    LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at ASC) AS next_valid_from
                FROM changed
            )
            SELECT
                SUBSTRING(sha256(CONCAT_WS('||', customer_id, CAST(updated_at AS VARCHAR))), 1, 20) AS customer_sk,
                customer_id,
                customer_name,
                email,
                segment,
                region,
                acquisition_channel,
                plan_id,
                status,
                monthly_charge,
                signup_date,
                updated_at AS valid_from,
                COALESCE(next_valid_from - INTERVAL '1 microsecond', TIMESTAMP '9999-12-31 23:59:59') AS valid_to,
                (next_valid_from IS NULL) AS is_current,
                row_hash
            FROM windowed
        """
        cust_scd2_out = _copy_query_to_parquet(con, cust_scd2_sql, silver_root / "customers_scd2")
        scd2_file = silver_root / "customers_scd2" / "part-000.parquet"
        cust_curr_out = _copy_query_to_parquet(
            con,
            f"SELECT * EXCLUDE (valid_to, is_current) FROM read_parquet('{scd2_file}') WHERE is_current = true",
            silver_root / "customers_current",
        )
        dur = time.perf_counter() - t0
        stats["customers_scd2"] = {
            "rows_in": cust_in,
            "rows_out": cust_scd2_out,
            "current_customers": cust_curr_out,
            "duration_sec": round(dur, 4),
        }
        if warehouse_path:
            record_stage_run(
                warehouse_path, run_id=run_id, batch_date=batch_date, stage="silver_transform",
                dataset="customers_scd2", status="SUCCESS", rows_in=cust_in, rows_out=cust_scd2_out,
                duration_sec=dur, engine="duckdb", details={"current_customers": cust_curr_out},
            )

        # 3. Subscriptions
        t0 = time.perf_counter()
        s_glob = str(bronze_root / "subscriptions" / "**" / "*.parquet")
        subs_in = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{s_glob}', union_by_name=true)").fetchone()[0])
        subs_sql = f"""
            WITH ranked AS (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY subscription_id ORDER BY CAST(updated_at AS TIMESTAMP) DESC, _ingested_at DESC
                ) AS rn
                FROM read_parquet('{s_glob}', union_by_name=true)
            )
            SELECT
                TRIM(subscription_id) AS subscription_id,
                TRIM(customer_id) AS customer_id,
                UPPER(TRIM(plan_id)) AS plan_id,
                CAST(billing_month AS DATE) AS billing_month,
                CAST(mrr_amount AS DOUBLE) AS mrr_amount,
                UPPER(TRIM(currency)) AS currency,
                LOWER(TRIM(payment_status)) AS payment_status,
                (LOWER(TRIM(auto_renew)) = 'true') AS auto_renew,
                CAST(updated_at AS TIMESTAMP) AS updated_at
            FROM ranked
            WHERE rn = 1
        """
        subs_out = _copy_query_to_parquet(con, subs_sql, silver_root / "subscriptions")
        dur = time.perf_counter() - t0
        stats["subscriptions"] = {"rows_in": subs_in, "rows_out": subs_out, "duration_sec": round(dur, 4)}
        if warehouse_path:
            record_stage_run(
                warehouse_path, run_id=run_id, batch_date=batch_date, stage="silver_transform",
                dataset="subscriptions", status="SUCCESS", rows_in=subs_in, rows_out=subs_out,
                duration_sec=dur, engine="duckdb",
            )

        # 4. Usage events
        t0 = time.perf_counter()
        u_glob = str(bronze_root / "usage_events" / "**" / "*.parquet")
        usage_in = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{u_glob}', union_by_name=true)").fetchone()[0])
        usage_sql = f"""
            WITH ranked AS (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY _ingested_at DESC) AS rn
                FROM read_parquet('{u_glob}', union_by_name=true)
            )
            SELECT
                TRIM(event_id) AS event_id,
                TRIM(customer_id) AS customer_id,
                CAST(event_ts AS TIMESTAMP) AS event_ts,
                CAST(CAST(event_ts AS TIMESTAMP) AS DATE) AS event_date,
                LOWER(TRIM(event_type)) AS event_type,
                GREATEST(0, CAST(duration_sec AS INTEGER)) AS duration_sec,
                LOWER(TRIM(feature_area)) AS feature_area,
                LOWER(TRIM(client_platform)) AS client_platform
            FROM ranked
            WHERE rn = 1 AND TRY_CAST(event_ts AS TIMESTAMP) IS NOT NULL
        """
        usage_out = _copy_query_to_parquet(con, usage_sql, silver_root / "usage_events")
        dur = time.perf_counter() - t0
        stats["usage_events"] = {"rows_in": usage_in, "rows_out": usage_out, "duration_sec": round(dur, 4)}
        if warehouse_path:
            record_stage_run(
                warehouse_path, run_id=run_id, batch_date=batch_date, stage="silver_transform",
                dataset="usage_events", status="SUCCESS", rows_in=usage_in, rows_out=usage_out,
                duration_sec=dur, engine="duckdb",
            )

        # 5. Support tickets
        t0 = time.perf_counter()
        t_glob = str(bronze_root / "support_tickets" / "**" / "*.parquet")
        tkt_in = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{t_glob}', union_by_name=true)").fetchone()[0])
        tkt_sql = f"""
            WITH ranked AS (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY ticket_id ORDER BY CAST(updated_at AS TIMESTAMP) DESC, _ingested_at DESC
                ) AS rn
                FROM read_parquet('{t_glob}', union_by_name=true)
            )
            SELECT
                TRIM(ticket_id) AS ticket_id,
                TRIM(customer_id) AS customer_id,
                CAST(created_date AS DATE) AS created_date,
                LOWER(TRIM(category)) AS category,
                LOWER(TRIM(priority)) AS priority,
                LOWER(TRIM(status)) AS status,
                CAST(resolution_hours AS DOUBLE) AS resolution_hours,
                CAST(csat_score AS DOUBLE) AS csat_score,
                CAST(updated_at AS TIMESTAMP) AS updated_at
            FROM ranked
            WHERE rn = 1
        """
        tkt_out = _copy_query_to_parquet(con, tkt_sql, silver_root / "support_tickets")
        dur = time.perf_counter() - t0
        stats["support_tickets"] = {"rows_in": tkt_in, "rows_out": tkt_out, "duration_sec": round(dur, 4)}
        if warehouse_path:
            record_stage_run(
                warehouse_path, run_id=run_id, batch_date=batch_date, stage="silver_transform",
                dataset="support_tickets", status="SUCCESS", rows_in=tkt_in, rows_out=tkt_out,
                duration_sec=dur, engine="duckdb",
            )
    finally:
        con.close()

    log_event(logger, "Completed DuckDB Silver transformation", run_id=run_id, batch_date=batch_date, stats=stats)
    return stats
