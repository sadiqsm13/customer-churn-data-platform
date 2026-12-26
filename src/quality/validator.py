from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

from src.common.audit import record_quality_checks
from src.common.config import load_quality_contracts
from src.common.logging_utils import get_logger, log_event

logger = get_logger(__name__)


class DataQualityError(RuntimeError):
    """Raised when one or more hard data quality contracts fail."""


def _glob_parquet(dataset_dir: Path) -> str:
    return str(dataset_dir / "**" / "*.parquet")


def validate_dataset(
    con: duckdb.DuckDBPyConnection,
    *,
    dataset_name: str,
    dataset_dir: Path,
    contract: dict[str, Any],
    ref_dirs: dict[str, Path] | None = None,
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    if not dataset_dir.exists():
        results.append(
            {
                "dataset": dataset_name,
                "check_name": "dataset_exists",
                "passed": False,
                "observed_value": "missing",
                "threshold_value": "exists",
            }
        )
        return results

    parquet_glob = _glob_parquet(dataset_dir)
    relation_sql = f"read_parquet('{parquet_glob}', union_by_name=true)"

    row_count = int(con.execute(f"SELECT COUNT(*) FROM {relation_sql}").fetchone()[0])
    min_rows = int(contract.get("min_rows", 1))
    results.append(
        {
            "dataset": dataset_name,
            "check_name": "min_rows",
            "passed": row_count >= min_rows,
            "observed_value": row_count,
            "threshold_value": f">= {min_rows}",
        }
    )

    cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {relation_sql}").fetchall()]
    col_set = set(cols)
    for req in contract.get("required_columns", []):
        results.append(
            {
                "dataset": dataset_name,
                "check_name": f"required_column:{req}",
                "passed": req in col_set,
                "observed_value": "present" if req in col_set else "missing",
                "threshold_value": "present",
            }
        )

    if row_count == 0:
        return results

    # Uniqueness
    for col in contract.get("unique_columns", []):
        if col not in col_set:
            continue
        dup_count = int(
            con.execute(
                f"SELECT COUNT(*) FROM (SELECT {col} FROM {relation_sql} GROUP BY {col} HAVING COUNT(*) > 1)"
            ).fetchone()[0]
        )
        results.append(
            {
                "dataset": dataset_name,
                "check_name": f"unique:{col}",
                "passed": dup_count == 0,
                "observed_value": f"{dup_count} duplicates",
                "threshold_value": "0 duplicates",
            }
        )

    # Max null ratio
    for col, max_ratio in contract.get("max_null_ratio", {}).items():
        if col not in col_set:
            continue
        null_cnt = int(con.execute(f"SELECT COUNT(*) FROM {relation_sql} WHERE {col} IS NULL").fetchone()[0])
        ratio = null_cnt / row_count
        results.append(
            {
                "dataset": dataset_name,
                "check_name": f"max_null_ratio:{col}",
                "passed": ratio <= float(max_ratio),
                "observed_value": f"{ratio:.4f}",
                "threshold_value": f"<= {float(max_ratio):.4f}",
            }
        )

    # Accepted values
    for col, allowed in contract.get("accepted_values", {}).items():
        if col not in col_set:
            continue
        quoted = ", ".join("'" + str(v).replace("'", "''") + "'" for v in allowed)
        bad_cnt = int(
            con.execute(
                f"SELECT COUNT(*) FROM {relation_sql} WHERE {col} IS NOT NULL AND {col} NOT IN ({quoted})"
            ).fetchone()[0]
        )
        results.append(
            {
                "dataset": dataset_name,
                "check_name": f"accepted_values:{col}",
                "passed": bad_cnt == 0,
                "observed_value": f"{bad_cnt} invalid",
                "threshold_value": "0 invalid",
            }
        )

    # Numeric value ranges
    for col, bounds in contract.get("value_ranges", {}).items():
        if col not in col_set:
            continue
        min_v = bounds.get("min")
        max_v = bounds.get("max")
        clauses = []
        if min_v is not None:
            clauses.append(f"{col} < {float(min_v)}")
        if max_v is not None:
            clauses.append(f"{col} > {float(max_v)}")
        if clauses:
            bad_cnt = int(
                con.execute(
                    f"SELECT COUNT(*) FROM {relation_sql} WHERE {col} IS NOT NULL AND ({' OR '.join(clauses)})"
                ).fetchone()[0]
            )
            results.append(
                {
                    "dataset": dataset_name,
                    "check_name": f"value_range:{col}",
                    "passed": bad_cnt == 0,
                    "observed_value": f"{bad_cnt} out_of_range",
                    "threshold_value": f"[{min_v}, {max_v}]",
                }
            )

    # Foreign key integrity
    for fk in contract.get("foreign_keys", []):
        col = fk["column"]
        ref_name = fk["ref_dataset"]
        ref_col = fk["ref_column"]
        if ref_dirs and ref_name in ref_dirs and ref_dirs[ref_name].exists():
            ref_sql = f"read_parquet('{_glob_parquet(ref_dirs[ref_name])}', union_by_name=true)"
            orphans = int(
                con.execute(
                    f"""
                    SELECT COUNT(*) FROM {relation_sql} src
                    LEFT JOIN (SELECT DISTINCT {ref_col} FROM {ref_sql}) ref
                    ON src.{col} = ref.{ref_col}
                    WHERE src.{col} IS NOT NULL AND ref.{ref_col} IS NULL
                    """
                ).fetchone()[0]
            )
            results.append(
                {
                    "dataset": dataset_name,
                    "check_name": f"fk:{col}->{ref_name}.{ref_col}",
                    "passed": orphans == 0,
                    "observed_value": f"{orphans} orphans",
                    "threshold_value": "0 orphans",
                }
            )

    return results


def run_quality_gate(
    *,
    layer: str,
    bronze_dir: str | Path,
    silver_dir: str | Path,
    run_id: str,
    batch_date: str,
    warehouse_path: str | Path | None = None,
    contracts_path: Path | None = None,
    fail_on_error: bool = True,
) -> list[dict[str, Any]]:
    """Evaluate all declarative quality contracts for a given layer (`bronze` or `silver`)."""
    contracts = load_quality_contracts(contracts_path).get("datasets", {})
    bronze_root = Path(bronze_dir)
    silver_root = Path(silver_dir)

    dataset_paths = {
        "bronze_customers": bronze_root / "customers",
        "bronze_usage_events": bronze_root / "usage_events",
        "silver_customers_scd2": silver_root / "customers_scd2",
        "silver_customers_current": silver_root / "customers_current",
        "silver_subscriptions": silver_root / "subscriptions",
        "silver_usage_events": silver_root / "usage_events",
        "silver_support_tickets": silver_root / "support_tickets",
    }

    all_results: list[dict[str, Any]] = []
    con = duckdb.connect()
    try:
        for name, cfg in contracts.items():
            if cfg.get("layer") != layer:
                continue
            all_results.extend(
                validate_dataset(
                    con,
                    dataset_name=name,
                    dataset_dir=dataset_paths[name],
                    contract=cfg,
                    ref_dirs=dataset_paths,
                )
            )
    finally:
        con.close()

    if warehouse_path:
        record_quality_checks(warehouse_path, run_id=run_id, batch_date=batch_date, results=all_results)

    failed = [r for r in all_results if not r["passed"]]
    log_event(
        logger,
        "Completed quality gate",
        layer=layer,
        total_checks=len(all_results),
        passed=len(all_results) - len(failed),
        failed=len(failed),
    )
    if failed and fail_on_error:
        summary = "; ".join(f"{r['dataset']}.{r['check_name']} ({r['observed_value']})" for r in failed[:5])
        raise DataQualityError(f"{layer.upper()} data quality gate failed ({len(failed)} checks): {summary}")
    return all_results
