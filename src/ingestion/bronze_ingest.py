from __future__ import annotations

import csv
import hashlib
import json
import shutil
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from src.common.audit import record_stage_run
from src.common.logging_utils import get_logger, log_event

logger = get_logger(__name__)

REQUIRED_USAGE_KEYS = {"event_id", "customer_id", "event_ts", "event_type"}


def _record_hash(record: dict[str, Any]) -> str:
    canonical = json.dumps(record, sort_keys=True, default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _write_idempotent_parquet(
    rows: list[dict[str, Any]], target_dir: Path, filename: str = "part-000.parquet"
) -> int:
    """Idempotently replace a single ingest_date partition directory."""
    if target_dir.exists():
        shutil.rmtree(target_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    if not rows:
        return 0
    table = pa.Table.from_pylist(rows)
    pq.write_table(table, target_dir / filename, compression="snappy")
    return len(rows)


def _enrich_metadata(
    record: dict[str, Any], *, batch_id: str, batch_date: str, source_file: str, ingested_at: str
) -> dict[str, Any]:
    out = {k: ("" if v is None else str(v)) for k, v in record.items()}
    out["_batch_id"] = batch_id
    out["_ingest_date"] = batch_date
    out["_source_file"] = source_file
    out["_ingested_at"] = ingested_at
    out["_record_hash"] = _record_hash(record)
    return out


def _ingest_csv(
    csv_path: Path,
    bronze_dataset_dir: Path,
    *,
    batch_id: str,
    batch_date: str,
    ingested_at: str,
) -> tuple[int, int]:
    rows: list[dict[str, Any]] = []
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for rec in reader:
            rows.append(
                _enrich_metadata(
                    rec,
                    batch_id=batch_id,
                    batch_date=batch_date,
                    source_file=csv_path.name,
                    ingested_at=ingested_at,
                )
            )
    partition_dir = bronze_dataset_dir / f"ingest_date={batch_date}"
    out_count = _write_idempotent_parquet(rows, partition_dir)
    return len(rows), out_count


def _ingest_usage_jsonl(
    jsonl_path: Path,
    bronze_dataset_dir: Path,
    dlq_dir: Path,
    *,
    batch_id: str,
    batch_date: str,
    ingested_at: str,
) -> tuple[int, int, int]:
    valid_rows: list[dict[str, Any]] = []
    dlq_rows: list[dict[str, Any]] = []
    rows_in = 0

    with jsonl_path.open("r", encoding="utf-8") as fh:
        for line_no, raw_line in enumerate(fh, start=1):
            stripped = raw_line.strip()
            if not stripped:
                continue
            rows_in += 1
            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError as exc:
                dlq_rows.append(
                    {
                        "line_no": line_no,
                        "error_reason": f"json_decode_error: {exc.msg}",
                        "raw_payload": stripped,
                        "_batch_id": batch_id,
                        "_ingested_at": ingested_at,
                    }
                )
                continue

            if not isinstance(obj, dict):
                dlq_rows.append(
                    {
                        "line_no": line_no,
                        "error_reason": "non_object_json",
                        "raw_payload": stripped,
                        "_batch_id": batch_id,
                        "_ingested_at": ingested_at,
                    }
                )
                continue

            missing = [k for k in REQUIRED_USAGE_KEYS if not obj.get(k)]
            if missing:
                dlq_rows.append(
                    {
                        "line_no": line_no,
                        "error_reason": f"missing_required_keys: {','.join(sorted(missing))}",
                        "raw_payload": stripped,
                        "_batch_id": batch_id,
                        "_ingested_at": ingested_at,
                    }
                )
                continue

            valid_rows.append(
                _enrich_metadata(
                    obj,
                    batch_id=batch_id,
                    batch_date=batch_date,
                    source_file=jsonl_path.name,
                    ingested_at=ingested_at,
                )
            )

    partition_dir = bronze_dataset_dir / f"ingest_date={batch_date}"
    out_count = _write_idempotent_parquet(valid_rows, partition_dir)

    dlq_partition = dlq_dir / "usage_events" / f"ingest_date={batch_date}"
    if dlq_partition.exists():
        shutil.rmtree(dlq_partition)
    if dlq_rows:
        dlq_partition.mkdir(parents=True, exist_ok=True)
        with (dlq_partition / "malformed_events.jsonl").open("w", encoding="utf-8") as fh:
            for item in dlq_rows:
                fh.write(json.dumps(item) + "\n")

    return rows_in, out_count, len(dlq_rows)


def ingest_raw_to_bronze(
    *,
    raw_dir: str | Path,
    bronze_dir: str | Path,
    dlq_dir: str | Path,
    batch_date: str,
    run_id: str,
    warehouse_path: str | Path | None = None,
) -> dict[str, Any]:
    """Ingest all raw source drops for `batch_date` into append-only Bronze Parquet."""
    batch_raw = Path(raw_dir) / f"batch_date={batch_date}"
    if not batch_raw.exists():
        raise FileNotFoundError(f"Raw batch directory not found: {batch_raw}")

    bronze_root = Path(bronze_dir)
    dlq_root = Path(dlq_dir)
    ingested_at = datetime.now(UTC).isoformat()
    batch_id = f"{batch_date}_{run_id[:8]}"

    stats: dict[str, Any] = {}

    csv_sources = [
        ("plans", "plans.csv"),
        ("customers", "customers.csv"),
        ("subscriptions", "subscriptions.csv"),
        ("support_tickets", "support_tickets.csv"),
    ]
    for dataset, filename in csv_sources:
        t0 = time.perf_counter()
        rows_in, rows_out = _ingest_csv(
            batch_raw / filename,
            bronze_root / dataset,
            batch_id=batch_id,
            batch_date=batch_date,
            ingested_at=ingested_at,
        )
        dur = time.perf_counter() - t0
        stats[dataset] = {"rows_in": rows_in, "rows_out": rows_out, "dlq_count": 0, "duration_sec": round(dur, 4)}
        if warehouse_path:
            record_stage_run(
                warehouse_path,
                run_id=run_id,
                batch_date=batch_date,
                stage="bronze_ingest",
                dataset=dataset,
                status="SUCCESS",
                rows_in=rows_in,
                rows_out=rows_out,
                dlq_count=0,
                duration_sec=dur,
                engine="pyarrow",
            )

    t0 = time.perf_counter()
    rows_in, rows_out, dlq_count = _ingest_usage_jsonl(
        batch_raw / "usage_events.jsonl",
        bronze_root / "usage_events",
        dlq_root,
        batch_id=batch_id,
        batch_date=batch_date,
        ingested_at=ingested_at,
    )
    dur = time.perf_counter() - t0
    stats["usage_events"] = {
        "rows_in": rows_in,
        "rows_out": rows_out,
        "dlq_count": dlq_count,
        "duration_sec": round(dur, 4),
    }
    if warehouse_path:
        record_stage_run(
            warehouse_path,
            run_id=run_id,
            batch_date=batch_date,
            stage="bronze_ingest",
            dataset="usage_events",
            status="SUCCESS",
            rows_in=rows_in,
            rows_out=rows_out,
            dlq_count=dlq_count,
            duration_sec=dur,
            engine="pyarrow",
        )

    log_event(logger, "Completed Bronze ingestion", run_id=run_id, batch_date=batch_date, stats=stats)
    return stats
