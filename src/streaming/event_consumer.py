from __future__ import annotations

import argparse
import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from src.common.config import load_pipeline_config
from src.common.logging_utils import get_logger, log_event
from src.ingestion.bronze_ingest import REQUIRED_USAGE_KEYS, _record_hash

logger = get_logger(__name__)


def consume_spool_to_bronze(
    *,
    spool_dir: str | Path,
    bronze_dir: str | Path,
    dlq_dir: str | Path,
    batch_date: str | None = None,
) -> dict[str, Any]:
    """Drain spooled streaming JSONL files into Bronze Parquet + DLQ."""
    spool = Path(spool_dir)
    if not spool.exists():
        return {"files": 0, "valid": 0, "dlq": 0}

    files = sorted(spool.glob("*.jsonl"))
    if not files:
        return {"files": 0, "valid": 0, "dlq": 0}

    bdate = batch_date or datetime.now(UTC).date().isoformat()
    ingested_at = datetime.now(UTC).isoformat()
    batch_id = f"stream_{bdate}_{uuid.uuid4().hex[:8]}"

    valid_rows: list[dict[str, Any]] = []
    dlq_rows: list[dict[str, Any]] = []

    for fpath in files:
        with fpath.open("r", encoding="utf-8") as fh:
            for line_no, raw in enumerate(fh, start=1):
                line = raw.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError as exc:
                    dlq_rows.append(
                        {
                            "source_file": fpath.name,
                            "line_no": line_no,
                            "error_reason": f"json_decode_error: {exc.msg}",
                            "raw_payload": line,
                            "_batch_id": batch_id,
                            "_ingested_at": ingested_at,
                        }
                    )
                    continue
                missing = [k for k in REQUIRED_USAGE_KEYS if not isinstance(obj, dict) or not obj.get(k)]
                if missing:
                    dlq_rows.append(
                        {
                            "source_file": fpath.name,
                            "line_no": line_no,
                            "error_reason": f"missing_keys: {','.join(sorted(missing))}",
                            "raw_payload": line,
                            "_batch_id": batch_id,
                            "_ingested_at": ingested_at,
                        }
                    )
                    continue
                rec = {k: ("" if v is None else str(v)) for k, v in obj.items()}
                rec["_batch_id"] = batch_id
                rec["_ingest_date"] = bdate
                rec["_source_file"] = fpath.name
                rec["_ingested_at"] = ingested_at
                rec["_record_hash"] = _record_hash(obj)
                valid_rows.append(rec)

    if valid_rows:
        out_dir = Path(bronze_dir) / "usage_events_stream" / f"ingest_date={bdate}"
        out_dir.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pylist(valid_rows)
        pq.write_table(table, out_dir / f"{batch_id}.parquet", compression="snappy")

    if dlq_rows:
        dlq_out = Path(dlq_dir) / "usage_events_stream" / f"ingest_date={bdate}"
        dlq_out.mkdir(parents=True, exist_ok=True)
        with (dlq_out / f"{batch_id}.jsonl").open("w", encoding="utf-8") as fh:
            for item in dlq_rows:
                fh.write(json.dumps(item) + "\n")

    archive_dir = spool / "processed"
    archive_dir.mkdir(exist_ok=True)
    for fpath in files:
        fpath.rename(archive_dir / fpath.name)

    summary = {"files": len(files), "valid": len(valid_rows), "dlq": len(dlq_rows), "batch_id": batch_id}
    log_event(logger, "Consumed streaming micro-batch to Bronze", **summary)
    return summary


def main() -> None:
    cfg = load_pipeline_config()
    parser = argparse.ArgumentParser(description="Consume spooled usage events into Bronze Parquet.")
    parser.add_argument("--spool-dir", default=cfg["resolved_paths"]["stream_spool_dir"])
    parser.add_argument("--bronze-dir", default=cfg["resolved_paths"]["bronze_dir"])
    parser.add_argument("--dlq-dir", default=cfg["resolved_paths"]["dlq_dir"])
    parser.add_argument("--batch-date", default=None)
    args = parser.parse_args()
    consume_spool_to_bronze(
        spool_dir=args.spool_dir,
        bronze_dir=args.bronze_dir,
        dlq_dir=args.dlq_dir,
        batch_date=args.batch_date,
    )


if __name__ == "__main__":
    main()
