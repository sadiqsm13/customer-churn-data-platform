from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq
from src.generator.synthetic_data import generate_raw_batch
from src.ingestion.bronze_ingest import ingest_raw_to_bronze
from src.streaming.event_consumer import consume_spool_to_bronze
from src.streaming.event_producer import emit_events


def test_bronze_ingest_idempotent_and_routes_dlq(tmp_lakehouse: dict[str, Path]) -> None:
    batch_date = "2026-12-20"
    gen = generate_raw_batch(
        tmp_lakehouse["raw_dir"], batch_date=batch_date, n_customers=100, lookback_days=30, seed=7
    )
    # Guarantee at least one malformed record in usage_events.jsonl
    usage_path = Path(gen["batch_dir"]) / "usage_events.jsonl"
    with usage_path.open("a", encoding="utf-8") as fh:
        fh.write('{"event_id": "BROKEN",\n')
        fh.write(json.dumps({"event_id": "NO_CUST", "event_type": "login"}) + "\n")

    stats1 = ingest_raw_to_bronze(
        raw_dir=tmp_lakehouse["raw_dir"],
        bronze_dir=tmp_lakehouse["bronze_dir"],
        dlq_dir=tmp_lakehouse["dlq_dir"],
        batch_date=batch_date,
        run_id="run-001",
    )
    stats2 = ingest_raw_to_bronze(
        raw_dir=tmp_lakehouse["raw_dir"],
        bronze_dir=tmp_lakehouse["bronze_dir"],
        dlq_dir=tmp_lakehouse["dlq_dir"],
        batch_date=batch_date,
        run_id="run-002",
    )
    # Idempotency check: re-running same batch_date gives identical row counts
    assert stats1["customers"]["rows_out"] == stats2["customers"]["rows_out"]
    assert stats1["usage_events"]["rows_out"] == stats2["usage_events"]["rows_out"]
    assert stats1["usage_events"]["dlq_count"] >= 2

    tbl = pq.read_table(
        tmp_lakehouse["bronze_dir"] / "customers" / f"ingest_date={batch_date}" / "part-000.parquet"
    )
    assert {"_batch_id", "_ingest_date", "_ingested_at", "_record_hash"}.issubset(tbl.column_names)


def test_streaming_producer_and_consumer_dlq(tmp_lakehouse: dict[str, Path]) -> None:
    emit_events(count=60, spool_dir=tmp_lakehouse["spool_dir"], seed=9, malformed_every=20)
    summary = consume_spool_to_bronze(
        spool_dir=tmp_lakehouse["spool_dir"],
        bronze_dir=tmp_lakehouse["bronze_dir"],
        dlq_dir=tmp_lakehouse["dlq_dir"],
        batch_date="2026-12-20",
    )
    assert summary["files"] == 1
    assert summary["valid"] == 57
    assert summary["dlq"] == 3
