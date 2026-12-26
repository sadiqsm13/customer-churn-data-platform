from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from src.quality.validator import DataQualityError, run_quality_gate


def test_quality_gate_fails_on_negative_mrr_and_duplicates(tmp_lakehouse: dict[str, Path]) -> None:
    cust_cur_dir = tmp_lakehouse["silver_dir"] / "customers_current"
    cust_scd2_dir = tmp_lakehouse["silver_dir"] / "customers_scd2"
    subs_dir = tmp_lakehouse["silver_dir"] / "subscriptions"
    usage_dir = tmp_lakehouse["silver_dir"] / "usage_events"
    tkt_dir = tmp_lakehouse["silver_dir"] / "support_tickets"
    for d in (cust_cur_dir, cust_scd2_dir, subs_dir, usage_dir, tkt_dir):
        d.mkdir(parents=True, exist_ok=True)

    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "customer_sk": "sk1", "customer_id": "C1", "plan_id": "PLAN_BASIC",
                    "segment": "SMB", "region": "India", "status": "active",
                    "monthly_charge": 19.0, "valid_from": "2026-01-01",
                    "valid_to": "9999-12-31", "is_current": True, "row_hash": "abc",
                }
            ]
        ),
        cust_scd2_dir / "part-000.parquet",
    )
    pq.write_table(pa.Table.from_pylist([{"customer_id": "C1"}]), cust_cur_dir / "part-000.parquet")
    # Intentional violations: negative MRR + duplicate subscription_id + orphan customer C999
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"subscription_id": "S1", "customer_id": "C1", "plan_id": "PLAN_BASIC", "billing_month": "2026-12-01", "mrr_amount": -10.0, "payment_status": "paid"},
                {"subscription_id": "S1", "customer_id": "C999", "plan_id": "PLAN_BASIC", "billing_month": "2026-12-01", "mrr_amount": 19.0, "payment_status": "paid"},
            ]
        ),
        subs_dir / "part-000.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [{"event_id": "E1", "customer_id": "C1", "event_ts": "2026-12-01", "event_date": "2026-12-01", "event_type": "login", "duration_sec": 30}]
        ),
        usage_dir / "part-000.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [{"ticket_id": "T1", "customer_id": "C1", "created_date": "2026-12-01", "category": "billing", "priority": "low", "status": "resolved", "resolution_hours": 5.0, "csat_score": 4.5}]
        ),
        tkt_dir / "part-000.parquet",
    )

    with pytest.raises(DataQualityError):
        run_quality_gate(
            layer="silver",
            bronze_dir=tmp_lakehouse["bronze_dir"],
            silver_dir=tmp_lakehouse["silver_dir"],
            run_id="dq-fail-test",
            batch_date="2026-12-20",
            fail_on_error=True,
        )
