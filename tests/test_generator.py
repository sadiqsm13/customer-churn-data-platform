from __future__ import annotations

from pathlib import Path

from src.generator.synthetic_data import generate_raw_batch


def test_generate_raw_batch_deterministic_files(tmp_lakehouse: dict[str, Path]) -> None:
    summary = generate_raw_batch(
        tmp_lakehouse["raw_dir"],
        batch_date="2026-12-20",
        n_customers=80,
        lookback_days=30,
        seed=123,
    )
    batch_dir = Path(summary["batch_dir"])
    for fname in ("plans.csv", "customers.csv", "subscriptions.csv", "usage_events.jsonl", "support_tickets.csv"):
        assert (batch_dir / fname).exists()
        assert (batch_dir / fname).stat().st_size > 0
    assert summary["customer_cdc_rows"] >= 80
    assert summary["usage_events_valid"] > 0
