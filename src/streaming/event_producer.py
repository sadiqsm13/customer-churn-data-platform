from __future__ import annotations

import argparse
import json
import random
from datetime import UTC, datetime
from pathlib import Path

from src.common.config import load_pipeline_config
from src.common.logging_utils import get_logger, log_event

logger = get_logger(__name__)

EVENT_TYPES = ["login", "dashboard_view", "report_export", "api_call", "billing_view"]
FEATURES = ["analytics", "alerts", "billing", "integrations", "api"]


def emit_events(
    *,
    count: int,
    spool_dir: str | Path,
    seed: int = 42,
    malformed_every: int = 50,
) -> Path:
    """Emit synthetic streaming telemetry events to a local JSONL spool (Kafka/Redpanda drop-in)."""
    rng = random.Random(seed)
    out_dir = Path(spool_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    ts_tag = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    out_file = out_dir / f"events_{ts_tag}.jsonl"

    with out_file.open("w", encoding="utf-8") as fh:
        for i in range(1, count + 1):
            if malformed_every and i % malformed_every == 0:
                fh.write('{"event_id": "STRM-BAD", "broken": \n')
                continue
            event = {
                "event_id": f"STRM-{ts_tag}-{i:06d}",
                "customer_id": f"CUST-{rng.randint(1, 1200):06d}",
                "event_ts": datetime.now(UTC).isoformat(),
                "event_type": rng.choice(EVENT_TYPES),
                "duration_sec": rng.randint(5, 900),
                "feature_area": rng.choice(FEATURES),
                "client_platform": rng.choice(["web", "mobile", "api"]),
            }
            fh.write(json.dumps(event) + "\n")

    log_event(logger, "Emitted streaming micro-batch", file=str(out_file), events=count)
    return out_file


def main() -> None:
    cfg = load_pipeline_config()
    parser = argparse.ArgumentParser(description="Emit synthetic streaming usage events.")
    parser.add_argument("--count", type=int, default=250)
    parser.add_argument("--spool-dir", default=cfg["resolved_paths"]["stream_spool_dir"])
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    emit_events(count=args.count, spool_dir=args.spool_dir, seed=args.seed)


if __name__ == "__main__":
    main()
