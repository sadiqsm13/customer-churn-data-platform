from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from src.common.logging_utils import get_logger, log_event

logger = get_logger(__name__)

PLANS: dict[str, dict[str, Any]] = {
    "PLAN_BASIC": {"plan_name": "Basic", "monthly_charge": 19.0, "tier_rank": 1, "seat_limit": 5},
    "PLAN_PRO": {"plan_name": "Pro", "monthly_charge": 59.0, "tier_rank": 2, "seat_limit": 25},
    "PLAN_GROWTH": {"plan_name": "Growth", "monthly_charge": 129.0, "tier_rank": 3, "seat_limit": 75},
    "PLAN_ENT": {"plan_name": "Enterprise", "monthly_charge": 299.0, "tier_rank": 4, "seat_limit": 500},
}

REGIONS = ["India", "APAC", "EMEA", "North America"]
REGION_WEIGHTS = [0.35, 0.20, 0.20, 0.25]
SEGMENTS = ["SMB", "Mid-Market", "Enterprise"]
CHANNELS = ["organic", "paid_search", "partner", "outbound", "referral"]
EVENT_TYPES = ["login", "dashboard_view", "report_export", "api_call", "billing_view", "settings_change"]
TICKET_CATEGORIES = ["billing", "outage", "onboarding", "feature_request", "performance", "security"]


def _plan_for_segment(rng: random.Random, segment: str) -> str:
    if segment == "SMB":
        return rng.choices(["PLAN_BASIC", "PLAN_PRO"], weights=[0.65, 0.35])[0]
    if segment == "Mid-Market":
        return rng.choices(["PLAN_PRO", "PLAN_GROWTH"], weights=[0.45, 0.55])[0]
    return rng.choices(["PLAN_GROWTH", "PLAN_ENT"], weights=[0.30, 0.70])[0]


def _dirty_text(rng: random.Random, text: str) -> str:
    roll = rng.random()
    if roll < 0.04:
        return f"  {text.lower()}  "
    if roll < 0.07:
        return text.upper()
    return text


def generate_raw_batch(
    output_dir: str | Path,
    *,
    batch_date: str,
    n_customers: int = 1200,
    lookback_days: int = 90,
    seed: int = 42,
    dirty_rate: float = 0.03,
) -> dict[str, Any]:
    """Generate deterministic messy multi-source batch files simulating real CDC + logs.

    Produces inside `<output_dir>/batch_date=<batch_date>/`:
      - customers.csv (includes SCD2 plan/status history updates + duplicate rows + messy casing)
      - subscriptions.csv (monthly billing rows with paid/failed/refunded statuses)
      - usage_events.jsonl (high-volume events + malformed JSON + missing keys for DLQ testing)
      - support_tickets.csv (support ticket records with SLA resolution & CSAT)
      - plans.csv (reference lookup table)
    """
    rng = random.Random(seed)
    end_dt = date.fromisoformat(batch_date)
    start_dt = end_dt - timedelta(days=lookback_days - 1)

    batch_dir = Path(output_dir) / f"batch_date={batch_date}"
    batch_dir.mkdir(parents=True, exist_ok=True)

    # 1. Reference plans
    plans_path = batch_dir / "plans.csv"
    with plans_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(
            fh, fieldnames=["plan_id", "plan_name", "monthly_charge", "tier_rank", "seat_limit"]
        )
        writer.writeheader()
        for pid, meta in PLANS.items():
            writer.writerow({"plan_id": pid, **meta})

    # 2. Customers with realistic SCD Type 2 transitions (upgrades, downgrades, at_risk, churned)
    customer_profiles: list[dict[str, Any]] = []
    customer_cdc_rows: list[dict[str, Any]] = []

    for i in range(1, n_customers + 1):
        cid = f"CUST-{i:06d}"
        segment = rng.choices(SEGMENTS, weights=[0.55, 0.30, 0.15])[0]
        region = rng.choices(REGIONS, weights=REGION_WEIGHTS)[0]
        channel = rng.choice(CHANNELS)
        initial_plan = _plan_for_segment(rng, segment)
        signup_offset = rng.randint(0, max(1, lookback_days + 180))
        signup_date = end_dt - timedelta(days=signup_offset)
        churn_propensity = rng.random()

        # Assign realistic health archetype so analytics & ML features show real signal
        if churn_propensity < 0.18:
            final_status = "churned"
        elif churn_propensity < 0.32:
            final_status = "at_risk"
        elif churn_propensity < 0.37:
            final_status = "paused"
        else:
            final_status = "active"

        email_raw = f"user{i}@company{i % 250}.example.com"
        initial_ts = datetime.combine(max(signup_date, start_dt), datetime.min.time()) + timedelta(
            hours=rng.randint(0, 12)
        )
        current_plan = initial_plan
        current_status = "active"

        # Initial version
        customer_cdc_rows.append(
            {
                "customer_id": cid,
                "customer_name": f"Account {i:04d}",
                "email": None if rng.random() < 0.015 else email_raw,
                "segment": _dirty_text(rng, segment),
                "region": region,
                "acquisition_channel": channel,
                "plan_id": current_plan,
                "status": current_status,
                "monthly_charge": PLANS[current_plan]["monthly_charge"],
                "signup_date": signup_date.isoformat(),
                "updated_at": initial_ts.isoformat(),
            }
        )

        # Optional mid-window plan change (SCD Type 2 trigger)
        if rng.random() < 0.24:
            alt_plans = [p for p in PLANS if p != current_plan]
            new_plan = rng.choice(alt_plans)
            change_day = start_dt + timedelta(days=rng.randint(5, max(6, lookback_days // 2)))
            change_ts = datetime.combine(change_day, datetime.min.time()) + timedelta(
                hours=rng.randint(1, 20)
            )
            current_plan = new_plan
            customer_cdc_rows.append(
                {
                    "customer_id": cid,
                    "customer_name": f"Account {i:04d}",
                    "email": email_raw,
                    "segment": segment,
                    "region": region,
                    "acquisition_channel": channel,
                    "plan_id": current_plan,
                    "status": current_status,
                    "monthly_charge": PLANS[current_plan]["monthly_charge"],
                    "signup_date": signup_date.isoformat(),
                    "updated_at": change_ts.isoformat(),
                }
            )

        # Final status transition for non-active accounts
        status_change_date: date | None = None
        if final_status != "active":
            status_change_date = end_dt - timedelta(days=rng.randint(1, min(35, lookback_days // 2)))
            status_ts = datetime.combine(status_change_date, datetime.min.time()) + timedelta(
                hours=rng.randint(8, 22)
            )
            current_status = final_status
            customer_cdc_rows.append(
                {
                    "customer_id": cid,
                    "customer_name": f"Account {i:04d}",
                    "email": email_raw,
                    "segment": segment,
                    "region": region,
                    "acquisition_channel": channel,
                    "plan_id": current_plan,
                    "status": current_status,
                    "monthly_charge": PLANS[current_plan]["monthly_charge"],
                    "signup_date": signup_date.isoformat(),
                    "updated_at": status_ts.isoformat(),
                }
            )

        # Inject duplicate CDC delivery (~2%) to test Silver dedup logic
        if rng.random() < dirty_rate:
            dup = dict(customer_cdc_rows[-1])
            customer_cdc_rows.append(dup)

        customer_profiles.append(
            {
                "customer_id": cid,
                "segment": segment,
                "region": region,
                "initial_plan": initial_plan,
                "final_plan": current_plan,
                "final_status": final_status,
                "signup_date": signup_date,
                "status_change_date": status_change_date,
            }
        )

    rng.shuffle(customer_cdc_rows)
    customers_path = batch_dir / "customers.csv"
    customer_fields = [
        "customer_id",
        "customer_name",
        "email",
        "segment",
        "region",
        "acquisition_channel",
        "plan_id",
        "status",
        "monthly_charge",
        "signup_date",
        "updated_at",
    ]
    with customers_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=customer_fields)
        writer.writeheader()
        writer.writerows(customer_cdc_rows)

    # 3. Monthly subscriptions / billing ledger
    billing_months: list[date] = []
    cur = start_dt.replace(day=1)
    end_month = end_dt.replace(day=1)
    while cur <= end_month:
        billing_months.append(cur)
        next_m = cur.month + 1
        next_y = cur.year + (1 if next_m > 12 else 0)
        cur = date(next_y, 1 if next_m > 12 else next_m, 1)

    subscriptions_rows: list[dict[str, Any]] = []
    sub_seq = 0
    for prof in customer_profiles:
        for bmonth in billing_months:
            if prof["signup_date"] > (bmonth + timedelta(days=27)):
                continue
            if (
                prof["final_status"] == "churned"
                and prof["status_change_date"]
                and bmonth > prof["status_change_date"].replace(day=1)
            ):
                continue
            sub_seq += 1
            is_last_month = bmonth == billing_months[-1]
            plan_id = prof["final_plan"] if is_last_month else prof["initial_plan"]
            mrr = float(PLANS[plan_id]["monthly_charge"])

            fail_prob = 0.03
            if prof["final_status"] == "churned":
                fail_prob = 0.35 if is_last_month else 0.14
            elif prof["final_status"] == "at_risk":
                fail_prob = 0.22 if is_last_month else 0.10

            roll = rng.random()
            if roll < fail_prob:
                pay_status = "failed"
            elif roll < fail_prob + 0.02:
                pay_status = "refunded"
            else:
                pay_status = "paid"

            row = {
                "subscription_id": f"SUB-{sub_seq:07d}",
                "customer_id": prof["customer_id"],
                "plan_id": plan_id,
                "billing_month": bmonth.isoformat(),
                "mrr_amount": f"{mrr:.2f}",
                "currency": "USD",
                "payment_status": pay_status,
                "auto_renew": "false" if prof["final_status"] in {"churned", "at_risk"} and rng.random() < 0.7 else "true",
                "updated_at": datetime.combine(bmonth + timedelta(days=1), datetime.min.time()).isoformat(),
            }
            subscriptions_rows.append(row)
            if rng.random() < 0.015:
                subscriptions_rows.append(dict(row))  # duplicate invoice record

    subs_path = batch_dir / "subscriptions.csv"
    sub_fields = [
        "subscription_id",
        "customer_id",
        "plan_id",
        "billing_month",
        "mrr_amount",
        "currency",
        "payment_status",
        "auto_renew",
        "updated_at",
    ]
    with subs_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=sub_fields)
        writer.writeheader()
        writer.writerows(subscriptions_rows)

    # 4. Usage events JSONL (with late events, duplicates, and malformed lines for DLQ)
    usage_path = batch_dir / "usage_events.jsonl"
    valid_events_written = 0
    malformed_events_written = 0
    ev_seq = 0
    with usage_path.open("w", encoding="utf-8") as fh:
        for prof in customer_profiles:
            cid = prof["customer_id"]
            base_daily = {"SMB": 2.2, "Mid-Market": 3.5, "Enterprise": 5.0}[prof["segment"]]
            # Sample active days within the lookback window
            for day_offset in range(lookback_days):
                ev_day = start_dt + timedelta(days=day_offset)
                if ev_day < prof["signup_date"]:
                    continue

                recency_days = (end_dt - ev_day).days
                activity_factor = 1.0
                if prof["final_status"] == "churned":
                    if prof["status_change_date"] and ev_day > prof["status_change_date"]:
                        continue
                    if recency_days <= 30:
                        activity_factor = 0.25
                elif prof["final_status"] == "at_risk" and recency_days <= 14:
                    activity_factor = 0.40
                elif prof["final_status"] == "paused" and recency_days <= 14:
                    activity_factor = 0.15

                n_events = max(0, int(rng.expovariate(1.0 / (base_daily * activity_factor))))
                n_events = min(n_events, 12)
                for _ in range(n_events):
                    ev_seq += 1
                    ev_ts = datetime.combine(ev_day, datetime.min.time()) + timedelta(
                        seconds=rng.randint(0, 86399)
                    )
                    ev = {
                        "event_id": f"EVT-{ev_seq:08d}",
                        "customer_id": cid,
                        "event_ts": ev_ts.isoformat() + "Z",
                        "event_type": rng.choice(EVENT_TYPES),
                        "duration_sec": rng.randint(10, 1800),
                        "feature_area": rng.choice(["analytics", "alerts", "billing", "integrations", "api"]),
                        "client_platform": rng.choice(["web", "mobile", "api"]),
                    }
                    fh.write(json.dumps(ev) + "\n")
                    valid_events_written += 1

                    # Duplicate event injection
                    if rng.random() < 0.01:
                        fh.write(json.dumps(ev) + "\n")

                    # Malformed JSON / schema-violating event injection for DLQ
                    if rng.random() < 0.0025:
                        malformed_events_written += 1
                        if malformed_events_written % 2 == 0:
                            fh.write('{"event_id": "BAD-JSON", "corrupted": \n')
                        else:
                            fh.write(json.dumps({"event_id": f"MISSING-{malformed_events_written}", "event_type": "login"}) + "\n")

    # 5. Support tickets CSV
    tickets_rows: list[dict[str, Any]] = []
    t_seq = 0
    for prof in customer_profiles:
        mean_tickets = {
            "active": 0.9,
            "paused": 1.6,
            "at_risk": 3.0,
            "churned": 3.8,
        }[prof["final_status"]]
        n_tickets = min(10, max(0, int(rng.expovariate(1.0 / mean_tickets))))
        for _ in range(n_tickets):
            t_seq += 1
            created_day = start_dt + timedelta(days=rng.randint(0, lookback_days - 1))
            if prof["final_status"] in {"churned", "at_risk"}:
                priority = rng.choices(["low", "medium", "high", "critical"], weights=[0.1, 0.25, 0.4, 0.25])[0]
                status = rng.choices(["open", "in_progress", "resolved", "escalated"], weights=[0.15, 0.15, 0.40, 0.30])[0]
                csat = round(rng.uniform(1.0, 3.3), 1)
                res_hours = round(rng.uniform(12.0, 140.0), 1)
            else:
                priority = rng.choices(["low", "medium", "high", "critical"], weights=[0.4, 0.35, 0.2, 0.05])[0]
                status = rng.choices(["open", "in_progress", "resolved", "escalated"], weights=[0.08, 0.07, 0.80, 0.05])[0]
                csat = round(rng.uniform(3.2, 5.0), 1)
                res_hours = round(rng.uniform(1.0, 36.0), 1)

            tickets_rows.append(
                {
                    "ticket_id": f"TKT-{t_seq:07d}",
                    "customer_id": prof["customer_id"],
                    "created_date": created_day.isoformat(),
                    "category": rng.choice(TICKET_CATEGORIES),
                    "priority": _dirty_text(rng, priority),
                    "status": status,
                    "resolution_hours": f"{res_hours:.1f}",
                    "csat_score": f"{csat:.1f}",
                    "updated_at": datetime.combine(created_day, datetime.min.time()).isoformat(),
                }
            )

    tickets_path = batch_dir / "support_tickets.csv"
    ticket_fields = [
        "ticket_id",
        "customer_id",
        "created_date",
        "category",
        "priority",
        "status",
        "resolution_hours",
        "csat_score",
        "updated_at",
    ]
    with tickets_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=ticket_fields)
        writer.writeheader()
        writer.writerows(tickets_rows)

    summary = {
        "batch_date": batch_date,
        "batch_dir": str(batch_dir),
        "plans": len(PLANS),
        "customer_cdc_rows": len(customer_cdc_rows),
        "subscriptions_rows": len(subscriptions_rows),
        "usage_events_valid": valid_events_written,
        "usage_events_malformed_injected": malformed_events_written,
        "support_tickets_rows": len(tickets_rows),
    }
    log_event(logger, "Generated raw synthetic batch", **summary)
    return summary
