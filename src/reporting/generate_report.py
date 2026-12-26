from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
from jinja2 import Template

from src.common.logging_utils import get_logger, log_event

logger = get_logger(__name__)

HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Customer Churn Lakehouse — Executive & Pipeline Report</title>
<style>
  :root {
    --bg: #0f172a; --card: #1e293b; --border: #334155;
    --text: #f1f5f9; --muted: #94a3b8;
    --accent: #38bdf8; --ok: #22c55e; --warn: #f59e0b; --bad: #ef4444;
  }
  * { box-sizing: border-box; }
  body { margin: 0; font-family: Inter, system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); padding: 28px; }
  h1 { margin: 0 0 6px; font-size: 26px; }
  .subtitle { color: var(--muted); font-size: 13px; margin-bottom: 24px; }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 16px; margin-bottom: 28px; }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 18px; }
  .kpi-label { color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: .05em; }
  .kpi-value { font-size: 28px; font-weight: 700; margin-top: 8px; color: var(--accent); }
  .kpi-value.bad { color: var(--bad); } .kpi-value.ok { color: var(--ok); } .kpi-value.warn { color: var(--warn); }
  section { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 20px; margin-bottom: 22px; }
  h2 { margin: 0 0 14px; font-size: 17px; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { text-align: left; padding: 9px 10px; border-bottom: 1px solid var(--border); }
  th { color: var(--muted); font-weight: 600; font-size: 12px; text-transform: uppercase; }
  .badge { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; }
  .badge.ok { background: rgba(34,197,94,.18); color: var(--ok); }
  .badge.bad { background: rgba(239,68,68,.18); color: var(--bad); }
  .badge.warn { background: rgba(245,158,11,.18); color: var(--warn); }
  .bar-wrap { background: #0f172a; border-radius: 6px; height: 10px; width: 100%; overflow: hidden; }
  .bar { height: 100%; background: var(--accent); }
</style>
</head>
<body>
  <h1>Customer Churn Lakehouse — Executive & Pipeline Report</h1>
  <div class="subtitle">Generated {{ generated_at }} UTC · Batch Date: {{ batch_date }} · Engine: {{ engine }} · Warehouse: DuckDB Gold Marts</div>

  <div class="grid">
    <div class="card"><div class="kpi-label">Total Customers</div><div class="kpi-value">{{ summary.total_customers }}</div></div>
    <div class="card"><div class="kpi-label">Logo Churn Rate</div><div class="kpi-value bad">{{ summary.churn_rate_pct }}%</div></div>
    <div class="card"><div class="kpi-label">Monthly Recurring Revenue</div><div class="kpi-value ok">${{ "{:,.0f}".format(summary.total_mrr) }}</div></div>
    <div class="card"><div class="kpi-label">MRR at Risk (High/Critical)</div><div class="kpi-value warn">${{ "{:,.0f}".format(summary.mrr_at_risk) }}</div></div>
    <div class="card"><div class="kpi-label">SCD2 History Versions</div><div class="kpi-value">{{ summary.scd2_rows }}</div></div>
    <div class="card"><div class="kpi-label">DQ Checks Passed</div><div class="kpi-value ok">{{ summary.dq_passed }}/{{ summary.dq_total }}</div></div>
  </div>

  <section>
    <h2>Churn Risk Distribution</h2>
    <table>
      <thead><tr><th>Risk Tier</th><th>Customers</th><th>Share</th><th>Avg Risk Score</th><th>Total MRR</th></tr></thead>
      <tbody>
        {% for row in risk_tiers %}
        <tr>
          <td><span class="badge {% if row.tier in ['Critical', 'High'] %}bad{% elif row.tier == 'Medium' %}warn{% else %}ok{% endif %}">{{ row.tier }}</span></td>
          <td>{{ row.customers }}</td>
          <td style="width:220px;"><div class="bar-wrap"><div class="bar" style="width:{{ row.share_pct }}%;"></div></div> {{ row.share_pct }}%</td>
          <td>{{ row.avg_score }}</td>
          <td>${{ "{:,.0f}".format(row.mrr) }}</td>
        </tr>
        {% endfor %}
      </tbody>
    </table>
  </section>

  <section>
    <h2>Top Revenue-at-Risk Segments</h2>
    <table>
      <thead><tr><th>Region</th><th>Segment</th><th>Plan</th><th>Customers</th><th>Churn %</th><th>MRR at Risk</th><th>Avg CSAT</th></tr></thead>
      <tbody>
        {% for row in top_segments %}
        <tr>
          <td>{{ row.region }}</td><td>{{ row.segment }}</td><td>{{ row.plan_name }}</td>
          <td>{{ row.total_customers }}</td><td>{{ row.logo_churn_rate_pct }}%</td>
          <td>${{ "{:,.0f}".format(row.mrr_at_risk) }}</td><td>{{ row.avg_csat_score }}</td>
        </tr>
        {% endfor %}
      </tbody>
    </table>
  </section>

  <section>
    <h2>Monthly SaaS KPIs (Gold Mart)</h2>
    <table>
      <thead><tr><th>Billing Month</th><th>Active</th><th>Total MRR</th><th>Collected MRR</th><th>Failed MRR</th><th>ARPU</th><th>NRR %</th></tr></thead>
      <tbody>
        {% for row in monthly_kpis %}
        <tr>
          <td>{{ row.billing_month }}</td><td>{{ row.active_customers }}</td>
          <td>${{ "{:,.0f}".format(row.total_mrr) }}</td><td>${{ "{:,.0f}".format(row.collected_mrr) }}</td>
          <td>${{ "{:,.0f}".format(row.failed_mrr) }}</td><td>${{ "{:,.2f}".format(row.arpu) }}</td>
          <td>{{ row.net_revenue_retention_pct }}%</td>
        </tr>
        {% endfor %}
      </tbody>
    </table>
  </section>

  <section>
    <h2>Pipeline Observability — Stage Metrics</h2>
    <table>
      <thead><tr><th>Stage</th><th>Dataset</th><th>Engine</th><th>Rows In</th><th>Rows Out</th><th>DLQ</th><th>Duration (s)</th><th>Status</th></tr></thead>
      <tbody>
        {% for row in stage_runs %}
        <tr>
          <td>{{ row.stage }}</td><td>{{ row.dataset }}</td><td>{{ row.engine }}</td>
          <td>{{ row.rows_in }}</td><td>{{ row.rows_out }}</td><td>{{ row.dlq_count }}</td>
          <td>{{ row.duration_sec }}</td><td><span class="badge ok">{{ row.status }}</span></td>
        </tr>
        {% endfor %}
      </tbody>
    </table>
  </section>
</body>
</html>
"""


def generate_executive_report(
    *,
    warehouse_path: str | Path,
    output_path: str | Path,
    run_id: str,
    batch_date: str,
    engine: str,
) -> dict[str, Any]:
    con = duckdb.connect(str(warehouse_path), read_only=True)
    try:
        total_customers, churned_customers, total_mrr, mrr_at_risk = con.execute(
            """
            SELECT
                COUNT(*),
                SUM(CASE WHEN is_churned THEN 1 ELSE 0 END),
                COALESCE(SUM(monthly_charge), 0),
                COALESCE(SUM(CASE WHEN churn_risk_tier IN ('High', 'Critical') AND NOT is_churned THEN monthly_charge ELSE 0 END), 0)
            FROM gold_marts.mart_churn_features
            """
        ).fetchone()
        scd2_rows = int(con.execute("SELECT COUNT(*) FROM gold_core.dim_customer").fetchone()[0])
        dq_total, dq_passed = con.execute(
            """
            SELECT COUNT(*), COALESCE(SUM(CASE WHEN passed THEN 1 ELSE 0 END), 0)
            FROM ops.quality_check_results
            WHERE run_id = ?
            """,
            [run_id],
        ).fetchone()

        risk_rows = con.execute(
            """
            SELECT churn_risk_tier, COUNT(*), ROUND(AVG(churn_risk_score), 1), ROUND(SUM(monthly_charge), 0)
            FROM gold_marts.mart_churn_features
            GROUP BY churn_risk_tier
            ORDER BY CASE churn_risk_tier WHEN 'Critical' THEN 1 WHEN 'High' THEN 2 WHEN 'Medium' THEN 3 ELSE 4 END
            """
        ).fetchall()
        risk_tiers = [
            {
                "tier": r[0],
                "customers": int(r[1]),
                "share_pct": round((int(r[1]) / max(1, int(total_customers))) * 100.0, 1),
                "avg_score": float(r[2]),
                "mrr": float(r[3]),
            }
            for r in risk_rows
        ]

        seg_rows = con.execute(
            """
            SELECT region, segment, plan_name, total_customers, logo_churn_rate_pct, mrr_at_risk, avg_csat_score
            FROM gold_marts.mart_executive_summary
            LIMIT 10
            """
        ).fetchall()
        top_segments = [
            {
                "region": r[0], "segment": r[1], "plan_name": r[2],
                "total_customers": int(r[3]), "logo_churn_rate_pct": float(r[4]),
                "mrr_at_risk": float(r[5]), "avg_csat_score": float(r[6]),
            }
            for r in seg_rows
        ]

        kpi_rows = con.execute(
            """
            SELECT billing_month, active_customers, total_mrr, collected_mrr, failed_mrr, arpu, net_revenue_retention_pct
            FROM gold_marts.mart_churn_kpis
            ORDER BY billing_month
            """
        ).fetchall()
        monthly_kpis = [
            {
                "billing_month": str(r[0]), "active_customers": int(r[1]), "total_mrr": float(r[2]),
                "collected_mrr": float(r[3]), "failed_mrr": float(r[4]),
                "arpu": float(r[5]), "net_revenue_retention_pct": float(r[6]),
            }
            for r in kpi_rows
        ]

        run_rows = con.execute(
            """
            SELECT stage, dataset, engine, rows_in, rows_out, dlq_count, ROUND(duration_sec, 3), status
            FROM ops.pipeline_runs
            WHERE run_id = ?
            ORDER BY recorded_at
            """,
            [run_id],
        ).fetchall()
        stage_runs = [
            {
                "stage": r[0], "dataset": r[1], "engine": r[2], "rows_in": int(r[3]),
                "rows_out": int(r[4]), "dlq_count": int(r[5]), "duration_sec": float(r[6]), "status": r[7],
            }
            for r in run_rows
        ]
    finally:
        con.close()

    summary = {
        "total_customers": int(total_customers),
        "churn_rate_pct": round((int(churned_customers) / max(1, int(total_customers))) * 100.0, 2),
        "total_mrr": float(total_mrr),
        "mrr_at_risk": float(mrr_at_risk),
        "scd2_rows": scd2_rows,
        "dq_passed": int(dq_passed),
        "dq_total": int(dq_total),
    }

    html = Template(HTML_TEMPLATE).render(
        generated_at=datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S"),
        batch_date=batch_date,
        engine=engine,
        summary=summary,
        risk_tiers=risk_tiers,
        top_segments=top_segments,
        monthly_kpis=monthly_kpis,
        stage_runs=stage_runs,
    )
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(html, encoding="utf-8")
    log_event(logger, "Generated executive HTML report", output=str(out), **summary)
    return summary
