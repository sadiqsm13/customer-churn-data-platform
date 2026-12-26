-- Fails if logo churn rate or risk score exits valid percentage bounds [0, 100].
SELECT region, segment, plan_name, logo_churn_rate_pct, avg_risk_score
FROM {{ ref('mart_executive_summary') }}
WHERE logo_churn_rate_pct < 0
   OR logo_churn_rate_pct > 100
   OR avg_risk_score < 0
   OR avg_risk_score > 100
