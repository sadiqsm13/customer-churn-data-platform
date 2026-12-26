SELECT
    region,
    segment,
    plan_name,
    COUNT(*) AS total_customers,
    SUM(CASE WHEN current_status = 'active' THEN 1 ELSE 0 END) AS active_customers,
    SUM(CASE WHEN current_status = 'at_risk' THEN 1 ELSE 0 END) AS at_risk_customers,
    SUM(CASE WHEN is_churned THEN 1 ELSE 0 END) AS churned_customers,
    ROUND({{ safe_divide("SUM(CASE WHEN is_churned THEN 1 ELSE 0 END)", "COUNT(*)") }} * 100.0, 2) AS logo_churn_rate_pct,
    ROUND(SUM(monthly_charge), 2) AS total_plan_mrr,
    ROUND(SUM(CASE WHEN churn_risk_tier IN ('High', 'Critical') AND NOT is_churned THEN monthly_charge ELSE 0 END), 2) AS mrr_at_risk,
    ROUND(AVG(churn_risk_score), 1) AS avg_risk_score,
    ROUND(AVG(avg_csat_score), 2) AS avg_csat_score,
    ROUND(AVG(events_last_30d), 1) AS avg_events_30d
FROM {{ ref('mart_churn_features') }}
GROUP BY region, segment, plan_name
ORDER BY mrr_at_risk DESC, total_plan_mrr DESC
