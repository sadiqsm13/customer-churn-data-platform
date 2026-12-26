WITH ref_date AS (
    SELECT COALESCE(MAX(event_date), CURRENT_DATE) AS as_of_date
    FROM {{ ref('fct_daily_usage') }}
),
usage_agg AS (
    SELECT
        u.customer_id,
        MAX(u.event_date) AS last_active_date,
        COUNT(DISTINCT u.event_date) AS active_days_total,
        SUM(CASE WHEN u.event_date >= r.as_of_date - INTERVAL 6 DAY THEN u.total_events ELSE 0 END) AS events_last_7d,
        SUM(CASE WHEN u.event_date >= r.as_of_date - INTERVAL 29 DAY THEN u.total_events ELSE 0 END) AS events_last_30d,
        SUM(CASE WHEN u.event_date BETWEEN r.as_of_date - INTERVAL 59 DAY AND r.as_of_date - INTERVAL 30 DAY THEN u.total_events ELSE 0 END) AS events_prev_30d,
        SUM(CASE WHEN u.event_date >= r.as_of_date - INTERVAL 29 DAY THEN u.total_duration_sec ELSE 0 END) AS duration_last_30d_sec,
        COUNT(DISTINCT CASE WHEN u.event_date >= r.as_of_date - INTERVAL 29 DAY THEN u.distinct_features_used ELSE NULL END) AS feature_breadth_30d
    FROM {{ ref('fct_daily_usage') }} u
    CROSS JOIN ref_date r
    GROUP BY u.customer_id
),
billing_agg AS (
    SELECT
        customer_id,
        COUNT(*) AS billing_cycles,
        SUM(CASE WHEN is_payment_failed THEN 1 ELSE 0 END) AS failed_payments,
        MAX(CASE WHEN NOT auto_renew THEN 1 ELSE 0 END) AS auto_renew_disabled_flag,
        ROUND(SUM(mrr_amount), 2) AS lifetime_mrr_billed
    FROM {{ ref('fct_subscriptions') }}
    GROUP BY customer_id
),
plan_changes AS (
    SELECT
        customer_id,
        COUNT(*) - 1 AS scd2_state_changes
    FROM {{ ref('dim_customer') }}
    GROUP BY customer_id
),
features_base AS (
    SELECT
        c.customer_id,
        c.customer_sk,
        c.segment,
        c.region,
        c.plan_id,
        p.plan_name,
        c.status AS current_status,
        (c.status = 'churned') AS is_churned,
        c.monthly_charge,
        c.signup_date,
        DATE_DIFF('day', c.signup_date, r.as_of_date) AS tenure_days,
        COALESCE(DATE_DIFF('day', u.last_active_date, r.as_of_date), 999) AS days_since_last_active,
        COALESCE(u.events_last_7d, 0) AS events_last_7d,
        COALESCE(u.events_last_30d, 0) AS events_last_30d,
        COALESCE(u.events_prev_30d, 0) AS events_prev_30d,
        ROUND(
            {{ safe_divide('COALESCE(u.events_last_30d, 0) - COALESCE(u.events_prev_30d, 0)', 'NULLIF(COALESCE(u.events_prev_30d, 0), 0)', '0.0') }} * 100.0,
            2
        ) AS usage_change_30d_pct,
        COALESCE(u.duration_last_30d_sec, 0) AS duration_last_30d_sec,
        COALESCE(u.feature_breadth_30d, 0) AS feature_breadth_30d,
        COALESCE(t.total_tickets, 0) AS total_tickets,
        COALESCE(t.high_priority_tickets, 0) AS high_priority_tickets,
        COALESCE(t.escalated_tickets, 0) AS escalated_tickets,
        COALESCE(t.avg_csat_score, 4.5) AS avg_csat_score,
        COALESCE(b.failed_payments, 0) AS failed_payments,
        COALESCE(b.auto_renew_disabled_flag, 0) AS auto_renew_disabled_flag,
        COALESCE(b.lifetime_mrr_billed, 0.0) AS lifetime_mrr_billed,
        COALESCE(pc.scd2_state_changes, 0) AS scd2_state_changes
    FROM {{ ref('dim_customer') }} c
    CROSS JOIN ref_date r
    LEFT JOIN {{ ref('dim_plan') }} p ON c.plan_id = p.plan_id
    LEFT JOIN usage_agg u ON c.customer_id = u.customer_id
    LEFT JOIN {{ ref('int_customer_ticket_metrics') }} t ON c.customer_id = t.customer_id
    LEFT JOIN billing_agg b ON c.customer_id = b.customer_id
    LEFT JOIN plan_changes pc ON c.customer_id = pc.customer_id
    WHERE c.is_current = true
),
scored AS (
    SELECT
        *,
        LEAST(
            100.0,
            ROUND(
                (CASE WHEN days_since_last_active >= 14 THEN 30.0 WHEN days_since_last_active >= 7 THEN 16.0 ELSE 0.0 END)
                + (CASE WHEN usage_change_30d_pct <= -40 THEN 20.0 WHEN usage_change_30d_pct <= -15 THEN 10.0 ELSE 0.0 END)
                + (LEAST(failed_payments, 3) * 10.0)
                + (LEAST(escalated_tickets, 2) * 10.0)
                + (CASE WHEN avg_csat_score < 2.5 THEN 15.0 WHEN avg_csat_score < 3.5 THEN 8.0 ELSE 0.0 END)
                + (auto_renew_disabled_flag * 10.0),
                1
            )
        ) AS churn_risk_score
    FROM features_base
)
SELECT
    *,
    CASE
        WHEN churn_risk_score >= 60 THEN 'Critical'
        WHEN churn_risk_score >= 35 THEN 'High'
        WHEN churn_risk_score >= 15 THEN 'Medium'
        ELSE 'Low'
    END AS churn_risk_tier
FROM scored
