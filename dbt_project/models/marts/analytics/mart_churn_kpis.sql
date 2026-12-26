WITH monthly_base AS (
    SELECT
        billing_month,
        COUNT(DISTINCT customer_id) AS active_customers,
        ROUND(SUM(mrr_amount), 2) AS total_mrr,
        ROUND(SUM(CASE WHEN is_payment_paid THEN mrr_amount ELSE 0 END), 2) AS collected_mrr,
        ROUND(SUM(CASE WHEN is_payment_failed THEN mrr_amount ELSE 0 END), 2) AS failed_mrr,
        ROUND(SUM(CASE WHEN mrr_movement_type = 'new' THEN net_mrr_delta ELSE 0 END), 2) AS new_mrr,
        ROUND(SUM(CASE WHEN mrr_movement_type = 'expansion' THEN net_mrr_delta ELSE 0 END), 2) AS expansion_mrr,
        ROUND(SUM(CASE WHEN mrr_movement_type = 'contraction' THEN ABS(net_mrr_delta) ELSE 0 END), 2) AS contraction_mrr,
        SUM(CASE WHEN is_payment_failed THEN 1 ELSE 0 END) AS failed_invoices
    FROM {{ ref('fct_subscriptions') }}
    GROUP BY billing_month
),
with_lags AS (
    SELECT
        *,
        LAG(active_customers) OVER (ORDER BY billing_month) AS prev_active_customers,
        LAG(total_mrr) OVER (ORDER BY billing_month) AS prev_total_mrr
    FROM monthly_base
)
SELECT
    billing_month,
    active_customers,
    total_mrr,
    collected_mrr,
    failed_mrr,
    new_mrr,
    expansion_mrr,
    contraction_mrr,
    failed_invoices,
    ROUND({{ safe_divide('total_mrr', 'active_customers') }}, 2) AS arpu,
    ROUND({{ safe_divide('failed_invoices', 'active_customers') }} * 100.0, 2) AS payment_failure_rate_pct,
    ROUND(
        CASE
            WHEN prev_total_mrr IS NULL OR prev_total_mrr = 0 THEN 100.0
            ELSE ((total_mrr - new_mrr) / prev_total_mrr) * 100.0
        END,
        2
    ) AS net_revenue_retention_pct
FROM with_lags
ORDER BY billing_month
