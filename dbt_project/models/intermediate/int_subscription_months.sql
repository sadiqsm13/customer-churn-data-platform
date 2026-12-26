WITH base AS (
    SELECT
        s.subscription_id,
        s.customer_id,
        s.plan_id,
        s.billing_month,
        s.mrr_amount,
        s.payment_status,
        s.is_payment_failed,
        s.is_payment_paid,
        s.auto_renew,
        LAG(s.mrr_amount) OVER (PARTITION BY s.customer_id ORDER BY s.billing_month ASC) AS prev_mrr_amount,
        LEAD(s.billing_month) OVER (PARTITION BY s.customer_id ORDER BY s.billing_month ASC) AS next_billing_month
    FROM {{ ref('stg_subscriptions') }} s
)
SELECT
    *,
    CASE
        WHEN prev_mrr_amount IS NULL THEN 'new'
        WHEN mrr_amount > prev_mrr_amount THEN 'expansion'
        WHEN mrr_amount < prev_mrr_amount THEN 'contraction'
        ELSE 'retained'
    END AS mrr_movement_type,
    COALESCE(mrr_amount - prev_mrr_amount, mrr_amount) AS net_mrr_delta
FROM base
