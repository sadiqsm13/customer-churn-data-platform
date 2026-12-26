SELECT
    s.subscription_id,
    c.customer_sk,
    s.customer_id,
    s.plan_id,
    s.billing_month,
    s.mrr_amount,
    s.prev_mrr_amount,
    s.net_mrr_delta,
    s.mrr_movement_type,
    s.payment_status,
    s.is_payment_failed,
    s.is_payment_paid,
    s.auto_renew,
    s.next_billing_month
FROM {{ ref('int_subscription_months') }} s
LEFT JOIN {{ ref('dim_customer') }} c
    ON s.customer_id = c.customer_id
    AND c.is_current = true
