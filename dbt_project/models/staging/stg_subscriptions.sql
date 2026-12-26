SELECT
    subscription_id,
    customer_id,
    plan_id,
    billing_month,
    mrr_amount,
    currency,
    payment_status,
    auto_renew,
    (payment_status = 'failed') AS is_payment_failed,
    (payment_status = 'paid') AS is_payment_paid,
    updated_at
FROM {{ source('silver', 'subscriptions') }}
