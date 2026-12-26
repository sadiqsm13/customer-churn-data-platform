-- Fails if any subscription row reports negative MRR.
SELECT subscription_id, mrr_amount
FROM {{ ref('fct_subscriptions') }}
WHERE mrr_amount < 0
