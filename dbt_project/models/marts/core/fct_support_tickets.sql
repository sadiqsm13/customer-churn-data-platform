SELECT
    t.ticket_id,
    c.customer_sk,
    t.customer_id,
    t.created_date,
    t.category,
    t.priority,
    t.status,
    t.resolution_hours,
    t.csat_score,
    t.is_high_priority,
    t.is_escalated
FROM {{ ref('stg_support_tickets') }} t
LEFT JOIN {{ ref('dim_customer') }} c
    ON t.customer_id = c.customer_id
    AND c.is_current = true
