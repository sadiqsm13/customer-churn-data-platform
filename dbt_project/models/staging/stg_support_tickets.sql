SELECT
    ticket_id,
    customer_id,
    created_date,
    category,
    priority,
    status,
    resolution_hours,
    csat_score,
    (priority IN ('high', 'critical')) AS is_high_priority,
    (status = 'escalated') AS is_escalated,
    updated_at
FROM {{ source('silver', 'support_tickets') }}
