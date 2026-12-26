SELECT
    customer_id,
    COUNT(*) AS total_tickets,
    SUM(CASE WHEN is_high_priority THEN 1 ELSE 0 END) AS high_priority_tickets,
    SUM(CASE WHEN is_escalated THEN 1 ELSE 0 END) AS escalated_tickets,
    SUM(CASE WHEN category = 'billing' THEN 1 ELSE 0 END) AS billing_tickets,
    SUM(CASE WHEN category = 'outage' THEN 1 ELSE 0 END) AS outage_tickets,
    ROUND(AVG(resolution_hours), 2) AS avg_resolution_hours,
    ROUND(MAX(resolution_hours), 2) AS max_resolution_hours,
    ROUND(AVG(csat_score), 2) AS avg_csat_score,
    MAX(created_date) AS last_ticket_date
FROM {{ ref('stg_support_tickets') }}
GROUP BY customer_id
