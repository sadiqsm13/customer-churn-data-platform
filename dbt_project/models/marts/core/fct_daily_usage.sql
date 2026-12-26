SELECT
    u.customer_id,
    c.customer_sk,
    u.event_date,
    u.total_events,
    u.distinct_event_types,
    u.distinct_features_used,
    u.total_duration_sec,
    u.avg_duration_sec,
    u.report_exports,
    u.billing_views,
    u.api_calls
FROM {{ ref('int_customer_usage_daily') }} u
LEFT JOIN {{ ref('dim_customer') }} c
    ON u.customer_id = c.customer_id
    AND c.is_current = true
