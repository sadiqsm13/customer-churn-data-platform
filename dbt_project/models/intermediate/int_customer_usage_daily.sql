SELECT
    customer_id,
    event_date,
    COUNT(*) AS total_events,
    COUNT(DISTINCT event_type) AS distinct_event_types,
    COUNT(DISTINCT feature_area) AS distinct_features_used,
    SUM(duration_sec) AS total_duration_sec,
    ROUND(AVG(duration_sec), 2) AS avg_duration_sec,
    SUM(CASE WHEN event_type = 'report_export' THEN 1 ELSE 0 END) AS report_exports,
    SUM(CASE WHEN event_type = 'billing_view' THEN 1 ELSE 0 END) AS billing_views,
    SUM(CASE WHEN event_type = 'api_call' THEN 1 ELSE 0 END) AS api_calls
FROM {{ ref('stg_usage_events') }}
GROUP BY customer_id, event_date
