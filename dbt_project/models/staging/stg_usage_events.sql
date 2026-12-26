SELECT
    event_id,
    customer_id,
    event_ts,
    event_date,
    event_type,
    duration_sec,
    feature_area,
    client_platform
FROM {{ source('silver', 'usage_events') }}
