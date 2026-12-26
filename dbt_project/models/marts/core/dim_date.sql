WITH bounds AS (
    SELECT
        COALESCE(MIN(event_date), DATE '2026-01-01') AS min_date,
        COALESCE(MAX(event_date), DATE '2026-12-31') AS max_date
    FROM {{ ref('stg_usage_events') }}
),
spine AS (
    SELECT CAST(d AS DATE) AS date_day
    FROM bounds, generate_series(min_date, max_date, INTERVAL 1 DAY) AS t(d)
)
SELECT
    date_day,
    CAST(strftime(date_day, '%Y%m%d') AS INTEGER) AS date_key,
    EXTRACT(YEAR FROM date_day) AS year_num,
    EXTRACT(MONTH FROM date_day) AS month_num,
    DATE_TRUNC('month', date_day) AS month_start_date,
    EXTRACT(QUARTER FROM date_day) AS quarter_num,
    strftime(date_day, '%A') AS day_name,
    EXTRACT(ISODOW FROM date_day) IN (6, 7) AS is_weekend
FROM spine
