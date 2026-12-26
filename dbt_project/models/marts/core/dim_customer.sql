SELECT
    customer_sk,
    customer_id,
    customer_name,
    email,
    is_email_missing,
    segment,
    region,
    acquisition_channel,
    plan_id,
    status,
    monthly_charge,
    signup_date,
    valid_from,
    valid_to,
    is_current,
    row_hash
FROM {{ ref('stg_customers_scd2') }}
