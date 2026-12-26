SELECT
    customer_sk,
    customer_id,
    customer_name,
    COALESCE(email, 'unknown@missing.local') AS email,
    email IS NULL AS is_email_missing,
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
FROM {{ source('silver', 'customers_scd2') }}
