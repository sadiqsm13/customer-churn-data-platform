SELECT
    plan_id,
    plan_name,
    monthly_charge,
    tier_rank,
    seat_limit
FROM {{ source('silver', 'plans') }}
