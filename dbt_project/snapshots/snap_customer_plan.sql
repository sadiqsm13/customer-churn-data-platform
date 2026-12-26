{% snapshot snap_customer_plan %}

{{
    config(
      target_schema='snapshots',
      unique_key='customer_id',
      strategy='check',
      check_cols=['plan_id', 'status', 'monthly_charge', 'segment']
    )
}}

SELECT
    customer_id,
    segment,
    region,
    plan_id,
    status,
    monthly_charge
FROM {{ ref('dim_customer') }}
WHERE is_current = true

{% endsnapshot %}
