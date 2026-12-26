-- Fails if any SCD Type 2 window is inverted or a customer has != 1 current row.
WITH inverted AS (
    SELECT customer_id, 'inverted_window' AS issue
    FROM {{ ref('dim_customer') }}
    WHERE valid_to < valid_from
),
current_cnt AS (
    SELECT customer_id, 'invalid_current_count' AS issue
    FROM {{ ref('dim_customer') }}
    GROUP BY customer_id
    HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) != 1
)
SELECT * FROM inverted
UNION ALL
SELECT * FROM current_cnt
