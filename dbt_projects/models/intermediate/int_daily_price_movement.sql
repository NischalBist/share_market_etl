{{ config(materialized='view') }}

WITH enriched AS (
    SELECT * FROM {{ ref('int_share_prices_enriched') }}
)

SELECT
    *,
    CASE 
        WHEN percentage_change > 0 THEN 'Gainer'
        WHEN percentage_change < 0 THEN 'Loser'
        WHEN percentage_change = 0 THEN 'Unchanged'
        ELSE 'Unknown'
    END AS movement_category
FROM enriched