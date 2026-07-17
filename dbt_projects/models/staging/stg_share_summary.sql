{{
    config(
        materialized='view'
    )
}}

WITH source_data AS (
    SELECT * 
    FROM {{ source('dwh', 'share_summary') }}
),

cast_and_renamed AS (
    SELECT 
        trade_date,
        total_amount,
        total_shares,
        total_txns AS total_transactions,
        _loaded_at
    FROM source_data
)

SELECT *
FROM cast_and_renamed