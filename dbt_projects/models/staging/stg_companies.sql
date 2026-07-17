{{
    config(
        materialized='view'
    )
}}

WITH source_data AS (
    SELECT * 
    FROM {{ source('dwh', 'companies') }}
),

cast_and_renamed AS (

    SELECT 
        company_id,
        company_name,
        UPPER(stock_symbol) AS stock_symbol,
        sector_id,
        sector_name,
        _loaded_at
    FROM source_data
    WHERE stock_symbol IS NOT NULL

),

deduplicated AS (

    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY stock_symbol
            ORDER BY company_id
        ) AS rn
    FROM cast_and_renamed

)

SELECT
    company_id,
    company_name,
    stock_symbol,
    sector_id,
    sector_name,
    _loaded_at
FROM deduplicated
WHERE rn = 1