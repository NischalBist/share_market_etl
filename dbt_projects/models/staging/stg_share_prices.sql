{{
    config(
        materialized='view'
    )
}}

WITH source_data AS (
    SELECT * 
    FROM {{ source('dwh', 'share_prices') }}
),

cast_and_renamed AS (
    SELECT 
        UPPER(stock_symbol) AS stock_symbol,
        company_name,
        amount,
        max_price,
        no_of_transactions,
        difference_rs,
        ltv,
        opening_price,
        percentage_change,
        previous_closing,
        closing_price,
        volume,
        as_of_date,
        as_of_date_string,
        data_type,
        trade_date,
        _loaded_at
    FROM source_data
)

SELECT *
FROM cast_and_renamed