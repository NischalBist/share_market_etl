{{ config(materialized='view') }}

WITH share_prices AS (
    SELECT * FROM {{ ref('stg_share_prices') }}
),

companies AS (
    SELECT * FROM {{ ref('stg_companies') }}
),

enriched AS (
    SELECT
        sp.stock_symbol,
        c.company_name,
        c.sector_name,
        sp.opening_price,
        sp.closing_price,
        sp.previous_closing,
        sp.percentage_change,
        sp.volume,
        sp.no_of_transactions,
        sp.trade_date,
        sp._loaded_at
    FROM share_prices sp
    LEFT JOIN companies c
        ON sp.stock_symbol = c.stock_symbol
)

SELECT * FROM enriched