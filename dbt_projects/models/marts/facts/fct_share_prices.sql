{{ config(materialized='table') }}

WITH source_data AS (

    SELECT *
    FROM {{ ref('stg_share_prices') }}

),

final AS (
    SELECT
        stock_symbol,
        trade_date,
        opening_price,
        closing_price,
        previous_closing,
        max_price,
        amount,
        volume,
        no_of_transactions,
        difference_rs,
        percentage_change,
        
        LAG(closing_price) OVER (PARTITION BY stock_symbol ORDER BY trade_date) AS previous_closing_price,

        closing_price - LAG(closing_price) OVER (PARTITION BY stock_symbol ORDER BY trade_date) AS daily_price_change,

        ROUND(AVG(closing_price) OVER (PARTITION BY stock_symbol ORDER BY trade_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)) AS moving_avg_7d,

        ROUND(AVG(volume) OVER (PARTITION BY stock_symbol ORDER BY trade_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)) AS avg_volume_7d,

        DENSE_RANK() OVER (PARTITION BY trade_date ORDER BY amount DESC) AS rank_by_amount,

        DENSE_RANK() OVER (PARTITION BY trade_date ORDER BY volume DESC) AS rank_by_volume
    FROM source_data
)

SELECT * 
FROM final