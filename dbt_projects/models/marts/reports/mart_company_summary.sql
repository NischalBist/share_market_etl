{{ config(materialized='table') }}

WITH latest_price AS (

    SELECT
        stock_symbol,
        closing_price AS latest_closing_price,
        trade_date,
        ROW_NUMBER() OVER (
            PARTITION BY stock_symbol
            ORDER BY trade_date DESC
        ) AS rn

    FROM {{ ref('fct_share_prices') }}

),

company_stats AS (

    SELECT

        stock_symbol,

        MAX(closing_price) AS highest_price,

        MIN(closing_price) AS lowest_price,

        ROUND(AVG(closing_price),2) AS average_price,

        ROUND(AVG(volume),0) AS average_volume,

        SUM(amount) AS total_traded_amount,

        SUM(no_of_transactions) AS total_transactions,

        COUNT(*) AS trading_days,

        ROUND(AVG(percentage_change),2) AS avg_daily_change

    FROM {{ ref('fct_share_prices') }}

    GROUP BY stock_symbol

)

SELECT

    d.company_name,

    d.stock_symbol,

    d.sector_name,

    lp.trade_date AS latest_trade_date,

    lp.latest_closing_price,

    cs.highest_price,

    cs.lowest_price,

    cs.average_price,

    cs.average_volume,

    cs.total_traded_amount,

    cs.total_transactions,

    cs.trading_days,

    cs.avg_daily_change

FROM company_stats cs

JOIN {{ ref('dim_companies') }} d
ON cs.stock_symbol = d.stock_symbol

JOIN latest_price lp
ON cs.stock_symbol = lp.stock_symbol

WHERE lp.rn = 1