{{ config(materialized='table') }}

SELECT

    f.trade_date,

    d.sector_name,

    COUNT(DISTINCT f.stock_symbol) AS companies,

    SUM(f.amount) AS total_amount,

    SUM(f.volume) AS total_volume,

    SUM(f.no_of_transactions) AS total_transactions,

    ROUND(AVG(f.closing_price),2) AS average_closing_price,

    ROUND(AVG(f.percentage_change),2) AS average_percentage_change,

    MAX(f.closing_price) AS highest_closing_price,

    MIN(f.closing_price) AS lowest_closing_price

FROM {{ ref('fct_share_prices') }} f

JOIN {{ ref('dim_companies') }} d

ON f.stock_symbol = d.stock_symbol

GROUP BY

    f.trade_date,

    d.sector_name