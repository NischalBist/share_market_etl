{{ config(materialized='table') }}

WITH source_data AS (

    SELECT *
    FROM {{ ref('stg_share_summary') }}

),

final AS (

    SELECT

        trade_date,

        total_amount,

        total_shares,

        total_transactions,

        LAG(total_amount) OVER (
            ORDER BY trade_date
        ) AS previous_day_amount,

        LAG(total_transactions) OVER (
            ORDER BY trade_date
        ) AS previous_day_transactions,

        total_amount -
        LAG(total_amount) OVER (
            ORDER BY trade_date
        ) AS amount_change,

        total_transactions -
        LAG(total_transactions) OVER (
            ORDER BY trade_date
        ) AS transaction_change,

        ROUND(
            AVG(total_amount) OVER (
                ORDER BY trade_date
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            ),
            2
        ) AS avg_amount_7d,

        ROUND(
            AVG(total_transactions) OVER (
                ORDER BY trade_date
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            ),
            0
        ) AS avg_transactions_7d,

        ROUND(
            AVG(total_shares) OVER (
                ORDER BY trade_date
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            ),
            0
        ) AS avg_shares_7d

    FROM source_data

)

SELECT *
FROM final