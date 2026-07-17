{{
    config(
        materialized='table',
    )
}}

select
    company_id,
    stock_symbol,
    company_name,
    sector_id,
    sector_name
from {{ ref('stg_companies') }}