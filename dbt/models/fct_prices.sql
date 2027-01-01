{{ config(materialized='table') }}
select
    price_key,
    item_key,
    sha2(concat_ws('||', coalesce(payer_name, ''), coalesce(plan_name, '')), 256) as payer_key,
    hospital_slug,
    methodology,
    gross_charge,
    discounted_cash,
    negotiated_dollar,
    negotiated_percentage,
    negotiated_algorithm,
    min_charge,
    max_charge
from {{ ref('stg_prices') }}
