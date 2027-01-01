{{ config(materialized='table') }}
select distinct
    sha2(concat_ws('||', coalesce(payer_name, ''), coalesce(plan_name, '')), 256) as payer_key,
    payer_name,
    plan_name
from {{ ref('stg_prices') }}
