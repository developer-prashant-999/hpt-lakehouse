{{ config(materialized='table') }}
{# its dimension table for items #}
select distinct
    item_key,
    description,
    get(filter(codes, c -> c.code_type in ('CPT', 'HCPCS')), 0).code as billing_code,
    codes,
    setting,
    modifiers,
    drug_size,
    drug_unit
from {{ ref('stg_prices') }}
