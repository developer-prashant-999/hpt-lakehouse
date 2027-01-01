{{ config(materialized='table') }}

with keyed as (
    select
        *,
        sha2(concat_ws('||',
            item_key,
            coalesce(payer_name, ''),
            coalesce(plan_name, ''),
            coalesce(methodology, ''),
            coalesce(cast(negotiated_dollar as string), ''),
            coalesce(cast(negotiated_percentage as string), ''),
            coalesce(negotiated_algorithm, '')
        ), 256) as price_key
    from {{ source('silver', 'standard_charge') }}
)

select *
from keyed
qualify row_number() over (partition by price_key order by _ingested_at desc) = 1
