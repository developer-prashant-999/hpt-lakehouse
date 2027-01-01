{{ config(materialized='table') }}
select hospital_slug, hospital_name, state
from {{ ref('hospitals') }}
