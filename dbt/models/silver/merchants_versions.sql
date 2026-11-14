{#- merchants never change: one version per id, so the version key is id (D3). New ids are
    inserted; a copy of an id already in silver changes nothing (update_condition false). -#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    update_condition='false',
    on_schema_change='fail',
) }}

{%- set columns = [
    'id', 'name', 'category', 'mcc', 'country', 'created_at',
    '_op', '_extracted_at', '_batch_id', '_landing_date', '_source_file', '_ingested_at', '_run_id',
] %}

with arrived as (
    select {{ utc_select(ref('stg_merchants'), columns) }}
    from {{ ref('stg_merchants') }}
    where {{ landing_bounds() }}
),

-- Among copies, the first arrival, so lineage points at it (D4).
ranked as (
    select
        *,
        row_number() over (partition by id order by _landing_date, _source_file) as copy_rank
    from arrived
)

select {{ columns | join(', ') }}
from ranked
where copy_rank = 1
