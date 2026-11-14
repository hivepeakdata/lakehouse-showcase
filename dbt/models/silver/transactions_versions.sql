{#- One row per transaction version, key (id, updated_at), with validity columns (D2, D3, D4).

    Each run reads the landing days from landing_bounds(), deduplicates them on the version key,
    then recomputes every version of each touched id (old and new together): validity from
    lead(updated_at), merchant_id filled from any version of the same transaction, merchant_name
    from merchants. The merge inserts new versions and updates an existing one only when one of
    those derived columns changed, so rerunning a day writes nothing and a late copy never
    replaces the first arrival's lineage. -#}
{%- set data_columns = [
    'id', 'account_id', 'card_id', 'budget_id', 'user_id', 'merchant_id',
    'merchant_descriptor_raw', 'mcc', 'original_transaction_id', 'type', 'amount', 'currency',
    'original_amount', 'original_currency', 'authorized_at', 'cleared_at', 'transaction_date',
    'status', 'updated_at',
] -%}
{%- set lineage = [
    '_op', '_extracted_at', '_batch_id', '_landing_date', '_source_file', '_ingested_at', '_run_id',
] -%}
{%- set base_columns = (data_columns + lineage) | join(', ') -%}
{%- set derived = ['merchant_name', 'valid_to', 'is_current'] -%}

{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['id', 'updated_at'],
    partitioned_by=['month(updated_at)'],
    merge_update_columns=['merchant_id'] + derived,
    update_condition=(
        '(target.merchant_id is distinct from src.merchant_id'
        ' or target.merchant_name is distinct from src.merchant_name'
        ' or target.valid_to is distinct from src.valid_to'
        ' or target.is_current <> src.is_current)'
    ),
    on_schema_change='fail',
) }}

with arrived as (
    select {{ utc_select(ref('stg_transactions'), data_columns + lineage) }}
    from {{ ref('stg_transactions') }}
    where {{ landing_bounds() }}
),

-- Among copies of a version, the first arrival (D4). Copies are exact (a test checks it).
new_versions as (
    select {{ base_columns }}
    from (
        select
            *,
            row_number() over (
                partition by id, updated_at order by _landing_date, _source_file
            ) as copy_rank
        from arrived
    )
    where copy_rank = 1
),

{% if is_incremental() %}
touched_ids as (
    select id from new_versions
    union
    -- A version whose merchant had not landed yet gets its name once the merchant has.
    select id from {{ this }} where merchant_id is not null and merchant_name is null
),

existing as (
    select {{ base_columns }}
    from {{ this }}
    where id in (select id from touched_ids)
),

-- Old versions keep their row (and lineage); new copies of them are dropped.
versions as (
    select * from existing
    union all
    select n.*
    from new_versions as n
    where not exists (
        select 1 from existing as e where e.id = n.id and e.updated_at = n.updated_at
    )
),
{% else %}
versions as (
    select * from new_versions
),
{% endif %}

-- merchant_id never changes, so any version's value is the value (D4); status-like columns are
-- only ever their own version's.
filled as (
    select
        {% for c in data_columns + lineage -%}
        {%- if c == 'merchant_id' -%}
        coalesce(merchant_id, max(merchant_id) over (partition by id)) as merchant_id
        {%- else -%}
        {{ c }}
        {%- endif %},
        {% endfor -%}
        lead(updated_at) over (partition by id order by updated_at) as valid_to
    from versions
)

select
    {% for c in data_columns + lineage -%}
    f.{{ c }},
    {% endfor -%}
    m.name as merchant_name,
    f.updated_at as valid_from,
    f.valid_to,
    f.valid_to is null as is_current
from filled as f
left join {{ ref('merchants_versions') }} as m on m.id = f.merchant_id
