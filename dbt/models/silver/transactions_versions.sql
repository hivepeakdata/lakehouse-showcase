{#- One row per version of transaction, key (id, updated_at), with validity columns (D2, D3, D4):
    the shared versions logic (macros/versions.sql), with merchant_id filled across versions,
    plus merchant_name from merchants via merchant_id (D4). -#}
{%- set derived = ['merchant_id', 'merchant_name', 'valid_to', 'is_current'] -%}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['id', 'updated_at'],
    partitioned_by=['month(updated_at)'],
    merge_update_columns=derived,
    update_condition=changed_condition(derived),
    on_schema_change='fail',
) }}

{{ version_ctes(
    ref('stg_transactions'),
    fill=['merchant_id'],
    extra_touched='select id from ' ~ this ~ ' where merchant_id is not null and merchant_name is null',
) }}
{#- extra_touched: a version whose merchant had not landed yet gets its name once it has. #}

select
    {% for c in relation_columns(ref('stg_transactions')) -%}
    f.{{ c }},
    {% endfor -%}
    m.name as merchant_name,
    f.updated_at as valid_from,
    f.valid_to,
    f.valid_to is null as is_current
from filled as f
left join {{ ref('merchants_versions') }} as m on m.id = f.merchant_id
