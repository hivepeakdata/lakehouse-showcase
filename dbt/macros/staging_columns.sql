{#- Lineage columns every staging model carries through from bronze (ADR 0014). -#}
{% macro lineage_columns() -%}
    _op,
    _extracted_at,
    _batch_id,
    _landing_date,
    _source_file,
    _ingested_at,
    _run_id
{%- endmacro %}

{#- A select list of `columns` from `relation`, with every timestamp converted to UTC
    timestamp(6). Silver tables need it: Athena creates Iceberg `timestamp` (no zone) columns only,
    and refuses timestamp(3). Staging can't do it: an Athena view's columns are stored as Hive
    types, which have no timestamp(6), and a plain timestamp would cut microseconds. Bronze's
    timestamps (timestamp(6) with time zone) pass through the views unchanged instead. -#}
{% macro utc_select(relation, columns) -%}
    {%- set types = {} -%}
    {%- if execute -%}
        {%- for col in adapter.get_columns_in_relation(built_relation(relation)) -%}
            {%- do types.update({col.name | lower: col.data_type | lower}) -%}
        {%- endfor -%}
    {%- endif -%}
    {%- for c in columns -%}
        {%- if types.get(c, '').startswith('timestamp') -%}
            cast({{ c }} at time zone 'UTC' as timestamp(6)) as {{ c }}
        {%- else -%}
            {{ c }}
        {%- endif -%}
        {{- ', ' if not loop.last }}
    {%- endfor -%}
{%- endmacro %}
