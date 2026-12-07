{#- The built table's columns and full types equal the model's declared contract (ADR 0037).

    dbt-athena enforces contracts before it creates a table, but compares only broad types
    (its data_type_code_to_name keeps what precedes the first "("), so decimal(18,2) and
    decimal(38,2), or timestamp(3) and timestamp(6), pass the enforced contract alike. A reader
    such as Snowflake maps decimal(18,2) to NUMBER(18,2), so precision is part of what gold
    publishes. This test closes the gap after the build: one row per column whose type in
    information_schema differs from its declared data_type, or that is missing on either side.
    The declaration is read from the model's own node, so nothing is copied. -#}
{% test contract_types_exact(model) %}
{#- graph is empty while dbt parses; the test only needs it when it runs. -#}
{%- set columns = {} -%}
{%- if execute -%}
    {%- set node = graph.nodes.values()
        | selectattr('resource_type', 'equalto', 'model')
        | selectattr('alias', 'equalto', model.identifier)
        | first -%}
    {%- set columns = node.columns -%}
    {%- if not columns -%}
        {{ exceptions.raise_compiler_error("contract_types_exact: " ~ model ~ " declares no columns") }}
    {%- endif -%}
{%- endif -%}
with declared (column_name, data_type) as (
    values
    {%- for name, col in columns.items() %}
    ('{{ name | lower }}', '{{ col.data_type | lower | replace(" ", "") }}'){{ "," if not loop.last }}
    {%- endfor %}
),

actual as (
    select column_name, replace(lower(data_type), ' ', '') as data_type
    from information_schema.columns
    where table_schema = '{{ model.schema }}' and table_name = '{{ model.identifier }}'
)

select
    coalesce(d.column_name, a.column_name) as column_name,
    d.data_type as declared_type,
    a.data_type as actual_type
from declared as d
full outer join actual as a on d.column_name = a.column_name
where d.data_type is distinct from a.data_type
{% endtest %}
