{#- Databases are fixed names owned by Terraform (D7): lhs_staging, lhs_silver, lhs_gold in prod,
    the same with _dev for the dev and reconcile_dev targets. dbt's default would prefix the
    target schema instead. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set base = custom_schema_name if custom_schema_name is not none else target.schema -%}
    {%- if target.name in ('prod', 'reconcile') -%}
        {{ base | trim }}
    {%- else -%}
        {{ base | trim }}_dev
    {%- endif -%}
{%- endmacro %}
