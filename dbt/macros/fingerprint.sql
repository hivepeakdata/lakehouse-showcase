{#- A row's hash over the given columns: xxhash64 of the values as text, nulls marked, separated
    so that moving a value to the next column changes the hash. -#}
{% macro row_hash(columns) -%}
    xxhash64(to_utf8(concat_ws(chr(31)
        {%- for c in columns %}, coalesce(cast({{ c }} as varchar), chr(0)){% endfor -%}
    )))
{%- endmacro %}

{#- Row count and an order-independent checksum of every column of a table, for "this run
    changed nothing" checks (as bronze's check.fingerprint). `exclude` drops columns, e.g. the
    lineage columns that differ after a rebuild from scratch (_ingested_at, _run_id).
    dbt run-operation fingerprint --args '{table: lhs_silver_dev.transactions_versions}' -#}
{% macro fingerprint(table, exclude=[]) %}
    {%- set schema, identifier = table.split('.') -%}
    {%- set relation = adapter.get_relation(database=target.database, schema=schema,
                                            identifier=identifier) -%}
    {%- if relation is none -%}
        {{ exceptions.raise_compiler_error('no such table: ' ~ table) }}
    {%- endif -%}
    {%- set result = table_checksum(relation, exclude) -%}
    {{ print(table ~ ' rows=' ~ result.rows ~ ' checksum=' ~ result.checksum
             ~ ' columns=' ~ result.columns) }}
{% endmacro %}

{#- fingerprint for every silver and gold table of the target (maintain's list), for comparing
    whole runs: a rerun, or a rebuild from scratch with
    --args '{exclude: [_ingested_at, _run_id]}' (bronze's lineage of the new load differs). -#}
{% macro fingerprint_all(exclude=[]) %}
    {%- for t in maintained_tables() -%}
        {%- do fingerprint(t.schema ~ '.' ~ t.identifier, exclude) -%}
    {%- endfor -%}
{% endmacro %}
