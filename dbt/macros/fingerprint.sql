{#- A row's hash over the given columns: xxhash64 of the values as text, nulls marked, separated
    so that moving a value to the next column changes the hash. -#}
{% macro row_hash(columns) -%}
    xxhash64(to_utf8(concat_ws(chr(31)
        {%- for c in columns %}, coalesce(cast({{ c }} as varchar), chr(0)){% endfor -%}
    )))
{%- endmacro %}

{#- Row count and an order-independent checksum of every column of a table, for "this run
    changed nothing" checks (as bronze's check.fingerprint): the row hashes summed as
    decimal(38,0), so the sum can't overflow.
    dbt run-operation fingerprint --args '{table: lhs_silver_dev.transactions_versions}' -#}
{% macro fingerprint(table, exclude=[]) %}
    {%- set schema, identifier = table.split('.') -%}
    {%- set relation = adapter.get_relation(database=target.database, schema=schema,
                                            identifier=identifier) -%}
    {%- if relation is none -%}
        {{ exceptions.raise_compiler_error('no such table: ' ~ table) }}
    {%- endif -%}
    {%- set columns = [] -%}
    {%- for col in adapter.get_columns_in_relation(relation) -%}
        {%- if col.name not in exclude -%}{%- do columns.append(col.quoted) -%}{%- endif -%}
    {%- endfor -%}
    {%- set sql -%}
        select count(*),
               cast(coalesce(sum(cast(from_big_endian_64({{ row_hash(columns) }}) as decimal(38, 0))), 0) as varchar)
        from {{ relation }}
    {%- endset -%}
    {%- set row = run_query(sql).rows[0] -%}
    {{ print(table ~ ' rows=' ~ row[0] ~ ' checksum=' ~ row[1] ~ ' columns=' ~ columns | length) }}
{% endmacro %}
