{#- Gold's column descriptions in the Iceberg schema itself (phase 4 slice 1, ADR 0042).

    persist_docs writes descriptions to Glue's column list only. Athena and the Iceberg REST
    catalog (DuckDB, MotherDuck) read an Iceberg table's columns from its metadata file, so they
    saw none. This post-hook sets each column's comment there with Athena's
    `ALTER TABLE ... CHANGE COLUMN c c <type> COMMENT '...'`: a metadata commit per column, no
    data read or written, same name and type. Athena then rewrites Glue's column list from the
    Iceberg schema, dropping Glue-only parameters, which is why persist_docs must still run:
    dbt-athena runs it after the post-hooks, so the table description and each column's `pii`
    parameter return.

    Runs as a post-hook on gold (dbt_project.yml); returns no SQL of its own, so the hook itself
    is skipped once the statements have run. -#}
{% macro iceberg_column_comments() -%}
    {%- if execute and model.columns -%}
        {%- for name, col in model.columns.items() if col.description -%}
            {%- set ddl -%}
alter table {{ this.render_hive() }} change column `{{ name }}` `{{ name }}` {{ iceberg_ddl_type(col.data_type) }} comment '{{ hive_ddl_string(col.description) }}'
            {%- endset -%}
            {%- do run_query(ddl) -%}
        {%- endfor -%}
    {%- endif -%}
{%- endmacro %}

{#- Gold's declared Athena (Trino) type in Athena's Hive DDL spelling. CHANGE COLUMN with the
    current type changes nothing but the comment; an unknown type fails the build rather than
    risk a type change. -#}
{% macro iceberg_ddl_type(data_type) -%}
    {%- set t = data_type | lower | trim -%}
    {%- if t == 'varchar' -%} string
    {%- elif t.startswith('timestamp') -%} timestamp
    {%- elif t in ('date', 'boolean', 'bigint', 'integer', 'double') or t.startswith('decimal(') -%} {{ t | replace('integer', 'int') }}
    {%- else -%} {{ exceptions.raise_compiler_error("iceberg_ddl_type: no Hive DDL type for " ~ data_type) }}
    {%- endif -%}
{%- endmacro %}

{#- A string literal's body for Athena's Hive DDL: one line, backslash and quote escaped with a
    backslash (a doubled quote sends the statement to the Trino parser, which rejects CHANGE
    COLUMN). A `;` fails the build: Athena refuses a query whose text has a bare `;` before more
    text, even inside a literal; `\;` keeps its backslash; and `\u003B` decoded when sent with
    boto3 but stayed literal when dbt-athena sent the same text (dev, 2026-12-08). Gold's
    descriptions use none (tests/test_gold_docs.py). -#}
{% macro hive_ddl_string(text) -%}
    {%- if ';' in text -%}
        {{ exceptions.raise_compiler_error("hive_ddl_string: a column description can't contain ';': " ~ text) }}
    {%- endif -%}
    {{- (text.split() | join(' ')) | replace('\\', '\\\\') | replace("'", "\\'") -}}
{%- endmacro %}
