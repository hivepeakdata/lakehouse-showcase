{#- dbt's `unit` materialization (dbt-core 1.11.9, global_project/.../tests/unit.sql), copied
    with one change, marked `lhs:` below. Re-copy when dbt-core is upgraded. -#}
{%- materialization unit, adapter='athena' -%}

  {% set relations = [] %}
  {% set sql_header = config.get('sql_header') if flags.REQUIRE_SQL_HEADER_IN_TEST_CONFIGS else none %}

  {% set expected_rows = config.get('expected_rows') %}
  {% set expected_sql = config.get('expected_sql') %}
  {% set tested_expected_column_names = expected_rows[0].keys() if (expected_rows | length ) > 0 else get_columns_in_query(sql) %}

  {#- lhs: the empty table that tells dbt the output's column types is Iceberg, not dbt-athena's
      default Hive temp table: Hive has no timestamp(6), which every silver model outputs
      (ADR 0019). It is created in the silver database, where lhs-dbt may write, whatever the
      tested model's database (staging has no S3 prefix, D7), under a name unique to the unit
      test, so tests of one model can run in parallel. DROP TABLE removes an Iceberg table's
      files in Athena. -#}
  {%- set temp_relation = api.Relation.create(
        database=target.database, schema=generate_schema_name('lhs_silver', none),
        identifier='dbt_unit_' ~ local_md5(model.unique_id)[:16], type='table') -%}
  {%- set location = target.s3_data_dir.rstrip('/') ~ '/' ~ temp_relation.schema ~ '/'
        ~ temp_relation.identifier ~ '/' ~ local_md5(invocation_id) -%}
  {% do run_query('drop table if exists `' ~ temp_relation.schema ~ '`.`' ~ temp_relation.identifier ~ '`') %}
  {% call statement('unit_test_column_types') -%}
    create table {{ temp_relation.schema }}.{{ temp_relation.identifier }}
    with (table_type = 'ICEBERG', is_external = false, location = '{{ location }}')
    as {{ get_empty_subquery_sql(sql) }}
  {%- endcall %}
  {%- set columns_in_relation = adapter.get_columns_in_relation(temp_relation) -%}
  {%- set column_name_to_data_types = {} -%}
  {%- set column_name_to_quoted = {} -%}
  {%- for column in columns_in_relation -%}
  {%-   do column_name_to_data_types.update({column.name|lower: column.data_type}) -%}
  {%-   do column_name_to_quoted.update({column.name|lower: column.quoted}) -%}
  {%- endfor -%}

  {%- set expected_column_names_quoted = [] -%}
  {%- for column_name in tested_expected_column_names -%}
  {%-   do expected_column_names_quoted.append(column_name_to_quoted[column_name|lower]) -%}
  {%- endfor -%}

  {% if not expected_sql %}
  {%   set expected_sql = get_expected_sql(expected_rows, column_name_to_data_types, column_name_to_quoted) %}
  {% endif %}
  {% set unit_test_sql = get_unit_test_sql(sql, expected_sql, expected_column_names_quoted) %}

  {% call statement('main', fetch_result=True) -%}

    {% if sql_header %}{{ sql_header }}{% endif %}
    {{ unit_test_sql }}

  {%- endcall %}

  {% do run_query('drop table if exists `' ~ temp_relation.schema ~ '`.`' ~ temp_relation.identifier ~ '`') %}

  {{ return({'relations': relations}) }}

{%- endmaterialization -%}
