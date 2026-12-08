{#- Silver and gold maintenance (D6, ADR 0018): Athena maintains the tables it writes.

    dbt run-operation maintain                       # every silver and gold table of the target
    dbt run-operation maintain --args '{tables: [transactions_versions]}'

    Per table, in order:
      1. retention and compaction properties (ALTER TABLE ... SET TBLPROPERTIES, idempotent);
      2. row count and checksum over every column (fingerprint's row hash);
      3. versions tables only (incremental models, where every merge adds small data files and
         delete files): OPTIMIZE ... REWRITE DATA USING BIN_PACK, data and delete files counted
         before and after (from the current snapshot's summary);
      4. VACUUM: snapshot expiry and orphan removal in one statement;
      5. row count and checksum again. A full scan reads every live data file, so it also fails
         if VACUUM removed a file the current snapshot still needs (bronze's "no referenced file
         deleted", in SQL).
    Any difference between 2 and 5 fails the run (CLAUDE.md: maintenance never changes data).
    Tables rebuilt every run (current tables, gold) get VACUUM only: they are written whole. -#}

{#- 7 days of snapshots, as bronze (D6). Athena's VACUUM also removes orphan files older than
    this age, so a merge in flight can't lose its uncommitted files. A delete-file threshold of
    1: Athena's default (2) skips a data file with a single delete file, which is what one daily
    merge leaves, so the versions tables' merge-on-read deletes would otherwise never be folded
    in at this size. -#}
{% macro maintenance_properties(incremental) -%}
    {%- set props = {
        'vacuum_min_snapshots_to_keep': '1',
        'vacuum_max_snapshot_age_seconds': '604800',
    } -%}
    {%- if incremental -%}
        {%- do props.update({'optimize_rewrite_delete_file_threshold': '1'}) -%}
    {%- endif -%}
    {{ return(props) }}
{%- endmacro %}

{#- The silver and gold tables of the target (gold_pii included, ADR 0038): models materialized
    as tables or incrementally (staging views have no files), each with whether it is a versions
    (incremental) table. -#}
{% macro maintained_tables(only=none) -%}
    {%- set found = [] -%}
    {%- for node in graph.nodes.values() | sort(attribute='name') -%}
        {%- set layer = node.fqn[1] if node.fqn | length > 2 else none -%}
        {%- if node.resource_type == 'model'
              and layer in ('silver', 'gold', 'gold_pii')
              and node.config.materialized in ('table', 'incremental')
              and (only is none or node.name in only) -%}
            {%- do found.append({
                'name': node.name,
                'schema': node.schema,
                'identifier': node.alias,
                'incremental': node.config.materialized == 'incremental',
            }) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if only is not none -%}
        {%- set names = found | map(attribute='name') | list -%}
        {%- for t in only if t not in names -%}
            {{ exceptions.raise_compiler_error('not a silver or gold table model: ' ~ t) }}
        {%- endfor -%}
    {%- endif -%}
    {{ return(found) }}
{%- endmacro %}

{#- (row count, checksum) over every column of `relation` but `exclude`, as text so nothing is
    rounded: the row hashes summed as decimal(38,0), which can't overflow. -#}
{% macro table_checksum(relation, exclude=[]) -%}
    {%- set columns = [] -%}
    {%- for col in adapter.get_columns_in_relation(relation) -%}
        {%- if col.name not in exclude -%}{%- do columns.append(col.quoted) -%}{%- endif -%}
    {%- endfor -%}
    {%- set sql -%}
        select cast(count(*) as varchar),
               cast(coalesce(sum(cast(from_big_endian_64({{ row_hash(columns) }}) as decimal(38, 0))), 0) as varchar)
        from {{ relation }}
    {%- endset -%}
    {%- set row = run_query(sql).rows[0] -%}
    {{ return({'rows': row[0], 'checksum': row[1], 'columns': columns | length}) }}
{%- endmacro %}

{#- Live data and delete files of an Iceberg table, from its current snapshot's summary
    (total-data-files, total-delete-files). Not from $files: in Athena it lists data files only,
    so merge-on-read delete files never show there (found in slice 6). -#}
{% macro file_counts(relation) -%}
    {%- set sql -%}
        select coalesce(summary['total-data-files'], '0'), coalesce(summary['total-delete-files'], '0')
        from {{ relation.schema }}."{{ relation.identifier }}$snapshots"
        order by committed_at desc
        limit 1
    {%- endset -%}
    {%- set rows = run_query(sql).rows -%}
    {%- if rows | length == 0 -%}{{ return({'data': 0, 'delete': 0}) }}{%- endif -%}
    {{ return({'data': rows[0][0] | int, 'delete': rows[0][1] | int}) }}
{%- endmacro %}

{% macro maintain(tables=none) %}
    {%- if not execute -%}{{ return('') }}{%- endif -%}
    {%- set failures = [] -%}
    {%- set targets = maintained_tables(tables) -%}
    {%- if targets | length == 0 -%}
        {{ exceptions.raise_compiler_error('maintain: no silver or gold tables in the project') }}
    {%- endif -%}
    {%- for t in targets -%}
        {%- set relation = adapter.get_relation(database=target.database, schema=t.schema,
                                                identifier=t.identifier) -%}
        {%- if relation is none -%}
            {%- do failures.append(t.schema ~ '.' ~ t.identifier ~ ': table not built') -%}
        {%- else -%}
        {%- set name = t.schema ~ '.' ~ t.identifier -%}

        {%- set props = maintenance_properties(t.incremental) -%}
        {%- set assignments = [] -%}
        {%- for k, v in props.items() -%}
            {%- do assignments.append("'" ~ k ~ "'='" ~ v ~ "'") -%}
        {%- endfor -%}
        {%- do run_query('alter table ' ~ name ~ ' set tblproperties (' ~ assignments | join(', ') ~ ')') -%}

        {%- set before = table_checksum(relation) -%}
        {%- set files = '' -%}
        {%- if t.incremental -%}
            {%- set f0 = file_counts(relation) -%}
            {%- do run_query('optimize ' ~ name ~ ' rewrite data using bin_pack') -%}
            {%- set f1 = file_counts(relation) -%}
            {%- set files = ' data_files=' ~ f0.data ~ '->' ~ f1.data
                ~ ' delete_files=' ~ f0.delete ~ '->' ~ f1.delete -%}
        {%- endif -%}
        {%- do run_query('vacuum ' ~ name) -%}
        {%- set after = table_checksum(relation) -%}

        {%- set ok = before.rows == after.rows and before.checksum == after.checksum -%}
        {{ print('maintain ' ~ name ~ ' rows=' ~ after.rows ~ ' checksum=' ~ after.checksum
                 ~ files ~ (' OK' if ok else ' CHANGED (before rows=' ~ before.rows
                 ~ ' checksum=' ~ before.checksum ~ ')')) }}
        {%- if not ok -%}
            {%- do failures.append(name ~ ': data changed by maintenance') -%}
        {%- endif -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if failures -%}
        {{ exceptions.raise_compiler_error('maintain failed: ' ~ failures | join('; ')) }}
    {%- endif -%}
{% endmacro %}
