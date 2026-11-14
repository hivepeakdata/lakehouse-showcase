{#- Silver versions tables (D2, D3, D4). One implementation for every table, so the rules are
    written, and unit-tested, once.

    Columns come from the staging view, in its order (data columns, then lineage), so no model
    keeps a hand-copied list: staging selects the spec's columns (pytest checks that). -#}

{#- Validity columns added to a changing table's versions; the current tables drop the last two. -#}
{% macro validity_columns() -%}
    {{ return(['valid_from', 'valid_to', 'is_current']) }}
{%- endmacro %}

{#- The built relation behind `relation`. In a dbt unit test, ref() renders as a fixture CTE
    (a CTE name), which the catalog can't describe, and `graph` is empty there; the
    model it stands for is found by the project's layout instead (stg_* in lhs_staging, the rest
    in lhs_silver, dbt_project.yml), so its built relation supplies the columns and types. -#}
{% macro is_fixture(relation) -%}
    {#- In a unit test, `this` is the fixture's CTE name as a string; ref() a relation named
        after the CTE. -#}
    {%- if relation is string -%}{{ return(true) }}{%- endif -%}
    {{ return(relation.schema is none or relation.identifier.startswith('__dbt__cte__')) }}
{%- endmacro %}

{% macro built_relation(relation) -%}
    {%- if not is_fixture(relation) -%}{{ return(relation) }}{%- endif -%}
    {%- set name = relation.identifier | replace('__dbt__cte__', '') -%}
    {%- set base = 'lhs_staging' if name.startswith('stg_') else 'lhs_silver' -%}
    {%- set found = adapter.get_relation(database=target.database,
                                         schema=generate_schema_name(base, none), identifier=name) -%}
    {%- if found is none -%}
        {{ exceptions.raise_compiler_error('unit test input ' ~ name ~ ' is not built: run it first') }}
    {%- endif -%}
    {{ return(found) }}
{%- endmacro %}

{#- A relation's column names, in order. Empty while parsing (execute is false). -#}
{% macro relation_columns(relation, exclude=[]) -%}
    {%- set names = [] -%}
    {%- if execute -%}
        {%- for col in adapter.get_columns_in_relation(built_relation(relation)) -%}
            {%- if col.name | lower not in exclude -%}{%- do names.append(col.name | lower) -%}{%- endif -%}
        {%- endfor -%}
    {%- endif -%}
    {{ return(names) }}
{%- endmacro %}

{#- The merge's update condition: an existing version is rewritten only when a derived column
    changed, so a rerun writes nothing and lineage stays the first arrival's (D3). -#}
{% macro changed_condition(columns) -%}
    {%- set parts = [] -%}
    {%- for c in columns -%}
        {%- do parts.append('target.' ~ c ~ ' is distinct from src.' ~ c) -%}
    {%- endfor -%}
    {{ return('(' ~ parts | join(' or ') ~ ')') }}
{%- endmacro %}

{#- Insert-only tables (merchants, business_entities): one version per id; among copies the
    first arrival (earliest _landing_date, then _source_file), so lineage points at it (D4). -#}
{% macro insert_only_versions(stg) -%}
{%- set columns = relation_columns(stg) -%}
with arrived as (
    select {{ utc_select(stg, columns) }}
    from {{ stg }}
    where {{ landing_bounds() }}
),

ranked as (
    select
        *,
        row_number() over (partition by id order by _landing_date, _source_file) as copy_rank
    from arrived
)

select {{ columns | join(', ') }}
from ranked
where copy_rank = 1
{%- endmacro %}

{#- CTEs ending in `filled`: every version of each touched id, old and new together, with
    immutable columns (`fill`) filled across the id's versions and valid_to recomputed.

    1. new versions: the landing days from landing_bounds(), one row per (id, updated_at), the
       first arrival among copies (copies are exact: the copies_identical test checks it);
    2. touched ids: every id with a new version (plus `extra_touched`, a select of ids); their
       existing versions are read back from the target and keep their row and lineage, so a new
       copy of an existing version is dropped;
    3. filled: `fill` columns never change, so any version's value is the value (D4); mutable
       columns are only ever their own version's. valid_to = the next version's updated_at.
    Ordering is by updated_at, never _op, so an update that lands before its insert is still the
    later version. -#}
{% macro version_ctes(stg, fill=[], extra_touched=none) -%}
{%- set columns = relation_columns(stg) -%}
{%- set base_columns = columns | join(', ') -%}
with arrived as (
    select {{ utc_select(stg, columns) }}
    from {{ stg }}
    where {{ landing_bounds() }}
),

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
    {%- if extra_touched %}
    union
    {{ extra_touched }}
    {%- endif %}
),

existing as (
    select {{ base_columns }}
    from {{ this }}
    where id in (select id from touched_ids)
),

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

filled as (
    select
        {% for c in columns -%}
        {%- if c in fill -%}
        coalesce({{ c }}, max({{ c }}) over (partition by id)) as {{ c }}
        {%- else -%}
        {{ c }}
        {%- endif %},
        {% endfor -%}
        lead(updated_at) over (partition by id order by updated_at) as valid_to
    from versions
)
{%- endmacro %}

{#- A changing table's versions model: the CTEs above plus the validity columns. -#}
{% macro changing_versions(stg, fill=[]) -%}
{{ version_ctes(stg, fill) }}

select
    {{ relation_columns(stg) | join(', ') }},
    updated_at as valid_from,
    valid_to,
    valid_to is null as is_current
from filled
{%- endmacro %}

{#- A current table (D3): the current version of each id, rebuilt each run from the versions
    table, so it can't drift from it. valid_from (when this state began) is kept; valid_to and
    is_current are constant here and dropped. Insert-only tables copy every row. -#}
{% macro current_from(versions) -%}
{%- set columns = relation_columns(versions, exclude=['valid_to', 'is_current']) -%}
{%- set changing = 'is_current' in relation_columns(versions) -%}
select {{ columns | join(', ') }}
from {{ versions }}
{%- if changing %}
where is_current
{%- endif %}
{%- endmacro %}
