{#- Helpers for the reconciliation tests (D7, ADR 0017), which compare silver with truth. -#}

{#- Truth's data columns: every column but the lineage (`_*`: _extracted_at and _batch_id differ
    by design for late rows, D7) and the partition key. Silver must have each of them. -#}
{% macro truth_columns(truth, silver) -%}
    {%- set names = [] -%}
    {%- if execute -%}
        {%- set silver_names = relation_columns(silver) -%}
        {%- for col in adapter.get_columns_in_relation(truth) -%}
            {%- set n = col.name | lower -%}
            {%- if not n.startswith('_') and n != 'dt' -%}
                {%- if n not in silver_names -%}
                    {{ exceptions.raise_compiler_error(
                        silver ~ ' has no column ' ~ n ~ ', which truth (' ~ truth ~ ') has') }}
                {%- endif -%}
                {%- do names.append(n) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}
    {{ return(names) }}
{%- endmacro %}

{#- Silver's columns as truth reads them: Athena reads truth's (Hive, parquet) timestamps at
    milliseconds, truncating, so silver's microsecond timestamps are truncated to match. -#}
{% macro truth_comparable_select(silver, columns) -%}
    {%- set types = {} -%}
    {%- if execute -%}
        {%- for col in adapter.get_columns_in_relation(silver) -%}
            {%- do types.update({col.name | lower: col.data_type | lower}) -%}
        {%- endfor -%}
    {%- endif -%}
    {%- set parts = [] -%}
    {%- for c in columns -%}
        {%- if types.get(c, '').startswith('timestamp') -%}
            {%- do parts.append("date_trunc('millisecond', " ~ c ~ ") as " ~ c) -%}
        {%- else -%}
            {%- do parts.append(c) -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(parts | join(', ')) }}
{%- endmacro %}

{#- The last landing day the pipeline read: `landed`'s watermark (transactions land every day,
    so its versions table's max _landing_date is that day). -#}
{% macro truth_as_of(landed) -%}
    (select max(_landing_date) from {{ landed }})
{%- endmacro %}

{#- True when silver's value differs from truth's in a way silver can't explain. `allowed`
    lists the residual classes (D4) that may remain for the column: `null` (silver null:
    an injected null with no other version to fill from) and `case` (equal ignoring case:
    merchants.name's case noise, which the row can't undo). -#}
{% macro truth_hard_diff(c, allowed=[]) -%}
    (s.{{ c }} is distinct from t.{{ c }}
    {%- if 'null' in allowed %} and s.{{ c }} is not null{% endif %}
    {%- if 'case' in allowed %} and lower(s.{{ c }}) is distinct from lower(t.{{ c }}){% endif -%}
    )
{%- endmacro %}

{#- A residual of one class (`truth_hard_diff`'s `allowed`) in a column. -#}
{% macro truth_residual(c, kind) -%}
    {%- if kind == 'null' -%}
        (s.{{ c }} is null and t.{{ c }} is not null)
    {%- elif kind == 'case' -%}
        (s.{{ c }} <> t.{{ c }} and lower(s.{{ c }}) = lower(t.{{ c }}))
    {%- else -%}
        {{ exceptions.raise_compiler_error('unknown residual kind ' ~ kind) }}
    {%- endif -%}
{%- endmacro %}

{#- One reconcile's copy of a truth table (ADR 0024): its rows up to the last landing day, read
    once. Truth's partition projection makes every full-history scan LIST each projected day,
    empty or not, so the tests read this copy instead of the source. -#}
{% macro truth_snapshot(table) -%}
select *
from {{ source('truth', table) }}
where dt <= cast({{ truth_as_of(ref('transactions_versions')) }} as varchar)
{%- endmacro %}
