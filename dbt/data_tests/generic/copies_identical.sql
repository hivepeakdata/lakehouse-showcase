{#- Rows that share a version key agree on every data column (lineage columns, named _*, differ
    by design). Silver keeps one row per version key (D4), which is only safe because upstream's
    duplicates are exact copies (ADR 0008); two different rows with the same key would otherwise
    be collapsed silently. This makes a real tie on updated_at fail instead. -#}
{% test copies_identical(model, key) %}
{%- set data_columns = [] -%}
{%- for col in adapter.get_columns_in_relation(model) -%}
    {%- if not col.name.startswith('_') -%}{%- do data_columns.append(col.quoted) -%}{%- endif -%}
{%- endfor %}
select {{ key | join(', ') }}, count(distinct {{ row_hash(data_columns) }}) as variants
from {{ model }}
group by {{ key | join(', ') }}
having count(distinct {{ row_hash(data_columns) }}) > 1
{% endtest %}
