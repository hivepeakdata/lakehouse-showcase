{#- The model has exactly as many rows as `compare` (fct_transactions: one row per current
    transaction, so no join fanned out or dropped a row). -#}
{% test same_row_count(model, compare) %}
select model_rows, compare_rows
from (
    select
        (select count(*) from {{ model }}) as model_rows,
        (select count(*) from {{ compare }}) as compare_rows
)
where model_rows <> compare_rows
{% endtest %}
