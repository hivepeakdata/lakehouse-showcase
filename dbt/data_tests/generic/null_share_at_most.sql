{#- Residual nulls (D4, D5): the share of null values is at most max_share, the spec's injection
    rate for the column. Filling can only lower it, so more means a new source of nulls. -#}
{% test null_share_at_most(model, column_name, max_share) %}
select nulls, total
from (
    select count_if({{ column_name }} is null) as nulls, count(*) as total
    from {{ model }}
)
where nulls > {{ max_share }} * total
{% endtest %}
