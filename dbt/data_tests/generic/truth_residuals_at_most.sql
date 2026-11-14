{#- Reconciliation (D7 assertion 4): the share of silver rows, among those matched to truth on
    `key`, that keep one residual class (`kind`: `null` or `case`, D4) in `column` is at most
    `max_share`, from the spec's rates. Attached to the truth source (`model`); `silver` is the
    table checked. matches_truth checks that nothing else differs. -#}
{% test truth_residuals_at_most(model, silver, key, column, kind, max_share) %}
{%- set columns = (key + [column]) | unique | list -%}
with s as (
    select {{ truth_comparable_select(silver, columns) }}
    from {{ silver }}
),

matched as (
    select {{ truth_residual(column, kind) }} as residual
    from s
    join {{ model }} as t on {% for k in key %}s.{{ k }} = t.{{ k }}{{ ' and ' if not loop.last }}{% endfor %}
)

select residuals, matched, {{ max_share }} as max_share
from (select count_if(residual) as residuals, count(*) as matched from matched)
where residuals > {{ max_share }} * matched
{% endtest %}
