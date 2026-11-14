{#- An immutable column is filled across a key's versions (D4): no key has a value in one
    version and a null in another, or two different values (the fill takes any version's value,
    so that is only right if the column really never changes). Exact, so the residual threshold
    below can stay loose. -#}
{% test filled_across_versions(model, column_name, key) %}
select
    {{ key }},
    count(*) as versions,
    count({{ column_name }}) as filled,
    count(distinct {{ column_name }}) as distinct_values
from {{ model }}
group by {{ key }}
having (count({{ column_name }}) > 0 and count({{ column_name }}) < count(*))
    or count(distinct {{ column_name }}) > 1
{% endtest %}
