{#- Per key, the versions' validity ranges chain with no gap or overlap and exactly the latest
    is current (D2): each valid_to is the next version's valid_from, the last one's is null, and
    is_current is true for that one only. Returns the versions that break it. -#}
{% test valid_history(model, key) %}
select *
from (
    select
        {{ key }},
        valid_from,
        valid_to,
        is_current,
        lead(valid_from) over (partition by {{ key }} order by valid_from) as next_from
    from {{ model }}
)
where valid_to is distinct from next_from
   or is_current is distinct from (next_from is null)
{% endtest %}
