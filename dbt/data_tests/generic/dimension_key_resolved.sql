{#- A fact's dimension key is the unknown member only where it may be (D4, D8): the source id is
    null (a residual null, bounded by silver's tests), or the row is from the last
    landed_window_days days, whose parent may not have landed yet (an orphan; the next run resolves
    it). Any other unknown member means a parent that should have arrived didn't. Joins the fact
    back to its silver source on `id` to see the source id. -#}
{% test dimension_key_resolved(model, column_name, source, source_column, id_column, date_column) %}
select f.{{ id_column }}, f.{{ date_column }}, s.{{ source_column }}
from {{ model }} as f
join {{ source }} as s on f.{{ id_column }} = s.id
where f.{{ column_name }} = {{ unknown_key() }}
    and s.{{ source_column }} is not null
    and f.{{ date_column }} <= {{ last_landing_day() }} - interval '{{ landed_window_days() }}' day
{% endtest %}
