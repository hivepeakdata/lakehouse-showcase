{#- Gold helpers (D8): the unknown member, budget periods, the last landing day. -#}

{#- The key of every dimension's unknown member. Dimension keys are the source's natural ids
    (uuids), so a fact row whose id has no dimension row (a late parent, or a residual null
    merchant_id) points here instead of dropping out of an inner join. A nil uuid can't collide
    with a generated one. -#}
{% macro unknown_key() -%}
    '00000000-0000-0000-0000-000000000000'
{%- endmacro %}

{#- The unknown member row, unioned after a dimension's real rows (which fix the types: Trino
    coerces the untyped nulls). `labels` gives string columns a readable value. -#}
{% macro unknown_member(key, columns, labels={}) -%}
select
    {{ unknown_key() }} as {{ key }},
    {%- for c in columns %}
    {% if c in labels %}'{{ labels[c] }}'{% else %}null{% endif %} as {{ c }},
    {%- endfor %}
    true as is_unknown_member
{%- endmacro %}

{#- A dimension key on a fact: the dimension's key where the id has a row, else the unknown
    member. -#}
{% macro dimension_key(dim_alias, key) -%}
    coalesce({{ dim_alias }}.{{ key }}, {{ unknown_key() }})
{%- endmacro %}

{#- The budget period containing `day` (spec: transactions rules, ADR 0005): calendar month,
    quarter or year in UTC for recurring budgets; start_date..end_date for one_time. -#}
{% macro budget_period_start(period, start_date, day) -%}
    case {{ period }}
        when 'monthly' then date_trunc('month', {{ day }})
        when 'quarterly' then date_trunc('quarter', {{ day }})
        when 'annual' then date_trunc('year', {{ day }})
        when 'one_time' then {{ start_date }}
    end
{%- endmacro %}

{% macro budget_period_end(period, end_date, day) -%}
    case {{ period }}
        when 'monthly' then date_add('day', -1, date_add('month', 1, date_trunc('month', {{ day }})))
        when 'quarterly' then date_add('day', -1, date_add('month', 3, date_trunc('quarter', {{ day }})))
        when 'annual' then date_add('day', -1, date_add('year', 1, date_trunc('year', {{ day }})))
        when 'one_time' then {{ end_date }}
    end
{%- endmacro %}

{#- The last landing day the pipeline has read: transactions land every day, so its versions
    table's watermark is that day (as reconciliation uses, slice 4). -#}
{% macro last_landing_day() -%}
    (select max(_landing_date) from {{ ref('transactions_versions') }})
{%- endmacro %}

{#- Days after which a transaction's row and every update to it have landed: the maximum
    arrival delay (corruption.late_arrival.delay_days.max), plus, for its final status, the
    maximum days to a cancel or clear (transactions.params). Pinned to platforms.yml by pytest. -#}
{% macro landed_window_days() -%}{{ var('max_delay_days') }}{%- endmacro %}

{% macro settled_window_days() -%}
    {{ var('max_delay_days') + var('max_settle_days') }}
{%- endmacro %}
