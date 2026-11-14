{#- Reconciliation (D7, ADR 0017): a silver table against its truth table, on truth's data
    columns. Attached to the truth source (`model`); `silver` is the table checked. Returns one
    row per problem:

    - extra:     a silver row whose key truth doesn't have (D7 assertion 1);
    - missing:   a truth row at least `window_days` (the maximum arrival delay, ADR 0008) before
                 the last landing day that silver doesn't have (assertion 2); later rows may
                 still be held upstream;
    - differs:   a matched row that differs in a column other than by an `allowed` residual
                 class (assertion 4); `differing` names the columns;
    - duplicate: a key silver holds more than once.

    Versions tables are keyed on the version key. With `current`, the key is the primary key and
    truth's side is its latest version per key (assertion 3); keys whose latest truth version is
    inside the window are skipped, since silver may not have it yet. Truth is read up to the last
    landing day (`landed`'s watermark), so truth uploaded ahead of silver doesn't count. -#}
{% test matches_truth(model, silver, key, landed, window_days, current=false, allowed={}) %}
{%- set columns = truth_columns(model, silver) -%}
{%- set compared = columns | reject('in', key) | list -%}
{%- set as_of = truth_as_of(landed) -%}

with s as (
    select {{ truth_comparable_select(silver, columns) }}, true as in_silver
    from {{ silver }}
),

t_all as (
    select {{ columns | join(', ') }}, date(dt) as event_day
    from {{ model }}
    where dt <= cast({{ as_of }} as varchar)
),

t as (
    {%- if current and 'updated_at' in columns %}
    select {{ columns | join(', ') }}, event_day, true as in_truth
    from (
        select *, row_number() over (partition by {{ key | join(', ') }} order by updated_at desc) as rn
        from t_all
    )
    where rn = 1
    {%- else %}
    select *, true as in_truth
    from t_all
    {%- endif %}
),

compared as (
    select
        {% for k in key -%}
        coalesce(s.{{ k }}, t.{{ k }}) as {{ k }},
        {% endfor -%}
        t.event_day,
        case
            when t.in_truth is null then 'extra'
            when s.in_silver is null then
                case when t.event_day <= {{ as_of }} - interval '{{ window_days }}' day then 'missing' end
            {%- if current %}
            when t.event_day > {{ as_of }} - interval '{{ window_days }}' day then null
            {%- endif %}
            when {% for c in compared %}{{ truth_hard_diff(c, allowed.get(c, [])) }}{{ ' or ' if not loop.last }}{% endfor %}
                then 'differs'
        end as problem,
        case when s.in_silver and t.in_truth then array_join(array[
            {%- for c in compared %}
            case when {{ truth_hard_diff(c, allowed.get(c, [])) }} then '{{ c }}' end{{ ',' if not loop.last }}
            {%- endfor %}
        ], ',') end as differing
    from s
    full join t on {% for k in key %}s.{{ k }} = t.{{ k }}{{ ' and ' if not loop.last }}{% endfor %}
)

select {{ key | join(', ') }}, event_day, problem, differing
from compared
where problem is not null

union all

select {{ key | join(', ') }}, null, 'duplicate', null
from s
group by {{ key | join(', ') }}
having count(*) > 1
{% endtest %}
