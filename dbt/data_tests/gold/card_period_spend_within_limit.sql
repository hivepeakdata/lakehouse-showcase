-- Approved spend per card and period of the card's budget never exceeds the card's spend_limit
-- where it has one (spec: transactions rules, ADR 0005). Same settled-period rule as
-- budget_period_spend_within_amount.
with card_periods as (
    select
        f.card_key,
        c.spend_limit,
        {{ budget_period_start('b.period', 'b.start_date', 'f.transaction_date') }} as period_start,
        {{ budget_period_end('b.period', 'b.end_date', 'f.transaction_date') }} as period_end,
        coalesce(sum(f.amount) filter (where f.status <> 'canceled'), 0) as approved_spend,
        coalesce(sum(f.amount) filter (where f.status = 'cleared'), 0) as cleared_spend
    from {{ ref('fct_transactions') }} as f
    join {{ ref('dim_card') }} as c on f.card_key = c.card_key
    join {{ ref('dim_budget') }} as b on c.budget_key = b.budget_key
    where f.type = 'purchase' and c.spend_limit is not null
    group by 1, 2, 3, 4
)

select *
from card_periods
where cleared_spend > spend_limit
    or (period_end < {{ last_landing_day() }} - interval '{{ settled_window_days() }}' day
        and approved_spend > spend_limit)
