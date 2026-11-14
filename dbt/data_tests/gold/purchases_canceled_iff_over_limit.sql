-- A purchase is canceled if and only if, at authorization, it would push its budget's or its
-- card's period spend past the limit (spec: transactions rules, ADR 0005): the approved spend
-- of earlier days in the period, plus every purchase earlier that day (canceled or not), plus
-- this one, compared with budget.amount and card.spend_limit. Checks both directions, so it
-- catches a wrongly canceled purchase as well as a wrongly approved one.
--
-- Only purchases from settled_window_days or more before the last landing day are checked: by
-- then every purchase of that day and the days before it has landed, with its final status.
-- A purchase whose check can't be computed (a null over_budget: its budget is the unknown
-- member, so no amount) fails too, rather than passing as "no limit broken".
with p as (
    select
        f.transaction_id,
        f.budget_key,
        f.card_key,
        f.transaction_date,
        f.authorized_at,
        f.amount,
        f.status,
        b.amount as budget_amount,
        c.spend_limit,
        {{ budget_period_start('b.period', 'b.start_date', 'f.transaction_date') }} as period_start
    from {{ ref('fct_transactions') }} as f
    join {{ ref('dim_budget') }} as b on f.budget_key = b.budget_key
    join {{ ref('dim_card') }} as c on f.card_key = c.card_key
    where f.type = 'purchase'
),

-- approved spend per budget (or card) and period, by day
budget_days as (
    select budget_key, period_start, transaction_date,
           coalesce(sum(amount) filter (where status <> 'canceled'), 0) as approved
    from p
    group by 1, 2, 3
),

card_days as (
    select card_key, period_start, transaction_date,
           coalesce(sum(amount) filter (where status <> 'canceled'), 0) as approved
    from p
    group by 1, 2, 3
),

budget_prior as (
    select budget_key, period_start, transaction_date,
           coalesce(sum(approved) over (
               partition by budget_key, period_start order by transaction_date
               rows between unbounded preceding and 1 preceding), 0) as prior
    from budget_days
),

card_prior as (
    select card_key, period_start, transaction_date,
           coalesce(sum(approved) over (
               partition by card_key, period_start order by transaction_date
               rows between unbounded preceding and 1 preceding), 0) as prior
    from card_days
),

checked as (
    select
        p.transaction_id,
        p.transaction_date,
        p.status,
        bp.prior + sum(p.amount) over (
            partition by p.budget_key, p.transaction_date
            order by p.authorized_at, p.transaction_id rows unbounded preceding)
            > p.budget_amount as over_budget,
        p.spend_limit is not null and cp.prior + sum(p.amount) over (
            partition by p.card_key, p.transaction_date
            order by p.authorized_at, p.transaction_id rows unbounded preceding)
            > p.spend_limit as over_card
    from p
    join budget_prior as bp
        on p.budget_key = bp.budget_key and p.period_start = bp.period_start
        and p.transaction_date = bp.transaction_date
    join card_prior as cp
        on p.card_key = cp.card_key and p.period_start = cp.period_start
        and p.transaction_date = cp.transaction_date
)

select transaction_id, transaction_date, status, over_budget, over_card
from checked
where transaction_date <= {{ last_landing_day() }} - interval '{{ settled_window_days() }}' day
    and (over_budget is null or over_card is null
         or (status = 'canceled') <> (over_budget or over_card))
