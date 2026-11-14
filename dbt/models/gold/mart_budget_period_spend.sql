-- Spend per budget and budget period against the budget's amount (D8, ADR 0005). Periods are
-- calendar periods in UTC (one_time: start_date..end_date); approved spend is purchases not
-- canceled, by authorized_at; refunds don't restore it, so they are a column of their own.
-- One row per budget period with at least one transaction.
with tx as (
    select
        f.budget_key,
        f.type,
        f.status,
        f.amount,
        b.account_key,  -- the budget's account (the authoritative one for a budget)
        b.budget_name,
        b.period,
        b.amount as budget_amount,
        {{ budget_period_start('b.period', 'b.start_date', 'f.transaction_date') }} as period_start,
        {{ budget_period_end('b.period', 'b.end_date', 'f.transaction_date') }} as period_end
    from {{ ref('fct_transactions') }} as f
    join {{ ref('dim_budget') }} as b on f.budget_key = b.budget_key and not b.is_unknown_member
)

select
    budget_key,
    account_key,
    budget_name,
    period,
    period_start,
    period_end,
    budget_amount,
    count_if(type = 'purchase') as purchase_count,
    count_if(type = 'purchase' and status = 'canceled') as canceled_count,
    coalesce(sum(amount) filter (where type = 'purchase' and status <> 'canceled'), 0)
        as approved_spend,
    coalesce(sum(amount) filter (where type = 'purchase' and status = 'cleared'), 0)
        as cleared_spend,
    coalesce(sum(amount) filter (where type = 'purchase' and status = 'pending'), 0)
        as pending_spend,
    coalesce(sum(amount) filter (where type = 'purchase' and status = 'canceled'), 0)
        as canceled_amount,
    coalesce(-sum(amount) filter (where type = 'refund' and status <> 'canceled'), 0)
        as refunded_amount,
    budget_amount
        - coalesce(sum(amount) filter (where type = 'purchase' and status <> 'canceled'), 0)
        as remaining_amount
from tx
group by budget_key, account_key, budget_name, period, period_start, period_end, budget_amount
