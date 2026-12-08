-- group_by: metric_time__month
-- Months of the budget periods' first days; spend and amounts from the transactions and dim_budget.
with tx as (
    select
        b.budget_key,
        b.amount,
        f.type,
        f.status,
        f.amount as tx_amount,
        {{ budget_period_start('b.period', 'b.start_date', 'f.transaction_date') }} as period_start
    from {{ ref('fct_transactions') }} as f
    join {{ ref('dim_budget') }} as b on f.budget_key = b.budget_key and not b.is_unknown_member
),

periods as (
    select
        budget_key,
        period_start,
        max(amount) as budget_amount,
        coalesce(sum(tx_amount) filter (where type = 'purchase' and status <> 'canceled'), 0)
            as spend
    from tx
    group by 1, 2
)

select
    date_trunc('month', period_start) as metric_time__month,
    cast(sum(spend) as double) / cast(sum(budget_amount) as double) as budget_utilization
from periods
group by 1
