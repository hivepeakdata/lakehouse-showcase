-- group_by: budget_period__period
-- Each budget's amount once per budget period it has a transaction in, from the transactions.
with periods as (
    select distinct
        b.budget_key,
        b.period,
        b.amount,
        {{ budget_period_start('b.period', 'b.start_date', 'f.transaction_date') }} as period_start
    from {{ ref('fct_transactions') }} as f
    join {{ ref('dim_budget') }} as b on f.budget_key = b.budget_key and not b.is_unknown_member
)

select period as budget_period__period, sum(amount) as budget_amount
from periods
group by 1
