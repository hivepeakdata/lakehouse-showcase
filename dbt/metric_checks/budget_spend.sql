-- group_by: budget_period__period
-- From the transactions, not the mart: approved purchases on a known budget, by its period type.
select b.period as budget_period__period, sum(f.amount) as budget_spend
from {{ ref('fct_transactions') }} as f
join {{ ref('dim_budget') }} as b on f.budget_key = b.budget_key and not b.is_unknown_member
where f.type = 'purchase' and f.status <> 'canceled'
group by 1
