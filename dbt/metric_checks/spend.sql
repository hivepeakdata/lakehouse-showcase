-- group_by: metric_time__month
-- From the mart, not fct_transactions: approved_spend - refunded_amount (D8's meaning of spend).
select month as metric_time__month, sum(approved_spend - refunded_amount) as spend
from {{ ref('mart_account_monthly_spend') }}
group by 1
