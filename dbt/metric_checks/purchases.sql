-- group_by: metric_time__month
select month as metric_time__month, sum(approved_spend) as purchases
from {{ ref('mart_account_monthly_spend') }}
group by 1
