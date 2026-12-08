-- group_by: metric_time__month
select
    month as metric_time__month,
    cast(sum(refunded_amount) as double) / cast(sum(approved_spend) as double) as refund_rate
from {{ ref('mart_account_monthly_spend') }}
group by 1
