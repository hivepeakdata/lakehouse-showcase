-- group_by: metric_time__month
select
    month as metric_time__month,
    cast(sum(approved_spend) as double) / cast(sum(purchase_count - canceled_count) as double)
        as average_ticket
from {{ ref('mart_account_monthly_spend') }}
group by 1
