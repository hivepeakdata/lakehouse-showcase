-- group_by: transaction__merchant_category
select
    merchant_category as transaction__merchant_category,
    sum(purchase_count - canceled_count) as transaction_count
from {{ ref('mart_account_monthly_spend') }}
group by 1
