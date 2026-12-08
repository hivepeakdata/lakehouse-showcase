-- group_by: transaction__merchant_category
select merchant_category as transaction__merchant_category, sum(refunded_amount) as refunds
from {{ ref('mart_account_monthly_spend') }}
group by 1
