-- Spend per account, calendar month and merchant category against the account's credit limit
-- (D8). The credit limit is the one in effect at the end of the month (or now, for the current
-- month), from silver's accounts_versions: limits rise over time, and a type 1 dim_account only
-- has today's. Approved spend is purchases not canceled; refunds are their own column.
with spend as (
    select
        account_key,
        date_trunc('month', transaction_date) as month,
        merchant_category,
        count_if(type = 'purchase') as purchase_count,
        count_if(type = 'purchase' and status = 'canceled') as canceled_count,
        coalesce(sum(amount) filter (where type = 'purchase' and status <> 'canceled'), 0)
            as approved_spend,
        coalesce(-sum(amount) filter (where type = 'refund' and status <> 'canceled'), 0)
            as refunded_amount
    from {{ ref('fct_transactions') }}
    group by 1, 2, 3
),

limits as (
    select
        s.account_key,
        s.month,
        max(v.credit_limit) as credit_limit
    from (select distinct account_key, month from spend) as s
    join {{ ref('accounts_versions') }} as v
        on v.id = s.account_key
        and v.valid_from < cast(date_add('month', 1, s.month) as timestamp(6))
        and (v.valid_to is null or v.valid_to >= cast(date_add('month', 1, s.month) as timestamp(6)))
    group by 1, 2
)

select
    s.account_key,
    s.month,
    s.merchant_category,
    s.purchase_count,
    s.canceled_count,
    s.approved_spend,
    s.refunded_amount,
    sum(s.approved_spend) over (partition by s.account_key, s.month) as account_approved_spend,
    l.credit_limit,
    cast(sum(s.approved_spend) over (partition by s.account_key, s.month) as double)
        / cast(l.credit_limit as double) as credit_utilization
from spend as s
left join limits as l on s.account_key = l.account_key and s.month = l.month
