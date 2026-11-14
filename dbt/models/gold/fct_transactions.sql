-- One row per transaction (D8): current status, a key to every dimension (the unknown member
-- where the parent hasn't landed yet or merchant_id stayed null), refunds linked both ways.
-- Rebuilt each run, so a late parent resolves on the next run. Partitioned by business date (D6).
{{ config(partitioned_by=['month(transaction_date)']) }}

with refunds as (
    select original_transaction_id as purchase_id, id as refund_transaction_id
    from {{ ref('transactions') }}
    where type = 'refund'
)

select
    t.id as transaction_id,
    {{ dimension_key('a', 'account_key') }} as account_key,
    {{ dimension_key('c', 'card_key') }} as card_key,
    {{ dimension_key('b', 'budget_key') }} as budget_key,
    {{ dimension_key('u', 'user_key') }} as user_key,
    {{ dimension_key('m', 'merchant_key') }} as merchant_key,
    t.transaction_date,
    t.type,
    t.status,
    t.amount,
    t.currency,
    t.original_amount,
    t.original_currency,
    t.authorized_at,
    t.cleared_at,
    t.mcc,
    -- the name from dim_merchant, as silver's is (D4); 'Unknown' with the unknown member
    coalesce(m.merchant_name, 'Unknown') as merchant_name,
    coalesce(m.merchant_category, 'unknown') as merchant_category,
    t.original_transaction_id,
    r.refund_transaction_id,
    t.updated_at
from {{ ref('transactions') }} as t
left join {{ ref('dim_account') }} as a on t.account_id = a.account_key
left join {{ ref('dim_card') }} as c on t.card_id = c.card_key
left join {{ ref('dim_budget') }} as b on t.budget_id = b.budget_key
left join {{ ref('dim_user') }} as u on t.user_id = u.user_key
left join {{ ref('dim_merchant') }} as m on t.merchant_id = m.merchant_key
left join refunds as r on t.id = r.purchase_id
