-- Bronze transactions, typed for silver: no dedupe, no joins (D4).
select
    id,
    account_id,
    card_id,
    budget_id,
    user_id,
    merchant_id,
    -- The string upstream sent: merchant_name in files before 2024-07-01, merchant_descriptor
    -- from then on (schema drift, ADR 0008). Silver's merchant_name comes from merchant_id (D4).
    coalesce(merchant_descriptor, merchant_name) as merchant_descriptor_raw,
    mcc,
    original_transaction_id,
    type,
    amount,
    currency,
    original_amount,
    original_currency,
    authorized_at,
    cleared_at,
    transaction_date,
    status,
    updated_at,
    {{ lineage_columns() }}
from {{ source('bronze', 'transactions') }}
