-- Bronze cards, typed for silver: no dedupe, no joins (D4).
select
    id,
    account_id,
    budget_id,
    cardholder_user_id,
    type,
    status,
    spend_limit,
    last_four,
    expiration_date,
    created_at,
    canceled_at,
    updated_at,
    {{ lineage_columns() }}
from {{ source('bronze', 'cards') }}
