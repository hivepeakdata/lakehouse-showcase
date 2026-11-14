-- Bronze budgets, typed for silver: no dedupe, no joins (D4).
select
    id,
    account_id,
    owner_user_id,
    name,
    period,
    amount,
    start_date,
    end_date,
    is_archived,
    created_at,
    updated_at,
    {{ lineage_columns() }}
from {{ source('bronze', 'budgets') }}
