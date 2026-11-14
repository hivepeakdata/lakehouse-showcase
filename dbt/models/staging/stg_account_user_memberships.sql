-- Bronze account_user_memberships, typed for silver: no dedupe, no joins (D4).
select
    id,
    account_id,
    user_id,
    role,
    created_at,
    removed_at,
    updated_at,
    {{ lineage_columns() }}
from {{ source('bronze', 'account_user_memberships') }}
