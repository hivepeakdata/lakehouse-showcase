-- Bronze users, typed for silver: no dedupe, no joins (D4).
select
    id,
    first_name,
    last_name,
    email,
    created_at,
    is_active,
    updated_at,
    {{ lineage_columns() }}
from {{ source('bronze', 'users') }}
