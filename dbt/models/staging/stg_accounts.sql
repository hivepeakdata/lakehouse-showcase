-- Bronze accounts, typed for silver: no dedupe, no joins (D4).
select
    id,
    business_entity_id,
    name,
    created_at,
    status,
    status_changed_at,
    closed_at,
    credit_limit,
    updated_at,
    {{ lineage_columns() }}
from {{ source('bronze', 'accounts') }}
