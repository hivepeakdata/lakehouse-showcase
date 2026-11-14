-- Bronze merchants, typed for silver: no dedupe, no joins (D4).
select
    id,
    -- Undo the whitespace noise (leading, trailing, doubled spaces); case can't be recovered (D4).
    regexp_replace(trim(name), ' {2,}', ' ') as name,
    category,
    mcc,
    country,
    created_at,
    {{ lineage_columns() }}
from {{ source('bronze', 'merchants') }}
