-- Bronze business_entities, typed for silver: no dedupe, no joins (D4).
select
    id,
    legal_name,
    tax_id,
    duns_number,
    industry_naics,
    state,
    employee_count_band,
    formed_date,
    {{ lineage_columns() }}
from {{ source('bronze', 'business_entities') }}
