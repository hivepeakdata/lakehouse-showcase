-- Accounts with their business entity (D8, type 1: current state), plus the unknown member.
-- tax_id is masked (ADR 0038); the raw value is in lhs_gold_pii.dim_business_entity_pii.
with accounts as (
    select
        a.id as account_key,
        a.name as account_name,
        a.status as account_status,
        a.created_at,
        a.status_changed_at,
        a.closed_at,
        a.credit_limit,
        a.business_entity_id,
        e.legal_name,
        {{ pii_mask('tax_id', 'e.tax_id') }} as tax_id,
        e.industry_naics,
        e.state,
        e.employee_count_band,
        e.formed_date,
        false as is_unknown_member
    from {{ ref('accounts') }} as a
    left join {{ ref('business_entities') }} as e on a.business_entity_id = e.id
)

select * from accounts
union all
{{ unknown_member('account_key',
                  ['account_name', 'account_status', 'created_at', 'status_changed_at', 'closed_at',
                   'credit_limit', 'business_entity_id', 'legal_name', 'tax_id', 'industry_naics', 'state',
                   'employee_count_band', 'formed_date'],
                  labels={'account_name': 'Unknown', 'account_status': 'unknown'}) }}
