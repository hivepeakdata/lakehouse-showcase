-- Budgets (D8, type 1), plus the unknown member. amount is the limit per period (ADR 0005).
with budgets as (
    select
        id as budget_key,
        account_id as account_key,
        owner_user_id as owner_user_key,
        name as budget_name,
        period,
        amount,
        start_date,
        end_date,
        is_archived,
        created_at,
        false as is_unknown_member
    from {{ ref('budgets') }}
)

select * from budgets
union all
{{ unknown_member('budget_key',
                  ['account_key', 'owner_user_key', 'budget_name', 'period', 'amount', 'start_date',
                   'end_date', 'is_archived', 'created_at'],
                  labels={'budget_name': 'Unknown', 'period': 'unknown'}) }}
