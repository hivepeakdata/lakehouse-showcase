-- Users (D8, type 1), plus the unknown member. Account links are in bridge_account_user.
-- Names and email are masked (ADR 0038); the raw values are in lhs_gold_pii.dim_user_pii.
with users as (
    select
        id as user_key,
        {{ pii_mask('first_name') }} as first_name,
        {{ pii_mask('last_name') }} as last_name,
        {{ pii_mask('email') }} as email,
        is_active,
        created_at,
        false as is_unknown_member
    from {{ ref('users') }}
)

select * from users
union all
{{ unknown_member('user_key', ['first_name', 'last_name', 'email', 'is_active', 'created_at'],
                  labels={'first_name': 'Unknown', 'last_name': 'Unknown'}) }}
