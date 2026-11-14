-- Which users belong to which accounts (D8): one row per membership, current state. A user can
-- belong to more than one account, so this is a bridge, not a key on dim_user.
select
    id as membership_key,
    account_id as account_key,
    user_id as user_key,
    role,
    created_at,
    removed_at,
    removed_at is null as is_active
from {{ ref('account_user_memberships') }}
