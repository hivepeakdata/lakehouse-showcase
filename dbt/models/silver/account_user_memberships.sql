-- Current account_user_memberships: one row per id, rebuilt each run from account_user_memberships_versions (D3).
{{ current_from(ref('account_user_memberships_versions')) }}
