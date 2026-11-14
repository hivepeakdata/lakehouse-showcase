-- Current users: one row per id, rebuilt each run from users_versions (D3).
{{ current_from(ref('users_versions')) }}
