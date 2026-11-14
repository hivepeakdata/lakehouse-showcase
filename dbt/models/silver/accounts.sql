-- Current accounts: one row per id, rebuilt each run from accounts_versions (D3).
{{ current_from(ref('accounts_versions')) }}
