-- Current budgets: one row per id, rebuilt each run from budgets_versions (D3).
{{ current_from(ref('budgets_versions')) }}
