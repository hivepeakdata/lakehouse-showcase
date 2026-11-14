-- Current merchants: one row per id, rebuilt each run from merchants_versions (D3).
{{ current_from(ref('merchants_versions')) }}
