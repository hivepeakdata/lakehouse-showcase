-- Current business_entities: one row per id, rebuilt each run from business_entities_versions (D3).
{{ current_from(ref('business_entities_versions')) }}
