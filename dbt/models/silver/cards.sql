-- Current cards: one row per id, rebuilt each run from cards_versions (D3).
{{ current_from(ref('cards_versions')) }}
