-- Current transactions: one row per id, rebuilt each run from transactions_versions (D3),
-- partitioned by business date (D6).
{{ config(partitioned_by=['month(transaction_date)']) }}

{{ current_from(ref('transactions_versions')) }}
