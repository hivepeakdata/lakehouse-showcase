-- No transaction is authorized while its account is suspended or after it closed (spec:
-- accounts and transactions rules). Point in time: the account's version in silver's
-- accounts_versions valid at authorized_at must exist and be active, so dim_account can stay
-- type 1 (D8). Transactions from the last landed_window_days days are skipped: a status change
-- just before them (a return from suspension) may not have landed yet.
select f.transaction_id, f.account_key, f.authorized_at, v.status
from {{ ref('fct_transactions') }} as f
left join {{ ref('accounts_versions') }} as v
    on v.id = f.account_key
    and v.valid_from <= f.authorized_at
    and (v.valid_to is null or f.authorized_at < v.valid_to)
where f.transaction_date <= {{ last_landing_day() }} - interval '{{ landed_window_days() }}' day
    and (v.status is null or v.status <> 'active')
