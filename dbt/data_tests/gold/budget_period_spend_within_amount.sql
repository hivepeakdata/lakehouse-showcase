-- Approved period spend never exceeds the budget's amount (spec: transactions rules, ADR 0005).
-- In a period that ended more than settled_window_days ago, every purchase has its final status
-- in silver, so approved spend must be within the amount. In a later period a purchase still
-- pending may yet be canceled, so only cleared spend, which is part of approved spend, is held
-- to it.
select budget_key, period_start, period_end, budget_amount, approved_spend, cleared_spend
from {{ ref('mart_budget_period_spend') }}
where cleared_spend > budget_amount
    or (period_end < {{ last_landing_day() }} - interval '{{ settled_window_days() }}' day
        and approved_spend > budget_amount)
