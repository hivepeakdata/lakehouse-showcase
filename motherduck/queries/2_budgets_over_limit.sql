-- Monthly budgets that overspent in the latest complete month, worst first, with the account's
-- name from the account dimension.
WITH latest AS (
    SELECT max(period_start) AS p
    FROM lhs_gold.mart_budget_period_spend
    WHERE period = 'monthly'
      AND period_end < (SELECT max(transaction_date) FROM lhs_gold.fct_transactions)
)
SELECT
    a.account_name,
    b.budget_name,
    b.period_start,
    b.budget_amount,
    b.approved_spend,
    b.approved_spend - b.budget_amount AS over_by
FROM lhs_gold.mart_budget_period_spend AS b
JOIN latest ON b.period_start = latest.p
JOIN lhs_gold.dim_account AS a ON a.account_key = b.account_key
WHERE b.period = 'monthly'
  AND b.approved_spend > b.budget_amount
ORDER BY over_by DESC, a.account_name, b.budget_name
LIMIT 20
