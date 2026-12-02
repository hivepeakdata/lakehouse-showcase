-- Approved spend by merchant category over the last six complete months, with each category's
-- share of its month. Reads the gold mart (one row per account, month and category).
WITH last_month AS (
    SELECT max(month) AS m FROM lhs_gold.mart_account_monthly_spend
)
SELECT
    s.month,
    s.merchant_category,
    sum(s.approved_spend) AS approved_spend,
    round(100 * cast(sum(s.approved_spend) AS double)
          / cast(sum(sum(s.approved_spend)) OVER (PARTITION BY s.month) AS double), 1) AS pct_of_month
FROM lhs_gold.mart_account_monthly_spend AS s
CROSS JOIN last_month
WHERE s.month < last_month.m
  AND s.month >= last_month.m - INTERVAL '6' MONTH
GROUP BY s.month, s.merchant_category
ORDER BY s.month, approved_spend DESC, s.merchant_category
