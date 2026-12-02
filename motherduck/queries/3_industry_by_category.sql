-- Cleared purchases over the last 90 days by the account's industry (NAICS sector) and the
-- merchant's category: a join of the transaction fact with two dimensions.
WITH recent AS (
    SELECT account_key, merchant_key, amount
    FROM lhs_gold.fct_transactions
    WHERE type = 'purchase'
      AND status = 'cleared'
      AND transaction_date > (SELECT max(transaction_date) FROM lhs_gold.fct_transactions)
                             - INTERVAL '90' DAY
)
SELECT
    substr(a.industry_naics, 1, 2) AS naics_sector,
    m.merchant_category,
    count(*) AS purchases,
    count(DISTINCT r.merchant_key) AS merchants,
    sum(r.amount) AS spend
FROM recent AS r
JOIN lhs_gold.dim_account AS a ON a.account_key = r.account_key
JOIN lhs_gold.dim_merchant AS m ON m.merchant_key = r.merchant_key
GROUP BY substr(a.industry_naics, 1, 2), m.merchant_category
ORDER BY spend DESC, naics_sector, m.merchant_category
LIMIT 15
