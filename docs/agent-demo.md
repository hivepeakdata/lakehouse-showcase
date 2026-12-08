# Agent demo: three questions through Claude Code (2026-12-08)

Phase 4 slice 3's recorded demo ([design](phase4-design.md), "As built: slice 3"). A fresh
Claude Code session in this repo loaded the `lhs-agent` MCP server from `.mcp.json` (run as the
`lhs-agent` role, read-only on masked `lhs_gold`, ADR 0045). It was asked three questions, told
to use only the server's four tools, and told to report each answer with the SQL it ran.

What it did: `list_tables`, `list_metrics`, `describe_table` on `fct_transactions`,
`mart_budget_period_spend` and `dim_budget`, then 5 `run_query` calls. Those scanned
3.9 MB in all, the largest 1.6 MB, against the workgroup's 200 MiB cutoff.

**Cost:** Athena bills each query at least 10 MB, so 5 × 10 MB at $5 per TB is under a tenth of
a cent. The model was Claude Code's own (Opus 5.5 on the owner's subscription), not Bedrock: the
account's Bedrock quota for the model is 0 (design, finding 7), so `agent ask` could not run.
Bedrock model spend: $0.

**A check on question 1:** November's total, $3,552,363.05, is the same in question 2's
denominator, and the session computed it the way slice 2's `spend` metric defines it
(non-canceled purchases less non-canceled refunds).

**Something it found:** six budget periods, all still open, have approved spend over their
limit, each with pending spend. The simulator cancels a purchase that would take a budget past
its limit. Whether pending purchases are meant to slip through is a question for the simulator,
and is not followed up here.

The session's final answer, as it wrote it:

---

I answered all three questions using only the `lhs-agent` MCP tools, in 5 `run_query` calls. I wrote no files and made no commits. The data runs to 2026-12-07.

Before querying I called `list_tables`, `list_metrics`, and `describe_table` on `fct_transactions`, `mart_budget_period_spend` and `dim_budget`.

## 1. Total spend per month, June to November 2026

| Month | Spend (net) | Purchases (gross) | Refunds |
|---|---|---|---|
| 2026-06 | $3,246,774.60 | $3,336,379.36 | $89,604.76 |
| 2026-07 | $3,572,926.64 | $3,663,563.57 | $90,636.93 |
| 2026-08 | $2,849,285.88 | $2,955,654.39 | $106,368.51 |
| 2026-09 | $3,172,680.63 | $3,275,190.95 | $102,510.32 |
| 2026-10 | $3,608,337.23 | $3,709,868.70 | $101,531.47 |
| 2026-11 | $3,552,363.05 | $3,682,405.38 | $130,042.33 |

**How:** "Spend" follows the semantic layer's `spend` metric. That is net spend: purchases that weren't canceled, minus refunds that weren't canceled, summed on `amount` in `lhs_gold.fct_transactions` and grouped by the month of `transaction_date`. I added the `purchases` and `refunds` metrics alongside for context. All transactions count, including those whose merchant or other parent is the unknown member, because they are still real spend.

```sql
SELECT date_trunc('month', transaction_date) AS month,
       sum(CASE WHEN status <> 'canceled' THEN amount ELSE 0 END) AS spend,
       sum(CASE WHEN type = 'purchase' AND status <> 'canceled' THEN amount ELSE 0 END) AS purchases,
       sum(CASE WHEN type = 'refund' AND status <> 'canceled' THEN -amount ELSE 0 END) AS refunds,
       count(*) AS rows_in_month,
       max(transaction_date) AS last_date
FROM lhs_gold.fct_transactions
WHERE transaction_date >= DATE '2026-06-01' AND transaction_date < DATE '2026-12-01'
GROUP BY 1
ORDER BY 1
```
`bytes_scanned`: 675,421

## 2. Top three merchant categories in November 2026

| Rank | Category | Spend | Share of November total ($3,552,363.05) |
|---|---|---|---|
| 1 | professional_services | $748,737.46 | 21.08% |
| 2 | air_travel | $635,808.19 | 17.90% |
| 3 | lodging | $496,402.94 | 13.97% |

Advertising was a close fourth at $488,291.13 (13.75%).

**How:** This is the `spend` metric (net) grouped by `merchant_category` on `fct_transactions`, and each share is that category's spend over the month's total. The total matches November in question 1. November had no `unknown` category, so nothing had to be excluded.

```sql
WITH by_category AS (
  SELECT merchant_category,
         sum(CASE WHEN status <> 'canceled' THEN amount ELSE 0 END) AS spend
  FROM lhs_gold.fct_transactions
  WHERE transaction_date >= DATE '2026-11-01' AND transaction_date < DATE '2026-12-01'
  GROUP BY merchant_category
)
SELECT merchant_category,
       spend,
       sum(spend) OVER () AS month_total,
       round(100.0 * spend / sum(spend) OVER (), 2) AS share_pct,
       rank() OVER (ORDER BY spend DESC) AS spend_rank
FROM by_category
ORDER BY spend DESC
```
`bytes_scanned`: 113,367

## 3. Budgets over their limit in their most recent complete period

**None.** The count is 0 for every period type:

| Period type | Most recent complete period | Budgets | With spend in that period | Over limit |
|---|---|---|---|---|
| monthly | Nov 2026 | 1,477 | 526 | 0 |
| quarterly | Q3 2026 (Jul–Sep) | 324 | 125 | 0 |
| annual | 2025 | 122 | 63 | 0 |
| one_time | its own window, if it ended by 2026-12-07 | 374 | 161 | 0 |

The budget counts come from the first budget query, which left out budgets created after their period began. The final query dropped that filter and still found 0 over limit.

Several budgets came within cents of their limit and had purchases canceled along the way. Two per type:

| Budget | Type | Period | Spent of limit | Remaining | Purchases canceled |
|---|---|---|---|---|---|
| Equipment | annual | 2025 | $313,199.34 of $313,200 | $0.66 | 169 |
| Meals & Entertainment | annual | 2025 | $182,397.11 of $182,400 | $2.89 | 74 |
| Meals & Entertainment | monthly | Nov 2026 | $3,299.67 of $3,300 | $0.33 | 8 |
| Marketing | monthly | Nov 2026 | $37,594.53 of $37,600 | $5.47 | 43 |
| Office | quarterly | Q3 2026 | $92,098.57 of $92,100 | $1.43 | 105 |
| Fleet | quarterly | Q3 2026 | $45,738.30 of $45,750 | $11.70 | 38 |
| Fleet | one_time | 2025-03-30 to 05-21 | $23,396.07 of $23,400 | $3.93 | 53 |
| Subscriptions | one_time | 2023-08-21 to 10-30 | $5,499.01 of $5,500 | $0.99 | 17 |

**How:** I worked out each real budget's last complete period from `dim_budget`, based on the latest data date, leaving out the unknown member. I joined that to `mart_budget_period_spend` and counted periods where `approved_spend > budget_amount`. That follows the metric definitions: budget spend is purchases that weren't canceled, refunds are not netted, and a period with no transactions has no row, so it can't be over. The result is what you'd expect from the rule that a purchase is canceled if it would take a budget past its limit.

**Worth checking:** 6 of the 18,107 budget-periods in the mart are over their limit, all in periods still open:
- annual 2026: Fleet and Events
- Q4 2026: Professional Services, Events, and Meals & Entertainment
- December 2026: Facilities, $1,077.53 against $850

Each has pending spend. This might be a gap in how the simulator enforces the limit, or a known effect of pending purchases; I didn't investigate it. That listing is from a 5th query, run after the final one below (185,825 bytes).

```sql
WITH cutoff AS (
  SELECT max(transaction_date) AS last_day FROM lhs_gold.fct_transactions
),
last_complete AS (
  SELECT b.budget_key, b.period,
         CASE b.period
           WHEN 'monthly'   THEN date_add('month',   -1, date_trunc('month',   c.last_day + INTERVAL '1' DAY))
           WHEN 'quarterly' THEN date_add('quarter', -1, date_trunc('quarter', c.last_day + INTERVAL '1' DAY))
           WHEN 'annual'    THEN date_add('year',    -1, date_trunc('year',    c.last_day + INTERVAL '1' DAY))
           WHEN 'one_time'  THEN CASE WHEN b.end_date <= c.last_day THEN b.start_date END
         END AS period_start
  FROM lhs_gold.dim_budget b CROSS JOIN cutoff c
  WHERE NOT b.is_unknown_member
),
ranked AS (
  SELECT m.period, m.budget_name, m.period_start, m.period_end, m.budget_amount,
         m.approved_spend, m.remaining_amount, m.canceled_count,
         CAST(m.approved_spend AS double) / CAST(m.budget_amount AS double) AS utilization,
         row_number() OVER (PARTITION BY m.period ORDER BY CAST(m.approved_spend AS double) / CAST(m.budget_amount AS double) DESC) AS rn
  FROM lhs_gold.mart_budget_period_spend m
  JOIN last_complete l ON l.budget_key = m.budget_key AND l.period_start = m.period_start
)
SELECT period, budget_name, period_start, period_end, budget_amount, approved_spend,
       remaining_amount, canceled_count, round(utilization, 4) AS utilization,
       (SELECT count_if(approved_spend > budget_amount) FROM lhs_gold.mart_budget_period_spend) AS over_limit_any_period,
       (SELECT count(*) FROM lhs_gold.mart_budget_period_spend) AS budget_periods_total,
       (SELECT count_if(approved_spend > budget_amount) FROM ranked) AS over_limit_last_complete
FROM ranked
WHERE rn <= 2
ORDER BY period, rn
```
`bytes_scanned`: 1,647,010

The per-type counts in the first table come from an earlier query that scanned 1,285,699 bytes.

**Total `run_query` calls: 5** (one for Q1, one for Q2, three for Q3). The largest scanned about 1.6 MB, well under the 200 MiB cutoff. The server added `LIMIT 1000` to every query.
