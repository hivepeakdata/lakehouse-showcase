# ADR 0006: Size limits from each account's expected spend

- Status: Accepted
- Date: 2026-11-11

## Context

ADR 0005 makes `transactions.status` an outcome: a purchase is canceled only if it breaks its
budget's or card's period limit. Slice 4 calibration then showed the outcome depends mostly on how
limits compare with each account's purchase volume, and the two were drawn independently:

- `credit_limit`, budget `amount` and card `spend_limit` were each lognormal draws, later multiplied
  by an employee-band factor (`band_limit_factor`).
- Purchase volume is `intensity x band_factor x industry_factor`, where `intensity` is lognormal
  from 2 to 400 purchases a month (sigma 0.9), drawn per account and unrelated to any limit.

So an account's limits and its spend could differ by more than 10x either way. At scale 0.05,
after fixing the period mismatches, 10 of 508 accounts produced ~70% of all cancels and 395 had
none. The aggregate share (6.5%) described those few accounts, not the population, and the band
factor could not help because the spread is within bands.

Real issuers underwrite a credit limit from the business's expected spend (cash balance, revenue,
past card spend), and admins set budgets and card limits as parts of that limit.

## Decision

1. **Intensity is drawn when the account is created**, by `accounts.create` through a small
   `generators/spend.py` module, and kept in `world.txn_accounts` as before. `transactions.create`
   only reads it. The spec's `transactions.volume.rate` stays where it is: it describes purchases.
2. **`credit_limit` = expected monthly spend x `credit_headroom`**, rounded and clipped to the
   spec's bounds. Expected monthly spend = monthly purchase rate (intensity x band x industry
   factors) x expected purchase amount. The expected amount is computed from the spec, not
   sampled: the Zipf-weighted mean of the category medians times `exp(sigma^2 / 2)` (the
   lognormal mean). `credit_headroom` is lognormal, so some accounts are tight and some loose.
3. **Budget monthly amount = expected monthly spend x `budgets.params.spend_headroom`**, capped at
   the credit limit, then x the period factor (ADR 0005 calibration).
4. **Card `spend_limit` = expected monthly spend x `cards.params.spend_headroom`**, capped at the
   budget's monthly amount, then x the budget's period factor; null for 40% of cards as before.
   Each budget or card is sized as if it might carry the account's whole spend: purchases go to a
   card picked uniformly among the account's usable cards, so in a one-card account it does.
5. **`band_limit_factor` is removed.** Size now enters through purchase volume, which already
   scales with band and industry.
6. **The budget and card headrooms are the calibration knobs** for the canceled share
   (`credit_headroom` mostly matters through the budget cap). With medians 1.4 (budgets) and 1.1
   (cards), 4.1% of transactions are canceled at scale 0.05, the spec's original 4% target.

## Alternatives considered

- **Keep band scaling and restate the target.** What slice 4 did first. Cheap, but the dataset has
  accounts canceling most of their purchases, which looks like a bug in gold and is hard to defend.
- **Draw intensity from the credit limit** (the reverse direction). Equivalent statistically, but
  purchase volume is the quantity the spec's volumes and row counts are built on, so it should stay
  the primary draw.
- **Size limits from realized spend** (a rolling window of past purchases). More realistic for
  credit increases, but it couples accounts to transactions history and makes the first months
  arbitrary. Expected spend is known at creation and needs no history.
- **Budgets and cards as uniform shares of their parent limit** (budget = credit x U(0.25, 1),
  card = budget x U(0.2, 1)). Tried first. The product of two shares put some card limits at ~5%
  of the credit limit, and in a one-card account all spend goes through that card, so those
  accounts still canceled most purchases (top 10 accounts: 48% of cancels, five accounts over
  50% canceled).
- **Budget amounts from the spend routed to that budget.** A budget's share of spend changes as
  cards come and go, so it would have to be recomputed; sizing from the account's expected spend
  is simpler to state.

## Consequences

- Limits are now in proportion to purchase volume, so cancels come from timing and variance
  (a busy month, a large purchase, several cards on one budget), not from a mismatch fixed at
  account creation. At scale 0.05 the top 10 of 509 accounts hold 35% of cancels (was ~70%), one
  account cancels more than half its purchases (was four), and the correlation of log credit
  limit with log actual monthly spend is 0.89 (was 0.38).
- `accounts.create` depends on the merchants table and the transactions params (through
  `spend.py`). Merchants are generated first and never change, so this adds no ordering problem.
- `credit_limit`, budget `amount` and card `spend_limit` lose their column `distribution`s in the
  spec; their notes and params describe how they are derived. Tests check bounds, rounding and
  caps, and a slice 4 test checks that credit limits track actual spend.
- Changing intensity or purchase-amount params now moves limits too, so the canceled share is
  less sensitive to them than before; changing a headroom moves it a lot (median 2.0/1.5 gave
  1.3%, 1.3/1.0 gave 5.5%).
- Credit increases still multiply the limit, capped at `credit_limit_max`, so older accounts drift
  toward more headroom. Their existing budgets and cards keep their amounts.
