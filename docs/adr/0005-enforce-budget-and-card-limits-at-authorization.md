# ADR 0005: Enforce budget and card limits at authorization

- Status: Accepted
- Date: 2026-11-10

## Context

Slice 4 adds `transactions`. The spec says a purchase is canceled if it would push budget spend
past `budget.amount` or exceed `card.spend_limit`, and invariant 8 says canceled purchases explain
any would-be overspend. Slice 3 left the meaning of those limits open:

- `budgets.amount` is "limit per period", but nothing said when a period starts.
- `cards.spend_limit` had no window: per transaction, per period, or for the card's life.
- Nothing said what counts as spend: pending purchases, refunds, canceled attempts.

The old spec also canceled ~4% of purchases at random. Two cancel mechanisms make the final
`canceled` share hard to explain, so random cancellations are dropped: every canceled purchase is
a limit breach.

The check is order-dependent: whether a purchase fits depends on every earlier approved purchase in
the period. Generators are vectorized per day, so a purchase-by-purchase loop is out.

## Decision

1. **Calendar periods in UTC.** Monthly, quarterly and annual budgets reset on the first of the
   month, quarter and year. A one-time budget has a single period, `start_date` to `end_date`. A
   budget's first, partial period gets the full amount. (Local time zones are out of scope; when
   they come in, periods move to the account's zone.)
2. **`spend_limit` is per period of the card's budget.** It resets when the budget resets. Null
   means only the budget applies.
3. **Spend = purchases that were not canceled, pending or cleared, by `authorized_at`.** Pending
   counts because the money is committed at authorization. Refunds do not give budget back: they
   are rare, arrive weeks later, and netting them would let a refund approve a purchase in a
   later period.
4. **Decide at authorization, settle later.** The generator decides at insert time whether a
   purchase breaks a limit. A breaking purchase is inserted `pending` and canceled 1-2 days later;
   the rest clear in 1-3 days. So every transaction has an insert and one update, and both outcomes
   show up as status changes in bronze.
5. **Within a day, count every attempt.** Each day the purchases of one budget (and of one card) are
   sorted by `authorized_at`. A purchase is approved if the period spend before the day, plus every
   earlier attempt that day (approved or not), plus itself, stays within the limit. That is two
   cumulative sums per day, fully vectorized.
   - This is conservative: once an attempt breaks the limit, a smaller purchase later that day is
     also canceled even if it would have fit. Overspend is impossible. The next day starts from
     approved spend only, so the over-canceling never lasts past a day.
6. **Spend lives in the World, not in the transactions table.** `World.period_spend` holds approved
   cents per (budget, period) and per (card, period), incremented at authorization and pruned once
   a period ends. Cleared and canceled transactions are terminal, so the World drops them from
   memory after they are emitted and keeps only pending ones. Slice 5 saves `period_spend`.

## Alternatives considered

- **Exact sequential check.** Loop over each day's purchases per budget, or iterate the cumulative
  sum until no more purchases are canceled. Exact, but either slow or hard to explain, and the
  difference is a handful of purchases a day.
- **Per-transaction `spend_limit`.** Simplest to enforce, but with a median transaction of ~$45
  against a median limit of $1,000 it would almost never bind. It also isn't how corporate card
  limits are usually set.
- **Anniversary periods** (from `start_date`). Avoids the partial first period, but silver models
  and analysts would have to compute a period per budget. Calendar periods are what finance teams
  report on.
- **Decline at authorization (no row).** Realistic for real card networks, but the lakehouse would
  lose the canceled rows that invariant 8 relies on and the pending → canceled updates.
- **Recompute spend from the transactions frame every day.** No new state, but it keeps every
  transaction in memory (9M at scale 1, far more at scale 100) and rescans it daily.

## Consequences

- `transactions.status` is an outcome. The share of `canceled` depends on how budgets, card limits
  and purchase amounts compare. Card limits will probably dominate: a median $1,000 monthly limit
  against roughly $1,500 of monthly spend per card means many limited cards hit their limit. Slice 4
  calibrates against the spec's 4% target, moving `spend_limit` or amount distributions in the spec,
  or restates the target as slice 3 did.
- Silver can rebuild period spend from cleared and pending purchases and check that no budget or
  card ever goes over, which is a good data-quality test to demo.
- `transactions.advance` touches only pending transactions and reads nothing but their own
  resolution date, so it shares no columns with any deriver (ADR 0003) and needs no cascade
  (ADR 0004). A transaction authorized before its card or account ends still settles.

## Outcome of slice 4 calibration

The prediction that limits would cancel more than 4% held, and was much larger: 68% at first.
Spec changes brought it down: budget `amount` is multiplied by a per-period factor (a quarterly
budget would otherwise be limited to one month of spend), and credit limits, budget amounts and
card limits were first multiplied by an employee-band factor (large accounts spend far more). The budget's credit-limit cap was then scaled by the same period factor, because a credit
limit is revolving (per month) and an annual budget is a twelve-month total, and so was the card
`spend_limit`, because rule 2 applies it per budget period. That left 6.7% canceled, mostly in a
few high-volume accounts, because limits were not tied to each account's purchase volume.
[ADR 0006](0006-size-limits-from-expected-spend.md) sizes all three limits from the account's
expected spend instead (and removes the band factor). About 4.1% of transactions are canceled at
scale 0.05, so the spec keeps its original 4% target. Details in "Slice 4 notes" in `docs/simulator-design.md`.
