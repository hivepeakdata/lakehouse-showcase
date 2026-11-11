# Simulator design

Status: slices 1-3 implemented (see below); slice 4 planned; slices 5-6 pending
Spec: [`simulator/config/platforms.yml`](../simulator/config/platforms.yml)

## Purpose

Produce expense-management source data that is realistic enough to make the lakehouse do real
work: incremental loads, deduplication, late-arriving records, status changes over time, schema
drift and cross-table consistency checks. The same simulator later drives the streaming path
(phase 2) by publishing transaction events to Kafka instead of writing parquet.

## Core decisions

1. **Simulate events over time, don't dump snapshots.** A simulated clock steps one day at a time.
   Each day, entities are created and change state, and the day's inserts and updates are emitted
   as one batch per table. See [ADR 0001](adr/0001-simulate-events-not-snapshots.md).
2. **Clean truth first, corruption second.** Generators produce a correct world. A separate
   corruption step damages only the emitted files (duplicates, late arrivals, nulls, noise,
   schema drift). The clean truth is written to `truth/` so silver models can be tested against it.
3. **The YAML is the contract; Python is the behavior.** `platforms.yml` holds schema, keys, volumes
   and distributions, validated by `config.py`. Cross-table rules and lifecycles are implemented in
   generator code, and every rule has an invariant test.
4. **Deterministic.** One seed and an explicit `as_of_date` reproduce the same output exactly.
   Each generator call gets its own `numpy.random.Generator` keyed by (seed, table, day), so adding
   a table or extending `as_of` doesn't change existing output. See
   [ADR 0002](adr/0002-keyed-rng-per-table-and-day.md).
5. **Vectorized.** Draw distributions with numpy in batches. Use Faker only to build name pools up
   front (company names, first/last names, merchant long tail), then sample from the pools.

## Architecture

```
config/platforms.yml ──► config.py (pydantic) ──► Spec
                                                   │
                     ┌─────────────────────────────┘
                     ▼
              World (in-memory state: polars DataFrames per table + generator state)
                     │
     for each day ───┤  1. per table in generation_order: advance existing entities
                     │     (pending → cleared, accounts close, ...), then create new ones
                     │  2. derive: per table, columns that follow from other tables' final
                     │     state (users.is_active), see ADR 0003
                     │  3. emit every table's batch (inserts + updates)
                     ▼
              Emitter ──► truth/<table>/dt=YYYY-MM-DD/      (clean)
                     └──► Corruptor ──► output/landing/...  (what bronze sees)
```

Suggested modules under `src/expense_sim/`:

| Module | Responsibility |
|---|---|
| `config.py` | Load and validate the spec (done) |
| `rng.py` | Seeded generator tree; distribution samplers driven by spec `Distribution` objects |
| `pools.py` | Name pools, merchant seed list, MCC-by-category map (distributions live in the spec) |
| `world.py` | `World` state: one current-state frame per table (`insert`, `update`, `table_frame`; no history in memory) plus small cross-day state; save/load for the `day` command in slice 5 |
| `generators/children.py` | Shared by `budgets` and `cards`: queue of delayed children, due items, weighted pick of a member or budget per account, creation times |
| `generators/<table>.py` | One module per table: `create(world, day, rng)` (inserts), optional `advance(world, day, rng)` (updates) and optional `derive(world, day, changes)` (derived columns, no rng); registered in `generators/__init__.py` as `CREATORS`, `ADVANCERS`, `DERIVERS` |
| `simulate.py` | The daily loop in three phases (advance + create, derive, emit); `merge_derived` keeps one row per key per batch |
| `emit.py` | Write partitioned parquet with metadata columns, splitting at `max_rows_per_file` |
| `corrupt.py` | Apply the `corruption` section to emitted batches |
| `cli.py` | `validate`, `backfill`, `day` (skeleton done) |

## Volumes and scale

- `base_rows` volumes are multiplied by `--scale`; `per_parent` and `rate` volumes are per parent
  row, so they follow their parent automatically. `merchants` is `scaled: false`.
- Scale 1 targets about 10k entities, 10k accounts, 20k users, 23k cards and 9M transactions over
  2020-01-01 to as_of_date (~245k account-months at ~37 purchases each).
- The spec stays realistic (per-account rates); `--scale` alone sets the volume for each use:

  | Use | Scale | Roughly |
  |---|---|---|
  | Simulator tests | 0.01 | 100 accounts, 90k transactions |
  | Building the AWS stack (Terraform, Spark bronze, dbt, Airflow) | 0.1 | 1k accounts, 900k transactions, ~100 MB |
  | Showcase run and demos | 1 | 10k accounts, 9M transactions, ~1 GB |
  | Showing Spark at scale (one-off) | 10 | 90M transactions |

  Scale 0.1 is the default for upstream work: big enough that partitioning, incremental merges
  and data-quality tests do real work, small enough that a run is quick and cheap. At these sizes
  AWS cost is compute time (Spark jobs, warehouses, Kafka brokers), not storage, so keep clusters
  and warehouses on auto-stop rather than shrinking the data. Scale 100 (~900M rows) is not a
  goal: the simulator holds the world in memory and would need chunked writes first.
- The number of days costs more than the number of rows upstream: a backfill from 2020 is ~2,500
  daily partitions per table (small files for Spark and Iceberg, one Airflow run per day). Load
  history in one bulk job and run daily after that. For quick iterations, `--start` a later date
  (e.g. 2024-01-01): the world starts empty that day and signups follow the same anchored growth
  curve, so it has only the accounts created since, and far fewer rows.
- Account signups grow over time (e.g. exponential with a monthly growth rate of a few percent), so
  accounts and transaction volume skew recent, like a real growing product.
- Transaction volume per account per month = the account's intensity (drawn once from the rate
  distribution) × employee-band factor × industry factor × weekday curve (weekends ~30% of
  weekdays) × mild seasonality (December and August dips). No intra-day curve.

## Output layout

```
output/landing/expense_product/<table>/dt=YYYY-MM-DD/part-00000.parquet
truth/expense_product/<table>/dt=YYYY-MM-DD/part-00000.parquet
output/state/                     # World snapshot after the last simulated day
```

Every emitted row carries `_op` (insert|update), `_extracted_at` and `_batch_id`. A row is emitted
on the day it is created (`insert`) and again on any day one of its columns changes (`update`, full
row). Days with no changes for a table produce no file for that table.

## Invariants (each becomes a test against truth/)

1. Primary keys are unique per table in the final state.
2. Every foreign key resolves.
3. `transactions`: account_id = card.account_id = budget.account_id; budget_id = card.budget_id;
   user_id = card.cardholder_user_id.
4. No transaction is `pending` with authorized_at more than 7 days before as_of_date.
5. No child activity after the account's closed_at; no transactions authorized while an account is
   suspended. Settling a transaction authorized earlier (clearing or canceling) is not activity.
6. Every account has at least one admin membership; (account_id, user_id) is unique.
7. Child created_at >= parent created_at (membership vs user and account, card vs budget and membership).
8. Budget amount <= account credit_limit; approved period spend never exceeds the budget amount or
   the card's spend_limit, and every canceled purchase broke one of them at authorization
   ([ADR 0005](adr/0005-enforce-budget-and-card-limits-at-authorization.md)).
9. Every account that is active at as_of_date and has had an active card for 30 days has at least
   one transaction (guaranteed by a forced first purchase, `first_purchase_within_days`).
10. Same seed + same as_of_date ⇒ byte-identical truth output (determinism test at small scale).
11. An `update` row's `updated_at` falls on its batch day and is later than the previous version's;
    if `status` changed, `status_changed_at` obeys the same two rules. (Checked by
    `tests/invariants.py`; first exercised on slice 1's fake `advance`, applies to every
    lifecycle from slice 2.)
12. Cards: `canceled_at` is set iff status = canceled, and a canceled card never changes again. No
    card is active or frozen after its account's closed_at, its cardholder's membership
    removed_at or its budget's archival; a cascaded cancellation's `canceled_at` is that event's
    time ([ADR 0004](adr/0004-cascade-account-closure-to-cards-only.md)).
13. Budgets: the owner and every cardholder are active members of the account when the budget or
    card is created; (account_id, name) is unique; end_date is set iff period = one_time; budgets
    and cards are created only while their account is active, and cards only against
    non-archived budgets.

## Build slices

Implement and verify one slice at a time. After each: run at `--scale 0.01`, run tests, profile the
output (row counts, distributions, null rates) in DuckDB, then review.

| Slice | Scope | Done when |
|---|---|---|
| 1 ✅ | `rng.py`, `pools.py`, `merchants`, `business_entities`, `accounts` (creation only), `emit.py`, `backfill` | Parquet written per day; invariants 1, 2, 10 pass; credit_limit and signup curves look right |
| 2 ✅ | `users`, `account_user_memberships`, account lifecycle (`advance`), derived `users.is_active` ([ADR 0003](adr/0003-derive-cross-table-updates-at-end-of-day.md)), `_op` change tracking | Invariants 5 (accounts part), 6, 7 pass; status changes are emitted as `update` rows with the new full row; invariant 11 passes on real lifecycle data |
| 3 ✅ | `budgets`, `cards` (creation, lifecycle, expiry and reissue), derived card cancellations ([ADR 0004](adr/0004-cascade-account-closure-to-cards-only.md)) | Invariants 7, 8 (budget part), 11, 12, 13 pass; the cascade deriver has a recompute-and-compare test (ADR 0003 rule 5); final card status mix is within tolerance of the spec |
| 4 | `transactions` creation, limit enforcement ([ADR 0005](adr/0005-enforce-budget-and-card-limits-at-authorization.md)), pending → cleared/canceled lifecycle, refunds | Invariants 3, 4, 5 (transactions part), 8, 9, 11 pass; updates emitted on the settlement day; status, type and volume within tolerance of the spec |
| 5 | `world.py` save/load + `day` command | `backfill` to D then `day` D+1 equals `backfill` to D+1 |
| 6 | `corrupt.py` | Each corruption rate is within tolerance of the spec; truth/ is untouched |

### Slice 1 notes

- Generator interface (agreed before slice 2): `create` returns new rows, `advance` returns full
  updated rows; `advance` uses its own random key so adding it never changes `create` output.
  Change tracking is by construction, not by diffing: rows from `advance` are `update`, rows
  from `create` are `insert`. This is why it lands in slice 2, the first slice with updates.
- `World` keeps one current-state frame per table, updated by `insert`/`update`, so `table_frame`
  is O(1) and memory holds one copy of the data (the parquet files are the history). `update`
  rejects unknown or repeated keys. The loop conforms `advance` output to the spec schema.
- Constants and distributions live in the spec: `Table.params` for generator constants (formed-date
  floor, name mix, suffix weights, shorten rate, merchant age), validated per table in `config.py`
  (unknown or missing keys, ranges, weights summing to 1) so `sim validate` catches typos, column distributions for state,
  and the `scaled` flag for volumes. Only name pools and the MCC map stay in `pools.py`.

- Accounts are all created `active`; the spec's final-status mix applies once lifecycle exists (slice 2).
- Entities and their first account are created on the same day. Extra accounts (spec `per_parent`
  with `delay_days`) are queued in `World.pending_accounts` and created when due.
- Signup growth is the spec's `growth` (3%/month, anchored so scale 1 yields ~10k entities by
  2026-11-01), independent of `as_of`. Scale 1 gives about 10.0k entities and 10.1k accounts.
- Merchants are emitted once, on `start_date`, with `created_at` up to five years earlier.
- `backfill` writes landing files to `<out>/landing` and the clean truth to `--truth` (default
  `truth/`). It deletes the previous output for the platform in both roots first.

### Slice 2 notes

- The daily loop has three phases (ADR 0003): `advance` + `create` per table, then `derive`, then
  emit. `derive` gets `changes`, a `TableChanges(inserted, updated)` per table holding today's
  full rows (not just keys: the `users` deriver needs the memberships' `user_id`). Saved world
  state moved to slice 5, which already owns `world.py` save/load; the one piece of new
  cross-day state, `World.suspension_returns`, is part of what it must save.
- Account lifecycle uses daily hazards from `accounts.params`, so the spec's final status mix is
  an outcome, not a draw: at scale 0.2 it comes out around 10% closed, 3% suspended. An account
  has at most one event a day (close beats suspend beats return beats credit increase). A
  suspension returns by itself 70% of the time, after 1-30 days (queued in `suspension_returns`);
  the rest stay suspended until the account closes. Credit increases (x1.25-2.0, rounded to
  $1,000, capped at $250k) apply to active accounts older than 183 days.
- Users arrive with their account (team size = Poisson(mean x band factor) + 1, band factors in
  `users.params` keep the overall mean near 2). Emails are `first.last@<account slug>.com`, made
  unique with a numeric suffix, no randomness. A user's home account is carried to the memberships
  generator in `World.new_user_homes` (per-day scratch) since `users` has no account column.
- An account's first user is its admin, which guarantees invariant 6 at creation; the other
  roles follow the spec's distribution. The spec's 15% admin share therefore applies to everyone
  but the first user (about 55% of all memberships are admins, because accounts have ~2 users).
- Memberships are removed at ~10%/year, never the last active admin, and never in a closed
  account: closing is not child activity, so a closed account's memberships stay as they were
  (this keeps invariant 5). `users.is_active` is derived as "has an active membership in an
  account that isn't closed", so a membership removal or the closure of the user's last open
  account makes the user inactive, timestamped at that event. Cascading the closure into
  `removed_at` instead was rejected: it would make `removed_at` partly derived and
  `is_active` derived from it, which ADR 0003 rule 4 forbids.
- ~0.5% of new users also join a second account that was created on an earlier day and is not
  closed.
- Scale 1 (as of 2026-11-01) takes about 45 s for the tables built so far, mostly writing small
  daily files.

### Slice 3 notes

Spec: `budgets` and `cards` in `platforms.yml` (params, lifecycle, rules). Decisions in
[ADR 0004](adr/0004-cascade-account-closure-to-cards-only.md).

- **Delayed children.** Budgets and cards use `per_parent.delay_days` like accounts do: the first
  is created with its account, the rest are queued. `World.pending_accounts` became one queue per
  table, `World.pending[table]`, with the same `<=` rule so an overdue item isn't lost. Due items
  wait while the account is suspended and are dropped once it is closed (`children.take_ready`).
  An item with nothing to attach to yet (every budget archived, so no card can be issued) is put
  back in the queue. Slice 5 must save `pending`, `card_unfreezes` and nothing else new.
- **Choosing people and budgets.** Owners and cardholders are drawn from the account's active
  memberships (current-state frame, sorted by id) with the role weights renormalized over the
  roles present, and uniformly within a role. A card's budget is uniform over the account's
  non-archived budgets. One vectorized helper, `children.pick_one`, does both with a cumulative
  weight per account.
- **Creation times** are uniform between the latest of the day's start, the account's last
  change, the parent budget's creation and the member's membership creation, and the day's end.
  A child therefore never precedes the state it depends on, and an account reactivated today is
  active at the moment its children appear (invariants 7 and 13).
- **Amounts.** Budget amount = min(draw, account credit_limit); card spend_limit = min(draw,
  budget amount), null for 40% of cards. Both caps are multiples of 50, so `round_to` still holds.
- **Budget lifecycle.** One-time budgets archive the day after `end_date` (`>`, so a skipped day
  isn't stranded), recurring budgets at a daily hazard, at a random time that day. Budgets of a
  closed account are skipped: closing leaves them as they were (ADR 0004), which also keeps
  "no child activity after closed_at".
- **Card lifecycle (`cards.advance`).** Freeze, unfreeze (queued in `World.card_unfreezes`, like
  suspension returns), cancel by type, expiry. Expiry beats the hazards on the same day. A
  physical card is replaced at expiry only if its account is active then; the replacement is
  handed to `cards.create` through `World.card_reissues` (per-day scratch) and issued at the same
  moment as the cancellation. `advance` skips every card the cascade owns (ADR 0004, decision 4).
- **Cascade (`cards.derive`).** Cancels active or frozen cards whose account closed, whose
  cardholder's membership was removed or whose budget was archived today, using `changes`.
  `canceled_at = updated_at =` the earliest of the day's triggering events.
- **Invariant 11 for cards.** Cards have no `status_changed_at`: `assert_update_timestamps(...,
  status_col=None)`, plus a separate check that a canceling update has `canceled_at == updated_at`.
- **Calibration.** The spec's card status mix is an outcome. The first target (72% active, 3%
  frozen, 25% canceled) was unreachable: cascades alone cancel about a quarter of cards (every
  card on a one-time budget, closed accounts, removed cardholders) and every virtual card is
  canceled at its 3-year expiry. Hazards were lowered (virtual cancel 7%/year, physical 1%,
  recurring budget archive 4%, freeze 0.0008/day, about 3% frozen at the end) and the target was
  restated as 50% active, 4% frozen, 46% canceled; the test allows 4 points either way (1.5 for frozen).
- **Tests** (`tests/test_slice3.py`): invariant tests on the shared runs, rate and calibration
  checks on the cached scale-0.2 run, a recompute-and-compare test for the cascade deriver on a
  hand-built world (ADR 0003, rule 5), guard tests that break the cascade check, and unit tests
  for the queue, the name uniqueness loop and `pick_one`.

### Slice 4 plan

Spec: `transactions` in `platforms.yml` (params, lifecycle, rules). Decisions in
[ADR 0005](adr/0005-enforce-budget-and-card-limits-at-authorization.md) (status: Proposed).

- **Scope cuts (agreed).** No intra-day curve: `authorized_at` is uniform over the usable part of
  the day. No local time zones: `transaction_date` is the UTC date and budget periods are UTC.
  `merchant_name` is the merchant's name exactly; statement-descriptor noise is a slice 6
  corruption. No random cancellations: a purchase is canceled only for breaking a limit. FX rates
  are fixed constants in the spec.
- **Volume.** When an account is created, `transactions.create` draws its intensity (purchases per
  month) from the `rate` distribution and keeps it in `World.txn_accounts` (account_id,
  intensity, has_transacted). Each day: purchases per eligible account ~ Poisson(intensity ×
  band × industry × weekday × month × 12/365.25), with weekday factors renormalized to mean 1.
  The rate is per account, so it is not multiplied by `--scale` (the convention in the spec
  header was wrong for per-parent rates and is fixed).
- **Eligibility** (read from authoritative state, ADR 0003 rule 6): account `active`, card
  `active`, budget not archived, cardholder membership not removed. The last two matter because
  the card cascade runs in phase 2, after `transactions.create`. `authorized_at` is uniform
  between the latest of the day's start, the card's `created_at` and the account's last change,
  and the day's end (`children.creation_micros`). Card is uniform over the account's eligible
  cards.
- **Forced first purchase (invariant 9).** An eligible account with `has_transacted = false`
  whose oldest active card is at least `first_purchase_within_days` old gets one purchase that day,
  on top of its Poisson draw.
- **Merchants and amounts.** Merchant by Zipf rank (`merchant_zipf_s` = 0.9: the top 1% of 5,000
  merchants get ~38%; the old s = 1.1 gave 61%, not the 40% the rule claimed). Well-known
  merchants rank first. Amount = lognormal with the category's median and the column's sigma,
  clipped, in cents. `mcc` and `merchant_name` copied from the merchant.
- **FX.** If the merchant's country is not US: `original_currency` from `country_currency`,
  `original_amount = amount / usd_rate`, rounded to the currency's `decimals` (JPY and KRW whole).
  The "other" country bucket is filled from `pools.OTHER_COUNTRIES`, so a spec test checks every
  pool country has a currency.
- **Limits (ADR 0005).** Calendar periods in UTC; `World.period_spend` holds approved cents per
  (budget, period) and (card, period). Per day: sort attempts by `authorized_at`, cumulative sums
  per budget and per card on top of the stored spend; a purchase is approved iff both stay within
  the limit. Approved amounts are added to `period_spend`; ended periods are pruned.
- **Lifecycle (`transactions.advance`).** At insert each transaction gets a resolution (cleared
  after `clear_days`, or canceled after `cancel_days` if it broke a limit), queued in
  `World.txn_resolutions` (transaction_id, due_date, outcome) with the usual `<=` rule. On the due
  day: status and `updated_at` set at a random time, `cleared_at = updated_at` for cleared. It
  settles whatever has happened to the card or account since (settlement is not new activity;
  invariant 5 is reworded). Transactions have no `status_changed_at`: invariant 11 uses
  `status_col=None`.
- **Memory.** Cleared and canceled transactions are terminal. After emitting, the World drops them
  from the transactions frame, which keeps only pending rows (a few days' worth). Needs a small
  `World.evict(table, predicate)`. Nothing else reads settled transactions: spend is in
  `period_spend`, refunds carry what they need in their queue.
- **Refunds.** When a purchase clears, `refund_share` of them are queued in `World.pending["refunds"]`
  with the purchase's columns and a due date `refund_delay_days` later. On the due day a refund is
  created if the card and account are usable (same eligibility as a purchase), else dropped. It
  is a full refund (`amount` and `original_amount` negated), `original_transaction_id` = the
  purchase, not limit-checked, never canceled, and clears like a purchase.
- **Cross-day state for slice 5:** `txn_accounts`, `period_spend`, `txn_resolutions`,
  `pending["refunds"]` and the pending transactions frame.
- **Calibration.** `status` (96% cleared / 4% canceled) and `type` (97% / 3%) are outcomes. The
  type mix follows from `refund_share` minus dropped refunds. The cancel share depends on card
  limits most: ~60% of cards have a limit with a median of $1,000 per budget period, against
  roughly $1,500 of monthly spend per card, so expect far more than 4% at first. Levers, in order:
  `cards.spend_limit` distribution, then purchase amounts. Restate the target if realism argues
  against it.
- **Tests and run time.** Today a cold test run (after any simulator edit, since the run cache is
  keyed on the code) rebuilds ~16 cached runs one after another: about 280 s, of which the
  scale-0.2 run to 2026-11-01 is 84 s. Transactions make every run about 20 times bigger, so
  slice 4 does two things before the transaction tests land:
  1. **Build cached runs in parallel.** Add `pytest-xdist` to the dev group and run
     `uv run pytest -n auto`. `cached_run` must then be safe across worker processes: each
     worker builds into its own temporary folder, and a file lock per cache entry (the
     `filelock` package) makes the second worker wait for the first instead of building the
     same run twice. Today the `.building-<entry>` folder is shared, so two workers would
     delete each other's build. The cold time should drop to about the longest single run.
     Add a test that two processes asking for the same entry build it once.
  2. **Calibrate transactions on a small run.** Scale 0.01 to 2026-11-01 (~90k transactions)
     stays the shared run for invariants. Transaction rates and shares (status mix, type mix,
     weekday and month factors, Zipf share, volume per account-month) use a scale-0.05 run to
     2023-12-31: about 170k transactions, enough to measure shares within a point. Slice 3's
     scale-0.2 run keeps its card and budget checks but must not grow a transactions
     dependency: give `do_run`/`cached_run` a `stop_after` table (part of the cache key) so it
     builds through `cards` only, or move those checks to the scale-0.05 run if their
     tolerances still hold.
  Target: a cold run in about 2 minutes on the laptop, warm under 30 s. The limit check gets a
  recompute-and-compare test on a hand-built day (two budgets, two cards, attempts that cross
  each limit).

## Out of scope for now

- Kafka publishing (phase 2; the transaction generator should expose events so it can be added).
- Reimbursements, receipts and approvals (candidate tables for a later version of the spec).
- Local time zones (transaction_date and budget periods are UTC), intra-day time curves and FX
  rates that change over time.
- An account-level credit check: budgets are capped at the credit limit one by one, but the sum
  of an account's spend is not checked against it.
- Uploading to S3 (the Airflow DAG will sync `output/landing` to the bucket).
