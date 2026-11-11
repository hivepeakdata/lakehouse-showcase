# Simulator design

Status: slices 1-6 implemented (see below); the simulator is complete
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
| `world.py` | `World` state: one current-state frame per table (`insert`, `update`, `table_frame`; no history in memory) plus small cross-day state; `save`/`load` for the `day` command (slice 5); `state.py` holds snapshot folders, atomic save, pruning and the compatibility checks |
| `generators/spend.py` | Account spend profiles ([ADR 0006](adr/0006-size-limits-from-expected-spend.md)): purchase intensity drawn at account creation, merchant catalogue and Zipf weights, expected monthly spend that sizes credit, budget and card limits |
| `generators/children.py` | Shared by `budgets` and `cards`: queue of delayed children, due items, weighted pick of a member or budget per account, creation times |
| `generators/<table>.py` | One module per table: `create(world, day, rng)` (inserts), optional `advance(world, day, rng)` (updates) and optional `derive(world, day, changes)` (derived columns, no rng); registered in `generators/__init__.py` as `CREATORS`, `ADVANCERS`, `DERIVERS` |
| `simulate.py` | The daily loop in three phases (advance + create, derive, emit); `merge_derived` keeps one row per key per batch |
| `emit.py` | Write partitioned parquet with metadata columns, splitting at `max_rows_per_file`; truth gets the clean batch, landing gets what `corrupt.py` returns |
| `corrupt.py` | `Corruptor`: value damage, late holds, duplicates, batch assembly and the column rename for one table's landing batch, from its own RNG keys (slice 6, [ADR 0008](adr/0008-corrupt-landing-at-arrival-with-a-held-row-queue.md)) |
| `cli.py` | `validate`, `backfill`, `day` (skeleton done) |

## Volumes and scale

- `base_rows` volumes are multiplied by `--scale`; `per_parent` and `rate` volumes are per parent
  row, so they follow their parent automatically. `merchants` is `scaled: false`.
- Scale 1 targets about 10k entities, 10k accounts, 20k users, 23k cards and 9M transactions over
  2020-01-01 to as_of_date (~245k account-months at ~37 purchases each).
- The spec stays realistic (per-account rates); `--scale` alone sets the volume for each use:

  | Use | Scale | Roughly (landing size) |
  |---|---|---|
  | Simulator tests | 0.01 | 100 accounts, 90k transactions |
  | Building the AWS stack (Terraform, Spark bronze, dbt, Airflow) | 0.1 | 1k accounts, 900k transactions, ~300 MB |
  | Showcase run and demos | 1 | 10k accounts, 9M transactions, ~3 GB |
  | Showing Spark at scale (one-off) | 10 | 90M transactions, ~30 GB |

  Measured at scale 0.1 to 2026-11-01 (seed 42): 815k transactions but 1.63M transaction rows,
  because nearly every transaction lands twice (the insert, then the settlement update); landing
  301 MB in ~9k files, truth about the same. Daily partitions keep files small (transactions
  average ~100 KiB, one file per day), so parquet stores each row less compactly than a big file
  would; bronze compacts them. Sizes above scale from that run.

  Scale 0.1 is the default for upstream work: big enough that partitioning, incremental merges
  and data-quality tests do real work, small enough that a run is quick and cheap. At these sizes
  AWS cost is compute time (Spark jobs, warehouses, Kafka brokers), not storage, so keep clusters
  and warehouses on auto-stop rather than shrinking the data. Scale 100 (~900M transactions, ~1.8B rows) is not a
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
output/state/expense_product/YYYY-MM-DD/   # World snapshot after that day (last N days kept)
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
8. Budget amount <= account credit_limit x the period's factor (monthly 1, quarterly 3, annual 12,
   one_time 2); approved period spend never exceeds the budget amount or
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
| 4 ✅ | `transactions` creation, limit enforcement ([ADR 0005](adr/0005-enforce-budget-and-card-limits-at-authorization.md)), pending → cleared/canceled lifecycle, refunds | Invariants 3, 4, 5 (transactions part), 8, 9, 11 pass; updates emitted on the settlement day; status, type and volume within tolerance of the spec |
| 5 ✅ | `world.py` save/load + `day` command ([ADR 0007](adr/0007-daily-runs-from-saved-state.md)) | `backfill` to D then `day` D+1 (and D+1..D+7) equals `backfill` to D+1 (D+7), byte for byte in landing, truth and state; reruns replace their own output; missing or incompatible state is refused |
| 6 ✅ | `corrupt.py` | Each corruption rate is within tolerance of the spec; truth/ is untouched |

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
- **Amounts.** As revised in slice 4 ([ADR 0006](adr/0006-size-limits-from-expected-spend.md)):
  budget amount = min(expected monthly spend x headroom, credit_limit) x the period's factor; card
  spend_limit = min(expected monthly spend x headroom, budget monthly amount) x the budget period's
  factor (the limit applies per budget period), null for 40% of cards. Monthly amounts are
  multiples of 50 and the factors are whole numbers, so the multiple holds.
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

### Slice 4 notes

Spec: `transactions` in `platforms.yml` (params, lifecycle, rules). Decisions in
[ADR 0005](adr/0005-enforce-budget-and-card-limits-at-authorization.md) (status: Accepted).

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

#### As built

- Code: `generators/transactions.py` (`create`, `advance`), `World.txn_accounts`, `period_spend`,
  `txn_resolutions` and `pending["refunds"]`, `World.evict` plus `generators.EVICTIONS` (settled
  transactions leave memory after emission), and `run_backfill(..., stop_after=table)`.
- **Test run time.** `pytest -n auto` with a file lock per cached run (`filelock`), one polars
  thread per test process, `stop_after="cards"` for the scale-0.2 and other earlier-slice runs.
  Cold run about 100 s (was about 280 s before transactions); tests of slices 1-3 that don't need
  transactions use `stop_after`.
- **Calibration, and what it found.** The first run canceled 68% of purchases (target 4%):
  1. Quarterly and annual budgets had the same `amount` as monthly ones, so they were exhausted
     within weeks. Fixed in the spec: `budgets.params.period_amount_factor` (monthly 1, quarterly
     3, annual 12, one_time 2) multiplies the drawn amount before the credit-limit cap.
  2. Purchase amounts were about 1.6x the spec's own reference median of $45; category medians
     were scaled by 0.6, which gives an overall median of about $45 (`amount.median`).
  3. Limits were raised: `budgets.amount.median` 5,000 to 8,000, `cards.spend_limit.median` 1,000
     to 5,000.
  4. After these about 38% were still canceled: limits did not scale with account size (a 1-10
     employee account canceled about 12%, a 1000+ account that spends ~$1M over four years had a
     ~$20k credit limit and canceled 60-90%). Fix: `accounts.params.band_limit_factor` (1, 1.8,
     3.2, 5.6, 10 by employee band) multiplies the drawn `credit_limit`, budget `amount` and card
     `spend_limit` (the credit increase cap becomes 250k x 10). Budget median was then raised to
     12,000 and card limit median to 8,000 (the credit-limit cap makes further raising give
     diminishing returns).
  5. The credit-limit cap compared a quarterly or annual amount with a monthly credit limit
     (credit_limit is revolving: it applies per statement month), so 47% of annual budgets were
     cut to one month of credit and canceled 42% of their purchases. The cap now scales with the
     period: amount = min(draw, credit_limit) x period factor. Canceled purchases at scale 0.05
     went from 12.4% to 11.1%; annual budgets from 42% to 32%.
  6. Card `spend_limit` had the same mismatch: it applies per period of the card's budget (rule
     2) but was drawn as one monthly-sized amount, so an annual card had ~$8k for a year. It is
     now min(draw, budget amount / factor) x the budget's period factor. Canceled purchases went from 11.1% to 6.7%
     (annual budgets from 32% to 2%).
  7. After 5 and 6, 6.7% were canceled, but 10 of 508 accounts produced ~70% of the cancels:
     limits were drawn independently of each account's purchase intensity (lognormal, 2 to 400
     purchases a month), and the band factor could not fix a spread within bands. Redesign
     ([ADR 0006](adr/0006-size-limits-from-expected-spend.md)): intensity is drawn when the
     account is created, `credit_limit` = expected monthly spend x `credit_headroom`, and
     budgets and cards are sized from the same expected spend with their own headroom, capped
     by their parent. `band_limit_factor` was removed. A first version sized budgets and cards as
     uniform shares of their parent limit; single-card accounts then had card limits at ~5% of
     their credit limit and still canceled most purchases, so it was dropped.
  Result at scale 0.05, with budget headroom median 1.4 and card headroom median 1.1: **4.1%**
  of transactions canceled (4.2% through 2023, the test's window), so the `status` target is
  back at the original **96/4** (the test allows +-40% of the spec target). The top 10 accounts
  hold 35% of cancels (was ~70%), one account cancels more than half its purchases (was four),
  and the correlation of log credit limit with log actual monthly spend is 0.89 (was 0.38).
  `type` was restated from 97/3 to 97.5/2.5. Every cancel is a real limit breach
  (recompute-and-compare test). The conservative within-day rule (ADR 0005, rule 5) accounts
  for about 0.7 points of the 4.1%.
- Refund share is 3% of cleared purchases, so about 2.5% of rows (the spec's `type` target).
- Tests: `tests/test_slice4.py` (invariants, a recompute-and-compare check of the limit rule on
  generated data and on a hand-built day, refunds, FX, weekday, Zipf and median checks, limits
  following purchase volume (ADR 0006), and the two-workers-build-once cache test).

### Slice 5 plan

Decisions in [ADR 0007](adr/0007-daily-runs-from-saved-state.md) (status: Accepted). No spec
changes except one output setting.

- **Scope cuts (agreed).** State is local files only (S3 comes with Airflow). No automatic
  catch-up and no `backfill` resumed from a snapshot. No locking: Airflow runs one day at a time
  (`max_active_runs=1`). No migration of old snapshots: a format change means a new backfill.
- **Spec.** Add `output.state_days_kept` (int, default 7) to `Output` in `config.py` and to
  `platforms.yml`.
- **What is saved** (`World.save(path)` / `World.load(path, spec)` in `world.py`):
  - every table's current-state frame (`_current`), including the pending-only transactions frame;
  - `pending` (accounts, budgets, cards, refunds), `suspension_returns`, `card_unfreezes`,
    `txn_accounts`, `period_spend`, `txn_resolutions`;
  - `next_entity_index` and the run settings, in `manifest.json` (format version, platform, seed,
    scale, start date, snapshot day, spec hash).
  Not saved, rebuilt on load: `spec`, `platform`, `rng` (from the seed, ADR 0002) and `pools`
  (from the seed and merchant count). Not saved, per-day scratch: `emitted`, `new_user_homes`,
  `card_reissues`. Remove the unused `World.as_of` field and `World.create`'s `as_of` argument.
  - Frames go through parquet, which keeps row order and dtypes (`Decimal(18,2)`, UTC
    timestamps, dates). Empty frames must keep their schema. `card_reissues` defaults to a
    schemaless frame; that is fine only because it is scratch.
  - Guard test: every dataclass field of `World` is either in the saved list or in the
    scratch/rebuilt list, so a future cross-day field can't be forgotten.
- **Loop refactor** (`simulate.py`). Move the body of the daily loop into
  `simulate_day(world, day, emitter, built) -> per-table rows`. `run_backfill` = create world,
  wipe output and state, loop, save the last day's snapshot (not with `stop_after`).
  `run_day(spec, platform, day, state_root, landing_root, truth_root)` = load the snapshot for
  day-1, check it, `simulate_day`, then save snapshot `day` and prune old ones. Both return the
  same `RunSummary`.
- **Snapshot writing.** Write to `<state>/<platform>/.tmp-<day>-<pid>/`, then rename to
  `<day>/` (remove an existing `<day>/` first: a rerun). Prune to the newest
  `state_days_kept` dated folders after the rename.
- **Emitter.** `_write` deletes the batch's `dt=<day>` folder (landing and truth) before writing,
  so a rerun never leaves stale parts. `reset` stays, called by backfill only.
- **Checks in `run_day`.** Snapshot for day-1 exists (else name the latest one and stop);
  manifest format version, platform and spec hash match; seed, scale and start date are read
  from the manifest. Each failure is a clear error and a non-zero exit from the CLI, with no
  output written.
- **CLI.** `sim day --date D [--state output/state] [--out output] [--truth truth] [--spec ...]`
  prints the same per-table summary as `backfill`. `sim backfill` gains `--state` (default
  `output/state`).
- **Tests** (`tests/test_slice5.py`), at scale 0.01:
  1. Equivalence: backfill to D, then `day` D+1, equals backfill to D+1: same file list and
     bytes in landing and truth, and the same snapshot for D+1. Pick D = 2024-03-31 so D+1
     starts a new month, quarter-end budget period resets, and transactions, refunds,
     settlements and card expiries are all active.
  2. Chain: backfill to D, then `day` D+1 .. D+7, equals backfill to D+7 (state round-trips
     repeatedly; 2024-04-06/07 is a weekend).
  3. Rerun: run `day` D+1 twice, same bytes; a planted stale `part-00009.parquet` in a `dt=D+1`
     folder is gone afterwards.
  4. Crash: make the snapshot save raise after output is written; snapshot D+1 does not exist,
     D is untouched, and a rerun produces the same files as an uninterrupted run.
  5. Refusals: snapshot for D-1 missing (state at D-3), spec changed (hash), wrong format
     version; each raises before writing output.
  6. Round trip: save then load a real world gives equal frames (values, dtypes, row order)
     and equal counters; the dataclass-field guard test.
  7. Pruning keeps exactly `state_days_kept` snapshots.
  The equivalence runs share one cached backfill to D; each `day` run copies its state and
  output to a temporary folder so tests don't interfere.
- **Hooks for slice 6.** `corrupt.py` will hold late-arriving rows across days: they become one
  more saved frame and a format version bump. Keep the saved-frame list in one place so adding
  one is a one-line change.
- **Decided (owner, 2026-11-11).** (a) `day` refuses when the snapshot for D-1 is missing;
  Airflow catches up, one run per day. (b) Keep 7 snapshots (`state_days_kept: 7`). (c) Refuse
  any spec change: the hash covers the whole validated spec, notes and corruption settings
  included.

#### As built

- Code: `World.save`/`World.load` and the saved/scratch field lists in `world.py`, `state.py`
  (snapshots, `StateError`, spec hash), `simulate_day`/`run_day` in `simulate.py`, `Emitter`
  clears a batch's `dt=` partition before writing, `sim day`, `sim backfill --state`,
  `output.state_days_kept`. `run_backfill` takes an optional `state_root`: the CLI and the shared
  test helper `do_run` always pass one; without it no state is wiped or saved. `World.as_of` was
  removed. `--state` defaults to `<out>/state`. A snapshot that exists but can't be read (edited
  or damaged by hand) is a `StateError` like the other refusals.
- Tests: `tests/test_slice5.py` (equivalence, 7-day chain, rerun, crash, refusals incl. CLI exit
  code, damaged snapshot, CLI state default, round trip, field guard, pruning). Full suite passes.
  The 7-day chain test takes about 5 s, over the "few seconds" guideline; kept because each day
  is one more save/load round trip and the cost is the runs themselves, not set-up.

### Slice 6 plan

Decisions in [ADR 0008](adr/0008-corrupt-landing-at-arrival-with-a-held-row-queue.md) (status:
Accepted). Spec changes listed below; owner decisions at the end.

- **Scope cuts (proposed).** Only `rename_column` drift (the one the spec uses); `add_column` and
  `drop_column` are removed from the validator until a spec entry needs them. No corruption
  ledger file: tests find each corruption by comparing landing with truth. Corrupted values are
  only the kinds in the spec (no type changes, no bad dates). `_op` is never corrupted.
- **Where it runs.** `Emitter.emit` writes the clean batch to truth exactly as today, then hands
  the batch's data columns and `_op` to `corrupt.Corruptor.landing_batch(table, day, df)` and
  writes what comes back to landing. Generators and truth don't change, and the corruptor draws
  only from its own keys, `rng.for_key("corrupt", kind, table, day)` (ADR 0002), so truth stays
  byte-identical with corruption on or off. Each kind draws one uniform per row (`random(n) <
  rate`), so the draw count doesn't depend on earlier choices.
- **Order within one table's batch on day d** (ADR 0008, decision 2):
  1. Value corruptions on today's truth rows: `null_injection`, `whitespace_and_case_noise`,
     `descriptor_noise` (new, below). A row can get more than one.
  2. Late arrivals: each row is held with probability `late_arrival.rate`, released on
     d + `delay_days`.
  3. Duplicates, among the rows that stay: with probability `duplicate_row_rate` a row gets one
     copy. A share `duplicate_cross_batch_share` of copies are held like late rows (they land in a
     later batch); the rest are appended to today's batch.
  4. Landing batch = rows released today (held rows with `release_date <= d`, ordered by event
     day then position), then today's rows, then within-batch copies. `_extracted_at` and
     `_batch_id` are today's: a late row was extracted late, so it carries the batch it arrived in.
  5. Schema drift by arrival day: from `effective_date` on, `merchant_name` is written as
     `merchant_descriptor`, including late rows from before the date.
  A day whose truth batch is empty can still land released rows, so `emit` no longer returns
  early on an empty frame. Released rows are not corrupted again, so a cross-batch copy is an
  exact copy of the row that landed.
- **Held rows are cross-day state.** `World.held_rows: dict[str, DataFrame]` per table: data
  columns, `_op`, `event_day`, `release_date`. Added to `SAVED_DICT_FRAMES`, `FORMAT_VERSION` 2
  (old snapshots refused, as ADR 0007 says). Rows still held after a backfill's last day stay in
  the snapshot and land when `day` reaches their release date, so slice 5's equivalence tests keep
  holding and now also cover held rows.
- **Value corruptions.**
  - `null_injection`: set the column to null. The landing schema is the truth schema, so a
    non-nullable column (`transactions.merchant_id`, `users.email`) holds nulls only in landing.
  - `whitespace_and_case_noise`: one variant per hit, uniform over a new spec list
    `whitespace_and_case_variants: [upper, lower, leading_space, trailing_space, double_space]`
    (`double_space` replaces the first space; a name without one gets `trailing_space`).
  - `descriptor_noise` (new, slice 4's deferred statement descriptors), on
    `transactions.merchant_name`: upper-case, drop punctuation, optional processor prefix from a
    spec weight list (`SQ *`, `TST* `, `PAYPAL *`, none), optional `*` + 6-char reference from
    the seeded generator, truncated to 22 characters (the card networks' descriptor length).
    Sizes come from the spec, not code.
- **Spec changes** (`platforms.yml` and `config.py`, `sim validate` passing):
  - `late_arrival.delay_days` stays `{type: uniform, min: 1, max: 5}` and is checked with
    `_check_whole_days`, like every other day count: whole days 1-5, equal weight, drawn with
    `rng.integers(min, max + 1)`.
  - `duplicate_cross_batch_share: 0.5`.
  - `whitespace_and_case_variants` and `descriptor_noise` (table, column, `rate`, `rate_from`
    {date, rate}, `prefixes` weights, `reference_share`, `max_length: 22`). The descriptor rate
    switches by event day, as a value corruption; the rename switches by arrival day, so a row
    from late June that lands in July can be a 30%-era row under the new column name.
  - `SchemaDrift.change: Literal["rename_column"]`; the validator checks that `from` is a column
    of the table and `to` isn't.
  - `RunSummary` keeps counting truth rows (the simulation) and landing files, as now.
- **Tests** (`tests/test_slice6.py`):
  1. Truth untouched: the truth tree is byte-identical with `corruption.enabled` true and false;
     with `enabled: false` landing equals truth byte for byte (replaces slice 1's "landing matches
     truth until corruption" test, which then only holds for that case).
  2. Conservation on the shared run: identify a row version by (primary key, `_op`, `updated_at`
     where the table has it; merchants and business_entities are insert-only). Every landing row
     maps to one truth version; every truth version lands once, or twice if duplicated, except
     versions still in `held_rows` at the end, which are exactly the held frame.
  3. Late rows land 1-5 days after their truth day, never earlier; held rows survive a
     backfill + `day` chain (slice 5 tests, with D chosen so rows are held across it).
  4. Rates within tolerance: end-to-end on the shared run for the high-volume kinds (late,
     duplicates, descriptors), unit tests on large synthetic frames for each function (the
     `users.email` rate of 0.1% has too few rows at scale 0.01 to test end to end).
  5. Drift: transactions landing files before `effective_date` have `merchant_name`, from it on
     `merchant_descriptor`, by `dt=`; truth always `merchant_name`.
  6. Descriptor format: upper-case, at most 22 characters, prefix and reference shares within
     tolerance; noise variants each appear.
  7. Spec tests: drift validator rejects an unknown `from` and an existing `to`.
- **Done when** (build-slice table): each rate within tolerance of the spec, truth untouched,
  conservation holds, slice 5 equivalence passes with held rows, invariant 10 covers landing.

**Decided (owner, 2026-11-11).** (a) `descriptor_noise` rate 30% before 2024-07-01 and 100%
from it, so the rename tells a story: upstream switched to raw statement descriptors and renamed
the field. (b) `duplicate_cross_batch_share: 0.5`: cross-batch copies exercise dedupe across
partitions (incremental merge), within-batch copies a simple `distinct`. (c) Late arrivals apply
to every table, so a child can land before its parent and silver has to handle orphans.

#### As built

- Code: `corrupt.py` (`Corruptor.landing_batch` plus the pure helpers `null_out`,
  `apply_variants`, `apply_descriptors`, `descriptor_rate`), `Emitter.emit` (truth first, then
  landing; no early return on an empty batch), `World.held_rows` (in `SAVED_DICT_FRAMES`,
  `FORMAT_VERSION` 2). The emitter shares `world.held_rows` with the world. `RunSummary` still
  counts truth rows and landing files. Landing is not passed through `conform()`.
- Draws: one stream per kind, `rng.for_key("corrupt", kind, table, day.toordinal())`, with a
  fixed number of draws per row (`random((n, k))`), so changing a rate never moves another
  corruption's rows. Kind names: `null_injection`, `whitespace_and_case_noise`,
  `descriptor_noise`, `late_arrival`, `duplicate`.
- Choices the plan left open: a late row cannot also get a copy (copies come from the rows that
  stay); if `late_arrival` is absent, cross-batch copies stay in the batch because there is no
  delay distribution; descriptors are ASCII like real card descriptors (accents folded, so
  `Café` -> `CAFE`; other characters and punctuation dropped; runs of spaces collapsed, so
  `Barnes & Noble` -> `BARNES NOBLE`), cleaned once per distinct name, and trailing spaces are
  stripped after the name is cut; the held frame's schema comes from the batch being
  emitted, and a table with no key yet in `held_rows` is treated as nothing held.
- Spec additions found while building: `descriptor_noise.reference_length: 6` (the reference
  size was a code constant; sizes belong in the spec), and the validator rejects prefix + `*` +
  reference lengths that leave no room for a name within `max_length`.
- Tests: `tests/test_slice6.py` (the late-arrival test also checks copies: same-day copies land
  with their row, cross-batch copies 1-5 days later). Slice 1's landing-equals-truth test now runs with
  `corruption.enabled: false`. Cached runs rebuilt on their own because the spec hash changed.

## Out of scope for now

- Kafka publishing (phase 2; the transaction generator should expose events so it can be added).
- Reimbursements, receipts and approvals (candidate tables for a later version of the spec).
- Local time zones (transaction_date and budget periods are UTC), intra-day time curves and FX
  rates that change over time.
- An account-level credit check: budgets are capped at the (period-scaled) credit limit one by one, but the sum
  of an account's spend is not checked against it.
- Uploading to S3 (the Airflow DAG will sync `output/landing` to the bucket).
