# Simulator design

Status: slice 1 implemented (see below); slices 2-6 pending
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
     for each day ───┤  1. lifecycle step: advance existing entities
                     │     (pending → cleared, accounts close, cards canceled, ...)
                     │  2. creation step: new entities in generation_order
                     │     (accounts sign up, users join, budgets, cards, transactions)
                     │  3. collect today's changes per table (inserts + updates)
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
| `generators/<table>.py` | One module per table: `create(world, day, rng)` (inserts) and optional `advance(world, day, rng)` (updates); registered in `generators/__init__.py` |
| `simulate.py` | The daily loop: per table, `advance` (rows emitted as `update`) then `create` (rows emitted as `insert`) |
| `emit.py` | Write partitioned parquet with metadata columns, splitting at `max_rows_per_file` |
| `corrupt.py` | Apply the `corruption` section to emitted batches |
| `cli.py` | `validate`, `backfill`, `day` (skeleton done) |

## Volumes and scale

- `base_rows` and `rate` volumes are multiplied by `--scale`; `per_parent` volumes follow their
  parent automatically. `merchants` is `scaled: false`.
- Scale 1 targets about 10k entities, 10k accounts, 20k users, 30k cards and 500k transactions over
  2020-01-01 to as_of_date. Use `--scale 0.01` for development and `--scale 100` for the Spark demo.
- Account signups grow over time (e.g. exponential with a monthly growth rate of a few percent), so
  accounts and transaction volume skew recent, like a real growing product.
- Transaction volume per account per month = rate distribution × employee-band factor × industry
  factor × weekday curve (weekends ~30% of weekdays) × mild seasonality (December and August dips).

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
5. No child activity after the account's closed_at; no transactions while an account is suspended.
6. Every account has at least one admin membership; (account_id, user_id) is unique.
7. Child created_at >= parent created_at (membership vs user and account, card vs budget and membership).
8. Budget amount <= account credit_limit; canceled purchases explain any would-be overspend.
9. Every account with an active card has at least one transaction.
10. Same seed + same as_of_date ⇒ byte-identical truth output (determinism test at small scale).
11. An `update` row's `updated_at` falls on its batch day and is later than the previous version's;
    if `status` changed, `status_changed_at` obeys the same two rules. (Checked by
    `tests/invariants.py`; first exercised on slice 1's fake `advance`, applies to every
    lifecycle from slice 2.)

## Build slices

Implement and verify one slice at a time. After each: run at `--scale 0.01`, run tests, profile the
output (row counts, distributions, null rates) in DuckDB, then review.

| Slice | Scope | Done when |
|---|---|---|
| 1 ✅ | `rng.py`, `pools.py`, `merchants`, `business_entities`, `accounts` (creation only), `emit.py`, `backfill` | Parquet written per day; invariants 1, 2, 10 pass; credit_limit and signup curves look right |
| 2 | `users`, `account_user_memberships`, account lifecycle (`advance`), `_op` change tracking and saved world state | Invariants 5 (accounts part), 6, 7 pass; status changes are emitted as `update` rows with the new full row; invariant 11 passes on real lifecycle data |
| 3 | `budgets`, `cards` | Invariants 7, 8 pass |
| 4 | `transactions` creation + pending → cleared/canceled lifecycle (uses slice 2's `advance`) | Invariants 3, 4, 9 pass; updates emitted on clearing day |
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

## Out of scope for now

- Kafka publishing (phase 2; the transaction generator should expose events so it can be added).
- Reimbursements, receipts and approvals (candidate tables for a later version of the spec).
- Uploading to S3 (the Airflow DAG will sync `output/landing` to the bucket).
