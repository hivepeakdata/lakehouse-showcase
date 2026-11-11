# ADR 0003: Derive cross-table updates in an end-of-day step

- Status: Accepted
- Date: 2026-11-10

## Context

Change tracking is by construction (see the slice 1 notes in `docs/simulator-design.md`): rows
returned by a table's `create` are emitted as `insert`, rows returned by its `advance` as
`update`. Tables run in `generation_order`, and each table's batch is written as soon as that
table has run.

That works while every change to a table is caused by that table's own lifecycle. Some columns
are instead consequences of *another* table's state:

- `users.is_active` is false once the user has no active membership in an account that isn't
  closed (slice 2). Memberships run after users in `generation_order`, so by the time a
  membership is removed, today's `users` batch has already been written.
- Cards are canceled when their account closes (slice 3; expected, not yet in the spec).

Without a mechanism for this, such an update lands a day late, in a later batch. The clean truth
would then look like a late arrival, and silver tests against truth would be wrong.

Three approaches were considered:

1. **`advance` returns updates for several tables** (e.g. `memberships.advance` also returns the
   affected `users` rows). Cause and effect sit together and land on the same day, but a table can
   then change in several modules. Two advancers can touch the same row on the same day, and
   emission still has to move to the end of the day.
2. **An end-of-day step** recomputes derived columns from the day's final state, after every
   `advance` and `create` has run.
3. **Compare each table with yesterday's version** and emit every changed row as `update`. `_op` is
   then right however a row changed, and it mirrors snapshot-based change data capture. But it
   only labels changes; something still has to *compute* `is_active`, so it doesn't solve the
   ordering problem. It also costs a full comparison per table per day (expensive for
   transactions at scale 100) and quietly emits accidental changes instead of failing a test.

## Decision

Use option 2. Each day runs in three phases:

1. **Lifecycle and creation**, per table in `generation_order`: `advance` (updates), then `create`
   (inserts), applied to `World` immediately so later tables see them. Unchanged from today.
2. **Derive**, per table in `generation_order`: `derive(world, day, changes)` returns full rows of
   that table whose derived columns changed today. `changes` holds today's inserted and updated
   rows per table (`TableChanges` in `world.py`), so a deriver can look only at rows affected
   today (for example, users whose memberships changed) instead of scanning whole tables. Full
   rows rather than keys, because a deriver needs columns of the changed rows: the `users`
   deriver needs each membership's `user_id` and `updated_at`. Results are applied to `World`.
3. **Emit** every table's batch for the day, after phase 2, instead of inside the per-table loop.

Derivers are registered in `generators/__init__.py` (`DERIVERS`), next to `CREATORS` and
`ADVANCERS`.

### Rules

1. **Derivers use no randomness.** They take no `rng` argument and get no RNG key. Anything random
   (whether, when, how many) belongs in an `advance`. A deriver is a fixed function of state, so
   ADR 0002's determinism argument is unchanged.
2. **`updated_at` is the time of the triggering event**, not the end of the day. For example, it
   is the `removed_at` of the membership whose removal made the user inactive. That keeps
   invariant 11 (an update's `updated_at` falls on its batch day and moves forward) true without
   special cases.
3. **One row per key per batch.** If a row was already updated or inserted today, the derived
   version replaces it in today's batch. It keeps `_op = insert` if the row was inserted today and
   becomes `update` otherwise. Because the deriver reads `World` after phase 1, the derived row
   already contains phase 1's changes; nothing else needs merging. Invariant 1 already enforces
   one row per key per batch.
4. **Derived columns depend only on stored columns, never on other derived columns.** This avoids
   ordering between derivers and any need to repeat the pass until nothing changes. If a real
   chain appears later, revisit this ADR rather than adding one quietly.
5. **Every derived column has its own invariant test** that recomputes it from truth and compares,
   e.g. at the end of every day `users.is_active` equals "has at least one membership that has not
   been removed, in an account that isn't closed".
6. **Creators and advancers read the authoritative columns, not derived ones.** Derived values are
   stale during phases 1 and 2 of the day the source changes. For example, the slice 4 transaction
   creator must check the account's status, not the card's derived status, on the day an account
   closes.
7. **Derivers emit only real changes.** A row is returned only if a derived value differs from its
   current value, so no-op updates never reach the batch.

### Related convention

**Sort before drawing by position.** `World.update` moves an updated row to the end of the
current-state frame, so row order depends on update history. An `advance` that selects rows by
position (`rng.random(height) < p`, `rng.choice(height)`) must first sort the frame by primary
key. Otherwise its output depends on frame order, and slice 5's "`day` D+1 equals `backfill` to
D+1" holds only if saved state keeps rows in exactly the same order. Derivers return their rows
sorted by primary key for the same reason.

## Consequences

- Same-day, correctly timestamped updates for cross-table rules, so truth has no fake late arrivals.
- A clear split that is easy to explain: `advance` holds random lifecycle events for its own table;
  `derive` holds fixed consequences of other tables' state; `create` holds new rows.
- Table order no longer matters for derived columns, because derivation runs after everything.
- Derivers are pure and get a direct invariant test each, so they are the easiest part to test.
- Emission moves to the end of the day. `simulate.py` keeps each table's inserts and updates for
  the day in memory until phase 3. That's cheap: one day's rows, not history.
- A day's work makes two passes over the touched tables instead of one. Using `changes` keeps the
  second pass proportional to today's changes, not to table size.
- Derived values are stale between phases, so rule 6 must be kept in mind. It is the main way to
  get this wrong.
- `_op` is still assigned by construction, not by comparing versions. An accidental change to a
  row made outside `advance`/`derive` is not emitted; it shows up as truth disagreeing with
  `World`, which an invariant test can catch.

## Implementation notes (slice 2)

- Add `DERIVERS` and the `changes` structure, split the loop into the three phases, and move
  `emitter.emit` to phase 3.
- First deriver: `users.is_active`, from `account_user_memberships.removed_at` and
  `accounts.status` (both stored, so rule 4 holds).
- Generalize `tests/invariants.assert_update_timestamps` to take the status columns as a
  parameter (users and memberships have none) and add a guard test for the `status_changed_at`
  rules.
- Add the `users.is_active` invariant test (rule 5) and a test that a row both advanced and
  derived on the same day is emitted once (rule 3).
- Update the module table and slice 2 notes in `docs/simulator-design.md` to point here.

As built: `simulate.merge_derived` implements rule 3. (`changes` was first planned as keys only;
it holds full rows, as the Decision above now says.) Saved state for the `day` command stays
in slice 5.
