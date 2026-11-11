# ADR 0008: Corrupt landing at arrival, with a queue of held rows in state

- Status: Accepted
- Date: 2026-11-11

## Context

Slice 6 damages the landing files so bronze and silver have real work to do: duplicates, late
arrivals, nulls, whitespace and case noise, raw statement descriptors and a schema rename. Truth
must stay clean and byte-identical, and slice 5's contract must keep holding: `backfill` to D
then `day` D+1 gives the same files as `backfill` to D+1 (ADR 0007).

Two of the corruptions cross days. A late row is generated on day d and lands on a later day.
A duplicate "across batches" lands once on its own day and again later. Both need memory beyond
one batch, and the order in which corruptions apply decides what a duplicate is a copy of and
which column name a late row carries.

## Decision

1. **Corrupt in the emitter, after truth is written, from separate RNG keys.** `Emitter.emit`
   writes the clean batch to truth, then `corrupt.Corruptor` builds the landing batch. Every draw
   uses `rng.for_key("corrupt", kind, table, day)` (ADR 0002), so turning corruption on or off,
   or changing a rate, can't move a single truth byte.
2. **Fixed order per batch: values, then late, then duplicates, then assemble, then drift.**
   Value corruptions apply to the day's truth rows first, so a held row or a copy carries the
   damage it was generated with and a duplicate is an exact copy. Released rows are not corrupted
   again. Schema drift applies last and by arrival day: it is a property of the upstream system on
   the day it writes the file, not of the event.
3. **One mechanism for late rows and cross-batch duplicates: a held-row queue.** A held row
   (data columns, `_op`, event day, release date) waits in `World.held_rows[table]` and is
   released into the batch of its release date with that batch's `_extracted_at` and
   `_batch_id`. A cross-batch duplicate is a held copy of a row that also landed on time. The
   queue is saved in the snapshot (manifest format version 2).
4. **Late rows land under the arrival day's `dt=`.** This keeps ADR 0007's rule that a day's run
   writes only its own partitions, so reruns stay idempotent. The event day is still in the data
   (`created_at`, `updated_at`); bronze has to use it rather than `dt=` or `_extracted_at`.
5. **Late arrivals and duplicates apply to every table**, at the spec's rates; half of the
   duplicates land in a later batch (`duplicate_cross_batch_share: 0.5`). Raw statement
   descriptors replace `transactions.merchant_name` on 30% of rows before 2024-07-01 and on every
   row from then on, the day upstream also renames the field to `merchant_descriptor`.

## Alternatives considered

- **Write late rows into the event day's partition.** Mimics backdated files, but a later run
  would rewrite an earlier day's partition, breaking ADR 0007's rerun rule and the notion that
  `dt=` is when data arrived.
- **Cross-batch duplicates by re-reading earlier landing files.** No new state, but `day` would
  depend on files it doesn't own (they may be synced to S3 and deleted locally), and reruns
  would depend on what's on disk.
- **Corrupt before holding (drift by event day).** Simpler to explain per row, but a file would
  then mix old and new column names, which no real upstream does: schemas change per file.
- **A ledger of every corruption written beside truth.** Useful for silver tests, but the
  comparison of landing with truth already identifies each corruption by row version. Can be
  added later without changing landing.

## Consequences

- Bronze sees updates before their inserts, rows for parents that haven't landed yet, exact
  duplicates within and across partitions, and two column names for one field. Silver has to
  order by `updated_at`, deduplicate by row version and tolerate late parents.
- Rows held at the end of a backfill exist in truth but not yet in landing. Tests and any
  landing-versus-truth comparison must account for the held frame in the last snapshot.
- Snapshots from slice 5 are refused (format version 2); a new backfill is needed.
- Adding a cross-day corruption later means one more saved frame and a version bump, as ADR 0007
  anticipated.
