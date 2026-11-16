# ADR 0007: Daily runs from saved state: snapshots per day, idempotent reruns, no auto catch-up

- Status: Accepted; decision 4 amended by ADR 0023 (the catch-up rule stays, the mechanism is
  the chain's own watermark instead of Airflow's settings)
- Date: 2026-11-11

## Context

Airflow will call `sim day --date D` once per simulated day. The contract (design doc, slice 5) is
that `backfill` to D-1 followed by `day` D gives exactly the files that `backfill` to D gives.
ADR 0002 already makes randomness keyed by (seed, table, day), so `day` needs no generator
internals, only the World's frames and counters.

Three things are left open, and all three come from running under a scheduler:

- **Retries.** Airflow retries failed tasks, and an operator can clear a run and rerun it. A run
  can fail after writing some output but before saving state, or after saving state.
- **Missed days.** The scheduler can be paused, or a run can fail for good, so the next request
  may be for a day well past the last saved state.
- **Changed inputs.** The spec, seed or scale could change between runs, which would silently
  produce a stream that no backfill can reproduce.

Today `Emitter._write` writes `part-NNNNN.parquet` files into a `dt=` folder without clearing it,
and `backfill` wipes the platform's whole output first. Neither is right for a daily run.

## Decision

1. **One immutable snapshot per simulated day.** State lives in
   `<state>/<platform>/<YYYY-MM-DD>/`: a `manifest.json` and one parquet file per frame. The date
   is the last day the snapshot includes. `day --date D` reads the snapshot for D-1, by date, never
   "the latest". A snapshot is written to a temporary folder next to it and renamed into place
   once complete, so a crash never leaves a half-written snapshot under a real date. The last
   `output.state_days_kept` snapshots (default 7) are kept; older ones are deleted after a
   successful save.
2. **Output first, then state.** `day` D writes its batches, then saves snapshot D. The snapshot
   is the commit point. If the run dies before it, the retry starts again from D-1 and rewrites
   the same output (deterministic). If it dies after, a retry rewrites output and snapshot D with
   the same bytes.
3. **A batch replaces its partition.** Before writing a table's batch for day D, the emitter
   deletes that table's `dt=D` folder in landing and truth. A day's run writes only its own `dt=`
   partitions (slice 6's late arrivals are emitted in a later day's batch, under that day's `dt=`),
   so rerunning a day replaces exactly what it wrote before, with no stale part files.
4. **No automatic catch-up.** If the snapshot for D-1 is missing, `day` D fails with a message
   naming the latest snapshot. Catching up is Airflow's job: with `catchup=True`,
   `depends_on_past=True` and `max_active_runs=1` it runs the missing days in order, one run per
   day, so every DAG run maps to one daily batch. The generators' `<=` due-date checks stay as a
   guard.
5. **Refuse changed inputs.** The manifest records a format version, the platform, seed, scale,
   start date, the snapshot's day and a hash of the validated spec. `day` refuses to run if any of
   them differ from the current invocation (it takes seed and scale from the manifest, not from
   options). The hash covers the whole validated spec, including notes and corruption settings
   that don't affect generation: simpler, and never wrong. Changing the spec means a new
   backfill.
6. **`backfill` saves one snapshot, for its last day**, after wiping the platform's output and
   state as it does today. A run with `stop_after` saves none: a partial world can't continue.

## Alternatives considered

- **One state folder, overwritten each day.** Simpler, but a rename over a non-empty folder is not
  atomic, and a retry of day D after a successful save would start from D's own state and simulate
  D+1's events under D's date. Reading the snapshot by date avoids both.
- **Automatic catch-up inside `day`.** Convenient from the command line, but one Airflow run would
  then emit several days of batches, which breaks the run-to-batch lineage and makes reruns
  ambiguous. A `backfill --start` from a snapshot can be added later if needed.
- **Append-only output with unique file names per run.** Never overwrites, but a retry would
  duplicate a day's batch in landing. Bronze should see duplicates only where slice 6 puts them on
  purpose.
- **Pickle the World.** One line, but tied to Python and library versions, unreadable from
  DuckDB, and it would capture objects (the spec, RNG factory) that should be rebuilt instead.

## Consequences

- Snapshots are inspectable with DuckDB like any other output, which helps debugging.
- State is local to the machine running `day`. Moving it to S3 is the Airflow phase's job; the
  folder layout already works as an S3 prefix.
- Slice 6 will add frames (rows held back as late arrivals) and bump the manifest's format
  version; old snapshots are then refused rather than migrated.
- The "backfill to D-1 then day D equals backfill to D" test compares file lists and bytes, so
  output must stay byte-deterministic (parquet writer settings and row order included).
