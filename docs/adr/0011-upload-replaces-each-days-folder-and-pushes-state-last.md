# ADR 0011: The upload replaces each day's folder and pushes state last

- Status: Accepted
- Date: 2026-11-11

## Context

The simulator writes local files; bronze will read S3 (ADR 0010). Locally the simulator already
gives three guarantees:

- `backfill` wipes and rewrites everything; `day D` clears and rewrites only the `dt=D` folder of
  each table, so a rerun with fewer files leaves no stale `part-` files (slice 5).
- `day D` refuses to run without the snapshot for D-1, and writes its own snapshot last, so a run
  that fails partway leaves the previous state and can simply be repeated (ADR 0007).
- The same seed, scale and spec give byte-identical files.

The upload must give S3 the same guarantees. S3 has no folder rename and no multi-object
transaction, so "replace this folder" can't be one atomic step. And `aws s3 sync` never deletes
anything unless asked, so a plain sync after a rerun would leave stale files in S3 that bronze
would read twice.

Managed ingestion tools give these guarantees out of the box (rerunnable loads, partition
overwrites, completeness before readers start). Here they are built by hand, so each one is
stated.

## Decision

1. **Stage locally, then publish.** The simulator stays network-free and writes local trees as
   today. A shell script (`scripts/sim_run.sh`) runs it and uploads with the AWS CLI, as the
   `lhs-simulator-writer` role (ADR 0009). The scheduler later calls the same script.
2. **`day D` replaces each table's `dt=D` folder:** for each table,
   `aws s3 sync <local dt=D folder> <s3 dt=D prefix> --delete`. The delete is scoped to one day's
   folder, so no other day can lose objects.
3. **`backfill` replaces the whole tree:** `sync --delete` over each tree, matching the local wipe.
4. **Order: pull state, run, landing, truth, push state.** Before `day D` the script pulls the
   snapshots from the ops bucket; after uploading landing and truth it pushes them back with
   `--delete`, so pruning to `state_days_kept` carries over. If anything fails before the push,
   S3 still holds the D-1 snapshot, and rerunning the script regenerates and re-uploads the same
   bytes.
5. **One run at a time.** Until a scheduler exists that is a rule; in Airflow the simulator DAG
   gets `max_active_runs=1`.
6. **Readers start after the upload, by ordering.** Bronze is a downstream task of the upload in
   the same DAG, so it never sees a folder mid-sync. No completion marker or manifest file.

## Alternatives considered

- **Write straight to S3 from the simulator** (polars and pyarrow can). No second step, but AWS
  credentials, retries and network failures move into the generator, the simulator's tests would
  need the network or mocks, and a crash mid-day leaves partial output in S3 instead of on disk.
- **A `sim upload` command using boto3.** Reimplements what `aws s3 sync` already does, with more
  code to test, and brings AWS dependencies into the simulator package.
- **Delete the S3 folder, then copy.** Simple, but between the two steps the day's folder is
  empty, and a failed copy leaves it empty. `sync --delete` uploads first and deletes extras after.
- **A `_SUCCESS` marker or manifest per folder.** The standard answer when readers aren't
  scheduled by the writer: readers wait for the marker, or read only listed files. Not needed
  while one DAG runs both steps; the upgrade if anything outside the DAG starts reading landing.
- **S3 event notifications triggering bronze per file.** Brings ordering and duplicate-event
  problems for no gain on daily batches; event-driven ingestion belongs to the streaming phase.

## Consequences

- Rerunning any day, locally or from the scheduler, leaves S3 exactly as an uninterrupted run
  would. The slice 3 tests in the S3 design check this, including a planted stale file.
- While a sync runs, a folder can briefly mix new and stale files; this is safe only because
  bronze is ordered after the upload. Anything that reads landing outside the DAG must wait for
  a marker, which would then be added.
- The upload is a short script whose steps each map to one guarantee, and the same script runs
  locally and in Airflow.
- Uploading state means a spec change (which makes `day` refuse old snapshots) is handled by a
  fresh `backfill`, which replaces state in S3 as well.
