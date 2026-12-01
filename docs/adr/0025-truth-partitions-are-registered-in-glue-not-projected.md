# ADR 0025: Truth partitions are registered in Glue, not projected

- Status: Accepted by the owner, 2026-11-30 (amends ADR 0017, decision 1, and ADR 0011)
- Date: 2026-11-30

## Context

After ADR 0024 (each reconcile reads each truth table once), the showcase still cost about
$0.24 a day gross, $0.175 of it S3: about 34,000 LIST requests a day on the truth bucket, all
from the one scan per truth table that builds reconcile's copies.

Those LISTs come from partition projection (ADR 0017, decision 1). Athena doesn't ask Glue which
partitions exist: it computes every `dt` in the projected range, the spec's first day to NOW, and
lists each prefix. That is 2,521 prefixes per table on 2026-11-25, of which 9,479 of 20,166
held data (`merchants`: 1 of 2,521); the empty ones are listed about twice per scan. Projection
suits dense, ever-growing ranges; truth is sparse, because each version sits under its own event
day and most tables change on few days.

The owner wants the showcase's running cost to be a selling point, so halving the remaining
daily cost was worth a moderate change.

## Decision

1. **The truth tables drop partition projection** and keep `dt` as an ordinary Hive partition
   key. Athena then reads the partition list from Glue and lists only prefixes that exist.
2. **`scripts/sim_run.sh` registers the partitions after each truth upload,** through
   `scripts/truth_partitions.py`: every `dt=` folder in S3 after a backfill, the day's folders
   after a day run. It registers from the bucket, not the local tree, so the catalog mirrors S3
   whoever wrote it. `sim_run.sh register` does the same for a history uploaded before this
   change, and after any catalog loss.
3. **Registration is idempotent and create-only:** a partition that already exists counts as
   success, so reruns are safe. A folder a rerun removes leaves an empty registered partition,
   which Athena reads as no rows; nothing deletes partitions.
4. **`lhs-simulator-writer` gains `glue:GetTable` and `glue:BatchCreatePartition` on the
   `lhs_truth` tables only,** in a separate inline policy. It already writes truth's data, so
   registering where that data sits doesn't widen what it can affect. `lhs-reconcile` already had
   `glue:GetPartitions`; `lhs-dbt` gets nothing.
5. **Partitions are catalog data, not Terraform resources.** Terraform updates to the tables keep
   them; a destroyed and rebuilt stack starts with none, and the backfill's upload registers
   them again.

## Alternatives considered

- **Keep projection with a narrower range:** a range per table starting at its first day still
  enumerates every empty day after it.
- **Monthly truth partitions:** about 83 prefixes per table per scan, the fewest LISTs, but the
  simulator would have to write the event day into the files, the truth layout (ADR 0011) and a
  test macro would change, and truth would need a full rebuild.
- **`MSCK REPAIR TABLE` or a Glue crawler:** both discover partitions by listing the whole table
  (the cost this removes), the first needs Athena access for the writer and the second is a
  resource that runs and bills.
- **`ALTER TABLE ADD PARTITION` through Athena:** the same result as the API, but the writer would
  need an Athena workgroup and query permissions, more than two Glue actions.

## Consequences

- **Measured: 71% fewer LISTs, and the daily cost roughly halved again.** S3 access logs, truth
  bucket: 34,355 LISTs on 11-30 (the last run on projection); 9,504 for a manual reconcile after
  registering the history (one per registered partition), then 9,819 LISTs and 9,604 GETs on
  12-01, the first scheduled run on the new image. Expected about 10,000. Cost Explorer, gross
  (estimated, read at 22:00 UTC on 12-01, after the day's runs): S3 from $0.175 to $0.065 a day,
  the whole account from about $0.24 to $0.13 (11-30 cost $0.36, from the deploy and the
  one-off registration). Expected about $0.05 and $0.12.
- The 12-01 run registered its own day: `transactions`' `dt=2026-11-30` partition was created
  at 03:16 UTC by the upload step, and reconcile passed (134 s, as before).
- A day is queryable once registered, not the moment it is uploaded. Registration is part of the
  upload step, which always finishes before `reconcile`.
- A missed registration fails loudly: silver's rows for an unregistered day have no match in
  truth, so `matches_truth` reports them as `extra` and reconcile fails.
- One more step in the simulator's upload (one `get-table` and about one `batch-create-partition`
  call per table on a day run; about 95 calls after a scale 0.1 backfill).
