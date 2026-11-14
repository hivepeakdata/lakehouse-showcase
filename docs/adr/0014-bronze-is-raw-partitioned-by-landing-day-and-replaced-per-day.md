# ADR 0014: Bronze is raw, partitioned by landing day and replaced per day

- Status: Accepted (amended 2026-11-13: after slice 3, decision 8 and the concurrency
  consequence; after slice 4, the small-files consequence, see "Amendment: compaction")
- Date: 2026-11-13

## Context

Bronze turns the landing files into Iceberg tables ([bronze design](../bronze-design.md), D3
and D4). The landing files are deliberately messy (ADR 0008): duplicates within and across days,
late rows under the arrival day's `dt=`, updates before inserts, value noise, and
`transactions.merchant_name` renamed to `merchant_descriptor` from 2024-07-01. Landing is
already typed parquet.

Landing days are replaceable: `sim_run.sh day D` replaces each table's `dt=D` folder in S3 and
empties a `dt=D` prefix the rerun no longer writes (ADR 0011). Bronze must follow, so a rerun of
day D neither doubles its rows nor keeps stale ones. Tables land only on days they changed (at
scale 0.1, `transactions` on 2,482 days, `accounts` on 1,100, `merchants` on 6), so "this table
has nothing for day D" is common, including after a rerun.

## Decision

1. **Bronze keeps every landing column with its landing type, unchanged.** No trimming,
   casing, type fixes or deduplication; silver does all of that and can be rebuilt from bronze.
2. **The job adds lineage columns:** `_landing_date` (from `dt=`), `_source_file`,
   `_ingested_at` and `_run_id`. The last two describe the run, not the data, and are left out
   of any comparison; everything else is reproducible from the simulator's seed.
3. **The rename keeps both columns.** `transactions` has `merchant_name` and
   `merchant_descriptor`, each null where the file lacked it. Silver coalesces them.
4. **Every table is partitioned by `_landing_date`** (identity), whatever its volume.
5. **A daily run replaces day D by condition, for every table:**
   `overwrite(col("_landing_date") == D)`, in one commit, even when the table has no rows for D.
6. **The backfill replaces each table whole:** `overwrite(lit(True))`, one commit per table,
   keeping the table's history.
7. **Downstream tracks progress by `_landing_date`**, not by Iceberg snapshot, and runs are
   serial.
8. **Overlapping runs fail rather than overwrite each other.** Every overwrite uses
   serializable isolation, validated from each table's snapshot at the start of the run, so a
   run fails if another committed rows matching its filter after it started. Runs for
   different days don't conflict.

## Alternatives considered

- **Every column as a string.** Survives any upstream type change, but moves all casting to
  silver; this source doesn't change types, and D5 makes a change fail loudly instead.
- **Rename `merchant_name` to `merchant_descriptor` in bronze.** Tidier, but the first
  interpretation of the data in bronze, and it hides when upstream changed.
- **`overwritePartitions()` (dynamic overwrite).** Replaces only partitions present in the new
  rows, so a rerun that leaves a table empty for day D keeps the old rows. It was the first
  draft's choice; the empty-day case is what ruled it out.
- **`append`.** A rerun doubles the day, and bronze would need its own dedupe.
- **`MERGE` on a row hash.** Idempotent, but costly, and it would drop the exact duplicates
  ADR 0008 put there on purpose.
- **Partition by event date (`days(created_at)`), or monthly for small tables.** Event date
  suits business-date queries, which is silver's job; monthly partitions would make every daily
  rerun rewrite a month of files.
- **`createOrReplace()` for the backfill.** Starts a new table history, losing earlier
  snapshots and time travel.

## Consequences

- Bronze answers "what did upstream send, and when?" for any row, including the duplicates,
  late rows and both merchant columns.
- Overwrite commits are not appends, so Iceberg incremental reads (between snapshot ids) can't
  be used downstream; silver keeps a `_landing_date` watermark, which also picks up late rows.
- Daily partitions on sparse tables mean many small files, and compaction can't merge them
  (corrected in slice 4; see "Amendment: compaction" below).
- Orchestration runs one at a time (`max_active_runs=1`). If two runs overlap anyway (a day
  run and a backfill are separate Glue jobs, so Glue doesn't stop it), the later commit fails
  rather than erasing the other's rows. Without decision 8 Iceberg would retry the losing
  commit and the last writer would win silently; the first version of this ADR said it would
  reject one, which is wrong for overwrites without an isolation level.
- Slice 1 tests the empty-day rerun explicitly: remove a table's landing folder for day D,
  rerun D, expect no rows for that table and day.

## Amendment: compaction (2026-11-13, after slice 4)

The first version said the maintenance job would compact the small files that daily partitions
create. Measured on the real tables before the job was written, that can't happen:

- **Every partition holds exactly one data file.** At scale 0.1, `transactions` has 2,482
  partitions and 2,482 files of about 67 KiB; the other tables 6 to 1,671 files of 5-35 KiB.
  Each run writes one file per landing day (hash distribution by partition with a local sort,
  slice 1), and a rerun replaces that file rather than adding one.
- **Iceberg compaction (`rewrite_data_files`) only merges files within a partition**, so it
  finds nothing to do. The planned "file count drops after compaction" check could never pass.

So the cost of decisions 4 and 5 is the number of partitions, not fragmentation inside them,
and maintenance can't reduce it. That cost is accepted: daily partitions are what make a day's
replace a whole-file overwrite in one commit. What maintenance does reduce, and what slice 4
measured instead: manifests (one or more per commit; `rewrite_manifests` merged 4 into 1), and
files only old snapshots still reference (`expire_snapshots` deleted the files each rerun had
replaced). Compaction stays in the job, with `min-input-files` 2, for a day that does arrive in
several files (larger scales, or the streaming phase); a local test covers that case.

**Alternative reconsidered: monthly partitions** (`months(_landing_date)`), which compaction
could reduce to about one file a month. Rejected again: replacing one day inside a month
partition is no longer a whole-file overwrite (Iceberg would need a row-level delete and an
append, or a rewrite of the month's files), which gives up decision 5's single commit and makes
every daily rerun rewrite the month. Silver, partitioned for queries rather than for replaying
landing days, is where compaction will matter.
